/*
 * Copyright 2026 RisingWave Labs
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.debezium.connector.sqlserver;

import com.risingwave.connector.cdc.debezium.internal.ConfigurableOffsetBackingStore;
import com.risingwave.connector.cdc.debezium.internal.DebeziumOffset;
import com.risingwave.connector.cdc.debezium.internal.DebeziumOffsetSerializer;

import io.debezium.embedded.Connect;
import io.debezium.engine.DebeziumEngine;
import io.debezium.relational.history.AbstractSchemaHistory;
import io.debezium.relational.history.HistoryRecord;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/** Regression tests for aborting encrypted reads and stopping before CDC streaming. */
public final class SqlServerEncryptedAbortTest {
    private static final Duration REQUEST_START_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration ABORT_RETURN_TIMEOUT = Duration.ofSeconds(2);
    private static final Duration READ_UNBLOCK_TIMEOUT = Duration.ofSeconds(10);

    private SqlServerEncryptedAbortTest() {}

    public static void main(String[] args) throws Exception {
        String host = envOrDefault("SQLCMDSERVER", "sqlserver-server");
        String port = envOrDefault("SQLCMDPORT", "1433");
        String user = envOrDefault("SQLCMDUSER", "SA");
        String password = requiredEnv("SQLCMDPASSWORD");
        String url =
                "jdbc:sqlserver://"
                        + host
                        + ":"
                        + port
                        + ";databaseName=master;encrypt=true;trustServerCertificate=true";

        ExecutorService queryExecutor =
                Executors.newSingleThreadExecutor(
                        command -> {
                            Thread thread = new Thread(command, "sqlserver-blocked-read-test");
                            thread.setDaemon(true);
                            return thread;
                        });
        Connection blocked = DriverManager.getConnection(url, user, password);
        try (Connection control = DriverManager.getConnection(url, user, password)) {
            int sessionId = sessionIdAndAssertEncrypted(blocked);
            Future<?> blockedRead =
                    queryExecutor.submit(
                            () -> {
                                try (Statement statement = blocked.createStatement()) {
                                    statement.execute("WAITFOR DELAY '00:10:00'");
                                }
                                return null;
                            });

            waitForRequest(control, sessionId);

            long startedAt = System.nanoTime();
            SqlServerStreamingChangeEventSource.abortConnection(blocked, "test");
            Duration abortDuration = Duration.ofNanos(System.nanoTime() - startedAt);
            if (abortDuration.compareTo(ABORT_RETURN_TIMEOUT) > 0) {
                throw new AssertionError("abort blocked for " + abortDuration);
            }

            assertReadUnblocked(blockedRead);
            waitForSessionClosed(control, sessionId);
        } finally {
            queryExecutor.shutdownNow();
        }
        stopEngineBeforeStreaming(host, port, user, password, url, false);
        stopEngineBeforeStreaming(host, port, user, password, url, true);
    }

    private static void stopEngineBeforeStreaming(
            String host,
            String port,
            String user,
            String password,
            String url,
            boolean duringStartup)
            throws Exception {
        String database = "rw_shutdown_" + UUID.randomUUID().toString().replace("-", "");
        try (Connection control = DriverManager.getConnection(url, user, password);
                Statement admin = control.createStatement()) {
            admin.execute("CREATE DATABASE " + database);
            try (Connection blocker = DriverManager.getConnection(url, user, password);
                    Statement statement = blocker.createStatement()) {
                statement.execute("USE " + database);
                statement.execute("EXEC sys.sp_cdc_enable_db");
                statement.execute("CREATE TABLE dbo.items (id INT PRIMARY KEY)");
                statement.execute(
                        "EXEC sys.sp_cdc_enable_table @source_schema = 'dbo',"
                                + " @source_name = 'items', @role_name = NULL");

                int blockerId = sessionIdAndAssertEncrypted(blocker);

                Properties config = new Properties();
                config.setProperty("name", database);
                config.setProperty("topic.prefix", database);
                config.setProperty("connector.class", SqlServerConnector.class.getName());
                config.setProperty("database.hostname", host);
                config.setProperty("database.port", port);
                config.setProperty("database.user", user);
                config.setProperty("database.password", password);
                config.setProperty("database.names", database);
                config.setProperty("database.encrypt", "true");
                config.setProperty("database.trustServerCertificate", "true");
                config.setProperty("driver.applicationName", database);
                config.setProperty("snapshot.mode", "no_data");
                config.setProperty("snapshot.delay.ms", "3000");
                config.setProperty("snapshot.lock.timeout.ms", "600000");
                config.setProperty("executor.shutdown.timeout.ms", "1000");
                config.setProperty(
                        "internal.task.management.timeout.ms", duringStartup ? "30000" : "5000");
                config.setProperty(
                        "offset.storage",
                        "org.apache.kafka.connect.storage.MemoryOffsetBackingStore");
                config.setProperty(
                        "schema.history.internal",
                        "io.debezium.relational.history.MemorySchemaHistory");

                if (duringStartup) {
                    // A stored offset makes task startup check the CDC log position.
                    var offset =
                            new DebeziumOffset(
                                    new SqlServerPartition(database, database).getSourcePartition(),
                                    Map.of("commit_lsn", "00000000:00000000:0001"),
                                    false);
                    config.setProperty(
                            "offset.storage", ConfigurableOffsetBackingStore.class.getName());
                    config.setProperty(
                            ConfigurableOffsetBackingStore.OFFSET_STATE_VALUE,
                            new String(
                                    DebeziumOffsetSerializer.INSTANCE.serialize(offset),
                                    StandardCharsets.UTF_8));
                    config.setProperty(
                            "schema.history.internal", ExistingSchemaHistory.class.getName());
                }
                var readyToLock = new CountDownLatch(1);
                var lockTaken = new CompletableFuture<Void>();
                var completion = new CompletableFuture<Void>();
                var engine =
                        DebeziumEngine.create(Connect.class)
                                .using(config)
                                .using(
                                        new DebeziumEngine.ConnectorCallback() {
                                            @Override
                                            public void connectorStarted() {
                                                if (duringStartup) {
                                                    // Connector validation also reads CDC metadata.
                                                    // Let it finish before locking the table.
                                                    readyToLock.countDown();
                                                    lockTaken.join();
                                                }
                                            }

                                            @Override
                                            public void taskStarted() {
                                                if (!duringStartup) {
                                                    readyToLock.countDown();
                                                }
                                            }
                                        })
                                .using(
                                        (success, message, error) -> {
                                            if (success) {
                                                completion.complete(null);
                                            } else {
                                                completion.completeExceptionally(
                                                        new AssertionError(message, error));
                                            }
                                        })
                                .notifying(record -> {})
                                .build();
                ExecutorService executor =
                        Executors.newFixedThreadPool(
                                2,
                                command -> {
                                    Thread thread =
                                            new Thread(command, "sqlserver-engine-stop-test");
                                    thread.setDaemon(true);
                                    return thread;
                                });
                try {
                    var run = executor.submit(engine);
                    if (!readyToLock.await(15, TimeUnit.SECONDS)) {
                        throw new AssertionError(
                                "SQL Server engine did not reach the test setup phase");
                    }
                    blocker.setAutoCommit(false);
                    // Hold the lock until after verifying the engine's encrypted session is gone.
                    if (duringStartup) {
                        statement.execute(
                                "SELECT * FROM cdc.change_tables WITH (TABLOCKX, HOLDLOCK)");
                    } else {
                        statement.execute("ALTER TABLE dbo.items ADD blocked INT NULL");
                    }
                    lockTaken.complete(null);
                    int sessionId = waitForBlockedEngineRequest(control, database, blockerId);
                    executor.submit(
                                    () -> {
                                        engine.close();
                                        return null;
                                    })
                            .get(10, TimeUnit.SECONDS);
                    waitForSessionClosed(control, sessionId);
                    completion.get(10, TimeUnit.SECONDS);
                    run.get(5, TimeUnit.SECONDS);
                    try (PreparedStatement sessions =
                            control.prepareStatement(
                                    "SELECT COUNT(*) FROM sys.dm_exec_sessions WHERE program_name ="
                                            + " ?")) {
                        sessions.setString(1, database);
                        try (ResultSet result = sessions.executeQuery()) {
                            result.next();
                            if (result.getInt(1) != 0) {
                                throw new AssertionError("SQL Server task sessions survived stop");
                            }
                        }
                    }
                } finally {
                    lockTaken.complete(null);
                    if (!blocker.getAutoCommit()) {
                        blocker.rollback();
                    }
                    executor.shutdownNow();
                }
            } finally {
                admin.execute(
                        "ALTER DATABASE " + database + " SET SINGLE_USER WITH ROLLBACK IMMEDIATE");
                admin.execute("DROP DATABASE " + database);
            }
        }
    }

    /** A previous run would leave schema history when saving the offset used by startup. */
    public static final class ExistingSchemaHistory extends AbstractSchemaHistory {
        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public boolean storageExists() {
            return true;
        }

        @Override
        protected void storeRecord(HistoryRecord record) {
            throw new AssertionError("Task reached snapshot before the startup JDBC block");
        }

        @Override
        protected void recoverRecords(Consumer<HistoryRecord> records) {
            throw new AssertionError("Task reached schema recovery before the startup JDBC block");
        }
    }

    private static int waitForBlockedEngineRequest(
            Connection control, String applicationName, int blockerId) throws Exception {
        long deadline = System.nanoTime() + REQUEST_START_TIMEOUT.toNanos();
        try (PreparedStatement statement =
                control.prepareStatement(
                        "SELECT s.session_id, c.encrypt_option FROM sys.dm_exec_sessions s "
                                + "JOIN sys.dm_exec_connections c ON c.session_id = s.session_id "
                                + "JOIN sys.dm_exec_requests r ON r.session_id = s.session_id "
                                + "WHERE s.program_name = ? AND r.blocking_session_id = ?")) {
            statement.setString(1, applicationName);
            statement.setInt(2, blockerId);
            while (System.nanoTime() < deadline) {
                try (ResultSet result = statement.executeQuery()) {
                    if (result.next()) {
                        if (!"TRUE".equalsIgnoreCase(result.getString(2))) {
                            throw new AssertionError("engine connection is not encrypted");
                        }
                        return result.getInt(1);
                    }
                }
                Thread.sleep(100);
            }
        }
        throw new AssertionError("SQL Server task did not block before streaming");
    }

    private static int sessionIdAndAssertEncrypted(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement();
                ResultSet result =
                        statement.executeQuery(
                                "SELECT @@SPID, encrypt_option "
                                        + "FROM sys.dm_exec_connections "
                                        + "WHERE session_id = @@SPID")) {
            if (!result.next()) {
                throw new AssertionError("SQL Server connection was not visible");
            }
            if (!"TRUE".equalsIgnoreCase(result.getString(2))) {
                throw new AssertionError("test connection is not encrypted");
            }
            return result.getInt(1);
        }
    }

    private static void waitForRequest(Connection control, int sessionId) throws Exception {
        long deadline = System.nanoTime() + REQUEST_START_TIMEOUT.toNanos();
        try (PreparedStatement statement =
                control.prepareStatement(
                        "SELECT COUNT(*) FROM sys.dm_exec_requests WHERE session_id = ?")) {
            statement.setInt(1, sessionId);
            while (System.nanoTime() < deadline) {
                try (ResultSet result = statement.executeQuery()) {
                    result.next();
                    if (result.getInt(1) == 1) {
                        return;
                    }
                }
                Thread.sleep(100);
            }
        }
        throw new AssertionError("timed out waiting for the blocked SQL Server request");
    }

    private static void waitForSessionClosed(Connection control, int sessionId) throws Exception {
        long deadline = System.nanoTime() + READ_UNBLOCK_TIMEOUT.toNanos();
        try (PreparedStatement statement =
                control.prepareStatement(
                        "SELECT COUNT(*) FROM sys.dm_exec_connections WHERE session_id = ?")) {
            statement.setInt(1, sessionId);
            while (System.nanoTime() < deadline) {
                try (ResultSet result = statement.executeQuery()) {
                    result.next();
                    if (result.getInt(1) == 0) {
                        return;
                    }
                }
                Thread.sleep(100);
            }
        }
        throw new AssertionError("aborted SQL Server session was not released");
    }

    private static void assertReadUnblocked(Future<?> blockedRead) throws Exception {
        try {
            blockedRead.get(READ_UNBLOCK_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            throw new AssertionError("blocked SQL Server request completed without an abort error");
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof SQLException)) {
                throw e;
            }
        } catch (TimeoutException e) {
            throw new AssertionError("abort did not unblock the encrypted socket read", e);
        }
    }

    private static String envOrDefault(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }

    private static String requiredEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must be set");
        }
        return value;
    }
}
