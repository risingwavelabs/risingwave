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

package com.risingwave.connector.source.oracle;

import com.risingwave.connector.source.SourceTestClient;
import com.risingwave.connector.source.common.DbzConnectorConfig;
import com.risingwave.connector.source.common.OracleDbzConnectorConfig;
import java.sql.Connection;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import javax.sql.DataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

final class OracleTestFixture implements AutoCloseable {
    /**
     * The Oracle architectures the connector supports. Oracle Database Free is always a CDB, so the
     * non-CDB comes from a community 19c image whose prebuilt database keeps its own SYSTEM
     * password.
     */
    enum Database {
        CDB(
                "container-registry.oracle.com/database/free:23.9.0.0",
                "FREE",
                "FREEPDB1",
                "C##RW_VALIDATOR",
                "RwTestPass123"),
        NON_CDB(
                "aarch64".equals(System.getProperty("os.arch"))
                        ? "goodboy008/oracle-19.3.0-ee@sha256:143248805af603208618c9ec4066cac5cd0b549b24a85836119570c302d61861"
                        : "goodboy008/oracle-19.3.0-ee@sha256:7fd76bdfe12305748b18ea5616afa72f79ca7bbd2373659f02824a2bd2e4a2fa",
                "ORCLCDB",
                null,
                "RW_VALIDATOR",
                "top_secret");

        final String image;
        final String databaseName;
        final String pdbName;
        final String connectorUser;
        final String systemPassword;

        Database(
                String image,
                String databaseName,
                String pdbName,
                String connectorUser,
                String systemPassword) {
            this.image = image;
            this.databaseName = databaseName;
            this.pdbName = pdbName;
            this.connectorUser = connectorUser;
            this.systemPassword = systemPassword;
        }

        /** The service that holds the source tables: the PDB of a CDB, or the non-CDB itself. */
        String sourceService() {
            return pdbName == null ? databaseName : pdbName;
        }
    }

    static final String SOURCE_SCHEMA = "APP";
    static final String HEARTBEAT_TABLE = "RW_HEARTBEAT";
    static final String PASSWORD = "RwTestPass123";

    private static final String ORACLE_DRIVER = "oracle.jdbc.OracleDriver";

    private final Database database;
    private final GenericContainer<?> container;
    private final Map<String, DataSource> dataSources = new HashMap<>();

    OracleTestFixture(Database database) {
        this.database = database;
        var image = database.image;
        if (database == Database.CDB) {
            image =
                    System.getProperty(
                            "oracle.test.image",
                            System.getenv().getOrDefault("ORACLE_TEST_IMAGE", image));
        }
        container =
                new GenericContainer<>(image)
                        .withEnv("ORACLE_PWD", database.systemPassword)
                        .withExposedPorts(1521)
                        .waitingFor(Wait.forLogMessage(".*DATABASE IS READY TO USE!.*\\n", 1))
                        .withStartupTimeout(Duration.ofMinutes(10));
    }

    void start() throws Exception {
        container.start();
        var connectorUser = database.connectorUser;
        var allContainers = database.pdbName == null ? "" : " CONTAINER=ALL";
        try (var cdb = connectAsSystem(database.databaseName)) {
            boolean forceLogging;
            boolean supplementalLogging;
            try (var result =
                    SourceTestClient.performQuery(
                            cdb,
                            "SELECT FORCE_LOGGING, SUPPLEMENTAL_LOG_DATA_MIN FROM V$DATABASE")) {
                forceLogging = "YES".equalsIgnoreCase(result.getString("FORCE_LOGGING"));
                supplementalLogging =
                        "YES".equalsIgnoreCase(result.getString("SUPPLEMENTAL_LOG_DATA_MIN"));
            }
            if (!forceLogging) {
                SourceTestClient.performQuery(cdb, "ALTER DATABASE FORCE LOGGING");
            }
            if (!supplementalLogging) {
                SourceTestClient.performQuery(cdb, "ALTER DATABASE ADD SUPPLEMENTAL LOG DATA");
            }
            SourceTestClient.performQuery(
                    cdb,
                    "CREATE USER " + connectorUser + " IDENTIFIED BY " + PASSWORD + allContainers);
            if (database.pdbName != null) {
                SourceTestClient.performQuery(
                        cdb, "GRANT SET CONTAINER TO " + connectorUser + allContainers);
            }
            SourceTestClient.performQuery(
                    cdb,
                    "GRANT CREATE SESSION, FLASHBACK ANY TABLE, SELECT ANY TABLE, "
                            + "SELECT ANY TRANSACTION, LOGMINING, LOCK ANY TABLE, CREATE TABLE, "
                            + "CREATE SEQUENCE TO "
                            + connectorUser
                            + allContainers);
            SourceTestClient.performQuery(
                    cdb,
                    "GRANT SELECT_CATALOG_ROLE, EXECUTE_CATALOG_ROLE TO "
                            + connectorUser
                            + allContainers);
        }
        try (var pdb = connectAsSystem(database.sourceService())) {
            SourceTestClient.performQuery(
                    pdb,
                    "CREATE USER "
                            + SOURCE_SCHEMA
                            + " IDENTIFIED BY "
                            + PASSWORD
                            + " QUOTA UNLIMITED ON USERS");
            SourceTestClient.performQuery(
                    pdb, "ALTER USER " + connectorUser + " QUOTA UNLIMITED ON USERS");
            SourceTestClient.performQuery(
                    pdb,
                    "CREATE TABLE "
                            + connectorUser
                            + "."
                            + HEARTBEAT_TABLE
                            + " (ID NUMBER(1) PRIMARY KEY, HEARTBEAT NUMBER(1) NOT NULL)");
            SourceTestClient.performQuery(
                    pdb, "INSERT INTO " + connectorUser + "." + HEARTBEAT_TABLE + " VALUES (1, 0)");
            SourceTestClient.performQuery(pdb, "CREATE ROLE HEARTBEAT_WRITER");
            SourceTestClient.performQuery(pdb, "GRANT HEARTBEAT_WRITER TO " + connectorUser);
        }
    }

    Database database() {
        return database;
    }

    Connection connectAsSystem(String service) {
        return SourceTestClient.connect(dataSource(service, "SYSTEM", database.systemPassword));
    }

    DataSource dataSource(String service, String username, String password) {
        var key = service + "\u0000" + username;
        return dataSources.computeIfAbsent(
                key,
                ignored ->
                        SourceTestClient.getDataSource(
                                jdbcUrl(service), username, password, ORACLE_DRIVER));
    }

    String jdbcUrl(String service) {
        return "jdbc:oracle:thin:@//" + container.getHost() + ":" + port() + "/" + service;
    }

    Map<String, String> sourceProperties(String tableName) {
        var properties = new HashMap<String, String>();
        properties.put(DbzConnectorConfig.HOST, container.getHost());
        properties.put(DbzConnectorConfig.PORT, port());
        properties.put(DbzConnectorConfig.USER, database.connectorUser);
        properties.put(DbzConnectorConfig.PASSWORD, PASSWORD);
        properties.put(DbzConnectorConfig.DB_NAME, database.databaseName);
        if (database.pdbName != null) {
            properties.put(OracleDbzConnectorConfig.PDB_NAME, database.pdbName);
        }
        properties.put(DbzConnectorConfig.SCHEMA_NAME, SOURCE_SCHEMA);
        properties.put(DbzConnectorConfig.TABLE_NAME, tableName);
        properties.put(
                OracleDbzConnectorConfig.HEARTBEAT_TABLE_NAME,
                database.connectorUser + "." + HEARTBEAT_TABLE);
        return properties;
    }

    private String port() {
        return container.getMappedPort(1521).toString();
    }

    void pause() {
        container.getDockerClient().pauseContainerCmd(container.getContainerId()).exec();
    }

    void unpause() {
        container.getDockerClient().unpauseContainerCmd(container.getContainerId()).exec();
    }

    @Override
    public void close() throws Exception {
        for (var dataSource : dataSources.values()) {
            if (dataSource instanceof AutoCloseable closeable) {
                closeable.close();
            }
        }
        container.stop();
    }
}
