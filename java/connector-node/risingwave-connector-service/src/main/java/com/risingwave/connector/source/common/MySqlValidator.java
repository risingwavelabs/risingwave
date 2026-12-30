/*
 * Copyright 2023 RisingWave Labs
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

package com.risingwave.connector.source.common;

import com.risingwave.connector.api.TableSchema;
import com.risingwave.connector.api.source.SourceTypeE;
import com.risingwave.java.binding.Binding;
import com.risingwave.proto.Catalog;
import com.risingwave.proto.Data;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.*;

public class MySqlValidator extends CdcSourceValidator implements AutoCloseable {
    private static final String REPLICATION_CLIENT = "REPLICATION CLIENT";
    private static final String BINLOG_MONITOR = "BINLOG MONITOR";
    private final MysqlDbzConnectorConfig config;
    private final String databaseTypeName;
    private final boolean isMariaDb;
    private final int cdcTableType;

    private final TableSchema tableSchema;

    private final Connection jdbcConnection;

    // validation is for cdc source job
    private final boolean isCdcSourceJob;
    // validation is for backfill table
    private final boolean isBackfillTable;

    public MySqlValidator(
            MysqlDbzConnectorConfig config, TableSchema tableSchema, boolean isBackfillTable)
            throws SQLException {
        this.config = config;
        this.tableSchema = tableSchema;
        this.isMariaDb = config.getSourceType() == SourceTypeE.MARIADB;
        this.databaseTypeName = isMariaDb ? "MariaDB" : "MySQL";
        this.cdcTableType =
                (isMariaDb
                                ? Catalog.Table.CdcTableType.CDC_TABLE_TYPE_MARIADB
                                : Catalog.Table.CdcTableType.CDC_TABLE_TYPE_MYSQL)
                        .getNumber();

        var jdbcUrl =
                String.format(
                        isMariaDb ? "jdbc:mariadb://%s:%s" : "jdbc:mysql://%s:%s",
                        config.getHost(),
                        config.getPort());
        var properties = new Properties();
        properties.setProperty("user", config.getUser());
        properties.setProperty("password", config.getPassword());
        properties.setProperty("sslMode", config.getSslMode());
        var rootCert = config.getSslRootCert();
        if (rootCert != null) {
            properties.setProperty("serverSslCert", rootCert);
        }
        if (!isMariaDb) {
            properties.setProperty("allowPublicKeyRetrieval", "true");
        }

        this.jdbcConnection = DriverManager.getConnection(jdbcUrl, properties);
        this.isCdcSourceJob = config.isCdcSourceJob();
        this.isBackfillTable = isBackfillTable;
    }

    @Override
    public void validateDbConfig() {
        try {
            // Check whether MySQL version is less than 8.4,
            // since MySQL 8.4 introduces some breaking changes:
            // https://dev.mysql.com/doc/relnotes/mysql/8.4/en/news-8-4-0.html#mysqld-8-4-0-deprecation-removal
            var major = jdbcConnection.getMetaData().getDatabaseMajorVersion();
            var minor = jdbcConnection.getMetaData().getDatabaseMinorVersion();

            // if ((major > 8) || (major == 8 && minor >= 4)) {
            //     throw ValidatorUtils.failedPrecondition("MySQL version should be less than 8.4");
            // }

            // "database.name" is a comma-separated list of database names
            var dbNames = config.getDbName();
            for (var dbName : dbNames.split(",")) {
                // check the existence of the database
                try (var stmt =
                        jdbcConnection.prepareStatement(
                                ValidatorUtils.getSql("mysql.check_db_exist"))) {
                    stmt.setString(1, dbName.trim());
                    var res = stmt.executeQuery();
                    while (res.next()) {
                        var ret = res.getInt(1);
                        if (ret == 0) {
                            throw ValidatorUtils.invalidArgument(
                                    String.format(
                                            "%s database '%s' doesn't exist",
                                            databaseTypeName, dbName.trim()));
                        }
                    }
                }
            }

            validateBinlogConfig();
        } catch (SQLException e) {
            throw ValidatorUtils.internalError(e.getMessage());
        }
    }

    private void validateBinlogConfig() throws SQLException {
        if (isMariaDb) {
            // MariaDB 11.4 introduced this variable; older versions return no rows.
            // Debezium needs legacy event positions to resume reliably after a restart.
            try (var stmt = jdbcConnection.createStatement();
                    var res =
                            stmt.executeQuery(
                                    "SHOW GLOBAL VARIABLES LIKE 'binlog_legacy_event_pos'")) {
                if (res.next() && !res.getString(2).equalsIgnoreCase("ON")) {
                    throw ValidatorUtils.invalidArgument(
                            "MariaDB binlog_legacy_event_pos must be ON for reliable CDC recovery. "
                                    + "Set GLOBAL binlog_legacy_event_pos = ON and persist it in the server configuration.");
                }
            }
        }

        // check whether source db has enabled binlog
        try (var stmt = jdbcConnection.createStatement()) {
            var res = stmt.executeQuery(ValidatorUtils.getSql("mysql.bin_log"));
            while (res.next()) {
                if (!res.getString(2).equalsIgnoreCase("ON")) {
                    throw ValidatorUtils.internalError(
                            databaseTypeName
                                    + " doesn't enable binlog.\nPlease set log_bin to 'ON' and restart the server.");
                }
            }
        }

        // check binlog format
        try (var stmt = jdbcConnection.createStatement()) {
            var res = stmt.executeQuery(ValidatorUtils.getSql("mysql.bin_format"));
            while (res.next()) {
                if (!res.getString(2).equalsIgnoreCase("ROW")) {
                    throw ValidatorUtils.internalError(
                            databaseTypeName
                                    + " binlog_format should be 'ROW'.\nPlease modify the config and restart the server.");
                }
            }
        }

        // check binlog image
        try (var stmt = jdbcConnection.createStatement()) {
            var res = stmt.executeQuery(ValidatorUtils.getSql("mysql.bin_row_image"));
            while (res.next()) {
                if (!res.getString(2).equalsIgnoreCase("FULL")) {
                    throw ValidatorUtils.internalError(
                            databaseTypeName
                                    + " binlog_row_image should be 'FULL'.\nPlease modify the config and restart the server.");
                }
            }
        }
    }

    @Override
    public void validateUserPrivilege() {
        try {
            String[] privilegesRequired = getRequiredPrivileges();
            var hashSet = new HashSet<>(List.of(privilegesRequired));
            try (var stmt = jdbcConnection.createStatement()) {
                var res = stmt.executeQuery(ValidatorUtils.getSql("mysql.grants"));
                while (res.next()) {
                    String granted = res.getString(1).toUpperCase();
                    // mysql 5.7 root user has all privileges
                    if (granted.contains("ALL")) {
                        // all privileges granted, check passed
                        return;
                    }

                    // remove granted privilege from the set
                    hashSet.removeIf(required -> isPrivilegeGranted(required, granted));
                    if (hashSet.isEmpty()) {
                        break;
                    }
                }
                if (!hashSet.isEmpty()) {
                    throw ValidatorUtils.invalidArgument(
                            databaseTypeName + " user doesn't have enough privileges: " + hashSet);
                }
            }
        } catch (SQLException e) {
            throw ValidatorUtils.internalError(e.getMessage());
        }
    }

    static boolean isPrivilegeGranted(String required, String granted) {
        if (granted.contains(required)) {
            return true;
        }

        // MariaDB 10.5 renamed REPLICATION CLIENT to BINLOG MONITOR. The old GRANT syntax is
        // accepted for compatibility, but SHOW GRANTS reports the new privilege name.
        return required.equals(REPLICATION_CLIENT) && granted.contains(BINLOG_MONITOR);
    }

    private String[] getRequiredPrivileges() {
        if (isCdcSourceJob) {
            return new String[] {"SELECT", "REPLICATION SLAVE", REPLICATION_CLIENT};
        } else if (isBackfillTable) {
            // check privilege again to ensure the user has the privilege to backfill
            return new String[] {"SELECT", "REPLICATION SLAVE", REPLICATION_CLIENT};
        } else {
            // dedicated source needs more privileges to acquire global lock
            return new String[] {
                "SELECT", "RELOAD", "SHOW DATABASES", "REPLICATION SLAVE", REPLICATION_CLIENT
            };
        }
    }

    @Override
    public void validateTable() {
        try {
            validateTableSchema();
        } catch (SQLException e) {
            throw ValidatorUtils.internalError(e.getMessage());
        }
    }

    @Override
    boolean isCdcSourceJob() {
        return isCdcSourceJob;
    }

    private void validateTableSchema() throws SQLException {
        var dbName = config.getDbName();
        var tableName = config.getTableName();
        try (var stmt = jdbcConnection.prepareStatement(ValidatorUtils.getSql("mysql.table"))) {
            stmt.setString(1, dbName);
            stmt.setString(2, tableName);
            try (var res = stmt.executeQuery()) {
                if (!res.next()) {
                    throw ValidatorUtils.invalidArgument(
                            String.format(
                                    "%s table '%s' doesn't exist", databaseTypeName, tableName));
                }
                checkTableName(
                        databaseTypeName,
                        isBackfillTable,
                        dbName,
                        tableName,
                        res.getString(1),
                        res.getString(2));
            }
        }

        // Check column names and types against the source table definition.
        try (var stmt =
                jdbcConnection.prepareStatement(ValidatorUtils.getSql("mysql.table_schema"))) {
            stmt.setString(1, dbName);
            stmt.setString(2, tableName);

            // Record charMaxLength for each column
            class ColumnInfo {
                String dataType;
                long charMaxLength; // Use long to avoid overflow for 4294967295
                String columnType; // Full column type including UNSIGNED modifier

                ColumnInfo(String dataType, long charMaxLength, String columnType) {
                    this.dataType = dataType;
                    this.charMaxLength = charMaxLength;
                    this.columnType = columnType;
                }

                boolean isUnsigned() {
                    return columnType != null && columnType.toLowerCase().contains("unsigned");
                }
            }

            // field name (lowercase) -> ColumnInfo
            var upstreamSchema = new HashMap<String, ColumnInfo>();
            var res = stmt.executeQuery();
            while (res.next()) {
                var field = res.getString(1);
                var dataType = res.getString(2);
                long charMaxLength = res.getLong(4);
                var columnType = res.getString(5); // Get full column type (e.g., "bigint unsigned")
                // In MySQL, some types (such as text/blob) will return 4294967295 for
                // charMaxLength, need special handling
                if (res.wasNull()) {
                    charMaxLength = -1;
                }
                upstreamSchema.put(
                        field.toLowerCase(), new ColumnInfo(dataType, charMaxLength, columnType));
            }

            // All columns defined must exist in upstream database
            for (var e : tableSchema.getColumnTypes().entrySet()) {
                // skip validate internal columns
                if (e.getKey().startsWith(ValidatorUtils.INTERNAL_COLUMN_PREFIX)) {
                    continue;
                }
                var columnInfo = upstreamSchema.get(e.getKey().toLowerCase());
                if (columnInfo == null) {
                    throw ValidatorUtils.invalidArgument(
                            "Column '" + e.getKey() + "' not found in the upstream database");
                }
                if (!isDataTypeCompatible(
                        columnInfo.dataType,
                        e.getValue(),
                        columnInfo.charMaxLength,
                        columnInfo.isUnsigned())) {
                    throw ValidatorUtils.invalidArgument(
                            "Incompatible data type of column "
                                    + e.getKey()
                                    + ". MySQL type: "
                                    + columnInfo.columnType
                                    + ", RisingWave type: "
                                    + e.getValue());
                }
            }
        }

        try (var stmt = jdbcConnection.prepareStatement(ValidatorUtils.getSql("mysql.pk"))) {
            stmt.setString(1, dbName);
            stmt.setString(2, tableName);
            var pkFields = new ArrayList<String>();

            try (var res = stmt.executeQuery()) {
                while (res.next()) {
                    pkFields.add(res.getString(1));
                }
            }

            primaryKeyCheck(tableSchema.getPrimaryKeys(), pkFields);
        }
    }

    @Override
    public void close() throws Exception {
        if (null != jdbcConnection) {
            jdbcConnection.close();
        }
    }

    static void checkTableName(
            String databaseTypeName,
            boolean isBackfillTable,
            String dbName,
            String tableName,
            String catalogDbName,
            String catalogTableName) {
        // Only tables on shared sources route events by exact database.table spelling.
        // Legacy dedicated sources can still be validated during recovery.
        if (!isBackfillTable
                || (dbName.equals(catalogDbName) && tableName.equals(catalogTableName))) {
            return;
        }
        var message =
                String.format(
                        "%s table '%s.%s' differs in case from the upstream catalog. Use the exact table name '%s.%s'.",
                        databaseTypeName, dbName, tableName, catalogDbName, catalogTableName);
        if (!dbName.equals(catalogDbName)) {
            message +=
                    String.format(
                            " Create a new source with '%s' in 'database.name'. ALTER SOURCE cannot change this property.",
                            catalogDbName);
        }
        throw ValidatorUtils.invalidArgument(message);
    }

    static void primaryKeyCheck(List<String> expectedPkFields, List<String> pkFields)
            throws RuntimeException {
        if (pkFields.isEmpty()) {
            throw ValidatorUtils.invalidArgument(
                    "Upstream MySQL primary key metadata is empty; expected columns "
                            + expectedPkFields);
        }

        if (expectedPkFields.size() != pkFields.size()) {
            throw ValidatorUtils.invalidArgument(
                    "Primary key mismatch: the SQL schema defines "
                            + expectedPkFields.size()
                            + " primary key columns, but the source table in MySQL has "
                            + pkFields.size()
                            + " columns.");
        }

        for (int i = 0; i < expectedPkFields.size(); i++) {
            if (!pkFields.get(i).equalsIgnoreCase(expectedPkFields.get(i))) {
                throw ValidatorUtils.invalidArgument(
                        "Primary key mismatch: upstream MySQL primary key columns "
                                + pkFields
                                + " do not match expected columns "
                                + expectedPkFields
                                + " in order.");
            }
        }
    }

    private boolean isDataTypeCompatible(
            String mysqlDataType,
            Data.DataType.TypeName typeName,
            long charMaxLength,
            boolean isUnsigned) {
        return Binding.validateCdcSourceColumnType(
                cdcTableType, mysqlDataType, typeName.getNumber(), charMaxLength, isUnsigned, null);
    }
}
