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

package com.risingwave.connector.source.common;

import com.risingwave.connector.api.TableSchema;
import com.risingwave.connector.source.common.OracleExternalTable.ColumnInfo;
import com.risingwave.proto.Data.DataType.TypeName;
import io.debezium.jdbc.TemporalPrecisionMode;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

public class OracleValidator extends CdcSourceValidator implements AutoCloseable {
    private static final Set<String> REQUIRED_PRIVILEGES =
            Set.of(
                    "CREATE SESSION",
                    "SET CONTAINER",
                    "FLASHBACK ANY TABLE",
                    "SELECT ANY TABLE",
                    "SELECT ANY TRANSACTION",
                    "LOGMINING",
                    "LOCK ANY TABLE",
                    "CREATE TABLE",
                    "CREATE SEQUENCE");

    private static final Set<String> REQUIRED_ROLES =
            Set.of("SELECT_CATALOG_ROLE", "EXECUTE_CATALOG_ROLE");

    private static final int ORA_CONTAINER_DOES_NOT_EXIST = 65011;
    private static final int INITIALIZATION_TIMEOUT_SECONDS = 30;

    private final Connection jdbcConnection;
    private final TableSchema tableSchema;
    private final String pdbName;
    private final String databaseDescription;
    private final String schemaName;
    private final String tableName;
    private final OracleHeartbeatTable heartbeatTable;
    private final boolean autoInitializeHeartbeatTable;
    private final boolean isCdcSourceJob;
    private final String racNodes;
    private final TemporalPrecisionMode timePrecisionMode;

    public OracleValidator(OracleDbzConnectorConfig config, TableSchema tableSchema)
            throws SQLException {
        this.tableSchema = tableSchema;
        this.pdbName =
                normalizeIdentifierInConfigOption(
                        OracleDbzConnectorConfig.PDB_NAME, config.getPdbName(), true);
        this.heartbeatTable = OracleHeartbeatTable.parse(config.getHeartbeatTableName());
        this.autoInitializeHeartbeatTable = config.isAutoInitializeHeartbeatTable();
        var jdbcUrl =
                OracleCdcSource.getJdbcUrl(
                        config.getHost(),
                        config.getPort(),
                        normalizeIdentifierInConfigOption(
                                DbzConnectorConfig.DB_NAME, config.getDbName()));
        this.jdbcConnection =
                DriverManager.getConnection(jdbcUrl, config.getUser(), config.getPassword());
        this.databaseDescription =
                pdbName != null
                        ? String.format("PDB '%s'", pdbName)
                        : String.format("database '%s'", config.getDbName());
        this.schemaName = config.getSchemaName();
        this.tableName = config.getTableName();
        this.isCdcSourceJob = config.isCdcSourceJob();
        this.racNodes = config.getRacNodes();
        this.timePrecisionMode =
                TemporalPrecisionMode.parse(
                        config.getResolvedDebeziumProps()
                                .getProperty(
                                        RelationalDatabaseConnectorConfig.TIME_PRECISION_MODE
                                                .name()));
    }

    @Override
    public void validateAll() {
        super.validateAll();
        validateHeartbeatTable(heartbeatTable);
    }

    @Override
    void validateDbConfig() {
        try {
            validateLoggingConfiguration();
            if (isCdcSourceJob) {
                validateRacConfiguration();
            }
            validateDatabaseArchitecture();
        } catch (SQLException e) {
            throw ValidatorUtils.internalError(e.getMessage());
        }
    }

    private void validateDatabaseArchitecture() throws SQLException {
        boolean isCdb;
        try (var stmt = jdbcConnection.createStatement();
                var result = stmt.executeQuery("SELECT CDB FROM V$DATABASE")) {
            result.next();
            isCdb = "YES".equalsIgnoreCase(result.getString("CDB"));
        }
        if (isCdb && pdbName == null) {
            throw ValidatorUtils.invalidArgument(
                    String.format(
                            "'%s' is required because the Oracle database is a container "
                                    + "database (CDB)",
                            OracleDbzConnectorConfig.PDB_NAME));
        }
        if (!isCdb && pdbName != null) {
            throw ValidatorUtils.invalidArgument(
                    String.format(
                            "'%s' must not be set because the Oracle database is a non-CDB, "
                                    + "which has no pluggable databases",
                            OracleDbzConnectorConfig.PDB_NAME));
        }
        if (pdbName != null) {
            validatePdb();
            return;
        }
        try (var stmt = jdbcConnection.createStatement();
                var result = stmt.executeQuery("SELECT OPEN_MODE FROM V$DATABASE")) {
            result.next();
            var openMode = result.getString("OPEN_MODE");
            if (!"READ WRITE".equalsIgnoreCase(openMode)) {
                throw ValidatorUtils.failedPrecondition(
                        String.format(
                                "Oracle %s must be open READ WRITE, but is '%s'",
                                databaseDescription, openMode));
            }
        }
    }

    private void validateRacConfiguration() throws SQLException {
        try (var stmt = jdbcConnection.createStatement();
                var result =
                        stmt.executeQuery(
                                "SELECT VALUE FROM V$PARAMETER WHERE NAME = 'cluster_database'")) {
            if (!result.next()) {
                throw ValidatorUtils.failedPrecondition(
                        "Unable to determine whether Oracle RAC is enabled");
            }
            if ("TRUE".equalsIgnoreCase(result.getString(1))
                    && (racNodes == null || racNodes.isBlank())) {
                throw ValidatorUtils.failedPrecondition(
                        "Oracle RAC requires 'debezium.rac.nodes' so LogMiner discovers "
                                + "transactions on every instance");
            }
        }
    }

    private void validateLoggingConfiguration() throws SQLException {
        try (var stmt = jdbcConnection.createStatement();
                var result =
                        stmt.executeQuery(
                                "SELECT LOG_MODE, FORCE_LOGGING, SUPPLEMENTAL_LOG_DATA_MIN "
                                        + "FROM V$DATABASE")) {
            if (!result.next()) {
                throw ValidatorUtils.invalidArgument(
                        "Unable to read Oracle logging configuration from V$DATABASE");
            }
            validateLoggingConfiguration(
                    result.getString("LOG_MODE"),
                    result.getString("FORCE_LOGGING"),
                    result.getString("SUPPLEMENTAL_LOG_DATA_MIN"));
        }
    }

    private static void validateLoggingConfiguration(
            String logMode, String forceLogging, String supplementalLogDataMin) {
        if (!"ARCHIVELOG".equalsIgnoreCase(logMode)) {
            throw ValidatorUtils.failedPrecondition(
                    "Oracle must run in ARCHIVELOG mode for LogMiner CDC");
        }
        if (!"YES".equalsIgnoreCase(forceLogging)) {
            throw ValidatorUtils.failedPrecondition(
                    "Oracle FORCE LOGGING must be enabled for LogMiner CDC");
        }
        if (supplementalLogDataMin == null || "NO".equalsIgnoreCase(supplementalLogDataMin)) {
            throw ValidatorUtils.failedPrecondition(
                    "Oracle minimal supplemental logging must be enabled for LogMiner CDC");
        }
    }

    private void validatePdb() throws SQLException {
        try {
            switchToPdbIfSet(jdbcConnection, pdbName);
        } catch (SQLException e) {
            if (e.getErrorCode() == ORA_CONTAINER_DOES_NOT_EXIST) {
                throw ValidatorUtils.invalidArgument(
                        String.format("Oracle PDB '%s' does not exist", pdbName));
            }
            throw e;
        }
        try (var stmt =
                jdbcConnection.prepareStatement(
                        "SELECT OPEN_MODE FROM V$PDBS WHERE UPPER(NAME) = ?")) {
            stmt.setString(1, pdbName);
            try (var result = stmt.executeQuery()) {
                if (!result.next()) {
                    throw ValidatorUtils.invalidArgument(
                            String.format("Oracle PDB '%s' does not exist", pdbName));
                }
                var openMode = result.getString("OPEN_MODE");
                if (!"READ WRITE".equalsIgnoreCase(openMode)) {
                    throw ValidatorUtils.failedPrecondition(
                            String.format(
                                    "Oracle PDB '%s' must be open READ WRITE, but is '%s'",
                                    pdbName, openMode));
                }
            }
        }
    }

    @Override
    void validateUserPrivilege() {
        try {
            var requiredPrivileges = new HashSet<>(REQUIRED_PRIVILEGES);
            if (pdbName == null) {
                requiredPrivileges.remove("SET CONTAINER");
            }
            var privileges = querySingleColumn("SELECT PRIVILEGE FROM SESSION_PRIVS");
            validateRequiredGrants("privileges", requiredPrivileges, privileges);

            var roles = querySingleColumn("SELECT ROLE FROM SESSION_ROLES");
            validateRequiredGrants("roles", REQUIRED_ROLES, roles);
        } catch (SQLException e) {
            throw ValidatorUtils.internalError(e.getMessage());
        }
    }

    private Set<String> querySingleColumn(String sql, String... parameters) throws SQLException {
        var values = new HashSet<String>();
        try (var stmt = jdbcConnection.prepareStatement(sql)) {
            for (int i = 0; i < parameters.length; i++) {
                stmt.setString(i + 1, parameters[i]);
            }
            try (var result = stmt.executeQuery()) {
                while (result.next()) {
                    values.add(result.getString(1));
                }
            }
        }
        return values;
    }

    private static void validateRequiredGrants(
            String grantType, Set<String> required, Set<String> granted) {
        var missing = new HashSet<>(required);
        missing.removeAll(granted);
        if (!missing.isEmpty()) {
            throw ValidatorUtils.invalidArgument(
                    String.format("Oracle user is missing required %s: %s", grantType, missing));
        }
    }

    @Override
    void validateTable() {
        try {
            switchToPdbIfSet(jdbcConnection, pdbName);
            validateTableExists();
            validateTableSupplementalLogging();
            validateTableSchema();
            validateTablePrimaryKey();
        } catch (SQLException e) {
            throw ValidatorUtils.internalError(e.getMessage());
        }
    }

    private void validateTableSchema() throws SQLException {
        var upstreamColumns = new HashMap<String, ColumnInfo>();
        try (var stmt =
                jdbcConnection.prepareStatement(
                        "SELECT COLUMN_NAME, DATA_TYPE, DATA_PRECISION, DATA_SCALE "
                                + "FROM ALL_TAB_COLS "
                                + "WHERE OWNER = ? AND TABLE_NAME = ? AND HIDDEN_COLUMN = 'NO'")) {
            stmt.setString(1, schemaName);
            stmt.setString(2, tableName);
            try (var result = stmt.executeQuery()) {
                while (result.next()) {
                    upstreamColumns.put(
                            result.getString("COLUMN_NAME"),
                            new ColumnInfo(
                                    result.getString("DATA_TYPE"),
                                    OracleExternalTable.nullableInteger(result, "DATA_PRECISION"),
                                    OracleExternalTable.nullableInteger(result, "DATA_SCALE")));
                }
            }
        }
        for (var columnName : tableSchema.getColumnNames()) {
            if (columnName.startsWith(ValidatorUtils.INTERNAL_COLUMN_PREFIX)) {
                continue;
            }
            var columnInfo = upstreamColumns.get(columnName);
            if (columnInfo == null) {
                throw ValidatorUtils.invalidArgument(
                        "Column '"
                                + columnName
                                + "' not found in the upstream database.\nHint: Oracle stores unquoted column names in uppercase. Use double quotes (\") in RisingWave to preserve the upstream column name.");
            }
            var declaredType = tableSchema.getColumnType(columnName);
            if (OracleExternalTable.oracleTypeToRisingWaveType(columnInfo).getTypeName()
                    != declaredType) {
                throw ValidatorUtils.invalidArgument(
                        "Incompatible data type of column '"
                                + columnName
                                + "': Oracle type "
                                + columnInfo.dataType()
                                + " cannot be declared as "
                                + declaredType);
            }
            if (timePrecisionMode == TemporalPrecisionMode.CONNECT
                    && declaredType == TypeName.TIMESTAMP
                    && columnInfo.scale() != null
                    && columnInfo.scale() > 3
                    && tableSchema.getPrimaryKeys().contains(columnName)) {
                throw ValidatorUtils.invalidArgument(
                        "Primary key column '"
                                + columnName
                                + "' of Oracle type "
                                + columnInfo.dataType()
                                + " cannot be captured with 'debezium.time.precision.mode' = 'connect', which truncates timestamps to milliseconds.\nHint: Remove 'debezium.time.precision.mode' to use the default 'microseconds'.");
            }
        }
    }

    private void validateTablePrimaryKey() throws SQLException {
        var pkFields =
                OracleExternalTable.discoverPrimaryKeys(jdbcConnection, schemaName, tableName);
        primaryKeyCheck(tableSchema, pkFields);
        try (var stmt =
                jdbcConnection.prepareStatement(
                        "SELECT ix.INDEX_NAME, ix.STATUS, ix.VISIBILITY FROM ALL_CONSTRAINTS cons "
                                + "JOIN ALL_INDEXES ix ON ix.OWNER = cons.INDEX_OWNER "
                                + "AND ix.INDEX_NAME = cons.INDEX_NAME "
                                + "WHERE cons.OWNER = ? AND cons.TABLE_NAME = ? "
                                + "AND cons.CONSTRAINT_TYPE = 'P' AND cons.STATUS = 'ENABLED'")) {
            stmt.setString(1, schemaName);
            stmt.setString(2, tableName);
            try (var result = stmt.executeQuery()) {
                while (result.next()) {
                    var status = result.getString("STATUS");
                    if (!("VALID".equals(status) || "N/A".equals(status))
                            || !"VISIBLE".equals(result.getString("VISIBILITY"))) {
                        throw ValidatorUtils.invalidArgument(
                                String.format(
                                        "The index '%s' enforcing the primary key of Oracle table '%s.%s' must be valid and visible, so CDC backfill can read the table in primary-key order through it.",
                                        result.getString("INDEX_NAME"), schemaName, tableName));
                    }
                }
            }
        }
    }

    private static void primaryKeyCheck(TableSchema sourceSchema, List<String> pkFields) {
        if (sourceSchema.getPrimaryKeys().size() != pkFields.size()) {
            throw ValidatorUtils.invalidArgument(
                    "Primary key mismatch: the SQL schema defines "
                            + sourceSchema.getPrimaryKeys().size()
                            + " primary key columns, but the source table in Oracle has "
                            + pkFields.size()
                            + " columns.");
        }
        for (var colName : sourceSchema.getPrimaryKeys()) {
            if (!pkFields.contains(colName)) {
                throw ValidatorUtils.invalidArgument(
                        "Primary key mismatch: The primary key list of the source table in Oracle does not contain '"
                                + colName
                                + "'.\nHint: Oracle stores unquoted column names in uppercase. Use double quotes (\") in RisingWave to preserve the upstream column name.");
            }
        }
        if (!sourceSchema.getPrimaryKeys().equals(pkFields)) {
            throw ValidatorUtils.invalidArgument(
                    "Primary key order mismatch: the SQL schema declares the primary key as "
                            + sourceSchema.getPrimaryKeys()
                            + ", but the index enforcing the Oracle primary key orders it as "
                            + pkFields
                            + ". Declare the primary key columns in that order, so CDC backfill can read the table in primary-key order through the index.");
        }
    }

    static void switchToPdbIfSet(Connection connection, String pdbName) throws SQLException {
        if (pdbName == null) {
            return;
        }
        try (var stmt = connection.createStatement()) {
            stmt.execute("ALTER SESSION SET CONTAINER = " + quoteIdentifier(pdbName));
        }
    }

    private void validateTableExists() throws SQLException {
        validateTableExists(schemaName, tableName, "Oracle table");
    }

    private void validateTableExists(String owner, String table, String description)
            throws SQLException {
        try (var stmt =
                jdbcConnection.prepareStatement(
                        "SELECT COUNT(*) FROM ALL_TABLES WHERE OWNER = ? AND TABLE_NAME = ?")) {
            stmt.setString(1, owner);
            stmt.setString(2, table);
            try (var result = stmt.executeQuery()) {
                result.next();
                if (result.getInt(1) == 0) {
                    throw ValidatorUtils.invalidArgument(
                            String.format(
                                    "%s '%s.%s' does not exist in %s",
                                    description, owner, table, databaseDescription));
                }
            }
        }
    }

    void validateHeartbeatTable(OracleHeartbeatTable heartbeatTable) {
        try {
            switchToPdbIfSet(jdbcConnection, pdbName);
            var sessionUser = querySessionUser();
            validateHeartbeatSchemaExists(heartbeatTable, sessionUser);
            if (autoInitializeHeartbeatTable) {
                tryInitializeHeartbeatTable(heartbeatTable, sessionUser);
            } else {
                validateHeartbeatTableExists(heartbeatTable, sessionUser);
                validateHeartbeatTableIsPermanent(heartbeatTable, sessionUser);
                validateHeartbeatColumns(heartbeatTable, sessionUser);
                validateHeartbeatPrimaryKey(heartbeatTable, sessionUser);
                validateHeartbeatTableHasRow(heartbeatTable, sessionUser);
            }
            validateHeartbeatUpdatePrivilege(heartbeatTable, sessionUser);
        } catch (SQLException e) {
            throw ValidatorUtils.internalError(e.getMessage());
        }
    }

    private String querySessionUser() throws SQLException {
        return querySingleColumn("SELECT SYS_CONTEXT('USERENV', 'SESSION_USER') FROM DUAL")
                .iterator()
                .next();
    }

    private void validateHeartbeatSchemaExists(
            OracleHeartbeatTable heartbeatTable, String sessionUser) throws SQLException {
        try (var stmt =
                jdbcConnection.prepareStatement(
                        "SELECT COUNT(*) FROM ALL_USERS WHERE USERNAME = ?")) {
            stmt.setString(1, heartbeatTable.owner());
            try (var result = stmt.executeQuery()) {
                result.next();
                if (result.getInt(1) == 0) {
                    throw ValidatorUtils.invalidArgument(
                            String.format(
                                    "Oracle schema '%s' does not exist in %s. Have a DBA "
                                            + "create the user/schema or choose an existing schema. "
                                            + "After the schema exists, have a DBA run:\n%s",
                                    heartbeatTable.owner(),
                                    databaseDescription,
                                    heartbeatTable.manualSetupSql(
                                            pdbName,
                                            sessionUser,
                                            OracleHeartbeatTable.ManualSetup.TABLE_AND_SEED_ROW)));
                }
            }
        }
    }

    private boolean heartbeatTableExists(OracleHeartbeatTable heartbeatTable) throws SQLException {
        try (var stmt =
                jdbcConnection.prepareStatement(
                        "SELECT COUNT(*) FROM ALL_TABLES WHERE OWNER = ? AND TABLE_NAME = ?")) {
            stmt.setString(1, heartbeatTable.owner());
            stmt.setString(2, heartbeatTable.table());
            try (var result = stmt.executeQuery()) {
                result.next();
                return result.getInt(1) != 0;
            }
        }
    }

    private Set<String> heartbeatObjectTypes(OracleHeartbeatTable heartbeatTable)
            throws SQLException {
        return querySingleColumn(
                "SELECT OBJECT_TYPE FROM ALL_OBJECTS WHERE OWNER = ? AND OBJECT_NAME = ?",
                heartbeatTable.owner(),
                heartbeatTable.table());
    }

    private void validateHeartbeatTableExists(
            OracleHeartbeatTable heartbeatTable, String sessionUser) throws SQLException {
        if (heartbeatTableExists(heartbeatTable)) {
            return;
        }
        var objectTypes = heartbeatObjectTypes(heartbeatTable);
        if (!objectTypes.isEmpty()) {
            throw incompatibleHeartbeatObject(heartbeatTable, objectTypes, sessionUser);
        }
        throw ValidatorUtils.invalidArgument(
                String.format(
                        "Oracle heartbeat table '%s' does not exist in %s. Have a DBA run:\n%s",
                        heartbeatTable.qualifiedName(),
                        databaseDescription,
                        heartbeatTable.manualSetupSql(
                                pdbName,
                                sessionUser,
                                OracleHeartbeatTable.ManualSetup.TABLE_AND_SEED_ROW)));
    }

    private void validateHeartbeatTableIsPermanent(
            OracleHeartbeatTable heartbeatTable, String sessionUser) throws SQLException {
        try (var stmt =
                jdbcConnection.prepareStatement(
                        "SELECT COUNT(*) FROM ALL_TABLES "
                                + "WHERE OWNER = ? AND TABLE_NAME = ? AND TEMPORARY = 'Y'")) {
            stmt.setString(1, heartbeatTable.owner());
            stmt.setString(2, heartbeatTable.table());
            try (var result = stmt.executeQuery()) {
                result.next();
                if (result.getInt(1) != 0) {
                    throw ValidatorUtils.invalidArgument(
                            String.format(
                                    "Oracle heartbeat table '%s' must be a permanent table, but "
                                            + "it is a global temporary table%s",
                                    heartbeatTable.qualifiedName(),
                                    incompatibleHeartbeatTableHint(heartbeatTable, sessionUser)));
                }
            }
        }
    }

    private void tryInitializeHeartbeatTable(
            OracleHeartbeatTable heartbeatTable, String sessionUser) throws SQLException {
        if (!heartbeatTableExists(heartbeatTable)) {
            SQLException createError = null;
            try {
                executeInitializationStatement(heartbeatTable.createTableSql());
            } catch (SQLException e) {
                createError = e;
            }
            if (!heartbeatTableExists(heartbeatTable)) {
                var objectTypes = heartbeatObjectTypes(heartbeatTable);
                if (!objectTypes.isEmpty()) {
                    throw incompatibleHeartbeatObject(heartbeatTable, objectTypes, sessionUser);
                }
                throw initializationFailure(
                        "create",
                        heartbeatTable,
                        createError,
                        heartbeatTable.manualSetupSql(
                                pdbName,
                                sessionUser,
                                OracleHeartbeatTable.ManualSetup.TABLE_AND_SEED_ROW));
            }
        }

        // Never seed a table until its existing structure has been validated.
        validateHeartbeatTableIsPermanent(heartbeatTable, sessionUser);
        validateHeartbeatColumns(heartbeatTable, sessionUser);
        validateHeartbeatPrimaryKey(heartbeatTable, sessionUser);
        if (!heartbeatRowExists(heartbeatTable)) {
            SQLException seedError = null;
            try {
                executeInitializationStatement(heartbeatTable.insertSeedRowSql());
                if (!jdbcConnection.getAutoCommit()) {
                    jdbcConnection.commit();
                }
            } catch (SQLException e) {
                seedError = e;
                if (!jdbcConnection.getAutoCommit()) {
                    try {
                        jdbcConnection.rollback();
                    } catch (SQLException rollbackError) {
                        e.addSuppressed(rollbackError);
                    }
                }
            }
            if (!heartbeatRowExists(heartbeatTable)) {
                throw initializationFailure(
                        "insert the seed row into",
                        heartbeatTable,
                        seedError,
                        heartbeatTable.manualSetupSql(
                                pdbName, sessionUser, OracleHeartbeatTable.ManualSetup.SEED_ROW));
            }
        }
    }

    private void executeInitializationStatement(String sql) throws SQLException {
        try (var stmt = jdbcConnection.createStatement()) {
            stmt.setQueryTimeout(INITIALIZATION_TIMEOUT_SECONDS);
            stmt.executeUpdate(sql);
        }
    }

    private RuntimeException initializationFailure(
            String operation,
            OracleHeartbeatTable heartbeatTable,
            SQLException error,
            String setupSql) {
        // A null error means the statement succeeded, but the follow-up check still cannot see
        // its result, for example because a trigger or row-level security policy hides the row.
        var cause =
                error == null
                        ? "the result is not visible to the connector user"
                        : String.format(
                                "Oracle error %d: %s", error.getErrorCode(), error.getMessage());
        return ValidatorUtils.failedPrecondition(
                String.format(
                        "Failed to %s Oracle heartbeat table '%s' in %s "
                                + "(%s). A DBA can prepare it with:\n%s",
                        operation,
                        heartbeatTable.qualifiedName(),
                        databaseDescription,
                        cause,
                        setupSql));
    }

    private RuntimeException incompatibleHeartbeatObject(
            OracleHeartbeatTable heartbeatTable, Set<String> objectTypes, String sessionUser) {
        return ValidatorUtils.invalidArgument(
                String.format(
                        "Oracle object '%s' already exists in %s with type(s) %s, but a "
                                + "heartbeat table is required%s",
                        heartbeatTable.qualifiedName(),
                        databaseDescription,
                        objectTypes,
                        incompatibleHeartbeatTableHint(heartbeatTable, sessionUser)));
    }

    private String incompatibleHeartbeatTableHint(
            OracleHeartbeatTable heartbeatTable, String sessionUser) {
        return String.format(
                ". RisingWave will not modify the existing object. Choose another "
                        + "'heartbeat.table.name' or have a DBA resolve it. After resolving it, "
                        + "have a DBA run:\n%s",
                heartbeatTable.manualSetupSql(
                        pdbName, sessionUser, OracleHeartbeatTable.ManualSetup.TABLE_AND_SEED_ROW));
    }

    private void validateHeartbeatColumns(OracleHeartbeatTable heartbeatTable, String sessionUser)
            throws SQLException {
        try (var stmt =
                jdbcConnection.prepareStatement(
                        "SELECT COLUMN_NAME, DATA_TYPE FROM ALL_TAB_COLUMNS "
                                + "WHERE OWNER = ? AND TABLE_NAME = ? AND COLUMN_NAME IN (?, ?)")) {
            stmt.setString(1, heartbeatTable.owner());
            stmt.setString(2, heartbeatTable.table());
            stmt.setString(3, OracleHeartbeatTable.ID_COLUMN);
            stmt.setString(4, OracleHeartbeatTable.HEARTBEAT_COLUMN);
            try (var result = stmt.executeQuery()) {
                var columns = new HashSet<String>();
                while (result.next()) {
                    if ("NUMBER".equalsIgnoreCase(result.getString("DATA_TYPE"))) {
                        columns.add(result.getString("COLUMN_NAME"));
                    }
                }
                if (!columns.containsAll(
                        Set.of(
                                OracleHeartbeatTable.ID_COLUMN,
                                OracleHeartbeatTable.HEARTBEAT_COLUMN))) {
                    throw ValidatorUtils.invalidArgument(
                            String.format(
                                    "Oracle heartbeat table '%s' must contain NUMBER columns "
                                            + "named '%s' and '%s'%s",
                                    heartbeatTable.qualifiedName(),
                                    OracleHeartbeatTable.ID_COLUMN,
                                    OracleHeartbeatTable.HEARTBEAT_COLUMN,
                                    incompatibleHeartbeatTableHint(heartbeatTable, sessionUser)));
                }
            }
        }
        try (var stmt =
                jdbcConnection.prepareStatement(
                        "SELECT COUNT(*) FROM ALL_TAB_COLS "
                                + "WHERE OWNER = ? AND TABLE_NAME = ? AND COLUMN_NAME = ? "
                                + "AND VIRTUAL_COLUMN = 'YES'")) {
            stmt.setString(1, heartbeatTable.owner());
            stmt.setString(2, heartbeatTable.table());
            stmt.setString(3, OracleHeartbeatTable.HEARTBEAT_COLUMN);
            try (var result = stmt.executeQuery()) {
                result.next();
                if (result.getInt(1) != 0) {
                    throw ValidatorUtils.invalidArgument(
                            String.format(
                                    "Oracle heartbeat table '%s' column '%s' must be a regular "
                                            + "column, but it is a virtual column%s",
                                    heartbeatTable.qualifiedName(),
                                    OracleHeartbeatTable.HEARTBEAT_COLUMN,
                                    incompatibleHeartbeatTableHint(heartbeatTable, sessionUser)));
                }
            }
        }
    }

    private void validateHeartbeatPrimaryKey(
            OracleHeartbeatTable heartbeatTable, String sessionUser) throws SQLException {
        try (var stmt =
                jdbcConnection.prepareStatement(
                        "SELECT COUNT(*) FROM ("
                                + "SELECT C.CONSTRAINT_NAME FROM ALL_CONSTRAINTS C "
                                + "JOIN ALL_CONS_COLUMNS CC "
                                + "ON C.OWNER = CC.OWNER AND C.CONSTRAINT_NAME = CC.CONSTRAINT_NAME "
                                + "WHERE C.OWNER = ? AND C.TABLE_NAME = ? AND C.CONSTRAINT_TYPE = 'P' "
                                + "AND C.STATUS = 'ENABLED' AND C.VALIDATED = 'VALIDATED' "
                                + "AND C.DEFERRABLE = 'NOT DEFERRABLE' "
                                + "GROUP BY C.CONSTRAINT_NAME "
                                + "HAVING COUNT(*) = 1 AND MAX(CC.COLUMN_NAME) = ?)")) {
            stmt.setString(1, heartbeatTable.owner());
            stmt.setString(2, heartbeatTable.table());
            stmt.setString(3, OracleHeartbeatTable.ID_COLUMN);
            try (var result = stmt.executeQuery()) {
                result.next();
                if (result.getInt(1) == 0) {
                    throw ValidatorUtils.invalidArgument(
                            String.format(
                                    "Oracle heartbeat table '%s' must use '%s' as its "
                                            + "single-column primary key, enabled, validated, "
                                            + "and not deferrable%s",
                                    heartbeatTable.qualifiedName(),
                                    OracleHeartbeatTable.ID_COLUMN,
                                    incompatibleHeartbeatTableHint(heartbeatTable, sessionUser)));
                }
            }
        }
    }

    private boolean heartbeatRowExists(OracleHeartbeatTable heartbeatTable) throws SQLException {
        var sql =
                String.format(
                        "SELECT 1 FROM %s WHERE %s = 1",
                        heartbeatTable.qualifiedName(), OracleHeartbeatTable.ID_COLUMN);
        try (var stmt = jdbcConnection.createStatement();
                var result = stmt.executeQuery(sql)) {
            return result.next();
        }
    }

    private void validateHeartbeatTableHasRow(
            OracleHeartbeatTable heartbeatTable, String sessionUser) throws SQLException {
        if (!heartbeatRowExists(heartbeatTable)) {
            throw ValidatorUtils.invalidArgument(
                    String.format(
                            "Oracle heartbeat table '%s' must contain a row with %s = 1. Have a DBA run:\n%s",
                            heartbeatTable.qualifiedName(),
                            OracleHeartbeatTable.ID_COLUMN,
                            heartbeatTable.manualSetupSql(
                                    pdbName,
                                    sessionUser,
                                    OracleHeartbeatTable.ManualSetup.SEED_ROW)));
        }
    }

    private void validateHeartbeatUpdatePrivilege(
            OracleHeartbeatTable heartbeatTable, String sessionUser) throws SQLException {
        var sessionPrivileges = querySingleColumn("SELECT PRIVILEGE FROM SESSION_PRIVS");
        var sessionRoles = querySingleColumn("SELECT ROLE FROM SESSION_ROLES");
        var updateGrantees =
                querySingleColumn(
                        "SELECT GRANTEE FROM ALL_TAB_PRIVS "
                                + "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND PRIVILEGE = 'UPDATE' "
                                + "UNION SELECT GRANTEE FROM ALL_COL_PRIVS "
                                + "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ? "
                                + "AND PRIVILEGE = 'UPDATE'",
                        heartbeatTable.owner(),
                        heartbeatTable.table(),
                        heartbeatTable.owner(),
                        heartbeatTable.table(),
                        OracleHeartbeatTable.HEARTBEAT_COLUMN);

        if (!hasHeartbeatUpdatePrivilege(
                sessionUser,
                heartbeatTable.owner(),
                sessionPrivileges,
                sessionRoles,
                updateGrantees)) {
            throw ValidatorUtils.invalidArgument(
                    String.format(
                            "Oracle user '%s' needs UPDATE permission on heartbeat table '%s'. "
                                    + "A DBA can grant access with:\n%s",
                            sessionUser,
                            heartbeatTable.qualifiedName(),
                            heartbeatTable.manualSetupSql(
                                    pdbName,
                                    sessionUser,
                                    OracleHeartbeatTable.ManualSetup.ACCESS_GRANTS)));
        }
    }

    private static boolean hasHeartbeatUpdatePrivilege(
            String sessionUser,
            String owner,
            Set<String> sessionPrivileges,
            Set<String> sessionRoles,
            Set<String> updateGrantees) {
        // In Oracle, each user owns a schema with the same name. The table owner can update
        // its tables without an explicit UPDATE grant, so it need not appear in updateGrantees.
        if (owner.equals(sessionUser)
                || sessionPrivileges.contains("UPDATE ANY TABLE")
                || updateGrantees.contains(sessionUser)
                || updateGrantees.contains("PUBLIC")) {
            return true;
        }
        return sessionRoles.stream().anyMatch(updateGrantees::contains);
    }

    private void validateTableSupplementalLogging() throws SQLException {
        // ALL logging can cover every PDB in the container database (CDB), or just one PDB.
        // validateTable() has switched this connection to the target PDB. Check both the CDB-wide
        // flag (V$DATABASE) and this PDB's flag (DBA_SUPPLEMENTAL_LOGGING): a CDB-wide NO does not
        // rule out PDB-only ALL logging. If either is YES, the table is already covered and does
        // not need its own ALL log group.
        var databaseLogging =
                querySingleColumn(
                        "SELECT SUPPLEMENTAL_LOG_DATA_ALL FROM V$DATABASE "
                                + "UNION ALL SELECT ALL_COLUMN FROM DBA_SUPPLEMENTAL_LOGGING");
        if (databaseLogging.contains("YES")) {
            return;
        }

        // PK-only and user-defined groups do not guarantee all-column before images. Require
        // Oracle's unconditional ALL group rather than accepting an arbitrary log group.
        try (var stmt =
                jdbcConnection.prepareStatement(
                        "SELECT COUNT(*) FROM ALL_LOG_GROUPS "
                                + "WHERE OWNER = ? AND TABLE_NAME = ? "
                                + "AND LOG_GROUP_TYPE = 'ALL COLUMN LOGGING' AND ALWAYS = 'ALWAYS'")) {
            stmt.setString(1, schemaName);
            stmt.setString(2, tableName);
            try (var result = stmt.executeQuery()) {
                result.next();
                if (result.getInt(1) == 0) {
                    throw ValidatorUtils.failedPrecondition(
                            String.format(
                                    "Oracle all-column supplemental logging must be enabled on table "
                                            + "'%s.%s' with ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS, "
                                            + "or at the database/PDB level",
                                    schemaName, tableName));
                }
            }
        }
    }

    static String normalizeIdentifierInConfigOption(String optionName, String value) {
        return normalizeIdentifierInConfigOption(optionName, value, false);
    }

    static String normalizeIdentifierInConfigOption(
            String optionName, String value, boolean isNullable) {
        if (value == null || value.isEmpty()) {
            if (isNullable) {
                return null;
            }
            throw ValidatorUtils.invalidArgument("'" + optionName + "' is required");
        }
        if (value.startsWith("\"") && value.endsWith("\"")) {
            throw ValidatorUtils.invalidArgument("'" + optionName + "' must not be quoted");
        }
        return value.toUpperCase(Locale.ROOT);
    }

    static String quoteIdentifier(String identifier) {
        return '"' + identifier.replace("\"", "\"\"") + '"';
    }

    @Override
    boolean isCdcSourceJob() {
        return isCdcSourceJob;
    }

    @Override
    public void close() throws SQLException {
        jdbcConnection.close();
    }
}
