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

import com.risingwave.connector.api.source.SourceTypeE;
import com.risingwave.proto.ConnectorServiceProto.GetEventStreamRequest;
import io.debezium.connector.postgresql.PostgresOffsetContext;
import io.debezium.connector.postgresql.SourceInfo;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Map;
import java.util.Optional;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PostgresCdcSource extends CdcSource {
    private static final Logger LOG = LoggerFactory.getLogger(PostgresCdcSource.class);

    PostgresCdcSource(GetEventStreamRequest request) {
        super(request);
    }

    @Override
    public SourceTypeE getSourceType() {
        return SourceTypeE.POSTGRES;
    }

    @Override
    protected DbzConnectorConfig createConfig(GetEventStreamRequest request) {
        return new PostgresDbzConnectorConfig(request);
    }

    @Override
    public boolean shouldForwardHeartbeat(Map<String, ?> offset) {
        // Before decoding its first record, Debezium initializes a standby's LSN from
        // pg_last_wal_receive_lsn(). Resuming there can skip transactions still waiting for
        // replay. Keep the slot's start position until we have a processed LSN. A primary
        // assigns an XID when reading its initial position, so its heartbeats are unchanged.
        return offset.get(PostgresOffsetContext.LAST_COMPLETELY_PROCESSED_LSN_KEY) != null
                || offset.get(SourceInfo.TXID_KEY) != null;
    }

    record PublicationStatus(boolean exists, boolean standby, boolean publishesAllDml) {}

    // The reader also checks the publication on restart, when the endpoint may have changed.
    static PublicationStatus checkPublication(Connection connection, String pubName)
            throws SQLException {
        try (var stmt =
                connection.prepareStatement(ValidatorUtils.getSql("postgres.publication_status"))) {
            stmt.setString(1, pubName);
            try (var res = stmt.executeQuery()) {
                res.next();
                // The scalar subquery returns NULL only when the publication is absent.
                Boolean publishesAllDml = res.getObject("publishes_all_dml", Boolean.class);
                var status =
                        new PublicationStatus(
                                publishesAllDml != null,
                                res.getBoolean("standby"),
                                Boolean.TRUE.equals(publishesAllDml));
                if (status.standby()) {
                    if (connection.getMetaData().getDatabaseMajorVersion() < 16) {
                        throw ValidatorUtils.failedPrecondition(
                                "Postgres CDC on a physical standby requires PostgreSQL 16 or later.");
                    }
                    if (!status.exists()) {
                        throw ValidatorUtils.invalidArgument(
                                "Publication '"
                                        + pubName
                                        + "' does not exist on the standby. "
                                        + "Create the publication on the primary, set publication.name to its name, and wait for replication.");
                    }
                }
                return status;
            }
        }
    }

    /**
     * Creates the publication named in the WITH options if it does not exist, unless the options
     * disable automatic creation. Validation of a shared source and the reader, before the Debezium
     * engine starts, both call it.
     */
    public static void createPublication(PostgresDbzConnectorConfig config) throws SQLException {
        var pubName = config.getPubName();
        if (!config.isPubAutoCreate()) {
            LOG.info(
                    "Postgres publication auto creation is disabled, skip creation for publication {}.",
                    pubName);
            return;
        }

        try (var jdbcConnection =
                DriverManager.getConnection(
                        config.getJdbcUrl(), config.getUser(), config.getPassword())) {
            if (!checkPublication(jdbcConnection, pubName).exists()) {
                var schemaName = config.getSchemaName();
                var tableName = config.getTableName();
                Optional<String> schemaTableName;
                if (StringUtils.isBlank(schemaName) || StringUtils.isBlank(tableName)) {
                    schemaTableName = Optional.empty();
                } else {
                    schemaTableName =
                            Optional.of(
                                    quoteIdentifier(schemaName) + "." + quoteIdentifier(tableName));
                }

                String withClause = "";
                try {
                    // Always create with `WITH ( publish_via_partition_root = true )` to ensure the
                    // CDC of partitioned tables can work correctly.
                    // `publish_via_partition_root` is not supported before v13. Luckily, before
                    // v13, user cannot add a partitioned table into a publication either.
                    if (jdbcConnection.getMetaData().getDatabaseMajorVersion() >= 13) {
                        withClause = " WITH ( publish_via_partition_root = true )";
                    }
                } catch (SQLException e) {
                    throw ValidatorUtils.internalError(e.getMessage());
                }

                // create the publication if it doesn't exist
                String createPublicationSql;
                if (schemaTableName.isPresent()) {
                    createPublicationSql =
                            String.format(
                                    "CREATE PUBLICATION %s FOR TABLE %s%s;",
                                    quoteIdentifier(pubName), schemaTableName.get(), withClause);
                } else {
                    createPublicationSql =
                            String.format(
                                    "CREATE PUBLICATION %s%s;",
                                    quoteIdentifier(pubName), withClause);
                }
                try (var stmt = jdbcConnection.createStatement()) {
                    LOG.info(
                            "Publication '{}' doesn't exist, created publication with statement: {}",
                            pubName,
                            createPublicationSql);
                    stmt.execute(createPublicationSql);
                }
            }
        }
    }

    private static String quoteIdentifier(String identifier) {
        return "\"" + identifier + "\"";
    }
}
