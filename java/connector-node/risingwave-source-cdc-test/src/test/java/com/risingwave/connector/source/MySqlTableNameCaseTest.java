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

package com.risingwave.connector.source;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertThrows;

import com.risingwave.proto.ConnectorServiceProto.SourceType;
import com.risingwave.proto.ConnectorServiceProto.TableSchema;
import com.risingwave.proto.ConnectorServiceProto.ValidateSourceRequest;
import com.risingwave.proto.Data;
import com.risingwave.proto.PlanCommon;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.Test;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.containers.MariaDBContainer;
import org.testcontainers.containers.MySQLContainer;

public class MySqlTableNameCaseTest {
    @Test
    public void mysqlSharedTableRequiresCatalogSpelling() throws Exception {
        try (var mysql =
                new MySQLContainer<>("mysql:8.0")
                        .withUsername("root")
                        .withCommand("--lower-case-table-names=1")) {
            checkCatalogSpelling(mysql, SourceType.MYSQL);
        }
    }

    @Test
    public void mariaDbSharedTableRequiresCatalogSpelling() throws Exception {
        try (var maria =
                new MariaDBContainer<>("mariadb:11.4")
                        .withUsername("root")
                        .withCommand(
                                "--lower-case-table-names=1",
                                "--log-bin=mariadb-bin",
                                "--binlog-format=ROW",
                                "--binlog-legacy-event-pos=ON")) {
            checkCatalogSpelling(maria, SourceType.MARIADB);
        }
    }

    private static void checkCatalogSpelling(JdbcDatabaseContainer<?> database, SourceType type)
            throws Exception {
        database.withDatabaseName("case_db");
        database.start();
        try (var connection = database.createConnection("");
                var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE Orders (id INT PRIMARY KEY)");
        }

        var id =
                PlanCommon.ColumnDesc.newBuilder()
                        .setName("id")
                        .setColumnType(
                                Data.DataType.newBuilder()
                                        .setTypeName(Data.DataType.TypeName.INT32));
        var request =
                ValidateSourceRequest.newBuilder()
                        .setSourceType(type)
                        .setIsBackfillTable(true)
                        .setTableSchema(TableSchema.newBuilder().addColumns(id).addPkIndices(0))
                        .putProperties("hostname", database.getHost())
                        .putProperties("port", database.getMappedPort(3306).toString())
                        .putProperties("username", database.getUsername())
                        .putProperties("password", database.getPassword())
                        .putProperties("server.id", "1")
                        .putProperties("database.name", database.getDatabaseName())
                        .putProperties("table.name", "Orders")
                        .build();

        // Mode 1 resolves both spellings, but only the lowercase name matches the CDC events.
        var error =
                assertThrows(
                        StatusRuntimeException.class,
                        () -> SourceValidateHandler.validateSource(request));
        assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(error.getMessage()).contains("Use the exact table name 'case_db.orders'");
        SourceValidateHandler.validateSource(
                request.toBuilder().putProperties("table.name", "orders").build());
    }
}
