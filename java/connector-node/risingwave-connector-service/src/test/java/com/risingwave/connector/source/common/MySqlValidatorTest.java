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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.List;
import org.junit.Test;

public class MySqlValidatorTest {
    @Test
    public void testSharedTableNameMustMatchCatalog() {
        for (var database : List.of("MySQL", "MariaDB")) {
            MySqlValidator.checkTableName(database, true, "case_db", "Orders", "case_db", "Orders");
            assertTableNameMismatch(database, "Orders", "orders");
            // lower_case_table_names=2 preserves the original spelling.
            assertTableNameMismatch(database, "orders", "Orders");
        }
    }

    private static void assertTableNameMismatch(String database, String requested, String catalog) {
        var error =
                assertThrows(
                        StatusRuntimeException.class,
                        () ->
                                MySqlValidator.checkTableName(
                                        database, true, "case_db", requested, "case_db", catalog));
        assertEquals(Status.Code.INVALID_ARGUMENT, error.getStatus().getCode());
        assertTrue(error.getMessage().contains(database + " table 'case_db." + requested + "'"));
        assertTrue(
                error.getMessage().contains("Use the exact table name 'case_db." + catalog + "'"));
        assertFalse(error.getMessage().contains("database.name"));
    }

    @Test
    public void testDatabaseMismatchSuggestsCreatingNewSource() {
        var error =
                assertThrows(
                        StatusRuntimeException.class,
                        () ->
                                MySqlValidator.checkTableName(
                                        "MySQL", true, "Case_DB", "orders", "case_db", "orders"));
        assertEquals(Status.Code.INVALID_ARGUMENT, error.getStatus().getCode());
        assertTrue(error.getMessage().contains("Use the exact table name 'case_db.orders'"));
        assertTrue(
                error.getMessage()
                        .contains("Create a new source with 'case_db' in 'database.name'"));
        assertTrue(error.getMessage().contains("ALTER SOURCE cannot change this property"));
    }

    @Test
    public void testLegacyDedicatedSourceAllowsCatalogCaseMismatch() {
        MySqlValidator.checkTableName("MySQL", false, "Case_DB", "Orders", "case_db", "orders");
    }

    @Test
    public void testPrimaryKeyMismatch() {
        for (var upstream :
                List.of(
                        List.<String>of(),
                        List.of("tenant", "id"),
                        List.of("id"),
                        List.of("id", "tenant", "extra"),
                        List.of("id", "other"))) {
            var error =
                    assertThrows(
                            StatusRuntimeException.class,
                            () ->
                                    MySqlValidator.primaryKeyCheck(
                                            List.of("id", "tenant"), upstream));
            assertEquals(Status.Code.INVALID_ARGUMENT, error.getStatus().getCode());
        }
    }

    @Test
    public void testEmptyPrimaryKeysAreRejected() {
        assertThrows(
                StatusRuntimeException.class,
                () -> MySqlValidator.primaryKeyCheck(List.of(), List.of()));
    }

    @Test
    public void testBinlogMonitorSatisfiesReplicationClient() {
        assertTrue(
                MySqlValidator.isPrivilegeGranted(
                        "REPLICATION CLIENT",
                        "GRANT SELECT, REPLICATION SLAVE, BINLOG MONITOR ON *.* TO `rw`@`%`"));
    }

    @Test
    public void testOtherPrivilegesDoNotSatisfyReplicationClient() {
        assertFalse(
                MySqlValidator.isPrivilegeGranted(
                        "REPLICATION CLIENT",
                        "GRANT SELECT, REPLICATION SLAVE ON *.* TO `rw`@`%`"));
    }
}
