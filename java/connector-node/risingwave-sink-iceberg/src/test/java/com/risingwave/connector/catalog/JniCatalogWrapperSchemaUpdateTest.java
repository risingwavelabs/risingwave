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

package com.risingwave.connector.catalog;

import static org.junit.Assert.assertEquals;

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.types.Types;
import org.junit.Test;

public class JniCatalogWrapperSchemaUpdateTest {
    private static final Types.NestedField ID =
            Types.NestedField.required(1, "id", Types.IntegerType.get());
    private static final Types.NestedField VALUE =
            Types.NestedField.optional(2, "v", Types.IntegerType.get());
    private static final Types.NestedField TAG =
            Types.NestedField.optional(3, "tag", Types.IntegerType.get());

    private static String schemaUpdate(TableIdentifier table, int baseSchemaId, Schema schema)
            throws Exception {
        UpdateTableRequest request =
                UpdateTableRequest.create(
                        table,
                        List.of(new UpdateRequirement.AssertCurrentSchemaID(baseSchemaId)),
                        List.of(
                                new MetadataUpdate.AddSchema(schema),
                                new MetadataUpdate.SetCurrentSchema(-1)));
        return RESTObjectMapper.mapper().writeValueAsString(request);
    }

    @Test
    public void testSchemaUpdateReusesExistingSchema() throws Exception {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Map.of());
        catalog.createNamespace(Namespace.of("ns"));
        TableIdentifier table = TableIdentifier.of("ns", "t");
        catalog.createTable(table, new Schema(List.of(ID, VALUE), Set.of(1)));
        JniCatalogWrapper wrapper = new JniCatalogWrapper(catalog);

        wrapper.updateTable(schemaUpdate(table, 0, new Schema(List.of(ID, VALUE, TAG), Set.of(1))));
        assertEquals(1, catalog.loadTable(table).schema().schemaId());

        // Dropping the added column produces a schema identical to schema 0.
        wrapper.updateTable(schemaUpdate(table, 1, new Schema(List.of(ID, VALUE), Set.of(1))));
        assertEquals(0, catalog.loadTable(table).schema().schemaId());
        assertEquals(2, catalog.loadTable(table).schemas().size());
    }
}
