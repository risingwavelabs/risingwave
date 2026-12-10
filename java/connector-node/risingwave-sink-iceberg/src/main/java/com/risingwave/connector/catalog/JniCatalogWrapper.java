/*
 * Copyright 2024 RisingWave Labs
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

import static com.google.common.base.Preconditions.checkArgument;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.CatalogHandlers;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.GetNamespaceResponse;
import org.apache.iceberg.rest.responses.ListNamespacesResponse;
import org.apache.iceberg.rest.responses.ListTablesResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;

/** This class provide jni interface to iceberg catalog. */
public class JniCatalogWrapper {
    private final Catalog catalog;

    JniCatalogWrapper(Catalog catalog) {
        this.catalog = Objects.requireNonNull(catalog, "Catalog can't be null!");
    }

    private static Namespace parseNamespace(String namespaceStr) {
        if (namespaceStr == null || namespaceStr.isEmpty()) {
            return Namespace.empty();
        } else {
            String[] levels = namespaceStr.split("\\.", -1);
            for (String level : levels) {
                checkArgument(!level.isEmpty(), "Invalid namespace: " + namespaceStr);
            }
            return Namespace.of(levels);
        }
    }

    /**
     * Load table through this prox.
     *
     * @param tableIdentifier Table identifier.
     * @return Response serialized using json.
     * @throws Exception
     */
    public String loadTable(String tableIdentifier) throws Exception {
        TableIdentifier id = TableIdentifier.parse(tableIdentifier);
        LoadTableResponse resp = CatalogHandlers.loadTable(catalog, id);
        return RESTObjectMapper.mapper().writer().writeValueAsString(resp);
    }

    /**
     * Update table through this prox.
     *
     * @param updateTableRequest Request serialized using json.
     * @return Response serialized using json.
     * @throws Exception
     */
    public String updateTable(String updateTableRequest) throws Exception {
        UpdateTableRequest req =
                RESTObjectMapper.mapper().readValue(updateTableRequest, UpdateTableRequest.class);
        req = reuseExistingSchemas(req);
        LoadTableResponse resp = CatalogHandlers.updateTable(catalog, req.identifier(), req);
        return RESTObjectMapper.mapper().writer().writeValueAsString(resp);
    }

    /**
     * iceberg-rust always sends {@code AddSchema} followed by {@code SetCurrentSchema(-1)}, even
     * when the new schema equals an existing one, e.g. after dropping a column that was just added.
     * Java's metadata builder reuses such a schema without marking it as last added, so the {@code
     * -1} lookup fails. Like Java clients, select the existing schema by its ID instead.
     */
    private UpdateTableRequest reuseExistingSchemas(UpdateTableRequest req) {
        List<MetadataUpdate> updates = req.updates();
        if (updates.stream().noneMatch(MetadataUpdate.AddSchema.class::isInstance)) {
            return req;
        }
        Table table = catalog.loadTable(req.identifier());
        if (!(table instanceof HasTableOperations)) {
            return req;
        }
        TableMetadata base = ((HasTableOperations) table).operations().current();
        List<MetadataUpdate> rewritten = new ArrayList<>(updates.size());
        Integer reusedSchemaId = null;
        for (MetadataUpdate update : updates) {
            if (update instanceof MetadataUpdate.AddSchema) {
                Schema schema = ((MetadataUpdate.AddSchema) update).schema();
                reusedSchemaId =
                        base.schemas().stream()
                                .filter(existing -> existing.sameSchema(schema))
                                .map(Schema::schemaId)
                                .findFirst()
                                .orElse(null);
                if (reusedSchemaId != null) {
                    continue;
                }
            } else if (update instanceof MetadataUpdate.SetCurrentSchema
                    && reusedSchemaId != null
                    && ((MetadataUpdate.SetCurrentSchema) update).schemaId() == -1) {
                rewritten.add(new MetadataUpdate.SetCurrentSchema(reusedSchemaId));
                continue;
            }
            rewritten.add(update);
        }
        return UpdateTableRequest.create(req.identifier(), req.requirements(), rewritten);
    }

    /**
     * Create table through this prox.
     *
     * @param namespaceStr String.
     * @param createTableRequest Request serialized using json.
     * @return Response serialized using json.
     * @throws Exception
     */
    public String createTable(String namespaceStr, String createTableRequest) throws Exception {
        Namespace namespace = parseNamespace(namespaceStr);
        CreateTableRequest req =
                RESTObjectMapper.mapper().readValue(createTableRequest, CreateTableRequest.class);
        LoadTableResponse resp = CatalogHandlers.createTable(catalog, namespace, req);
        return RESTObjectMapper.mapper().writer().writeValueAsString(resp);
    }

    /**
     * Checks if a table exists in the catalog.
     *
     * @param tableIdentifier The identifier of the table to check.
     * @return true if the table exists, false otherwise.
     */
    public boolean tableExists(String tableIdentifier) {
        TableIdentifier id = TableIdentifier.parse(tableIdentifier);
        return catalog.tableExists(id);
    }

    /**
     * Checks if a namespace exists in the catalog.
     *
     * @param namespaceStr The namespace to check.
     * @return true if the namespace exists, false otherwise.
     */
    public boolean namespaceExists(String namespaceStr) {
        Namespace namespace = parseNamespace(namespaceStr);
        if (catalog instanceof SupportsNamespaces) {
            return ((SupportsNamespaces) catalog).namespaceExists(namespace);
        } else {
            return false;
        }
    }

    /** Load namespace properties, serialized as an Iceberg REST response. */
    public String getNamespace(String namespaceStr) throws Exception {
        checkArgument(catalog instanceof SupportsNamespaces, "Catalog does not support namespaces");
        GetNamespaceResponse resp =
                CatalogHandlers.loadNamespace(
                        (SupportsNamespaces) catalog, parseNamespace(namespaceStr));
        return RESTObjectMapper.mapper().writer().writeValueAsString(resp);
    }

    /**
     * Create a namespace in the catalog.
     *
     * @param namespaceStr The namespace to create.
     */
    public void createNamespace(String namespaceStr) {
        Namespace namespace = parseNamespace(namespaceStr);
        if (catalog instanceof SupportsNamespaces) {
            ((SupportsNamespaces) catalog).createNamespace(namespace);
        }
    }

    /**
     * Drop a table from the catalog.
     *
     * @param tableIdentifier The identifier of the table to drop.
     * @return true if the table was dropped, false otherwise.
     */
    public boolean dropTable(String tableIdentifier) {
        TableIdentifier id = TableIdentifier.parse(tableIdentifier);
        return catalog.dropTable(id, true);
    }

    /**
     * List all namespaces in the catalog.
     *
     * @return Response serialized using json.
     * @throws Exception
     */
    public String listNamespaces() throws Exception {
        if (catalog instanceof SupportsNamespaces) {
            ListNamespacesResponse resp =
                    CatalogHandlers.listNamespaces((SupportsNamespaces) catalog, Namespace.empty());
            return RESTObjectMapper.mapper().writer().writeValueAsString(resp);
        } else {
            ListNamespacesResponse resp = new ListNamespacesResponse();
            return RESTObjectMapper.mapper().writer().writeValueAsString(resp);
        }
    }

    /**
     * List all tables in the catalog.
     *
     * @param namespaceStr String.
     * @return Response serialized using json.
     * @throws Exception
     */
    public String listTables(String namespaceStr) throws Exception {
        Namespace namespace = parseNamespace(namespaceStr);
        ListTablesResponse resp = CatalogHandlers.listTables(catalog, namespace);
        return RESTObjectMapper.mapper().writer().writeValueAsString(resp);
    }

    /**
     * Close the catalog.
     *
     * @throws Exception
     */
    public void close() throws Exception {
        if (catalog instanceof Closeable) {
            ((Closeable) catalog).close();
        }
    }

    /**
     * Create JniCatalogWrapper instance.
     *
     * @param name Catalog name.
     * @param klassName Delegated catalog class name.
     * @param props Catalog properties.
     * @return JniCatalogWrapper instance.
     */
    public static JniCatalogWrapper create(String name, String klassName, String[] props) {
        checkArgument(
                props.length % 2 == 0,
                "props should be key-value pairs, but length is: " + props.length);
        try {
            HashMap<String, String> config = new HashMap<>(props.length / 2);
            for (int i = 0; i < props.length; i += 2) {
                config.put(props[i], props[i + 1]);
            }
            Catalog catalog = CatalogUtil.loadCatalog(klassName, name, config, null);
            return new JniCatalogWrapper(catalog);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
