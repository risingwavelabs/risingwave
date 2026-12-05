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

import com.mongodb.ConnectionString;
import com.risingwave.connector.api.TableSchema;
import com.risingwave.connector.cdc.debezium.internal.ConfigurableOffsetBackingStore;
import com.risingwave.proto.ConnectorServiceProto.GetEventStreamRequest;
import java.util.Properties;

public class MongodbDbzConnectorConfig extends DbzConnectorConfig {
    public static final String MONGO_URL = "mongodb.url";
    public static final String COLLECTION_NAME = "collection.name";

    MongodbDbzConnectorConfig(GetEventStreamRequest request) {
        super(request);
    }

    public String getMongoUrl() {
        return userProps.get(MONGO_URL);
    }

    @Override
    public void validateSource(TableSchema tableSchema, boolean isBackfillTable) throws Exception {
        ensurePropNotBlank(MONGO_URL);
        ensurePropNotBlank(COLLECTION_NAME);
        try (var validator = new MongoDbValidator(this)) {
            validator.validateAll();
        }
    }

    @Override
    protected void customizeDebeziumProperties(Properties dbzProps) {
        var mongodbProps = loadPropertiesTemplate("mongodb.properties");

        // if snapshot phase is finished and offset is specified, we will continue reading
        // changes from the given offset
        if (snapshotDone && hasStartOffset()) {
            mongodbProps.setProperty("snapshot.mode", "no_data");
            mongodbProps.setProperty(
                    ConfigurableOffsetBackingStore.OFFSET_STATE_VALUE, startOffset);
        }

        var collection = userProps.get(COLLECTION_NAME);
        var connectionStr = new ConnectionString(getMongoUrl());
        var connectorName =
                String.format("MongoDB_%d:%s:%s", sourceId, connectionStr.getHosts(), collection);
        mongodbProps.setProperty("name", connectorName);

        dbzProps.putAll(mongodbProps);
    }
}
