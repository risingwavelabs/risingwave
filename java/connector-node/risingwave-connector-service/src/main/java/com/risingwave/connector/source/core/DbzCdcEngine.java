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

package com.risingwave.connector.source.core;

import static io.debezium.config.CommonConnectorConfig.TOPIC_PREFIX;
import static io.debezium.schema.AbstractTopicNamingStrategy.*;

import com.risingwave.connector.source.common.CdcSource;
import com.risingwave.connector.source.common.DbzConnectorConfig;
import com.risingwave.proto.ConnectorServiceProto;
import io.debezium.embedded.Connect;
import io.debezium.embedded.async.AsyncEmbeddedEngine;
import io.debezium.engine.DebeziumEngine;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

public class DbzCdcEngine implements Runnable {
    static final int DEFAULT_QUEUE_CAPACITY = 16;

    private final DebeziumEngine<?> engine;
    private final DbzChangeEventConsumer changeEventConsumer;
    private final long id;
    private Runnable onCompletion = () -> {};

    /** If config is not valid will throw exceptions */
    public DbzCdcEngine(
            CdcSource source,
            DbzConnectorConfig config,
            DebeziumEngine.CompletionCallback completionCallback) {
        var dbzProps = config.getResolvedDebeziumProps();
        var heartbeatTopicPrefix = dbzProps.getProperty(TOPIC_HEARTBEAT_PREFIX.name());
        var topicPrefix = dbzProps.getProperty(TOPIC_PREFIX.name());
        var transactionTopic = String.format("%s.%s", topicPrefix, DEFAULT_TRANSACTION_TOPIC);
        var consumer =
                new DbzChangeEventConsumer(
                        source,
                        config,
                        heartbeatTopicPrefix,
                        transactionTopic,
                        topicPrefix,
                        new ArrayBlockingQueue<>(DEFAULT_QUEUE_CAPACITY));

        // Builds a debezium engine but not start it
        this.id = config.getSourceId();
        this.changeEventConsumer = consumer;
        this.engine =
                DebeziumEngine.create(Connect.class)
                        .using(dbzProps)
                        .using(
                                (success, message, error) -> {
                                    try {
                                        // Report the error before stopping the runner, so a failed
                                        // handshake cannot hide it.
                                        completionCallback.handle(success, message, error);
                                    } finally {
                                        onCompletion.run();
                                    }
                                })
                        .notifying(consumer)
                        .build();
    }

    /** Start to run the cdc engine */
    @Override
    public void run() {
        engine.run();
    }

    public long getId() {
        return id;
    }

    public void stop() throws Exception {
        if (!(engine instanceof AsyncEmbeddedEngine<?> asyncEngine)
                || !asyncEngine.isShutdownRequested()) {
            engine.close();
        }
        // close() may return normally even when task cleanup failed. Its callback and this
        // accessor use the same retained cleanup state, including failures arriving later.
        Exception failure = getCleanupFailure();
        if (failure != null) {
            throw failure;
        }
    }

    public Exception getCleanupFailure() {
        if (engine instanceof AsyncEmbeddedEngine<?> asyncEngine) {
            Throwable failure = asyncEngine.getShutdownFailure();
            if (failure != null) {
                return failure instanceof Exception exception
                        ? exception
                        : new RuntimeException(failure);
            }
        }
        return null;
    }

    /** Pending cleanup is independent of historical errors from completed shutdown operations. */
    public boolean hasPendingCleanup() {
        return engine instanceof AsyncEmbeddedEngine<?> asyncEngine
                && asyncEngine.hasPendingCleanup();
    }

    void onCleanupComplete(Runnable callback) {
        if (engine instanceof AsyncEmbeddedEngine<?> asyncEngine) {
            asyncEngine.cleanupCompletion().thenRun(callback);
        } else {
            callback.run();
        }
    }

    void onCompletion(Runnable callback) {
        this.onCompletion = callback;
    }

    public BlockingQueue<ConnectorServiceProto.GetEventStreamResponse> getOutputChannel() {
        return changeEventConsumer.getOutputChannel();
    }

    public DbzChangeEventConsumer getChangeEventConsumer() {
        return changeEventConsumer;
    }
}
