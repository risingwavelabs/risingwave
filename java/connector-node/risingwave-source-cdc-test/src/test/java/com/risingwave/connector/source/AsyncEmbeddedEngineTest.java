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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import io.debezium.embedded.Connect;
import io.debezium.embedded.async.AsyncEngineConfig;
import io.debezium.engine.DebeziumEngine;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.junit.Test;

public class AsyncEmbeddedEngineTest {
    private static final Map<String, Startup> STARTUPS = new ConcurrentHashMap<>();

    @Test(timeout = 15000)
    public void deferredCloseStopsTasksBeforePolling() throws Exception {
        assertDeferredClose(null);
    }

    @Test(timeout = 15000)
    public void deferredCloseStopsTasksAfterStartupFailure() throws Exception {
        assertDeferredClose(new IllegalArgumentException("Injected startup failure"));
    }

    private static void assertDeferredClose(RuntimeException startupFailure) throws Exception {
        var name = "deferred-shutdown-" + UUID.randomUUID();
        var startup = new Startup(startupFailure);
        var config = new Properties();
        config.setProperty("name", name);
        config.setProperty("connector.class", BlockingConnector.class.getName());
        config.setProperty(
                "offset.storage", "org.apache.kafka.connect.storage.MemoryOffsetBackingStore");
        config.setProperty(AsyncEngineConfig.TASK_MANAGEMENT_TIMEOUT_MS.name(), "5000");

        var completed = new CompletableFuture<Completion>();
        var engine =
                DebeziumEngine.create(Connect.class)
                        .using(config)
                        .using(
                                (success, message, error) ->
                                        completed.complete(new Completion(success, error)))
                        .notifying((records, committer) -> {})
                        .build();
        var engineThread = new Thread(engine, name);
        STARTUPS.put(name, startup);
        engineThread.start();
        try {
            assertTrue("Task never entered start()", startup.entered.await(5, TimeUnit.SECONDS));
            assertThrows(IllegalStateException.class, engine::close);
            assertThrows(IllegalStateException.class, engine::close);
            assertEquals(0, startup.taskStops.get());

            startup.release.countDown();

            var completion = completed.get(5, TimeUnit.SECONDS);
            assertSame(startupFailure, completion.error());
            assertEquals(startupFailure == null, completion.success());
            assertEquals(1, startup.taskStops.get());
            assertEquals(1, startup.connectorStops.get());
        } finally {
            startup.release.countDown();
            engineThread.join(5000);
            STARTUPS.remove(name);
        }
    }

    private record Completion(boolean success, Throwable error) {}

    private static class Startup {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger taskStops = new AtomicInteger();
        final AtomicInteger connectorStops = new AtomicInteger();
        final RuntimeException failure;

        Startup(RuntimeException failure) {
            this.failure = failure;
        }
    }

    public static class BlockingConnector extends SourceConnector {
        private Map<String, String> config;

        @Override
        public String version() {
            return "1";
        }

        @Override
        public ConfigDef config() {
            return new ConfigDef();
        }

        @Override
        public void start(Map<String, String> props) {
            config = props;
        }

        @Override
        public Class<? extends Task> taskClass() {
            return BlockingTask.class;
        }

        @Override
        public List<Map<String, String>> taskConfigs(int maxTasks) {
            return List.of(config);
        }

        @Override
        public void stop() {
            STARTUPS.get(config.get("name")).connectorStops.incrementAndGet();
        }
    }

    public static class BlockingTask extends SourceTask {
        private Startup startup;

        @Override
        public String version() {
            return "1";
        }

        @Override
        public void start(Map<String, String> props) {
            startup = STARTUPS.get(props.get("name"));
            startup.entered.countDown();
            try {
                if (!startup.release.await(5, TimeUnit.SECONDS)) {
                    throw new AssertionError("Test never released task startup");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            if (startup.failure != null) {
                throw startup.failure;
            }
        }

        @Override
        public List<SourceRecord> poll() {
            throw new AssertionError("Polling began after shutdown was requested");
        }

        @Override
        public void stop() {
            startup.taskStops.incrementAndGet();
        }
    }
}
