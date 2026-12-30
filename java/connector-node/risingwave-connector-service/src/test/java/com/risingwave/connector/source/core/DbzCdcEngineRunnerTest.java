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

package com.risingwave.connector.source.core;

import static com.risingwave.connector.source.core.JniDbzSourceHandler.awaitSourceOwnership;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.risingwave.connector.source.common.CdcSource;
import com.risingwave.connector.source.common.CdcSourceFactory;
import com.risingwave.connector.source.common.DbzConnectorConfig;
import com.risingwave.proto.ConnectorServiceProto.GetEventStreamRequest;
import com.risingwave.proto.ConnectorServiceProto.SourceType;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;

public class DbzCdcEngineRunnerTest {
    private static CdcSource source(String snapshotMode) {
        // Use a connector that can prepare the fake engine without an upstream connection.
        return CdcSourceFactory.createSource(
                GetEventStreamRequest.newBuilder()
                        .setSourceId(27413)
                        .setSourceType(SourceType.MYSQL)
                        .putAllProperties(
                                Map.of(
                                        "hostname", "localhost",
                                        "port", "5432",
                                        "database.name", "test",
                                        "schema.name", "public",
                                        "table.name", "test",
                                        "server.id", "12345",
                                        "username", "postgres",
                                        "password", "postgres",
                                        "debezium.snapshot.mode", snapshotMode,
                                        "cdc.source.wait.streaming.start.timeout", "3600"))
                        .setSnapshotDone(true)
                        .build());
    }

    @Test(timeout = 10000)
    public void cancelledReplacementDoesNotBypassPreviousEngineCleanup() throws Exception {
        var source = source("no_data");
        var config = source.getConfig();
        long sourceId = config.getSourceId();
        int timeoutSeconds = config.getWaitStreamingStartTimeout();
        var allowCleanupToFinish = new CompletableFuture<Void>();

        var first = new WaitingEngine(source, config);
        first.allowCleanupToFinish = allowCleanupToFinish;
        var cancelled = new WaitingEngine(source, config);
        var overlap = new AtomicBoolean();
        var last =
                new WaitingEngine(source, config) {
                    @Override
                    public void run() {
                        overlap.set(first.terminated.getCount() != 0);
                        super.run();
                    }
                };

        var a = new DbzCdcEngineRunner(config, first);
        var b = new DbzCdcEngineRunner(config, cancelled);
        var c = new DbzCdcEngineRunner(config, last);

        try {
            assertTrue(awaitSourceOwnership(sourceId, timeoutSeconds, a, () -> true));
            assertTrue(a.startJNI(() -> true));
            assertTrue(first.started.await(5, TimeUnit.SECONDS));
            a.stop();
            assertEquals(1, first.terminated.getCount());

            var receiverOpen = new AtomicBoolean(true);
            assertFalse(
                    awaitSourceOwnership(
                            sourceId, timeoutSeconds, b, () -> receiverOpen.getAndSet(false)));
            b.stop();
            assertEquals(1, cancelled.started.getCount());

            var waiting = new CountDownLatch(2);
            try (var executor = Executors.newSingleThreadExecutor()) {
                var startup =
                        executor.submit(
                                () ->
                                        awaitSourceOwnership(
                                                        sourceId,
                                                        timeoutSeconds,
                                                        c,
                                                        () -> {
                                                            waiting.countDown();
                                                            return true;
                                                        })
                                                && c.startJNI(() -> true));

                try {
                    assertTrue(waiting.await(5, TimeUnit.SECONDS));
                    assertEquals(1, last.started.getCount());
                } finally {
                    allowCleanupToFinish.complete(null);
                }

                assertTrue(startup.get(5, TimeUnit.SECONDS));
                assertTrue(first.terminated.await(5, TimeUnit.SECONDS));
                assertTrue(last.started.await(5, TimeUnit.SECONDS));
                assertFalse(overlap.get());
            }
        } finally {
            allowCleanupToFinish.complete(null);
            a.stop();
            b.stop();
            c.stop();
        }
    }

    @Test(timeout = 10000)
    public void receiverClosureDuringStartupAllowsEngineCleanup() throws Exception {
        var source = source("rw_cdc_backfill");
        var config = source.getConfig();
        var engine = new WaitingEngine(source, config);
        var runner = new DbzCdcEngineRunner(config, engine);
        var receiverOpen = new AtomicBoolean(true);
        var polling = new CountDownLatch(1);
        try (var executor = Executors.newSingleThreadExecutor()) {
            var startup =
                    executor.submit(
                            () -> {
                                try {
                                    return runner.startJNI(
                                            () -> {
                                                polling.countDown();
                                                return receiverOpen.get();
                                            });
                                } finally {
                                    // The JNI handler owns cleanup when its startup wait exits.
                                    runner.stop();
                                }
                            });
            try {
                assertTrue(engine.started.await(5, TimeUnit.SECONDS));
                assertTrue(polling.await(5, TimeUnit.SECONDS));
                assertTrue(runner.isRunning());
                receiverOpen.set(false);
                assertFalse(startup.get(5, TimeUnit.SECONDS));
                assertTrue(engine.terminated.await(5, TimeUnit.SECONDS));
                assertFalse(runner.isRunning());
                runner.stop();
                assertEquals(1, engine.stopCalls.get());
            } finally {
                receiverOpen.set(false);
                startup.cancel(true);
                runner.stop();
            }
        }
    }

    @Test(timeout = 10000)
    public void stopDuringStartupDoesNotRestoreRunningState() throws Exception {
        var source = source("rw_cdc_backfill");
        var config = source.getConfig();
        var engine = new WaitingEngine(source, config);
        var runner = new DbzCdcEngineRunner(config, engine);
        try (var executor = Executors.newSingleThreadExecutor()) {
            var startup = executor.submit(() -> runner.startGRPC());
            try {
                assertTrue(engine.started.await(5, TimeUnit.SECONDS));
                runner.stop();
                assertFalse(startup.get(5, TimeUnit.SECONDS));
                assertTrue(engine.terminated.await(5, TimeUnit.SECONDS));
                assertFalse(runner.isRunning());
                assertEquals(1, engine.stopCalls.get());
            } finally {
                startup.cancel(true);
                runner.stop();
            }
        }
    }

    @Test(timeout = 10000)
    public void stopFailureStillInterruptsEngineThread() throws Exception {
        var source = source("rw_cdc_backfill");
        var config = source.getConfig();
        var engine = new WaitingEngine(source, config);
        engine.failStop = true;
        var runner = new DbzCdcEngineRunner(config, engine);
        try {
            assertFalse(runner.startJNI(() -> false));
            assertTrue(engine.started.await(5, TimeUnit.SECONDS));
            assertThrows(IllegalStateException.class, runner::stop);
            assertTrue(engine.terminated.await(5, TimeUnit.SECONDS));
            assertFalse(runner.isRunning());
        } finally {
            runner.stop();
        }
    }

    // Simulate an engine holding resources before it advertises streaming readiness.
    private static class WaitingEngine extends DbzCdcEngine {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch terminated = new CountDownLatch(1);
        final CountDownLatch stopRequested = new CountDownLatch(1);
        final AtomicInteger stopCalls = new AtomicInteger();
        boolean failStop;
        CompletableFuture<Void> allowCleanupToFinish = CompletableFuture.completedFuture(null);

        WaitingEngine(CdcSource source, DbzConnectorConfig config) {
            super(source, config, (success, message, error) -> {});
        }

        @Override
        public void run() {
            started.countDown();
            try {
                this.stopRequested.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                this.allowCleanupToFinish.join();
                terminated.countDown();
            }
        }

        @Override
        public void stop() {
            stopCalls.incrementAndGet();
            if (failStop) {
                throw new IllegalStateException("close failed");
            }
            this.stopRequested.countDown();
        }
    }
}
