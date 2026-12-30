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

import com.risingwave.connector.source.common.DbzConnectorConfig;
import com.risingwave.connector.source.common.DbzSourceUtils;
import com.risingwave.java.binding.CdcSourceChannel;
import com.risingwave.proto.ConnectorServiceProto.GetEventStreamResponse;
import io.debezium.config.CommonConnectorConfig;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Single-thread engine runner */
public class DbzCdcEngineRunner {
    static final Logger LOG = LoggerFactory.getLogger(DbzCdcEngineRunner.class);

    private final ExecutorService executor;
    private final CompletableFuture<Void> termination = new CompletableFuture<>();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private DbzCdcEngine engine;
    private final DbzConnectorConfig config;

    public static DbzCdcEngineRunner newCdcEngineRunner(
            DbzConnectorConfig config, StreamObserver<GetEventStreamResponse> responseObserver) {
        DbzCdcEngineRunner runner = null;
        try {
            var sourceId = config.getSourceId();
            var engine =
                    new DbzCdcEngine(
                            config.getSourceType(),
                            config.getSourceId(),
                            config.getResolvedDebeziumProps(),
                            (success, message, error) -> {
                                if (!success) {
                                    LOG.error(
                                            "engine#{} terminated with error. message: {}",
                                            sourceId,
                                            message,
                                            error);
                                    if (error != null) {
                                        responseObserver.onError(error);
                                    }
                                } else {
                                    LOG.info("engine#{} stopped normally. {}", sourceId, message);
                                    responseObserver.onCompleted();
                                }
                            });

            runner = new DbzCdcEngineRunner(config, engine);
        } catch (Exception e) {
            LOG.error("failed to create the CDC engine", e);
        }
        return runner;
    }

    DbzCdcEngineRunner(DbzConnectorConfig config, DbzCdcEngine engine) {
        this(config);
        this.engine = engine;
    }

    void initializeJNI(CdcSourceChannel channel) {
        var sourceId = this.config.getSourceId();
        this.engine =
                new DbzCdcEngine(
                        config.getSourceType(),
                        sourceId,
                        config.getResolvedDebeziumProps(),
                        (success, message, error) -> {
                            if (!success) {
                                LOG.error(
                                        "engine#{} terminated with error. message: {}",
                                        sourceId,
                                        message,
                                        error);
                                String errorMsg =
                                        (error != null && error.getMessage() != null
                                                ? error.getMessage()
                                                : message);
                                if (!channel.sendError(errorMsg)) {
                                    LOG.warn(
                                            "engine#{} unable to send error message: {}",
                                            sourceId,
                                            errorMsg);
                                }
                                // We need to stop the engine runner on debezium engine failure
                                try {
                                    this.stop();
                                } catch (Exception e) {
                                    LOG.warn("failed to stop the engine#{}", sourceId, e);
                                }
                            } else {
                                LOG.info("engine#{} stopped normally. {}", sourceId, message);
                            }
                        });
    }

    DbzCdcEngineRunner(DbzConnectorConfig config) {
        this.config = config;
        long sourceId = config.getSourceId();
        this.executor =
                new ThreadPoolExecutor(
                        1,
                        1,
                        0,
                        TimeUnit.MILLISECONDS,
                        new LinkedBlockingQueue<>(),
                        r -> new Thread(r, "rw-dbz-engine-runner-" + sourceId)) {
                    @Override
                    protected void terminated() {
                        DbzCdcEngineRunner.this.running.set(false);
                        DbzCdcEngineRunner.this.termination.complete(null);
                    }
                };
    }

    /** Start to run the cdc engine */
    public boolean startGRPC() throws InterruptedException {
        return this.startEngine(() -> true);
    }

    public boolean startJNI(BooleanSupplier shouldContinue) throws InterruptedException {
        return this.startEngine(shouldContinue);
    }

    private boolean startEngine(BooleanSupplier shouldContinue) throws InterruptedException {
        // The engine must be stoppable as soon as it is submitted, including while waiting
        // for streaming readiness. A completion callback may also stop it during startup.
        if (!running.compareAndSet(false, true)) {
            LOG.info("engine#{} already started", engine.getId());
            return true;
        }

        try {
            this.executor.execute(
                    () -> {
                        try {
                            this.engine.run();
                        } finally {
                            this.executor.shutdown();
                        }
                    });
        } catch (RuntimeException | Error e) {
            this.running.set(false);
            this.abortStartup(e);
            throw e;
        }

        boolean startOk = true;
        // For backfill source, we need to wait for the streaming source to start before proceeding
        if (config.isBackfillSource()) {
            var databaseServerName =
                    config.getResolvedDebeziumProps()
                            .getProperty(CommonConnectorConfig.TOPIC_PREFIX.name());
            startOk =
                    DbzSourceUtils.waitForStreamingRunning(
                            config.getSourceType(),
                            databaseServerName,
                            config.getWaitStreamingStartTimeout(),
                            () -> isRunning() && shouldContinue.getAsBoolean());
        }

        startOk = startOk && isRunning();
        LOG.info("engine#{} start ok: {}", engine.getId(), startOk);
        return startOk;
    }

    void abortStartup(Throwable failure) {
        try {
            if (this.engine != null) {
                this.engine.stop();
            }
        } catch (Exception e) {
            failure.addSuppressed(e);
        } finally {
            this.executor.shutdownNow();
        }
    }

    public void stop() throws Exception {
        if (running.compareAndSet(true, false)) {
            try {
                engine.stop();
                LOG.info("engine#{} terminated", engine.getId());
            } finally {
                // Interrupt the runner thread even if closing the engine fails.
                executor.shutdownNow();
            }
        }
    }

    void onTermination(Runnable action) {
        this.termination.thenRun(action);
    }

    boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        return this.executor.awaitTermination(timeout, unit);
    }

    public DbzCdcEngine getEngine() {
        return engine;
    }

    public boolean isRunning() {
        return running.get();
    }

    public DbzChangeEventConsumer getChangeEventConsumer() {
        return engine.getChangeEventConsumer();
    }
}
