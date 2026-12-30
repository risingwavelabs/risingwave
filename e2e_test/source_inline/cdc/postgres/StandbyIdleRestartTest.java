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

import com.risingwave.connector.cdc.debezium.internal.ConfigurableOffsetBackingStore;
import com.risingwave.connector.source.common.CdcSourceFactory;
import com.risingwave.connector.source.core.DbzCdcEngineRunner;
import com.risingwave.proto.ConnectorServiceProto.CdcMessage.CdcMessageType;
import com.risingwave.proto.ConnectorServiceProto.GetEventStreamRequest;
import com.risingwave.proto.ConnectorServiceProto.GetEventStreamResponse;
import com.risingwave.proto.ConnectorServiceProto.SourceType;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.connect.runtime.WorkerConfig;

/** Run in a fresh JVM so a previous reader's Connected MBean cannot satisfy the startup check. */
public final class StandbyIdleRestartTest {
    // Debezium can emit heartbeats even when the action query fails. The offset store receives
    // the running engine's configuration, so we can check it without a separate standby probe.
    public static final class StandbyOffsetStore extends ConfigurableOffsetBackingStore {
        private static volatile boolean readOnlyHeartbeats;

        @Override
        public void configure(WorkerConfig config) {
            var props = config.originals();
            readOnlyHeartbeats =
                    !props.containsKey("heartbeat.action.query")
                            && "1000".equals(props.get("heartbeat.interval.ms"));
            super.configure(config);
        }
    }

    public static void main(String[] args) throws Exception {
        var env = System.getenv();
        var request =
                GetEventStreamRequest.newBuilder()
                        .setSourceId(Long.parseLong(args[0]))
                        .setStartOffset(args[1])
                        .setSourceType(SourceType.POSTGRES)
                        .setIsSourceJob(true)
                        .putProperties(
                                "hostname", env.getOrDefault("PG_CDC_STANDBY_HOST", "pg-cdc-standby"))
                        .putProperties("port", env.getOrDefault("PG_CDC_STANDBY_PORT", "5432"))
                        .putProperties("username", "rw_standby_reader")
                        .putProperties("password", "standby_test")
                        .putProperties("database.name", "rw_standby_test")
                        .putProperties("schema.name", "public")
                        .putProperties("publication.name", "rw_standby_pub")
                        .putProperties("publication.create.enable", "false")
                        .putProperties("slot.name", "rw_standby_slot")
                        .putProperties("transactional", "true")
                        .putProperties("debezium.snapshot.mode", "rw_cdc_backfill")
                        .putProperties("debezium.heartbeat.interval.ms", "1000")
                        .putProperties("cdc.source.needs.offset.commit.on.checkpoint", "true")
                        .putProperties("cdc.source.wait.streaming.start.timeout", "8")
                        .build();
        var source = CdcSourceFactory.createSource(request);
        var config = source.getConfig();
        if (!config.isBackfillSource()) {
            throw new AssertionError("The reader must wait for streaming readiness");
        }

        var primaryRequest =
                request.toBuilder()
                        .putProperties(
                                "hostname", env.getOrDefault("PG_CDC_PRIMARY_HOST", "pg-cdc-primary"))
                        .putProperties("port", env.getOrDefault("PG_CDC_PRIMARY_PORT", "5432"))
                        .build();
        var primary =
                CdcSourceFactory.createSource(primaryRequest).getConfig().prepareForStreaming();
        if (!primary.getProperty("heartbeat.action.query", "").contains("pg_logical_emit_message")
                || !"1000".equals(primary.getProperty("heartbeat.interval.ms"))) {
            throw new AssertionError("Primary heartbeats must still emit WAL");
        }

        // Java's source-file launcher loads this class outside the application class path.
        Thread.currentThread().setContextClassLoader(StandbyOffsetStore.class.getClassLoader());
        config.getResolvedDebeziumProps()
                .setProperty("offset.storage", StandbyOffsetStore.class.getName());
        var runner =
                DbzCdcEngineRunner.newCdcEngineRunner(
                        source,
                        config,
                        new StreamObserver<GetEventStreamResponse>() {
                            @Override
                            public void onNext(GetEventStreamResponse response) {}

                            @Override
                            public void onError(Throwable error) {
                                error.printStackTrace();
                            }

                            @Override
                            public void onCompleted() {}
                        });
        if (runner == null) {
            throw new AssertionError("Failed to create the standby reader");
        }
        try {
            if (!runner.startGRPC()) {
                throw new AssertionError("Standby reader failed to start without new WAL");
            }
            if (!StandbyOffsetStore.readOnlyHeartbeats) {
                throw new AssertionError("Standby heartbeats must remain enabled without SQL");
            }
            var output = runner.getEngine().getOutputChannel();
            var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (System.nanoTime() < deadline) {
                var response = output.poll(1, TimeUnit.SECONDS);
                if (response != null
                        && response.getEventsList().stream()
                                .anyMatch(event -> event.getMsgType() == CdcMessageType.HEARTBEAT)) {
                    return;
                }
            }
            throw new AssertionError("Idle standby reader did not emit a heartbeat");
        } finally {
            runner.stop();
        }
    }
}
