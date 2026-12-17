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

import com.risingwave.connector.source.common.CdcSourceFactory;
import com.risingwave.connector.source.core.DbzCdcEngineRunner;
import com.risingwave.proto.ConnectorServiceProto.GetEventStreamRequest;
import com.risingwave.proto.ConnectorServiceProto.GetEventStreamResponse;
import com.risingwave.proto.ConnectorServiceProto.SourceType;
import io.grpc.stub.StreamObserver;

/** Run in a fresh JVM so a previous reader's Connected MBean cannot satisfy the startup check. */
public final class StandbyIdleRestartTest {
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
                        .putProperties("username", "postgres")
                        .putProperties("password", "postgres")
                        .putProperties("database.name", "postgres")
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
            if (!runner.start()) {
                throw new AssertionError("Standby reader failed to start without new WAL");
            }
        } finally {
            runner.stop();
        }
    }
}
