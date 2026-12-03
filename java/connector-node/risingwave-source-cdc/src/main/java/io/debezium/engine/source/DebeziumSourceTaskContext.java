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

/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.engine.source;

import io.debezium.common.annotation.Incubating;
import io.debezium.embedded.Transformations;
import io.debezium.engine.spi.OffsetCommitPolicy;
import io.debezium.util.Clock;
import java.util.Map;
import java.util.concurrent.locks.Lock;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.apache.kafka.connect.storage.OffsetStorageWriter;

/**
 * {@link DebeziumSourceTaskContext} holds useful objects used during the lifecycle of {@link
 * DebeziumSourceTask}.
 *
 * @author vjuranek
 */
@Incubating
public interface DebeziumSourceTaskContext {
    /** Gets the configuration with which the task has been started. */
    Map<String, String> config();

    /** Gets the {@link OffsetStorageReader} for this SourceTask. */
    OffsetStorageReader offsetStorageReader();

    /** Gets the {@link OffsetStorageWriter} for this SourceTask. */
    OffsetStorageWriter offsetStorageWriter();

    /**
     * Gets the lock used to ensure that offset commits on {@link #offsetStorageWriter()} are
     * serialized.
     */
    Lock offsetCommitLock();

    /** Gets the {@link OffsetCommitPolicy} for this task. */
    OffsetCommitPolicy offsetCommitPolicy();

    /**
     * Gets the {@link Clock} which should be used with {@link OffsetCommitPolicy} for this task.
     */
    Clock clock();

    /**
     * Gets the transformations which the task should apply to source events before passing them to
     * the consumer.
     */
    Transformations transformations();
}
