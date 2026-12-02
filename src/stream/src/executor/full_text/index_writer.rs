// Copyright 2026 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use bytes::BytesMut;
use futures::{StreamExt, TryStreamExt};
use itertools::Itertools;
use risingwave_common::array::Op;
use risingwave_common::bitmap::Bitmap;
use risingwave_common::catalog::TableId;
use risingwave_common::fulltext::{Analyzer, document_key_serde, tokenize_document};
use risingwave_common::row::{Row, RowExt};
use risingwave_common::util::row_serde::OrderedRowSerde;
use risingwave_storage::StateStore;
use risingwave_storage::store::{
    InitOptions, NewFullTextWriterOptions, SealCurrentEpochOptions, StateStoreWriteEpochControl,
    StateStoreWriteFullText,
};

use crate::executor::prelude::try_stream;
use crate::executor::{
    ActorContextRef, BoxedMessageStream, Execute, Executor, Message, StreamExecutorError,
    StreamExecutorResult, expect_first_barrier,
};

/// Writes a full-text index. The first input column is the indexed document, and the remaining
/// columns are the stream key of the base relation, which identifies a document.
pub struct FullTextIndexWriteExecutor<S: StateStore> {
    input: Executor,
    writer: S::FullTextWriter,
    analyzer: Analyzer,
    key_serde: OrderedRowSerde,
    actor_context: ActorContextRef,
    maintenance_enabled: bool,
}

impl<S: StateStore> Execute for FullTextIndexWriteExecutor<S> {
    fn execute(self: Box<Self>) -> BoxedMessageStream {
        self.execute_inner().boxed()
    }
}

impl<S: StateStore> FullTextIndexWriteExecutor<S> {
    pub async fn new(
        input: Executor,
        store: S,
        table_id: TableId,
        analyzer: Analyzer,
        actor_context: ActorContextRef,
        vnode_bitmap: Bitmap,
    ) -> StreamExecutorResult<Self> {
        let key_serde = document_key_serde(input.schema().data_types()[1..].to_vec());
        let writer = store
            .new_full_text_writer(NewFullTextWriterOptions { table_id })
            .await;
        Ok(Self {
            input,
            writer,
            analyzer,
            key_serde,
            actor_context,
            maintenance_enabled: vnode_bitmap.is_set(0),
        })
    }

    #[try_stream(ok = Message, error = StreamExecutorError)]
    pub async fn execute_inner(mut self) {
        let key_indices = (1..self.input.schema().len()).collect_vec();
        let mut input = self.input.execute();

        let barrier = expect_first_barrier(&mut input).await?;
        let first_epoch = barrier.epoch;
        yield Message::Barrier(barrier);
        self.writer.init(InitOptions { epoch: first_epoch }).await?;
        self.writer
            .set_maintenance_enabled(self.maintenance_enabled);

        let analyzer = self.analyzer;
        while let Some(msg) = input.try_next().await? {
            match msg {
                Message::Barrier(barrier) => {
                    let new_vnodes = barrier.as_update_vnode_bitmap(self.actor_context.id);
                    // Only checkpoint epochs become visible to batch reads, so documents are
                    // buffered across the epochs in between to avoid producing tiny segments.
                    if barrier.kind.is_checkpoint() {
                        self.writer.flush().await?;
                    }
                    self.writer.seal_current_epoch(
                        barrier.epoch.curr,
                        SealCurrentEpochOptions {
                            table_watermarks: None,
                            switch_op_consistency_level: None,
                        },
                    );
                    yield Message::Barrier(barrier);
                    if let Some(vnodes) = new_vnodes {
                        self.writer.set_maintenance_enabled(vnodes.is_set(0));
                    }
                }
                Message::Chunk(chunk) => {
                    // The input only has the document and the stream key, so an update of any
                    // other column of the base relation arrives as a no-op update. Rewriting the
                    // document for it would produce a delete file and a new segment.
                    let changes = chunk.clone().eliminate_adjacent_noop_update();
                    for (op, row) in changes.rows() {
                        // Rows with a NULL document are never indexed, so they need no delete
                        // either.
                        let Some(doc) = row.datum_at(0) else {
                            continue;
                        };
                        let mut key = BytesMut::new();
                        self.key_serde
                            .serialize(row.project(&key_indices), &mut key);
                        let key = key.freeze();
                        match op {
                            Op::Insert | Op::UpdateInsert => {
                                self.writer.insert_document(key, &mut |emit| {
                                    tokenize_document(analyzer, doc, emit);
                                })?;
                            }
                            Op::Delete | Op::UpdateDelete => {
                                self.writer.delete_document(key)?;
                            }
                        }
                    }
                    self.writer.try_flush().await?;
                    yield Message::Chunk(chunk);
                }
                Message::Watermark(watermark) => {
                    yield Message::Watermark(watermark);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use risingwave_common::array::StreamChunk;
    use risingwave_common::catalog::{Field, Schema, TableOption};
    use risingwave_common::test_prelude::StreamChunkTestExt;
    use risingwave_common::types::DataType;
    use risingwave_common::util::epoch::test_epoch;
    use risingwave_hummock_sdk::HummockReadEpoch;
    use risingwave_hummock_test::test_utils::prepare_hummock_test_env;
    use risingwave_pb::catalog::PbFullTextIndexInfo;
    use risingwave_storage::store::{NewReadSnapshotOptions, StateStoreReadFullText};

    use super::*;
    use crate::executor::test_utils::{MockSource, StreamExecutorTestExt};
    use crate::executor::{ActorContext, Barrier};
    use crate::row_nonnull;

    #[tokio::test]
    async fn test_full_text_index_skips_unchanged_updates_and_null_deletes() {
        let env = prepare_hummock_test_env().await;
        let table_id = TableId::new(1);
        let analyzer = Analyzer::Simple;
        let base_epoch = test_epoch(100);
        env.register_full_text_index(
            table_id,
            base_epoch,
            PbFullTextIndexInfo {
                analyzer: analyzer.name().into(),
            },
        )
        .await;

        let schema = Schema {
            fields: vec![
                Field::unnamed(DataType::Varchar),
                Field::unnamed(DataType::Int32),
            ],
        };
        let (mut tx, source) = MockSource::channel();
        let mut stream = FullTextIndexWriteExecutor::new(
            source.into_executor(schema, vec![1]),
            env.storage.clone(),
            table_id,
            analyzer,
            ActorContext::for_test(1),
            Bitmap::ones(1),
        )
        .await
        .unwrap()
        .boxed()
        .execute();

        env.storage
            .start_epoch(test_epoch(101), HashSet::from([table_id]));
        tx.send_barrier(Barrier::with_prev_epoch_for_test(
            test_epoch(101),
            base_epoch,
        ));
        stream.expect_barrier().await;

        tx.push_chunk(StreamChunk::from_pretty("T i\n+ error 1\n+ . 2"));
        stream.expect_chunk().await;
        env.storage
            .start_epoch(test_epoch(102), HashSet::from([table_id]));
        tx.send_barrier(Barrier::with_prev_epoch_for_test(
            test_epoch(102),
            test_epoch(101),
        ));
        stream.expect_barrier().await;
        env.commit_epoch(test_epoch(101)).await;

        let original_version = env.manager.get_current_version().await;
        let original_index = &original_version.full_text_indexes[&table_id];
        assert_eq!(original_index.segments.len(), 1);
        assert!(original_index.pending_delete_files.is_empty());

        for (i, chunk) in [
            // These are updates after projecting away the changed, non-indexed columns.
            "T i\nU- error 1\nU+ error 1",
            "T i\nU- error 1\nU+ error 1\nU- error 1\nU+ error 1",
            "T i\n- . 2",
        ]
        .into_iter()
        .enumerate()
        {
            let epoch = test_epoch(102 + i as u64);
            let next_epoch = test_epoch(103 + i as u64);
            let chunk = StreamChunk::from_pretty(chunk);
            tx.push_chunk(chunk.clone());
            assert_eq!(stream.expect_chunk().await, chunk);
            env.storage
                .start_epoch(next_epoch, HashSet::from([table_id]));
            tx.send_barrier(Barrier::with_prev_epoch_for_test(next_epoch, epoch));
            stream.expect_barrier().await;
            env.commit_epoch(epoch).await;

            let version = env.manager.get_current_version().await;
            assert_eq!(&version.full_text_indexes[&table_id], original_index);
            let snapshot = env
                .storage
                .new_read_snapshot(
                    HummockReadEpoch::Committed(epoch),
                    NewReadSnapshotOptions {
                        table_id,
                        table_option: TableOption::default(),
                    },
                )
                .await
                .unwrap();
            let keys = snapshot
                .full_text_search(
                    vec![risingwave_storage::store::FullTextClause::All(vec![
                        "error".to_owned(),
                    ])],
                    None,
                )
                .await
                .unwrap();
            assert_eq!(keys.len(), 1);
            let key_serde = document_key_serde(vec![DataType::Int32]);
            assert_eq!(key_serde.deserialize(&keys[0]).unwrap(), row_nonnull![1i32]);
        }
    }
}
