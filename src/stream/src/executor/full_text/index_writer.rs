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
