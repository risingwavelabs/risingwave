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

use std::sync::{Arc, Mutex};

use futures::FutureExt;
use iceberg::writer::PositionDeleteInput;
use risingwave_common::array::Op;
use risingwave_common::catalog::{ColumnDesc, ColumnId, Field, Schema, TableId};
use risingwave_common::id::SinkId;
use risingwave_common::test_prelude::StreamChunkTestExt;
use risingwave_common::types::DataType;
use risingwave_common::util::epoch::test_epoch;
use risingwave_common::util::sort_util::OrderType;
use risingwave_pb::stream_plan::IcebergPkIndexCompactionContext;
use risingwave_pb::stream_plan::iceberg_pk_index_compaction_context::{Phase, ResolverTaskInput};
use risingwave_storage::memory::MemoryStateStore;
use thiserror_ext::AsReport;
use tokio::sync::oneshot;

use super::*;
use crate::common::table::test_utils::gen_pbtable;
use crate::executor::test_utils::{MessageSender, MockSource, StreamExecutorTestExt};
use crate::executor::{Mutation, UpdateMutation};
use crate::task::LocalBarrierManager;

const CHUNK_SIZE: usize = 1024;
// Small enough that multi-row tests exercise more lookups than the in-flight limit.
const LOOKUP_CONCURRENCY: usize = 2;
const MAX_BATCH_ROWS: usize = 4096;
const TEST_FILE_PATH: &str = "file1.parquet";

fn compaction_update(
    sink_id: SinkId,
    task_id: IcebergCompactionTaskId,
    phase: Phase,
) -> IcebergPkIndexCompactionContext {
    IcebergPkIndexCompactionContext {
        sink_id,
        task_id,
        phase: phase as i32,
        resolver_task_input: (phase == Phase::Begin).then_some(ResolverTaskInput::default()),
    }
}

#[test]
fn test_compaction_update_barrier_round_trip() {
    for action in [Phase::Begin, Phase::End] {
        let barrier = Barrier::new_test_barrier(test_epoch(2))
            .with_iceberg_pk_index_compaction(compaction_update(SinkId::new(7), 11.into(), action));
        let decoded = Barrier::from_protobuf(&barrier.to_protobuf()).unwrap();
        assert_eq!(
            decoded.iceberg_pk_index_compaction(),
            barrier.iceberg_pk_index_compaction()
        );
    }
}

struct IcebergWriterMock {
    file_path: String,
    next_offset: i64,
    written_chunks: Arc<Mutex<Vec<StreamChunk>>>,
    /// Returned by `init`.
    data_file_locator: Option<PkIndexDataFileLocator>,
    /// If set, `init` waits for it, as the real writer waits for meta to commit.
    init_gate: Option<oneshot::Receiver<()>>,
    /// The epoch `init` was called with.
    init_wait_epoch: Arc<Mutex<Option<u64>>>,
}

impl IcebergWriterMock {
    fn new(file_path: &str) -> Self {
        Self {
            file_path: file_path.to_owned(),
            next_offset: 0,
            written_chunks: Arc::new(Mutex::new(Vec::new())),
            data_file_locator: None,
            init_gate: None,
            init_wait_epoch: Arc::new(Mutex::new(None)),
        }
    }

    fn with_data_file_locator(mut self, locator: PkIndexDataFileLocator) -> Self {
        self.data_file_locator = Some(locator);
        self
    }

    fn written_chunks(&self) -> Arc<Mutex<Vec<StreamChunk>>> {
        self.written_chunks.clone()
    }
}

#[async_trait::async_trait]
impl IcebergWriter for IcebergWriterMock {
    async fn init(
        &mut self,
        wait_epoch: u64,
    ) -> StreamExecutorResult<Option<PkIndexDataFileLocator>> {
        if let Some(gate) = self.init_gate.take() {
            gate.await.unwrap();
        }
        *self.init_wait_epoch.lock().unwrap() = Some(wait_epoch);
        Ok(self.data_file_locator.take())
    }

    async fn write_chunk(
        &mut self,
        chunk: DataChunk,
    ) -> StreamExecutorResult<Vec<PositionDeleteInput>> {
        let row_count = chunk.cardinality();
        let mut positions = Vec::with_capacity(row_count);
        for _ in 0..row_count {
            positions.push(PositionDeleteInput::new(
                Arc::<str>::from(self.file_path.as_str()),
                self.next_offset,
            ));
            self.next_offset += 1;
        }
        self.written_chunks.lock().unwrap().push(chunk.into());
        Ok(positions)
    }

    async fn flush(&mut self) -> StreamExecutorResult<Option<SinkMetadata>> {
        Ok(None)
    }
}

async fn create_pk_index_state_table(
    store: MemoryStateStore,
    table_id: TableId,
    data_file_type: DataType,
) -> StateTable<MemoryStateStore> {
    let column_descs = vec![
        ColumnDesc::unnamed(ColumnId::new(0), DataType::Int64),
        ColumnDesc::unnamed(ColumnId::new(1), data_file_type),
        ColumnDesc::unnamed(ColumnId::new(2), DataType::Int64),
    ];
    let order_types = vec![OrderType::ascending()];
    let pk_indices = vec![0];

    StateTable::from_table_catalog_inconsistent_op(
        &gen_pbtable(table_id, column_descs, order_types, pk_indices, 0),
        store,
        None,
    )
    .await
}

fn input_schema() -> Schema {
    Schema::new(vec![
        Field::unnamed(DataType::Int64),
        Field::unnamed(DataType::Int64),
    ])
}

fn decode_chunk(chunk: StreamChunk) -> Vec<(String, i64)> {
    chunk
        .rows()
        .map(|(op, row)| {
            assert_eq!(op, Op::Insert);
            let file_path = row.datum_at(0).unwrap().into_utf8().to_owned();
            let position = row.datum_at(1).unwrap().into_int64();
            (file_path, position)
        })
        .collect()
}

fn test_file_position(position: i64) -> (String, i64) {
    (TEST_FILE_PATH.to_owned(), position)
}

struct WriterTestHarness {
    left_tx: MessageSender,
    right_tx: MessageSender,
    executor: BoxedMessageStream,
    written_chunks: Arc<Mutex<Vec<StreamChunk>>>,
}

impl WriterTestHarness {
    async fn new() -> Self {
        Self::with_options(input_schema(), MAX_BATCH_ROWS).await
    }

    async fn with_max_batch_rows(max_batch_rows: usize) -> Self {
        Self::with_options(input_schema(), max_batch_rows).await
    }

    /// Build a harness with a custom input schema. The PK is always the first column (Int64)
    /// so the shared `create_pk_index_state_table` schema applies.
    async fn with_options(input_schema: Schema, max_batch_rows: usize) -> Self {
        Self::build(
            input_schema,
            max_batch_rows,
            IcebergWriterMock::new(TEST_FILE_PATH),
        )
        .await
    }

    /// Build a harness whose PK index stores data file uuids, with the mock writer writing every
    /// row to `file_path`.
    async fn with_data_file_locator(locator: PkIndexDataFileLocator, file_path: &str) -> Self {
        let writer = IcebergWriterMock::new(file_path).with_data_file_locator(locator);
        Self::build(input_schema(), MAX_BATCH_ROWS, writer).await
    }

    async fn build(input_schema: Schema, max_batch_rows: usize, writer: IcebergWriterMock) -> Self {
        let data_file_type = match writer.data_file_locator {
            Some(_) => DataType::Bytea,
            None => DataType::Varchar,
        };
        let store = MemoryStateStore::new();
        let state_table =
            create_pk_index_state_table(store, TableId::new(1), data_file_type.clone()).await;
        let written_chunks = writer.written_chunks();

        let (left_tx, left_source) = MockSource::channel();
        let left_input = left_source.into_executor(input_schema, vec![0]);
        let (right_tx, right_source) = MockSource::channel();
        let right_input = right_source.into_executor(
            Schema::new(vec![
                Field::with_name(DataType::Int64, "pk"),
                Field::with_name(data_file_type, "data_file"),
                Field::with_name(DataType::Int64, "position"),
            ]),
            vec![0],
        );
        let executor = WriterExecutor::new(
            ActorContext::for_test(123),
            left_input,
            right_input,
            vec![0],
            state_table,
            writer,
            CHUNK_SIZE,
            LOOKUP_CONCURRENCY,
            max_batch_rows,
            SinkId::new(0),
            LocalBarrierManager::for_test(),
        )
        .boxed()
        .execute();

        Self {
            left_tx,
            right_tx,
            executor,
            written_chunks,
        }
    }

    async fn init(&mut self) {
        self.left_tx.push_barrier(test_epoch(1), false);
        self.right_tx.push_barrier(test_epoch(1), false);
        self.executor.expect_barrier().await;
    }

    fn push_chunk(&mut self, chunk: StreamChunk) {
        self.left_tx.push_chunk(chunk);
    }

    fn push_pretty_chunk(&mut self, pretty: &str) {
        self.push_chunk(StreamChunk::from_pretty(pretty));
    }

    fn push_barrier(&mut self, epoch: u64) {
        self.left_tx.push_barrier(test_epoch(epoch), false);
        self.right_tx.push_barrier(test_epoch(epoch), false);
    }

    fn push_left_compaction_barrier(&mut self, epoch: u64, task_id: u64, action: Phase) {
        self.left_tx.send_barrier(
            Barrier::new_test_barrier(test_epoch(epoch)).with_iceberg_pk_index_compaction(
                compaction_update(SinkId::new(0), task_id.into(), action),
            ),
        );
    }

    fn push_right_barrier(&mut self, epoch: u64, task_id: u64, action: Phase) {
        self.right_tx.send_barrier(
            Barrier::new_test_barrier(test_epoch(epoch)).with_iceberg_pk_index_compaction(
                compaction_update(SinkId::new(0), task_id.into(), action),
            ),
        );
    }

    fn push_compaction_begin(&mut self, epoch: u64, task_id: u64) {
        self.push_left_compaction_barrier(epoch, task_id, Phase::Begin);
        self.push_right_barrier(epoch, task_id, Phase::Begin);
    }

    fn push_compaction_seal(&mut self, epoch: u64, task_id: u64) {
        self.push_right_barrier(epoch, task_id, Phase::End);
        self.push_left_compaction_barrier(epoch, task_id, Phase::End);
    }

    fn push_resolver_chunk(&mut self, pretty: &str) {
        self.right_tx.push_chunk(StreamChunk::from_pretty(pretty));
    }

    async fn expect_barrier(&mut self) {
        self.executor.expect_barrier().await;
    }

    async fn expect_position_chunk(&mut self, expected: Vec<(String, i64)>) {
        assert_eq!(decode_chunk(self.executor.expect_chunk().await), expected);
    }

    fn written_chunks(&self) -> Vec<StreamChunk> {
        self.written_chunks.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn test_writer_executor_insert_only() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
            + 1 10
            + 2 20
            + 3 30",
    );
    harness.push_barrier(2);

    harness.expect_barrier().await;
    assert_eq!(
        harness.written_chunks(),
        vec![StreamChunk::from_pretty(
            " I I
                + 1 10
                + 2 20
                + 3 30",
        )]
    );
}

#[tokio::test]
async fn test_writer_executor_inits_writer_after_first_barrier() {
    let (gate_tx, gate_rx) = oneshot::channel();
    let mut writer = IcebergWriterMock::new(TEST_FILE_PATH);
    writer.init_gate = Some(gate_rx);
    let init_wait_epoch = writer.init_wait_epoch.clone();
    let mut harness = WriterTestHarness::build(input_schema(), MAX_BATCH_ROWS, writer).await;

    // The first barrier is yielded while the writer is still waiting to init.
    harness.init().await;
    harness.push_pretty_chunk(
        " I I
          + 1 10",
    );
    harness.push_barrier(2);
    assert!(harness.executor.next().now_or_never().is_none());
    assert!(harness.written_chunks().is_empty());

    // Once init returns, the executor waited for the epoch before its first barrier.
    gate_tx.send(()).unwrap();
    harness.expect_barrier().await;
    assert_eq!(
        *init_wait_epoch.lock().unwrap(),
        Some(Barrier::new_test_barrier(test_epoch(1)).epoch.prev)
    );
    assert_eq!(harness.written_chunks().len(), 1);
}

#[tokio::test]
async fn test_writer_executor_insert_then_delete() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
            + 1 10
            + 2 20
            + 3 30",
    );
    harness.push_barrier(2);
    harness.expect_barrier().await;

    harness.push_pretty_chunk(
        " I I
            - 2 20",
    );
    harness.push_barrier(3);

    harness
        .expect_position_chunk(vec![test_file_position(1)])
        .await;
    harness.expect_barrier().await;
}

#[tokio::test]
async fn test_writer_executor_update_rewrites_position() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
            + 1 10",
    );
    harness.push_barrier(2);
    harness.expect_barrier().await;

    harness.push_pretty_chunk(
        " I I
            U- 1 10
            U+ 1 99",
    );
    harness.push_barrier(3);

    harness
        .expect_position_chunk(vec![test_file_position(0)])
        .await;
    harness.expect_barrier().await;

    harness.push_pretty_chunk(
        " I I
            - 1 99",
    );
    harness.push_barrier(4);

    harness
        .expect_position_chunk(vec![test_file_position(1)])
        .await;
    harness.expect_barrier().await;

    assert_eq!(
        harness.written_chunks(),
        vec![
            StreamChunk::from_pretty(
                " I I
                    + 1 10",
            ),
            StreamChunk::from_pretty(
                " I I
                    + 1 99",
            ),
        ]
    );
}

#[tokio::test]
async fn test_writer_executor_delete_then_insert_without_existing_row_is_fresh_insert() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
            - 1 10
            + 1 99",
    );
    harness.push_barrier(2);

    harness.expect_barrier().await;
    assert_eq!(
        harness.written_chunks(),
        vec![StreamChunk::from_pretty(
            " I I
                + 1 99",
        )]
    );
}

#[tokio::test]
async fn test_writer_executor_delete_then_insert_rewrites_existing_row() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
            + 1 10",
    );
    harness.push_barrier(2);
    harness.expect_barrier().await;

    harness.push_pretty_chunk(
        " I I
            - 1 10
            + 1 99",
    );
    harness.push_barrier(3);

    harness
        .expect_position_chunk(vec![test_file_position(0)])
        .await;
    harness.expect_barrier().await;

    assert_eq!(
        harness.written_chunks(),
        vec![
            StreamChunk::from_pretty(
                " I I
                    + 1 10",
            ),
            StreamChunk::from_pretty(
                " I I
                    + 1 99",
            ),
        ]
    );
}

/// Two deletes for the same PK within one chunk are inconsistent input: the PK is derived from
/// the upstream stream key, which guarantees uniqueness within a chunk. The writer panics on
/// compaction rather than silently swallowing the duplicate.
#[tokio::test]
#[should_panic(expected = "inconsistency happened")]
async fn test_writer_executor_duplicate_delete_in_same_chunk_panics() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
            + 1 10",
    );
    harness.push_barrier(2);
    harness.expect_barrier().await;

    harness.push_pretty_chunk(
        " I I
            - 1 10
            - 1 10",
    );
    harness.push_barrier(3);

    // Processing the duplicate-delete chunk panics during compaction.
    harness.expect_barrier().await;
}

/// Without batching, each chunk is written on its own, so the insert reaches Iceberg and the
/// later delete becomes a position delete.
#[tokio::test]
async fn test_writer_executor_insert_then_delete_in_different_chunks_same_checkpoint() {
    let mut harness = WriterTestHarness::with_max_batch_rows(1).await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
            + 1 10",
    );
    harness.push_pretty_chunk(
        " I I
            - 1 10",
    );
    harness.push_barrier(2);

    harness
        .expect_position_chunk(vec![test_file_position(0)])
        .await;
    harness.expect_barrier().await;
    assert_eq!(
        harness.written_chunks(),
        vec![StreamChunk::from_pretty(
            " I I
                + 1 10",
        )]
    );
}

/// Chunks that are already buffered are compacted as one batch, so an insert and a delete in
/// different chunks cancel out before reaching Iceberg.
#[tokio::test]
async fn test_writer_executor_batches_buffered_chunks() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
            + 1 10",
    );
    harness.push_pretty_chunk(
        " I I
            - 1 10",
    );
    harness.push_barrier(2);

    harness.expect_barrier().await;
    assert!(harness.written_chunks().is_empty());
}

/// A delete and an insert of the same existing PK in different chunks of one batch turn into a
/// position delete plus a fresh insert, and the index points at the new position afterwards.
#[tokio::test]
async fn test_writer_executor_batched_delete_then_insert_rewrites_existing_row() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
            + 1 10",
    );
    harness.push_barrier(2);
    harness.expect_barrier().await;

    harness.push_pretty_chunk(
        " I I
            - 1 10",
    );
    harness.push_pretty_chunk(
        " I I
            + 1 99",
    );
    harness.push_barrier(3);
    harness
        .expect_position_chunk(vec![test_file_position(0)])
        .await;
    harness.expect_barrier().await;

    harness.push_pretty_chunk(
        " I I
            - 1 99",
    );
    harness.push_barrier(4);
    harness
        .expect_position_chunk(vec![test_file_position(1)])
        .await;
    harness.expect_barrier().await;

    assert_eq!(
        harness.written_chunks(),
        vec![
            StreamChunk::from_pretty(
                " I I
                    + 1 10",
            ),
            StreamChunk::from_pretty(
                " I I
                    + 1 99",
            ),
        ]
    );
}

/// Lookups run concurrently, but position deletes and inserts keep the input record order.
#[tokio::test]
async fn test_writer_executor_concurrent_lookups_keep_record_order() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
            + 1 10
            + 2 20
            + 3 30
            + 4 40
            + 5 50
            + 6 60",
    );
    harness.push_barrier(2);
    harness.expect_barrier().await;

    harness.push_pretty_chunk(
        " I I
            - 5 50
            U- 2 20
            U+ 2 21
            - 4 40",
    );
    harness.push_pretty_chunk(
        " I I
            - 1 10
            + 7 70
            U- 6 60
            U+ 6 61",
    );
    harness.push_barrier(3);

    harness
        .expect_position_chunk(vec![
            test_file_position(4),
            test_file_position(1),
            test_file_position(3),
            test_file_position(0),
            test_file_position(5),
        ])
        .await;
    harness.expect_barrier().await;

    assert_eq!(
        harness.written_chunks()[1],
        StreamChunk::from_pretty(
            " I I
                + 2 21
                + 7 70
                + 6 61",
        )
    );

    // The rewritten rows point at their new positions.
    harness.push_pretty_chunk(
        " I I
            - 6 61
            - 2 21
            - 7 70",
    );
    harness.push_barrier(4);
    harness
        .expect_position_chunk(vec![
            test_file_position(8),
            test_file_position(6),
            test_file_position(7),
        ])
        .await;
    harness.expect_barrier().await;
}

/// A watermark ends the current batch: chunks before it are processed before the watermark is
/// forwarded, and chunks after it form a new batch.
#[tokio::test]
async fn test_writer_executor_watermark_splits_batch() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
            + 1 10",
    );
    harness.left_tx.push_int64_watermark(0, 42);
    harness.push_pretty_chunk(
        " I I
            - 1 10",
    );
    harness.push_barrier(2);

    assert!(matches!(
        harness.executor.next().await,
        Some(Ok(Message::Watermark(_)))
    ));
    assert_eq!(
        harness.written_chunks(),
        vec![StreamChunk::from_pretty(
            " I I
                + 1 10",
        )]
    );
    harness
        .expect_position_chunk(vec![test_file_position(0)])
        .await;
    harness.expect_barrier().await;
}
/// Two inserts for the same PK within one chunk are inconsistent input: the upstream stream key
/// guarantees PK uniqueness within a chunk, so the writer panics on compaction.
#[tokio::test]
#[should_panic(expected = "inconsistency happened")]
async fn test_writer_executor_duplicate_insert_in_same_chunk_panics() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
            + 1 10
            + 1 99",
    );
    harness.push_barrier(2);

    // Processing the duplicate-insert chunk panics during compaction.
    harness.expect_barrier().await;
}

#[tokio::test]
async fn test_writer_executor_insert_then_delete_in_same_chunk_is_cancelled() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
            + 1 10
            - 1 10",
    );
    harness.push_barrier(2);

    harness.expect_barrier().await;
    assert!(harness.written_chunks().is_empty());
}

#[tokio::test]
async fn test_writer_executor_normal_watermark_does_not_poll_right_input() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    harness.left_tx.push_int64_watermark(0, 42);
    assert!(matches!(
        harness.executor.next().now_or_never(),
        Some(Some(Ok(Message::Watermark(_))))
    ));

    harness.push_barrier(2);
    harness.expect_barrier().await;
}

#[tokio::test]
async fn test_writer_executor_rejects_mismatched_ordinary_update_mutation() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    let mut left_update = UpdateMutation::default();
    left_update.dropped_actors.insert(ActorId::new(456));
    let mut right_update = UpdateMutation::default();
    right_update.dropped_actors.insert(ActorId::new(789));
    let left =
        Barrier::new_test_barrier(test_epoch(2)).with_mutation(Mutation::Update(left_update));
    let right =
        Barrier::new_test_barrier(test_epoch(2)).with_mutation(Mutation::Update(right_update));
    harness.left_tx.send_barrier(left);
    harness.right_tx.send_barrier(right);

    let err = harness.executor.next().await.unwrap().unwrap_err();
    assert!(
        err.to_string().contains("mismatched left/right barriers"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn test_writer_executor_accepts_equivalent_unordered_update_mutations() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    let mut left_update = UpdateMutation::default();
    left_update
        .dropped_actors
        .extend([ActorId::new(456), ActorId::new(789), ActorId::new(1011)]);
    let mut right_update = UpdateMutation::default();
    right_update
        .dropped_actors
        .extend([ActorId::new(1011), ActorId::new(789), ActorId::new(456)]);
    let left =
        Barrier::new_test_barrier(test_epoch(2)).with_mutation(Mutation::Update(left_update));
    let right =
        Barrier::new_test_barrier(test_epoch(2)).with_mutation(Mutation::Update(right_update));
    harness.left_tx.send_barrier(left);
    harness.right_tx.send_barrier(right);
    harness.expect_barrier().await;
}

#[tokio::test]
async fn test_writer_executor_compaction_rejects_stray_end_in_normal() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;
    harness.push_compaction_seal(2, 7);

    let err = harness.executor.next().await.unwrap().unwrap_err();
    assert!(
        err.to_string().contains("unexpected End in Normal mode"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn test_writer_executor_compaction_allows_other_sink_end_in_normal() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    let barrier = Barrier::new_test_barrier(test_epoch(2))
        .with_iceberg_pk_index_compaction(compaction_update(SinkId::new(99), 7.into(), Phase::End));
    harness.left_tx.send_barrier(barrier.clone());
    harness.right_tx.send_barrier(barrier);
    harness.expect_barrier().await;
}

#[tokio::test]
async fn test_writer_executor_compaction_rejects_left_watermark_before_b2() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;
    harness.push_compaction_begin(2, 7);
    harness.expect_barrier().await;
    harness.push_right_barrier(3, 7, Phase::End);
    harness.left_tx.push_int64_watermark(0, 42);

    let err = harness.executor.next().await.unwrap().unwrap_err();
    assert!(
        err.to_string()
            .contains("received watermark from replacement input before its initial barrier"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn test_writer_executor_compaction_applies_resolver_survivors_before_resumed_input_delete() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
          + 1 10",
    );
    harness.push_barrier(2);
    harness.expect_barrier().await;

    harness.push_compaction_begin(3, 7);
    harness.expect_barrier().await;
    harness.push_resolver_chunk(
        " I T              I
          + 1 output.parquet 100",
    );
    harness.push_compaction_seal(4, 7);
    harness.expect_barrier().await;

    harness.push_pretty_chunk(
        " I I
          - 1 10",
    );
    harness.push_barrier(5);

    harness
        .expect_position_chunk(vec![("output.parquet".to_owned(), 100)])
        .await;
    harness.expect_barrier().await;
    assert_eq!(
        harness.written_chunks(),
        vec![StreamChunk::from_pretty(
            " I I
              + 1 10",
        )]
    );
}

#[tokio::test]
async fn test_writer_executor_stores_data_file_uuid() {
    let locator = PkIndexDataFileLocator::with_data_location("s3://bucket/t/data");
    let written_file = locator.file_path(Uuid::now_v7());
    let output_uuid = Uuid::now_v7();
    let mut harness =
        WriterTestHarness::with_data_file_locator(locator.clone(), &written_file).await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
          + 1 10
          + 2 20",
    );
    harness.push_barrier(2);
    harness.expect_barrier().await;

    // The resolver moves pk 2 into a compaction output file, identified by its uuid.
    harness.push_compaction_begin(3, 7);
    harness.expect_barrier().await;
    harness.right_tx.push_chunk(StreamChunk::from_rows(
        &[(
            Op::Insert,
            OwnedRow::new(vec![
                Some(ScalarImpl::Int64(2)),
                Some(ScalarImpl::Bytea(output_uuid.as_bytes().to_vec().into())),
                Some(ScalarImpl::Int64(100)),
            ]),
        )],
        &[DataType::Int64, DataType::Bytea, DataType::Int64],
    ));
    harness.push_compaction_seal(4, 7);
    harness.expect_barrier().await;

    harness.push_pretty_chunk(
        " I I
          - 1 10
          - 2 20",
    );
    harness.push_barrier(5);

    harness
        .expect_position_chunk(vec![
            (written_file, 0),
            (locator.file_path(output_uuid), 100),
        ])
        .await;
    harness.expect_barrier().await;
}

#[tokio::test]
async fn test_writer_executor_rejects_data_file_outside_uuid_layout() {
    let locator = PkIndexDataFileLocator::with_data_location("s3://bucket/t/data");
    let mut harness =
        WriterTestHarness::with_data_file_locator(locator, "s3://bucket/t/data/p=1/f.parquet")
            .await;
    harness.init().await;

    harness.push_pretty_chunk(
        " I I
          + 1 10",
    );
    harness.push_barrier(2);

    let err = harness.executor.next().await.unwrap().unwrap_err();
    assert!(
        err.to_report_string()
            .contains("does not match the pk-index layout"),
        "unexpected error: {}",
        err.to_report_string()
    );
}

#[tokio::test]
async fn test_writer_executor_compaction_rejects_replacement_input_chunk_before_b2() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;
    harness.push_compaction_begin(2, 7);
    harness.expect_barrier().await;

    harness.push_pretty_chunk(
        " I I
          + 1 10",
    );
    harness.push_right_barrier(3, 7, Phase::End);
    let err = harness.executor.next().await.unwrap().unwrap_err();
    assert!(
        err.to_string()
            .contains("received a chunk from replacement input before its initial barrier"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn test_writer_executor_compaction_forwards_b2_and_immediately_processes_e2() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;
    harness.push_compaction_begin(2, 7);
    harness.expect_barrier().await;
    harness.push_compaction_seal(3, 7);
    harness.expect_barrier().await;

    harness.push_pretty_chunk(
        " I I
          + 1 10",
    );
    harness.push_barrier(4);
    harness.expect_barrier().await;
    assert_eq!(
        harness.written_chunks(),
        vec![StreamChunk::from_pretty(
            " I I
              + 1 10",
        )]
    );
}

#[tokio::test]
async fn test_writer_executor_compaction_rejects_mismatched_left_and_right_b2() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;
    harness.push_compaction_begin(2, 7);
    harness.expect_barrier().await;
    harness.push_right_barrier(3, 7, Phase::End);
    harness.push_left_compaction_barrier(3, 8, Phase::End);

    let err = harness.executor.next().await.unwrap().unwrap_err();
    assert!(
        err.to_string().contains("mismatched left/right barriers"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn test_writer_executor_compaction_rejects_right_eof_before_b2() {
    let store = MemoryStateStore::new();
    let state_table = create_pk_index_state_table(store, TableId::new(1), DataType::Varchar).await;
    let writer = IcebergWriterMock::new(TEST_FILE_PATH);
    let (mut left_tx, left_source) = MockSource::channel();
    let (mut right_tx, right_source) = MockSource::channel();
    let left_input = left_source.into_executor(input_schema(), vec![0]);
    let right_input = right_source
        .stop_on_finish(false)
        .into_executor(Schema::empty().clone(), vec![]);
    let mut executor = WriterExecutor::new(
        ActorContext::for_test(123),
        left_input,
        right_input,
        vec![0],
        state_table,
        writer,
        CHUNK_SIZE,
        LOOKUP_CONCURRENCY,
        MAX_BATCH_ROWS,
        SinkId::new(0),
        LocalBarrierManager::for_test(),
    )
    .boxed()
    .execute();

    left_tx.push_barrier(test_epoch(1), false);
    right_tx.push_barrier(test_epoch(1), false);
    executor.expect_barrier().await;
    let begin = Barrier::new_test_barrier(test_epoch(2)).with_iceberg_pk_index_compaction(
        compaction_update(SinkId::new(0), 7.into(), Phase::Begin),
    );
    left_tx.send_barrier(begin.clone());
    right_tx.send_barrier(begin);
    executor.expect_barrier().await;
    drop(right_tx);

    let err = executor.next().await.unwrap().unwrap_err();
    assert!(
        err.to_string()
            .contains("resolver input closed before switch-to-input"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn test_writer_executor_compaction_rejects_left_eof_before_b2() {
    let store = MemoryStateStore::new();
    let state_table = create_pk_index_state_table(store, TableId::new(1), DataType::Varchar).await;
    let writer = IcebergWriterMock::new(TEST_FILE_PATH);
    let (mut left_tx, left_source) = MockSource::channel();
    let (mut right_tx, right_source) = MockSource::channel();
    let left_input = left_source
        .stop_on_finish(false)
        .into_executor(input_schema(), vec![0]);
    let right_input = right_source.into_executor(Schema::empty().clone(), vec![]);
    let mut executor = WriterExecutor::new(
        ActorContext::for_test(123),
        left_input,
        right_input,
        vec![0],
        state_table,
        writer,
        CHUNK_SIZE,
        LOOKUP_CONCURRENCY,
        MAX_BATCH_ROWS,
        SinkId::new(0),
        LocalBarrierManager::for_test(),
    )
    .boxed()
    .execute();

    left_tx.push_barrier(test_epoch(1), false);
    right_tx.push_barrier(test_epoch(1), false);
    executor.expect_barrier().await;
    let begin = Barrier::new_test_barrier(test_epoch(2)).with_iceberg_pk_index_compaction(
        compaction_update(SinkId::new(0), 7.into(), Phase::Begin),
    );
    left_tx.send_barrier(begin.clone());
    right_tx.send_barrier(begin);
    executor.expect_barrier().await;

    right_tx.send_barrier(
        Barrier::new_test_barrier(test_epoch(3)).with_iceberg_pk_index_compaction(
            compaction_update(SinkId::new(0), 7.into(), Phase::End),
        ),
    );
    drop(left_tx);

    let err = executor.next().await.unwrap().unwrap_err();
    assert!(
        err.to_string()
            .contains("replacement input closed before its initial barrier"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn test_writer_executor_two_consecutive_compactions_reuse_same_state_table_handle() {
    let mut harness = WriterTestHarness::new().await;
    harness.init().await;
    harness.push_pretty_chunk(
        " I I
          + 1 10",
    );
    harness.push_barrier(2);
    harness.expect_barrier().await;

    harness.push_compaction_begin(3, 7);
    harness.expect_barrier().await;
    harness.push_resolver_chunk(
        " I T                I
          + 1 output-1.parquet 100",
    );
    harness.push_compaction_seal(4, 7);
    harness.expect_barrier().await;

    harness.push_compaction_begin(5, 8);
    harness.expect_barrier().await;
    harness.push_resolver_chunk(
        " I T                I
          + 1 output-2.parquet 200",
    );
    harness.push_compaction_seal(6, 8);
    harness.expect_barrier().await;

    harness.push_pretty_chunk(
        " I I
          - 1 10",
    );
    harness.push_barrier(7);
    harness
        .expect_position_chunk(vec![("output-2.parquet".to_owned(), 200)])
        .await;
    harness.expect_barrier().await;
}
