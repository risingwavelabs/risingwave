// Copyright 2022 RisingWave Labs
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

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use assert_matches::assert_matches;
use futures::StreamExt;
use itertools::Itertools;
use risingwave_common::array::StreamChunk;
use risingwave_common::array::stream_chunk::StreamChunkTestExt;
use risingwave_common::catalog::{ColumnDesc, ConflictBehavior, Field, Schema, TableId};
use risingwave_common::row::Row;
use risingwave_common::types::DataType;
use risingwave_common::util::epoch::{EpochPair, test_epoch};
use risingwave_common::util::sort_util::{ColumnOrder, OrderType};
use risingwave_common::util::value_encoding::BasicSerde;
use risingwave_hummock_test::test_utils::prepare_hummock_test_env;
use risingwave_pb::stream_plan::lookup_node::ReceiveFirst;
use risingwave_storage::StateStore;
use risingwave_storage::hummock::HummockStorage;
use risingwave_storage::table::batch_table::BatchTable;

use crate::common::table::state_table::{StateTableBuilder, StateTableOpConsistencyLevel};
use crate::executor::lookup::LookupExecutor;
use crate::executor::lookup::impl_::LookupExecutorParams;
use crate::executor::test_utils::*;
use crate::executor::{
    ActorContext, AddMutation, Barrier, BarrierKind, BoxedMessageStream, Execute, Executor,
    ExecutorInfo, MaterializeExecutor, Message, Mutation, StreamKey, UpdateMutation,
};

fn arrangement_col_descs() -> Vec<ColumnDesc> {
    vec![
        ColumnDesc::named("rowid_column", 0.into(), DataType::Int64),
        ColumnDesc::named("join_column", 1.into(), DataType::Int64),
    ]
}

fn arrangement_col_arrange_rules() -> Vec<ColumnOrder> {
    vec![
        ColumnOrder::new(1, OrderType::ascending()),
        ColumnOrder::new(0, OrderType::ascending()),
    ]
}

fn arrangement_col_arrange_rules_join_key() -> Vec<ColumnOrder> {
    vec![ColumnOrder::new(1, OrderType::ascending())]
}

/// Create a test arrangement.
///
/// In this arrangement, there are two columns, with the following data flow:
///
/// | op | rowid | join |  epoch  |
/// | -- | ----- | ---- | ------- |
/// | b  |       |      | 1 -> 2  |
/// | +  | 2331  | 4    | 2       |
/// | +  | 2332  | 5    | 2       |
/// | +  | 2333  | 6    | 2       |
/// | +  | 2334  | 6    | 2       |
/// | b  |       |      | 2 -> 3  |
/// | +  | 2335  | 6    | 3       |
/// | +  | 2337  | 8    | 3       |
/// | -  | 2333  | 6    | 3       |
/// | b  |       |      | 3 -> 4  |
async fn create_arrangement<S: StateStore>(table_id: TableId, store: S) -> Executor {
    // Two columns of int32 type, the second column is arrange key.
    let columns = arrangement_col_descs();

    let column_ids = columns.iter().map(|c| c.column_id).collect_vec();

    // Prepare source chunks.
    let chunk1 = StreamChunk::from_pretty(
        "    I I
        + 2331 4
        + 2332 5
        + 2333 6
        + 2334 6",
    );

    let chunk2 = StreamChunk::from_pretty(
        "    I I
        + 2335 6
        + 2337 8
        - 2333 6",
    );

    // Prepare stream executors.
    let schema = Schema::new(
        columns
            .iter()
            .map(|col| Field::with_name(col.data_type.clone(), col.name.clone()))
            .collect_vec(),
    );

    let source = MockSource::with_messages(vec![
        Message::Barrier(Barrier::new_test_barrier(test_epoch(2))),
        Message::Chunk(chunk1),
        Message::Barrier(Barrier::new_test_barrier(test_epoch(3))),
        Message::Chunk(chunk2),
        Message::Barrier(Barrier::new_test_barrier(test_epoch(4))),
    ])
    .into_executor(schema, vec![0]);

    Executor::new(
        ExecutorInfo::for_test(
            source.schema().clone(),
            source.stream_key().to_vec(),
            "MaterializeExecutor".to_owned(),
            0,
        ),
        MaterializeExecutor::for_test(
            source,
            store,
            table_id,
            arrangement_col_arrange_rules(),
            column_ids,
            Arc::new(AtomicU64::new(0)),
            ConflictBehavior::NoCheck,
        )
        .await
        .boxed(),
    )
}

/// Create a test source.
///
/// In this arrangement, there are two columns, with the following data flow:
///
/// | op | join | rowid |  epoch  |
/// | -- | ----- | ---- | ------- |
/// | b  |       |      | 1 -> 2  |
/// | +  | 6     | 1    | 2       |
/// | b  |       |      | 2 -> 3  |
/// | -  | 6     | 1    | 3       |
/// | b  |       |      | 3 -> 4  |
fn create_source() -> Executor {
    create_source_with_chunks(
        StreamChunk::from_pretty(
            " I I
            + 6 1",
        ),
        StreamChunk::from_pretty(
            " I I
            - 6 1",
        ),
    )
}

/// Create a test source with the same schema as [`create_source`], which yields `chunk1` in
/// epoch 2 and `chunk2` in epoch 3.
fn create_source_with_chunks(chunk1: StreamChunk, chunk2: StreamChunk) -> Executor {
    let columns = [
        ColumnDesc::named("join_column", 1.into(), DataType::Int64),
        ColumnDesc::named("rowid_column", 2.into(), DataType::Int64),
    ];

    // Prepare stream executors.
    let schema = Schema::new(
        columns
            .iter()
            .map(|col| Field::with_name(col.data_type.clone(), col.name.clone()))
            .collect_vec(),
    );

    MockSource::with_messages(vec![
        Message::Barrier(Barrier::new_test_barrier(test_epoch(2))),
        Message::Chunk(chunk1),
        Message::Barrier(Barrier::new_test_barrier(test_epoch(3))),
        Message::Chunk(chunk2),
        Message::Barrier(Barrier::new_test_barrier(test_epoch(4))),
    ])
    .into_executor(schema, StreamKey::new())
}

async fn next_msg(buffer: &mut Vec<Message>, executor: &mut BoxedMessageStream) {
    buffer.push(executor.next().await.unwrap().unwrap());
}

fn check_chunk_eq(chunk1: &StreamChunk, chunk2: &StreamChunk) {
    // The non-alternate `Debug` of `StreamChunk` only prints the cardinality, so compare the
    // pretty-printed ops and rows instead. Rows matching the same join key come out of a hash set
    // in the lookup cache, so their order is not deterministic; sort before comparing.
    assert_eq!(
        chunk1.clone().sort_rows().to_pretty().to_string(),
        chunk2.clone().sort_rows().to_pretty().to_string()
    );
}

fn create_storage_table_desc(table_id: TableId) -> risingwave_pb::plan_common::StorageTableDesc {
    let col_descs = arrangement_col_descs();
    let order_rules = arrangement_col_arrange_rules();
    risingwave_pb::plan_common::StorageTableDesc {
        table_id,
        columns: col_descs.iter().map(|c| c.to_protobuf()).collect(),
        pk: order_rules.iter().map(|o| o.to_protobuf()).collect(),
        dist_key_in_pk_indices: vec![],
        value_indices: vec![0, 1],
        read_prefix_len_hint: 0,
        versioned: false,
        stream_key: vec![1, 0],
        vnode_col_idx_in_pk: None,
        retention_seconds: None,
        maybe_vnode_count: None,
    }
}

async fn create_replicated_state_table<S: StateStore>(
    store: S,
    table_id: TableId,
) -> crate::common::table::state_table::ReplicatedStateTable<S, BasicSerde> {
    let table_desc = create_storage_table_desc(table_id);
    let column_ids = arrangement_col_descs()
        .iter()
        .map(|c| c.column_id)
        .collect_vec();
    StateTableBuilder::<_, BasicSerde, true, _>::new_from_storage_table_desc(
        &table_desc,
        store,
        None,
        0.into(),
    )
    .with_op_consistency_level(StateTableOpConsistencyLevel::Inconsistent)
    .with_output_column_ids(column_ids)
    .forbid_preload_all_rows()
    .build()
    .await
}

fn create_committed_table<S: StateStore>(store: S, table_id: TableId) -> BatchTable<S> {
    let column_ids = arrangement_col_descs()
        .iter()
        .map(|c| c.column_id)
        .collect_vec();
    BatchTable::new_partial(
        store,
        column_ids,
        None,
        &create_storage_table_desc(table_id),
    )
}

async fn prepare_hummock_store(table_id: TableId) -> HummockStorage {
    let test_env = prepare_hummock_test_env().await;
    test_env.register_table_id(table_id).await;
    // Commit the initial epoch so that init_epoch's wait_for_epoch(prev) returns immediately.
    test_env
        .storage
        .start_epoch(test_epoch(1), HashSet::from_iter([table_id]));
    test_env.commit_epoch(test_epoch(1)).await;
    for epoch in [test_epoch(2), test_epoch(3), test_epoch(4)] {
        test_env
            .storage
            .start_epoch(epoch, HashSet::from_iter([table_id]));
    }
    test_env.storage
}

#[tokio::test]
async fn test_lookup_this_epoch() {
    let table_id = TableId::new(1);
    let store = prepare_hummock_store(table_id).await;
    let arrangement = create_arrangement(table_id, store.clone()).await;
    let stream = create_source();
    let info = ExecutorInfo::for_test(
        Schema::new(vec![
            Field::with_name(DataType::Int64, "join_column"),
            Field::with_name(DataType::Int64, "rowid_column"),
            Field::with_name(DataType::Int64, "rowid_column"),
            Field::with_name(DataType::Int64, "join_column"),
        ]),
        vec![1, 2],
        "LookupExecutor".to_owned(),
        0,
    );
    let lookup_executor = Box::new(LookupExecutor::new(LookupExecutorParams {
        ctx: ActorContext::for_test(0),
        info,
        arrangement,
        stream,
        arrangement_col_descs: arrangement_col_descs(),
        arrangement_order_rules: arrangement_col_arrange_rules_join_key(),
        use_current_epoch: true,
        receive_first: ReceiveFirst::Both,
        stream_join_key_indices: vec![0],
        arrange_join_key_indices: vec![1],
        null_safe: vec![false],
        column_mapping: vec![2, 3, 0, 1],
        state_table: create_replicated_state_table(store.clone(), table_id).await,
        committed_table: create_committed_table(store, table_id),
        watermark_epoch: Arc::new(AtomicU64::new(0)),
        chunk_size: 1024,
    }));
    let mut lookup_executor = lookup_executor.execute();

    let mut msgs = vec![];
    next_msg(&mut msgs, &mut lookup_executor).await;
    next_msg(&mut msgs, &mut lookup_executor).await;
    next_msg(&mut msgs, &mut lookup_executor).await;
    next_msg(&mut msgs, &mut lookup_executor).await;
    next_msg(&mut msgs, &mut lookup_executor).await;

    println!("{:#?}", msgs);

    assert_eq!(msgs.len(), 5);
    assert_matches!(msgs[0], Message::Barrier(_));
    assert_matches!(msgs[2], Message::Barrier(_));
    assert_matches!(msgs[4], Message::Barrier(_));

    let chunk1 = msgs[1].as_chunk().unwrap();
    let expected_chunk1 = StreamChunk::from_pretty(
        "    I I I I
        + 2333 6 6 1
        + 2334 6 6 1",
    );
    check_chunk_eq(chunk1, &expected_chunk1);

    let chunk2 = msgs[3].as_chunk().unwrap();
    let expected_chunk2 = StreamChunk::from_pretty(
        "    I I I I
        - 2334 6 6 1
        - 2335 6 6 1",
    );
    check_chunk_eq(chunk2, &expected_chunk2);
}

#[tokio::test]
async fn test_lookup_last_epoch() {
    let table_id = TableId::new(1);
    let store = prepare_hummock_store(table_id).await;
    let arrangement = create_arrangement(table_id, store.clone()).await;
    let stream = create_source();
    let info = ExecutorInfo::for_test(
        Schema::new(vec![
            Field::with_name(DataType::Int64, "rowid_column"),
            Field::with_name(DataType::Int64, "join_column"),
            Field::with_name(DataType::Int64, "join_column"),
            Field::with_name(DataType::Int64, "rowid_column"),
        ]),
        vec![1, 2],
        "LookupExecutor".to_owned(),
        0,
    );
    let lookup_executor = Box::new(LookupExecutor::new(LookupExecutorParams {
        ctx: ActorContext::for_test(0),
        info,
        arrangement,
        stream,
        arrangement_col_descs: arrangement_col_descs(),
        arrangement_order_rules: arrangement_col_arrange_rules_join_key(),
        use_current_epoch: false,
        receive_first: ReceiveFirst::None,
        stream_join_key_indices: vec![0],
        arrange_join_key_indices: vec![1],
        null_safe: vec![false],
        column_mapping: vec![0, 1, 2, 3],
        state_table: create_replicated_state_table(store.clone(), table_id).await,
        committed_table: create_committed_table(store, table_id),
        watermark_epoch: Arc::new(AtomicU64::new(0)),
        chunk_size: 1024,
    }));
    let mut lookup_executor = lookup_executor.execute();

    let mut msgs = vec![];
    next_msg(&mut msgs, &mut lookup_executor).await;
    next_msg(&mut msgs, &mut lookup_executor).await;
    next_msg(&mut msgs, &mut lookup_executor).await;
    next_msg(&mut msgs, &mut lookup_executor).await;

    // With HummockStateStore, the lookup table is isolated from the arrangement's store.
    // Stream chunks in epoch 1 see no arrangement data (the lookup table is empty until
    // the first ArrangeReady writes data). Stream chunks in epoch 2 see arrangement
    // data replicated from epoch 1, matching the expected prev-epoch semantics.
    assert_eq!(msgs.len(), 4);
    assert_matches!(msgs[0], Message::Barrier(_));
    assert_matches!(msgs[1], Message::Barrier(_));
    assert_matches!(msgs[3], Message::Barrier(_));

    let chunk2 = msgs[2].as_chunk().unwrap();
    let expected_chunk2 = StreamChunk::from_pretty(
        " I I    I I
        - 6 1 2333 6
        - 6 1 2334 6",
    );
    check_chunk_eq(chunk2, &expected_chunk2);
}

/// An update pair on the stream side that matches several arrangement rows must not be emitted as
/// `U-` x N followed by `U+` x N, since downstream (e.g. the hash dispatcher) requires each `U-` to
/// be directly followed by its `U+`. It is emitted as plain deletes and inserts instead.
#[tokio::test]
async fn test_lookup_update_matches_multiple_rows() {
    let table_id = TableId::new(1);
    let store = prepare_hummock_store(table_id).await;
    let arrangement = create_arrangement(table_id, store.clone()).await;
    let stream = create_source_with_chunks(
        StreamChunk::from_pretty(
            " I I
            + 6 1",
        ),
        StreamChunk::from_pretty(
            "  I I
            U- 6 1
            U+ 6 2",
        ),
    );
    let info = ExecutorInfo::for_test(
        Schema::new(vec![
            Field::with_name(DataType::Int64, "join_column"),
            Field::with_name(DataType::Int64, "rowid_column"),
            Field::with_name(DataType::Int64, "rowid_column"),
            Field::with_name(DataType::Int64, "join_column"),
        ]),
        vec![1, 2],
        "LookupExecutor".to_owned(),
        0,
    );
    let lookup_executor = Box::new(LookupExecutor::new(LookupExecutorParams {
        ctx: ActorContext::for_test(0),
        info,
        arrangement,
        stream,
        arrangement_col_descs: arrangement_col_descs(),
        arrangement_order_rules: arrangement_col_arrange_rules_join_key(),
        use_current_epoch: true,
        receive_first: ReceiveFirst::Both,
        stream_join_key_indices: vec![0],
        arrange_join_key_indices: vec![1],
        null_safe: vec![false],
        column_mapping: vec![2, 3, 0, 1],
        state_table: create_replicated_state_table(store.clone(), table_id).await,
        committed_table: create_committed_table(store, table_id),
        watermark_epoch: Arc::new(AtomicU64::new(0)),
        chunk_size: 1024,
    }));
    let mut lookup_executor = lookup_executor.execute();

    let mut msgs = vec![];
    for _ in 0..5 {
        next_msg(&mut msgs, &mut lookup_executor).await;
    }

    assert_matches!(msgs[0], Message::Barrier(_));
    assert_matches!(msgs[2], Message::Barrier(_));
    assert_matches!(msgs[4], Message::Barrier(_));

    // In epoch 3, join key 6 matches rows 2334 and 2335 of the arrangement.
    let chunk2 = msgs[3].as_chunk().unwrap();
    let expected_chunk2 = StreamChunk::from_pretty(
        "    I I I I
        - 2334 6 6 1
        - 2335 6 6 1
        + 2334 6 6 2
        + 2335 6 6 2",
    );
    check_chunk_eq(chunk2, &expected_chunk2);
}

/// Creates a lookup with the output schema `| rowid, join | join, rowid |` of the arrangement and the
/// stream, whose inputs are sent by the test.
async fn create_lookup(
    table_id: TableId,
    store: HummockStorage,
    use_current_epoch: bool,
    receive_first: ReceiveFirst,
) -> (MessageSender, MessageSender, BoxedMessageStream) {
    let field = |name| Field::with_name(DataType::Int64, name);
    let (tx_stream, stream) = MockSource::channel();
    let (tx_arrangement, arrangement) = MockSource::channel();
    let lookup = Box::new(LookupExecutor::new(LookupExecutorParams {
        ctx: ActorContext::for_test(0),
        info: ExecutorInfo::for_test(
            Schema::new(vec![
                field("rowid_column"),
                field("join_column"),
                field("join_column"),
                field("rowid_column"),
            ]),
            vec![0, 3],
            "LookupExecutor".to_owned(),
            0,
        ),
        arrangement: arrangement.stop_on_finish(false).into_executor(
            Schema::new(vec![field("rowid_column"), field("join_column")]),
            vec![0],
        ),
        stream: stream.stop_on_finish(false).into_executor(
            Schema::new(vec![field("join_column"), field("rowid_column")]),
            vec![1],
        ),
        arrangement_col_descs: arrangement_col_descs(),
        arrangement_order_rules: arrangement_col_arrange_rules_join_key(),
        use_current_epoch,
        receive_first,
        stream_join_key_indices: vec![0],
        arrange_join_key_indices: vec![1],
        null_safe: vec![false],
        column_mapping: vec![2, 3, 0, 1],
        state_table: create_replicated_state_table(store.clone(), table_id).await,
        committed_table: create_committed_table(store, table_id),
        watermark_epoch: Arc::new(AtomicU64::new(0)),
        chunk_size: 1024,
    }));
    (tx_stream, tx_arrangement, lookup.execute())
}

async fn assert_waiting(executor: &mut BoxedMessageStream) {
    let next = tokio::time::timeout(Duration::from_millis(100), executor.next()).await;
    assert!(next.is_err(), "{next:?}");
}

#[tokio::test]
async fn test_receive_first() {
    for (use_current_epoch, receive_first) in [
        (false, ReceiveFirst::None),
        (false, ReceiveFirst::Arrangement),
        (false, ReceiveFirst::Both),
        (true, ReceiveFirst::Arrangement),
        (true, ReceiveFirst::Both),
    ] {
        let table_id = TableId::new(1);
        let store = prepare_hummock_store(table_id).await;
        let (mut stream, mut arrangement, mut lookup) =
            create_lookup(table_id, store, use_current_epoch, receive_first).await;
        arrangement.push_barrier(test_epoch(2), false);
        stream.push_barrier(test_epoch(2), false);
        assert!(lookup.next().await.unwrap().unwrap().is_barrier());
        arrangement.push_chunk(StreamChunk::from_pretty("I I\n + 11 6"));
        arrangement.push_barrier(test_epoch(3), false);
        stream.push_barrier(test_epoch(3), false);
        assert!(lookup.next().await.unwrap().unwrap().is_barrier());

        arrangement.push_chunk(StreamChunk::from_pretty("I I\n + 12 6"));
        stream.push_chunk(StreamChunk::from_pretty("I I\n + 6 1"));
        if receive_first != ReceiveFirst::None {
            assert_waiting(&mut lookup).await;
            arrangement.push_barrier(test_epoch(4), false);
        }
        if receive_first == ReceiveFirst::Both {
            assert_waiting(&mut lookup).await;
            stream.push_barrier(test_epoch(4), false);
        }
        check_chunk_eq(
            lookup.next().await.unwrap().unwrap().as_chunk().unwrap(),
            &StreamChunk::from_pretty(if use_current_epoch {
                "I I I I\n + 11 6 6 1\n + 12 6 6 1"
            } else {
                "I I I I\n + 11 6 6 1"
            }),
        );
        if receive_first == ReceiveFirst::None {
            arrangement.push_barrier(test_epoch(4), false);
        }
        if receive_first != ReceiveFirst::Both {
            stream.push_barrier(test_epoch(4), false);
        }
        assert!(lookup.next().await.unwrap().unwrap().is_barrier());

        // It should throw an error instead of panic, when the input of a recovering actor ends.
        drop(arrangement);
        stream.push_barrier(test_epoch(5), false);
        lookup.next().await.unwrap().unwrap_err();
    }
}

/// The arrangement is loaded for several chunks at the same time, but the output is in the order of the
/// stream.
#[tokio::test]
async fn test_lookup_many_chunks() {
    // The arrangement has `key` rows for each key, and the row ids are `key * 1000 + n`.
    const KEYS: [i64; 5] = [0, 1, 3, 128, 300];
    let table_id = TableId::new(1);
    let store = prepare_hummock_store(table_id).await;
    let (mut stream, mut arrangement, mut lookup) =
        create_lookup(table_id, store, false, ReceiveFirst::None).await;
    arrangement.push_barrier(test_epoch(2), false);
    stream.push_barrier(test_epoch(2), false);
    for key in KEYS.into_iter().filter(|key| *key > 0) {
        let rows = (0..key).map(|n| format!("\n + {} {key}", key * 1000 + n));
        arrangement.push_chunk(StreamChunk::from_pretty(&format!("I I{}", rows.format(""))));
    }
    arrangement.push_barrier(test_epoch(3), false);
    stream.push_barrier(test_epoch(3), false);

    let stream_keys = (0..100)
        .map(|n| KEYS[n * 7 % 11 % KEYS.len()])
        .collect_vec();
    for (n, keys) in stream_keys.chunks(3).enumerate() {
        let rows = (keys.iter().enumerate()).map(|(i, key)| format!("\n + {key} {}", n * 3 + i));
        stream.push_chunk(StreamChunk::from_pretty(&format!("I I{}", rows.format(""))));
    }
    arrangement.push_barrier(test_epoch(4), false);
    stream.push_barrier(test_epoch(4), false);

    let mut barriers = 0;
    let mut output = vec![];
    while barriers < 3 {
        match lookup.next().await.unwrap().unwrap() {
            Message::Barrier(_) => barriers += 1,
            Message::Chunk(chunk) => {
                output.extend(chunk.rows().map(|(_, row)| {
                    let int = |idx| row.datum_at(idx).unwrap().into_int64();
                    (int(3), int(2), int(0))
                }));
            }
            Message::Watermark(_) => unreachable!(),
        }
    }
    let expected = stream_keys
        .iter()
        .enumerate()
        .flat_map(|(n, key)| (0..*key).map(move |i| (n as i64, *key, key * 1000 + i)))
        .collect_vec();
    assert!(output.is_sorted_by_key(|(stream_row_id, ..)| *stream_row_id));
    output.sort();
    assert_eq!(output, expected);
}

/// While the job is behind its upstream, a lookup reads the arrangement before or after the changes that
/// the job is consuming. The rows of the arrangement input only update its cache, so it reads the rows of
/// a join key once. After the barrier that connects the job to the live upstream, it reads the
/// arrangement plus the rows of the input.
#[tokio::test]
async fn test_lookup_committed_versions() {
    let upstream_barrier = |n| Barrier::with_prev_epoch_for_test(test_epoch(n), test_epoch(n - 1));
    let barriers = [
        // The snapshot at epoch 1, for which the job has an epoch of its own
        Barrier::with_prev_epoch_for_test(2, 1).with_mutation(Mutation::Add(AddMutation {
            snapshot_backfill_epoch: Some(test_epoch(1)),
            ..Default::default()
        })),
        Barrier::with_prev_epoch_for_test(test_epoch(1), 2),
        upstream_barrier(2),
        // The changes of the epochs 3 and 4 at once
        upstream_barrier(3),
        Barrier {
            kind: BarrierKind::Barrier,
            ..upstream_barrier(4)
        },
        upstream_barrier(5).with_mutation(Mutation::Update(UpdateMutation {
            merges: [((1.into(), 1.into()), Default::default())].into(),
            ..Default::default()
        })),
        upstream_barrier(6),
    ];
    // For each epoch: the rows of the arrangement input, whether the stream has a row, and the rows of the
    // arrangement that it joins. The snapshot comes from the stream or from the arrangement input.
    let previous_epoch: [(&str, bool, &[i64]); 6] = [
        ("", true, &[1]),
        ("", false, &[]),
        ("+ 2 6", true, &[1]),
        ("", false, &[]),
        ("- 1 6\n + 3 6", true, &[1, 2]),
        ("+ 4 6", true, &[2, 3]),
    ];
    let current_epoch: [(&str, bool, &[i64]); 6] = [
        ("+ 1 6", false, &[]),
        ("", false, &[]),
        ("+ 2 6", true, &[1, 2]),
        ("", false, &[]),
        ("- 1 6\n + 3 6", true, &[2, 3]),
        ("+ 4 6", true, &[2, 3, 4]),
    ];

    for (use_current_epoch, receive_first, epochs) in [
        (false, ReceiveFirst::None, previous_epoch),
        (true, ReceiveFirst::Both, current_epoch),
    ] {
        let table_id = TableId::new(1);
        let test_env = prepare_hummock_test_env().await;
        test_env.register_table_id(table_id).await;
        let store = test_env.storage.clone();
        let start_epoch = |epoch| store.start_epoch(epoch, HashSet::from_iter([table_id]));
        let mut table = StateTableBuilder::<_, BasicSerde, false, _>::new_from_storage_table_desc(
            &create_storage_table_desc(table_id),
            store.clone(),
            None,
            0.into(),
        )
        .with_op_consistency_level(StateTableOpConsistencyLevel::Inconsistent)
        .forbid_preload_all_rows()
        .build()
        .await;
        let mut epoch = EpochPair::new_test_epoch(test_epoch(1));
        start_epoch(epoch.curr);
        table.init_epoch(epoch).await.unwrap();
        // What the upstream has committed in the epochs 1 to 4
        for change in ["+ 1", "+ 2", "- 1", "+ 3"] {
            table.write_chunk(StreamChunk::from_pretty(&format!("I I\n {change} 6")));
            epoch.inc_for_test();
            start_epoch(epoch.curr);
            table.commit_for_test(epoch).await.unwrap();
            test_env.commit_epoch(epoch.prev).await;
        }
        start_epoch(test_epoch(6));

        let ctx = ActorContext::for_test(0);
        let metrics =
            ctx.streaming_metrics
                .new_lookup_executor_metrics(table_id, ctx.id, ctx.fragment_id);
        let misses_before = metrics.lookup_cache_miss_count.get();
        let (mut stream, mut arrangement, mut lookup) =
            create_lookup(table_id, store.clone(), use_current_epoch, receive_first).await;
        let mut expected_chunk = None;
        for (n, barrier) in barriers.iter().enumerate() {
            stream.send_barrier(barrier.clone());
            arrangement.send_barrier(barrier.clone());
            if let Some(expected) = expected_chunk.take() {
                let chunk = lookup.next().await.unwrap().unwrap().into_chunk().unwrap();
                check_chunk_eq(&chunk, &expected);
            }
            assert!(lookup.next().await.unwrap().unwrap().is_barrier());

            let Some((change, has_stream_row, rows)) = epochs.get(n) else {
                break;
            };
            if !change.is_empty() {
                arrangement.push_chunk(StreamChunk::from_pretty(&format!("I I\n {change}")));
            }
            if *has_stream_row {
                stream.push_chunk(StreamChunk::from_pretty("I I\n + 6 100"));
            }
            if !rows.is_empty() {
                let rows = rows
                    .iter()
                    .map(|row| format!("\n + {row} 6 6 100"))
                    .join("");
                expected_chunk = Some(StreamChunk::from_pretty(&format!("I I I I{rows}")));
            }
        }
        assert_eq!(metrics.lookup_cache_miss_count.get() - misses_before, 1);
    }
}
