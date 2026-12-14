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

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use bytes::{Buf, BufMut};
use risingwave_hummock_sdk::compact::{
    estimate_additional_raw_copy_metadata, estimate_memory_for_compact_task,
};
use risingwave_hummock_sdk::compact_task::CompactTask;
use risingwave_hummock_sdk::key_range::KeyRange;
use risingwave_hummock_sdk::level::InputLevel;
use risingwave_hummock_sdk::sstable_info::SstableInfo;
use risingwave_pb::hummock::compact_task::{TaskStatus, TaskType};
use risingwave_pb::hummock::{LevelType, PbSstableFilterLayout, PbSstableFilterType};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use super::read::MetadataIndex;
use super::{
    EncodedMetadata, FooterLayout, FormatDescriptor, FormatId, FormatRegistry, IndexEntry,
    MetadataBuilder, MetadataInput, MetadataWindow, append_meta_trailer,
};
use crate::compaction_catalog_manager::CompactionCatalogAgent;
use crate::hummock::compactor::CompactorContext;
use crate::hummock::compactor::compaction_utils::{
    calculate_task_parallelism, estimate_task_output_capacity, generate_splits, raw_copy_candidate,
};
use crate::hummock::compactor::compactor_runner::compact_with_agent;
use crate::hummock::compactor::fast_compactor_runner::RawCopyInputs;
use crate::hummock::iterator::test_utils::{
    mock_sstable_store_with_formats, mock_sstable_store_with_object_store,
};
use crate::hummock::iterator::{BackwardConcatIterator, ConcatIterator, HummockIterator};
use crate::hummock::test_utils::{
    default_builder_opt_for_test, default_opts_for_test, default_writer_opt_for_test, test_key_of,
    test_value_of,
};
use crate::hummock::{
    BlockMeta, BlockedXor16FilterBuilder, FilterBuilder, HummockError, HummockResult, HummockValue,
    MemoryLimiter, SharedComapctorObjectIdManager, SstableBuilder, SstableBuilderOptions,
    SstableIteratorReadOptions, SstableStoreRef, Xor16FilterBuilder, XorFilterReader,
    get_from_sstable_info, xxhash64_verify,
};
use crate::monitor::{CompactorMetrics, StoreLocalStatistic};
use crate::store::ReadOptions;

pub(crate) const TEST_VERSION: u32 = u32::MAX;
const TRAILER_BYTES: usize = 32;

#[derive(Default)]
struct TestFormat {
    keys: Vec<(usize, Vec<u8>, u32)>,
    block: usize,
}

#[derive(Debug, Deserialize, Serialize)]
struct TestPartition {
    blocks: Vec<BlockMeta>,
    filter: Vec<u8>,
}

#[derive(Debug, Deserialize, Serialize)]
struct TestEntry {
    object_range: Range<usize>,
    blocks: Range<usize>,
    data_bytes: u64,
    smallest_key: Vec<u8>,
}

#[derive(Debug, Deserialize, Serialize)]
struct TestIndex(Vec<TestEntry>);

impl MetadataBuilder for TestFormat {
    fn add_filter_key(&mut self, key: &[u8], table_id: u32) {
        self.keys.push((self.block, key.to_vec(), table_id));
    }

    fn block_finished(&mut self, _: &BlockMeta, _: Option<Arc<MemoryLimiter>>) {
        self.block += 1;
    }

    fn approximate_metadata_len(&self) -> usize {
        0
    }

    fn finish_metadata(
        &mut self,
        input: MetadataInput,
        _: Option<Arc<MemoryLimiter>>,
    ) -> HummockResult<EncodedMetadata> {
        let mut bytes = Vec::new();
        let mut entries = Vec::new();
        let mut keys = self.keys.iter().peekable();
        let mut first = 0;
        for blocks in input
            .block_metas
            .chunks(input.block_metas.len().div_ceil(2))
        {
            let end = first + blocks.len();
            let mut filter = Xor16FilterBuilder::new(0);
            while let Some((_, key, table)) = keys.next_if(|(block, _, _)| *block < end) {
                filter.add_key(key, *table);
            }
            let start = input.data_len as usize + bytes.len();
            let partition = TestPartition {
                blocks: blocks.to_vec(),
                filter: filter.finish(None).unwrap(),
            };
            bincode::serialize_into(&mut bytes, &partition).unwrap();
            entries.push(TestEntry {
                object_range: start..input.data_len as usize + bytes.len(),
                blocks: first..end,
                data_bytes: blocks.iter().map(|block| u64::from(block.len)).sum(),
                smallest_key: blocks[0].smallest_key.clone(),
            });
            first = end;
        }
        let root_start = bytes.len();
        EncodedMetadata::indexed(
            bytes,
            |buf| {
                bincode::serialize_into(&mut *buf, &TestIndex(entries)).unwrap();
                buf.put_u64_le(input.data_len + root_start as u64);
                buf.put_u64_le(0);
                append_meta_trailer(buf, root_start, TEST_VERSION);
            },
            |root_bytes| 8 * (root_bytes + root_start as u64) + 4096,
            0,
            PbSstableFilterType::SstableFilterNone,
            PbSstableFilterLayout::Unspecified,
        )
    }
}

impl MetadataIndex for TestIndex {
    fn entry_count(&self) -> usize {
        self.0.len()
    }

    fn read_memory_bytes(&self, root_bytes: u64) -> u64 {
        let bodies: usize = self.0.iter().map(|e| e.object_range.len()).sum();
        8 * (root_bytes + bodies as u64) + 4096
    }

    fn heap_size(&self) -> usize {
        size_of::<Self>()
            + self.0.capacity() * size_of::<TestEntry>()
            + self
                .0
                .iter()
                .map(|e| e.smallest_key.capacity())
                .sum::<usize>()
    }

    fn entry(&self, ordinal: usize) -> IndexEntry<'_> {
        let entry = &self.0[ordinal];
        IndexEntry {
            smallest_key: &entry.smallest_key,
            blocks: entry.blocks.clone(),
            object_range: entry.object_range.clone(),
            estimated_data_bytes: entry.data_bytes,
        }
    }

    fn decode(&self, _: usize, bytes: &[u8]) -> HummockResult<MetadataWindow> {
        let partition: TestPartition =
            bincode::deserialize(bytes).map_err(|e| HummockError::decode_error(e.to_string()))?;
        let filter = XorFilterReader::new(&partition.filter, &partition.blocks);
        Ok(MetadataWindow::new(partition.blocks, Some(filter)))
    }
}

fn decode_root(bytes: &[u8], _: u64) -> HummockResult<Box<dyn MetadataIndex>> {
    let body_len = bytes
        .len()
        .checked_sub(TRAILER_BYTES)
        .ok_or_else(|| HummockError::decode_error("test directory has no trailer"))?;
    let checksum = (&bytes[body_len + 16..]).get_u64_le();
    xxhash64_verify(&bytes[..body_len + 16], checksum)?;
    let index: TestIndex = bincode::deserialize(&bytes[..body_len])
        .map_err(|e| HummockError::decode_error(e.to_string()))?;
    Ok(Box::new(index))
}

fn create_test_writer(
    _: &SstableBuilderOptions,
    _: PbSstableFilterType,
    _: PbSstableFilterLayout,
) -> Box<dyn MetadataBuilder> {
    Box::new(TestFormat::default())
}

pub(crate) fn formats(write: bool) -> FormatRegistry {
    FormatRegistry::new(
        &[TEST_FORMAT],
        if write { TEST_FORMAT.id } else { FormatId::V2 },
    )
    .unwrap()
}

const TEST_FORMAT: FormatDescriptor = FormatDescriptor {
    id: FormatId(TEST_VERSION),
    open: decode_root,
    footer: Some(FooterLayout {
        size: TRAILER_BYTES,
        embedded_offset: |mut footer, _| Ok(footer.get_u64_le()),
    }),
    writer: Some(create_test_writer),
};

#[test]
fn invalid_registry_is_rejected_before_opening_a_store() {
    assert!(FormatRegistry::new(&[TEST_FORMAT, TEST_FORMAT], FormatId::V2).is_err());
    assert!(
        FormatRegistry::new(
            &[FormatDescriptor {
                id: FormatId::V2,
                ..TEST_FORMAT
            }],
            FormatId::V2
        )
        .is_err()
    );
    assert!(FormatRegistry::new(&[], TEST_FORMAT.id).is_err());
    assert!(
        FormatRegistry::new(
            &[FormatDescriptor {
                writer: None,
                ..TEST_FORMAT
            }],
            TEST_FORMAT.id
        )
        .is_err()
    );
}

pub(crate) async fn upload(store: &SstableStoreRef, id: u64, rows: Range<usize>) -> SstableInfo {
    let options = default_builder_opt_for_test();
    let mut builder = SstableBuilder::<_, BlockedXor16FilterBuilder>::new_for_format(
        id,
        store
            .clone()
            .create_sst_writer(id, default_writer_opt_for_test()),
        store.formats().target(),
        options,
        CompactionCatalogAgent::for_test(vec![0_u32]),
        None,
    );
    for row in rows {
        builder
            .add_for_test(
                test_key_of(row).to_ref(),
                HummockValue::put(test_value_of(row).as_slice()),
            )
            .await
            .unwrap();
        builder.build_block().await.unwrap();
    }
    let output = builder.finish().await.unwrap();
    output.writer_output.await.unwrap().unwrap();
    output.sst_info.sst_info
}

pub(crate) use crate::hummock::iterator::test_utils::monitored_objects;

fn candidate_task(left: Vec<SstableInfo>, right: Vec<SstableInfo>) -> CompactTask {
    CompactTask {
        input_ssts: vec![
            InputLevel {
                level_idx: 1,
                level_type: LevelType::Nonoverlapping,
                table_infos: left,
            },
            InputLevel {
                level_idx: 2,
                level_type: LevelType::Nonoverlapping,
                table_infos: right,
            },
        ],
        splits: vec![KeyRange::inf()],
        task_id: 42,
        target_level: 2,
        existing_table_ids: vec![0_u32.into()],
        target_file_size: 1 << 20,
        task_type: TaskType::Dynamic,
        blocked_xor_filter_kv_count_threshold: Some(0),
        sstable_filter_type: PbSstableFilterType::SstableFilterXor16,
        ..Default::default()
    }
}

#[tokio::test]
async fn test_registered_format_uses_production_paths() {
    let (objects, metrics) = monitored_objects();
    let reads = metrics
        .operation_latency
        .with_label_values(&[objects.media_type(), "read"]);
    let writer = mock_sstable_store_with_formats(objects.clone(), formats(true)).await;
    let info = upload(&writer, 44, 2..6).await;
    assert!(info.metadata_estimate.is_some());
    let native = mock_sstable_store_with_object_store(objects.clone()).await;
    let legacy = upload(&native, 43, 0..2).await;
    let mut stats = StoreLocalStatistic::default();
    assert!(native.meta_index(&info, &mut stats).await.is_err());

    let cold = mock_sstable_store_with_formats(objects.clone(), formats(false)).await;
    let native_object = objects
        .metadata(&cold.get_sst_data_path(legacy.object_id))
        .await
        .unwrap();
    assert_eq!(
        cold.embedded_meta_offset(&native_object).await.unwrap(),
        Some(legacy.meta_offset)
    );
    let object = objects
        .metadata(&cold.get_sst_data_path(info.object_id))
        .await
        .unwrap();
    assert_eq!(
        cold.embedded_meta_offset(&object).await.unwrap(),
        Some(info.meta_offset)
    );
    let before_reads = reads.get_sample_count();
    let before_bytes = metrics.read_bytes.get();
    let root = cold.meta_index(&info, &mut stats).await.unwrap();
    assert_eq!(root.root().summary().version, TEST_VERSION);
    assert_eq!(reads.get_sample_count() - before_reads, 1);
    assert_eq!(
        metrics.read_bytes.get() - before_bytes,
        info.file_size - info.meta_offset
    );
    let range = root.root().entry(1).unwrap().object_range;
    println!(
        "root {}..{} and external {}..{}",
        info.meta_offset, info.file_size, range.start, range.end
    );
    let before_reads = reads.get_sample_count();
    let before_bytes = metrics.read_bytes.get();
    let last = test_key_of(5);
    let read_options = ReadOptions::default();
    let missing = get_from_sstable_info(
        cold.clone(),
        &info,
        last.to_ref(),
        &read_options,
        Some(u64::MAX),
        &mut stats,
    )
    .await
    .unwrap();
    assert!(missing.is_none());
    drop(missing);
    assert_eq!(reads.get_sample_count() - before_reads, 1);
    assert_eq!(metrics.read_bytes.get() - before_bytes, range.len() as u64);
    assert_eq!(stats.bloom_filter_true_negative_counts, 1);
    let found = get_from_sstable_info(
        cold.clone(),
        &info,
        last.to_ref(),
        &read_options,
        None,
        &mut stats,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        found.value(),
        HummockValue::put(test_value_of(5).as_slice())
    );
    drop(found);
    stats.discard();

    let options = Arc::new(SstableIteratorReadOptions {
        prefetch: true,
        ..Default::default()
    });
    let mut forward = ConcatIterator::new(vec![info.clone()], cold.clone(), options.clone());
    forward.rewind().await.unwrap();
    for row in 2..6 {
        assert_eq!(forward.key(), test_key_of(row).to_ref());
        assert_eq!(forward.value_meta().block_id, Some((row - 2) as u64));
        forward.next().await.unwrap();
    }
    assert!(!forward.is_valid());
    let reverse_store = mock_sstable_store_with_formats(objects.clone(), formats(false)).await;
    let mut reverse = BackwardConcatIterator::new(vec![info.clone()], reverse_store, options);
    reverse.rewind().await.unwrap();
    for row in (2..6).rev() {
        assert_eq!(reverse.key(), test_key_of(row).to_ref());
        assert_eq!(reverse.value_meta().block_id, Some((row - 2) as u64));
        reverse.next().await.unwrap();
    }
    assert!(!reverse.is_valid());

    // Split planning is root-only. A failed reservation uses the catalog
    // plan instead of issuing an object read.
    let planning_store = mock_sstable_store_with_formats(objects.clone(), formats(false)).await;
    let mut planning_options = default_opts_for_test();
    planning_options.parallel_compact_size_mb = 1;
    planning_options.compactor_max_preload_meta_file_count = 2;
    planning_options.share_buffer_compaction_worker_threads_number = 3;
    let mut planning = CompactorContext::new_local_compact_context(
        Arc::new(planning_options),
        planning_store,
        Arc::new(CompactorMetrics::unused()),
        None,
    );
    let peak = info.metadata_estimate.unwrap().read_memory_bytes;
    let before = reads.get_sample_count();
    planning.memory_limiter = Arc::new(MemoryLimiter::new(peak - 1));
    // Two SSTs offer four distinct endpoints, but only three workers are available.
    let splits = generate_splits(&[&info, &legacy], 3 << 20, &planning, 3)
        .await
        .unwrap();
    assert!(!splits.is_empty() && splits.len() <= 3, "{splits:?}");
    assert!(splits.first().unwrap().left.is_empty());
    assert!(splits.last().unwrap().right.is_empty());
    for pair in splits.windows(2) {
        assert_eq!(pair[0].right, pair[1].left);
    }
    assert_eq!(reads.get_sample_count(), before);
    planning.memory_limiter = Arc::new(MemoryLimiter::new(peak));
    generate_splits(&[&info], 2 << 20, &planning, 2)
        .await
        .unwrap();
    assert_eq!(reads.get_sample_count() - before, 1);
    assert_eq!(planning.memory_limiter.get_memory_usage(), 0);

    let mut storage_opts = default_opts_for_test();
    storage_opts.enable_fast_compaction = true;
    storage_opts.parallel_compact_size_mb = 1;
    storage_opts.share_buffer_compaction_worker_threads_number = 3;
    storage_opts.compactor_fast_max_compact_task_size = u64::MAX;
    storage_opts.compactor_fast_max_compact_delete_ratio = 100;
    let context = CompactorContext::new_local_compact_context(
        Arc::new(storage_opts),
        writer.clone(),
        Arc::new(CompactorMetrics::unused()),
        None,
    );
    // Treat the catalog filter fields as a positive hint. The actual input and the
    // selected output both decline raw copy, so production must rewrite the rows.
    assert_eq!(info.filter_type, PbSstableFilterType::SstableFilterNone);
    let mut hinted = info.clone();
    let mut inner = hinted.get_inner();
    inner.filter_layout = PbSstableFilterLayout::Blocked;
    inner.filter_type = PbSstableFilterType::SstableFilterXor16;
    hinted.set_inner(inner);
    let task = candidate_task(vec![legacy], vec![hinted]);
    assert!(raw_copy_candidate(&task, &context).is_none());
    let mut native_target = context.clone();
    native_target.sstable_store = cold.clone();
    // Use a larger catalog size only for CPU planning, then run the real small files.
    let mut large = task.clone();
    large.max_sub_compaction = 3;
    let sst = &mut large.input_ssts[0].table_infos[0];
    let mut inner = sst.get_inner();
    inner.sst_size = 2 << 20;
    sst.set_inner(inner);
    assert_eq!(calculate_task_parallelism(&large, &context), 3);
    assert_eq!(calculate_task_parallelism(&large, &native_target), 1);
    let encoding = raw_copy_candidate(&task, &native_target).unwrap();
    let source_preflight_limit = MemoryLimiter::new(u64::MAX);
    assert!(
        RawCopyInputs::prepare(&task, &cold, encoding, &source_preflight_limit, None,)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(source_preflight_limit.get_memory_usage(), 0);
    let (_stop_tx, stop_rx) = oneshot::channel();
    let ((completed, _, _), reservation) = compact_with_agent(
        context.clone(),
        task,
        stop_rx,
        SharedComapctorObjectIdManager::for_test(VecDeque::from([100])),
        CompactionCatalogAgent::for_test(vec![0_u32]),
    )
    .await;
    assert_eq!(completed.task_status, TaskStatus::Success);
    assert_eq!(completed.sorted_output_ssts.len(), 1);
    let out = &completed.sorted_output_ssts[0];
    let mut stats = StoreLocalStatistic::default();
    assert_eq!(
        cold.meta_index(out, &mut stats)
            .await
            .unwrap()
            .root()
            .summary()
            .version,
        TEST_VERSION
    );
    stats.discard();
    let mut rows = ConcatIterator::new(
        vec![out.clone()],
        cold,
        Arc::new(SstableIteratorReadOptions::default()),
    );
    rows.rewind().await.unwrap();
    for row in 0..6 {
        assert_eq!(rows.key(), test_key_of(row).to_ref());
        assert_eq!(
            rows.value(),
            HummockValue::put(test_value_of(row).as_slice())
        );
        rows.next().await.unwrap();
    }
    assert!(!rows.is_valid());
    assert!(reservation.is_some());
    drop(reservation);
    assert_eq!(context.memory_limiter.get_memory_usage(), 0);
}

fn task_budget(context: &CompactorContext, task: &CompactTask) -> u64 {
    estimate_memory_for_compact_task(
        task,
        (context.storage_opts.block_size_kb as u64) << 10,
        context
            .storage_opts
            .object_store_config
            .s3
            .recv_buffer_size
            .unwrap_or(6 << 20) as u64,
        estimate_task_output_capacity(context.clone(), task) as u64,
    )
}

#[tokio::test]
async fn legacy_indexed_input_reserves_memory_before_fetching_partitions() {
    let (objects, metrics) = monitored_objects();
    let store = mock_sstable_store_with_formats(objects.clone(), formats(true)).await;
    let mut info = upload(&store, 51, 0..4).await;
    let peak = info.metadata_estimate.unwrap().read_memory_bytes;
    let mut inner = info.get_inner();
    inner.metadata_estimate = None;
    info.set_inner(inner);
    let additional = peak - (info.file_size - info.meta_offset);
    let task = candidate_task(vec![info], vec![]);
    let mut context = CompactorContext::new_local_compact_context(
        Arc::new(default_opts_for_test()),
        store.clone(),
        Arc::new(CompactorMetrics::unused()),
        None,
    );
    let base = task_budget(&context, &task);
    let reads = metrics
        .operation_latency
        .with_label_values(&[objects.media_type(), "read"]);
    for (shortfall, status) in [
        (1, TaskStatus::NoAvailMemoryResourceCanceled),
        (0, TaskStatus::Success),
    ] {
        store.clear_meta_cache().await.unwrap();
        context.memory_limiter = Arc::new(MemoryLimiter::new(base + additional - shortfall));
        let before = reads.get_sample_count();
        let (_stop_tx, stop_rx) = oneshot::channel();
        let ((completed, _, _), reservation) = compact_with_agent(
            context.clone(),
            task.clone(),
            stop_rx,
            SharedComapctorObjectIdManager::for_test(VecDeque::from([100 + shortfall])),
            CompactionCatalogAgent::for_test(vec![0_u32]),
        )
        .await;
        assert_eq!(completed.task_status, status);
        if shortfall == 1 {
            assert_eq!(
                reads.get_sample_count() - before,
                1,
                "only the directory may be read"
            );
            assert!(completed.sorted_output_ssts.is_empty());
        } else {
            assert_eq!(completed.sorted_output_ssts[0].total_key_count, 4);
        }
        assert_eq!(context.memory_limiter.get_memory_usage(), base);
        drop(reservation);
        assert_eq!(context.memory_limiter.get_memory_usage(), 0);
    }
}

#[tokio::test]
async fn test_native_raw_copy_uses_separate_preflight_budget() {
    let (objects, _) = monitored_objects();
    let store = mock_sstable_store_with_object_store(objects).await;
    let mut inputs = VecDeque::new();
    for index in 0..4 {
        inputs.push_back(upload(&store, index as u64 + 1, index * 4..(index + 1) * 4).await);
    }
    let right = inputs.split_off(2);
    let task = candidate_task(inputs.into(), right.into());
    let mut opts = default_opts_for_test();
    opts.enable_fast_compaction = true;
    opts.compactor_fast_max_compact_task_size = u64::MAX;
    opts.compactor_fast_max_compact_delete_ratio = 100;
    let copied = prometheus::IntCounter::new("test_native_raw_bytes", "Native raw bytes").unwrap();
    let mut context = CompactorContext::new_local_compact_context(
        Arc::new(opts),
        store.clone(),
        Arc::new(CompactorMetrics {
            compact_fast_runner_bytes: copied.clone(),
            ..CompactorMetrics::unused()
        }),
        None,
    );
    assert!(raw_copy_candidate(&task, &context).is_some());
    let base = task_budget(&context, &task);
    let extra = estimate_additional_raw_copy_metadata(&task, 1);
    let all = task
        .read_input_ssts()
        .map(|sst| 4 * (sst.file_size - sst.meta_offset) + 512)
        .sum::<u64>();
    let already_admitted = task
        .input_ssts
        .iter()
        .map(|level| {
            level
                .read_sstable_infos()
                .map(|sst| sst.file_size - sst.meta_offset)
                .max()
                .unwrap()
        })
        .sum::<u64>();
    assert_eq!(extra, all - already_admitted);

    for (allow_raw, output_id) in [(false, 100_u64), (true, 200)] {
        context.memory_limiter = Arc::new(MemoryLimiter::new(base + extra - u64::from(!allow_raw)));
        store.clear_meta_cache().await.unwrap();
        let (_stop_tx, stop_rx) = oneshot::channel();
        let ((output, _, _), reservation) = compact_with_agent(
            context.clone(),
            task.clone(),
            stop_rx,
            SharedComapctorObjectIdManager::for_test(VecDeque::from([output_id])),
            CompactionCatalogAgent::for_test(vec![0_u32]),
        )
        .await;
        assert_eq!(output.task_status, TaskStatus::Success);
        assert_eq!(copied.get() > 0, allow_raw);
        assert_eq!(context.memory_limiter.get_memory_usage(), base);
        drop(reservation);
        assert_eq!(context.memory_limiter.get_memory_usage(), 0);
        let mut rows = ConcatIterator::new(
            output.sorted_output_ssts,
            store.clone(),
            Arc::new(SstableIteratorReadOptions::default()),
        );
        rows.rewind().await.unwrap();
        for row in 0..16 {
            assert_eq!(rows.key(), test_key_of(row).to_ref());
            assert_eq!(
                rows.value(),
                HummockValue::put(test_value_of(row).as_slice())
            );
            rows.next().await.unwrap();
        }
        assert!(!rows.is_valid());
    }
}

#[tokio::test]
async fn rejects_unexpected_writer_version_before_upload() {
    const OTHER: FormatId = FormatId(TEST_VERSION - 1);
    let registry = FormatRegistry::new(
        &[FormatDescriptor {
            id: OTHER,
            ..TEST_FORMAT
        }],
        OTHER,
    )
    .unwrap();
    let (objects, _) = monitored_objects();
    let store = mock_sstable_store_with_formats(objects.clone(), registry).await;
    let mut builder = SstableBuilder::<_, BlockedXor16FilterBuilder>::new_for_format(
        66_u64,
        store
            .clone()
            .create_sst_writer(66_u64, default_writer_opt_for_test()),
        store.formats().target(),
        default_builder_opt_for_test(),
        CompactionCatalogAgent::for_test(vec![0_u32]),
        None,
    );
    builder
        .add_for_test(
            test_key_of(0).to_ref(),
            HummockValue::put(b"value".as_slice()),
        )
        .await
        .unwrap();
    assert!(builder.finish().await.is_err());
    assert!(
        objects
            .metadata(&store.get_sst_data_path(66_u64))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn weighted_splits_respect_admission_for_virtual_ssts() {
    let (objects, _) = monitored_objects();
    let store = mock_sstable_store_with_object_store(objects).await;
    let mut options = default_opts_for_test();
    options.parallel_compact_size_mb = 1;
    options.share_buffer_compaction_worker_threads_number = 4;
    let context = CompactorContext::new_local_compact_context(
        Arc::new(options),
        store.clone(),
        Arc::new(CompactorMetrics::unused()),
        None,
    );
    let mut builder = SstableBuilder::<_, BlockedXor16FilterBuilder>::new_for_format(
        67_u64,
        store
            .clone()
            .create_sst_writer(67_u64, default_writer_opt_for_test()),
        store.formats().target(),
        default_builder_opt_for_test(),
        CompactionCatalogAgent::for_test(vec![0_u32]),
        None,
    );
    let data = vec![1; 128 * 1024];
    for i in 0..40 {
        builder
            .add_for_test(test_key_of(i).to_ref(), HummockValue::put(data.as_slice()))
            .await
            .unwrap();
        builder.build_block().await.unwrap();
    }
    let output = builder.finish().await.unwrap();
    output.writer_output.await.unwrap().unwrap();
    let mut info = output.sst_info.sst_info.get_inner();
    info.key_range.left = test_key_of(4).encode().into();
    info.key_range.right = test_key_of(36).encode().into();
    info.key_range.right_exclusive = true;
    info.sst_size = 2 << 20;
    let info = SstableInfo::from(info);
    let splits = generate_splits(&[&info], info.sst_size, &context, 2)
        .await
        .unwrap();
    assert_eq!(splits.len(), 2);
    assert_eq!(splits[0].right, splits[1].left);
    assert_eq!(
        risingwave_hummock_sdk::key::FullKey::decode(&splits[1].left).user_key,
        test_key_of(12).to_ref().user_key
    );
}
