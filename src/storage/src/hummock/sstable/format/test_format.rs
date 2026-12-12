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
use risingwave_common::config::ObjectStoreConfig;
use risingwave_hummock_sdk::compact::{
    estimate_additional_raw_copy_metadata, estimate_memory_for_compact_task,
};
use risingwave_hummock_sdk::compact_task::CompactTask;
use risingwave_hummock_sdk::key::UserKeyRangeRef;
use risingwave_hummock_sdk::key_range::KeyRange;
use risingwave_hummock_sdk::level::InputLevel;
use risingwave_hummock_sdk::sstable_info::SstableInfo;
use risingwave_hummock_sdk::{HummockSstableObjectId, KeyComparator};
use risingwave_object_store::object::{
    InMemObjectStore, ObjectStore, ObjectStoreImpl, ObjectStoreRef,
};
use risingwave_pb::hummock::compact_task::{TaskStatus, TaskType};
use risingwave_pb::hummock::{LevelType, PbSstableFilterLayout, PbSstableFilterType};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use super::cache::SstableMetaCacheValue;
use super::read::{SstableReadFormat, SstableRootSummary};
use super::{
    DecodedPartition, PartitionSource, ResidentPartition, SstableFormatBuilder, SstableFormatCodec,
    SstableFormats, SstableMetadataInput, SstablePartitionFilter, SstableWriteTail,
    SstableWriterFormat, SstableWrittenMetadata, append_meta_trailer,
};
use crate::compaction_catalog_manager::CompactionCatalogAgent;
use crate::hummock::compactor::CompactorContext;
use crate::hummock::compactor::compaction_utils::{
    can_try_fast_compaction, estimate_task_output_capacity, generate_splits,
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
    MemoryLimiter, SharedComapctorObjectIdManager, Sstable, SstableBuilder, SstableBuilderOptions,
    SstableIteratorReadOptions, SstableStoreRef, get_from_sstable_info, xxhash64_verify,
};
use crate::monitor::{CompactorMetrics, ObjectStoreMetrics, StoreLocalStatistic};
use crate::store::ReadOptions;

pub(crate) const TEST_VERSION: u32 = u32::MAX;
const TRAILER_BYTES: usize = 32;

#[derive(Debug, Default)]
struct TestFormat {
    pending_hashes: Vec<u64>,
    block_hashes: Vec<Vec<u64>>,
}

#[derive(Debug, Deserialize, Serialize)]
struct TestFilter(Vec<u64>);

impl SstablePartitionFilter for TestFilter {
    fn may_match(&self, _: &[BlockMeta], _: &UserKeyRangeRef<'_>, hash: u64) -> bool {
        self.0.contains(&hash)
    }

    fn heap_size(&self) -> usize {
        size_of::<Self>() + self.0.capacity() * size_of::<u64>()
    }
}

#[derive(Debug, Deserialize, Serialize)]
struct TestPartition {
    blocks: Vec<BlockMeta>,
    filter: TestFilter,
}

#[derive(Debug, Deserialize, Serialize)]
struct TestExternalPartition {
    start: usize,
    len: usize,
    block_count: usize,
    data_bytes: u64,
    smallest_key: Vec<u8>,
}

#[derive(Debug, Deserialize, Serialize)]
struct TestDirectory {
    inline: TestPartition,
    external: Option<TestExternalPartition>,
}

impl SstableFormatBuilder for TestFormat {
    fn add_filter_key(&mut self, key: &[u8], table_id: u32) {
        self.pending_hashes
            .push(Sstable::hash_for_filter(key, table_id));
    }

    fn block_finished(&mut self, _: &BlockMeta, _: Option<Arc<MemoryLimiter>>) {
        self.block_hashes
            .push(std::mem::take(&mut self.pending_hashes));
    }

    fn approximate_metadata_len(&self) -> usize {
        0
    }

    fn finish_metadata(
        &mut self,
        input: SstableMetadataInput,
        _: Option<Arc<MemoryLimiter>>,
    ) -> HummockResult<SstableWrittenMetadata> {
        let mut blocks = input.block_metas;
        let first_len = blocks.len().div_ceil(2);
        let mut hashes = std::mem::take(&mut self.block_hashes);
        let mut bytes = Vec::new();
        let external = if first_len < blocks.len() {
            let partition = TestPartition {
                blocks: blocks.split_off(first_len),
                filter: TestFilter(hashes.split_off(first_len).into_iter().flatten().collect()),
            };
            bincode::serialize_into(&mut bytes, &partition).unwrap();
            Some(TestExternalPartition {
                start: input.data_len as usize,
                len: bytes.len(),
                block_count: partition.blocks.len(),
                data_bytes: partition
                    .blocks
                    .iter()
                    .map(|block| u64::from(block.len))
                    .sum(),
                smallest_key: partition.blocks[0].smallest_key.clone(),
            })
        } else {
            None
        };
        let root_start = bytes.len();
        let meta_offset = input.data_len + root_start as u64;
        let root = TestDirectory {
            inline: TestPartition {
                blocks,
                filter: TestFilter(hashes.into_iter().flatten().collect()),
            },
            external,
        };
        bincode::serialize_into(&mut bytes, &root).unwrap();
        bytes.put_u64_le(meta_offset);
        bytes.put_u64_le(0);
        append_meta_trailer(&mut bytes, root_start, TEST_VERSION);
        let metadata_size = bytes.len();
        Ok(SstableWrittenMetadata {
            tail: SstableWriteTail::from_encoded(bytes.into()),
            meta_offset,
            file_size: input.data_len + metadata_size as u64,
            metadata_size,
            // This tiny test codec charges the full tail generously, including decoded vectors.
            metadata_read_memory_bytes: Some(8 * metadata_size as u64 + 4096),
            filter_size: 0,
            filter_type: PbSstableFilterType::SstableFilterNone,
            filter_layout: PbSstableFilterLayout::Unspecified,
        })
    }
}

impl SstableReadFormat for TestDirectory {
    fn partition_count(&self) -> usize {
        1 + usize::from(self.external.is_some())
    }

    fn heap_size(&self) -> usize {
        size_of::<Self>()
            + self.inline.blocks.capacity() * size_of::<BlockMeta>()
            + self
                .inline
                .blocks
                .iter()
                .map(BlockMeta::estimated_heap_size)
                .sum::<usize>()
            + self.inline.filter.0.capacity() * size_of::<u64>()
            + self
                .external
                .as_ref()
                .map_or(0, |external| external.smallest_key.capacity())
    }

    fn summary(&self) -> SstableRootSummary<'_> {
        SstableRootSummary {
            version: TEST_VERSION,
            block_count: self.inline.blocks.len()
                + self.external.as_ref().map_or(0, |p| p.block_count),
            shard_count: Some(self.partition_count()),
            key_range: None,
            key_count: None,
            filter_bytes: None,
            estimated_size: None,
        }
    }

    fn partitions_for_key_range(&self, range: &KeyRange) -> Range<usize> {
        let first = usize::from(self.external.as_ref().is_some_and(|partition| {
            !range.left.is_empty()
                && KeyComparator::compare_encoded_full_key(&range.left, &partition.smallest_key)
                    .is_ge()
        }));
        first..self.partition_count()
    }

    fn partition_block_range(&self, ordinal: usize) -> Option<Range<usize>> {
        let inline = self.inline.blocks.len();
        match ordinal {
            0 => Some(0..inline),
            1 => self
                .external
                .as_ref()
                .map(|p| inline..inline + p.block_count),
            _ => None,
        }
    }

    fn partition_smallest_key(&self, ordinal: usize) -> Option<&[u8]> {
        match ordinal {
            0 => self
                .inline
                .blocks
                .first()
                .map(|b| b.smallest_key.as_slice()),
            1 => self.external.as_ref().map(|p| p.smallest_key.as_slice()),
            _ => None,
        }
    }

    fn partition(&self, ordinal: usize) -> Option<PartitionSource<'_>> {
        match ordinal {
            0 => Some(PartitionSource::Resident(ResidentPartition {
                first_block: 0,
                blocks: &self.inline.blocks,
                filter: Some(&self.inline.filter),
                upper_key: self.partition_smallest_key(1),
            })),
            1 => self.external.as_ref().map(|p| PartitionSource::Object {
                range: p.start..p.start + p.len,
                first_block: self.inline.blocks.len(),
            }),
            _ => None,
        }
    }

    fn decode_partition(&self, _: usize, bytes: &[u8]) -> HummockResult<DecodedPartition> {
        let partition: TestPartition =
            bincode::deserialize(bytes).map_err(|e| HummockError::decode_error(e.to_string()))?;
        Ok(DecodedPartition::new(
            partition.blocks,
            Some(Box::new(partition.filter)),
        ))
    }

    fn for_each_split_point(&self, visit: &mut dyn FnMut(u64, &[u8])) -> HummockResult<()> {
        for block in &self.inline.blocks {
            visit(u64::from(block.len), &block.smallest_key);
        }
        if let Some(external) = &self.external {
            visit(external.data_bytes, &external.smallest_key);
        }
        Ok(())
    }
}

fn decode_root(
    _: HummockSstableObjectId,
    bytes: &[u8],
    _: u64,
    _: bool,
    _: u32,
) -> HummockResult<SstableMetaCacheValue> {
    let body_len = bytes
        .len()
        .checked_sub(TRAILER_BYTES)
        .ok_or_else(|| HummockError::decode_error("test directory has no trailer"))?;
    let checksum = (&bytes[body_len + 16..]).get_u64_le();
    xxhash64_verify(&bytes[..body_len + 16], checksum)?;
    let root: TestDirectory = bincode::deserialize(&bytes[..body_len])
        .map_err(|e| HummockError::decode_error(e.to_string()))?;
    Ok(SstableMetaCacheValue::directory(root))
}

fn create_test_writer(
    _: &SstableBuilderOptions,
    _: PbSstableFilterType,
    _: PbSstableFilterLayout,
) -> Box<dyn SstableFormatBuilder> {
    Box::new(TestFormat::default())
}

pub(crate) fn formats(write: bool) -> SstableFormats {
    static TEST_READERS: &[SstableFormatCodec] = &[SstableFormatCodec {
        version: TEST_VERSION,
        decode: decode_root,
        footer_bytes: TRAILER_BYTES,
        embedded_offset: Some(|footer, _, _| {
            Ok((&footer[footer.len() - TRAILER_BYTES..]).get_u64_le())
        }),
    }];
    SstableFormats {
        readers: TEST_READERS,
        writer: write.then_some(create_test_writer as SstableWriterFormat),
    }
}

pub(crate) async fn upload(store: &SstableStoreRef, id: u64, rows: Range<usize>) -> SstableInfo {
    let options = default_builder_opt_for_test();
    let mut builder = SstableBuilder::new(
        id,
        store
            .clone()
            .create_sst_writer(id, default_writer_opt_for_test()),
        BlockedXor16FilterBuilder::create(options.filter_builder_options()),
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

pub(crate) fn monitored_objects() -> (ObjectStoreRef, ObjectStoreMetrics) {
    let metrics = ObjectStoreMetrics {
        operation_latency: prometheus::HistogramVec::new(
            prometheus::HistogramOpts::new("test_format_io", "Test format object requests"),
            &["media_type", "type"],
        )
        .unwrap(),
        read_bytes: prometheus::IntCounter::new("test_format_bytes", "Test format read bytes")
            .unwrap(),
        ..ObjectStoreMetrics::unused()
    };
    let objects = Arc::new(ObjectStoreImpl::InMem(
        InMemObjectStore::for_test().monitored(
            Arc::new(metrics.clone()),
            Arc::new(ObjectStoreConfig::default()),
        ),
    ));
    (objects, metrics)
}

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
    assert_eq!(root.format().summary().version, TEST_VERSION);
    assert_eq!(reads.get_sample_count() - before_reads, 1);
    assert_eq!(
        metrics.read_bytes.get() - before_bytes,
        info.file_size - info.meta_offset
    );
    let Some(PartitionSource::Object { range, .. }) = root.format().partition(1) else {
        panic!("expected an external partition")
    };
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
    assert!(can_try_fast_compaction(&task, &context));
    let source_preflight_limit = MemoryLimiter::new(u64::MAX);
    assert!(
        RawCopyInputs::prepare(
            &task,
            &cold,
            Some(crate::hummock::RawBlockFormat::HummockBlockedXor16),
            &source_preflight_limit,
            None,
        )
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
            .format()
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
    assert!(can_try_fast_compaction(&task, &context));
    let base = estimate_memory_for_compact_task(
        &task,
        (context.storage_opts.block_size_kb as u64) << 10,
        context
            .storage_opts
            .object_store_config
            .s3
            .recv_buffer_size
            .unwrap_or(6 << 20) as u64,
        estimate_task_output_capacity(context.clone(), &task) as u64,
    );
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
