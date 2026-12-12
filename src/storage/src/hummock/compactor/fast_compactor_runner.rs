// Copyright 2023 RisingWave Labs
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

use std::cmp::Ordering;
use std::collections::{HashSet, VecDeque};
use std::marker::PhantomData;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, atomic};
use std::time::Instant;

use await_tree::{InstrumentAwait, SpanExt};
use bytes::Bytes;
use itertools::Itertools;
use risingwave_common::catalog::TableId;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_hummock_sdk::compact::estimate_additional_raw_copy_metadata;
use risingwave_hummock_sdk::compact_task::CompactTask;
use risingwave_hummock_sdk::key::FullKey;
use risingwave_hummock_sdk::key_range::KeyRange;
use risingwave_hummock_sdk::sstable_info::SstableInfo;
use risingwave_hummock_sdk::table_stats::TableStats;
use risingwave_hummock_sdk::{LocalSstableInfo, can_concat};
use risingwave_pb::hummock::{PbSstableFilterLayout, PbSstableFilterType};

use crate::compaction_catalog_manager::CompactionCatalogAgentRef;
use crate::hummock::compactor::block_stream::SstableBlockStream;
use crate::hummock::compactor::compaction_utils::{
    blocked_xor_filter_key_count_threshold, estimate_output_key_count_for_task,
};
use crate::hummock::compactor::task_progress::TaskProgress;
use crate::hummock::compactor::{
    CompactionFilter, CompactionStatistics, Compactor, CompactorContext, MultiCompactionFilter,
    RemoteBuilderFactory, TaskConfig,
};
use crate::hummock::iterator::{
    NonPkPrefixSkipWatermarkState, PkPrefixSkipWatermarkState, SkipWatermarkState,
    ValueSkipWatermarkState,
};
use crate::hummock::multi_builder::{CapacitySplitTableBuilder, TableBuilderFactory};
use crate::hummock::sstable_store::SstableStoreRef;
use crate::hummock::utils::MemoryTracker;
use crate::hummock::value::HummockValue;
use crate::hummock::{
    Block, BlockHolder, BlockIterator, BlockMeta, BlockedXor8FilterBuilder,
    BlockedXor16FilterBuilder, CachePolicy, FilterBuilder, GetObjectId, HummockError,
    HummockResult, MemoryLimiter, RawBlockFormat, SstableBuilderOptions, SstableReadPartition,
    StreamingSstableWriterFactory,
};
use crate::monitor::{CompactorMetrics, StoreLocalStatistic};

mod raw_copy;
use raw_copy::RawCopyPlanner;

struct RawCopyMemory {
    _admission: Option<Arc<MemoryTracker>>,
    _additional: Option<MemoryTracker>,
}

/// Holds the metadata checked by the raw-copy preflight. The runner consumes
/// these handles in input order, so cache eviction cannot force a second open.
pub struct RawCopyInputs {
    encoding: RawBlockFormat,
    levels: [VecDeque<(SstableInfo, SstableReadPartition)>; 2],
    remote_io_time: Arc<AtomicU64>,
    total_read_bytes: u64,
    memory: Arc<RawCopyMemory>,
}

impl RawCopyInputs {
    pub async fn prepare(
        task: &CompactTask,
        store: &SstableStoreRef,
        output: Option<RawBlockFormat>,
        limiter: &MemoryLimiter,
        admission: Option<Arc<MemoryTracker>>,
    ) -> HummockResult<Option<Self>> {
        let Some(encoding) = output else {
            return Ok(None);
        };
        let admitted_splits = if admission.is_some() {
            task.splits.len()
        } else {
            0
        };
        let extra_bytes = estimate_additional_raw_copy_metadata(task, admitted_splits);
        let additional = if extra_bytes == 0 {
            None
        } else {
            let Some(reservation) = limiter.try_require_memory_within_quota(extra_bytes) else {
                tracing::debug!(
                    task_id = task.task_id,
                    extra_bytes,
                    "Insufficient raw-copy metadata memory"
                );
                return Ok(None);
            };
            Some(reservation)
        };
        let memory = Arc::new(RawCopyMemory {
            _admission: admission,
            _additional: additional,
        });
        let mut stats =
            scopeguard::guard(StoreLocalStatistic::default(), StoreLocalStatistic::discard);
        Self::open(task, store, encoding, &mut stats, memory).await
    }

    async fn open(
        task: &CompactTask,
        store: &SstableStoreRef,
        encoding: RawBlockFormat,
        stats: &mut StoreLocalStatistic,
        memory: Arc<RawCopyMemory>,
    ) -> HummockResult<Option<Self>> {
        let [left, right] = task.input_ssts.as_slice() else {
            return Err(HummockError::compaction_executor(
                "fast compaction requires two input levels",
            ));
        };
        let mut levels = [VecDeque::new(), VecDeque::new()];
        let mut total_read_bytes = 0;
        for (level, inputs) in [left, right].into_iter().zip_eq_fast(&mut levels) {
            for info in level.read_sstable_infos() {
                if info.filter_layout != PbSstableFilterLayout::Blocked {
                    return Ok(None);
                }
                let metadata = store
                    .meta_index_with_reservation(info, stats, memory.clone())
                    .instrument_await("stream_iter_sstable".verbose())
                    .await?;
                if metadata.format().raw_block_format() != Some(encoding) {
                    return Ok(None);
                }
                // This executor copies from one resident block directory per input.
                let Some(partition) = metadata.inline_partition() else {
                    return Ok(None);
                };
                let window = partition.block_window();
                if window.first_block != 0
                    || window.blocks.is_empty()
                    || window.end_block() != metadata.block_count()
                    || partition.upper_key(window.blocks.len()).is_none()
                {
                    return Ok(None);
                }
                total_read_bytes += info.sst_size;
                inputs.push_back((info.clone(), partition));
            }
        }
        Ok(Some(Self {
            encoding,
            levels,
            remote_io_time: stats.remote_io_time.clone(),
            total_read_bytes,
            memory,
        }))
    }
}

fn raw_copy_builder_options(
    context: &CompactorContext,
    task: &CompactTask,
) -> SstableBuilderOptions {
    let mut options: SstableBuilderOptions = context.storage_opts.as_ref().into();
    options.compression_algorithm = task.compression_algorithm.into();
    options.capacity = task.target_file_size as usize;
    let estimated_output_key_count = estimate_output_key_count_for_task(task, options.capacity);
    options.estimated_output_key_count = Some(estimated_output_key_count);
    options.filter_hash_prealloc_key_count_cap =
        blocked_xor_filter_key_count_threshold(task.blocked_xor_filter_kv_count_threshold);
    // Disable vnode key-range hints for fast compaction path by default.
    options.max_vnode_key_range_bytes = None;
    options
}

pub(crate) fn raw_copy_output(
    context: &CompactorContext,
    task: &CompactTask,
) -> Option<RawBlockFormat> {
    let filter = task.sstable_filter_type;
    if let Some(create) = context.sstable_store.formats().writer {
        let options = raw_copy_builder_options(context, task);
        let builder = create(&options, filter, PbSstableFilterLayout::Blocked);
        return if builder.supports_raw_block_filter() {
            builder.raw_block_format()
        } else {
            None
        };
    }
    match filter {
        PbSstableFilterType::SstableFilterXor8 => BlockedXor8FilterBuilder::RAW_BLOCK_FORMAT,
        PbSstableFilterType::SstableFilterXor16 => BlockedXor16FilterBuilder::RAW_BLOCK_FORMAT,
        _ => None,
    }
}

/// Streams physical SST blocks for raw copy or decoded compaction.
pub(crate) struct BlockStreamIterator {
    sstable: SstableReadPartition,
    block_stream: SstableBlockStream,
    /// When present, this is the decoded block immediately before the stream cursor.
    /// Otherwise the next block is still eligible for raw copy, or the SST is exhausted.
    iter: Option<BlockIterator>,
    task_progress: Arc<TaskProgress>,
    stats_ptr: Arc<AtomicU64>,
}

impl BlockStreamIterator {
    pub(crate) fn new(
        sstable: SstableReadPartition,
        task_progress: Arc<TaskProgress>,
        sstable_store: SstableStoreRef,
        sstable_info: SstableInfo,
        max_io_retry_times: usize,
        stats_ptr: Arc<AtomicU64>,
    ) -> Self {
        // Fast compaction streams the physical SST. The executor decides whether each block
        // can be copied or needs decoding, including table-id pruning.
        let block_count = RawCopyPlanner::new(&sstable).block_count();
        task_progress.inc_num_pending_read_io();
        Self {
            sstable,
            block_stream: SstableBlockStream::new(
                0..block_count,
                sstable_info,
                sstable_store,
                max_io_retry_times,
            ),
            iter: None,
            task_progress,
            stats_ptr,
        }
    }

    pub(crate) async fn download_next_block(&mut self) -> HummockResult<Option<(Bytes, usize)>> {
        let now = Instant::now();
        let _time_stat = scopeguard::guard(self.stats_ptr.clone(), |stats_ptr: Arc<AtomicU64>| {
            let add = (now.elapsed().as_secs_f64() * 1000.0).ceil();
            stats_ptr.fetch_add(add as u64, atomic::Ordering::Relaxed);
        });
        let block = self
            .block_stream
            .next_block(RawCopyPlanner::new(&self.sstable).block_metas(), 0)
            .await?;
        if block.is_none() {
            self.iter = None;
        }
        Ok(block)
    }

    /// Materialize writer metadata only when copying the most recently downloaded block.
    /// Decoded compaction uses the uncompressed size returned by `download_next_block` instead.
    fn current_block_raw_metadata(&self) -> (Vec<u8>, BlockMeta) {
        let block_index = self.block_stream.next_block_index() - 1;
        let planner = RawCopyPlanner::new(&self.sstable);
        (
            planner.raw_block_filter(block_index),
            planner.raw_block_meta(block_index),
        )
    }

    fn has_decoded_block(&self) -> bool {
        self.iter.is_some()
    }

    async fn ensure_block_iter(&mut self) -> HummockResult<()> {
        if self.iter.is_none() {
            let (buf, uncompressed_size) = self.download_next_block().await?.unwrap();
            self.init_block_iter(buf, uncompressed_size)?;
        }
        Ok(())
    }

    pub(crate) fn init_block_iter(
        &mut self,
        buf: Bytes,
        uncompressed_capacity: usize,
    ) -> HummockResult<()> {
        let block = Block::decode(buf, uncompressed_capacity)?;
        let mut iter = BlockIterator::new(BlockHolder::from_owned_block(Box::new(block)));
        iter.seek_to_first();
        self.iter = Some(iter);
        Ok(())
    }

    fn next_block_smallest(&self) -> &[u8] {
        RawCopyPlanner::new(&self.sstable).block_smallest_key(self.block_stream.next_block_index())
    }

    /// Upper bound used to decide whether the unread block precedes the other input.
    /// The next block's lower bound is exclusive; the SST's largest key is inclusive.
    /// Callers must compare user keys strictly to avoid copying across versions of one key.
    fn next_block_upper_bound(&self) -> &[u8] {
        RawCopyPlanner::new(&self.sstable).block_largest_key(self.block_stream.next_block_index())
    }

    /// Builder boundary for the just-downloaded block, not necessarily its last stored key.
    fn current_block_largest(&self) -> Vec<u8> {
        RawCopyPlanner::new(&self.sstable)
            .raw_block_exclusive_largest_key(self.block_stream.next_block_index())
    }

    /// Current decoded key, or a possibly shortened lower bound of the unread block.
    fn key(&self) -> FullKey<&[u8]> {
        match self.iter.as_ref() {
            Some(iter) => iter.key(),
            None => FullKey::decode(self.next_block_smallest()),
        }
    }

    pub(crate) fn is_valid(&self) -> bool {
        self.iter.is_some() || self.block_stream.has_next_block()
    }

    #[cfg(test)]
    #[cfg(feature = "failpoints")]
    pub(crate) fn iter_mut(&mut self) -> &mut BlockIterator {
        self.iter.as_mut().unwrap()
    }
}

impl Drop for BlockStreamIterator {
    fn drop(&mut self) {
        self.task_progress.dec_num_pending_read_io();
    }
}

/// Iterates over the KV-pairs of a given list of SSTs. The key-ranges of these SSTs are assumed to
/// be consecutive and non-overlapping.
struct ConcatSstableIterator {
    sstable_iter: Option<BlockStreamIterator>,
    sstables: VecDeque<(SstableInfo, SstableReadPartition)>,
    sstable_store: SstableStoreRef,
    remote_io_time: Arc<AtomicU64>,
    task_progress: Arc<TaskProgress>,
    max_io_retry_times: usize,
}

impl ConcatSstableIterator {
    /// The SSTs must have non-overlapping key ranges in ascending order.
    fn new(
        sstables: VecDeque<(SstableInfo, SstableReadPartition)>,
        sstable_store: SstableStoreRef,
        remote_io_time: Arc<AtomicU64>,
        task_progress: Arc<TaskProgress>,
        max_io_retry_times: usize,
    ) -> Self {
        Self {
            sstable_iter: None,
            sstables,
            sstable_store,
            remote_io_time,
            task_progress,
            max_io_retry_times,
        }
    }

    fn next_sstable(&mut self) {
        self.sstable_iter = self.sstables.pop_front().map(|(info, table)| {
            BlockStreamIterator::new(
                table,
                self.task_progress.clone(),
                self.sstable_store.clone(),
                info,
                self.max_io_retry_times,
                self.remote_io_time.clone(),
            )
        });
    }

    fn current_sstable(&mut self) -> &mut BlockStreamIterator {
        self.sstable_iter.as_mut().unwrap()
    }

    fn is_valid(&self) -> bool {
        self.sstable_iter.is_some()
    }
}

pub struct CompactorRunner<
    B: FilterBuilder = BlockedXor16FilterBuilder,
    C: CompactionFilter = MultiCompactionFilter,
> {
    left: Box<ConcatSstableIterator>,
    right: Box<ConcatSstableIterator>,
    task_id: u64,
    total_read_bytes: u64,
    executor: CompactTaskExecutor<RemoteBuilderFactory<StreamingSstableWriterFactory, B>, C>,
    metrics: Arc<CompactorMetrics>,
    // Field order keeps the reservation alive until both input iterators have dropped.
    _metadata_memory: Arc<RawCopyMemory>,
}

impl<B: FilterBuilder, C: CompactionFilter> CompactorRunner<B, C> {
    pub fn new(
        context: CompactorContext,
        task: CompactTask,
        inputs: RawCopyInputs,
        compaction_catalog_agent_ref: CompactionCatalogAgentRef,
        object_id_getter: Arc<dyn GetObjectId>,
        task_progress: Arc<TaskProgress>,
        compaction_filter: C,
    ) -> Self {
        let options = raw_copy_builder_options(&context, &task);
        let get_id_time = Arc::new(AtomicU64::new(0));

        let key_range = KeyRange::inf();
        let read_table_ids = HashSet::from_iter(task.get_table_ids_from_input_ssts());

        let task_config = TaskConfig {
            key_range,
            cache_policy: CachePolicy::NotFill,
            gc_delete_keys: task.gc_delete_keys,
            retain_multiple_version: false,
            table_vnode_partition: task.table_vnode_partition.clone(),
            sstable_filter_layout: PbSstableFilterLayout::Blocked,
            sstable_filter_type: task.sstable_filter_type,
            table_schemas: Default::default(),
            disable_drop_column_optimization: false,
        };
        let factory = StreamingSstableWriterFactory::new(context.sstable_store.clone());

        let builder_factory = RemoteBuilderFactory::<_, B> {
            object_id_getter,
            limiter: context.memory_limiter.clone(),
            options,
            policy: task_config.cache_policy,
            remote_rpc_cost: get_id_time,
            compaction_catalog_agent_ref: compaction_catalog_agent_ref.clone(),
            sstable_writer_factory: factory,
            expected_raw_format: Some(inputs.encoding),
            _phantom: PhantomData,
        };
        let sst_builder = CapacitySplitTableBuilder::new(
            builder_factory,
            context.compactor_metrics.clone(),
            Some(task_progress.clone()),
            task_config.table_vnode_partition.clone(),
            context
                .storage_opts
                .compactor_concurrent_uploading_sst_count,
            compaction_catalog_agent_ref.clone(),
        );
        let [left_inputs, right_inputs] = inputs.levels;
        let left = Box::new(ConcatSstableIterator::new(
            left_inputs,
            context.sstable_store.clone(),
            inputs.remote_io_time.clone(),
            task_progress.clone(),
            context.storage_opts.compactor_iter_max_io_retry_times,
        ));
        let right = Box::new(ConcatSstableIterator::new(
            right_inputs,
            context.sstable_store,
            inputs.remote_io_time,
            task_progress.clone(),
            context.storage_opts.compactor_iter_max_io_retry_times,
        ));

        // Can not consume the watermarks because the watermarks may be used by `check_compact_result`.
        let pk_prefix_state = PkPrefixSkipWatermarkState::from_safe_epoch_watermarks(
            task.pk_prefix_table_watermarks.clone(),
        );
        let non_pk_prefix_state = NonPkPrefixSkipWatermarkState::from_safe_epoch_watermarks(
            task.non_pk_prefix_table_watermarks.clone(),
            compaction_catalog_agent_ref.clone(),
        );
        let value_skip_watermark_state = ValueSkipWatermarkState::from_safe_epoch_watermarks(
            task.value_table_watermarks.clone(),
            compaction_catalog_agent_ref,
        );

        Self {
            executor: CompactTaskExecutor::new(
                sst_builder,
                task_config,
                task_progress,
                pk_prefix_state,
                non_pk_prefix_state,
                value_skip_watermark_state,
                compaction_filter,
                read_table_ids,
            ),
            left,
            right,
            task_id: task.task_id,
            total_read_bytes: inputs.total_read_bytes,
            metrics: context.compactor_metrics,
            _metadata_memory: inputs.memory,
        }
    }

    pub async fn run(mut self) -> HummockResult<(Vec<LocalSstableInfo>, CompactionStatistics)> {
        self.left.next_sstable();
        self.right.next_sstable();
        self.merge_inputs().await?;
        self.drain_remaining().await?;
        self.metrics
            .compact_fast_runner_bytes
            .inc_by(self.executor.skip_raw_block_size);
        tracing::info!(
            "OPTIMIZATION: skip {} blocks for task-{}, optimize {}% data compression",
            self.executor.skip_raw_block_count,
            self.task_id,
            self.executor.skip_raw_block_size * 100 / self.total_read_bytes,
        );

        let statistic = self.executor.take_statistics();
        let output_ssts = self.executor.builder.finish().await?;
        Compactor::report_progress(
            self.metrics.clone(),
            Some(self.executor.task_progress.clone()),
            &output_ssts,
            false,
        );
        let sst_infos = output_ssts
            .iter()
            .map(|sst| sst.sst_info.clone())
            .collect_vec();
        assert!(can_concat(&sst_infos));
        Ok((output_ssts, statistic))
    }

    /// Merge while both inputs have data, retaining partially consumed decoded blocks.
    async fn merge_inputs(&mut self) -> HummockResult<()> {
        while self.left.is_valid() && self.right.is_valid() {
            let mut ret = self
                .left
                .current_sstable()
                .key()
                .cmp(&self.right.current_sstable().key());
            if ret == Ordering::Equal {
                // Equal block lower bounds need not represent duplicate keys. Compare the
                // actual keys before choosing an input or asserting that the ranges overlap.
                self.left.current_sstable().ensure_block_iter().await?;
                self.right.current_sstable().ensure_block_iter().await?;
                ret = self
                    .left
                    .current_sstable()
                    .key()
                    .cmp(&self.right.current_sstable().key());
            }
            let (first, second) = if ret == Ordering::Less {
                (&mut self.left, &mut self.right)
            } else {
                (&mut self.right, &mut self.left)
            };
            assert!(
                ret != Ordering::Equal,
                "sst range overlap equal_key {:?}",
                self.left.current_sstable().key()
            );
            if !first.current_sstable().has_decoded_block() {
                let right_key = second.current_sstable().key();
                while first.current_sstable().is_valid() && !self.executor.builder.need_flush() {
                    let full_key =
                        FullKey::decode(first.current_sstable().next_block_upper_bound());
                    // Equality may hide more versions of the other input's user key.
                    // Only a strictly smaller upper bound is safe for raw copy.
                    if full_key.user_key.ge(&right_key.user_key) {
                        break;
                    }
                    let smallest_key =
                        FullKey::decode(first.current_sstable().next_block_smallest());
                    if !self.executor.shall_copy_raw_block(&smallest_key) {
                        break;
                    }
                    self.executor
                        .append_raw_block(first.current_sstable())
                        .await?;
                }
                if !first.current_sstable().is_valid() {
                    first.next_sstable();
                    continue;
                }
            }

            let target_key = second.current_sstable().key();
            self.executor
                .compact_block(first.current_sstable(), Some(target_key))
                .await?;
            if !first.current_sstable().is_valid() {
                first.next_sstable();
            }
        }
        Ok(())
    }

    /// Finish the remaining input after the two-way merge, including any decoded suffix.
    async fn drain_remaining(&mut self) -> HummockResult<()> {
        let rest_data = if !self.left.is_valid() {
            &mut self.right
        } else {
            &mut self.left
        };
        // The stream cursor may already be at EOF while the current decoded block still
        // has rows. Consume those rows before asking for another block or SST.
        if rest_data.is_valid() && rest_data.current_sstable().has_decoded_block() {
            self.executor
                .compact_block(rest_data.current_sstable(), None)
                .await?;
        }

        while rest_data.is_valid() {
            let sstable_iter = rest_data.current_sstable();
            while sstable_iter.is_valid() {
                let smallest_key = FullKey::decode(sstable_iter.next_block_smallest());
                if self.executor.builder.need_flush()
                    || !self.executor.shall_copy_raw_block(&smallest_key)
                {
                    self.executor.compact_block(sstable_iter, None).await?;
                } else {
                    self.executor.append_raw_block(sstable_iter).await?;
                }
            }
            rest_data.next_sstable();
        }
        Ok(())
    }
}

struct CompactTaskExecutor<F: TableBuilderFactory, C: CompactionFilter> {
    last_key: FullKey<Vec<u8>>,
    compaction_statistics: CompactionStatistics,
    last_table_id: Option<TableId>,
    last_table_stats: TableStats,
    builder: CapacitySplitTableBuilder<F>,
    task_config: TaskConfig,
    task_progress: Arc<TaskProgress>,
    pk_prefix_skip_watermark_state: PkPrefixSkipWatermarkState,
    last_key_is_delete: bool,
    progress_key_num: u32,
    skip_raw_block_count: u64,
    skip_raw_block_size: u64,
    non_pk_prefix_skip_watermark_state: NonPkPrefixSkipWatermarkState,
    value_skip_watermark_state: ValueSkipWatermarkState,
    compaction_filter: C,
    read_table_ids: HashSet<TableId>,
}

impl<F: TableBuilderFactory, C: CompactionFilter> CompactTaskExecutor<F, C> {
    fn new(
        builder: CapacitySplitTableBuilder<F>,
        task_config: TaskConfig,
        task_progress: Arc<TaskProgress>,
        pk_prefix_skip_watermark_state: PkPrefixSkipWatermarkState,
        non_pk_prefix_skip_watermark_state: NonPkPrefixSkipWatermarkState,
        value_skip_watermark_state: ValueSkipWatermarkState,
        compaction_filter: C,
        read_table_ids: HashSet<TableId>,
    ) -> Self {
        Self {
            builder,
            task_config,
            last_key: FullKey::default(),
            last_key_is_delete: false,
            compaction_statistics: CompactionStatistics::default(),
            last_table_id: None,
            last_table_stats: TableStats::default(),
            task_progress,
            pk_prefix_skip_watermark_state,
            progress_key_num: 0,
            skip_raw_block_count: 0,
            skip_raw_block_size: 0,
            non_pk_prefix_skip_watermark_state,
            value_skip_watermark_state,
            compaction_filter,
            read_table_ids,
        }
    }

    fn take_statistics(&mut self) -> CompactionStatistics {
        if let Some(last_table_id) = self.last_table_id.take() {
            self.compaction_statistics
                .delta_drop_stat
                .insert(last_table_id, std::mem::take(&mut self.last_table_stats));
        }
        std::mem::take(&mut self.compaction_statistics)
    }

    /// Read and append the next block after the caller has checked raw-copy eligibility.
    /// The builder may coalesce it; only an actual raw copy counts as skipped work.
    async fn append_raw_block(
        &mut self,
        sstable_iter: &mut BlockStreamIterator,
    ) -> HummockResult<()> {
        // Preserve the lower bound before advancing; metadata then refers to the read block.
        let smallest_key = FullKey::decode(sstable_iter.next_block_smallest()).to_vec();
        let (block, _) = sstable_iter.download_next_block().await?.unwrap();
        let (filter_data, meta) = sstable_iter.current_block_raw_metadata();
        let largest_key = sstable_iter.current_block_largest();
        let key_count = meta.total_key_count;
        if let Some(block_len) = self
            .builder
            .add_raw_block(block, filter_data, smallest_key, largest_key, meta)
            .await?
        {
            self.skip_raw_block_count += 1;
            self.skip_raw_block_size += block_len as u64;
        }
        self.may_report_process_key(key_count);
        // Decoded-key state precedes this block and must not affect subsequent rows.
        // Raw-copy eligibility has already ruled out a deleted key crossing into it.
        if !self.last_key.is_empty() {
            self.last_key = FullKey::default();
        }
        self.last_key_is_delete = false;
        Ok(())
    }

    fn reset_watermark(&mut self) {
        self.pk_prefix_skip_watermark_state.reset_watermark();
        self.non_pk_prefix_skip_watermark_state.reset_watermark();
        self.value_skip_watermark_state.reset_watermark();
    }

    #[inline(always)]
    fn should_skip_block(&self, table_id: TableId) -> bool {
        !self.read_table_ids.contains(&table_id)
    }

    #[inline(always)]
    fn may_report_process_key(&mut self, key_count: u32) {
        const PROGRESS_KEY_INTERVAL: u32 = 100;
        self.progress_key_num += key_count;
        if self.progress_key_num > PROGRESS_KEY_INTERVAL {
            self.task_progress
                .inc_progress_key(self.progress_key_num as u64);
            self.progress_key_num = 0;
        }
    }

    /// Decode on demand and compact the current block up to `target_key`. With no target,
    /// consume the whole block. Keep a partially consumed block for the next merge step.
    async fn compact_block(
        &mut self,
        sstable_iter: &mut BlockStreamIterator,
        target_key: Option<FullKey<&[u8]>>,
    ) -> HummockResult<()> {
        sstable_iter.ensure_block_iter().await?;
        let consume_whole_block = target_key.is_none();
        let target_key = target_key.unwrap_or_else(|| {
            FullKey::decode(RawCopyPlanner::new(&sstable_iter.sstable).sstable_largest_key())
        });
        let iter = sstable_iter.iter.as_mut().unwrap();
        self.reset_watermark();
        self.run(iter, target_key).await?;
        if consume_whole_block {
            assert!(
                !iter.is_valid(),
                "iter should not be valid key {:?}",
                iter.key()
            );
        }
        if !iter.is_valid() {
            sstable_iter.iter = None;
        }
        Ok(())
    }

    async fn run(
        &mut self,
        iter: &mut BlockIterator,
        target_key: FullKey<&[u8]>,
    ) -> HummockResult<()> {
        if self.should_skip_block(iter.table_id()) {
            iter.finish_block();
            return Ok(());
        }

        while iter.is_valid() && iter.key().le(&target_key) {
            let is_new_user_key =
                !self.last_key.is_empty() && iter.key().user_key != self.last_key.user_key.as_ref();
            self.compaction_statistics.iter_total_key_counts += 1;
            self.may_report_process_key(1);

            let mut drop = false;
            let value = HummockValue::from_slice(iter.value()).unwrap();
            let is_first_or_new_user_key = is_new_user_key || self.last_key.is_empty();
            if is_first_or_new_user_key {
                self.last_key.set(iter.key());
                self.last_key_is_delete = false;
            }

            // See note in `compactor_runner.rs`.
            if !self.task_config.retain_multiple_version
                && self.task_config.gc_delete_keys
                && value.is_delete()
            {
                drop = true;
                self.last_key_is_delete = true;
            } else if !self.task_config.retain_multiple_version && !is_first_or_new_user_key {
                drop = true;
            }

            if !drop && self.compaction_filter.should_delete(iter.key()) {
                drop = true;
            }

            if !drop && self.watermark_should_delete(&iter.key(), value) {
                drop = true;
                self.last_key_is_delete = true;
            }

            if self.last_table_id != Some(self.last_key.user_key.table_id) {
                if let Some(last_table_id) = self.last_table_id.take() {
                    self.compaction_statistics
                        .delta_drop_stat
                        .insert(last_table_id, std::mem::take(&mut self.last_table_stats));
                }
                self.last_table_id = Some(self.last_key.user_key.table_id);
            }

            if drop {
                self.compaction_statistics.iter_drop_key_counts += 1;

                self.last_table_stats.total_key_count -= 1;
                self.last_table_stats.total_key_size -= self.last_key.encoded_len() as i64;
                self.last_table_stats.total_value_size -= value.encoded_len() as i64;
                iter.next();
                continue;
            }
            self.builder
                .add_full_key(iter.key(), value, is_new_user_key)
                .instrument_await("fast_add_full_key".verbose())
                .await?;
            iter.next();
        }
        Ok(())
    }

    fn shall_copy_raw_block(&mut self, smallest_key: &FullKey<&[u8]>) -> bool {
        if self.should_skip_block(smallest_key.user_key.table_id) {
            // If the table id of smallest key is not in read_table_ids, we can not copy the raw block.
            return false;
        }

        if self.last_key_is_delete && self.last_key.user_key.as_ref().eq(&smallest_key.user_key) {
            // If the last key is delete tombstone, we can not append the origin block
            // because it would cause a deleted key could be see by user again.
            return false;
        }

        if self.watermark_may_delete(smallest_key) {
            return false;
        }

        // Check compaction filter
        if self.compaction_filter.should_delete(*smallest_key) {
            return false;
        }

        true
    }

    fn watermark_may_delete(&mut self, key: &FullKey<&[u8]>) -> bool {
        // Correctness requires the assumption that these PkPrefixSkipWatermarkState and NonPkPrefixSkipWatermarkState never use the `unused_put`.
        let pk_prefix_has_watermark = self.pk_prefix_skip_watermark_state.has_watermark();
        let non_pk_prefix_has_watermark = self.non_pk_prefix_skip_watermark_state.has_watermark();
        if pk_prefix_has_watermark || non_pk_prefix_has_watermark {
            let unused = vec![];
            let unused_put = HummockValue::Put(unused.as_slice());
            if (pk_prefix_has_watermark
                && self
                    .pk_prefix_skip_watermark_state
                    .should_delete(key, unused_put))
                || (non_pk_prefix_has_watermark
                    && self
                        .non_pk_prefix_skip_watermark_state
                        .should_delete(key, unused_put))
            {
                return true;
            }
        }
        self.value_skip_watermark_state.has_watermark()
            && self.value_skip_watermark_state.may_delete(key)
    }

    fn watermark_should_delete(
        &mut self,
        key: &FullKey<&[u8]>,
        value: HummockValue<&[u8]>,
    ) -> bool {
        (self.pk_prefix_skip_watermark_state.has_watermark()
            && self
                .pk_prefix_skip_watermark_state
                .should_delete(key, value))
            || (self.non_pk_prefix_skip_watermark_state.has_watermark()
                && self
                    .non_pk_prefix_skip_watermark_state
                    .should_delete(key, value))
            || (self.value_skip_watermark_state.has_watermark()
                && self.value_skip_watermark_state.should_delete(key, value))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};
    use std::sync::Arc;

    use risingwave_common::catalog::TableId;
    use risingwave_common::config::ObjectStoreConfig;
    use risingwave_common::hash::VirtualNode;
    use risingwave_common::util::epoch::test_epoch;
    use risingwave_hummock_sdk::compact_task::CompactTask;
    use risingwave_hummock_sdk::key::FullKey;
    use risingwave_hummock_sdk::level::InputLevel;
    use risingwave_object_store::object::object_metrics::ObjectStoreMetrics;
    use risingwave_object_store::object::{InMemObjectStore, ObjectStore, ObjectStoreImpl};
    use risingwave_pb::hummock::compact_task::TaskType;
    use risingwave_pb::hummock::{LevelType, PbSstableFilterLayout, PbSstableFilterType};

    use super::{CompactorRunner, RawBlockFormat, RawCopyInputs, raw_copy_output};
    use crate::compaction_catalog_manager::CompactionCatalogAgent;
    use crate::hummock::compactor::compaction_utils::can_try_fast_compaction;
    use crate::hummock::compactor::task_progress::TaskProgress;
    use crate::hummock::compactor::{CompactorContext, MultiCompactionFilter};
    use crate::hummock::iterator::test_utils::mock_sstable_store_with_object_store;
    use crate::hummock::test_utils::{
        default_builder_opt_for_test, default_opts_for_test, gen_test_sstable_impl, test_value_of,
    };
    use crate::hummock::value::HummockValue;
    use crate::hummock::{
        BlockedXor16FilterBuilder, CachePolicy, SharedComapctorObjectIdManager, Xor16FilterBuilder,
    };
    use crate::monitor::CompactorMetrics;

    fn test_key(table_id: u32, idx: usize) -> FullKey<Vec<u8>> {
        let mut table_key = VirtualNode::ZERO.to_be_bytes().to_vec();
        table_key.extend_from_slice(format!("key_test_{idx:05}").as_bytes());
        FullKey::for_test(TableId::new(table_id), table_key, test_epoch(1))
    }

    #[tokio::test]
    async fn test_fast_compact_skips_empty_table_id_sst() {
        let metrics = ObjectStoreMetrics {
            operation_latency: prometheus::HistogramVec::new(
                prometheus::HistogramOpts::new("test_fast_sst_io", "Object I/O operations"),
                &["media_type", "type"],
            )
            .unwrap(),
            ..ObjectStoreMetrics::unused()
        };
        let objects = Arc::new(ObjectStoreImpl::InMem(
            InMemObjectStore::for_test().monitored(
                Arc::new(metrics.clone()),
                Arc::new(ObjectStoreConfig::default()),
            ),
        ));
        let reads = metrics
            .operation_latency
            .with_label_values(&[objects.media_type(), "read"]);
        let sstable_store = mock_sstable_store_with_object_store(objects).await;
        let table_id_to_vnode = HashMap::from([
            (1, VirtualNode::COUNT_FOR_TEST),
            (2, VirtualNode::COUNT_FOR_TEST),
        ]);
        let table_id_to_watermark_serde = HashMap::from([(1, None), (2, None)]);

        let mut dropped_only_sst = gen_test_sstable_impl::<_, Xor16FilterBuilder>(
            default_builder_opt_for_test(),
            1,
            (0..2).map(|idx| (test_key(1, idx), HummockValue::put(test_value_of(idx)))),
            sstable_store.clone(),
            CachePolicy::NotFill,
            table_id_to_vnode.clone(),
            table_id_to_watermark_serde.clone(),
        )
        .await;
        assert_eq!(dropped_only_sst.filter_layout, PbSstableFilterLayout::Plain);
        let mut inner = dropped_only_sst.get_inner();
        inner.table_ids.clear();
        dropped_only_sst.set_inner(inner);

        let live_left_sst = gen_test_sstable_impl::<_, BlockedXor16FilterBuilder>(
            default_builder_opt_for_test(),
            2,
            (0..2).map(|idx| (test_key(2, idx), HummockValue::put(test_value_of(idx)))),
            sstable_store.clone(),
            CachePolicy::NotFill,
            table_id_to_vnode.clone(),
            table_id_to_watermark_serde.clone(),
        )
        .await;
        let live_right_sst = gen_test_sstable_impl::<_, BlockedXor16FilterBuilder>(
            default_builder_opt_for_test(),
            3,
            (2..4).map(|idx| (test_key(2, idx), HummockValue::put(test_value_of(idx)))),
            sstable_store.clone(),
            CachePolicy::NotFill,
            table_id_to_vnode,
            table_id_to_watermark_serde,
        )
        .await;

        let mut storage_opts = default_opts_for_test();
        storage_opts.enable_fast_compaction = true;
        storage_opts.compactor_fast_max_compact_task_size = u64::MAX;
        storage_opts.compactor_fast_max_compact_delete_ratio = 100;
        let context = CompactorContext::new_local_compact_context(
            Arc::new(storage_opts),
            sstable_store,
            Arc::new(CompactorMetrics::unused()),
            None,
        );

        let task = CompactTask {
            input_ssts: vec![
                InputLevel {
                    level_idx: 1,
                    level_type: LevelType::Nonoverlapping,
                    table_infos: vec![dropped_only_sst, live_left_sst],
                },
                InputLevel {
                    level_idx: 2,
                    level_type: LevelType::Nonoverlapping,
                    table_infos: vec![live_right_sst],
                },
            ],
            task_id: 42,
            target_level: 2,
            existing_table_ids: vec![TableId::new(2)],
            target_file_size: 1 << 20,
            task_type: TaskType::Dynamic,
            blocked_xor_filter_kv_count_threshold: Some(0),
            sstable_filter_type: PbSstableFilterType::SstableFilterXor16,
            ..Default::default()
        };

        assert_eq!(task.input_ssts[0].read_sstable_infos().count(), 1);
        assert!(can_try_fast_compaction(&task, &context));

        // Both inputs are V2, but the output builder must accept their actual filter bytes.
        assert!(
            RawCopyInputs::prepare(
                &task,
                &context.sstable_store,
                Some(RawBlockFormat::HummockBlockedXor8),
                &context.memory_limiter,
                None,
            )
            .await
            .unwrap()
            .is_none()
        );
        context.sstable_store.clear_meta_cache().await.unwrap();
        let before_prepare = reads.get_sample_count();
        let inputs = RawCopyInputs::prepare(
            &task,
            &context.sstable_store,
            raw_copy_output(&context, &task),
            &context.memory_limiter,
            None,
        )
        .await
        .unwrap()
        .unwrap();
        let after_prepare = reads.get_sample_count();
        assert_eq!(after_prepare - before_prepare, 2);
        context.sstable_store.clear_meta_cache().await.unwrap();
        let runner = CompactorRunner::<BlockedXor16FilterBuilder, _>::new(
            context,
            task,
            inputs,
            CompactionCatalogAgent::for_test(vec![1, 2]),
            SharedComapctorObjectIdManager::for_test(VecDeque::from([100])),
            Arc::new(TaskProgress::default()),
            MultiCompactionFilter::default(),
        );
        runner.run().await.unwrap();
        assert_eq!(reads.get_sample_count(), after_prepare);
    }
}
