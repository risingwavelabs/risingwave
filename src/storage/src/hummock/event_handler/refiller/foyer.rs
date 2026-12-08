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

//! Executes Foyer refill tasks from snapshots captured before spawning.

use std::collections::HashSet;
use std::hash::Hash;
use std::ops::{Bound, Range};
use std::time::Instant;

use ::foyer::RangeBoundsExt;
use bytes::Bytes;
use futures::future::{join_all, try_join_all};
use itertools::Itertools;
use risingwave_common::bitmap::Bitmap;
use risingwave_common::hash::VirtualNode;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_hummock_sdk::compaction_group::hummock_version_ext::SstDeltaInfo;
use risingwave_hummock_sdk::key::{FullKey, vnode_range};
use risingwave_hummock_sdk::sstable_info::SstableInfo;
use risingwave_hummock_sdk::{HummockSstableObjectId, KeyComparator};
use thiserror_ext::AsReport;
use tokio::task::JoinHandle;

use super::{CacheRefillContext, TableCacheRefillContext};
use crate::hummock::sstable::SstableReadPartition;
use crate::hummock::sstable_store::SstableReadMeta;
use crate::hummock::{
    Block, BlockMeta, HummockError, HummockResult, RecentFilterTrait, SstableBlockIndex,
};
use crate::monitor::{GLOBAL_CACHE_REFILL_METRICS, StoreLocalStatistic};

pub(super) fn spawn_refill_task(
    deltas: Vec<SstDeltaInfo>,
    context: CacheRefillContext,
) -> JoinHandle<()> {
    let task = CacheRefillTask { deltas, context };
    tokio::spawn(task.run())
}

fn vnode_range_overlaps_bitmap(vnode_range: (usize, usize), bitmap: &Bitmap) -> bool {
    assert!(vnode_range.0 <= vnode_range.1);
    let start = vnode_range.0.min(bitmap.len());
    let end = vnode_range.1.min(bitmap.len());
    if start == end || !bitmap.any() {
        return false;
    }
    if bitmap.all() {
        return true;
    }
    (start..end).any(|vnode| bitmap.is_set(vnode))
}

impl TableCacheRefillContext {
    fn allows_normal_data_refill_block(&self, meta: &RefillMetadata, block_index: usize) -> bool {
        if self.policy.is_unscoped_enabled() {
            return true;
        }

        (self.policy.is_streaming_scoped()
            && self.check_table_refill_streaming_vnodes(meta, block_index))
            || (self.policy.is_serving_scoped()
                && self.check_table_refill_serving_vnodes(meta, block_index))
    }

    fn allows_insert_only_data_refill_block(
        &self,
        meta: &RefillMetadata,
        block_index: usize,
    ) -> bool {
        // Insert-only deltas have no delete-side evidence for recent/inheritance filters.
        // Only serving-owned blocks need refill, because streaming writers already populated
        // their local cache.
        (self.policy.is_unscoped_enabled() || self.policy.is_serving_scoped())
            && self.check_table_refill_serving_vnodes(meta, block_index)
    }

    fn check_table_refill_streaming_vnodes(
        &self,
        meta: &RefillMetadata,
        block_index: usize,
    ) -> bool {
        self.streaming_vnode_bitmap.as_ref().is_some_and(|bitmap| {
            let vnode_range = block_vnode_range(meta, block_index);
            vnode_range_overlaps_bitmap(vnode_range, bitmap)
        })
    }

    fn check_table_refill_serving_vnodes(&self, meta: &RefillMetadata, block_index: usize) -> bool {
        self.serving_vnode_bitmap.as_ref().is_some_and(|bitmap| {
            let vnode_range = block_vnode_range(meta, block_index);
            vnode_range_overlaps_bitmap(vnode_range, bitmap)
        })
    }
}

fn block_vnode_range(meta: &RefillMetadata, block_index: usize) -> (usize, usize) {
    let block_meta = &meta.blocks()[block_index];
    let block_smallest_key = FullKey::decode(&block_meta.smallest_key);
    // A separator in the same table includes its vnode because versions of
    // one table key can straddle blocks. A separator in another table does not
    // identify the last vnode in this block.
    let table_key_end = meta
        .upper_key(block_index + 1)
        .map(FullKey::decode)
        .filter(|key| key.user_key.table_id == block_smallest_key.user_key.table_id)
        .map_or(Bound::Unbounded, |key| {
            Bound::Included(key.user_key.table_key)
        });

    let table_key_range = (
        Bound::Included(block_smallest_key.user_key.table_key),
        table_key_end,
    );
    // Block-meta separators may shorten the table key below the vnode prefix. They are valid
    // full-key search boundaries but cannot identify a vnode, so fail open instead of panicking
    // or dropping a block that may belong to this worker.
    if match &table_key_range.0 {
        Bound::Included(key) | Bound::Excluded(key) => key.as_ref().len() < VirtualNode::SIZE,
        Bound::Unbounded => false,
    } || match &table_key_range.1 {
        Bound::Included(key) | Bound::Excluded(key) => key.as_ref().len() < VirtualNode::SIZE,
        Bound::Unbounded => false,
    } {
        return (0, VirtualNode::MAX_REPRESENTABLE.to_index() + 1);
    }
    vnode_range(&table_key_range)
}

#[derive(Clone, Debug)]
struct RefillMetadata {
    partition: SstableReadPartition,
    /// A virtual SST may end before the physical partition; deleted SSTs have no catalog bounds.
    sst_right: Option<Bytes>,
}

impl RefillMetadata {
    fn object_id(&self) -> HummockSstableObjectId {
        self.partition.block_window().object_id
    }

    fn first_block(&self) -> usize {
        self.partition.block_window().first_block
    }

    fn blocks(&self) -> &[BlockMeta] {
        self.partition.block_window().blocks
    }

    fn upper_key(&self, end: usize) -> Option<&[u8]> {
        match (
            self.partition.upper_key(end),
            self.sst_right.as_deref().filter(|right| !right.is_empty()),
        ) {
            (Some(upper), Some(right)) => Some(
                if KeyComparator::compare_encoded_full_key(upper, right).is_gt() {
                    right
                } else {
                    upper
                },
            ),
            (upper, right) => upper.or(right),
        }
    }
}

struct DataCacheRefillTaskGenerator<'a> {
    context: &'a CacheRefillContext,
    delta: &'a SstDeltaInfo,
    ssts: &'a [SstableReadMeta],
}

impl DataCacheRefillTaskGenerator<'_> {
    async fn generate_unfiltered_tasks(&self) -> Vec<DataCacheRefillTask> {
        let mut tasks = Vec::new();

        // Skip data cache refill if data disk cache is not enabled.
        if !self.context.sstable_store.block_cache().is_hybrid() {
            return tasks;
        }

        if self.delta.insert_sst_infos.is_empty() {
            return tasks;
        }

        let has_parent_ssts = !self.delta.delete_sst_object_ids.is_empty();
        // CN-written SSTs are appended to L0 without replacing parent SSTs. Other inserted SSTs
        // need delete-side evidence for recent and inheritance filtering.
        debug_assert!(has_parent_ssts || self.delta.insert_sst_level == 0);

        // Return if the target level is not in the refill levels
        if !self
            .context
            .config
            .data_refill_levels
            .contains(&self.delta.insert_sst_level)
        {
            return tasks;
        }

        let unit = self.context.config.unit;
        assert!(unit > 0, "cache refill unit must be positive");
        let check_recent = has_parent_ssts && !self.context.config.skip_recent_filter;
        let mut recent_match = None;
        for (sst_info, metadata) in self.delta.insert_sst_infos.iter().zip_eq_fast(self.ssts) {
            debug_assert_eq!(sst_info.object_id, metadata.object_id());
            debug_assert!(sst_info.table_ids.is_sorted());
            if let Some(partition) = metadata.inline_partition() {
                let meta = RefillMetadata {
                    sst_right: partition
                        .upper_key(partition.block_window().blocks.len())
                        .is_none()
                        .then(|| sst_info.key_range.right.clone()),
                    partition,
                };
                self.add_tasks(&mut tasks, sst_info, &meta, 0..meta.blocks().len());
            } else if !check_recent
                || *recent_match.get_or_insert_with(|| self.filter_by_recent_filter())
            {
                self.add_partitioned_tasks(&mut tasks, sst_info, metadata)
                    .await;
            }
        }

        if tasks.is_empty() {
            return tasks;
        }

        // Policy/vnode ownership defines refill responsibility first, but it does not bypass
        // recent admission for normal insert+delete refill.
        if check_recent && !recent_match.unwrap_or_else(|| self.filter_by_recent_filter()) {
            GLOBAL_CACHE_REFILL_METRICS
                .data_refill_filtered_total
                .inc_by(self.delta.delete_sst_object_ids.len() as u64);
            return vec![];
        }

        tasks
    }

    async fn add_partitioned_tasks(
        &self,
        tasks: &mut Vec<DataCacheRefillTask>,
        sst: &SstableInfo,
        index: &SstableReadMeta,
    ) {
        let range = &sst.key_range;
        for ordinal in index.format().partitions_for_key_range(range) {
            let shard_left =
                FullKey::decode(index.format().partition_smallest_key(ordinal).unwrap());
            let shard_right = index
                .format()
                .partition_smallest_key(ordinal + 1)
                .map(FullKey::decode);
            if !sst.table_ids.iter().any(|table_id| {
                *table_id >= shard_left.user_key.table_id
                    && shard_right.is_none_or(|key| *table_id <= key.user_key.table_id)
                    && self
                        .context
                        .table_cache_refill_context_map
                        .contains_key(table_id)
            }) {
                continue;
            }

            let mut stats = StoreLocalStatistic::default();
            let permit = match &self.context.meta_refill_concurrency {
                Some(limit) => Some(limit.acquire().await.unwrap()),
                None => None,
            };
            let shard = index
                .load_partition(&self.context.sstable_store, ordinal, &mut stats)
                .await;
            drop(permit);
            stats.discard();
            let shard = match shard {
                Ok(shard) => shard,
                Err(error) => {
                    tracing::warn!(
                        object_id = %sst.object_id,
                        shard = ordinal,
                        error = %error.as_report(),
                        "metadata shard refill failed"
                    );
                    continue;
                }
            };
            let meta = RefillMetadata {
                partition: shard,
                sst_right: Some(range.right.clone()),
            };
            let blocks = BlockMeta::blocks_for_key_range(meta.blocks(), range);
            self.add_tasks(tasks, sst, &meta, blocks);
        }
    }

    fn add_tasks(
        &self,
        tasks: &mut Vec<DataCacheRefillTask>,
        sst: &SstableInfo,
        meta: &RefillMetadata,
        range: Range<usize>,
    ) {
        let blocks = meta.blocks();
        let unit = self.context.config.unit;
        let has_parent_ssts = !self.delta.delete_sst_object_ids.is_empty();
        let mut start = range.start;
        while start < range.end {
            // A cache refill unit must stay within one table and one metadata window.
            let table_id = blocks[start].table_id();
            let end = (start + unit).min(range.end);
            let end =
                start + blocks[start..end].partition_point(|block| block.table_id() == table_id);

            if sst.table_ids.binary_search(&table_id).is_ok()
                && self
                    .context
                    .table_cache_refill_context_map
                    .get(&table_id)
                    .is_some_and(|context| {
                        (start..end).any(|block| {
                            if has_parent_ssts {
                                context.allows_normal_data_refill_block(meta, block)
                            } else {
                                context.allows_insert_only_data_refill_block(meta, block)
                            }
                        })
                    })
            {
                tasks.push(DataCacheRefillTask {
                    meta: meta.clone(),
                    blks: start..end,
                });
            }
            start = end;
        }
    }

    async fn filter_by_inheritance_if_needed(
        &self,
        tasks: Vec<DataCacheRefillTask>,
    ) -> Vec<DataCacheRefillTask> {
        // Skipping the recent filter selects full refill. Inheritance filtering only applies to
        // non-L0 normal refill after real recent-filter admission.
        let should_filter_by_inheritance = !tasks.is_empty()
            && !self.delta.delete_sst_object_ids.is_empty()
            && self.delta.insert_sst_level != 0
            && !self.context.config.skip_recent_filter
            && !self.context.config.skip_inheritance_filter;
        if should_filter_by_inheritance {
            self.filter_by_inheritance_filter(tasks).await
        } else {
            tasks
        }
    }

    // Return if recent filter is required and no deleted sst ids are in the recent filter.
    fn filter_by_recent_filter(&self) -> bool {
        let recent_filter = self.context.sstable_store.recent_filter();
        let targets = self
            .delta
            .delete_sst_object_ids
            .iter()
            .map(|id| (*id, usize::MAX))
            .collect_vec();
        recent_filter.contains_any(targets.iter())
    }

    async fn filter_by_inheritance_filter(
        &self,
        originals: Vec<DataCacheRefillTask>,
    ) -> Vec<DataCacheRefillTask> {
        // Get parent sst metas from cache.
        let sstable_store = self.context.sstable_store.clone();
        let futures = self.delta.delete_sst_object_ids.iter().map(|sst_obj_id| {
            let store = &sstable_store;
            async move {
                let res = store.meta_index_cached(*sst_obj_id).await;
                match res {
                    Ok(Some(_)) => GLOBAL_CACHE_REFILL_METRICS
                        .data_refill_parent_meta_lookup_hit_total
                        .inc(),
                    Ok(None) => GLOBAL_CACHE_REFILL_METRICS
                        .data_refill_parent_meta_lookup_miss_total
                        .inc(),
                    _ => {}
                }
                res
            }
        });
        let parent_ssts = match try_join_all(futures).await {
            Ok(parent_ssts) => parent_ssts.into_iter().flatten(),
            Err(e) => {
                tracing::error!(error = %e.as_report(), "get old meta from cache error");
                return vec![];
            }
        };

        // Inheritance cannot exclude a task whose upper bound is unknown.
        if originals.iter().any(|task| task.largest_key().is_none()) {
            return originals;
        }
        // assert units in asc order
        if cfg!(debug_assertions) {
            originals.iter().tuple_windows().for_each(|(a, b)| {
                debug_assert_ne!(
                    KeyComparator::compare_encoded_full_key(
                        a.largest_key().unwrap(),
                        b.smallest_key()
                    ),
                    std::cmp::Ordering::Greater
                )
            });
        }

        let mut filtered: HashSet<SstableUnit> = HashSet::default();
        let recent_filter = self.context.sstable_store.recent_filter();
        for parent in parent_ssts {
            for ordinal in parent
                .format()
                .partitions_for_key_range(&Default::default())
            {
                if let Some(partition) = parent.cached_partition(&sstable_store, ordinal) {
                    Self::inherit_units(
                        &RefillMetadata {
                            partition,
                            sst_right: None,
                        },
                        &originals,
                        &mut filtered,
                        recent_filter.as_ref(),
                    );
                }
            }
        }

        let hit = filtered.len();
        let miss = originals.len() - hit;
        GLOBAL_CACHE_REFILL_METRICS
            .data_refill_unit_inheritance_hit_total
            .inc_by(hit as u64);
        GLOBAL_CACHE_REFILL_METRICS
            .data_refill_unit_inheritance_miss_total
            .inc_by(miss as u64);

        originals
            .into_iter()
            .filter(|task| filtered.contains(&task.unit()))
            .collect()
    }

    fn inherit_units(
        parent: &RefillMetadata,
        originals: &[DataCacheRefillTask],
        filtered: &mut HashSet<SstableUnit>,
        recent_filter: &impl RecentFilterTrait<Item = (HummockSstableObjectId, usize)>,
    ) {
        let object_id = parent.object_id();
        let first_block = parent.first_block();
        for (local_block, block) in parent.blocks().iter().enumerate() {
            if !recent_filter.contains(&(object_id, first_block + local_block)) {
                continue;
            }
            let left = originals.partition_point(|task| {
                KeyComparator::compare_encoded_full_key(
                    task.largest_key().unwrap(),
                    &block.smallest_key,
                )
                .is_lt()
            });
            let right = originals.partition_point(|task| {
                if let Some(upper_key) = parent.upper_key(local_block + 1) {
                    KeyComparator::compare_encoded_full_key(task.smallest_key(), upper_key).is_le()
                } else {
                    // The last block can lack an upper key in cached metadata.
                    // It can only cover keys in the same table.
                    FullKey::decode(task.smallest_key()).user_key.table_id <= block.table_id()
                }
            });
            filtered.extend(
                originals
                    .iter()
                    .take(right)
                    .skip(left)
                    .map(DataCacheRefillTask::unit),
            );
        }
    }
}

#[derive(Debug)]
struct DataCacheRefillTask {
    meta: RefillMetadata,
    /// Block ordinals relative to this metadata window.
    blks: Range<usize>,
}

impl DataCacheRefillTask {
    fn unit(&self) -> SstableUnit {
        let first = self.meta.first_block();
        SstableUnit {
            sst_obj_id: self.meta.object_id(),
            blks: first + self.blks.start..first + self.blks.end,
        }
    }

    fn smallest_key(&self) -> &[u8] {
        &self.meta.blocks()[self.blks.start].smallest_key
    }

    fn largest_key(&self) -> Option<&[u8]> {
        self.meta.upper_key(self.blks.end)
    }
}

struct CacheRefillTask {
    deltas: Vec<SstDeltaInfo>,
    context: CacheRefillContext,
}

impl CacheRefillTask {
    async fn run(self) {
        let tasks = self
            .deltas
            .iter()
            .map(|delta| {
                let context = self.context.clone();
                async move {
                    let holders = match Self::meta_cache_refill(&context, delta).await {
                        Ok(holders) => holders,
                        Err(e) => {
                            tracing::warn!(error = %e.as_report(), "meta cache refill error");
                            return;
                        }
                    };
                    let generator = DataCacheRefillTaskGenerator {
                        context: &context,
                        delta,
                        ssts: &holders,
                    };
                    let tasks = generator.generate_unfiltered_tasks().await;

                    // Main counts after recent admission but before inheritance.
                    let unfiltered_block_count =
                        tasks.iter().map(|task| task.blks.len() as u64).sum();
                    GLOBAL_CACHE_REFILL_METRICS
                        .data_refill_block_unfiltered_total
                        .inc_by(unfiltered_block_count);

                    let tasks = generator.filter_by_inheritance_if_needed(tasks).await;
                    Self::data_cache_refill(&context, tasks).await;
                }
            })
            .collect_vec();
        let future = join_all(tasks);

        let _ = tokio::time::timeout(self.context.config.timeout, future).await;
    }

    async fn meta_cache_refill(
        context: &CacheRefillContext,
        delta: &SstDeltaInfo,
    ) -> HummockResult<Vec<SstableReadMeta>> {
        let tasks = delta
            .insert_sst_infos
            .iter()
            .map(|info| async {
                let mut stats = StoreLocalStatistic::default();
                GLOBAL_CACHE_REFILL_METRICS.meta_refill_attempts_total.inc();

                let permit = if let Some(c) = &context.meta_refill_concurrency {
                    Some(c.acquire().await.unwrap())
                } else {
                    None
                };

                let now = Instant::now();
                let res = context.sstable_store.meta_index(info, &mut stats).await;
                stats.discard();
                if res.is_ok() {
                    GLOBAL_CACHE_REFILL_METRICS
                        .meta_refill_success_duration
                        .observe(now.elapsed().as_secs_f64());
                }
                drop(permit);

                res
            })
            .collect_vec();
        let holders = try_join_all(tasks).await?;
        Ok(holders)
    }

    async fn data_cache_refill(context: &CacheRefillContext, tasks: Vec<DataCacheRefillTask>) {
        let mut futures = Vec::with_capacity(tasks.len());
        for task in tasks {
            let object_id = task.meta.object_id();
            // update filter for sst id only
            context
                .sstable_store
                .recent_filter()
                .insert((object_id, usize::MAX));

            let blocks = task.blks.len();
            let mut contexts = Vec::with_capacity(blocks);
            let mut admits = 0;

            let metas = &task.meta.blocks()[task.blks.clone()];
            let range = metas.first().unwrap().object_range().start
                ..metas.last().unwrap().object_range().end;
            let first_block = task.meta.first_block() + task.blks.start;

            let size = range.size().unwrap();

            GLOBAL_CACHE_REFILL_METRICS
                .data_refill_ideal_bytes
                .inc_by(size as _);

            for (local, meta) in metas.iter().enumerate() {
                let range = meta.object_range();
                let uncompressed_capacity = meta.uncompressed_size as usize;
                let key = SstableBlockIndex {
                    sst_id: object_id,
                    block_idx: (first_block + local) as u64,
                };

                let mut writer = context.sstable_store.block_cache().storage_writer(key);

                if writer.filter(size).is_admitted() {
                    admits += 1;
                }

                contexts.push((writer, range, uncompressed_capacity))
            }

            if admits as f64 / contexts.len() as f64 >= context.config.threshold {
                let sstable_store = context.sstable_store.clone();
                let context = context.clone();
                let future = async move {
                    GLOBAL_CACHE_REFILL_METRICS.data_refill_attempts_total.inc();

                    let permit = context.concurrency.acquire().await.unwrap();

                    GLOBAL_CACHE_REFILL_METRICS.data_refill_started_total.inc();

                    let now = Instant::now();

                    let data = sstable_store
                        .store()
                        .read(&sstable_store.get_sst_data_path(object_id), range.clone())
                        .await?;
                    let mut apply_disk_cache_futures = vec![];
                    for (w, r, uc) in contexts {
                        let offset = r.start - range.start;
                        let len = r.end - r.start;
                        let bytes = data.slice(offset..offset + len);
                        let future = async move {
                            let value = Box::new(Block::decode(bytes, uc)?);
                            // The entry should always be `Some(..)`, use if here for compatible.
                            if let Some(_entry) = w.force().insert(value) {
                                GLOBAL_CACHE_REFILL_METRICS
                                    .data_refill_success_bytes
                                    .inc_by(len as u64);
                                GLOBAL_CACHE_REFILL_METRICS
                                    .data_refill_block_success_total
                                    .inc();
                            }
                            Ok::<_, HummockError>(())
                        };
                        apply_disk_cache_futures.push(future);
                    }
                    try_join_all(apply_disk_cache_futures)
                        .await
                        .map_err(HummockError::file_cache)?;

                    GLOBAL_CACHE_REFILL_METRICS
                        .data_refill_success_duration
                        .observe(now.elapsed().as_secs_f64());
                    drop(permit);

                    Ok::<_, HummockError>(())
                };
                futures.push(future);
            }
        }

        let futures = futures.into_iter().map(|future| async move {
            if let Err(e) = future.await {
                tracing::error!(error = %e.as_report(), "data cache refill task error");
            }
        });

        join_all(futures).await;
    }
}

#[derive(Debug, Hash, PartialEq, Eq)]
pub struct SstableUnit {
    pub sst_obj_id: HummockSstableObjectId,
    pub blks: Range<usize>,
}

impl Ord for SstableUnit {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match self.sst_obj_id.cmp(&other.sst_obj_id) {
            std::cmp::Ordering::Equal => {}
            ord => return ord,
        }
        match self.blks.start.cmp(&other.blks.start) {
            std::cmp::Ordering::Equal => {}
            ord => return ord,
        }
        self.blks.end.cmp(&other.blks.end)
    }
}

impl PartialOrd for SstableUnit {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests;
