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

use std::marker::PhantomData;
use std::ops::{Bound, Range};
use std::sync::Arc;

use risingwave_common::catalog::TableId;
use risingwave_hummock_sdk::key::FullKey;
use risingwave_hummock_sdk::sstable_info::SstableInfo;

use super::{BlockIterator, SstableIteratorReadOptions};
use crate::hummock::block_stream::PrefetchBlockStream;
use crate::hummock::iterator::{
    DirectionEnum, Forward, HummockIterator, HummockIteratorDirection, HummockIteratorUnion,
    ValueMeta,
};
use crate::hummock::{
    HummockResult, HummockValue, SstableIterator, SstableReadMeta, SstableReadPartition,
    SstableStoreRef,
};
use crate::monitor::StoreLocalStatistic;

pub type FormatAwareSstableIterator<T> = HummockIteratorUnion<
    <T as HummockIterator>::Direction,
    T,
    PartitionedSstableIterator<<T as HummockIterator>::Direction>,
>;

impl HummockIteratorUnion<Forward, SstableIterator, PartitionedSstableIterator<Forward>> {
    /// A point lookup checks the filter on the resolved shard and reads one data block at a time.
    pub(crate) async fn seek_point(
        &mut self,
        key: FullKey<&[u8]>,
        hash: Option<u64>,
    ) -> HummockResult<()> {
        match self {
            Self::Second(sharded) => sharded.seek_point(key, hash).await,
            iter => iter.seek(key).await,
        }
    }
}

/// Keeps the directory and only the current shard pinned while traversing the data blocks.
pub struct PartitionedSstableIterator<D> {
    index: SstableReadMeta,
    shard: Option<(usize, SstableReadPartition)>,
    block: Option<BlockIterator>,
    buffered: Option<Box<PrefetchBlockStream>>,
    block_index: usize,
    store: SstableStoreRef,
    options: Arc<SstableIteratorReadOptions>,
    shards: Range<usize>,
    first_table: TableId,
    last_table: TableId,
    stats: StoreLocalStatistic,
    direction: PhantomData<D>,
}

fn partition_point(
    root: &SstableReadMeta,
    mut predicate: impl FnMut(FullKey<&[u8]>) -> bool,
) -> usize {
    let format = root.format();
    let mut first = 0;
    let mut end = format.partition_count();
    while first < end {
        let middle = first + (end - first) / 2;
        let key = FullKey::decode(
            format
                .partition_smallest_key(middle)
                .expect("partition key"),
        );
        if predicate(key) {
            first = middle + 1;
        } else {
            end = middle;
        }
    }
    first
}

impl<D: HummockIteratorDirection> PartitionedSstableIterator<D> {
    pub(crate) fn new(
        index: SstableReadMeta,
        store: SstableStoreRef,
        options: Arc<SstableIteratorReadOptions>,
        info: &SstableInfo,
    ) -> Self {
        let (first_table, last_table) = if let Some(table) = options.read_table_id
            && info.table_ids.binary_search(&table).is_ok()
        {
            (table, table)
        } else {
            (
                *info.table_ids.first().expect("SST has no table IDs"),
                *info.table_ids.last().unwrap(),
            )
        };
        // The preceding shard may still contain in-range keys. For an included
        // start, shards starting at the same user key can each hold its versions.
        let first_shard = partition_point(&index, |key| {
            key.user_key.table_id < first_table
                || match options.scan_start_user_key.as_ref() {
                    Some(Bound::Included(start)) => key.user_key < start.as_ref(),
                    Some(Bound::Excluded(start)) => key.user_key <= start.as_ref(),
                    _ => false,
                }
        })
        .saturating_sub(1);
        let end_shard = partition_point(&index, |key| {
            key.user_key.table_id <= last_table
                && match options.scan_end_user_key.as_ref() {
                    Some(Bound::Included(end)) => key.user_key <= end.as_ref(),
                    Some(Bound::Excluded(end)) => key.user_key < end.as_ref(),
                    _ => true,
                }
        });
        Self {
            index,
            shard: None,
            block: None,
            buffered: None,
            block_index: 0,
            store,
            options,
            shards: first_shard..end_shard,
            first_table,
            last_table,
            stats: StoreLocalStatistic::default(),
            direction: PhantomData,
        }
    }

    async fn load_shard(&mut self, shard_id: usize) -> HummockResult<()> {
        if self
            .shard
            .as_ref()
            .is_none_or(|(ordinal, _)| *ordinal != shard_id)
        {
            self.buffered = None;
            let partition = self
                .index
                .load_partition(&self.store, shard_id, &mut self.stats)
                .await?;
            self.shard = Some((shard_id, partition));
        }
        Ok(())
    }

    async fn load_block(&mut self, block_index: usize, scan_end: usize) -> HummockResult<()> {
        tokio::task::consume_budget().await;
        let window = self.shard.as_ref().unwrap().1.block_window();
        let block = if D::direction() == DirectionEnum::Forward && self.options.prefetch {
            self.store
                .read_scan_block(
                    window.slice(block_index..scan_end),
                    &mut self.buffered,
                    self.options.cache_policy,
                    &mut self.stats,
                )
                .await?
        } else {
            self.store
                .get_window(
                    window.slice(block_index..block_index + 1),
                    self.options.cache_policy,
                    &mut self.stats,
                )
                .await?
        };
        self.block_index = block_index;
        self.block = Some(BlockIterator::new(block));
        Ok(())
    }

    fn next_shard(&self, shard_id: usize) -> Option<usize> {
        match D::direction() {
            DirectionEnum::Forward => (shard_id + 1 < self.shards.end).then_some(shard_id + 1),
            DirectionEnum::Backward => (shard_id > self.shards.start).then(|| shard_id - 1),
        }
    }

    fn block_window(&self) -> std::ops::Range<usize> {
        let window = self.shard.as_ref().unwrap().1.block_window();
        let metas = window.blocks;
        let first_block = window.first_block;
        let start = metas.partition_point(|meta| meta.table_id() < self.first_table);
        let range = &metas[start..];
        let end = range.partition_point(|meta| {
            meta.table_id() <= self.last_table
                && match self.options.scan_end_user_key.as_ref() {
                    Some(Bound::Included(end)) => {
                        FullKey::decode(&meta.smallest_key).user_key <= end.as_ref()
                    }
                    Some(Bound::Excluded(end)) => {
                        FullKey::decode(&meta.smallest_key).user_key < end.as_ref()
                    }
                    _ => true,
                }
        });
        first_block + start..first_block + start + end
    }

    async fn seek_shards(
        &mut self,
        mut shard_id: usize,
        mut key: Option<FullKey<&[u8]>>,
        point_lookup: Option<(FullKey<&[u8]>, Option<u64>)>,
    ) -> HummockResult<()> {
        self.block = None;
        let forward = D::direction() == DirectionEnum::Forward;
        let point_end = point_lookup.map(|(key, _)| {
            partition_point(&self.index, |smallest| smallest.user_key <= key.user_key)
        });
        while self.shards.contains(&shard_id) && point_end.is_none_or(|end| shard_id < end) {
            self.load_shard(shard_id).await?;
            let window = self.block_window();
            if !window.is_empty() {
                let (_, shard) = self.shard.as_ref().unwrap();
                let filter = match point_lookup {
                    Some((key, hash)) => hash.map(|hash| {
                        (
                            hash,
                            (Bound::Included(key.user_key), Bound::Included(key.user_key)),
                        )
                    }),
                    None => self.options.prefix_filter_hash.map(|hash| {
                        let end = self
                            .options
                            .scan_end_user_key
                            .as_ref()
                            .map_or(Bound::Unbounded, |bound| {
                                bound.as_ref().map(|key| key.as_ref())
                            });
                        (hash, (Bound::Unbounded, end))
                    }),
                };
                let filter_matches = filter.is_none_or(|(hash, range)| {
                    self.stats.bloom_filter_check_counts += 1;
                    let matches = shard.may_match_hash(&range, hash);
                    if !matches {
                        self.stats.bloom_filter_true_negative_counts += 1;
                    }
                    matches
                });
                if filter_matches {
                    let shard_window = shard.block_window();
                    let first_block = shard_window.first_block;
                    let local = window.start - first_block..window.end - first_block;
                    let block_index = match key {
                        Some(key) => {
                            window.start
                                + shard_window.blocks[local]
                                    .partition_point(|meta| {
                                        FullKey::decode(&meta.smallest_key) <= key
                                    })
                                    .saturating_sub(1)
                        }
                        None if forward => window.start,
                        None => window.end - 1,
                    };
                    self.load_block(
                        block_index,
                        if point_lookup.is_some() {
                            block_index + 1
                        } else {
                            window.end
                        },
                    )
                    .await?;
                    let block = self.block.as_mut().unwrap();
                    match (key.take(), forward) {
                        (Some(key), true) => block.seek(key),
                        (Some(key), false) => block.seek_le(key),
                        (None, true) => block.seek_to_first(),
                        (None, false) => block.seek_to_last(),
                    }
                    if block.is_valid() {
                        return Ok(());
                    }
                    let neighbor = if forward {
                        Some(block_index + 1)
                    } else {
                        block_index.checked_sub(1)
                    };
                    if let Some(neighbor) = neighbor.filter(|neighbor| window.contains(neighbor)) {
                        self.load_block(
                            neighbor,
                            if point_lookup.is_some() {
                                neighbor + 1
                            } else {
                                window.end
                            },
                        )
                        .await?;
                        let block = self.block.as_mut().unwrap();
                        if forward {
                            block.seek_to_first();
                        } else {
                            block.seek_to_last();
                        }
                        return Ok(());
                    }
                }
            }
            let Some(next) = self.next_shard(shard_id) else {
                break;
            };
            shard_id = next;
        }
        self.block = None;
        self.buffered = None;
        self.shard = None;
        Ok(())
    }

    fn shard_for_key(&self, key: FullKey<&[u8]>) -> usize {
        partition_point(&self.index, |smallest| smallest <= key)
            .saturating_sub(1)
            .min(self.shards.end.saturating_sub(1))
            .max(self.shards.start)
    }

    pub(crate) async fn seek_point(
        &mut self,
        key: FullKey<&[u8]>,
        hash: Option<u64>,
    ) -> HummockResult<()> {
        self.seek_shards(self.shard_for_key(key), Some(key), Some((key, hash)))
            .await
    }
}

impl<D: HummockIteratorDirection> HummockIterator for PartitionedSstableIterator<D> {
    type Direction = D;

    async fn next(&mut self) -> HummockResult<()> {
        self.stats.total_key_count += 1;
        let block = self.block.as_mut().unwrap();
        let forward = D::direction() == DirectionEnum::Forward;
        let (advanced, neighbor) = if forward {
            (block.try_next(), Some(self.block_index + 1))
        } else {
            (block.try_prev(), self.block_index.checked_sub(1))
        };
        if advanced {
            return Ok(());
        }
        let shard_id = self.shard.as_ref().unwrap().0;
        let window = self.block_window();
        if let Some(neighbor) = neighbor.filter(|neighbor| window.contains(neighbor)) {
            self.load_block(neighbor, window.end).await?;
            let block = self.block.as_mut().unwrap();
            if forward {
                block.seek_to_first();
            } else {
                block.seek_to_last();
            }
        } else if let Some(next) = self.next_shard(shard_id) {
            self.seek_shards(next, None, None).await?;
        } else {
            self.block = None;
            self.buffered = None;
            self.shard = None;
        }
        Ok(())
    }

    fn key(&self) -> FullKey<&[u8]> {
        self.block.as_ref().unwrap().key()
    }

    fn value(&self) -> HummockValue<&[u8]> {
        HummockValue::from_slice(self.block.as_ref().unwrap().value()).expect("decode error")
    }

    fn is_valid(&self) -> bool {
        self.block.as_ref().is_some_and(BlockIterator::is_valid)
    }

    async fn rewind(&mut self) -> HummockResult<()> {
        let shard = match D::direction() {
            DirectionEnum::Forward => self.shards.start,
            DirectionEnum::Backward => self.shards.end.saturating_sub(1),
        };
        self.seek_shards(shard, None, None).await
    }

    async fn seek<'a>(&'a mut self, key: FullKey<&'a [u8]>) -> HummockResult<()> {
        self.seek_shards(self.shard_for_key(key), Some(key), None)
            .await
    }

    fn collect_local_statistic(&self, stats: &mut StoreLocalStatistic) {
        stats.add(&self.stats);
    }

    fn value_meta(&self) -> ValueMeta {
        ValueMeta {
            object_id: Some(self.index.object_id()),
            block_id: Some(self.block_index as _),
        }
    }
}
