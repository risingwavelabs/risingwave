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
use sync_point::sync_point;

use super::{BlockIterator, BlockWindow, SstableIteratorReadOptions};
use crate::hummock::block_stream::PrefetchBlockStream;
use crate::hummock::iterator::{
    Backward, DirectionEnum, Forward, HummockIterator, HummockIteratorDirection, ValueMeta,
};
use crate::hummock::{
    HummockResult, HummockValue, SstableReadMeta, SstableReadPartition, SstableStoreRef,
    TableHolder,
};
use crate::monitor::StoreLocalStatistic;

pub type SstableIterator = WindowIterator<Forward>;
pub type BackwardSstableIterator = WindowIterator<Backward>;

pub trait SstableIteratorType: HummockIterator + 'static {
    fn create(
        metadata: impl Into<SstableReadMeta>,
        store: SstableStoreRef,
        options: Arc<SstableIteratorReadOptions>,
        info: &SstableInfo,
    ) -> Self;
}

impl SstableIterator {
    pub fn new(
        table: TableHolder,
        store: SstableStoreRef,
        options: Arc<SstableIteratorReadOptions>,
        info: &SstableInfo,
    ) -> Self {
        Self::create(table, store, options, info)
    }
}

impl BackwardSstableIterator {
    pub fn new(table: TableHolder, store: SstableStoreRef, info: &SstableInfo) -> Self {
        Self::create(
            table,
            store,
            Arc::new(SstableIteratorReadOptions {
                cache_policy: crate::hummock::CachePolicy::Fill(foyer::Hint::Normal),
                ..Default::default()
            }),
            info,
        )
    }
}

/// A full tail is permanently pinned. An indexed SST pins just the current window and root.
enum Windows {
    Full(SstableReadPartition),
    Indexed {
        root: SstableReadMeta,
        current: Option<(usize, SstableReadPartition)>,
    },
}

impl Windows {
    fn current(&self) -> (usize, &SstableReadPartition) {
        match self {
            Self::Full(partition) => (0, partition),
            Self::Indexed { current, .. } => {
                let (ordinal, partition) = current.as_ref().expect("window loaded");
                (*ordinal, partition)
            }
        }
    }

    fn release(&mut self) {
        if let Self::Indexed { current, .. } = self {
            *current = None;
        }
    }
}

pub struct WindowIterator<D> {
    windows: Windows,
    pub(super) blocks: Range<usize>,
    block: Option<BlockIterator>,
    block_index: usize,
    partitions: Range<usize>,
    first_table: TableId,
    last_table: TableId,
    reader: WindowReader<D>,
}

/// I/O may update prefetch and statistics before the iterator commits a new position.
struct WindowReader<D> {
    buffered: Option<Box<PrefetchBlockStream>>,
    store: SstableStoreRef,
    options: Arc<SstableIteratorReadOptions>,
    stats: StoreLocalStatistic,
    direction: PhantomData<D>,
}

impl<D: HummockIteratorDirection> SstableIteratorType for WindowIterator<D> {
    fn create(
        metadata: impl Into<SstableReadMeta>,
        store: SstableStoreRef,
        options: Arc<SstableIteratorReadOptions>,
        info: &SstableInfo,
    ) -> Self {
        let index = metadata.into();
        assert_eq!(index.object_id(), info.object_id);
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
        let (windows, blocks, partitions) = match index.into_resident() {
            Ok(table) => {
                let blocks = scan_range(table.block_window(), first_table, last_table, &options);
                (
                    Windows::Full(SstableReadPartition::resident(table)),
                    blocks,
                    0..1,
                )
            }
            Err(index) => {
                // The preceding partition may still contain in-range keys. For an included
                // start, partitions starting at the same user key can each hold its versions.
                let first_partition = index
                    .root()
                    .partition_point(|key| {
                        key.user_key.table_id < first_table
                            || match options.scan_start_user_key.as_ref() {
                                Some(Bound::Included(start)) => key.user_key < start.as_ref(),
                                Some(Bound::Excluded(start)) => key.user_key <= start.as_ref(),
                                _ => false,
                            }
                    })
                    .saturating_sub(1);
                let end_partition = index.root().partition_point(|key| {
                    key.user_key.table_id <= last_table
                        && match options.scan_end_user_key.as_ref() {
                            Some(Bound::Included(end)) => key.user_key <= end.as_ref(),
                            Some(Bound::Excluded(end)) => key.user_key < end.as_ref(),
                            _ => true,
                        }
                });
                (
                    Windows::Indexed {
                        root: index,
                        current: None,
                    },
                    0..0,
                    first_partition..end_partition,
                )
            }
        };
        Self {
            windows,
            blocks,
            block: None,
            block_index: 0,
            partitions,
            first_table,
            last_table,
            reader: WindowReader {
                buffered: None,
                store,
                options,
                stats: StoreLocalStatistic::default(),
                direction: PhantomData,
            },
        }
    }
}

fn scan_range(
    window: super::BlockWindow<'_>,
    first: TableId,
    last: TableId,
    options: &SstableIteratorReadOptions,
) -> Range<usize> {
    let mut blocks = window.blocks_for_tables(first, last);
    if let Some(bound @ (Bound::Included(_) | Bound::Excluded(_))) =
        options.scan_end_user_key.as_ref()
    {
        blocks.end = blocks.start
            + window.blocks_in(blocks.clone()).partition_point(|meta| {
                let key = FullKey::decode(&meta.smallest_key).user_key;
                match bound {
                    Bound::Included(end) => key <= end.as_ref(),
                    Bound::Excluded(end) => key < end.as_ref(),
                    Bound::Unbounded => unreachable!(),
                }
            });
    }
    blocks
}

impl<D: HummockIteratorDirection> WindowReader<D> {
    async fn position_block(
        &mut self,
        window: BlockWindow<'_>,
        block_index: usize,
        key: Option<FullKey<&[u8]>>,
        point: bool,
    ) -> HummockResult<BlockIterator> {
        let forward = D::direction() == DirectionEnum::Forward;
        tokio::task::consume_budget().await;
        let block = if forward && self.options.prefetch && !point {
            self.store
                .read_scan_block(
                    window.slice(block_index..window.end_block()),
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
        let mut iter = BlockIterator::new(block);
        match (key, forward) {
            (Some(key), true) => iter.seek(key),
            (Some(key), false) => iter.seek_le(key),
            (None, true) => iter.seek_to_first(),
            (None, false) => iter.seek_to_last(),
        }
        Ok(iter)
    }

    fn matches_filter(
        &mut self,
        partition: &SstableReadPartition,
        point: Option<(FullKey<&[u8]>, Option<u64>)>,
    ) -> bool {
        let (hash, range) = match point {
            Some((_, None)) => return true,
            Some((key, Some(hash))) => (
                hash,
                (Bound::Included(key.user_key), Bound::Included(key.user_key)),
            ),
            None => {
                let Some(hash) = self.options.prefix_filter_hash else {
                    return true;
                };
                let end = self
                    .options
                    .scan_end_user_key
                    .as_ref()
                    .map_or(Bound::Unbounded, |bound| {
                        bound.as_ref().map(|key| key.as_ref())
                    });
                (hash, (Bound::Unbounded, end))
            }
        };
        self.stats.bloom_filter_check_counts += 1;
        let matches = partition.may_match_hash(&range, hash);
        if !matches {
            self.stats.bloom_filter_true_negative_counts += 1;
        }
        matches
    }
}

impl<D: HummockIteratorDirection> WindowIterator<D> {
    // Keep the committed window valid across failed or cancelled reads.
    async fn load_partition(
        &mut self,
        ordinal: usize,
    ) -> HummockResult<Option<SstableReadPartition>> {
        if let Windows::Indexed { root, current } = &self.windows
            && current.as_ref().is_none_or(|(id, _)| *id != ordinal)
        {
            self.reader.buffered = None;
            return root
                .load_partition(&self.reader.store, ordinal, &mut self.reader.stats)
                .await
                .map(Some);
        }
        Ok(None)
    }

    fn next_partition(&self, partition_id: usize) -> Option<usize> {
        match D::direction() {
            DirectionEnum::Forward => {
                (partition_id + 1 < self.partitions.end).then_some(partition_id + 1)
            }
            DirectionEnum::Backward => {
                (partition_id > self.partitions.start).then(|| partition_id - 1)
            }
        }
    }

    fn neighbor(index: usize, blocks: &Range<usize>) -> Option<usize> {
        match D::direction() {
            DirectionEnum::Forward => Some(index + 1),
            DirectionEnum::Backward => index.checked_sub(1),
        }
        .filter(|idx| blocks.contains(idx))
    }

    fn clear(&mut self) {
        self.block = None;
        self.reader.buffered = None;
        self.windows.release();
    }

    async fn seek_partitions(
        &mut self,
        mut partition_id: usize,
        mut key: Option<FullKey<&[u8]>>,
        point_lookup: Option<(FullKey<&[u8]>, Option<u64>)>,
    ) -> HummockResult<()> {
        let forward = D::direction() == DirectionEnum::Forward;
        let point_end = match (&self.windows, point_lookup) {
            (Windows::Indexed { root, .. }, Some((key, _))) => Some(
                root.root()
                    .partition_point(|smallest| smallest.user_key <= key.user_key),
            ),
            _ => None,
        };
        while self.partitions.contains(&partition_id)
            && point_end.is_none_or(|end| partition_id < end)
        {
            let pending = self.load_partition(partition_id).await?;
            let (partition, blocks) = match &pending {
                Some(partition) => (
                    partition,
                    scan_range(
                        partition.block_window(),
                        self.first_table,
                        self.last_table,
                        &self.reader.options,
                    ),
                ),
                None => (self.windows.current().1, self.blocks.clone()),
            };
            // Full tails have already been filtered at open.
            if !blocks.is_empty()
                && (matches!(self.windows, Windows::Full(_))
                    || self.reader.matches_filter(partition, point_lookup))
            {
                let window = partition.block_window().slice(blocks.clone());
                let mut idx = match key {
                    Some(key) => {
                        blocks.start
                            + window
                                .blocks
                                .partition_point(|meta| FullKey::decode(&meta.smallest_key) <= key)
                                .saturating_sub(1)
                    }
                    None if forward => blocks.start,
                    None => blocks.end - 1,
                };
                let point = point_lookup.is_some();
                let mut block = self
                    .reader
                    .position_block(window, idx, key.take(), point)
                    .await?;
                if !block.is_valid() {
                    if forward {
                        sync_point!("SSTABLE_ITERATOR::SEEK::BEFORE_NEXT_BLOCK");
                    }
                    if let Some(next) = Self::neighbor(idx, &blocks) {
                        idx = next;
                        block = self.reader.position_block(window, idx, None, point).await?;
                    }
                }
                if block.is_valid() {
                    if let (Some(partition), Windows::Indexed { current, .. }) =
                        (pending, &mut self.windows)
                    {
                        *current = Some((partition_id, partition));
                        self.blocks = blocks;
                    }
                    self.block_index = idx;
                    self.block = Some(block);
                    return Ok(());
                }
            }
            let Some(next) = self.next_partition(partition_id) else {
                break;
            };
            partition_id = next;
        }
        self.clear();
        Ok(())
    }

    fn partition_for_key(&self, key: FullKey<&[u8]>) -> usize {
        let Windows::Indexed { root, .. } = &self.windows else {
            return 0;
        };
        root.root()
            .partition_point(|smallest| smallest <= key)
            .saturating_sub(1)
            .min(self.partitions.end.saturating_sub(1))
            .max(self.partitions.start)
    }

    pub(crate) async fn seek_point(
        &mut self,
        key: FullKey<&[u8]>,
        hash: Option<u64>,
    ) -> HummockResult<()> {
        self.seek_partitions(self.partition_for_key(key), Some(key), Some((key, hash)))
            .await
    }
}

impl<D: HummockIteratorDirection> HummockIterator for WindowIterator<D> {
    type Direction = D;

    async fn next(&mut self) -> HummockResult<()> {
        self.reader.stats.total_key_count += 1;
        let block = self.block.as_mut().unwrap();
        let advanced = match D::direction() {
            DirectionEnum::Forward => block.try_next(),
            DirectionEnum::Backward => block.try_prev(),
        };
        if advanced {
            return Ok(());
        }
        if let Some(idx) = Self::neighbor(self.block_index, &self.blocks) {
            let window = self
                .windows
                .current()
                .1
                .block_window()
                .slice(self.blocks.clone());
            let next = self.reader.position_block(window, idx, None, false).await?;
            self.block = Some(next);
            self.block_index = idx;
        } else if let Some(next) = self.next_partition(self.windows.current().0) {
            self.seek_partitions(next, None, None).await?;
        } else {
            self.clear();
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
        let partition = match D::direction() {
            DirectionEnum::Forward => self.partitions.start,
            DirectionEnum::Backward => self.partitions.end.saturating_sub(1),
        };
        self.seek_partitions(partition, None, None).await
    }

    async fn seek<'a>(&'a mut self, key: FullKey<&'a [u8]>) -> HummockResult<()> {
        self.seek_partitions(self.partition_for_key(key), Some(key), None)
            .await
    }

    fn collect_local_statistic(&self, stats: &mut StoreLocalStatistic) {
        stats.add(&self.reader.stats);
    }

    fn value_meta(&self) -> ValueMeta {
        ValueMeta {
            object_id: Some(self.windows.current().1.block_window().object_id),
            block_id: Some(self.block_index as _),
        }
    }
}
