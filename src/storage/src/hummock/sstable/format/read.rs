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

use std::ops::Range;
use std::sync::Arc;

use risingwave_common::catalog::TableId;
use risingwave_hummock_sdk::HummockSstableObjectId;
use risingwave_hummock_sdk::key::UserKeyRangeRef;
use risingwave_hummock_sdk::key_range::KeyRange;
use risingwave_hummock_sdk::sstable_info::SstableInfo;

use super::write::RawBlockFormat;
use crate::hummock::iterator::HummockIteratorUnion;
use crate::hummock::{
    BlockMeta, FormatAwareSstableIterator, HummockError, HummockResult, MetaCacheEntry,
    PartitionedSstableIterator, Sstable, SstableIteratorReadOptions, SstableIteratorType,
    SstableReadMeta, SstableStore, SstableStoreRef, TableHolder, XorFilterReader,
};
use crate::monitor::StoreLocalStatistic;

/// Data blocks for which the reader has resolved the metadata. Ordinals are global to the SST.
/// A partitioned reader can return a shorter window at a metadata-shard boundary.
#[derive(Clone, Copy)]
pub struct BlockWindow<'a> {
    pub object_id: HummockSstableObjectId,
    pub first_block: usize,
    pub blocks: &'a [BlockMeta],
}

impl<'a> BlockWindow<'a> {
    pub fn slice(self, range: Range<usize>) -> Self {
        Self {
            object_id: self.object_id,
            first_block: range.start,
            blocks: &self.blocks[range.start - self.first_block..range.end - self.first_block],
        }
    }

    /// Borrow a range of descriptors by their global block ordinals.
    pub fn blocks_in(&self, range: Range<usize>) -> &[BlockMeta] {
        &self.blocks[range.start - self.first_block..range.end - self.first_block]
    }

    /// Intersect the window with an inclusive table range.
    pub(in crate::hummock::sstable) fn blocks_for_tables(
        self,
        first_table: TableId,
        last_table: TableId,
    ) -> Range<usize> {
        let start = if self
            .blocks
            .first()
            .is_none_or(|block| block.table_id() >= first_table)
        {
            0
        } else {
            self.blocks
                .partition_point(|block| block.table_id() < first_table)
        };
        let end = if self
            .blocks
            .last()
            .is_none_or(|block| block.table_id() <= last_table)
        {
            self.blocks.len()
        } else {
            self.blocks
                .partition_point(|block| block.table_id() <= last_table)
        };
        (self.first_block + start)..(self.first_block + end)
    }

    pub fn end_block(&self) -> usize {
        self.first_block + self.blocks.len()
    }
}

impl Sstable {
    pub fn block_window(&self) -> BlockWindow<'_> {
        BlockWindow {
            object_id: self.id,
            first_block: 0,
            blocks: &self.meta.block_metas,
        }
    }
}

/// One resolved metadata region. The cache entry keeps its block metadata and
/// filter alive while consumers borrow them.
#[derive(Clone, Debug)]
pub struct SstableReadPartition(Partition);

#[derive(Clone, Debug)]
enum Partition {
    Resident(TableHolder),
    RootResident {
        root: SstableReadMeta,
        ordinal: usize,
    },
    Loaded {
        root: SstableReadMeta,
        entry: MetaCacheEntry,
        ordinal: usize,
        first_block: usize,
    },
}

impl SstableReadPartition {
    pub(crate) fn resident(table: TableHolder) -> Self {
        Self(Partition::Resident(table))
    }

    pub(crate) fn loaded(
        root: SstableReadMeta,
        entry: MetaCacheEntry,
        ordinal: usize,
        first_block: usize,
    ) -> Self {
        Self(Partition::Loaded {
            root,
            entry,
            ordinal,
            first_block,
        })
    }

    fn root_resident(root: &SstableReadMeta, ordinal: usize) -> Self {
        if let Some(table) = root.resident() {
            Self::resident(table)
        } else {
            Self(Partition::RootResident {
                root: root.clone(),
                ordinal,
            })
        }
    }

    fn resident_data(root: &SstableReadMeta, ordinal: usize) -> ResidentPartition<'_> {
        let Some(PartitionSource::Resident(data)) = root.format().partition(ordinal) else {
            unreachable!("an opened resident partition is immutable")
        };
        data
    }

    pub fn block_window(&self) -> BlockWindow<'_> {
        match &self.0 {
            Partition::Resident(sst) => sst.block_window(),
            Partition::RootResident { root, ordinal } => {
                let data = Self::resident_data(root, *ordinal);
                BlockWindow {
                    object_id: root.object_id(),
                    first_block: data.first_block,
                    blocks: data.blocks,
                }
            }
            Partition::Loaded {
                root,
                entry,
                first_block,
                ..
            } => BlockWindow {
                object_id: root.object_id(),
                first_block: *first_block,
                blocks: entry.value().decoded_partition().block_metas(),
            },
        }
    }

    pub(crate) fn may_match_hash(&self, range: &UserKeyRangeRef<'_>, hash: u64) -> bool {
        match &self.0 {
            Partition::Resident(sst) => sst.may_match_hash(range, hash),
            Partition::RootResident { root, ordinal } => {
                let data = Self::resident_data(root, *ordinal);
                data.filter
                    .is_none_or(|filter| filter.may_match(data.blocks, range, hash))
            }
            Partition::Loaded { entry, .. } => entry
                .value()
                .decoded_partition()
                .may_match_hash(range, hash),
        }
    }

    /// The next block's separator, including an adjacent partition's boundary when available.
    pub(crate) fn upper_key(&self, end: usize) -> Option<&[u8]> {
        self.block_window()
            .blocks
            .get(end)
            .map(|block| block.smallest_key.as_slice())
            .or_else(|| match &self.0 {
                Partition::Resident(sst) => Some(sst.meta.largest_key.as_slice()),
                Partition::RootResident { root, ordinal } => {
                    Self::resident_data(root, *ordinal).upper_key
                }
                Partition::Loaded { root, ordinal, .. } => {
                    root.format().partition_smallest_key(ordinal + 1)
                }
            })
    }

    pub(crate) fn raw_block_filter(&self, block_idx: usize) -> Vec<u8> {
        match &self.0 {
            Partition::Resident(sst) => sst.filter_reader.get_block_raw_filter(block_idx),
            Partition::RootResident { root, ordinal } => Self::resident_data(root, *ordinal)
                .filter
                .map_or_else(Vec::new, |filter| filter.raw_block_filter(block_idx)),
            Partition::Loaded { entry, .. } => entry
                .value()
                .decoded_partition()
                .filter
                .as_deref()
                .map_or_else(Vec::new, |filter| filter.raw_block_filter(block_idx)),
        }
    }
}

/// Filter usable while a metadata partition is pinned.
pub trait SstablePartitionFilter: Send + Sync {
    fn may_match(&self, blocks: &[BlockMeta], range: &UserKeyRangeRef<'_>, hash: u64) -> bool;

    /// The filter allocation including its heap contents.
    fn heap_size(&self) -> usize;

    /// Reusable filter bytes when the directory advertises a compatible raw encoding.
    fn raw_block_filter(&self, _block: usize) -> Vec<u8> {
        Vec::new()
    }
}

impl SstablePartitionFilter for XorFilterReader {
    fn may_match(&self, blocks: &[BlockMeta], range: &UserKeyRangeRef<'_>, hash: u64) -> bool {
        XorFilterReader::may_match(self, blocks, range, hash)
    }

    fn heap_size(&self) -> usize {
        size_of::<Self>() + self.estimated_heap_size()
    }

    fn raw_block_filter(&self, block: usize) -> Vec<u8> {
        self.get_block_raw_filter(block)
    }
}

pub struct DecodedPartition {
    pub(super) block_metas: Vec<BlockMeta>,
    filter: Option<Box<dyn SstablePartitionFilter>>,
}

impl std::fmt::Debug for DecodedPartition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecodedPartition")
            .field("block_count", &self.block_metas.len())
            .finish_non_exhaustive()
    }
}

impl DecodedPartition {
    pub fn new(
        block_metas: Vec<BlockMeta>,
        filter: Option<Box<dyn SstablePartitionFilter>>,
    ) -> Self {
        Self {
            block_metas,
            filter,
        }
    }

    pub fn block_metas(&self) -> &[BlockMeta] {
        &self.block_metas
    }

    pub fn may_match_hash(&self, range: &UserKeyRangeRef<'_>, hash: u64) -> bool {
        self.filter
            .as_ref()
            .is_none_or(|filter| filter.may_match(&self.block_metas, range, hash))
    }

    pub(crate) fn estimated_heap_size(&self) -> usize {
        self.block_metas.capacity() * size_of::<BlockMeta>()
            + self
                .block_metas
                .iter()
                .map(BlockMeta::estimated_heap_size)
                .sum::<usize>()
            + self
                .filter
                .as_deref()
                .map_or(0, SstablePartitionFilter::heap_size)
    }
}

/// File diagnostics available from the open root, without fetching additional partitions.
pub struct SstableRootSummary<'a> {
    pub version: u32,
    pub block_count: usize,
    pub shard_count: Option<usize>,
    pub key_range: Option<(&'a [u8], &'a [u8])>,
    pub key_count: Option<u32>,
    pub filter_bytes: Option<usize>,
    pub estimated_size: Option<u32>,
}

/// Describes the metadata already pinned by an open SST. Resolving a partition either
/// borrows the full tail or addresses one independently cached object range.
pub trait SstableReadFormat: std::fmt::Debug + Send + Sync {
    fn partition_count(&self) -> usize {
        1
    }
    /// Cache weight of the owned directory, including the directory allocation and
    /// its heap contents. The cache adds the enclosing value's inline size.
    fn heap_size(&self) -> usize;
    fn raw_block_format(&self) -> Option<RawBlockFormat> {
        None
    }
    fn summary(&self) -> SstableRootSummary<'_>;
    fn partitions_for_key_range(&self, range: &KeyRange) -> Range<usize>;
    fn partition_block_range(&self, ordinal: usize) -> Option<Range<usize>>;
    fn partition_smallest_key(&self, ordinal: usize) -> Option<&[u8]>;
    fn partition(&self, ordinal: usize) -> Option<PartitionSource<'_>>;
    fn decode_partition(&self, _ordinal: usize, _bytes: &[u8]) -> HummockResult<DecodedPartition> {
        Err(HummockError::decode_error(
            "SST format has no external metadata partitions",
        ))
    }

    /// Checks a prefix with the metadata available on open. Lazy formats check it on the
    /// selected partitions instead, so a negative probe need not open unrelated partitions.
    fn prefilter(
        &self,
        _range: &UserKeyRangeRef<'_>,
        _hash: u64,
        _stats: &mut StoreLocalStatistic,
    ) -> bool {
        true
    }

    /// Estimated bytes starting at each split point available in the root index.
    fn for_each_split_point(&self, visit: &mut dyn FnMut(u64, &[u8])) -> HummockResult<()>;
}

pub struct ResidentPartition<'a> {
    pub first_block: usize,
    pub blocks: &'a [BlockMeta],
    pub filter: Option<&'a dyn SstablePartitionFilter>,
    pub upper_key: Option<&'a [u8]>,
}

pub enum PartitionSource<'a> {
    Resident(ResidentPartition<'a>),
    Object {
        range: Range<usize>,
        first_block: usize,
    },
}

impl SstableReadMeta {
    pub(crate) fn inline_partition(&self) -> Option<SstableReadPartition> {
        if let Some(table) = self.resident() {
            return Some(SstableReadPartition::resident(table));
        }
        let format = self.format();
        if format.partition_count() == 1
            && matches!(format.partition(0), Some(PartitionSource::Resident(_)))
        {
            Some(SstableReadPartition::root_resident(self, 0))
        } else {
            None
        }
    }

    pub(crate) fn cached_partition(
        &self,
        store: &SstableStore,
        ordinal: usize,
    ) -> Option<SstableReadPartition> {
        match self.format().partition(ordinal)? {
            PartitionSource::Resident(_) => {
                Some(SstableReadPartition::root_resident(self, ordinal))
            }
            PartitionSource::Object { first_block, .. } => {
                store.meta_partition_cached(self, ordinal, first_block)
            }
        }
    }

    pub async fn load_partition(
        &self,
        store: &SstableStore,
        ordinal: usize,
        stats: &mut StoreLocalStatistic,
    ) -> HummockResult<SstableReadPartition> {
        self.load_partition_with_reservation(store, ordinal, stats, ())
            .await
    }

    pub(crate) async fn load_partition_with_reservation(
        &self,
        store: &SstableStore,
        ordinal: usize,
        stats: &mut StoreLocalStatistic,
        reservation: impl Send + 'static,
    ) -> HummockResult<SstableReadPartition> {
        match self.format().partition(ordinal).ok_or_else(|| {
            HummockError::decode_error(format!("invalid metadata partition {ordinal}"))
        })? {
            PartitionSource::Resident(_) => Ok(SstableReadPartition::root_resident(self, ordinal)),
            PartitionSource::Object { range, first_block } => {
                store
                    .meta_partition(self, ordinal, range, first_block, stats, reservation)
                    .await
            }
        }
    }
}

pub(crate) fn create_sstable_iterator<T: SstableIteratorType>(
    metadata: SstableReadMeta,
    store: SstableStoreRef,
    options: Arc<SstableIteratorReadOptions>,
    info: &SstableInfo,
) -> FormatAwareSstableIterator<T> {
    assert_eq!(info.object_id, metadata.object_id());
    match metadata.into_resident() {
        Ok(sst) => HummockIteratorUnion::First(T::create(sst, store, options, info)),
        Err(index) => HummockIteratorUnion::Second(PartitionedSstableIterator::new(
            index, store, options, info,
        )),
    }
}
