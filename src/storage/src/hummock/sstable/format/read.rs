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

use risingwave_common::catalog::TableId;
use risingwave_hummock_sdk::HummockSstableObjectId;
use risingwave_hummock_sdk::key::{EPOCH_LEN, FullKey, TABLE_PREFIX_LEN, UserKeyRangeRef};
use risingwave_hummock_sdk::key_range::KeyRange;
use risingwave_hummock_sdk::sstable_info::SstableInfo;

use super::FormatId;
use crate::hummock::{
    BlockMeta, HummockError, HummockResult, MetaCacheEntry, Sstable, SstableReadMeta, SstableStore,
    TableHolder, XorFilterReader,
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

    /// Keep the global ordinals even when the first matching block is inside a partition.
    pub(crate) fn intersect_key_range(self, range: &KeyRange) -> Self {
        let local = BlockMeta::blocks_for_key_range(self.blocks, range);
        Self {
            first_block: self.first_block + local.start,
            blocks: &self.blocks[local],
            ..self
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

    pub fn block_window(&self) -> BlockWindow<'_> {
        match &self.0 {
            Partition::Resident(sst) => sst.block_window(),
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
                Partition::Loaded { root, ordinal, .. } => {
                    root.root().partition_smallest_key(ordinal + 1)
                }
            })
    }
}

pub struct MetadataWindow {
    pub(super) block_metas: Vec<BlockMeta>,
    filter: Option<XorFilterReader>,
}

impl std::fmt::Debug for MetadataWindow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetadataWindow")
            .field("block_count", &self.block_metas.len())
            .finish_non_exhaustive()
    }
}

impl MetadataWindow {
    pub fn new(block_metas: Vec<BlockMeta>, filter: Option<XorFilterReader>) -> Self {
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

    pub fn estimated_heap_size(&self) -> usize {
        self.block_metas.capacity() * size_of::<BlockMeta>()
            + self
                .block_metas
                .iter()
                .map(BlockMeta::estimated_heap_size)
                .sum::<usize>()
            + self
                .filter
                .as_ref()
                .map_or(0, XorFilterReader::estimated_heap_size)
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

/// The codec owns the decoded index. I/O and traversal stay in the store.
pub trait MetadataIndex: std::fmt::Debug + Send + Sync {
    fn entry_count(&self) -> usize;
    /// Called only with an ordinal below `entry_count()`.
    fn entry(&self, ordinal: usize) -> IndexEntry<'_>;
    fn decode(&self, ordinal: usize, bytes: &[u8]) -> HummockResult<MetadataWindow>;
    /// Peak memory for the root and one partition when the catalog predates cost estimates.
    /// Use the same estimate as the writer for this layout.
    fn read_memory_bytes(&self, root_bytes: u64) -> u64;
    /// Includes the allocation of the index itself.
    fn heap_size(&self) -> usize;
}

pub struct IndexEntry<'a> {
    pub smallest_key: &'a [u8],
    pub blocks: Range<usize>,
    pub object_range: Range<usize>,
    pub estimated_data_bytes: u64,
}

#[derive(Debug)]
pub enum MetadataRoot {
    Full(Box<Sstable>),
    Indexed {
        id: FormatId,
        index: Box<dyn MetadataIndex>,
    },
}

impl MetadataRoot {
    /// The catalog fallback counts only the encoded root for old indexed files.
    pub(crate) fn read_memory_bytes(&self, info: &SstableInfo) -> u64 {
        match self {
            Self::Indexed { index, .. } if info.metadata_estimate.is_none() => {
                let tail = info.file_size.saturating_sub(info.meta_offset);
                index.read_memory_bytes(tail)
            }
            _ => info.metadata_cost().read_memory_bytes,
        }
    }

    pub(super) fn indexed(id: FormatId, index: Box<dyn MetadataIndex>) -> HummockResult<Self> {
        if index.entry_count() == 0 {
            return Err(HummockError::decode_error("empty SST index"));
        }
        let mut next = 0;
        let mut previous = None;
        for ordinal in 0..index.entry_count() {
            let entry = index.entry(ordinal);
            if entry.blocks.start != next
                || entry.blocks.is_empty()
                || entry.smallest_key.len() < TABLE_PREFIX_LEN + EPOCH_LEN
                || previous.is_some_and(|prev| prev >= FullKey::decode(entry.smallest_key))
            {
                return Err(HummockError::decode_error("inconsistent SST index"));
            }
            if entry.object_range.is_empty() {
                return Err(HummockError::decode_error("empty SST metadata range"));
            }
            previous = Some(FullKey::decode(entry.smallest_key));
            next = entry.blocks.end;
        }
        Ok(Self::Indexed { id, index })
    }

    pub(super) fn entry(&self, ordinal: usize) -> Option<IndexEntry<'_>> {
        match self {
            Self::Indexed { index, .. } if ordinal < index.entry_count() => {
                Some(index.entry(ordinal))
            }
            _ => None,
        }
    }

    pub fn summary(&self) -> SstableRootSummary<'_> {
        match self {
            Self::Full(sst) => SstableRootSummary {
                version: sst.meta.version,
                block_count: sst.block_count(),
                shard_count: None,
                key_range: Some((&sst.meta.smallest_key, &sst.meta.largest_key)),
                key_count: Some(sst.meta.key_count),
                filter_bytes: Some(if sst.has_filter() {
                    sst.filter_reader.serialized_len()
                } else {
                    0
                }),
                estimated_size: Some(sst.meta.estimated_size),
            },
            Self::Indexed { id, index } => SstableRootSummary {
                version: id.0,
                block_count: index.entry(index.entry_count() - 1).blocks.end,
                shard_count: Some(index.entry_count()),
                key_range: None,
                key_count: None,
                filter_bytes: None,
                estimated_size: None,
            },
        }
    }

    pub fn partition_count(&self) -> usize {
        match self {
            Self::Full(_) => 1,
            Self::Indexed { index, .. } => index.entry_count(),
        }
    }

    pub fn partition_block_range(&self, ordinal: usize) -> Option<Range<usize>> {
        match self {
            Self::Full(sst) => (ordinal == 0).then(|| 0..sst.block_count()),
            _ => Some(self.entry(ordinal)?.blocks),
        }
    }

    pub fn partition_smallest_key(&self, ordinal: usize) -> Option<&[u8]> {
        match self {
            Self::Full(sst) => (ordinal == 0).then_some(&sst.meta.smallest_key),
            _ => Some(self.entry(ordinal)?.smallest_key),
        }
    }

    pub(crate) fn partition_point(
        &self,
        mut predicate: impl FnMut(FullKey<&[u8]>) -> bool,
    ) -> usize {
        let mut first = 0;
        let mut end = self.partition_count();
        while first < end {
            let middle = first + (end - first) / 2;
            let key = FullKey::decode(self.partition_smallest_key(middle).expect("partition key"));
            if predicate(key) {
                first = middle + 1;
            } else {
                end = middle;
            }
        }
        first
    }

    pub fn partitions_for_key_range(&self, range: &KeyRange) -> Range<usize> {
        if matches!(self, Self::Full(_)) {
            return 0..1;
        }
        let first = if range.left.is_empty() {
            0
        } else {
            let left = FullKey::decode(&range.left);
            self.partition_point(|key| key <= left).saturating_sub(1)
        };
        let end = if range.right.is_empty() {
            self.partition_count()
        } else {
            let right = FullKey::decode(&range.right);
            self.partition_point(|key| key < right || (!range.right_exclusive && key == right))
        };
        first.min(end)..end
    }

    pub(crate) fn decode_partition(
        &self,
        ordinal: usize,
        bytes: &[u8],
    ) -> HummockResult<MetadataWindow> {
        let Self::Indexed { index, .. } = self else {
            unreachable!("full metadata has no external partitions")
        };
        let window = index.decode(ordinal, bytes)?;
        index.entry(ordinal).validate(&window)?;
        Ok(window)
    }

    pub(crate) fn prefilter(
        &self,
        range: &UserKeyRangeRef<'_>,
        hash: u64,
        stats: &mut StoreLocalStatistic,
    ) -> bool {
        match self {
            Self::Full(sst) => crate::hummock::hit_sstable_filter(sst, range, hash, stats),
            Self::Indexed { .. } => true,
        }
    }

    pub(crate) fn for_each_split_point(&self, range: &KeyRange, mut visit: impl FnMut(u64, &[u8])) {
        match self {
            Self::Full(sst) => {
                for block in sst.block_window().intersect_key_range(range).blocks {
                    visit(u64::from(block.len), &block.smallest_key);
                }
            }
            Self::Indexed { index, .. } => {
                for ordinal in self.partitions_for_key_range(range) {
                    let entry = index.entry(ordinal);
                    visit(entry.estimated_data_bytes, entry.smallest_key);
                }
            }
        }
    }
}

impl IndexEntry<'_> {
    fn validate(&self, window: &MetadataWindow) -> HummockResult<()> {
        if self.blocks.len() != window.block_metas.len()
            || window
                .block_metas
                .first()
                .is_none_or(|b| b.smallest_key != self.smallest_key)
        {
            return Err(HummockError::decode_error(
                "SST metadata window disagrees with index",
            ));
        }
        Ok(())
    }
}

impl SstableReadMeta {
    /// Only a complete native directory provides both raw block and filter bytes.
    pub(crate) fn into_raw_copy_source(
        self,
        expected: super::write::RawBlockFormat,
    ) -> Option<TableHolder> {
        let table = self.into_resident().ok()?;
        (table.meta.version == super::v2::VERSION
            && table.block_count() > 0
            && table.filter_reader.raw_block_format() == Some(expected))
        .then_some(table)
    }

    pub(crate) fn cached_partition(
        &self,
        store: &SstableStore,
        ordinal: usize,
    ) -> Option<SstableReadPartition> {
        if let Some(table) = self.resident() {
            return (ordinal == 0).then(|| SstableReadPartition::resident(table));
        }
        let entry = self.root().entry(ordinal)?;
        store.meta_partition_cached(self, ordinal, entry.blocks.start)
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
        if ordinal == 0
            && let Some(table) = self.resident()
        {
            return Ok(SstableReadPartition::resident(table));
        }
        let entry = self.root().entry(ordinal).ok_or_else(|| {
            HummockError::decode_error(format!("invalid metadata partition {ordinal}"))
        })?;
        store
            .meta_partition(
                self,
                ordinal,
                entry.object_range,
                entry.blocks.start,
                stats,
                reservation,
            )
            .await
    }
}
