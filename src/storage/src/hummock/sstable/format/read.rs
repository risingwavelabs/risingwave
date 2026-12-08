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

use std::ops::Range;

use risingwave_common::catalog::TableId;
use risingwave_hummock_sdk::HummockSstableObjectId;
use risingwave_hummock_sdk::key::UserKeyRangeRef;

use super::BlockMeta;

/// The block metadata already resolved for the requested part of an SST.
/// The window covers consecutive physical data blocks. Its ordinals are global to
/// the SST, including in the block cache.
#[derive(Clone, Copy)]
pub struct BlockWindow<'a> {
    pub file_size: u64,
    pub object_id: HummockSstableObjectId,
    pub first_block: usize,
    pub blocks: &'a [BlockMeta],
}

impl BlockWindow<'_> {
    pub fn end_block(self) -> usize {
        self.first_block + self.blocks.len()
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

    pub(in crate::hummock) fn block_info(self, index: usize) -> (Range<usize>, usize) {
        let block = &self.blocks[index - self.first_block];
        let start = block.offset as usize;
        (
            start..start + block.len as usize,
            block.uncompressed_size as usize,
        )
    }
}

/// A pinned metadata window usable by data-block reads without consulting the codec.
/// A format can borrow a resident tail or supply a window resolved by its opener.
/// The owner keeps the window pinned for the lifetime of the consuming iterator.
pub trait SstableReadFormat: Send + Sync {
    fn block_window(&self) -> BlockWindow<'_>;

    /// A false result must rule out the requested hash in this window.
    fn may_match_hash(&self, _range: &UserKeyRangeRef<'_>, _hash: u64) -> bool {
        true
    }
}
