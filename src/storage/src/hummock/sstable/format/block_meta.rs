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

//! Data block coordinates and key statistics shared by SST formats.

use std::ops::Range;

use bytes::{Buf, BufMut};
use risingwave_common::catalog::TableId;
use risingwave_hummock_sdk::KeyComparator;
use risingwave_hummock_sdk::key::FullKey;
use risingwave_hummock_sdk::key_range::KeyRange;
use serde::{Deserialize, Serialize};

use crate::hummock::sstable::utils::{get_length_prefixed_slice, put_length_prefixed_slice};
use crate::hummock::{HummockError, HummockResult};

#[derive(Clone, Default, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BlockMeta {
    #[serde(with = "serde_bytes")]
    pub smallest_key: Vec<u8>,
    pub offset: u32,
    pub len: u32,
    pub uncompressed_size: u32,
    pub total_key_count: u32,
    pub stale_key_count: u32,
}

impl BlockMeta {
    pub fn object_range(&self) -> Range<usize> {
        let start = self.offset as usize;
        start..start + self.len as usize
    }

    pub(crate) fn contiguous_range(blocks: &[Self]) -> HummockResult<Range<usize>> {
        let first = blocks
            .first()
            .ok_or_else(|| HummockError::decode_error("empty SST block range"))?;
        let start = first.offset as usize;
        let end = blocks.iter().try_fold(start, |expected_offset, block| {
            let range = block.object_range();
            if range.start != expected_offset {
                return Err(HummockError::decode_error("noncontiguous SST blocks"));
            }
            Ok(range.end)
        })?;
        Ok(start..end)
    }

    pub(crate) fn blocks_for_key_range(blocks: &[Self], range: &KeyRange) -> Range<usize> {
        let first = if range.left.is_empty() {
            0
        } else {
            blocks
                .partition_point(|block| {
                    KeyComparator::compare_encoded_full_key(&block.smallest_key, &range.left)
                        .is_le()
                })
                .saturating_sub(1)
        };
        let end = if range.right.is_empty() {
            blocks.len()
        } else {
            blocks.partition_point(|block| {
                let cmp =
                    KeyComparator::compare_encoded_full_key(&block.smallest_key, &range.right);
                cmp.is_lt() || (!range.right_exclusive && cmp.is_eq())
            })
        };
        first.min(end)..end
    }

    /// The native block record stores offsets and statistics followed by the key.
    /// Each integer is little-endian u32. The key bytes follow their length.
    ///
    /// ```text
    /// offset | len | uncompressed size | total keys | stale keys | key length | key
    /// ```
    pub fn encode(&self, mut buf: impl BufMut) {
        buf.put_u32_le(self.offset);
        buf.put_u32_le(self.len);
        buf.put_u32_le(self.uncompressed_size);
        buf.put_u32_le(self.total_key_count);
        buf.put_u32_le(self.stale_key_count);
        put_length_prefixed_slice(buf, &self.smallest_key);
    }

    pub fn decode(buf: &mut &[u8]) -> Self {
        let offset = buf.get_u32_le();
        let len = buf.get_u32_le();
        let uncompressed_size = buf.get_u32_le();

        let total_key_count = buf.get_u32_le();
        let stale_key_count = buf.get_u32_le();
        let smallest_key = get_length_prefixed_slice(buf);
        Self {
            smallest_key,
            offset,
            len,
            uncompressed_size,
            total_key_count,
            stale_key_count,
        }
    }

    pub fn decode_from_v1(buf: &mut &[u8]) -> Self {
        let offset = buf.get_u32_le();
        let len = buf.get_u32_le();
        let uncompressed_size = buf.get_u32_le();
        let total_key_count = 0;
        let stale_key_count = 0;
        let smallest_key = get_length_prefixed_slice(buf);
        Self {
            smallest_key,
            offset,
            len,
            uncompressed_size,
            total_key_count,
            stale_key_count,
        }
    }

    #[inline]
    pub fn encoded_size(&self) -> usize {
        24 /* offset + len + key len + uncompressed size + total key count + stale key count */ + self.smallest_key.len()
    }

    pub fn table_id(&self) -> TableId {
        FullKey::decode(&self.smallest_key).user_key.table_id
    }

    pub(super) fn estimated_heap_size(&self) -> usize {
        self.smallest_key.capacity()
    }
}
