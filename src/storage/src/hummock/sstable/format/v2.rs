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

//! Native metadata for the V1 reader and V2 reader/writer.

// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashSet;
use std::sync::Arc;

use bytes::{Buf, BufMut};
use risingwave_hummock_sdk::HummockEpoch;
use risingwave_hummock_sdk::key::FullKey;
use risingwave_pb::hummock::{PbSstableFilterLayout, PbSstableFilterType};
use serde::{Deserialize, Serialize};
use tracing::warn;

use super::{
    BlockWindow, SstableFormatBuilder, SstableMetadataInput, SstableReadFormat, SstableWriteTail,
    SstableWrittenMetadata,
};
use crate::hummock::sstable::utils::{self, get_length_prefixed_slice, put_length_prefixed_slice};
use crate::hummock::sstable::{BlockMeta, xxhash64_checksum, xxhash64_verify};
use crate::hummock::{FilterBuilder, HummockError, HummockResult, MemoryLimiter, Sstable};

const MAGIC: u32 = 0x5785ab73;
const OLD_VERSION: u32 = 1;
pub(in crate::hummock::sstable) const VERSION: u32 = 2;

/// Assume that watermark1 is 5, watermark2 is 7, watermark3 is 11, delete ranges
/// `{ [0, wmk1) in epoch1, [wmk1, wmk2) in epoch2, [wmk2, wmk3) in epoch3 }`
/// can be transformed into events below:
/// `{ <0, +epoch1> <wmk1, -epoch1> <wmk1, +epoch2> <wmk2, -epoch2> <wmk2, +epoch3> <wmk3,
/// -epoch3> }`
/// Then we can get monotonic events (they are in order by user key) as below:
/// `{ <0, epoch1>, <wmk1, epoch2>, <wmk2, epoch3>, <wmk3, +inf> }`
/// which means that delete range of [0, wmk1) is epoch1, delete range of [wmk1, wmk2) if epoch2,
/// etc. In this example, at the event key wmk1 (5), delete range changes from epoch1 to epoch2,
/// thus the `new epoch` is epoch2. epoch2 will be used from the event key wmk1 (5) and till the
/// next event key wmk2 (7) (not inclusive).
/// If there is no range deletes between current event key and next event key, `new_epoch` will be
/// `HummockEpoch::MAX`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct MonotonicDeleteEvent {
    pub event_key:
        risingwave_hummock_sdk::key::range_delete_backward_compatibility_serde_struct::PointRange,
    pub new_epoch: HummockEpoch,
}

impl MonotonicDeleteEvent {
    pub fn encode(&self, mut buf: impl BufMut) {
        self.event_key
            .left_user_key
            .encode_length_prefixed(&mut buf);
        buf.put_u8(if self.event_key.is_exclude_left_key {
            1
        } else {
            0
        });
        buf.put_u64_le(self.new_epoch);
    }

    pub fn decode(buf: &mut &[u8]) -> Self {
        use risingwave_hummock_sdk::key::range_delete_backward_compatibility_serde_struct::*;
        let user_key = UserKey::decode_length_prefixed(buf);
        let exclude_left_key_flag = buf.get_u8();
        let is_exclude_left_key = match exclude_left_key_flag {
            0 => false,
            1 => true,
            _ => panic!("exclusive flag should be either 0 or 1"),
        };
        let new_epoch = buf.get_u64_le();
        Self {
            event_key: PointRange {
                left_user_key: user_key,
                is_exclude_left_key,
            },
            new_epoch,
        }
    }
}

impl BlockMeta {
    /// Format:
    ///
    /// ```plain
    /// | offset (4B) | len (4B) | uncompressed size (4B) | smallest key len (4B) | smallest key |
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
}

#[derive(Default, Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct SstableMeta {
    pub block_metas: Vec<BlockMeta>,
    #[serde(with = "serde_bytes")]
    pub bloom_filter: Vec<u8>,
    pub estimated_size: u32,
    pub key_count: u32,
    #[serde(with = "serde_bytes")]
    pub smallest_key: Vec<u8>,
    #[serde(with = "serde_bytes")]
    pub largest_key: Vec<u8>,
    pub meta_offset: u64,
    /// Assume that watermark1 is 5, watermark2 is 7, watermark3 is 11, delete ranges
    /// `{ [0, wmk1) in epoch1, [wmk1, wmk2) in epoch2, [wmk2, wmk3) in epoch3 }`
    /// can be transformed into events below:
    /// `{ <0, +epoch1> <wmk1, -epoch1> <wmk1, +epoch2> <wmk2, -epoch2> <wmk2, +epoch3> <wmk3,
    /// -epoch3> }`
    /// Then we can get monotonic events (they are in order by user key) as below:
    /// `{ <0, epoch1>, <wmk1, epoch2>, <wmk2, epoch3>, <wmk3, +inf> }`
    /// which means that delete range of [0, wmk1) is epoch1, delete range of [wmk1, wmk2) if
    /// epoch2, etc. In this example, at the event key wmk1 (5), delete range changes from
    /// epoch1 to epoch2, thus the `new epoch` is epoch2. epoch2 will be used from the event
    /// key wmk1 (5) and till the next event key wmk2 (7) (not inclusive).
    /// If there is no range deletes between current event key and next event key, `new_epoch` will
    /// be `HummockEpoch::MAX`.
    #[deprecated]
    pub monotonic_tombstone_events: Vec<MonotonicDeleteEvent>,
    /// Format version, for further compatibility.
    pub version: u32,
}

impl SstableMeta {
    /// Format:
    ///
    /// ```plain
    /// | N (4B) |
    /// | block meta 0 | ... | block meta N-1 |
    /// | SST filter len (4B) | SST filter |
    /// | estimated size (4B) | key count (4B) |
    /// | smallest key len (4B) | smallest key |
    /// | largest key len (4B) | largest key |
    /// | K (4B) |
    /// | tombstone-event 0 | ... | tombstone-event K-1 |
    /// | file offset of this meta block (8B) |
    /// | checksum (8B) | version (4B) | magic (4B) |
    /// ```
    pub fn encode_to_bytes(&self) -> Vec<u8> {
        let encoded_size = self.encoded_size();
        let mut buf = Vec::with_capacity(encoded_size);
        self.encode_to(&mut buf);
        buf
    }

    pub fn encode_to(&self, mut buf: impl BufMut + AsRef<[u8]>) {
        let start = buf.as_ref().len();

        buf.put_u32_le(
            utils::checked_into_u32(self.block_metas.len()).unwrap_or_else(|_| {
                let tmp_full_key = FullKey::decode(&self.smallest_key);
                panic!(
                    "WARN overflow can't convert block_metas_len {} into u32 table {}",
                    self.block_metas.len(),
                    tmp_full_key.user_key.table_id,
                )
            }),
        );
        for block_meta in &self.block_metas {
            block_meta.encode(&mut buf);
        }
        put_length_prefixed_slice(&mut buf, &self.bloom_filter);
        buf.put_u32_le(self.estimated_size);
        buf.put_u32_le(self.key_count);
        put_length_prefixed_slice(&mut buf, &self.smallest_key);
        put_length_prefixed_slice(&mut buf, &self.largest_key);
        #[expect(deprecated)]
        buf.put_u32_le(
            utils::checked_into_u32(self.monotonic_tombstone_events.len()).unwrap_or_else(|_| {
                let tmp_full_key = FullKey::decode(&self.smallest_key);
                panic!(
                    "WARN overflow can't convert monotonic_tombstone_events_len {} into u32 table {}",
                    self.monotonic_tombstone_events.len(),
                    tmp_full_key.user_key.table_id,
                )
            }),
        );
        #[expect(deprecated)]
        for monotonic_tombstone_event in &self.monotonic_tombstone_events {
            monotonic_tombstone_event.encode(&mut buf);
        }
        buf.put_u64_le(self.meta_offset);

        let end = buf.as_ref().len();

        let checksum = xxhash64_checksum(&buf.as_ref()[start..end]);
        buf.put_u64_le(checksum);
        buf.put_u32_le(VERSION);
        buf.put_u32_le(MAGIC);
    }

    pub fn decode(buf: &[u8]) -> HummockResult<Self> {
        let (mut meta, bloom_filter) = decode_metadata(buf, |data, _| data.to_vec())?;
        meta.bloom_filter = bloom_filter;
        Ok(meta)
    }

    #[inline]
    pub fn encoded_size(&self) -> usize {
        4 // block meta count
            + self
            .block_metas
            .iter()
            .map(|block_meta| block_meta.encoded_size())
            .sum::<usize>()
            + 4 // monotonic tombstone events len
            + 4 // SST filter len
            + self.bloom_filter.len()
            + 4 // estimated size
            + 4 // key count
            + 4 // key len
            + self.smallest_key.len()
            + 4 // key len
            + self.largest_key.len()
            + 8 // footer
            + 8 // checksum
            + 4 // version
            + 4 // magic
    }

    #[expect(
        deprecated,
        reason = "monotonic_tombstone_events is deprecated but still contributes to decoded meta heap size"
    )]
    pub(in crate::hummock::sstable) fn estimated_heap_size(&self) -> usize {
        self.block_metas.capacity() * std::mem::size_of::<BlockMeta>()
            + self
                .block_metas
                .iter()
                .map(BlockMeta::estimated_heap_size)
                .sum::<usize>()
            + self.bloom_filter.capacity()
            + self.smallest_key.capacity()
            + self.largest_key.capacity()
            + self.monotonic_tombstone_events.capacity()
                * std::mem::size_of::<MonotonicDeleteEvent>()
    }
}

pub(in crate::hummock::sstable) fn decode_metadata<F>(
    buf: &[u8],
    restore_filter: impl FnOnce(&[u8], &[BlockMeta]) -> F,
) -> HummockResult<(SstableMeta, F)> {
    let mut cursor = buf.len();

    cursor -= 4;
    let magic = (&buf[cursor..]).get_u32_le();
    if magic != MAGIC {
        return Err(HummockError::magic_mismatch(MAGIC, magic));
    }

    cursor -= 4;
    let version = (&buf[cursor..cursor + 4]).get_u32_le();
    if version != VERSION && version != OLD_VERSION {
        return Err(HummockError::invalid_format_version(version));
    }

    cursor -= 8;
    let checksum = (&buf[cursor..cursor + 8]).get_u64_le();
    let buf = &mut &buf[..cursor];
    xxhash64_verify(buf, checksum)?;

    let block_meta_count = buf.get_u32_le() as usize;
    let mut block_metas = Vec::with_capacity(block_meta_count);
    if version == OLD_VERSION {
        for _ in 0..block_meta_count {
            block_metas.push(BlockMeta::decode_from_v1(buf));
        }
    } else {
        for _ in 0..block_meta_count {
            block_metas.push(BlockMeta::decode(buf));
        }
    }

    let filter_len = buf.get_u32_le() as usize;
    let filter_data = &buf[..filter_len];
    buf.advance(filter_len);
    let estimated_size = buf.get_u32_le();
    let key_count = buf.get_u32_le();
    let smallest_key = get_length_prefixed_slice(buf);
    let largest_key = get_length_prefixed_slice(buf);
    let tomb_event_count = buf.get_u32_le() as usize;
    let mut monotonic_tombstone_events = Vec::with_capacity(tomb_event_count);
    for _ in 0..tomb_event_count {
        let monotonic_tombstone_event = MonotonicDeleteEvent::decode(buf);
        monotonic_tombstone_events.push(monotonic_tombstone_event);
    }
    let meta_offset = buf.get_u64_le();

    if !monotonic_tombstone_events.is_empty() {
        warn!(
            count = monotonic_tombstone_events.len(),
            tables = ?monotonic_tombstone_events
                .iter()
                .map(|event| event.event_key.left_user_key.table_id)
                .collect::<HashSet<_>>(),
            "read non-empty range tombstones");
    }

    let filter = restore_filter(filter_data, &block_metas);
    #[expect(deprecated)]
    let meta = SstableMeta {
        block_metas,
        bloom_filter: Vec::new(),
        estimated_size,
        key_count,
        smallest_key,
        largest_key,
        meta_offset,
        monotonic_tombstone_events,
        version,
    };
    Ok((meta, filter))
}

/// Finalize the native metadata after the common builder writes its last data block.
fn build_metadata(input: SstableMetadataInput<'_>, filter: Option<Vec<u8>>) -> SstableMeta {
    let SstableMetadataInput {
        block_metas,
        total_key_count,
        smallest_key,
        largest_key,
        data_len: meta_offset,
        last_table_id,
        table_ids,
    } = input;
    #[expect(deprecated)]
    let mut meta = SstableMeta {
        block_metas,
        bloom_filter: filter.unwrap_or_default(),
        estimated_size: 0,
        key_count: utils::checked_into_u32(total_key_count).unwrap_or_else(|_| {
            panic!(
                "WARN overflow can't convert total_key_count {} into u32 tables {:?}",
                total_key_count, table_ids,
            )
        }),
        smallest_key,
        largest_key,
        meta_offset,
        monotonic_tombstone_events: vec![],
        version: VERSION,
    };

    let meta_encode_size = meta.encoded_size();
    let encoded_size_u32 = utils::checked_into_u32(meta_encode_size).unwrap_or_else(|_| {
        panic!(
            "WARN overflow can't convert meta_encoded_size {} into u32 tables {:?}",
            meta_encode_size, table_ids,
        )
    });
    let meta_offset_u32 = utils::checked_into_u32(meta_offset).unwrap_or_else(|_| {
        panic!(
            "WARN overflow can't convert meta_offset {} into u32 tables {:?}",
            meta_offset, table_ids,
        )
    });
    meta.estimated_size = encoded_size_u32
        .checked_add(meta_offset_u32)
        .unwrap_or_else(|| {
            panic!(
                "WARN overflow encoded_size_u32 {} meta_offset_u32 {} table_id {:?} table_ids {:?}",
                encoded_size_u32, meta_offset_u32, last_table_id, table_ids
            )
        });
    meta
}

impl SstableReadFormat for Sstable {
    fn block_window(&self) -> BlockWindow<'_> {
        BlockWindow {
            object_id: self.id,
            file_size: self.meta.estimated_size as u64,
            first_block: 0,
            blocks: &self.meta.block_metas,
        }
    }

    fn may_match_hash(
        &self,
        range: &risingwave_hummock_sdk::key::UserKeyRangeRef<'_>,
        hash: u64,
    ) -> bool {
        self.filter_reader
            .may_match(&self.meta.block_metas, range, hash)
    }
}

pub struct V2FormatBuilder<F>(pub F);

impl<F: FilterBuilder> SstableFormatBuilder for V2FormatBuilder<F> {
    // The existing fast compactor chooses physical compatibility and provides reusable filters.
    fn accepts_raw_blocks(&self) -> bool {
        self.0.support_blocked_raw_data()
    }

    fn add_filter_key(&mut self, key: &[u8], table_id: u32) {
        self.0.add_key(key, table_id);
    }

    fn finish_block(&mut self, _block: &BlockMeta, limiter: Option<Arc<MemoryLimiter>>) {
        self.0.switch_block(limiter);
    }

    fn estimated_metadata_size(&self) -> usize {
        self.0.approximate_len()
    }

    fn add_raw_block_filter(&mut self, filter: Vec<u8>) {
        self.0.add_raw_data(filter);
    }

    fn finish_metadata(
        mut self,
        input: SstableMetadataInput<'_>,
        limiter: Option<Arc<MemoryLimiter>>,
    ) -> HummockResult<SstableWrittenMetadata> {
        let filter = self.0.finish(limiter);
        let (filter_type, filter_layout) = if filter.is_none() {
            (
                PbSstableFilterType::SstableFilterNone,
                PbSstableFilterLayout::Unspecified,
            )
        } else if self.0.support_blocked_raw_data() {
            (self.0.filter_type(), PbSstableFilterLayout::Blocked)
        } else {
            (self.0.filter_type(), PbSstableFilterLayout::Plain)
        };
        let meta = build_metadata(input, filter);
        Ok(SstableWrittenMetadata {
            meta_offset: meta.meta_offset,
            file_size: meta.estimated_size as u64,
            metadata_size: meta.encoded_size(),
            filter_size: meta.bloom_filter.len(),
            filter_type,
            filter_layout,
            tail: SstableWriteTail::from_v2(meta),
        })
    }
}
