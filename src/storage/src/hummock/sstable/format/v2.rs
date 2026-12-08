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

//! V2 SST file layout, with read compatibility for V1.

use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

use bytes::{Buf, BufMut};
use risingwave_hummock_sdk::key::{FullKey, UserKeyRangeRef};
use risingwave_hummock_sdk::key_range::KeyRange;
use risingwave_hummock_sdk::{HummockEpoch, HummockSstableObjectId};
use serde::{Deserialize, Serialize};
use tracing::warn;

use super::block_meta::BlockMeta;
use super::read::{PartitionSource, ResidentPartition, SstableReadFormat, SstableRootSummary};
use super::write::{
    RawBlockFormat, SstableFormatBuilder, SstableMetadataInput, SstableWriteTail,
    SstableWrittenMetadata, filter_properties,
};
use super::{META_TRAILER_LEN, append_meta_trailer, decode_meta_footer_version};
use crate::hummock::sstable::utils::{self, get_length_prefixed_slice, put_length_prefixed_slice};
use crate::hummock::sstable::xxhash64_verify;
use crate::hummock::{FilterBuilder, HummockError, HummockResult, MemoryLimiter, Sstable};
use crate::monitor::StoreLocalStatistic;

pub(super) const OLD_VERSION: u32 = 1;
pub(crate) const VERSION: u32 = 2;
const FOOTER_LEN: usize = size_of::<u64>() + META_TRAILER_LEN;

struct Footer {
    meta_offset: u64,
    checksum: u64,
    version: u32,
}

impl Footer {
    fn append(mut buf: impl BufMut + AsRef<[u8]>, metadata_start: usize, meta_offset: u64) {
        buf.put_u64_le(meta_offset);
        append_meta_trailer(buf, metadata_start, VERSION);
    }

    fn decode(mut bytes: &[u8], version: u32) -> HummockResult<Self> {
        if bytes.len() != FOOTER_LEN {
            return Err(HummockError::decode_error("invalid SST footer length"));
        }
        let meta_offset = bytes.get_u64_le();
        let checksum = bytes.get_u64_le();
        if version != VERSION && version != OLD_VERSION {
            return Err(HummockError::invalid_format_version(version));
        }
        Ok(Self {
            meta_offset,
            checksum,
            version,
        })
    }
}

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
    pub(crate) fn footer_range(file_size: usize) -> HummockResult<Range<usize>> {
        let start = file_size
            .checked_sub(FOOTER_LEN)
            .ok_or_else(|| HummockError::decode_error("SST is shorter than its footer"))?;
        Ok(start..file_size)
    }

    #[cfg(test)]
    pub(super) fn meta_offset_from_footer(footer: &[u8], start: usize) -> HummockResult<u64> {
        Self::meta_offset_from_footer_version(footer, start, decode_meta_footer_version(footer)?)
    }

    pub(super) fn meta_offset_from_footer_version(
        footer: &[u8],
        start: usize,
        version: u32,
    ) -> HummockResult<u64> {
        let offset = Footer::decode(footer, version)?.meta_offset;
        if offset > start as u64 {
            return Err(HummockError::decode_error(
                "SST metadata starts after its footer",
            ));
        }
        Ok(offset)
    }

    pub(in crate::hummock::sstable) fn new(
        block_metas: Vec<BlockMeta>,
        bloom_filter: Vec<u8>,
        key_count: u64,
        smallest_key: Vec<u8>,
        largest_key: Vec<u8>,
        meta_offset: u64,
    ) -> Self {
        #[expect(deprecated)]
        let mut meta = Self {
            block_metas,
            bloom_filter,
            estimated_size: 0,
            key_count: u32::try_from(key_count)
                .unwrap_or_else(|_| panic!("V2 SST key count exceeds u32: {key_count}")),
            smallest_key,
            largest_key,
            meta_offset,
            monotonic_tombstone_events: Vec::new(),
            version: VERSION,
        };
        meta.estimated_size = meta_offset
            .checked_add(meta.encoded_size() as u64)
            .and_then(|file_size| u32::try_from(file_size).ok())
            .expect("V2 SST file size exceeds u32");
        meta
    }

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
        Footer::append(buf, start, self.meta_offset);
    }

    pub fn decode(buf: &[u8]) -> HummockResult<Self> {
        let (mut meta, bloom_filter) = Self::decode_with_filter(buf, |data, _| data.to_vec())?;
        meta.bloom_filter = bloom_filter;
        Ok(meta)
    }

    pub(in crate::hummock::sstable) fn decode_with_filter<F>(
        buf: &[u8],
        restore_filter: impl FnOnce(&[u8], &[BlockMeta]) -> F,
    ) -> HummockResult<(Self, F)> {
        Self::decode_with_filter_version(buf, decode_meta_footer_version(buf)?, restore_filter)
    }

    pub(in crate::hummock::sstable) fn decode_with_filter_version<F>(
        buf: &[u8],
        version: u32,
        restore_filter: impl FnOnce(&[u8], &[BlockMeta]) -> F,
    ) -> HummockResult<(Self, F)> {
        let footer_range = Self::footer_range(buf.len())?;
        let footer_start = footer_range.start;
        let Footer {
            meta_offset,
            checksum,
            version,
        } = Footer::decode(&buf[footer_range], version)?;
        // The metadata offset is part of the checksummed payload.
        xxhash64_verify(&buf[..footer_start + size_of::<u64>()], checksum)?;
        let buf = &mut &buf[..footer_start];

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
        let meta = Self {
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
            + FOOTER_LEN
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

pub(super) fn decode_root(
    object_id: HummockSstableObjectId,
    bytes: &[u8],
    _meta_offset: u64,
    skip_bloom_filter_in_serde: bool,
    version: u32,
) -> HummockResult<super::cache::SstableMetaCacheValue> {
    Sstable::from_meta_bytes_version(object_id, bytes, skip_bloom_filter_in_serde, version)
        .map(Into::into)
}

impl SstableReadFormat for Sstable {
    fn heap_size(&self) -> usize {
        self.estimated_meta_cache_memory_weight()
    }

    fn summary(&self) -> SstableRootSummary<'_> {
        SstableRootSummary {
            version: self.meta.version,
            block_count: self.block_count(),
            shard_count: None,
            key_range: Some((&self.meta.smallest_key, &self.meta.largest_key)),
            key_count: Some(self.meta.key_count),
            filter_bytes: Some(if self.has_filter() {
                self.filter_reader.serialized_len()
            } else {
                0
            }),
            estimated_size: Some(self.meta.estimated_size),
        }
    }

    fn partitions_for_key_range(&self, _range: &KeyRange) -> Range<usize> {
        0..1
    }

    fn partition_block_range(&self, ordinal: usize) -> Option<Range<usize>> {
        (ordinal == 0).then(|| 0..self.block_count())
    }

    fn partition_smallest_key(&self, ordinal: usize) -> Option<&[u8]> {
        (ordinal == 0).then_some(self.meta.smallest_key.as_slice())
    }

    fn partition(&self, ordinal: usize) -> Option<PartitionSource<'_>> {
        (ordinal == 0).then_some(PartitionSource::Resident(ResidentPartition {
            first_block: 0,
            blocks: &self.meta.block_metas,
            filter: Some(&self.filter_reader),
            upper_key: Some(&self.meta.largest_key),
        }))
    }

    fn raw_block_format(&self) -> Option<RawBlockFormat> {
        if self.meta.version == VERSION {
            self.filter_reader.raw_block_format()
        } else {
            None
        }
    }

    fn prefilter(
        &self,
        range: &UserKeyRangeRef<'_>,
        hash: u64,
        stats: &mut StoreLocalStatistic,
    ) -> bool {
        crate::hummock::hit_sstable_filter(self, range, hash, stats)
    }

    fn for_each_split_point(&self, visit: &mut dyn FnMut(u64, &[u8])) -> HummockResult<()> {
        for block in self.block_window().blocks {
            visit(u64::from(block.len), &block.smallest_key);
        }
        Ok(())
    }
}

pub struct V2FormatBuilder<F>(pub F);

impl<F: FilterBuilder> SstableFormatBuilder for V2FormatBuilder<F> {
    fn raw_block_format(&self) -> Option<RawBlockFormat> {
        F::RAW_BLOCK_FORMAT
    }

    fn add_filter_key(&mut self, key: &[u8], table_id: u32) {
        self.0.add_key(key, table_id);
    }

    fn block_finished(&mut self, _block: &BlockMeta, limiter: Option<Arc<MemoryLimiter>>) {
        self.0.switch_block(limiter);
    }

    fn approximate_metadata_len(&self) -> usize {
        self.0.approximate_len()
    }

    fn supports_raw_block_filter(&self) -> bool {
        self.0.support_blocked_raw_data()
    }

    fn add_raw_block_filter(&mut self, filter: Vec<u8>) -> HummockResult<()> {
        self.0.add_raw_data(filter);
        Ok(())
    }

    fn finish_metadata(
        &mut self,
        input: SstableMetadataInput,
        limiter: Option<Arc<MemoryLimiter>>,
    ) -> HummockResult<SstableWrittenMetadata> {
        let filter = self.0.finish(limiter);
        let (filter_type, filter_layout) = filter_properties(&self.0, filter.is_some());
        let meta = SstableMeta::new(
            input.block_metas,
            filter.unwrap_or_default(),
            input.key_count,
            input.smallest_key,
            input.largest_key,
            input.data_len,
        );
        Ok(SstableWrittenMetadata {
            meta_offset: meta.meta_offset,
            file_size: meta.estimated_size as u64,
            metadata_size: meta.encoded_size(),
            metadata_read_memory_bytes: None,
            filter_size: meta.bloom_filter.len(),
            filter_type,
            filter_layout,
            tail: SstableWriteTail::from_full_meta(meta),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hummock::xxhash64_checksum;

    #[test]
    fn test_v1_metadata_footer() {
        // Fixed V1 layout. BlockMeta has no per-block key counts in this version.
        let mut tail = vec![
            1, 0, 0, 0, // Block count.
            0, 0, 0, 0, // Block offset.
            8, 0, 0, 0, // Encoded block size.
            12, 0, 0, 0, // Uncompressed block size.
            1, 0, 0, 0, b'k', // Block smallest key.
            0, 0, 0, 0, // Empty filter.
            0, 0, 0, 0, // Estimated file size (unused by this test).
            1, 0, 0, 0, // SST key count.
            1, 0, 0, 0, b'k', // SST smallest key.
            1, 0, 0, 0, b'k', // SST largest key.
            0, 0, 0, 0, // No range tombstone events.
            8, 0, 0, 0, 0, 0, 0, 0, // Metadata offset.
        ];
        let checksum = xxhash64_checksum(&tail);
        tail.put_u64_le(checksum);
        tail.extend_from_slice(&[1, 0, 0, 0, 0x73, 0xab, 0x85, 0x57]);

        let mut object = vec![0; 8];
        object.extend_from_slice(&tail);
        let range = SstableMeta::footer_range(object.len()).unwrap();
        let offset = SstableMeta::meta_offset_from_footer(&object[range.clone()], range.start)
            .unwrap() as usize;
        assert_eq!(offset, 8);
        let decoded = SstableMeta::decode(&object[offset..]).unwrap();
        assert_eq!(decoded.version, 1);
        assert_eq!(decoded.meta_offset, 8);
        assert_eq!(decoded.key_count, 1);
        assert_eq!(decoded.block_metas[0].object_range(), 0..8);
        assert_eq!(decoded.block_metas[0].total_key_count, 0);

        object[range.start] = 0xff;
        assert!(SstableMeta::meta_offset_from_footer(&object[range.clone()], range.start).is_err());
        assert!(SstableMeta::decode(&object[offset..]).is_err());
    }

    #[test]
    fn test_sstable_meta_enc_dec() {
        #[expect(deprecated)]
        let meta = SstableMeta {
            block_metas: vec![
                BlockMeta {
                    smallest_key: b"0-smallest-key".to_vec(),
                    len: 100,
                    ..Default::default()
                },
                BlockMeta {
                    smallest_key: b"5-some-key".to_vec(),
                    offset: 100,
                    len: 100,
                    ..Default::default()
                },
            ],
            bloom_filter: b"0123456789".to_vec(),
            estimated_size: 123,
            key_count: 123,
            smallest_key: b"0-smallest-key".to_vec(),
            largest_key: b"9-largest-key".to_vec(),
            meta_offset: 123,
            monotonic_tombstone_events: vec![],
            version: VERSION,
        };
        let sz = meta.encoded_size();
        let buf = meta.encode_to_bytes();
        assert_eq!(sz, buf.len());
        // Keep the V2 footer bytes compatible with existing readers, independently of decode.
        let (checksummed, trailer) = buf.split_at(buf.len() - 16);
        assert_eq!(
            &checksummed[checksummed.len() - 8..],
            &123_u64.to_le_bytes()
        );
        assert_eq!(&trailer[..8], &xxhash64_checksum(checksummed).to_le_bytes());
        assert_eq!(&trailer[8..], &[2, 0, 0, 0, 0x73, 0xab, 0x85, 0x57]);
        let decoded_meta = SstableMeta::decode(&buf[..]).unwrap();
        assert_eq!(decoded_meta, meta);

        // Bincode encodes structs like tuples. Plain Vec<u8> fields here reproduce the
        // meta disk-cache format before serde_bytes, including nested block metadata.
        let legacy_block_metas: Vec<_> = meta
            .block_metas
            .iter()
            .map(|block| {
                (
                    &block.smallest_key,
                    block.offset,
                    block.len,
                    block.uncompressed_size,
                    block.total_key_count,
                    block.stale_key_count,
                )
            })
            .collect();
        #[expect(deprecated)]
        let legacy_meta = (
            legacy_block_metas,
            &meta.bloom_filter,
            meta.estimated_size,
            meta.key_count,
            &meta.smallest_key,
            &meta.largest_key,
            meta.meta_offset,
            &meta.monotonic_tombstone_events,
            meta.version,
        );
        let legacy_bytes = bincode::serialize(&legacy_meta).unwrap();
        assert_eq!(bincode::serialize(&meta).unwrap(), legacy_bytes);
        let decoded_meta: SstableMeta = bincode::deserialize_from(&mut &legacy_bytes[..]).unwrap();
        assert_eq!(decoded_meta, meta);
    }
}
