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

//! Hummock state store's SST builder, format and iterator

// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
mod block;

use std::fmt::{Debug, Formatter};
use std::ops::{BitXor, Bound, Range};

pub use block::*;
mod block_iterator;
mod format;
pub use block_iterator::*;
mod xor_filter;
use serde::{Deserialize, Serialize};
pub use xor_filter::{
    BlockedXor8FilterBuilder, BlockedXor16FilterBuilder, Xor8FilterBuilder, Xor16FilterBuilder,
    XorFilterReader,
};
pub mod builder;
pub use builder::*;
pub mod writer;
use risingwave_common::catalog::TableId;
pub use writer::*;
mod forward_sstable_iterator;
pub mod multi_builder;
pub use forward_sstable_iterator::*;
mod backward_sstable_iterator;
pub use backward_sstable_iterator::*;
use risingwave_hummock_sdk::HummockSstableObjectId;
use risingwave_hummock_sdk::key::{FullKey, KeyPayloadType, UserKey, UserKeyRangeRef};

mod filter;
mod utils;

pub use filter::{
    DEFAULT_FILTER_HASH_PREALLOC_KEY_COUNT_CAP, FilterBuilder, FilterBuilderOptions,
    NoneFilterBuilder,
};
pub use format::{MonotonicDeleteEvent, SstableMeta, SstableWriteTail};
pub use utils::{CompressionAlgorithm, xxhash64_checksum, xxhash64_verify};
use xxhash_rust::xxh64;

use super::{HummockError, HummockResult};
use crate::hummock::CachePolicy;
use crate::store::ReadOptions;

#[derive(Serialize, Deserialize)]
struct SerdeSstable {
    id: HummockSstableObjectId,
    meta: SstableMeta,
}

impl From<SerdeSstable> for Sstable {
    fn from(SerdeSstable { id, meta }: SerdeSstable) -> Self {
        // Set skip_bloom_filter_in_serde to false because the behavior
        // is determined by the serializer
        Sstable::new(id, meta, false)
    }
}

/// [`Sstable`] is a handle for accessing SST.
#[derive(Clone, Deserialize)]
#[serde(from = "SerdeSstable")]
pub struct Sstable {
    pub id: HummockSstableObjectId,
    pub meta: SstableMeta,
    #[serde(skip)]
    pub filter_reader: XorFilterReader,
    /// SST serde happens when an SST meta is written to meta disk cache.
    /// Excluding the SST filter from serde can reduce the meta disk cache entry size
    /// and reduce disk IO throughput at the cost of making the SST filter useless.
    #[serde(skip)]
    skip_bloom_filter_in_serde: bool,
}

impl Serialize for Sstable {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let mut serde_sstable = SerdeSstable {
            id: self.id,
            meta: self.meta.clone(),
        };
        if !self.skip_bloom_filter_in_serde {
            serde_sstable.meta.bloom_filter = self.filter_reader.encode_to_bytes();
        }
        serde_sstable.serialize(serializer)
    }
}

impl Debug for Sstable {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sstable")
            .field("id", &self.id)
            .field("meta", &self.meta)
            .finish()
    }
}

impl Sstable {
    pub fn new(
        id: HummockSstableObjectId,
        mut meta: SstableMeta,
        skip_bloom_filter_in_serde: bool,
    ) -> Self {
        let filter_data = std::mem::take(&mut meta.bloom_filter);
        let filter_reader = XorFilterReader::new(&filter_data, &meta.block_metas);
        Self {
            id,
            meta,
            filter_reader,
            skip_bloom_filter_in_serde,
        }
    }

    /// Restore an SST handle directly from native metadata bytes.
    pub fn from_meta_bytes(
        id: HummockSstableObjectId,
        bytes: &[u8],
        skip_bloom_filter_in_serde: bool,
    ) -> HummockResult<Self> {
        let (meta, filter_reader) = format::decode_metadata(bytes, XorFilterReader::new)?;
        Ok(Self {
            id,
            meta,
            filter_reader,
            skip_bloom_filter_in_serde,
        })
    }

    #[inline(always)]
    pub fn has_filter(&self) -> bool {
        !self.filter_reader.is_empty()
    }

    pub fn calculate_block_info(&self, block_index: usize) -> (Range<usize>, usize) {
        let block_meta = &self.meta.block_metas[block_index];
        let range =
            block_meta.offset as usize..block_meta.offset as usize + block_meta.len as usize;
        let uncompressed_capacity = block_meta.uncompressed_size as usize;
        (range, uncompressed_capacity)
    }

    #[inline(always)]
    pub fn hash_for_filter(dist_key: &[u8], table_id: u32) -> u64 {
        let dist_key_hash = xxh64::xxh64(dist_key, 0);
        // congyi adds this because he aims to dedup keys in different tables
        (table_id as u64).bitxor(dist_key_hash)
    }

    #[inline(always)]
    pub fn may_match_hash(&self, user_key_range: &UserKeyRangeRef<'_>, hash: u64) -> bool {
        self.filter_reader
            .may_match(&self.meta.block_metas, user_key_range, hash)
    }

    #[inline(always)]
    pub fn block_count(&self) -> usize {
        self.meta.block_metas.len()
    }

    #[inline(always)]
    pub fn estimated_meta_cache_memory_weight(&self) -> usize {
        // This is for foyer's in-memory cache weighter. The disk tier uses foyer `Code`
        // serialization and `estimated_size` instead.
        std::mem::size_of::<Self>()
            + self.meta.estimated_heap_size()
            + self.filter_reader.estimated_heap_size()
    }

    /// Size of the meta disk-cache value, without cloning metadata or encoding its filter.
    pub(crate) fn serde_encoded_size(&self) -> usize {
        // Bincode's default format encodes a struct like a tuple and uses a fixed-width
        // length prefix for byte vectors. Replacing the bloom payload changes only its
        // byte count. Keep sizing the other fields through serde as the format evolves.
        let size = bincode::serialized_size(&(self.id, &self.meta)).unwrap() as usize;
        if self.skip_bloom_filter_in_serde {
            size
        } else {
            size - self.meta.bloom_filter.len() + self.filter_reader.serialized_len()
        }
    }
}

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
    pub fn table_id(&self) -> TableId {
        FullKey::decode(&self.smallest_key).user_key.table_id
    }

    fn estimated_heap_size(&self) -> usize {
        self.smallest_key.capacity()
    }
}

#[derive(Default)]
pub struct SstableIteratorReadOptions {
    pub cache_policy: CachePolicy,
    /// The table being read by the state-store request. When present in the SST's table IDs,
    /// SST iterators can avoid blocks for other tables colocated in the same physical SST.
    /// Otherwise, they use the SST's full table ID range.
    pub read_table_id: Option<TableId>,
    /// The only hard upper bound of this scan. It limits the iterator's block window.
    pub scan_end_user_key: Option<Bound<UserKey<KeyPayloadType>>>,
    /// Whether to prefetch blocks within the already-bounded scan window.
    pub prefetch: bool,
}

impl SstableIteratorReadOptions {
    /// Builds options with prefetch disabled. Range scans enable it explicitly after setting the
    /// scan bound, while point gets retain the default to avoid creating a prefetch stream.
    pub fn from_read_options(read_options: &ReadOptions) -> Self {
        Self {
            cache_policy: read_options.cache_policy,
            read_table_id: None,
            scan_end_user_key: None,
            prefetch: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::format::v2::VERSION;
    use super::*;
    use crate::hummock::HummockValue;
    use crate::hummock::iterator::test_utils::{
        default_builder_opt_for_test, iterator_test_key_of,
    };
    use crate::hummock::test_utils::gen_test_sstable_data;
    use crate::store::PrefetchOptions;

    #[test]
    fn test_iterator_read_options_do_not_enable_prefetch_for_point_get() {
        let read_options = ReadOptions {
            prefetch_options: PrefetchOptions::prefetch_for_large_range_scan(),
            ..Default::default()
        };

        let iterator_options = SstableIteratorReadOptions::from_read_options(&read_options);
        assert!(!iterator_options.prefetch);
        assert!(iterator_options.scan_end_user_key.is_none());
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

    #[tokio::test]
    async fn test_sstable_serde() {
        use foyer::Code;

        use crate::hummock::SstableMetaCacheValue;

        let (_, meta) = gen_test_sstable_data(
            default_builder_opt_for_test(),
            (0..100).clone().map(|x| {
                (
                    iterator_test_key_of(x),
                    HummockValue::put(format!("overlapped_new_{}", x).as_bytes().to_vec()),
                )
            }),
        )
        .await;

        for skip_filter in [false, true] {
            let sstable = Sstable::new(42.into(), meta.clone(), skip_filter);
            let legacy_bytes = bincode::serialize(&sstable).unwrap();
            let value = SstableMetaCacheValue::from(sstable);
            let mut bytes = Vec::new();
            value.encode(&mut bytes).unwrap();

            assert_eq!(bytes, legacy_bytes);
            assert_eq!(value.estimated_size(), bytes.len());

            let decoded = SstableMetaCacheValue::decode(&mut legacy_bytes.as_slice()).unwrap();
            assert_eq!(decoded.id, value.id);
            assert_eq!(decoded.meta, value.meta);
            assert!(value.has_filter());
            if skip_filter {
                assert!(!decoded.has_filter());
            } else {
                assert_eq!(
                    decoded.filter_reader.encode_to_bytes(),
                    value.filter_reader.encode_to_bytes()
                );
            }
        }
    }

    #[tokio::test]
    async fn test_sstable_from_meta_bytes() {
        let (_, meta) = gen_test_sstable_data(
            default_builder_opt_for_test(),
            (0..100).map(|x| (iterator_test_key_of(x), HummockValue::put(vec![42]))),
        )
        .await;
        let bytes = meta.encode_to_bytes();
        for skip in [false, true] {
            let expected = Sstable::new(42.into(), meta.clone(), skip);
            let restored = {
                let temporary = bytes.clone();
                Sstable::from_meta_bytes(42.into(), &temporary, skip).unwrap()
            };
            assert_eq!(restored.id, expected.id);
            assert_eq!(restored.meta, expected.meta);
            assert_eq!(
                restored.filter_reader.encode_to_bytes(),
                expected.filter_reader.encode_to_bytes()
            );
            assert_eq!(
                bincode::serialize(&restored).unwrap(),
                bincode::serialize(&expected).unwrap()
            );
        }
        let mut corrupt = bytes;
        corrupt[0] ^= 1;
        assert!(SstableMeta::decode(&corrupt).is_err());
        assert!(Sstable::from_meta_bytes(42.into(), &corrupt, false).is_err());
    }
}
