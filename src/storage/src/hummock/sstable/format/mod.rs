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

//! The boundary between SST data-block I/O and native SST metadata.

pub(super) mod v2;

use std::collections::BTreeSet;

use bytes::Bytes;
use risingwave_common::catalog::TableId;
use risingwave_hummock_sdk::HummockSstableObjectId;
pub(super) use v2::decode_metadata;
pub use v2::{MonotonicDeleteEvent, SstableMeta};

use super::{BlockMeta, Sstable};

pub(super) struct SstableMetadataInput<'a> {
    pub block_metas: Vec<BlockMeta>,
    pub filter: Option<Vec<u8>>,
    pub total_key_count: u64,
    pub smallest_key: Vec<u8>,
    pub largest_key: Vec<u8>,
    pub meta_offset: u64,
    pub last_table_id: Option<TableId>,
    pub table_ids: &'a BTreeSet<TableId>,
}

/// Finalized metadata for an SST upload. The format owns how it is encoded and
/// what is published to the metadata cache after a successful upload.
pub struct SstableWriteTail(SstableMeta);

impl SstableWriteTail {
    pub(super) fn build(input: SstableMetadataInput<'_>) -> Self {
        Self(v2::finish(input))
    }

    /// Wrap V2 metadata already built by a test fixture.
    #[cfg(any(test, feature = "test"))]
    pub(crate) fn from_v2(meta: SstableMeta) -> Self {
        Self(meta)
    }

    pub(super) fn file_size(&self) -> u64 {
        self.0.estimated_size as u64
    }

    pub(super) fn encoded_size(&self) -> usize {
        self.0.encoded_size()
    }

    pub(super) fn filter_size(&self) -> usize {
        self.0.bloom_filter.len()
    }

    pub(super) fn append_to(&self, data: &mut Vec<u8>) {
        self.0.encode_to(data);
    }

    pub(super) fn encode(&self) -> Bytes {
        Bytes::from(self.0.encode_to_bytes())
    }

    pub(super) fn has_blocks(&self) -> bool {
        !self.0.block_metas.is_empty()
    }

    pub(in crate::hummock) fn into_sstable(
        self,
        id: HummockSstableObjectId,
        skip_bloom_filter_in_serde: bool,
    ) -> Sstable {
        Sstable::new(id, self.0, skip_bloom_filter_in_serde)
    }

    pub(super) fn into_v2(self) -> SstableMeta {
        self.0
    }
}
