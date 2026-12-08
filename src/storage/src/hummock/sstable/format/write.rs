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

use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::Bytes;
use risingwave_common::catalog::TableId;
use risingwave_hummock_sdk::HummockSstableObjectId;
use risingwave_pb::hummock::{PbSstableFilterLayout, PbSstableFilterType};

use super::{BlockMeta, SstableMeta};
use crate::hummock::{HummockResult, MemoryLimiter, Sstable};

/// Builds the metadata of one SST. The common builder owns data block encoding.
pub trait SstableFormatBuilder: Send {
    /// The caller is responsible for checking physical compatibility before attempting raw copy.
    /// Formats that do not accept raw blocks leave this disabled.
    fn accepts_raw_blocks(&self) -> bool {
        false
    }

    fn add_filter_key(&mut self, key: &[u8], table_id: u32);
    fn finish_block(&mut self, block: &BlockMeta, limiter: Option<Arc<MemoryLimiter>>);
    fn estimated_metadata_size(&self) -> usize;

    /// Called only when `accepts_raw_blocks` returns true.
    fn add_raw_block_filter(&mut self, _filter: Vec<u8>) {
        unreachable!("the format does not accept raw blocks")
    }

    fn finish_metadata(
        self,
        input: SstableMetadataInput<'_>,
        limiter: Option<Arc<MemoryLimiter>>,
    ) -> HummockResult<SstableWrittenMetadata>;
}

pub struct SstableMetadataInput<'a> {
    pub block_metas: Vec<BlockMeta>,
    pub total_key_count: u64,
    pub smallest_key: Vec<u8>,
    pub largest_key: Vec<u8>,
    pub data_len: u64,
    pub last_table_id: Option<TableId>,
    pub table_ids: &'a BTreeSet<TableId>,
}

pub struct SstableWrittenMetadata {
    pub tail: SstableWriteTail,
    /// Absolute offset used by the format opener.
    pub meta_offset: u64,
    pub file_size: u64,
    pub metadata_size: usize,
    pub filter_size: usize,
    pub filter_type: PbSstableFilterType,
    pub filter_layout: PbSstableFilterLayout,
}

/// Finished metadata consumed by both object uploaders.
pub struct SstableWriteTail(Tail);

enum Tail {
    V2(SstableMeta),
    Encoded(Bytes),
}

impl SstableWriteTail {
    pub(in crate::hummock) fn from_v2(meta: SstableMeta) -> Self {
        Self(Tail::V2(meta))
    }

    /// Use when the format provides its own encoded tail and opens its own metadata.
    /// The uploader does not populate the native metadata cache for this form.
    pub fn from_encoded(tail: Bytes) -> Self {
        Self(Tail::Encoded(tail))
    }

    pub(in crate::hummock::sstable) fn append_to(&self, data: &mut Vec<u8>) {
        match &self.0 {
            Tail::V2(meta) => meta.encode_to(data),
            Tail::Encoded(tail) => data.extend_from_slice(tail),
        }
    }

    /// Encode the metadata bytes for a writer that uploads the tail separately.
    pub fn encode(&self) -> Bytes {
        match &self.0 {
            Tail::V2(meta) => Bytes::from(meta.encode_to_bytes()),
            Tail::Encoded(tail) => tail.clone(),
        }
    }

    pub(in crate::hummock::sstable) fn validate_streaming(&self) {
        if let Tail::V2(meta) = &self.0 {
            assert!(!meta.block_metas.is_empty());
        }
    }

    pub(in crate::hummock) fn into_sstable(
        self,
        id: HummockSstableObjectId,
        skip_bloom_filter_in_serde: bool,
    ) -> Option<Sstable> {
        match self.0 {
            Tail::V2(meta) => Some(Sstable::new(id, meta, skip_bloom_filter_in_serde)),
            Tail::Encoded(_) => None,
        }
    }

    pub(in crate::hummock::sstable) fn into_v2(self) -> Option<SstableMeta> {
        match self.0 {
            Tail::V2(meta) => Some(meta),
            Tail::Encoded(_) => None,
        }
    }
}
