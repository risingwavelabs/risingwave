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

//! Per-SST format state for building and sealing metadata.

use std::sync::Arc;

use bytes::Bytes;
use risingwave_hummock_sdk::HummockSstableObjectId;
use risingwave_pb::hummock::{PbSstableFilterLayout, PbSstableFilterType};

use super::block_meta::BlockMeta;
use super::v2::{SstableMeta, V2FormatBuilder};
use super::{FormatId, WriteFormat};
use crate::hummock::{
    BlockedXor8FilterBuilder, BlockedXor16FilterBuilder, FilterBuilder, HummockError,
    HummockResult, MemoryLimiter, SstableBuilderOptions, SstableStore,
};

/// The physical data block codec and the layout of its reusable filter bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RawBlockFormat {
    HummockBlockedXor8,
    HummockBlockedXor16,
}

impl WriteFormat {
    pub(crate) fn raw_block_format(self, filter: PbSstableFilterType) -> Option<RawBlockFormat> {
        if self.0.is_some() {
            return None;
        }
        match filter {
            PbSstableFilterType::SstableFilterXor8 => BlockedXor8FilterBuilder::RAW_BLOCK_FORMAT,
            PbSstableFilterType::SstableFilterXor16 => BlockedXor16FilterBuilder::RAW_BLOCK_FORMAT,
            _ => None,
        }
    }
}

/// Builds the metadata for one physical SST. Block encoding and the byte sink are shared.
/// The format owns filter grouping, including which completed blocks close a filter.
pub trait MetadataBuilder: Send {
    fn add_filter_key(&mut self, key: &[u8], table_id: u32);
    fn block_finished(&mut self, block: &BlockMeta, limiter: Option<Arc<MemoryLimiter>>);
    fn approximate_metadata_len(&self) -> usize;

    fn finish_metadata(
        &mut self,
        input: MetadataInput,
        limiter: Option<Arc<MemoryLimiter>>,
    ) -> HummockResult<EncodedMetadata>;
}

/// Selects the output format at the store's composition root.
pub type CreateMetadataBuilder = fn(
    &SstableBuilderOptions,
    PbSstableFilterType,
    PbSstableFilterLayout,
) -> Box<dyn MetadataBuilder>;

pub(in crate::hummock::sstable) enum MetadataWriter<F> {
    Native(V2FormatBuilder<F>),
    Registered(FormatId, Box<dyn MetadataBuilder>),
}

impl<F: FilterBuilder> MetadataWriter<F> {
    pub(in crate::hummock::sstable) fn new(
        options: &SstableBuilderOptions,
        target: WriteFormat,
    ) -> Self {
        match target.0 {
            None => Self::Native(V2FormatBuilder(F::create(options.filter_builder_options()))),
            Some((id, create)) => {
                let (kind, layout) = filter_properties::<F>(
                    F::FILTER_TYPE != PbSstableFilterType::SstableFilterNone,
                );
                Self::Registered(id, create(options, kind, layout))
            }
        }
    }

    pub(in crate::hummock::sstable) fn raw_filter(&mut self) -> Option<&mut F> {
        match self {
            Self::Native(builder) if F::RAW_BLOCK_FORMAT.is_some() => Some(&mut builder.0),
            _ => None,
        }
    }

    pub(in crate::hummock::sstable) fn add_filter_key(&mut self, key: &[u8], table_id: u32) {
        match self {
            Self::Native(builder) => builder.add_filter_key(key, table_id),
            Self::Registered(_, builder) => builder.add_filter_key(key, table_id),
        }
    }

    pub(in crate::hummock::sstable) fn block_finished(
        &mut self,
        block: &BlockMeta,
        limiter: Option<Arc<MemoryLimiter>>,
    ) {
        match self {
            Self::Native(builder) => builder.block_finished(block, limiter),
            Self::Registered(_, builder) => builder.block_finished(block, limiter),
        }
    }

    pub(in crate::hummock::sstable) fn approximate_metadata_len(&self) -> usize {
        match self {
            Self::Native(builder) => builder.approximate_metadata_len(),
            Self::Registered(_, builder) => builder.approximate_metadata_len(),
        }
    }

    pub(in crate::hummock::sstable) fn finish_metadata(
        self,
        input: MetadataInput,
        limiter: Option<Arc<MemoryLimiter>>,
    ) -> HummockResult<EncodedMetadata> {
        match self {
            Self::Native(mut builder) => builder.finish_metadata(input, limiter),
            Self::Registered(id, mut builder) => {
                let result = builder.finish_metadata(input, limiter)?;
                if super::decode_meta_footer_version(&result.tail.encode()[result.root_offset..])?
                    != id.0
                {
                    return Err(HummockError::encode_error(
                        "SST writer returned inconsistent metadata",
                    ));
                }
                Ok(result)
            }
        }
    }
}

pub struct MetadataInput {
    pub block_metas: Vec<BlockMeta>,
    pub key_count: u64,
    pub smallest_key: Vec<u8>,
    pub largest_key: Vec<u8>,
    pub data_len: u64,
}

pub struct EncodedMetadata {
    pub(in crate::hummock::sstable) tail: SstableWriteTail,
    /// Start of the root relative to the metadata tail.
    pub(in crate::hummock::sstable) root_offset: usize,
    /// Entire metadata tail size, including any index and partition bodies.
    pub(in crate::hummock::sstable) metadata_size: usize,
    /// Peak metadata read memory when the open offset is not the full tail offset.
    pub(in crate::hummock::sstable) metadata_read_memory_bytes: Option<u64>,
    pub(in crate::hummock::sstable) filter_size: usize,
    pub(in crate::hummock::sstable) filter_type: PbSstableFilterType,
    pub(in crate::hummock::sstable) filter_layout: PbSstableFilterLayout,
}

impl EncodedMetadata {
    /// Append the root to the partition bodies in the same allocation. Only the
    /// builder knows the absolute object offset at which this tail will be written.
    pub fn indexed(
        mut bytes: Vec<u8>,
        append_root: impl FnOnce(&mut Vec<u8>),
        estimate_read_memory: impl FnOnce(u64) -> u64,
        filter_size: usize,
        filter_type: PbSstableFilterType,
        filter_layout: PbSstableFilterLayout,
    ) -> HummockResult<Self> {
        let root_offset = bytes.len();
        append_root(&mut bytes);
        let metadata_size = bytes.len();
        let root_len = metadata_size.saturating_sub(root_offset);
        if root_len < super::META_TRAILER_LEN || filter_size > metadata_size {
            return Err(HummockError::encode_error("invalid SST metadata bounds"));
        }
        let read_memory_bytes = estimate_read_memory(root_len as u64);
        if read_memory_bytes < root_len as u64 {
            return Err(HummockError::encode_error(
                "SST read estimate is smaller than its root",
            ));
        }
        Ok(Self {
            tail: SstableWriteTail(WriteTail::Encoded(bytes.into())),
            root_offset,
            metadata_size,
            metadata_read_memory_bytes: Some(read_memory_bytes),
            filter_size,
            filter_type,
            filter_layout,
        })
    }
}

/// Metadata handed to a byte sink. Full metadata can be encoded in place, retained
/// after upload, and inserted into the legacy cache without decoding it again.
pub struct SstableWriteTail(WriteTail);

enum WriteTail {
    Cacheable(SstableMeta),
    Encoded(Bytes),
}

impl SstableWriteTail {
    pub(crate) fn from_full_meta(meta: SstableMeta) -> Self {
        Self(WriteTail::Cacheable(meta))
    }

    pub(in crate::hummock::sstable) fn publish_cache(
        self,
        store: &SstableStore,
        object_id: HummockSstableObjectId,
    ) {
        if let WriteTail::Cacheable(meta) = self.0 {
            store.insert_full_meta_cache(object_id, meta);
        }
    }

    pub(in crate::hummock::sstable) fn append_to(&self, buf: &mut Vec<u8>) {
        match &self.0 {
            WriteTail::Cacheable(meta) => meta.encode_to(buf),
            WriteTail::Encoded(bytes) => buf.extend_from_slice(bytes),
        }
    }

    /// Encode the metadata for a writer that uploads the tail separately.
    pub fn encode(&self) -> Bytes {
        match &self.0 {
            WriteTail::Cacheable(meta) => meta.encode_to_bytes().into(),
            WriteTail::Encoded(bytes) => bytes.clone(),
        }
    }

    pub(in crate::hummock::sstable) fn validate_streaming(&self) {
        if let WriteTail::Cacheable(meta) = &self.0 {
            assert!(!meta.block_metas.is_empty());
        }
    }

    /// For tests and codec benchmarks that inspect legacy metadata.
    pub fn into_full_meta(self) -> Option<SstableMeta> {
        match self.0 {
            WriteTail::Cacheable(meta) => Some(meta),
            WriteTail::Encoded(_) => None,
        }
    }
}

pub fn filter_properties<F: FilterBuilder>(
    present: bool,
) -> (PbSstableFilterType, PbSstableFilterLayout) {
    if !present {
        (
            PbSstableFilterType::SstableFilterNone,
            PbSstableFilterLayout::Unspecified,
        )
    } else if F::RAW_BLOCK_FORMAT.is_some() {
        (F::FILTER_TYPE, PbSstableFilterLayout::Blocked)
    } else {
        (F::FILTER_TYPE, PbSstableFilterLayout::Plain)
    }
}
