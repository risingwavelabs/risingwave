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
use crate::hummock::{
    FilterBuilder, HummockError, HummockResult, MemoryLimiter, SstableBuilderOptions, SstableStore,
};

/// The physical data block codec and the layout of its reusable filter bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RawBlockFormat {
    HummockBlockedXor8,
    HummockBlockedXor16,
}

/// Builds the metadata for one physical SST. Block encoding and the byte sink are shared.
/// The format owns filter grouping, including which completed blocks close a filter.
pub trait SstableFormatBuilder: Send {
    fn raw_block_format(&self) -> Option<RawBlockFormat> {
        None
    }

    fn add_filter_key(&mut self, key: &[u8], table_id: u32);
    fn block_finished(&mut self, block: &BlockMeta, limiter: Option<Arc<MemoryLimiter>>);
    fn approximate_metadata_len(&self) -> usize;

    fn supports_raw_block_filter(&self) -> bool {
        false
    }

    fn add_raw_block_filter(&mut self, _filter: Vec<u8>) -> HummockResult<()> {
        Err(HummockError::encode_error(
            "SST format does not support raw block filters",
        ))
    }

    fn finish_metadata(
        &mut self,
        input: SstableMetadataInput,
        limiter: Option<Arc<MemoryLimiter>>,
    ) -> HummockResult<SstableWrittenMetadata>;
}

/// Selects the output format at the store's composition root.
/// Given the same options and filter selection, builders must agree on their raw encoding.
pub type SstableWriterFormat = fn(
    &SstableBuilderOptions,
    PbSstableFilterType,
    PbSstableFilterLayout,
) -> Box<dyn SstableFormatBuilder>;

pub enum DefaultSstableFormat<F> {
    Native(V2FormatBuilder<F>),
    Registered(Box<dyn SstableFormatBuilder>),
}

impl<F: FilterBuilder> DefaultSstableFormat<F> {
    pub(in crate::hummock::sstable) fn for_writer(
        filter: F,
        options: &SstableBuilderOptions,
        selection: Option<SstableWriterFormat>,
    ) -> Self {
        if let Some(selection) = selection {
            let kind = filter.filter_type();
            let layout = if kind == PbSstableFilterType::SstableFilterNone {
                PbSstableFilterLayout::Unspecified
            } else if filter.support_blocked_raw_data() {
                PbSstableFilterLayout::Blocked
            } else {
                PbSstableFilterLayout::Plain
            };
            drop(filter);
            Self::Registered(selection(options, kind, layout))
        } else {
            Self::Native(V2FormatBuilder(filter))
        }
    }

    fn as_builder(&self) -> &dyn SstableFormatBuilder {
        match self {
            Self::Native(builder) => builder,
            Self::Registered(builder) => builder.as_ref(),
        }
    }

    fn as_builder_mut(&mut self) -> &mut dyn SstableFormatBuilder {
        match self {
            Self::Native(builder) => builder,
            Self::Registered(builder) => builder.as_mut(),
        }
    }
}

impl<F: FilterBuilder> SstableFormatBuilder for DefaultSstableFormat<F> {
    fn raw_block_format(&self) -> Option<RawBlockFormat> {
        self.as_builder().raw_block_format()
    }

    fn add_filter_key(&mut self, key: &[u8], table_id: u32) {
        // Preserve static dispatch on the native per-key path.
        match self {
            Self::Native(builder) => builder.add_filter_key(key, table_id),
            Self::Registered(builder) => builder.add_filter_key(key, table_id),
        }
    }

    fn block_finished(&mut self, block: &BlockMeta, limiter: Option<Arc<MemoryLimiter>>) {
        self.as_builder_mut().block_finished(block, limiter);
    }

    fn approximate_metadata_len(&self) -> usize {
        match self {
            Self::Native(builder) => builder.approximate_metadata_len(),
            Self::Registered(builder) => builder.approximate_metadata_len(),
        }
    }

    fn supports_raw_block_filter(&self) -> bool {
        self.as_builder().supports_raw_block_filter()
    }

    fn add_raw_block_filter(&mut self, filter: Vec<u8>) -> HummockResult<()> {
        self.as_builder_mut().add_raw_block_filter(filter)
    }

    fn finish_metadata(
        &mut self,
        input: SstableMetadataInput,
        limiter: Option<Arc<MemoryLimiter>>,
    ) -> HummockResult<SstableWrittenMetadata> {
        self.as_builder_mut().finish_metadata(input, limiter)
    }
}

pub struct SstableMetadataInput {
    pub block_metas: Vec<BlockMeta>,
    pub key_count: u64,
    pub smallest_key: Vec<u8>,
    pub largest_key: Vec<u8>,
    pub data_len: u64,
}

pub struct SstableWrittenMetadata {
    pub tail: SstableWriteTail,
    /// Absolute entry offset used to open the metadata, which may differ from `data_len`.
    pub meta_offset: u64,
    pub file_size: u64,
    /// Entire metadata tail size, including any index and partition bodies.
    pub metadata_size: usize,
    /// Peak metadata read memory when the open offset is not the full tail offset.
    pub metadata_read_memory_bytes: Option<u64>,
    pub filter_size: usize,
    pub filter_type: PbSstableFilterType,
    pub filter_layout: PbSstableFilterLayout,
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

    pub fn from_encoded(bytes: Bytes) -> Self {
        Self(WriteTail::Encoded(bytes))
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

pub(super) fn filter_properties(
    builder: &impl FilterBuilder,
    present: bool,
) -> (PbSstableFilterType, PbSstableFilterLayout) {
    if !present {
        (
            PbSstableFilterType::SstableFilterNone,
            PbSstableFilterLayout::Unspecified,
        )
    } else if builder.support_blocked_raw_data() {
        (builder.filter_type(), PbSstableFilterLayout::Blocked)
    } else {
        (builder.filter_type(), PbSstableFilterLayout::Plain)
    }
}
