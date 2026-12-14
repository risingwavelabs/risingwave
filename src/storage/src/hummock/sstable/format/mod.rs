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

//! SST formats share block encoding and trailer framing. The footer of each object
//! selects its decoder independently of the configured output format.
//!
//! A registered decoder returns an in-memory index. The store resolves its windows,
//! retains cache pins and owns object I/O. The writer owns only per-file metadata
//! construction. Register a reader on all processes before enabling new writes.

pub(super) mod block_meta;
pub(crate) mod cache;
pub(super) mod read;
pub(super) mod v2;
pub(super) mod write;

#[cfg(test)]
pub(crate) mod test_format;

use std::ops::Range;

use bytes::{Buf, BufMut};
pub use read::{IndexEntry, MetadataIndex, MetadataWindow};
use risingwave_hummock_sdk::HummockSstableObjectId;
pub use write::{
    CreateMetadataBuilder, EncodedMetadata, MetadataBuilder, MetadataInput, SstableWriteTail,
    filter_properties,
};

pub use self::read::MetadataRoot;
use super::utils::xxhash64_checksum;
use crate::hummock::{HummockError, HummockResult};

pub const MAGIC: u32 = 0x5785ab73;
pub const META_TRAILER_LEN: usize = size_of::<u64>() + 2 * size_of::<u32>();

pub fn append_meta_trailer(mut buf: impl BufMut + AsRef<[u8]>, start: usize, version: u32) {
    let checksum = xxhash64_checksum(&buf.as_ref()[start..]);
    buf.put_u64_le(checksum);
    buf.put_u32_le(version);
    buf.put_u32_le(MAGIC);
}

/// Metadata entries end with the common checksum, version and magic.
pub fn decode_meta_footer_version(buf: &[u8]) -> HummockResult<u32> {
    if buf.len() < META_TRAILER_LEN {
        return Err(HummockError::decode_error(
            "SST metadata trailer is too short",
        ));
    }
    let mut version_and_magic = &buf[buf.len() - 2 * size_of::<u32>()..];
    let version = version_and_magic.get_u32_le();
    let magic = version_and_magic.get_u32_le();
    if magic != MAGIC {
        return Err(HummockError::magic_mismatch(MAGIC, magic));
    }
    Ok(version)
}

/// The on-disk version. Extensions own their IDs and wire layouts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FormatId(pub u32);

impl FormatId {
    pub const V2: Self = Self(v2::VERSION);
}

/// Only formats whose root is located without the catalog supply a probe.
pub struct FooterLayout {
    pub size: usize,
    pub embedded_offset: fn(&[u8], usize) -> HummockResult<u64>,
}

/// Decode a root tail at its absolute object offset.
pub type OpenMetadataIndex = fn(&[u8], u64) -> HummockResult<Box<dyn MetadataIndex>>;

/// Extensions decode metadata only. The store owns I/O, caching and admission.
pub struct FormatDescriptor {
    pub id: FormatId,
    pub footer: Option<FooterLayout>,
    pub open: OpenMetadataIndex,
    pub writer: Option<CreateMetadataBuilder>,
}

/// A validated output selection. The native writer retains static filter dispatch.
#[derive(Clone, Copy, Default)]
pub struct WriteFormat(Option<(FormatId, CreateMetadataBuilder)>);

impl WriteFormat {
    pub fn id(self) -> FormatId {
        self.0.map_or(FormatId::V2, |(id, _)| id)
    }
}

#[derive(Clone, Copy, Default)]
pub struct FormatRegistry {
    extensions: &'static [FormatDescriptor],
    target: WriteFormat,
}

static STARTUP_FORMATS: std::sync::OnceLock<FormatRegistry> = std::sync::OnceLock::new();

impl FormatRegistry {
    pub fn new(extensions: &'static [FormatDescriptor], target: FormatId) -> HummockResult<Self> {
        for (i, format) in extensions.iter().enumerate() {
            if matches!(format.id.0, v2::OLD_VERSION | v2::VERSION)
                || extensions[..i].iter().any(|d| d.id == format.id)
                || format
                    .footer
                    .as_ref()
                    .is_some_and(|f| f.size < META_TRAILER_LEN)
            {
                return Err(HummockError::decode_error(format!(
                    "invalid or duplicate SST format {}",
                    format.id.0
                )));
            }
        }
        let mut registry = Self {
            extensions,
            target: WriteFormat::default(),
        };
        if target != FormatId::V2 {
            let create = registry.extension(target)?.writer.ok_or_else(|| {
                HummockError::encode_error(format!("read-only SST format {}", target.0))
            })?;
            registry.target = WriteFormat(Some((target, create)));
        }
        Ok(registry)
    }

    /// Install before creating any default store, including the compactor and diagnostics.
    pub fn install(self) -> HummockResult<()> {
        STARTUP_FORMATS
            .set(self)
            .map_err(|_| HummockError::other("SST formats already initialized"))
    }

    pub(crate) fn startup() -> Self {
        *STARTUP_FORMATS.get_or_init(Self::default)
    }

    pub fn target(self) -> WriteFormat {
        self.target
    }

    fn extension(self, id: FormatId) -> HummockResult<&'static FormatDescriptor> {
        self.extensions
            .iter()
            .find(|d| d.id == id)
            .ok_or_else(|| HummockError::invalid_format_version(id.0))
    }

    pub(crate) fn decode_root(
        self,
        object_id: HummockSstableObjectId,
        bytes: &[u8],
        meta_offset: u64,
        skip_bloom_filter_in_serde: bool,
    ) -> HummockResult<MetadataRoot> {
        let version = decode_meta_footer_version(bytes)?;
        match version {
            v2::OLD_VERSION | v2::VERSION => {
                let sst = super::Sstable::from_meta_bytes_version(
                    object_id,
                    bytes,
                    skip_bloom_filter_in_serde,
                    version,
                )?;
                Ok(MetadataRoot::Full(Box::new(sst)))
            }
            _ => {
                let descriptor = self.extension(FormatId(version))?;
                let index = (descriptor.open)(bytes, meta_offset)?;
                MetadataRoot::indexed(descriptor.id, index)
            }
        }
    }

    pub(crate) fn metadata_probe_range(self, file_size: usize) -> HummockResult<Range<usize>> {
        if file_size < META_TRAILER_LEN {
            return Err(HummockError::decode_error(
                "SST object has no metadata trailer",
            ));
        }
        let probe_len = self
            .extensions
            .iter()
            .filter_map(|d| d.footer.as_ref())
            .map(|f| f.size)
            .fold(v2::FOOTER_LEN, usize::max);
        Ok(file_size.saturating_sub(probe_len)..file_size)
    }

    pub(crate) fn embedded_meta_offset(
        self,
        footer: &[u8],
        start: usize,
    ) -> HummockResult<Option<u64>> {
        let version = decode_meta_footer_version(footer)?;
        let layout = match version {
            v2::OLD_VERSION | v2::VERSION => &v2::FOOTER,
            _ => {
                let Some(layout) = &self.extension(FormatId(version))?.footer else {
                    return Ok(None);
                };
                layout
            }
        };
        let offset = footer
            .len()
            .checked_sub(layout.size)
            .ok_or_else(|| HummockError::decode_error("SST object's format footer is too short"))?;
        (layout.embedded_offset)(&footer[offset..], start + offset).map(Some)
    }
}
