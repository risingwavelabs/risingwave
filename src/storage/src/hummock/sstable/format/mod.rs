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

pub(super) mod block_meta;
pub(crate) mod cache;
pub(super) mod read;
pub(super) mod v2;
pub(super) mod write;

#[cfg(test)]
pub(crate) mod test_format;

use std::ops::Range;

use bytes::{Buf, BufMut};
pub use read::{DecodedPartition, PartitionSource, ResidentPartition, SstablePartitionFilter};
use risingwave_hummock_sdk::HummockSstableObjectId;
pub use write::{
    DefaultSstableFormat, SstableFormatBuilder, SstableMetadataInput, SstableWriteTail,
    SstableWriterFormat, SstableWrittenMetadata,
};

use self::cache::SstableMetaCacheValue;
use super::utils::xxhash64_checksum;
use crate::hummock::{HummockError, HummockResult};

const MAGIC: u32 = 0x5785ab73;
const META_TRAILER_LEN: usize = size_of::<u64>() + 2 * size_of::<u32>();

pub fn append_meta_trailer(mut buf: impl BufMut + AsRef<[u8]>, start: usize, version: u32) {
    let checksum = xxhash64_checksum(&buf.as_ref()[start..]);
    buf.put_u64_le(checksum);
    buf.put_u32_le(version);
    buf.put_u32_le(MAGIC);
}

/// Metadata entries end with the common checksum, version and magic.
pub(crate) fn decode_meta_footer_version(buf: &[u8]) -> HummockResult<u32> {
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

pub type DecodeRoot =
    fn(HummockSstableObjectId, &[u8], u64, bool, u32) -> HummockResult<SstableMetaCacheValue>;
pub type EmbeddedOffset = fn(&[u8], usize, u32) -> HummockResult<u64>;

/// Defines how to open an object carrying a registered metadata version.
#[derive(Clone, Copy)]
pub struct SstableFormatCodec {
    pub version: u32,
    pub decode: DecodeRoot,
    pub footer_bytes: usize,
    /// Omit when the opener must use the catalog's metadata offset.
    pub embedded_offset: Option<EmbeddedOffset>,
}

/// Installed once at store construction. The native readers are always available.
#[derive(Clone, Copy, Default)]
pub struct SstableFormats {
    pub readers: &'static [SstableFormatCodec],
    pub writer: Option<SstableWriterFormat>,
}

impl SstableFormats {
    fn codec(self, version: u32) -> HummockResult<SstableFormatCodec> {
        match version {
            v2::OLD_VERSION | v2::VERSION => Ok(SstableFormatCodec {
                version,
                decode: v2::decode_root,
                footer_bytes: 8 + META_TRAILER_LEN,
                embedded_offset: Some(v2::SstableMeta::meta_offset_from_footer_version),
            }),
            _ => self
                .readers
                .iter()
                .find(|codec| codec.version == version)
                .copied()
                .ok_or_else(|| HummockError::invalid_format_version(version)),
        }
    }

    pub(crate) fn decode_root(
        self,
        object_id: HummockSstableObjectId,
        bytes: &[u8],
        meta_offset: u64,
        skip_bloom_filter_in_serde: bool,
    ) -> HummockResult<SstableMetaCacheValue> {
        let version = decode_meta_footer_version(bytes)?;
        (self.codec(version)?.decode)(
            object_id,
            bytes,
            meta_offset,
            skip_bloom_filter_in_serde,
            version,
        )
    }

    pub(crate) fn metadata_probe_range(self, file_size: usize) -> HummockResult<Range<usize>> {
        if file_size < META_TRAILER_LEN {
            return Err(HummockError::decode_error(
                "SST object has no metadata trailer",
            ));
        }
        let extra_bytes = self
            .readers
            .iter()
            .map(|codec| codec.footer_bytes)
            .max()
            .unwrap_or(0);
        let probe_len = extra_bytes.max(size_of::<u64>() + META_TRAILER_LEN);
        Ok(file_size.saturating_sub(probe_len)..file_size)
    }

    pub(crate) fn embedded_meta_offset(
        self,
        footer: &[u8],
        start: usize,
    ) -> HummockResult<Option<u64>> {
        let version = decode_meta_footer_version(footer)?;
        let codec = self.codec(version)?;
        let Some(decode) = codec.embedded_offset else {
            return Ok(None);
        };
        let offset = footer
            .len()
            .checked_sub(codec.footer_bytes)
            .ok_or_else(|| HummockError::decode_error("SST object's format footer is too short"))?;
        decode(&footer[offset..], start + offset, version).map(Some)
    }
}
