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

use std::hash::{Hash, Hasher};
use std::ops::Deref;

use foyer::{HybridCache, HybridCacheEntry, HybridCacheProperties, Location};
use risingwave_hummock_sdk::HummockSstableObjectId;

use super::read::{MetadataRoot, MetadataWindow};
use crate::hummock::Sstable;

/// A full/index entry is keyed by physical object ID. Independently loaded metadata partitions have their own keys.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HummockMetaCacheKey {
    MetaIndex(HummockSstableObjectId),
    MetaPartition(HummockSstableObjectId, usize),
}

impl Hash for HummockMetaCacheKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            // Preserve the hash used to find existing V1/V2 records in the disk cache.
            Self::MetaIndex(id) => id.hash(state),
            Self::MetaPartition(id, ordinal) => {
                id.hash(state);
                ordinal.hash(state);
            }
        }
    }
}

impl foyer::Code for HummockMetaCacheKey {
    fn encode(&self, writer: &mut impl std::io::Write) -> foyer::Result<()> {
        match self {
            Self::MetaIndex(id) => {
                bincode::serialize_into(writer, id).map_err(foyer::Error::bincode_error)
            }
            Self::MetaPartition(..) => Err(foyer::Error::new(
                foyer::ErrorKind::Unsupported,
                "metadata partition must remain in memory",
            )),
        }
    }

    fn decode(reader: &mut impl std::io::Read) -> foyer::Result<Self> {
        bincode::deserialize_from(reader)
            .map(Self::MetaIndex)
            .map_err(foyer::Error::bincode_error)
    }

    fn estimated_size(&self) -> usize {
        size_of::<HummockSstableObjectId>()
    }
}

/// Cache entries share a memory budget. The disk tier continues to store legacy
/// full metadata using its existing bincode representation.
#[derive(Debug)]
pub struct SstableMetaCacheValue(CachedSstableMeta);

#[derive(Debug)]
enum CachedSstableMeta {
    Root(MetadataRoot),
    Partition(Box<MetadataWindow>),
}

impl From<Sstable> for SstableMetaCacheValue {
    fn from(sstable: Sstable) -> Self {
        MetadataRoot::Full(Box::new(sstable)).into()
    }
}

impl From<MetadataRoot> for SstableMetaCacheValue {
    fn from(root: MetadataRoot) -> Self {
        Self(CachedSstableMeta::Root(root))
    }
}

impl SstableMetaCacheValue {
    pub(crate) fn partition(partition: MetadataWindow) -> Self {
        Self(CachedSstableMeta::Partition(Box::new(partition)))
    }

    pub(crate) fn decoded_partition(&self) -> &MetadataWindow {
        match &self.0 {
            CachedSstableMeta::Partition(partition) => partition,
            _ => unreachable!("cached metadata partition"),
        }
    }

    pub(crate) fn external_partition_count(&self) -> usize {
        match &self.0 {
            CachedSstableMeta::Root(MetadataRoot::Indexed { index, .. }) => index.entry_count(),
            _ => 0,
        }
    }

    pub(crate) fn root_cache_properties(&self) -> HybridCacheProperties {
        let properties = HybridCacheProperties::default();
        if self.full().is_some() {
            properties
        } else {
            properties.with_location(Location::InMem)
        }
    }

    pub(crate) fn full(&self) -> Option<&Sstable> {
        match &self.0 {
            CachedSstableMeta::Root(MetadataRoot::Full(sst)) => Some(sst),
            _ => None,
        }
    }

    pub(crate) fn estimated_meta_cache_memory_weight(&self) -> usize {
        size_of::<Self>()
            + match &self.0 {
                CachedSstableMeta::Root(MetadataRoot::Full(sst)) => {
                    sst.estimated_meta_cache_memory_weight()
                }
                CachedSstableMeta::Root(MetadataRoot::Indexed { index, .. }) => index.heap_size(),
                CachedSstableMeta::Partition(partition) => {
                    size_of::<MetadataWindow>() + partition.estimated_heap_size()
                }
            }
    }
}

impl foyer::Code for SstableMetaCacheValue {
    fn encode(&self, writer: &mut impl std::io::Write) -> foyer::Result<()> {
        let sst = self.full().ok_or_else(|| {
            foyer::Error::new(
                foyer::ErrorKind::Unsupported,
                "non-legacy metadata must remain in memory",
            )
        })?;
        bincode::serialize_into(writer, sst).map_err(foyer::Error::bincode_error)
    }

    fn decode(reader: &mut impl std::io::Read) -> foyer::Result<Self> {
        bincode::deserialize_from(reader)
            .map(|sstable| Self(CachedSstableMeta::Root(MetadataRoot::Full(sstable))))
            .map_err(foyer::Error::bincode_error)
    }

    fn estimated_size(&self) -> usize {
        self.full().map_or(0, Sstable::serde_encoded_size)
    }
}

pub type SstableMetaCache = HybridCache<HummockMetaCacheKey, SstableMetaCacheValue>;
pub(crate) type MetaCacheEntry = HybridCacheEntry<HummockMetaCacheKey, SstableMetaCacheValue>;

/// Pins decoded V1/V2 metadata for callers that require a full tail.
#[derive(Clone, Debug)]
pub struct TableHolder(MetaCacheEntry);

impl Deref for TableHolder {
    type Target = Sstable;

    fn deref(&self) -> &Self::Target {
        self.0.value().full().expect("full metadata holder")
    }
}

impl AsRef<Sstable> for TableHolder {
    fn as_ref(&self) -> &Sstable {
        self
    }
}

/// Pins the metadata entry selected at open. Readers access its directory
/// interface while the physical representation remains inside the cache.
#[derive(Clone, Debug)]
pub struct SstableReadMeta(MetaCacheEntry);

impl SstableReadMeta {
    pub(crate) fn from_index_entry(entry: MetaCacheEntry) -> Self {
        Self(entry)
    }

    pub fn object_id(&self) -> HummockSstableObjectId {
        let HummockMetaCacheKey::MetaIndex(id) = *self.0.key() else {
            unreachable!("metadata index key");
        };
        id
    }

    pub fn root(&self) -> &MetadataRoot {
        match &self.0.value().0 {
            CachedSstableMeta::Root(root) => root,
            CachedSstableMeta::Partition(_) => unreachable!("metadata index entry"),
        }
    }

    pub(crate) fn resident(&self) -> Option<TableHolder> {
        self.0.value().full()?;
        Some(TableHolder(self.0.clone()))
    }

    pub(crate) fn into_resident(self) -> Result<TableHolder, Self> {
        if self.0.value().full().is_some() {
            Ok(TableHolder(self.0))
        } else {
            Err(self)
        }
    }
}

impl From<TableHolder> for SstableReadMeta {
    fn from(table: TableHolder) -> Self {
        Self(table.0)
    }
}
