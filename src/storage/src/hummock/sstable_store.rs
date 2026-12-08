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

use std::clone::Clone;
use std::collections::VecDeque;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use await_tree::{InstrumentAwait, SpanExt};
use bytes::Bytes;
use fail::fail_point;
use foyer::{
    Cache, CacheBuilder, CacheEntry, EventListener, Hint, HybridCache, HybridCacheBuilder,
    HybridCacheEntry, HybridCacheProperties,
};
use futures::{FutureExt, StreamExt, future};
use prost::Message;
use risingwave_hummock_sdk::sstable_info::SstableInfo;
use risingwave_hummock_sdk::vector_index::{HnswGraphFileInfo, VectorFileInfo};
use risingwave_hummock_sdk::{
    HummockHnswGraphFileId, HummockObjectId, HummockRawObjectId, HummockSstableObjectId,
    HummockVectorFileId, SST_OBJECT_SUFFIX,
};
use risingwave_hummock_trace::TracedCachePolicy;
use risingwave_object_store::object::{
    ObjectError, ObjectMetadataIter, ObjectResult, ObjectStoreRef, ObjectStreamingUploader,
};
use risingwave_pb::hummock::PbHnswGraph;
use serde::{Deserialize, Serialize};
use thiserror_ext::AsReport;
use tokio::time::Instant;

use super::{
    BatchUploadWriter, Block, BlockMeta, BlockResponse, BlockWindow, RecentFilter, Sstable,
    SstableReadFormat, SstableWriteTail, SstableWriterOptions,
};
use crate::hummock::block_stream::{BlockDataStream, MemoryUsageTracker, PrefetchBlockStream};
use crate::hummock::none::NoneRecentFilter;
use crate::hummock::vector::file::{VectorBlock, VectorBlockMeta, VectorFileMeta};
use crate::hummock::vector::monitor::VectorStoreCacheStats;
use crate::hummock::{BlockEntry, BlockHolder, HummockError, HummockResult, RecentFilterTrait};
use crate::monitor::{HummockStateStoreMetrics, StoreLocalStatistic};

macro_rules! impl_vector_index_meta_file {
    ($($type_name:ident),+) => {
        pub enum HummockVectorIndexMetaFile {
            $(
                $type_name(Pin<Box<$type_name>>),
            )+
        }

        $(
            impl From<$type_name> for HummockVectorIndexMetaFile {
                fn from(v: $type_name) -> Self {
                    Self::$type_name(Box::pin(v))
                }
            }

            unsafe impl Send for VectorMetaFileHolder<$type_name> {}

            impl VectorMetaFileHolder<$type_name> {
                fn try_from_entry(
                    entry: CacheEntry<HummockRawObjectId, HummockVectorIndexMetaFile>,
                    object_id: HummockRawObjectId
                ) -> HummockResult<Self> {
                    let HummockVectorIndexMetaFile::$type_name(file_meta) = &*entry else {
                        return Err(HummockError::decode_error(format!(
                            "expect {} for object {}",
                            stringify!($type_name),
                            object_id
                        )));
                    };
                    let ptr = file_meta.as_ref().get_ref() as *const _;
                    Ok(VectorMetaFileHolder {
                        _cache_entry: entry,
                        ptr,
                    })
                }
            }
        )+
    };
}

impl_vector_index_meta_file!(VectorFileMeta, PbHnswGraph);

pub struct VectorMetaFileHolder<T> {
    _cache_entry: CacheEntry<HummockRawObjectId, HummockVectorIndexMetaFile>,
    ptr: *const T,
}

impl<T> Deref for VectorMetaFileHolder<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        // SAFETY: VectorFileHolder is exposed only as immutable, and `VectorFileMeta` is pinned via box
        unsafe { &*self.ptr }
    }
}

/// Meta-cache value with the existing bincode format and allocation-free filter sizing.
///
/// A separate type lets this cache override `Code::estimated_size` without changing
/// `Sstable`'s serde implementation or conflicting with Foyer's serde blanket impl.
#[derive(Debug)]
pub struct SstableMetaCacheValue(Box<Sstable>);

impl From<Sstable> for SstableMetaCacheValue {
    fn from(sstable: Sstable) -> Self {
        Self(Box::new(sstable))
    }
}

impl Deref for SstableMetaCacheValue {
    type Target = Sstable;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<Sstable> for SstableMetaCacheValue {
    fn as_ref(&self) -> &Sstable {
        &self.0
    }
}

impl foyer::Code for SstableMetaCacheValue {
    fn encode(&self, writer: &mut impl std::io::Write) -> foyer::Result<()> {
        bincode::serialize_into(writer, &self.0).map_err(foyer::Error::bincode_error)
    }

    fn decode(reader: &mut impl std::io::Read) -> foyer::Result<Self> {
        bincode::deserialize_from(reader)
            .map(Self)
            .map_err(foyer::Error::bincode_error)
    }

    fn estimated_size(&self) -> usize {
        self.0.serde_encoded_size()
    }
}

pub type TableHolder = HybridCacheEntry<HummockSstableObjectId, SstableMetaCacheValue>;

impl SstableReadFormat for TableHolder {
    fn block_window(&self) -> BlockWindow<'_> {
        self.value().as_ref().block_window()
    }

    fn may_match_hash(
        &self,
        range: &risingwave_hummock_sdk::key::UserKeyRangeRef<'_>,
        hash: u64,
    ) -> bool {
        self.value().as_ref().may_match_hash(range, hash)
    }
}

pub type VectorBlockHolder = CacheEntry<(HummockVectorFileId, usize), Box<VectorBlock>>;

pub type VectorFileHolder = VectorMetaFileHolder<VectorFileMeta>;
pub type HnswGraphFileHolder = VectorMetaFileHolder<PbHnswGraph>;

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash, Serialize, Deserialize)]
pub struct SstableBlockIndex {
    pub sst_id: HummockSstableObjectId,
    pub block_idx: u64,
}

pub struct BlockCacheEventListener {
    metrics: Arc<HummockStateStoreMetrics>,
}

impl BlockCacheEventListener {
    pub fn new(metrics: Arc<HummockStateStoreMetrics>) -> Self {
        Self { metrics }
    }
}

impl EventListener for BlockCacheEventListener {
    type Key = SstableBlockIndex;
    type Value = Box<Block>;

    fn on_leave(&self, _reason: foyer::Event, _key: &Self::Key, value: &Self::Value)
    where
        Self::Key: foyer::Key,
        Self::Value: foyer::Value,
    {
        self.metrics
            .block_efficiency_histogram
            .observe(value.efficiency());
    }
}

// TODO: Define policy based on use cases (read / compaction / ...).
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum CachePolicy {
    /// Disable read cache and not fill the cache afterwards.
    Disable,
    /// Try reading the cache and fill the cache afterwards.
    Fill(Hint),
    /// Read the cache but not fill the cache afterwards.
    NotFill,
}

impl Default for CachePolicy {
    fn default() -> Self {
        CachePolicy::Fill(Hint::Normal)
    }
}

impl From<TracedCachePolicy> for CachePolicy {
    fn from(policy: TracedCachePolicy) -> Self {
        match policy {
            TracedCachePolicy::Disable => Self::Disable,
            TracedCachePolicy::Fill(priority) => Self::Fill(priority.into()),
            TracedCachePolicy::NotFill => Self::NotFill,
        }
    }
}

impl From<CachePolicy> for TracedCachePolicy {
    fn from(policy: CachePolicy) -> Self {
        match policy {
            CachePolicy::Disable => Self::Disable,
            CachePolicy::Fill(priority) => Self::Fill(priority.into()),
            CachePolicy::NotFill => Self::NotFill,
        }
    }
}

pub struct SstableStoreConfig {
    pub store: ObjectStoreRef,
    pub path: String,

    pub prefetch_buffer_capacity: usize,
    pub max_prefetch_block_number: usize,
    pub recent_filter: Arc<RecentFilter<(HummockSstableObjectId, usize)>>,
    pub state_store_metrics: Arc<HummockStateStoreMetrics>,
    pub use_new_object_prefix_strategy: bool,
    pub skip_bloom_filter_in_serde: bool,

    pub meta_cache: HybridCache<HummockSstableObjectId, SstableMetaCacheValue>,
    pub block_cache: HybridCache<SstableBlockIndex, Box<Block>>,

    pub vector_meta_cache: Cache<HummockRawObjectId, HummockVectorIndexMetaFile>,
    pub vector_block_cache: Cache<(HummockVectorFileId, usize), Box<VectorBlock>>,
}

pub struct SstableStore {
    path: Arc<str>,
    store: ObjectStoreRef,

    meta_cache: HybridCache<HummockSstableObjectId, SstableMetaCacheValue>,
    block_cache: HybridCache<SstableBlockIndex, Box<Block>>,
    pub vector_meta_cache: Cache<HummockRawObjectId, HummockVectorIndexMetaFile>,
    pub vector_block_cache: Cache<(HummockVectorFileId, usize), Box<VectorBlock>>,

    /// Recent filter for `(sst_obj_id, blk_idx)`.
    ///
    /// `blk_idx == USIZE::MAX` stands for `sst_obj_id` only entry.
    recent_filter: Arc<RecentFilter<(HummockSstableObjectId, usize)>>,
    prefetch_buffer_usage: Arc<AtomicUsize>,
    prefetch_buffer_capacity: usize,
    max_prefetch_block_number: usize,
    /// Whether the object store is divided into prefixes depends on two factors:
    ///   1. The specific object store type.
    ///   2. Whether the existing cluster is a new cluster.
    ///
    /// The value of `use_new_object_prefix_strategy` is determined by the `use_new_object_prefix_strategy` field in the system parameters.
    /// For a new cluster, `use_new_object_prefix_strategy` is set to True.
    /// For an old cluster, `use_new_object_prefix_strategy` is set to False.
    /// The final decision of whether to divide prefixes is based on this field and the specific object store type, this approach is implemented to ensure backward compatibility.
    use_new_object_prefix_strategy: bool,

    /// sst serde happens when a sst meta is written to meta disk cache.
    /// Excluding the SST filter from serde can reduce the meta disk cache entry size
    /// and reduce disk IO throughput at the cost of making the SST filter useless.
    skip_bloom_filter_in_serde: bool,
}

impl SstableStore {
    pub fn new(config: SstableStoreConfig) -> Self {
        // TODO: We should validate path early. Otherwise object store won't report invalid path
        // error until first write attempt.

        Self {
            path: config.path.into(),
            store: config.store,

            meta_cache: config.meta_cache,
            block_cache: config.block_cache,
            vector_meta_cache: config.vector_meta_cache,
            vector_block_cache: config.vector_block_cache,

            recent_filter: config.recent_filter,
            prefetch_buffer_usage: Arc::new(AtomicUsize::new(0)),
            prefetch_buffer_capacity: config.prefetch_buffer_capacity,
            max_prefetch_block_number: config.max_prefetch_block_number,
            use_new_object_prefix_strategy: config.use_new_object_prefix_strategy,
            skip_bloom_filter_in_serde: config.skip_bloom_filter_in_serde,
        }
    }

    /// For compactor, we do not need a high concurrency load for cache. Instead, we need the cache
    ///  can be evict more effective.
    #[expect(clippy::borrowed_box)]
    pub async fn for_compactor(
        store: ObjectStoreRef,
        path: String,
        block_cache_capacity: usize,
        meta_cache_capacity: usize,
        use_new_object_prefix_strategy: bool,
    ) -> HummockResult<Self> {
        let meta_cache = HybridCacheBuilder::new()
            .memory(meta_cache_capacity)
            .with_shards(1)
            .with_weighter(
                |_: &HummockSstableObjectId, value: &SstableMetaCacheValue| {
                    std::mem::size_of::<HummockSstableObjectId>()
                        + value.estimated_meta_cache_memory_weight()
                },
            )
            .storage()
            .build()
            .await
            .map_err(HummockError::foyer_error)?;

        let block_cache = HybridCacheBuilder::new()
            .memory(block_cache_capacity)
            .with_shards(1)
            .with_weighter(|_: &SstableBlockIndex, value: &Box<Block>| {
                std::mem::size_of::<SstableBlockIndex>() + value.estimated_memory_weight()
            })
            .storage()
            .build()
            .await
            .map_err(HummockError::foyer_error)?;

        Ok(Self {
            path: path.into(),
            store,

            prefetch_buffer_usage: Arc::new(AtomicUsize::new(0)),
            prefetch_buffer_capacity: block_cache_capacity,
            max_prefetch_block_number: 16, /* compactor won't use this parameter, so just assign a default value. */
            recent_filter: Arc::new(NoneRecentFilter::default().into()),
            use_new_object_prefix_strategy,
            skip_bloom_filter_in_serde: false,

            meta_cache,
            block_cache,
            vector_meta_cache: CacheBuilder::new(1 << 10).build(),
            vector_block_cache: CacheBuilder::new(1 << 10).build(),
        })
    }

    pub async fn delete(&self, object_id: HummockSstableObjectId) -> HummockResult<()> {
        self.store
            .delete(self.get_sst_data_path(object_id).as_str())
            .await?;
        self.meta_cache.remove(&object_id);
        // TODO(MrCroxx): support group remove in foyer.
        Ok(())
    }

    pub(crate) async fn put_sst_data(
        &self,
        object_id: HummockSstableObjectId,
        data: Bytes,
    ) -> HummockResult<()> {
        let data_path = self.get_sst_data_path(object_id);
        self.store
            .upload(&data_path, data)
            .await
            .map_err(Into::into)
    }

    /// Buffers consecutive decoded blocks starting at `block_index`, up to `end_index` (exclusive).
    /// Cache hits, the memory budget, and the prefetch limit may shorten the returned sequence.
    /// All I/O and decoding errors are returned here, before the buffered blocks are consumed.
    pub async fn prefetch_blocks(
        &self,
        sst: &impl SstableReadFormat,
        block_index: usize,
        end_index: usize,
        policy: CachePolicy,
        stats: &mut StoreLocalStatistic,
    ) -> HummockResult<Box<PrefetchBlockStream>> {
        let window = sst.block_window();
        let object_id = window.object_id;
        if self.prefetch_buffer_usage.load(Ordering::Acquire) > self.prefetch_buffer_capacity {
            let block = self.get(sst, block_index, policy, stats).await?;
            return Ok(Box::new(PrefetchBlockStream::new(
                VecDeque::from([block]),
                block_index,
                None,
            )));
        }
        if policy != CachePolicy::Disable
            && let Some(entry) = self
                .block_cache
                .get(&SstableBlockIndex {
                    sst_id: object_id,
                    block_idx: block_index as _,
                })
                .await
                .map_err(HummockError::foyer_error)?
        {
            stats.cache_data_block_total += 1;
            if entry.source() == foyer::Source::Outer {
                stats.cache_data_block_miss += 1;
            }
            let block = BlockHolder::from_hybrid_cache_entry(entry);
            return Ok(Box::new(PrefetchBlockStream::new(
                VecDeque::from([block]),
                block_index,
                None,
            )));
        }
        let end_index = std::cmp::min(
            end_index,
            block_index.saturating_add(self.max_prefetch_block_number),
        );
        let mut end_index = std::cmp::min(end_index, window.end_block());
        let start_offset = window.blocks[block_index - window.first_block].offset as usize;
        if policy != CachePolicy::Disable {
            let mut min_hit_index = end_index;
            let mut hit_count = 0;
            for idx in block_index..end_index {
                if self.block_cache.contains(&SstableBlockIndex {
                    sst_id: object_id,
                    block_idx: idx as _,
                }) {
                    if min_hit_index > idx && idx > block_index {
                        min_hit_index = idx;
                    }
                    hit_count += 1;
                }
            }

            if hit_count * 3 >= (end_index - block_index)
                || min_hit_index * 2 > block_index + end_index
            {
                end_index = min_hit_index;
            }
        }
        stats.cache_data_prefetch_count += 1;
        stats.cache_data_prefetch_block_count += (end_index - block_index) as u64;
        let blocks_to_read = window.blocks_in(block_index..end_index);
        let end_offset = start_offset
            + blocks_to_read
                .iter()
                .map(|meta| meta.len as usize)
                .sum::<usize>();
        let data_path = self.get_sst_data_path(object_id);
        let memory_usage = end_offset - start_offset;
        let tracker = MemoryUsageTracker::new(self.prefetch_buffer_usage.clone(), memory_usage);
        let span = await_tree::span!("Prefetch SST-{}", object_id).verbose();
        let store = self.store.clone();
        let join_handle = tokio::spawn(async move {
            store
                .read(&data_path, start_offset..end_offset)
                .instrument_await(span)
                .await
        });
        let buf = match join_handle.await {
            Ok(Ok(data)) => data,
            Ok(Err(e)) => {
                tracing::error!(
                    "prefetch meet error when read {}..{} from sst-{} ({})",
                    start_offset,
                    end_offset,
                    object_id,
                    window.file_size,
                );
                return Err(e.into());
            }
            Err(_) => {
                return Err(HummockError::other("cancel by other thread"));
            }
        };
        let mut offset = 0;
        let mut blocks = VecDeque::default();
        for (relative_index, block_meta) in blocks_to_read.iter().enumerate() {
            let idx = block_index + relative_index;
            let end = offset + block_meta.len as usize;
            if end > buf.len() {
                return Err(ObjectError::internal("read unexpected EOF").into());
            }
            // copy again to avoid holding a large data in memory.
            let block = Block::decode_with_copy(
                buf.slice(offset..end),
                block_meta.uncompressed_size as usize,
                true,
            )?;
            let holder = if let CachePolicy::Fill(hint) = policy {
                let hint = if idx == block_index { hint } else { Hint::Low };
                let entry = self.block_cache.insert_with_properties(
                    SstableBlockIndex {
                        sst_id: object_id,
                        block_idx: idx as _,
                    },
                    Box::new(block),
                    HybridCacheProperties::default().with_hint(hint),
                );
                BlockHolder::from_hybrid_cache_entry(entry)
            } else {
                BlockHolder::from_owned_block(Box::new(block))
            };

            blocks.push_back(holder);
            offset = end;
        }
        Ok(Box::new(PrefetchBlockStream::new(
            blocks,
            block_index,
            Some(tracker),
        )))
    }

    pub async fn get_block_response(
        &self,
        sst: &impl SstableReadFormat,
        block_index: usize,
        policy: CachePolicy,
    ) -> HummockResult<BlockResponse> {
        let window = sst.block_window();
        let object_id = window.object_id;
        let (range, uncompressed_capacity) = window.block_info(block_index);
        let store = self.store.clone();

        let file_size = window.file_size;
        let data_path = self.get_sst_data_path(object_id);

        let disable_cache: fn() -> bool = || {
            fail_point!("disable_block_cache", |_| true);
            false
        };

        let policy = if disable_cache() {
            CachePolicy::Disable
        } else {
            policy
        };

        let idx = SstableBlockIndex {
            sst_id: object_id,
            block_idx: block_index as _,
        };

        self.recent_filter
            .extend([(object_id, usize::MAX), (object_id, block_index)]);

        // future: fetch block if hybrid cache miss
        let fetch_block = async move {
            let block_data = match store
                .read(&data_path, range.clone())
                .instrument_await("get_block_response".verbose())
                .await
            {
                Ok(data) => data,
                Err(e) => {
                    tracing::error!(
                        "get_block_response meet error when read {:?} from sst-{}, total length: {}",
                        range,
                        object_id,
                        file_size
                    );
                    return Err(HummockError::from(e));
                }
            };
            let block = Box::new(Block::decode(block_data, uncompressed_capacity)?);
            Ok(block)
        };

        match policy {
            CachePolicy::Fill(hint) => {
                let properties = HybridCacheProperties::default().with_hint(hint);
                let fetch = self.block_cache.get_or_fetch(&idx, || {
                    fetch_block.map(|res| res.map(|block| (block, properties)))
                });
                Ok(BlockResponse::Fetch(fetch))
            }
            CachePolicy::NotFill => {
                match self
                    .block_cache
                    .get(&idx)
                    .await
                    .map_err(HummockError::foyer_error)?
                {
                    Some(entry) => Ok(BlockResponse::Block(BlockHolder::from_hybrid_cache_entry(
                        entry,
                    ))),
                    _ => {
                        let block = fetch_block.await?;
                        Ok(BlockResponse::Block(BlockHolder::from_owned_block(block)))
                    }
                }
            }
            CachePolicy::Disable => {
                let block = fetch_block.await?;
                Ok(BlockResponse::Block(BlockHolder::from_owned_block(block)))
            }
        }
    }

    pub async fn get(
        &self,
        sst: &impl SstableReadFormat,
        block_index: usize,
        policy: CachePolicy,
        stats: &mut StoreLocalStatistic,
    ) -> HummockResult<BlockHolder> {
        let block_response = self.get_block_response(sst, block_index, policy).await?;
        let block_holder = block_response.wait().await?;
        stats.cache_data_block_total += 1;
        if let BlockEntry::HybridCache(entry) = block_holder.entry()
            && entry.source() == foyer::Source::Outer
        {
            stats.cache_data_block_miss += 1;
        }
        Ok(block_holder)
    }

    pub async fn get_vector_file_meta(
        &self,
        vector_file: &VectorFileInfo,
        stats: &mut VectorStoreCacheStats,
    ) -> HummockResult<VectorFileHolder> {
        let store = self.store.clone();
        let path = self.get_object_data_path(HummockObjectId::VectorFile(vector_file.object_id));
        let meta_offset = vector_file.meta_offset;
        let entry = self
            .vector_meta_cache
            .get_or_fetch(&vector_file.object_id.as_raw(), || async move {
                let encoded_footer = store.read(&path, meta_offset..).await?;
                let meta = VectorFileMeta::decode_footer(&encoded_footer)?;
                Ok::<_, anyhow::Error>(HummockVectorIndexMetaFile::from(meta))
            })
            .await?;
        stats.file_meta_total += 1;
        if entry.source() == foyer::Source::Outer {
            stats.file_meta_miss += 1;
        }
        VectorFileHolder::try_from_entry(entry, vector_file.object_id.as_raw())
    }

    pub async fn get_vector_block(
        &self,
        vector_file: &VectorFileInfo,
        block_idx: usize,
        block_meta: &VectorBlockMeta,
        stats: &mut VectorStoreCacheStats,
    ) -> HummockResult<VectorBlockHolder> {
        let store = self.store.clone();
        let path = self.get_object_data_path(HummockObjectId::VectorFile(vector_file.object_id));
        let start_offset = block_meta.offset;
        let end_offset = start_offset + block_meta.block_size;
        let entry = self
            .vector_block_cache
            .get_or_fetch(&(vector_file.object_id, block_idx), || async move {
                let encoded_block = store.read(&path, start_offset..end_offset).await?;
                let block = VectorBlock::decode(&encoded_block)?;
                Ok::<_, anyhow::Error>(Box::new(block))
            })
            .await
            .map_err(HummockError::foyer_error)?;

        stats.file_block_total += 1;
        if entry.source() == foyer::Source::Outer {
            stats.file_block_miss += 1;
        }
        Ok(entry)
    }

    pub fn insert_vector_cache(
        &self,
        object_id: HummockVectorFileId,
        meta: VectorFileMeta,
        blocks: Vec<VectorBlock>,
    ) {
        self.vector_meta_cache
            .insert(object_id.as_raw(), meta.into());
        for (idx, block) in blocks.into_iter().enumerate() {
            self.vector_block_cache
                .insert((object_id, idx), Box::new(block));
        }
    }

    pub fn insert_hnsw_graph_cache(&self, object_id: HummockHnswGraphFileId, graph: PbHnswGraph) {
        self.vector_meta_cache
            .insert(object_id.as_raw(), graph.into());
    }

    pub async fn get_hnsw_graph(
        &self,
        graph_file: &HnswGraphFileInfo,
        stats: &mut VectorStoreCacheStats,
    ) -> HummockResult<HnswGraphFileHolder> {
        let store = self.store.clone();
        let graph_file_path =
            self.get_object_data_path(HummockObjectId::HnswGraphFile(graph_file.object_id));
        let entry = self
            .vector_meta_cache
            .get_or_fetch(&graph_file.object_id.as_raw(), || async move {
                let encoded_graph = store.read(&graph_file_path, ..).await?;
                let graph = PbHnswGraph::decode(encoded_graph.as_ref())?;
                Ok::<_, anyhow::Error>(HummockVectorIndexMetaFile::from(graph))
            })
            .await
            .map_err(HummockError::foyer_error)?;
        stats.hnsw_graph_total += 1;
        if entry.source() == foyer::Source::Outer {
            stats.hnsw_graph_miss += 1;
        }
        HnswGraphFileHolder::try_from_entry(entry, graph_file.object_id.as_raw())
    }

    pub fn get_sst_data_path(&self, object_id: impl Into<HummockSstableObjectId>) -> String {
        self.get_object_data_path(HummockObjectId::Sstable(object_id.into()))
    }

    pub fn get_object_data_path(&self, object_id: HummockObjectId) -> String {
        Self::build_object_data_path(
            &self.store,
            &self.path,
            self.use_new_object_prefix_strategy,
            object_id,
        )
    }

    fn build_object_data_path(
        store: &ObjectStoreRef,
        directory: &str,
        use_new_object_prefix_strategy: bool,
        object_id: HummockObjectId,
    ) -> String {
        let prefix = store.get_object_prefix(
            object_id.as_raw().as_raw_id(),
            use_new_object_prefix_strategy,
        );
        risingwave_hummock_sdk::get_object_data_path(&prefix, directory, object_id)
    }

    pub fn get_object_id_from_path(path: &str) -> HummockObjectId {
        risingwave_hummock_sdk::get_object_id_from_path(path)
    }

    pub fn store(&self) -> ObjectStoreRef {
        self.store.clone()
    }

    #[cfg(any(test, feature = "test"))]
    pub async fn clear_block_cache(&self) -> HummockResult<()> {
        self.block_cache
            .clear()
            .await
            .map_err(HummockError::foyer_error)
    }

    #[cfg(any(test, feature = "test"))]
    pub async fn clear_meta_cache(&self) -> HummockResult<()> {
        self.meta_cache
            .clear()
            .await
            .map_err(HummockError::foyer_error)
    }

    pub async fn sstable_cached(
        &self,
        sst_obj_id: HummockSstableObjectId,
    ) -> HummockResult<Option<TableHolder>> {
        self.meta_cache
            .get(&sst_obj_id)
            .await
            .map_err(HummockError::foyer_error)
    }

    /// Returns `table_holder`
    pub async fn sstable(
        &self,
        sstable_info_ref: &SstableInfo,
        stats: &mut StoreLocalStatistic,
    ) -> HummockResult<TableHolder> {
        let object_id = sstable_info_ref.object_id;
        let store = self.store.clone();
        let directory = self.path.clone();
        let use_new_prefix = self.use_new_object_prefix_strategy;
        let stats_ptr = stats.remote_io_time.clone();
        let range = sstable_info_ref.meta_offset as usize..;
        let skip_bloom_filter_in_serde = self.skip_bloom_filter_in_serde;

        let fetch = self.meta_cache.get_or_fetch(&object_id, || async move {
            let meta_path = Self::build_object_data_path(
                &store,
                &directory,
                use_new_prefix,
                HummockObjectId::Sstable(object_id),
            );
            let now = Instant::now();
            let buf = store
                .read(&meta_path, range)
                .instrument_await("get_meta_response".verbose())
                .await?;
            let sst = Sstable::from_meta_bytes(object_id, &buf, skip_bloom_filter_in_serde)?;
            let add = (now.elapsed().as_secs_f64() * 1000.0).ceil();
            stats_ptr.fetch_add(add as u64, Ordering::Relaxed);
            Ok::<_, anyhow::Error>(SstableMetaCacheValue::from(sst))
        });

        stats.cache_meta_block_total += 1;
        let entry = fetch
            .instrument_await("fetch_meta".verbose())
            .await
            .map_err(HummockError::foyer_error);
        if let Ok(ref entry) = entry
            && entry.source() == foyer::Source::Outer
        {
            stats.cache_meta_block_miss += 1;
        }
        entry
    }

    pub async fn list_sst_object_metadata_from_object_store(
        &self,
        prefix: Option<String>,
    ) -> HummockResult<ObjectMetadataIter> {
        let list_path = format!("{}/{}", self.path, prefix.unwrap_or("".into()));
        let raw_iter = self.store.list(&list_path).await?;
        let iter = raw_iter.filter(|r| match r {
            Ok(i) => future::ready(i.key.ends_with(&format!(".{}", SST_OBJECT_SUFFIX))),
            Err(_) => future::ready(true),
        });
        Ok(Box::pin(iter))
    }

    pub fn create_sst_writer(
        self: Arc<Self>,
        object_id: impl Into<HummockSstableObjectId>,
        options: SstableWriterOptions,
    ) -> BatchUploadWriter {
        BatchUploadWriter::new(object_id, self, options)
    }

    pub fn insert_meta_cache(&self, object_id: HummockSstableObjectId, tail: SstableWriteTail) {
        if let Some(sst) = tail.into_sstable(object_id, self.skip_bloom_filter_in_serde) {
            self.meta_cache
                .insert(object_id, SstableMetaCacheValue::from(sst));
        }
    }

    pub fn get_prefetch_memory_usage(&self) -> usize {
        self.prefetch_buffer_usage.load(Ordering::Acquire)
    }

    pub async fn get_stream_for_blocks(
        &self,
        object_id: HummockSstableObjectId,
        metas: &[BlockMeta],
    ) -> HummockResult<BlockDataStream> {
        fail_point!("get_stream_err");
        let data_path = self.get_sst_data_path(object_id);
        let store = self.store();
        let block_meta = &metas[0];
        let start_pos = block_meta.offset as usize;
        let end_pos = metas.iter().map(|meta| meta.len as usize).sum::<usize>() + start_pos;
        let range = start_pos..end_pos;
        // spawn to tokio pool because the object-storage sdk may not be safe to cancel.
        let ret = tokio::spawn(async move { store.streaming_read(&data_path, range).await }).await;

        let reader = match ret {
            Ok(Ok(reader)) => reader,
            Ok(Err(e)) => return Err(HummockError::from(e)),
            Err(e) => {
                return Err(HummockError::other(format!(
                    "failed to get result, this read request may be canceled: {}",
                    e.as_report()
                )));
            }
        };
        Ok(BlockDataStream::new(reader, metas))
    }

    pub fn meta_cache(&self) -> &HybridCache<HummockSstableObjectId, SstableMetaCacheValue> {
        &self.meta_cache
    }

    pub fn block_cache(&self) -> &HybridCache<SstableBlockIndex, Box<Block>> {
        &self.block_cache
    }

    pub fn recent_filter(&self) -> &Arc<RecentFilter<(HummockSstableObjectId, usize)>> {
        &self.recent_filter
    }

    pub async fn create_streaming_uploader(
        &self,
        path: &str,
    ) -> ObjectResult<ObjectStreamingUploader> {
        self.store.streaming_upload(path).await
    }
}

pub type SstableStoreRef = Arc<SstableStore>;
#[cfg(test)]
mod tests {
    use std::ops::Range;
    use std::sync::Arc;

    use bytes::Bytes;
    use risingwave_hummock_sdk::HummockObjectId;
    use risingwave_hummock_sdk::sstable_info::SstableInfo;

    use super::{SstableStoreRef, SstableWriterOptions};
    use crate::hummock::iterator::HummockIterator;
    use crate::hummock::iterator::test_utils::{iterator_test_key_of, mock_sstable_store};
    use crate::hummock::sstable::SstableIteratorReadOptions;
    use crate::hummock::test_utils::{
        default_builder_opt_for_test, gen_default_test_sstable, gen_test_sstable_data, put_sst,
        test_key_of,
    };
    use crate::hummock::value::HummockValue;
    use crate::hummock::{CachePolicy, SstableIterator, SstableMeta, SstableStore};
    use crate::monitor::StoreLocalStatistic;

    const SST_ID: u64 = 1;

    fn get_hummock_value(x: usize) -> HummockValue<Vec<u8>> {
        HummockValue::put(format!("overlapped_new_{}", x).as_bytes().to_vec())
    }

    async fn validate_sst(
        sstable_store: SstableStoreRef,
        info: &SstableInfo,
        mut meta: SstableMeta,
        x_range: Range<usize>,
    ) {
        let mut stats = StoreLocalStatistic::default();
        let holder = sstable_store.sstable(info, &mut stats).await.unwrap();
        std::mem::take(&mut meta.bloom_filter);
        assert_eq!(holder.meta, meta);
        let holder = sstable_store.sstable(info, &mut stats).await.unwrap();
        assert_eq!(holder.meta, meta);
        let mut iter = SstableIterator::new(
            holder,
            sstable_store,
            Arc::new(SstableIteratorReadOptions::default()),
            info,
        );
        iter.rewind().await.unwrap();
        for i in x_range {
            let key = iter.key();
            let value = iter.value();
            assert_eq!(key, iterator_test_key_of(i).to_ref());
            assert_eq!(value, get_hummock_value(i).as_slice());
            iter.next().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_v2_metadata_tail_compatibility() {
        use risingwave_common::config::ObjectStoreConfig;
        use risingwave_common::hash::VirtualNode;
        use risingwave_hummock_sdk::sstable_info::SstableInfoInner;
        use risingwave_object_store::object::{InMemObjectStore, ObjectStore, ObjectStoreImpl};

        use crate::hummock::iterator::test_utils::mock_sstable_store_with_object_store;
        use crate::hummock::multi_builder::UploadJoinHandle;
        use crate::hummock::test_utils::test_value_of;
        use crate::hummock::{
            SstableBuilder, SstableWriter, SstableWriterFactory, StreamingSstableWriterFactory,
        };
        use crate::monitor::ObjectStoreMetrics;

        async fn build(object_id: u64, writer: impl SstableWriter<Output = UploadJoinHandle>) {
            let mut builder = SstableBuilder::for_test(
                object_id,
                writer,
                default_builder_opt_for_test(),
                [(0_u32, VirtualNode::COUNT_FOR_TEST)].into(),
                [(0_u32, None)].into(),
            );
            for idx in 0..3 {
                builder
                    .add_for_test(
                        test_key_of(idx).to_ref(),
                        HummockValue::put(test_value_of(idx).as_slice()),
                    )
                    .await
                    .unwrap();
            }
            builder
                .finish()
                .await
                .unwrap()
                .writer_output
                .await
                .unwrap()
                .unwrap();
        }

        // Written by upstream main (1e85e992e6) with test_key_of/test_value_of(0..3).
        let fixture = include_bytes!("sstable/format/fixtures/v2.sst");
        let info: SstableInfo = SstableInfoInner {
            object_id: 42_u64.into(),
            meta_offset: 90,
            file_size: fixture.len() as u64,
            ..Default::default()
        }
        .into();
        let metrics = ObjectStoreMetrics {
            operation_latency: prometheus::HistogramVec::new(
                prometheus::HistogramOpts::new("test_sst_io", "Object I/O operations"),
                &["media_type", "type"],
            )
            .unwrap(),
            read_bytes: prometheus::IntCounter::new("test_sst_read_bytes", "Object read bytes")
                .unwrap(),
            ..ObjectStoreMetrics::unused()
        };
        let objects = Arc::new(ObjectStoreImpl::InMem(
            InMemObjectStore::for_test().monitored(
                Arc::new(metrics.clone()),
                Arc::new(ObjectStoreConfig::default()),
            ),
        ));
        let reads = metrics
            .operation_latency
            .with_label_values(&[objects.media_type(), "read"]);
        let store = mock_sstable_store_with_object_store(objects).await;
        store
            .clone()
            .put_sst_data(info.object_id, Bytes::from_static(fixture))
            .await
            .unwrap();
        let mut stats = StoreLocalStatistic::default();
        let holder = store.sstable(&info, &mut stats).await.unwrap();
        assert_eq!(holder.meta.version, 2);
        assert_eq!(holder.meta.key_count, 3);
        assert_eq!(stats.cache_meta_block_miss, 1);
        assert_eq!(reads.get_sample_count(), 1);
        assert_eq!(metrics.read_bytes.get(), info.file_size - info.meta_offset);
        stats.discard();

        let batch = store
            .clone()
            .create_sst_writer(43_u64, SstableWriterOptions::default());
        build(43, batch).await;
        let streaming = StreamingSstableWriterFactory::new(store.clone())
            .create_sst_writer(44_u64, SstableWriterOptions::default())
            .await
            .unwrap();
        build(44, streaming).await;
        for object_id in [43_u64, 44] {
            let path = store.get_sst_data_path(object_id);
            assert_eq!(
                store.store().read(&path, ..).await.unwrap().as_ref(),
                fixture
            );
            let entry = store
                .sstable_cached(object_id.into())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(entry.meta, holder.meta);
        }
    }

    #[tokio::test]
    async fn test_v1_metadata_tail_point_read() {
        use bytes::BufMut;
        use risingwave_hummock_sdk::key_range::KeyRange;
        use risingwave_hummock_sdk::sstable_info::SstableInfoInner;

        use crate::hummock::{
            BlockBuilder, BlockBuilderOptions, get_from_sstable_info, xxhash64_checksum,
        };
        use crate::store::ReadOptions;

        let store = mock_sstable_store().await;
        let key = test_key_of(3);
        let encoded_key = key.encode();
        let value = HummockValue::put(b"legacy".as_slice());
        let mut encoded_value = Vec::new();
        value.encode(&mut encoded_value);
        let mut block = BlockBuilder::new(BlockBuilderOptions::default());
        block.add_for_test(key.to_ref(), &encoded_value);
        let uncompressed_size = block.uncompressed_block_size() as u32;
        let mut data = block.build().to_vec();
        let meta_offset = data.len() as u64;

        // V1 block metadata has no total or stale key counters.
        let mut tail = Vec::new();
        tail.put_u32_le(1); // Block count.
        tail.put_u32_le(0); // Block offset.
        tail.put_u32_le(meta_offset as u32); // Block length.
        tail.put_u32_le(uncompressed_size);
        tail.put_u32_le(encoded_key.len() as u32);
        tail.extend_from_slice(&encoded_key);
        tail.put_u32_le(0); // Filter length.
        let size_field = tail.len();
        tail.put_u32_le(0); // File size, filled after encoding the tail.
        tail.put_u32_le(1); // Key count.
        for _ in 0..2 {
            tail.put_u32_le(encoded_key.len() as u32);
            tail.extend_from_slice(&encoded_key);
        }
        tail.put_u32_le(0); // Tombstone count.
        tail.put_u64_le(meta_offset);
        let file_size = meta_offset + tail.len() as u64 + 16;
        tail[size_field..size_field + 4].copy_from_slice(&(file_size as u32).to_le_bytes());
        tail.put_u64_le(xxhash64_checksum(&tail));
        tail.put_u32_le(1);
        tail.put_u32_le(0x5785ab73);
        data.extend_from_slice(&tail);

        let info: SstableInfo = SstableInfoInner {
            object_id: 3_u64.into(),
            sst_id: 3_u64.into(),
            meta_offset,
            file_size,
            key_range: KeyRange::new(Bytes::copy_from_slice(&encoded_key), encoded_key.into()),
            table_ids: vec![0_u32.into()],
            ..Default::default()
        }
        .into();
        store
            .clone()
            .put_sst_data(info.object_id, data.into())
            .await
            .unwrap();
        let mut stats = StoreLocalStatistic::default();
        let options = ReadOptions::default();
        let found = get_from_sstable_info(store, &info, key.to_ref(), &options, None, &mut stats)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.key(), key.to_ref());
        assert_eq!(found.value(), value);
        drop(found);
        stats.discard();
    }

    #[tokio::test]
    async fn test_format_contract_upload_and_read_window() {
        use std::sync::Mutex;

        use risingwave_common::catalog::TableId;
        use risingwave_pb::hummock::{PbSstableFilterLayout, PbSstableFilterType};

        use super::{BlockMeta, BlockWindow, SstableReadFormat};
        use crate::compaction_catalog_manager::CompactionCatalogAgent;
        use crate::hummock::compactor::{SstableStreamIterator, TaskProgress};
        use crate::hummock::test_utils::test_value_of;
        use crate::hummock::{
            BackwardSstableIterator, HummockResult, MemoryLimiter, SstableBuilder,
            SstableFormatBuilder, SstableMetadataInput, SstableWriteTail, SstableWrittenMetadata,
        };

        // Keep metadata in the test. The object contains only real Hummock data blocks.
        struct TestFormat(Arc<Mutex<Vec<BlockMeta>>>);
        impl SstableFormatBuilder for TestFormat {
            fn add_filter_key(&mut self, _key: &[u8], _table_id: u32) {}

            fn finish_block(&mut self, _block: &BlockMeta, _limiter: Option<Arc<MemoryLimiter>>) {}

            fn estimated_metadata_size(&self) -> usize {
                0
            }

            fn finish_metadata(
                self,
                input: SstableMetadataInput<'_>,
                _limiter: Option<Arc<MemoryLimiter>>,
            ) -> HummockResult<SstableWrittenMetadata> {
                *self.0.lock().unwrap() = input.block_metas;
                Ok(SstableWrittenMetadata {
                    tail: SstableWriteTail::from_encoded(Bytes::new()),
                    meta_offset: input.data_len,
                    file_size: input.data_len,
                    metadata_size: 0,
                    filter_size: 0,
                    filter_type: PbSstableFilterType::SstableFilterNone,
                    filter_layout: PbSstableFilterLayout::Unspecified,
                })
            }
        }

        #[derive(Clone, Copy)]
        struct TestReader<'a>(BlockWindow<'a>);
        impl SstableReadFormat for TestReader<'_> {
            fn block_window(&self) -> BlockWindow<'_> {
                self.0
            }
        }

        let key_of = |row| {
            let mut key = test_key_of(row);
            key.user_key.table_id = TableId::new(u32::from(row != 0));
            key
        };
        let store = mock_sstable_store().await;
        let metadata = Arc::new(Mutex::new(Vec::new()));
        let writer = store
            .clone()
            .create_sst_writer(45_u64, SstableWriterOptions::default());
        let mut builder = SstableBuilder::with_format(
            45_u64,
            writer,
            TestFormat(metadata.clone()),
            default_builder_opt_for_test(),
            CompactionCatalogAgent::for_test(vec![0_u32, 1]),
            None,
        );
        for row in 0..3 {
            builder
                .add_for_test(
                    key_of(row).to_ref(),
                    HummockValue::put(test_value_of(row).as_slice()),
                )
                .await
                .unwrap();
            builder.build_block().await.unwrap();
        }
        let out = builder.finish().await.unwrap();
        out.writer_output.await.unwrap().unwrap();
        let info = out.sst_info.sst_info;
        assert!(
            store
                .sstable_cached(info.object_id)
                .await
                .unwrap()
                .is_none()
        );

        let blocks = Arc::try_unwrap(metadata).unwrap().into_inner().unwrap();
        assert_eq!(blocks.len(), 3);
        let window = TestReader(BlockWindow {
            object_id: info.object_id,
            file_size: info.file_size,
            first_block: 1,
            blocks: &blocks[1..],
        });
        let mut forward = SstableIterator::new(
            window,
            store.clone(),
            Arc::new(SstableIteratorReadOptions {
                prefetch: true,
                ..Default::default()
            }),
            &info,
        );
        forward.rewind().await.unwrap();
        for row in 1..3 {
            assert_eq!(forward.key(), key_of(row).to_ref());
            assert_eq!(
                forward.value(),
                HummockValue::put(test_value_of(row).as_slice())
            );
            assert_eq!(forward.value_meta().block_id, Some(row as u64));
            forward.next().await.unwrap();
        }
        assert!(!forward.is_valid());
        let mut stats = StoreLocalStatistic::default();
        forward.collect_local_statistic(&mut stats);
        assert_eq!(stats.cache_data_prefetch_block_count, 2);
        stats.discard();

        let mut backward = BackwardSstableIterator::new(window, store.clone(), &info);
        backward.seek(key_of(2).to_ref()).await.unwrap();
        for row in (1..3).rev() {
            assert_eq!(backward.key(), key_of(row).to_ref());
            assert_eq!(backward.value_meta().block_id, Some(row as u64));
            backward.next().await.unwrap();
        }
        assert!(!backward.is_valid());

        let mut disjoint = SstableIterator::new(
            window,
            store.clone(),
            Arc::new(SstableIteratorReadOptions {
                read_table_id: Some(TableId::new(0)),
                ..Default::default()
            }),
            &info,
        );
        disjoint.rewind().await.unwrap();
        assert!(!disjoint.is_valid());
        let mut table_zero_info = info.clone();
        let mut inner = table_zero_info.get_inner();
        inner.table_ids = vec![TableId::new(0)];
        table_zero_info.set_inner(inner);
        let mut reverse_disjoint =
            BackwardSstableIterator::new(window, store.clone(), &table_zero_info);
        reverse_disjoint.seek(key_of(2).to_ref()).await.unwrap();
        assert!(!reverse_disjoint.is_valid());
        reverse_disjoint.rewind().await.unwrap();
        assert!(!reverse_disjoint.is_valid());
        let whole = TestReader(BlockWindow {
            first_block: 0,
            blocks: &blocks,
            ..window.0
        });
        let mut reverse_clipped =
            BackwardSstableIterator::new(whole, store.clone(), &table_zero_info);
        reverse_clipped.seek(key_of(2).to_ref()).await.unwrap();
        assert_eq!(reverse_clipped.key(), key_of(0).to_ref());

        let stats = StoreLocalStatistic::default();
        let mut streaming = SstableStreamIterator::new(
            window,
            1..3,
            info,
            &stats,
            Arc::new(TaskProgress::default()),
            store,
            0,
        );
        streaming.seek(None).await.unwrap();
        for row in 1..3 {
            assert_eq!(streaming.key(), key_of(row).to_ref());
            streaming.next().await.unwrap();
        }
        assert!(!streaming.is_valid());
        stats.discard();
    }

    #[tokio::test]
    async fn test_batch_upload() {
        let sstable_store = mock_sstable_store().await;
        let x_range = 0..100;
        let (data, meta) = gen_test_sstable_data(
            default_builder_opt_for_test(),
            x_range
                .clone()
                .map(|x| (iterator_test_key_of(x), get_hummock_value(x))),
        )
        .await;
        let writer_opts = SstableWriterOptions {
            capacity_hint: None,
            tracker: None,
            policy: CachePolicy::Disable,
        };
        let info = put_sst(
            SST_ID,
            data.clone(),
            meta.clone(),
            sstable_store.clone(),
            writer_opts,
            vec![0],
        )
        .await
        .unwrap();

        validate_sst(sstable_store, &info, meta, x_range).await;
    }

    #[tokio::test]
    async fn test_streaming_upload() {
        // Generate test data.
        let sstable_store = mock_sstable_store().await;
        let x_range = 0..100;
        let (data, meta) = gen_test_sstable_data(
            default_builder_opt_for_test(),
            x_range
                .clone()
                .map(|x| (iterator_test_key_of(x), get_hummock_value(x))),
        )
        .await;
        let writer_opts = SstableWriterOptions {
            capacity_hint: None,
            tracker: None,
            policy: CachePolicy::Disable,
        };
        let info = put_sst(
            SST_ID,
            data.clone(),
            meta.clone(),
            sstable_store.clone(),
            writer_opts,
            vec![0],
        )
        .await
        .unwrap();

        validate_sst(sstable_store, &info, meta, x_range).await;
    }

    #[tokio::test]
    async fn test_empty_prefetch_falls_back_to_block_get() {
        let mut sstable_store = mock_sstable_store().await;
        // Direct SstableStoreConfig construction can bypass the serde nonzero check.
        Arc::get_mut(&mut sstable_store)
            .unwrap()
            .max_prefetch_block_number = 0;
        let (sstable, info) =
            gen_default_test_sstable(default_builder_opt_for_test(), 0, sstable_store.clone())
                .await;
        sstable_store.clear_block_cache().await.unwrap();
        let mut iter = SstableIterator::new(
            sstable,
            sstable_store.clone(),
            Arc::new(SstableIteratorReadOptions {
                prefetch: true,
                cache_policy: CachePolicy::Disable,
                ..Default::default()
            }),
            &info,
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), iter.rewind())
            .await
            .expect("empty prefetch must not cause an unbounded refill loop")
            .unwrap();
        assert_eq!(iter.key(), test_key_of(0).to_ref());
        let mut stats = StoreLocalStatistic::default();
        iter.collect_local_statistic(&mut stats);
        assert_eq!(stats.cache_data_prefetch_count, 1);
        assert_eq!(stats.cache_data_block_total, 1);
        assert_eq!(sstable_store.get_prefetch_memory_usage(), 0);
    }

    #[tokio::test]
    async fn test_prefetch_failure_falls_back_and_releases_tracker() {
        for truncate in [true, false] {
            let sstable_store = mock_sstable_store().await;
            let (sstable, info) =
                gen_default_test_sstable(default_builder_opt_for_test(), 0, sstable_store.clone())
                    .await;
            assert!(sstable.meta.block_metas.len() > 1);
            sstable_store.clear_block_cache().await.unwrap();
            let path = sstable_store.get_sst_data_path(sstable.id);
            let mut data = sstable_store.store.read(&path, ..).await.unwrap().to_vec();
            let second_offset = sstable.meta.block_metas[1].offset as usize;
            if truncate {
                // A multi-block read fails, but reading block 0 still succeeds.
                data.truncate(second_offset);
            } else {
                // Decoding block 1 fails its checksum after block 0 was already decoded.
                data[second_offset] ^= 1;
            }
            sstable_store
                .store
                .upload(&path, data.into())
                .await
                .unwrap();
            let mut iter = SstableIterator::new(
                sstable.clone(),
                sstable_store.clone(),
                Arc::new(SstableIteratorReadOptions {
                    prefetch: true,
                    cache_policy: CachePolicy::Disable,
                    ..Default::default()
                }),
                &info,
            );
            iter.rewind().await.unwrap();
            assert_eq!(iter.key(), test_key_of(0).to_ref());
            assert_eq!(sstable_store.get_prefetch_memory_usage(), 0);
            let mut stats = StoreLocalStatistic::default();
            iter.collect_local_statistic(&mut stats);
            assert_eq!(stats.cache_data_prefetch_count, 1);
            assert_eq!(stats.cache_data_block_total, 1);
            // If the single-block read also fails, the error must still reach the caller.
            let second_key = risingwave_hummock_sdk::key::FullKey::decode(
                &sstable.meta.block_metas[1].smallest_key,
            );
            assert!(iter.seek(second_key).await.is_err());
            assert_eq!(sstable_store.get_prefetch_memory_usage(), 0);
        }
    }

    #[tokio::test]
    async fn test_prefetch_releases_old_budget_before_refill() {
        let mut sstable_store = mock_sstable_store().await;
        // The first prefetch may start at zero usage. A retained old tracker would force
        // the next prefetch into the single-block path instead of reading another batch.
        Arc::get_mut(&mut sstable_store)
            .unwrap()
            .prefetch_buffer_capacity = 0;
        let (sstable, info) =
            gen_default_test_sstable(default_builder_opt_for_test(), 0, sstable_store.clone())
                .await;
        sstable_store.clear_block_cache().await.unwrap();
        let next_batch = sstable_store.max_prefetch_block_number;
        assert!(sstable.meta.block_metas.len() > next_batch + 1);
        let mut iter = SstableIterator::new(
            sstable.clone(),
            sstable_store.clone(),
            Arc::new(SstableIteratorReadOptions {
                prefetch: true,
                cache_policy: CachePolicy::Disable,
                ..Default::default()
            }),
            &info,
        );
        for idx in [0, next_batch] {
            let key = risingwave_hummock_sdk::key::FullKey::decode(
                &sstable.meta.block_metas[idx].smallest_key,
            );
            iter.seek(key).await.unwrap();
            assert_eq!(iter.key(), key);
            assert!(sstable_store.get_prefetch_memory_usage() > 0);
        }
        let mut stats = StoreLocalStatistic::default();
        iter.collect_local_statistic(&mut stats);
        assert_eq!(stats.cache_data_prefetch_count, 2);
        assert_eq!(stats.cache_data_block_total, 0);
        drop(iter);
        assert_eq!(sstable_store.get_prefetch_memory_usage(), 0);
    }

    #[tokio::test]
    async fn test_prefetch_producer_large_limit() {
        let mut sstable_store = mock_sstable_store().await;
        Arc::get_mut(&mut sstable_store)
            .unwrap()
            .max_prefetch_block_number = usize::MAX;
        let (sstable, _) =
            gen_default_test_sstable(default_builder_opt_for_test(), 0, sstable_store.clone())
                .await;
        sstable_store.clear_block_cache().await.unwrap();
        let mut stats = StoreLocalStatistic::default();
        let mut stream = sstable_store
            .prefetch_blocks(&sstable, 1, 3, CachePolicy::Disable, &mut stats)
            .await
            .unwrap();
        assert_eq!(stats.cache_data_prefetch_block_count, 2);
        for idx in [1, 2] {
            assert!(matches!(
                stream.take_block(idx),
                crate::hummock::block_stream::PrefetchLookup::Hit(_)
            ));
        }
        assert!(matches!(
            stream.take_block(3),
            crate::hummock::block_stream::PrefetchLookup::Exhausted
        ));
        drop(stream);
        assert_eq!(sstable_store.get_prefetch_memory_usage(), 0);
    }

    #[tokio::test]
    async fn test_prefetch_producer_respects_disabled_cache() {
        let sstable_store = mock_sstable_store().await;
        let (sstable, _) =
            gen_default_test_sstable(default_builder_opt_for_test(), 0, sstable_store.clone())
                .await;
        sstable_store.clear_block_cache().await.unwrap();
        // A cached block in the requested range must not shorten a cache-disabled prefetch.
        sstable_store
            .get(
                &sstable,
                1,
                CachePolicy::Fill(foyer::Hint::Normal),
                &mut StoreLocalStatistic::default(),
            )
            .await
            .unwrap();
        let mut stats = StoreLocalStatistic::default();
        let stream = sstable_store
            .prefetch_blocks(&sstable, 0, 3, CachePolicy::Disable, &mut stats)
            .await
            .unwrap();
        assert_eq!(stats.cache_data_prefetch_block_count, 3);
        drop(stream);
        assert!(
            !sstable_store
                .block_cache
                .contains(&super::SstableBlockIndex {
                    sst_id: sstable.id,
                    block_idx: 0,
                })
        );

        // With block 0 cached and the object removed, NotFill may succeed but Disable must fail.
        sstable_store
            .get(
                &sstable,
                0,
                CachePolicy::Fill(foyer::Hint::Normal),
                &mut StoreLocalStatistic::default(),
            )
            .await
            .unwrap();
        sstable_store.delete(sstable.id).await.unwrap();
        assert!(
            sstable_store
                .prefetch_blocks(
                    &sstable,
                    0,
                    3,
                    CachePolicy::NotFill,
                    &mut StoreLocalStatistic::default()
                )
                .await
                .is_ok()
        );
        assert!(
            sstable_store
                .prefetch_blocks(
                    &sstable,
                    0,
                    3,
                    CachePolicy::Disable,
                    &mut StoreLocalStatistic::default()
                )
                .await
                .is_err()
        );
        assert_eq!(sstable_store.get_prefetch_memory_usage(), 0);
    }

    #[tokio::test]
    async fn test_basic() {
        let sstable_store = mock_sstable_store().await;
        let object_id = 123;
        let data_path = sstable_store.get_sst_data_path(object_id);
        assert_eq!(data_path, "test/123.data");
        assert_eq!(
            SstableStore::get_object_id_from_path(&data_path),
            HummockObjectId::Sstable(object_id.into())
        );
    }

    #[tokio::test]
    async fn test_clear_file_cache_and_refetch() {
        let sstable_store = mock_sstable_store().await;
        let x_range = 0..10;
        let (data, meta) = gen_test_sstable_data(
            default_builder_opt_for_test(),
            x_range.map(|x| (iterator_test_key_of(x), get_hummock_value(x))),
        )
        .await;
        let info = put_sst(
            SST_ID,
            data,
            meta,
            sstable_store.clone(),
            SstableWriterOptions {
                capacity_hint: None,
                tracker: None,
                policy: CachePolicy::Fill(foyer::Hint::Normal),
            },
            vec![0],
        )
        .await
        .unwrap();

        let mut stats = StoreLocalStatistic::default();
        assert!(
            sstable_store
                .sstable_cached(info.object_id)
                .await
                .unwrap()
                .is_some()
        );
        let sstable = sstable_store.sstable(&info, &mut stats).await.unwrap();
        sstable_store
            .get(
                &sstable,
                0,
                CachePolicy::Fill(foyer::Hint::Normal),
                &mut stats,
            )
            .await
            .unwrap();
        assert!(
            sstable_store
                .block_cache()
                .get(&super::SstableBlockIndex {
                    sst_id: info.object_id,
                    block_idx: 0,
                })
                .await
                .unwrap()
                .is_some()
        );

        sstable_store.clear_meta_cache().await.unwrap();
        assert!(
            sstable_store
                .sstable_cached(info.object_id)
                .await
                .unwrap()
                .is_none()
        );
        sstable_store.sstable(&info, &mut stats).await.unwrap();
        assert!(
            sstable_store
                .sstable_cached(info.object_id)
                .await
                .unwrap()
                .is_some()
        );

        sstable_store.clear_block_cache().await.unwrap();
        assert!(
            sstable_store
                .block_cache()
                .get(&super::SstableBlockIndex {
                    sst_id: info.object_id,
                    block_idx: 0,
                })
                .await
                .unwrap()
                .is_none()
        );
        sstable_store
            .get(
                &sstable,
                0,
                CachePolicy::Fill(foyer::Hint::Normal),
                &mut stats,
            )
            .await
            .unwrap();
        assert!(
            sstable_store
                .block_cache()
                .get(&super::SstableBlockIndex {
                    sst_id: info.object_id,
                    block_idx: 0,
                })
                .await
                .unwrap()
                .is_some()
        );
    }
}
