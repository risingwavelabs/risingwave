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

use std::future::{Future, ready};
use std::sync::Arc;

use bytes::Bytes;
use fail::fail_point;
use foyer::HybridCacheProperties;
use futures::TryFutureExt;
use futures::future::Either;
use risingwave_hummock_sdk::HummockSstableObjectId;
use risingwave_object_store::object::ObjectStreamingUploader;
use tokio::task::JoinHandle;
use zstd::zstd_safe::WriteBuf;

use super::multi_builder::UploadJoinHandle;
use super::{Block, BlockMeta};
use crate::hummock::utils::MemoryTracker;
use crate::hummock::{
    CachePolicy, HummockResult, RecentFilterTrait, SstableBlockIndex, SstableBuilderOptions,
    SstableMeta, SstableStore, SstableStoreRef,
};

/// A consumer of SST data.
pub trait SstableWriter: Send {
    type Output;

    /// Write an SST block to the writer.
    fn write_block(
        &mut self,
        block: &[u8],
        meta: &BlockMeta,
    ) -> impl Future<Output = HummockResult<()>> + Send;

    fn write_block_bytes(
        &mut self,
        block: Bytes,
        meta: &BlockMeta,
    ) -> impl Future<Output = HummockResult<()>> + Send;

    /// Finish writing the SST.
    fn finish(
        self,
        payload: SstableWriterPayload,
    ) -> impl Future<Output = HummockResult<Self::Output>> + Send;

    /// Get the length of data that has already been written.
    fn data_len(&self) -> usize;
}

pub enum SstableWriterPayload {
    V2(SstableMeta),
    V3(Bytes),
}

/// Append SST data to a buffer. Used for tests and benchmarks.
pub struct InMemWriter {
    buf: Vec<u8>,
}

impl InMemWriter {
    pub fn new(capacity: usize) -> Self {
        Self {
            buf: Vec::with_capacity(capacity),
        }
    }
}

impl From<&SstableBuilderOptions> for InMemWriter {
    fn from(options: &SstableBuilderOptions) -> Self {
        Self::new(options.capacity + options.block_capacity)
    }
}

impl SstableWriter for InMemWriter {
    type Output = Bytes;

    fn write_block(
        &mut self,
        block: &[u8],
        _meta: &BlockMeta,
    ) -> impl Future<Output = HummockResult<()>> + Send {
        self.buf.extend_from_slice(block);
        ready(Ok(()))
    }

    fn write_block_bytes(
        &mut self,
        block: Bytes,
        _meta: &BlockMeta,
    ) -> impl Future<Output = HummockResult<()>> + Send {
        self.buf.extend_from_slice(&block);
        ready(Ok(()))
    }

    async fn finish(mut self, payload: SstableWriterPayload) -> HummockResult<Self::Output> {
        match payload {
            SstableWriterPayload::V2(meta) => meta.encode_to(&mut self.buf),
            SstableWriterPayload::V3(metadata) => self.buf.extend_from_slice(&metadata),
        }
        Ok(Bytes::from(self.buf))
    }

    fn data_len(&self) -> usize {
        self.buf.len()
    }
}

pub struct SstableWriterOptions {
    /// Total length of SST data.
    pub capacity_hint: Option<usize>,
    pub tracker: Option<MemoryTracker>,
    pub policy: CachePolicy,
}

impl Default for SstableWriterOptions {
    fn default() -> Self {
        Self {
            capacity_hint: None,
            tracker: None,
            policy: CachePolicy::NotFill,
        }
    }
}
#[async_trait::async_trait]
pub trait SstableWriterFactory: Send {
    type Writer: SstableWriter<Output = UploadJoinHandle>;

    async fn create_sst_writer(
        &mut self,
        object_id: impl Into<HummockSstableObjectId> + Send,
        options: SstableWriterOptions,
    ) -> HummockResult<Self::Writer>;
}

pub struct BatchSstableWriterFactory {
    sstable_store: SstableStoreRef,
}

impl BatchSstableWriterFactory {
    pub fn new(sstable_store: SstableStoreRef) -> Self {
        BatchSstableWriterFactory { sstable_store }
    }
}

#[async_trait::async_trait]
impl SstableWriterFactory for BatchSstableWriterFactory {
    type Writer = BatchUploadWriter;

    async fn create_sst_writer(
        &mut self,
        object_id: impl Into<HummockSstableObjectId> + Send,
        options: SstableWriterOptions,
    ) -> HummockResult<Self::Writer> {
        Ok(BatchUploadWriter::new(
            object_id,
            self.sstable_store.clone(),
            options,
        ))
    }
}

/// Buffer SST data and upload it as a whole on `finish`.
/// The upload is finished when the returned `JoinHandle` is joined.
pub struct BatchUploadWriter {
    object_id: HummockSstableObjectId,
    sstable_store: SstableStoreRef,
    policy: CachePolicy,
    buf: Vec<u8>,
    block_info: Vec<Block>,
    tracker: Option<MemoryTracker>,
}

impl BatchUploadWriter {
    pub fn new(
        object_id: impl Into<HummockSstableObjectId>,
        sstable_store: Arc<SstableStore>,
        options: SstableWriterOptions,
    ) -> Self {
        Self {
            object_id: object_id.into(),
            sstable_store,
            policy: options.policy,
            buf: Vec::with_capacity(options.capacity_hint.unwrap_or(0)),
            block_info: Vec::new(),
            tracker: options.tracker,
        }
    }

    fn cache_block(&mut self, block: Bytes, meta: &BlockMeta) -> HummockResult<()> {
        self.block_info
            .push(Block::decode(block, meta.uncompressed_size as usize)?);
        Ok(())
    }
}

// Block writes only buffer data, so they return ready futures. An `async` body would capture
// `&mut self`, and rustc would have to prove `SstableStore: Sync` again for every such future.
impl SstableWriter for BatchUploadWriter {
    type Output = JoinHandle<HummockResult<()>>;

    fn write_block(
        &mut self,
        block: &[u8],
        meta: &BlockMeta,
    ) -> impl Future<Output = HummockResult<()>> + Send {
        self.buf.extend_from_slice(block);
        let result = if let CachePolicy::Fill(_) = self.policy {
            self.cache_block(Bytes::from(block.to_vec()), meta)
        } else {
            Ok(())
        };
        ready(result)
    }

    fn write_block_bytes(
        &mut self,
        block: Bytes,
        meta: &BlockMeta,
    ) -> impl Future<Output = HummockResult<()>> + Send {
        self.buf.extend_from_slice(&block);
        let result = if let CachePolicy::Fill(_) = self.policy {
            self.cache_block(block, meta)
        } else {
            Ok(())
        };
        ready(result)
    }

    async fn finish(mut self, payload: SstableWriterPayload) -> HummockResult<Self::Output> {
        fail_point!("data_upload_err");
        let join_handle = tokio::spawn(async move {
            let meta = match payload {
                SstableWriterPayload::V2(meta) => {
                    meta.encode_to(&mut self.buf);
                    Some(meta)
                }
                SstableWriterPayload::V3(metadata) => {
                    self.buf.extend_from_slice(&metadata);
                    None
                }
            };
            let data = Bytes::from(self.buf);
            let _tracker = self.tracker.map(|mut t| {
                if !t.try_increase_memory(data.capacity() as u64) {
                    tracing::debug!("failed to allocate increase memory for data file, sst object id: {}, file size: {}",
                                    self.object_id, data.capacity());
                }
                t
            });

            // Upload data to object store.
            self.sstable_store
                .clone()
                .put_sst_data(self.object_id, data)
                .await?;
            if let Some(meta) = meta {
                self.sstable_store.insert_meta_cache(self.object_id, meta);
            }

            // Only update recent filter with sst obj id is okay here, for l0 is only filter by sst obj id with recent filter.
            self.sstable_store
                .recent_filter()
                .insert((self.object_id, usize::MAX));

            // Add block cache.
            if let CachePolicy::Fill(hint) = self.policy {
                // The `block_info` may be empty when there is only range-tombstones, because we
                //  store them in meta-block.
                for (block_idx, block) in self.block_info.into_iter().enumerate() {
                    self.sstable_store.block_cache().insert_with_properties(
                        SstableBlockIndex {
                            sst_id: self.object_id,
                            block_idx: block_idx as _,
                        },
                        Box::new(block),
                        HybridCacheProperties::default().with_hint(hint),
                    );
                }
            }
            Ok(())
        });
        Ok(join_handle)
    }

    fn data_len(&self) -> usize {
        self.buf.len()
    }
}

pub struct StreamingUploadWriter {
    object_id: HummockSstableObjectId,
    sstable_store: SstableStoreRef,
    policy: CachePolicy,
    /// Data are uploaded block by block, except for the size footer.
    object_uploader: ObjectStreamingUploader,
    /// Compressed blocks to refill block or meta cache. Keep the uncompressed capacity for decode.
    blocks: Vec<Block>,
    data_len: usize,
    tracker: Option<MemoryTracker>,
}

impl StreamingUploadWriter {
    pub fn new(
        object_id: HummockSstableObjectId,
        sstable_store: SstableStoreRef,
        object_uploader: ObjectStreamingUploader,
        options: SstableWriterOptions,
    ) -> Self {
        Self {
            object_id,
            sstable_store,
            policy: options.policy,
            object_uploader,
            blocks: Vec::new(),
            data_len: 0,
            tracker: options.tracker,
        }
    }

    /// Returns the upload future directly instead of wrapping it in an `async` body, so the
    /// future only borrows the uploader and does not capture `&mut self`. The upload future is
    /// boxed so that it does not inflate the futures of the SST builders that await it.
    fn upload_block(
        &mut self,
        block: Bytes,
        meta: &BlockMeta,
    ) -> impl Future<Output = HummockResult<()>> + Send {
        self.data_len += block.len();
        if let CachePolicy::Fill(_) = self.policy {
            match Block::decode(block.clone(), meta.uncompressed_size as usize) {
                Ok(decoded) => self.blocks.push(decoded),
                Err(e) => return Either::Left(ready(Err(e))),
            }
        }
        Either::Right(Box::pin(self.object_uploader.write_bytes(block).err_into()))
    }
}

impl SstableWriter for StreamingUploadWriter {
    type Output = JoinHandle<HummockResult<()>>;

    fn write_block(
        &mut self,
        block_data: &[u8],
        meta: &BlockMeta,
    ) -> impl Future<Output = HummockResult<()>> + Send {
        self.upload_block(Bytes::from(block_data.to_vec()), meta)
    }

    fn write_block_bytes(
        &mut self,
        block: Bytes,
        meta: &BlockMeta,
    ) -> impl Future<Output = HummockResult<()>> + Send {
        self.upload_block(block, meta)
    }

    async fn finish(mut self, payload: SstableWriterPayload) -> HummockResult<UploadJoinHandle> {
        let (metadata, meta) = match payload {
            SstableWriterPayload::V2(meta) => (Bytes::from(meta.encode_to_bytes()), Some(meta)),
            SstableWriterPayload::V3(metadata) => (metadata, None),
        };

        self.object_uploader.write_bytes(metadata).await?;
        let join_handle = tokio::spawn(async move {
            let uploader_memory_usage = self.object_uploader.get_memory_usage();
            let _tracker = self.tracker.map(|mut t| {
                    if !t.try_increase_memory(uploader_memory_usage) {
                        tracing::debug!("failed to allocate increase memory for data file, sst object id: {}, file size: {}",
                                        self.object_id, uploader_memory_usage);
                    }
                    t
                });

            if let Some(meta) = meta.as_ref() {
                assert!(!meta.block_metas.is_empty());
            }
            // Upload data to object store.
            self.object_uploader.finish().await?;
            // Add meta cache.
            if let Some(meta) = meta {
                self.sstable_store.insert_meta_cache(self.object_id, meta);
            }

            // Add block cache.
            if let CachePolicy::Fill(hint) = self.policy
                && !self.blocks.is_empty()
            {
                for (block_idx, block) in self.blocks.into_iter().enumerate() {
                    self.sstable_store.block_cache().insert_with_properties(
                        SstableBlockIndex {
                            sst_id: self.object_id,
                            block_idx: block_idx as _,
                        },
                        Box::new(block),
                        HybridCacheProperties::default().with_hint(hint),
                    );
                }
            }
            Ok(())
        });
        Ok(join_handle)
    }

    fn data_len(&self) -> usize {
        self.data_len
    }
}

pub struct StreamingSstableWriterFactory {
    sstable_store: SstableStoreRef,
}

impl StreamingSstableWriterFactory {
    pub fn new(sstable_store: SstableStoreRef) -> Self {
        StreamingSstableWriterFactory { sstable_store }
    }
}

#[async_trait::async_trait]
impl SstableWriterFactory for StreamingSstableWriterFactory {
    type Writer = StreamingUploadWriter;

    async fn create_sst_writer(
        &mut self,
        object_id: impl Into<HummockSstableObjectId> + Send,
        options: SstableWriterOptions,
    ) -> HummockResult<Self::Writer> {
        let object_id = object_id.into();
        let path = self.sstable_store.get_sst_data_path(object_id);
        let uploader = self.sstable_store.create_streaming_uploader(&path).await?;
        Ok(StreamingUploadWriter::new(
            object_id,
            self.sstable_store.clone(),
            uploader,
            options,
        ))
    }
}

#[cfg(test)]
mod tests {

    use bytes::Bytes;
    use rand::{Rng, SeedableRng};
    use risingwave_common::util::iter_util::ZipEqFast;

    use crate::hummock::sstable::VERSION;
    use crate::hummock::{
        BlockMeta, InMemWriter, SstableMeta, SstableWriter, SstableWriterPayload,
    };

    fn get_sst() -> (Bytes, Vec<Bytes>, SstableMeta) {
        let mut rng = rand::rngs::StdRng::seed_from_u64(0);
        let mut buffer: Vec<u8> = vec![0; 5000];
        rng.fill(&mut buffer[..]);
        buffer.extend((5_u32).to_le_bytes());
        let data = Bytes::from(buffer);

        let mut blocks = Vec::with_capacity(5);
        let mut block_metas = Vec::with_capacity(5);
        for i in 0..5 {
            block_metas.push(BlockMeta {
                smallest_key: Vec::new(),
                len: 1000,
                offset: i * 1000,
                ..Default::default()
            });
            blocks.push(data.slice((i * 1000) as usize..((i + 1) * 1000) as usize));
        }
        #[expect(deprecated)]
        let meta = SstableMeta {
            block_metas,
            bloom_filter: vec![],
            estimated_size: 0,
            key_count: 0,
            smallest_key: Vec::new(),
            largest_key: Vec::new(),
            meta_offset: data.len() as u64,
            monotonic_tombstone_events: vec![],
            version: VERSION,
        };

        (data, blocks, meta)
    }

    #[tokio::test]
    async fn test_in_mem_writer() {
        let (data, blocks, meta) = get_sst();
        let mut writer = Box::new(InMemWriter::new(0));
        for (block, meta) in blocks.iter().zip_eq_fast(meta.block_metas.iter()) {
            writer.write_block(&block[..], meta).await.unwrap();
        }

        let meta_offset = meta.meta_offset as usize;
        let data_end = writer.data_len();
        let output_data = writer
            .finish(SstableWriterPayload::V2(meta.clone()))
            .await
            .unwrap();
        assert_eq!(output_data.slice(0..meta_offset), data);
        assert_eq!(SstableMeta::decode(&output_data[data_end..]).unwrap(), meta);
    }
}
