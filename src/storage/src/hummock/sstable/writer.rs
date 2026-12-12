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

use super::format::SstableWriterFormat;
pub use super::format::write::SstableWriteTail;
use super::multi_builder::UploadJoinHandle;
use super::{Block, BlockMeta};
use crate::hummock::utils::MemoryTracker;
use crate::hummock::{
    CachePolicy, HummockResult, RecentFilterTrait, SstableBlockIndex, SstableBuilderOptions,
    SstableStore, SstableStoreRef,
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

    /// Append the format's metadata tail and finish writing the SST.
    /// Upload writers reuse the metadata to populate the cache after the object is committed.
    fn finish(
        self,
        tail: SstableWriteTail,
    ) -> impl Future<Output = HummockResult<Self::Output>> + Send;

    fn format_selection(&self) -> Option<SstableWriterFormat> {
        None
    }

    /// Get the length of data that has already been written.
    fn data_len(&self) -> usize;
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
    type Output = (Bytes, SstableWriteTail);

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

    async fn finish(mut self, tail: SstableWriteTail) -> HummockResult<Self::Output> {
        tail.append_to(&mut self.buf);
        Ok((Bytes::from(self.buf), tail))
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

    async fn finish(mut self, tail: SstableWriteTail) -> HummockResult<Self::Output> {
        fail_point!("data_upload_err");
        let join_handle = tokio::spawn(async move {
            tail.append_to(&mut self.buf);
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
            tail.publish_cache(&self.sstable_store, self.object_id);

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

    fn format_selection(&self) -> Option<SstableWriterFormat> {
        self.sstable_store.formats().writer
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

    async fn finish(mut self, tail: SstableWriteTail) -> HummockResult<UploadJoinHandle> {
        let metadata = tail.encode();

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

            // Upload data to object store.
            tail.validate_streaming();
            self.object_uploader.finish().await?;
            tail.publish_cache(&self.sstable_store, self.object_id);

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

    fn format_selection(&self) -> Option<SstableWriterFormat> {
        self.sstable_store.formats().writer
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

    use crate::hummock::{BlockMeta, InMemWriter, SstableMeta, SstableWriteTail, SstableWriter};

    fn get_sst() -> (Bytes, Vec<Bytes>, SstableMeta) {
        let mut rng = rand::rngs::StdRng::seed_from_u64(0);
        let mut buffer: Vec<u8> = vec![0; 5000];
        rng.fill(&mut buffer[..]);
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
        let meta = SstableMeta::new(
            block_metas,
            Vec::new(),
            0,
            Vec::new(),
            Vec::new(),
            data.len() as u64,
        );

        (data, blocks, meta)
    }

    #[tokio::test]
    async fn test_in_mem_writer() {
        use bytes::BufMut;

        let (data, blocks, meta) = get_sst();
        let mut writer = Box::new(InMemWriter::new(0));
        for (block, meta) in blocks.iter().zip_eq_fast(meta.block_metas.iter()) {
            writer.write_block(&block[..], meta).await.unwrap();
        }

        let meta_offset = meta.meta_offset as usize;
        let (output_data, tail) = writer
            .finish(SstableWriteTail::from_full_meta(meta))
            .await
            .unwrap();
        let meta = tail.into_full_meta().unwrap();
        assert_eq!(output_data.slice(0..meta_offset), data);
        assert_eq!(
            &output_data[meta_offset..meta_offset + 4],
            &5_u32.to_le_bytes()
        );
        assert_eq!(output_data.len(), meta.estimated_size as usize);

        // Independent V2 layout oracle for the fixed blocks in get_sst.
        let mut expected = data.to_vec();
        expected.put_u32_le(5);
        for index in 0..5 {
            expected.put_u32_le(index * 1000);
            expected.put_u32_le(1000);
            for _ in 0..4 {
                expected.put_u32_le(0);
            }
        }
        expected.put_u32_le(0); // filter length
        expected.put_u32_le(5172); // file size
        for _ in 0..4 {
            expected.put_u32_le(0); // key count, smallest/largest key lengths, range deletes
        }
        expected.put_u64_le(5000);
        let checksum = crate::hummock::xxhash64_checksum(&expected[5000..]);
        expected.put_u64_le(checksum);
        expected.put_u32_le(2);
        expected.put_u32_le(0x5785ab73);
        assert_eq!(&output_data[..], &expected[..]);
    }
}
