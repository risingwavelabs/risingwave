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
use super::{Block, BlockMeta, BuiltBlock};
use crate::hummock::utils::MemoryTracker;
use crate::hummock::{
    CachePolicy, HummockResult, RecentFilterTrait, SstableBlockIndex, SstableBuilderOptions,
    SstableMeta, SstableStore, SstableStoreRef,
};

/// A consumer of SST data.
pub trait SstableWriter: Send {
    type Output;

    /// Write a freshly built SST block. Cache preparation is handled by the block module.
    fn write_block(
        &mut self,
        block: BuiltBlock<'_>,
        meta: &BlockMeta,
    ) -> impl Future<Output = HummockResult<()>> + Send;

    /// Write an encoded block without a builder origin guarantee. Cache filling uses checked
    /// decoding, including checksum verification.
    fn write_block_bytes(
        &mut self,
        block: Bytes,
        meta: &BlockMeta,
    ) -> impl Future<Output = HummockResult<()>> + Send;

    /// Finish writing the SST.
    fn finish(self, meta: SstableMeta) -> impl Future<Output = HummockResult<Self::Output>> + Send;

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
    type Output = (Bytes, SstableMeta);

    fn write_block(
        &mut self,
        block: BuiltBlock<'_>,
        _meta: &BlockMeta,
    ) -> impl Future<Output = HummockResult<()>> + Send {
        self.buf.extend_from_slice(block.as_bytes());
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

    async fn finish(mut self, meta: SstableMeta) -> HummockResult<Self::Output> {
        meta.encode_to(&mut self.buf);
        Ok((Bytes::from(self.buf), meta))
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
        block: BuiltBlock<'_>,
        _meta: &BlockMeta,
    ) -> impl Future<Output = HummockResult<()>> + Send {
        self.buf.extend_from_slice(block.as_bytes());
        let result = if let CachePolicy::Fill(_) = self.policy {
            block
                .into_upload_and_decoded()
                .map(|(_, block)| self.block_info.push(block))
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

    async fn finish(mut self, meta: SstableMeta) -> HummockResult<Self::Output> {
        fail_point!("data_upload_err");
        let join_handle = tokio::spawn(async move {
            meta.encode_to(&mut self.buf);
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
            self.sstable_store.insert_meta_cache(self.object_id, meta);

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
        block: BuiltBlock<'_>,
        _meta: &BlockMeta,
    ) -> impl Future<Output = HummockResult<()>> + Send {
        self.data_len += block.as_bytes().len();
        let block_data = if let CachePolicy::Fill(_) = self.policy {
            match block.into_upload_and_decoded() {
                Ok((encoded, block)) => {
                    self.blocks.push(block);
                    encoded
                }
                Err(err) => return Either::Left(ready(Err(err))),
            }
        } else {
            block.into_bytes()
        };
        Either::Right(Box::pin(
            self.object_uploader.write_bytes(block_data).err_into(),
        ))
    }

    fn write_block_bytes(
        &mut self,
        block: Bytes,
        meta: &BlockMeta,
    ) -> impl Future<Output = HummockResult<()>> + Send {
        self.upload_block(block, meta)
    }

    async fn finish(mut self, meta: SstableMeta) -> HummockResult<UploadJoinHandle> {
        let metadata = Bytes::from(meta.encode_to_bytes());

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

            assert!(!meta.block_metas.is_empty());

            // Upload data to object store.
            self.object_uploader.finish().await?;
            // Add meta cache.
            self.sstable_store.insert_meta_cache(self.object_id, meta);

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
    use risingwave_common::catalog::TableId;
    use risingwave_common::util::epoch::test_epoch;
    use risingwave_common::util::iter_util::ZipEqFast;
    use risingwave_hummock_sdk::key::FullKey;

    use super::*;
    use crate::hummock::iterator::test_utils::mock_sstable_store;
    use crate::hummock::sstable::VERSION;
    use crate::hummock::{
        BlockBuilder, BlockBuilderOptions, BlockMeta, CompressionAlgorithm, InMemWriter,
        SstableMeta, SstableWriter,
    };

    async fn check_upload_writer<W: SstableWriter<Output = UploadJoinHandle>>(
        mut writer: W,
        store: SstableStoreRef,
        policy: CachePolicy,
        compression_algorithm: CompressionAlgorithm,
    ) {
        let object_id = 1.into();
        let mut builder = BlockBuilder::new(BlockBuilderOptions {
            compression_algorithm,
            ..Default::default()
        });
        let mut expected_data = Vec::new();
        let mut expected_blocks = Vec::new();
        let mut block_metas = Vec::new();
        for block_index in 0..3 {
            builder.add_for_test(
                FullKey::for_test(TableId::new(1), b"key".as_slice(), test_epoch(1)),
                &vec![block_index as u8; 4096],
            );
            let uncompressed_size = builder.uncompressed_block_size();
            let block = builder.build();
            let encoded = block.as_bytes();
            let meta = BlockMeta {
                offset: expected_data.len() as u32,
                len: encoded.len() as u32,
                uncompressed_size: uncompressed_size as u32,
                ..Default::default()
            };
            expected_data.extend_from_slice(encoded);
            expected_blocks.push(Bytes::copy_from_slice(
                Block::decode(Bytes::copy_from_slice(encoded), uncompressed_size)
                    .unwrap()
                    .raw(),
            ));
            match block_index {
                0 => writer.write_block(block, &meta).await.unwrap(),
                1 => writer
                    .write_block_bytes(Bytes::copy_from_slice(encoded), &meta)
                    .await
                    .unwrap(),
                _ => writer.write_block(block, &meta).await.unwrap(),
            }
            block_metas.push(meta);
            builder.clear();
        }
        assert_eq!(writer.data_len(), expected_data.len());
        for block_idx in 0..3 {
            assert!(!store.block_cache().contains(&SstableBlockIndex {
                sst_id: object_id,
                block_idx,
            }));
        }
        let meta = SstableMeta {
            block_metas,
            meta_offset: expected_data.len() as u64,
            version: VERSION,
            ..Default::default()
        };
        meta.encode_to(&mut expected_data);
        writer
            .finish(meta.clone())
            .await
            .unwrap()
            .await
            .unwrap()
            .unwrap();
        let uploaded = store
            .store()
            .read(&store.get_sst_data_path(object_id), ..)
            .await
            .unwrap();
        assert_eq!(&uploaded[..], expected_data);
        for (block_idx, (expected, meta)) in expected_blocks
            .iter()
            .zip_eq_fast(meta.block_metas.iter())
            .enumerate()
        {
            let cached = store
                .block_cache()
                .get(&SstableBlockIndex {
                    sst_id: object_id,
                    block_idx: block_idx as _,
                })
                .await
                .unwrap();
            assert_eq!(cached.is_some(), matches!(policy, CachePolicy::Fill(_)));
            if let Some(cached) = cached {
                assert_eq!(cached.raw(), &expected[..]);
            }
            let start = meta.offset as usize;
            let decoded = Block::decode(
                uploaded.slice(start..start + meta.len as usize),
                meta.uncompressed_size as usize,
            )
            .unwrap();
            assert_eq!(decoded.raw(), &expected[..]);
        }
    }

    #[tokio::test]
    async fn test_upload_writer_cache_fill() {
        for compression_algorithm in [
            CompressionAlgorithm::None,
            CompressionAlgorithm::Lz4,
            CompressionAlgorithm::Zstd,
        ] {
            for policy in [CachePolicy::Fill(foyer::Hint::Normal), CachePolicy::NotFill] {
                let store = mock_sstable_store().await;
                let writer = BatchUploadWriter::new(
                    1,
                    store.clone(),
                    SstableWriterOptions {
                        policy,
                        ..Default::default()
                    },
                );
                check_upload_writer(writer, store, policy, compression_algorithm).await;

                let store = mock_sstable_store().await;
                let mut factory = StreamingSstableWriterFactory::new(store.clone());
                let writer = factory
                    .create_sst_writer(
                        1,
                        SstableWriterOptions {
                            policy,
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                check_upload_writer(writer, store, policy, compression_algorithm).await;
            }
        }
    }

    #[tokio::test]
    async fn test_raw_cache_fill_verifies_checksum() {
        async fn rejects_corrupt_block(
            mut writer: impl SstableWriter,
            store: SstableStoreRef,
            encoded: Bytes,
            meta: &BlockMeta,
        ) {
            assert!(writer.write_block_bytes(encoded, meta).await.is_err());
            assert!(!store.block_cache().contains(&SstableBlockIndex {
                sst_id: 1.into(),
                block_idx: 0,
            }));
        }

        for compression_algorithm in [
            CompressionAlgorithm::None,
            CompressionAlgorithm::Lz4,
            CompressionAlgorithm::Zstd,
        ] {
            let mut builder = BlockBuilder::new(BlockBuilderOptions {
                compression_algorithm,
                ..Default::default()
            });
            builder.add_for_test(
                FullKey::for_test(TableId::new(1), b"key".as_slice(), test_epoch(1)),
                b"value",
            );
            let uncompressed_size = builder.uncompressed_block_size() as u32;
            let mut encoded = builder.build().as_bytes().to_vec();
            *encoded.last_mut().unwrap() ^= 1;
            let encoded = Bytes::from(encoded);
            let meta = BlockMeta {
                len: encoded.len() as u32,
                uncompressed_size,
                ..Default::default()
            };
            let options = || SstableWriterOptions {
                policy: CachePolicy::Fill(foyer::Hint::Normal),
                ..Default::default()
            };
            let store = mock_sstable_store().await;
            let writer = BatchUploadWriter::new(1, store.clone(), options());
            rejects_corrupt_block(writer, store, encoded.clone(), &meta).await;
            let store = mock_sstable_store().await;
            let writer = StreamingSstableWriterFactory::new(store.clone())
                .create_sst_writer(1, options())
                .await
                .unwrap();
            rejects_corrupt_block(writer, store, encoded, &meta).await;
        }
    }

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
            writer.write_block_bytes(block.clone(), meta).await.unwrap();
        }

        let meta_offset = meta.meta_offset as usize;
        let (output_data, _) = writer.finish(meta).await.unwrap();
        assert_eq!(output_data.slice(0..meta_offset), data);
    }
}
