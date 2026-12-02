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

//! Compare cache warming with the real SST builder and streaming uploader against an in-memory
//! object store. Run each mode in a separate process so peak RSS is comparable:
//!
//! `RW_FLUSH_CACHE_MODE=reuse cargo bench -p risingwave_storage --features test --bench bench_flush_block_cache`
//!
//! Modes: reuse, decode (old cache path), not-fill. `RW_FLUSH_CACHE_COMPRESSION` accepts none,
//! lz4, zstd. The default is none, matching L0 flush. `RW_FLUSH_CACHE_ITERATIONS` defaults to 10.
//! The first iteration is warmup.
//! CPU includes all process threads; peak RSS includes input, cache and the in-memory object
//! store. This measures SST construction/upload/cache warming, not S3 or the full flush scheduler.
//! Use the same jemalloc selection as the production binaries.

use std::time::Instant;

use bytes::Bytes;
use rand::{Rng, SeedableRng};
use risingwave_common::catalog::TableId;
use risingwave_common::hash::VirtualNode;
use risingwave_common::util::epoch::test_epoch;
use risingwave_hummock_sdk::key::FullKey;
use risingwave_storage::compaction_catalog_manager::CompactionCatalogAgent;
use risingwave_storage::hummock::iterator::test_utils::mock_sstable_store;
use risingwave_storage::hummock::value::HummockValue;
use risingwave_storage::hummock::{
    BlockHolder, BlockIterator, BlockMeta, BuiltBlock, CachePolicy, CompressionAlgorithm,
    HummockResult, NoneFilterBuilder, SstableBlockIndex, SstableBuilder, SstableBuilderOptions,
    SstableMeta, SstableWriter, SstableWriterFactory, SstableWriterOptions,
    StreamingSstableWriterFactory, StreamingUploadWriter,
};
use risingwave_storage::monitor::StoreLocalStatistic;

risingwave_common::enable_jemalloc!();

struct CacheWarmWriter {
    inner: StreamingUploadWriter,
    reuse: bool,
}

#[async_trait::async_trait]
impl SstableWriter for CacheWarmWriter {
    type Output = <StreamingUploadWriter as SstableWriter>::Output;

    async fn write_block(&mut self, block: BuiltBlock<'_>, meta: &BlockMeta) -> HummockResult<()> {
        if self.reuse {
            self.inner.write_block(block, meta).await
        } else {
            self.inner.write_block_bytes(block.into_bytes(), meta).await
        }
    }

    async fn write_block_bytes(&mut self, block: Bytes, meta: &BlockMeta) -> HummockResult<()> {
        self.inner.write_block_bytes(block, meta).await
    }

    async fn finish(self, meta: SstableMeta) -> HummockResult<Self::Output> {
        self.inner.finish(meta).await
    }

    fn data_len(&self) -> usize {
        self.inner.data_len()
    }
}

fn usage() -> libc::rusage {
    let mut usage = std::mem::MaybeUninit::uninit();
    // SAFETY: getrusage initializes the provided rusage on success.
    unsafe {
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()), 0);
        usage.assume_init()
    }
}

fn cpu_ms(usage: &libc::rusage) -> f64 {
    (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) as f64 * 1000.0
        + (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) as f64 / 1000.0
}

fn main() {
    let mode = std::env::var("RW_FLUSH_CACHE_MODE").unwrap_or_else(|_| "reuse".into());
    assert!(matches!(mode.as_str(), "reuse" | "decode" | "not-fill"));
    let compression = std::env::var("RW_FLUSH_CACHE_COMPRESSION").unwrap_or_else(|_| "none".into());
    let compression_algorithm = match compression.as_str() {
        "none" => CompressionAlgorithm::None,
        "lz4" => CompressionAlgorithm::Lz4,
        "zstd" => CompressionAlgorithm::Zstd,
        _ => panic!("unknown compression"),
    };
    let smoke = std::env::args().any(|arg| arg == "--test");
    let count = if smoke { 128 } else { 16 * 1024 };
    let iterations = if smoke {
        1
    } else {
        std::env::var("RW_FLUSH_CACHE_ITERATIONS")
            .map(|s| s.parse::<usize>().unwrap())
            .unwrap_or(10)
    };
    let keys: Vec<_> = (0..count)
        .map(|i| {
            let mut key = VirtualNode::ZERO.to_be_bytes().to_vec();
            key.extend_from_slice(&(i as u64).to_be_bytes());
            FullKey::for_test(TableId::new(1), key, test_epoch(1))
        })
        .collect();
    // Eight repeated random payloads give compressible input without an all-zero shortcut.
    let mut rng = rand::rngs::StdRng::seed_from_u64(0);
    let values: Vec<_> = (0..8)
        .map(|_| {
            let mut value = vec![0; 1024];
            rng.fill(&mut value[..]);
            value
        })
        .collect();
    let options = SstableBuilderOptions {
        capacity: 32 << 20,
        block_capacity: 64 << 10,
        compression_algorithm,
        ..Default::default()
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = mock_sstable_store().await;
        let catalog = CompactionCatalogAgent::for_test(vec![1]);
        let mut factory = StreamingSstableWriterFactory::new(store.clone());
        for iteration in 0..=iterations {
            store.clear_block_cache().await.unwrap();
            let writer = CacheWarmWriter {
                inner: factory
                    .create_sst_writer(
                        1,
                        SstableWriterOptions {
                            capacity_hint: Some(options.capacity),
                            policy: if mode == "not-fill" {
                                CachePolicy::NotFill
                            } else {
                                CachePolicy::Fill(foyer::Hint::Normal)
                            },
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap(),
                reuse: mode == "reuse",
            };
            let mut builder = SstableBuilder::new(
                1,
                writer,
                NoneFilterBuilder,
                options.clone(),
                catalog.clone(),
                None,
            );
            let before = usage();
            let started = Instant::now();
            for (i, key) in keys.iter().enumerate() {
                builder
                    .add(
                        key.to_ref(),
                        HummockValue::put(values[i % values.len()].as_slice()),
                    )
                    .await
                    .unwrap();
            }
            let output = builder.finish().await.unwrap();
            output.writer_output.await.unwrap().unwrap();
            let wall_ms = started.elapsed().as_secs_f64() * 1000.0;
            let cpu = cpu_ms(&usage()) - cpu_ms(&before);
            let cache_hit = store.block_cache().contains(&SstableBlockIndex {
                sst_id: 1.into(),
                block_idx: 0,
            });
            assert_eq!(cache_hit, mode != "not-fill");
            let started = Instant::now();
            let mut stats = StoreLocalStatistic::default();
            let sst = store
                .sstable(&output.sst_info.sst_info, &mut stats)
                .await
                .unwrap();
            let block: BlockHolder = store
                .get(&sst, 0, CachePolicy::NotFill, &mut stats)
                .await
                .unwrap();
            let mut iter = BlockIterator::new(block);
            iter.seek_to_first();
            assert_eq!(iter.key(), keys[0].to_ref());
            assert_eq!(
                HummockValue::from_slice(iter.value()).unwrap(),
                HummockValue::put(values[0].as_slice())
            );
            let first_read_us = started.elapsed().as_secs_f64() * 1e6;
            let peak = usage().ru_maxrss;
            if iteration > 0 {
                println!(
                    concat!(
                        "{{\"mode\":\"{}\",\"compression\":\"{}\",\"iteration\":{},\"rows\":{},",
                        "\"flush_cpu_ms\":{:.3},\"flush_wall_ms\":{:.3},\"first_read_us\":{:.3},",
                        "\"peak_rss_platform_units\":{},\"sst_bytes\":{}}}"
                    ),
                    mode,
                    compression,
                    iteration,
                    count,
                    cpu,
                    wall_ms,
                    first_read_us,
                    peak,
                    output.sst_info.sst_info.file_size,
                );
            }
        }
    });
}
