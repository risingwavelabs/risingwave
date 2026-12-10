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

//! Investigation harness (not a regular test): cold and warm query I/O through
//! [`super::objects::search`] over segments written by `risingwave_full_text`'s
//! `query_io_bench` (`FT_OUT`), with simulated object-store latency.
//!
//! Env: `FT_IN` (segment directory), `FT_RTT_MS` (25), `FT_MBPS` (80, per GET),
//! `FT_REPORT` (file the report is appended to), `FT_LABEL`. For a real object store:
//! `FT_OBJECT_STORE` (e.g. `s3://bucket`, latency then comes from the store), `FT_ID_BASE`
//! (object ids of the data set), `FT_SKIP_UPLOAD` (objects already uploaded), `FT_SKIP_CHECK`.
//! `FT_DC_DIR` puts a memory + disk cache keyed by object and byte range under every read;
//! warm queries then read from its disk tier (`FT_DC_MEM_MB`, `FT_DC_GIB`, `FT_DC_SUBMIT_MB`,
//! `FT_DC_BUFFER_MB`): once after `FT_DC_IDLE_MS` without disk I/O, and once more right after
//! `FT_DC_DRAIN_CMD` (if set) has used up the volume's burst allowance. `FT_DC_AFTER_FILL_CMD` runs
//! once the cold query's writes are done; `FT_DC_NOOP` keeps the cache in memory only.
//! `FT_QUERIES` limits the queries (comma-separated, tokens joined by spaces).

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use risingwave_common::config::ObjectStoreConfig;
use risingwave_full_text::add_hotcache;
use risingwave_hummock_sdk::full_text_index::{FullTextIndex, FullTextSegmentInfo};
use risingwave_hummock_sdk::{HummockObjectId, HummockRawObjectId};
use risingwave_object_store::object::object_metrics::ObjectStoreMetrics;
use risingwave_object_store::object::{
    InMemObjectStore, ObjectStore, ObjectStoreImpl, ObjectStoreRef, build_remote_object_store,
};

use super::objects::{open_segment, search, search_lazy, upload_deletion_vector};
use crate::hummock::iterator::test_utils::mock_sstable_store_with_object_store;
use crate::hummock::store::object_index_writer::ObjectIndexFileIdManagerRef;
use crate::hummock::{SstableStore, SstableStoreRef};

pub(crate) mod sim {
    use std::sync::atomic::Ordering::Relaxed;
    use std::sync::atomic::{AtomicU64, AtomicUsize};
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use parking_lot::Mutex;

    pub type RangeKey = (String, usize, usize);
    pub type RangeCache = foyer::HybridCache<RangeKey, Bytes>;
    pub static RANGE_CACHE: std::sync::OnceLock<RangeCache> = std::sync::OnceLock::new();
    pub static CACHE_LOOKUPS: AtomicU64 = AtomicU64::new(0);

    pub fn range_key(path: &str, range: &impl std::ops::RangeBounds<usize>) -> RangeKey {
        use std::ops::Bound::*;
        CACHE_LOOKUPS.fetch_add(1, Relaxed);
        let start = match range.start_bound() {
            Included(&s) => s,
            Excluded(&s) => s + 1,
            Unbounded => 0,
        };
        let end = match range.end_bound() {
            Included(&e) => e + 1,
            Excluded(&e) => e,
            Unbounded => usize::MAX,
        };
        (path.to_owned(), start, end)
    }

    /// (cache lookups, bytes read from the cache's disk tier).
    pub fn cache_snapshot() -> (u64, u64) {
        (
            CACHE_LOOKUPS.load(Relaxed),
            RANGE_CACHE
                .get()
                .map_or(0, |c| c.statistics().disk_read_bytes() as u64),
        )
    }

    pub static GETS: AtomicU64 = AtomicU64::new(0);
    pub static BYTES: AtomicU64 = AtomicU64::new(0);
    /// Simulated latency per GET (first byte) and transfer rate per GET; 0 disables.
    pub static RTT_US: AtomicU64 = AtomicU64::new(0);
    pub static BYTES_PER_SEC: AtomicU64 = AtomicU64::new(0);
    /// Transfer rate shared by all GETs (the node's network link); 0 disables.
    pub static LINK_BYTES_PER_SEC: AtomicU64 = AtomicU64::new(0);
    /// When the shared link has sent everything queued so far.
    static LINK_FREE_AT: Mutex<Option<Instant>> = Mutex::new(None);
    /// `search`'s concurrency without a limit (8 in the code).
    pub static TODAY_CONCURRENCY: AtomicUsize = AtomicUsize::new(8);
    /// (bytes, microseconds) of every GET, as measured around the object store read.
    static GET_LATENCY: Mutex<Vec<(usize, u64)>> = Mutex::new(Vec::new());

    pub async fn on_get(len: usize, elapsed: Duration) {
        GETS.fetch_add(1, Relaxed);
        BYTES.fetch_add(len as u64, Relaxed);
        GET_LATENCY.lock().push((len, elapsed.as_micros() as u64));
        let rtt = Duration::from_micros(RTT_US.load(Relaxed));
        let bw = BYTES_PER_SEC.load(Relaxed);
        let link = LINK_BYTES_PER_SEC.load(Relaxed);
        let now = Instant::now();
        let mut done = now + rtt;
        if bw > 0 {
            done += Duration::from_secs_f64(len as f64 / bw as f64);
        }
        if link > 0 {
            // A FIFO link: the body starts after the first byte and after earlier bodies.
            let mut free = LINK_FREE_AT.lock();
            let start = free.map_or(now + rtt, |free| free.max(now + rtt));
            let end = start + Duration::from_secs_f64(len as f64 / link as f64);
            *free = Some(end);
            done = done.max(end);
        }
        if done > now {
            tokio::time::sleep_until(done.into()).await;
        }
    }

    pub fn snapshot() -> (u64, u64) {
        (GETS.load(Relaxed), BYTES.load(Relaxed))
    }

    /// Latency percentiles of the GETs recorded since the last call, by size, and resets them.
    pub fn take_latency_summary() -> String {
        let lat = std::mem::take(&mut *GET_LATENCY.lock());
        let mut out = Vec::new();
        for (label, lo, hi) in [
            ("< 64 KiB", 0, 64 << 10),
            ("64 KiB - 1 MiB", 64 << 10, 1 << 20),
            (">= 1 MiB", 1 << 20, usize::MAX),
        ] {
            let mut v: Vec<u64> = lat
                .iter()
                .filter(|(bytes, _)| (lo..hi).contains(bytes))
                .map(|(_, us)| *us)
                .collect();
            if v.is_empty() {
                continue;
            }
            v.sort_unstable();
            let p = |q: f64| v[((v.len() - 1) as f64 * q) as usize] as f64 / 1000.0;
            out.push(format!(
                "{label}: n={} p50 {:.1} / p90 {:.1} / p99 {:.1} / max {:.1} ms",
                v.len(),
                p(0.5),
                p(0.9),
                p(0.99),
                p(1.0)
            ));
        }
        out.join("; ")
    }
}

pub(crate) const QUERIES: &[&[&str]] = &[
    &["q50"],
    &["q10"],
    &["q1"],
    &["q01"],
    &["q001"],
    &["q0001"],
    &["q00001"],
    &["q50", "q1"],
    &["q10", "q01"],
    &["w0"],
    &["w3e8"],
    &["w186a0"],
    &["absent"],
];

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn take_part(buf: &mut &[u8]) -> Bytes {
    let len = buf.get_u32_le() as usize;
    let part = Bytes::copy_from_slice(&buf[..len]);
    buf.advance(len);
    part
}

/// Reads the segments written by `risingwave_full_text`'s harness and returns the index over the
/// bundles as they are and over the same bundles with a hotcache. Uploads both unless
/// `FT_SKIP_UPLOAD` is set. Plain bundles get object ids from `FT_ID_BASE`, bundles with a hotcache
/// from `FT_ID_BASE + 1_000_000`, so several data sets can share a bucket.
async fn load_indexes(dir: &str, store: &SstableStoreRef) -> (FullTextIndex, FullTextIndex) {
    use futures::{StreamExt, stream};
    let base: u64 = env("FT_ID_BASE", 1_000_000);
    let mut plain = Vec::new();
    let mut lazy = Vec::new();
    let mut uploads = Vec::new();
    for i in 0.. {
        let Ok(bundle) = std::fs::read(format!("{dir}/seg_{i}.bundle")) else {
            break;
        };
        let meta = std::fs::read(format!("{dir}/seg_{i}.meta")).unwrap();
        let mut buf = &meta[..];
        let segment_meta = take_part(&mut buf);
        let min_key = take_part(&mut buf);
        let max_key = take_part(&mut buf);
        let num_docs = buf.get_u64_le();
        let bundle = Bytes::from(bundle);
        let (with_hot, tail_len) = add_hotcache(bundle.clone(), &segment_meta).unwrap();
        let object_id = HummockRawObjectId::new(base + i as u64).into();
        let lazy_id = HummockRawObjectId::new(base + 1_000_000 + i as u64).into();
        let mut lazy_meta = BytesMut::from(&segment_meta[..]);
        lazy_meta.put_u32_le(tail_len);
        let info = FullTextSegmentInfo {
            object_id,
            file_size: bundle.len() as u64,
            segment_meta,
            num_docs,
            epoch: 1,
            min_key,
            max_key,
            deletion_vector: None,
        };
        lazy.push(FullTextSegmentInfo {
            object_id: lazy_id,
            file_size: with_hot.len() as u64,
            segment_meta: lazy_meta.freeze(),
            ..info.clone()
        });
        plain.push(info);
        uploads.push((HummockObjectId::FullTextSegment(object_id), bundle));
        uploads.push((HummockObjectId::FullTextSegment(lazy_id), with_hot));
    }
    if std::env::var("FT_SKIP_UPLOAD").is_err() {
        stream::iter(uploads)
            .map(|(id, data)| async move {
                let path = store.get_object_data_path(id);
                store.store().upload(&path, data).await.unwrap();
            })
            .buffer_unordered(32)
            .collect::<Vec<_>>()
            .await;
    }
    let index = |segments| FullTextIndex {
        info: Default::default(),
        segments,
        pending_delete_files: vec![],
    };
    (index(plain), index(lazy))
}

pub(crate) async fn new_object_store() -> ObjectStoreRef {
    if let Ok(url) = std::env::var("FT_OBJECT_STORE") {
        return Arc::new(
            build_remote_object_store(
                &url,
                Arc::new(ObjectStoreMetrics::unused()),
                "full_text_query_io",
                Arc::new(ObjectStoreConfig::default()),
            )
            .await,
        );
    }
    Arc::new(ObjectStoreImpl::InMem(
        InMemObjectStore::for_test().monitored(
            Arc::new(ObjectStoreMetrics::unused()),
            Arc::new(ObjectStoreConfig::default()),
        ),
    ))
}

#[derive(Clone, Copy)]
pub(crate) struct Run {
    pub time: Duration,
    pub gets: u64,
    pub bytes: u64,
    pub results: usize,
    /// Reads answered by the range cache, and bytes it read from disk.
    pub cache_hits: u64,
    pub disk_bytes: u64,
}

impl Run {
    pub fn cell(&self) -> String {
        let mut cell = format!(
            "{:.0} ms / {} / {:.1}",
            self.time.as_secs_f64() * 1e3,
            self.gets,
            self.bytes as f64 / (1 << 20) as f64
        );
        if sim::RANGE_CACHE.get().is_some() {
            cell += &format!(
                " / {} / {:.1}",
                self.cache_hits,
                self.disk_bytes as f64 / (1 << 20) as f64
            );
        }
        cell
    }
}

pub(crate) async fn timed<F: Future<Output = usize>>(f: F) -> Run {
    settle().await;
    timed_with(f, |n| *n).await.0
}

async fn timed_keys<F: Future<Output = Vec<Bytes>>>(f: F) -> (Run, Vec<Bytes>) {
    settle().await;
    timed_with(f, Vec::len).await
}

async fn run_cmd(cmd: &str) {
    let cmd = cmd.to_owned();
    let status = tokio::task::spawn_blocking(move || {
        std::process::Command::new("sh")
            .arg("-c")
            .arg(&cmd)
            .status()
    })
    .await
    .unwrap()
    .unwrap();
    assert!(status.success(), "command failed");
}

/// Lets reads still in flight from an earlier query that stopped at its LIMIT finish first.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(300)).await;
}

async fn timed_with<T, F: Future<Output = T>>(f: F, len: impl Fn(&T) -> usize) -> (Run, T) {
    let (g0, b0) = sim::snapshot();
    let (l0, d0) = sim::cache_snapshot();
    let start = Instant::now();
    let out = f.await;
    let time = start.elapsed();
    let (g1, b1) = sim::snapshot();
    let (l1, d1) = sim::cache_snapshot();
    if std::env::var("FT_TRACE").is_ok() {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis();
        eprintln!(
            "TIMED start_ms={} end_ms={now} gets={} lookups={} disk_bytes={}",
            now - time.as_millis(),
            g1 - g0,
            l1 - l0,
            d1 - d0
        );
    }
    let run = Run {
        time,
        gets: g1 - g0,
        bytes: b1 - b0,
        results: len(&out),
        cache_hits: (l1 - l0).saturating_sub(g1 - g0),
        disk_bytes: d1 - d0,
    };
    (run, out)
}

/// The compute node's data file cache defaults (including its own runtime, on which foyer also runs
/// the fetches of missed entries), except that every fetched range is written on insertion and the
/// write buffers are large enough to take a whole cold query: entries that do not fit the queue
/// (`FT_DC_SUBMIT_MB`, node default 16) or the flush buffers (`FT_DC_BUFFER_MB`, node default 256)
/// while the disk is busy are dropped.
async fn build_range_cache(dir: &str) -> sim::RangeCache {
    use std::num::NonZeroUsize;

    use foyer::{
        BlockEngineConfig, DeviceBuilder, FifoPicker, FsDeviceBuilder, HybridCacheBuilder,
        HybridCachePolicy, IopsCounter, RecoverMode, Throttle,
    };
    const MB: usize = 1 << 20;
    let builder = HybridCacheBuilder::new()
        .with_name("full_text_range")
        .with_policy(HybridCachePolicy::WriteOnInsertion)
        .memory(env("FT_DC_MEM_MB", 64usize) * MB)
        .with_weighter(|k: &sim::RangeKey, v: &Bytes| k.0.len() + v.len())
        .storage()
        .with_spawner(
            tokio::runtime::Builder::new_multi_thread()
                .thread_name("full-text-range-cache")
                .enable_all()
                .build()
                .unwrap()
                .into(),
        );
    if std::env::var("FT_DC_NOOP").is_ok() {
        return builder.build().await.unwrap();
    }
    let throttle = Throttle::new()
        .with_iops_counter(IopsCounter::PerIoSize(
            NonZeroUsize::new(128 * 1024).unwrap(),
        ))
        .with_read_iops(100000)
        .with_write_iops(100000)
        .with_write_throughput(1024 * MB)
        .with_read_throughput(1024 * MB);
    let device = FsDeviceBuilder::new(dir)
        .with_capacity(env("FT_DC_GIB", 16usize) << 30)
        .with_throttle(throttle);
    #[cfg(target_os = "linux")]
    let device = device.with_direct(true);
    let engine = BlockEngineConfig::new(device.build().unwrap())
        .with_block_size(64 * MB)
        .with_indexer_shards(64)
        .with_flushers(4)
        .with_reclaimers(4)
        .with_buffer_pool_size(env("FT_DC_BUFFER_MB", 2048usize) * MB)
        .with_submit_queue_size_threshold(env("FT_DC_SUBMIT_MB", 4096usize) * MB)
        .with_clean_block_threshold(6)
        .with_recover_concurrency(8)
        .with_blob_index_size(16 * 1024)
        .with_eviction_pickers(vec![Box::new(FifoPicker::new(0.1))]);
    builder
        .with_engine_config(engine)
        .with_recover_mode(RecoverMode::None)
        .build()
        .await
        .unwrap()
}

pub(crate) fn set_latency() -> String {
    use std::sync::atomic::Ordering::Relaxed;
    let rtt_ms: f64 = env("FT_RTT_MS", 25.0);
    let mbps: f64 = env("FT_MBPS", 80.0);
    let link_mbps: f64 = env("FT_LINK_MBPS", 0.0);
    let today: usize = env("FT_TODAY_CONCURRENCY", 8);
    sim::RTT_US.store((rtt_ms * 1000.0) as u64, Relaxed);
    sim::BYTES_PER_SEC.store((mbps * (1 << 20) as f64) as u64, Relaxed);
    sim::LINK_BYTES_PER_SEC.store((link_mbps * (1 << 20) as f64) as u64, Relaxed);
    sim::TODAY_CONCURRENCY.store(today, Relaxed);
    let link = if link_mbps > 0.0 {
        format!(", all GETs share {link_mbps} MiB/s")
    } else {
        String::new()
    };
    format!(
        "simulated GET: {rtt_ms} ms + size / {mbps} MiB/s{link}; today's search concurrency {today}"
    )
}

pub(crate) fn report(text: &str) {
    println!("{text}");
    if let Ok(path) = std::env::var("FT_REPORT") {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        f.write_all(text.as_bytes()).unwrap();
    }
}

async fn fresh_store(object_store: &ObjectStoreRef) -> Arc<SstableStore> {
    mock_sstable_store_with_object_store(object_store.clone()).await
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Today,
    /// Range reads; the cache holds opened tails, fetched ranges are dropped after each query.
    Lazy,
    /// Range reads; fetched ranges are kept, like an unbounded block cache.
    LazyKeep,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Mode::Today => "today (whole bundles)",
            Mode::Lazy => "prototype: hotcache + range reads",
            Mode::LazyKeep => "prototype: hotcache + range reads, fetched ranges kept",
        }
    }
}

async fn run(
    mode: Mode,
    store: &SstableStoreRef,
    plain: &FullTextIndex,
    lazy: &FullTextIndex,
    tokens: &[String],
    limit: Option<usize>,
    concurrency: usize,
) -> Vec<Bytes> {
    match mode {
        Mode::Today => search(store, plain, tokens.to_vec(), limit).await.unwrap(),
        Mode::Lazy | Mode::LazyKeep => search_lazy(
            store,
            lazy,
            tokens.to_vec(),
            limit,
            concurrency,
            mode == Mode::LazyKeep,
        )
        .await
        .unwrap(),
    }
}

fn cache_mib(store: &SstableStore) -> f64 {
    (store.full_text_segment_cache.usage() + store.full_text_lazy_segment_cache.usage()) as f64
        / (1 << 20) as f64
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore]
async fn query_io_e2e() {
    let dir = std::env::var("FT_IN").unwrap();
    let label = std::env::var("FT_LABEL").unwrap_or_default();
    let concurrency: usize = env("FT_CONCURRENCY", 8);
    let modes: Vec<Mode> = std::env::var("FT_MODES")
        .unwrap_or_else(|_| "today,lazy,keep".to_owned())
        .split(',')
        .map(|m| match m {
            "today" => Mode::Today,
            "lazy" => Mode::Lazy,
            "keep" => Mode::LazyKeep,
            other => panic!("unknown mode {other}"),
        })
        .collect();
    let object_store = new_object_store().await;
    let idle_ms: u64 = env("FT_DC_IDLE_MS", 2000);
    let drain = std::env::var("FT_DC_DRAIN_CMD").ok();
    let after_fill = std::env::var("FT_DC_AFTER_FILL_CMD").ok();
    let cache_desc = match std::env::var("FT_DC_DIR") {
        Ok(dir) => {
            let cache = build_range_cache(&dir).await;
            assert!(sim::RANGE_CACHE.set(cache).is_ok());
            format!(
                "Range cache on {dir}: memory {} MiB, flush buffers {} MiB, submit queue {} MiB, \
                 cleared before each cold query. Warm queries run after the disk writes finish, \
                 with the memory tier dropped and `{}` run: `warm` after {idle_ms} ms without \
                 disk I/O, `warm, disk busy` right after `{}`. Cells add reads answered by the \
                 cache / MiB read from its disk tier.{}\n",
                env("FT_DC_MEM_MB", 64usize),
                env("FT_DC_BUFFER_MB", 2048usize),
                env("FT_DC_SUBMIT_MB", 4096usize),
                after_fill.as_deref().unwrap_or("-"),
                drain.as_deref().unwrap_or("-"),
                if std::env::var("FT_DC_NOOP").is_ok() {
                    " Memory only (no disk)."
                } else {
                    ""
                },
            )
        }
        Err(_) => String::new(),
    };
    let busy_column = sim::RANGE_CACHE.get().is_some() && drain.is_some();
    let query_set: Option<Vec<String>> = std::env::var("FT_QUERIES")
        .ok()
        .map(|v| v.split(',').map(str::to_owned).collect());
    let queries: Vec<&[&str]> = QUERIES
        .iter()
        .copied()
        .filter(|q| {
            query_set
                .as_ref()
                .is_none_or(|set| set.contains(&q.join(" ")))
        })
        .collect();
    let loader = fresh_store(&object_store).await;
    let (plain, lazy) = load_indexes(&dir, &loader).await;
    let total: u64 = plain.segments.iter().map(|s| s.file_size).sum();
    let lazy_total: u64 = lazy.segments.iter().map(|s| s.file_size).sum();
    let tails: u64 = lazy
        .segments
        .iter()
        .map(|s| super::objects::split_lazy_segment_meta(&s.segment_meta).1)
        .sum();

    // Same results through both paths, before any latency is simulated.
    let check = std::env::var("FT_SKIP_CHECK").is_err();
    for q in queries.iter().filter(|_| check) {
        let tokens: Vec<String> = q.iter().map(|t| t.to_string()).collect();
        let expected = run(
            Mode::Today,
            &fresh_store(&object_store).await,
            &plain,
            &lazy,
            &tokens,
            None,
            8,
        )
        .await;
        let got = run(
            Mode::Lazy,
            &fresh_store(&object_store).await,
            &plain,
            &lazy,
            &tokens,
            None,
            8,
        )
        .await;
        assert_eq!(got, expected, "{q:?}");
        let limited = run(
            Mode::Lazy,
            &fresh_store(&object_store).await,
            &plain,
            &lazy,
            &tokens,
            Some(10),
            8,
        )
        .await;
        assert_eq!(limited.len(), expected.len().min(10), "{q:?}");
        assert!(
            limited.iter().all(|k| expected.binary_search(k).is_ok()),
            "{q:?}"
        );
    }

    let latency = set_latency();
    let mut out = format!(
        "\n### {label}: {} segments, {:.1} MiB of bundles ({:.1} MiB with hotcaches, tails {:.2} MiB), \
         {latency}, concurrency {concurrency} for the prototype\n\n{}\
         {cache_desc}Cells: wall time / GETs / MiB read. Cold = fresh caches; warm = same query again.\n",
        plain.segments.len(),
        total as f64 / (1 << 20) as f64,
        lazy_total as f64 / (1 << 20) as f64,
        tails as f64 / (1 << 20) as f64,
        if check {
            "Results of every query matched between today's path and the prototype (no LIMIT: \
             equal keys; LIMIT 10: 10 keys out of the full result).\n"
        } else {
            "Result check skipped in this run.\n"
        },
    );
    let limits: Vec<Option<usize>> = std::env::var("FT_LIMITS")
        .unwrap_or_else(|_| "none,10".to_owned())
        .split(',')
        .map(|l| l.parse().ok())
        .collect();
    for &mode in &modes {
        sim::take_latency_summary();
        out += &if busy_column {
            format!(
                "\n#### {}\n\n| query | limit | rows | cold | warm | warm, disk busy | cache MiB after |\n\
                 |---|---|---|---|---|---|---|\n",
                mode.name()
            )
        } else {
            format!(
                "\n#### {}\n\n| query | limit | rows | cold | warm | cache MiB after |\n|---|---|---|---|---|---|\n",
                mode.name()
            )
        };
        for &limit in &limits {
            for q in &queries {
                let tokens: Vec<String> = q.iter().map(|t| t.to_string()).collect();
                let store = fresh_store(&object_store).await;
                if let Some(cache) = sim::RANGE_CACHE.get() {
                    cache.clear().await.unwrap();
                }
                let (cold, cold_keys) = timed_keys(run(
                    mode,
                    &store,
                    &plain,
                    &lazy,
                    &tokens,
                    limit,
                    concurrency,
                ))
                .await;
                if let Some(cache) = sim::RANGE_CACHE.get() {
                    cache.storage().wait().await;
                    if let Some(cmd) = &after_fill {
                        run_cmd(cmd).await;
                    }
                    cache.memory().clear();
                    tokio::time::sleep(Duration::from_millis(idle_ms)).await;
                }
                let (warm, warm_keys) = timed_keys(run(
                    mode,
                    &store,
                    &plain,
                    &lazy,
                    &tokens,
                    limit,
                    concurrency,
                ))
                .await;
                assert_eq!(cold.results, warm.results);
                if limit.is_none() {
                    assert_eq!(cold_keys, warm_keys, "{q:?}");
                }
                let mut busy_cell = String::new();
                if busy_column {
                    sim::RANGE_CACHE.get().unwrap().memory().clear();
                    settle().await;
                    run_cmd(drain.as_deref().unwrap()).await;
                    let (busy, busy_keys) = timed_with(
                        run(mode, &store, &plain, &lazy, &tokens, limit, concurrency),
                        Vec::len,
                    )
                    .await;
                    assert_eq!(cold.results, busy.results);
                    if limit.is_none() {
                        assert_eq!(cold_keys, busy_keys, "{q:?}");
                    }
                    busy_cell = format!(" {} |", busy.cell());
                }
                out += &format!(
                    "| {} | {} | {} | {} | {} |{busy_cell} {:.1} |\n",
                    q.join(" "),
                    limit.map_or("-".to_owned(), |l| l.to_string()),
                    cold.results,
                    cold.cell(),
                    warm.cell(),
                    cache_mib(&store),
                );
            }
        }
        out += &format!("\nGET latency: {}\n", sim::take_latency_summary());
        report(&out);
        out.clear();
    }

    // With the range cache the GET counts below would only show cache misses.
    if std::env::var("FT_SKIP_DV").is_ok() || sim::RANGE_CACHE.get().is_some() {
        return;
    }
    // A deletion vector update on every segment, as one resolve task over the index would make.
    let tokens = vec!["q1".to_owned()];
    let ids: ObjectIndexFileIdManagerRef = Arc::new(super::objects::tests::TestFileIds::default());
    let mut dvs = Vec::new();
    for info in &plain.segments {
        let opened = open_segment(&loader, info).await.unwrap();
        let (dv, num_deleted) = opened
            .segment
            .resolve_deletes(std::slice::from_ref(&info.min_key))
            .unwrap()
            .unwrap();
        dvs.push(
            upload_deletion_vector(&loader, &ids, dv, num_deleted)
                .await
                .unwrap(),
        );
    }
    let mut plain_dv = plain.clone();
    let mut lazy_dv = lazy.clone();
    for (i, dv) in dvs.into_iter().enumerate() {
        plain_dv.segments[i].deletion_vector = Some(dv.clone());
        lazy_dv.segments[i].deletion_vector = Some(dv);
    }
    let expected = run(
        Mode::Today,
        &fresh_store(&object_store).await,
        &plain_dv,
        &lazy_dv,
        &tokens,
        None,
        concurrency,
    )
    .await;
    let got = run(
        Mode::Lazy,
        &fresh_store(&object_store).await,
        &plain_dv,
        &lazy_dv,
        &tokens,
        None,
        concurrency,
    )
    .await;
    assert_eq!(got, expected, "results with deletion vectors");
    out += "\n#### Deletion vector update on every segment, query `q1`\n\n\
            | path | first | again | after the update | again | cache MiB |\n|---|---|---|---|---|---|\n";
    sim::take_latency_summary();
    for &mode in &modes {
        let store = fresh_store(&object_store).await;
        let first = timed(async {
            run(mode, &store, &plain, &lazy, &tokens, None, concurrency)
                .await
                .len()
        })
        .await;
        let again = timed(async {
            run(mode, &store, &plain, &lazy, &tokens, None, concurrency)
                .await
                .len()
        })
        .await;
        let after = timed(async {
            run(
                mode,
                &store,
                &plain_dv,
                &lazy_dv,
                &tokens,
                None,
                concurrency,
            )
            .await
            .len()
        })
        .await;
        let after_again = timed(async {
            run(
                mode,
                &store,
                &plain_dv,
                &lazy_dv,
                &tokens,
                None,
                concurrency,
            )
            .await
            .len()
        })
        .await;
        assert!(after.results <= first.results && after.results == after_again.results);
        out += &format!(
            "| {} | {} | {} | {} | {} | {:.1} |\n",
            mode.name(),
            first.cell(),
            again.cell(),
            after.cell(),
            after_again.cell(),
            cache_mib(&store),
        );
    }
    out += &format!("\nGET latency: {}\n", sim::take_latency_summary());
    report(&out);
}
