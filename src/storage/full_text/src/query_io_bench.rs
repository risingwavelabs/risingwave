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

//! Investigation harness (not a regular test): which bundle bytes a query actually needs,
//! compared with the whole bundle that `open_segment` downloads today.
//!
//! Env: `FT_DOCS` (1_000_000), `FT_SEGMENTS` (50), `FT_VOCAB` (500_000), `FT_ZIPF` (1.0),
//! `FT_THREADS` (12), `FT_OUT` (optional directory that receives `seg_<i>.bundle` and
//! `seg_<i>.meta` for the object-store level runs), `FT_REPORT` (file the report is appended to).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use std::{fmt, io};

use bytes::{BufMut, Bytes, BytesMut};
use tantivy::HasLen;
use tantivy::directory::{FileHandle, FileSlice, OwnedBytes};

use crate::SegmentBuilder;
use crate::bundle::{bundle_file_table, decode_bundle};
use crate::segment::OpenedSegment;

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.replace('_', "").parse().ok())
        .unwrap_or(default)
}

struct SplitMix(u64);

impl SplitMix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// Zipf-distributed words `w<rank in hex>`; frequent words are short, like natural text.
pub(crate) struct Corpus {
    vocab: Vec<String>,
    cdf: Vec<f64>,
}

impl Corpus {
    pub(crate) fn new(size: usize, s: f64) -> Self {
        let mut cdf = Vec::with_capacity(size);
        let mut sum = 0.0;
        for rank in 0..size {
            sum += 1.0 / ((rank + 1) as f64).powf(s);
            cdf.push(sum);
        }
        for c in &mut cdf {
            *c /= sum;
        }
        let vocab = (0..size).map(|rank| format!("w{rank:x}")).collect();
        Self { vocab, cdf }
    }

    fn word(&self, rng: &mut SplitMix) -> &str {
        let u = rng.unit();
        let rank = self.cdf.partition_point(|&c| c < u).min(self.cdf.len() - 1);
        &self.vocab[rank]
    }
}

/// Planted tokens: (token, one in `every` docs), independent of each other.
const PLANTED: &[(&str, u64)] = &[
    ("q50", 2),
    ("q10", 10),
    ("q1", 100),
    ("q01", 1_000),
    ("q001", 10_000),
    ("q0001", 100_000),
    ("q00001", 1_000_000),
];

/// 10 to 50 Zipf words per doc (mean 30), plus planted tokens.
pub(crate) fn emit_doc(id: u64, corpus: &Corpus, emit: &mut dyn FnMut(&str)) {
    let mut rng = SplitMix(id.wrapping_mul(0x2545_F491_4F6C_DD1D) ^ 0x5eed);
    let len = 10 + rng.next() % 41;
    for _ in 0..len {
        emit(corpus.word(&mut rng));
    }
    for (i, &(token, every)) in PLANTED.iter().enumerate() {
        if SplitMix(id ^ ((i as u64 + 1) << 56)).next() % every == 0 {
            emit(token);
        }
    }
}

/// Memcomparable `BIGINT NOT NULL` stream key, as produced by `document_key_serde`.
pub(crate) fn doc_key(id: u64) -> [u8; 9] {
    let mut key = [0u8; 9];
    key[0] = 1;
    key[1..].copy_from_slice(&(id ^ (1 << 63)).to_be_bytes());
    key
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
    &["q50", "q10", "q1"],
    // Zipf ranks 0, 1000 and 100000.
    &["w0"],
    &["w3e8"],
    &["w186a0"],
    &["absent"],
];

#[derive(Default)]
struct Trace(Mutex<Vec<(Arc<str>, Range<usize>)>>);

impl Trace {
    fn take(&self) -> Vec<(Arc<str>, Range<usize>)> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

struct TracedFile {
    name: Arc<str>,
    bytes: OwnedBytes,
    trace: Arc<Trace>,
}

impl fmt::Debug for TracedFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TracedFile({})", self.name)
    }
}

impl HasLen for TracedFile {
    fn len(&self) -> usize {
        self.bytes.len()
    }
}

impl FileHandle for TracedFile {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        self.trace
            .0
            .lock()
            .unwrap()
            .push((self.name.clone(), range.clone()));
        Ok(self.bytes.slice(range))
    }
}

fn component(name: &str) -> &str {
    name.rsplit_once('.').map_or(name, |(_, ext)| ext)
}

fn traced_files(bundle: &Bytes, trace: &Arc<Trace>) -> HashMap<String, FileSlice> {
    decode_bundle(bundle.clone())
        .unwrap()
        .into_iter()
        .map(|(name, slice)| {
            let file = TracedFile {
                name: component(&name).into(),
                bytes: slice.read_bytes().unwrap(),
                trace: trace.clone(),
            };
            (name, FileSlice::new(Arc::new(file)))
        })
        .collect()
}

#[derive(Default, Clone)]
struct QueryIo {
    /// Segment has every query token in its term dictionary.
    all_terms_present: bool,
    matched: usize,
    /// Term dictionary lookups (SSTable blocks) and postings, as bundle ranges.
    term_lookups: Vec<Range<usize>>,
    postings: Vec<Range<usize>>,
    other_reads: Vec<(String, usize)>,
    /// Touched PK pages, as bundle ranges.
    pk_pages: Vec<Range<usize>>,
    first_search: Duration,
}

struct SegmentIo {
    bundle_len: usize,
    trailer_len: usize,
    files: Vec<(String, usize)>,
    /// Tantivy `SegmentReader::open`, without `pk_pages`.
    open_reads: Vec<(String, usize)>,
    /// `inverted_index()`: term dictionary open and the postings header.
    termdict_open_reads: Vec<(String, usize)>,
    num_terms: usize,
    pk_dir_len: usize,
    open_time: Duration,
    queries: Vec<QueryIo>,
}

impl SegmentIo {
    /// Bytes a "hotcache" must hold so that opening the segment and looking up terms needs no
    /// other read: bundle trailer, Tantivy open reads, term dictionary open, PK page directory.
    fn hot_bytes(&self) -> usize {
        self.trailer_len
            + self.open_reads.iter().map(|(_, l)| l).sum::<usize>()
            + self
                .termdict_open_reads
                .iter()
                .map(|(_, l)| l)
                .sum::<usize>()
            + self.pk_dir_len
    }
}

/// Merges ranges whose gap is at most `gap` bytes.
fn coalesce(mut ranges: Vec<Range<usize>>, gap: usize) -> Vec<Range<usize>> {
    ranges.sort_by_key(|r| r.start);
    let mut out: Vec<Range<usize>> = Vec::new();
    for r in ranges {
        match out.last_mut() {
            Some(last) if r.start <= last.end + gap => last.end = last.end.max(r.end),
            _ => out.push(r),
        }
    }
    out
}

fn aligned_bytes(ranges: &[Range<usize>], block: usize) -> usize {
    let blocks: Vec<_> = ranges
        .iter()
        .map(|r| r.start / block * block..r.end.div_ceil(block) * block)
        .collect();
    coalesce(blocks, 0).iter().map(|r| r.len()).sum()
}

/// PK page ranges closer than this are fetched with one GET (as in `lazy.rs`).
const PK_GAP: usize = 16 << 10;

#[derive(Default, Clone, Copy)]
struct Cost {
    bytes: usize,
    gets: usize,
    rounds: usize,
}

/// Cost of one segment with a hotcache GET (skipped when `warm`), then batched range GETs:
/// term dictionary blocks, postings, PK pages, each round in parallel.
fn hotcache_cost(seg: &SegmentIo, q: &QueryIo, warm: bool) -> (Cost, Vec<Range<usize>>) {
    let term = coalesce(q.term_lookups.clone(), 0);
    let postings = coalesce(q.postings.clone(), 0);
    let pk = coalesce(q.pk_pages.clone(), PK_GAP);
    let cold = usize::from(!warm);
    let lazy: Vec<Range<usize>> = term.iter().chain(&postings).chain(&pk).cloned().collect();
    let cost = Cost {
        bytes: cold * seg.hot_bytes() + lazy.iter().map(|r| r.len()).sum::<usize>(),
        gets: cold + term.len() + postings.len() + pk.len(),
        rounds: cold
            + usize::from(!term.is_empty())
            + usize::from(!postings.is_empty())
            + usize::from(!pk.is_empty()),
    };
    (cost, lazy)
}

fn measure_segment(bundle: Bytes, meta: &[u8], queries: &[Vec<String>]) -> SegmentIo {
    let table = bundle_file_table(&bundle);
    let data_end = table.iter().map(|(_, o, l)| o + l).max().unwrap();
    let files: Vec<(String, usize)> = table
        .iter()
        .map(|(n, _, l)| (component(n).to_owned(), *l))
        .collect();
    let offset_of: HashMap<String, usize> = table
        .iter()
        .map(|(n, o, _)| (component(n).to_owned(), *o))
        .collect();

    let start = Instant::now();
    let opened = OpenedSegment::open(meta, bundle.clone(), None).unwrap();
    let open_time = start.elapsed();
    let num_terms = opened.load_termdict();

    // PK page byte ranges, from the page directory at the start of `pk_pages`.
    let pk_offset = offset_of["pk_pages"];
    let max_doc = opened.num_docs() as usize;
    let page_count = max_doc.div_ceil(128);
    let pk_dir_len = page_count * 8;
    let dir = &bundle[pk_offset..pk_offset + pk_dir_len];
    let page_end =
        |i: usize| u64::from_le_bytes(dir[i * 8..i * 8 + 8].try_into().unwrap()) as usize;
    let page_range = |i: usize| {
        let base = pk_offset + pk_dir_len;
        base + if i == 0 { 0 } else { page_end(i - 1) }..base + page_end(i)
    };
    let to_bundle = |name: &str, r: &Range<usize>| {
        let o = offset_of[name];
        o + r.start..o + r.end
    };

    let mut open_reads = None;
    let mut termdict_open_reads = None;
    let mut out = Vec::with_capacity(queries.len());
    for tokens in queries {
        let trace = Arc::new(Trace::default());
        let traced = OpenedSegment::open_files(meta, traced_files(&bundle, &trace), None).unwrap();
        let reads = trace.take();
        open_reads.get_or_insert_with(|| {
            reads
                .iter()
                .filter(|(n, _)| &**n != "pk_pages")
                .map(|(n, r)| (n.to_string(), r.len()))
                .collect::<Vec<_>>()
        });
        traced.load_termdict();
        let reads = trace.take();
        termdict_open_reads.get_or_insert_with(|| {
            reads
                .iter()
                .map(|(n, r)| (n.to_string(), r.len()))
                .collect::<Vec<_>>()
        });
        let docs = traced.matched_docs(tokens);
        let mut io = QueryIo {
            all_terms_present: tokens.iter().all(|t| opened.term_doc_freq(t).is_some()),
            matched: docs.len(),
            ..Default::default()
        };
        for (name, range) in trace.take() {
            match &*name {
                "term" => io.term_lookups.push(to_bundle(&name, &range)),
                "idx" | "pos" => io.postings.push(to_bundle(&name, &range)),
                other => io.other_reads.push((other.to_owned(), range.len())),
            }
        }
        let mut last_page = None;
        for doc in docs {
            let page = doc as usize / 128;
            if last_page != Some(page) {
                io.pk_pages.push(page_range(page));
                last_page = Some(page);
            }
        }

        let fresh = OpenedSegment::open(meta, bundle.clone(), None).unwrap();
        let start = Instant::now();
        let keys = fresh.search(tokens).unwrap();
        io.first_search = start.elapsed();
        assert_eq!(keys.len(), io.matched);
        out.push(io);
    }
    SegmentIo {
        bundle_len: bundle.len(),
        trailer_len: bundle.len() - data_end,
        files,
        open_reads: open_reads.unwrap(),
        termdict_open_reads: termdict_open_reads.unwrap(),
        num_terms,
        pk_dir_len,
        open_time,
        queries: out,
    }
}

fn write_segment(dir: &str, seg: usize, built: &crate::BuiltSegment, bundle: &Bytes) {
    std::fs::write(format!("{dir}/seg_{seg}.bundle"), bundle).unwrap();
    let mut meta = BytesMut::new();
    for part in [&built.segment_meta, &built.min_key, &built.max_key] {
        meta.put_u32_le(part.len() as u32);
        meta.put_slice(part);
    }
    meta.put_u64_le(built.num_docs);
    std::fs::write(format!("{dir}/seg_{seg}.meta"), meta).unwrap();
}

fn mib(bytes: usize) -> String {
    format!("{:.2}", bytes as f64 / (1 << 20) as f64)
}

#[test]
#[ignore]
fn query_io_bench() {
    let docs: u64 = env("FT_DOCS", 1_000_000);
    let segments: usize = env("FT_SEGMENTS", 50);
    let vocab: usize = env("FT_VOCAB", 500_000);
    let zipf: f64 = env("FT_ZIPF", 1.0);
    let threads: usize = env("FT_THREADS", 12);
    let out_dir = std::env::var("FT_OUT").ok();
    if let Some(dir) = &out_dir {
        std::fs::create_dir_all(dir).unwrap();
    }
    let per_seg = docs / segments as u64;
    let corpus = Corpus::new(vocab, zipf);
    let queries: Vec<Vec<String>> = QUERIES
        .iter()
        .map(|q| q.iter().map(|t| t.to_string()).collect())
        .collect();

    let next = AtomicUsize::new(0);
    let results = Mutex::new(Vec::new());
    let build_time = Mutex::new(Duration::ZERO);
    let wall = Instant::now();
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                loop {
                    let seg = next.fetch_add(1, Ordering::Relaxed);
                    if seg >= segments {
                        break;
                    }
                    let start = Instant::now();
                    let mut builder = SegmentBuilder::new().unwrap();
                    for id in seg as u64 * per_seg..(seg as u64 + 1) * per_seg {
                        builder
                            .add(&doc_key(id), &mut |emit| emit_doc(id, &corpus, emit))
                            .unwrap();
                    }
                    let built = builder.finish().unwrap().unwrap();
                    *build_time.lock().unwrap() += start.elapsed();
                    let bundle = built.bundle.to_bytes();
                    if let Some(dir) = &out_dir {
                        write_segment(dir, seg, &built, &bundle);
                    }
                    let io = measure_segment(bundle, &built.segment_meta, &queries);
                    results.lock().unwrap().push(io);
                }
            });
        }
    });
    let segs = results.into_inner().unwrap();
    let mut report = String::new();
    let w = &mut report;
    let termdict_kind = if cfg!(feature = "bench-sstable-termdict") {
        "sstable"
    } else {
        "fst"
    };
    writeln!(
        w,
        "\n## {docs} docs, {segments} segments of {per_seg} docs, vocab {vocab}, zipf {zipf}, \
         {termdict_kind} term dictionary (built in {:.1}s wall, {:.1}s cpu)\n",
        wall.elapsed().as_secs_f64(),
        build_time.into_inner().unwrap().as_secs_f64()
    )
    .unwrap();

    let total: usize = segs.iter().map(|s| s.bundle_len).sum();
    let mut by_component: HashMap<String, usize> = HashMap::new();
    for s in &segs {
        for (c, l) in &s.files {
            *by_component.entry(c.clone()).or_default() += l;
        }
        *by_component
            .entry("trailer (file table + footer)".into())
            .or_default() += s.trailer_len;
    }
    let mut comps: Vec<_> = by_component.into_iter().collect();
    comps.sort_by_key(|(_, l)| std::cmp::Reverse(*l));
    writeln!(
        w,
        "Bundles: {} MiB total, {:.1} bytes/doc, {:.2} MiB/segment",
        mib(total),
        total as f64 / docs as f64,
        total as f64 / segs.len() as f64 / (1 << 20) as f64
    )
    .unwrap();
    writeln!(w, "\n| component | MiB | share |\n|---|---|---|").unwrap();
    for (c, l) in &comps {
        writeln!(
            w,
            "| {c} | {} | {:.1}% |",
            mib(*l),
            100.0 * *l as f64 / total as f64
        )
        .unwrap();
    }
    let sum_reads = |f: &dyn Fn(&SegmentIo) -> &Vec<(String, usize)>| -> (usize, usize) {
        segs.iter().fold((0, 0), |(n, b), s| {
            (
                n + f(s).len(),
                b + f(s).iter().map(|(_, l)| l).sum::<usize>(),
            )
        })
    };
    let (open_n, open_b) = sum_reads(&|s| &s.open_reads);
    let (td_n, td_b) = sum_reads(&|s| &s.termdict_open_reads);
    let pk_dir: usize = segs.iter().map(|s| s.pk_dir_len).sum();
    let trailer: usize = segs.iter().map(|s| s.trailer_len).sum();
    let hot: usize = segs.iter().map(|s| s.hot_bytes()).sum();
    let terms: usize = segs.iter().map(|s| s.num_terms).sum();
    let open_time: Duration = segs.iter().map(|s| s.open_time).sum();
    writeln!(
        w,
        "\nPer segment (first one): `SegmentReader::open` reads {:?}; term dictionary open reads {:?}.\n\
         All segments: open {open_n} reads / {} KiB; term dictionary open {td_n} reads / {} KiB; \
         PK page directories {} KiB; trailers {} KiB.\n\
         Hotcache (trailer + open + term dictionary open + PK directory): {} MiB = {:.1}% of the \
         bundles. Distinct terms: {terms} in all segments ({:.0}/segment); an 8-bit xor filter \
         per segment would take {} MiB.\n\
         CPU of today's `OpenedSegment::open` (checksum + copy + PK validation + Tantivy open): \
         {:.1} ms total, {:.2} ms/segment.",
        segs[0].open_reads,
        segs[0].termdict_open_reads,
        open_b / 1024,
        td_b / 1024,
        pk_dir / 1024,
        trailer / 1024,
        mib(hot),
        100.0 * hot as f64 / total as f64,
        terms as f64 / segs.len() as f64,
        mib(terms * 123 / 100),
        open_time.as_secs_f64() * 1e3,
        open_time.as_secs_f64() * 1e3 / segs.len() as f64
    )
    .unwrap();

    writeln!(
        w,
        "\nToday = whole bundle per live segment. Hotcache = 1 GET for the hotcache, then batched \
         range GETs (term dictionary blocks, postings, PK pages with gaps <= 16 KiB merged); \
         warm = hotcache already cached. Rounds = sequential GET rounds per segment (max).\n\n\
         | query | segs with all terms | matched | today MiB / GETs | needed KiB: term lookups | postings | PK pages exact (runs) | PK fetched (GETs) | hotcache cold KiB / GETs / rounds | needed / today | warm KiB / GETs / rounds | warm KiB @16K / @64K blocks | first search ms (sum) |\n\
         |---|---|---|---|---|---|---|---|---|---|---|---|---|"
    )
    .unwrap();
    for (qi, q) in queries.iter().enumerate() {
        let per: Vec<(&SegmentIo, &QueryIo)> = segs.iter().map(|s| (s, &s.queries[qi])).collect();
        let present = per.iter().filter(|(_, q)| q.all_terms_present).count();
        let matched: usize = per.iter().map(|(_, q)| q.matched).sum();
        let len = |v: &Vec<Range<usize>>| v.iter().map(|r| r.len()).sum::<usize>();
        let term: usize = per
            .iter()
            .map(|(_, q)| len(&coalesce(q.term_lookups.clone(), 0)))
            .sum();
        let postings: usize = per
            .iter()
            .map(|(_, q)| len(&coalesce(q.postings.clone(), 0)))
            .sum();
        let pk: usize = per
            .iter()
            .map(|(_, q)| len(&coalesce(q.pk_pages.clone(), PK_GAP)))
            .sum();
        let pk_gets: usize = per
            .iter()
            .map(|(_, q)| coalesce(q.pk_pages.clone(), PK_GAP).len())
            .sum();
        let pk_exact: usize = per.iter().map(|(_, q)| len(&q.pk_pages)).sum();
        let pk_runs: usize = per
            .iter()
            .map(|(_, q)| coalesce(q.pk_pages.clone(), 0).len())
            .sum();
        let mut cold = Cost::default();
        let mut warm = Cost::default();
        let (mut a16, mut a64) = (0, 0);
        for (s, q) in &per {
            let (c, _) = hotcache_cost(s, q, false);
            let (h, lazy) = hotcache_cost(s, q, true);
            cold.bytes += c.bytes;
            cold.gets += c.gets;
            cold.rounds = cold.rounds.max(c.rounds);
            warm.bytes += h.bytes;
            warm.gets += h.gets;
            warm.rounds = warm.rounds.max(h.rounds);
            a16 += aligned_bytes(&lazy, 16 << 10);
            a64 += aligned_bytes(&lazy, 64 << 10);
        }
        let first: Duration = per.iter().map(|(_, q)| q.first_search).sum();
        writeln!(
            w,
            "| {} | {present} | {matched} | {} / {} | {} | {} | {} ({pk_runs}) | {} ({pk_gets}) | {} / {} / {} | {:.1}% | {} / {} / {} | {} / {} | {:.1} |",
            q.join(" "),
            mib(total),
            segs.len(),
            term / 1024,
            postings / 1024,
            pk_exact / 1024,
            pk / 1024,
            cold.bytes / 1024,
            cold.gets,
            cold.rounds,
            100.0 * cold.bytes as f64 / total as f64,
            warm.bytes / 1024,
            warm.gets,
            warm.rounds,
            a16 / 1024,
            a64 / 1024,
            first.as_secs_f64() * 1e3,
        )
        .unwrap();
        if let Some((_, q)) = per.iter().find(|(_, q)| !q.other_reads.is_empty()) {
            writeln!(w, "  (other search reads: {:?})", q.other_reads).unwrap();
        }
    }
    println!("{report}");
    if let Ok(path) = std::env::var("FT_REPORT") {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        f.write_all(report.as_bytes()).unwrap();
    }
}
