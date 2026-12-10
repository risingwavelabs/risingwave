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

//! Prototype (investigation only): open a segment from a small hotcache at the end of its bundle
//! and read everything else by byte range when a query needs it.
//!
//! ```text
//! | file 0 | ... | file n-1 | hot data | table | footer |
//! table:  num_files: u32, per file: name_len: u16, name, offset: u64, len: u64,
//!         num_hot: u32, per hot range: file: u16, offset: u64, len: u32
//! footer: hot_offset: u64, table_offset: u64, magic: u32, checksum: u64
//! ```
//!
//! Hot ranges are what Tantivy reads to open the segment and its term dictionary, plus the PK
//! page directory; hot data holds them in table order. The checksum covers the tail only.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;
use std::sync::Arc;
use std::{fmt, io};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use parking_lot::{Mutex, RwLock};
use tantivy::directory::{FileHandle, FileSlice, OwnedBytes};
use tantivy::postings::SegmentPostings;
use tantivy::schema::{IndexRecordOption, Term};
use tantivy::{DocId, DocSet, HasLen, Index, SegmentReader, TERMINATED};
use xxhash_rust::xxh64;

use crate::bundle::{BundleDirectory, bundle_file_table, decode_bundle, decode_segment_meta};
use crate::deletion_vector::AliveDocs;
use crate::keys::PkDirectory;
use crate::segment::{IsDeletedFn, OpenedSegment};
use crate::{FullTextError, FullTextResult, full_text_error, full_text_schema, index_settings};

const HOT_MAGIC: u32 = 0x5257_4648; // "RWFH"
const FOOTER_LEN: usize = 8 + 8 + 4 + 8;
/// Missing PK pages closer than this are fetched with one GET.
const PK_GAP: usize = 16 << 10;

/// Fetches bundle byte ranges, all in one round of parallel GETs.
pub type FetchFn<'a> = &'a dyn Fn(&[Range<u64>]) -> FullTextResult<Vec<Bytes>>;

struct LoggedFile {
    file: usize,
    bytes: OwnedBytes,
    log: Arc<Mutex<Vec<(usize, Range<usize>)>>>,
}

impl fmt::Debug for LoggedFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LoggedFile({})", self.file)
    }
}

impl HasLen for LoggedFile {
    fn len(&self) -> usize {
        self.bytes.len()
    }
}

impl FileHandle for LoggedFile {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        self.log.lock().push((self.file, range.clone()));
        Ok(self.bytes.slice(range))
    }
}

fn merge_ranges(mut ranges: Vec<(usize, Range<usize>)>, gap: usize) -> Vec<(usize, Range<usize>)> {
    ranges.sort_by_key(|(file, r)| (*file, r.start));
    let mut out: Vec<(usize, Range<usize>)> = Vec::new();
    for (file, r) in ranges {
        match out.last_mut() {
            Some((f, last)) if *f == file && r.start <= last.end + gap => {
                last.end = last.end.max(r.end)
            }
            _ => out.push((file, r)),
        }
    }
    out
}

/// Re-encodes a bundle with a hotcache at its end. Returns the bundle and the tail length
/// (hot data + table + footer), which the reader fetches with one GET.
pub fn add_hotcache(bundle: Bytes, segment_meta: &[u8]) -> FullTextResult<(Bytes, u32)> {
    let meta = decode_segment_meta(segment_meta)?;
    let files = decode_bundle(bundle.clone())?;
    let table = bundle_file_table(&bundle);
    let log = Arc::new(Mutex::new(Vec::new()));
    let logged = files
        .into_iter()
        .map(|(name, slice)| {
            let file = table.iter().position(|(n, _, _)| *n == name).unwrap();
            let bytes = slice.read_bytes().map_err(full_text_error)?;
            let handle = LoggedFile {
                file,
                bytes,
                log: log.clone(),
            };
            Ok((name, FileSlice::new(Arc::new(handle))))
        })
        .collect::<FullTextResult<HashMap<_, _>>>()?;
    let opened = OpenedSegment::open_files(segment_meta, logged, None)?;
    opened.warm_termdict()?;
    let pk_file = table
        .iter()
        .position(|(n, _, _)| n == PkDirectory::FILE_NAME)
        .ok_or_else(|| FullTextError::decode("missing full-text PK pages"))?;
    let mut hot: Vec<_> = std::mem::take(&mut *log.lock())
        .into_iter()
        .filter(|(file, r)| *file != pk_file && !r.is_empty())
        .collect();
    hot.push((pk_file, 0..PkDirectory::len(meta.max_doc)));
    let hot = merge_ranges(hot, 0);

    let data_end = table.iter().map(|(_, o, l)| o + l).max().unwrap_or(0);
    let mut out = BytesMut::with_capacity(data_end + (64 << 10));
    out.put_slice(&bundle[..data_end]);
    let hot_offset = out.len();
    for (file, r) in &hot {
        let offset = table[*file].1;
        out.put_slice(&bundle[offset + r.start..offset + r.end]);
    }
    let table_offset = out.len();
    out.put_u32_le(table.len() as u32);
    for (name, offset, len) in &table {
        out.put_u16_le(name.len() as u16);
        out.put_slice(name.as_bytes());
        out.put_u64_le(*offset as u64);
        out.put_u64_le(*len as u64);
    }
    out.put_u32_le(hot.len() as u32);
    for (file, r) in &hot {
        out.put_u16_le(*file as u16);
        out.put_u64_le(r.start as u64);
        out.put_u32_le(r.len() as u32);
    }
    out.put_u64_le(hot_offset as u64);
    out.put_u64_le(table_offset as u64);
    out.put_u32_le(HOT_MAGIC);
    let checksum = xxh64::xxh64(&out[hot_offset..], 0);
    out.put_u64_le(checksum);
    let tail_len = (out.len() - hot_offset) as u32;
    Ok((out.freeze(), tail_len))
}

#[derive(Debug)]
struct MissingRange {
    file: usize,
    range: Range<usize>,
}

impl fmt::Display for MissingRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "range {:?} of file {} not fetched",
            self.range, self.file
        )
    }
}

impl std::error::Error for MissingRange {}

/// A file served from the hotcache and from ranges fetched for running queries.
struct SparseFile {
    file: usize,
    len: usize,
    hot: BTreeMap<usize, OwnedBytes>,
    fetched: RwLock<BTreeMap<usize, OwnedBytes>>,
}

fn lookup(map: &BTreeMap<usize, OwnedBytes>, range: &Range<usize>) -> Option<OwnedBytes> {
    // A few candidates: fetched ranges may overlap.
    for (&start, bytes) in map.range(..=range.start).rev().take(8) {
        if range.end <= start + bytes.len() {
            return Some(bytes.slice(range.start - start..range.end - start));
        }
    }
    None
}

impl SparseFile {
    fn get(&self, range: &Range<usize>) -> Option<OwnedBytes> {
        if range.is_empty() {
            return Some(OwnedBytes::empty());
        }
        lookup(&self.hot, range).or_else(|| lookup(&self.fetched.read(), range))
    }
}

impl fmt::Debug for SparseFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SparseFile({})", self.file)
    }
}

impl HasLen for SparseFile {
    fn len(&self) -> usize {
        self.len
    }
}

impl FileHandle for SparseFile {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        self.get(&range).ok_or_else(|| {
            io::Error::other(MissingRange {
                file: self.file,
                range,
            })
        })
    }
}

fn missing(error: io::Error) -> FullTextResult<(usize, Range<usize>)> {
    match error
        .get_ref()
        .and_then(|e| e.downcast_ref::<MissingRange>())
    {
        Some(m) => Ok((m.file, m.range.clone())),
        None => Err(full_text_error(error)),
    }
}

/// A segment opened from its bundle tail.
pub struct LazySegment {
    reader: SegmentReader,
    /// Bundle offset and handle of every file, in table order.
    files: Vec<(u64, Arc<SparseFile>)>,
    pk_index: usize,
    pk_file: FileSlice,
    pk: PkDirectory,
    max_doc: u32,
    tail_len: usize,
}

impl LazySegment {
    pub fn open(segment_meta: &[u8], bundle_len: u64, tail: Bytes) -> FullTextResult<Self> {
        let corrupted = || FullTextError::decode("corrupted full-text bundle tail");
        let meta = decode_segment_meta(segment_meta)?;
        let n = tail.len();
        if n < FOOTER_LEN {
            return Err(corrupted());
        }
        let mut footer = &tail[n - FOOTER_LEN..];
        let hot_offset = footer.get_u64_le();
        let table_offset = footer.get_u64_le();
        if footer.get_u32_le() != HOT_MAGIC {
            return Err(corrupted());
        }
        let checksum = footer.get_u64_le();
        if xxh64::xxh64(&tail[..n - 8], 0) != checksum {
            return Err(FullTextError::ChecksumMismatch {
                expected: checksum,
                found: xxh64::xxh64(&tail[..n - 8], 0),
            });
        }
        let tail_start = bundle_len
            .checked_sub(n as u64)
            .filter(|start| *start == hot_offset && table_offset >= hot_offset)
            .ok_or_else(corrupted)?;
        let owned = OwnedBytes::new(tail.to_vec());
        let mut table = &tail[(table_offset - tail_start) as usize..n - FOOTER_LEN];
        let num_files = table.get_u32_le() as usize;
        let mut entries = Vec::with_capacity(num_files);
        for _ in 0..num_files {
            let name_len = table.get_u16_le() as usize;
            let name = String::from_utf8(table[..name_len].to_vec()).map_err(|_| corrupted())?;
            table.advance(name_len);
            let offset = table.get_u64_le();
            let len = table.get_u64_le() as usize;
            entries.push((name, offset, len, BTreeMap::new()));
        }
        let num_hot = table.get_u32_le() as usize;
        let mut pos = 0;
        let hot_len = (table_offset - hot_offset) as usize;
        for _ in 0..num_hot {
            let file = table.get_u16_le() as usize;
            let start = table.get_u64_le() as usize;
            let len = table.get_u32_le() as usize;
            if file >= entries.len() || pos + len > hot_len || start + len > entries[file].2 {
                return Err(corrupted());
            }
            entries[file].3.insert(start, owned.slice(pos..pos + len));
            pos += len;
        }

        let pk_index = entries
            .iter()
            .position(|(name, ..)| name == PkDirectory::FILE_NAME)
            .ok_or_else(|| FullTextError::decode("missing full-text PK pages"))?;
        let mut files = Vec::with_capacity(entries.len());
        let mut slices = HashMap::with_capacity(entries.len());
        for (file, (name, offset, len, hot)) in entries.into_iter().enumerate() {
            let handle = Arc::new(SparseFile {
                file,
                len,
                hot,
                fetched: RwLock::new(BTreeMap::new()),
            });
            slices.insert(name, FileSlice::new(handle.clone()));
            files.push((offset, handle));
        }
        let pk_file = slices.remove(PkDirectory::FILE_NAME).unwrap();
        let directory = pk_file
            .read_bytes_slice(0..PkDirectory::len(meta.max_doc))
            .map_err(full_text_error)?;
        let pk = PkDirectory::parse(directory.as_slice(), meta.max_doc)?;
        let index = Index::create(
            BundleDirectory::new(slices),
            full_text_schema().schema.clone(),
            index_settings(),
        )
        .map_err(full_text_error)?;
        let segment = index.segment(index.new_segment_meta(meta.segment_id, meta.max_doc));
        let reader = SegmentReader::open(&segment).map_err(full_text_error)?;
        reader
            .inverted_index(full_text_schema().tokens)
            .map_err(full_text_error)?;
        Ok(Self {
            reader,
            files,
            pk_index,
            pk_file,
            pk,
            max_doc: meta.max_doc,
            tail_len: n,
        })
    }

    pub fn max_doc(&self) -> u32 {
        self.max_doc
    }

    /// Memory held by the opened segment, without ranges fetched by queries: the tail bytes, which
    /// Tantivy reads in place, plus the parsed PK page directory.
    pub fn memory_size(&self) -> usize {
        self.tail_len + self.pk.heap_size()
    }

    /// Fetches missing ranges in one round and makes them readable. Returns what to drop later.
    fn fetch_missing(
        &self,
        misses: Vec<(usize, Range<usize>)>,
        gap: usize,
        fetch: FetchFn<'_>,
        inserted: &mut Vec<(usize, usize)>,
    ) -> FullTextResult<()> {
        let misses = merge_ranges(misses, gap);
        let ranges: Vec<Range<u64>> = misses
            .iter()
            .map(|(file, r)| {
                let offset = self.files[*file].0;
                offset + r.start as u64..offset + r.end as u64
            })
            .collect();
        let data = fetch(&ranges)?;
        if data.len() != ranges.len() {
            return Err(FullTextError::other(
                "fetch returned a wrong number of ranges",
            ));
        }
        for ((file, r), bytes) in misses.into_iter().zip(data) {
            if bytes.len() != r.len() {
                return Err(FullTextError::other("fetch returned a short range"));
            }
            self.files[file]
                .1
                .fetched
                .write()
                .insert(r.start, OwnedBytes::new(bytes.to_vec()));
            inserted.push((file, r.start));
        }
        Ok(())
    }

    /// Runs `step` until it reads nothing that is missing, fetching what it missed in between.
    fn with_fetch<T>(
        &self,
        fetch: FetchFn<'_>,
        inserted: &mut Vec<(usize, usize)>,
        mut step: impl FnMut(&mut Vec<(usize, Range<usize>)>) -> FullTextResult<T>,
    ) -> FullTextResult<T> {
        for _ in 0..4 {
            let mut misses = Vec::new();
            let out = step(&mut misses)?;
            if misses.is_empty() {
                return Ok(out);
            }
            self.fetch_missing(misses, 0, fetch, inserted)?;
        }
        Err(FullTextError::other(
            "full-text range reads did not converge",
        ))
    }

    /// Like [`OpenedSegment::search_filtered`], with `alive` from the segment's deletion vector.
    /// Ranges fetched for this query are dropped at the end unless `keep_fetched`.
    pub fn search(
        &self,
        tokens: &[String],
        alive: Option<&AliveDocs>,
        is_deleted: Option<IsDeletedFn<'_>>,
        limit: Option<usize>,
        fetch: FetchFn<'_>,
        keep_fetched: bool,
    ) -> FullTextResult<Vec<Bytes>> {
        let mut inserted = Vec::new();
        let result = self.search_inner(tokens, alive, is_deleted, limit, fetch, &mut inserted);
        if !keep_fetched {
            for (file, start) in inserted {
                self.files[file].1.fetched.write().remove(&start);
            }
        }
        result
    }

    fn search_inner(
        &self,
        tokens: &[String],
        alive: Option<&AliveDocs>,
        is_deleted: Option<IsDeletedFn<'_>>,
        limit: Option<usize>,
        fetch: FetchFn<'_>,
        inserted: &mut Vec<(usize, usize)>,
    ) -> FullTextResult<Vec<Bytes>> {
        if tokens.is_empty() {
            return Err(FullTextError::other(
                "full-text search requires at least one token",
            ));
        }
        if limit == Some(0) {
            return Ok(vec![]);
        }
        let schema = full_text_schema();
        let inverted_index = self
            .reader
            .inverted_index(schema.tokens)
            .map_err(full_text_error)?;
        let mut unique: Vec<&str> = tokens.iter().map(String::as_str).collect();
        unique.sort_unstable();
        unique.dedup();
        let terms: Vec<Term> = unique
            .iter()
            .map(|t| Term::from_field_bytes(schema.tokens, t.as_bytes()))
            .collect();

        // Term dictionary lookups: SSTable blocks are read here, FST lookups never miss.
        let term_infos = self.with_fetch(fetch, inserted, |misses| {
            let mut infos = Vec::with_capacity(terms.len());
            for term in &terms {
                match inverted_index.get_term_info(term) {
                    Ok(info) => infos.push(info),
                    Err(e) => misses.push(missing(e)?),
                }
            }
            Ok(infos)
        })?;
        let Some(mut term_infos) = term_infos.into_iter().collect::<Option<Vec<_>>>() else {
            return Ok(vec![]);
        };
        term_infos.sort_by_key(|t| t.doc_freq);

        let mut postings: Vec<SegmentPostings> = self.with_fetch(fetch, inserted, |misses| {
            let mut postings = Vec::with_capacity(term_infos.len());
            for info in &term_infos {
                match inverted_index.read_postings_from_terminfo(info, IndexRecordOption::Basic) {
                    Ok(p) => postings.push(p),
                    Err(e) => misses.push(missing(e)?),
                }
            }
            Ok(postings)
        })?;

        let doc_limit = if is_deleted.is_none() { limit } else { None };
        let docs = intersect(&mut postings, alive, doc_limit);

        let pk_file = self.pk_index;
        let mut misses = Vec::new();
        let mut last_page = None;
        for &doc in &docs {
            let page = PkDirectory::page_of(doc);
            if last_page != Some(page) {
                last_page = Some(page);
                let range = self.pk.page_range(page);
                if self.files[pk_file].1.get(&range).is_none() {
                    misses.push((pk_file, range));
                }
            }
        }
        if !misses.is_empty() {
            self.fetch_missing(misses, PK_GAP, fetch, inserted)?;
        }

        let mut reader = self.pk.reader(self.pk_file.clone());
        let mut keys = BTreeSet::new();
        for doc in docs {
            let key = reader.get(doc)?;
            if !is_deleted.is_some_and(|is_deleted| is_deleted(key)) {
                keys.insert(Bytes::copy_from_slice(key));
                if limit.is_some_and(|limit| keys.len() >= limit) {
                    break;
                }
            }
        }
        Ok(keys.into_iter().collect())
    }
}

/// Alive doc ids in all posting lists; `postings` is sorted by ascending doc frequency.
fn intersect(
    postings: &mut [SegmentPostings],
    alive: Option<&AliveDocs>,
    limit: Option<usize>,
) -> Vec<DocId> {
    let (lead, others) = postings.split_first_mut().expect("tokens are non-empty");
    let mut docs = Vec::new();
    let mut candidate = lead.doc();
    'outer: while candidate != TERMINATED {
        for other in others.iter_mut() {
            let doc = if other.doc() < candidate {
                other.seek(candidate)
            } else {
                other.doc()
            };
            if doc > candidate {
                candidate = lead.seek(doc);
                continue 'outer;
            }
        }
        if alive.is_none_or(|alive| alive.is_alive(candidate)) {
            docs.push(candidate);
            if limit.is_some_and(|limit| docs.len() >= limit) {
                break;
            }
        }
        candidate = lead.advance();
    }
    docs
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SegmentBuilder;

    #[test]
    fn test_lazy_segment_matches_whole_bundle() {
        let mut builder = SegmentBuilder::new().unwrap();
        for i in 0..5000u32 {
            let key = format!("key{i:06}");
            builder
                .add(key.as_bytes(), &mut |emit| {
                    emit("all");
                    if i % 3 == 0 {
                        emit("three");
                    }
                    if i % 7 == 0 {
                        emit("seven");
                    }
                    emit(&format!("u{i}"));
                })
                .unwrap();
        }
        let built = builder.finish().unwrap().unwrap();
        let bundle = built.bundle.to_bytes();
        let whole = OpenedSegment::open(&built.segment_meta, bundle.clone(), None).unwrap();
        let (with_hot, tail_len) = add_hotcache(bundle, &built.segment_meta).unwrap();
        let tail = with_hot.slice(with_hot.len() - tail_len as usize..);
        let lazy = LazySegment::open(&built.segment_meta, with_hot.len() as u64, tail).unwrap();
        let gets = Mutex::new(0usize);
        let fetch = |ranges: &[Range<u64>]| -> FullTextResult<Vec<Bytes>> {
            *gets.lock() += ranges.len();
            Ok(ranges
                .iter()
                .map(|r| with_hot.slice(r.start as usize..r.end as usize))
                .collect())
        };
        for query in [
            vec!["all"],
            vec!["three", "seven"],
            vec!["seven"],
            vec!["u4999"],
            vec!["missing"],
            vec!["all", "missing"],
        ] {
            let tokens: Vec<String> = query.iter().map(|t| t.to_string()).collect();
            for limit in [None, Some(3)] {
                let expected = whole.search_filtered(&tokens, None, limit).unwrap();
                let got = lazy
                    .search(&tokens, None, None, limit, &fetch, false)
                    .unwrap();
                assert_eq!(got, expected, "{query:?} {limit:?}");
            }
        }
        assert!(*gets.lock() > 0);
        let is_deleted = |key: &[u8]| key.ends_with(b"0");
        let tokens = vec!["seven".to_owned()];
        assert_eq!(
            lazy.search(&tokens, None, Some(&is_deleted), None, &fetch, true)
                .unwrap(),
            whole
                .search_filtered(&tokens, Some(&is_deleted), None)
                .unwrap()
        );
    }
}
