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

//! One key-partitioned writer of a full-text index.
//!
//! Documents written since the last flush are buffered in one in-memory segment, which may span
//! several epochs and is sealed and uploaded at the next flush. Deletes of documents still in the
//! buffer are applied in place. Deletes of documents flushed earlier are recorded as delete
//! markers in a delete file. A background maintenance task resolves delete files into
//! per-segment deletion vectors and merges small or mostly-deleted segments. Its result is
//! committed with a later epoch.
//!
//! The buffer may be flushed several times within an epoch. Each flush gets its own
//! [`EpochWithGap`], the epoch plus the number of earlier flushes in it, and its segment and
//! delete file both use that value. A delete file only applies to segments with a smaller value,
//! so it covers earlier flushes, but not the segment of its own flush.
//!
//! At most one maintenance task runs at a time, and it is the only producer of removed
//! segments, deletion vector updates and consumed delete files. Between its start and its
//! commit, the index only gains new segments and new delete files, so its result always
//! applies to the latest state.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::mem::take;

use bytes::Bytes;
use futures::FutureExt;
use risingwave_common::catalog::TableId;
use risingwave_common::util::epoch::MAX_SPILL_TIMES;
use risingwave_full_text::{OpenedSegment, SegmentBuilder, merge_segments};
use risingwave_hummock_sdk::full_text_index::{
    FullTextDeleteFileInfo, FullTextDeletionVectorInfo, FullTextIndex, FullTextIndexAdd,
    FullTextSegmentInfo,
};
use risingwave_hummock_sdk::{
    EpochWithGap, HummockEpoch, HummockFullTextSegmentId, ObjectIndexAdd,
};
use thiserror_ext::AsReport;
use tokio::task::JoinHandle;

use crate::hummock::full_text::objects::{
    open_segment, read_delete_file, spawn_blocking, upload_delete_file, upload_deletion_vector,
    upload_segment,
};
use crate::hummock::local_version::pinned_version::PinnedVersion;
use crate::hummock::store::object_index_writer::{
    ObjectIndexFileIdManagerRef, ObjectIndexWriterContext, ObjectIndexWriterImpl,
};
use crate::hummock::{HummockError, HummockResult, SstableStoreRef};
use crate::store::FullTextTokenSource;

/// Merge when at least this many small segments exist.
const MERGE_MIN_SMALL_SEGMENTS: usize = 8;
/// Maximum number of segments merged in one task.
const MERGE_MAX_INPUTS: usize = 16;
/// Maximum total size of the segments merged in one task, unless the first one alone is larger.
/// A merge holds its inputs and its output in memory.
const MERGE_MAX_INPUT_BYTES: u64 = 1 << 30;
/// Segments smaller than this are candidates for size-tiered merging.
const SMALL_SEGMENT_BYTES: u64 = 256 << 20;
/// Rewrite a segment when more than this fraction of its documents is deleted.
const REWRITE_DELETED_RATIO: f64 = 0.5;
/// Readers apply every pending delete file to their results, so the number of pending delete
/// files is bounded. From this many on, resolving deletes takes priority over merging.
const PRIORITIZE_RESOLVE_PENDING_DELETE_FILES: usize = 8;
/// From this many pending delete files on, flushing waits for the running maintenance task.
const MAX_PENDING_DELETE_FILES: usize = 32;

#[derive(Default)]
struct MaintenanceResult {
    removed_segments: Vec<HummockFullTextSegmentId>,
    added_segments: Vec<FullTextSegmentInfo>,
    deletion_vector_updates: Vec<(HummockFullTextSegmentId, FullTextDeletionVectorInfo)>,
    consumed_delete_files: Vec<risingwave_hummock_sdk::HummockFullTextDeleteFileId>,
}

pub struct FullTextIndexWriter {
    table_id: TableId,
    sstable_store: SstableStoreRef,
    object_id_manager: ObjectIndexFileIdManagerRef,
    /// The committed manifest, including the files produced by every writer.
    state: FullTextIndex,
    committed_epoch: u64,
    maintenance_enabled: bool,
    /// A new owner must observe the previous owner's checkpoint before starting maintenance.
    maintenance_after_epoch: u64,
    current_epoch: u64,

    builder: Option<SegmentBuilder>,
    /// Doc ids of alive documents in `builder`.
    builder_docs: HashMap<Bytes, u32>,
    /// Memory usage of an empty `builder`, which preallocates its buffers.
    builder_base_size: usize,
    /// Keys deleted since the last flush.
    deleted_keys: BTreeSet<Bytes>,
    deleted_keys_size: usize,
    /// `try_flush` flushes once the buffered data exceeds this many bytes. Zero disables it.
    flush_threshold: usize,
    /// Number of flushes in the current epoch that uploaded files.
    flush_offset: u32,
    /// Set before a flush consumes any state, and cleared only on success. Errors or
    /// cancellation require a new writer so a partial epoch cannot be sealed.
    flush_incomplete: bool,

    flushed_segments: Vec<FullTextSegmentInfo>,
    flushed_delete_files: Vec<FullTextDeleteFileInfo>,

    maintenance: Option<JoinHandle<HummockResult<MaintenanceResult>>>,
    /// Result of a maintenance task that has been waited for but not committed yet.
    finished_maintenance: Option<MaintenanceResult>,
    /// Whether the last started maintenance task resolved deletes.
    last_maintenance_resolved_deletes: bool,
}

impl FullTextIndexWriter {
    pub fn new(
        table_id: TableId,
        index: &FullTextIndex,
        init_epoch: u64,
        sstable_store: SstableStoreRef,
        object_id_manager: ObjectIndexFileIdManagerRef,
        flush_threshold: usize,
    ) -> Self {
        Self {
            table_id,
            sstable_store,
            object_id_manager,
            state: index.clone(),
            committed_epoch: 0,
            maintenance_enabled: true,
            maintenance_after_epoch: init_epoch,
            current_epoch: init_epoch,
            builder: None,
            builder_docs: HashMap::new(),
            builder_base_size: 0,
            deleted_keys: BTreeSet::new(),
            deleted_keys_size: 0,
            flush_threshold,
            flush_offset: 0,
            flush_incomplete: false,
            flushed_segments: vec![],
            flushed_delete_files: vec![],
            maintenance: None,
            finished_maintenance: None,
            last_maintenance_resolved_deletes: false,
        }
    }

    pub fn set_maintenance_enabled(&mut self, enabled: bool) {
        if enabled == self.maintenance_enabled {
            return;
        }
        self.maintenance_enabled = enabled;
        if enabled {
            self.maintenance_after_epoch = self.current_epoch;
        } else {
            if let Some(handle) = self.maintenance.take() {
                handle.abort();
            }
            self.finished_maintenance = None;
        }
    }

    fn refresh_committed(&mut self, version: &PinnedVersion) {
        self.committed_epoch = version.table_committed_epoch(self.table_id).unwrap();
        self.state = version.full_text_indexes[&self.table_id].clone();
    }

    fn ensure_flush_complete(&self) -> HummockResult<()> {
        if self.flush_incomplete {
            return Err(HummockError::other(
                "full-text writer cannot be reused after an incomplete flush",
            ));
        }
        Ok(())
    }

    fn buffered_size(&self) -> usize {
        let builder_size = self.builder.as_ref().map_or(0, |builder| {
            builder
                .estimated_size()
                .saturating_sub(self.builder_base_size)
        });
        builder_size + self.deleted_keys_size
    }

    pub fn insert_document(
        &mut self,
        key: Bytes,
        tokens: &mut FullTextTokenSource<'_>,
    ) -> HummockResult<()> {
        self.ensure_flush_complete()?;
        let builder = match &mut self.builder {
            Some(builder) => builder,
            None => {
                let builder = SegmentBuilder::new()?;
                self.builder_base_size = builder.estimated_size();
                self.builder.insert(builder)
            }
        };
        let doc_id = builder.add(&key, tokens)?;
        if self.builder_docs.insert(key, doc_id).is_some() {
            // A stream key has at most one alive row, so the previous row must have been deleted.
            return Err(HummockError::other("unexpected duplicate document key"));
        }
        Ok(())
    }

    pub fn delete_document(&mut self, key: Bytes) -> HummockResult<()> {
        self.ensure_flush_complete()?;
        if let Some(doc_id) = self.builder_docs.remove(&key) {
            self.builder
                .as_mut()
                .expect("builder must exist when it has docs")
                .delete(doc_id);
        }
        // A document of the same key may also exist in a flushed segment.
        let key_len = key.len();
        if self.deleted_keys.insert(key) {
            self.deleted_keys_size += key_len;
        }
        Ok(())
    }

    pub async fn flush(&mut self) -> HummockResult<usize> {
        self.ensure_flush_complete()?;
        let flush_offset = u16::try_from(self.flush_offset)
            .map_err(|_| HummockError::other("too many full-text index flushes in one epoch"))?;
        let flush_epoch = EpochWithGap::new(self.current_epoch, flush_offset).as_u64();
        self.flush_incomplete = true;
        if self.state.pending_delete_files.len() >= MAX_PENDING_DELETE_FILES
            && let Some(handle) = self.maintenance.take()
        {
            // Backpressure: let the running task finish so that its result, or a delete
            // resolution started after it, can be committed before more delete files pile up.
            self.finished_maintenance = self.check_maintenance_result(handle.await);
        }
        let mut flushed_size = 0;
        if let Some(builder) = self.builder.take() {
            self.builder_docs.clear();
            let built = spawn_blocking(move || builder.finish()).await?;
            if let Some(built) = built
                && built
                    .deletion_vector
                    .as_ref()
                    .is_none_or(|(_, num_deleted)| *num_deleted < built.num_docs)
            {
                let info = upload_segment(
                    &self.sstable_store,
                    &self.object_id_manager,
                    flush_epoch,
                    built,
                )
                .await?;
                flushed_size += info.file_size as usize;
                self.flushed_segments.push(info);
            }
        }
        if !self.deleted_keys.is_empty() {
            let keys: Vec<Bytes> = take(&mut self.deleted_keys).into_iter().collect();
            self.deleted_keys_size = 0;
            // The segment and delete file share the flush epoch. The markers affect only
            // earlier flushes; the buffer has already applied its own deletes.
            let info = upload_delete_file(
                &self.sstable_store,
                &self.object_id_manager,
                flush_epoch,
                &keys,
            )
            .await?;
            flushed_size += info.file_size as usize;
            self.flushed_delete_files.push(info);
        }
        if flushed_size > 0 {
            self.flush_offset += 1;
        }
        self.flush_incomplete = false;
        Ok(flushed_size)
    }

    pub fn seal_current_epoch(&mut self, next_epoch: u64) -> Option<FullTextIndexAdd> {
        assert!(
            !self.flush_incomplete,
            "cannot seal a full-text index epoch after an incomplete flush"
        );
        assert!(next_epoch > self.current_epoch);
        self.flush_offset = 0;
        let sealed_epoch = self.current_epoch;
        self.current_epoch = next_epoch;
        let mut add = FullTextIndexAdd {
            added_segments: take(&mut self.flushed_segments),
            added_delete_files: take(&mut self.flushed_delete_files),
            ..Default::default()
        };
        if let Some(result) = self.take_finished_maintenance() {
            // Do not process the same committed inputs again while their replacement is
            // awaiting commit. In particular, a delete file may only be consumed after all
            // writers' older segments are visible in the committed manifest.
            self.maintenance_after_epoch = sealed_epoch;
            add.removed_segments = result.removed_segments;
            // Merged segments are added before the segments flushed in this epoch.
            add.added_segments.splice(0..0, result.added_segments);
            add.deletion_vector_updates = result.deletion_vector_updates;
            add.consumed_delete_files = result.consumed_delete_files;
        }
        self.maybe_start_maintenance();
        if add.is_empty() { None } else { Some(add) }
    }

    fn take_finished_maintenance(&mut self) -> Option<MaintenanceResult> {
        if let Some(result) = self.finished_maintenance.take() {
            return Some(result);
        }
        // Polling may yield even after the task completes if Tokio's cooperative budget is
        // exhausted. Keep the handle so the next seal can collect the result.
        let result = self.maintenance.as_mut()?.now_or_never()?;
        self.maintenance = None;
        self.check_maintenance_result(result)
    }

    fn check_maintenance_result(
        &self,
        result: Result<HummockResult<MaintenanceResult>, tokio::task::JoinError>,
    ) -> Option<MaintenanceResult> {
        match result {
            Ok(Ok(result)) => Some(result),
            Ok(Err(e)) => {
                tracing::warn!(table_id = %self.table_id, error = %e.as_report(), "full-text index maintenance failed");
                None
            }
            Err(e) => {
                tracing::warn!(table_id = %self.table_id, error = %e.as_report(), "full-text index maintenance panicked");
                None
            }
        }
    }

    fn maybe_start_maintenance(&mut self) {
        if !self.maintenance_enabled
            || self.committed_epoch < self.maintenance_after_epoch
            || self.maintenance.is_some()
            || self.finished_maintenance.is_some()
        {
            return;
        }

        let sstable_store = self.sstable_store.clone();
        let object_id_manager = self.object_id_manager.clone();
        let merge_inputs = pick_merge_inputs(&self.state);

        // Delete files arrive in almost every epoch of an update-heavy table. Alternate with
        // eligible merges when both are needed. When pending deletes block merging, resolve
        // them first so newer segments can become eligible.
        let num_pending = self.state.pending_delete_files.len();
        let resolve_deletes_now = num_pending > 0
            && (merge_inputs.is_none()
                || !self.last_maintenance_resolved_deletes
                || num_pending >= PRIORITIZE_RESOLVE_PENDING_DELETE_FILES);
        if resolve_deletes_now {
            let segments = self.state.segments.clone();
            let delete_files = self.state.pending_delete_files.clone();
            self.maintenance = Some(tokio::spawn(async move {
                resolve_deletes(&sstable_store, &object_id_manager, segments, delete_files).await
            }));
            self.last_maintenance_resolved_deletes = true;
        } else if let Some(inputs) = merge_inputs {
            self.maintenance = Some(tokio::spawn(async move {
                merge(&sstable_store, &object_id_manager, inputs).await
            }));
            self.last_maintenance_resolved_deletes = false;
        }
    }
}

impl ObjectIndexWriterImpl for FullTextIndexWriter {
    async fn create(
        ctx: &ObjectIndexWriterContext,
        version: &PinnedVersion,
        init_epoch: HummockEpoch,
    ) -> HummockResult<Self> {
        let index = version
            .full_text_indexes
            .get(&ctx.table_id)
            .ok_or_else(|| {
                HummockError::other(format!("full-text index not found: {}", ctx.table_id))
            })?;
        Ok(Self::new(
            ctx.table_id,
            index,
            init_epoch,
            ctx.sstable_store.clone(),
            ctx.object_id_manager.clone(),
            ctx.storage_opts.full_text_spill_threshold,
        ))
    }

    fn seal_current_epoch(
        &mut self,
        next_epoch: HummockEpoch,
        version: &PinnedVersion,
    ) -> Option<ObjectIndexAdd> {
        self.refresh_committed(version);
        FullTextIndexWriter::seal_current_epoch(self, next_epoch).map(ObjectIndexAdd::FullText)
    }

    fn flush(&mut self) -> impl Future<Output = HummockResult<usize>> + Send + '_ {
        FullTextIndexWriter::flush(self)
    }

    async fn try_flush(&mut self) -> HummockResult<()> {
        self.ensure_flush_complete()?;
        // Keep the last flush offset of the epoch for the barrier flush.
        if self.flush_threshold != 0
            && self.buffered_size() > self.flush_threshold
            && self.flush_offset < MAX_SPILL_TIMES as u32
        {
            self.flush().await?;
        }
        Ok(())
    }
}

impl Drop for FullTextIndexWriter {
    fn drop(&mut self) {
        if let Some(handle) = self.maintenance.take() {
            handle.abort();
        }
    }
}

fn pick_merge_inputs(index: &FullTextIndex) -> Option<Vec<FullTextSegmentInfo>> {
    let oldest_delete = index
        .pending_delete_files
        .iter()
        .map(|file| file.epoch)
        .min();
    // Every pending delete must be newer than all inputs and the output's maximum input
    // epoch. Otherwise a merge could hide an older document from a pending delete.
    let eligible = || {
        index
            .segments
            .iter()
            .filter(|segment| oldest_delete.is_none_or(|epoch| segment.epoch < epoch))
    };
    // Rewrite mostly-deleted segments together. Under continuous updates, such segments appear
    // in almost every epoch, so rewriting them one at a time would not keep up.
    let mostly_deleted = limit_merge_inputs(eligible().filter(|segment| {
        segment.num_deleted() as f64 > segment.num_docs as f64 * REWRITE_DELETED_RATIO
    }));
    if !mostly_deleted.is_empty() {
        return Some(mostly_deleted);
    }
    let mut small: Vec<_> = eligible()
        .filter(|segment| segment.file_size < SMALL_SEGMENT_BYTES)
        .collect();
    if small.len() < MERGE_MIN_SMALL_SEGMENTS {
        return None;
    }
    small.sort_by_key(|segment| segment.file_size);
    Some(limit_merge_inputs(small.into_iter()))
}

/// Takes segments in order until one more would exceed a limit of a merge task. The first segment
/// is always taken, so that a mostly-deleted segment is rewritten regardless of its size.
fn limit_merge_inputs<'a>(
    segments: impl Iterator<Item = &'a FullTextSegmentInfo>,
) -> Vec<FullTextSegmentInfo> {
    let mut inputs: Vec<FullTextSegmentInfo> = vec![];
    let mut total_size = 0;
    for segment in segments.take(MERGE_MAX_INPUTS) {
        total_size += segment.file_size;
        if !inputs.is_empty() && total_size > MERGE_MAX_INPUT_BYTES {
            break;
        }
        inputs.push(segment.clone());
    }
    inputs
}

async fn resolve_deletes(
    sstable_store: &SstableStoreRef,
    object_id_manager: &ObjectIndexFileIdManagerRef,
    segments: Vec<FullTextSegmentInfo>,
    delete_files: Vec<FullTextDeleteFileInfo>,
) -> HummockResult<MaintenanceResult> {
    let mut markers: Vec<(Bytes, u64)> = vec![];
    for file in &delete_files {
        let file = read_delete_file(sstable_store, file).await?;
        markers.extend(file.keys.iter().map(|key| (key.clone(), file.epoch)));
    }
    markers.sort_unstable();

    let mut result = MaintenanceResult {
        consumed_delete_files: delete_files.iter().map(|file| file.object_id).collect(),
        ..Default::default()
    };
    for segment in &segments {
        let start = markers.partition_point(|(key, _)| key < &segment.min_key);
        let end = markers.partition_point(|(key, _)| key <= &segment.max_key);
        let mut segment_keys: Vec<_> = markers[start..end]
            .iter()
            .filter(|(_, epoch)| *epoch > segment.epoch)
            .map(|(key, _)| key.clone())
            .collect();
        segment_keys.dedup();
        if segment_keys.is_empty() {
            continue;
        }
        let opened = open_segment(sstable_store, segment).await?;
        let resolved =
            spawn_blocking(move || opened.segment.resolve_deletes(&segment_keys)).await?;
        if let Some((data, num_deleted)) = resolved {
            let dv =
                upload_deletion_vector(sstable_store, object_id_manager, data, num_deleted).await?;
            result.deletion_vector_updates.push((segment.object_id, dv));
        }
    }
    Ok(result)
}

async fn merge(
    sstable_store: &SstableStoreRef,
    object_id_manager: &ObjectIndexFileIdManagerRef,
    inputs: Vec<FullTextSegmentInfo>,
) -> HummockResult<MaintenanceResult> {
    let epoch = inputs.iter().map(|segment| segment.epoch).max().unwrap();
    let mut opened = Vec::with_capacity(inputs.len());
    for input in &inputs {
        opened.push(open_segment(sstable_store, input).await?);
    }
    let merged = spawn_blocking(move || {
        let segments: Vec<&OpenedSegment> = opened.iter().map(|s| &s.segment).collect();
        merge_segments(&segments)
    })
    .await?;
    let added_segments = match merged {
        Some(merged) => {
            vec![upload_segment(sstable_store, object_id_manager, epoch, merged).await?]
        }
        None => vec![],
    };
    Ok(MaintenanceResult {
        removed_segments: inputs.iter().map(|input| input.object_id).collect(),
        added_segments,
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use risingwave_common::fulltext::{
        Analyzer, analyze_phrase, analyze_query, document_matches, document_phrase_matches,
        tokenize_document,
    };
    use risingwave_common::types::ScalarImpl;
    use risingwave_common::util::epoch::test_epoch;
    use risingwave_full_text::FullTextClause;
    use risingwave_pb::catalog::PbFullTextIndexInfo;

    use super::*;
    use crate::hummock::full_text::objects::search;
    use crate::hummock::full_text::objects::tests::TestFileIds;
    use crate::hummock::iterator::test_utils::mock_sstable_store;

    fn new_index() -> FullTextIndex {
        FullTextIndex::new(&PbFullTextIndexInfo::default())
    }

    async fn search_keys(
        store: &SstableStoreRef,
        index: &FullTextIndex,
        token: &str,
    ) -> Vec<Bytes> {
        search(
            store,
            index,
            vec![FullTextClause::All(vec![token.to_owned()])],
            None,
        )
        .await
        .unwrap()
    }

    #[cfg(not(madsim))]
    #[tokio::test]
    async fn test_full_text_maintenance_survives_exhausted_seal_budget() {
        let store = mock_sstable_store().await;
        let mut writer = FullTextIndexWriter::new(
            1.into(),
            &new_index(),
            test_epoch(1),
            store,
            Arc::new(TestFileIds::default()),
            0,
        );
        tokio::spawn(async move {
            let delete_file_id = 1.into();
            let maintenance = tokio::spawn(async move {
                Ok(MaintenanceResult {
                    consumed_delete_files: vec![delete_file_id],
                    ..Default::default()
                })
            });
            while !maintenance.is_finished() {
                tokio::task::yield_now().await;
            }
            writer.maintenance = Some(maintenance);
            while tokio::task::coop::has_budget_remaining() {
                tokio::task::consume_budget().await;
            }

            assert!(writer.seal_current_epoch(test_epoch(2)).is_none());
            assert!(writer.maintenance.is_some());

            tokio::task::yield_now().await;
            let add = writer.seal_current_epoch(test_epoch(3)).unwrap();
            assert_eq!(add.consumed_delete_files, [delete_file_id]);
            assert!(writer.maintenance.is_none());
            assert!(writer.seal_current_epoch(test_epoch(4)).is_none());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_simple_analyzer_index_matches_scan() {
        let analyzer = Analyzer::Simple;
        let keyword_cases: &[(&str, &[u8], &[u8])] = &[
            ("HTTPServer", &[0], &[0]),
            ("http server", &[0, 1], &[0, 1]),
            ("STRASSE", &[0, 1], &[0, 1]),
            ("库", &[0, 1], &[0, 1]),
            ("库连", &[0], &[]),
            ("据库 超时", &[0, 1], &[0, 1]),
            ("京タ", &[2], &[2]),
            ("数库", &[], &[]),
        ];
        let phrase_cases: &[(&str, &[u8], &[u8])] = &[
            ("HTTPServer straße", &[0], &[0]),
            ("server STRASSE", &[0, 1], &[0, 1]),
            ("http server", &[1], &[1]),
            ("数据库连接", &[0], &[]),
            ("数据库 连接", &[0, 1], &[0, 1]),
            // A break in the query does not require one in the document.
            ("数据 库", &[0, 1], &[0, 1]),
            ("数据超时", &[], &[]),
        ];
        let store = mock_sstable_store().await;
        let ids: ObjectIndexFileIdManagerRef = Arc::new(TestFileIds::default());
        for (table_id, is_jsonb, documents) in [
            (
                1_u32,
                false,
                [
                    ScalarImpl::Utf8("HTTPServer Straße 数据库连接超时".into()),
                    ScalarImpl::Utf8("http server STRASSE 数据库 连接超时".into()),
                    ScalarImpl::Utf8("東京タワー".into()),
                ],
            ),
            (
                2,
                true,
                [
                    ScalarImpl::Jsonb(
                        r#"["HTTPServer","Straße","数据库","连接超时"]"#.parse().unwrap(),
                    ),
                    ScalarImpl::Jsonb(
                        r#"{"tag":"http server ＳＴＲＡＳＳＥ","msg":["数据库","连接超时"]}"#
                            .parse()
                            .unwrap(),
                    ),
                    ScalarImpl::Jsonb(r#"{"place":"東京タワー"}"#.parse().unwrap()),
                ],
            ),
        ] {
            let mut index = FullTextIndex::new(&PbFullTextIndexInfo {
                analyzer: analyzer.name().into(),
            });
            let mut writer = FullTextIndexWriter::new(
                table_id.into(),
                &index,
                test_epoch(1),
                store.clone(),
                ids.clone(),
                0,
            );
            for (id, document) in documents.iter().enumerate() {
                let key = Bytes::copy_from_slice(&[u8::try_from(id).unwrap()]);
                writer
                    .insert_document(key, &mut |emit| {
                        tokenize_document(analyzer, document.as_scalar_ref_impl(), emit);
                    })
                    .unwrap();
            }
            writer.flush().await.unwrap();
            index.apply_add(&writer.seal_current_epoch(test_epoch(2)).unwrap());
            let cases = (keyword_cases.iter().map(|case| (case, false)))
                .chain(phrase_cases.iter().map(|case| (case, true)));
            for (&(query, text_ids, jsonb_ids), phrase) in cases {
                let expected = if is_jsonb { jsonb_ids } else { text_ids };
                let clause = if phrase {
                    FullTextClause::Phrase(analyze_phrase(analyzer, query))
                } else {
                    FullTextClause::All(analyze_query(analyzer, query))
                };
                let scanned = documents
                    .iter()
                    .enumerate()
                    .filter(|(_, doc)| {
                        let doc = doc.as_scalar_ref_impl();
                        match &clause {
                            FullTextClause::All(tokens) => document_matches(analyzer, doc, tokens),
                            FullTextClause::Phrase(tokens) => {
                                document_phrase_matches(analyzer, doc, tokens)
                            }
                        }
                    })
                    .map(|(id, _)| u8::try_from(id).unwrap())
                    .collect::<Vec<_>>();
                let mut indexed = search(&store, &index, vec![clause], None)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|key| key[0])
                    .collect::<Vec<_>>();
                indexed.sort_unstable();
                assert_eq!(scanned, expected, "{query} phrase={phrase}");
                assert_eq!(indexed, expected, "{query} phrase={phrase}");
            }
        }
    }

    #[tokio::test]
    async fn test_deletes_across_flushes_in_one_epoch() {
        let store = mock_sstable_store().await;
        let ids: ObjectIndexFileIdManagerRef = Arc::new(TestFileIds::default());
        let mut index = new_index();
        let epoch = test_epoch(1);
        let mut writer =
            FullTextIndexWriter::new(1.into(), &index, epoch, store.clone(), ids.clone(), 0);
        let replaced = Bytes::from_static(b"replace");
        let removed = Bytes::from_static(b"remove");
        let kept = Bytes::from_static(b"keep");
        for key in [&replaced, &removed, &kept] {
            writer
                .insert_document(key.clone(), &mut |emit| emit(0, "old"))
                .unwrap();
        }
        writer.flush().await.unwrap();
        writer.delete_document(replaced.clone()).unwrap();
        writer
            .insert_document(replaced.clone(), &mut |emit| emit(0, "new"))
            .unwrap();
        writer.flush().await.unwrap();
        writer.delete_document(removed).unwrap();
        writer.flush().await.unwrap();
        // Nothing is buffered, so this flush does not take a flush offset.
        writer.flush().await.unwrap();

        let add = writer.seal_current_epoch(test_epoch(2)).unwrap();
        assert_eq!(
            add.added_segments
                .iter()
                .map(|s| s.epoch)
                .collect::<Vec<_>>(),
            [epoch, epoch + 1]
        );
        assert_eq!(
            add.added_delete_files
                .iter()
                .map(|f| f.epoch)
                .collect::<Vec<_>>(),
            [epoch + 1, epoch + 2]
        );
        index.apply_add(&add);
        assert_eq!(
            search_keys(&store, &index, "old").await,
            std::slice::from_ref(&kept)
        );
        assert_eq!(
            search_keys(&store, &index, "new").await,
            std::slice::from_ref(&replaced)
        );

        // Resolving the delete files later gives the same result.
        let result = resolve_deletes(
            &store,
            &ids,
            index.segments.clone(),
            index.pending_delete_files.clone(),
        )
        .await
        .unwrap();
        assert_eq!(result.deletion_vector_updates.len(), 1);
        assert_eq!(
            result.deletion_vector_updates[0].0,
            add.added_segments[0].object_id
        );
        assert_eq!(result.deletion_vector_updates[0].1.num_deleted, 2);
        index.apply_add(&FullTextIndexAdd {
            deletion_vector_updates: result.deletion_vector_updates,
            consumed_delete_files: result.consumed_delete_files,
            ..Default::default()
        });
        assert!(index.pending_delete_files.is_empty());
        assert_eq!(search_keys(&store, &index, "old").await, [kept]);
        assert_eq!(search_keys(&store, &index, "new").await, [replaced]);
    }

    #[tokio::test]
    async fn test_try_flush_above_threshold() {
        let store = mock_sstable_store().await;
        let mut index = new_index();
        let epoch = test_epoch(1);
        let mut writer = FullTextIndexWriter::new(
            1.into(),
            &index,
            epoch,
            store.clone(),
            Arc::new(TestFileIds::default()),
            4096,
        );
        writer
            .insert_document(Bytes::from_static(b"small"), &mut |emit| emit(0, "term"))
            .unwrap();
        ObjectIndexWriterImpl::try_flush(&mut writer).await.unwrap();
        // The buffer stays open across epochs while it is small.
        assert!(writer.seal_current_epoch(test_epoch(2)).is_none());

        let epoch = test_epoch(2);
        for i in 0..2u32 {
            for j in 0..1000u32 {
                let key = Bytes::from(format!("{i}-{j:04}"));
                writer
                    .insert_document(key, &mut |emit| emit(0, &format!("token{j}")))
                    .unwrap();
            }
            ObjectIndexWriterImpl::try_flush(&mut writer).await.unwrap();
        }
        // A delete of a flushed document only counts toward the threshold with its key size.
        writer
            .delete_document(Bytes::from(vec![b'0'; 5000]))
            .unwrap();
        ObjectIndexWriterImpl::try_flush(&mut writer).await.unwrap();
        writer.flush().await.unwrap();
        let add = writer.seal_current_epoch(test_epoch(3)).unwrap();
        assert_eq!(
            add.added_segments
                .iter()
                .map(|s| s.epoch)
                .collect::<Vec<_>>(),
            [epoch, epoch + 1]
        );
        assert_eq!(
            add.added_delete_files
                .iter()
                .map(|f| f.epoch)
                .collect::<Vec<_>>(),
            [epoch + 2]
        );
        index.apply_add(&add);
        assert_eq!(
            search_keys(&store, &index, "term").await,
            [Bytes::from_static(b"small")]
        );
        assert_eq!(search_keys(&store, &index, "token7").await.len(), 2);
    }

    #[tokio::test]
    async fn test_failed_full_text_flush_cannot_be_retried_or_sealed() {
        for fail_at in [0, 1] {
            let store = mock_sstable_store().await;
            let index = new_index();
            let mut writer = FullTextIndexWriter::new(
                1.into(),
                &index,
                test_epoch(1),
                store,
                Arc::new(TestFileIds::failing_at(fail_at)),
                0,
            );
            // Fail before uploading the segment, or after its upload but before the delete file.
            writer
                .insert_document(Bytes::from_static(b"new"), &mut |emit| emit(0, "term"))
                .unwrap();
            writer.delete_document(Bytes::from_static(b"old")).unwrap();
            assert!(writer.flush().await.is_err());
            assert!(writer.flush().await.is_err());
            assert!(writer.delete_document(Bytes::from_static(b"new")).is_err());
            assert!(
                risingwave_common::util::panic::rw_catch_unwind(std::panic::AssertUnwindSafe(
                    || {
                        writer.seal_current_epoch(test_epoch(2));
                    }
                ))
                .is_err()
            );
        }
    }

    /// A segment with 10 documents.
    fn test_segment(epoch: u64, file_size: u64, num_deleted: u64) -> FullTextSegmentInfo {
        FullTextSegmentInfo {
            object_id: epoch.into(),
            file_size,
            segment_meta: Bytes::new(),
            num_docs: 10,
            epoch,
            min_key: Bytes::from_static(b"a"),
            max_key: Bytes::from_static(b"z"),
            deletion_vector: (num_deleted > 0).then_some(FullTextDeletionVectorInfo {
                object_id: (100 + epoch).into(),
                file_size: 16,
                num_deleted,
                created_at: 0,
            }),
            created_at: 0,
        }
    }

    #[test]
    fn test_merge_input_size_limit() {
        let picked_epochs = |segments: Vec<FullTextSegmentInfo>| {
            let mut index = FullTextIndex::new(&Default::default());
            index.segments = segments;
            pick_merge_inputs(&index)
                .unwrap()
                .into_iter()
                .map(|segment| segment.epoch)
                .collect::<Vec<_>>()
        };

        // Mostly-deleted segments are taken up to and including the limit.
        let half = MERGE_MAX_INPUT_BYTES / 2;
        let rewrite = |sizes: &[u64]| {
            let segments = sizes.iter().enumerate();
            picked_epochs(
                segments
                    .map(|(i, size)| test_segment(i as u64 + 1, *size, 8))
                    .collect(),
            )
        };
        assert_eq!(rewrite(&[half, half, 1]), [1, 2]);
        assert_eq!(rewrite(&[half, half + 1, 1]), [1]);
        // A segment above the limit is still rewritten, but alone.
        assert_eq!(rewrite(&[MERGE_MAX_INPUT_BYTES + 1, 1]), [1]);

        // Small segments are merged from the smallest one.
        let size = SMALL_SEGMENT_BYTES - 1;
        let small = (1..=8).map(|epoch| test_segment(epoch, size - epoch, 0));
        assert_eq!(picked_epochs(small.collect()), [8, 7, 6, 5]);
    }

    #[test]
    fn test_merge_inputs_before_oldest_pending_delete() {
        let mut index = FullTextIndex::new(&Default::default());
        for epoch in 1..=10 {
            // A rewrite would take priority, but this segment is at the cutoff.
            let num_deleted = if epoch == 9 { 8 } else { 0 };
            index.segments.push(test_segment(epoch, 100, num_deleted));
        }
        for epoch in [10, 9] {
            index.pending_delete_files.push(FullTextDeleteFileInfo {
                object_id: (20 + epoch).into(),
                file_size: 16,
                epoch,
                num_keys: 1,
                min_key: Bytes::from_static(b"a"),
                max_key: Bytes::from_static(b"a"),
                created_at: 0,
            });
        }
        let picked = pick_merge_inputs(&index).unwrap();
        assert_eq!(
            picked.into_iter().map(|s| s.epoch).collect::<Vec<_>>(),
            (1..=8).collect::<Vec<_>>()
        );

        index.pending_delete_files[1].epoch = 8;
        assert!(pick_merge_inputs(&index).is_none());

        index.pending_delete_files.clear();
        let picked = pick_merge_inputs(&index).unwrap();
        assert_eq!(picked.len(), 1);
        assert_eq!(picked[0].epoch, 9);
    }
}
