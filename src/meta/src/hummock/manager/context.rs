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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use fail::fail_point;
use itertools::Itertools;
use risingwave_common::catalog::TableId;
use risingwave_hummock_sdk::full_text_index::FullTextIndexDelta;
use risingwave_hummock_sdk::vector_index::VectorIndexDelta;
use risingwave_hummock_sdk::version::HummockVersion;
use risingwave_hummock_sdk::{
    HummockContextId, HummockRawObjectId, HummockSstableObjectId, HummockVersionId,
    INVALID_VERSION_ID, LocalSstableInfo,
};
use risingwave_meta_model::hummock_gc_history;
use risingwave_pb::hummock::{HummockPinnedVersion, ValidationTask};
use sea_orm::{ColumnTrait, DatabaseConnection, EntityTrait, QueryFilter};

use crate::controller::SqlMetaStore;
use crate::hummock::HummockManager;
use crate::hummock::error::{Error, Result};
use crate::hummock::manager::commit_multi_var;
use crate::hummock::manager::worker::{HummockManagerEvent, HummockManagerEventSender};
use crate::hummock::metrics_utils::trigger_pin_unpin_version_state;
use crate::manager::{META_NODE_ID, MetadataManager};
use crate::model::BTreeMapTransaction;
use crate::rpc::metrics::MetaMetrics;

const GC_HISTORY_QUERY_BATCH_SIZE: usize = 1000;

/// `HummockVersionSafePoint` prevents hummock versions GE than it from being GC.
/// It's used by meta node itself to temporarily pin versions.
/// It also keeps changelog references removed during its lifetime in a separate tracker.
pub struct HummockVersionSafePoint {
    pub id: HummockVersionId,
    event_sender: HummockManagerEventSender,
    _change_log_guard: super::gc::change_log_retention::ChangeLogObjectGuard,
}

impl Drop for HummockVersionSafePoint {
    fn drop(&mut self) {
        if self
            .event_sender
            .send(HummockManagerEvent::DropSafePoint(self.id))
            .is_err()
        {
            tracing::debug!("failed to drop hummock version safe point {}", self.id);
        }
    }
}

#[derive(Default)]
pub(super) struct ContextInfo {
    pub pinned_versions: BTreeMap<HummockContextId, HummockPinnedVersion>,
    /// `version_safe_points` is similar to `pinned_versions` expect for being a transient state.
    pub version_safe_points: Vec<HummockVersionId>,
}

impl ContextInfo {
    /// Release resources pinned by these contexts, including:
    /// - Version
    /// - Snapshot
    async fn release_contexts(
        &mut self,
        context_ids: impl AsRef<[HummockContextId]>,
        meta_store_ref: SqlMetaStore,
    ) -> Result<()> {
        fail_point!("release_contexts_metastore_err", |_| Err(Error::MetaStore(
            anyhow::anyhow!("failpoint metastore error")
        )));
        fail_point!("release_contexts_internal_err", |_| Err(Error::Internal(
            anyhow::anyhow!("failpoint internal error")
        )));

        let mut pinned_versions = BTreeMapTransaction::new(&mut self.pinned_versions);
        for context_id in context_ids.as_ref() {
            pinned_versions.remove(*context_id);
        }
        commit_multi_var!(meta_store_ref, pinned_versions)?;

        Ok(())
    }
}

impl HummockManager {
    pub async fn release_contexts(
        &self,
        context_ids: impl AsRef<[HummockContextId]>,
    ) -> Result<()> {
        let mut context_info = self
            .context_info
            .write_with_process_name("release_contexts")
            .await;
        context_info
            .release_contexts(context_ids, self.env.meta_store())
            .await?;
        #[cfg(test)]
        {
            drop(context_info);
            self.check_state_consistency().await;
        }
        Ok(())
    }

    /// Checks whether `context_id` is valid.
    pub async fn check_context(&self, context_id: HummockContextId) -> Result<bool> {
        Ok(self
            .context_info
            .read_with_process_name("check_context")
            .await
            .check_context(context_id, &self.metadata_manager)
            .await)
    }

    async fn check_context_with_meta_node(
        &self,
        context_id: HummockContextId,
        context_info: &ContextInfo,
    ) -> Result<()> {
        if context_id == META_NODE_ID {
            // Using the preserved meta id is allowed.
        } else if !context_info
            .check_context(context_id, &self.metadata_manager)
            .await
        {
            // The worker is not found in cluster.
            return Err(Error::InvalidContext(context_id));
        }
        Ok(())
    }

    #[cfg(any(test, feature = "test"))]
    pub async fn get_min_pinned_version_id(&self) -> HummockVersionId {
        self.context_info
            .read_with_process_name("get_min_pinned_version_id")
            .await
            .min_pinned_version_id()
    }
}

impl ContextInfo {
    /// Checks whether `context_id` is valid.
    ///
    /// Need `&self` to sync with `release_context`
    pub(super) async fn check_context(
        &self,
        context_id: HummockContextId,
        metadata_manager: &MetadataManager,
    ) -> bool {
        // Worker existence is kept in memory and updated under the cluster controller lock, so
        // checking it does not need a meta store query.
        metadata_manager
            .get_worker_info_by_id(context_id)
            .await
            .is_some()
    }
}

impl HummockManager {
    /// Release invalid contexts, aka worker node ids which are no longer valid in `ClusterManager`.
    pub(super) async fn release_invalid_contexts(&self) -> Result<Vec<HummockContextId>> {
        let (active_context_ids, mut context_info) = {
            let compaction_guard = self
                .compaction
                .read_with_process_name("release_invalid_contexts")
                .await;
            let context_info = self
                .context_info
                .write_with_process_name("release_invalid_contexts")
                .await;
            let mut active_context_ids = HashSet::new();
            active_context_ids.extend(
                compaction_guard
                    .compact_task_assignment
                    .values()
                    .map(|c| c.context_id),
            );
            active_context_ids.extend(context_info.pinned_versions.keys());
            (active_context_ids, context_info)
        };

        let mut invalid_context_ids = vec![];
        for active_context_id in &active_context_ids {
            if !context_info
                .check_context(*active_context_id, &self.metadata_manager)
                .await
            {
                invalid_context_ids.push(*active_context_id);
            }
        }

        context_info
            .release_contexts(&invalid_context_ids, self.env.meta_store())
            .await?;

        Ok(invalid_context_ids)
    }

    pub async fn commit_epoch_sanity_check(
        &self,
        tables_to_commit: &HashMap<TableId, u64>,
        sstables: &[LocalSstableInfo],
        vector_index_delta: &HashMap<TableId, VectorIndexDelta>,
        full_text_index_delta: &HashMap<TableId, FullTextIndexDelta>,
        sst_to_context: &HashMap<HummockSstableObjectId, HummockContextId>,
        current_version: &HummockVersion,
    ) -> Result<()> {
        use risingwave_pb::hummock::subscribe_compaction_event_response::Event as ResponseEvent;

        let context_info = self
            .context_info
            .read_with_process_name("commit_epoch_sanity_check")
            .await;
        let mut checked_contexts = HashSet::new();
        for (sst_id, context_id) in sst_to_context {
            if !checked_contexts.insert(*context_id) {
                continue;
            }
            #[cfg(test)]
            {
                if *context_id == crate::manager::META_NODE_ID {
                    continue;
                }
            }
            if !context_info
                .check_context(*context_id, &self.metadata_manager)
                .await
            {
                return Err(Error::InvalidSst(*sst_id));
            }
        }
        drop(context_info);

        // sanity check on monotonically increasing table committed epoch
        for (table_id, committed_epoch) in tables_to_commit {
            if let Some(info) = current_version.state_table_info.info().get(table_id)
                && *committed_epoch <= info.committed_epoch
            {
                return Err(anyhow::anyhow!(
                    "table {} Epoch {} <= committed_epoch {}",
                    table_id,
                    committed_epoch,
                    info.committed_epoch,
                )
                .into());
            }
        }

        let new_index_objects = vector_index_delta
            .values()
            .flat_map(|delta| delta.newly_added_objects())
            .chain(
                full_text_index_delta
                    .values()
                    .flat_map(|delta| delta.newly_added_objects()),
            );
        let new_objects = sstables
            .iter()
            .map(|s| (s.sst_info.object_id.as_raw(), s.created_at))
            .chain(new_index_objects.map(|object| (object.object_id.as_raw(), object.created_at)))
            .collect_vec();
        self.check_objects_not_gced(&new_objects).await?;

        async {
            if !self.env.opts.enable_committed_sst_sanity_check {
                return;
            }
            if sstables.is_empty() {
                return;
            }
            let compactor = match self.compactor_manager.next_compactor() {
                None => {
                    tracing::warn!("Skip committed SST sanity check due to no available worker");
                    return;
                }
                Some(compactor) => compactor,
            };
            let sst_infos = sstables
                .iter()
                .map(|LocalSstableInfo { sst_info, .. }| sst_info.clone())
                .collect_vec();
            if compactor
                .send_event(
                    #[expect(deprecated)]
                    ResponseEvent::ValidationTask(ValidationTask {
                        sst_infos: sst_infos.into_iter().map(|sst| sst.into()).collect_vec(),
                        sst_id_to_worker_id: sst_to_context
                            .iter()
                            .map(|(object_id, worker_id)| (*object_id, *worker_id))
                            .collect(),
                    }),
                )
                .is_err()
            {
                tracing::warn!("Skip committed SST sanity check due to send failure");
            }
        }
        .await;
        Ok(())
    }

    pub async fn release_meta_context(&self) -> Result<()> {
        self.release_contexts([META_NODE_ID]).await
    }

    pub(crate) async fn report_compaction_sanity_check(
        &self,
        object_timestamps: &HashMap<HummockSstableObjectId, u64>,
    ) -> Result<()> {
        let objects = object_timestamps
            .iter()
            .map(|(object_id, created_at)| (object_id.as_raw(), *created_at))
            .collect_vec();
        self.check_objects_not_gced(&objects).await
    }

    /// Ensures that full GC has not deleted any of the uploaded objects, given as
    /// `(object_id, created_at)`, before they are added to a version.
    ///
    /// The caller must hold the versioning lock, which synchronizes this check with the final
    /// deletion decision of GC in `finalize_objects_to_delete`.
    async fn check_objects_not_gced(&self, objects: &[(HummockRawObjectId, u64)]) -> Result<()> {
        // HummockManager::now requires a write to the meta store. Thus, it should be avoided whenever feasible.
        if objects.is_empty() {
            return Ok(());
        }
        let now = self.now().await?;
        check_object_retention(now, self.env.opts.min_sst_retention_time_sec, objects)?;
        if self.env.opts.gc_history_retention_time_sec != 0 {
            let ids = objects.iter().map(|(object_id, _)| *object_id);
            check_gc_history(&self.meta_store_ref().conn, ids).await?;
        }
        Ok(())
    }
}

fn check_object_retention(
    now: u64,
    retention_sec: u64,
    objects: &[(HummockRawObjectId, u64)],
) -> Result<()> {
    let retention_watermark = now.saturating_sub(retention_sec);
    for (object_id, created_at) in objects {
        if *created_at < retention_watermark {
            return Err(anyhow::anyhow!("object {object_id} is rejected from being committed since it's below watermark: object timestamp {created_at}, meta node timestamp {now}, retention_sec {retention_sec}, watermark {retention_watermark}").into());
        }
    }
    Ok(())
}

async fn check_gc_history(
    db: &DatabaseConnection,
    object_ids: impl IntoIterator<Item = HummockRawObjectId>,
) -> Result<()> {
    // All object types share one ID space. The GC history stores raw IDs in an SST ID column.
    let object_ids = object_ids
        .into_iter()
        .map(|id| HummockSstableObjectId::new(id.as_raw_id()))
        .collect_vec();
    let mut expired_object_ids = Vec::new();
    for object_ids in object_ids.chunks(GC_HISTORY_QUERY_BATCH_SIZE) {
        expired_object_ids.extend(
            hummock_gc_history::Entity::find()
                .filter(hummock_gc_history::Column::ObjectId.is_in(object_ids.iter().copied()))
                .all(db)
                .await?,
        );
    }
    if expired_object_ids.is_empty() {
        return Ok(());
    }
    tracing::error!(
        ?expired_object_ids,
        "new objects are rejected because they have already been GCed"
    );
    Err(Error::ObjectGced(expired_object_ids[0].object_id.as_raw()))
}

// pin and unpin method
impl HummockManager {
    /// Pin the current greatest hummock version. The pin belongs to `context_id`
    /// and will be unpinned when `context_id` is invalidated.
    pub async fn pin_version(&self, context_id: HummockContextId) -> Result<Arc<HummockVersion>> {
        let versioning = self.versioning.read_with_process_name("pin_version").await;
        let mut context_info = self
            .context_info
            .write_with_process_name("pin_version")
            .await;
        self.check_context_with_meta_node(context_id, &context_info)
            .await?;
        let mut pinned_versions = BTreeMapTransaction::new(&mut context_info.pinned_versions);
        let mut context_pinned_version = pinned_versions.new_entry_txn_or_default(
            context_id,
            HummockPinnedVersion {
                context_id,
                min_pinned_id: INVALID_VERSION_ID,
            },
        );
        let version_id = versioning.current_version.id;
        let ret = versioning.current_version.clone();
        if context_pinned_version.min_pinned_id == INVALID_VERSION_ID
            || context_pinned_version.min_pinned_id > version_id
        {
            context_pinned_version.min_pinned_id = version_id;
            commit_multi_var!(self.meta_store_ref(), context_pinned_version)?;
            trigger_pin_unpin_version_state(&self.metrics, &context_info.pinned_versions);
        }

        #[cfg(test)]
        {
            drop(context_info);
            drop(versioning);
            self.check_state_consistency().await;
        }

        Ok(ret)
    }

    /// Unpin all pins which belongs to `context_id` and has an id which is older than
    /// `unpin_before`. All versions >= `unpin_before` will be treated as if they are all pinned by
    /// this `context_id` so they will not be vacuumed.
    pub async fn unpin_version_before(
        &self,
        context_id: HummockContextId,
        unpin_before: HummockVersionId,
    ) -> Result<()> {
        let mut context_info = self
            .context_info
            .write_with_process_name("unpin_version_before")
            .await;
        self.check_context_with_meta_node(context_id, &context_info)
            .await?;
        let mut pinned_versions = BTreeMapTransaction::new(&mut context_info.pinned_versions);
        let mut context_pinned_version = pinned_versions.new_entry_txn_or_default(
            context_id,
            HummockPinnedVersion {
                context_id,
                min_pinned_id: HummockVersionId::default(),
            },
        );
        assert!(
            context_pinned_version.min_pinned_id <= unpin_before,
            "val must be monotonically non-decreasing. old = {}, new = {}.",
            context_pinned_version.min_pinned_id,
            unpin_before
        );
        context_pinned_version.min_pinned_id = unpin_before;
        commit_multi_var!(self.meta_store_ref(), context_pinned_version)?;
        trigger_pin_unpin_version_state(&self.metrics, &context_info.pinned_versions);

        #[cfg(test)]
        {
            drop(context_info);
            self.check_state_consistency().await;
        }

        Ok(())
    }
}

// safe point
impl HummockManager {
    pub async fn register_safe_point(&self) -> HummockVersionSafePoint {
        let versioning = self
            .versioning
            .read_with_process_name("register_safe_point")
            .await;
        let mut wl = self
            .context_info
            .write_with_process_name("register_safe_point")
            .await;
        let safe_point = HummockVersionSafePoint {
            id: versioning.current_version.id,
            event_sender: self.event_sender.clone(),
            _change_log_guard: self.gc_manager.change_log_retention.pin(false),
        };
        wl.version_safe_points.push(safe_point.id);
        trigger_safepoint_stat(&self.metrics, &wl.version_safe_points);
        safe_point
    }

    pub async fn unregister_safe_point(&self, safe_point: HummockVersionId) {
        let mut wl = self
            .context_info
            .write_with_process_name("unregister_safe_point")
            .await;
        let version_safe_points = &mut wl.version_safe_points;
        if let Some(pos) = version_safe_points.iter().position(|sp| *sp == safe_point) {
            version_safe_points.remove(pos);
        }
        trigger_safepoint_stat(&self.metrics, &wl.version_safe_points);
    }
}

fn trigger_safepoint_stat(metrics: &MetaMetrics, safepoints: &[HummockVersionId]) {
    if let Some(sp) = safepoints.iter().min() {
        metrics.min_safepoint_version_id.set(sp.as_i64_id());
    } else {
        metrics.min_safepoint_version_id.set(u64::MAX as _);
    }
}

#[cfg(test)]
mod tests {
    use risingwave_hummock_sdk::full_text_index::{
        FullTextDeleteFileInfo, FullTextDeletionVectorInfo, FullTextIndexAdd, FullTextSegmentInfo,
    };
    use risingwave_hummock_sdk::vector_index::{
        HnswFlatIndexAdd, HnswGraphFileInfo, VectorFileInfo, VectorIndexAdd, VectorStoreInfoDelta,
    };
    use sea_orm::ActiveModelTrait;
    use sea_orm::ActiveValue::Set;
    use thiserror_ext::AsReport;

    use super::*;
    use crate::hummock::test_utils::setup_compute_env;

    #[tokio::test]
    async fn test_check_gc_history_in_batches() {
        let (env, ..) = setup_compute_env(80).await;
        let object_ids = (1..=GC_HISTORY_QUERY_BATCH_SIZE as u64 + 1)
            .map(HummockRawObjectId::new)
            .collect_vec();
        let expired_object_id = *object_ids.last().unwrap();
        hummock_gc_history::ActiveModel {
            object_id: Set(expired_object_id.as_raw_id().into()),
            mark_delete_at: Set(Default::default()),
        }
        .insert(&env.meta_store_ref().conn)
        .await
        .unwrap();

        let error = check_gc_history(&env.meta_store_ref().conn, object_ids)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::ObjectGced(id) if id == expired_object_id));
    }

    #[tokio::test]
    async fn test_commit_epoch_rejects_gced_vector_index_objects() {
        let (env, hummock_manager, ..) = setup_compute_env(80).await;
        let now = hummock_manager.now().await.unwrap();
        let expired = now - env.opts.min_sst_retention_time_sec - 1;
        let gced_object_id = 3;
        hummock_gc_history::ActiveModel {
            object_id: Set(gced_object_id.into()),
            mark_delete_at: Set(Default::default()),
        }
        .insert(&env.meta_store_ref().conn)
        .await
        .unwrap();

        let check = async |vector_file: (u64, u64), graph_file: (u64, u64)| {
            let add = VectorIndexAdd::HnswFlat(HnswFlatIndexAdd {
                vector_store_info_delta: VectorStoreInfoDelta {
                    next_vector_id: 1,
                    added_vector_files: vec![VectorFileInfo {
                        object_id: vector_file.0.into(),
                        file_size: 1,
                        start_vector_id: 0,
                        vector_count: 1,
                        meta_offset: 0,
                        created_at: vector_file.1,
                    }],
                },
                graph_file: HnswGraphFileInfo {
                    object_id: graph_file.0.into(),
                    file_size: 1,
                    created_at: graph_file.1,
                },
            });
            hummock_manager
                .commit_epoch_sanity_check(
                    &HashMap::new(),
                    &[],
                    &HashMap::from([(1.into(), VectorIndexDelta::Adds(vec![add]))]),
                    &HashMap::new(),
                    &HashMap::new(),
                    &hummock_manager.get_current_version().await,
                )
                .await
        };

        check((1, now), (2, now)).await.unwrap();
        for result in [
            check((1, expired), (2, now)).await,
            check((1, now), (2, expired)).await,
        ] {
            let error = result.unwrap_err().to_report_string();
            assert!(error.contains("below watermark"), "{error}");
        }
        for result in [
            check((gced_object_id, now), (2, now)).await,
            check((1, now), (gced_object_id, now)).await,
        ] {
            let error = result.unwrap_err();
            assert!(matches!(error, Error::ObjectGced(id) if id == gced_object_id));
        }
    }
    #[tokio::test]
    async fn test_commit_epoch_rejects_gced_full_text_index_objects() {
        let (env, hummock_manager, ..) = setup_compute_env(80).await;
        let now = hummock_manager.now().await.unwrap();
        let expired = now - env.opts.min_sst_retention_time_sec - 1;
        let gced_object_id = 10;
        hummock_gc_history::ActiveModel {
            object_id: Set(gced_object_id.into()),
            mark_delete_at: Set(Default::default()),
        }
        .insert(&env.meta_store_ref().conn)
        .await
        .unwrap();

        // `(object_id, created_at)` of a segment, its deletion vector, a deletion vector of an
        // existing segment, and a delete file.
        let check = async |[segment, segment_dv, updated_dv, delete_file]: [(u64, u64); 4]| {
            let deletion_vector =
                |(object_id, created_at): (u64, u64)| FullTextDeletionVectorInfo {
                    object_id: object_id.into(),
                    file_size: 1,
                    num_deleted: 1,
                    created_at,
                };
            let add = FullTextIndexAdd {
                added_segments: vec![FullTextSegmentInfo {
                    object_id: segment.0.into(),
                    file_size: 1,
                    segment_meta: Default::default(),
                    num_docs: 2,
                    epoch: 1,
                    min_key: Default::default(),
                    max_key: Default::default(),
                    deletion_vector: Some(deletion_vector(segment_dv)),
                    created_at: segment.1,
                }],
                deletion_vector_updates: vec![(5.into(), deletion_vector(updated_dv))],
                added_delete_files: vec![FullTextDeleteFileInfo {
                    object_id: delete_file.0.into(),
                    file_size: 1,
                    epoch: 1,
                    num_keys: 1,
                    min_key: Default::default(),
                    max_key: Default::default(),
                    created_at: delete_file.1,
                }],
                ..Default::default()
            };
            hummock_manager
                .commit_epoch_sanity_check(
                    &HashMap::new(),
                    &[],
                    &HashMap::new(),
                    &HashMap::from([(1.into(), FullTextIndexDelta::Adds(vec![add]))]),
                    &HashMap::new(),
                    &hummock_manager.get_current_version().await,
                )
                .await
        };

        let objects = [(1, now), (2, now), (3, now), (4, now)];
        check(objects).await.unwrap();
        for i in 0..objects.len() {
            let mut expired_objects = objects;
            expired_objects[i].1 = expired;
            let error = check(expired_objects).await.unwrap_err().to_report_string();
            assert!(error.contains("below watermark"), "{error}");

            let mut gced_objects = objects;
            gced_objects[i].0 = gced_object_id;
            let error = check(gced_objects).await.unwrap_err();
            assert!(matches!(error, Error::ObjectGced(id) if id == gced_object_id));
        }
    }
}
