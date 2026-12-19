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

//! Per-sink iceberg pk-index commit coordinator. This is a plain struct (no background task / mpsc): the
//! [`crate::manager::iceberg_pk_index_sink::IcebergPkIndexSinkManager`] holds one per registered sink behind a
//! per-sink async mutex and calls [`IcebergPkIndexSinkCoordinator::pre_commit`] / [`IcebergPkIndexSinkCoordinator::commit`]
//! directly from the barrier-completion path. The barrier path already serializes pre-commit/commit per
//! epoch, so the coordinator never needs its own request queue.
//!
//! [`IcebergPkIndexSinkCoordinator::init`] is synchronous with respect to registration: it loads the iceberg
//! catalog/table, reads `pending_sink_state`, and drains any recovered pending epoch via an iceberg
//! `overwrite_files` transaction, then makes the Iceberg schema match the sink catalog, BEFORE returning a
//! ready coordinator. Only once init completes does the sink start accepting live pre-commit/commit
//! calls and schema change checks.
//!
//! The two phases dispatched from `complete_barrier`:
//!
//! 1. `pre_commit` — reload the table, aggregate the reports, generate a `snapshot_id`, and persist
//!    the merged file list and the epoch's schema change, if any, under `pending_sink_state`.
//! 2. `commit` — run an iceberg `overwrite_files` transaction (keyed on the pre-generated `snapshot_id`
//!    for idempotency), then apply the epoch's schema change if it is not applied yet, then mark the
//!    row Committed and prune the prior epoch's row.
//!
//! On retry-exhausted commit failure the error propagates to the caller; the barrier then fails and the
//! meta-recovery path drops the coordinator, re-registers it (re-running `init`), and retries from the
//! persisted `pending_sink_state` rows.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use iceberg::Catalog;
use iceberg::spec::{
    DataContentType, DataFile, FormatVersion, ManifestContentType, SerializedDataFile, SnapshotRef,
    Struct, TableMetadata,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, FastAppendAction, Transaction};
use prost::Message;
use risingwave_common::catalog::{Field, RISINGWAVE_ICEBERG_COMMIT_EPOCH};
use risingwave_connector::connector_common::IcebergCommittedSnapshot;
use risingwave_connector::sink::catalog::SinkId;
use risingwave_connector::sink::iceberg::commit_retry::{self, CommitError, CommitRetryLogContext};
use risingwave_connector::sink::iceberg::{
    IcebergCommitResult, IcebergConfig, IcebergPositionDeleteCommitResult,
    check_schema_change_applied, commit_branch, prepare_schema_change_on_table,
    reconcile_table_schema, resolve_partition_type, serialize_data_files_default_spec,
    validate_schema_change,
};
use risingwave_meta_model::pending_sink_state::SinkState;
use risingwave_pb::connector_service::PbIcebergPkIndexPreCommitState;
use risingwave_pb::stream_plan::PbSinkSchemaChange;
use risingwave_pb::stream_service::PbIcebergPkIndexSinkRole;
use risingwave_pb::stream_service::barrier_complete_response::PbIcebergPkIndexSinkMetadata;
use sea_orm::DatabaseConnection;
use serde::{Deserialize, Serialize};
use thiserror_ext::AsReport;
use tokio::time::timeout;

use super::CompactionOverwrite;
use crate::manager::exactly_once_util::{
    clean_aborted_records, commit_and_prune_epoch, list_sink_states_ordered_by_epoch,
    persist_pre_commit_metadata,
};

/// Bound the init phase so a register call can't hang forever if the iceberg endpoint is unreachable;
/// on timeout `init` returns an error and registration fails (the caller surfaces it / retries).
const INIT_TIMEOUT: Duration = Duration::from_secs(60);

/// One epoch pre-committed but not yet committed: its data, if any, and the schema change committed
/// after the data, if any. The schema change is persisted with the epoch in `pending_sink_state`.
struct PendingEpoch {
    epoch: u64,
    data: Option<EpochCommit>,
    schema_change: Option<PbSinkSchemaChange>,
}

/// The data of one pre-committed epoch. Holds the decoded merged file
/// list and the pre-generated `snapshot_id`. The blob form ([`PbIcebergPkIndexPreCommitState`]) is only
/// materialized when persisting to `pending_sink_state`; in-memory we keep the structured form.
#[derive(Clone)]
struct EpochCommit {
    epoch: u64,
    merged: Arc<IcebergPkIndexSinkAggResult>,
    snapshot_id: i64,
    has_new_data: bool,
    /// Data + delete files already materialized during pre-commit backfill (partitioned tables
    /// only), in the `add_data_files` order expected by the commit. Flows straight into the commit
    /// so the files are not deserialized again. `None` on the recovery path (and for unpartitioned
    /// tables that skip backfill), where the commit materializes them from `merged` once.
    materialized_add_files: Option<Vec<DataFile>>,
    /// Whether the coordinator's table was loaded by this epoch's pre-commit, so the first commit
    /// attempt can skip reloading it. Recovered epochs reload first: their `snapshot_id` may
    /// already be committed, and the idempotency check must see the latest snapshots.
    staged_on_current_table: bool,
}

/// Per-sink iceberg pk-index commit coordinator. Owns the loaded iceberg catalog/table (reused across commits)
/// and the meta SQL connection (used for `pending_sink_state` exactly-once persistence).
pub struct IcebergPkIndexSinkCoordinator {
    sink_id: SinkId,
    db: DatabaseConnection,
    catalog: Arc<dyn Catalog>,
    table: Table,
    target_branch: String,
    retry_num: usize,
    /// The `order_key` of the sink, which dropped columns must not break.
    order_key: Option<String>,
    /// The epoch pre-committed but not yet committed, carried from `pre_commit` to the next `commit`.
    waiting_commit: Option<PendingEpoch>,
    prev_committed_epoch: Option<u64>,
    committed_data_file_partitions: Option<CommittedDataFilePartitions>,
}

impl IcebergPkIndexSinkCoordinator {
    #[cfg(all(test, not(madsim)))]
    pub(super) fn for_test(
        sink_id: SinkId,
        table: Table,
        catalog: Arc<dyn Catalog>,
        db: DatabaseConnection,
    ) -> Self {
        Self {
            sink_id,
            db,
            catalog,
            table,
            target_branch: "main".to_owned(),
            retry_num: 0,
            order_key: None,
            waiting_commit: None,
            prev_committed_epoch: None,
            committed_data_file_partitions: None,
        }
    }

    /// Build a ready-to-serve coordinator: load the iceberg catalog/table, recover any persisted pending
    /// state, drain recovered pending epochs to iceberg, and make the Iceberg schema match `columns`,
    /// the columns of the sink. Returns only once recovery is complete, so a successful return means
    /// the sink is ready to accept live pre-commit/commit calls and schema change checks.
    pub async fn init(
        sink_id: SinkId,
        iceberg_config: IcebergConfig,
        columns: Vec<Field>,
        db: DatabaseConnection,
    ) -> Result<Self> {
        let (catalog, table) = timeout(INIT_TIMEOUT, load_catalog_and_table(&iceberg_config))
            .await
            .map_err(|_| {
                anyhow!(
                    "iceberg pk-index sink coordinator for sink {} timed out after {}s loading iceberg catalog/table",
                    sink_id,
                    INIT_TIMEOUT.as_secs()
                )
            })?
            .with_context(|| format!("init iceberg pk-index sink coordinator for sink {}", sink_id))?;

        let (prev_committed_epoch, recovered) =
            recovery(&db, sink_id).await.with_context(|| {
                format!(
                    "recover pending state for iceberg pk-index sink {}",
                    sink_id
                )
            })?;

        let target_branch =
            commit_branch(iceberg_config.r#type.as_str(), iceberg_config.write_mode);
        let retry_num = iceberg_config.commit_retry_num as usize;

        let mut coordinator = Self {
            sink_id,
            db,
            catalog,
            table,
            target_branch,
            retry_num,
            order_key: iceberg_config.order_key.clone(),
            waiting_commit: None,
            prev_committed_epoch,
            committed_data_file_partitions: None,
        };

        for pending in recovered {
            coordinator.waiting_commit = Some(pending);
            coordinator
                .commit()
                .await
                .with_context(|| format!("drain recovered pending epoch for sink {}", sink_id))?;
        }

        // Recovery rebuilds the sink with the plan of its catalog, and loses a schema switch that the
        // sink had not reached yet, together with its schema change. A sink has at most one
        // unfinished schema change, so repair that one change here. The sink is the only writer of
        // its table and its writers load the table only after init.
        coordinator.table = reconcile_table_schema(
            coordinator.catalog.as_ref(),
            coordinator.table.clone(),
            &columns,
            coordinator.order_key.as_deref(),
        )
        .await
        .with_context(|| format!("reconcile Iceberg schema of pk-index sink {}", sink_id))?;

        Ok(coordinator)
    }

    /// Pre-commit one epoch: persist its data, if any, together with `schema_change`, which is
    /// committed after the data.
    pub async fn pre_commit(
        &mut self,
        prev_epoch: u64,
        reports: Vec<PbIcebergPkIndexSinkMetadata>,
        compaction: Option<CompactionOverwrite>,
        schema_change: Option<PbSinkSchemaChange>,
    ) -> Result<()> {
        self.reload_table().await?;
        let data = self
            .merge_pre_commit_reports(prev_epoch, reports, compaction)
            .await?;
        if data.is_none() && schema_change.is_none() {
            return Ok(());
        }
        self.stage_pre_commit(prev_epoch, data, schema_change).await
    }

    /// Merge the reports of an epoch, or its compaction output, into the files to commit and
    /// whether the epoch is a compaction. Returns `None` if there is nothing to commit.
    async fn merge_pre_commit_reports(
        &mut self,
        prev_epoch: u64,
        reports: Vec<PbIcebergPkIndexSinkMetadata>,
        compaction: Option<CompactionOverwrite>,
    ) -> Result<Option<(IcebergPkIndexSinkAggResult, bool)>> {
        let table_metadata = self.table.metadata_ref();
        let (ordinary_reports, resolver_reports): (Vec<_>, Vec<_>) =
            reports.into_iter().partition(|report| {
                PbIcebergPkIndexSinkRole::try_from(report.role)
                    != Ok(PbIcebergPkIndexSinkRole::CompactionResolver)
            });
        let ordinary_aggregate = aggregate_ordinary_reports(&ordinary_reports, &table_metadata)?;
        // Compaction epochs are isolated from ordinary writes, so a compaction commit
        // is always a pure rewrite rather than a logical data change.
        let is_compaction = compaction.is_some();

        let Some(compaction) = compaction else {
            if !resolver_reports.is_empty() {
                bail!("compaction resolver reports require compaction pre-commit metadata");
            }
            let Some(merged) = ordinary_aggregate else {
                return Ok(None);
            };
            if merged.data_files.is_empty() && merged.delete_files.is_empty() {
                bail!(
                    "pk-index sink epoch {} has no data files to commit",
                    prev_epoch
                );
            }
            return Ok(Some((merged, is_compaction)));
        };
        let CompactionOverwrite {
            sink_id,
            epoch,
            schema_id: output_schema_id,
            partition_spec_id: output_partition_spec_id,
            output_files,
            input_file_paths,
            read_snapshot_id,
        } = compaction;
        debug_assert_eq!(sink_id, self.sink_id);
        // The barrier scheduler stops the normal input between the compaction Begin and End
        // barriers, so the End epoch only carries compactor output and resolver deletes.
        if let Some(ordinary) = &ordinary_aggregate
            && !(ordinary.data_files.is_empty()
                && ordinary.delete_files.is_empty()
                && ordinary.overwrite_files.is_empty())
        {
            bail!(
                "pk-index sink {} compaction epoch {} unexpectedly has writer or merger files: {:?}",
                self.sink_id,
                prev_epoch,
                ordinary
            );
        }
        if epoch != prev_epoch {
            bail!(
                "pk-index sink {} compaction epoch {} does not match pre-commit epoch {}",
                self.sink_id,
                epoch,
                prev_epoch
            );
        }
        validate_aggregate_ids(
            "compactor output",
            output_schema_id,
            output_partition_spec_id,
            &table_metadata,
        )?;
        let resolver_delete_files =
            decode_compaction_resolver_delete_reports(resolver_reports, &table_metadata)?;
        let overwrite_files = self
            .resolve_compaction_overwrite_files(&input_file_paths)
            .await
            .with_context(|| {
                format!(
                    "resolve pk-index compaction inputs at read snapshot {}",
                    read_snapshot_id
                )
            })?;
        let merged = combine_compaction_aggregate(
            &table_metadata,
            output_files,
            resolver_delete_files,
            overwrite_files,
        );
        Ok(Some((merged, is_compaction)))
    }

    async fn reload_table(&mut self) -> Result<()> {
        self.table = self
            .catalog
            .load_table(self.table.identifier())
            .await
            .map_err(|error| anyhow!(error).context("reload iceberg table"))?;
        Ok(())
    }

    async fn stage_pre_commit(
        &mut self,
        prev_epoch: u64,
        data: Option<(IcebergPkIndexSinkAggResult, bool)>,
        schema_change: Option<PbSinkSchemaChange>,
    ) -> Result<()> {
        let data = match data {
            Some((merged, is_compaction)) => {
                let (mut merged, materialized_add_files) =
                    self.backfill_delete_file_partitions(merged).await?;
                merged.is_compaction = is_compaction;
                Some(EpochCommit {
                    epoch: prev_epoch,
                    merged: Arc::new(merged),
                    snapshot_id: FastAppendAction::generate_snapshot_id(&self.table),
                    has_new_data: !is_compaction,
                    materialized_add_files,
                    staged_on_current_table: true,
                })
            }
            None => None,
        };
        let blob = data
            .as_ref()
            .map(|commit| encode_pre_commit_state(&commit.merged, commit.snapshot_id))
            .transpose()?;
        persist_pre_commit_metadata(
            &self.db,
            self.sink_id,
            prev_epoch,
            blob,
            schema_change.as_ref(),
        )
        .await?;

        self.waiting_commit = Some(PendingEpoch {
            epoch: prev_epoch,
            data,
            schema_change,
        });
        Ok(())
    }

    async fn resolve_compaction_overwrite_files(
        &self,
        input_file_paths: &[String],
    ) -> Result<Vec<SerializedDataFile>> {
        let input_paths: HashSet<&str> = input_file_paths.iter().map(String::as_str).collect();
        let mut required_live_data = input_paths.clone();
        let mut removed: HashMap<String, DataFile> = HashMap::new();

        if let Some(snapshot) = self.table.metadata().snapshot_for_ref(&self.target_branch) {
            let manifest_list = self
                .table
                .object_cache()
                .get_manifest_list(snapshot, &self.table.metadata_ref())
                .await
                .context("load manifest list for compaction pre-commit")?;
            for manifest_file in manifest_list.entries() {
                let manifest = manifest_file
                    .load_manifest(self.table.file_io())
                    .await
                    .context("load manifest for compaction pre-commit")?;
                for entry in manifest.entries() {
                    let data_file = entry.data_file();
                    let path = data_file.file_path();
                    let is_delete = matches!(
                        data_file.content_type(),
                        DataContentType::PositionDeletes | DataContentType::EqualityDeletes
                    );
                    if is_delete && input_paths.contains(path) {
                        required_live_data.remove(path);
                    }
                    if !entry.is_alive() {
                        continue;
                    }
                    if input_paths.contains(path) {
                        required_live_data.remove(path);
                        removed.insert(path.to_owned(), data_file.clone());
                    }
                    if data_file.content_type() == DataContentType::PositionDeletes
                        && let Some(referenced) = data_file.referenced_data_file()
                        && input_paths.contains(referenced.as_str())
                    {
                        removed.insert(path.to_owned(), data_file.clone());
                    }
                }
            }
        }

        if !required_live_data.is_empty() {
            bail!(
                "pk-index compaction overwrite: {} input data files are no longer live on branch {}",
                required_live_data.len(),
                self.target_branch
            );
        }
        serialize_data_files_default_spec(&self.table, removed.into_values().collect())
            .map_err(Into::into)
    }

    /// Commit the pre-committed epoch, if any: commit its data, then its schema change, then mark
    /// it committed. Each step is idempotent, so a recovered epoch can be committed again. Returns
    /// the committed snapshot and whether it has new data if the epoch had data.
    pub async fn commit(&mut self) -> Result<Option<(IcebergCommittedSnapshot, bool)>> {
        let Some(pending) = self.waiting_commit.take() else {
            return Ok(None);
        };

        if let Some(commit) = &pending.data {
            self.commit_data(commit).await?;
        }
        // The schema change takes effect after the data of its epoch, the last epoch written
        // with the old plan, and before any data of the new plan.
        if let Some(schema_change) = &pending.schema_change {
            self.commit_schema_change(pending.epoch, schema_change)
                .await
                .with_context(|| {
                    format!(
                        "iceberg pk-index sink schema change failed for sink {} epoch {}",
                        self.sink_id, pending.epoch
                    )
                })?;
        }

        commit_and_prune_epoch(
            &self.db,
            self.sink_id,
            pending.epoch,
            self.prev_committed_epoch,
        )
        .await
        .with_context(|| {
            format!(
                "iceberg pk-index sink mark_committed failed for sink {} epoch {}",
                self.sink_id, pending.epoch
            )
        })?;

        self.prev_committed_epoch = Some(pending.epoch);
        let Some(commit) = pending.data else {
            return Ok(None);
        };
        Ok(self
            .latest_observed_snapshot()
            .map(|snapshot| (snapshot, commit.has_new_data)))
    }

    async fn commit_data(&mut self, commit: &EpochCommit) -> Result<()> {
        let initial_table = commit.staged_on_current_table.then(|| self.table.clone());
        let (refreshed_table, removed_data_files) = commit_one_epoch(
            self.catalog.clone(),
            self.table.identifier().clone(),
            initial_table,
            self.target_branch.clone(),
            self.sink_id,
            commit,
            self.retry_num,
        )
        .await
        .map_err(|err| {
            let err_report = match err {
                CommitError::Commit(e) | CommitError::ReloadTable(e) => e,
            };
            anyhow!(err_report).context(format!(
                "iceberg pk-index sink commit failed for sink {} epoch {}",
                self.sink_id, commit.epoch
            ))
        })?;
        self.table = refreshed_table;
        self.committed_data_file_partitions = self
            .committed_data_file_partitions
            .take()
            .and_then(|committed| committed.advance(&self.table, commit, removed_data_files));

        // Leave the durable overwrite's row Pending so recovery must replay it.
        if !commit.merged.overwrite_files.is_empty() {
            fail::fail_point!("iceberg_pk_index_compaction_after_commit_reached");
            fail::fail_point!("iceberg_pk_index_compaction_after_commit", |_| Err(
                anyhow!("injected failure after compaction commit, before marking Committed")
            ));
        }
        Ok(())
    }

    /// Commit `schema_change` to the Iceberg table unless it is already applied.
    async fn commit_schema_change(
        &mut self,
        epoch: u64,
        schema_change: &PbSinkSchemaChange,
    ) -> Result<()> {
        self.reload_table().await?;
        if check_schema_change_applied(&self.table, schema_change)? {
            tracing::info!(
                sink_id = %self.sink_id,
                epoch,
                "iceberg pk-index sink schema change already applied"
            );
            return Ok(());
        }
        self.table = prepare_schema_change_on_table(&self.table, schema_change)?
            .commit(self.catalog.as_ref())
            .await
            .context("commit Iceberg schema change")?;
        tracing::info!(
            sink_id = %self.sink_id,
            epoch,
            ?schema_change,
            "committed iceberg pk-index sink schema change"
        );
        Ok(())
    }

    /// Check `schema_change` against the current Iceberg table, without changing it.
    pub async fn check_schema_change(&mut self, schema_change: &PbSinkSchemaChange) -> Result<()> {
        self.reload_table().await?;
        validate_schema_change(&self.table, schema_change, self.order_key.as_deref())
            .context("check Iceberg schema change")?;
        // The commit applies the change unless `check_schema_change_applied` finds it applied, so
        // it must recognize the current schema as the schema before the change.
        if check_schema_change_applied(&self.table, schema_change)
            .context("check Iceberg schema change")?
        {
            bail!("the Iceberg table already has the schema after the change");
        }
        Ok(())
    }

    pub fn latest_observed_snapshot(&self) -> Option<IcebergCommittedSnapshot> {
        let metadata = self.table.metadata();
        metadata
            .snapshot_for_ref(&self.target_branch)
            .map(|snapshot| IcebergCommittedSnapshot {
                branch: self.target_branch.clone(),
                snapshot_id: snapshot.snapshot_id(),
                timestamp_ms: snapshot.timestamp_ms(),
                max_file_sequence_number: (metadata.format_version() >= FormatVersion::V2)
                    .then_some(snapshot.sequence_number()),
            })
    }

    pub fn current_snapshot_id(&self) -> Option<i64> {
        self.table.metadata().current_snapshot_id()
    }

    /// Returns the partition index for the current snapshot, rebuilding it when the snapshot
    /// changed outside this coordinator's commits.
    async fn committed_data_file_partitions(
        &mut self,
    ) -> Result<Option<&CommittedDataFilePartitions>> {
        let Some(snapshot) = self.table.metadata().current_snapshot() else {
            self.committed_data_file_partitions = None;
            return Ok(None);
        };
        if self
            .committed_data_file_partitions
            .as_ref()
            .is_none_or(|committed| committed.snapshot_id != snapshot.snapshot_id())
        {
            self.committed_data_file_partitions =
                Some(load_committed_data_file_partitions(&self.table, snapshot).await?);
        }
        Ok(self.committed_data_file_partitions.as_ref())
    }

    /// Backfills missing partition values on the delete files (partitioned tables only) from the
    /// referenced data files. Each delete file's partition is resolved from this epoch's
    /// not-yet-committed data files (writer output, or compactor output in a compaction epoch) and
    /// the cached committed snapshot's data-file partitions.
    async fn backfill_delete_file_partitions(
        &mut self,
        merged: IcebergPkIndexSinkAggResult,
    ) -> Result<(IcebergPkIndexSinkAggResult, Option<Vec<DataFile>>)> {
        let partition_spec = self
            .table
            .metadata()
            .partition_spec_by_id(merged.partition_spec_id)
            .context("find partition spec for pk-index sink commit")?;
        if partition_spec.is_unpartitioned() {
            // No backfill needed; the commit materializes the files from serialized form once.
            return Ok((merged, None));
        }

        let schema = self.table.metadata().current_schema();
        let partition_type = partition_spec.partition_type(schema)?;
        let format_version = self.table.metadata().format_version();

        let data_files = merged
            .data_files
            .clone()
            .into_iter()
            .map(|f| f.try_into(merged.partition_spec_id, &partition_type, schema))
            .try_collect::<Vec<DataFile>>()?;
        let mut delete_files = merged
            .delete_files
            .into_iter()
            .map(|f| f.try_into(merged.partition_spec_id, &partition_type, schema))
            .try_collect::<Vec<DataFile>>()?;

        if !delete_files.is_empty() {
            let mut pending = pending_delete_files_by_referenced(&mut delete_files)?;
            for f in &data_files {
                if let Some(delete_file) = pending.remove(f.file_path()) {
                    delete_file.set_partition(f.partition().clone());
                    if pending.is_empty() {
                        break;
                    }
                }
            }
            if !pending.is_empty()
                && let Some(committed) = self.committed_data_file_partitions().await?
            {
                pending.retain(|referenced, delete_file| {
                    let Some(partition) = committed.partitions.get(referenced) else {
                        return true;
                    };
                    delete_file.set_partition(partition.clone());
                    false
                });
            }
            if !pending.is_empty() {
                anyhow::bail!(
                    "backfill iceberg pk-index sink delete files failed, unresolved referenced data files: {:?}",
                    pending.keys().collect::<Vec<_>>()
                );
            }
        }

        let serialized_delete_files = delete_files
            .iter()
            .cloned()
            .map(|f| SerializedDataFile::try_from(f, &partition_type, format_version))
            .try_collect()?;

        let merged = IcebergPkIndexSinkAggResult {
            schema_id: merged.schema_id,
            partition_spec_id: merged.partition_spec_id,
            format_version: merged.format_version,
            is_compaction: merged.is_compaction,
            data_files: merged.data_files,
            delete_files: serialized_delete_files,
            overwrite_files: merged.overwrite_files,
        };

        // `add_data_files` order in `commit_one_epoch` is data files followed by
        // delete files; keep that order here.
        let mut materialized_add_files = data_files;
        materialized_add_files.extend(delete_files);
        Ok((merged, Some(materialized_add_files)))
    }
}

pub fn pending_delete_files_by_referenced(
    delete_files: &mut [DataFile],
) -> Result<HashMap<String, &mut DataFile>> {
    let mut pending: HashMap<String, &mut DataFile> = HashMap::with_capacity(delete_files.len());
    for f in delete_files.iter_mut() {
        let referenced = f.referenced_data_file().ok_or_else(|| {
            anyhow::anyhow!("delete file {} missing referenced_data_file", f.file_path())
        })?;
        if pending.contains_key(&referenced) {
            anyhow::bail!(
                "duplicate referenced data file {referenced} across pk-index delete files"
            );
        }
        pending.insert(referenced, f);
    }
    Ok(pending)
}

/// Partitions of the live data files in the table's current snapshot, keyed by file path.
/// Pre-commit resolves delete-file partitions from it instead of scanning every data manifest
/// each epoch. It is only valid for `snapshot_id`: the coordinator advances it across its own
/// commits and rebuilds it after any other snapshot change.
struct CommittedDataFilePartitions {
    snapshot_id: i64,
    partitions: HashMap<String, Struct>,
}

impl CommittedDataFilePartitions {
    /// Advances the index across the commit that produced `table`'s current snapshot. Returns
    /// `None` when the index cannot be advanced locally and must be rebuilt by the next probe.
    fn advance(
        mut self,
        table: &Table,
        commit: &EpochCommit,
        removed_data_files: bool,
    ) -> Option<Self> {
        let snapshot = table.metadata().current_snapshot()?;
        if snapshot.snapshot_id() == self.snapshot_id {
            // The commit went to a branch other than the one the index reads.
            return Some(self);
        }
        if snapshot.snapshot_id() != commit.snapshot_id
            || snapshot.parent_snapshot_id() != Some(self.snapshot_id)
            // Ordinary epochs only replace deletion vectors; only compaction removes data files.
            || removed_data_files
        {
            return None;
        }
        let added_files = commit.materialized_add_files.as_ref()?;
        for file in added_files {
            if file.content_type() == DataContentType::Data {
                self.partitions
                    .insert(file.file_path().to_owned(), file.partition().clone());
            }
        }
        self.snapshot_id = commit.snapshot_id;
        Some(self)
    }
}

/// Scan the data manifests of `snapshot` and index every live data file's partition.
async fn load_committed_data_file_partitions(
    table: &Table,
    snapshot: &SnapshotRef,
) -> Result<CommittedDataFilePartitions> {
    let manifest_list = table
        .object_cache()
        .get_manifest_list(snapshot, &table.metadata_ref())
        .await
        .context("load manifest list for pk-index delete-file partition backfill")?;

    let mut partitions = HashMap::new();
    for manifest_file in manifest_list.entries() {
        if manifest_file.content != ManifestContentType::Data {
            continue;
        }
        let manifest = manifest_file
            .load_manifest(table.file_io())
            .await
            .context("load data manifest for pk-index delete-file partition backfill")?;
        for entry in manifest.entries() {
            if !entry.is_alive() {
                continue;
            }
            let f = entry.data_file();
            partitions.insert(f.file_path().to_owned(), f.partition().clone());
        }
    }
    Ok(CommittedDataFilePartitions {
        snapshot_id: snapshot.snapshot_id(),
        partitions,
    })
}

async fn load_catalog_and_table(
    iceberg_config: &IcebergConfig,
) -> Result<(Arc<dyn Catalog>, Table)> {
    let catalog = iceberg_config
        .create_catalog()
        .await
        .map_err(|e| anyhow!(e).context("create iceberg catalog for pk-index sink"))?;
    let table = iceberg_config
        .load_table()
        .await
        .map_err(|e| anyhow!(e).context("load iceberg table for pk-index sink"))?;
    Ok((catalog, table))
}

/// Read every persisted row for this sink, recovering `prev_committed_epoch` and pending epochs.
async fn recovery(
    db: &DatabaseConnection,
    sink_id: SinkId,
) -> Result<(Option<u64>, Vec<PendingEpoch>)> {
    fail::fail_point!("iceberg_v3_recovery_fail", |_| Err(anyhow::anyhow!(
        "injected: iceberg_v3_recovery_fail"
    )));
    let rows = list_sink_states_ordered_by_epoch(db, sink_id)
        .await
        .context("list pending sink states for pk-index sink recovery")?;

    let mut prev_committed_epoch = None;
    let mut pending = Vec::new();
    let mut aborted_epochs = Vec::new();
    for (epoch, state, metadata, schema_change) in rows {
        match state {
            SinkState::Committed => {
                prev_committed_epoch = Some(epoch);
            }
            SinkState::Pending => {
                // A row without metadata carries only a schema change.
                let data = metadata
                    .map(|blob| {
                        let (merged, snapshot_id) =
                            decode_pre_commit_state(&blob).with_context(|| {
                                format!("decode pk-index sink pre-commit state at epoch {}", epoch)
                            })?;
                        anyhow::Ok(EpochCommit {
                            epoch,
                            merged,
                            snapshot_id,
                            // Registration seeds a fresh evaluation after recovery.
                            has_new_data: true,
                            // Recovered from the persisted blob; the commit materializes files
                            // from `merged` once.
                            materialized_add_files: None,
                            staged_on_current_table: false,
                        })
                    })
                    .transpose()?;
                pending.push(PendingEpoch {
                    epoch,
                    data,
                    schema_change,
                });
            }
            SinkState::Aborted => {
                // V3 doesn't produce Aborted rows; tolerate them defensively and drop them so they don't
                // accumulate across restarts.
                tracing::warn!(
                    sink_id = %sink_id,
                    epoch,
                    "unexpected Aborted state in pk-index sink recovery; cleaning up",
                );
                aborted_epochs.push(epoch);
            }
        }
    }
    if !aborted_epochs.is_empty()
        && let Err(e) = clean_aborted_records(db, sink_id, aborted_epochs).await
    {
        // Best-effort cleanup; defer to next recovery if the DB rejects.
        tracing::warn!(
            error = %e.as_report(),
            sink_id = %sink_id,
            "failed to clean unexpected Aborted rows during pk-index sink recovery",
        );
    }
    Ok((prev_committed_epoch, pending))
}

async fn commit_one_epoch(
    catalog: Arc<dyn Catalog>,
    table_ident: iceberg::TableIdent,
    initial_table: Option<Table>,
    target_branch: String,
    sink_id: SinkId,
    commit: &EpochCommit,
    retry_num: usize,
) -> Result<(Table, bool), CommitError> {
    let merged = commit.merged.clone();
    let snapshot_id = commit.snapshot_id;
    let materialized_add_files = commit.materialized_add_files.clone();

    commit_retry::run_with_retry_from_table(
        initial_table,
        catalog.clone(),
        table_ident.clone(),
        // Files of a pk-index sink may have been written with any schema of the table: its
        // upstream table's schema changes evolve the Iceberg schema while files are in flight.
        commit_retry::SchemaIdCheck::Known(merged.schema_id),
        merged.partition_spec_id,
        // Recovered legacy rows predate format persistence. Their files were authored before this
        // invariant existed, so retain the previous schema/spec-only commit validation for them.
        merged.format_version,
        retry_num,
        CommitRetryLogContext::new(
            "iceberg_v3_sink_coordinator",
            "commit_epoch",
            table_ident.to_string(),
            target_branch.clone(),
        )
        .with_sink_id(sink_id)
        .with_epoch(commit.epoch)
        .with_snapshot_id(snapshot_id),
        |table| {
            let merged = merged.clone();
            let catalog = catalog.clone();
            let target_branch = target_branch.clone();
            let materialized_add_files = materialized_add_files.clone();
            async move {
                // Idempotency: if iceberg already saw this `snapshot_id`, skip the overwrite_files transaction.
                if table
                    .metadata()
                    .snapshots()
                    .any(|s| s.snapshot_id() == snapshot_id)
                {
                    if !merged.overwrite_files.is_empty() {
                        fail::fail_point!("iceberg_pk_index_compaction_replayed");
                    }
                    // The overwrite files were not materialized, so assume data files may have left.
                    return Ok((table, true));
                }

                let schema = table.metadata().current_schema();
                let partition_type =
                    resolve_partition_type(&table, merged.partition_spec_id, schema)
                        .map_err(|e| CommitError::Commit(anyhow!(e)))?;

                let materialize =
                    |serialized: &SerializedDataFile| -> Result<DataFile, CommitError> {
                        serialized
                            .clone()
                            .try_into(merged.partition_spec_id, &partition_type, schema)
                            .map_err(|err| {
                                CommitError::Commit(
                                    anyhow!(err)
                                        .context("materialize pk-index sink SerializedDataFile"),
                                )
                            })
                    };

                // Reuse the files already materialized during pre-commit backfill when available;
                // otherwise (recovery / unpartitioned) materialize from the persisted form once.
                let add_files: Vec<DataFile> = match materialized_add_files {
                    Some(add_files) => add_files,
                    None => merged
                        .data_files
                        .iter()
                        .chain(merged.delete_files.iter())
                        .map(&materialize)
                        .collect::<Result<Vec<_>, _>>()?,
                };
                let overwrite_files: Vec<DataFile> = merged
                    .overwrite_files
                    .iter()
                    .map(&materialize)
                    .collect::<Result<Vec<_>, _>>()?;

                let removed_data_files = removes_data_files(&overwrite_files);
                let txn = Transaction::new(&table);
                let properties = HashMap::from([(
                    RISINGWAVE_ICEBERG_COMMIT_EPOCH.to_owned(),
                    commit.epoch.to_string(),
                )]);
                let result = if merged.is_compaction {
                    let mut action = txn
                        .rewrite_files()
                        .set_snapshot_id(snapshot_id)
                        .set_target_branch(target_branch)
                        .set_enable_delete_filter_manager(removed_data_files)
                        .add_data_files(add_files)
                        .delete_files(overwrite_files);
                    action.set_snapshot_properties(properties);
                    action.apply(txn)
                } else {
                    let mut action = txn
                        .overwrite_files()
                        .set_snapshot_id(snapshot_id)
                        .set_target_branch(target_branch)
                        .set_enable_delete_filter_manager(removed_data_files)
                        .add_data_files(add_files)
                        .delete_files(overwrite_files);
                    action.set_snapshot_properties(properties);
                    action.apply(txn)
                };
                let txn = result.map_err(|err| {
                    CommitError::Commit(
                        anyhow!(err).context("apply iceberg pk-index sink overwrite_files action"),
                    )
                })?;
                let table = txn.commit(catalog.as_ref()).await.map_err(|err| {
                    CommitError::Commit(
                        anyhow!(err).context("commit iceberg pk-index sink transaction"),
                    )
                })?;
                Ok((table, removed_data_files))
            }
        },
    )
    .await
    .map_err(CommitError::Commit)
}

/// The delete filter manager re-reads every live delete manifest to drop dangling or
/// sequence-expired delete files. Both only change when data files leave the table, which for
/// this sink happens only in compaction commits. Ordinary epochs replace deletion vectors only,
/// and `overwrite_files` already removes the replaced ones.
fn removes_data_files(overwrite_files: &[DataFile]) -> bool {
    overwrite_files
        .iter()
        .any(|file| file.content_type() == DataContentType::Data)
}

#[derive(Clone, Serialize, Deserialize)]
struct IcebergPkIndexSinkAggResult {
    schema_id: i32,
    partition_spec_id: i32,
    #[serde(default)]
    format_version: Option<FormatVersion>,
    /// Persist the native operation decision with the files. Legacy pending epochs used
    /// Overwrite for every commit and must not be reinterpreted as pure compaction.
    #[serde(default)]
    is_compaction: bool,
    data_files: Vec<SerializedDataFile>,
    delete_files: Vec<SerializedDataFile>,
    overwrite_files: Vec<SerializedDataFile>,
}

impl std::fmt::Debug for IcebergPkIndexSinkAggResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergPkIndexSinkAggResult")
            .field("schema_id", &self.schema_id)
            .field("partition_spec_id", &self.partition_spec_id)
            .field("format_version", &self.format_version)
            .field("is_compaction", &self.is_compaction)
            .field("data_files", &self.data_files.len())
            .field("delete_files", &self.delete_files.len())
            .field("overwrite_files", &self.overwrite_files.len())
            .finish()
    }
}

/// Checks the ids that files were written with against the table.
///
/// The schema may be any schema of the table, not only the current one: an upstream table's schema
/// change evolves the Iceberg schema while files written with the previous schema are still in
/// flight, and Iceberg reads every data file by field id. Reports of one epoch may therefore carry
/// different schema ids. The partition spec must be the default one, since the commit binds
/// partition values with it.
fn validate_aggregate_ids(
    source: &str,
    schema_id: i32,
    partition_spec_id: i32,
    table_metadata: &TableMetadata,
) -> Result<()> {
    if table_metadata.schema_by_id(schema_id).is_none() {
        bail!(
            "pk-index sink {source} use schema_id {schema_id}, which is not a schema of the table"
        );
    }
    let current_partition_spec_id = table_metadata.default_partition_spec_id();
    if partition_spec_id != current_partition_spec_id {
        bail!(
            "pk-index sink {source} use partition_spec_id {partition_spec_id}, but table default partition_spec_id is {current_partition_spec_id}"
        );
    }
    Ok(())
}

/// Aggregates the writer and merger reports of an epoch. The aggregate records the table's current
/// schema and default partition spec, which every report is validated against. Returns `None` if no
/// report carries metadata.
fn aggregate_ordinary_reports(
    reports: &[PbIcebergPkIndexSinkMetadata],
    table_metadata: &TableMetadata,
) -> Result<Option<IcebergPkIndexSinkAggResult>> {
    let mut has_report = false;
    let mut data_files: Vec<SerializedDataFile> = Vec::new();
    let mut delete_files: Vec<SerializedDataFile> = Vec::new();
    let mut overwrite_files: Vec<SerializedDataFile> = Vec::new();

    for r in reports {
        let role = PbIcebergPkIndexSinkRole::try_from(r.role)
            .ok()
            .filter(|r| !matches!(r, PbIcebergPkIndexSinkRole::Unspecified))
            .ok_or_else(|| anyhow!("iceberg pk-index sink report has invalid role: {}", r.role))?;
        let Some(meta) = &r.metadata else {
            match role {
                PbIcebergPkIndexSinkRole::Writer
                | PbIcebergPkIndexSinkRole::PositionDeleteMerger => continue,
                PbIcebergPkIndexSinkRole::CompactionResolver => {
                    bail!("compaction resolver reports require compaction pre-commit metadata");
                }
                PbIcebergPkIndexSinkRole::Unspecified => unreachable!(),
            }
        };

        match role {
            PbIcebergPkIndexSinkRole::Writer => {
                let commit_result = IcebergCommitResult::try_from(meta)?;
                validate_aggregate_ids(
                    "writer report",
                    commit_result.schema_id,
                    commit_result.partition_spec_id,
                    table_metadata,
                )?;
                data_files.extend(commit_result.data_files);
            }
            PbIcebergPkIndexSinkRole::PositionDeleteMerger => {
                let commit_result = IcebergPositionDeleteCommitResult::try_from(meta)?;
                validate_aggregate_ids(
                    "position delete merger report",
                    commit_result.schema_id,
                    commit_result.partition_spec_id,
                    table_metadata,
                )?;
                delete_files.extend(commit_result.delete_files);
                overwrite_files.extend(commit_result.overwrite_files);
            }
            PbIcebergPkIndexSinkRole::CompactionResolver => {
                bail!("compaction resolver reports require compaction pre-commit metadata");
            }
            PbIcebergPkIndexSinkRole::Unspecified => {
                bail!("iceberg pk-index sink report has unspecified role");
            }
        }
        has_report = true;
    }

    if !has_report {
        return Ok(None);
    }
    Ok(Some(IcebergPkIndexSinkAggResult {
        schema_id: table_metadata.current_schema_id(),
        partition_spec_id: table_metadata.default_partition_spec_id(),
        format_version: Some(table_metadata.format_version()),
        is_compaction: false,
        data_files,
        delete_files,
        overwrite_files,
    }))
}

fn combine_compaction_aggregate(
    table_metadata: &TableMetadata,
    output_files: Vec<SerializedDataFile>,
    resolver_delete_files: Vec<SerializedDataFile>,
    overwrite_files: Vec<SerializedDataFile>,
) -> IcebergPkIndexSinkAggResult {
    IcebergPkIndexSinkAggResult {
        schema_id: table_metadata.current_schema_id(),
        partition_spec_id: table_metadata.default_partition_spec_id(),
        format_version: Some(table_metadata.format_version()),
        is_compaction: false,
        data_files: output_files,
        delete_files: resolver_delete_files,
        overwrite_files,
    }
}

/// Decodes the compaction resolver reports of a compaction epoch into the delete files they
/// produced, validating each report against the table.
fn decode_compaction_resolver_delete_reports(
    reports: impl IntoIterator<Item = PbIcebergPkIndexSinkMetadata>,
    table_metadata: &TableMetadata,
) -> Result<Vec<SerializedDataFile>> {
    let mut delete_files = Vec::new();
    for report in reports {
        if PbIcebergPkIndexSinkRole::try_from(report.role)
            != Ok(PbIcebergPkIndexSinkRole::CompactionResolver)
        {
            bail!(
                "compaction resolver reported unexpected sink role {}",
                report.role
            );
        }
        let metadata = report
            .metadata
            .as_ref()
            .context("compaction resolver delete report missing metadata")?;
        let result = IcebergPositionDeleteCommitResult::try_from(metadata)
            .map_err(|error| anyhow!(error).context("decode compaction resolver delete report"))?;
        if !result.overwrite_files.is_empty() {
            bail!("compaction resolver delete report should not contain overwrite_files");
        }
        validate_aggregate_ids(
            "compaction resolver report",
            result.schema_id,
            result.partition_spec_id,
            table_metadata,
        )?;
        delete_files.extend(result.delete_files);
    }
    Ok(delete_files)
}

fn encode_pre_commit_state(
    agg_result: &IcebergPkIndexSinkAggResult,
    snapshot_id: i64,
) -> Result<Vec<u8>> {
    let agg_result = serde_json::to_vec(agg_result)?;
    Ok(PbIcebergPkIndexPreCommitState {
        agg_result,
        snapshot_id,
    }
    .encode_to_vec())
}

fn decode_pre_commit_state(blob: &[u8]) -> Result<(Arc<IcebergPkIndexSinkAggResult>, i64)> {
    let state = PbIcebergPkIndexPreCommitState::decode(blob)?;
    let agg_result = Arc::new(serde_json::from_slice(&state.agg_result)?);
    Ok((agg_result, state.snapshot_id))
}

#[cfg(all(test, not(madsim)))]
#[path = "coordinator_test.rs"]
mod tests;
