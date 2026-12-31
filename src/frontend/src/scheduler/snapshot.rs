// Copyright 2023 RisingWave Labs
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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::anyhow;
use risingwave_common::catalog::TableId;
use risingwave_common::util::epoch::{Epoch, INVALID_EPOCH};
use risingwave_hummock_sdk::version::HummockVersionStateTableInfo;
use risingwave_hummock_sdk::{
    FrontendHummockVersion, FrontendHummockVersionDelta, HummockEpoch, HummockVersionId,
    INVALID_VERSION_ID,
};
use risingwave_pb::batch_plan::plan_node::NodeBody;
use risingwave_pb::common::{
    BatchQueryCommittedEpoch, BatchQueryEpoch, BatchQueryLatestCommittedEpoch, batch_query_epoch,
};
use risingwave_pb::hummock::{HummockVersionDeltas, StateTableInfoDelta};
use tokio::sync::watch;

use crate::error::{ErrorCode, RwError};
use crate::expr::InlineNowProcTime;
use crate::meta_client::FrontendMetaClient;
use crate::scheduler::SchedulerResult;
use crate::scheduler::plan_fragmenter::{ExecutionPlanNode, Query};

/// The storage snapshot to read from in a query, which can be freely cloned.
#[derive(Clone)]
pub enum ReadSnapshot {
    /// A frontend-pinned snapshot.
    FrontendPinned { snapshot: PinnedSnapshotRef },

    /// Resolve a committed snapshot for each storage read at the serving node.
    LatestCommitted {
        hummock_version_id: HummockVersionId,
    },

    /// A user-specified `query_epoch` backed by a meta snapshot backup.
    Backup(Epoch),
}

impl ReadSnapshot {
    /// Get the [`BatchQueryEpoch`] to read `table_id` from this snapshot.
    fn batch_query_epoch(&self, table_id: TableId) -> SchedulerResult<BatchQueryEpoch> {
        let epoch = match self {
            ReadSnapshot::FrontendPinned { snapshot } => {
                // Tables of different databases and views with a refresh interval are not committed
                // together. Each table is read at its own last commit, which includes everything
                // that was flushed before the snapshot was taken.
                batch_query_epoch::Epoch::Committed(BatchQueryCommittedEpoch {
                    epoch: snapshot.committed_epoch(table_id)?,
                    hummock_version_id: snapshot.value.id,
                })
            }
            ReadSnapshot::LatestCommitted { hummock_version_id } => {
                batch_query_epoch::Epoch::LatestCommitted(BatchQueryLatestCommittedEpoch {
                    hummock_version_id: *hummock_version_id,
                })
            }
            ReadSnapshot::Backup(e) => batch_query_epoch::Epoch::Backup(e.0),
        };
        Ok(BatchQueryEpoch { epoch: Some(epoch) })
    }

    /// Fills in the epoch at which each node of the query reads its table, unless it already has one.
    pub fn fill_batch_query_epoch(&self, query: &mut Query) -> SchedulerResult<()> {
        fn on_node(
            snapshot: &ReadSnapshot,
            execution_plan_node: &mut ExecutionPlanNode,
        ) -> SchedulerResult<()> {
            for node in &mut execution_plan_node.children {
                on_node(snapshot, node)?;
            }
            let (query_epoch, table_id) = match &mut execution_plan_node.node {
                NodeBody::RowSeqScan(scan) => (
                    &mut scan.query_epoch,
                    scan.table_desc.as_ref().unwrap().table_id,
                ),
                NodeBody::DistributedLookupJoin(join) => (
                    &mut join.query_epoch,
                    join.inner_side_table_desc.as_ref().unwrap().table_id,
                ),
                NodeBody::LocalLookupJoin(join) => (
                    &mut join.query_epoch,
                    join.inner_side_table_desc.as_ref().unwrap().table_id,
                ),
                NodeBody::VectorIndexNearest(vector_index_read) => (
                    &mut vector_index_read.query_epoch,
                    vector_index_read.reader_desc.as_ref().unwrap().table_id,
                ),
                _ => {
                    return Ok(());
                }
            };
            if query_epoch.is_none() {
                *query_epoch = Some(snapshot.batch_query_epoch(table_id)?);
            }
            Ok(())
        }

        for stage in query.stage_graph.stages.values_mut() {
            on_node(self, &mut stage.root)?;
        }
        Ok(())
    }

    pub fn inline_now_proc_time(&self) -> InlineNowProcTime {
        let epoch = match self {
            ReadSnapshot::FrontendPinned { snapshot } => snapshot
                .value
                .state_table_info
                .max_table_committed_epoch()
                .map(Epoch)
                .unwrap_or_else(Epoch::now),
            ReadSnapshot::LatestCommitted { .. } => Epoch::now(),
            ReadSnapshot::Backup(epoch) => *epoch,
        };
        InlineNowProcTime::new(epoch)
    }
}

// DO NOT implement `Clone` for `PinnedSnapshot` because it's a "resource" that should always be a
// singleton for each snapshot. Use `PinnedSnapshotRef` instead.
pub struct PinnedSnapshot {
    value: FrontendHummockVersion,
}

impl std::fmt::Debug for PinnedSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.value.fmt(f)
    }
}

/// A reference to a frontend-pinned snapshot.
pub type PinnedSnapshotRef = Arc<PinnedSnapshot>;

impl PinnedSnapshot {
    fn committed_epoch(&self, table_id: TableId) -> SchedulerResult<HummockEpoch> {
        self.value
            .state_table_info
            .info()
            .get(&table_id)
            .map(|info| info.committed_epoch)
            .ok_or_else(|| anyhow!("table id {table_id} may have been dropped").into())
    }

    pub fn version(&self) -> &FrontendHummockVersion {
        &self.value
    }
}

/// Returns an invalid snapshot, used for initial values.
fn invalid_snapshot() -> FrontendHummockVersion {
    FrontendHummockVersion {
        id: INVALID_VERSION_ID,
        state_table_info: HummockVersionStateTableInfo::from_protobuf(&HashMap::new()),
    }
}

/// Cache of hummock snapshot in meta.
pub struct HummockSnapshotManager {
    /// The latest snapshot synced from the meta service.
    ///
    /// The latest committed Hummock version is pushed from the meta node to reduce RPC calls.
    latest_snapshot: watch::Sender<PinnedSnapshotRef>,

    version_update_notification_sender: watch::Sender<()>,
}

pub type HummockSnapshotManagerRef = Arc<HummockSnapshotManager>;

impl HummockSnapshotManager {
    pub fn new(_meta_client: Arc<dyn FrontendMetaClient>) -> Self {
        let latest_snapshot = Arc::new(PinnedSnapshot {
            value: invalid_snapshot(),
        });

        let (latest_snapshot, _) = watch::channel(latest_snapshot);

        let (version_update_notification_sender, _) = watch::channel(());

        Self {
            latest_snapshot,
            version_update_notification_sender,
        }
    }

    /// Acquire the latest snapshot by increasing its reference count.
    pub fn acquire(&self) -> PinnedSnapshotRef {
        self.latest_snapshot.borrow().clone()
    }

    pub fn init(&self, version: FrontendHummockVersion) {
        self.version_update_notification_sender.send(()).ok();

        self.update_inner(|_| Some(version));
    }

    /// Update the latest snapshot.
    ///
    /// Should only be called by the observer manager.
    pub fn update(&self, deltas: HummockVersionDeltas) {
        self.update_inner(|old_snapshot| {
            if deltas.version_deltas.is_empty() {
                return None;
            }
            let mut snapshot = old_snapshot.clone();
            for delta in deltas.version_deltas {
                snapshot.apply_delta(FrontendHummockVersionDelta::from_protobuf(delta));
            }
            Some(snapshot)
        });
        self.version_update_notification_sender.send(()).ok();
    }

    pub fn add_table_for_test(&self, table_id: TableId) {
        self.update_inner(|version| {
            let mut version = version.clone();
            version.id += 1;
            version.state_table_info.apply_delta(
                &HashMap::from_iter([(
                    table_id,
                    StateTableInfoDelta {
                        committed_epoch: INVALID_EPOCH,
                        compaction_group_id: 0.into(),
                    },
                )]),
                &HashSet::new(),
            );
            Some(version)
        });
    }

    fn update_inner(
        &self,
        get_new_snapshot: impl FnOnce(&FrontendHummockVersion) -> Option<FrontendHummockVersion>,
    ) {
        self.latest_snapshot.send_if_modified(move |old_snapshot| {
            let new_snapshot = get_new_snapshot(&old_snapshot.value);
            let Some(snapshot) = new_snapshot else {
                return false;
            };
            if snapshot.id <= old_snapshot.value.id {
                assert_eq!(
                    snapshot.id, old_snapshot.value.id,
                    "receive stale frontend version"
                );
                return false;
            }
            *old_snapshot = Arc::new(PinnedSnapshot { value: snapshot });

            true
        });
    }

    /// Wait until the latest snapshot is newer than the given one.
    pub async fn wait(&self, version_id: HummockVersionId) {
        let mut rx = self.latest_snapshot.subscribe();
        while rx.borrow_and_update().value.id < version_id {
            rx.changed().await.unwrap();
        }
    }

    pub async fn wait_table_change_log_notification(
        &self,
        table_id: TableId,
        seek_timestamp: u64,
    ) -> Result<(), RwError> {
        let mut rx = self.version_update_notification_sender.subscribe();
        loop {
            if let Some(info) = self
                .acquire()
                .version()
                .state_table_info
                .info()
                .get(&table_id)
            {
                if info.committed_epoch >= seek_timestamp {
                    break;
                }
            } else {
                return Err(ErrorCode::InternalError(format!(
                    "Cursor dependent table deleted: table_id is {:?}",
                    table_id
                ))
                .into());
            }
            rx.changed()
                .await
                .map_err(|_| ErrorCode::InternalError("cursor notify channel is closed.".into()))?;
            let _ = rx.borrow_and_update();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::test_utils::MockFrontendMetaClient;

    #[test]
    fn test_latest_committed_inlines_wall_clock() {
        use crate::expr::{ExprRewriter, Now};

        let before = Epoch::now().as_scalar();
        let value = ReadSnapshot::LatestCommitted {
            hummock_version_id: 123.into(),
        }
        .inline_now_proc_time()
        .rewrite_now(Now);
        let after = Epoch::now().as_scalar();
        let value = value.as_literal().unwrap().get_data().as_ref().unwrap();
        assert!(before.as_timestamptz() <= value.as_timestamptz());
        assert!(value.as_timestamptz() <= after.as_timestamptz());
    }

    #[tokio::test]
    async fn test_latest_committed_epoch_propagation() {
        use risingwave_pb::batch_plan::{
            DistributedLookupJoinNode, LocalLookupJoinNode, LogRowSeqScanNode, RowSeqScanNode,
            VectorIndexNearestNode,
        };

        let mut query = crate::scheduler::distributed::tests::create_query().await;
        let historical = BatchQueryEpoch {
            epoch: Some(batch_query_epoch::Epoch::TimeTravel(123)),
        };
        // Include every epoch-bearing read node, at both stage roots and nested children.
        let nodes = [
            NodeBody::RowSeqScan(RowSeqScanNode {
                table_desc: Some(Default::default()),
                ..Default::default()
            }),
            NodeBody::LocalLookupJoin(LocalLookupJoinNode {
                inner_side_table_desc: Some(Default::default()),
                ..Default::default()
            }),
            NodeBody::DistributedLookupJoin(DistributedLookupJoinNode {
                inner_side_table_desc: Some(Default::default()),
                ..Default::default()
            }),
            NodeBody::VectorIndexNearest(VectorIndexNearestNode {
                reader_desc: Some(Default::default()),
                ..Default::default()
            }),
            NodeBody::RowSeqScan(RowSeqScanNode {
                table_desc: Some(Default::default()),
                query_epoch: Some(historical),
                ..Default::default()
            }),
            NodeBody::LogRowSeqScan(LogRowSeqScanNode {
                old_epoch: Some(historical),
                new_epoch: Some(historical),
                ..Default::default()
            }),
        ];
        for stage in query.stage_graph.stages.values_mut() {
            let template = stage.root.clone();
            stage.root.children = nodes
                .iter()
                .map(|node| ExecutionPlanNode {
                    node: node.clone(),
                    children: vec![],
                    ..template.clone()
                })
                .collect();
        }
        let snapshot = ReadSnapshot::LatestCommitted {
            hummock_version_id: 123.into(),
        };
        snapshot.fill_batch_query_epoch(&mut query).unwrap();
        let latest = Some(BatchQueryEpoch {
            epoch: Some(batch_query_epoch::Epoch::LatestCommitted(
                BatchQueryLatestCommittedEpoch {
                    hummock_version_id: 123.into(),
                },
            )),
        });
        for stage in query.stage_graph.stages.values() {
            for (i, child) in stage.root.children.iter().enumerate() {
                let epoch = match &child.node {
                    NodeBody::RowSeqScan(scan) => scan.query_epoch,
                    NodeBody::LocalLookupJoin(join) => join.query_epoch,
                    NodeBody::DistributedLookupJoin(join) => join.query_epoch,
                    NodeBody::VectorIndexNearest(vector) => vector.query_epoch,
                    NodeBody::LogRowSeqScan(log) => {
                        assert_eq!(log.old_epoch, Some(historical));
                        assert_eq!(log.new_epoch, Some(historical));
                        continue;
                    }
                    _ => unreachable!(),
                };
                assert_eq!(epoch, if i == 4 { Some(historical) } else { latest });
            }
        }
    }

    /// Verifies that an already-available seek epoch is observed immediately without waiting for
    /// another version-update notification.
    #[tokio::test]
    async fn test_wait_table_change_log_notification_observes_existing_version() {
        let manager = HummockSnapshotManager::new(Arc::new(MockFrontendMetaClient {}));
        let table_id = TableId::new(1);
        let committed_epoch = 42;
        manager.add_table_for_test(table_id);
        manager.update_inner(|version| {
            let mut version = version.clone();
            version.id += 1;
            version.state_table_info.apply_delta(
                &HashMap::from_iter([(
                    table_id,
                    StateTableInfoDelta {
                        committed_epoch,
                        compaction_group_id: 0.into(),
                    },
                )]),
                &HashSet::new(),
            );
            Some(version)
        });

        tokio::time::timeout(
            Duration::from_secs(1),
            manager.wait_table_change_log_notification(table_id, committed_epoch),
        )
        .await
        .expect("an existing committed epoch must not wait for another notification")
        .unwrap();
    }
}
