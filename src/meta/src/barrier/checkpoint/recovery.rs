// Copyright 2024 RisingWave Labs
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
use std::mem::take;
use std::task::{Context, Poll};

use futures::FutureExt;
use prometheus::{HistogramTimer, IntCounter};
use risingwave_common::catalog::DatabaseId;
use risingwave_common::id::JobId;
use risingwave_meta_model::WorkerId;
use risingwave_pb::id::PartialGraphId;
use risingwave_pb::meta::event_log::{Event, EventRecovery};
use risingwave_pb::stream_service::streaming_control_stream_response::ResetPartialGraphResponse;
use thiserror_ext::AsReport;
use tokio::sync::oneshot::Sender;
use tracing::{info, warn};

use crate::barrier::DatabaseRuntimeInfoSnapshot;
use crate::barrier::checkpoint::CheckpointControl;
use crate::barrier::checkpoint::control::DatabaseCheckpointControlStatus;
use crate::barrier::complete_task::BarrierCompleteOutput;
use crate::barrier::context::recovery::RenderedDatabaseRuntimeInfo;
use crate::barrier::partial_graph::PartialGraphManager;
use crate::barrier::rpc::{DatabaseInitialBarrierCollector, RecoveryPause, to_partial_graph_id};
use crate::barrier::worker::{
    RetryBackoffFuture, RetryBackoffStrategy, get_retry_backoff_strategy,
};
use crate::rpc::metrics::GLOBAL_META_METRICS;
use crate::{MetaError, MetaResult};

/// Reset all old graphs before injecting the initial barriers. A failure during
/// initialization restarts the reset with backoff, keeping the same RECOVER waiters.
enum DatabaseRecoveringStage {
    Resetting {
        resetting_partial_graphs: HashSet<PartialGraphId>,
        reset_resps: Vec<(WorkerId, ResetPartialGraphResponse)>,
        backoff_future: Option<RetryBackoffFuture>,
    },
    Initializing {
        initial_barrier_collector: Box<DatabaseInitialBarrierCollector>,
    },
}

pub(crate) struct DatabaseRecoveringState {
    stage: DatabaseRecoveringStage,
    /// Only the initial manual reset can complete without a preceding failure.
    is_adhoc_reset: bool,
    /// A manual reset must preserve a live pause across all retries.
    is_paused: bool,
    /// After a cleanup error, let the normal reload retry with backoff.
    defer_drop_cleanup: bool,
    retry_backoff_strategy: RetryBackoffStrategy,
    metrics: DatabaseRecoveryMetrics,
    /// Explicit RECOVER requests stay pending across reset and initialization retries.
    waiters: Vec<Sender<()>>,
}

pub(super) enum RecoveringStateAction {
    EnterInitializing(EnterInitializing),
    EnterRunning,
}

struct DatabaseRecoveryMetrics {
    recovery_failure_cnt: IntCounter,
    recovery_timer: HistogramTimer,
}

impl DatabaseRecoveryMetrics {
    fn new(database_id: DatabaseId) -> Self {
        let database_id_str = format!("database {}", database_id);
        Self {
            recovery_failure_cnt: GLOBAL_META_METRICS
                .recovery_failure_cnt
                .with_label_values(&[database_id_str.as_str()]),
            recovery_timer: GLOBAL_META_METRICS
                .recovery_latency
                .with_label_values(&[database_id_str.as_str()])
                .start_timer(),
        }
    }
}

impl DatabaseRecoveringState {
    pub(super) fn new_resetting(
        database_id: DatabaseId,
        resetting_partial_graphs: HashSet<PartialGraphId>,
    ) -> Self {
        let mut retry_backoff_strategy = get_retry_backoff_strategy();
        let backoff_future = retry_backoff_strategy.next().unwrap();
        let metrics = DatabaseRecoveryMetrics::new(database_id);
        metrics.recovery_failure_cnt.inc();
        Self {
            stage: DatabaseRecoveringStage::Resetting {
                resetting_partial_graphs,
                reset_resps: vec![],
                backoff_future: Some(backoff_future),
            },
            is_adhoc_reset: false,
            is_paused: false,
            defer_drop_cleanup: false,
            retry_backoff_strategy,
            metrics,
            waiters: vec![],
        }
    }

    fn retry(&mut self, resetting_partial_graphs: HashSet<PartialGraphId>) {
        self.metrics.recovery_failure_cnt.inc();
        self.stage = DatabaseRecoveringStage::Resetting {
            resetting_partial_graphs,
            reset_resps: vec![],
            backoff_future: Some(
                self.retry_backoff_strategy
                    .next()
                    .expect("unbounded retries"),
            ),
        };
    }

    pub(super) fn partial_graph_initialized(&mut self, partial_graph_id: PartialGraphId) {
        match &mut self.stage {
            DatabaseRecoveringStage::Resetting { .. } => {
                unreachable!("should not have partial graph initialized when resetting")
            }
            DatabaseRecoveringStage::Initializing {
                initial_barrier_collector,
            } => {
                initial_barrier_collector.partial_graph_initialized(partial_graph_id);
            }
        }
    }

    pub(super) fn is_valid_after_worker_err(&mut self, worker_id: WorkerId) -> bool {
        match &mut self.stage {
            DatabaseRecoveringStage::Resetting { .. } => true,
            DatabaseRecoveringStage::Initializing {
                initial_barrier_collector,
                ..
            } => initial_barrier_collector.is_valid_after_worker_err(worker_id),
        }
    }

    pub(super) fn on_partial_graph_reset(
        &mut self,
        partial_graph_id: PartialGraphId,
        new_reset_resps: HashMap<WorkerId, ResetPartialGraphResponse>,
    ) {
        match &mut self.stage {
            DatabaseRecoveringStage::Resetting {
                resetting_partial_graphs,
                reset_resps,
                ..
            } => {
                assert!(resetting_partial_graphs.remove(&partial_graph_id));
                reset_resps.extend(new_reset_resps);
            }
            DatabaseRecoveringStage::Initializing { .. } => {
                unreachable!("all reset resp should have been received in Resetting")
            }
        }
    }

    pub(super) fn poll_next_event(&mut self, cx: &mut Context<'_>) -> Poll<RecoveringStateAction> {
        match &mut self.stage {
            DatabaseRecoveringStage::Resetting {
                resetting_partial_graphs,
                reset_resps,
                backoff_future: backoff_future_option,
            } => {
                if let Some(backoff) = backoff_future_option {
                    std::task::ready!(backoff.poll_unpin(cx));
                    *backoff_future_option = None;
                }
                if resetting_partial_graphs.is_empty() {
                    return Poll::Ready(RecoveringStateAction::EnterInitializing(
                        EnterInitializing {
                            is_adhoc_reset: take(&mut self.is_adhoc_reset),
                            reset_resps: take(reset_resps),
                        },
                    ));
                }
            }
            DatabaseRecoveringStage::Initializing {
                initial_barrier_collector,
                ..
            } => {
                if initial_barrier_collector.is_collected() {
                    return Poll::Ready(RecoveringStateAction::EnterRunning);
                }
            }
        }
        Poll::Pending
    }
}

pub(crate) struct DatabaseStatusAction<'a, A> {
    control: &'a mut CheckpointControl,
    database_id: DatabaseId,
    pub(crate) action: A,
}

impl<A> DatabaseStatusAction<'_, A> {
    pub(crate) fn database_id(&self) -> DatabaseId {
        self.database_id
    }
}

impl CheckpointControl {
    pub(super) fn new_database_status_action<A>(
        &mut self,
        database_id: DatabaseId,
        action: A,
    ) -> DatabaseStatusAction<'_, A> {
        DatabaseStatusAction {
            control: self,
            database_id,
            action,
        }
    }
}

pub(crate) enum EnterReset {
    Adhoc,
    Failover,
}

impl DatabaseStatusAction<'_, EnterReset> {
    pub(crate) fn job_ids(&self) -> HashSet<JobId> {
        let database_status = self
            .control
            .databases
            .get(&self.database_id)
            .expect("should exist");
        match database_status {
            DatabaseCheckpointControlStatus::Running(database) => database
                .database_info
                .job_ids()
                .chain(database.independent_checkpoint_job_controls.keys().copied())
                .collect(),
            DatabaseCheckpointControlStatus::Recovering(_) => {
                unreachable!("should only enter reset from a running database")
            }
        }
    }

    pub(crate) fn enter(
        self,
        barrier_complete_output: Option<BarrierCompleteOutput>,
        partial_graph_manager: &mut PartialGraphManager,
    ) -> MetaResult<()> {
        let event_log_manager_ref = self.control.env.event_log_manager_ref();
        if let Some(output) = barrier_complete_output {
            self.control.ack_completed(partial_graph_manager, output)?;
        }
        let database_status = self
            .control
            .databases
            .get_mut(&self.database_id)
            .expect("should exist");
        let DatabaseCheckpointControlStatus::Running(database) = database_status else {
            unreachable!("should only enter reset from a running database")
        };
        let is_adhoc_reset = matches!(self.action, EnterReset::Adhoc);
        event_log_manager_ref.add_event_logs(vec![Event::Recovery(
            EventRecovery::database_recovery_start(self.database_id.as_raw_id()),
        )]);
        *database_status = DatabaseCheckpointControlStatus::Recovering(DatabaseRecoveringState {
            stage: DatabaseRecoveringStage::Resetting {
                resetting_partial_graphs: database.reset_partial_graphs(partial_graph_manager),
                reset_resps: vec![],
                backoff_future: None,
            },
            defer_drop_cleanup: false,
            is_adhoc_reset,
            is_paused: is_adhoc_reset && database.state.is_paused(),
            retry_backoff_strategy: get_retry_backoff_strategy(),
            metrics: DatabaseRecoveryMetrics::new(self.database_id),
            waiters: vec![],
        });
        Ok(())
    }
}

impl CheckpointControl {
    fn remove_recovering(&mut self, database_id: DatabaseId) -> DatabaseRecoveringState {
        let Some(DatabaseCheckpointControlStatus::Recovering(state)) =
            self.databases.remove(&database_id)
        else {
            unreachable!("expected a recovering database")
        };
        state
    }

    /// Only running databases need a new reset. An empty database has no state to
    /// recover, and overlapping requests join the current recovery.
    pub(crate) fn on_adhoc_recovery(
        &mut self,
        database_id: DatabaseId,
        partial_graph_manager: &PartialGraphManager,
    ) -> Option<DatabaseStatusAction<'_, EnterReset>> {
        let DatabaseCheckpointControlStatus::Running(database) =
            self.databases.get(&database_id)?
        else {
            return None;
        };
        // DROP removes the last job at injection, before its barrier is collected.
        if !database.has_running_jobs()
            && partial_graph_manager.pending_barrier_num(to_partial_graph_id(database_id, None))
                == 0
        {
            return None;
        }
        Some(self.new_database_status_action(database_id, EnterReset::Adhoc))
    }

    /// A buffered DROP can affect any job in the database. Wait for all its old
    /// actors, including independent graphs, before releasing state.
    pub(crate) fn databases_ready_for_drop(&self, graphs: &PartialGraphManager) -> Vec<DatabaseId> {
        self.databases
            .iter()
            .filter_map(|(&id, status)| {
                let DatabaseCheckpointControlStatus::Recovering(DatabaseRecoveringState {
                    stage:
                        DatabaseRecoveringStage::Resetting {
                            resetting_partial_graphs,
                            ..
                        },
                    defer_drop_cleanup: false,
                    ..
                }) = status
                else {
                    return None;
                };
                // Once reset finishes, runtime reload handles the queue as usual.
                (!resetting_partial_graphs.is_empty()
                    && resetting_partial_graphs
                        .iter()
                        .all(|&graph| graphs.actors_stopped(graph)))
                .then_some(id)
            })
            .collect()
    }

    pub(crate) fn defer_drop_cleanup(&mut self, database_id: DatabaseId) {
        let Some(DatabaseCheckpointControlStatus::Recovering(state)) =
            self.databases.get_mut(&database_id)
        else {
            unreachable!("only recovering databases pre-apply DROPs")
        };
        state.defer_drop_cleanup = true;
    }

    /// Global recovery replaces checkpoint control, but a database may still be
    /// recovering afterwards. Keep its callers until the new state is known.
    pub(crate) fn take_recovery_waiters(&mut self) -> Vec<(Option<DatabaseId>, Sender<()>)> {
        let mut waiters = vec![];
        for (&database_id, status) in &mut self.databases {
            if let DatabaseCheckpointControlStatus::Recovering(state) = status {
                waiters.extend(state.waiters.drain(..).map(|tx| (Some(database_id), tx)));
            }
        }
        waiters
    }

    pub(crate) fn notify_or_defer_recovery(
        &mut self,
        database_id: Option<DatabaseId>,
        sender: Sender<()>,
    ) {
        if let Some(DatabaseCheckpointControlStatus::Recovering(state)) =
            database_id.and_then(|id| self.databases.get_mut(&id))
        {
            state.waiters.retain(|tx| !tx.is_closed());
            if !sender.is_closed() {
                state.waiters.push(sender);
            }
        } else if sender.send(()).is_err() {
            warn!(?database_id, "failed to notify finish of adhoc recovery");
        }
    }

    pub(crate) fn on_report_failure(
        &mut self,
        database_id: DatabaseId,
        partial_graph_manager: &mut PartialGraphManager,
    ) -> Option<DatabaseStatusAction<'_, EnterReset>> {
        let database_status = self.databases.get_mut(&database_id).expect("should exist");
        match database_status {
            DatabaseCheckpointControlStatus::Running(_) => {
                Some(self.new_database_status_action(database_id, EnterReset::Failover))
            }
            DatabaseCheckpointControlStatus::Recovering(state) => match &mut state.stage {
                DatabaseRecoveringStage::Resetting { .. } => {
                    // ignore reported failure during resetting or backoff.
                    None
                }
                DatabaseRecoveringStage::Initializing {
                    initial_barrier_collector,
                } => {
                    warn!(database_id = %database_id, "failed to initialize database");
                    let resetting_partial_graphs = initial_barrier_collector
                        .database
                        .reset_partial_graphs(partial_graph_manager);
                    state.retry(resetting_partial_graphs);
                    None
                }
            },
        }
    }
}

pub(crate) struct EnterInitializing {
    pub(crate) is_adhoc_reset: bool,
    pub(crate) reset_resps: Vec<(WorkerId, ResetPartialGraphResponse)>,
}

impl DatabaseCheckpointControlStatus {
    fn resetting_state(&mut self) -> &mut DatabaseRecoveringState {
        let Self::Recovering(state) = self else {
            unreachable!("expected a recovering database")
        };
        assert!(matches!(
            state.stage,
            DatabaseRecoveringStage::Resetting { .. }
        ));
        state
    }
}

impl DatabaseStatusAction<'_, EnterInitializing> {
    pub(crate) fn enter(
        self,
        runtime_info: DatabaseRuntimeInfoSnapshot,
        rendered_info: RenderedDatabaseRuntimeInfo,
        partial_graph_manager: &mut PartialGraphManager,
    ) {
        let status = self
            .control
            .databases
            .get_mut(&self.database_id)
            .expect("should exist")
            .resetting_state();
        let DatabaseRuntimeInfoSnapshot {
            recovery_context,
            mut state_table_committed_epochs,
            mut state_table_log_epochs,
            mut mv_depended_subscriptions,
            mut creating_jobs,
            mut cdc_table_snapshot_splits,
        } = runtime_info;
        let fragment_relations = &recovery_context.fragment_relations;
        let RenderedDatabaseRuntimeInfo {
            job_infos,
            stream_actors,
            mut source_splits,
            batch_refresh,
            iceberg_v3,
        } = rendered_info;
        let mut recoverer = partial_graph_manager.start_recover();
        match recoverer.inject_database_initial_barrier(
            self.database_id,
            job_infos,
            &recovery_context.job_extra_info,
            &mut state_table_committed_epochs,
            &mut state_table_log_epochs,
            fragment_relations,
            &stream_actors,
            &mut source_splits,
            &mut creating_jobs,
            &mut mv_depended_subscriptions,
            status.is_paused.then_some(RecoveryPause::AlreadyPaused),
            &self.control.hummock_version_stats,
            &mut cdc_table_snapshot_splits,
            batch_refresh,
            iceberg_v3,
        ) {
            Ok(database) => {
                let initializing_partial_graphs = recoverer.all_initializing();
                info!(?initializing_partial_graphs, database_id = ?self.database_id, "database enter initializing");
                status.stage = DatabaseRecoveringStage::Initializing {
                    initial_barrier_collector: DatabaseInitialBarrierCollector {
                        database_id: self.database_id,
                        initializing_partial_graphs,
                        database,
                    }
                    .into(),
                };
            }
            Err(e) => {
                warn!(
                    database_id = %self.database_id,
                    e = %e.as_report(),
                    "failed to inject initial barrier"
                );
                status.retry(recoverer.failed());
            }
        }
    }

    pub(crate) fn fail_reload_runtime_info(self, e: MetaError) {
        let status = self
            .control
            .databases
            .get_mut(&self.database_id)
            .expect("should exist")
            .resetting_state();
        warn!(
            database_id = %self.database_id,
            e = %e.as_report(),
            "failed to reload runtime info"
        );
        status.retry(HashSet::new());
    }

    pub(crate) fn remove(self) -> Vec<Sender<()>> {
        let state = self.control.remove_recovering(self.database_id);
        self.control
            .env
            .shared_actor_infos()
            .remove_database(self.database_id);
        state.waiters
    }
}

pub(crate) struct EnterRunning;

impl DatabaseStatusAction<'_, EnterRunning> {
    pub(crate) fn enter(self) -> (HashSet<JobId>, Vec<Sender<()>>) {
        info!(database_id = ?self.database_id, "database enter running");
        let state = self.control.remove_recovering(self.database_id);
        let DatabaseRecoveringStage::Initializing {
            initial_barrier_collector,
        } = state.stage
        else {
            unreachable!("can only enter running during initializing")
        };
        state.metrics.recovery_timer.observe_duration();
        let database = initial_barrier_collector.finish();
        let running_job_ids = database
            .independent_checkpoint_job_controls
            .iter()
            .filter_map(|(job_id, control)| control.running().is_some().then_some(*job_id))
            .collect();
        self.control.databases.insert(
            self.database_id,
            DatabaseCheckpointControlStatus::Running(database),
        );
        (running_job_ids, state.waiters)
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::oneshot;

    use super::*;
    use crate::manager::MetaSrvEnv;

    #[tokio::test]
    async fn test_cancelled_recovery_waiters_are_pruned() {
        let id = DatabaseId::new(1);
        let mut control = CheckpointControl::new(MetaSrvEnv::for_test().await);
        control.databases.insert(
            id,
            DatabaseCheckpointControlStatus::Recovering(DatabaseRecoveringState::new_resetting(
                id,
                HashSet::new(),
            )),
        );
        let (tx, first) = oneshot::channel();
        control.notify_or_defer_recovery(Some(id), tx);
        let (tx, cancelled) = oneshot::channel();
        control.notify_or_defer_recovery(Some(id), tx);
        drop(cancelled);
        let (tx, second) = oneshot::channel();
        control.notify_or_defer_recovery(Some(id), tx);
        let (tx, closed) = oneshot::channel();
        drop(closed);
        control.notify_or_defer_recovery(Some(id), tx);

        let waiters = control.take_recovery_waiters();
        assert_eq!(waiters.len(), 2);
        for (database_id, tx) in waiters {
            assert_eq!(database_id, Some(id));
            tx.send(()).unwrap();
        }
        first.await.unwrap();
        second.await.unwrap();
    }
}
