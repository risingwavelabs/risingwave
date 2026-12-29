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

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::mem::replace;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::anyhow;
use arc_swap::ArcSwap;
use futures::TryFutureExt;
use itertools::Itertools;
use risingwave_common::catalog::DatabaseId;
use risingwave_common::id::JobId;
use risingwave_common::system_param::PAUSE_ON_NEXT_BOOTSTRAP_KEY;
use risingwave_common::system_param::reader::SystemParamsRead;
use risingwave_meta_model::WorkerId;
use risingwave_pb::common::WorkerNode;
use risingwave_pb::meta::Recovery;
use risingwave_pb::meta::subscribe_response::{Info, Operation};
use thiserror_ext::AsReport;
use tokio::select;
use tokio::sync::mpsc;
use tokio::sync::oneshot::{Receiver, Sender};
use tokio::task::JoinHandle;
use tonic::Status;
use tracing::{Instrument, debug, error, info, warn};

use crate::barrier::checkpoint::{
    CheckpointControl, CheckpointControlEvent, DatabaseCheckpointControl,
};
use crate::barrier::complete_task::{BarrierCompleteOutput, CompletingTask};
use crate::barrier::context::recovery::{RenderedDatabaseRuntimeInfo, render_runtime_info};
use crate::barrier::context::{GlobalBarrierWorkerContext, GlobalBarrierWorkerContextImpl};
use crate::barrier::info::InflightDatabaseInfo;
use crate::barrier::rpc::{
    DatabaseInitialBarrierCollector, RecoveryPause, from_partial_graph_id, merge_node_rpc_errors,
};
use crate::barrier::schedule::{MarkReadyOptions, PeriodicBarriers};
use crate::barrier::{
    BarrierManagerRequest, BarrierManagerStatus, BarrierWorkerRuntimeInfoSnapshot, Command,
    CreateStreamingJobType, IndependentStreamingJobType, RecoveryReason, RescheduleContext,
    UpdateDatabaseBarrierRequest, schedule,
};
use crate::controller::scale::{materialize_actor_assignments, preview_actor_assignments};
use crate::error::MetaErrorInner;
use crate::hummock::HummockManagerRef;
use crate::manager::iceberg_pk_index_sink::IcebergPkIndexSinkManager;
use crate::manager::sink_coordination::{RecoveryStart, SinkCoordinatorManager};
use crate::manager::{
    ActiveStreamingWorkerChange, ActiveStreamingWorkerNodes, LocalNotification, MetaSrvEnv,
    MetadataManager,
};
use crate::rpc::metrics::GLOBAL_META_METRICS;
use crate::serving::ServingVnodeMappingRef;
use crate::stream::{
    GlobalRefreshManagerRef, ScaleControllerRef, SourceManagerRef, build_reschedule_commands,
    rendered_layout_matches_current,
};
use crate::{MetaError, MetaResult};

/// [`crate::barrier::worker::GlobalBarrierWorker`] sends barriers to all registered compute nodes and
/// collect them, with monotonic increasing epoch numbers. On compute nodes, `LocalBarrierManager`
/// in `risingwave_stream` crate will serve these requests and dispatch them to source actors.
///
/// Configuration change in our system is achieved by the mutation in the barrier. Thus,
/// [`crate::barrier::worker::GlobalBarrierWorker`] provides a set of interfaces like a state machine,
/// accepting [`crate::barrier::command::Command`] that carries info to build `Mutation`. To keep the consistency between
/// barrier manager and meta store, some actions like "drop materialized view" or "create mv on mv"
/// must be done in barrier manager transactional using [`crate::barrier::command::Command`].
pub(super) struct GlobalBarrierWorker<C> {
    /// Enable recovery or not when failover.
    enable_recovery: bool,

    /// The queue of scheduled barriers.
    periodic_barriers: PeriodicBarriers,

    /// Whether per database failure isolation is enabled in system parameters.
    system_enable_per_database_isolation: bool,

    pub(super) context: Arc<C>,

    env: MetaSrvEnv,

    checkpoint_control: CheckpointControl,

    /// Command that has been collected but is still completing.
    /// The join handle of the completing future is stored.
    completing_task: CompletingTask,

    request_rx: mpsc::UnboundedReceiver<BarrierManagerRequest>,

    active_streaming_nodes: ActiveStreamingWorkerNodes,

    partial_graph_manager: PartialGraphManager,
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::barrier::RescheduleContext;
    use crate::notification::Notifier;
    #[tokio::test]
    async fn test_reschedule_intent_without_workers_notifies_start_failed() {
        let env = MetaSrvEnv::for_test().await;
        let database_id = DatabaseId::new(1);
        let database_info =
            InflightDatabaseInfo::empty(database_id, env.shared_actor_infos().clone());
        let (notifier, started_rx) = Notifier::new();

        let mut periodic_barriers = PeriodicBarriers::default();
        let new_barrier = schedule::NewBarrier::for_test(
            database_id,
            Some((
                Command::RescheduleIntent {
                    context: RescheduleContext::empty(),
                    reschedule_plan: None,
                },
                notifier,
            )),
            false,
            &mut periodic_barriers,
        );

        let result =
            resolve_reschedule_intent(env, HashMap::new(), Some(&database_info), new_barrier);

        assert!(matches!(result, Ok(None)));
        let started = started_rx.await.expect("started notifier dropped");
        assert!(started.is_err());
    }
}

impl<C: GlobalBarrierWorkerContext> GlobalBarrierWorker<C> {
    pub(super) async fn new_inner(
        env: MetaSrvEnv,
        request_rx: mpsc::UnboundedReceiver<BarrierManagerRequest>,
        context: Arc<C>,
    ) -> Self {
        let enable_recovery = env.opts.enable_recovery;

        let active_streaming_nodes = ActiveStreamingWorkerNodes::uninitialized();

        let partial_graph_manager = PartialGraphManager::uninitialized(env.clone());

        let reader = env.system_params_reader().await;
        let system_enable_per_database_isolation = reader.per_database_isolation();
        // Load config will be performed in bootstrap phase.
        let periodic_barriers = PeriodicBarriers::default();

        let checkpoint_control = CheckpointControl::new(env.clone());
        Self {
            enable_recovery,
            periodic_barriers,
            system_enable_per_database_isolation,
            context,
            env,
            checkpoint_control,
            completing_task: CompletingTask::None,
            request_rx,
            active_streaming_nodes,
            partial_graph_manager,
        }
    }
}

fn resolve_reschedule_intent<'a>(
    env: MetaSrvEnv,
    worker_nodes: HashMap<WorkerId, WorkerNode>,
    database_info: Option<&InflightDatabaseInfo>,
    mut new_barrier: schedule::NewBarrier<'a>,
) -> MetaResult<Option<schedule::NewBarrier<'a>>> {
    let Some((command, notifier)) = new_barrier.command.take() else {
        return Ok(Some(new_barrier));
    };

    match command {
        Command::RescheduleIntent {
            context,
            reschedule_plan,
        } => {
            if let Some(reschedule_plan) = reschedule_plan {
                new_barrier.command = Some((
                    Command::RescheduleIntent {
                        context,
                        reschedule_plan: Some(reschedule_plan),
                    },
                    notifier,
                ));
                return Ok(Some(new_barrier));
            }
            let span = tracing::info_span!(
                "resolve_reschedule_intent",
                database_id = %new_barrier.database_id
            );
            let reschedule_plan = {
                let _guard = span.enter();
                build_reschedule_from_context(
                    &env,
                    worker_nodes,
                    new_barrier.database_id,
                    context,
                    database_info.ok_or_else(|| {
                        anyhow!(
                            "database {} not found when resolving reschedule intent",
                            new_barrier.database_id
                        )
                    })?,
                )
            };
            match reschedule_plan {
                Ok(Some(reschedule_plan)) => {
                    new_barrier.command = Some((
                        Command::RescheduleIntent {
                            context: RescheduleContext::empty(),
                            reschedule_plan: Some(reschedule_plan),
                        },
                        notifier,
                    ));
                    Ok(Some(new_barrier))
                }
                Ok(None) => {
                    // No-op intent: notify to unblock callers even though no barrier is injected.
                    notifier.start().started();
                    Ok(None)
                }
                Err(err) => {
                    notifier.notify_start_failed(err);
                    Ok(None)
                }
            }
        }
        _ => {
            new_barrier.command = Some((command, notifier));
            Ok(Some(new_barrier))
        }
    }
}

fn build_reschedule_from_context(
    env: &MetaSrvEnv,
    worker_nodes: HashMap<WorkerId, WorkerNode>,
    database_id: DatabaseId,
    context: RescheduleContext,
    database_info: &InflightDatabaseInfo,
) -> MetaResult<Option<crate::barrier::ReschedulePlan>> {
    if worker_nodes.is_empty() {
        return Err(anyhow!("no active streaming workers for reschedule").into());
    }

    if context.is_empty() {
        return Ok(None);
    }

    // Barrier worker resolves this intent against a stable in-flight snapshot.
    // Reuse the same fragment view for preview comparison and command building.
    let all_prev_fragments = database_info
        .fragment_infos()
        .map(|fragment| (fragment.fragment_id, fragment))
        .collect();

    let previewed = preview_actor_assignments(&worker_nodes, &context.loaded)?;

    if rendered_layout_matches_current(&previewed.fragments, &all_prev_fragments)? {
        return Ok(None);
    }

    let actor_id_counter = env.actor_id_generator();
    // Materialization only replaces preview actor ids with real ids. Worker
    // placement, vnode ownership, and split assignment remain unchanged.
    let rendered = materialize_actor_assignments(actor_id_counter, previewed);
    let mut commands = build_reschedule_commands(rendered.fragments, context, all_prev_fragments)?;
    Ok(commands.remove(&database_id))
}

impl GlobalBarrierWorker<GlobalBarrierWorkerContextImpl> {
    /// Create a new [`crate::barrier::worker::GlobalBarrierWorker`].
    #[expect(clippy::too_many_arguments)]
    pub async fn new(
        scheduled_barriers: schedule::ScheduledBarriers,
        env: MetaSrvEnv,
        metadata_manager: MetadataManager,
        hummock_manager: HummockManagerRef,
        serving_vnode_mapping: ServingVnodeMappingRef,
        source_manager: SourceManagerRef,
        sink_manager: SinkCoordinatorManager,
        iceberg_pk_index_sink_manager: IcebergPkIndexSinkManager,
        scale_controller: ScaleControllerRef,
        request_rx: mpsc::UnboundedReceiver<BarrierManagerRequest>,
        refresh_manager: GlobalRefreshManagerRef,
    ) -> Self {
        let status = Arc::new(ArcSwap::new(Arc::new(BarrierManagerStatus::Starting)));

        let context = Arc::new(GlobalBarrierWorkerContextImpl::new(
            scheduled_barriers,
            status,
            metadata_manager,
            hummock_manager,
            serving_vnode_mapping,
            source_manager,
            scale_controller,
            env.clone(),
            refresh_manager,
            sink_manager,
            iceberg_pk_index_sink_manager,
        ));

        Self::new_inner(env, request_rx, context).await
    }

    pub fn start(
        self,
        initial_workers_tx: Sender<HashMap<WorkerId, WorkerNode>>,
    ) -> (JoinHandle<()>, Sender<()>) {
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let fut = (self.env.await_tree_reg())
            .register_derived_root("Global Barrier Worker")
            .instrument(self.run(shutdown_rx, initial_workers_tx));
        let join_handle = tokio::spawn(fut);

        (join_handle, shutdown_tx)
    }

    /// Check whether we should pause on bootstrap from the system parameter and reset it.
    async fn take_pause_on_bootstrap(&mut self) -> MetaResult<bool> {
        let paused = self
            .env
            .system_params_reader()
            .await
            .pause_on_next_bootstrap()
            || self.env.opts.pause_on_next_bootstrap_offline;

        if paused {
            warn!(
                "The cluster will bootstrap with all data sources paused as specified by the system parameter `{}`. \
                 It will now be reset to `false`. \
                 To resume the data sources, either restart the cluster again or use `risectl meta resume`.",
                PAUSE_ON_NEXT_BOOTSTRAP_KEY
            );
            self.env
                .system_params_manager_impl_ref()
                .set_param(PAUSE_ON_NEXT_BOOTSTRAP_KEY, Some("false".to_owned()))
                .await?;
        }
        Ok(paused)
    }

    /// Start an infinite loop to take scheduled barriers and send them.
    async fn run(
        mut self,
        shutdown_rx: Receiver<()>,
        initial_workers_tx: Sender<HashMap<WorkerId, WorkerNode>>,
    ) {
        tracing::info!(
            "Starting barrier manager with: enable_recovery={}, in_flight_barrier_nums={}",
            self.enable_recovery,
            self.checkpoint_control.in_flight_barrier_nums,
        );

        if !self.enable_recovery {
            let job_exist = self
                .context
                .metadata_manager
                .catalog_controller
                .has_any_streaming_jobs()
                .await
                .unwrap();
            if job_exist {
                panic!(
                    "Some streaming jobs already exist in meta, please start with recovery enabled \
                or clean up the metadata using `./risedev clean-data`"
                );
            }
        }

        {
            // Bootstrap recovery. Here we simply trigger a recovery process to achieve the
            // consistency.
            // Even if there's no actor to recover, we still go through the recovery process to
            // inject the first `Initial` barrier.
            let span = tracing::info_span!("bootstrap_recovery");
            crate::telemetry::report_event(
                risingwave_pb::telemetry::TelemetryEventStage::Recovery,
                "normal_recovery",
                0,
                None,
                None,
                None,
            );

            let paused = self.take_pause_on_bootstrap().await.unwrap_or(false);

            // Keep the bootstrap recovery future boxed so the outer barrier worker future
            // stays below clippy's large-futures threshold.
            Box::pin(
                self.recovery(paused, RecoveryReason::Bootstrap(initial_workers_tx))
                    .instrument(span),
            )
            .await;
        }

        Box::pin(self.run_inner(shutdown_rx)).await
    }
}

impl<C: GlobalBarrierWorkerContext> GlobalBarrierWorker<C> {
    async fn start_database_recovery(
        &mut self,
        database_id: DatabaseId,
        reason: RecoveryReason,
        creating_job_error: Option<String>,
    ) -> MetaResult<()> {
        let action = match reason {
            RecoveryReason::Adhoc => self
                .checkpoint_control
                .on_adhoc_recovery(database_id, &self.partial_graph_manager),
            RecoveryReason::Failover(_) => self
                .checkpoint_control
                .on_report_failure(database_id, &mut self.partial_graph_manager),
            RecoveryReason::Bootstrap(_) => unreachable!("bootstrap is global"),
        };
        let Some(entering_recovery) = action else {
            return Ok(());
        };
        self.context
            .abort_and_mark_blocked(Some(database_id), &reason);
        // A checkpoint may still need its Iceberg coordinator after committing to Hummock.
        // Drain it before removing coordinators, while new commands are blocked.
        let output = self.completing_task.wait_completing_task().await?;
        self.context
            .start_sink_recovery(RecoveryStart::Database {
                database_id,
                job_ids: entering_recovery.job_ids(),
            })
            .await?;
        if let Some(error) = creating_job_error {
            self.context
                .notify_creating_job_failed(Some(database_id), error)
                .await;
        }
        entering_recovery.enter(output, &mut self.partial_graph_manager)
    }

    async fn finish_database_recovery(
        &mut self,
        database_id: DatabaseId,
        running_job_ids: HashSet<JobId>,
        waiters: Vec<Sender<()>>,
    ) {
        let result: MetaResult<()> = try {
            self.context
                .refresh_table_refill_runtime_state_after_recovery()
                .await?;
            self.context
                .mark_ready(MarkReadyOptions::Database(database_id), running_job_ids)
                .await?;
        };
        if let Err(err) = result {
            self.failure_recovery(err).await;
        } else {
            // A concurrent DROP can leave no jobs to initialize. Both paths finish here.
            self.env
                .event_log_manager_ref()
                .add_event_logs(vec![Event::Recovery(
                    EventRecovery::database_recovery_success(database_id.as_raw_id()),
                )]);
        }
        for sender in waiters {
            self.checkpoint_control
                .notify_or_defer_recovery(Some(database_id), sender);
        }
    }

    fn enable_per_database_isolation(&self) -> bool {
        self.system_enable_per_database_isolation && {
            if let Err(e) =
                risingwave_common::license::Feature::DatabaseFailureIsolation.check_available()
            {
                warn!(error = %e.as_report(), "DatabaseFailureIsolation disabled by license");
                false
            } else {
                true
            }
        }
    }

    async fn prepare_snapshot_backfill(
        context: &C,
        completing_task: &mut CompletingTask,
        checkpoint_control: &mut CheckpointControl,
        partial_graph_manager: &mut PartialGraphManager,
        new_barrier: &mut schedule::NewBarrier<'_>,
    ) -> MetaResult<bool> {
        let has_cross_db_snapshot_backfill = matches!(
            &new_barrier.command,
            Some((
                Command::CreateStreamingJob {
                    cross_db_snapshot_backfill_info,
                    ..
                },
                _,
            )) if !cross_db_snapshot_backfill_info
                .upstream_mv_table_id_to_backfill_epoch
                .is_empty()
        );
        let has_since_timestamp_snapshot_backfill = matches!(
            &new_barrier.command,
            Some((
                Command::CreateStreamingJob {
                    job_type: CreateStreamingJobType::Independent {
                        kind: IndependentStreamingJobType::SnapshotBackfill {
                            since_epoch: Some(_),
                        },
                        ..
                    },
                    ..
                },
                _,
            ))
        );

        if has_cross_db_snapshot_backfill || has_since_timestamp_snapshot_backfill {
            // `run_command` returns once collection is notified, before `ack_completed` advances
            // the cached committed epoch. For a newly created cross-database subscription, using
            // that stale epoch can select a snapshot older than the first available change log.
            match completing_task.wait_completing_task().await {
                Ok(Some(output)) => {
                    checkpoint_control.ack_completed(partial_graph_manager, output)?
                }
                Ok(None) => {}
                Err(err) => {
                    error!(
                        err = %err.as_report(),
                        "failed to wait completing task before preparing snapshot backfill"
                    );
                    return Err(err);
                }
            }
        }

        let Some((
            Command::CreateStreamingJob {
                job_type:
                    CreateStreamingJobType::Independent {
                        snapshot_backfill_info,
                        kind:
                            IndependentStreamingJobType::SnapshotBackfill {
                                since_epoch: Some(since_epoch),
                            },
                    },
                ..
            },
            _,
        )) = &mut new_barrier.command
        else {
            return Ok(true);
        };
        let since_timestamp_epoch = since_epoch.provided_since_epoch;

        match context
            .resolve_log_store_epoch(
                snapshot_backfill_info
                    .upstream_mv_table_id_to_backfill_epoch
                    .keys()
                    .copied(),
                since_timestamp_epoch,
            )
            .await
        {
            Ok(upstream_log_epochs) => {
                since_epoch.resolved = Some(upstream_log_epochs);
                Ok(true)
            }
            Err(err) => {
                error!(
                    err = %err.as_report(),
                    "failed to resolve log store epoch for since_timestamp"
                );
                let (_, notifier) = new_barrier
                    .command
                    .take()
                    .expect("matched command should still exist");
                notifier.notify_start_failed(err);
                Ok(false)
            }
        }
    }

    pub(super) async fn run_inner(mut self, mut shutdown_rx: Receiver<()>) {
        let (local_notification_tx, mut local_notification_rx) =
            tokio::sync::mpsc::unbounded_channel();
        self.env
            .notification_manager()
            .insert_local_sender(local_notification_tx);

        // Start the event loop.
        loop {
            let ready_for_drop = self
                .checkpoint_control
                .databases_ready_for_drop(&self.partial_graph_manager);
            tokio::select! {
                biased;

                // Shutdown
                _ = &mut shutdown_rx => {
                    tracing::info!("Barrier manager is stopped");
                    break;
                }

                request = self.request_rx.recv() => {
                    if let Some(request) = request {
                        match request {
                            BarrierManagerRequest::GetBackfillProgress(result_tx) => {
                                let progress = self.checkpoint_control.gen_backfill_progress();
                                if result_tx.send(Ok(progress)).is_err() {
                                    error!("failed to send get ddl progress");
                                }
                            }
                            BarrierManagerRequest::GetFragmentBackfillProgress(result_tx) => {
                                let progress =
                                    self.checkpoint_control.gen_fragment_backfill_progress();
                                if result_tx.send(Ok(progress)).is_err() {
                                    error!("failed to send get fragment backfill progress");
                                }
                            }
                            BarrierManagerRequest::GetCdcProgress(result_tx) => {
                                let progress = self.checkpoint_control.gen_cdc_progress();
                                if result_tx.send(Ok(progress)).is_err() {
                                    error!("failed to send get ddl progress");
                                }
                            }
                            // Handle adhoc recovery triggered by user.
                            BarrierManagerRequest::AdhocRecovery { database_id, sender } => {
                                if let Some(id) = database_id {
                                    if let Err(err) = self.start_database_recovery(
                                        id,
                                        RecoveryReason::Adhoc,
                                        Some(format!("adhoc recovery triggered for database {id}")),
                                    ).await {
                                        self.failure_recovery(err).await;
                                    }
                                } else {
                                    self.adhoc_recovery().await;
                                }
                                self.checkpoint_control.notify_or_defer_recovery(database_id, sender);
                            }
                            BarrierManagerRequest::UpdateDatabaseBarrier( UpdateDatabaseBarrierRequest {
                                database_id,
                                barrier_interval_ms,
                                checkpoint_frequency,
                                sender,
                            }) => {
                                self.periodic_barriers
                                    .update_database_barrier(
                                        database_id,
                                        barrier_interval_ms,
                                        checkpoint_frequency,
                                    );
                                if sender.send(()).is_err() {
                                    warn!("failed to notify finish of update database barrier");
                                }
                            }
                        }
                    } else {
                        tracing::info!("end of request stream. meta node may be shutting down. Stop global barrier manager");
                        return;
                    }
                }

                changed_worker = self.active_streaming_nodes.changed() => {
                    #[cfg(debug_assertions)]
                    {
                        self.active_streaming_nodes.validate_change().await;
                    }

                    info!(?changed_worker, "worker changed");

                    match changed_worker {
                        ActiveStreamingWorkerChange::Add(node)
                        | ActiveStreamingWorkerChange::Update(node) => {
                            self.partial_graph_manager
                                .add_worker(node, self.context.clone())
                                .await;
                        }
                        ActiveStreamingWorkerChange::Remove(node) => {
                            self.partial_graph_manager.remove_worker(node);
                        }
                    }
                }

                notification = local_notification_rx.recv() => {
                    let notification = notification.unwrap();
                    if let LocalNotification::SystemParamsChange(p) = notification {
                        {
                            self.periodic_barriers.set_sys_barrier_interval(Duration::from_millis(p.barrier_interval_ms() as u64));
                            self.periodic_barriers
                                .set_sys_checkpoint_frequency(p.checkpoint_frequency());
                            self.system_enable_per_database_isolation = p.per_database_isolation();
                        }
                    }
                }
                complete_result = self
                    .completing_task
                    .next_completed_barrier(
                        &mut self.periodic_barriers,
                        &mut self.checkpoint_control,
                        &mut self.partial_graph_manager,
                        &self.context,
                        &self.env,
                ) => {
                    match complete_result {
                        Ok(output) => {
                            if let Err(e) = self.checkpoint_control.ack_completed(
                                &mut self.partial_graph_manager,
                                output,
                            ) {
                                self.failure_recovery(e).await;
                            }
                        }
                        Err(e) => {
                            self.failure_recovery(e).await;
                        }
                    }
                },
                event = self.checkpoint_control.next_event() => {
                    let result: MetaResult<()> = try {
                        match event {
                            CheckpointControlEvent::EnteringInitializing(entering_initializing) => {
                                let database_id = entering_initializing.database_id();
                                let mut errors = entering_initializing.action.reset_resps.iter().filter_map(|(worker_id, resp)| {
                                    resp.root_err.as_ref().map(|root_err| {
                                        (*worker_id, ScoredError {
                                            error: Status::internal(&root_err.err_msg),
                                            score: Score(root_err.score)
                                        })
                                    })
                                }).peekable();
                                // A manual reset alone is not evidence of a barrier collection failure.
                                let report_failure = !entering_initializing.action.is_adhoc_reset || errors.peek().is_some();
                                let error = merge_node_rpc_errors(&format!("database {database_id} reset"), errors);
                                if report_failure {
                                    Self::report_collect_failure(&self.env, &error);
                                }
                                self.context.notify_creating_job_failed(Some(database_id), error.to_report_string()).await;
                                let result: MetaResult<_> = try {
                                    let runtime_info = self.context.reload_database_runtime_info(database_id).await.inspect_err(|err| {
                                        warn!(%database_id, err = %err.as_report(), "reload runtime info failed");
                                    })?;
                                    let rendered_info = render_runtime_info(
                                        self.env.actor_id_generator(),
                                        &self.active_streaming_nodes,
                                        self.partial_graph_manager.control_stream_manager(),
                                        &runtime_info.recovery_context,
                                        database_id,
                                    )
                                    .inspect_err(|err: &MetaError| {
                                        warn!(%database_id, err = %err.as_report(), "render runtime info failed");
                                    })?;
                                    if let Some(rendered_info) = rendered_info {
                                        BarrierWorkerRuntimeInfoSnapshot::validate_database_info(
                                            database_id,
                                            &rendered_info.job_infos,
                                            &self.active_streaming_nodes,
                                            &rendered_info.stream_actors,
                                            &runtime_info.state_table_committed_epochs,
                                        )
                                        .inspect_err(|err| {
                                            warn!(%database_id, err = ?err.as_report(), "database runtime info failed validation");
                                        })?;
                                        Some((runtime_info, rendered_info))
                                    } else {
                                        None
                                    }
                                };
                                match result {
                                    Ok(Some((runtime_info, rendered_info))) => {
                                        entering_initializing.enter(
                                            runtime_info,
                                            rendered_info,
                                            &mut self.partial_graph_manager,
                                        );
                                    }
                                    Ok(None) => {
                                        info!(%database_id, "database removed after reloading empty runtime info");
                                        let waiters = entering_initializing.remove();
                                        self.finish_database_recovery(database_id, HashSet::new(), waiters).await;
                                    }
                                    Err(e) => {
                                        entering_initializing.fail_reload_runtime_info(e);
                                    }
                                }
                            }
                            CheckpointControlEvent::EnteringRunning(entering_running) => {
                                let database_id = entering_running.database_id();
                                let (running_job_ids, waiters) = entering_running.enter();
                                self.finish_database_recovery(database_id, running_job_ids, waiters).await;
                            }
                            CheckpointControlEvent::BatchRefreshTrigger { database_id, job_id } => {
                                self.handle_batch_refresh_trigger(database_id, job_id).await?;
                            }
                        }
                    };
                    if let Err(e) = result {
                        self.failure_recovery(e).await;
                    }
                }
                database_id = self.context.next_buffered_drop(&ready_for_drop), if !ready_for_drop.is_empty() => {
                    if let Err(err) = self.context.apply_buffered_drops(database_id).await {
                        warn!(%database_id, error = %err.as_report(), "buffered DROP cleanup failed, retry during runtime reload");
                        self.checkpoint_control.defer_drop_cleanup(database_id);
                    }
                }
                event = self.partial_graph_manager.next_event(&self.context) => {
                    let result: MetaResult<()> = try {
                        match event {
                            PartialGraphManagerEvent::Worker(_worker_id, WorkerEvent::WorkerConnected) => {
                                // no handling on new worker connected event yet
                            }
                            PartialGraphManagerEvent::Worker(worker_id, WorkerEvent::WorkerError { err, affected_partial_graphs }) => {
                                let failed_databases = self
                                    .checkpoint_control
                                    .databases_failed_at_worker_err(worker_id)
                                    .chain(
                                        affected_partial_graphs
                                        .into_iter()
                                        .map(|partial_graph_id| {
                                            let (database_id, _) = from_partial_graph_id(partial_graph_id);
                                            database_id
                                        })
                                    )
                                    .collect::<HashSet<_>>();
                                if !failed_databases.is_empty() {
                                    if !self.enable_recovery {
                                        panic!("control stream to worker {} failed but recovery not enabled: {}", worker_id, err.as_report());
                                    }
                                    if !self.enable_per_database_isolation() {
                                        Err(err.clone())?;
                                    }
                                    Self::report_collect_failure(&self.env, &err);
                                    for database_id in failed_databases {
                                        warn!(%worker_id, %database_id, "database affected by node failure");
                                        self.start_database_recovery(
                                            database_id,
                                            RecoveryReason::Failover(anyhow!("reset database: {database_id}").into()),
                                            Some(format!("database {database_id} reset due to node {worker_id} failure: {}", err.as_report())),
                                        ).await?;
                                    }
                                }  else {
                                    warn!(%worker_id, "no barrier to collect from worker, ignore err");
                                }
                                continue;
                            }
                            PartialGraphManagerEvent::PartialGraph(partial_graph_id, event) => {
                                let (database_id, _creating_job_id) = from_partial_graph_id(partial_graph_id);
                                match event {
                                    PartialGraphEvent::BarrierCollected(collected_barrier) => {
                                        self.checkpoint_control.barrier_collected(partial_graph_id, collected_barrier, &mut self.periodic_barriers)?;
                                    }
                                    PartialGraphEvent::Error(worker_id) => {
                                        if !self.enable_recovery {
                                            panic!("database {database_id} failure reported from {worker_id} but recovery not enabled")
                                        }
                                        if !self.enable_per_database_isolation() {
                                                Err(MetaError::from(anyhow!("database {database_id} report failure from {worker_id}")))?;
                                            }
                                        warn!(%database_id, %worker_id, "database failure reported");
                                        self.start_database_recovery(
                                            database_id,
                                            RecoveryReason::Failover(anyhow!("reset database: {database_id}").into()),
                                            None,
                                        ).await?;
                                    }
                                    // Re-evaluate ready_for_drop on the next iteration.
                                    PartialGraphEvent::ActorsStopped => {}
                                    PartialGraphEvent::Reset(reset_resps) => {
                                        self.checkpoint_control.on_partial_graph_reset(partial_graph_id, reset_resps);
                                    }
                                    PartialGraphEvent::Initialized => {
                                        self.checkpoint_control.on_partial_graph_initialized(
                                            partial_graph_id,
                                            &mut self.partial_graph_manager,
                                        )?;
                                    }
                                }
                            }
                        };
                    };
                    if let Err(e) = result {
                        self.failure_recovery(e).await;
                    }
                }
                new_barrier = self.periodic_barriers.next_barrier(&*self.context) => {
                    let database_id = new_barrier.database_id;
                    let mut new_barrier = if matches!(
                        new_barrier.command,
                        Some((Command::RescheduleIntent { .. }, _))
                    ) {
                        let env = self.env.clone();
                        let worker_nodes = self
                            .active_streaming_nodes
                            .current()
                            .iter()
                            .map(|(worker_id, worker)| (*worker_id, worker.clone()))
                            .collect();
                        let database_info = self.checkpoint_control.database_info(database_id);
                        match resolve_reschedule_intent(
                            env,
                            worker_nodes,
                            database_info,
                            new_barrier,
                        ) {
                            Ok(Some(new_barrier)) => new_barrier,
                            Ok(None) => continue,
                            Err(err) => {
                                self.failure_recovery(err).await;
                                continue;
                            }
                        }
                    } else {
                        new_barrier
                    };
                    match Self::prepare_snapshot_backfill(
                        &*self.context,
                        &mut self.completing_task,
                        &mut self.checkpoint_control,
                        &mut self.partial_graph_manager,
                        &mut new_barrier,
                    )
                    .await
                    {
                        Ok(true) => {}
                        Ok(false) => continue,
                        Err(err) => {
                            self.failure_recovery(err).await;
                            continue;
                        }
                    }
                    if let Err(e) = self.checkpoint_control.handle_new_barrier(
                        new_barrier,
                        &mut self.partial_graph_manager,
                        self.active_streaming_nodes.current(),
                    ) {
                        if !self.enable_recovery {
                            panic!(
                                "failed to inject barrier to some databases but recovery not enabled: {:?}", (
                                    database_id,
                                    e.as_report()
                                )
                            );
                        }
                        let result: MetaResult<_> = try {
                            if !self.enable_per_database_isolation() {
                                let err = anyhow!("failed to inject barrier to databases: {:?}", (database_id, e.as_report()));
                                Err(MetaError::from(err))?;
                            } else {
                                warn!(%database_id, e = %e.as_report(), "failed to inject barrier");
                                self.start_database_recovery(
                                    database_id,
                                    RecoveryReason::Failover(anyhow!(e).context("inject barrier failure").into()),
                                    None,
                                ).await?;
                            }
                        };
                        if let Err(e) = result {
                            self.failure_recovery(e).await;
                        }
                    }
                }
            }
        }
    }
}

impl<C: GlobalBarrierWorkerContext> GlobalBarrierWorker<C> {
    /// Drain the last commit and transfer any pending DROP cleanup to global recovery.
    async fn clear_on_err(&mut self, err: &MetaError) -> GlobalRecoveryDrops {
        // join spawned completing command to finish no matter it succeeds or not.
        match replace(&mut self.completing_task, CompletingTask::None) {
            CompletingTask::None | CompletingTask::Err(_) => {}
            CompletingTask::Completing {
                epochs_to_ack,
                join_handle,
                ..
            } => {
                info!("waiting for completing command to finish in recovery");
                match join_handle.await {
                    Err(e) => {
                        warn!(err = %e.as_report(), "failed to join completing task");
                    }
                    Ok(Err(e)) => {
                        warn!(
                            err = %e.as_report(),
                            "failed to complete barrier during clear"
                        );
                    }
                    Ok(Ok(hummock_version_stats)) => {
                        if let Err(e) = self.checkpoint_control.ack_completed(
                            &mut self.partial_graph_manager,
                            BarrierCompleteOutput {
                                epochs_to_ack,
                                hummock_version_stats,
                            },
                        ) {
                            // `clear_on_err` is already running inside recovery. Starting failure
                            // recovery recursively would skip the remaining cleanup; report this
                            // secondary error and continue to abort the old graphs below.
                            warn!(
                                err = %e.as_report(),
                                "failed to acknowledge completed barrier during clear"
                            );
                        }
                    }
                }
            }
        };
        self.partial_graph_manager.abort_for_global_recovery(err)
    }
}

impl<C: GlobalBarrierWorkerContext> GlobalBarrierWorker<C> {
    /// Handle a batch refresh trigger: load metadata + log epochs, then start a logstore
    /// consumption run for the given batch refresh job.
    async fn handle_batch_refresh_trigger(
        &mut self,
        database_id: DatabaseId,
        job_id: JobId,
    ) -> MetaResult<()> {
        // 1. Get the last committed epoch for this job (read-only).
        let last_committed_epoch = self
            .checkpoint_control
            .get_batch_refresh_trigger_info(database_id, job_id);

        // 2. Load context metadata + resolve log epochs asynchronously.
        let context = self
            .context
            .load_batch_refresh_trigger_context(job_id, database_id, last_committed_epoch)
            .await?;

        // 3. Start the refresh run.
        let started = self.checkpoint_control.start_batch_refresh_run(
            database_id,
            job_id,
            &context,
            self.active_streaming_nodes.current(),
            self.env.actor_id_generator(),
            &mut self.partial_graph_manager,
        )?;

        // 5. Update shared_actor_infos with the new fragment infos.
        if started {
            self.checkpoint_control
                .apply_batch_refresh_fragment_infos(database_id, job_id);
        }

        Ok(())
    }
}

impl<C: GlobalBarrierWorkerContext> GlobalBarrierWorker<C> {
    /// Set barrier manager status.
    async fn failure_recovery(&mut self, err: MetaError) {
        if self.enable_recovery {
            let span = tracing::info_span!(
                "failure_recovery",
                error = %err.as_report(),
            );

            crate::telemetry::report_event(
                risingwave_pb::telemetry::TelemetryEventStage::Recovery,
                "failure_recovery",
                0,
                None,
                None,
                None,
            );

            let reason = RecoveryReason::Failover(err);

            // No need to clean dirty tables for barrier recovery,
            // The foreground stream job should cleanup their own tables.
            self.recovery(false, reason).instrument(span).await;
        } else {
            panic!(
                "a streaming error occurred while recovery is disabled, aborting: {:?}",
                err.as_report()
            );
        }
    }

    async fn adhoc_recovery(&mut self) {
        let err: MetaError = MetaErrorInner::AdhocRecovery.into();
        let span = tracing::info_span!(
            "adhoc_recovery",
            error = %err.as_report(),
        );

        crate::telemetry::report_event(
            risingwave_pb::telemetry::TelemetryEventStage::Recovery,
            "adhoc_recovery",
            0,
            None,
            None,
            None,
        );

        // No need to clean dirty tables for barrier recovery,
        // The foreground stream job should cleanup their own tables.
        self.recovery(false, RecoveryReason::Adhoc)
            .instrument(span)
            .await;
    }
}

impl<C> GlobalBarrierWorker<C> {
    /// Send barrier-complete-rpc and wait for responses from all CNs
    pub(super) fn report_collect_failure(env: &MetaSrvEnv, error: &MetaError) {
        // Record failure in event log.
        use risingwave_pb::meta::event_log;
        let event = event_log::EventCollectBarrierFail {
            error: error.to_report_string(),
        };
        env.event_log_manager_ref()
            .add_event_logs(vec![event_log::Event::CollectBarrierFail(event)]);
    }
}

mod retry_strategy {
    use std::time::Duration;

    use risingwave_common::util::retry::exponential_backoff;
    use tokio_retry::strategy::jitter;

    // Retry base interval in milliseconds.
    const RECOVERY_RETRY_BASE_INTERVAL: u64 = 20;
    // Retry max interval.
    const RECOVERY_RETRY_MAX_INTERVAL: Duration = Duration::from_secs(5);

    // MrCroxx: Use concrete type here to prevent unsolved compiler issue.
    // Feel free to replace the concrete type with TAIT after fixed.

    // mod retry_backoff_future {
    //     use std::future::Future;
    //     use std::time::Duration;
    //
    //     use tokio::time::sleep;
    //
    //     pub(crate) type RetryBackoffFuture = impl Future<Output = ()> + Unpin + Send + 'static;
    //
    //     #[define_opaque(RetryBackoffFuture)]
    //     pub(super) fn get_retry_backoff_future(duration: Duration) -> RetryBackoffFuture {
    //         Box::pin(sleep(duration))
    //     }
    // }
    // pub(crate) use retry_backoff_future::*;

    pub(crate) type RetryBackoffFuture = std::pin::Pin<Box<tokio::time::Sleep>>;

    pub(crate) fn get_retry_backoff_future(duration: Duration) -> RetryBackoffFuture {
        Box::pin(tokio::time::sleep(duration))
    }

    pub(crate) type RetryBackoffStrategy =
        impl Iterator<Item = RetryBackoffFuture> + Send + 'static;

    /// Initialize a retry strategy for operation in recovery.
    #[inline(always)]
    pub(crate) fn get_retry_strategy() -> impl Iterator<Item = Duration> + Send + 'static {
        exponential_backoff(
            Duration::from_millis(RECOVERY_RETRY_BASE_INTERVAL),
            RECOVERY_RETRY_BASE_INTERVAL,
            RECOVERY_RETRY_MAX_INTERVAL,
        )
        .map(jitter)
    }

    #[define_opaque(RetryBackoffStrategy)]
    pub(crate) fn get_retry_backoff_strategy() -> RetryBackoffStrategy {
        get_retry_strategy().map(get_retry_backoff_future)
    }
}

pub(crate) use retry_strategy::*;
use risingwave_common::error::tonic::extra::{Score, ScoredError};
use risingwave_pb::meta::event_log::{Event, EventRecovery};

use crate::barrier::partial_graph::{
    GlobalRecoveryDrops, PartialGraphEvent, PartialGraphManager, PartialGraphManagerEvent,
    WorkerEvent,
};

impl<C: GlobalBarrierWorkerContext> GlobalBarrierWorker<C> {
    /// Recovery the whole cluster from the latest epoch.
    ///
    /// If `paused_reason` is `Some`, all data sources (including connectors and DMLs) will be
    /// immediately paused after recovery, until the user manually resume them either by restarting
    /// the cluster or `risectl` command. Used for debugging purpose.
    ///
    /// Returns the new state of the barrier manager after recovery.
    pub async fn recovery(&mut self, is_paused: bool, recovery_reason: RecoveryReason) {
        let (reason_str, drops) = match &recovery_reason {
            RecoveryReason::Bootstrap(_) => {
                ("bootstrap".to_owned(), GlobalRecoveryDrops::default())
            }
            RecoveryReason::Failover(err) => (
                format!("failed over: {}", err.as_report()),
                self.clear_on_err(err).await,
            ),
            RecoveryReason::Adhoc => (
                "adhoc recovery".to_owned(),
                self.clear_on_err(&MetaErrorInner::AdhocRecovery.into())
                    .await,
            ),
        };
        self.context.abort_and_mark_blocked(None, &recovery_reason);
        self.context
            .start_sink_recovery(RecoveryStart::Global)
            .await
            .expect("sink coordinator manager should be running during global recovery");

        // Dropping control streams can make old sink writers reconnect. Install the global fence
        // and wait for existing coordinators to stop before opening that retry window.
        self.partial_graph_manager.clear_worker();

        let mut recover_txs = self.checkpoint_control.take_recovery_waiters();
        let (failed_databases, running_job_ids) = self
            .recovery_inner(is_paused, reason_str, &mut recover_txs, &drops)
            .await;
        // Global reload has purged the dropped tables. The original callers
        // must not unregister them a second time.
        for notifier in drops.notifiers {
            notifier.notify_pre_applied();
        }
        self.context
            .mark_ready(
                MarkReadyOptions::Global { failed_databases },
                running_job_ids,
            )
            .await
            .expect("sink coordinator manager should be running after global recovery");

        for (database_id, sender) in recover_txs {
            self.checkpoint_control
                .notify_or_defer_recovery(database_id, sender);
        }

        if let RecoveryReason::Bootstrap(tx) = recovery_reason {
            // recovery_inner installs the successful attempt's placement snapshot. Send it
            // only after recovery is ready, before the normal loop consumes worker updates.
            let _ = tx.send(self.active_streaming_nodes.current().clone());
        }
    }

    #[await_tree::instrument("recovery({recovery_reason})")]
    async fn recovery_inner(
        &mut self,
        is_paused: bool,
        recovery_reason: String,
        recover_txs: &mut Vec<(Option<DatabaseId>, Sender<()>)>,
        drops: &GlobalRecoveryDrops,
    ) -> (HashMap<DatabaseId, HashSet<JobId>>, HashSet<JobId>) {
        let event_log_manager_ref = self.env.event_log_manager_ref();

        tracing::info!("recovery start!");
        event_log_manager_ref.add_event_logs(vec![Event::Recovery(
            EventRecovery::global_recovery_start(recovery_reason.clone()),
        )]);

        let retry_strategy = get_retry_strategy();

        // We take retry into consideration because this is the latency user sees for a cluster to
        // get recovered.
        let recovery_timer = GLOBAL_META_METRICS
            .recovery_latency
            .with_label_values(&["global"])
            .start_timer();

        let enable_per_database_isolation = self.enable_per_database_isolation();

        let recovery_future = tokio_retry::Retry::spawn(retry_strategy, || async {
            self.env.stream_client_pool().invalidate_all();
            // Notify in every recovery retry so foreground creation handlers can either cancel an
            // early-failing job or re-register their finish notifier after recovery.
            self.context
                .notify_creating_job_failed(None, recovery_reason.clone())
                .await;

            // Init stops the old actors. Do this before runtime reload can release
            // state via buffered DROPs or the global Hummock purge. A worker missing
            // from the fresh snapshot has already left the cluster.
            let active_streaming_nodes = self.context.active_streaming_nodes().await?;
            let mut partial_graph_manager = PartialGraphManager::recover(
                self.env.clone(),
                active_streaming_nodes.current(),
                self.context.clone(),
            ).await;
            let mut unfenced_databases = HashSet::new();
            for &worker_id in active_streaming_nodes.current().keys() {
                if !partial_graph_manager.control_stream_manager().waiting_for_init(worker_id) {
                    continue;
                }
                if drops.required_workers.contains(&worker_id) {
                    return Err(anyhow!(
                        "waiting for worker {worker_id} to stop old actors before DROP cleanup"
                    ).into());
                }
                // An unavailable host only blocks reload if its database has a
                // queued DROP. Check both live placement and graphs already resetting.
                unfenced_databases.extend(
                    self.checkpoint_control.databases_failed_at_worker_err(worker_id),
                );
                unfenced_databases.extend(
                    drops.resetting_workers.iter().filter_map(|(&id, workers)| {
                        workers.contains(&worker_id).then_some(id)
                    }),
                );
            }

            let runtime_info_snapshot = self
                .context
                .reload_runtime_info(unfenced_databases)
                .await?;
            let BarrierWorkerRuntimeInfoSnapshot {
                recovery_context,
                mut state_table_committed_epochs,
                mut state_table_log_epochs,
                mut mv_depended_subscriptions,
                mut creating_jobs,
                hummock_version_stats,
                database_infos,
                mut cdc_table_snapshot_splits,
            } = runtime_info_snapshot;

            // Derive a conservative job set from the snapshot already loaded for recovery. It
            // includes both main-graph jobs and independently checkpointed jobs, and avoids a
            // later catalog query after some databases have entered recovery.
            let database_job_ids = recovery_context
                .fragment_context
                .streaming_job_databases
                .iter()
                .fold(HashMap::<_, HashSet<_>>::new(), |mut job_ids, (job_id, database_id)| {
                    job_ids
                        .entry(*database_id)
                        .or_default()
                        .insert(*job_id);
                    job_ids
                });
            {
                let mut empty_databases = HashSet::new();
                let mut collected_databases = HashMap::new();
                let mut collecting_databases = HashMap::new();
                let mut failed_databases = HashMap::new();
                for &database_id in recovery_context.fragment_context.database_map.keys() {
                    let mut recoverer = partial_graph_manager.start_recover();
                    let result: MetaResult<_> = try {
                        let Some(rendered_info) = render_runtime_info(
                            self.env.actor_id_generator(),
                            &active_streaming_nodes,
                            recoverer.control_stream_manager(),
                            &recovery_context,
                            database_id,
                        )
                            .inspect_err(|err: &MetaError| {
                                warn!(%database_id, err = %err.as_report(), "render runtime info failed");
                            })? else {
                            empty_databases.insert(database_id);
                            continue;
                        };
                        BarrierWorkerRuntimeInfoSnapshot::validate_database_info(
                            database_id,
                            &rendered_info.job_infos,
                            &active_streaming_nodes,
                            &rendered_info.stream_actors,
                            &state_table_committed_epochs,
                        )
                        .inspect_err(|err| {
                            warn!(%database_id, err = %err.as_report(), "rendered runtime info failed validation");
                        })?;
                        let RenderedDatabaseRuntimeInfo {
                            job_infos,
                            stream_actors,
                            mut source_splits,
                            batch_refresh,
                            iceberg_v3,
                        } = rendered_info;
                        recoverer.inject_database_initial_barrier(
                            database_id,
                            job_infos,
                            &recovery_context.job_extra_info,
                            &mut state_table_committed_epochs,
                            &mut state_table_log_epochs,
                            &recovery_context.fragment_relations,
                            &stream_actors,
                            &mut source_splits,
                            &mut creating_jobs,
                            &mut mv_depended_subscriptions,
                            is_paused.then_some(RecoveryPause::OnBootstrap),
                            &hummock_version_stats,
                            &mut cdc_table_snapshot_splits,
                            batch_refresh,
                            iceberg_v3,
                        )?
                    };
                    let collector = match result {
                        Ok(database) => {
                            DatabaseInitialBarrierCollector {
                                database_id,
                                initializing_partial_graphs: recoverer.all_initializing(),
                                database,
                            }
                        }
                        Err(e) => {
                            warn!(%database_id, e = %e.as_report(), "failed to inject database initial barrier");
                            assert!(failed_databases.insert(database_id, recoverer.failed()).is_none(), "non-duplicate");
                            continue;
                        }
                    };
                    if !collector.is_collected() {
                        assert!(collecting_databases.insert(database_id, collector).is_none());
                    } else {
                        warn!(%database_id, "database has no node to inject initial barrier");
                        assert!(collected_databases.insert(database_id, collector.finish()).is_none());
                    }
                }
                if !empty_databases.is_empty() {
                    info!(?empty_databases, "empty database in global recovery");
                }
                while !collecting_databases.is_empty() {
                    match partial_graph_manager.next_event(&self.context).await {
                        PartialGraphManagerEvent::Worker(_, WorkerEvent::WorkerConnected) => {
                            // not handle WorkerConnected yet
                        }
                        PartialGraphManagerEvent::Worker(worker_id, WorkerEvent::WorkerError { err, affected_partial_graphs }) => {
                            let affected_databases: HashSet<_> = affected_partial_graphs.into_iter().map(|partial_graph_id| {
                                let (database_id, _) = from_partial_graph_id(partial_graph_id);
                                database_id
                            }).collect();
                            warn!(%worker_id, err = %err.as_report(), "worker node failure during recovery");
                            // A worker can fail after its database initialized but before the
                            // other databases finish. Keep its RECOVER waiters pending too.
                            let is_affected = |id: &DatabaseId, database: &DatabaseCheckpointControl| {
                                affected_databases.contains(id) || !database.is_valid_after_worker_err(worker_id)
                            };
                            let collecting = collecting_databases
                                .extract_if(|id, collector| is_affected(id, &collector.database))
                                .map(|(id, collector)| (id, collector.database));
                            let collected = collected_databases
                                .extract_if(|id, database| is_affected(id, database));
                            for (failed_database_id, database) in collecting.chain(collected) {
                                warn!(%failed_database_id, %worker_id, "worker failure during global recovery, resetting database");
                                let resetting_partial_graphs = database.reset_partial_graphs(&mut partial_graph_manager);
                                assert!(failed_databases.insert(failed_database_id, resetting_partial_graphs).is_none());
                            }
                        }
                        PartialGraphManagerEvent::PartialGraph(partial_graph_id, event) => {
                            match event {
                                PartialGraphEvent::BarrierCollected(_) => {
                                    unreachable!("no barrier collected event on initializing")
                                }
                                // Global recovery pre-applies buffered DROPs during runtime reload.
                                PartialGraphEvent::ActorsStopped => {}
                                PartialGraphEvent::Reset(_) => {
                                    // Reset responses only carry diagnostic root errors. Recovery
                                    // itself only needs to track the partial graphs still resetting.
                                    let (database_id, _) =
                                        from_partial_graph_id(partial_graph_id);
                                    let resetting_partial_graphs = failed_databases
                                        .get_mut(&database_id)
                                        .expect("reset partial graph should belong to a failed database");
                                    assert!(
                                        resetting_partial_graphs.remove(&partial_graph_id),
                                        "partial graph {partial_graph_id} should be resetting"
                                    );
                                }
                                PartialGraphEvent::Error(worker_id) => {
                                    let (database_id, _) = from_partial_graph_id(partial_graph_id);
                                    if let Some(collector) = collecting_databases.remove(&database_id) {
                                        warn!(%database_id, %worker_id, "database reset during global recovery");
                                        let resetting_partial_graphs = collector.database.reset_partial_graphs(&mut partial_graph_manager);
                                        assert!(failed_databases.insert(database_id, resetting_partial_graphs).is_none());
                                    } else if let Some(database) = collected_databases.remove(&database_id) {
                                        warn!(%database_id, %worker_id, "database initialized but later reset during global recovery");
                                        let resetting_partial_graphs = database.reset_partial_graphs(&mut partial_graph_manager);
                                        assert!(failed_databases.insert(database_id, resetting_partial_graphs).is_none());
                                    } else {
                                        assert!(failed_databases.contains_key(&database_id));
                                    }
                                }
                                PartialGraphEvent::Initialized => {
                                    let (database_id, _) = from_partial_graph_id(partial_graph_id);
                                    if failed_databases.contains_key(&database_id) {
                                        assert!(!collecting_databases.contains_key(&database_id));
                                        // ignore the lately initialized partial graph of failed database
                                        continue;
                                    }
                                    let Entry::Occupied(mut entry) = collecting_databases.entry(database_id) else {
                                        unreachable!("should exist")
                                    };
                                    let collector = entry.get_mut();
                                    collector.partial_graph_initialized(partial_graph_id);
                                    if collector.is_collected() {
                                        let collector = entry.remove();
                                        assert!(collected_databases.insert(database_id, collector.finish()).is_none());
                                    }
                                }
                            }
                        }
                    }
                }
                debug!("collected initial barrier");
                if !creating_jobs.is_empty() {
                    warn!(job_ids = ?creating_jobs.iter().collect_vec(), "unused recovered creating jobs in recovery");
                }
                if !mv_depended_subscriptions.is_empty() {
                    warn!(?mv_depended_subscriptions, "unused subscription infos in recovery");
                }
                if !state_table_committed_epochs.is_empty() {
                    warn!(?state_table_committed_epochs, "unused state table committed epoch in recovery");
                }
                if !enable_per_database_isolation && !failed_databases.is_empty() {
                    return Err(anyhow!(
                        "global recovery failed due to failure of databases {:?}",
                        failed_databases.keys().collect_vec()).into()
                    );
                }
                let failed_database_job_ids = failed_databases
                    .keys()
                    .map(|database_id| {
                        (
                            *database_id,
                            database_job_ids
                                .get(database_id)
                                .cloned()
                                .unwrap_or_default(),
                        )
                    })
                    .collect();
                let running_job_ids = collected_databases
                    .values()
                    .flat_map(|database| {
                        database.independent_checkpoint_job_controls.iter().filter_map(
                            |(job_id, control)| control.running().is_some().then_some(*job_id),
                        )
                    })
                    .collect();
                let checkpoint_control = CheckpointControl::recover(
                    collected_databases,
                    failed_databases,
                    hummock_version_stats,
                    self.env.clone(),
                );

                let reader = self.env.system_params_reader().await;
                let checkpoint_frequency = reader.checkpoint_frequency();
                let barrier_interval = Duration::from_millis(reader.barrier_interval_ms() as u64);
                let periodic_barriers = PeriodicBarriers::new(
                    barrier_interval,
                    checkpoint_frequency,
                    database_infos,
                );

                self.context
                    .refresh_table_refill_runtime_state_after_recovery()
                    .await?;

                Ok((
                    active_streaming_nodes,
                    partial_graph_manager,
                    checkpoint_control,
                    periodic_barriers,
                    failed_database_job_ids,
                    running_job_ids,
                ))
            }
        }.inspect_err(|err: &MetaError| {
            tracing::error!(error = %err.as_report(), "recovery failed");
            event_log_manager_ref.add_event_logs(vec![Event::Recovery(
                EventRecovery::global_recovery_failure(recovery_reason.clone(), err.to_report_string()),
            )]);
            GLOBAL_META_METRICS.recovery_failure_cnt.with_label_values(&["global"]).inc();
        }))
        .instrument(tracing::info_span!("recovery_attempt"));

        let mut update_barrier_requests = vec![];
        let mut recovery_future = Box::pin(recovery_future);
        let mut request_rx_closed = false;
        let new_state = loop {
            select! {
                biased;
                new_state = &mut recovery_future => {
                    break new_state.expect("Retry until recovery success.");
                }
                request = pin!(self.request_rx.recv()), if !request_rx_closed => {
                    let Some(request) = request else {
                        warn!("request rx channel closed during recovery");
                        request_rx_closed = true;
                        continue;
                    };
                    match request {
                        BarrierManagerRequest::GetBackfillProgress(tx) => {
                            let _ = tx.send(Err(anyhow!("cluster under recovery[{}]", recovery_reason).into()));
                        }
                        BarrierManagerRequest::GetFragmentBackfillProgress(tx) => {
                            let _ = tx.send(Err(anyhow!("cluster under recovery[{}]", recovery_reason).into()));
                        }
                        BarrierManagerRequest::GetCdcProgress(tx) => {
                            let _ = tx.send(Err(anyhow!("cluster under recovery[{}]", recovery_reason).into()));
                        }
                        BarrierManagerRequest::AdhocRecovery { database_id, sender } => {
                            recover_txs.retain(|(_, tx)| !tx.is_closed());
                            if !sender.is_closed() {
                                recover_txs.push((database_id, sender));
                            }
                        }
                        BarrierManagerRequest::UpdateDatabaseBarrier(request) => {
                            update_barrier_requests.push(request);
                        }
                    }
                }
            }
        };

        drop(recovery_future);
        let duration = recovery_timer.stop_and_record();

        let (
            active_streaming_nodes,
            partial_graph_manager,
            checkpoint_control,
            periodic_barriers,
            failed_database_job_ids,
            running_job_ids,
        ) = new_state;
        self.active_streaming_nodes = active_streaming_nodes;
        self.partial_graph_manager = partial_graph_manager;
        self.checkpoint_control = checkpoint_control;
        self.periodic_barriers = periodic_barriers;

        tracing::info!("recovery success");

        for UpdateDatabaseBarrierRequest {
            database_id,
            barrier_interval_ms,
            checkpoint_frequency,
            sender,
        } in update_barrier_requests
        {
            self.periodic_barriers.update_database_barrier(
                database_id,
                barrier_interval_ms,
                checkpoint_frequency,
            );
            let _ = sender.send(());
        }

        let recovering_databases = self
            .checkpoint_control
            .recovering_databases()
            .map(|database| database.as_raw_id())
            .collect_vec();
        let running_databases = self
            .checkpoint_control
            .running_databases()
            .map(|database| database.as_raw_id())
            .collect_vec();

        event_log_manager_ref.add_event_logs(vec![Event::Recovery(
            EventRecovery::global_recovery_success(
                recovery_reason.clone(),
                duration as f32,
                running_databases,
                recovering_databases,
            ),
        )]);

        self.env
            .notification_manager()
            .notify_frontend_without_version(Operation::Update, Info::Recovery(Recovery {}));
        self.env
            .notification_manager()
            .notify_compute_without_version(Operation::Update, Info::Recovery(Recovery {}));

        (failed_database_job_ids, running_job_ids)
    }
}
