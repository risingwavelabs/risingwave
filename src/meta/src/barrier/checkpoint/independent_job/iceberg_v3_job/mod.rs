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

mod checkpoint;
mod render;

use std::cmp::max;
use std::collections::{HashMap, HashSet, VecDeque, hash_map};
use std::mem::replace;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;
use std::sync::atomic::AtomicU32;

use risingwave_common::catalog::TableId;
use risingwave_common::id::{JobId, SinkId};
use risingwave_common::metrics::{LabelGuardedHistogram, LabelGuardedIntGauge};
use risingwave_common::util::epoch::{Epoch, EpochPair};
use risingwave_common::util::stream_graph_visitor::visit_stream_node_cont;
use risingwave_connector::sink::decouple_checkpoint_log_sink::COMMIT_CHECKPOINT_INTERVAL;
use risingwave_meta_model::{WorkerId, streaming_job};
use risingwave_pb::common::WorkerNode;
use risingwave_pb::ddl_service::PbBackfillType;
use risingwave_pb::hummock::HummockVersionStats;
use risingwave_pb::id::{ActorId, FragmentId, IcebergCompactionTaskId};
use risingwave_pb::stream_plan::barrier_mutation::Mutation;
use risingwave_pb::stream_plan::iceberg_pk_index_compaction_context::{Phase, ResolverTaskInput};
use risingwave_pb::stream_plan::{
    IcebergPkIndexCompactionContext, PbDispatchOutputMapping, UpdateMutation,
};
use risingwave_pb::stream_service::BarrierCompleteResponse;
use tracing::info;

use self::checkpoint::CommitCheckpointInterval;
use self::render::{
    CompactionTransition, IcebergV3FragmentPartition, RenderedResolver,
    build_compaction_transitions, partition_resolver,
};
use super::{
    BatchRefreshRenderResult, CreatingStreamingJobControl, IndependentCheckpointJob,
    IndependentCheckpointJobControl, IndependentCheckpointJobStatus, IndependentJobControl,
    IndependentJobInfo, InitialPartialGraphRequest, RenderedIndependentJobActors,
    SnapshotPhaseControl, add_initial_partial_graph, build_initial_add_mutation,
};
use crate::MetaResult;
use crate::barrier::command::{
    FinishReplaceWithIcebergSchemaChange, IcebergPkIndexCompactionOverwrite, PostCollectCommand,
    ThrottleConfigMap, UpstreamTableLogEpochs, extract_throttle_config,
};
use crate::barrier::context::CreateIndependentStreamingJobCommandInfo;
use crate::barrier::edge_builder::FragmentEdgeBuilder;
use crate::barrier::info::BarrierInfo;
use crate::barrier::partial_graph::{
    CollectedBarrier, PartialGraphBarrierInfo, PartialGraphManager, PartialGraphRecoverer,
    PartialGraphStat,
};
use crate::barrier::progress::TrackingJob;
use crate::barrier::rpc::{ControlStreamManager, to_partial_graph_id};
use crate::barrier::{BackfillProgress, BarrierKind, FragmentBackfillProgress, TracedEpoch};
use crate::controller::fragment::InflightFragmentInfo;
use crate::controller::scale::LoadedFragment;
use crate::manager::iceberg_pk_index_sink::CompactionOverwrite;
use crate::model::{FragmentDownstreamRelation, StreamActor};
use crate::notification::{CollectionNotifier, NotifierStarter};
use crate::rpc::metrics::GLOBAL_META_METRICS;
use crate::stream::{ExtendedFragmentBackfillOrder, GlobalActorIdGen};

struct IcebergV3BarrierStats {
    consuming_snapshot_barrier_latency: LabelGuardedHistogram,
    consuming_log_store_barrier_latency: LabelGuardedHistogram,
    inflight_barrier_num: LabelGuardedIntGauge,
    snapshot_epoch: u64,
}

fn synthetic_compaction_epoch(prev_epoch: Epoch, curr_epoch: Epoch) -> Epoch {
    let synthetic_physical_time = prev_epoch
        .physical_time()
        .checked_add(1)
        .expect("synthetic compaction epoch should not overflow");
    let synthetic = Epoch::from_physical_time(synthetic_physical_time);
    // Normally generated upstream barriers use `Epoch::next()`, which reserves at least one
    // physical epoch between `prev_epoch` and `curr_epoch` for a synthetic boundary.
    assert!(
        synthetic > prev_epoch && synthetic < curr_epoch,
        "synthetic compaction epoch must be between {} and {}",
        prev_epoch.0,
        curr_epoch.0
    );
    synthetic
}

impl IcebergV3BarrierStats {
    fn new(job_id: JobId, snapshot_epoch: u64) -> Self {
        let table_id_str = format!("{}", job_id);
        Self {
            snapshot_epoch,
            consuming_snapshot_barrier_latency: GLOBAL_META_METRICS
                .snapshot_backfill_barrier_latency
                .with_guarded_label_values(&[table_id_str.as_str(), "consuming_snapshot"]),
            consuming_log_store_barrier_latency: GLOBAL_META_METRICS
                .snapshot_backfill_barrier_latency
                .with_guarded_label_values(&[table_id_str.as_str(), "consuming_log_store"]),
            inflight_barrier_num: GLOBAL_META_METRICS
                .snapshot_backfill_inflight_barrier_num
                .with_guarded_label_values(&[&table_id_str]),
        }
    }
}

impl PartialGraphStat for IcebergV3BarrierStats {
    fn observe_barrier_latency(&self, epoch: EpochPair, barrier_latency_secs: f64) {
        let barrier_latency_metrics = if epoch.prev < self.snapshot_epoch {
            &self.consuming_snapshot_barrier_latency
        } else {
            &self.consuming_log_store_barrier_latency
        };
        barrier_latency_metrics.observe(barrier_latency_secs);
    }

    fn observe_barrier_num(&self, inflight_barrier_num: usize, _collected_barrier_num: usize) {
        self.inflight_barrier_num.set(inflight_barrier_num as _);
    }
}

#[derive(Debug)]
struct IcebergV3Input {
    phase: IcebergV3InputPhase,
    /// Original upstream barriers retained during snapshot consumption and then replayed from the
    /// log store after the snapshot finishes.
    pending_upstream_barriers: VecDeque<BarrierInfo>,
}

#[derive(Debug)]
enum IcebergV3InputPhase {
    Snapshot(SnapshotPhaseControl),
    LogStore { tracking_job: Option<TrackingJob> },
}

#[derive(Debug)]
enum IcebergV3JobStatus {
    Running(IcebergV3Input),
    Compacting {
        input: IcebergV3Input,
        apply: CompactionApply,
    },
}

impl IcebergV3JobStatus {
    fn next_compaction_barriers(
        &mut self,
        job_id: JobId,
        upstream_barrier: &BarrierInfo,
    ) -> MetaResult<(Vec<BarrierInfo>, BarrierInfo, BarrierInfo)> {
        match self {
            IcebergV3JobStatus::Running(input) => {
                let IcebergV3Input {
                    phase,
                    pending_upstream_barriers,
                } = input;
                match phase {
                    IcebergV3InputPhase::Snapshot(snapshot) => {
                        pending_upstream_barriers.push_back(upstream_barrier.clone());
                        let begin = snapshot.next_fake_barrier(&BarrierKind::Checkpoint(vec![]));
                        let end = snapshot.next_fake_barrier(&BarrierKind::Checkpoint(vec![]));
                        Ok((vec![], begin, end))
                    }
                    IcebergV3InputPhase::LogStore { .. } => {
                        if !upstream_barrier.kind.is_checkpoint() {
                            return Err(anyhow::anyhow!(
                                "Iceberg pk-index compaction requires a checkpoint command barrier"
                            )
                            .into());
                        }
                        pending_upstream_barriers.push_back(upstream_barrier.clone());

                        let checkpoint_index = pending_upstream_barriers
                            .iter()
                            .position(|barrier| barrier.kind.is_checkpoint())
                            .expect("new upstream barrier should be a checkpoint");

                        let barriers_before_compaction = pending_upstream_barriers
                            .drain(..checkpoint_index)
                            .collect();
                        let BarrierInfo {
                            prev_epoch,
                            curr_epoch,
                            kind: BarrierKind::Checkpoint(checkpoint_epochs),
                        } = pending_upstream_barriers
                            .pop_front()
                            .expect("selected checkpoint should exist")
                        else {
                            unreachable!("selected barrier should be a checkpoint")
                        };
                        let synthetic_epoch = TracedEpoch::new(synthetic_compaction_epoch(
                            prev_epoch.value(),
                            curr_epoch.value(),
                        ));
                        let begin_barrier = BarrierInfo {
                            prev_epoch,
                            curr_epoch: synthetic_epoch.clone(),
                            kind: BarrierKind::Checkpoint(checkpoint_epochs),
                        };
                        let end_barrier = BarrierInfo {
                            prev_epoch: synthetic_epoch.clone(),
                            curr_epoch,
                            kind: BarrierKind::Checkpoint(vec![synthetic_epoch.value().0]),
                        };

                        Ok((barriers_before_compaction, begin_barrier, end_barrier))
                    }
                }
            }
            IcebergV3JobStatus::Compacting { .. } => Err(anyhow::anyhow!(
                "Iceberg V3 job {} is already applying compaction",
                job_id
            )
            .into()),
        }
    }
}

#[derive(Debug)]
struct CompactionApply {
    notifier: CollectionNotifier,
    phase: CompactionApplyPhase,
}

#[derive(Debug)]
enum CompactionApplyPhase {
    /// B1 is in flight. Its acknowledgement injects B2 and transfers to
    /// `EndCompletion`.
    BeginAck {
        task_id: IcebergCompactionTaskId,
        begin_epoch: u64,
        end_barrier: BarrierInfo,
        /// Actors from the normal-input, resolver, and long-running partitions.
        node_actors: HashMap<WorkerId, HashSet<ActorId>>,
        end_transition: CompactionTransition,
        overwrite: CompactionOverwrite,
    },
    /// B2 is in flight and the state machine still owns the overwrite. Starting B2 completion
    /// moves the overwrite into `CompleteBarrierTask` and transfers to `EndAck`.
    EndCompletion {
        end_epoch: u64,
        overwrite: CompactionOverwrite,
    },
    /// B2 and its overwrite are being committed by `CompleteBarrierTask`.
    EndAck { end_epoch: u64 },
}

#[derive(Debug)]
pub(crate) struct IcebergV3RenderResult {
    active: BatchRefreshRenderResult,
    active_stream_actors: HashMap<FragmentId, Vec<StreamActor>>,
    active_downstreams: FragmentDownstreamRelation,
    resolver: RenderedResolver,
    partition: IcebergV3FragmentPartition,
}

impl IcebergV3RenderResult {
    pub(crate) fn active_fragment_infos(&self) -> &HashMap<FragmentId, InflightFragmentInfo> {
        &self.active.fragment_infos
    }

    pub(crate) fn active_downstreams(&self) -> &FragmentDownstreamRelation {
        &self.active_downstreams
    }

    pub(crate) fn all_fragment_infos(&self) -> impl Iterator<Item = &InflightFragmentInfo> + '_ {
        self.active
            .fragment_infos
            .values()
            .chain(std::iter::once(&self.resolver.fragment_info))
    }
}

/// Independent control for an Iceberg V3 sink. It owns snapshot and log-store progress for the
/// job's entire lifetime and retains the inactive resolver graph for future compaction commands.
pub(crate) struct IcebergV3JobCheckpointControl {
    schema_change: Option<(u64, Arc<FinishReplaceWithIcebergSchemaChange>)>,
    schema_id_after_change: Option<i32>,
    control: IndependentJobControl,
    commit_checkpoint_interval: CommitCheckpointInterval,
    status: IcebergV3JobStatus,
    fragment_infos: HashMap<FragmentId, InflightFragmentInfo>,
    node_actors: HashMap<WorkerId, HashSet<ActorId>>,
    max_pending_barrier_num: usize,
    upstream_lag: risingwave_common::metrics::LabelGuardedIntGauge,
    /// Current actor definitions for the normal-input and long-running partitions. Scaling must
    /// update these together with `fragment_infos`.
    active_stream_actors: HashMap<FragmentId, Vec<StreamActor>>,
    /// Fragment-level relations of the active graph. Actor-level transition edges are derived from
    /// these relations for each compaction command.
    active_downstreams: FragmentDownstreamRelation,
    resolver: RenderedResolver,
    partition: IcebergV3FragmentPartition,
}

impl IcebergV3JobCheckpointControl {
    pub(crate) fn render_actors_and_build_job_info(
        fragments: &HashMap<FragmentId, LoadedFragment>,
        downstreams: &FragmentDownstreamRelation,
        definition: &str,
        actor_id_generator: &AtomicU32,
        worker_nodes: &HashMap<WorkerId, WorkerNode>,
        control_stream_manager: &ControlStreamManager,
        database_resource_group: &str,
        streaming_job_model: &streaming_job::Model,
        partial_graph_id: risingwave_pb::id::PartialGraphId,
    ) -> MetaResult<IcebergV3RenderResult> {
        let rendered = RenderedIndependentJobActors::render(
            fragments,
            downstreams,
            definition,
            actor_id_generator,
            worker_nodes,
            database_resource_group,
            streaming_job_model,
        )?;
        let mut active_downstreams = downstreams.clone();
        let (active, resolver, partition) = partition_resolver(rendered, &mut active_downstreams)?;
        let active_stream_actors = active.stream_actors.clone();
        let active = active.build_job_info(
            &active_downstreams,
            partial_graph_id,
            control_stream_manager,
        )?;
        Ok(IcebergV3RenderResult {
            active,
            active_stream_actors,
            active_downstreams,
            resolver,
            partition,
        })
    }

    pub(crate) fn create<'a>(
        entry: hash_map::VacantEntry<'a, JobId, IndependentCheckpointJobControl>,
        create_info: CreateIndependentStreamingJobCommandInfo,
        notifier: Option<&mut NotifierStarter>,
        snapshot_backfill_upstream_tables: HashSet<TableId>,
        snapshot_epoch: u64,
        version_stat: &HummockVersionStats,
        term_id: &str,
        partial_graph_manager: &mut PartialGraphManager,
        render_result: IcebergV3RenderResult,
    ) -> MetaResult<&'a mut Self> {
        let info = create_info.info.clone();
        let job_id = info.stream_job_fragments.stream_job_id();
        let database_id = info.streaming_job.database_id();
        let partial_graph_id = to_partial_graph_id(database_id, Some(job_id));

        let IcebergV3RenderResult {
            active:
                BatchRefreshRenderResult {
                    fragment_infos,
                    node_actors,
                    actors_to_create,
                },
            active_stream_actors,
            active_downstreams,
            resolver,
            partition,
        } = render_result;
        let (snapshot, initial_barrier_info) =
            SnapshotPhaseControl::for_new_job(snapshot_epoch, &fragment_infos, &info, version_stat);
        assert!(
            info.cdc_table_snapshot_splits.is_none(),
            "should not have cdc backfill for snapshot backfill job"
        );
        let initial_mutation = build_initial_add_mutation(
            &fragment_infos,
            &info.fragment_backfill_ordering,
            Default::default(),
        );

        let opts = &partial_graph_manager.control_stream_manager().env.opts;
        let max_pending_barrier_num = super::snapshot_backfill_max_pending_barrier_num(
            opts.in_flight_barrier_nums,
            opts.snapshot_backfill_barrier_amplification_factor,
        );
        let commit_checkpoint_interval = CommitCheckpointInterval::from_fragment_nodes(
            fragment_infos.values().map(|fragment| &fragment.nodes),
        )?;

        let iceberg_job = Self {
            schema_change: None,
            schema_id_after_change: None,
            commit_checkpoint_interval,
            control: IndependentJobControl::new(IndependentJobInfo::from_fragment_infos(
                database_id,
                job_id,
                snapshot_epoch,
                snapshot_backfill_upstream_tables,
                fragment_infos
                    .values()
                    .chain(std::iter::once(&resolver.fragment_info)),
            )),
            status: IcebergV3JobStatus::Running(IcebergV3Input {
                phase: IcebergV3InputPhase::Snapshot(snapshot),
                pending_upstream_barriers: VecDeque::new(),
            }),
            fragment_infos,
            upstream_lag: GLOBAL_META_METRICS
                .snapshot_backfill_lag
                .with_guarded_label_values(&[&format!("{}", job_id)]),
            node_actors,
            max_pending_barrier_num,
            active_stream_actors,
            active_downstreams,
            resolver,
            partition,
        };

        let mut graph_adder = partial_graph_manager.add_partial_graph(
            partial_graph_id,
            term_id,
            IcebergV3BarrierStats::new(job_id, snapshot_epoch),
        );
        if let Err(error) = add_initial_partial_graph(
            &mut graph_adder,
            partial_graph_id,
            InitialPartialGraphRequest {
                node_actors: &iceberg_job.node_actors,
                state_table_ids: &iceberg_job.control.info.state_table_ids,
                barrier_info: initial_barrier_info,
                actors_to_create,
                mutation: initial_mutation,
                notifier,
                create_info,
            },
        ) {
            graph_adder.failed();
            entry.insert(IndependentCheckpointJobControl::resetting(
                iceberg_job.control.info.snapshot_backfill_upstream_tables,
            ));
            return Err(error);
        }
        graph_adder.added();

        let control = entry.insert(IndependentCheckpointJobControl::iceberg_v3(
            job_id,
            partial_graph_id,
            IndependentCheckpointJobStatus::Initial { snapshot_epoch },
            iceberg_job,
        ));
        let Some(IndependentCheckpointJob::IcebergV3(job)) = control.running_mut() else {
            unreachable!()
        };
        Ok(job)
    }

    fn recover_snapshot_phase(
        job_id: JobId,
        snapshot_backfill_upstream_tables: &HashSet<TableId>,
        upstream_table_log_epochs: &UpstreamTableLogEpochs,
        snapshot_epoch: u64,
        committed_epoch: u64,
        upstream_barrier_info: &BarrierInfo,
        fragment_infos: &HashMap<FragmentId, InflightFragmentInfo>,
        backfill_order: &ExtendedFragmentBackfillOrder,
        version_stat: &HummockVersionStats,
    ) -> MetaResult<(IcebergV3Input, BarrierInfo)> {
        let (snapshot, first_barrier_info) = SnapshotPhaseControl::for_recovery(
            job_id,
            snapshot_epoch,
            committed_epoch,
            fragment_infos,
            backfill_order,
            version_stat,
        );
        Ok((
            IcebergV3Input {
                phase: IcebergV3InputPhase::Snapshot(snapshot),
                pending_upstream_barriers:
                    CreatingStreamingJobControl::resolve_checkpoint_aligned_upstream_log_barriers(
                        snapshot_backfill_upstream_tables,
                        upstream_table_log_epochs,
                        snapshot_epoch,
                        upstream_barrier_info,
                    )?
                    .into(),
            },
            first_barrier_info,
        ))
    }

    fn recover_log_store_phase(
        job_id: JobId,
        snapshot_backfill_upstream_tables: &HashSet<TableId>,
        upstream_table_log_epochs: &UpstreamTableLogEpochs,
        committed_epoch: u64,
        upstream_barrier_info: &BarrierInfo,
    ) -> MetaResult<(IcebergV3Input, BarrierInfo)> {
        let (checkpoint_epoch, upstream_log_epochs) =
            CreatingStreamingJobControl::resolve_upstream_log_epochs(
                snapshot_backfill_upstream_tables,
                upstream_table_log_epochs,
                committed_epoch,
                upstream_barrier_info,
            )?;
        if checkpoint_epoch != committed_epoch {
            info!(
                %job_id,
                committed_epoch,
                preceding_checkpoint_epoch = checkpoint_epoch,
                "recovering Iceberg V3 job from an epoch lagged from upstream"
            );
        }
        let mut pending_upstream_barriers: VecDeque<_> =
            CreatingStreamingJobControl::compose_upstream_log_barriers(
                committed_epoch,
                upstream_log_epochs,
                upstream_barrier_info,
            )?
            .into();
        let mut first_barrier_info = pending_upstream_barriers
            .pop_front()
            .expect("resolved upstream log epochs should not be empty");
        assert!(first_barrier_info.kind.is_checkpoint());
        first_barrier_info.kind = BarrierKind::Initial;
        Ok((
            IcebergV3Input {
                phase: IcebergV3InputPhase::LogStore { tracking_job: None },
                pending_upstream_barriers,
            },
            first_barrier_info,
        ))
    }

    pub(crate) fn recover(
        control: IndependentJobControl,
        upstream_table_log_epochs: &UpstreamTableLogEpochs,
        upstream_barrier_info: &BarrierInfo,
        backfill_order: ExtendedFragmentBackfillOrder,
        version_stat: &HummockVersionStats,
        initial_mutation: Mutation,
        term_id: &str,
        partial_graph_recoverer: &mut PartialGraphRecoverer<'_>,
        render_result: IcebergV3RenderResult,
    ) -> MetaResult<Self> {
        let job_id = control.info.job_id;
        let partial_graph_id = control.info.partial_graph_id;
        let snapshot_epoch = control.info.snapshot_epoch;
        let committed_epoch = control
            .max_committed_epoch
            .expect("recovered independent job should have committed");
        let IcebergV3RenderResult {
            active:
                BatchRefreshRenderResult {
                    fragment_infos,
                    node_actors,
                    actors_to_create,
                },
            active_stream_actors,
            active_downstreams,
            resolver,
            partition,
        } = render_result;

        let (status, first_barrier_info) = if committed_epoch < snapshot_epoch {
            Self::recover_snapshot_phase(
                job_id,
                &control.info.snapshot_backfill_upstream_tables,
                upstream_table_log_epochs,
                snapshot_epoch,
                committed_epoch,
                upstream_barrier_info,
                &fragment_infos,
                &backfill_order,
                version_stat,
            )?
        } else {
            Self::recover_log_store_phase(
                job_id,
                &control.info.snapshot_backfill_upstream_tables,
                upstream_table_log_epochs,
                committed_epoch,
                upstream_barrier_info,
            )?
        };

        let commit_checkpoint_interval = CommitCheckpointInterval::from_fragment_nodes(
            fragment_infos.values().map(|fragment| &fragment.nodes),
        )?;
        partial_graph_recoverer.recover_graph(
            partial_graph_id,
            term_id,
            initial_mutation,
            &first_barrier_info,
            &node_actors,
            control.info.state_table_ids.iter().copied(),
            actors_to_create,
            IcebergV3BarrierStats::new(job_id, snapshot_epoch),
        )?;
        let opts = &partial_graph_recoverer.control_stream_manager().env.opts;
        let max_pending_barrier_num = super::snapshot_backfill_max_pending_barrier_num(
            opts.in_flight_barrier_nums,
            opts.snapshot_backfill_barrier_amplification_factor,
        );
        Ok(Self {
            control,
            schema_change: None,
            schema_id_after_change: None,
            commit_checkpoint_interval,
            status: IcebergV3JobStatus::Running(status),
            fragment_infos,
            node_actors,
            max_pending_barrier_num,
            upstream_lag: GLOBAL_META_METRICS
                .snapshot_backfill_lag
                .with_guarded_label_values(&[&format!("{}", job_id)]),
            active_stream_actors,
            active_downstreams,
            resolver,
            partition,
        })
    }

    pub(crate) fn pinned_upstream_tables(&self) -> &HashSet<TableId> {
        &self.control.info.snapshot_backfill_upstream_tables
    }

    pub(crate) fn gen_backfill_progress(&self) -> Option<BackfillProgress> {
        match &self.status {
            IcebergV3JobStatus::Running(IcebergV3Input {
                phase: IcebergV3InputPhase::Snapshot(snapshot),
                ..
            })
            | IcebergV3JobStatus::Compacting {
                input:
                    IcebergV3Input {
                        phase: IcebergV3InputPhase::Snapshot(snapshot),
                        ..
                    },
                ..
            } => {
                let progress = if snapshot.create_mview_tracker.is_finished() {
                    "Snapshot finished".to_owned()
                } else {
                    format!(
                        "Snapshot [{}]",
                        snapshot.create_mview_tracker.gen_backfill_progress()
                    )
                };
                Some(BackfillProgress {
                    progress,
                    backfill_type: PbBackfillType::SnapshotBackfill,
                })
            }
            IcebergV3JobStatus::Running(IcebergV3Input {
                phase: IcebergV3InputPhase::LogStore { .. },
                ..
            })
            | IcebergV3JobStatus::Compacting {
                input:
                    IcebergV3Input {
                        phase: IcebergV3InputPhase::LogStore { .. },
                        ..
                    },
                ..
            } => None,
        }
    }

    pub(crate) fn gen_fragment_backfill_progress(&self) -> Vec<FragmentBackfillProgress> {
        match &self.status {
            IcebergV3JobStatus::Running(IcebergV3Input {
                phase: IcebergV3InputPhase::Snapshot(snapshot),
                ..
            })
            | IcebergV3JobStatus::Compacting {
                input:
                    IcebergV3Input {
                        phase: IcebergV3InputPhase::Snapshot(snapshot),
                        ..
                    },
                ..
            } => snapshot
                .create_mview_tracker
                .collect_fragment_progress(&self.fragment_infos, true),
            IcebergV3JobStatus::Running(IcebergV3Input {
                phase: IcebergV3InputPhase::LogStore { .. },
                ..
            })
            | IcebergV3JobStatus::Compacting {
                input:
                    IcebergV3Input {
                        phase: IcebergV3InputPhase::LogStore { .. },
                        ..
                    },
                ..
            } => vec![],
        }
    }

    pub(crate) fn fragment_infos(&self) -> &HashMap<FragmentId, InflightFragmentInfo> {
        &self.fragment_infos
    }

    pub(crate) fn resolver_fragment_info(&self) -> &InflightFragmentInfo {
        &self.resolver.fragment_info
    }

    pub(crate) fn update_commit_checkpoint_interval(
        &mut self,
        properties: &HashMap<String, String>,
    ) -> MetaResult<()> {
        self.commit_checkpoint_interval.update(
            properties
                .get(COMMIT_CHECKPOINT_INTERVAL)
                .map(String::as_str),
        )
    }

    pub(crate) fn on_new_upstream_barrier(
        &mut self,
        partial_graph_manager: &mut PartialGraphManager,
        barrier_info: &BarrierInfo,
        mutation: Option<(
            risingwave_pb::stream_plan::barrier_mutation::Mutation,
            Option<&mut NotifierStarter>,
        )>,
    ) -> MetaResult<()> {
        match &mut self.status {
            IcebergV3JobStatus::Running(input) => {
                let (mut mutation, mut notifier) = mutation
                    .map(|(mutation, notifier)| (Some(mutation), notifier))
                    .unwrap_or_default();
                let progress_epoch = self
                    .control
                    .max_committed_epoch
                    .map_or(self.control.info.snapshot_epoch, |committed_epoch| {
                        max(committed_epoch, self.control.info.snapshot_epoch)
                    });
                self.upstream_lag.set(
                    barrier_info
                        .prev_epoch
                        .value()
                        .0
                        .saturating_sub(progress_epoch) as _,
                );
                let available = self.max_pending_barrier_num.saturating_sub(
                    partial_graph_manager.pending_barrier_num(self.control.info.partial_graph_id),
                );
                input
                    .pending_upstream_barriers
                    .push_back(barrier_info.clone());
                let barriers_to_inject = match &mut input.phase {
                    IcebergV3InputPhase::Snapshot(snapshot) => {
                        mutation = mutation.or_else(|| snapshot.take_start_backfill_mutation());
                        if available == 0 && mutation.is_none() {
                            vec![]
                        } else {
                            vec![snapshot.next_fake_barrier(&barrier_info.kind)]
                        }
                    }
                    IcebergV3InputPhase::LogStore { .. } => {
                        let barrier_num_to_inject = available.max(usize::from(mutation.is_some()));
                        let barrier_num_to_inject =
                            barrier_num_to_inject.min(input.pending_upstream_barriers.len());
                        input
                            .pending_upstream_barriers
                            .drain(..barrier_num_to_inject)
                            .collect()
                    }
                };

                for barrier_to_inject in barriers_to_inject {
                    let barrier_mutation = mutation.take();
                    let barrier_notifier = notifier.take();
                    // Snapshot completion must remain a checkpoint so creation can finish.
                    let force_checkpoint = barrier_mutation.is_some()
                        || barrier_to_inject.prev_epoch() == self.control.info.snapshot_epoch
                        || barrier_to_inject.curr_epoch.value().0
                            == self.control.info.snapshot_epoch;
                    let barrier_to_inject = self
                        .commit_checkpoint_interval
                        .transform(barrier_to_inject, force_checkpoint);
                    partial_graph_manager.inject_barrier(
                        self.control.info.partial_graph_id,
                        barrier_mutation,
                        &self.node_actors,
                        self.control.info.state_table_ids.iter().copied(),
                        self.node_actors.keys().copied(),
                        None,
                        PartialGraphBarrierInfo::new(
                            PostCollectCommand::barrier(),
                            barrier_to_inject,
                            barrier_notifier,
                            self.control.info.state_table_ids.clone(),
                        ),
                    )?;
                }
            }
            IcebergV3JobStatus::Compacting { input, .. } => {
                assert!(
                    mutation.is_none(),
                    "active Iceberg compaction must not receive a second mutation"
                );
                input
                    .pending_upstream_barriers
                    .push_back(barrier_info.clone());
            }
        }
        Ok(())
    }

    pub(crate) fn pre_apply_throttle(
        &mut self,
        throttle_config: &mut ThrottleConfigMap,
    ) -> Option<risingwave_pb::stream_plan::barrier_mutation::Mutation> {
        let mutation = extract_throttle_config(throttle_config, |fragment_id, stream_node| {
            if let Some(fragment_info) = self.fragment_infos.get_mut(&fragment_id) {
                fragment_info.nodes = stream_node.clone();
                true
            } else {
                false
            }
        });
        match &self.status {
            IcebergV3JobStatus::Running(_) => mutation,
            // The normal input is stopped while compacting. Retain the updated plan so actors
            // restarted by the End barrier use it, but do not inject a throttle mutation now.
            IcebergV3JobStatus::Compacting { .. } => None,
        }
    }

    pub(crate) fn collect(&mut self, collected_barrier: CollectedBarrier<'_>) -> bool {
        let (input, can_finish_snapshot) = match &mut self.status {
            IcebergV3JobStatus::Running(input) => (input, true),
            IcebergV3JobStatus::Compacting { input, .. } => (input, false),
        };
        match &mut input.phase {
            IcebergV3InputPhase::Snapshot(snapshot) => {
                let progress = collected_barrier
                    .resps
                    .values()
                    .flat_map(|response| &response.create_mview_progress);
                let snapshot_finished = snapshot.apply_progress(progress);
                // B1 may contain tail progress produced before the normal-input actors stop. No
                // backfill actor runs after B1, so a compacting job records that progress but
                // defers the Snapshot -> LogStore transition until normal execution resumes.
                if can_finish_snapshot && snapshot_finished {
                    let IcebergV3InputPhase::Snapshot(mut snapshot) = replace(
                        &mut input.phase,
                        IcebergV3InputPhase::LogStore { tracking_job: None },
                    ) else {
                        unreachable!("snapshot finished outside the snapshot phase")
                    };
                    input
                        .pending_upstream_barriers
                        .push_front(snapshot.finish_snapshot_barrier());
                    input.phase = IcebergV3InputPhase::LogStore {
                        tracking_job: Some(snapshot.create_mview_tracker.into_tracking_job()),
                    };
                }
            }
            IcebergV3InputPhase::LogStore { .. } => {}
        }
        // Ordinary snapshot jobs force a checkpoint to merge into the database graph. Iceberg V3
        // remains independent after catch-up, so its normal checkpoint cadence is sufficient.
        false
    }

    pub(crate) fn can_apply_compaction(&self, schema_id: i32) -> bool {
        self.schema_change.is_none()
            && matches!(self.status, IcebergV3JobStatus::Running(_))
            && self
                .schema_id_after_change
                .is_none_or(|current| current == schema_id)
    }

    pub(crate) fn schema_change_epoch(&self) -> Option<u64> {
        self.schema_change.as_ref().map(|(epoch, _)| *epoch)
    }

    pub(crate) fn can_replace_schema(&self) -> bool {
        self.schema_change_blocker().is_none()
    }

    /// Explains why the schema cannot be replaced now, or `None` if it can.
    pub(crate) fn schema_change_blocker(&self) -> Option<&'static str> {
        if self.schema_change.is_some() {
            return Some("a previous schema change is still being applied");
        }
        let input = match &self.status {
            IcebergV3JobStatus::Running(input) => input,
            IcebergV3JobStatus::Compacting { .. } => {
                return Some("a compaction is being applied to the table");
            }
        };
        if !matches!(
            input.phase,
            IcebergV3InputPhase::LogStore { tracking_job: None }
        ) || self.control.max_committed_epoch < Some(self.control.info.snapshot_epoch)
        {
            return Some("the table has not finished its initial commit to Iceberg");
        }
        None
    }

    pub(crate) fn replace_schema(
        &mut self,
        partial_graph_manager: &mut PartialGraphManager,
        barrier: &BarrierInfo,
        finish: Arc<FinishReplaceWithIcebergSchemaChange>,
        notifier: &mut NotifierStarter,
    ) -> MetaResult<()> {
        assert!(self.can_replace_schema());
        let IcebergV3JobStatus::Running(input) = &mut self.status else {
            unreachable!()
        };
        let partial_graph_id = self.control.info.partial_graph_id;
        // The independent graph can lag. Deliver every older epoch to the old actors,
        // then swap all active actors at the table's exact replacement boundary.
        for older in input.pending_upstream_barriers.drain(..) {
            let older = self.commit_checkpoint_interval.transform(older, false);
            partial_graph_manager.inject_barrier(
                partial_graph_id,
                None,
                &self.node_actors,
                self.control.info.state_table_ids.iter().copied(),
                self.node_actors.keys().copied(),
                None,
                PartialGraphBarrierInfo::new(
                    PostCollectCommand::barrier(),
                    older,
                    None,
                    self.control.info.state_table_ids.clone(),
                ),
            )?;
        }

        let change = &finish.change;
        let mut mutation = UpdateMutation {
            dropped_actors: self.node_actors.values().flatten().copied().collect(),
            sink_schema_change: [(change.sink_id, change.change.clone())].into(),
            ..Default::default()
        };
        let mut node_actors = self.node_actors.clone();
        let control_stream_manager = partial_graph_manager.control_stream_manager();
        let actor_count = self
            .active_stream_actors
            .values()
            .map(Vec::len)
            .sum::<usize>();
        let id_gen = GlobalActorIdGen::new(
            control_stream_manager.env.actor_id_generator(),
            actor_count as u64,
        );
        let mut next_id = 0;
        for (fragment_id, info) in &mut self.fragment_infos {
            info.nodes.clone_from(&change.fragments[fragment_id].nodes);
            let mut old_actors = std::mem::take(&mut info.actors);
            for actor in self.active_stream_actors.get_mut(fragment_id).unwrap() {
                let actor_info = old_actors
                    .remove(&actor.actor_id)
                    .expect("actor layout must exist");
                actor.actor_id = id_gen.to_global_id(next_id).as_global_id();
                next_id += 1;
                node_actors
                    .entry(actor_info.worker_id)
                    .or_default()
                    .insert(actor.actor_id);
                info.actors.insert(actor.actor_id, actor_info);
            }
            assert!(old_actors.is_empty());
        }
        self.resolver
            .fragment_info
            .nodes
            .clone_from(&change.fragments[&self.resolver.fragment_info.fragment_id].nodes);
        let relation = self
            .active_downstreams
            .get_mut(&change.scan_fragment_id)
            .and_then(|relations| {
                relations
                    .iter_mut()
                    .find(|r| r.downstream_fragment_id == change.writer_fragment_id)
            })
            .ok_or_else(|| anyhow::anyhow!("PK-index writer input relation not found"))?;
        relation.output_mapping = PbDispatchOutputMapping::identical(change.output_indices().len());
        if !relation.dist_key_indices.is_empty() {
            relation
                .dist_key_indices
                .clone_from(&change.sink_desc().distribution_key);
        }

        let (mut edges, _) = FragmentEdgeBuilder::new()
            .add_new_fragments(
                self.fragment_infos.values(),
                partial_graph_id,
                control_stream_manager,
            )
            .finish_fragments()
            .add_relations(&self.active_downstreams)?
            .build();
        let actors_to_create =
            edges.collect_actors_to_create(self.fragment_infos.values().map(|fragment| {
                (
                    fragment.fragment_id,
                    &fragment.nodes,
                    self.active_stream_actors[&fragment.fragment_id]
                        .iter()
                        .map(|actor| (actor, fragment.actors[&actor.actor_id].worker_id)),
                    [],
                )
            }));
        edges.apply_to_update_mutation(&mut mutation);

        let barrier = self
            .commit_checkpoint_interval
            .transform(barrier.clone(), true);
        self.schema_change = Some((barrier.prev_epoch(), finish.clone()));
        partial_graph_manager.inject_barrier(
            partial_graph_id,
            Some(Mutation::Update(mutation)),
            &node_actors,
            self.control.info.state_table_ids.iter().copied(),
            self.node_actors.keys().copied(),
            Some(actors_to_create),
            PartialGraphBarrierInfo::new(
                PostCollectCommand::FinishReplaceWithIcebergSchemaChange(finish),
                barrier,
                Some(notifier),
                self.control.info.state_table_ids.clone(),
            ),
        )?;
        self.node_actors = InflightFragmentInfo::actor_ids_to_collect(self.fragment_infos.values());
        Ok(())
    }

    pub(crate) fn start_apply_compaction(
        &mut self,
        partial_graph_manager: &mut PartialGraphManager,
        upstream_barrier: &BarrierInfo,
        task_id: IcebergCompactionTaskId,
        overwrite: IcebergPkIndexCompactionOverwrite,
        notifier: &mut NotifierStarter,
    ) -> MetaResult<()> {
        let output_data_file_paths = output_file_paths(&overwrite.output_result.data_files)?;
        let transitions = build_compaction_transitions(
            &self.fragment_infos,
            &self.active_stream_actors,
            &self.active_downstreams,
            &self.resolver,
            &self.partition,
            self.control.info.partial_graph_id,
            partial_graph_manager.control_stream_manager(),
        )?;
        let (barriers_before_compaction, begin_barrier, end_barrier) =
            self.next_compaction_barriers(upstream_barrier)?;
        for barrier in barriers_before_compaction {
            partial_graph_manager.inject_barrier(
                self.control.info.partial_graph_id,
                None, // no mutation
                &self.node_actors,
                self.control.info.state_table_ids.iter().copied(),
                self.node_actors.keys().copied(),
                None, // no actors to create
                PartialGraphBarrierInfo::new(
                    PostCollectCommand::barrier(),
                    barrier,
                    None, // no command notifier
                    self.control.info.state_table_ids.clone(),
                ),
            )?;
        }
        let sink_id = SinkId::new(self.control.info.job_id.as_raw_id());
        let resolver_task_input = ResolverTaskInput {
            output_data_file_paths,
            input_data_file_paths: overwrite.input_file_paths.clone(),
            read_snapshot_id: overwrite.read_snapshot_id,
        };
        let compaction_overwrite = CompactionOverwrite {
            sink_id,
            epoch: end_barrier.prev_epoch(),
            schema_id: overwrite.output_result.schema_id,
            partition_spec_id: overwrite.output_result.partition_spec_id,
            output_files: overwrite.output_result.data_files,
            input_file_paths: overwrite.input_file_paths,
            read_snapshot_id: overwrite.read_snapshot_id,
        };
        let mut mutation = transitions.begin_compaction.mutation;
        mutation.iceberg_pk_index_compaction = Some(IcebergPkIndexCompactionContext {
            sink_id,
            task_id,
            phase: Phase::Begin as i32,
            resolver_task_input: Some(resolver_task_input),
        });
        partial_graph_manager.inject_barrier(
            self.control.info.partial_graph_id,
            Some(Mutation::Update(mutation)),
            &transitions.node_actors,
            self.control.info.state_table_ids.iter().copied(),
            transitions.node_actors.keys().copied(),
            Some(transitions.begin_compaction.actors_to_create),
            PartialGraphBarrierInfo::new(
                PostCollectCommand::barrier(),
                begin_barrier.clone(),
                None,
                self.control.info.state_table_ids.clone(),
            ),
        )?;

        // This empty Running value is only an ownership placeholder while moving `input`
        // into Compacting. It is replaced before the method returns and is never observed.
        let input = match std::mem::replace(
            &mut self.status,
            IcebergV3JobStatus::Running(IcebergV3Input {
                phase: IcebergV3InputPhase::LogStore { tracking_job: None },
                pending_upstream_barriers: VecDeque::new(),
            }),
        ) {
            IcebergV3JobStatus::Running(input) => input,
            IcebergV3JobStatus::Compacting { .. } => {
                unreachable!("compacting status was rejected before barrier injection")
            }
        };
        self.status = IcebergV3JobStatus::Compacting {
            input,
            apply: CompactionApply {
                notifier: notifier.add_notify(),
                phase: CompactionApplyPhase::BeginAck {
                    task_id,
                    begin_epoch: begin_barrier.prev_epoch(),
                    end_barrier,
                    node_actors: transitions.node_actors,
                    end_transition: transitions.end_compaction,
                    overwrite: compaction_overwrite,
                },
            },
        };
        Ok(())
    }

    fn next_compaction_barriers(
        &mut self,
        upstream_barrier: &BarrierInfo,
    ) -> MetaResult<(Vec<BarrierInfo>, BarrierInfo, BarrierInfo)> {
        let (before, begin, end) = self
            .status
            .next_compaction_barriers(self.control.info.job_id, upstream_barrier)?;
        let before = before
            .into_iter()
            .map(|barrier| self.commit_checkpoint_interval.transform(barrier, false))
            .collect();
        // Begin flushes foreground writes and End durably applies the overwrite, regardless of
        // the normal commit interval.
        let begin = self.commit_checkpoint_interval.transform(begin, true);
        let end = self.commit_checkpoint_interval.transform(end, true);
        Ok((before, begin, end))
    }

    #[expect(clippy::type_complexity)]
    pub(crate) fn start_completing(
        &mut self,
        partial_graph_manager: &mut PartialGraphManager,
        min_upstream_inflight_barrier: Option<u64>,
    ) -> Option<(
        u64,
        HashMap<WorkerId, BarrierCompleteResponse>,
        PartialGraphBarrierInfo,
        Option<TrackingJob>,
        Option<CompactionOverwrite>,
    )> {
        let epoch_end_bound = min_upstream_inflight_barrier
            .map(Excluded)
            .unwrap_or(Unbounded);
        let (epoch, responses, info) = partial_graph_manager.start_completing(
            self.control.info.partial_graph_id,
            epoch_end_bound,
            |_non_checkpoint_epoch, _, _| {},
        )?;

        let tracking_job = match &mut self.status {
            IcebergV3JobStatus::Running(IcebergV3Input {
                phase: IcebergV3InputPhase::LogStore { tracking_job },
                ..
            })
            | IcebergV3JobStatus::Compacting {
                input:
                    IcebergV3Input {
                        phase: IcebergV3InputPhase::LogStore { tracking_job },
                        ..
                    },
                ..
            } if epoch == self.control.info.snapshot_epoch => tracking_job.take(),
            _ => None,
        };

        let overwrite = match &mut self.status {
            IcebergV3JobStatus::Running(_) => None,
            IcebergV3JobStatus::Compacting {
                apply: CompactionApply { phase, .. },
                ..
            } => match phase {
                CompactionApplyPhase::BeginAck { begin_epoch, .. } => {
                    if epoch <= *begin_epoch {
                        None
                    } else {
                        unreachable!(
                            "collected epoch {epoch} passed unacknowledged compaction Begin epoch {begin_epoch}"
                        )
                    }
                }
                CompactionApplyPhase::EndCompletion { end_epoch, .. } => {
                    let end_epoch = *end_epoch;
                    match epoch.cmp(&end_epoch) {
                        std::cmp::Ordering::Less => None,
                        std::cmp::Ordering::Equal => {
                            let CompactionApplyPhase::EndCompletion { overwrite, .. } =
                                std::mem::replace(
                                    phase,
                                    CompactionApplyPhase::EndAck { end_epoch },
                                )
                            else {
                                unreachable!()
                            };
                            Some(overwrite)
                        }
                        std::cmp::Ordering::Greater => unreachable!(
                            "collected epoch {epoch} passed compaction End epoch {end_epoch}"
                        ),
                    }
                }
                CompactionApplyPhase::EndAck { end_epoch } => unreachable!(
                    "started another completion while compaction End epoch {end_epoch} is committing"
                ),
            },
        };
        Some((epoch, responses, info, tracking_job, overwrite))
    }

    pub(crate) fn ack_completed(
        &mut self,
        partial_graph_manager: &mut PartialGraphManager,
        completed_epoch: u64,
    ) -> MetaResult<()> {
        if self.schema_change_epoch() == Some(completed_epoch) {
            let (_, finish) = self.schema_change.take().unwrap();
            self.schema_id_after_change =
                Some(finish.outcome.get().expect("schema change committed").1);
        }
        match &mut self.status {
            IcebergV3JobStatus::Running(input) => {
                partial_graph_manager
                    .ack_completed(self.control.info.partial_graph_id, completed_epoch);
                self.control.ack_completed(completed_epoch);
                if completed_epoch == self.control.info.snapshot_epoch {
                    let IcebergV3InputPhase::LogStore { tracking_job } = &input.phase else {
                        unreachable!("snapshot epoch completed outside the log-store phase")
                    };
                    assert!(
                        tracking_job.is_none(),
                        "tracking job should have been taken at start_completing"
                    );
                }
            }
            IcebergV3JobStatus::Compacting {
                apply:
                    CompactionApply {
                        phase: CompactionApplyPhase::BeginAck { begin_epoch, .. },
                        ..
                    },
                ..
            } if completed_epoch < *begin_epoch => {
                partial_graph_manager
                    .ack_completed(self.control.info.partial_graph_id, completed_epoch);
                self.control.ack_completed(completed_epoch);
            }
            IcebergV3JobStatus::Compacting {
                apply:
                    CompactionApply {
                        phase:
                            CompactionApplyPhase::BeginAck {
                                task_id,
                                begin_epoch,
                                end_barrier,
                                node_actors,
                                end_transition,
                                ..
                            },
                        ..
                    },
                ..
            } if completed_epoch == *begin_epoch => {
                partial_graph_manager
                    .ack_completed(self.control.info.partial_graph_id, completed_epoch);
                self.control.ack_completed(completed_epoch);

                fail::fail_point!("iceberg_pk_index_compaction_before_end_reached");
                fail::fail_point!("iceberg_pk_index_compaction_before_end", |_| Err(
                    anyhow::anyhow!("injected failure before compaction End barrier").into()
                ));

                let end_epoch = end_barrier.prev_epoch();
                let sink_id = SinkId::new(self.control.info.job_id.as_raw_id());
                let mut mutation = end_transition.mutation.clone();
                mutation.iceberg_pk_index_compaction = Some(IcebergPkIndexCompactionContext {
                    sink_id,
                    task_id: *task_id,
                    phase: Phase::End as i32,
                    resolver_task_input: None,
                });
                partial_graph_manager.inject_barrier(
                    self.control.info.partial_graph_id,
                    Some(Mutation::Update(mutation)),
                    node_actors,
                    self.control.info.state_table_ids.iter().copied(),
                    node_actors.keys().copied(),
                    Some(end_transition.actors_to_create.clone()),
                    PartialGraphBarrierInfo::new(
                        PostCollectCommand::barrier(),
                        end_barrier.clone(),
                        None,
                        self.control.info.state_table_ids.clone(),
                    ),
                )?;

                // B2 injection succeeded. Temporarily install an empty Running state to move the
                // overwrite into the next explicit compaction phase.
                let IcebergV3JobStatus::Compacting { input, apply } = std::mem::replace(
                    &mut self.status,
                    IcebergV3JobStatus::Running(IcebergV3Input {
                        phase: IcebergV3InputPhase::LogStore { tracking_job: None },
                        pending_upstream_barriers: VecDeque::new(),
                    }),
                ) else {
                    unreachable!()
                };
                let CompactionApplyPhase::BeginAck { overwrite, .. } = apply.phase else {
                    unreachable!()
                };
                self.status = IcebergV3JobStatus::Compacting {
                    input,
                    apply: CompactionApply {
                        notifier: apply.notifier,
                        phase: CompactionApplyPhase::EndCompletion {
                            end_epoch,
                            overwrite,
                        },
                    },
                };
            }
            IcebergV3JobStatus::Compacting {
                apply:
                    CompactionApply {
                        phase: CompactionApplyPhase::BeginAck { begin_epoch, .. },
                        ..
                    },
                ..
            } => unreachable!(
                "acknowledged epoch {completed_epoch} after compaction Begin epoch {begin_epoch}"
            ),
            IcebergV3JobStatus::Compacting {
                apply:
                    CompactionApply {
                        phase: CompactionApplyPhase::EndCompletion { end_epoch, .. },
                        ..
                    },
                ..
            } => unreachable!(
                "acknowledged epoch {completed_epoch} before compaction End epoch {end_epoch} entered the completion task"
            ),
            IcebergV3JobStatus::Compacting {
                apply:
                    CompactionApply {
                        phase: CompactionApplyPhase::EndAck { end_epoch },
                        ..
                    },
                ..
            } if completed_epoch < *end_epoch => {
                partial_graph_manager
                    .ack_completed(self.control.info.partial_graph_id, completed_epoch);
                self.control.ack_completed(completed_epoch);
            }
            IcebergV3JobStatus::Compacting {
                apply:
                    CompactionApply {
                        phase: CompactionApplyPhase::EndAck { end_epoch },
                        ..
                    },
                ..
            } if completed_epoch == *end_epoch => {
                partial_graph_manager
                    .ack_completed(self.control.info.partial_graph_id, completed_epoch);
                self.control.ack_completed(completed_epoch);
                let IcebergV3JobStatus::Compacting { input, apply } = std::mem::replace(
                    &mut self.status,
                    IcebergV3JobStatus::Running(IcebergV3Input {
                        phase: IcebergV3InputPhase::LogStore { tracking_job: None },
                        pending_upstream_barriers: VecDeque::new(),
                    }),
                ) else {
                    unreachable!()
                };
                self.status = IcebergV3JobStatus::Running(input);
                apply.notifier.notify_collected();
            }
            IcebergV3JobStatus::Compacting {
                apply:
                    CompactionApply {
                        phase: CompactionApplyPhase::EndAck { end_epoch },
                        ..
                    },
                ..
            } => unreachable!(
                "acknowledged epoch {completed_epoch} after compaction End epoch {end_epoch}"
            ),
        }
        Ok(())
    }
}

fn output_file_paths(files: &[iceberg::spec::SerializedDataFile]) -> MetaResult<Vec<String>> {
    files
        .iter()
        .map(|file| {
            let value = serde_json::to_value(file).map_err(anyhow::Error::from)?;
            value
                .get("file_path")
                .and_then(|path| path.as_str())
                .map(str::to_owned)
                .ok_or_else(|| {
                    anyhow::anyhow!("compaction output file is missing file_path").into()
                })
        })
        .collect()
}

pub(crate) fn is_iceberg_v3_fragment_nodes<'a>(
    nodes: impl IntoIterator<Item = &'a risingwave_pb::stream_plan::PbStreamNode>,
) -> bool {
    nodes.into_iter().any(|root| {
        let mut found = false;
        visit_stream_node_cont(root, |node| {
            if matches!(
                node.node_body,
                Some(
                    risingwave_pb::stream_plan::stream_node::NodeBody::IcebergWithPkIndexWriter(_)
                )
            ) {
                found = true;
            }
            !found
        });
        found
    })
}

#[cfg(test)]
mod tests {
    use risingwave_common::util::epoch::EPOCH_SPILL_TIME_MASK;

    use super::*;

    fn barrier_info(prev_physical: u64, curr_physical: u64, kind: BarrierKind) -> BarrierInfo {
        BarrierInfo {
            prev_epoch: TracedEpoch::new(Epoch::from_physical_time(prev_physical)),
            curr_epoch: TracedEpoch::new(Epoch::from_physical_time(curr_physical)),
            kind,
        }
    }

    fn assert_epoch(barrier: &BarrierInfo, prev_physical: u64, curr_physical: u64) {
        assert_eq!(
            barrier.epoch(),
            EpochPair::new(
                Epoch::from_physical_time(curr_physical).0,
                Epoch::from_physical_time(prev_physical).0,
            )
        );
    }

    #[test]
    fn test_synthetic_compaction_epoch() {
        let prev_epoch = Epoch::from_physical_time(10);
        let curr_epoch = Epoch::from_physical_time(12);

        let synthetic = synthetic_compaction_epoch(prev_epoch, curr_epoch);

        assert_eq!(synthetic, Epoch::from_physical_time(11));
        assert_eq!(synthetic.0 & EPOCH_SPILL_TIME_MASK, 0);
        assert!(prev_epoch < synthetic);
        assert!(synthetic < curr_epoch);
    }

    #[test]
    #[should_panic(expected = "synthetic compaction epoch must be between")]
    fn test_synthetic_compaction_epoch_rejects_tight_gap() {
        let prev_epoch = Epoch::from_physical_time(10);
        let curr_epoch = Epoch::from_physical_time(11);

        synthetic_compaction_epoch(prev_epoch, curr_epoch);
    }

    #[test]
    fn test_recover_log_store_phase_from_synthetic_epoch() {
        let table_id = TableId::new(1);
        let upstream_tables = HashSet::from([table_id]);
        let upstream_log_epochs = HashMap::from([(
            table_id,
            vec![
                (vec![], Epoch::from_physical_time(10).0),
                (vec![], Epoch::from_physical_time(12).0),
            ],
        )]);
        let upstream_barrier = barrier_info(12, 14, BarrierKind::Checkpoint(vec![]));

        let (input, initial_barrier) = IcebergV3JobCheckpointControl::recover_log_store_phase(
            JobId::new(1),
            &upstream_tables,
            &upstream_log_epochs,
            Epoch::from_physical_time(11).0,
            &upstream_barrier,
        )
        .unwrap();

        assert_epoch(&initial_barrier, 11, 12);
        assert_eq!(initial_barrier.kind, BarrierKind::Initial);
        let IcebergV3Input {
            phase: IcebergV3InputPhase::LogStore { tracking_job },
            pending_upstream_barriers,
        } = input
        else {
            unreachable!()
        };
        assert!(tracking_job.is_none());
        assert_eq!(pending_upstream_barriers.len(), 1);
        assert_epoch(&pending_upstream_barriers[0], 12, 14);
    }

    #[test]
    fn test_log_store_compaction_uses_first_pending_checkpoint() {
        let mut status = IcebergV3JobStatus::Running(IcebergV3Input {
            phase: IcebergV3InputPhase::LogStore { tracking_job: None },
            pending_upstream_barriers: VecDeque::from([
                barrier_info(10, 12, BarrierKind::Barrier),
                barrier_info(12, 14, BarrierKind::Checkpoint(vec![10])),
                barrier_info(14, 16, BarrierKind::Barrier),
            ]),
        });
        let upstream = barrier_info(16, 18, BarrierKind::Checkpoint(vec![14]));

        let (before, begin, end) = status
            .next_compaction_barriers(JobId::new(1), &upstream)
            .unwrap();

        assert_eq!(before.len(), 1);
        assert_epoch(&before[0], 10, 12);
        assert_epoch(&begin, 12, 13);
        assert_eq!(begin.kind, BarrierKind::Checkpoint(vec![10]));
        assert_epoch(&end, 13, 14);
        assert_eq!(
            end.kind,
            BarrierKind::Checkpoint(vec![Epoch::from_physical_time(13).0])
        );
        let IcebergV3JobStatus::Running(IcebergV3Input {
            pending_upstream_barriers: pending,
            ..
        }) = status
        else {
            unreachable!()
        };
        assert_eq!(pending.len(), 2);
        assert_epoch(&pending[0], 14, 16);
        assert_epoch(&pending[1], 16, 18);
    }
}
