// Copyright 2025 RisingWave Labs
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
use std::future::pending;
use std::sync::Arc;

use anyhow::anyhow;
use futures::StreamExt;
use risingwave_common::catalog::{DatabaseId, TableId};
use risingwave_common::hash::VirtualNode;
use risingwave_common::id::{JobId, PartialGraphId, SinkId};
use risingwave_common::util::epoch::{EpochPair, test_epoch};
use risingwave_meta_model::fragment::DistributionType;
use risingwave_meta_model::{
    CreateType, I32Array, JobStatus, StreamNode, StreamingParallelism, TableIdArray, database,
    fragment, streaming_job,
};
use risingwave_pb::catalog::Database;
use risingwave_pb::common::{HostAddress, PbWorkerType, WorkerNode, worker_node};
use risingwave_pb::hummock::HummockVersionStats;
use risingwave_pb::stream_plan::PbStreamNode;
use risingwave_pb::stream_service::barrier_complete_response::IcebergPkIndexSinkMetadata;
use risingwave_pb::stream_service::streaming_control_stream_request::Request;
use risingwave_pb::stream_service::streaming_control_stream_response::Response;
use risingwave_pb::stream_service::{
    BarrierCompleteResponse, StreamingControlStreamRequest, StreamingControlStreamResponse,
};
use risingwave_rpc_client::error::Result as RpcResult;
use risingwave_rpc_client::{StreamingControlHandle, UnboundedBidiStreamHandle};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::sync::{mpsc, oneshot};
use tokio::task::yield_now;
use tokio_stream::wrappers::UnboundedReceiverStream;

use crate::MetaResult;
use crate::barrier::command::PostCollectCommand;
use crate::barrier::context::GlobalBarrierWorkerContext;
use crate::barrier::context::recovery::LoadedRecoveryContext;
use crate::barrier::progress::TrackingJob;
use crate::barrier::rpc::from_partial_graph_id;
use crate::barrier::schedule::MarkReadyOptions;
use crate::barrier::worker::GlobalBarrierWorker;
use crate::barrier::{
    BarrierManagerRequest, BarrierWorkerRuntimeInfoSnapshot, DatabaseRuntimeInfoSnapshot,
    RecoveryReason, RecoveryStatus, Scheduled,
};
use crate::controller::scale::{LoadedFragment, LoadedFragmentContext, NoShuffleEnsemble};
use crate::controller::utils::StreamingJobExtraInfo;
use crate::hummock::CommitEpochInfo;
use crate::manager::sink_coordination::RecoveryStart;
use crate::manager::{ActiveStreamingWorkerNodes, MetaOpts, MetaSrvEnv};
use crate::model::{FragmentDownstreamRelation, FragmentId};

enum ContextRequest {
    AbortAndMarkBlocked(RecoveryStatus),
    CommitEpoch(oneshot::Sender<()>),
    CommitIceberg(Vec<SinkId>),
    StartSinkRecovery(DatabaseId),
    MarkReady(HashMap<DatabaseId, HashSet<JobId>>),
    ActiveStreamingNodes(oneshot::Sender<ActiveStreamingWorkerNodes>),
    ReloadRuntimeInfo(oneshot::Sender<BarrierWorkerRuntimeInfoSnapshot>),
    NewControlStream(WorkerNode, oneshot::Sender<StreamingControlHandle>),
}

struct MockBarrierWorkerContext(UnboundedSender<ContextRequest>);
impl GlobalBarrierWorkerContext for MockBarrierWorkerContext {
    async fn commit_epoch(&self, _commit_info: CommitEpochInfo) -> MetaResult<HummockVersionStats> {
        let (tx, rx) = oneshot::channel();
        self.0.send(ContextRequest::CommitEpoch(tx)).unwrap();
        rx.await.unwrap();
        Ok(HummockVersionStats::default())
    }

    async fn next_scheduled(&self) -> Scheduled {
        pending().await
    }

    async fn next_buffered_drop(&self, _databases: &[DatabaseId]) -> DatabaseId {
        std::future::pending().await
    }

    async fn apply_buffered_drops(&self, _database_id: DatabaseId) -> MetaResult<()> {
        unreachable!()
    }

    fn abort_and_mark_blocked(
        &self,
        _database_id: Option<DatabaseId>,
        recovery_reason: &RecoveryReason,
    ) {
        self.0
            .send(ContextRequest::AbortAndMarkBlocked(recovery_reason.into()))
            .unwrap();
    }

    async fn start_sink_recovery(&self, recovery: RecoveryStart) -> MetaResult<()> {
        if let RecoveryStart::Database { database_id, .. } = recovery {
            self.0
                .send(ContextRequest::StartSinkRecovery(database_id))
                .unwrap();
        }
        Ok(())
    }

    async fn mark_ready(
        &self,
        options: MarkReadyOptions,
        running_job_ids: HashSet<JobId>,
    ) -> MetaResult<()> {
        let MarkReadyOptions::Global { failed_databases } = options else {
            unreachable!()
        };
        assert!(running_job_ids.is_empty()); // Test jobs belong to the main graph.
        self.0
            .send(ContextRequest::MarkReady(failed_databases))
            .unwrap();
        Ok(())
    }

    async fn resolve_log_store_epoch<'a>(
        &'a self,
        _upstream_table_ids: impl Iterator<Item = risingwave_common::catalog::TableId> + Send + 'a,
        _since_epoch: u64,
    ) -> MetaResult<crate::barrier::command::SinceTimestampResolvedEpoch> {
        Ok(Default::default())
    }

    async fn post_collect_command(
        &self,
        _command: PostCollectCommand,
        _epoch: EpochPair,
    ) -> MetaResult<()> {
        Ok(())
    }

    async fn notify_creating_job_failed(&self, _database_id: Option<DatabaseId>, _err: String) {}

    async fn finish_creating_job(&self, _job: TrackingJob) -> MetaResult<()> {
        unreachable!()
    }

    async fn new_control_stream(&self, node: &WorkerNode) -> MetaResult<StreamingControlHandle> {
        let (tx, rx) = oneshot::channel();
        self.0
            .send(ContextRequest::NewControlStream(node.clone(), tx))
            .unwrap();
        Ok(rx.await.unwrap())
    }

    async fn active_streaming_nodes(&self) -> MetaResult<ActiveStreamingWorkerNodes> {
        let (tx, rx) = oneshot::channel();
        self.0
            .send(ContextRequest::ActiveStreamingNodes(tx))
            .unwrap();
        Ok(rx.await.map_err(|_| anyhow!("finish"))?)
    }

    async fn reload_runtime_info(
        &self,
        _unfenced_databases: HashSet<DatabaseId>,
    ) -> MetaResult<BarrierWorkerRuntimeInfoSnapshot> {
        let (tx, rx) = oneshot::channel();
        self.0.send(ContextRequest::ReloadRuntimeInfo(tx)).unwrap();
        Ok(rx.await.map_err(|_| anyhow!("finish"))?)
    }

    async fn reload_database_runtime_info(
        &self,
        _database_id: DatabaseId,
    ) -> MetaResult<DatabaseRuntimeInfoSnapshot> {
        unreachable!()
    }

    async fn handle_refresh_load_progress(
        &self,
        _refresh_load_progress: Vec<crate::barrier::load_progress::LoadReport>,
    ) -> MetaResult<()> {
        unimplemented!()
    }

    async fn finish_cdc_table_backfill(&self, _job_id: JobId) -> MetaResult<()> {
        unimplemented!()
    }

    async fn handle_refresh_finished_actors(
        &self,
        _refresh_finished_actors: Vec<
            risingwave_pb::stream_service::barrier_complete_response::PbRefreshFinishedActor,
        >,
    ) -> MetaResult<()> {
        unimplemented!()
    }

    async fn load_batch_refresh_trigger_context(
        &self,
        _job_id: JobId,
        _database_id: DatabaseId,
        _last_committed_epoch: u64,
    ) -> MetaResult<crate::barrier::checkpoint::independent_job::BatchRefreshJobTriggerContext>
    {
        unimplemented!()
    }

    async fn pre_commit_iceberg_pk_index_sink_metadata(
        &self,
        metadata: Vec<crate::manager::iceberg_pk_index_sink::IcebergPkIndexPreCommitMetadata>,
    ) -> MetaResult<Vec<SinkId>> {
        Ok(metadata.into_iter().map(|report| report.sink_id).collect())
    }

    async fn commit_iceberg_pk_index_sink_metadata(&self, sink_ids: Vec<SinkId>) -> MetaResult<()> {
        self.0
            .send(ContextRequest::CommitIceberg(sink_ids))
            .unwrap();
        Ok(())
    }

    fn advance_iceberg_pk_index_sink_committed_epochs(
        &self,
        _epochs: impl IntoIterator<Item = (PartialGraphId, u64)>,
    ) {
    }
}

async fn setup_workers(
    rx: &mut UnboundedReceiver<ContextRequest>,
    tx: oneshot::Sender<ActiveStreamingWorkerNodes>,
    [database_id, second_database_id]: [DatabaseId; 2],
) -> [MockWorker; 2] {
    let job_id1 = JobId::new(234);
    let job_id2 = JobId::new(235);
    let worker_node = |id: u32, resource_group: &str| WorkerNode {
        id: id.into(),
        r#type: PbWorkerType::ComputeNode as i32,
        host: Some(HostAddress {
            host: format!("host{}", id),
            port: 0,
        }),
        state: worker_node::State::Running as i32,
        property: Some(worker_node::Property {
            is_streaming: true,
            is_serving: true,
            internal_rpc_host_addr: "".to_owned(),
            parallelism: 1,
            resource_group: Some(resource_group.to_owned()),
            is_iceberg_compactor: false,
        }),
        transactional_id: None,
        resource: None,
        started_at: None,
    };
    let worker1_group = "rg-a";
    let worker2_group = "rg-b";
    let worker1 = worker_node(1, worker1_group);
    let worker2 = worker_node(2, worker2_group);
    let table1 = TableId::new(1);
    let table2 = TableId::new(2);
    let fragment1 = FragmentId::new(101);
    let fragment2 = FragmentId::new(102);
    let initial_epoch = test_epoch(100);

    let fragment_model = |fragment_id: FragmentId, job_id: JobId, table_id: TableId| {
        #[expect(deprecated)]
        LoadedFragment::from(fragment::Model {
            fragment_id,
            job_id,
            fragment_type_mask: 0,
            distribution_type: DistributionType::Single,
            stream_node: StreamNode::from(&PbStreamNode::default()),
            state_table_ids: TableIdArray(vec![table_id]),
            upstream_fragment_id: I32Array::default(),
            vnode_count: VirtualNode::COUNT_FOR_TEST as i32,
            parallelism: Some(StreamingParallelism::Fixed(1)),
        })
    };

    let fragment_map_job1 =
        HashMap::from([(fragment1, fragment_model(fragment1, job_id1, table1))]);
    let fragment_map_job2 =
        HashMap::from([(fragment2, fragment_model(fragment2, job_id2, table2))]);

    let build_job_model = |job_id: JobId, resource_group: &str| streaming_job::Model {
        job_id,
        job_status: JobStatus::Creating,
        create_type: CreateType::Foreground,
        timezone: None,
        config_override: None,
        adaptive_parallelism_strategy: None,
        parallelism: StreamingParallelism::Fixed(1),
        backfill_parallelism: None,
        backfill_adaptive_parallelism_strategy: None,
        backfill_orders: None,
        max_parallelism: 1,
        specific_resource_group: Some(resource_group.to_owned()),
        is_serverless_backfill: false,
        refresh_interval_sec: None,
    };
    let job_model1 = build_job_model(job_id1, worker1_group);
    let job_model2 = build_job_model(job_id2, worker2_group);

    let database_model = |database_id| database::Model {
        database_id,
        name: format!("db{database_id}"),
        resource_group: "test".to_owned(),
        barrier_interval_ms: None,
        checkpoint_frequency: None,
    };

    let fragment_context = LoadedFragmentContext {
        ensembles: vec![
            NoShuffleEnsemble::for_test([fragment1], [fragment1]),
            NoShuffleEnsemble::for_test([fragment2], [fragment2]),
        ],
        job_fragments: HashMap::from([(job_id1, fragment_map_job1), (job_id2, fragment_map_job2)]),
        job_map: HashMap::from([(job_id1, job_model1), (job_id2, job_model2)]),
        streaming_job_databases: HashMap::from([
            (job_id1, database_id),
            (job_id2, second_database_id),
        ]),
        database_map: HashMap::from([
            (database_id, database_model(database_id)),
            (second_database_id, database_model(second_database_id)),
        ]),
        fragment_source_ids: HashMap::new(),
        fragment_splits: HashMap::new(),
    };

    let database_infos = fragment_context
        .database_map
        .values()
        .map(|db| Database {
            id: db.database_id,
            name: db.name.clone(),
            resource_group: db.resource_group.clone(),
            ..Default::default()
        })
        .collect();
    let recovery_context = LoadedRecoveryContext {
        fragment_context,
        job_extra_info: HashMap::from([
            (
                job_id1,
                StreamingJobExtraInfo {
                    timezone: None,
                    config_override: Arc::<str>::from(""),
                    job_definition: "".to_owned(),
                    backfill_orders: None,
                    refresh_interval_sec: None,
                },
            ),
            (
                job_id2,
                StreamingJobExtraInfo {
                    timezone: None,
                    config_override: Arc::<str>::from(""),
                    job_definition: "".to_owned(),
                    backfill_orders: None,
                    refresh_interval_sec: None,
                },
            ),
        ]),
        upstream_sink_recovery: HashMap::new(),
        fragment_relations: FragmentDownstreamRelation::default(),
    };

    tx.send(ActiveStreamingWorkerNodes::for_test(HashMap::from_iter([
        (worker1.id, worker1.clone()),
        (worker2.id, worker2.clone()),
    ])))
    .unwrap();
    let make_control_stream_handle = || {
        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (response_tx, response_rx) = mpsc::unbounded_channel();
        let handle = UnboundedBidiStreamHandle {
            request_sender: request_tx,
            response_stream: UnboundedReceiverStream::new(response_rx).boxed(),
        };
        (request_rx, response_tx, Some(handle))
    };
    let (request_rx1, response_tx1, mut handle1) = make_control_stream_handle();
    let (request_rx2, response_tx2, mut handle2) = make_control_stream_handle();

    for _ in 0..2 {
        let ContextRequest::NewControlStream(worker, tx) = rx.recv().await.unwrap() else {
            unreachable!()
        };
        if worker == worker1 {
            tx.send(handle1.take().unwrap()).unwrap()
        } else if worker == worker2 {
            tx.send(handle2.take().unwrap()).unwrap()
        } else {
            unreachable!()
        }
    }

    let ContextRequest::ReloadRuntimeInfo(tx) = rx.recv().await.unwrap() else {
        unreachable!()
    };
    tx.send(BarrierWorkerRuntimeInfoSnapshot {
        recovery_context,
        state_table_committed_epochs: HashMap::from([
            (table1, initial_epoch),
            (table2, initial_epoch),
        ]),
        state_table_log_epochs: HashMap::new(),
        mv_depended_subscriptions: HashMap::new(),
        creating_jobs: HashSet::new(),
        hummock_version_stats: HummockVersionStats::default(),
        database_infos,
        cdc_table_snapshot_splits: HashMap::new(),
    })
    .unwrap();
    [
        MockWorker {
            node: worker1,
            requests: request_rx1,
            responses: response_tx1,
        },
        MockWorker {
            node: worker2,
            requests: request_rx2,
            responses: response_tx2,
        },
    ]
}

struct MockWorker {
    node: WorkerNode,
    requests: UnboundedReceiver<StreamingControlStreamRequest>,
    responses: UnboundedSender<RpcResult<StreamingControlStreamResponse>>,
}

impl MockWorker {
    async fn complete_initial_barrier(
        &mut self,
        database_id: DatabaseId,
    ) -> (PartialGraphId, risingwave_pb::data::Epoch) {
        // Graph creation is broadcast to all workers, injection only to actor hosts.
        let mut created = HashSet::new();
        let request = loop {
            match self.requests.recv().await.unwrap().request.unwrap() {
                Request::CreatePartialGraph(req) => {
                    created.insert(req.partial_graph_id);
                }
                Request::InjectBarrier(req) => break req,
                other => panic!("unexpected request: {other:?}"),
            }
        };
        let partial_graph_id = request.partial_graph_id;
        assert!(created.contains(&partial_graph_id));
        assert_eq!(from_partial_graph_id(partial_graph_id), (database_id, None));
        let epoch = request.barrier.unwrap().epoch.unwrap();
        assert_eq!(epoch.prev, test_epoch(100));
        self.responses
            .send(Ok(StreamingControlStreamResponse {
                response: Some(Response::CompleteBarrier(BarrierCompleteResponse {
                    worker_id: self.node.id,
                    partial_graph_id,
                    epoch: epoch.prev,
                    ..Default::default()
                })),
            }))
            .unwrap();
        (partial_graph_id, epoch)
    }
}

#[tokio::test]
async fn test_barrier_manager_worker_crash_no_early_commit() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let context = Arc::new(MockBarrierWorkerContext(tx));
    let env = MetaSrvEnv::for_test_opts(MetaOpts::test(true), |param| {
        param.per_database_isolation = Some(false);
    })
    .await;
    let (_request_tx, request_rx) = mpsc::unbounded_channel();
    let mut worker = GlobalBarrierWorker::new_inner(env, request_rx, context).await;
    let (_shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let (initial_workers_tx, mut initial_workers_rx) = oneshot::channel();

    let _join_handle = tokio::spawn(async move {
        worker
            .recovery(false, RecoveryReason::Bootstrap(initial_workers_tx))
            .await;
        Box::pin(worker.run_inner(shutdown_rx)).await
    });

    // bootstrap recovery
    let ContextRequest::AbortAndMarkBlocked(RecoveryStatus::Bootstrap) = rx.recv().await.unwrap()
    else {
        unreachable!()
    };
    let ContextRequest::ActiveStreamingNodes(tx) = rx.recv().await.unwrap() else {
        unreachable!()
    };
    // A failed bootstrap attempt must retain the completion sender for the successful retry.
    drop(tx);
    assert!(matches!(
        initial_workers_rx.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    let ContextRequest::ActiveStreamingNodes(tx) = rx.recv().await.unwrap() else {
        unreachable!()
    };
    let database_id = DatabaseId::new(233);
    let [mut worker1, mut worker2] = setup_workers(&mut rx, tx, [database_id; 2]).await;
    let (partial_graph_id, initial_epoch) = worker1.complete_initial_barrier(database_id).await;
    for _ in 0..10 {
        yield_now().await;
    }
    assert!(matches!(
        rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert!(matches!(
        initial_workers_rx.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert_eq!(
        worker2.complete_initial_barrier(database_id).await,
        (partial_graph_id, initial_epoch)
    );

    let ContextRequest::MarkReady(failed_databases) = rx.recv().await.unwrap() else {
        unreachable!()
    };
    assert!(failed_databases.is_empty());
    assert_eq!(
        initial_workers_rx.await.unwrap(),
        HashMap::from([
            (worker1.node.id, worker1.node.clone()),
            (worker2.node.id, worker2.node.clone())
        ])
    );

    // correctly collect from worker1
    let Request::InjectBarrier(init_inject_request) =
        worker1.requests.recv().await.unwrap().request.unwrap()
    else {
        unreachable!()
    };
    let epoch1 = init_inject_request.barrier.unwrap().epoch.unwrap();
    assert_eq!(epoch1.prev, initial_epoch.curr);
    assert_eq!(partial_graph_id, init_inject_request.partial_graph_id);
    let (initial_request_database_id, _) =
        from_partial_graph_id(init_inject_request.partial_graph_id);
    assert_eq!(initial_request_database_id, database_id);
    worker1
        .responses
        .send(Ok(StreamingControlStreamResponse {
            response: Some(Response::CompleteBarrier(BarrierCompleteResponse {
                worker_id: worker1.node.id,
                partial_graph_id,
                epoch: epoch1.prev,
                ..Default::default()
            })),
        }))
        .unwrap();

    // yield to ensure that the worker has processed the response
    for _ in 0..10 {
        yield_now().await;
    }

    // receive from worker2
    {
        let Request::InjectBarrier(init_inject_request) =
            worker2.requests.recv().await.unwrap().request.unwrap()
        else {
            unreachable!()
        };
        let (initial_request_database_id, _) =
            from_partial_graph_id(init_inject_request.partial_graph_id);
        let epoch = init_inject_request.barrier.unwrap().epoch.unwrap();
        assert_eq!(epoch.prev, initial_epoch.curr);
        assert_eq!(partial_graph_id, init_inject_request.partial_graph_id);
        assert_eq!(initial_request_database_id, database_id);
    }

    // worker2 crashes before sending the response
    drop(worker2.responses);

    // enter recovery
    let ContextRequest::AbortAndMarkBlocked(RecoveryStatus::Failover(_)) = rx.recv().await.unwrap()
    else {
        unreachable!()
    };
}

#[tokio::test]
async fn test_recovery_waiter_after_initialized_worker_crashes() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let env = MetaSrvEnv::for_test_opts(MetaOpts::test(true), |param| {
        param.per_database_isolation = Some(true);
    })
    .await;
    let (request_tx, request_rx) = mpsc::unbounded_channel();
    let mut worker =
        GlobalBarrierWorker::new_inner(env, request_rx, Arc::new(MockBarrierWorkerContext(tx)))
            .await;
    let db1 = DatabaseId::new(233);
    let db2 = DatabaseId::new(236);
    let [mut waiter1, mut waiter2] = [db1, db2].map(|database_id| {
        let (sender, receiver) = oneshot::channel();
        request_tx
            .send(BarrierManagerRequest::AdhocRecovery {
                database_id: Some(database_id),
                sender,
            })
            .unwrap();
        receiver
    });
    let recovery = tokio::spawn(async move {
        worker.recovery(false, RecoveryReason::Adhoc).await;
        worker
    });
    assert!(matches!(
        rx.recv().await,
        Some(ContextRequest::AbortAndMarkBlocked(RecoveryStatus::Adhoc))
    ));
    let ContextRequest::ActiveStreamingNodes(tx) = rx.recv().await.unwrap() else {
        unreachable!()
    };
    let [mut worker1, mut worker2] = setup_workers(&mut rx, tx, [db1, db2]).await;

    // The stream delivers the initial barrier response before EOF. Wait for meta to
    // observe the disconnect before letting the second database finish initialization.
    worker1.complete_initial_barrier(db1).await;
    drop(worker1.responses);
    while let Some(request) = worker1.requests.recv().await {
        assert!(matches!(
            request.request,
            Some(Request::CreatePartialGraph(_))
        ));
    }
    worker2.complete_initial_barrier(db2).await;

    // Keep checkpoint control alive so a pending waiter can be distinguished from a dropped one.
    let _worker = recovery.await.unwrap();
    assert_eq!(waiter2.try_recv(), Ok(()));
    assert_eq!(waiter1.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    let ContextRequest::MarkReady(failed_databases) = rx.recv().await.unwrap() else {
        unreachable!()
    };
    assert_eq!(
        failed_databases,
        HashMap::from([(db1, HashSet::from([JobId::new(234)]))])
    );
}

#[tokio::test]
async fn test_scoped_recovery_drains_iceberg_commit_before_sink_recovery() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let env = MetaSrvEnv::for_test_opts(MetaOpts::test(true), |param| {
        param.per_database_isolation = Some(true);
        param.checkpoint_frequency = Some(1);
    })
    .await;
    let (request_tx, request_rx) = mpsc::unbounded_channel();
    let mut worker =
        GlobalBarrierWorker::new_inner(env, request_rx, Arc::new(MockBarrierWorkerContext(tx)))
            .await;
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let handle = tokio::spawn(async move {
        worker.recovery(false, RecoveryReason::Adhoc).await;
        Box::pin(worker.run_inner(shutdown_rx)).await;
    });
    assert!(matches!(
        rx.recv().await,
        Some(ContextRequest::AbortAndMarkBlocked(_))
    ));
    let Some(ContextRequest::ActiveStreamingNodes(tx)) = rx.recv().await else {
        unreachable!()
    };
    let database_id = DatabaseId::new(233);
    let sink_id = SinkId::new(234);
    let mut workers = setup_workers(&mut rx, tx, [database_id; 2]).await;
    for worker in &mut workers {
        worker.complete_initial_barrier(database_id).await;
    }
    assert!(matches!(
        rx.recv().await,
        Some(ContextRequest::MarkReady(_))
    ));
    for (i, worker) in workers.iter_mut().enumerate() {
        let Request::InjectBarrier(req) = worker.requests.recv().await.unwrap().request.unwrap()
        else {
            unreachable!()
        };
        let epoch = req.barrier.unwrap().epoch.unwrap().prev;
        let mut resp = BarrierCompleteResponse {
            worker_id: worker.node.id,
            partial_graph_id: req.partial_graph_id,
            epoch,
            ..Default::default()
        };
        if i == 0 {
            resp.iceberg_pk_index_sink_metadata
                .push(IcebergPkIndexSinkMetadata {
                    sink_id,
                    prev_epoch: epoch,
                    ..Default::default()
                });
        }
        worker
            .responses
            .send(Ok(StreamingControlStreamResponse {
                response: Some(Response::CompleteBarrier(resp)),
            }))
            .unwrap();
    }

    // Hold the Hummock commit between the Iceberg pre-commit and commit.
    let Some(ContextRequest::CommitEpoch(resume_commit)) = rx.recv().await else {
        unreachable!()
    };
    let (sender, _waiter) = oneshot::channel();
    request_tx
        .send(BarrierManagerRequest::AdhocRecovery {
            database_id: Some(database_id),
            sender,
        })
        .unwrap();
    assert!(matches!(
        rx.recv().await,
        Some(ContextRequest::AbortAndMarkBlocked(RecoveryStatus::Adhoc))
    ));
    resume_commit.send(()).unwrap();
    assert!(
        matches!(rx.recv().await, Some(ContextRequest::CommitIceberg(ids)) if ids == [sink_id])
    );
    assert!(
        matches!(rx.recv().await, Some(ContextRequest::StartSinkRecovery(id)) if id == database_id)
    );
    shutdown_tx.send(()).unwrap();
    handle.await.unwrap();
}
