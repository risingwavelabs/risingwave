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
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow};
use futures::future::{BoxFuture, Either, select};
use futures::stream::FuturesUnordered;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use risingwave_common::bitmap::Bitmap;
use risingwave_common::id::{DatabaseId, JobId};
use risingwave_connector::connector_common::IcebergSinkCompactionUpdate;
use risingwave_connector::sink::catalog::SinkId;
use risingwave_connector::sink::{SinkCommittedEpochSubscriber, SinkError, SinkParam};
use risingwave_pb::connector_service::coordinate_request::Msg;
use risingwave_pb::connector_service::{CoordinateRequest, CoordinateResponse, coordinate_request};
use risingwave_pb::stream_plan::PbSinkSchemaChange;
use rw_futures_util::pending_on_none;
use sea_orm::DatabaseConnection;
use thiserror_ext::AsReport;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::oneshot::{Receiver, Sender, channel};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::Status;
use tracing::{error, info, warn};

use crate::MetaError;
use crate::hummock::HummockManagerRef;
use crate::manager::MetadataManager;
use crate::manager::sink_coordination::SinkWriterRequestStream;
use crate::manager::sink_coordination::coordinator_worker::{
    CoordinatorRequest, CoordinatorWorker,
};
use crate::manager::sink_coordination::handle::SinkWriterCoordinationHandle;
use crate::notification::{
    CollectionNotifier, Notifier, NotifierStarter, StartReceiver, wait_collection,
};

macro_rules! send_with_err_check {
    ($tx:expr, $msg:expr) => {
        if $tx.send($msg).is_err() {
            error!("unable to send msg");
        }
    };
}

const BOUNDED_CHANNEL_SIZE: usize = 16;

enum ManagerRequest {
    NewSinkWriter(SinkWriterCoordinationHandle),
    CoordinatorRequest {
        sink_id: SinkId,
        request: CoordinatorRequest,
    },
    DrainAndStopCoordinator {
        sink_id: SinkId,
        target_epoch: u64,
        notifier: Notifier,
    },
    StopCoordinator {
        notifier: Notifier,
        /// Streaming jobs whose sink coordinators should be stopped.
        job_ids: Vec<JobId>,
    },
    RecoveryStart {
        recovery: RecoveryStart,
        notifier: Notifier,
    },
    RecoverySucceeded {
        recovery: RecoverySucceeded,
        reply_tx: Sender<()>,
    },
}

#[derive(Debug)]
pub enum RecoveryStart {
    Global,
    Database {
        database_id: DatabaseId,
        job_ids: HashSet<JobId>,
    },
}

#[derive(Debug)]
pub enum RecoverySucceeded {
    Global {
        failed_databases: HashMap<DatabaseId, HashSet<JobId>>,
    },
    Database(DatabaseId),
}

#[derive(Debug)]
enum RecoveryFence {
    Global,
    Databases(HashMap<DatabaseId, HashSet<JobId>>),
}

#[derive(Clone)]
pub struct SinkCoordinatorManager {
    request_tx: mpsc::Sender<ManagerRequest>,
}
fn new_committed_epoch_subscriber(
    hummock_manager: HummockManagerRef,
    metadata_manager: MetadataManager,
) -> SinkCommittedEpochSubscriber {
    Arc::new(move |sink_id| {
        let hummock_manager = hummock_manager.clone();
        let metadata_manager = metadata_manager.clone();
        async move {
            let state_table_ids = metadata_manager
                .get_sink_state_table_ids(sink_id)
                .await
                .map_err(SinkError::from)?;
            let Some(table_id) = state_table_ids.first() else {
                return Err(anyhow!("no state table id in sink: {}", sink_id).into());
            };
            hummock_manager
                .subscribe_table_committed_epoch(*table_id)
                .await
                .map_err(SinkError::from)
        }
        .boxed()
    })
}

impl SinkCoordinatorManager {
    /// Let lifecycle tests control when coordinator stop requests complete.
    #[cfg(test)]
    pub(crate) fn for_test() -> (Self, UnboundedReceiver<(Vec<JobId>, Notifier)>) {
        let (request_tx, mut request_rx) = mpsc::channel(BOUNDED_CHANNEL_SIZE);
        let (stop_tx, stop_rx) = unbounded_channel();
        tokio::spawn(async move {
            while let Some(request) = request_rx.recv().await {
                match request {
                    ManagerRequest::StopCoordinator { notifier, job_ids } => {
                        stop_tx.send((job_ids, notifier)).unwrap();
                    }
                    ManagerRequest::CoordinatorRequest { request, .. } => {
                        request.reject(anyhow!("sink coordinator is not ready"))
                    }
                    _ => panic!("unexpected test coordinator request"),
                }
            }
        });
        (Self { request_tx }, stop_rx)
    }

    pub fn start_worker(
        db: DatabaseConnection,
        hummock_manager: HummockManagerRef,
        metadata_manager: MetadataManager,
        iceberg_compact_stat_sender: UnboundedSender<IcebergSinkCompactionUpdate>,
        await_tree_reg: await_tree::Registry,
    ) -> (Self, (JoinHandle<()>, Sender<()>)) {
        let subscriber = new_committed_epoch_subscriber(hummock_manager, metadata_manager);
        Self::start_worker_with_spawn_worker({
            move |param, new_writer_rx, control_rx, stop_rx| {
                let sink_id = param.sink_id;
                let fut = CoordinatorWorker::run(
                    param,
                    new_writer_rx,
                    control_rx,
                    stop_rx,
                    db.clone(),
                    subscriber.clone(),
                    iceberg_compact_stat_sender.clone(),
                );
                tokio::spawn(
                    await_tree_reg
                        .register_derived_root(format!("Sink Coordinator {sink_id}"))
                        .instrument(fut),
                )
            }
        })
    }

    fn start_worker_with_spawn_worker(
        spawn_coordinator_worker: impl SpawnCoordinatorFn,
    ) -> (Self, (JoinHandle<()>, Sender<()>)) {
        let (request_tx, request_rx) = mpsc::channel(BOUNDED_CHANNEL_SIZE);
        let (shutdown_tx, shutdown_rx) = channel();
        let worker = ManagerWorker::new(request_rx, shutdown_rx);
        let join_handle = tokio::spawn(worker.execute(spawn_coordinator_worker));
        (
            SinkCoordinatorManager { request_tx },
            (join_handle, shutdown_tx),
        )
    }

    pub async fn handle_new_request(
        &self,
        mut request_stream: SinkWriterRequestStream,
    ) -> Result<impl Stream<Item = Result<CoordinateResponse, Status>> + use<>, Status> {
        let (param, vnode_bitmap) = match request_stream.try_next().await? {
            Some(CoordinateRequest {
                msg:
                    Some(Msg::StartRequest(coordinate_request::StartCoordinationRequest {
                        param: Some(param),
                        vnode_bitmap: Some(vnode_bitmap),
                    })),
            }) => (SinkParam::from_proto(param), Bitmap::from(&vnode_bitmap)),
            msg => {
                return Err(Status::invalid_argument(format!(
                    "expected CoordinateRequest::StartRequest in the first request, get {:?}",
                    msg
                )));
            }
        };
        let (response_tx, response_rx) = mpsc::unbounded_channel();
        self.request_tx
            .send(ManagerRequest::NewSinkWriter(
                SinkWriterCoordinationHandle::new(request_stream, response_tx, param, vnode_bitmap),
            ))
            .await
            .map_err(|_| {
                Status::unavailable(
                    "unable to send to sink manager worker. The worker may have stopped",
                )
            })?;

        Ok(UnboundedReceiverStream::new(response_rx))
    }

    /// Check through the running coordinator without scheduling a barrier or starting a worker.
    pub async fn check_schema_change(
        &self,
        sink_id: SinkId,
        schema_change: PbSinkSchemaChange,
    ) -> anyhow::Result<()> {
        // Include queueing: a worker blocked on an external commit cannot start the check.
        tokio::time::timeout(Duration::from_secs(30), async {
            let (reply_tx, reply_rx) = oneshot::channel();
            self.request_tx
                .send(ManagerRequest::CoordinatorRequest {
                    sink_id,
                    request: CoordinatorRequest::CheckSchemaChange {
                        schema_change,
                        reply_tx,
                    },
                })
                .await
                .map_err(|_| anyhow!("sink coordinator manager has stopped"))?;
            reply_rx
                .await
                .context("sink coordinator exited before replying to schema change precheck")?
        })
        .await
        .with_context(|| format!("schema change precheck timed out for sink {sink_id}"))?
    }

    /// Commit the pending epochs of a sink up to `target_epoch` and stop its coordinator.
    ///
    /// Used for the old sink of `REPLACE SINK` after the cutover barrier has been committed to
    /// Hummock and all its writers have stopped. Once accepted, the drain keeps its
    /// deadline even if the caller disappears or recovery also requests a stop.
    pub async fn drain_and_stop_coordinator(
        &self,
        sink_id: SinkId,
        target_epoch: u64,
    ) -> anyhow::Result<()> {
        let (notifier, started_rx) = Notifier::new();
        self.request_tx
            .send(ManagerRequest::DrainAndStopCoordinator {
                sink_id,
                target_epoch,
                notifier,
            })
            .await
            .map_err(|_| {
                anyhow!(
                    "unable to send drain request to sink manager worker. The worker may have stopped"
                )
            })?;
        Self::wait_for_completion(started_rx).await
    }

    pub async fn stop_sink_coordinators_for_jobs(&self, job_ids: Vec<JobId>) {
        let (notifier, started_rx) = Notifier::new();
        if self
            .request_tx
            .send(ManagerRequest::StopCoordinator { notifier, job_ids })
            .await
            .is_err()
        {
            error!("unable to send sink coordinator stop request");
            return;
        }
        if let Err(err) = Self::wait_for_completion(started_rx).await {
            error!(error = %err.as_report(), "failed to wait for sink coordinators to stop");
        }
    }

    pub async fn start_recovery(&self, recovery: RecoveryStart) {
        let (notifier, started_rx) = Notifier::new();
        self.request_tx
            .send(ManagerRequest::RecoveryStart { recovery, notifier })
            .await
            .expect("sink coordinator manager must be running to fence sinks");
        if let Err(err) = Self::wait_for_completion(started_rx).await {
            warn!(error = %err.as_report(), "failed to wait for sink coordinators to stop during recovery");
        }
    }

    pub async fn recovery_succeeded(&self, recovery: RecoverySucceeded) {
        let (reply_tx, reply_rx) = channel();
        self.request_tx
            .send(ManagerRequest::RecoverySucceeded { recovery, reply_tx })
            .await
            .expect("sink coordinator manager must be running to release the recovery fence");
        reply_rx
            .await
            .expect("sink coordinator manager must confirm the fence update");
    }

    async fn wait_for_completion(started_rx: StartReceiver) -> anyhow::Result<()> {
        let receivers = started_rx
            .await
            .map_err(|_| anyhow!("sink coordinator manager dropped start notifier"))??;
        wait_collection(receivers).await?;
        Ok(())
    }
}

/// Ordinary stops allow in-flight I/O to finish. REPLACE SINK also drains pending epochs.
const COORDINATOR_STOP_GRACE: Duration = Duration::from_secs(30);
const COORDINATOR_DRAIN_GRACE: Duration = Duration::from_secs(5 * 60);

/// Watch for a natural exit from registration, but start the timeout only when forwarding a stop.
async fn join_coordinator(
    sink_id: SinkId,
    mut worker: JoinHandle<anyhow::Result<()>>,
    stop_rx: Receiver<Option<u64>>,
    worker_stop_tx: Sender<Option<u64>>,
) -> anyhow::Result<()> {
    let target_epoch = tokio::select! {
        result = &mut worker => return result?,
        request = stop_rx => request.expect("stop sender dropped before join"),
    };
    let _ = worker_stop_tx.send(target_epoch);
    let grace = match target_epoch {
        Some(_) => COORDINATOR_DRAIN_GRACE,
        None => COORDINATOR_STOP_GRACE,
    };
    let started = Instant::now();
    let result = match tokio::time::timeout(grace, &mut worker).await {
        Ok(result) => result?,
        Err(_) => {
            warn!(%sink_id, ?target_epoch, ?grace, "sink coordinator stop timed out, requesting cancellation");
            // A remote commit may already have succeeded. Replay persisted metadata
            // idempotently as after a crash. Single-phase writes may repeat.
            // Blocking calls (e.g. JNI) may not yield, so always join after abort.
            worker.abort();
            match worker.await {
                Err(err) if err.is_cancelled() => Err(anyhow!(
                    "timed out stopping sink coordinator after {grace:?}: sink_id={sink_id}, target_epoch={target_epoch:?}"
                )),
                // The worker may have completed or panicked concurrently with abort.
                result => result?,
            }
        }
    };
    tracing::debug!(%sink_id, ?target_epoch, elapsed = ?started.elapsed(), "joined stopped sink coordinator");
    result
}

struct CoordinatorWorkerHandle {
    /// Writer registrations are kept independent of coordinator control requests.
    new_writer_tx: UnboundedSender<SinkWriterCoordinationHandle>,
    control_tx: UnboundedSender<CoordinatorRequest>,
    /// Sender of the terminal stop request. Taken once the worker is asked to stop, after which
    /// new sink writers are rejected.
    stop_tx: Option<oneshot::Sender<Option<u64>>>,
    /// Notify when the coordinator worker stops
    finish_notifiers: Vec<CollectionNotifier>,
}

struct ManagerWorker {
    request_rx: mpsc::Receiver<ManagerRequest>,
    // Make it option so that it can be polled with &mut SinkManagerWorker
    shutdown_rx: Receiver<()>,

    running_coordinator_worker_join_handles:
        FuturesUnordered<BoxFuture<'static, (SinkId, anyhow::Result<()>)>>,
    running_coordinator_worker: HashMap<SinkId, CoordinatorWorkerHandle>,
    recovery_fence: Option<RecoveryFence>,
}

enum ManagerEvent {
    NewRequest(ManagerRequest),
    CoordinatorWorkerFinished {
        sink_id: SinkId,
        join_result: anyhow::Result<()>,
    },
}

trait SpawnCoordinatorFn = FnMut(
        SinkParam,
        UnboundedReceiver<SinkWriterCoordinationHandle>,
        UnboundedReceiver<CoordinatorRequest>,
        oneshot::Receiver<Option<u64>>,
    ) -> JoinHandle<anyhow::Result<()>>
    + Send
    + 'static;

impl ManagerWorker {
    fn new(request_rx: mpsc::Receiver<ManagerRequest>, shutdown_rx: Receiver<()>) -> Self {
        ManagerWorker {
            request_rx,
            shutdown_rx,
            running_coordinator_worker_join_handles: Default::default(),
            running_coordinator_worker: Default::default(),
            recovery_fence: None,
        }
    }

    async fn execute(mut self, mut spawn_coordinator_worker: impl SpawnCoordinatorFn) {
        while let Some(event) = self.next_event().await {
            match event {
                ManagerEvent::NewRequest(request) => match request {
                    ManagerRequest::NewSinkWriter(request) => {
                        self.handle_new_sink_writer(request, &mut spawn_coordinator_worker)
                    }
                    ManagerRequest::CoordinatorRequest { sink_id, request } => {
                        self.handle_coordinator_request(sink_id, request);
                    }
                    ManagerRequest::DrainAndStopCoordinator {
                        sink_id,
                        target_epoch,
                        notifier,
                    } => self.handle_drain_and_stop_coordinator(sink_id, target_epoch, notifier),
                    ManagerRequest::StopCoordinator { notifier, job_ids } => {
                        let mut notifier = notifier.start();
                        for job_id in job_ids {
                            if let Some(worker_handle) = self
                                .running_coordinator_worker
                                .get_mut(&job_id.as_sink_id())
                            {
                                Self::drain_coordinator(worker_handle, &mut notifier, None);
                            }
                        }
                        notifier.started();
                    }
                    ManagerRequest::RecoveryStart { recovery, notifier } => {
                        self.apply_recovery_start(recovery, notifier);
                    }
                    ManagerRequest::RecoverySucceeded { recovery, reply_tx } => {
                        self.apply_recovery_succeeded(recovery);
                        let _ = reply_tx.send(());
                    }
                },
                ManagerEvent::CoordinatorWorkerFinished {
                    sink_id,
                    join_result,
                } => self.handle_coordinator_finished(sink_id, join_result),
            }
        }
        self.clean_up().await;
        info!("sink manager worker exited");
    }

    fn apply_recovery_start(&mut self, recovery: RecoveryStart, notifier: Notifier) {
        let job_ids_to_stop = match recovery {
            RecoveryStart::Global => {
                self.recovery_fence = Some(RecoveryFence::Global);
                None
            }
            RecoveryStart::Database {
                database_id,
                job_ids,
            } => {
                let job_ids_to_stop = job_ids.clone();
                match &mut self.recovery_fence {
                    Some(RecoveryFence::Global) => {}
                    Some(RecoveryFence::Databases(databases)) => {
                        databases.entry(database_id).or_default().extend(job_ids);
                    }
                    None => {
                        self.recovery_fence = Some(RecoveryFence::Databases(HashMap::from([(
                            database_id,
                            job_ids,
                        )])));
                    }
                }
                Some(job_ids_to_stop)
            }
        };

        let mut notifier = notifier.start();
        if let Some(job_ids) = job_ids_to_stop {
            for job_id in job_ids {
                if let Some(worker_handle) = self
                    .running_coordinator_worker
                    .get_mut(&job_id.as_sink_id())
                {
                    Self::drain_coordinator(worker_handle, &mut notifier, None);
                }
            }
        } else {
            for worker_handle in self.running_coordinator_worker.values_mut() {
                Self::drain_coordinator(worker_handle, &mut notifier, None);
            }
        }
        notifier.started();
    }

    fn drain_coordinator(
        worker_handle: &mut CoordinatorWorkerHandle,
        notifier: &mut NotifierStarter,
        target_epoch: Option<u64>,
    ) {
        // Later waiters share the first stop's target and deadline.
        worker_handle.finish_notifiers.push(notifier.add_notify());
        if let Some(stop_tx) = worker_handle.stop_tx.take() {
            // A worker that has already exited is reported by its join handle.
            let _ = stop_tx.send(target_epoch);
        }
    }

    fn apply_recovery_succeeded(&mut self, recovery: RecoverySucceeded) {
        match recovery {
            RecoverySucceeded::Global { failed_databases } => {
                self.recovery_fence = if failed_databases.is_empty() {
                    None
                } else {
                    Some(RecoveryFence::Databases(failed_databases))
                };
            }
            RecoverySucceeded::Database(database_id) => {
                let Some(RecoveryFence::Databases(databases)) = &mut self.recovery_fence else {
                    return;
                };
                databases.remove(&database_id);
                if databases.is_empty() {
                    self.recovery_fence = None;
                }
            }
        }
    }

    fn is_sink_fenced(&self, sink_id: SinkId) -> bool {
        match &self.recovery_fence {
            Some(RecoveryFence::Global) => true,
            Some(RecoveryFence::Databases(databases)) => databases
                .values()
                .any(|job_ids| job_ids.contains(&sink_id.as_job_id())),
            None => false,
        }
    }

    async fn next_event(&mut self) -> Option<ManagerEvent> {
        match select(
            select(
                pin!(self.request_rx.recv()),
                pin!(pending_on_none(
                    self.running_coordinator_worker_join_handles.next()
                )),
            ),
            &mut self.shutdown_rx,
        )
        .await
        {
            Either::Left((either, _)) => match either {
                Either::Left((Some(request), _)) => Some(ManagerEvent::NewRequest(request)),
                Either::Left((None, _)) => None,
                Either::Right(((sink_id, join_result), _)) => {
                    Some(ManagerEvent::CoordinatorWorkerFinished {
                        sink_id,
                        join_result,
                    })
                }
            },
            Either::Right(_) => None,
        }
    }

    async fn clean_up(&mut self) {
        info!("sink manager worker start cleaning up");
        for worker_handle in self.running_coordinator_worker.values_mut() {
            if let Some(stop_tx) = worker_handle.stop_tx.take() {
                let _ = stop_tx.send(None);
            }
        }
        while let Some((sink_id, join_result)) =
            self.running_coordinator_worker_join_handles.next().await
        {
            self.handle_coordinator_finished(sink_id, join_result);
        }
        info!("sink manager worker finished cleaning up");
    }

    fn handle_coordinator_finished(&mut self, sink_id: SinkId, join_result: anyhow::Result<()>) {
        let worker_handle = self
            .running_coordinator_worker
            .remove(&sink_id)
            .expect("finished coordinator should have an associated worker handle");
        let result = join_result.map_err(MetaError::from);
        for finish_notifier in worker_handle.finish_notifiers {
            match &result {
                Ok(()) => finish_notifier.notify_collected(),
                Err(err) => finish_notifier.notify_collection_failed(err.clone()),
            }
        }
        match result {
            Ok(()) => {
                info!(
                    id = %sink_id,
                    "sink coordinator has gracefully finished",
                );
            }
            Err(err) => {
                error!(
                    id = %sink_id,
                    error = %err.as_report(),
                    "sink coordinator finished with error",
                );
            }
        }
    }

    fn handle_coordinator_request(&self, sink_id: SinkId, request: CoordinatorRequest) {
        let worker = self
            .running_coordinator_worker
            .get(&sink_id)
            .filter(|worker| worker.stop_tx.is_some() && !self.is_sink_fenced(sink_id));
        let Some(worker) = worker else {
            request.reject(anyhow!(
                "sink coordinator is not ready for schema change: sink_id={}",
                sink_id
            ));
            return;
        };
        if let Err(error) = worker.control_tx.send(request) {
            error
                .0
                .reject(anyhow!("sink coordinator has stopped: sink_id={}", sink_id));
        }
    }

    fn handle_drain_and_stop_coordinator(
        &mut self,
        sink_id: SinkId,
        target_epoch: u64,
        notifier: Notifier,
    ) {
        // For a sink that commits through a coordinator, the worker is expected to exist here. The
        // cutover epoch has just completed, so the old writers have initialized the coordinator and
        // committed through it. Stopping all writers does not end the worker: it keeps running
        // until meta stops it. A sink without a coordinator has no worker and nothing to drain. If
        // the worker has exited on an error, the caller's final check of `pending_sink_state`
        // catches any epoch left uncommitted.
        let Some(worker_handle) = self.running_coordinator_worker.get_mut(&sink_id) else {
            notifier.start().started();
            return;
        };
        if worker_handle.stop_tx.is_none() {
            notifier.notify_start_failed(
                anyhow!("sink coordinator is already being stopped: sink_id={sink_id}").into(),
            );
            return;
        }
        let mut notifier = notifier.start();
        Self::drain_coordinator(worker_handle, &mut notifier, Some(target_epoch));
        notifier.started();
    }

    fn handle_new_sink_writer(
        &mut self,
        new_writer: SinkWriterCoordinationHandle,
        spawn_coordinator_worker: &mut impl SpawnCoordinatorFn,
    ) {
        let param = new_writer.param();
        let sink_id = param.sink_id;

        if self.is_sink_fenced(sink_id) {
            new_writer.abort(Status::unavailable(format!(
                "sink coordinator for sink {} is unavailable during recovery",
                sink_id
            )));
            return;
        }

        let handle = self
            .running_coordinator_worker
            .entry(param.sink_id)
            .or_insert_with(|| {
                // Launch the coordinator worker task if it is the first
                let (new_writer_tx, new_writer_rx) = unbounded_channel();
                let (control_tx, control_rx) = unbounded_channel();
                let (stop_tx, stop_rx) = oneshot::channel();
                let (worker_stop_tx, worker_stop_rx) = channel();
                let join_handle = spawn_coordinator_worker(
                    param.clone(),
                    new_writer_rx,
                    control_rx,
                    worker_stop_rx,
                );
                self.running_coordinator_worker_join_handles.push(
                    join_coordinator(sink_id, join_handle, stop_rx, worker_stop_tx)
                        .map(move |join_result| (sink_id, join_result))
                        .boxed(),
                );
                CoordinatorWorkerHandle {
                    new_writer_tx,
                    control_tx,
                    stop_tx: Some(stop_tx),
                    finish_notifiers: Vec::new(),
                }
            });

        if handle.stop_tx.is_some() {
            send_with_err_check!(handle.new_writer_tx, new_writer);
        } else {
            warn!(
                "handle a new request while the sink coordinator is being stopped: {:?}",
                param
            );
            new_writer.abort(Status::internal("the sink is being stopped"));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::future::{Future, poll_fn};
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI32, AtomicUsize, Ordering};
    use std::task::Poll;
    use std::time::Duration;

    use anyhow::anyhow;
    use async_trait::async_trait;
    use futures::future::{join, try_join};
    use futures::{FutureExt, StreamExt, TryFutureExt};
    use itertools::Itertools;
    use rand::seq::SliceRandom;
    use risingwave_common::bitmap::{Bitmap, BitmapBuilder};
    use risingwave_common::hash::VirtualNode;
    use risingwave_common::id::{DatabaseId, JobId};
    use risingwave_connector::sink::catalog::{SinkId, SinkType};
    use risingwave_connector::sink::{
        SinglePhaseCommitCoordinator, SinkCommitCoordinator, SinkError, SinkParam,
        TwoPhaseCommitCoordinator,
    };
    use risingwave_meta_model::SinkSchemachange;
    use risingwave_pb::connector_service::sink_metadata::{Metadata, SerializedMetadata};
    use risingwave_pb::connector_service::{CoordinateResponse, SinkMetadata};
    use risingwave_pb::data::PbDataType;
    use risingwave_pb::data::data_type::PbTypeName;
    use risingwave_pb::plan_common::PbField;
    use risingwave_pb::stream_plan::sink_schema_change::Op as SinkSchemachangeOp;
    use risingwave_pb::stream_plan::{PbSinkAddColumnsOp, PbSinkSchemaChange};
    use risingwave_rpc_client::CoordinatorStreamHandle;
    use sea_orm::{ConnectionTrait, Database, DatabaseConnection};
    use tokio::sync::Notify;
    use tokio::sync::mpsc::unbounded_channel;
    use tokio_stream::wrappers::ReceiverStream;
    use tonic::Status;

    use super::{
        ManagerRequest, ManagerWorker, RecoveryFence, RecoveryStart, RecoverySucceeded,
        SinkWriterCoordinationHandle,
    };
    use crate::manager::sink_coordination::SinkCoordinatorManager;
    use crate::manager::sink_coordination::coordinator_worker::CoordinatorWorker;
    use crate::manager::sink_coordination::manager::SinkCommittedEpochSubscriber;

    #[tokio::test]
    async fn test_schema_precheck_closed_reply() {
        let (request_tx, mut request_rx) = tokio::sync::mpsc::channel(1);
        let manager = SinkCoordinatorManager { request_tx };
        let check = manager.check_schema_change(SinkId::new(1), PbSinkSchemaChange::default());
        let close_reply = async {
            drop(request_rx.recv().await.unwrap());
        };
        let (result, ()) = join(check, close_reply).await;
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("exited before replying")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_schema_precheck_reply_timeout() {
        let (request_tx, mut request_rx) = tokio::sync::mpsc::channel(1);
        let manager = SinkCoordinatorManager { request_tx };
        let check = tokio::spawn(async move {
            manager
                .check_schema_change(SinkId::new(1), PbSinkSchemaChange::default())
                .await
        });
        // Keep the queued request alive, as a worker blocked on an external commit would.
        let request = request_rx.recv().await.unwrap();
        let error = check.await.unwrap().unwrap_err();
        assert!(error.to_string().contains("precheck timed out for sink 1"));
        let ManagerRequest::CoordinatorRequest { request, .. } = request else {
            panic!("expected precheck request");
        };
        let super::CoordinatorRequest::CheckSchemaChange { reply_tx, .. } = request;
        assert!(reply_tx.is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn test_schema_precheck_queue_timeout() {
        let (request_tx, _request_rx) = tokio::sync::mpsc::channel(1);
        let manager = SinkCoordinatorManager { request_tx };
        let sink_id = SinkId::new(1);
        let (reply_tx, _reply_rx) = tokio::sync::oneshot::channel();
        manager
            .request_tx
            .send(ManagerRequest::CoordinatorRequest {
                sink_id,
                request: super::CoordinatorRequest::CheckSchemaChange {
                    schema_change: PbSinkSchemaChange::default(),
                    reply_tx,
                },
            })
            .await
            .unwrap();
        let error = manager
            .check_schema_change(sink_id, PbSinkSchemaChange::default())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("precheck timed out for sink 1"));
    }

    #[tokio::test]
    async fn test_schema_precheck_routes_control_channel_existing_worker_only() {
        use super::CoordinatorWorkerHandle;
        use crate::manager::sink_coordination::coordinator_worker::CoordinatorRequest;
        let (_tx, rx) = tokio::sync::mpsc::channel(1);
        let (_stop, stop_rx) = tokio::sync::oneshot::channel();
        let mut worker = ManagerWorker::new(rx, stop_rx);
        let sink_id = SinkId::new(1);
        let request = || {
            let (reply_tx, result) = tokio::sync::oneshot::channel();
            (
                CoordinatorRequest::CheckSchemaChange {
                    schema_change: PbSinkSchemaChange::default(),
                    reply_tx,
                },
                result,
            )
        };
        let (check, result) = request();
        worker.handle_coordinator_request(sink_id, check);
        assert!(result.await.unwrap().is_err());
        assert!(worker.running_coordinator_worker.is_empty());
        let (writer_tx, mut writer_rx) = unbounded_channel();
        let (control_tx, mut control_rx) = unbounded_channel();
        let (stop_tx, _stop_rx) = tokio::sync::oneshot::channel();
        worker.running_coordinator_worker.insert(
            sink_id,
            CoordinatorWorkerHandle {
                new_writer_tx: writer_tx,
                control_tx,
                stop_tx: Some(stop_tx),
                finish_notifiers: vec![],
            },
        );
        worker.recovery_fence = Some(RecoveryFence::Global);
        let (check, result) = request();
        worker.handle_coordinator_request(sink_id, check);
        assert!(result.await.unwrap().is_err());
        assert!(control_rx.try_recv().is_err());
        worker.recovery_fence = None;
        let (check, result) = request();
        worker.handle_coordinator_request(sink_id, check);
        assert!(writer_rx.try_recv().is_err());
        let CoordinatorRequest::CheckSchemaChange { reply_tx, .. } =
            control_rx.recv().await.unwrap();
        reply_tx.send(Ok(())).unwrap();
        result.await.unwrap().unwrap();
        worker
            .running_coordinator_worker
            .get_mut(&sink_id)
            .unwrap()
            .stop_tx
            .take();
        let (check, result) = request();
        worker.handle_coordinator_request(sink_id, check);
        assert!(result.await.unwrap().is_err());
    }

    fn test_writer_handle(
        param: SinkParam,
    ) -> (
        SinkWriterCoordinationHandle,
        tokio::sync::mpsc::UnboundedReceiver<Result<CoordinateResponse, Status>>,
    ) {
        let (response_tx, response_rx) = unbounded_channel();
        (
            SinkWriterCoordinationHandle::new(
                futures::stream::pending().boxed(),
                response_tx,
                param,
                Bitmap::ones(1),
            ),
            response_rx,
        )
    }

    #[test]
    fn test_recovery_fence_transitions() {
        let (_request_tx, request_rx) = tokio::sync::mpsc::channel(1);
        let (_shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        let mut worker = ManagerWorker::new(request_rx, shutdown_rx);
        let database_1 = DatabaseId::new(1);
        let database_2 = DatabaseId::new(2);
        let sink_1 = SinkId::new(11);
        let sink_2 = SinkId::new(12);
        let sink_3 = SinkId::new(21);
        let job_1 = sink_1.as_job_id();
        let job_2 = sink_2.as_job_id();
        let job_3 = sink_3.as_job_id();

        assert!(!worker.is_sink_fenced(sink_1));

        worker.apply_recovery_start(
            RecoveryStart::Database {
                database_id: database_1,
                job_ids: HashSet::from([job_1]),
            },
            crate::notification::Notifier::new().0,
        );
        assert!(worker.is_sink_fenced(sink_1));
        assert!(!worker.is_sink_fenced(sink_2));

        worker.apply_recovery_start(
            RecoveryStart::Database {
                database_id: database_1,
                job_ids: HashSet::from([job_2]),
            },
            crate::notification::Notifier::new().0,
        );
        worker.apply_recovery_start(
            RecoveryStart::Database {
                database_id: database_2,
                job_ids: HashSet::from([job_3]),
            },
            crate::notification::Notifier::new().0,
        );
        assert!(worker.is_sink_fenced(sink_1));
        assert!(worker.is_sink_fenced(sink_2));
        assert!(worker.is_sink_fenced(sink_3));

        worker.apply_recovery_start(
            RecoveryStart::Global,
            crate::notification::Notifier::new().0,
        );
        worker.apply_recovery_start(
            RecoveryStart::Global,
            crate::notification::Notifier::new().0,
        );
        assert!(matches!(worker.recovery_fence, Some(RecoveryFence::Global)));
        assert!(worker.is_sink_fenced(SinkId::new(999)));

        worker.apply_recovery_start(
            RecoveryStart::Database {
                database_id: database_1,
                job_ids: HashSet::from([job_1]),
            },
            crate::notification::Notifier::new().0,
        );
        assert!(matches!(worker.recovery_fence, Some(RecoveryFence::Global)));
        worker.apply_recovery_succeeded(RecoverySucceeded::Database(database_1));
        assert!(matches!(worker.recovery_fence, Some(RecoveryFence::Global)));

        worker.apply_recovery_succeeded(RecoverySucceeded::Global {
            failed_databases: HashMap::from([
                (database_1, HashSet::from([job_1, job_2])),
                (database_2, HashSet::from([job_3])),
            ]),
        });
        assert!(worker.is_sink_fenced(sink_1));
        assert!(worker.is_sink_fenced(sink_3));
        assert!(!worker.is_sink_fenced(SinkId::new(999)));

        worker.apply_recovery_succeeded(RecoverySucceeded::Database(database_1));
        assert!(!worker.is_sink_fenced(sink_1));
        assert!(worker.is_sink_fenced(sink_3));

        worker.apply_recovery_succeeded(RecoverySucceeded::Database(database_2));
        assert!(worker.recovery_fence.is_none());

        worker.apply_recovery_start(
            RecoveryStart::Global,
            crate::notification::Notifier::new().0,
        );
        worker.apply_recovery_succeeded(RecoverySucceeded::Global {
            failed_databases: HashMap::new(),
        });
        assert!(worker.recovery_fence.is_none());
    }

    fn test_sink_param(sink_id: SinkId) -> SinkParam {
        SinkParam {
            sink_id,
            sink_name: "test".into(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_stop_timeout_starts_when_forwarded() {
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        let (worker_stop_tx, worker_stop_rx) = tokio::sync::oneshot::channel();
        let worker = tokio::spawn(async move {
            assert_eq!(worker_stop_rx.await.unwrap(), None);
            tokio::time::sleep(super::COORDINATOR_STOP_GRACE / 2).await;
            Ok(())
        });
        stop_tx.send(None).unwrap();
        // Time queued before the join future is polled does not consume the grace period.
        tokio::time::sleep(super::COORDINATOR_STOP_GRACE * 2).await;
        super::join_coordinator(SinkId::new(11), worker, stop_rx, worker_stop_tx)
            .await
            .unwrap();
    }

    // A running blocking task ignores abort, like a coordinator inside a JNI call.
    #[cfg(not(madsim))]
    #[tokio::test(start_paused = true)]
    async fn test_stop_deadline_does_not_replace_join() {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            entered_tx.send(()).unwrap();
            release_rx.blocking_recv().unwrap();
            Ok(())
        });
        entered_rx.await.unwrap();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        let (worker_stop_tx, mut worker_stop_rx) = tokio::sync::oneshot::channel();
        let sink_id = SinkId::new(11);
        let mut join = pin!(super::join_coordinator(
            sink_id,
            worker,
            stop_rx,
            worker_stop_tx
        ));
        assert!(futures::poll!(&mut join).is_pending());
        assert!(worker_stop_rx.try_recv().is_err());
        stop_tx.send(None).unwrap();
        assert!(futures::poll!(&mut join).is_pending());
        assert!(matches!(worker_stop_rx.try_recv(), Ok(None)));
        tokio::time::advance(super::COORDINATOR_STOP_GRACE + Duration::from_secs(1)).await;
        assert!(futures::poll!(&mut join).is_pending());
        release_tx.send(()).unwrap();
        join.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn test_recovery_joins_stuck_worker_with_queued_drain() {
        let sink_id = SinkId::new(11);
        let (spawned_tx, mut spawned_rx) = unbounded_channel();
        let (manager, (join_handle, shutdown_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker(
                move |param, writers, control_rx, stop_rx| {
                    let spawned_tx = spawned_tx.clone();
                    tokio::spawn(async move {
                        // An idle worker stuck in I/O cannot even receive the drain request.
                        let _channels = (writers, control_rx, stop_rx);
                        spawned_tx.send(param.sink_id).unwrap();
                        std::future::pending().await
                    })
                },
            );
        let register = async |id| {
            let (writer, responses) = test_writer_handle(test_sink_param(id));
            manager
                .request_tx
                .send(ManagerRequest::NewSinkWriter(writer))
                .await
                .unwrap();
            responses
        };
        let responses = register(sink_id).await;
        assert_eq!(spawned_rx.recv().await, Some(sink_id));
        let drain_started = tokio::time::Instant::now();
        let mut drain = pin!(manager.drain_and_stop_coordinator(sink_id, 233));
        assert!(futures::poll!(&mut drain).is_pending());
        // A duplicate drain cannot change the stop condition or reset the deadline.
        assert!(
            manager
                .drain_and_stop_coordinator(sink_id, 233)
                .await
                .unwrap_err()
                .to_string()
                .contains("already being stopped")
        );

        let mut recovery = pin!(manager.start_recovery(RecoveryStart::Database {
            database_id: DatabaseId::new(1),
            job_ids: HashSet::from([sink_id.as_job_id()]),
        }));
        assert!(futures::poll!(&mut recovery).is_pending());
        let mut rejected = register(sink_id).await;
        assert_eq!(
            rejected.recv().await.unwrap().unwrap_err().code(),
            tonic::Code::Unavailable
        );

        let other = SinkId::new(12);
        let other_responses = register(other).await;
        assert_eq!(spawned_rx.recv().await, Some(other));
        let half_grace = super::COORDINATOR_DRAIN_GRACE / 2;
        tokio::time::sleep(half_grace).await;
        assert!(futures::poll!(&mut recovery).is_pending());
        let repeated = manager.stop_sink_coordinators_for_jobs(vec![sink_id.as_job_id()]);
        let ((), ()) = tokio::time::timeout(
            half_grace + Duration::from_secs(1),
            join(recovery, repeated),
        )
        .await
        .expect("a repeated stop must not extend the original grace period");
        assert!(drain_started.elapsed() >= super::COORDINATOR_DRAIN_GRACE);
        assert!(responses.is_closed());
        let err = drain.await.unwrap_err();
        assert!(format!("{err:#}").contains("timed out stopping sink coordinator"));
        assert!(!other_responses.is_closed());

        shutdown_tx.send(()).unwrap();
        tokio::time::timeout(
            super::COORDINATOR_STOP_GRACE + Duration::from_secs(1),
            join_handle,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(other_responses.is_closed());
    }

    #[tokio::test(start_paused = true)]
    async fn test_recovery_fence_blocks_spawn_and_waits_for_coordinator_exit() {
        let database_id = DatabaseId::new(1);
        let sink_id = SinkId::new(11);
        let param = test_sink_param(sink_id);
        let spawn_count = Arc::new(AtomicUsize::new(0));
        let spawned = Arc::new(Notify::new());
        let stopping = Arc::new(Notify::new());
        let allow_exit = Arc::new(Notify::new());
        let (manager, (_join_handle, _shutdown_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let spawn_count = spawn_count.clone();
                let spawned = spawned.clone();
                let stopping = stopping.clone();
                let allow_exit = allow_exit.clone();
                move |_param, new_writer_rx, control_rx, stop_rx| {
                    spawn_count.fetch_add(1, Ordering::SeqCst);
                    spawned.notify_one();
                    let stopping = stopping.clone();
                    let allow_exit = allow_exit.clone();
                    tokio::spawn(async move {
                        let _new_writer_rx = new_writer_rx;
                        let _control_rx = control_rx;
                        assert!(matches!(stop_rx.await, Ok(None)));
                        stopping.notify_one();
                        allow_exit.notified().await;
                        Ok(())
                    })
                }
            });

        manager
            .start_recovery(RecoveryStart::Database {
                database_id,
                job_ids: HashSet::from([sink_id.as_job_id()]),
            })
            .await;

        let (writer, mut response_rx) = test_writer_handle(param.clone());
        manager
            .request_tx
            .send(ManagerRequest::NewSinkWriter(writer))
            .await
            .unwrap();
        let status = response_rx.recv().await.unwrap().unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(spawn_count.load(Ordering::SeqCst), 0);

        manager
            .recovery_succeeded(RecoverySucceeded::Database(database_id))
            .await;
        let (writer, _response_rx) = test_writer_handle(param.clone());
        manager
            .request_tx
            .send(ManagerRequest::NewSinkWriter(writer))
            .await
            .unwrap();
        spawned.notified().await;
        assert_eq!(spawn_count.load(Ordering::SeqCst), 1);

        let stop_task = tokio::spawn({
            let manager = manager.clone();
            async move {
                manager
                    .stop_sink_coordinators_for_jobs(vec![sink_id.as_job_id()])
                    .await;
            }
        });
        stopping.notified().await;
        assert!(!stop_task.is_finished());
        allow_exit.notify_one();
        stop_task.await.unwrap();

        let (writer, replacement_rx) = test_writer_handle(param.clone());
        manager
            .request_tx
            .send(ManagerRequest::NewSinkWriter(writer))
            .await
            .unwrap();
        spawned.notified().await;
        assert_eq!(spawn_count.load(Ordering::SeqCst), 2);

        // The first worker exited gracefully. Its deadline must not abort this replacement.
        tokio::time::sleep(super::COORDINATOR_STOP_GRACE + Duration::from_secs(1)).await;
        assert!(!replacement_rx.is_closed());

        let recovery_task = tokio::spawn({
            let manager = manager.clone();
            async move {
                manager
                    .start_recovery(RecoveryStart::Database {
                        database_id,
                        job_ids: HashSet::from([sink_id.as_job_id()]),
                    })
                    .await;
            }
        });
        stopping.notified().await;
        assert!(!recovery_task.is_finished());

        let (writer, mut response_rx) = test_writer_handle(param);
        manager
            .request_tx
            .send(ManagerRequest::NewSinkWriter(writer))
            .await
            .unwrap();
        let status = response_rx.recv().await.unwrap().unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(spawn_count.load(Ordering::SeqCst), 2);

        allow_exit.notify_one();
        recovery_task.await.unwrap();
    }

    struct MockSinglePhaseCoordinator<
        C,
        F: FnMut(u64, Vec<SinkMetadata>, &mut C) -> Result<(), SinkError>,
    > {
        context: C,
        f: F,
    }

    impl<
        C: Send + 'static,
        F: FnMut(u64, Vec<SinkMetadata>, &mut C) -> Result<(), SinkError> + Send + 'static,
    > MockSinglePhaseCoordinator<C, F>
    {
        fn new_coordinator(context: C, f: F) -> SinkCommitCoordinator {
            SinkCommitCoordinator::SinglePhase(Box::new(MockSinglePhaseCoordinator { context, f }))
        }
    }

    #[async_trait]
    impl<C: Send, F: FnMut(u64, Vec<SinkMetadata>, &mut C) -> Result<(), SinkError> + Send>
        SinglePhaseCommitCoordinator for MockSinglePhaseCoordinator<C, F>
    {
        async fn init(&mut self) -> risingwave_connector::sink::Result<()> {
            Ok(())
        }

        async fn commit_data(
            &mut self,
            epoch: u64,
            metadata: Vec<SinkMetadata>,
        ) -> risingwave_connector::sink::Result<()> {
            (self.f)(epoch, metadata, &mut self.context)
        }

        async fn commit_schema_change(
            &mut self,
            _epoch: u64,
            _schema_change: PbSinkSchemaChange,
        ) -> risingwave_connector::sink::Result<()> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn test_basic() {
        let db = prepare_db_backend().await;

        let param = SinkParam {
            sink_id: SinkId::from(1),
            sink_name: "test".into(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let epoch0 = 232;
        let epoch1 = 233;
        let epoch2 = 234;

        let mut all_vnode = (0..VirtualNode::COUNT_FOR_TEST).collect_vec();
        all_vnode.shuffle(&mut rand::rng());
        let (first, second) = all_vnode.split_at(VirtualNode::COUNT_FOR_TEST / 2);
        let build_bitmap = |indexes: &[usize]| {
            let mut builder = BitmapBuilder::zeroed(VirtualNode::COUNT_FOR_TEST);
            for i in indexes {
                builder.set(*i, true);
            }
            builder.finish()
        };
        let vnode1 = build_bitmap(first);
        let vnode2 = build_bitmap(second);

        let metadata = [
            [vec![1u8, 2u8], vec![3u8, 4u8]],
            [vec![5u8, 6u8], vec![7u8, 8u8]],
        ];
        let sender = Arc::new(tokio::sync::Mutex::new(None));
        let mock_subscriber: SinkCommittedEpochSubscriber = {
            let captured_sender = sender.clone();
            Arc::new(move |_sink_id: SinkId| {
                let (sender, receiver) = unbounded_channel();
                let captured_sender = captured_sender.clone();
                async move {
                    let mut guard = captured_sender.lock().await;
                    *guard = Some(sender);
                    Ok((1, receiver))
                }
                .boxed()
            })
        };

        let (manager, (_join_handle, _stop_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let expected_param = param.clone();
                let metadata = metadata.clone();
                let db = db.clone();
                move |param, new_writer_rx, control_rx, stop_rx| {
                    let metadata = metadata.clone();
                    let expected_param = expected_param.clone();
                    let db = db.clone();
                    tokio::spawn({
                        let subscriber = mock_subscriber.clone();
                        async move {
                            // validate the start request
                            assert_eq!(param, expected_param);
                            CoordinatorWorker::execute_coordinator(
                                db,
                                param.clone(),
                                new_writer_rx,
                                control_rx,
                                stop_rx,
                                MockSinglePhaseCoordinator::new_coordinator(
                                    0,
                                    move |epoch, metadata_list, count: &mut usize| {
                                        *count += 1;
                                        let mut metadata_list =
                                            metadata_list
                                                .into_iter()
                                                .map(|metadata| match metadata {
                                                    SinkMetadata {
                                                        metadata:
                                                            Some(Metadata::Serialized(
                                                                SerializedMetadata { metadata },
                                                            )),
                                                    } => metadata,
                                                    _ => unreachable!(),
                                                })
                                                .collect_vec();
                                        metadata_list.sort();
                                        match *count {
                                            1 => {
                                                assert_eq!(epoch, epoch1);
                                                assert_eq!(2, metadata_list.len());
                                                assert_eq!(metadata[0][0], metadata_list[0]);
                                                assert_eq!(metadata[0][1], metadata_list[1]);
                                            }
                                            2 => {
                                                assert_eq!(epoch, epoch2);
                                                assert_eq!(2, metadata_list.len());
                                                assert_eq!(metadata[1][0], metadata_list[0]);
                                                assert_eq!(metadata[1][1], metadata_list[1]);
                                            }
                                            _ => unreachable!(),
                                        }
                                        Ok(())
                                    },
                                ),
                                subscriber.clone(),
                            )
                            .await
                        }
                    })
                }
            });

        let build_client = |vnode| async {
            CoordinatorStreamHandle::new_with_init_stream(param.to_proto(), vnode, |rx| async {
                Ok(tonic::Response::new(
                    manager
                        .handle_new_request(ReceiverStream::new(rx).map(Ok).boxed())
                        .await
                        .unwrap()
                        .boxed(),
                ))
            })
            .await
            .unwrap()
            .0
        };

        let (mut client1, mut client2) =
            join(build_client(vnode1), pin!(build_client(vnode2))).await;

        let (aligned_epoch1, aligned_epoch2) = try_join(
            client1.align_initial_epoch(epoch0),
            client2.align_initial_epoch(epoch1),
        )
        .await
        .unwrap();
        assert_eq!(aligned_epoch1, epoch1);
        assert_eq!(aligned_epoch2, epoch1);

        {
            // commit epoch1
            let mut commit_future = pin!(
                client2
                    .commit(
                        epoch1,
                        SinkMetadata {
                            metadata: Some(Metadata::Serialized(SerializedMetadata {
                                metadata: metadata[0][1].clone(),
                            })),
                        },
                        None,
                    )
                    .map(|result| result.unwrap())
            );
            assert!(
                poll_fn(|cx| Poll::Ready(commit_future.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            join(
                commit_future,
                client1
                    .commit(
                        epoch1,
                        SinkMetadata {
                            metadata: Some(Metadata::Serialized(SerializedMetadata {
                                metadata: metadata[0][0].clone(),
                            })),
                        },
                        None,
                    )
                    .map(|result| result.unwrap()),
            )
            .await;
        }

        // A rejected precheck travels through the live worker's control channel. It must not
        // terminate coordination: the next epoch still commits through both writer handles.
        let error = manager
            .check_schema_change(param.sink_id, PbSinkSchemaChange::default())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("precheck is not implemented"));

        // commit epoch2
        let mut commit_future = pin!(
            client1
                .commit(
                    epoch2,
                    SinkMetadata {
                        metadata: Some(Metadata::Serialized(SerializedMetadata {
                            metadata: metadata[1][0].clone(),
                        })),
                    },
                    None,
                )
                .map(|result| result.unwrap())
        );
        assert!(
            poll_fn(|cx| Poll::Ready(commit_future.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        join(
            commit_future,
            client2
                .commit(
                    epoch2,
                    SinkMetadata {
                        metadata: Some(Metadata::Serialized(SerializedMetadata {
                            metadata: metadata[1][1].clone(),
                        })),
                    },
                    None,
                )
                .map(|result| result.unwrap()),
        )
        .await;
    }

    #[tokio::test]
    async fn test_single_writer() {
        let db = prepare_db_backend().await;
        let param = SinkParam {
            sink_id: SinkId::from(1),
            sink_name: "test".into(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let epoch1 = 233;
        let epoch2 = 234;

        let all_vnode = (0..VirtualNode::COUNT_FOR_TEST).collect_vec();
        let build_bitmap = |indexes: &[usize]| {
            let mut builder = BitmapBuilder::zeroed(VirtualNode::COUNT_FOR_TEST);
            for i in indexes {
                builder.set(*i, true);
            }
            builder.finish()
        };
        let vnode = build_bitmap(&all_vnode);

        let metadata = [vec![1u8, 2u8], vec![3u8, 4u8]];
        let sender = Arc::new(tokio::sync::Mutex::new(None));
        let mock_subscriber: SinkCommittedEpochSubscriber = {
            let captured_sender = sender.clone();
            Arc::new(move |_sink_id: SinkId| {
                let (sender, receiver) = unbounded_channel();
                let captured_sender = captured_sender.clone();
                async move {
                    let mut guard = captured_sender.lock().await;
                    *guard = Some(sender);
                    Ok((1, receiver))
                }
                .boxed()
            })
        };
        let (manager, (_join_handle, _stop_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let expected_param = param.clone();
                let metadata = metadata.clone();
                let db = db.clone();
                move |param, new_writer_rx, control_rx, stop_rx| {
                    let metadata = metadata.clone();
                    let expected_param = expected_param.clone();
                    let db = db.clone();
                    tokio::spawn({
                        let subscriber = mock_subscriber.clone();
                        async move {
                            // validate the start request
                            assert_eq!(param, expected_param);
                            CoordinatorWorker::execute_coordinator(
                                db,
                                param.clone(),
                                new_writer_rx,
                                control_rx,
                                stop_rx,
                                MockSinglePhaseCoordinator::new_coordinator(
                                    0,
                                    move |epoch, metadata_list, count: &mut usize| {
                                        *count += 1;
                                        let mut metadata_list =
                                            metadata_list
                                                .into_iter()
                                                .map(|metadata| match metadata {
                                                    SinkMetadata {
                                                        metadata:
                                                            Some(Metadata::Serialized(
                                                                SerializedMetadata { metadata },
                                                            )),
                                                    } => metadata,
                                                    _ => unreachable!(),
                                                })
                                                .collect_vec();
                                        metadata_list.sort();
                                        match *count {
                                            1 => {
                                                assert_eq!(epoch, epoch1);
                                                assert_eq!(1, metadata_list.len());
                                                assert_eq!(metadata[0], metadata_list[0]);
                                            }
                                            2 => {
                                                assert_eq!(epoch, epoch2);
                                                assert_eq!(1, metadata_list.len());
                                                assert_eq!(metadata[1], metadata_list[0]);
                                            }
                                            _ => unreachable!(),
                                        }
                                        Ok(())
                                    },
                                ),
                                subscriber.clone(),
                            )
                            .await
                        }
                    })
                }
            });

        let build_client = |vnode| async {
            CoordinatorStreamHandle::new_with_init_stream(param.to_proto(), vnode, |rx| async {
                Ok(tonic::Response::new(
                    manager
                        .handle_new_request(ReceiverStream::new(rx).map(Ok).boxed())
                        .await
                        .unwrap()
                        .boxed(),
                ))
            })
            .await
            .unwrap()
            .0
        };

        let mut client = build_client(vnode).await;

        let aligned_epoch = client.align_initial_epoch(epoch1).await.unwrap();
        assert_eq!(aligned_epoch, epoch1);

        client
            .commit(
                epoch1,
                SinkMetadata {
                    metadata: Some(Metadata::Serialized(SerializedMetadata {
                        metadata: metadata[0].clone(),
                    })),
                },
                None,
            )
            .await
            .unwrap();

        client
            .commit(
                epoch2,
                SinkMetadata {
                    metadata: Some(Metadata::Serialized(SerializedMetadata {
                        metadata: metadata[1].clone(),
                    })),
                },
                None,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_partial_commit() {
        let db = prepare_db_backend().await;
        let param = SinkParam {
            sink_id: SinkId::from(1),
            sink_name: "test".into(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let epoch = 233;

        let mut all_vnode = (0..VirtualNode::COUNT_FOR_TEST).collect_vec();
        all_vnode.shuffle(&mut rand::rng());
        let (first, second) = all_vnode.split_at(VirtualNode::COUNT_FOR_TEST / 2);
        let build_bitmap = |indexes: &[usize]| {
            let mut builder = BitmapBuilder::zeroed(VirtualNode::COUNT_FOR_TEST);
            for i in indexes {
                builder.set(*i, true);
            }
            builder.finish()
        };
        let vnode1 = build_bitmap(first);
        let vnode2 = build_bitmap(second);

        let sender = Arc::new(tokio::sync::Mutex::new(None));
        let mock_subscriber: SinkCommittedEpochSubscriber = {
            let captured_sender = sender.clone();
            Arc::new(move |_sink_id: SinkId| {
                let (sender, receiver) = unbounded_channel();
                let captured_sender = captured_sender.clone();
                async move {
                    let mut guard = captured_sender.lock().await;
                    *guard = Some(sender);
                    Ok((1, receiver))
                }
                .boxed()
            })
        };
        let (manager, (_join_handle, _stop_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let expected_param = param.clone();
                let db = db.clone();
                move |param, new_writer_rx, control_rx, stop_rx| {
                    let expected_param = expected_param.clone();
                    let db = db.clone();
                    tokio::spawn({
                        let subscriber = mock_subscriber.clone();
                        async move {
                            // validate the start request
                            assert_eq!(param, expected_param);
                            CoordinatorWorker::execute_coordinator(
                                db,
                                param,
                                new_writer_rx,
                                control_rx,
                                stop_rx,
                                MockSinglePhaseCoordinator::new_coordinator(
                                    (),
                                    |_, _, _| unreachable!(),
                                ),
                                subscriber.clone(),
                            )
                            .await
                        }
                    })
                }
            });

        let build_client = |vnode| async {
            CoordinatorStreamHandle::new_with_init_stream(param.to_proto(), vnode, |rx| async {
                Ok(tonic::Response::new(
                    manager
                        .handle_new_request(ReceiverStream::new(rx).map(Ok).boxed())
                        .await
                        .unwrap()
                        .boxed(),
                ))
            })
            .await
            .unwrap()
            .0
        };

        let (mut client1, client2) = join(build_client(vnode1), build_client(vnode2)).await;

        // commit epoch
        let mut commit_future = pin!(client1.commit(
            epoch,
            SinkMetadata {
                metadata: Some(Metadata::Serialized(SerializedMetadata {
                    metadata: vec![],
                })),
            },
            None,
        ));
        assert!(
            poll_fn(|cx| Poll::Ready(commit_future.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        drop(client2);
        assert!(commit_future.await.is_err());
    }

    #[tokio::test]
    async fn test_fail_commit() {
        let db = prepare_db_backend().await;
        let param = SinkParam {
            sink_id: SinkId::from(1),
            sink_name: "test".into(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let epoch = 233;

        let mut all_vnode = (0..VirtualNode::COUNT_FOR_TEST).collect_vec();
        all_vnode.shuffle(&mut rand::rng());
        let (first, second) = all_vnode.split_at(VirtualNode::COUNT_FOR_TEST / 2);
        let build_bitmap = |indexes: &[usize]| {
            let mut builder = BitmapBuilder::zeroed(VirtualNode::COUNT_FOR_TEST);
            for i in indexes {
                builder.set(*i, true);
            }
            builder.finish()
        };
        let vnode1 = build_bitmap(first);
        let vnode2 = build_bitmap(second);
        let sender = Arc::new(tokio::sync::Mutex::new(None));
        let mock_subscriber: SinkCommittedEpochSubscriber = {
            let captured_sender = sender.clone();
            Arc::new(move |_sink_id: SinkId| {
                let (sender, receiver) = unbounded_channel();
                let captured_sender = captured_sender.clone();
                async move {
                    let mut guard = captured_sender.lock().await;
                    *guard = Some(sender);
                    Ok((1, receiver))
                }
                .boxed()
            })
        };
        let (manager, (_join_handle, _stop_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let expected_param = param.clone();
                let db = db.clone();
                move |param, new_writer_rx, control_rx, stop_rx| {
                    let expected_param = expected_param.clone();
                    let db = db.clone();
                    tokio::spawn({
                        let subscriber = mock_subscriber.clone();
                        {
                            async move {
                                // validate the start request
                                assert_eq!(param, expected_param);
                                CoordinatorWorker::execute_coordinator(
                                    db,
                                    param,
                                    new_writer_rx,
                                    control_rx,
                                    stop_rx,
                                    MockSinglePhaseCoordinator::new_coordinator((), |_, _, _| {
                                        Err(SinkError::Coordinator(anyhow!("failed to commit")))
                                    }),
                                    subscriber.clone(),
                                )
                                .await
                            }
                        }
                    })
                }
            });

        let build_client = |vnode| async {
            CoordinatorStreamHandle::new_with_init_stream(param.to_proto(), vnode, |rx| async {
                Ok(tonic::Response::new(
                    manager
                        .handle_new_request(ReceiverStream::new(rx).map(Ok).boxed())
                        .await
                        .unwrap()
                        .boxed(),
                ))
            })
            .await
            .unwrap()
            .0
        };

        let (mut client1, mut client2) = join(build_client(vnode1), build_client(vnode2)).await;

        // commit epoch
        let mut commit_future = pin!(client1.commit(
            epoch,
            SinkMetadata {
                metadata: Some(Metadata::Serialized(SerializedMetadata {
                    metadata: vec![],
                })),
            },
            None,
        ));
        assert!(
            poll_fn(|cx| Poll::Ready(commit_future.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        let (result1, result2) = join(
            commit_future,
            client2.commit(
                epoch,
                SinkMetadata {
                    metadata: Some(Metadata::Serialized(SerializedMetadata {
                        metadata: vec![],
                    })),
                },
                None,
            ),
        )
        .await;
        assert!(result1.is_err());
        assert!(result2.is_err());
    }

    #[tokio::test]
    async fn test_update_vnode_bitmap() {
        let db = prepare_db_backend().await;
        let param = SinkParam {
            sink_id: SinkId::from(1),
            sink_name: "test".into(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let epoch1 = 233;
        let epoch2 = 234;
        let epoch3 = 235;
        let epoch4 = 236;

        let mut all_vnode = (0..VirtualNode::COUNT_FOR_TEST).collect_vec();
        all_vnode.shuffle(&mut rand::rng());
        let (first, second) = all_vnode.split_at(VirtualNode::COUNT_FOR_TEST / 2);
        let build_bitmap = |indexes: &[usize]| {
            let mut builder = BitmapBuilder::zeroed(VirtualNode::COUNT_FOR_TEST);
            for i in indexes {
                builder.set(*i, true);
            }
            builder.finish()
        };
        let vnode1 = build_bitmap(first);
        let vnode2 = build_bitmap(second);

        let metadata = [
            [vec![1u8, 2u8], vec![3u8, 4u8]],
            [vec![5u8, 6u8], vec![7u8, 8u8]],
        ];

        let metadata_scale_out = [vec![9u8, 10u8], vec![11u8, 12u8], vec![13u8, 14u8]];
        let metadata_scale_in = [vec![13u8, 14u8], vec![15u8, 16u8]];
        let sender = Arc::new(tokio::sync::Mutex::new(None));
        let mock_subscriber: SinkCommittedEpochSubscriber = {
            let captured_sender = sender.clone();
            Arc::new(move |_sink_id: SinkId| {
                let (sender, receiver) = unbounded_channel();
                let captured_sender = captured_sender.clone();
                async move {
                    let mut guard = captured_sender.lock().await;
                    *guard = Some(sender);
                    Ok((1, receiver))
                }
                .boxed()
            })
        };
        let (manager, (_join_handle, _stop_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let expected_param = param.clone();
                let metadata = metadata.clone();
                let metadata_scale_out = metadata_scale_out.clone();
                let metadata_scale_in = metadata_scale_in.clone();
                let db = db.clone();
                move |param, new_writer_rx, control_rx, stop_rx| {
                    let metadata = metadata.clone();
                    let metadata_scale_out = metadata_scale_out.clone();
                    let metadata_scale_in = metadata_scale_in.clone();
                    let expected_param = expected_param.clone();
                    let db = db.clone();
                    tokio::spawn({
                        let subscriber = mock_subscriber.clone();
                        async move {
                            // validate the start request
                            assert_eq!(param, expected_param);
                            CoordinatorWorker::execute_coordinator(
                                db,
                                param.clone(),
                                new_writer_rx,
                                control_rx,
                                stop_rx,
                                MockSinglePhaseCoordinator::new_coordinator(
                                    0,
                                    move |epoch, metadata_list, count: &mut usize| {
                                        *count += 1;
                                        let mut metadata_list =
                                            metadata_list
                                                .into_iter()
                                                .map(|metadata| match metadata {
                                                    SinkMetadata {
                                                        metadata:
                                                            Some(Metadata::Serialized(
                                                                SerializedMetadata { metadata },
                                                            )),
                                                    } => metadata,
                                                    _ => unreachable!(),
                                                })
                                                .collect_vec();
                                        metadata_list.sort();
                                        let (expected_epoch, expected_metadata_list) = match *count
                                        {
                                            1 => (epoch1, metadata[0].as_slice()),
                                            2 => (epoch2, metadata[1].as_slice()),
                                            3 => (epoch3, metadata_scale_out.as_slice()),
                                            4 => (epoch4, metadata_scale_in.as_slice()),
                                            _ => unreachable!(),
                                        };
                                        assert_eq!(expected_epoch, epoch);
                                        assert_eq!(expected_metadata_list, &metadata_list);
                                        Ok(())
                                    },
                                ),
                                subscriber.clone(),
                            )
                            .await
                        }
                    })
                }
            });

        let build_client = |vnode| async {
            CoordinatorStreamHandle::new_with_init_stream(param.to_proto(), vnode, |rx| async {
                Ok(tonic::Response::new(
                    manager
                        .handle_new_request(ReceiverStream::new(rx).map(Ok).boxed())
                        .await
                        .unwrap()
                        .boxed(),
                ))
            })
            .await
        };

        let ((mut client1, _), (mut client2, _)) =
            try_join(build_client(vnode1), pin!(build_client(vnode2)))
                .await
                .unwrap();

        let (aligned_epoch1, aligned_epoch2) = try_join(
            client1.align_initial_epoch(epoch1),
            client2.align_initial_epoch(epoch1),
        )
        .await
        .unwrap();
        assert_eq!(aligned_epoch1, epoch1);
        assert_eq!(aligned_epoch2, epoch1);

        {
            // commit epoch1
            let mut commit_future = pin!(
                client2
                    .commit(
                        epoch1,
                        SinkMetadata {
                            metadata: Some(Metadata::Serialized(SerializedMetadata {
                                metadata: metadata[0][1].clone(),
                            })),
                        },
                        None,
                    )
                    .map(|result| result.unwrap())
            );
            assert!(
                poll_fn(|cx| Poll::Ready(commit_future.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            join(
                commit_future,
                client1
                    .commit(
                        epoch1,
                        SinkMetadata {
                            metadata: Some(Metadata::Serialized(SerializedMetadata {
                                metadata: metadata[0][0].clone(),
                            })),
                        },
                        None,
                    )
                    .map(|result| result.unwrap()),
            )
            .await;
        }

        let (vnode1, vnode2, vnode3) = {
            let (first, second) = all_vnode.split_at(VirtualNode::COUNT_FOR_TEST / 3);
            let (second, third) = second.split_at(VirtualNode::COUNT_FOR_TEST / 3);
            (
                build_bitmap(first),
                build_bitmap(second),
                build_bitmap(third),
            )
        };

        let mut build_client3_future = pin!(build_client(vnode3));
        assert!(
            poll_fn(|cx| Poll::Ready(build_client3_future.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        let mut client3;
        {
            {
                // commit epoch2
                let mut commit_future = pin!(
                    client1
                        .commit(
                            epoch2,
                            SinkMetadata {
                                metadata: Some(Metadata::Serialized(SerializedMetadata {
                                    metadata: metadata[1][0].clone(),
                                })),
                            },
                            None,
                        )
                        .map_err(Into::into)
                );
                assert!(
                    poll_fn(|cx| Poll::Ready(commit_future.as_mut().poll(cx)))
                        .await
                        .is_pending()
                );
                try_join(
                    commit_future,
                    client2.commit(
                        epoch2,
                        SinkMetadata {
                            metadata: Some(Metadata::Serialized(SerializedMetadata {
                                metadata: metadata[1][1].clone(),
                            })),
                        },
                        None,
                    ),
                )
                .await
                .unwrap();
            }

            client3 = {
                let (
                    (client3, init_epoch),
                    (update_vnode_bitmap_epoch1, update_vnode_bitmap_epoch2),
                ) = try_join(
                    build_client3_future,
                    try_join(
                        client1.update_vnode_bitmap(&vnode1),
                        client2.update_vnode_bitmap(&vnode2),
                    )
                    .map_err(Into::into),
                )
                .await
                .unwrap();
                assert_eq!(init_epoch, Some(epoch2));
                assert_eq!(update_vnode_bitmap_epoch1, epoch2);
                assert_eq!(update_vnode_bitmap_epoch2, epoch2);
                client3
            };
            let mut commit_future3 = pin!(client3.commit(
                epoch3,
                SinkMetadata {
                    metadata: Some(Metadata::Serialized(SerializedMetadata {
                        metadata: metadata_scale_out[2].clone(),
                    })),
                },
                None,
            ));
            assert!(
                poll_fn(|cx| Poll::Ready(commit_future3.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            let mut commit_future1 = pin!(client1.commit(
                epoch3,
                SinkMetadata {
                    metadata: Some(Metadata::Serialized(SerializedMetadata {
                        metadata: metadata_scale_out[0].clone(),
                    })),
                },
                None,
            ));
            assert!(
                poll_fn(|cx| Poll::Ready(commit_future1.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            assert!(
                poll_fn(|cx| Poll::Ready(commit_future3.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            try_join(
                client2.commit(
                    epoch3,
                    SinkMetadata {
                        metadata: Some(Metadata::Serialized(SerializedMetadata {
                            metadata: metadata_scale_out[1].clone(),
                        })),
                    },
                    None,
                ),
                try_join(commit_future1, commit_future3),
            )
            .await
            .unwrap();
        }

        let (vnode2, vnode3) = {
            let (first, second) = all_vnode.split_at(VirtualNode::COUNT_FOR_TEST / 3);
            (build_bitmap(first), build_bitmap(second))
        };

        {
            let (_, (update_vnode_bitmap_epoch2, update_vnode_bitmap_epoch3)) = try_join(
                client1.stop(),
                try_join(
                    client2.update_vnode_bitmap(&vnode2),
                    client3.update_vnode_bitmap(&vnode3),
                ),
            )
            .await
            .unwrap();
            assert_eq!(update_vnode_bitmap_epoch2, epoch3);
            assert_eq!(update_vnode_bitmap_epoch3, epoch3);
        }

        {
            let mut commit_future = pin!(
                client2
                    .commit(
                        epoch4,
                        SinkMetadata {
                            metadata: Some(Metadata::Serialized(SerializedMetadata {
                                metadata: metadata_scale_in[0].clone(),
                            })),
                        },
                        None,
                    )
                    .map(|result| result.unwrap())
            );
            assert!(
                poll_fn(|cx| Poll::Ready(commit_future.as_mut().poll(cx)))
                    .await
                    .is_pending()
            );
            join(
                commit_future,
                client3
                    .commit(
                        epoch4,
                        SinkMetadata {
                            metadata: Some(Metadata::Serialized(SerializedMetadata {
                                metadata: metadata_scale_in[1].clone(),
                            })),
                        },
                        None,
                    )
                    .map(|result| result.unwrap()),
            )
            .await;
        }
    }

    struct MockTwoPhaseCoordinator<
        P: FnMut(
            u64,
            Vec<SinkMetadata>,
            Option<PbSinkSchemaChange>,
        ) -> Result<Option<Vec<u8>>, SinkError>,
        CD: FnMut(u64, Vec<u8>) -> Result<(), SinkError>,
        CS: FnMut(u64, PbSinkSchemaChange) -> Result<(), SinkError>,
    > {
        pre_commit: P,
        commit_data: CD,
        commit_schema_change: CS,
    }

    impl<
        P: FnMut(
                u64,
                Vec<SinkMetadata>,
                Option<PbSinkSchemaChange>,
            ) -> Result<Option<Vec<u8>>, SinkError>
            + Send
            + 'static,
        CD: FnMut(u64, Vec<u8>) -> Result<(), SinkError> + Send + 'static,
        CS: FnMut(u64, PbSinkSchemaChange) -> Result<(), SinkError> + Send + 'static,
    > MockTwoPhaseCoordinator<P, CD, CS>
    {
        fn new_coordinator(
            pre_commit: P,
            commit_data: CD,
            commit_schema_change: CS,
        ) -> SinkCommitCoordinator {
            SinkCommitCoordinator::TwoPhase(Box::new(MockTwoPhaseCoordinator {
                pre_commit,
                commit_data,
                commit_schema_change,
            }))
        }
    }

    #[async_trait]
    impl<
        P: FnMut(
                u64,
                Vec<SinkMetadata>,
                Option<PbSinkSchemaChange>,
            ) -> Result<Option<Vec<u8>>, SinkError>
            + Send
            + 'static,
        CD: FnMut(u64, Vec<u8>) -> Result<(), SinkError> + Send + 'static,
        CS: FnMut(u64, PbSinkSchemaChange) -> Result<(), SinkError> + Send + 'static,
    > TwoPhaseCommitCoordinator for MockTwoPhaseCoordinator<P, CD, CS>
    {
        async fn init(&mut self) -> risingwave_connector::sink::Result<()> {
            Ok(())
        }

        async fn pre_commit(
            &mut self,
            epoch: u64,
            metadata: Vec<SinkMetadata>,
            schema_change: Option<PbSinkSchemaChange>,
        ) -> risingwave_connector::sink::Result<Option<Vec<u8>>> {
            (self.pre_commit)(epoch, metadata, schema_change)
        }

        async fn commit_data(
            &mut self,
            epoch: u64,
            commit_metadata: Vec<u8>,
        ) -> risingwave_connector::sink::Result<()> {
            (self.commit_data)(epoch, commit_metadata)
        }

        async fn commit_schema_change(
            &mut self,
            epoch: u64,
            schema_change: PbSinkSchemaChange,
        ) -> risingwave_connector::sink::Result<()> {
            (self.commit_schema_change)(epoch, schema_change)
        }

        async fn abort(&mut self, _epoch: u64, _commit_metadata: Vec<u8>) {
            tracing::debug!("abort called");
        }
    }

    async fn prepare_db_backend() -> DatabaseConnection {
        let db: DatabaseConnection = Database::connect("sqlite::memory:").await.unwrap();
        let ddl = "
            CREATE TABLE IF NOT EXISTS pending_sink_state (
                sink_id i32 NOT NULL,
                epoch i64 NOT NULL,
                sink_state STRING NOT NULL,
                metadata BLOB,
                schema_change BLOB,
                PRIMARY KEY (sink_id, epoch)
            )
        ";
        db.execute(sea_orm::Statement::from_string(
            db.get_database_backend(),
            ddl.to_owned(),
        ))
        .await
        .unwrap();
        db
    }

    async fn list_rows(
        db: &DatabaseConnection,
    ) -> Vec<(
        i32,
        i64,
        String,
        Option<Vec<u8>>,
        Option<PbSinkSchemaChange>,
    )> {
        let sql =
            "SELECT sink_id, epoch, sink_state, metadata, schema_change FROM pending_sink_state";
        let rows = db
            .query_all(sea_orm::Statement::from_string(
                db.get_database_backend(),
                sql.to_owned(),
            ))
            .await
            .unwrap();
        rows.into_iter()
            .map(|row| {
                (
                    row.try_get("", "sink_id").unwrap(),
                    row.try_get("", "epoch").unwrap(),
                    row.try_get("", "sink_state").unwrap(),
                    row.try_get("", "metadata").unwrap(),
                    row.try_get::<Option<SinkSchemachange>>("", "schema_change")
                        .unwrap()
                        .map(|v| v.to_protobuf()),
                )
            })
            .collect()
    }

    async fn set_epoch_aborted(db: &DatabaseConnection, sink_id: SinkId, epoch: u64) {
        let sql = format!(
            "UPDATE pending_sink_state SET sink_state = 'ABORTED' WHERE sink_id = {} AND epoch = {}",
            sink_id, epoch as i64
        );
        db.execute(sea_orm::Statement::from_string(
            db.get_database_backend(),
            sql,
        ))
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_init_response_skips_recovered_empty_pending_epoch() {
        let db = prepare_db_backend().await;

        let param = SinkParam {
            sink_id: SinkId::from(1),
            sink_name: "test".into(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let epoch1 = 233;

        let sql = format!(
            "INSERT INTO pending_sink_state (sink_id, epoch, sink_state) VALUES ({}, {}, 'PENDING')",
            param.sink_id, epoch1
        );
        db.execute(sea_orm::Statement::from_string(
            db.get_database_backend(),
            sql,
        ))
        .await
        .unwrap();

        let all_vnode = (0..VirtualNode::COUNT_FOR_TEST).collect_vec();
        let build_bitmap = |indexes: &[usize]| {
            let mut builder = BitmapBuilder::zeroed(VirtualNode::COUNT_FOR_TEST);
            for i in indexes {
                builder.set(*i, true);
            }
            builder.finish()
        };
        let vnode = build_bitmap(&all_vnode);

        let sender = Arc::new(tokio::sync::Mutex::new(None));
        let mock_subscriber: SinkCommittedEpochSubscriber = {
            let captured_sender = sender.clone();
            Arc::new(move |_sink_id: SinkId| {
                let (epoch_sender, receiver) = unbounded_channel();
                let captured_sender = captured_sender.clone();
                async move {
                    let mut guard = captured_sender.lock().await;
                    *guard = Some(epoch_sender);
                    Ok((epoch1, receiver))
                }
                .boxed()
            })
        };

        let pre_commit_attempt = Arc::new(AtomicI32::new(0));
        let commit_attempt = Arc::new(AtomicI32::new(0));
        let (manager, (_join_handle, _stop_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let expected_param = param.clone();
                let db = db.clone();
                let pre_commit_attempt = pre_commit_attempt.clone();
                let commit_attempt = commit_attempt.clone();
                move |param, new_writer_rx, control_rx, stop_rx| {
                    let expected_param = expected_param.clone();
                    let db = db.clone();
                    let pre_commit_attempt = pre_commit_attempt.clone();
                    let commit_attempt = commit_attempt.clone();
                    tokio::spawn({
                        let subscriber = mock_subscriber.clone();
                        async move {
                            assert_eq!(param, expected_param);
                            CoordinatorWorker::execute_coordinator(
                                db,
                                param.clone(),
                                new_writer_rx,
                                control_rx,
                                stop_rx,
                                MockTwoPhaseCoordinator::new_coordinator(
                                    move |_epoch, _metadata_list, _schema_change| {
                                        pre_commit_attempt.fetch_add(
                                            1,
                                            std::sync::atomic::Ordering::SeqCst,
                                        );
                                        Err(SinkError::Coordinator(anyhow!(
                                            "pre_commit should not be called for a known pending epoch"
                                        )))
                                    },
                                    move |_epoch, _commit_metadata| {
                                        commit_attempt
                                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                        Ok(())
                                    },
                                    move |_epoch, _schema_change| unreachable!(),
                                ),
                                subscriber.clone(),
                            )
                            .await
                        }
                    })
                }
            });

        let (_client, log_store_rewind_start_epoch) =
            CoordinatorStreamHandle::new_with_init_stream(param.to_proto(), vnode, |rx| async {
                Ok(tonic::Response::new(
                    manager
                        .handle_new_request(ReceiverStream::new(rx).map(Ok).boxed())
                        .await
                        .unwrap()
                        .boxed(),
                ))
            })
            .await
            .unwrap();
        assert_eq!(log_store_rewind_start_epoch, Some(epoch1));

        for _ in 0..50 {
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
            let rows = list_rows(&db).await;
            if rows[0].2 == "COMMITTED" {
                break;
            }
        }

        assert_eq!(
            pre_commit_attempt.load(std::sync::atomic::Ordering::SeqCst),
            0
        );
        assert_eq!(commit_attempt.load(std::sync::atomic::Ordering::SeqCst), 0);
        let rows = list_rows(&db).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, epoch1 as i64);
        assert_eq!(rows[0].2, "COMMITTED");
        assert_eq!(rows[0].3, None);
    }

    /// After a replace job finishes, recovery builds the coordinator from writers that already have
    /// the new schema, while the schema change can still be pending in the meta store. The pending
    /// change must be committed before any writer receives its start response, because writers
    /// validate the sink table against their new schema once they start.
    #[tokio::test]
    async fn test_recovered_schema_change_committed_before_writer_start() {
        let db = prepare_db_backend().await;

        let param = SinkParam {
            sink_id: SinkId::from(1),
            sink_name: "test".into(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let epoch1 = 233;
        let metadata = vec![1u8, 2u8];
        let schema_change = PbSinkSchemaChange {
            original_schema: vec![PbField {
                data_type: Some(PbDataType {
                    type_name: PbTypeName::Int32 as i32,
                    ..Default::default()
                }),
                name: "col_v1".into(),
            }],
            op: Some(SinkSchemachangeOp::AddColumns(PbSinkAddColumnsOp {
                fields: vec![PbField {
                    data_type: Some(PbDataType {
                        type_name: PbTypeName::Varchar as i32,
                        ..Default::default()
                    }),
                    name: "new_col".into(),
                }],
            })),
        };
        crate::manager::exactly_once_util::persist_pre_commit_metadata(
            &db,
            param.sink_id,
            epoch1,
            Some(metadata.clone()),
            Some(&schema_change),
        )
        .await
        .unwrap();

        let all_vnode = (0..VirtualNode::COUNT_FOR_TEST).collect_vec();
        let mut builder = BitmapBuilder::zeroed(VirtualNode::COUNT_FOR_TEST);
        for i in all_vnode {
            builder.set(i, true);
        }
        let vnode = builder.finish();

        // Keep the sender alive so that the coordinator keeps waiting for new committed epochs.
        let epoch_sender = Arc::new(tokio::sync::Mutex::new(None));
        let mock_subscriber: SinkCommittedEpochSubscriber = Arc::new(move |_sink_id: SinkId| {
            let (sender, receiver) = unbounded_channel();
            let epoch_sender = epoch_sender.clone();
            async move {
                *epoch_sender.lock().await = Some(sender);
                Ok((epoch1, receiver))
            }
            .boxed()
        });

        let commits = Arc::new(std::sync::Mutex::new(vec![]));
        let (manager, (_join_handle, _stop_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let db = db.clone();
                let commits = commits.clone();
                move |param, new_writer_rx, control_rx, stop_rx| {
                    let db = db.clone();
                    let metadata = metadata.clone();
                    let schema_change = schema_change.clone();
                    let data_commits = commits.clone();
                    let schema_change_commits = commits.clone();
                    tokio::spawn({
                        let subscriber = mock_subscriber.clone();
                        async move {
                            CoordinatorWorker::execute_coordinator(
                                db,
                                param,
                                new_writer_rx,
                                control_rx,
                                stop_rx,
                                MockTwoPhaseCoordinator::new_coordinator(
                                    move |_epoch, _metadata_list, _schema_change| {
                                        Err(SinkError::Coordinator(anyhow!(
                                            "pre_commit should not be called for a recovered pending epoch"
                                        )))
                                    },
                                    move |epoch, commit_metadata| {
                                        assert_eq!(epoch, epoch1);
                                        assert_eq!(commit_metadata, metadata);
                                        data_commits.lock().unwrap().push("data");
                                        Ok(())
                                    },
                                    move |epoch, committed_schema_change| {
                                        assert_eq!(epoch, epoch1);
                                        assert_eq!(committed_schema_change, schema_change);
                                        let mut commits = schema_change_commits.lock().unwrap();
                                        // Fail the first attempt so that a writer started before
                                        // the retry would observe an uncommitted schema change.
                                        if !commits.contains(&"schema_change_failed") {
                                            commits.push("schema_change_failed");
                                            return Err(SinkError::Coordinator(anyhow!(
                                                "injected schema change commit failure"
                                            )));
                                        }
                                        commits.push("schema_change");
                                        Ok(())
                                    },
                                ),
                                subscriber.clone(),
                            )
                            .await
                        }
                    })
                }
            });

        let (_client, log_store_rewind_start_epoch) =
            CoordinatorStreamHandle::new_with_init_stream(param.to_proto(), vnode, |rx| async {
                Ok(tonic::Response::new(
                    manager
                        .handle_new_request(ReceiverStream::new(rx).map(Ok).boxed())
                        .await
                        .unwrap()
                        .boxed(),
                ))
            })
            .await
            .unwrap();

        assert_eq!(log_store_rewind_start_epoch, Some(epoch1));
        assert_eq!(
            *commits.lock().unwrap(),
            vec!["data", "schema_change_failed", "data", "schema_change"]
        );
        let rows = list_rows(&db).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, epoch1 as i64);
        assert_eq!(rows[0].2, "COMMITTED");
    }

    #[tokio::test]
    async fn test_pre_commit_failed() {
        let db = prepare_db_backend().await;

        let param = SinkParam {
            sink_id: SinkId::from(1),
            sink_name: "test".into(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let epoch1 = 233;

        let all_vnode = (0..VirtualNode::COUNT_FOR_TEST).collect_vec();
        let build_bitmap = |indexes: &[usize]| {
            let mut builder = BitmapBuilder::zeroed(VirtualNode::COUNT_FOR_TEST);
            for i in indexes {
                builder.set(*i, true);
            }
            builder.finish()
        };
        let vnode = build_bitmap(&all_vnode);

        let metadata = vec![1u8, 2u8];
        let sender = Arc::new(tokio::sync::Mutex::new(None));
        let mock_subscriber: SinkCommittedEpochSubscriber = {
            let captured_sender = sender.clone();
            Arc::new(move |_sink_id: SinkId| {
                let (sender, receiver) = unbounded_channel();
                let captured_sender = captured_sender.clone();
                async move {
                    let mut guard = captured_sender.lock().await;
                    *guard = Some(sender);
                    Ok((epoch1, receiver))
                }
                .boxed()
            })
        };

        let (manager, (_join_handle, _stop_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let expected_param = param.clone();
                let db = db.clone();
                move |param, new_writer_rx, control_rx, stop_rx| {
                    let expected_param = expected_param.clone();
                    let db = db.clone();
                    tokio::spawn({
                        let subscriber = mock_subscriber.clone();
                        async move {
                            // validate the start request
                            assert_eq!(param, expected_param);
                            CoordinatorWorker::execute_coordinator(
                                db,
                                param.clone(),
                                new_writer_rx,
                                control_rx,
                                stop_rx,
                                MockTwoPhaseCoordinator::new_coordinator(
                                    move |_epoch, _metadata_list, _schema_change| {
                                        Err(SinkError::Coordinator(anyhow!("failed to pre commit")))
                                    },
                                    move |_epoch, _commit_metadata| unreachable!(),
                                    move |_epoch, _schema_change| unreachable!(),
                                ),
                                subscriber.clone(),
                            )
                            .await
                        }
                    })
                }
            });

        let build_client = |vnode| async {
            CoordinatorStreamHandle::new_with_init_stream(param.to_proto(), vnode, |rx| async {
                Ok(tonic::Response::new(
                    manager
                        .handle_new_request(ReceiverStream::new(rx).map(Ok).boxed())
                        .await
                        .unwrap()
                        .boxed(),
                ))
            })
            .await
            .unwrap()
            .0
        };

        let mut client = build_client(vnode).await;

        let aligned_epoch = client.align_initial_epoch(1).await.unwrap();
        assert_eq!(aligned_epoch, 1);

        let commit_result = client
            .commit(
                epoch1,
                SinkMetadata {
                    metadata: Some(Metadata::Serialized(SerializedMetadata {
                        metadata: metadata.clone(),
                    })),
                },
                None,
            )
            .await;
        assert!(commit_result.is_err());

        let rows = list_rows(&db).await;
        assert!(rows.is_empty());
    }

    #[tokio::test]
    async fn test_empty_pre_commit_waiting_on_checkpoint() {
        let db = prepare_db_backend().await;

        let param = SinkParam {
            sink_id: SinkId::from(1),
            sink_name: "test".into(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let epoch0 = 232;
        let epoch1 = 233;

        let all_vnode = (0..VirtualNode::COUNT_FOR_TEST).collect_vec();
        let build_bitmap = |indexes: &[usize]| {
            let mut builder = BitmapBuilder::zeroed(VirtualNode::COUNT_FOR_TEST);
            for i in indexes {
                builder.set(*i, true);
            }
            builder.finish()
        };
        let vnode = build_bitmap(&all_vnode);

        let metadata = vec![1u8, 2u8];

        let sender = Arc::new(tokio::sync::Mutex::new(None));
        let mock_subscriber: SinkCommittedEpochSubscriber = {
            let captured_sender = sender.clone();
            Arc::new(move |_sink_id: SinkId| {
                let (sender, receiver) = unbounded_channel();
                let captured_sender = captured_sender.clone();
                async move {
                    let mut guard = captured_sender.lock().await;
                    *guard = Some(sender);
                    Ok((epoch0, receiver))
                }
                .boxed()
            })
        };

        let (manager, (_join_handle, _stop_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let expected_param = param.clone();
                let db = db.clone();
                move |param, new_writer_rx, control_rx, stop_rx| {
                    let expected_param = expected_param.clone();
                    let db = db.clone();
                    tokio::spawn({
                        let subscriber = mock_subscriber.clone();
                        async move {
                            // validate the start request
                            assert_eq!(param, expected_param);
                            CoordinatorWorker::execute_coordinator(
                                db,
                                param.clone(),
                                new_writer_rx,
                                control_rx,
                                stop_rx,
                                MockTwoPhaseCoordinator::new_coordinator(
                                    move |_epoch, metadata_list, _schema_change| {
                                        assert_eq!(metadata_list.len(), 1);
                                        Ok(None)
                                    },
                                    move |_epoch, _commit_metadata| unreachable!(),
                                    move |_epoch, _schema_change| unreachable!(),
                                ),
                                subscriber.clone(),
                            )
                            .await
                        }
                    })
                }
            });

        let build_client = |vnode| async {
            CoordinatorStreamHandle::new_with_init_stream(param.to_proto(), vnode, |rx| async {
                Ok(tonic::Response::new(
                    manager
                        .handle_new_request(ReceiverStream::new(rx).map(Ok).boxed())
                        .await
                        .unwrap()
                        .boxed(),
                ))
            })
            .await
            .unwrap()
            .0
        };

        let mut client = build_client(vnode).await;

        let aligned_epoch = client.align_initial_epoch(1).await.unwrap();
        assert_eq!(aligned_epoch, 1);

        client
            .commit(
                epoch1,
                SinkMetadata {
                    metadata: Some(Metadata::Serialized(SerializedMetadata {
                        metadata: metadata.clone(),
                    })),
                },
                None,
            )
            .await
            .unwrap();

        {
            let rows = list_rows(&db).await;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1, epoch1 as i64);
            assert_eq!(rows[0].2, "PENDING");
            assert_eq!(rows[0].3, None);

            let guard = sender.lock().await;
            let sender = guard.as_ref().unwrap().clone();
            sender.send(epoch1).unwrap();
        }

        // wait max 5 seconds for the commit to be processed
        for _ in 0..50 {
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
            let rows = list_rows(&db).await;
            if rows[0].2 == "COMMITTED" {
                break;
            }
        }

        {
            let rows = list_rows(&db).await;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1, epoch1 as i64);
            assert_eq!(rows[0].2, "COMMITTED");
            assert_eq!(rows[0].3, None);
        }
    }

    #[tokio::test]
    async fn test_commit_retry_loop() {
        let db = prepare_db_backend().await;

        let param = SinkParam {
            sink_id: SinkId::from(1),
            sink_name: "test".into(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let epoch1 = 233;

        let all_vnode = (0..VirtualNode::COUNT_FOR_TEST).collect_vec();
        let build_bitmap = |indexes: &[usize]| {
            let mut builder = BitmapBuilder::zeroed(VirtualNode::COUNT_FOR_TEST);
            for i in indexes {
                builder.set(*i, true);
            }
            builder.finish()
        };
        let vnode = build_bitmap(&all_vnode);

        let metadata = vec![1u8, 2u8];
        let sender = Arc::new(tokio::sync::Mutex::new(None));
        let mock_subscriber: SinkCommittedEpochSubscriber = {
            let captured_sender = sender.clone();
            Arc::new(move |_sink_id: SinkId| {
                let (sender, receiver) = unbounded_channel();
                let captured_sender = captured_sender.clone();
                async move {
                    let mut guard = captured_sender.lock().await;
                    *guard = Some(sender);
                    Ok((epoch1, receiver))
                }
                .boxed()
            })
        };

        let commit_attempt = Arc::new(AtomicI32::new(0));

        let (manager, (_join_handle, _stop_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let expected_param = param.clone();
                let metadata = metadata.clone();
                let db = db.clone();
                let commit_attempt = commit_attempt.clone();
                move |param, new_writer_rx, control_rx, stop_rx| {
                    let metadata = metadata.clone();
                    let expected_param = expected_param.clone();
                    let db = db.clone();
                    let commit_attempt = commit_attempt.clone();
                    tokio::spawn({
                        let subscriber = mock_subscriber.clone();
                        async move {
                            // validate the start request
                            assert_eq!(param, expected_param);
                            CoordinatorWorker::execute_coordinator(
                                db,
                                param.clone(),
                                new_writer_rx,
                                control_rx,
                                stop_rx,
                                MockTwoPhaseCoordinator::new_coordinator(
                                    move |_epoch, metadata_list, _schema_change| {
                                        let metadata =
                                            Itertools::exactly_one(metadata_list.into_iter())
                                                .unwrap();
                                        Ok(match metadata.metadata {
                                            Some(Metadata::Serialized(SerializedMetadata {
                                                metadata,
                                            })) => Some(metadata),
                                            _ => unreachable!(),
                                        })
                                    },
                                    move |_epoch, commit_metadata| {
                                        assert_eq!(commit_metadata, metadata);
                                        if commit_attempt
                                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                                            < 2
                                        {
                                            Err(SinkError::Coordinator(anyhow!("failed to commit")))
                                        } else {
                                            Ok(())
                                        }
                                    },
                                    move |_epoch, _schema_change| unreachable!(),
                                ),
                                subscriber.clone(),
                            )
                            .await
                        }
                    })
                }
            });

        let build_client = |vnode| async {
            CoordinatorStreamHandle::new_with_init_stream(param.to_proto(), vnode, |rx| async {
                Ok(tonic::Response::new(
                    manager
                        .handle_new_request(ReceiverStream::new(rx).map(Ok).boxed())
                        .await
                        .unwrap()
                        .boxed(),
                ))
            })
            .await
            .unwrap()
            .0
        };

        let mut client = build_client(vnode).await;

        let aligned_epoch = client.align_initial_epoch(1).await.unwrap();
        assert_eq!(aligned_epoch, 1);

        client
            .commit(
                epoch1,
                SinkMetadata {
                    metadata: Some(Metadata::Serialized(SerializedMetadata {
                        metadata: metadata.clone(),
                    })),
                },
                None,
            )
            .await
            .unwrap();

        // wait max 10 seconds for the commit to be processed
        for _ in 0..100 {
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
            let rows = list_rows(&db).await;
            if rows[0].2 == "COMMITTED" {
                break;
            }
        }

        assert_eq!(commit_attempt.load(std::sync::atomic::Ordering::SeqCst), 3);

        {
            let rows = list_rows(&db).await;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1, epoch1 as i64);
            assert_eq!(rows[0].2, "COMMITTED");
        }
    }

    #[tokio::test]
    async fn test_drain_and_stop_commits_pending_epochs() {
        check_drain_target(234).await;
    }

    #[tokio::test]
    async fn test_drain_propagates_worker_error_after_join() {
        check_drain_target(233).await;
    }

    async fn check_drain_target(target_epoch: u64) {
        let db = prepare_db_backend().await;

        let param = SinkParam {
            sink_id: SinkId::from(1),
            sink_name: "test".into(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let epoch1 = 233;
        let epoch2 = 234;

        let vnode = Bitmap::ones(VirtualNode::COUNT_FOR_TEST);
        let committed_epochs = Arc::new(std::sync::Mutex::new(vec![]));
        // Hummock never reports `epoch1` or `epoch2` as committed to the coordinator, so both stay
        // pending until the drain.
        let sender = Arc::new(tokio::sync::Mutex::new(None));
        let mock_subscriber: SinkCommittedEpochSubscriber = {
            let captured_sender = sender.clone();
            Arc::new(move |_sink_id: SinkId| {
                let (sender, receiver) = unbounded_channel();
                let captured_sender = captured_sender.clone();
                async move {
                    *captured_sender.lock().await = Some(sender);
                    Ok((1, receiver))
                }
                .boxed()
            })
        };

        let (manager, (_join_handle, _stop_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let expected_param = param.clone();
                let db = db.clone();
                let committed_epochs = committed_epochs.clone();
                move |param, new_writer_rx, control_rx, stop_rx| {
                    let expected_param = expected_param.clone();
                    let db = db.clone();
                    let committed_epochs = committed_epochs.clone();
                    tokio::spawn({
                        let subscriber = mock_subscriber.clone();
                        async move {
                            assert_eq!(param, expected_param);
                            CoordinatorWorker::execute_coordinator(
                                db,
                                param.clone(),
                                new_writer_rx,
                                control_rx,
                                stop_rx,
                                MockTwoPhaseCoordinator::new_coordinator(
                                    move |epoch, _metadata_list, _schema_change| {
                                        Ok(Some(epoch.to_le_bytes().to_vec()))
                                    },
                                    move |epoch, commit_metadata| {
                                        assert_eq!(commit_metadata, epoch.to_le_bytes().to_vec());
                                        committed_epochs.lock().unwrap().push(epoch);
                                        Ok(())
                                    },
                                    move |_epoch, _schema_change| unreachable!(),
                                ),
                                subscriber.clone(),
                            )
                            .await
                        }
                    })
                }
            });

        let mut client =
            CoordinatorStreamHandle::new_with_init_stream(param.to_proto(), vnode, |rx| async {
                Ok(tonic::Response::new(
                    manager
                        .handle_new_request(ReceiverStream::new(rx).map(Ok).boxed())
                        .await
                        .unwrap()
                        .boxed(),
                ))
            })
            .await
            .unwrap()
            .0;

        assert_eq!(client.align_initial_epoch(1).await.unwrap(), 1);
        for epoch in [epoch1, epoch2] {
            client
                .commit(
                    epoch,
                    SinkMetadata {
                        metadata: Some(Metadata::Serialized(SerializedMetadata {
                            metadata: vec![],
                        })),
                    },
                    None,
                )
                .await
                .unwrap();
        }
        client.stop().await.unwrap();
        assert!(committed_epochs.lock().unwrap().is_empty());

        let result = tokio::time::timeout(
            Duration::from_secs(5),
            manager.drain_and_stop_coordinator(param.sink_id, target_epoch),
        )
        .await
        .expect("drain should not wait for new writers");

        let rows = list_rows(&db).await;
        if target_epoch < epoch2 {
            let error = result.unwrap_err();
            assert!(format!("{error:#}").contains("after the drain target epoch"));
            assert_eq!(*committed_epochs.lock().unwrap(), vec![epoch1]);
            assert!(
                rows.iter()
                    .any(|r| r.1 == epoch2 as i64 && r.2 == "PENDING")
            );
        } else {
            result.unwrap();
            assert_eq!(*committed_epochs.lock().unwrap(), vec![epoch1, epoch2]);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1, epoch2 as i64);
            assert_eq!(rows[0].2, "COMMITTED");
        }
    }

    #[tokio::test]
    async fn test_drain_and_stop_interrupts_waiting_for_writers() {
        let db = prepare_db_backend().await;

        let param = SinkParam {
            sink_id: SinkId::from(1),
            sink_name: "test".into(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        // Only half of the vnodes register, so the coordinator keeps waiting for the other half.
        let mut builder = BitmapBuilder::zeroed(VirtualNode::COUNT_FOR_TEST);
        for i in 0..VirtualNode::COUNT_FOR_TEST / 2 {
            builder.set(i, true);
        }
        let vnode = builder.finish();

        let sender = Arc::new(tokio::sync::Mutex::new(None));
        let mock_subscriber: SinkCommittedEpochSubscriber = {
            let captured_sender = sender.clone();
            Arc::new(move |_sink_id: SinkId| {
                let (sender, receiver) = unbounded_channel();
                let captured_sender = captured_sender.clone();
                async move {
                    *captured_sender.lock().await = Some(sender);
                    Ok((1, receiver))
                }
                .boxed()
            })
        };

        let (manager, (_join_handle, _stop_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let db = db.clone();
                move |param, new_writer_rx, control_rx, stop_rx| {
                    let db = db.clone();
                    tokio::spawn({
                        let subscriber = mock_subscriber.clone();
                        async move {
                            CoordinatorWorker::execute_coordinator(
                                db,
                                param,
                                new_writer_rx,
                                control_rx,
                                stop_rx,
                                MockSinglePhaseCoordinator::new_coordinator(
                                    (),
                                    |_, _, _| unreachable!(),
                                ),
                                subscriber.clone(),
                            )
                            .await
                        }
                    })
                }
            });

        let client = tokio::spawn({
            let manager = manager.clone();
            let param = param.clone();
            async move {
                CoordinatorStreamHandle::new_with_init_stream(param.to_proto(), vnode, |rx| async {
                    Ok(tonic::Response::new(
                        manager
                            .handle_new_request(ReceiverStream::new(rx).map(Ok).boxed())
                            .await
                            .unwrap()
                            .boxed(),
                    ))
                })
                .await
                .map(|_| ())
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!client.is_finished());

        tokio::time::timeout(
            Duration::from_secs(5),
            manager.drain_and_stop_coordinator(param.sink_id, 233),
        )
        .await
        .expect("drain should interrupt the wait for writers")
        .unwrap();

        // The stopped coordinator drops the writer that never started.
        let result = tokio::time::timeout(Duration::from_secs(5), client)
            .await
            .unwrap()
            .unwrap();
        assert!(result.is_err());
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum HangAt {
        Init,
        PreCommit,
        Commit,
        AbandonedDrain,
        TimedOutDrain,
    }

    #[tokio::test]
    async fn test_recovery_interrupts_init() {
        check_hung_operation(HangAt::Init).await;
    }

    #[tokio::test]
    async fn test_recovery_interrupts_pre_commit() {
        check_hung_operation(HangAt::PreCommit).await;
    }

    #[tokio::test]
    async fn test_recovery_replays_commit_after_lost_reply() {
        check_hung_operation(HangAt::Commit).await;
    }

    #[tokio::test]
    async fn test_dropping_drain_caller_preserves_deadline() {
        check_hung_operation(HangAt::AbandonedDrain).await;
    }

    #[tokio::test]
    async fn test_drain_deadline_fails_incomplete_drain() {
        check_hung_operation(HangAt::TimedOutDrain).await;
    }

    async fn check_hung_operation(hang_at: HangAt) {
        type RemoteCommitKey = (u64, Vec<u8>);

        #[derive(Clone)]
        struct HangingCommitCoordinator {
            hang_at: HangAt,
            entered: Arc<Notify>,
            remote_commits: Arc<tokio::sync::Mutex<HashSet<RemoteCommitKey>>>,
            attempts: Arc<AtomicUsize>,
        }

        impl HangingCommitCoordinator {
            async fn hang(&self) -> ! {
                self.entered.notify_one();
                std::future::pending().await
            }
        }

        #[async_trait]
        impl TwoPhaseCommitCoordinator for HangingCommitCoordinator {
            async fn init(&mut self) -> risingwave_connector::sink::Result<()> {
                if self.hang_at == HangAt::Init {
                    self.hang().await;
                }
                Ok(())
            }

            async fn pre_commit(
                &mut self,
                epoch: u64,
                _metadata: Vec<SinkMetadata>,
                _schema_change: Option<PbSinkSchemaChange>,
            ) -> risingwave_connector::sink::Result<Option<Vec<u8>>> {
                if self.hang_at == HangAt::PreCommit {
                    self.hang().await;
                }
                Ok(Some(epoch.to_le_bytes().to_vec()))
            }

            async fn commit_data(
                &mut self,
                epoch: u64,
                commit_metadata: Vec<u8>,
            ) -> risingwave_connector::sink::Result<()> {
                self.attempts.fetch_add(1, Ordering::SeqCst);
                // The remote sink accepts the first write but loses its reply. Replaying
                // the same persisted metadata acknowledges it without another write.
                if self
                    .remote_commits
                    .lock()
                    .await
                    .insert((epoch, commit_metadata))
                {
                    self.hang().await;
                }
                Ok(())
            }

            async fn abort(&mut self, _epoch: u64, _commit_metadata: Vec<u8>) {
                panic!("a lost commit reply must not cause an abort");
            }
        }

        let db = prepare_db_backend().await;
        let param = test_sink_param(SinkId::new(1));
        let epoch = 233;
        let coordinator = HangingCommitCoordinator {
            hang_at,
            entered: Default::default(),
            remote_commits: Default::default(),
            attempts: Default::default(),
        };

        // Keep the epoch pending until the drain, or make it ready for a normal commit.
        let drain = matches!(hang_at, HangAt::AbandonedDrain | HangAt::TimedOutDrain);
        let committed_epoch = if drain { 1 } else { epoch };
        let sender = Arc::new(tokio::sync::Mutex::new(None));
        let mock_subscriber: SinkCommittedEpochSubscriber = {
            let captured_sender = sender.clone();
            Arc::new(move |_sink_id: SinkId| {
                let (sender, receiver) = unbounded_channel();
                let captured_sender = captured_sender.clone();
                async move {
                    *captured_sender.lock().await = Some(sender);
                    Ok((committed_epoch, receiver))
                }
                .boxed()
            })
        };

        let (manager, (_join_handle, _stop_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let db = db.clone();
                let coordinator = coordinator.clone();
                move |param, new_writer_rx, control_rx, stop_rx| {
                    tokio::spawn(CoordinatorWorker::execute_coordinator(
                        db.clone(),
                        param,
                        new_writer_rx,
                        control_rx,
                        stop_rx,
                        SinkCommitCoordinator::TwoPhase(Box::new(coordinator.clone())),
                        mock_subscriber.clone(),
                    ))
                }
            });

        let connect = || {
            CoordinatorStreamHandle::new_with_init_stream(
                param.to_proto(),
                Bitmap::ones(VirtualNode::COUNT_FOR_TEST),
                |rx| async {
                    Ok(tonic::Response::new(
                        manager
                            .handle_new_request(ReceiverStream::new(rx).map(Ok).boxed())
                            .await?
                            .boxed(),
                    ))
                },
            )
        };
        let wait_for_hang = async || {
            tokio::time::timeout(Duration::from_secs(5), coordinator.entered.notified())
                .await
                .expect("worker did not enter the controlled operation");
        };
        let recover = async || {
            // Pause only after the worker reaches the controlled future. SQLite
            // runs on a separate thread and needs real time for its pool timers.
            #[cfg(not(madsim))]
            tokio::time::pause();
            let mut recovery = pin!(manager.start_recovery(RecoveryStart::Global));
            let grace = if hang_at == HangAt::AbandonedDrain {
                // Neither dropping the caller nor starting recovery shortens a drain.
                tokio::time::timeout(super::COORDINATOR_STOP_GRACE, &mut recovery)
                    .await
                    .expect_err("recovery must still be waiting for the drain");
                super::COORDINATOR_DRAIN_GRACE - super::COORDINATOR_STOP_GRACE
            } else {
                super::COORDINATOR_STOP_GRACE
            };
            tokio::time::timeout(grace + Duration::from_secs(1), recovery)
                .await
                .unwrap();
            #[cfg(not(madsim))]
            tokio::time::resume();
        };

        if hang_at == HangAt::Init {
            let mut init = pin!(connect());
            assert!(futures::poll!(&mut init).is_pending());
            wait_for_hang().await;
            recover().await;
            assert!(init.await.is_err());
            return;
        }
        let (mut client, _) = connect().await.unwrap();
        assert_eq!(client.align_initial_epoch(1).await.unwrap(), 1);
        let metadata = SinkMetadata {
            metadata: Some(Metadata::Serialized(SerializedMetadata {
                metadata: vec![],
            })),
        };
        if hang_at == HangAt::PreCommit {
            let mut commit = pin!(client.commit(epoch, metadata, None));
            assert!(futures::poll!(&mut commit).is_pending());
            wait_for_hang().await;
            recover().await;
            assert!(commit.await.is_err());
            assert!(list_rows(&db).await.is_empty());
            return;
        }
        client.commit(epoch, metadata, None).await.unwrap();
        if drain {
            client.stop().await.unwrap();
            let mut request = Box::pin(manager.drain_and_stop_coordinator(param.sink_id, epoch));
            assert!(futures::poll!(&mut request).is_pending());
            wait_for_hang().await;
            if hang_at == HangAt::AbandonedDrain {
                drop(request);
                recover().await;
            } else {
                // An active drain has its own deadline even without a recovery request.
                #[cfg(not(madsim))]
                tokio::time::pause();
                tokio::time::timeout(
                    super::COORDINATOR_DRAIN_GRACE + Duration::from_secs(1),
                    &mut request,
                )
                .await
                .unwrap()
                .unwrap_err();
                #[cfg(not(madsim))]
                tokio::time::resume();
                recover().await;
            }
        } else {
            wait_for_hang().await;
            recover().await;
        }
        let rows = list_rows(&db).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, epoch as i64);
        assert_eq!(rows[0].2, "PENDING");
        assert_eq!(rows[0].3, Some(epoch.to_le_bytes().to_vec()));

        manager
            .recovery_succeeded(RecoverySucceeded::Global {
                failed_databases: HashMap::new(),
            })
            .await;
        let (client, rewind_epoch) = connect().await.unwrap();
        assert_eq!(rewind_epoch, Some(epoch));
        client.stop().await.unwrap();
        manager
            .drain_and_stop_coordinator(param.sink_id, epoch)
            .await
            .unwrap();
        assert_eq!(list_rows(&db).await[0].2, "COMMITTED");
        assert_eq!(coordinator.attempts.load(Ordering::SeqCst), 2);
        assert_eq!(coordinator.remote_commits.lock().await.len(), 1);
    }

    #[tokio::test]
    async fn test_aborted() {
        let db = prepare_db_backend().await;

        let param = SinkParam {
            sink_id: SinkId::from(1),
            sink_name: "test".into(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let epoch0 = 232;
        let epoch1 = 233;

        let all_vnode = (0..VirtualNode::COUNT_FOR_TEST).collect_vec();
        let build_bitmap = |indexes: &[usize]| {
            let mut builder = BitmapBuilder::zeroed(VirtualNode::COUNT_FOR_TEST);
            for i in indexes {
                builder.set(*i, true);
            }
            builder.finish()
        };
        let vnode = build_bitmap(&all_vnode);

        let metadata = vec![1u8, 2u8];

        let sender = Arc::new(tokio::sync::Mutex::new(None));
        let mock_subscriber: SinkCommittedEpochSubscriber = {
            let captured_sender = sender.clone();
            Arc::new(move |_sink_id: SinkId| {
                let (sender, receiver) = unbounded_channel();
                let captured_sender = captured_sender.clone();
                async move {
                    let mut guard = captured_sender.lock().await;
                    *guard = Some(sender);
                    Ok((epoch0, receiver))
                }
                .boxed()
            })
        };

        let (manager, (_join_handle, _stop_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let expected_param = param.clone();
                let metadata = metadata.clone();
                let db = db.clone();
                move |param, new_writer_rx, control_rx, stop_rx| {
                    let metadata = metadata.clone();
                    let expected_param = expected_param.clone();
                    let db = db.clone();
                    tokio::spawn({
                        let subscriber = mock_subscriber.clone();
                        async move {
                            // validate the start request
                            assert_eq!(param, expected_param);
                            CoordinatorWorker::execute_coordinator(
                                db,
                                param.clone(),
                                new_writer_rx,
                                control_rx,
                                stop_rx,
                                MockTwoPhaseCoordinator::new_coordinator(
                                    move |_epoch, metadata_list, _schema_change| {
                                        let metadata =
                                            Itertools::exactly_one(metadata_list.into_iter())
                                                .unwrap();
                                        Ok(match metadata.metadata {
                                            Some(Metadata::Serialized(SerializedMetadata {
                                                metadata,
                                            })) => Some(metadata),
                                            _ => unreachable!(),
                                        })
                                    },
                                    move |_epoch, commit_metadata| {
                                        assert_eq!(commit_metadata, metadata);
                                        Ok(())
                                    },
                                    move |_epoch, _schema_change| unreachable!(),
                                ),
                                subscriber.clone(),
                            )
                            .await
                        }
                    })
                }
            });

        let build_client = |vnode| async {
            CoordinatorStreamHandle::new_with_init_stream(param.to_proto(), vnode, |rx| async {
                Ok(tonic::Response::new(
                    manager
                        .handle_new_request(ReceiverStream::new(rx).map(Ok).boxed())
                        .await
                        .unwrap()
                        .boxed(),
                ))
            })
            .await
            .unwrap()
            .0
        };

        let mut client = build_client(vnode.clone()).await;

        let aligned_epoch = client.align_initial_epoch(1).await.unwrap();
        assert_eq!(aligned_epoch, 1);

        client
            .commit(
                epoch1,
                SinkMetadata {
                    metadata: Some(Metadata::Serialized(SerializedMetadata {
                        metadata: metadata.clone(),
                    })),
                },
                None,
            )
            .await
            .unwrap();

        manager
            .stop_sink_coordinators_for_jobs(vec![JobId::from(1)])
            .await;

        {
            let rows = list_rows(&db).await;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1, epoch1 as i64);
            assert_eq!(rows[0].2, "PENDING");

            set_epoch_aborted(&db, SinkId::from(1), epoch1).await;
            let rows = list_rows(&db).await;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1, epoch1 as i64);
            assert_eq!(rows[0].2, "ABORTED");
        }

        let mut client = build_client(vnode).await;

        let aligned_epoch = client.align_initial_epoch(1).await.unwrap();
        assert_eq!(aligned_epoch, 1);

        {
            let rows = list_rows(&db).await;
            assert!(rows.is_empty());
        }
    }

    #[tokio::test]
    async fn test_flush_when_reschedule() {
        let db = prepare_db_backend().await;

        let param = SinkParam {
            sink_id: SinkId::from(1),
            sink_name: "test".into(),
            properties: Default::default(),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let epoch0 = 232;
        let epoch1 = 233;

        let all_vnode = (0..VirtualNode::COUNT_FOR_TEST).collect_vec();
        let build_bitmap = |indexes: &[usize]| {
            let mut builder = BitmapBuilder::zeroed(VirtualNode::COUNT_FOR_TEST);
            for i in indexes {
                builder.set(*i, true);
            }
            builder.finish()
        };
        let vnode = build_bitmap(&all_vnode);

        let metadata = vec![1u8, 2u8];
        let schema_change = PbSinkSchemaChange {
            original_schema: vec![PbField {
                data_type: Some(PbDataType {
                    type_name: PbTypeName::Int32 as i32,
                    ..Default::default()
                }),
                name: "col_v1".into(),
            }],
            op: Some(SinkSchemachangeOp::AddColumns(PbSinkAddColumnsOp {
                fields: vec![PbField {
                    data_type: Some(PbDataType {
                        type_name: PbTypeName::Varchar as i32,
                        ..Default::default()
                    }),
                    name: "new_col".into(),
                }],
            })),
        };

        let sender = Arc::new(tokio::sync::Mutex::new(None));
        let mock_subscriber: SinkCommittedEpochSubscriber = {
            let captured_sender = sender.clone();
            Arc::new(move |_sink_id: SinkId| {
                let (sender, receiver) = unbounded_channel();
                let captured_sender = captured_sender.clone();
                async move {
                    let mut guard = captured_sender.lock().await;
                    *guard = Some(sender);
                    Ok((epoch0, receiver))
                }
                .boxed()
            })
        };

        let (manager, (_join_handle, _stop_tx)) =
            SinkCoordinatorManager::start_worker_with_spawn_worker({
                let expected_param = param.clone();
                let metadata = metadata.clone();
                let schema_change = schema_change.clone();
                let db = db.clone();
                move |param, new_writer_rx, control_rx, stop_rx| {
                    let metadata = metadata.clone();
                    let schema_change_for_pre_commit = schema_change.clone();
                    let schema_change_for_commit = schema_change.clone();
                    let expected_param = expected_param.clone();
                    let db = db.clone();
                    tokio::spawn({
                        let subscriber = mock_subscriber.clone();
                        async move {
                            assert_eq!(param, expected_param);
                            CoordinatorWorker::execute_coordinator(
                                db,
                                param.clone(),
                                new_writer_rx,
                                control_rx,
                                stop_rx,
                                MockTwoPhaseCoordinator::new_coordinator(
                                    move |_epoch, metadata_list, schema_change| {
                                        assert_eq!(
                                            schema_change,
                                            Some(schema_change_for_pre_commit.clone())
                                        );
                                        let metadata =
                                            Itertools::exactly_one(metadata_list.into_iter())
                                                .unwrap();
                                        Ok(match metadata.metadata {
                                            Some(Metadata::Serialized(SerializedMetadata {
                                                metadata,
                                            })) => Some(metadata),
                                            _ => unreachable!(),
                                        })
                                    },
                                    move |_epoch, commit_metadata| {
                                        assert_eq!(commit_metadata, metadata);
                                        Ok(())
                                    },
                                    move |_epoch, schema_change| {
                                        assert_eq!(schema_change, schema_change_for_commit.clone());
                                        Ok(())
                                    },
                                ),
                                subscriber.clone(),
                            )
                            .await
                        }
                    })
                }
            });

        let build_client = |vnode| async {
            CoordinatorStreamHandle::new_with_init_stream(param.to_proto(), vnode, |rx| async {
                Ok(tonic::Response::new(
                    manager
                        .handle_new_request(ReceiverStream::new(rx).map(Ok).boxed())
                        .await
                        .unwrap()
                        .boxed(),
                ))
            })
            .await
        };

        let (mut client1, _) = build_client(vnode.clone()).await.unwrap();

        let aligned_epoch = client1.align_initial_epoch(1).await.unwrap();
        assert_eq!(aligned_epoch, 1);

        client1
            .commit(
                epoch1,
                SinkMetadata {
                    metadata: Some(Metadata::Serialized(SerializedMetadata {
                        metadata: metadata.clone(),
                    })),
                },
                Some(schema_change.clone()),
            )
            .await
            .unwrap();

        {
            let rows = list_rows(&db).await;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1, epoch1 as i64);
            assert_eq!(rows[0].2, "PENDING");
            assert_eq!(rows[0].4, Some(schema_change.clone()));
        }

        let mut build_client2_future = pin!(build_client(vnode.clone()));
        assert!(
            poll_fn(|cx| Poll::Ready(build_client2_future.as_mut().poll(cx)))
                .await
                .is_pending()
        );

        client1.stop().await.unwrap();

        assert!(
            poll_fn(|cx| Poll::Ready(build_client2_future.as_mut().poll(cx)))
                .await
                .is_pending()
        );

        {
            let guard = sender.lock().await;
            let sender = guard.as_ref().unwrap().clone();
            sender.send(epoch1).unwrap();
        }

        let (_, init_epoch) = build_client2_future.await.unwrap();
        assert_eq!(init_epoch, Some(epoch1));

        {
            let rows = list_rows(&db).await;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1, epoch1 as i64);
            assert_eq!(rows[0].2, "COMMITTED");
            assert_eq!(rows[0].4, Some(schema_change.clone()));
        }
    }
}
