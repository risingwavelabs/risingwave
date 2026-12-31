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

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt::Debug;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::LazyLock;
use std::task::Poll;
use std::time::{Duration, Instant};

use anyhow::anyhow;
use await_tree::InstrumentAwait;
use futures::future::{Either, pending, select};
use futures::pin_mut;
use itertools::Itertools;
use risingwave_common::bail;
use risingwave_common::bitmap::Bitmap;
use risingwave_common::catalog::{Field, FieldLike, Schema};
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_common::util::retry::exponential_backoff;
use risingwave_connector::connector_common::IcebergSinkCompactionUpdate;
use risingwave_connector::dispatch_sink;
use risingwave_connector::sink::catalog::SinkId;
use risingwave_connector::sink::{
    Sink, SinkCommitCoordinator, SinkCommittedEpochSubscriber, SinkError, SinkParam, build_sink,
};
use risingwave_meta_model::pending_sink_state::SinkState;
use risingwave_pb::connector_service::{SinkMetadata, coordinate_request};
use risingwave_pb::stream_plan::PbSinkSchemaChange;
use rw_futures_util::pending_on_none;
use sea_orm::DatabaseConnection;
use thiserror_ext::AsReport;
use tokio::select;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::sync::{Semaphore, oneshot};
use tokio::time::sleep;
use tokio_retry::strategy::jitter;
use tonic::Status;
use tracing::{error, warn};

use crate::manager::exactly_once_util::{
    clean_aborted_records, commit_and_prune_epoch, list_sink_states_ordered_by_epoch,
    persist_pre_commit_metadata,
};
use crate::manager::sink_coordination::handle::SinkWriterCoordinationHandle;

// Keep coordinator initialization below the default MetaStore pool size (10), leaving
// connections available for recovery and other Meta services.
const MAX_CONCURRENT_COORDINATOR_INITIALIZATIONS: usize = 8;
static COORDINATOR_INIT_SEMAPHORE: LazyLock<Semaphore> =
    LazyLock::new(|| Semaphore::new(MAX_CONCURRENT_COORDINATOR_INITIALIZATIONS));

async fn run_future_with_periodic_fn<F: Future>(
    future: F,
    interval: Duration,
    mut f: impl FnMut(),
) -> F::Output {
    pin_mut!(future);
    loop {
        match select(&mut future, pin!(sleep(interval))).await {
            Either::Left((output, _)) => {
                break output;
            }
            Either::Right(_) => f(),
        }
    }
}

type HandleId = usize;
type CommitRequest = (SinkMetadata, Option<PbSinkSchemaChange>);

/// Requests handled between commits; terminal stop requests keep their separate channel.
pub(crate) enum CoordinatorRequest {
    CheckSchemaChange {
        schema_change: PbSinkSchemaChange,
        reply_tx: oneshot::Sender<anyhow::Result<()>>,
    },
}

impl CoordinatorRequest {
    pub(super) fn reject(self, error: anyhow::Error) {
        match self {
            Self::CheckSchemaChange { reply_tx, .. } => {
                let _ = reply_tx.send(Err(error));
            }
        }
    }
}

/// Terminal request that stops a coordinator worker.
///
/// It is sent on its own oneshot channel and observed only in
/// `CoordinationHandleManager::next_event`, alongside the writer events. Every wait of the
/// coordination loop goes through that method, including the nested waits for writers to align
/// during initialization or rescaling, so the request interrupts all of them. Initialization,
/// external commits and metadata updates in progress finish before the request is observed.
pub(super) enum CoordinatorStopRequest {
    /// Stop the worker. Uncommitted epochs stay in `pending_sink_state` for recovery.
    Stop,
    /// Commit every pending epoch of the sink, which must not exceed `target_epoch`, then stop.
    ///
    /// Used for the old sink of `REPLACE SINK` after the cutover barrier has been committed to
    /// Hummock. If `reply_tx` is dropped before the drain finishes, the worker abandons the drain and
    /// stops.
    DrainAndStop {
        target_epoch: u64,
        reply_tx: oneshot::Sender<anyhow::Result<()>>,
    },
}

/// Error of the coordination loop.
///
/// `Stop` is not a failure. It carries the terminal request observed by the handle manager, which
/// propagates through `?` like the failures, and only `execute_coordinator` tells them apart.
enum CoordinationError {
    Internal(anyhow::Error),
    Sink(SinkError),
    Stop(CoordinatorStopRequest),
}

type CoordinationResult<T> = Result<T, CoordinationError>;

impl From<anyhow::Error> for CoordinationError {
    fn from(e: anyhow::Error) -> Self {
        Self::Internal(e)
    }
}

impl From<SinkError> for CoordinationError {
    fn from(e: SinkError) -> Self {
        Self::Sink(e)
    }
}

impl From<CoordinatorStopRequest> for CoordinationError {
    fn from(request: CoordinatorStopRequest) -> Self {
        Self::Stop(request)
    }
}

#[derive(Default)]
struct AligningRequests<R> {
    requests: Vec<R>,
    handle_ids: HashSet<HandleId>,
    committed_bitmap: Option<Bitmap>, // lazy-initialized on first request
}

impl<R> AligningRequests<R> {
    fn add_new_request(
        &mut self,
        handle_id: HandleId,
        request: R,
        vnode_bitmap: &Bitmap,
    ) -> anyhow::Result<()>
    where
        R: Debug,
    {
        let committed_bitmap = self
            .committed_bitmap
            .get_or_insert_with(|| Bitmap::zeros(vnode_bitmap.len()));
        assert_eq!(committed_bitmap.len(), vnode_bitmap.len());

        let check_bitmap = (&*committed_bitmap) & vnode_bitmap;
        if check_bitmap.count_ones() > 0 {
            return Err(anyhow!(
                "duplicate vnode {:?}. request vnode: {:?}, prev vnode: {:?}. pending request: {:?}, request: {:?}",
                check_bitmap.iter_ones().collect_vec(),
                vnode_bitmap,
                committed_bitmap,
                self.requests,
                request
            ));
        }
        *committed_bitmap |= vnode_bitmap;
        self.requests.push(request);
        assert!(self.handle_ids.insert(handle_id));
        Ok(())
    }

    fn aligned(&self) -> bool {
        self.committed_bitmap.as_ref().is_some_and(|b| b.all())
    }
}

type RetryBackoffFuture = std::pin::Pin<Box<tokio::time::Sleep>>;
type RetryBackoffStrategy = impl Iterator<Item = RetryBackoffFuture> + Send + 'static;

struct TwoPhaseCommitHandler {
    db: DatabaseConnection,
    sink_id: SinkId,
    curr_hummock_committed_epoch: u64,
    job_committed_epoch_rx: UnboundedReceiver<u64>,
    last_committed_epoch: Option<u64>,
    pending_epochs: VecDeque<(u64, Option<Vec<u8>>, Option<PbSinkSchemaChange>)>,
    prepared_epochs: VecDeque<(u64, Option<Vec<u8>>, Option<PbSinkSchemaChange>)>,
    backoff_state: Option<(RetryBackoffFuture, RetryBackoffStrategy)>,
}

impl TwoPhaseCommitHandler {
    fn new(
        db: DatabaseConnection,
        sink_id: SinkId,
        initial_hummock_committed_epoch: u64,
        job_committed_epoch_rx: UnboundedReceiver<u64>,
        last_committed_epoch: Option<u64>,
    ) -> Self {
        Self {
            db,
            sink_id,
            curr_hummock_committed_epoch: initial_hummock_committed_epoch,
            job_committed_epoch_rx,
            last_committed_epoch,
            pending_epochs: VecDeque::new(),
            prepared_epochs: VecDeque::new(),
            backoff_state: None,
        }
    }

    #[define_opaque(RetryBackoffStrategy)]
    fn get_retry_backoff_strategy() -> RetryBackoffStrategy {
        exponential_backoff(Duration::from_millis(10), 10, Duration::from_secs(60))
            .map(jitter)
            .map(|delay| Box::pin(tokio::time::sleep(delay)))
    }

    async fn next_to_commit(
        &mut self,
    ) -> anyhow::Result<(u64, Option<Vec<u8>>, Option<PbSinkSchemaChange>)> {
        loop {
            let wait_backoff = async {
                if self.prepared_epochs.is_empty() {
                    pending::<()>().await;
                } else if let Some((backoff_fut, _)) = &mut self.backoff_state {
                    backoff_fut.await;
                }
            };

            select! {
                _ = wait_backoff => {
                    let item = self.prepared_epochs.front().cloned().expect("non-empty");
                    return Ok(item);
                }

                recv_epoch = self.job_committed_epoch_rx.recv() => {
                    let Some(recv_epoch) = recv_epoch else {
                        return Err(anyhow!(
                            "Hummock committed epoch sender closed unexpectedly"
                        ));
                    };
                    self.curr_hummock_committed_epoch = recv_epoch;
                    while let Some((epoch, metadata, schema_change)) = self.pending_epochs.pop_front_if(|(epoch, _, _)| *epoch <= recv_epoch) {
                        if let Some((last_epoch, _, _)) = self.prepared_epochs.back() {
                            assert!(epoch > *last_epoch, "prepared epochs must be in increasing order");
                        }
                        self.prepared_epochs.push_back((epoch, metadata, schema_change));
                    }
                }
            }
        }
    }

    fn push_new_item(
        &mut self,
        epoch: u64,
        metadata: Option<Vec<u8>>,
        schema_change: Option<PbSinkSchemaChange>,
    ) {
        if epoch > self.curr_hummock_committed_epoch {
            if let Some((last_epoch, _, _)) = self.pending_epochs.back() {
                assert!(
                    epoch > *last_epoch,
                    "pending epochs must be in increasing order"
                );
            }
            self.pending_epochs
                .push_back((epoch, metadata, schema_change));
        } else {
            assert!(self.pending_epochs.is_empty());
            if let Some((last_epoch, _, _)) = self.prepared_epochs.back() {
                assert!(
                    epoch > *last_epoch,
                    "prepared epochs must be in increasing order"
                );
            }
            self.prepared_epochs
                .push_back((epoch, metadata, schema_change));
        }
    }

    async fn ack_committed(&mut self, epoch: u64) -> anyhow::Result<()> {
        self.backoff_state = None;
        let (last_epoch, _, _) = self.prepared_epochs.pop_front().expect("non-empty");
        assert_eq!(last_epoch, epoch);

        commit_and_prune_epoch(&self.db, self.sink_id, epoch, self.last_committed_epoch).await?;
        self.last_committed_epoch = Some(epoch);
        Ok(())
    }

    fn failed_committed(&mut self, epoch: u64, err: SinkError) {
        assert_eq!(self.prepared_epochs.front().expect("non-empty").0, epoch,);
        if let Some((prev_fut, strategy)) = &mut self.backoff_state {
            let new_fut = strategy.next().expect("infinite");
            *prev_fut = new_fut;
        } else {
            let mut strategy = Self::get_retry_backoff_strategy();
            let backoff_fut = strategy.next().expect("infinite");
            self.backoff_state = Some((backoff_fut, strategy));
        }
        tracing::error!(
            error = %err.as_report(),
            %self.sink_id,
            "failed to commit epoch {}, Retrying after backoff",
            epoch,
        );
    }

    fn is_empty(&self) -> bool {
        self.pending_epochs.is_empty() && self.prepared_epochs.is_empty()
    }

    /// Whether there exists an uncommitted schema change.
    ///
    /// Per current design, if a `schema_change` exists, it should be attached to the latest
    /// uncommitted item across `pending_epochs` and `prepared_epochs`.
    fn has_uncommitted_schema_change(&self) -> bool {
        if let Some((_, _, schema_change)) = self.pending_epochs.back() {
            schema_change.is_some()
        } else if let Some((_, _, schema_change)) = self.prepared_epochs.back() {
            schema_change.is_some()
        } else {
            false
        }
    }
}

struct CoordinationHandleManager {
    sink_id: SinkId,
    schema: Schema,
    writer_handles: HashMap<HandleId, SinkWriterCoordinationHandle>,
    next_handle_id: HandleId,
    new_writer_rx: UnboundedReceiver<SinkWriterCoordinationHandle>,
    /// Receiver of the terminal stop request. It is polled only in `next_event` and never again
    /// once the request is observed, because the request ends the coordination loop.
    stop_rx: oneshot::Receiver<CoordinatorStopRequest>,
}

// Field equality ignores names, but the sink maps columns by name and position.
fn matches_sink_schema(schema: &Schema, other: &[impl FieldLike]) -> bool {
    schema.len() == other.len()
        && schema
            .fields()
            .iter()
            .zip_eq_fast(other)
            .all(|(field, other)| {
                field.name == other.name() && &field.data_type == other.data_type()
            })
}

impl CoordinationHandleManager {
    fn start(
        &mut self,
        log_store_rewind_start_epoch: Option<u64>,
        handle_ids: impl IntoIterator<Item = HandleId>,
    ) -> anyhow::Result<()> {
        let mut schema: Option<Schema> = None;
        for handle_id in handle_ids {
            let handle = self
                .writer_handles
                .get_mut(&handle_id)
                .ok_or_else(|| anyhow!("failed to find handle {} to start", handle_id))?;
            let param = handle.param();
            if param.sink_id != self.sink_id {
                bail!("aligned writers belong to a different sink");
            }
            // Resolved properties such as secret file paths can differ across workers.
            if let Some(schema) = &schema {
                if !matches_sink_schema(schema, &param.columns) {
                    bail!("aligned sink writers have different schemas");
                }
            } else {
                schema = Some(param.schema());
            }

            handle.start(log_store_rewind_start_epoch).map_err(|_| {
                anyhow!(
                    "failed to start {:?} for handle {}",
                    log_store_rewind_start_epoch,
                    handle_id
                )
            })?;
        }
        // Adopt the new schema only after all aligned writers have started successfully.
        if let Some(schema) = schema {
            self.schema = schema;
        }
        Ok(())
    }

    fn ack_aligned_initial_epoch(&mut self, aligned_initial_epoch: u64) -> anyhow::Result<()> {
        for (handle_id, handle) in &mut self.writer_handles {
            handle
                .ack_aligned_initial_epoch(aligned_initial_epoch)
                .map_err(|_| {
                    anyhow!(
                        "failed to ack aligned initial epoch {:?} for handle {}",
                        aligned_initial_epoch,
                        handle_id
                    )
                })?;
        }
        Ok(())
    }

    fn ack_commit(
        &mut self,
        epoch: u64,
        committed_epoch: u64,
        handle_ids: impl IntoIterator<Item = HandleId>,
    ) -> anyhow::Result<()> {
        for handle_id in handle_ids {
            let handle = self.writer_handles.get_mut(&handle_id).ok_or_else(|| {
                anyhow!(
                    "failed to find handle {} when acknowledging the commit for epoch {}",
                    handle_id,
                    epoch
                )
            })?;
            handle.ack_commit(epoch, committed_epoch).map_err(|_| {
                anyhow!(
                    "failed to acknowledge the commit for epoch {} on handle {}",
                    epoch,
                    handle_id
                )
            })?;
        }
        Ok(())
    }

    async fn next_request_inner(
        writer_handles: &mut HashMap<HandleId, SinkWriterCoordinationHandle>,
    ) -> anyhow::Result<(HandleId, coordinate_request::Msg)> {
        poll_fn(|cx| {
            for (handle_id, handle) in writer_handles.iter_mut() {
                if let Poll::Ready(result) = handle.poll_next_request(cx) {
                    return Poll::Ready(result.map(|request| (*handle_id, request)));
                }
            }
            Poll::Pending
        })
        .await
    }
}

enum CoordinationHandleManagerEvent {
    NewHandle,
    UpdateVnodeBitmap,
    Stop,
    CommitRequest {
        epoch: u64,
        metadata: SinkMetadata,
        schema_change: Option<PbSinkSchemaChange>,
    },
    AlignInitialEpoch(u64),
}

impl CoordinationHandleManagerEvent {
    fn name(&self) -> &'static str {
        match self {
            CoordinationHandleManagerEvent::NewHandle => "NewHandle",
            CoordinationHandleManagerEvent::UpdateVnodeBitmap => "UpdateVnodeBitmap",
            CoordinationHandleManagerEvent::Stop => "Stop",
            CoordinationHandleManagerEvent::CommitRequest { .. } => "CommitRequest",
            CoordinationHandleManagerEvent::AlignInitialEpoch(_) => "AlignInitialEpoch",
        }
    }
}

impl CoordinationHandleManager {
    async fn next_event(
        &mut self,
    ) -> CoordinationResult<(HandleId, CoordinationHandleManagerEvent)> {
        select! {
            // The manager dropping the sender without a request also means stop.
            stop_request = &mut self.stop_rx => {
                Err(stop_request.unwrap_or(CoordinatorStopRequest::Stop).into())
            }
            handle = self.new_writer_rx.recv() => {
                let handle = handle.ok_or_else(|| anyhow!("end of writer request stream"))?;
                let handle_id = self.next_handle_id;
                self.next_handle_id += 1;
                self.writer_handles.insert(handle_id, handle);
                Ok((handle_id, CoordinationHandleManagerEvent::NewHandle))
            }
            result = Self::next_request_inner(&mut self.writer_handles) => {
                let (handle_id, request) = result?;
                let event = match request {
                    coordinate_request::Msg::CommitRequest(request) => {
                        CoordinationHandleManagerEvent::CommitRequest {
                            epoch: request.epoch,
                            metadata: request.metadata.ok_or_else(|| anyhow!("empty sink metadata"))?,
                            schema_change: request.schema_change,
                        }
                    }
                    coordinate_request::Msg::AlignInitialEpochRequest(epoch) => {
                        CoordinationHandleManagerEvent::AlignInitialEpoch(epoch)
                    }
                    coordinate_request::Msg::UpdateVnodeRequest(_) => {
                        CoordinationHandleManagerEvent::UpdateVnodeBitmap
                    }
                    coordinate_request::Msg::Stop(_) => {
                        CoordinationHandleManagerEvent::Stop
                    }
                    coordinate_request::Msg::StartRequest(_) => {
                        unreachable!("should have been handled");
                    }
                };
                Ok((handle_id, event))
            }
        }
    }

    fn vnode_bitmap(&self, handle_id: HandleId) -> &Bitmap {
        self.writer_handles[&handle_id].vnode_bitmap()
    }

    fn stop_handle(&mut self, handle_id: HandleId) -> anyhow::Result<()> {
        self.writer_handles
            .remove(&handle_id)
            .expect("should exist")
            .stop()
    }

    async fn wait_init_handles(&mut self) -> CoordinationResult<HashSet<HandleId>> {
        assert!(self.writer_handles.is_empty());
        let mut init_requests = AligningRequests::default();
        while !init_requests.aligned() {
            let (handle_id, event) = self.next_event().await?;
            let unexpected_event = match event {
                CoordinationHandleManagerEvent::NewHandle => {
                    init_requests.add_new_request(handle_id, (), self.vnode_bitmap(handle_id))?;
                    continue;
                }
                event => event.name(),
            };
            return Err(anyhow!(
                "expect new handle during init, but got {}",
                unexpected_event
            )
            .into());
        }
        Ok(init_requests.handle_ids)
    }

    async fn alter_parallelisms(
        &mut self,
        altered_handles: impl Iterator<Item = HandleId>,
    ) -> CoordinationResult<HashSet<HandleId>> {
        let mut requests = AligningRequests::default();
        for handle_id in altered_handles {
            requests.add_new_request(handle_id, (), self.vnode_bitmap(handle_id))?;
        }
        let mut remaining_handles: HashSet<_> = self
            .writer_handles
            .keys()
            .filter(|handle_id| !requests.handle_ids.contains(handle_id))
            .cloned()
            .collect();
        while !remaining_handles.is_empty() || !requests.aligned() {
            let (handle_id, event) = self.next_event().await?;
            match event {
                CoordinationHandleManagerEvent::NewHandle => {
                    requests.add_new_request(handle_id, (), self.vnode_bitmap(handle_id))?;
                }
                CoordinationHandleManagerEvent::UpdateVnodeBitmap => {
                    assert!(remaining_handles.remove(&handle_id));
                    requests.add_new_request(handle_id, (), self.vnode_bitmap(handle_id))?;
                }
                CoordinationHandleManagerEvent::Stop => {
                    assert!(remaining_handles.remove(&handle_id));
                    self.stop_handle(handle_id)?;
                }
                CoordinationHandleManagerEvent::CommitRequest { epoch, .. } => {
                    bail!(
                        "receive commit request on epoch {} from handle {} during alter parallelism",
                        epoch,
                        handle_id
                    );
                }
                CoordinationHandleManagerEvent::AlignInitialEpoch(epoch) => {
                    bail!(
                        "receive AlignInitialEpoch on epoch {} from handle {} during alter parallelism",
                        epoch,
                        handle_id
                    );
                }
            }
        }
        Ok(requests.handle_ids)
    }
}

/// Represents the coordinator worker's state machine for handling schema changes.
///
/// - `Running`: Normal operation, handles can be started immediately
/// - `WaitingForFlushed`: Waiting for all pending two-phase commits to complete before starting new handles. This
///   ensures new sink executors load the correct schema.
enum CoordinatorWorkerState {
    Running,
    WaitingForFlushed(HashSet<HandleId>),
}

pub struct CoordinatorWorker {
    handle_manager: CoordinationHandleManager,
    control_rx: UnboundedReceiver<CoordinatorRequest>,
    /// Last epoch whose commit has been acknowledged to sink writers.
    ///
    /// On recovery, pending sink states are treated as already acknowledged to writers, so this is
    /// initialized to the latest pending epoch if any. Otherwise, it starts from the latest
    /// committed epoch persisted in `pending_sink_state`.
    last_writer_acked_epoch: Option<u64>,
    curr_state: CoordinatorWorkerState,
}

enum CoordinatorWorkerEvent {
    Request(CoordinatorRequest),
    HandleManagerEvent(HandleId, CoordinationHandleManagerEvent),
    ReadyToCommit(u64, Option<Vec<u8>>, Option<PbSinkSchemaChange>),
}

impl CoordinatorWorker {
    pub async fn run(
        param: SinkParam,
        new_writer_rx: UnboundedReceiver<SinkWriterCoordinationHandle>,
        control_rx: UnboundedReceiver<CoordinatorRequest>,
        stop_rx: oneshot::Receiver<CoordinatorStopRequest>,
        db: DatabaseConnection,
        subscriber: SinkCommittedEpochSubscriber,
        iceberg_compact_stat_sender: UnboundedSender<IcebergSinkCompactionUpdate>,
    ) {
        let sink = match build_sink(param.clone()) {
            Ok(sink) => sink,
            Err(e) => {
                error!(
                    error = %e.as_report(),
                    "unable to build sink with param {:?}",
                    param
                );
                return;
            }
        };

        dispatch_sink!(sink, sink, {
            let coordinator =
                match Box::pin(sink.new_coordinator(Some(iceberg_compact_stat_sender))).await {
                    Ok(coordinator) => coordinator,
                    Err(e) => {
                        error!(
                            error = %e.as_report(),
                            "unable to build coordinator with param {:?}",
                            param
                        );
                        return;
                    }
                };
            Self::execute_coordinator(
                db,
                param,
                new_writer_rx,
                control_rx,
                stop_rx,
                coordinator,
                subscriber,
            )
            .await
        });
    }

    pub async fn execute_coordinator(
        db: DatabaseConnection,
        param: SinkParam,
        new_writer_rx: UnboundedReceiver<SinkWriterCoordinationHandle>,
        control_rx: UnboundedReceiver<CoordinatorRequest>,
        stop_rx: oneshot::Receiver<CoordinatorStopRequest>,
        mut coordinator: SinkCommitCoordinator,
        subscriber: SinkCommittedEpochSubscriber,
    ) {
        let mut worker = CoordinatorWorker {
            control_rx,
            handle_manager: CoordinationHandleManager {
                sink_id: param.sink_id,
                schema: param.schema(),
                writer_handles: HashMap::new(),
                next_handle_id: 0,
                new_writer_rx,
                stop_rx,
            },
            last_writer_acked_epoch: None,
            curr_state: CoordinatorWorkerState::Running,
        };

        drop(param);

        // The commit coordinator is kept outside the coordination loop, so that it can still be
        // used for the final drain after the loop returns on a stop request.
        let error: anyhow::Error = match worker
            .run_coordination(&db, &mut coordinator, subscriber)
            .await
        {
            Ok(()) => return,
            Err(CoordinationError::Stop(stop_request)) => {
                worker
                    .handle_stop_request(&db, &mut coordinator, stop_request)
                    .await;
                return;
            }
            Err(CoordinationError::Internal(e)) => e,
            Err(CoordinationError::Sink(e)) => e.into(),
        };
        for handle in worker.handle_manager.writer_handles.into_values() {
            handle.abort(Status::internal(format!(
                "failed to run coordination: {:?}",
                error.as_report()
            )))
        }
    }

    async fn handle_stop_request(
        mut self,
        db: &DatabaseConnection,
        coordinator: &mut SinkCommitCoordinator,
        stop_request: CoordinatorStopRequest,
    ) {
        match stop_request {
            CoordinatorStopRequest::Stop => {
                for handle in self.handle_manager.writer_handles.into_values() {
                    handle.abort(Status::internal("sink coordinator is stopped"));
                }
            }
            CoordinatorStopRequest::DrainAndStop {
                target_epoch,
                mut reply_tx,
            } => {
                // The caller gives up after a timeout, which fails the replacement and triggers
                // recovery, and recovery waits for this worker to exit. Abandon the drain once the
                // caller is gone, so that a hanging external commit cannot block recovery. This
                // may cancel an in-flight commit of the drain. The worker then exits without
                // reusing the coordinator, as after a crash, and the epochs left pending are
                // committed in recovery.
                let sink_id = self.handle_manager.sink_id;
                let result = select! {
                    result = self.drain_and_stop(db, coordinator, target_epoch) => result,
                    _ = reply_tx.closed() => {
                        warn!(
                            %sink_id,
                            target_epoch,
                            "drain request was abandoned by the caller, stop the coordinator"
                        );
                        return;
                    }
                };
                if let Err(e) = &result {
                    error!(
                        error = %e.as_report(),
                        %sink_id,
                        target_epoch,
                        "failed to drain sink commits before stopping the coordinator"
                    );
                }
                let _ = reply_tx.send(result);
            }
        }
    }

    /// Commit the pending epochs of a sink whose writers have all stopped, then stop.
    ///
    /// This runs for the old sink of `REPLACE SINK` in post-collect, after the cutover barrier has
    /// been collected and committed to Hummock. The old writers have already persisted their final
    /// pre-commit metadata, received their stop acknowledgements and flushed their log stores, so
    /// their handles are dropped without further checks, and every pending epoch is ready to
    /// commit. The commit coordinator has been initialized, because the coordination loop only
    /// observes stop requests after initialization. A failure fails the replacement and triggers
    /// recovery.
    async fn drain_and_stop(
        &mut self,
        db: &DatabaseConnection,
        coordinator: &mut SinkCommitCoordinator,
        target_epoch: u64,
    ) -> anyhow::Result<()> {
        self.handle_manager.writer_handles.clear();
        let sink_id = self.handle_manager.sink_id;

        let mut last_committed_epoch = None;
        for (epoch, state, metadata, schema_change) in
            list_sink_states_ordered_by_epoch(db, sink_id).await?
        {
            match state {
                SinkState::Committed => last_committed_epoch = Some(epoch),
                SinkState::Pending => {
                    if epoch > target_epoch {
                        bail!(
                            "pending epoch {} of sink {} is after the drain target epoch {}",
                            epoch,
                            sink_id,
                            target_epoch
                        );
                    }
                    Self::commit_prepared_epoch(
                        coordinator,
                        sink_id,
                        epoch,
                        metadata,
                        schema_change,
                    )
                    .await?;
                    commit_and_prune_epoch(db, sink_id, epoch, last_committed_epoch).await?;
                    last_committed_epoch = Some(epoch);
                }
                // Aborted epochs were cleaned up when the coordinator was initialized, and are
                // not committed.
                SinkState::Aborted => {}
            }
        }
        Ok(())
    }

    /// Commit an epoch whose pre-commit metadata has been persisted to the external sink.
    async fn commit_prepared_epoch(
        coordinator: &mut SinkCommitCoordinator,
        sink_id: SinkId,
        epoch: u64,
        metadata: Option<Vec<u8>>,
        schema_change: Option<PbSinkSchemaChange>,
    ) -> Result<(), SinkError> {
        if schema_change.is_some() {
            fail::fail_point!("sink_schema_change_apply");
        }
        match coordinator {
            SinkCommitCoordinator::SinglePhase(coordinator) => {
                assert!(metadata.is_none());
                if let Some(schema_change) = schema_change {
                    coordinator
                        .commit_schema_change(epoch, schema_change)
                        .instrument_await(Self::commit_span(
                            "single_phase_schema_change",
                            sink_id,
                            epoch,
                        ))
                        .await?;
                }
            }
            SinkCommitCoordinator::TwoPhase(coordinator) => {
                if let Some(metadata) = metadata {
                    coordinator
                        .commit_data(epoch, metadata)
                        .instrument_await(Self::commit_span(
                            "two_phase_commit_data",
                            sink_id,
                            epoch,
                        ))
                        .await?;
                }
                if let Some(schema_change) = schema_change {
                    coordinator
                        .commit_schema_change(epoch, schema_change)
                        .instrument_await(Self::commit_span(
                            "two_phase_commit_schema_change",
                            sink_id,
                            epoch,
                        ))
                        .await?;
                }
            }
        }
        Ok(())
    }

    async fn try_handle_init_requests(
        &mut self,
        pending_handle_ids: &HashSet<HandleId>,
        two_phase_handler: &mut TwoPhaseCommitHandler,
    ) -> CoordinationResult<()> {
        assert!(matches!(self.curr_state, CoordinatorWorkerState::Running));
        if two_phase_handler.has_uncommitted_schema_change() {
            // Delay handling init requests until all pending epochs are flushed.
            self.curr_state = CoordinatorWorkerState::WaitingForFlushed(pending_handle_ids.clone());
        } else {
            self.handle_init_requests_impl(pending_handle_ids.clone())
                .await?;
        }
        Ok(())
    }

    async fn handle_init_requests_impl(
        &mut self,
        pending_handle_ids: impl IntoIterator<Item = HandleId>,
    ) -> CoordinationResult<()> {
        let log_store_rewind_start_epoch = self.last_writer_acked_epoch;
        self.handle_manager
            .start(log_store_rewind_start_epoch, pending_handle_ids)?;
        if log_store_rewind_start_epoch.is_none() {
            let mut align_requests = AligningRequests::default();
            while !align_requests.aligned() {
                let (handle_id, event) = self.handle_manager.next_event().await?;
                match event {
                    CoordinationHandleManagerEvent::AlignInitialEpoch(initial_epoch) => {
                        align_requests.add_new_request(
                            handle_id,
                            initial_epoch,
                            self.handle_manager.vnode_bitmap(handle_id),
                        )?;
                    }
                    other => {
                        return Err(
                            anyhow!("expect AlignInitialEpoch but got {}", other.name()).into()
                        );
                    }
                }
            }
            let aligned_initial_epoch = align_requests
                .requests
                .into_iter()
                .max()
                .expect("non-empty");
            self.handle_manager
                .ack_aligned_initial_epoch(aligned_initial_epoch)?;
        }
        Ok(())
    }

    async fn next_event(
        &mut self,
        two_phase_handler: &mut TwoPhaseCommitHandler,
    ) -> CoordinationResult<CoordinatorWorkerEvent> {
        if let CoordinatorWorkerState::WaitingForFlushed(pending_handle_ids) = &self.curr_state
            && two_phase_handler.is_empty()
        {
            let pending_handle_ids = pending_handle_ids.clone();
            self.handle_init_requests_impl(pending_handle_ids).await?;
            self.curr_state = CoordinatorWorkerState::Running;
        }

        select! {
            request = pending_on_none(self.control_rx.recv()) => {
                Ok(CoordinatorWorkerEvent::Request(request))
            }
            next_handle_event = self.handle_manager.next_event() => {
                let (handle_id, event) = next_handle_event?;
                Ok(CoordinatorWorkerEvent::HandleManagerEvent(handle_id, event))
            }

            next_item_to_commit = two_phase_handler.next_to_commit() => {
                let (epoch, metadata, schema_change) = next_item_to_commit?;
                Ok(CoordinatorWorkerEvent::ReadyToCommit(epoch, metadata, schema_change))
            }
        }
    }

    async fn check_schema_change(
        &mut self,
        coordinator: &mut SinkCommitCoordinator,
        two_phase_handler: &mut TwoPhaseCommitHandler,
        pending_epochs: &BTreeMap<u64, AligningRequests<CommitRequest>>,
        schema_change: &PbSinkSchemaChange,
    ) -> anyhow::Result<()> {
        if !matches!(self.curr_state, CoordinatorWorkerState::Running)
            || pending_epochs
                .values()
                .any(|epoch| epoch.requests.iter().any(|(_, change)| change.is_some()))
            || two_phase_handler.has_uncommitted_schema_change()
            || two_phase_handler.backoff_state.is_some()
        {
            bail!("sink coordinator has a pending schema change or failed external commit");
        }
        let original_schema = schema_change
            .original_schema
            .iter()
            .map(Field::from)
            .collect_vec();
        if !matches_sink_schema(&self.handle_manager.schema, &original_schema) {
            bail!("schema change does not match the running sink schema");
        }
        match coordinator {
            SinkCommitCoordinator::SinglePhase(coordinator) => {
                coordinator.check_schema_change(schema_change).await?
            }
            SinkCommitCoordinator::TwoPhase(coordinator) => {
                coordinator.check_schema_change(schema_change).await?
            }
        }
        Ok(())
    }

    async fn run_coordination(
        &mut self,
        db: &DatabaseConnection,
        coordinator: &mut SinkCommitCoordinator,
        subscriber: SinkCommittedEpochSubscriber,
    ) -> CoordinationResult<()> {
        let sink_id = self.handle_manager.sink_id;

        let coordinator_init_permit = COORDINATOR_INIT_SEMAPHORE
            .acquire()
            .instrument_await("acquire_sink_coordinator_init_permit")
            .await
            .map_err(anyhow::Error::from)?;
        let mut two_phase_handler = self
            .init_state_from_store(db, sink_id, subscriber, coordinator)
            .await?;
        match &mut *coordinator {
            SinkCommitCoordinator::SinglePhase(coordinator) => coordinator.init().await?,
            SinkCommitCoordinator::TwoPhase(coordinator) => coordinator.init().await?,
        }
        drop(coordinator_init_permit);

        let mut running_handles = self.handle_manager.wait_init_handles().await?;
        self.try_handle_init_requests(&running_handles, &mut two_phase_handler)
            .await?;

        let mut pending_epochs: BTreeMap<u64, AligningRequests<_>> = BTreeMap::new();
        let mut pending_new_handles = vec![];
        loop {
            let event = self.next_event(&mut two_phase_handler).await?;
            let (handle_id, epoch, commit_request) = match event {
                CoordinatorWorkerEvent::Request(CoordinatorRequest::CheckSchemaChange {
                    schema_change,
                    reply_tx,
                }) => {
                    let result = if pending_new_handles.is_empty() {
                        self.check_schema_change(
                            coordinator,
                            &mut two_phase_handler,
                            &pending_epochs,
                            &schema_change,
                        )
                        .await
                    } else {
                        Err(anyhow!("sink coordinator is waiting for writer alignment"))
                    };
                    // A negative precheck result fails only the DDL, not the running sink.
                    let _ = reply_tx.send(result);
                    continue;
                }
                CoordinatorWorkerEvent::HandleManagerEvent(handle_id, event) => match event {
                    CoordinationHandleManagerEvent::NewHandle => {
                        pending_new_handles.push(handle_id);
                        continue;
                    }
                    CoordinationHandleManagerEvent::UpdateVnodeBitmap => {
                        running_handles = self
                            .handle_manager
                            .alter_parallelisms(pending_new_handles.drain(..).chain([handle_id]))
                            .await?;
                        self.try_handle_init_requests(&running_handles, &mut two_phase_handler)
                            .await?;
                        continue;
                    }
                    CoordinationHandleManagerEvent::Stop => {
                        self.handle_manager.stop_handle(handle_id)?;
                        running_handles = self
                            .handle_manager
                            .alter_parallelisms(pending_new_handles.drain(..))
                            .await?;
                        self.try_handle_init_requests(&running_handles, &mut two_phase_handler)
                            .await?;

                        continue;
                    }
                    CoordinationHandleManagerEvent::CommitRequest {
                        epoch,
                        metadata,
                        schema_change,
                    } => (handle_id, epoch, (metadata, schema_change)),
                    CoordinationHandleManagerEvent::AlignInitialEpoch(_) => {
                        bail!("receive AlignInitialEpoch after initialization")
                    }
                },
                CoordinatorWorkerEvent::ReadyToCommit(epoch, metadata, schema_change) => {
                    let start_time = Instant::now();
                    let commit_fut = Self::commit_prepared_epoch(
                        coordinator,
                        sink_id,
                        epoch,
                        metadata,
                        schema_change,
                    );
                    let commit_res =
                        run_future_with_periodic_fn(commit_fut, Duration::from_secs(5), || {
                            warn!(
                                elapsed = ?start_time.elapsed(),
                                %sink_id,
                                "committing"
                            );
                        })
                        .await;

                    match commit_res {
                        Ok(_) => {
                            two_phase_handler.ack_committed(epoch).await?;
                        }
                        Err(e) => {
                            two_phase_handler.failed_committed(epoch, e);
                        }
                    }

                    continue;
                }
            };
            if !running_handles.contains(&handle_id) {
                bail!(
                    "receiving commit request from non-running handle {}, running handles: {:?}",
                    handle_id,
                    running_handles
                );
            }
            pending_epochs.entry(epoch).or_default().add_new_request(
                handle_id,
                commit_request,
                self.handle_manager.vnode_bitmap(handle_id),
            )?;
            if pending_epochs
                .first_key_value()
                .expect("non-empty")
                .1
                .aligned()
            {
                let (epoch, commit_requests) = pending_epochs.pop_first().expect("non-empty");
                let mut metadatas = Vec::with_capacity(commit_requests.requests.len());
                let mut requests = commit_requests.requests.into_iter();
                let (first_metadata, first_schema_change) = requests.next().expect("non-empty");
                metadatas.push(first_metadata);
                for (metadata, schema_change) in requests {
                    if first_schema_change != schema_change {
                        return Err(anyhow!(
                            "got different schema change {:?} to prev schema change {:?}",
                            schema_change,
                            first_schema_change
                        )
                        .into());
                    }
                    metadatas.push(metadata);
                }

                // The latest epoch that the external system has, see `CommitResponse`.
                let committed_epoch = match &mut *coordinator {
                    SinkCommitCoordinator::SinglePhase(coordinator) => {
                        if !metadatas.is_empty() {
                            let start_time = Instant::now();
                            run_future_with_periodic_fn(
                                coordinator.commit_data(epoch, metadatas).instrument_await(
                                    Self::commit_span("single_phase_commit_data", sink_id, epoch),
                                ),
                                Duration::from_secs(5),
                                || {
                                    warn!(
                                        elapsed = ?start_time.elapsed(),
                                        %sink_id,
                                        "committing"
                                    );
                                },
                            )
                            .await
                            .map_err(|e| anyhow!(e))?;
                        }
                        if first_schema_change.is_some() {
                            persist_pre_commit_metadata(
                                db,
                                sink_id as _,
                                epoch,
                                None,
                                first_schema_change.as_ref(),
                            )
                            .await?;
                            two_phase_handler.push_new_item(epoch, None, first_schema_change);
                        }
                        epoch
                    }
                    SinkCommitCoordinator::TwoPhase(coordinator) => {
                        let commit_metadata = coordinator
                            .pre_commit(epoch, metadatas, first_schema_change.clone())
                            .instrument_await(Self::commit_span(
                                "two_phase_pre_commit",
                                sink_id,
                                epoch,
                            ))
                            .await?;
                        // Persist every acknowledged epoch, even when there is no metadata or
                        // schema change. Writers never send an acknowledged epoch again, and may
                        // truncate it, so recovery must retain the same progress. The
                        // commit handler treats a `None`/`None` item as an external no-op before
                        // marking it committed, and recovery re-enqueues it through the same path.
                        persist_pre_commit_metadata(
                            db,
                            sink_id as _,
                            epoch,
                            commit_metadata.clone(),
                            first_schema_change.as_ref(),
                        )
                        .await?;
                        two_phase_handler.push_new_item(
                            epoch,
                            commit_metadata,
                            first_schema_change,
                        );
                        two_phase_handler.last_committed_epoch.unwrap_or(0)
                    }
                };

                self.handle_manager.ack_commit(
                    epoch,
                    committed_epoch,
                    commit_requests.handle_ids,
                )?;
                self.last_writer_acked_epoch = Some(epoch);
            }
        }
    }

    /// Return `TwoPhaseCommitHandler` initialized from the persisted state in the meta store.
    async fn init_state_from_store(
        &mut self,
        db: &DatabaseConnection,
        sink_id: SinkId,
        subscriber: SinkCommittedEpochSubscriber,
        coordinator: &mut SinkCommitCoordinator,
    ) -> anyhow::Result<TwoPhaseCommitHandler> {
        let ordered_metadata = list_sink_states_ordered_by_epoch(db, sink_id as _).await?;

        let mut metadata_iter = ordered_metadata.into_iter().peekable();
        let last_committed_epoch = metadata_iter
            .next_if(|(_, state, _, _)| matches!(state, SinkState::Committed))
            .map(|(epoch, _, _, _)| epoch);

        let pending_items = metadata_iter
            .peeking_take_while(|(_, state, _, _)| matches!(state, SinkState::Pending))
            .map(|(epoch, _, metadata, schema_change)| (epoch, metadata, schema_change))
            .collect_vec();
        self.last_writer_acked_epoch = pending_items
            .last()
            .map(|(epoch, _, _)| *epoch)
            .or(last_committed_epoch);

        let mut aborted_epochs = vec![];

        for (epoch, state, metadata, _) in metadata_iter {
            match state {
                SinkState::Aborted => {
                    if let Some(metadata) = metadata
                        && let SinkCommitCoordinator::TwoPhase(coordinator) = coordinator
                    {
                        coordinator.abort(epoch, metadata).await;
                    }
                    aborted_epochs.push(epoch);
                }
                other => {
                    unreachable!(
                        "unexpected state {:?} after pending items at epoch {}",
                        other, epoch
                    );
                }
            }
        }

        // Records for all aborted epochs and previously committed epochs are no longer needed.
        clean_aborted_records(db, sink_id, aborted_epochs).await?;

        let (initial_hummock_committed_epoch, job_committed_epoch_rx) = subscriber(sink_id).await?;
        let mut two_phase_handler = TwoPhaseCommitHandler::new(
            db.clone(),
            sink_id,
            initial_hummock_committed_epoch,
            job_committed_epoch_rx,
            last_committed_epoch,
        );

        for (epoch, metadata, schema_change) in pending_items {
            two_phase_handler.push_new_item(epoch, metadata, schema_change);
        }

        Ok(two_phase_handler)
    }

    fn commit_span(stage: &str, sink_id: SinkId, epoch: u64) -> await_tree::Span {
        await_tree::span!("sink_coord_{stage} (sink_id {sink_id}, epoch {epoch})").long_running()
    }
}

#[cfg(test)]
mod precheck_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use async_trait::async_trait;
    use futures::StreamExt;
    use risingwave_common::catalog::{ColumnDesc, ColumnId};
    use risingwave_common::types::DataType;
    use risingwave_connector::sink::catalog::SinkType;
    use risingwave_connector::sink::{SinglePhaseCommitCoordinator, TwoPhaseCommitCoordinator};
    use risingwave_pb::connector_service::SinkMetadata;
    use tokio::sync::mpsc::unbounded_channel;

    use super::*;

    struct ProbeCoordinator {
        calls: Arc<AtomicUsize>,
        fail: Arc<AtomicBool>,
    }

    impl ProbeCoordinator {
        fn probe(&self) -> risingwave_connector::sink::Result<()> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.fail.load(Ordering::SeqCst) {
                return Err(SinkError::Coordinator(anyhow!("external schema mismatch")));
            }
            Ok(())
        }
    }

    #[async_trait]
    impl SinglePhaseCommitCoordinator for ProbeCoordinator {
        async fn init(&mut self) -> risingwave_connector::sink::Result<()> {
            Ok(())
        }

        async fn check_schema_change(
            &mut self,
            _: &PbSinkSchemaChange,
        ) -> risingwave_connector::sink::Result<()> {
            self.probe()
        }

        async fn commit_data(
            &mut self,
            _: u64,
            _: Vec<SinkMetadata>,
        ) -> risingwave_connector::sink::Result<()> {
            unreachable!()
        }
    }

    #[async_trait]
    impl TwoPhaseCommitCoordinator for ProbeCoordinator {
        async fn init(&mut self) -> risingwave_connector::sink::Result<()> {
            Ok(())
        }

        async fn check_schema_change(
            &mut self,
            _: &PbSinkSchemaChange,
        ) -> risingwave_connector::sink::Result<()> {
            self.probe()
        }

        async fn pre_commit(
            &mut self,
            _: u64,
            _: Vec<SinkMetadata>,
            _: Option<PbSinkSchemaChange>,
        ) -> risingwave_connector::sink::Result<Option<Vec<u8>>> {
            unreachable!()
        }

        async fn commit_data(
            &mut self,
            _: u64,
            _: Vec<u8>,
        ) -> risingwave_connector::sink::Result<()> {
            unreachable!()
        }

        async fn abort(&mut self, _: u64, _: Vec<u8>) {
            unreachable!()
        }
    }

    fn test_sink_param() -> SinkParam {
        SinkParam {
            sink_id: SinkId::new(1),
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

    fn fixture() -> (
        CoordinatorWorker,
        TwoPhaseCommitHandler,
        tokio::sync::mpsc::UnboundedSender<SinkWriterCoordinationHandle>,
        oneshot::Sender<CoordinatorStopRequest>,
    ) {
        let param = test_sink_param();
        let (new_writer_tx, new_writer_rx) = unbounded_channel();
        let (_control_tx, control_rx) = unbounded_channel();
        let (stop_tx, stop_rx) = oneshot::channel();
        let (response_tx, _) = unbounded_channel();
        let handle = SinkWriterCoordinationHandle::new(
            futures::stream::pending().boxed(),
            response_tx,
            param.clone(),
            Bitmap::ones(1),
        );
        let worker = CoordinatorWorker {
            control_rx,
            handle_manager: CoordinationHandleManager {
                sink_id: param.sink_id,
                schema: param.schema(),
                writer_handles: HashMap::from([(0, handle)]),
                next_handle_id: 1,
                new_writer_rx,
                stop_rx,
            },
            last_writer_acked_epoch: Some(1),
            curr_state: CoordinatorWorkerState::Running,
        };
        let (_, epoch_rx) = unbounded_channel();
        let handler = TwoPhaseCommitHandler::new(
            DatabaseConnection::Disconnected,
            SinkId::new(1),
            1,
            epoch_rx,
            None,
        );
        (worker, handler, new_writer_tx, stop_tx)
    }

    #[tokio::test]
    async fn precheck_schema_refresh_waits_for_applied_transition() {
        let (mut worker, mut handler, writer_tx, _stop) = fixture();
        let mut new_param = test_sink_param();
        new_param.columns.push(ColumnDesc::named(
            "added",
            ColumnId::new(77),
            DataType::Int64,
        ));
        let mut responses = vec![];
        let mut new_handles = HashSet::new();
        for (worker_id, bitmap) in [
            (1, Bitmap::from_bool_slice(&[true, false])),
            (2, Bitmap::from_bool_slice(&[false, true])),
        ] {
            let mut writer_param = new_param.clone();
            writer_param.properties.insert(
                "private_key_file".into(),
                format!("/secrets/{worker_id}/42"),
            );
            let (response_tx, response_rx) = unbounded_channel();
            responses.push(response_rx);
            writer_tx
                .send(SinkWriterCoordinationHandle::new(
                    futures::stream::pending().boxed(),
                    response_tx,
                    writer_param,
                    bitmap,
                ))
                .unwrap();
            let Ok((handle_id, CoordinationHandleManagerEvent::NewHandle)) =
                worker.handle_manager.next_event().await
            else {
                panic!("expected writer registration");
            };
            new_handles.insert(handle_id);
            // Registration alone must not replace the running schema.
            assert!(worker.handle_manager.schema.is_empty());
        }
        worker.handle_manager.writer_handles.remove(&0);
        handler
            .prepared_epochs
            .push_back((2, None, Some(PbSinkSchemaChange::default())));
        handler.failed_committed(2, SinkError::Coordinator(anyhow!("schema apply failed")));
        assert!(
            worker
                .try_handle_init_requests(&new_handles, &mut handler)
                .await
                .is_ok()
        );
        assert!(matches!(
            worker.curr_state,
            CoordinatorWorkerState::WaitingForFlushed(_)
        ));
        assert!(worker.handle_manager.schema.is_empty());
        for response in &mut responses {
            assert!(response.try_recv().is_err());
        }

        // Model a successful retry, then let the event loop start the aligned new generation.
        handler.prepared_epochs.clear();
        handler.backoff_state = None;
        let (_epoch_tx, epoch_rx) = unbounded_channel();
        handler.job_committed_epoch_rx = epoch_rx;
        let (control_tx, control_rx) = unbounded_channel();
        worker.control_rx = control_rx;
        let (reply_tx, _reply_rx) = oneshot::channel();
        control_tx
            .send(CoordinatorRequest::CheckSchemaChange {
                schema_change: PbSinkSchemaChange::default(),
                reply_tx,
            })
            .unwrap();
        assert!(matches!(
            worker.next_event(&mut handler).await,
            Ok(CoordinatorWorkerEvent::Request(_))
        ));
        assert!(matches_sink_schema(
            &worker.handle_manager.schema,
            &new_param.columns
        ));
        assert!(matches!(worker.curr_state, CoordinatorWorkerState::Running));
        for response in &mut responses {
            assert!(response.try_recv().unwrap().is_ok());
        }
        let mut coordinator = SinkCommitCoordinator::SinglePhase(Box::new(ProbeCoordinator {
            calls: Arc::new(AtomicUsize::new(0)),
            fail: Arc::new(AtomicBool::new(false)),
        }));
        let next_change = PbSinkSchemaChange {
            original_schema: new_param.schema().to_prost(),
            ..Default::default()
        };
        worker
            .check_schema_change(
                &mut coordinator,
                &mut handler,
                &BTreeMap::new(),
                &next_change,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn precheck_schema_refresh_rejects_inconsistent_writer_schemas() {
        let (mut worker, _handler, _writer_tx, _stop) = fixture();
        let mut responses = vec![];
        worker.handle_manager.writer_handles.clear();
        for id in 0..2 {
            let mut param = test_sink_param();
            let name = if id == 0 { "id" } else { "renamed" };
            param
                .columns
                .push(ColumnDesc::named(name, ColumnId::new(1), DataType::Int64));
            let (response_tx, response_rx) = unbounded_channel();
            responses.push(response_rx);
            worker.handle_manager.writer_handles.insert(
                id,
                SinkWriterCoordinationHandle::new(
                    futures::stream::pending().boxed(),
                    response_tx,
                    param,
                    Bitmap::ones(1),
                ),
            );
        }
        let error = worker.handle_manager.start(Some(1), [0, 1]).unwrap_err();
        assert!(error.to_string().contains("different schemas"));
        assert!(worker.handle_manager.schema.is_empty());
        assert!(responses[1].try_recv().is_err());
    }

    #[tokio::test]
    async fn precheck_rejection_does_not_poison_coordinator() {
        for two_phase in [false, true] {
            let (mut worker, mut handler, _tx, _stop) = fixture();
            let calls = Arc::new(AtomicUsize::new(0));
            let fail = Arc::new(AtomicBool::new(true));
            let probe = ProbeCoordinator {
                calls: calls.clone(),
                fail: fail.clone(),
            };
            let mut coordinator = if two_phase {
                SinkCommitCoordinator::TwoPhase(Box::new(probe))
            } else {
                SinkCommitCoordinator::SinglePhase(Box::new(probe))
            };
            let result = worker
                .check_schema_change(
                    &mut coordinator,
                    &mut handler,
                    &BTreeMap::new(),
                    &PbSinkSchemaChange::default(),
                )
                .await;
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("external schema mismatch")
            );
            fail.store(false, Ordering::SeqCst);
            let result = worker
                .check_schema_change(
                    &mut coordinator,
                    &mut handler,
                    &BTreeMap::new(),
                    &PbSinkSchemaChange::default(),
                )
                .await;
            result.unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            assert_eq!(worker.last_writer_acked_epoch, Some(1));
        }
    }

    #[tokio::test]
    async fn precheck_checks_running_schema_before_external_probe() {
        let (mut worker, mut handler, _tx, _stop) = fixture();
        worker.handle_manager.schema = Schema::new(vec![Field::new("id", DataType::Int64)]);
        let calls = Arc::new(AtomicUsize::new(0));
        let mut coordinator = SinkCommitCoordinator::SinglePhase(Box::new(ProbeCoordinator {
            calls: calls.clone(),
            fail: Arc::new(AtomicBool::new(false)),
        }));
        let check = PbSinkSchemaChange {
            original_schema: vec![Field::new("id", DataType::Int64).to_prost()],
            ..Default::default()
        };
        worker
            .check_schema_change(&mut coordinator, &mut handler, &BTreeMap::new(), &check)
            .await
            .unwrap();
        for original_schema in [
            vec![],
            vec![Field::new("renamed", DataType::Int64).to_prost()],
            vec![Field::new("id", DataType::Int32).to_prost()],
        ] {
            let change = PbSinkSchemaChange {
                original_schema,
                ..Default::default()
            };
            let result = worker
                .check_schema_change(&mut coordinator, &mut handler, &BTreeMap::new(), &change)
                .await;
            assert!(result.unwrap_err().to_string().contains("does not match"));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn precheck_rejects_pending_transition_and_failed_commit() {
        let (mut worker, mut handler, _tx, _stop) = fixture();
        let calls = Arc::new(AtomicUsize::new(0));
        let mut coordinator = SinkCommitCoordinator::TwoPhase(Box::new(ProbeCoordinator {
            calls: calls.clone(),
            fail: Arc::new(AtomicBool::new(false)),
        }));
        handler.push_new_item(2, None, Some(PbSinkSchemaChange::default()));
        let result = worker
            .check_schema_change(
                &mut coordinator,
                &mut handler,
                &BTreeMap::new(),
                &PbSinkSchemaChange::default(),
            )
            .await;
        assert!(result.is_err());
        handler.pending_epochs.clear();
        handler.prepared_epochs.push_back((1, None, None));
        handler.failed_committed(1, SinkError::Coordinator(anyhow!("catalog unavailable")));
        let result = worker
            .check_schema_change(
                &mut coordinator,
                &mut handler,
                &BTreeMap::new(),
                &PbSinkSchemaChange::default(),
            )
            .await;
        assert!(result.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn precheck_rejects_schema_change_still_aligning_across_writers() {
        for two_phase in [false, true] {
            let (mut worker, mut handler, _tx, _stop) = fixture();
            let calls = Arc::new(AtomicUsize::new(0));
            let probe = ProbeCoordinator {
                calls: calls.clone(),
                fail: Arc::new(AtomicBool::new(false)),
            };
            let mut coordinator = if two_phase {
                SinkCommitCoordinator::TwoPhase(Box::new(probe))
            } else {
                SinkCommitCoordinator::SinglePhase(Box::new(probe))
            };
            let mut requests = AligningRequests::default();
            requests
                .add_new_request(
                    0,
                    (SinkMetadata::default(), None),
                    &Bitmap::from_bool_slice(&[true, false, false]),
                )
                .unwrap();
            requests
                .add_new_request(
                    1,
                    (SinkMetadata::default(), Some(PbSinkSchemaChange::default())),
                    &Bitmap::from_bool_slice(&[false, true, false]),
                )
                .unwrap();
            assert!(!requests.aligned());
            let mut pending_epochs = BTreeMap::from([(2, requests)]);
            let result = worker
                .check_schema_change(
                    &mut coordinator,
                    &mut handler,
                    &pending_epochs,
                    &PbSinkSchemaChange::default(),
                )
                .await;
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("pending schema change")
            );
            assert_eq!(calls.load(Ordering::SeqCst), 0);

            // Ordinary data alignment does not prevent a read-only schema check.
            pending_epochs.get_mut(&2).unwrap().requests[1].1 = None;
            worker
                .check_schema_change(
                    &mut coordinator,
                    &mut handler,
                    &pending_epochs,
                    &PbSinkSchemaChange::default(),
                )
                .await
                .unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn precheck_control_channel_is_independent_of_writer_initialization() {
        let (mut worker, mut handler, writer_tx, _stop) = fixture();
        let (_epoch_tx, epoch_rx) = unbounded_channel();
        handler.job_committed_epoch_rx = epoch_rx;
        let handle = worker.handle_manager.writer_handles.remove(&0).unwrap();
        let (control_tx, control_rx) = unbounded_channel();
        worker.control_rx = control_rx;
        let (reply_tx, _result) = oneshot::channel();
        control_tx
            .send(CoordinatorRequest::CheckSchemaChange {
                schema_change: PbSinkSchemaChange::default(),
                reply_tx,
            })
            .unwrap();
        writer_tx.send(handle).unwrap();
        assert!(worker.handle_manager.wait_init_handles().await.is_ok());
        // Alignment consumes only writer registrations; the request remains for the outer loop.
        assert!(matches!(
            worker.next_event(&mut handler).await,
            Ok(CoordinatorWorkerEvent::Request(_))
        ));
    }
}
