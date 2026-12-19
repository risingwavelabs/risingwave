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

use std::future::ready;
use std::mem::take;
use std::sync::Arc;
use std::time::Duration;

use anyhow::anyhow;
use futures::future::{Either, try_join_all};
use futures::{Stream, TryFutureExt, TryStreamExt, pin_mut};
use risingwave_common::array::StreamChunk;
use risingwave_common::catalog::TableId;
use risingwave_common::hash::VnodeBitmapExt;
use risingwave_common::row::OwnedRow;
use risingwave_common::util::epoch::EpochPair;
use risingwave_common_rate_limit::{MonitoredRateLimiter, RateLimit, RateLimiter};
use risingwave_hummock_sdk::HummockReadEpoch;
use risingwave_pb::batch_plan::ScanRange;
use risingwave_pb::common::PbThrottleType;
use risingwave_storage::StateStore;
use risingwave_storage::store::PrefetchOptions;
use risingwave_storage::table::ChangeLogRow;
use risingwave_storage::table::batch_table::{BatchTable, PkScanRange};
use tokio::select;

use crate::executor::backfill::snapshot_backfill::state::{
    BackfillState, EpochBackfillProgress, VnodeBackfillProgress,
};
use crate::executor::backfill::snapshot_backfill::vnode_stream::VnodeStream;
use crate::executor::backfill::utils::{
    UpstreamStreamKeyUpdateNormalizer, create_builder, mapping_message,
};
use crate::executor::monitor::StreamingMetrics;
use crate::executor::prelude::{StateTable, StreamExt, try_stream};
use crate::executor::{
    ActorContextRef, Barrier, BoxedMessageStream, Execute, Executor, MergeExecutorInput, Message,
    Mutation, StreamExecutorError, StreamExecutorResult, UpstreamFragmentId, expect_first_barrier,
};
use crate::task::CreateMviewProgressReporter;

pub struct SnapshotBackfillExecutor<S: StateStore> {
    /// Upstream table
    upstream_table: BatchTable<S>,

    /// Backfill progress table
    progress_state_table: StateTable<S>,

    /// Upstream with the same schema with the upstream table.
    upstream: Executor,
    initial_upstream_is_empty: bool,
    upstream_fragment_id: UpstreamFragmentId,

    /// The column indices need to be forwarded to the downstream from the upstream and table scan.
    output_indices: Vec<usize>,

    /// Current executor stream-key indices in the output schema.
    stream_key: Vec<usize>,

    progress: CreateMviewProgressReporter,

    chunk_size: usize,
    rate_limiter: MonitoredRateLimiter,

    actor_ctx: ActorContextRef,
    metrics: Arc<StreamingMetrics>,

    snapshot_epoch: Option<u64>,
    /// Whether to consume only the changes after the snapshot, see `StreamScanNode.skip_snapshot`.
    skip_snapshot: bool,
    /// (`eq_prefix`, `range_bounds`) for pk scan range pushdown.
    pk_scan_range: PkScanRange,
}

impl<S: StateStore> SnapshotBackfillExecutor<S> {
    fn build_pk_scan_range(
        pb_scan_range: Option<&ScanRange>,
        upstream_table: &BatchTable<S>,
    ) -> StreamExecutorResult<PkScanRange> {
        match pb_scan_range {
            Some(scan_range) => Ok(PkScanRange::new(
                scan_range.clone(),
                upstream_table.pk_serializer().get_data_types().to_vec(),
            )?),
            None => Ok(PkScanRange::full()),
        }
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        upstream_table: BatchTable<S>,
        progress_state_table: StateTable<S>,
        upstream: MergeExecutorInput,
        pb_pk_scan_range: Option<&ScanRange>,
        output_indices: Vec<usize>,
        stream_key: Vec<usize>,
        actor_ctx: ActorContextRef,
        progress: CreateMviewProgressReporter,
        chunk_size: usize,
        rate_limit: RateLimit,
        metrics: Arc<StreamingMetrics>,
        snapshot_epoch: Option<u64>,
        skip_snapshot: bool,
    ) -> StreamExecutorResult<Self> {
        assert_eq!(&upstream.info.schema, upstream_table.schema());
        let initial_upstream_is_empty = upstream.is_empty();
        let upstream_fragment_id = upstream.upstream_fragment_id();
        let upstream = upstream.into_executor();
        if upstream_table.pk_in_output_indices().is_none() {
            panic!(
                "storage table should include all pk columns in output: pk_indices: {:?}, output_indices: {:?}, schema: {:?}",
                upstream_table.pk_indices(),
                upstream_table.output_indices(),
                upstream_table.schema()
            )
        };
        assert!(
            stream_key.iter().all(|idx| *idx < output_indices.len()),
            "stream key indices should refer to output schema: stream_key: {:?}, output_indices: {:?}",
            stream_key,
            output_indices
        );
        let pk_scan_range = Self::build_pk_scan_range(pb_pk_scan_range, &upstream_table)?;
        if !matches!(rate_limit, RateLimit::Disabled) {
            trace!(
                ?rate_limit,
                "create snapshot backfill executor with rate limit"
            );
        }
        let rate_limiter = RateLimiter::new(rate_limit).monitored(upstream_table.table_id());
        Ok(Self {
            upstream_table,
            progress_state_table,
            upstream,
            initial_upstream_is_empty,
            upstream_fragment_id,
            output_indices,
            stream_key,
            progress,
            chunk_size,
            rate_limiter,
            actor_ctx,
            metrics,
            snapshot_epoch,
            skip_snapshot,
            pk_scan_range,
        })
    }

    #[try_stream(ok = Message, error = StreamExecutorError)]
    async fn execute_inner(mut self) {
        trace!("snapshot backfill executor start");
        let current_stream_key_indices = self
            .stream_key
            .iter()
            .map(|idx| self.output_indices[*idx])
            .collect();
        let update_normalizer = UpstreamStreamKeyUpdateNormalizer::new(
            &self.upstream.info().stream_key,
            current_stream_key_indices,
        );
        let mut upstream = self.upstream.execute();
        let first_recv_barrier = expect_first_barrier(&mut upstream).await?;
        trace!(epoch = ?first_recv_barrier.epoch, "get first barrier");
        let should_snapshot_backfill: Option<u64> =
            if let Some(snapshot_epoch) = self.snapshot_epoch {
                if self.initial_upstream_is_empty {
                    Some(snapshot_epoch)
                } else {
                    None
                }
            } else {
                // when snapshot epoch is not set, the StreamNode must be created previously and has finished the backfill
                if cfg!(debug_assertions) {
                    panic!(
                        "snapshot epoch not set. first_recv_epoch: {:?}",
                        first_recv_barrier.epoch
                    );
                } else {
                    if self.initial_upstream_is_empty {
                        Err(anyhow!("no upstream while snapshot epoch not set"))?;
                    }
                    warn!(first_recv_epoch = ?first_recv_barrier.epoch, "snapshot epoch not set");
                    None
                }
            };
        let first_recv_barrier_epoch = first_recv_barrier.epoch;
        let upstream_table_id = self.upstream_table.table_id();
        let progress_table_id = self.progress_state_table.table_id();
        let initial_backfill_paused =
            first_recv_barrier.is_backfill_pause_on_startup(self.actor_ctx.fragment_id);
        yield Message::Barrier(first_recv_barrier);
        let mut backfill_state = BackfillState::new(
            self.progress_state_table,
            first_recv_barrier_epoch,
            self.upstream_table.pk_serializer().clone(),
        )
        .await?;

        let mut barrier_epoch = {
            if let Some(snapshot_epoch) = should_snapshot_backfill {
                let table_id_str = format!("{}", self.upstream_table.table_id());
                let actor_id_str = format!("{}", self.actor_ctx.id);

                // Phase 1: consume upstream snapshot. Snapshot reads use state-store data at
                // `snapshot_epoch`, not change logs before it. Since the truncate frontier is
                // exclusive, reporting `snapshot_epoch` is safe even before this scan finishes.
                let mut barrier_epoch = if first_recv_barrier_epoch.prev < snapshot_epoch {
                    trace!(
                        table_id = %self.upstream_table.table_id(),
                        snapshot_epoch,
                        barrier_epoch = ?first_recv_barrier_epoch,
                        "start consuming snapshot"
                    );
                    if self.skip_snapshot {
                        for vnode in self.upstream_table.vnodes().iter_vnodes() {
                            backfill_state.finish_epoch(vnode, snapshot_epoch, 0);
                        }
                    }
                    {
                        let consuming_snapshot_row_count = self
                            .metrics
                            .snapshot_backfill_consume_row_count
                            .with_guarded_label_values(&[
                                actor_id_str.as_str(),
                                table_id_str.as_str(),
                                "consuming_snapshot",
                            ]);
                        let snapshot_stream = make_consume_snapshot_stream(
                            &self.upstream_table,
                            snapshot_epoch,
                            self.chunk_size,
                            &self.rate_limiter,
                            &mut upstream,
                            &mut self.progress,
                            &mut backfill_state,
                            first_recv_barrier_epoch,
                            initial_backfill_paused,
                            &self.actor_ctx,
                            &self.pk_scan_range,
                            progress_table_id,
                        );

                        pin_mut!(snapshot_stream);

                        while let Some(message) = snapshot_stream.try_next().await? {
                            if let Message::Chunk(chunk) = &message {
                                consuming_snapshot_row_count.inc_by(chunk.cardinality() as _);
                            }
                            yield message;
                        }
                    }

                    let recv_barrier = receive_next_upstream_barrier(&mut upstream).await?;
                    let recv_barrier_epoch = recv_barrier.epoch;
                    assert_eq!(snapshot_epoch, recv_barrier_epoch.prev);
                    let post_commit = backfill_state.commit(recv_barrier.epoch).await?;
                    if recv_barrier.is_checkpoint() {
                        self.progress.report_table_change_log_progress(
                            recv_barrier.epoch,
                            upstream_table_id,
                            progress_table_id,
                            self.upstream_table.vnodes().clone(),
                            snapshot_epoch,
                        );
                    }
                    yield Message::Barrier(recv_barrier);
                    post_commit.post_yield_barrier(None).await?;
                    recv_barrier_epoch
                } else {
                    trace!(
                        table_id = %self.upstream_table.table_id(),
                        snapshot_epoch,
                        barrier_epoch = ?first_recv_barrier_epoch,
                        "skip consuming snapshot"
                    );
                    first_recv_barrier_epoch
                };

                // Phase 2: consume upstream log store
                trace!(
                    ?barrier_epoch,
                    table_id = %self.upstream_table.table_id(),
                    "start consuming log store"
                );

                let consuming_log_store_row_count = self
                    .metrics
                    .snapshot_backfill_consume_row_count
                    .with_guarded_label_values(&[
                        actor_id_str.as_str(),
                        table_id_str.as_str(),
                        "consuming_log_store",
                    ]);
                let mut pending_non_checkpoint_barrier: Vec<EpochPair> = vec![];
                loop {
                    let barrier = receive_next_upstream_barrier(&mut upstream).await?;
                    assert_eq!(barrier_epoch.curr, barrier.epoch.prev);
                    barrier_epoch = barrier.epoch;
                    if barrier.kind.is_checkpoint() {
                        let pending_non_checkpoint_barrier =
                            take(&mut pending_non_checkpoint_barrier);
                        let end_epoch = barrier_epoch.prev;
                        let start_epoch = pending_non_checkpoint_barrier
                            .first()
                            .map(|epoch| epoch.prev)
                            .unwrap_or(end_epoch);
                        trace!(?barrier_epoch, kind = ?barrier.kind, ?pending_non_checkpoint_barrier, "start consume epoch change log");
                        let mut stream = make_log_stream(
                            &self.upstream_table,
                            start_epoch,
                            end_epoch,
                            None,
                            self.chunk_size,
                        )
                        .await?;
                        while let Some(chunk) = stream.try_next().await? {
                            trace!(
                                ?barrier_epoch,
                                size = chunk.cardinality(),
                                "consume change log yield chunk",
                            );
                            consuming_log_store_row_count.inc_by(chunk.cardinality() as _);
                            yield Message::Chunk(chunk);
                        }

                        trace!(?barrier_epoch, "after consume change log");

                        stream
                            .for_vnode_pk_progress(|vnode, row_count, progress| {
                                assert_eq!(progress, None);
                                backfill_state.finish_epoch(vnode, barrier.epoch.prev, row_count);
                            })
                            .await?;
                    } else {
                        pending_non_checkpoint_barrier.push(barrier.epoch);
                    }

                    // The merge executor applies this update before forwarding the barrier, so the
                    // same stream starts yielding live upstream messages after this barrier.
                    let start_consuming_upstream = if barrier
                        .as_update_merge(self.actor_ctx.id, self.upstream_fragment_id)
                        .is_some()
                    {
                        assert!(
                            barrier.kind.is_checkpoint(),
                            "the first live-upstream barrier must be a checkpoint"
                        );
                        true
                    } else {
                        false
                    };
                    let post_commit = backfill_state.commit(barrier.epoch).await?;
                    if barrier.is_checkpoint() {
                        self.progress.report_table_change_log_progress(
                            barrier.epoch,
                            upstream_table_id,
                            progress_table_id,
                            self.upstream_table.vnodes().clone(),
                            barrier.epoch.prev,
                        );
                    }
                    let update_vnode_bitmap = barrier.as_update_vnode_bitmap(self.actor_ctx.id);
                    yield Message::Barrier(barrier);
                    post_commit.post_yield_barrier(None).await?;
                    if update_vnode_bitmap.is_some() {
                        return Err(anyhow!(
                            "should not update vnode bitmap during consuming log store"
                        )
                        .into());
                    }
                    if start_consuming_upstream {
                        break;
                    }
                }
                trace!(
                    ?barrier_epoch,
                    table_id = %self.upstream_table.table_id(),
                    "finish consuming log store"
                );
                barrier_epoch
            } else {
                backfill_state
                    .latest_progress()
                    .for_each(|(vnode, progress)| {
                        let progress = progress.expect("should not be empty");
                        // TODO(#26984): A synthetic Iceberg compaction epoch may be committed
                        // without its barrier being forwarded to this independent graph. On actor
                        // restart, the persisted consumed epoch may therefore be older than
                        // `first_recv_barrier_epoch.prev`.
                        assert_eq!(
                            progress.epoch, first_recv_barrier_epoch.prev,
                            "vnode: {:?}",
                            vnode
                        );
                        assert_eq!(
                            progress.progress,
                            EpochBackfillProgress::Consumed,
                            "vnode: {:?}",
                            vnode
                        );
                    });
                trace!(
                    table_id = %self.upstream_table.table_id(),
                    "skip backfill"
                );
                first_recv_barrier_epoch
            }
        };
        let mut epoch_row_count = 0;
        // Phase 3: consume upstream
        while let Some(msg) = upstream.try_next().await? {
            let Some(msg) = update_normalizer.normalize_message(msg) else {
                continue;
            };
            match msg {
                Message::Barrier(barrier) => {
                    assert_eq!(barrier.epoch.prev, barrier_epoch.curr);
                    self.upstream_table
                        .vnodes()
                        .iter_vnodes()
                        .for_each(|vnode| {
                            // Note: the `epoch_row_count` is the accumulated row count of all vnodes of the current
                            // executor.
                            backfill_state.finish_epoch(vnode, barrier.epoch.prev, epoch_row_count);
                        });
                    epoch_row_count = 0;
                    let update_vnode_bitmap = barrier.as_update_vnode_bitmap(self.actor_ctx.id);
                    barrier_epoch = barrier.epoch;
                    let post_commit = backfill_state.commit(barrier.epoch).await?;
                    yield Message::Barrier(barrier);
                    if let Some(new_vnode_bitmap) =
                        post_commit.post_yield_barrier(update_vnode_bitmap).await?
                    {
                        let _prev_vnode_bitmap =
                            self.upstream_table.update_vnode_bitmap(new_vnode_bitmap);
                        backfill_state
                            .latest_progress()
                            .for_each(|(vnode, progress)| {
                                let progress = progress.expect("should not be empty");
                                assert_eq!(
                                    progress.epoch, barrier_epoch.prev,
                                    "vnode {:?} has unexpected progress epoch",
                                    vnode
                                );
                                assert_eq!(
                                    progress.progress,
                                    EpochBackfillProgress::Consumed,
                                    "vnode {:?} has unexpected progress",
                                    vnode
                                );
                            });
                    }
                }
                msg => {
                    if let Message::Chunk(chunk) = &msg {
                        epoch_row_count += chunk.cardinality();
                    }
                    yield msg;
                }
            }
        }
    }
}

impl<S: StateStore> Execute for SnapshotBackfillExecutor<S> {
    fn execute(self: Box<Self>) -> BoxedMessageStream {
        let output_indices = self.output_indices.clone();
        self.execute_inner()
            .filter_map(move |result| {
                ready({
                    match result {
                        Ok(message) => mapping_message(message, &output_indices).map(Ok),
                        Err(e) => Some(Err(e)),
                    }
                })
            })
            .boxed()
    }
}

async fn receive_next_upstream_barrier(
    upstream: &mut BoxedMessageStream,
) -> StreamExecutorResult<Barrier> {
    let message = upstream
        .try_next()
        .await?
        .ok_or_else(|| anyhow!("end of snapshot backfill merge input"))?;
    match message {
        Message::Barrier(barrier) => Ok(barrier),
        message => Err(anyhow!(
            "expected barrier from empty snapshot backfill merge input, got {message:?}"
        )
        .into()),
    }
}

#[await_tree::instrument("make_log_stream: {start_epoch}-{end_epoch} table {}", upstream_table.table_id())]
async fn make_log_stream(
    upstream_table: &BatchTable<impl StateStore>,
    start_epoch: u64,
    end_epoch: u64,
    start_pk: Option<OwnedRow>,
    chunk_size: usize,
) -> StreamExecutorResult<VnodeStream<impl super::vnode_stream::ChangeLogRowStream>> {
    let data_types = upstream_table.schema().data_types();
    let start_pk = start_pk.as_ref();
    // TODO: may avoid polling all vnodes concurrently at the same time but instead with a limit on concurrency.
    let vnode_streams = try_join_all(upstream_table.vnodes().iter_vnodes().map(move |vnode| {
        upstream_table
            .batch_iter_vnode_log(
                start_epoch,
                HummockReadEpoch::Committed(end_epoch),
                start_pk,
                vnode,
            )
            .map_ok(move |stream| {
                let stream = stream.map_err(Into::into);
                (vnode, stream, 0)
            })
    }))
    .await?;
    let builder = create_builder(RateLimit::Disabled, chunk_size, data_types.clone());
    Ok(VnodeStream::new(
        vnode_streams,
        upstream_table.pk_in_output_indices().expect("should exist"),
        builder,
    ))
}

async fn make_snapshot_stream(
    upstream_table: &BatchTable<impl StateStore>,
    snapshot_epoch: u64,
    backfill_state: &BackfillState<impl StateStore>,
    rate_limit: RateLimit,
    chunk_size: usize,
    snapshot_rebuild_interval: Duration,
    pk_scan_range: &PkScanRange,
) -> StreamExecutorResult<VnodeStream<impl super::vnode_stream::ChangeLogRowStream>> {
    let data_types = upstream_table.schema().data_types();
    let vnode_streams = try_join_all(backfill_state.latest_progress().filter_map(
        move |(vnode, progress)| {
            let start_pk = match progress {
                None => Some((None, 0)),
                Some(VnodeBackfillProgress {
                    row_count,
                    progress: EpochBackfillProgress::Consuming { latest_pk },
                    ..
                }) => Some((Some(latest_pk), *row_count)),
                Some(VnodeBackfillProgress {
                    progress: EpochBackfillProgress::Consumed,
                    ..
                }) => None,
            };
            start_pk.map(|(start_pk, row_count)| {
                upstream_table
                    .batch_iter_vnode_with_pk_range(
                        HummockReadEpoch::Committed(snapshot_epoch),
                        start_pk,
                        &pk_scan_range.pk_prefix,
                        &pk_scan_range.range_bounds,
                        vnode,
                        PrefetchOptions::prefetch_for_large_range_scan(),
                        snapshot_rebuild_interval,
                    )
                    .map_ok(move |stream| {
                        let stream = stream.map_ok(ChangeLogRow::Insert).map_err(Into::into);
                        (vnode, stream, row_count)
                    })
            })
        },
    ))
    .await?;
    let builder = create_builder(rate_limit, chunk_size, data_types.clone());
    Ok(VnodeStream::new(
        vnode_streams,
        upstream_table.pk_in_output_indices().expect("should exist"),
        builder,
    ))
}

#[expect(clippy::too_many_arguments)]
#[try_stream(ok = Message, error = StreamExecutorError)]
async fn make_consume_snapshot_stream<'a, S: StateStore>(
    upstream_table: &'a BatchTable<S>,
    snapshot_epoch: u64,
    chunk_size: usize,
    rate_limiter: &'a MonitoredRateLimiter,
    upstream: &'a mut BoxedMessageStream,
    progress: &'a mut CreateMviewProgressReporter,
    backfill_state: &'a mut BackfillState<S>,
    first_recv_barrier_epoch: EpochPair,
    initial_backfill_paused: bool,
    actor_ctx: &'a ActorContextRef,
    pk_scan_range: &'a PkScanRange,
    progress_table_id: TableId,
) {
    let mut barrier_epoch = first_recv_barrier_epoch;

    // start consume upstream snapshot
    let mut snapshot_stream = make_snapshot_stream(
        upstream_table,
        snapshot_epoch,
        &*backfill_state,
        rate_limiter.rate_limit(),
        chunk_size,
        actor_ctx.config.developer.snapshot_iter_rebuild_interval(),
        pk_scan_range,
    )
    .await?;

    async fn select_barrier_and_snapshot_stream(
        upstream: &mut BoxedMessageStream,
        snapshot_stream: &mut (impl Stream<Item = StreamExecutorResult<StreamChunk>> + Unpin),
        throttle_snapshot_stream: bool,
        backfill_paused: bool,
    ) -> StreamExecutorResult<Either<Barrier, Option<StreamChunk>>> {
        select! {
            biased;

            result = receive_next_upstream_barrier(upstream) => {
                Ok(Either::Left(result?))
            },
            result = snapshot_stream.try_next(), if !throttle_snapshot_stream && !backfill_paused => {
                Ok(Either::Right(result?))
            }
        }
    }

    let mut backfill_paused = initial_backfill_paused;
    loop {
        let throttle_snapshot_stream = matches!(rate_limiter.rate_limit(), RateLimit::Pause);
        match select_barrier_and_snapshot_stream(
            upstream,
            &mut snapshot_stream,
            throttle_snapshot_stream,
            backfill_paused,
        )
        .await?
        {
            Either::Left(barrier) => {
                assert_eq!(barrier.epoch.prev, barrier_epoch.curr);
                barrier_epoch = barrier.epoch;

                if barrier_epoch.curr >= snapshot_epoch {
                    return Err(anyhow!("should not receive barrier with epoch {barrier_epoch:?} later than snapshot epoch {snapshot_epoch}").into());
                }
                if barrier.should_start_fragment_backfill(actor_ctx.fragment_id) {
                    backfill_paused = false;
                }
                if let Some(chunk) = snapshot_stream.consume_builder() {
                    rate_limiter.wait(chunk.cardinality() as _).await;
                    yield Message::Chunk(chunk);
                }
                snapshot_stream
                    .for_vnode_pk_progress(|vnode, row_count, pk_progress| {
                        if let Some(pk) = pk_progress {
                            backfill_state.update_epoch_progress(
                                vnode,
                                snapshot_epoch,
                                row_count,
                                pk,
                            );
                        } else {
                            backfill_state.finish_epoch(vnode, snapshot_epoch, row_count);
                        }
                    })
                    .await?;
                let count = backfill_state.total_row_count();
                let post_commit = backfill_state.commit(barrier.epoch).await?;
                trace!(?barrier_epoch, count, "update progress");
                progress.update(barrier_epoch, barrier_epoch.prev, count as _);
                if barrier.is_checkpoint() {
                    progress.report_table_change_log_progress(
                        barrier.epoch,
                        upstream_table.table_id(),
                        progress_table_id,
                        upstream_table.vnodes().clone(),
                        snapshot_epoch,
                    );
                }

                let new_rate_limit = barrier.mutation.as_ref().and_then(|m| {
                    if let Mutation::Throttle(config) = &**m
                        && let Some(config) = config.get(&actor_ctx.fragment_id)
                        && config.throttle_type() == PbThrottleType::Backfill
                    {
                        Some(config.rate_limit)
                    } else {
                        None
                    }
                });
                yield Message::Barrier(barrier);
                post_commit.post_yield_barrier(None).await?;

                if let Some(new_rate_limit) = new_rate_limit {
                    let new_rate_limit = new_rate_limit.into();
                    rate_limiter.update(new_rate_limit);
                    snapshot_stream.update_rate_limiter(new_rate_limit, chunk_size);
                }
            }
            Either::Right(Some(chunk)) => {
                if backfill_paused {
                    return Err(
                        anyhow!("snapshot backfill paused, but received snapshot chunk").into(),
                    );
                }
                rate_limiter.wait(chunk.cardinality() as _).await;
                yield Message::Chunk(chunk);
            }
            Either::Right(None) => {
                break;
            }
        }
    }

    // finish consuming upstream snapshot, report finish
    let barrier_to_report_finish = receive_next_upstream_barrier(upstream).await?;
    assert_eq!(barrier_to_report_finish.epoch.prev, barrier_epoch.curr);
    barrier_epoch = barrier_to_report_finish.epoch;
    snapshot_stream
        .for_vnode_pk_progress(|vnode, row_count, pk_progress| {
            assert_eq!(pk_progress, None);
            backfill_state.finish_epoch(vnode, snapshot_epoch, row_count);
        })
        .await?;
    let count = backfill_state.total_row_count();
    trace!(?barrier_epoch, count, "report finish");
    let post_commit = backfill_state.commit(barrier_epoch).await?;
    progress.finish(barrier_epoch, count as _);
    if barrier_to_report_finish.is_checkpoint() {
        progress.report_table_change_log_progress(
            barrier_epoch,
            upstream_table.table_id(),
            progress_table_id,
            upstream_table.vnodes().clone(),
            snapshot_epoch,
        );
    }
    yield Message::Barrier(barrier_to_report_finish);
    post_commit.post_yield_barrier(None).await?;

    // keep receiving remaining barriers until receiving a barrier with epoch as snapshot_epoch
    loop {
        let barrier = receive_next_upstream_barrier(upstream).await?;
        assert_eq!(barrier.epoch.prev, barrier_epoch.curr);
        barrier_epoch = barrier.epoch;
        let post_commit = backfill_state.commit(barrier.epoch).await?;
        if barrier.is_checkpoint() {
            progress.report_table_change_log_progress(
                barrier.epoch,
                upstream_table.table_id(),
                progress_table_id,
                upstream_table.vnodes().clone(),
                snapshot_epoch,
            );
        }
        yield Message::Barrier(barrier);
        post_commit.post_yield_barrier(None).await?;
        if barrier_epoch.curr == snapshot_epoch {
            break;
        }
    }
    trace!(?barrier_epoch, "finish consuming snapshot");
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;
    use std::task::Poll;

    use assert_matches::assert_matches;
    use futures::poll;
    use risingwave_common::array::StreamChunk;
    use risingwave_common::catalog::{ColumnDesc, ColumnId, Field, Schema, TableId};
    use risingwave_common::row::OwnedRow;
    use risingwave_common::test_prelude::StreamChunkTestExt;
    use risingwave_common::types::DataType;
    use risingwave_common::util::epoch::{EpochPair, test_epoch};
    use risingwave_common::util::sort_util::OrderType;
    use risingwave_hummock_test::test_utils::{HummockTestEnv, prepare_hummock_test_env};
    use risingwave_pb::stream_plan::update_mutation::MergeUpdate;
    use risingwave_rpc_client::HummockMetaClient;
    use risingwave_storage::hummock::HummockStorage;
    use risingwave_storage::table::batch_table::BatchTable;
    use tokio::time::{Duration, timeout};

    use super::*;
    use crate::common::table::state_table::{
        StateTable, StateTableBuilder, StateTableOpConsistencyLevel,
    };
    use crate::common::table::test_utils::gen_pbtable_with_value_indices;
    use crate::executor::exchange::input::{Input, LocalInput};
    use crate::executor::exchange::permit::channel_for_test;
    use crate::executor::{
        ActorContext, DispatcherMessage, ExecutorInfo, MergeExecutor, MergeExecutorInput,
        MergeExecutorUpstream, UpdateMutation,
    };
    use crate::task::LocalBarrierManager;
    use crate::task::barrier_test_utils::LocalBarrierTestEnv;
    use crate::task::test_utils::helper_make_local_actor;

    const SOURCE_TABLE_ID: TableId = TableId::new(0x233);
    const PROGRESS_TABLE_ID: TableId = TableId::new(0x234);

    fn source_table_pb() -> risingwave_pb::catalog::PbTable {
        gen_pbtable_with_value_indices(
            SOURCE_TABLE_ID,
            vec![ColumnDesc::unnamed(ColumnId::new(0), DataType::Int64)],
            vec![OrderType::ascending()],
            vec![0],
            0,
            vec![0],
        )
    }

    fn progress_table_pb() -> risingwave_pb::catalog::PbTable {
        gen_pbtable_with_value_indices(
            PROGRESS_TABLE_ID,
            vec![
                ColumnDesc::unnamed(ColumnId::new(0), DataType::Int16),
                ColumnDesc::unnamed(ColumnId::new(1), DataType::Int64),
                ColumnDesc::unnamed(ColumnId::new(2), DataType::Int64),
                ColumnDesc::unnamed(ColumnId::new(3), DataType::Boolean),
                ColumnDesc::unnamed(ColumnId::new(4), DataType::Int64),
            ],
            vec![OrderType::ascending()],
            vec![0],
            1,
            vec![1, 2, 3, 4],
        )
    }

    fn source_batch_table(store: HummockStorage) -> BatchTable<HummockStorage> {
        BatchTable::for_test(
            store,
            SOURCE_TABLE_ID,
            vec![ColumnDesc::unnamed(ColumnId::new(0), DataType::Int64)],
            vec![OrderType::ascending()],
            vec![0],
            vec![0],
        )
    }

    async fn source_state_table(store: HummockStorage) -> StateTable<HummockStorage> {
        StateTableBuilder::new(&source_table_pb(), store, None)
            .with_op_consistency_level(StateTableOpConsistencyLevel::LogStoreEnabled)
            .forbid_preload_all_rows()
            .build()
            .await
    }

    async fn progress_state_table(store: HummockStorage) -> StateTable<HummockStorage> {
        StateTable::from_table_catalog(&progress_table_pb(), store, None).await
    }

    async fn commit_insert_epoch(
        test_env: &HummockTestEnv,
        source_state_table: &mut StateTable<HummockStorage>,
        epoch: &mut EpochPair,
        table_ids: HashSet<TableId>,
        values: &[i64],
    ) {
        for value in values {
            source_state_table.insert(OwnedRow::new(vec![Some((*value).into())]));
        }
        epoch.inc_for_test();
        test_env.storage.start_epoch(epoch.curr, table_ids);
        source_state_table.commit_for_test(*epoch).await.unwrap();
        let res = test_env
            .storage
            .seal_and_sync_epoch(epoch.prev, HashSet::from_iter([SOURCE_TABLE_ID]))
            .await
            .unwrap();
        test_env
            .meta_client
            .commit_epoch_with_change_log(epoch.prev, res, Some(vec![epoch.prev]))
            .await
            .unwrap();
        test_env
            .storage
            .wait_version(test_env.manager.get_current_version().await)
            .await;
    }

    async fn start_progress_epochs(test_env: &HummockTestEnv, max_epoch: u64) {
        for epoch in 1..=max_epoch {
            test_env
                .storage
                .start_epoch(test_epoch(epoch), HashSet::from_iter([PROGRESS_TABLE_ID]));
        }
        test_env.storage.flush_events_for_test().await;
    }

    async fn persist_finished_progress(
        test_env: &HummockTestEnv,
        write_epoch: EpochPair,
        progress_epoch: u64,
    ) -> StateTable<HummockStorage> {
        let mut table = progress_state_table(test_env.storage.clone()).await;
        table.init_epoch(write_epoch).await.unwrap();
        let vnodes: Vec<_> = table.vnodes().iter_vnodes().collect();
        for vnode in vnodes {
            table.insert(OwnedRow::new(vec![
                Some(vnode.to_scalar().into()),
                Some((progress_epoch as i64).into()),
                Some(0_i64.into()),
                Some(true.into()),
                None,
            ]));
        }

        let mut commit_epoch = write_epoch;
        commit_epoch.inc_for_test();
        table.commit_for_test(commit_epoch).await.unwrap();
        let result = test_env
            .storage
            .seal_and_sync_epoch(commit_epoch.prev, HashSet::from_iter([PROGRESS_TABLE_ID]))
            .await
            .unwrap();
        test_env
            .meta_client
            .commit_epoch_with_change_log(commit_epoch.prev, result, None)
            .await
            .unwrap();
        test_env
            .storage
            .wait_version(test_env.manager.get_current_version().await)
            .await;

        while commit_epoch.prev < progress_epoch {
            commit_epoch.inc_for_test();
            table.commit_for_test(commit_epoch).await.unwrap();
            let result = test_env
                .storage
                .seal_and_sync_epoch(commit_epoch.prev, HashSet::from_iter([PROGRESS_TABLE_ID]))
                .await
                .unwrap();
            test_env
                .meta_client
                .commit_epoch_with_change_log(commit_epoch.prev, result, None)
                .await
                .unwrap();
            test_env
                .storage
                .wait_version(test_env.manager.get_current_version().await)
                .await;
        }

        progress_state_table(test_env.storage.clone()).await
    }

    fn make_upstream_info() -> ExecutorInfo {
        ExecutorInfo::for_test(
            Schema::new(vec![Field::unnamed(DataType::Int64)]),
            vec![0],
            "SnapshotBackfillUpstream".to_owned(),
            0,
        )
    }

    fn make_upstream_input(
        barrier_manager: LocalBarrierManager,
        actor_ctx: ActorContextRef,
        rx: Option<crate::executor::exchange::permit::Receiver>,
    ) -> MergeExecutorInput {
        let metrics = Arc::new(StreamingMetrics::unused());
        let upstream = MergeExecutor::new_merge_upstream(
            rx.into_iter()
                .map(|rx| LocalInput::for_test(rx, 1001.into()).boxed_input())
                .collect(),
            &metrics,
            &actor_ctx,
            1024,
            make_upstream_info().schema,
        );
        MergeExecutorInput::new(
            MergeExecutorUpstream::Merge(upstream),
            actor_ctx,
            1919.into(),
            barrier_manager,
            metrics,
            make_upstream_info(),
        )
    }

    async fn expect_barrier_with_timeout(
        executor: &mut BoxedMessageStream,
        reason: &str,
    ) -> Barrier {
        let message = timeout(Duration::from_secs(10), executor.next())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for barrier: {reason}"))
            .unwrap()
            .unwrap();
        match message {
            Message::Barrier(barrier) => barrier,
            other => panic!("expected barrier for {reason}, got {other:?}"),
        }
    }

    async fn expect_chunk_with_timeout(
        executor: &mut BoxedMessageStream,
        reason: &str,
    ) -> StreamChunk {
        let message = timeout(Duration::from_secs(10), executor.next())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for chunk: {reason}"))
            .unwrap()
            .unwrap();
        match message {
            Message::Chunk(chunk) => chunk,
            other => panic!("expected chunk for {reason}, got {other:?}"),
        }
    }

    async fn expect_pending_with_timeout(executor: &mut BoxedMessageStream, reason: &str) {
        assert!(
            timeout(Duration::from_millis(200), executor.next())
                .await
                .is_err(),
            "executor unexpectedly produced a message while waiting for {reason}"
        );
    }

    #[tokio::test]
    async fn test_snapshot_backfill_without_upstream_on_hummock() {
        let source_env = prepare_hummock_test_env().await;
        source_env.register_table(source_table_pb()).await;
        let progress_env = prepare_hummock_test_env().await;
        progress_env.register_table(progress_table_pb()).await;

        let mut source_state_table = source_state_table(source_env.storage.clone()).await;
        let source_table = source_batch_table(source_env.storage.clone());
        let progress_state_table = progress_state_table(progress_env.storage.clone()).await;

        let mut epoch = EpochPair::new_test_epoch(test_epoch(1));
        source_env
            .storage
            .start_epoch(epoch.curr, HashSet::from_iter([SOURCE_TABLE_ID]));
        source_env.storage.flush_events_for_test().await;
        source_state_table.init_epoch(epoch).await.unwrap();

        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[1],
        )
        .await;
        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[2],
        )
        .await;
        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[3],
        )
        .await;
        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[4],
        )
        .await;
        start_progress_epochs(&progress_env, 5).await;

        let barrier_test_env = LocalBarrierTestEnv::for_test().await;
        let barrier_manager = barrier_test_env.local_barrier_manager.clone();
        let progress = CreateMviewProgressReporter::for_test(barrier_manager.clone());
        let actor_id = 1234.into();
        let actor_ctx = ActorContext::for_test(actor_id);
        let initial_barrier = Barrier::new_test_barrier(test_epoch(1));
        barrier_test_env.inject_barrier(&initial_barrier, [actor_id]);
        barrier_test_env.flush_all_events().await;
        let upstream = make_upstream_input(barrier_manager.clone(), actor_ctx.clone(), None);

        let mut executor = SnapshotBackfillExecutor::new(
            source_table,
            progress_state_table,
            upstream,
            None,
            vec![0],
            vec![0],
            actor_ctx,
            progress,
            1024,
            RateLimit::Disabled,
            Arc::new(StreamingMetrics::unused()),
            Some(test_epoch(3)),
            false,
        )
        .expect("snapshot backfill executor should be created")
        .boxed()
        .execute();

        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "initial injected barrier")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(1)).epoch
        );
        assert_eq!(
            expect_chunk_with_timeout(&mut executor, "snapshot chunk without upstream").await,
            StreamChunk::from_pretty(
                " I
                + 1
                + 2
                + 3"
            )
        );
        expect_pending_with_timeout(&mut executor, "snapshot finish barrier 2").await;

        let barrier = Barrier::new_test_barrier(test_epoch(2));
        barrier_test_env.inject_barrier(&barrier, [actor_id]);
        barrier_test_env.flush_all_events().await;
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "snapshot progress barrier 2")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(2)).epoch
        );

        let barrier = Barrier::new_test_barrier(test_epoch(3));
        barrier_test_env.inject_barrier(&barrier, [actor_id]);
        barrier_test_env.flush_all_events().await;
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "snapshot progress barrier 3")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(3)).epoch
        );

        let barrier = Barrier::new_test_barrier(test_epoch(4));
        barrier_test_env.inject_barrier(&barrier, [actor_id]);
        barrier_test_env.flush_all_events().await;
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "post-snapshot barrier 4")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(4)).epoch
        );

        let upstream_actor_id = 1001.into();
        let upstream_fragment_id = 1919.into();
        let transition_barrier = Barrier::new_test_barrier(test_epoch(5)).with_mutation(
            Mutation::Update(UpdateMutation {
                merges: HashMap::from([(
                    (actor_id, upstream_fragment_id),
                    MergeUpdate {
                        actor_id,
                        upstream_fragment_id,
                        new_upstream_fragment_id: None,
                        added_upstream_actors: vec![helper_make_local_actor(upstream_actor_id)],
                        removed_upstream_actor_id: vec![],
                    },
                )]),
                ..Default::default()
            }),
        );
        barrier_test_env.inject_barrier(&transition_barrier, [actor_id]);
        barrier_test_env.flush_all_events().await;
        assert_matches!(poll!(executor.as_mut().next()), Poll::Pending);
        barrier_test_env.flush_all_events().await;
        let mut requests = barrier_test_env
            .take_pending_new_output_requests(upstream_actor_id)
            .await;
        assert_eq!(requests.len(), 1);
        let (downstream_actor_id, upstream_tx) = requests.pop().unwrap();
        assert_eq!(downstream_actor_id, actor_id);
        upstream_tx
            .send(DispatcherMessage::Barrier(transition_barrier.clone().into_dispatcher()).into())
            .await
            .unwrap();
        assert_eq!(
            expect_chunk_with_timeout(&mut executor, "log-store chunk without upstream").await,
            StreamChunk::from_pretty(" I\n + 4")
        );
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "steady-state barrier 5")
                .await
                .epoch,
            Barrier::new_test_barrier(test_epoch(5)).epoch
        );

        upstream_tx
            .send(DispatcherMessage::Chunk(StreamChunk::from_pretty(" I\n + 5")).into())
            .await
            .unwrap();
        assert_eq!(
            expect_chunk_with_timeout(&mut executor, "live upstream chunk after handoff").await,
            StreamChunk::from_pretty(" I\n + 5")
        );

        let next_barrier = Barrier::new_test_barrier(test_epoch(6));
        barrier_test_env.inject_barrier(&next_barrier, [actor_id]);
        barrier_test_env.flush_all_events().await;
        upstream_tx
            .send(DispatcherMessage::Barrier(next_barrier.clone().into_dispatcher()).into())
            .await
            .unwrap();
        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "next upstream barrier")
                .await
                .epoch,
            next_barrier.epoch
        );
    }

    #[tokio::test]
    async fn test_snapshot_backfill_restarted_with_upstream_on_hummock() {
        let source_env = prepare_hummock_test_env().await;
        source_env.register_table(source_table_pb()).await;
        let progress_env = prepare_hummock_test_env().await;
        progress_env.register_table(progress_table_pb()).await;

        let mut source_state_table = source_state_table(source_env.storage.clone()).await;
        let source_table = source_batch_table(source_env.storage.clone());

        let mut epoch = EpochPair::new_test_epoch(test_epoch(1));
        source_env
            .storage
            .start_epoch(epoch.curr, HashSet::from_iter([SOURCE_TABLE_ID]));
        source_env.storage.flush_events_for_test().await;
        source_state_table.init_epoch(epoch).await.unwrap();

        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[],
        )
        .await;
        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[],
        )
        .await;
        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[],
        )
        .await;
        commit_insert_epoch(
            &source_env,
            &mut source_state_table,
            &mut epoch,
            HashSet::from_iter([SOURCE_TABLE_ID]),
            &[4],
        )
        .await;
        start_progress_epochs(&progress_env, 7).await;
        let initial_barrier = Barrier::new_test_barrier(test_epoch(6));
        let progress_state_table = persist_finished_progress(
            &progress_env,
            EpochPair::new_test_epoch(test_epoch(1)),
            initial_barrier.epoch.prev,
        )
        .await;

        let barrier_test_env = LocalBarrierTestEnv::for_test().await;
        let barrier_manager = barrier_test_env.local_barrier_manager.clone();
        let progress = CreateMviewProgressReporter::for_test(barrier_manager.clone());
        let actor_id = 1235.into();
        let actor_ctx = ActorContext::for_test(actor_id);
        let (upstream_tx, upstream_rx) = channel_for_test();

        upstream_tx
            .send(DispatcherMessage::Barrier(initial_barrier.clone().into_dispatcher()).into())
            .await
            .unwrap();
        barrier_test_env.inject_barrier(&initial_barrier, [actor_id]);
        barrier_test_env.flush_all_events().await;
        let upstream = make_upstream_input(
            barrier_manager.clone(),
            actor_ctx.clone(),
            Some(upstream_rx),
        );

        let mut executor = SnapshotBackfillExecutor::new(
            source_table,
            progress_state_table,
            upstream,
            None,
            vec![0],
            vec![0],
            actor_ctx,
            progress,
            1024,
            RateLimit::Disabled,
            Arc::new(StreamingMetrics::unused()),
            Some(test_epoch(3)),
            false,
        )
        .expect("snapshot backfill executor should be created")
        .boxed()
        .execute();

        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "initial injected barrier")
                .await
                .epoch,
            initial_barrier.epoch
        );

        upstream_tx
            .send(DispatcherMessage::Chunk(StreamChunk::from_pretty(" I\n + 5")).into())
            .await
            .unwrap();
        let next_barrier = Barrier::new_test_barrier(test_epoch(7));
        upstream_tx
            .send(DispatcherMessage::Barrier(next_barrier.clone().into_dispatcher()).into())
            .await
            .unwrap();
        barrier_test_env.inject_barrier(&next_barrier, [actor_id]);
        barrier_test_env.flush_all_events().await;

        assert_eq!(
            expect_chunk_with_timeout(&mut executor, "live upstream chunk after handoff").await,
            StreamChunk::from_pretty(" I\n + 5")
        );

        assert_eq!(
            expect_barrier_with_timeout(&mut executor, "next upstream barrier")
                .await
                .epoch,
            next_barrier.epoch
        );
    }
}
