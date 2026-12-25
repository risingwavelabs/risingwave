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
use std::time::{Duration, Instant};
use std::{assert_matches, mem};

use anyhow::anyhow;
use futures::stream::select;
use futures::{FutureExt, TryFutureExt, TryStreamExt};
use itertools::Itertools;
use risingwave_common::array::Op;
use risingwave_common::array::stream_chunk::StreamChunkMut;
use risingwave_common::bitmap::Bitmap;
use risingwave_common::catalog::{ColumnCatalog, Field};
use risingwave_common::metrics::{GLOBAL_ERROR_METRICS, RelabeledAggregatedIntGauge};
use risingwave_common::row::RowExt;
use risingwave_common::util::retry::exponential_backoff;
use risingwave_common_estimate_size::EstimateSize;
use risingwave_common_estimate_size::collections::EstimatedVec;
use risingwave_common_rate_limit::RateLimit;
use risingwave_connector::dispatch_sink;
use risingwave_connector::sink::catalog::{SinkId, SinkType};
use risingwave_connector::sink::log_store::{
    FlushCurrentEpochOptions, LogReader, LogReaderExt, LogReaderMetrics, LogStoreFactory,
    LogWriter, LogWriterExt, LogWriterMetrics,
};
use risingwave_connector::sink::{
    GLOBAL_SINK_METRICS, LogSinker, SINK_USER_FORCE_COMPACTION,
    SINK_USER_PRESERVE_ROW_LEVEL_CHANGES, Sink, SinkImpl, SinkParam, SinkWriterParam,
};
use risingwave_pb::common::ThrottleType;
use risingwave_pb::id::FragmentId;
use risingwave_pb::stream_plan::stream_node::StreamKind;
use thiserror_ext::AsReport;
use tokio::select;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;
use tokio_retry::strategy::jitter;

use crate::common::change_buffer::{OutputKind, output_kind};
use crate::common::compact_chunk::{
    InconsistencyBehavior, StreamChunkCompactor, compact_chunk_inline,
};
use crate::executor::prelude::*;
pub struct SinkExecutor<F: LogStoreFactory> {
    actor_context: ActorContextRef,
    info: ExecutorInfo,
    input: Executor,
    sink: SinkImpl,
    input_columns: Vec<ColumnCatalog>,
    sink_param: SinkParam,
    log_store_factory: F,
    sink_writer_param: SinkWriterParam,
    chunk_size: usize,
    input_data_types: Vec<DataType>,
    non_append_only_behavior: Option<NonAppendOnlyBehavior>,
    rate_limit: Option<u32>,
}

const SINK_RETRY_BACKOFF_RESET_INTERVAL: Duration = Duration::from_secs(60);

fn sink_retry_backoff() -> impl Iterator<Item = Duration> {
    exponential_backoff(Duration::from_secs(1), 2, Duration::from_secs(30)).map(jitter)
}

// Drop all the DELETE messages in this chunk and convert UPDATE INSERT into INSERT.
fn force_append_only(c: StreamChunk) -> StreamChunk {
    let mut c: StreamChunkMut = c.into();
    for (_, mut r) in c.to_rows_mut() {
        match r.op() {
            Op::Insert => {}
            Op::Delete | Op::UpdateDelete => r.set_vis(false),
            Op::UpdateInsert => r.set_op(Op::Insert),
        }
    }
    c.into()
}

// Drop all the INSERT messages in this chunk and convert UPDATE DELETE into DELETE.
fn force_delete_only(c: StreamChunk) -> StreamChunk {
    let mut c: StreamChunkMut = c.into();
    for (_, mut r) in c.to_rows_mut() {
        match r.op() {
            Op::Delete => {}
            Op::Insert | Op::UpdateInsert => r.set_vis(false),
            Op::UpdateDelete => r.set_op(Op::Delete),
        }
    }
    c.into()
}

// Drop the DELETE messages whose downstream key is inserted again in the same barrier, since such
// a key is updated rather than deleted from the downstream's perspective.
fn drop_deletes_of_reinserted_keys(
    delete_chunks: Vec<StreamChunk>,
    insert_chunks: &[StreamChunk],
    downstream_pk: &[usize],
) -> Vec<StreamChunk> {
    let inserted_keys: HashSet<_> = insert_chunks
        .iter()
        .flat_map(|c| c.rows())
        .map(|(_, row)| row.project(downstream_pk))
        .collect();
    delete_chunks
        .into_iter()
        .map(|c| {
            let mut c: StreamChunkMut = c.into();
            for (row, mut r) in c.to_rows_mut() {
                if inserted_keys.contains(&row.project(downstream_pk)) {
                    r.set_vis(false);
                }
            }
            c.into()
        })
        .collect()
}

/// Orders the inserts of an epoch for `ignore_delete`: the rows gone at the barrier first, then the
/// rows still there.
///
/// When the downstream pk does not contain the stream key, the inserts of a downstream pk come from
/// several stream keys, in no order, so a row deleted in the epoch may arrive after the row that
/// replaced it. The deletes are not sent, but they tell which rows are gone: a stream key whose
/// last change is an insert still has that row at the barrier.
fn live_rows_last(chunks: Vec<StreamChunk>, stream_key: &[usize]) -> Vec<StreamChunk> {
    let live = StreamChunkCompactor::new(stream_key.to_vec(), chunks.clone(), StreamKind::Upsert)
        .into_compacted_chunks_inline::<{ output_kind::UPSERT }>(InconsistencyBehavior::Panic)
        .into_iter()
        .map(force_append_only)
        .collect_vec();
    let gone = chunks.into_iter().zip_eq(&live).map(|(chunk, live)| {
        let inserts = force_append_only(chunk);
        let vis = inserts.visibility() & &!live.visibility();
        inserts.clone_with_vis(vis)
    });
    let mut ordered = gone.collect_vec();
    ordered.extend(live);
    ordered.retain(|chunk| chunk.cardinality() > 0);
    ordered
}

/// The key and the stream kind by which the sink compacts its input.
///
/// Compaction assumes that deletes take effect. It merges an insert or update into a later delete
/// of the same key, and keeps only the last version of a stream key, as each update deletes the row
/// of the version before. `ignore_delete` drops deletes before compaction, after which every
/// inserted row stays in the downstream until an insert of the same downstream pk overwrites it,
/// as in an upsert stream keyed by the downstream pk. That needs the inserts of a downstream pk in
/// order, see [`live_rows_last`] for when they are not.
fn compaction_key_and_kind(
    stream_key: &[usize],
    input_kind: StreamKind,
    downstream_pk: Option<&[usize]>,
    ignore_delete: bool,
) -> (StreamKey, StreamKind) {
    if ignore_delete {
        (
            downstream_pk.unwrap_or(stream_key).to_vec(),
            StreamKind::Upsert,
        )
    } else {
        (stream_key.to_vec(), input_kind)
    }
}

/// When the sink is non-append-only, i.e. upsert or retract, we need to do some extra work for
/// correctness and performance.
#[derive(Clone, Copy, Debug)]
struct NonAppendOnlyBehavior {
    /// Whether the user specifies a primary key for the sink, and it matches the stream key that
    /// the sink compacts by, from [`compaction_key_and_kind`].
    ///
    /// By matching, we mean that stream key is a subset of the downstream pk.
    pk_specified_and_matched: bool,
    /// Whether the user forces buffering all chunks between two barriers.
    force_compaction: bool,
}

impl NonAppendOnlyBehavior {
    /// NOTE(kwannoel):
    ///
    /// After the optimization in <https://github.com/risingwavelabs/risingwave/pull/12250>,
    /// `DELETE`s will be sequenced before `INSERT`s in JDBC sinks and PG rust sink.
    /// There's a risk that adjacent chunks with `DELETE`s on the same PK will get
    /// merged into a single chunk, since the logstore format doesn't preserve chunk
    /// boundaries. Then we will have double `DELETE`s followed by unspecified sequence
    /// of `INSERT`s, and lead to inconsistent data downstream.
    ///
    /// We only need to do the compaction for non-append-only sinks, when the upstream and
    /// downstream PKs are matched. When the upstream and downstream PKs are not matched,
    /// we will buffer the chunks between two barriers, so the compaction is not needed,
    /// since the barriers will preserve chunk boundaries.
    ///
    /// When `force_compaction` is true, we also skip compaction here, since the buffering
    /// will also make compaction.
    ///
    /// When the sink is an append-only sink, it is either `force_append_only` or
    /// `append_only`, we should only append to downstream, so there should not be any
    /// overlapping keys.
    fn should_compact_in_log_reader(self) -> bool {
        self.pk_specified_and_matched && !self.force_compaction
    }

    /// When stream key is different from the user defined primary key columns for sinks.
    /// The operations could be out of order.
    ///
    /// For example, we have a stream with derived stream key `a, b` and user-specified sink
    /// primary key `a`. Assume that we have `(1, 1)` in the table. Then, we perform two `UPDATE`
    /// operations:
    ///
    /// ```text
    /// UPDATE SET b = 2 WHERE a = 1 ... which issues:
    ///   - (1, 1)
    ///   + (1, 2)
    ///
    /// UPDATE SET b = 3 WHERE a = 1 ... which issues:
    ///   - (1, 2)
    ///   + (1, 3)
    /// ```
    ///
    /// When these changes go into streaming pipeline, they could be shuffled to different parallelism
    /// (actor), given that they are under different stream keys.
    ///
    /// ```text
    /// Actor 1:
    /// - (1, 1)
    ///
    /// Actor 2:
    /// + (1, 2)
    /// - (1, 2)
    ///
    /// Actor 3:
    /// + (1, 3)
    /// ```
    ///
    /// When these records are merged back into sink actor, we may get the records from different
    /// parallelism in arbitrary order, like:
    ///
    /// ```text
    /// + (1, 2) -- Actor 2, first row
    /// + (1, 3) -- Actor 3
    /// - (1, 1) -- Actor 1
    /// - (1, 2) -- Actor 2, second row
    /// ```
    ///
    /// Note that in terms of stream key (`a, b`), the operations in the order above are completely
    /// correct, because we are operating on 3 different rows. However, in terms of user defined sink
    /// primary key `a`, we're violating the unique constraint all the time.
    ///
    /// Therefore, in this case, we have to do additional reordering in the sink executor per barrier.
    /// Specifically, we need to:
    ///
    /// First, compact all the changes with the stream key, so we have:
    /// ```text
    /// + (1, 3)
    /// - (1, 1)
    /// ```
    ///
    /// Then, sink all the delete events before sinking all insert events, so we have:
    /// ```text
    /// - (1, 1)
    /// + (1, 3)
    /// ```
    /// Since we've compacted the chunk with the stream key, the `DELETE` records survived must be to
    /// delete an existing row, so we can safely move them to the front. After the deletion is done,
    /// we can then safely sink the insert events with uniqueness guarantee.
    ///
    /// When `force_compaction` is true, we also perform additional reordering to gain the
    /// benefits of compaction:
    /// - reduce the number of output messages;
    /// - emit at most one update per key within a barrier interval, simplifying downstream logic.
    fn should_reorder_records(self) -> bool {
        !self.pk_specified_and_matched || self.force_compaction
    }
}

/// Get the output kind for chunk compaction based on the given sink type.
fn compact_output_kind(sink_type: SinkType) -> OutputKind {
    match sink_type {
        SinkType::Upsert => output_kind::UPSERT,
        SinkType::Retract => output_kind::RETRACT,
        // There won't be any `Update` or `Delete` in the chunk, so it doesn't matter.
        SinkType::AppendOnly => output_kind::RETRACT,
    }
}

/// Dispatch the code block to different output kinds for chunk compaction based on sink type.
macro_rules! dispatch_output_kind {
    ($sink_type:expr, $KIND:ident, $body:tt) => {
        #[allow(unused_braces)]
        match compact_output_kind($sink_type) {
            output_kind::UPSERT => {
                const KIND: OutputKind = output_kind::UPSERT;
                $body
            }
            output_kind::RETRACT => {
                const KIND: OutputKind = output_kind::RETRACT;
                $body
            }
        }
    };
}

impl<F: LogStoreFactory> SinkExecutor<F> {
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        actor_context: ActorContextRef,
        info: ExecutorInfo,
        input: Executor,
        sink_writer_param: SinkWriterParam,
        sink: SinkImpl,
        sink_param: SinkParam,
        columns: Vec<ColumnCatalog>,
        log_store_factory: F,
        chunk_size: usize,
        input_data_types: Vec<DataType>,
        rate_limit: Option<u32>,
    ) -> StreamExecutorResult<Self> {
        let sink_input_schema: Schema = columns
            .iter()
            .map(|column| Field::from(&column.column_desc))
            .collect();

        if let Some(col_dix) = sink_writer_param.extra_partition_col_idx {
            // Remove the partition column from the schema.
            assert_eq!(sink_input_schema.data_types(), {
                let mut data_type = info.schema.data_types();
                data_type.remove(col_dix);
                data_type
            });
        } else {
            assert_eq!(sink_input_schema.data_types(), info.schema.data_types());
        }

        let non_append_only_behavior = if !sink_param.sink_type.is_append_only() {
            let (stream_key, _) = compaction_key_and_kind(
                &info.stream_key,
                input.stream_kind(),
                sink_param.downstream_pk.as_deref(),
                sink_param.ignore_delete,
            );
            let pk_specified_and_matched = (sink_param.downstream_pk.as_ref())
                .is_some_and(|downstream_pk| stream_key.iter().all(|i| downstream_pk.contains(i)));
            let enabled = |key: &str| {
                (sink_param.properties.get(key)).is_some_and(|v| v.eq_ignore_ascii_case("true"))
            };
            // With `ignore_delete`, the changes are compacted by the downstream pk, which
            // `preserve_row_level_changes` forbids, and there are no deletes to move first.
            let force_compaction = enabled(SINK_USER_FORCE_COMPACTION)
                && !(sink_param.ignore_delete && enabled(SINK_USER_PRESERVE_ROW_LEVEL_CHANGES));
            Some(NonAppendOnlyBehavior {
                pk_specified_and_matched,
                force_compaction,
            })
        } else {
            None
        };

        tracing::info!(
            sink_id = %sink_param.sink_id,
            actor_id = %actor_context.id,
            ?non_append_only_behavior,
            "Sink executor info"
        );

        Ok(Self {
            actor_context,
            info,
            input,
            sink,
            input_columns: columns,
            sink_param,
            log_store_factory,
            sink_writer_param,
            chunk_size,
            input_data_types,
            non_append_only_behavior,
            rate_limit,
        })
    }

    fn execute_inner(self) -> BoxedMessageStream {
        let sink_id = self.sink_param.sink_id;
        let actor_id = self.actor_context.id;
        let fragment_id = self.actor_context.fragment_id;

        let metrics = self.actor_context.streaming_metrics.new_sink_exec_metrics(
            sink_id,
            actor_id,
            fragment_id,
        );

        let ignore_delete = self.sink_param.ignore_delete;
        let (stream_key, input_kind) = compaction_key_and_kind(
            &self.info.stream_key,
            self.input.stream_kind(),
            self.sink_param.downstream_pk.as_deref(),
            ignore_delete,
        );
        let input = self.input.execute();

        let input = input.inspect_ok(move |msg| {
            if let Message::Chunk(c) = msg {
                metrics.sink_input_row_count.inc_by(c.cardinality() as u64);
                metrics.sink_input_bytes.inc_by(c.estimated_size() as u64);
            }
        });

        let preserve_row_level_changes = (self.sink_param.properties)
            .get(SINK_USER_PRESERVE_ROW_LEVEL_CHANGES)
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        // The downstream pk whose inserts `ignore_delete` cannot take in the order they arrive.
        let unordered_downstream_pk = (self.sink_param.downstream_pk.clone()).filter(|pk| {
            ignore_delete
                && !self.sink_param.sink_type.is_append_only()
                && !self.info.stream_key.iter().all(|i| pk.contains(i))
        });

        let processed_input = if let Some(downstream_pk) = unordered_downstream_pk {
            Self::process_msg_live_rows_last(
                input,
                self.info.stream_key.clone(),
                downstream_pk,
                preserve_row_level_changes,
                self.chunk_size,
                self.input_data_types,
                metrics.sink_chunk_buffer_size,
            )
            .left_stream()
        } else {
            let input = if ignore_delete {
                // Drop UPDATE/DELETE messages if specified `ignore_delete` (formerly `force_append_only`).
                input
                    .map_ok(|msg| match msg {
                        Message::Chunk(chunk) => Message::Chunk(force_append_only(chunk)),
                        other => other,
                    })
                    .left_stream()
            } else {
                input.right_stream()
            };
            Self::process_msg(
                input,
                self.sink_param.sink_type,
                stream_key,
                self.chunk_size,
                self.input_data_types,
                input_kind,
                self.sink_param.downstream_pk.clone(),
                self.non_append_only_behavior,
                metrics.sink_chunk_buffer_size,
                preserve_row_level_changes,
                self.sink.is_blackhole(), // skip compact for blackhole for better benchmark results
            )
            .right_stream()
        };

        if self.sink.is_sink_into_table() {
            // TODO(hzxa21): support rate limit?
            processed_input.boxed()
        } else {
            let labels = [
                &actor_id.to_string(),
                &sink_id.to_string(),
                self.sink_param.sink_name.as_str(),
            ];
            let log_store_first_write_epoch = GLOBAL_SINK_METRICS
                .log_store_first_write_epoch
                .with_guarded_label_values(&labels);
            let log_store_latest_write_epoch = GLOBAL_SINK_METRICS
                .log_store_latest_write_epoch
                .with_guarded_label_values(&labels);
            let log_store_write_rows = GLOBAL_SINK_METRICS
                .log_store_write_rows
                .with_guarded_label_values(&labels);
            let log_writer_metrics = LogWriterMetrics {
                log_store_first_write_epoch,
                log_store_latest_write_epoch,
                log_store_write_rows,
            };

            let (rate_limit_tx, rate_limit_rx) = unbounded_channel();
            // Init the rate limit
            rate_limit_tx.send(self.rate_limit.into()).unwrap();

            let (rebuild_sink_tx, rebuild_sink_rx) = unbounded_channel();

            self.log_store_factory
                .build()
                .map(move |(log_reader, log_writer)| {
                    let write_log_stream = Self::execute_write_log(
                        processed_input,
                        log_writer.monitored(log_writer_metrics),
                        actor_id,
                        fragment_id,
                        sink_id,
                        rate_limit_tx,
                        rebuild_sink_tx,
                    );

                    let consume_log_stream_future = dispatch_sink!(self.sink, sink, {
                        let consume_log_stream = Self::execute_consume_log(
                            *sink,
                            log_reader,
                            self.input_columns,
                            self.sink_param,
                            self.sink_writer_param,
                            self.non_append_only_behavior,
                            self.actor_context,
                            rate_limit_rx,
                            rebuild_sink_rx,
                        )
                        .instrument_await(
                            await_tree::span!("consume_log (sink_id {sink_id})").long_running(),
                        )
                        .map_ok(|never| never); // unify return type to `Message`

                        consume_log_stream.boxed()
                    });
                    select(consume_log_stream_future.into_stream(), write_log_stream)
                })
                .into_stream()
                .flatten()
                .boxed()
        }
    }

    #[try_stream(ok = Message, error = StreamExecutorError)]
    async fn execute_write_log<W: LogWriter>(
        input: impl MessageStream,
        mut log_writer: W,
        actor_id: ActorId,
        fragment_id: FragmentId,
        sink_id: SinkId,
        rate_limit_tx: UnboundedSender<RateLimit>,
        rebuild_sink_tx: UnboundedSender<RebuildSinkMessage>,
    ) {
        pin_mut!(input);
        let barrier = expect_first_barrier(&mut input).await?;
        let epoch_pair = barrier.epoch;
        let is_pause_on_startup = barrier.is_pause_on_startup();
        // Propagate the first barrier
        yield Message::Barrier(barrier);

        log_writer.init(epoch_pair, is_pause_on_startup).await?;

        let mut is_paused = false;

        #[for_await]
        for msg in input {
            match msg? {
                Message::Watermark(w) => yield Message::Watermark(w),
                Message::Chunk(chunk) => {
                    assert!(
                        !is_paused,
                        "Actor {actor_id} should not receive any data after pause"
                    );
                    log_writer.write_chunk(chunk.clone()).await?;
                    yield Message::Chunk(chunk);
                }
                Message::Barrier(barrier) => {
                    let update_vnode_bitmap = barrier.as_update_vnode_bitmap(actor_id);
                    let schema_change = barrier.as_sink_schema_change(sink_id);
                    let wait_log_store_flush = barrier.should_flush_sink_log_store(sink_id);
                    if let Some(schema_change) = &schema_change {
                        info!(?schema_change, %sink_id, "sink receive schema change");
                    }
                    if wait_log_store_flush {
                        info!(%sink_id, "sink wait for log store flush");
                    }
                    let post_flush = log_writer
                        .flush_current_epoch(
                            barrier.epoch.curr,
                            FlushCurrentEpochOptions {
                                is_checkpoint: barrier.kind.is_checkpoint(),
                                new_vnode_bitmap: update_vnode_bitmap.clone(),
                                is_stop: barrier.is_stop(actor_id),
                                schema_change,
                                wait_log_store_flush,
                            },
                        )
                        .await?;

                    let mutation = barrier.mutation.clone();
                    yield Message::Barrier(barrier);
                    if F::REBUILD_SINK_ON_UPDATE_VNODE_BITMAP
                        && let Some(new_vnode_bitmap) = update_vnode_bitmap.clone()
                    {
                        let (tx, rx) = oneshot::channel();
                        rebuild_sink_tx
                            .send(RebuildSinkMessage::RebuildSink(new_vnode_bitmap, tx))
                            .map_err(|_| {
                                anyhow!("failed to send the rebuild-sink request to the reader")
                            })?;
                        rx.await
                            .map_err(|_| anyhow!("failed to wait for sink rebuild to finish"))?;
                    }
                    post_flush.post_yield_barrier().await?;

                    if let Some(mutation) = mutation.as_deref() {
                        match mutation {
                            Mutation::Pause => {
                                log_writer.pause()?;
                                is_paused = true;
                            }
                            Mutation::Resume => {
                                log_writer.resume()?;
                                is_paused = false;
                            }
                            Mutation::Throttle(fragment_to_apply) => {
                                if let Some(entry) = fragment_to_apply.get(&fragment_id)
                                    && entry.throttle_type() == ThrottleType::Sink
                                {
                                    tracing::info!(
                                        rate_limit = entry.rate_limit,
                                        "received sink rate limit on actor {actor_id}"
                                    );
                                    if let Err(e) = rate_limit_tx.send(entry.rate_limit.into()) {
                                        error!(
                                            error = %e.as_report(),
                                            "failed to send the sink rate limit update"
                                        );
                                        return Err(StreamExecutorError::from(
                                            e.to_report_string(),
                                        ));
                                    }
                                }
                            }
                            Mutation::ConnectorPropsChange(config) => {
                                if let Some(map) = config.get(&sink_id.as_raw_id())
                                    && let Err(e) = rebuild_sink_tx
                                        .send(RebuildSinkMessage::UpdateConfig(map.clone()))
                                {
                                    error!(
                                        error = %e.as_report(),
                                        "failed to send sink property updates"
                                    );
                                    return Err(StreamExecutorError::from(e.to_report_string()));
                                }
                            }
                            _ => (),
                        }
                    }
                }
            }
        }
    }

    /// With `ignore_delete` and a downstream pk that does not contain the stream key, buffers each
    /// epoch to emit its inserts in the order of [`live_rows_last`].
    #[try_stream(ok = Message, error = StreamExecutorError)]
    async fn process_msg_live_rows_last(
        input: impl MessageStream,
        stream_key: StreamKey,
        downstream_pk: Vec<usize>,
        preserve_row_level_changes: bool,
        chunk_size: usize,
        input_data_types: Vec<DataType>,
        sink_chunk_buffer_size_metrics: RelabeledAggregatedIntGauge,
    ) {
        let mut chunk_buffer = EstimatedVec::new();
        let mut watermark: Option<super::Watermark> = None;
        #[for_await]
        for msg in input {
            match msg? {
                Message::Watermark(w) => watermark = Some(w),
                Message::Chunk(c) => {
                    chunk_buffer.push(c);
                    sink_chunk_buffer_size_metrics.set(chunk_buffer.estimated_size() as i64);
                }
                Message::Barrier(barrier) => {
                    let chunks = mem::take(&mut chunk_buffer).into_inner();
                    let chunks = live_rows_last(chunks, &stream_key);
                    if preserve_row_level_changes {
                        // The target table sees every insert.
                        let mut chunk_builder =
                            StreamChunkBuilder::new(chunk_size, input_data_types.clone());
                        for chunk in chunks {
                            for (op, row) in chunk.rows() {
                                if let Some(c) = chunk_builder.append_row(op, row) {
                                    yield Message::Chunk(c);
                                }
                            }
                        }
                        if let Some(c) = chunk_builder.take() {
                            yield Message::Chunk(c);
                        }
                    } else {
                        // Keep the last insert of each downstream pk.
                        let compactor = StreamChunkCompactor::new(
                            downstream_pk.clone(),
                            chunks,
                            StreamKind::Upsert,
                        );
                        for c in compactor
                            .into_compacted_chunks_reconstructed::<{ output_kind::UPSERT }>(
                                chunk_size,
                                input_data_types.clone(),
                                InconsistencyBehavior::Warn,
                            )
                        {
                            yield Message::Chunk(c);
                        }
                    }
                    if let Some(w) = mem::take(&mut watermark) {
                        yield Message::Watermark(w)
                    }
                    yield Message::Barrier(barrier);
                }
            }
        }
    }

    #[expect(clippy::too_many_arguments)]
    #[try_stream(ok = Message, error = StreamExecutorError)]
    async fn process_msg(
        input: impl MessageStream,
        sink_type: SinkType,
        stream_key: StreamKey,
        chunk_size: usize,
        input_data_types: Vec<DataType>,
        input_kind: StreamKind,
        downstream_pk: Option<Vec<usize>>,
        non_append_only_behavior: Option<NonAppendOnlyBehavior>,
        sink_chunk_buffer_size_metrics: RelabeledAggregatedIntGauge,
        preserve_row_level_changes: bool,
        skip_compact: bool,
    ) {
        // To reorder records, we need to buffer chunks of the entire epoch.
        if let Some(b) = non_append_only_behavior
            && b.should_reorder_records()
        {
            assert_matches!(sink_type, SinkType::Upsert | SinkType::Retract);

            let mut chunk_buffer = EstimatedVec::new();
            let mut watermark: Option<super::Watermark> = None;
            #[for_await]
            for msg in input {
                match msg? {
                    Message::Watermark(w) => watermark = Some(w),
                    Message::Chunk(c) => {
                        chunk_buffer.push(c);
                        sink_chunk_buffer_size_metrics.set(chunk_buffer.estimated_size() as i64);
                    }
                    Message::Barrier(barrier) => {
                        let chunks = mem::take(&mut chunk_buffer).into_inner();

                        // 1. Compact the chunk based on the **stream key**, so that we have at most 2 rows for each
                        //    stream key. Then, move all delete records to the front.
                        //    With a downstream pk, keep the old row of each update: on this path an update may
                        //    change the downstream pk, and the old one must still be deleted. Changes on the same
                        //    downstream pk are folded below. Upsert input is excluded, as its old rows only
                        //    guarantee the stream key columns, so the old downstream pk is unknown.
                        let mut delete_chunks = vec![];
                        let mut insert_chunks = vec![];

                        let compactor =
                            StreamChunkCompactor::new(stream_key.clone(), chunks, input_kind);
                        let compacted =
                            if downstream_pk.is_some() && input_kind != StreamKind::Upsert {
                                compactor.into_compacted_chunks_inline::<{ output_kind::RETRACT }>(
                                    InconsistencyBehavior::Panic,
                                )
                            } else {
                                dispatch_output_kind!(sink_type, KIND, {
                                    compactor.into_compacted_chunks_inline::<KIND>(
                                        InconsistencyBehavior::Panic,
                                    )
                                })
                            };
                        for c in compacted {
                            let chunk = force_delete_only(c.clone());
                            if chunk.cardinality() > 0 {
                                delete_chunks.push(chunk);
                            }
                            let chunk = force_append_only(c);
                            if chunk.cardinality() > 0 {
                                insert_chunks.push(chunk);
                            }
                        }
                        // 2. If user specifies a primary key, compact the chunk based on the **downstream pk**
                        //    to eliminate any unnecessary updates to external systems. This also rewrites the
                        //    `DELETE` and `INSERT` operations on the same key into `UPDATE` operations, which
                        //    usually have more efficient implementation.
                        //    Skip this when the target table has special conflict semantics. In that case, the
                        //    target table must observe every row-level change instead of a pre-compacted final state.
                        if let Some(downstream_pk) = &downstream_pk
                            && !preserve_row_level_changes
                        {
                            let chunks = delete_chunks
                                .into_iter()
                                .chain(insert_chunks.into_iter())
                                .collect();
                            // With a downstream pk, the first stage retains retract updates,
                            // so this stage has the same input semantics as the original stream.
                            let chunks = dispatch_output_kind!(sink_type, KIND, {
                                StreamChunkCompactor::new(downstream_pk.clone(), chunks, input_kind)
                                    .into_compacted_chunks_reconstructed::<KIND>(
                                        chunk_size,
                                        input_data_types.clone(),
                                        // When compacting based on user provided primary key, we should never panic
                                        // on inconsistency in case the user provided primary key is not unique.
                                        InconsistencyBehavior::Warn,
                                    )
                            });
                            for c in chunks {
                                yield Message::Chunk(c);
                            }
                        } else {
                            if let Some(downstream_pk) = &downstream_pk
                                && compact_output_kind(sink_type) == output_kind::UPSERT
                            {
                                delete_chunks = drop_deletes_of_reinserted_keys(
                                    delete_chunks,
                                    &insert_chunks,
                                    downstream_pk,
                                );
                            }
                            let mut chunk_builder =
                                StreamChunkBuilder::new(chunk_size, input_data_types.clone());
                            for chunk in delete_chunks.into_iter().chain(insert_chunks) {
                                for (op, row) in chunk.rows() {
                                    if let Some(c) = chunk_builder.append_row(op, row) {
                                        yield Message::Chunk(c);
                                    }
                                }
                            }

                            if let Some(c) = chunk_builder.take() {
                                yield Message::Chunk(c);
                            }
                        };

                        // 3. Forward watermark and barrier.
                        if let Some(w) = mem::take(&mut watermark) {
                            yield Message::Watermark(w)
                        }
                        yield Message::Barrier(barrier);
                    }
                }
            }
        } else {
            // In this branch, we don't need to reorder records, either because the stream key matches
            // the downstream pk, or the sink is append-only.
            #[for_await]
            for msg in input {
                match msg? {
                    Message::Watermark(w) => yield Message::Watermark(w),
                    Message::Chunk(mut chunk) => {
                        // Compact the chunk to eliminate any unnecessary updates to external systems.
                        // This should be performed against the downstream pk, not the stream key, to
                        // ensure correct retract/upsert semantics from the downstream's perspective.
                        if !sink_type.is_append_only()
                            && let Some(downstream_pk) = &downstream_pk
                        {
                            if preserve_row_level_changes {
                                // Preserve every row-level change so the target table can apply its
                                // own conflict semantics.
                            } else if skip_compact {
                                // We can only skip compaction if the keys are exactly the same, not just
                                // matching by being a subset.
                                assert_eq!(&stream_key, downstream_pk);
                            } else {
                                chunk = dispatch_output_kind!(sink_type, KIND, {
                                    compact_chunk_inline::<KIND>(
                                        chunk,
                                        downstream_pk,
                                        input_kind,
                                        // When compacting based on user provided primary key, we should never panic
                                        // on inconsistency in case the user provided primary key is not unique.
                                        InconsistencyBehavior::Warn,
                                    )
                                });
                            }
                        }
                        yield Message::Chunk(chunk);
                    }
                    Message::Barrier(barrier) => {
                        yield Message::Barrier(barrier);
                    }
                }
            }
        }
    }

    #[expect(clippy::too_many_arguments)]
    async fn execute_consume_log<S: Sink, R: LogReader>(
        mut sink: S,
        log_reader: R,
        columns: Vec<ColumnCatalog>,
        mut sink_param: SinkParam,
        mut sink_writer_param: SinkWriterParam,
        non_append_only_behavior: Option<NonAppendOnlyBehavior>,
        actor_context: ActorContextRef,
        rate_limit_rx: UnboundedReceiver<RateLimit>,
        mut rebuild_sink_rx: UnboundedReceiver<RebuildSinkMessage>,
    ) -> StreamExecutorResult<!> {
        let mut visible_columns = columns
            .iter()
            .enumerate()
            .filter_map(|(idx, column)| (!column.is_hidden).then_some(idx))
            .collect_vec();

        let needs_projection = visible_columns.len() != columns.len();

        if needs_projection
            && let Some(extra_partition_col_idx) = sink_writer_param.extra_partition_col_idx
        {
            // The extra partition column is appended after all normal sink columns.
            debug_assert_eq!(extra_partition_col_idx, columns.len());
            sink_writer_param.extra_partition_col_idx = Some(visible_columns.len());
            visible_columns.push(extra_partition_col_idx);
        }

        let labels = [
            &actor_context.id.to_string(),
            sink_writer_param.connector.as_str(),
            &sink_writer_param.sink_id.to_string(),
            sink_writer_param.sink_name.as_str(),
        ];
        let log_store_reader_wait_new_future_duration_ns = GLOBAL_SINK_METRICS
            .log_store_reader_wait_new_future_duration_ns
            .with_guarded_label_values(&labels);
        let log_store_read_rows = GLOBAL_SINK_METRICS
            .log_store_read_rows
            .with_guarded_label_values(&labels);
        let log_store_read_bytes = GLOBAL_SINK_METRICS
            .log_store_read_bytes
            .with_guarded_label_values(&labels);
        let log_store_latest_read_epoch = GLOBAL_SINK_METRICS
            .log_store_latest_read_epoch
            .with_guarded_label_values(&labels);
        let metrics = LogReaderMetrics {
            log_store_latest_read_epoch,
            log_store_read_rows,
            log_store_read_bytes,
            log_store_reader_wait_new_future_duration_ns,
        };

        let downstream_pk = sink_param.downstream_pk.clone();

        let mut log_reader = log_reader
            .transform_chunk(move |chunk| {
                let chunk = if let Some(b) = non_append_only_behavior
                    && b.should_compact_in_log_reader()
                {
                    // This guarantees that user has specified a `downstream_pk`.
                    let downstream_pk = downstream_pk.as_ref().unwrap();
                    dispatch_output_kind!(sink_param.sink_type, KIND, {
                        compact_chunk_inline::<KIND>(
                            chunk,
                            downstream_pk,
                            // Writer-side compaction has already converted updates for upsert sinks.
                            if sink_param.sink_type == SinkType::Upsert {
                                StreamKind::Upsert
                            } else {
                                StreamKind::Retract
                            },
                            // When compacting based on user provided primary key, we should never panic
                            // on inconsistency in case the user provided primary key is not unique.
                            InconsistencyBehavior::Warn,
                        )
                    })
                } else {
                    chunk
                };
                if needs_projection {
                    // Do projection here because we may have columns that aren't visible to
                    // the downstream.
                    chunk.project(&visible_columns)
                } else {
                    chunk
                }
            })
            .monitored(metrics)
            .rate_limited(rate_limit_rx);

        log_reader.init().await?;
        let mut retry_backoff = sink_retry_backoff();
        loop {
            // Boxed so that `drop` below releases its borrows on `log_reader` and `sink`.
            let mut future = Box::pin(async {
                loop {
                    let attempt_started_at = Instant::now();
                    let e = sink
                        .new_log_sinker(sink_writer_param.clone())
                        .and_then(|log_sinker| log_sinker.consume_log_and_sink(&mut log_reader))
                        .await
                        .into_err();
                    let attempt_duration = attempt_started_at.elapsed();
                    GLOBAL_ERROR_METRICS.user_sink_error.report([
                        "sink_executor_error".to_owned(),
                        sink_param.sink_id.to_string(),
                        sink_param.sink_name.clone(),
                        actor_context.fragment_id.to_string(),
                    ]);

                    if let Some(meta_client) = sink_writer_param.meta_client.as_ref() {
                        meta_client
                            .add_sink_fail_evet_log(
                                sink_writer_param.sink_id,
                                sink_writer_param.sink_name.clone(),
                                sink_writer_param.connector.clone(),
                                e.to_report_string(),
                            )
                            .await;
                    }

                    if F::ALLOW_REWIND {
                        match log_reader.rewind().await {
                            Ok(()) => {
                                if attempt_duration >= SINK_RETRY_BACKOFF_RESET_INTERVAL {
                                    retry_backoff = sink_retry_backoff();
                                }
                                let retry_delay =
                                    retry_backoff.next().expect("retry strategy is infinite");
                                error!(
                                    error = %e.as_report(),
                                    executor_id = %sink_writer_param.executor_id,
                                    sink_id = %sink_param.sink_id,
                                    ?retry_delay,
                                    "reset log reader stream successfully after sink error; retrying after backoff"
                                );
                                tokio::time::sleep(retry_delay).await;
                                Ok(())
                            }
                            Err(rewind_err) => {
                                error!(
                                    error = %rewind_err.as_report(),
                                    "failed to rewind the log reader"
                                );
                                Err(e)
                            }
                        }
                    } else {
                        Err(e)
                    }
                    .map_err(|e| StreamExecutorError::from((e, sink_param.sink_id)))?;
                }
            });
            let message = loop {
                select! {
                    result = &mut future => {
                        let Err(e): StreamExecutorResult<!> = result;
                        return Err(e);
                    }
                    result = rebuild_sink_rx.recv() => {
                        let message = result.ok_or_else(|| anyhow!("failed to receive rebuild sink notify"))?;
                        // Dropping the consumer costs a rewind, or a recovery when the log
                        // reader cannot rewind. Not worth it for an update that changes nothing.
                        if let RebuildSinkMessage::UpdateConfig(config) = &message
                            && !sink_config_has_changes(&sink_param.properties, config)
                        {
                            info!(
                                executor_id = %sink_writer_param.executor_id,
                                sink_id = %sink_param.sink_id,
                                "skip alter sink config because properties are unchanged"
                            );
                            continue;
                        }
                        break message;
                    }
                }
            };
            drop(future);
            match message {
                RebuildSinkMessage::RebuildSink(new_vnode, notify) => {
                    sink_writer_param.vnode_bitmap = (*new_vnode).clone();
                    if notify.send(()).is_err() {
                        warn!("failed to notify rebuild sink");
                    }
                    log_reader.init().await?;
                }
                RebuildSinkMessage::UpdateConfig(config) => {
                    if F::ALLOW_REWIND {
                        match log_reader.rewind().await {
                            Ok(()) => {
                                sink_param.properties.extend(config);
                                sink = TryFrom::try_from(sink_param.clone()).map_err(|e| StreamExecutorError::from((e, sink_param.sink_id)))?;
                                info!(
                                    executor_id = %sink_writer_param.executor_id,
                                    sink_id = %sink_param.sink_id,
                                    "alter sink config successfully with rewind"
                                );
                                Ok(())
                            }
                            Err(rewind_err) => {
                                error!(
                                    error = %rewind_err.as_report(),
                                    "failed to rewind the log reader for ALTER SINK CONFIG"
                                );
                                Err(anyhow!("failed to rewind the log after ALTER SINK CONFIG").into())
                            }
                        }
                    } else {
                        sink_param.properties.extend(config);
                        sink = TryFrom::try_from(sink_param.clone()).map_err(|e| StreamExecutorError::from((e, sink_param.sink_id)))?;
                        Err(anyhow!("This is not an actual error condition. The system is intentionally triggering recovery procedures to ensure ALTER SINK CONFIG are fully applied.").into())
                    }
                    .map_err(|e| StreamExecutorError::from((e, sink_param.sink_id)))?;
                }
            }
        }
    }
}

enum RebuildSinkMessage {
    RebuildSink(Arc<Bitmap>, oneshot::Sender<()>),
    UpdateConfig(HashMap<String, String>),
}

fn sink_config_has_changes(
    current: &BTreeMap<String, String>,
    incoming: &HashMap<String, String>,
) -> bool {
    incoming
        .iter()
        .any(|(key, value)| current.get(key) != Some(value))
}

impl<F: LogStoreFactory> Execute for SinkExecutor<F> {
    fn execute(self: Box<Self>) -> BoxedMessageStream {
        self.execute_inner()
    }
}

#[cfg(test)]
mod test {
    use std::future::pending;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use risingwave_common::catalog::{ColumnDesc, ColumnId};
    use risingwave_common::util::epoch::test_epoch;
    use risingwave_connector::sink::build_sink;
    use risingwave_connector::sink::log_store::{LogStoreReadItem, LogStoreResult, TruncateOffset};
    use risingwave_connector::sink::trivial::BlackHoleSink;
    use tokio::sync::Notify;

    use super::*;
    use crate::common::log_store_impl::in_mem::{
        BoundedInMemLogStoreFactory, BoundedInMemLogStoreWriter,
    };
    use crate::executor::test_utils::*;

    #[derive(Default)]
    struct RewindRequiredLogReaderState {
        start_count: AtomicUsize,
        rewind_count: AtomicUsize,
        started: Notify,
    }

    impl RewindRequiredLogReaderState {
        async fn wait_for_start_count(&self, expected: usize) {
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let started = self.started.notified();
                    if self.start_count.load(Ordering::SeqCst) >= expected {
                        break;
                    }
                    started.await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("log reader was not started {expected} times"));
        }
    }

    struct RewindRequiredLogReader {
        is_reset: bool,
        state: Arc<RewindRequiredLogReaderState>,
    }

    impl LogReader for RewindRequiredLogReader {
        async fn init(&mut self) -> LogStoreResult<()> {
            self.is_reset = true;
            Ok(())
        }

        async fn start_from(&mut self, _start_offset: Option<u64>) -> LogStoreResult<()> {
            assert!(
                self.is_reset,
                "log reader must be rewound before restarting"
            );
            self.is_reset = false;
            self.state.start_count.fetch_add(1, Ordering::SeqCst);
            self.state.started.notify_waiters();
            Ok(())
        }

        async fn next_item(&mut self) -> LogStoreResult<(u64, LogStoreReadItem)> {
            pending().await
        }

        fn truncate(&mut self, _offset: TruncateOffset) -> LogStoreResult<()> {
            Ok(())
        }

        async fn rewind(&mut self) -> LogStoreResult<()> {
            self.is_reset = true;
            self.state.rewind_count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    struct TestLogStoreFactory<const CAN_REWIND: bool>;

    impl<const CAN_REWIND: bool> LogStoreFactory for TestLogStoreFactory<CAN_REWIND> {
        type Reader = RewindRequiredLogReader;
        type Writer = BoundedInMemLogStoreWriter;

        const ALLOW_REWIND: bool = CAN_REWIND;
        const REBUILD_SINK_ON_UPDATE_VNODE_BITMAP: bool = false;

        async fn build(self) -> (Self::Reader, Self::Writer) {
            unreachable!()
        }
    }

    fn sink_param_for_config_update_test() -> SinkParam {
        SinkParam {
            sink_id: 0.into(),
            sink_name: "test".into(),
            properties: BTreeMap::from([
                ("connector".to_owned(), "blackhole".to_owned()),
                ("commit_checkpoint_interval".to_owned(), "1".to_owned()),
            ]),
            columns: vec![],
            downstream_pk: None,
            sink_type: SinkType::AppendOnly,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        }
    }

    #[test]
    fn test_sink_config_has_changes() {
        let current = BTreeMap::from([
            ("connector".to_owned(), "blackhole".to_owned()),
            ("commit_checkpoint_interval".to_owned(), "1".to_owned()),
        ]);

        assert!(!sink_config_has_changes(
            &current,
            &HashMap::from([("commit_checkpoint_interval".to_owned(), "1".to_owned())])
        ));
        assert!(sink_config_has_changes(
            &current,
            &HashMap::from([("commit_checkpoint_interval".to_owned(), "2".to_owned())])
        ));
        assert!(sink_config_has_changes(
            &current,
            &HashMap::from([("force_append_only".to_owned(), "true".to_owned())])
        ));
    }

    fn no_op_config_update() -> RebuildSinkMessage {
        RebuildSinkMessage::UpdateConfig(HashMap::from([(
            "commit_checkpoint_interval".to_owned(),
            "1".to_owned(),
        )]))
    }

    fn changed_config_update() -> RebuildSinkMessage {
        RebuildSinkMessage::UpdateConfig(HashMap::from([(
            "commit_checkpoint_interval".to_owned(),
            "2".to_owned(),
        )]))
    }

    async fn assert_no_op_config_update_keeps_consuming<const CAN_REWIND: bool>() {
        let sink_param = sink_param_for_config_update_test();
        let sink = BlackHoleSink::try_from(sink_param.clone()).unwrap();
        let state = Arc::new(RewindRequiredLogReaderState::default());
        let log_reader = RewindRequiredLogReader {
            is_reset: false,
            state: state.clone(),
        };
        let (rate_limit_tx, rate_limit_rx) = unbounded_channel();
        let (rebuild_sink_tx, rebuild_sink_rx) = unbounded_channel();

        let consume_log = SinkExecutor::<TestLogStoreFactory<CAN_REWIND>>::execute_consume_log(
            sink,
            log_reader,
            vec![],
            sink_param,
            SinkWriterParam::for_test(),
            None,
            ActorContext::for_test(0),
            rate_limit_rx,
            rebuild_sink_rx,
        );
        tokio::pin!(consume_log);

        tokio::select! {
            result = &mut consume_log => panic!("log consumer exited unexpectedly: {result:?}"),
            () = state.wait_for_start_count(1) => {},
        }

        rebuild_sink_tx.send(no_op_config_update()).unwrap();

        // Messages are handled in order, so an acknowledged rebuild proves the consumer survived
        // the no-op update.
        let (notify_tx, notify_rx) = oneshot::channel();
        rebuild_sink_tx
            .send(RebuildSinkMessage::RebuildSink(
                Arc::new(Bitmap::ones(1)),
                notify_tx,
            ))
            .unwrap();
        tokio::select! {
            result = &mut consume_log => panic!("log consumer exited unexpectedly: {result:?}"),
            result = notify_rx => result.expect("rebuild sink should be acknowledged"),
        }

        assert_eq!(state.rewind_count.load(Ordering::SeqCst), 0);
        drop(rate_limit_tx);
    }

    #[tokio::test]
    async fn test_no_op_sink_config_update_keeps_consuming_with_rewind() {
        assert_no_op_config_update_keeps_consuming::<true>().await;
    }

    #[tokio::test]
    async fn test_no_op_sink_config_update_keeps_consuming_without_rewind() {
        assert_no_op_config_update_keeps_consuming::<false>().await;
    }

    #[tokio::test]
    async fn test_sink_config_update_rewinds_log_reader() {
        let sink_param = sink_param_for_config_update_test();
        let sink = BlackHoleSink::try_from(sink_param.clone()).unwrap();
        let state = Arc::new(RewindRequiredLogReaderState::default());
        let log_reader = RewindRequiredLogReader {
            is_reset: false,
            state: state.clone(),
        };
        let (rate_limit_tx, rate_limit_rx) = unbounded_channel();
        let (rebuild_sink_tx, rebuild_sink_rx) = unbounded_channel();

        let consume_log = SinkExecutor::<TestLogStoreFactory<true>>::execute_consume_log(
            sink,
            log_reader,
            vec![],
            sink_param,
            SinkWriterParam::for_test(),
            None,
            ActorContext::for_test(0),
            rate_limit_rx,
            rebuild_sink_rx,
        );
        tokio::pin!(consume_log);

        tokio::select! {
            result = &mut consume_log => panic!("log consumer exited unexpectedly: {result:?}"),
            () = state.wait_for_start_count(1) => {},
        }

        rebuild_sink_tx.send(changed_config_update()).unwrap();

        tokio::select! {
            result = &mut consume_log => panic!("log consumer exited unexpectedly: {result:?}"),
            () = state.wait_for_start_count(2) => {},
        }

        assert_eq!(state.rewind_count.load(Ordering::SeqCst), 1);
        drop(rate_limit_tx);
    }

    #[tokio::test]
    async fn test_sink_config_update_triggers_recovery_without_rewind() {
        let sink_param = sink_param_for_config_update_test();
        let sink = BlackHoleSink::try_from(sink_param.clone()).unwrap();
        let state = Arc::new(RewindRequiredLogReaderState::default());
        let log_reader = RewindRequiredLogReader {
            is_reset: false,
            state: state.clone(),
        };
        let (rate_limit_tx, rate_limit_rx) = unbounded_channel();
        let (rebuild_sink_tx, rebuild_sink_rx) = unbounded_channel();

        let consume_log = SinkExecutor::<TestLogStoreFactory<false>>::execute_consume_log(
            sink,
            log_reader,
            vec![],
            sink_param,
            SinkWriterParam::for_test(),
            None,
            ActorContext::for_test(0),
            rate_limit_rx,
            rebuild_sink_rx,
        );
        tokio::pin!(consume_log);

        tokio::select! {
            result = &mut consume_log => panic!("log consumer exited unexpectedly: {result:?}"),
            () = state.wait_for_start_count(1) => {},
        }

        rebuild_sink_tx.send(changed_config_update()).unwrap();

        tokio::time::timeout(Duration::from_secs(5), consume_log)
            .await
            .expect("log consumer should trigger recovery")
            .expect_err("log consumer should return an error");
        assert_eq!(state.start_count.load(Ordering::SeqCst), 1);
        assert_eq!(state.rewind_count.load(Ordering::SeqCst), 0);
        drop(rate_limit_tx);
    }

    #[test]
    fn test_sink_retry_backoff_is_bounded() {
        let mut retry_backoff = sink_retry_backoff();
        for max_delay in [1, 2, 4, 8, 16, 30, 30].map(Duration::from_secs) {
            assert!(retry_backoff.next().expect("retry strategy is infinite") <= max_delay);
        }
    }

    #[tokio::test]
    async fn test_force_append_only_sink() {
        use risingwave_common::array::StreamChunkTestExt;
        use risingwave_common::array::stream_chunk::StreamChunk;
        use risingwave_common::types::DataType;

        use crate::executor::Barrier;

        let properties = maplit::btreemap! {
            "connector".into() => "blackhole".into(),
            "type".into() => "append-only".into(),
            "force_append_only".into() => "true".into()
        };

        // We have two visible columns and one hidden column. The hidden column will be pruned out
        // within the sink executor.
        let columns = vec![
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(0), DataType::Int64),
                is_hidden: false,
            },
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(1), DataType::Int64),
                is_hidden: false,
            },
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(2), DataType::Int64),
                is_hidden: true,
            },
        ];
        let schema: Schema = columns
            .iter()
            .map(|column| Field::from(column.column_desc.clone()))
            .collect();
        let stream_key = vec![0];

        let source = MockSource::with_messages(vec![
            Message::Barrier(Barrier::new_test_barrier(test_epoch(1))),
            Message::Chunk(std::mem::take(&mut StreamChunk::from_pretty(
                " I I I
                    + 3 2 1",
            ))),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(2))),
            Message::Chunk(std::mem::take(&mut StreamChunk::from_pretty(
                "  I I I
                    U- 3 2 1
                    U+ 3 4 1
                     + 5 6 7",
            ))),
            Message::Chunk(std::mem::take(&mut StreamChunk::from_pretty(
                " I I I
                    - 5 6 7",
            ))),
        ])
        .into_executor(schema.clone(), stream_key.clone());

        let sink_param = SinkParam {
            sink_id: 0.into(),
            sink_name: "test".into(),
            properties,

            columns: columns
                .iter()
                .filter(|col| !col.is_hidden)
                .map(|col| col.column_desc.clone())
                .collect(),
            downstream_pk: Some(stream_key.clone()),
            sink_type: SinkType::AppendOnly,
            ignore_delete: true,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let info = ExecutorInfo::for_test(schema, stream_key, "SinkExecutor".to_owned(), 0);

        let sink = build_sink(sink_param.clone()).unwrap();

        let sink_executor = SinkExecutor::new(
            ActorContext::for_test(0),
            info,
            source,
            SinkWriterParam::for_test(),
            sink,
            sink_param,
            columns.clone(),
            BoundedInMemLogStoreFactory::for_test(1),
            1024,
            vec![DataType::Int32, DataType::Int32, DataType::Int32],
            None,
        )
        .unwrap();

        let mut executor = sink_executor.boxed().execute();

        // Barrier message.
        executor.next().await.unwrap().unwrap();

        let chunk_msg = executor.next().await.unwrap().unwrap();
        assert_eq!(
            chunk_msg.into_chunk().unwrap().compact_vis(),
            StreamChunk::from_pretty(
                " I I I
                + 3 2 1",
            )
        );

        // Barrier message.
        executor.next().await.unwrap().unwrap();

        let chunk_msg = executor.next().await.unwrap().unwrap();
        assert_eq!(
            chunk_msg.into_chunk().unwrap().compact_vis(),
            StreamChunk::from_pretty(
                " I I I
                + 3 4 1
                + 5 6 7",
            )
        );

        // Should not receive the third stream chunk message because the force-append-only sink
        // executor will drop all DELETE messages.

        // The last barrier message.
        executor.next().await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn stream_key_sink_pk_mismatch_upsert() {
        stream_key_sink_pk_mismatch(SinkType::Upsert).await;
    }

    #[tokio::test]
    async fn stream_key_sink_pk_mismatch_retract() {
        stream_key_sink_pk_mismatch(SinkType::Retract).await;
    }

    async fn stream_key_sink_pk_mismatch(sink_type: SinkType) {
        use risingwave_common::array::StreamChunkTestExt;
        use risingwave_common::array::stream_chunk::StreamChunk;
        use risingwave_common::types::DataType;

        use crate::executor::Barrier;

        let properties = maplit::btreemap! {
            "connector".into() => "blackhole".into(),
        };

        // We have two visible columns and one hidden column. The hidden column will be pruned out
        // within the sink executor.
        let columns = vec![
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(0), DataType::Int64),
                is_hidden: false,
            },
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(1), DataType::Int64),
                is_hidden: false,
            },
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(2), DataType::Int64),
                is_hidden: true,
            },
        ];
        let schema: Schema = columns
            .iter()
            .map(|column| Field::from(column.column_desc.clone()))
            .collect();

        let source = MockSource::with_messages(vec![
            Message::Barrier(Barrier::new_test_barrier(test_epoch(1))),
            Message::Chunk(std::mem::take(&mut StreamChunk::from_pretty(
                " I I I
                    + 1 1 10",
            ))),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(2))),
            Message::Chunk(std::mem::take(&mut StreamChunk::from_pretty(
                " I I I
                    + 1 3 30",
            ))),
            Message::Chunk(std::mem::take(&mut StreamChunk::from_pretty(
                " I I I
                    + 1 2 20
                    - 1 2 20",
            ))),
            Message::Chunk(std::mem::take(&mut StreamChunk::from_pretty(
                " I I I
                    - 1 1 10
                    + 1 1 40",
            ))),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(3))),
        ])
        .into_executor(schema.clone(), vec![0, 1]);

        let sink_param = SinkParam {
            sink_id: 0.into(),
            sink_name: "test".into(),
            properties,

            columns: columns
                .iter()
                .filter(|col| !col.is_hidden)
                .map(|col| col.column_desc.clone())
                .collect(),
            downstream_pk: Some(vec![0]),
            sink_type,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let info = ExecutorInfo::for_test(schema, vec![0, 1], "SinkExecutor".to_owned(), 0);

        let sink = build_sink(sink_param.clone()).unwrap();

        let sink_executor = SinkExecutor::new(
            ActorContext::for_test(0),
            info,
            source,
            SinkWriterParam::for_test(),
            sink,
            sink_param,
            columns.clone(),
            BoundedInMemLogStoreFactory::for_test(1),
            1024,
            vec![DataType::Int64, DataType::Int64, DataType::Int64],
            None,
        )
        .unwrap();

        let mut executor = sink_executor.boxed().execute();

        // Barrier message.
        executor.next().await.unwrap().unwrap();

        let chunk_msg = executor.next().await.unwrap().unwrap();
        assert_eq!(
            chunk_msg.into_chunk().unwrap().compact_vis(),
            StreamChunk::from_pretty(
                " I I I
                + 1 1 10",
            )
        );

        // Barrier message.
        executor.next().await.unwrap().unwrap();

        let chunk_msg = executor.next().await.unwrap().unwrap();
        let expected = match sink_type {
            SinkType::Retract => StreamChunk::from_pretty(
                " I I I
                U- 1 1 10
                U+ 1 1 40",
            ),
            SinkType::Upsert => StreamChunk::from_pretty(
                " I I I
                + 1 1 40", // For upsert format, there won't be `U- 1 1 10`.
            ),
            _ => unreachable!(),
        };
        assert_eq!(chunk_msg.into_chunk().unwrap().compact_vis(), expected);

        // The last barrier message.
        executor.next().await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_sink_into_table_preserves_special_conflict_rows_for_mismatched_pk() {
        use risingwave_common::array::StreamChunkTestExt;
        use risingwave_common::array::stream_chunk::StreamChunk;
        use risingwave_common::types::DataType;

        use crate::executor::Barrier;

        let properties = maplit::btreemap! {
            "connector".into() => "table".into(),
            SINK_USER_PRESERVE_ROW_LEVEL_CHANGES.into() => "true".into(),
        };

        let columns = vec![
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(0), DataType::Int64),
                is_hidden: false,
            },
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(1), DataType::Int64),
                is_hidden: false,
            },
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(2), DataType::Int64),
                is_hidden: false,
            },
        ];
        let schema: Schema = columns
            .iter()
            .map(|column| Field::from(column.column_desc.clone()))
            .collect();

        let source = MockSource::with_messages(vec![
            Message::Barrier(Barrier::new_test_barrier(test_epoch(1))),
            Message::Chunk(StreamChunk::from_pretty(
                " I  I  I
                  + 1 10  1",
            )),
            Message::Chunk(StreamChunk::from_pretty(
                " I  I  I
                  + 1 20  2",
            )),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(2))),
            // Downstream key 1 moves to a new stream key, while downstream key 2 is really deleted.
            Message::Chunk(StreamChunk::from_pretty(
                " I  I  I
                  - 1 10  1
                  - 1 20  2
                  + 1 30  3
                  - 2 50  5",
            )),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(3))),
        ])
        .into_executor(schema.clone(), vec![0, 2]);

        let sink_param = SinkParam {
            sink_id: 0.into(),
            sink_name: "test".into(),
            properties,
            columns: columns.iter().map(|col| col.column_desc.clone()).collect(),
            downstream_pk: Some(vec![0]),
            sink_type: SinkType::Upsert,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let info = ExecutorInfo::for_test(schema, vec![0, 2], "SinkExecutor".to_owned(), 0);
        let sink = build_sink(sink_param.clone()).unwrap();

        let sink_executor = SinkExecutor::new(
            ActorContext::for_test(0),
            info,
            source,
            SinkWriterParam::for_test(),
            sink,
            sink_param,
            columns,
            BoundedInMemLogStoreFactory::for_test(1),
            1024,
            vec![DataType::Int64, DataType::Int64, DataType::Int64],
            None,
        )
        .unwrap();

        let mut executor = sink_executor.boxed().execute();

        executor.next().await.unwrap().unwrap();

        let chunk_msg = executor.next().await.unwrap().unwrap();
        assert_eq!(
            chunk_msg.into_chunk().unwrap().compact_vis(),
            StreamChunk::from_pretty(
                " I  I  I
                  + 1 10  1
                  + 1 20  2",
            )
        );

        executor.next().await.unwrap().unwrap();

        let chunk_msg = executor.next().await.unwrap().unwrap();
        assert_eq!(
            chunk_msg.into_chunk().unwrap().compact_vis(),
            StreamChunk::from_pretty(
                " I  I  I
                  - 2 50  5
                  + 1 30  3",
            )
        );

        executor.next().await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_sink_into_table_keeps_default_compaction_without_special_conflict_semantics() {
        use risingwave_common::array::StreamChunkTestExt;
        use risingwave_common::array::stream_chunk::StreamChunk;
        use risingwave_common::types::DataType;

        use crate::executor::Barrier;

        let properties = maplit::btreemap! {
            "connector".into() => "table".into(),
        };

        let columns = vec![
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(0), DataType::Int64),
                is_hidden: false,
            },
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(1), DataType::Int64),
                is_hidden: false,
            },
        ];
        let schema: Schema = columns
            .iter()
            .map(|column| Field::from(column.column_desc.clone()))
            .collect();

        let source = MockSource::with_messages(vec![
            Message::Barrier(Barrier::new_test_barrier(test_epoch(1))),
            Message::Chunk(StreamChunk::from_pretty(
                " I  I
                  + 1 10
                  + 1 20",
            )),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(2))),
        ])
        .into_executor(schema.clone(), vec![0]);

        let sink_param = SinkParam {
            sink_id: 0.into(),
            sink_name: "test".into(),
            properties,
            columns: columns.iter().map(|col| col.column_desc.clone()).collect(),
            downstream_pk: Some(vec![0]),
            sink_type: SinkType::Upsert,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let info = ExecutorInfo::for_test(schema, vec![0], "SinkExecutor".to_owned(), 0);
        let sink = build_sink(sink_param.clone()).unwrap();

        let sink_executor = SinkExecutor::new(
            ActorContext::for_test(0),
            info,
            source,
            SinkWriterParam::for_test(),
            sink,
            sink_param,
            columns,
            BoundedInMemLogStoreFactory::for_test(1),
            1024,
            vec![DataType::Int64, DataType::Int64],
            None,
        )
        .unwrap();

        let mut executor = sink_executor.boxed().execute();

        executor.next().await.unwrap().unwrap();

        let chunk_msg = executor.next().await.unwrap().unwrap();
        assert_eq!(
            chunk_msg.into_chunk().unwrap().compact_vis(),
            StreamChunk::from_pretty(
                " I  I
                  + 1 20",
            )
        );

        executor.next().await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_empty_barrier_sink() {
        use risingwave_common::types::DataType;

        use crate::executor::Barrier;

        let properties = maplit::btreemap! {
            "connector".into() => "blackhole".into(),
            "type".into() => "append-only".into(),
            "force_append_only".into() => "true".into()
        };
        let columns = vec![
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(0), DataType::Int64),
                is_hidden: false,
            },
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(1), DataType::Int64),
                is_hidden: false,
            },
        ];
        let schema: Schema = columns
            .iter()
            .map(|column| Field::from(column.column_desc.clone()))
            .collect();
        let stream_key = vec![0];

        let source = MockSource::with_messages(vec![
            Message::Barrier(Barrier::new_test_barrier(test_epoch(1))),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(2))),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(3))),
        ])
        .into_executor(schema.clone(), stream_key.clone());

        let sink_param = SinkParam {
            sink_id: 0.into(),
            sink_name: "test".into(),
            properties,

            columns: columns
                .iter()
                .filter(|col| !col.is_hidden)
                .map(|col| col.column_desc.clone())
                .collect(),
            downstream_pk: Some(stream_key.clone()),
            sink_type: SinkType::AppendOnly,
            ignore_delete: true,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let info = ExecutorInfo::for_test(schema, stream_key, "SinkExecutor".to_owned(), 0);

        let sink = build_sink(sink_param.clone()).unwrap();

        let sink_executor = SinkExecutor::new(
            ActorContext::for_test(0),
            info,
            source,
            SinkWriterParam::for_test(),
            sink,
            sink_param,
            columns,
            BoundedInMemLogStoreFactory::for_test(1),
            1024,
            vec![DataType::Int64, DataType::Int64],
            None,
        )
        .unwrap();

        let mut executor = sink_executor.boxed().execute();

        // Barrier message.
        assert_eq!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(1)))
        );

        // Barrier message.
        assert_eq!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(2)))
        );

        // The last barrier message.
        assert_eq!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(3)))
        );
    }

    #[tokio::test]
    async fn test_force_compaction() {
        use risingwave_common::array::StreamChunkTestExt;
        use risingwave_common::array::stream_chunk::StreamChunk;
        use risingwave_common::types::DataType;

        use crate::executor::Barrier;

        let properties = maplit::btreemap! {
            "connector".into() => "blackhole".into(),
            "force_compaction".into() => "true".into()
        };

        // We have two visible columns and one hidden column. The hidden column will be pruned out
        // within the sink executor.
        let columns = vec![
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(0), DataType::Int64),
                is_hidden: false,
            },
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(1), DataType::Int64),
                is_hidden: false,
            },
            ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(2), DataType::Int64),
                is_hidden: true,
            },
        ];
        let schema: Schema = columns
            .iter()
            .map(|column| Field::from(column.column_desc.clone()))
            .collect();

        let source = MockSource::with_messages(vec![
            Message::Barrier(Barrier::new_test_barrier(test_epoch(1))),
            Message::Chunk(StreamChunk::from_pretty(
                " I I I
                    + 1 1 10",
            )),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(2))),
            Message::Chunk(StreamChunk::from_pretty(
                " I I I
                    + 1 3 30",
            )),
            Message::Chunk(StreamChunk::from_pretty(
                " I I I
                    + 1 2 20
                    - 1 2 20
                    + 1 4 10",
            )),
            Message::Chunk(StreamChunk::from_pretty(
                " I I I
                    - 1 1 10
                    + 1 1 40",
            )),
            Message::Chunk(StreamChunk::from_pretty(
                " I I I
                    - 1 4 30",
            )),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(3))),
        ])
        .into_executor(schema.clone(), vec![0, 1]);

        let sink_param = SinkParam {
            sink_id: 0.into(),
            sink_name: "test".into(),
            properties,

            columns: columns
                .iter()
                .filter(|col| !col.is_hidden)
                .map(|col| col.column_desc.clone())
                .collect(),
            downstream_pk: Some(vec![0, 1]),
            sink_type: SinkType::Upsert,
            ignore_delete: false,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };

        let info = ExecutorInfo::for_test(schema, vec![0, 1], "SinkExecutor".to_owned(), 0);

        let sink = build_sink(sink_param.clone()).unwrap();

        let sink_executor = SinkExecutor::new(
            ActorContext::for_test(0),
            info,
            source,
            SinkWriterParam::for_test(),
            sink,
            sink_param,
            columns.clone(),
            BoundedInMemLogStoreFactory::for_test(1),
            1024,
            vec![DataType::Int64, DataType::Int64, DataType::Int64],
            None,
        )
        .unwrap();

        let mut executor = sink_executor.boxed().execute();

        // Barrier message.
        executor.next().await.unwrap().unwrap();

        let chunk_msg = executor.next().await.unwrap().unwrap();
        assert_eq!(
            chunk_msg.into_chunk().unwrap().compact_vis(),
            StreamChunk::from_pretty(
                " I I I
                + 1 1 10",
            )
        );

        // Barrier message.
        executor.next().await.unwrap().unwrap();

        let chunk_msg = executor.next().await.unwrap().unwrap();
        assert_eq!(
            chunk_msg.into_chunk().unwrap().compact_vis(),
            StreamChunk::from_pretty(
                " I I I
                + 1 1 40
                + 1 3 30",
            )
        );

        // The last barrier message.
        executor.next().await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_upsert_input_retains_delete() {
        use risingwave_common::array::StreamChunkTestExt;

        for force_compaction in [false, true] {
            for separate_chunks in [false, true] {
                let mut input = vec![
                    Message::Barrier(Barrier::new_test_barrier(test_epoch(1))),
                    Message::Chunk(StreamChunk::from_pretty("I I\n+ 1 10")),
                    Message::Barrier(Barrier::new_test_barrier(test_epoch(2))),
                ];
                if separate_chunks {
                    input.push(Message::Chunk(StreamChunk::from_pretty("I I\n+ 1 20")));
                    input.push(Message::Chunk(StreamChunk::from_pretty("I I\n- 1 .")));
                } else {
                    input.push(Message::Chunk(StreamChunk::from_pretty(
                        "I I\n+ 1 20\n- 1 .",
                    )));
                }
                input.push(Message::Barrier(Barrier::new_test_barrier(test_epoch(3))));
                let ctx = ActorContext::for_test(0);
                let metrics =
                    ctx.streaming_metrics
                        .new_sink_exec_metrics(0.into(), ctx.id, ctx.fragment_id);
                let output = SinkExecutor::<BoundedInMemLogStoreFactory>::process_msg(
                    futures::stream::iter(input.into_iter().map(Ok)),
                    SinkType::Upsert,
                    vec![0],
                    1024,
                    vec![DataType::Int64; 2],
                    StreamKind::Upsert,
                    Some(vec![0]),
                    Some(NonAppendOnlyBehavior {
                        pk_specified_and_matched: true,
                        force_compaction,
                    }),
                    metrics.sink_chunk_buffer_size,
                    false,
                    false,
                )
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
                let chunks = output
                    .into_iter()
                    .filter_map(|msg| match msg {
                        Message::Chunk(chunk) if chunk.has_visible_rows() => Some(chunk),
                        _ => None,
                    })
                    .collect_vec();
                let expected = if separate_chunks && !force_compaction {
                    StreamChunk::from_pretty("I I\n+ 1 10\n+ 1 20\n- 1 .")
                } else {
                    StreamChunk::from_pretty("I I\n+ 1 10\n- 1 .")
                };
                assert_eq!(StreamChunk::concat(chunks), expected);
            }
        }
    }

    /// Runs a sink executor over `Int64` columns and returns the output chunks.
    async fn run_sink_executor(
        properties: BTreeMap<String, String>,
        sink_type: SinkType,
        input_kind: StreamKind,
        stream_key: Vec<usize>,
        downstream_pk: Vec<usize>,
        input: Vec<Message>,
    ) -> Vec<StreamChunk> {
        let num_columns = input
            .iter()
            .find_map(|msg| msg.as_chunk())
            .unwrap()
            .columns()
            .len();
        let columns = (0..num_columns)
            .map(|i| ColumnCatalog {
                column_desc: ColumnDesc::unnamed(ColumnId::new(i as i32), DataType::Int64),
                is_hidden: false,
            })
            .collect_vec();
        let schema: Schema = columns
            .iter()
            .map(|column| Field::from(column.column_desc.clone()))
            .collect();
        let num_barriers = input.iter().filter(|msg| msg.is_barrier()).count();

        let source = Executor::new(
            ExecutorInfo {
                stream_kind: input_kind,
                ..ExecutorInfo::for_test(
                    schema.clone(),
                    stream_key.clone(),
                    "MockSource".to_owned(),
                    0,
                )
            },
            MockSource::with_messages(input).boxed(),
        );
        let ignore_delete = properties
            .get(risingwave_connector::sink::SINK_USER_IGNORE_DELETE_OPTION)
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        let sink_param = SinkParam {
            sink_id: 0.into(),
            sink_name: "test".into(),
            properties,
            columns: columns.iter().map(|col| col.column_desc.clone()).collect(),
            downstream_pk: Some(downstream_pk),
            sink_type,
            ignore_delete,
            format_desc: None,
            db_name: "test".into(),
            sink_from_name: "test".into(),
        };
        let info = ExecutorInfo::for_test(schema, stream_key, "SinkExecutor".to_owned(), 0);
        let sink = build_sink(sink_param.clone()).unwrap();
        let mut executor = SinkExecutor::new(
            ActorContext::for_test(0),
            info,
            source,
            SinkWriterParam::for_test(),
            sink,
            sink_param,
            columns,
            BoundedInMemLogStoreFactory::for_test(1),
            1024,
            vec![DataType::Int64; num_columns],
            None,
        )
        .unwrap()
        .boxed()
        .execute();

        let mut output = vec![];
        for _ in 0..num_barriers {
            loop {
                match executor.next().await.unwrap().unwrap() {
                    Message::Chunk(chunk) => output.push(chunk.compact_vis()),
                    Message::Barrier(_) => break,
                    Message::Watermark(_) => unreachable!(),
                }
            }
        }
        output
    }

    /// The stream key `(0, 1)` does not cover the sink pk `(0, 2)`, so an update of a stream key
    /// may change its sink pk.
    fn sink_pk_change_input() -> Vec<Message> {
        use risingwave_common::array::StreamChunkTestExt;

        vec![
            Message::Barrier(Barrier::new_test_barrier(test_epoch(1))),
            Message::Chunk(StreamChunk::from_pretty(
                " I I I I
                + 1 1 6 10
                + 2 2 6 10",
            )),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(2))),
            // The sink pk of `(1, 1)` changes, while that of `(2, 2)` does not.
            Message::Chunk(StreamChunk::from_pretty(
                "  I I I I
                U- 1 1 6 10
                U+ 1 1 8 10
                U- 2 2 6 10
                U+ 2 2 6 20",
            )),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(3))),
        ]
    }

    #[tokio::test]
    async fn test_sink_pk_change_upsert() {
        test_sink_pk_change(SinkType::Upsert).await;
    }

    #[tokio::test]
    async fn test_sink_pk_change_retract() {
        test_sink_pk_change(SinkType::Retract).await;
    }

    async fn test_sink_pk_change(sink_type: SinkType) {
        use risingwave_common::array::StreamChunkTestExt;

        let output = run_sink_executor(
            maplit::btreemap! { "connector".into() => "blackhole".into() },
            sink_type,
            StreamKind::Retract,
            vec![0, 1],
            vec![0, 2],
            sink_pk_change_input(),
        )
        .await;

        let expected = match sink_type {
            SinkType::Upsert => StreamChunk::from_pretty(
                " I I I I
                - 1 1 6 10
                + 2 2 6 20
                + 1 1 8 10",
            ),
            SinkType::Retract => StreamChunk::from_pretty(
                "  I I I I
                -  1 1 6 10
                U- 2 2 6 10
                U+ 2 2 6 20
                +  1 1 8 10",
            ),
            _ => unreachable!(),
        };
        assert_eq!(
            output,
            vec![
                StreamChunk::from_pretty(
                    " I I I I
                    + 1 1 6 10
                    + 2 2 6 10",
                ),
                expected,
            ]
        );
    }

    #[tokio::test]
    async fn test_sink_into_table_preserves_special_conflict_rows_for_pk_change() {
        use risingwave_common::array::StreamChunkTestExt;

        let output = run_sink_executor(
            maplit::btreemap! {
                "connector".into() => "table".into(),
                SINK_USER_PRESERVE_ROW_LEVEL_CHANGES.into() => "true".into()
            },
            SinkType::Upsert,
            StreamKind::Retract,
            vec![0, 1],
            vec![0, 2],
            sink_pk_change_input(),
        )
        .await;

        // The delete of the unchanged sink pk `(2, 6)` is dropped, as the key is inserted again.
        assert_eq!(
            output,
            vec![
                StreamChunk::from_pretty(
                    " I I I I
                    + 1 1 6 10
                    + 2 2 6 10",
                ),
                StreamChunk::from_pretty(
                    " I I I I
                    - 1 1 6 10
                    + 1 1 8 10
                    + 2 2 6 20",
                ),
            ]
        );
    }

    /// With `force_compaction`, records are reordered even though the stream key `(0)` is covered by
    /// the sink pk `(0, 1)`, where an update may change the sink pk as well.
    #[tokio::test]
    async fn test_force_compaction_sink_pk_change() {
        use risingwave_common::array::StreamChunkTestExt;

        let input = vec![
            Message::Barrier(Barrier::new_test_barrier(test_epoch(1))),
            Message::Chunk(StreamChunk::from_pretty(
                " I I I
                + 1 6 10",
            )),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(2))),
            Message::Chunk(StreamChunk::from_pretty(
                "  I I I
                U- 1 6 10
                U+ 1 8 10",
            )),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(3))),
        ];
        let output = run_sink_executor(
            maplit::btreemap! {
                "connector".into() => "blackhole".into(),
                "force_compaction".into() => "true".into()
            },
            SinkType::Upsert,
            StreamKind::Retract,
            vec![0],
            vec![0, 1],
            input,
        )
        .await;

        assert_eq!(
            output,
            vec![
                StreamChunk::from_pretty(
                    " I I I
                    + 1 6 10",
                ),
                StreamChunk::from_pretty(
                    " I I I
                    - 1 6 10
                    + 1 8 10",
                ),
            ]
        );
    }

    /// The old row of an upsert input only guarantees the stream key columns, so its sink pk is
    /// unknown and no delete is emitted for it.
    #[tokio::test]
    async fn test_upsert_input_sink_pk_change() {
        use risingwave_common::array::StreamChunkTestExt;

        let input = vec![
            Message::Barrier(Barrier::new_test_barrier(test_epoch(1))),
            Message::Chunk(StreamChunk::from_pretty(
                " I I I I
                + 1 1 6 10",
            )),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(2))),
            Message::Chunk(StreamChunk::from_pretty(
                " I I I I
                - 1 1 . .
                + 1 1 8 10",
            )),
            Message::Barrier(Barrier::new_test_barrier(test_epoch(3))),
        ];
        let output = run_sink_executor(
            maplit::btreemap! { "connector".into() => "blackhole".into() },
            SinkType::Upsert,
            StreamKind::Upsert,
            vec![0, 1],
            vec![0, 2],
            input,
        )
        .await;

        assert_eq!(
            output,
            vec![
                StreamChunk::from_pretty(
                    " I I I I
                    + 1 1 6 10",
                ),
                StreamChunk::from_pretty(
                    " I I I I
                    + 1 1 8 10",
                ),
            ]
        );
    }

    /// With `ignore_delete`, every inserted or updated row reaches the downstream, however the sink
    /// compacts the changes.
    #[tokio::test]
    async fn test_ignore_delete_keeps_every_inserted_row() {
        use risingwave_common::array::StreamChunkTestExt;

        type Inputs = Vec<(StreamKind, Vec<Message>)>;

        // The chunks of each epoch.
        fn epochs(epochs: &[&[&str]]) -> Vec<Message> {
            let mut messages = vec![Message::Barrier(Barrier::new_test_barrier(test_epoch(1)))];
            for (i, chunks) in epochs.iter().enumerate() {
                messages.extend(
                    (chunks.iter()).map(|chunk| Message::Chunk(StreamChunk::from_pretty(chunk))),
                );
                let epoch = test_epoch(i as u64 + 2);
                messages.push(Message::Barrier(Barrier::new_test_barrier(epoch)));
            }
            messages
        }

        fn properties(extra: &[(&str, &str)]) -> BTreeMap<String, String> {
            let mut properties = maplit::btreemap! {
                "connector".to_owned() => "table".to_owned(),
                "ignore_delete".to_owned() => "true".to_owned(),
            };
            properties.extend(extra.iter().map(|(k, v)| (k.to_string(), v.to_string())));
            properties
        }

        // A delete arrives with the insert or update before it, in the same chunk or a later one.
        fn deletes_after_changes() -> Inputs {
            vec![
                (
                    StreamKind::Retract,
                    epochs(&[
                        &[" I I
                            + 3 30"],
                        &[
                            "  I I
                             + 1 10
                             - 1 10
                            U- 3 30
                            U+ 3 31
                             - 3 31
                             + 2 20",
                            " I I
                            - 2 20",
                        ],
                    ]),
                ),
                (
                    StreamKind::Upsert,
                    epochs(&[
                        &[" I I
                            + 3 30"],
                        &[
                            " I I
                            + 1 10
                            - 1 .
                            + 3 31
                            - 3 .
                            + 2 20",
                            " I I
                            - 2 .",
                        ],
                    ]),
                ),
            ]
        }

        // An update moves stream key `1` from downstream pk `6` to `8`.
        fn row_moved() -> Inputs {
            vec![
                (
                    StreamKind::Retract,
                    epochs(&[&["  I I
                                 + 1 6
                                U- 1 6
                                U+ 1 8"]]),
                ),
                (
                    StreamKind::Upsert,
                    epochs(&[&[" I I
                                + 1 6
                                + 1 8"]]),
                ),
            ]
        }

        // Two stream keys insert downstream pk `1` in one epoch. There are only inserts, so the
        // input kind does not matter.
        fn same_pk_inserted_twice() -> Inputs {
            vec![(
                StreamKind::Retract,
                epochs(&[&[" I I I
                            + 1 1 10
                            + 1 2 20"]]),
            )]
        }

        // Each scenario runs with each sink configuration listed with it.
        let scenarios = [
            (
                deletes_after_changes as fn() -> Inputs,
                " I I
                + 1 10
                + 2 20
                + 3 30
                + 3 31",
                vec![
                    // Compacts each chunk.
                    (properties(&[]), vec![0], vec![0]),
                    // Buffers and compacts each epoch.
                    (
                        properties(&[
                            ("connector", "blackhole"),
                            (SINK_USER_FORCE_COMPACTION, "true"),
                        ]),
                        vec![0],
                        vec![0],
                    ),
                ],
            ),
            (
                row_moved,
                " I I
                + 1 6
                + 1 8",
                vec![
                    // The stream key `0` does not determine the downstream pk `1`.
                    (properties(&[]), vec![0], vec![1]),
                    // The downstream pk `0, 1` contains the stream key, but each epoch is compacted.
                    (
                        properties(&[(SINK_USER_FORCE_COMPACTION, "true")]),
                        vec![0],
                        vec![0, 1],
                    ),
                ],
            ),
            (
                same_pk_inserted_twice,
                " I I I
                + 1 1 10
                + 1 2 20",
                // The target table's conflict handling must see each insert, with or without
                // `force_compaction`.
                ["false", "true"]
                    .map(|force_compaction| {
                        let properties = properties(&[
                            (SINK_USER_FORCE_COMPACTION, force_compaction),
                            (SINK_USER_PRESERVE_ROW_LEVEL_CHANGES, "true"),
                        ]);
                        (properties, vec![0, 1], vec![0])
                    })
                    .to_vec(),
            ),
        ];

        for (inputs, expected, configurations) in scenarios {
            let expected = StreamChunk::from_pretty(expected).sort_rows();
            for (properties, stream_key, downstream_pk) in configurations {
                for (input_kind, input) in inputs() {
                    let output = run_sink_executor(
                        properties.clone(),
                        SinkType::Upsert,
                        input_kind,
                        stream_key.clone(),
                        downstream_pk.clone(),
                        input,
                    )
                    .await;
                    assert_eq!(
                        StreamChunk::concat(output).sort_rows(),
                        expected,
                        "{properties:?} {input_kind:?} downstream pk {downstream_pk:?}"
                    );
                }
            }
        }
    }

    /// With `ignore_delete`, the inserts left after dropping the deletes are compacted by the
    /// downstream pk: an insert that a later insert of its downstream pk overwrites in the same
    /// chunk, or epoch with `force_compaction`, is not emitted.
    #[tokio::test]
    async fn test_ignore_delete_compacts_by_downstream_pk() {
        use risingwave_common::array::StreamChunkTestExt;

        let input = |chunk: &str| {
            vec![
                Message::Barrier(Barrier::new_test_barrier(test_epoch(1))),
                Message::Chunk(StreamChunk::from_pretty(chunk)),
                Message::Barrier(Barrier::new_test_barrier(test_epoch(2))),
            ]
        };
        // Row `1` is inserted and updated, which leaves two inserts of it without the delete.
        let inputs = [
            (
                StreamKind::Retract,
                "  I I
                 + 1 10
                U- 1 10
                U+ 1 20",
            ),
            (
                StreamKind::Upsert,
                " I I
                + 1 10
                + 1 20",
            ),
        ];
        let expected = StreamChunk::from_pretty(
            " I I
            + 1 20",
        );

        for force_compaction in ["false", "true"] {
            let properties = maplit::btreemap! {
                "connector".into() => "table".into(),
                "ignore_delete".into() => "true".into(),
                SINK_USER_FORCE_COMPACTION.into() => force_compaction.into(),
            };
            for (input_kind, chunk) in inputs {
                let output = run_sink_executor(
                    properties.clone(),
                    SinkType::Upsert,
                    input_kind,
                    vec![0],
                    vec![0],
                    input(chunk),
                )
                .await;
                assert_eq!(
                    StreamChunk::concat(output),
                    expected,
                    "{properties:?} {input_kind:?}"
                );
            }
        }
    }

    /// With `ignore_delete` and a downstream pk that does not contain the stream key, the inserts of
    /// a downstream pk arrive in no order. The row that is still there at the barrier is emitted
    /// last, and a row gone at the barrier is kept only if no later row of its downstream pk is.
    #[tokio::test]
    async fn test_ignore_delete_emits_live_row_last() {
        use risingwave_common::array::StreamChunkTestExt;

        fn input(epochs: &[&[&str]]) -> Vec<Message> {
            let mut messages = vec![Message::Barrier(Barrier::new_test_barrier(test_epoch(1)))];
            for (i, chunks) in epochs.iter().enumerate() {
                messages.extend(
                    (chunks.iter()).map(|chunk| Message::Chunk(StreamChunk::from_pretty(chunk))),
                );
                let epoch = test_epoch(i as u64 + 2);
                messages.push(Message::Barrier(Barrier::new_test_barrier(epoch)));
            }
            messages
        }

        fn properties(preserve_row_level_changes: &str) -> BTreeMap<String, String> {
            maplit::btreemap! {
                "connector".to_owned() => "table".to_owned(),
                "ignore_delete".to_owned() => "true".to_owned(),
                SINK_USER_PRESERVE_ROW_LEVEL_CHANGES.to_owned() =>
                    preserve_row_level_changes.to_owned(),
            }
        }

        // The stream key is `(0, 1)` and the downstream pk is `0`. `(1, 2)` is inserted and
        // deleted, and `(1, 3)` is inserted after it.
        let live_row_arrives_first: &[&[&str]] = &[&[" I I
            + 1 3
            + 1 2
            - 1 2"]];
        let live_row_in_an_earlier_chunk: &[&[&str]] = &[&[
            " I I
            + 1 3",
            " I I
            + 1 2
            - 1 2",
        ]];
        let in_upstream_order: &[&[&str]] = &[&[" I I
            + 1 2
            - 1 2
            + 1 3"]];
        let no_row_left: &[&[&str]] = &[&[" I I
            + 1 2
            - 1 2"]];

        for (epochs, expected) in [
            (live_row_arrives_first, "+ 1 3"),
            (live_row_in_an_earlier_chunk, "+ 1 3"),
            (in_upstream_order, "+ 1 3"),
            (no_row_left, "+ 1 2"),
        ] {
            for input_kind in [StreamKind::Retract, StreamKind::Upsert] {
                let output = run_sink_executor(
                    properties("false"),
                    SinkType::Upsert,
                    input_kind,
                    vec![0, 1],
                    vec![0],
                    input(epochs),
                )
                .await;
                assert_eq!(
                    StreamChunk::concat(output),
                    StreamChunk::from_pretty(&format!(" I I\n{expected}")),
                    "{epochs:?} {input_kind:?}"
                );
            }
        }

        // A row is updated and then deleted. The update is emitted, as no row is left.
        let output = run_sink_executor(
            properties("false"),
            SinkType::Upsert,
            StreamKind::Retract,
            vec![0, 1],
            vec![0],
            input(&[
                &[" I I I
                    + 1 2 10"],
                &["  I I I
                    U- 1 2 10
                    U+ 1 2 11
                     - 1 2 11"],
            ]),
        )
        .await;
        assert_eq!(
            StreamChunk::concat(output),
            StreamChunk::from_pretty(
                " I I I
                + 1 2 10
                + 1 2 11",
            )
        );

        // A target table that handles conflicts itself gets every insert, in the same order.
        let output = run_sink_executor(
            properties("true"),
            SinkType::Upsert,
            StreamKind::Retract,
            vec![0, 1],
            vec![0],
            input(live_row_arrives_first),
        )
        .await;
        assert_eq!(
            StreamChunk::concat(output),
            StreamChunk::from_pretty(
                " I I
                + 1 2
                + 1 3",
            )
        );
    }
}
