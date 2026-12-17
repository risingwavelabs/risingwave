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

use std::collections::BTreeMap;
use std::pin::Pin;
use std::time::Duration;

use either::Either;
use futures::stream;
use futures::stream::select_with_strategy;
use itertools::Itertools;
use risingwave_common::array::{DataChunk, Op};
use risingwave_common::bail;
use risingwave_common::bitmap::BitmapBuilder;
use risingwave_common::catalog::{CdcKeyComparison, ColumnDesc};
use risingwave_common::row::RowExt;
use risingwave_common::util::sort_util::OrderType;
use risingwave_common_estimate_size::EstimateSize;
use risingwave_connector::WithPropertiesExt;
use risingwave_connector::parser::{
    BigintUnsignedHandlingMode, ByteStreamSourceParser, DebeziumParser, DebeziumProps,
    EncodingProperties, JsonProperties, ProtocolProperties, SourceStreamChunkBuilder,
    SpecificParserConfig, TimeHandling, TimestampHandling, TimestamptzHandling,
};
use risingwave_connector::source::cdc::CdcScanOptions;
use risingwave_connector::source::cdc::external::{
    CdcOffset, CdcOffsetParseFunc, ExternalCdcTableType, ExternalTableReaderImpl,
};
use risingwave_connector::source::{SourceColumnDesc, SourceContext, SourceCtrlOpts};
use rw_futures_util::pausable;
use thiserror_ext::AsReport;

use crate::executor::backfill::cdc::state::CdcBackfillState;
use crate::executor::backfill::cdc::upstream_table::external::ExternalStorageTable;
use crate::executor::backfill::cdc::upstream_table::reader::{
    build_reader_and_poll_upstream, create_table_reader_with_retry,
};
use crate::executor::backfill::cdc::upstream_table::snapshot::{
    SnapshotReadArgs, UpstreamTableRead, UpstreamTableReader,
};
use crate::executor::backfill::utils::{
    cmp_pk_unsigned_aware, get_cdc_chunk_last_offset, get_new_pos, mapping_chunk, mapping_message,
    mark_cdc_chunk,
};
use crate::executor::monitor::CdcBackfillMetrics;
use crate::executor::prelude::*;
use crate::executor::{Mutation, TableId};
use crate::task::CreateMviewProgressReporter;

/// `split_id`, `is_finished`, `row_count`, `cdc_offset` all occupy 1 column each.
const METADATA_STATE_LEN: usize = 4;

// Spill future rows instead of withholding the checkpoint PostgreSQL may
// need to release a synchronous commit.
const MAX_WAIT_BUFFER_ROWS: usize = 16 * 1024;
const MAX_WAIT_BUFFER_BYTES: usize = 16 * 1024 * 1024;
const VISIBILITY_QUERY_TIMEOUT: Duration = Duration::from_secs(10);
const VISIBILITY_RETRY_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Clone, Copy)]
struct PkCompareInfo<'a> {
    indices: &'a [usize],
    order: &'a [OrderType],
    needs_unsigned_i64_compare: &'a [bool],
}

fn can_poll_upstream_while_creating_reader(
    current_pk_pos: Option<&OwnedRow>,
    pk_comparisons_are_known: bool,
) -> bool {
    current_pk_pos.is_none() || pk_comparisons_are_known
}

/// A decoded transaction can still be waiting for synchronous replication while
/// later transactions are already visible. Keep the SQL snapshot independently
/// of the inclusive Debezium lower bound until WAL proves we have passed it.
fn filter_postgres_snapshot(
    chunk: StreamChunk,
    offset_parse_func: &CdcOffsetParseFunc,
    low: &mut Option<CdcOffset>,
) -> StreamExecutorResult<StreamChunk> {
    let Some(CdcOffset::Postgres(pg)) = low else {
        return Ok(chunk);
    };
    let Some(snapshot) = &pg.snapshot else {
        return Ok(chunk);
    };

    let mut first_new = None;
    let mut passed = false;
    let mut visibility = BitmapBuilder::zeroed(chunk.capacity());
    for (_, row) in chunk.rows() {
        let offset = row.iter().last().flatten().expect("cdc offset must exist");
        let CdcOffset::Postgres(event) = offset_parse_func(offset.into_utf8())? else {
            unreachable!("expected a PostgreSQL CDC offset");
        };
        passed |= snapshot.passed_by(&event);
        if passed || !snapshot.is_visible(event.txid) {
            visibility.set(row.index(), true);
            first_new.get_or_insert(event);
        }
    }
    if passed {
        pg.snapshot = None;
    }
    // Only replace the sampled WAL position. Moving a real lower bound here
    // would skip earlier rows still waiting in the buffer for their PK.
    if pg.lsn_proc.is_none()
        && let Some(first_new) = first_new
    {
        advance_offset(low, CdcOffset::Postgres(first_new));
    }
    Ok(chunk.clone_with_vis(visibility.finish()))
}

fn advance_offset(low: &mut Option<CdcOffset>, mut next: CdcOffset) {
    if let (Some(CdcOffset::Postgres(prev)), CdcOffset::Postgres(pg)) = (&mut *low, &mut next) {
        pg.snapshot = prev.snapshot.take();
        pg.pending_xids = std::mem::take(&mut prev.pending_xids);
    }
    *low = Some(next);
}

/// On restart, the next SQL scan replaces the in-memory buffer. Remember which
/// transactions that scan has to see, including when no PK has been copied yet.
fn remember_postgres_xids(
    low: &mut Option<CdcOffset>,
    chunks: &[StreamChunk],
    parser: &CdcOffsetParseFunc,
) -> StreamExecutorResult<()> {
    if let Some(CdcOffset::Postgres(pg)) = low {
        for chunk in chunks {
            for (_, row) in chunk.rows() {
                let offset = row.iter().last().flatten().expect("cdc offset must exist");
                let CdcOffset::Postgres(event) = parser(offset.into_utf8())? else {
                    unreachable!("expected a PostgreSQL CDC offset");
                };
                pg.pending_xids.insert(event.txid);
            }
        }
    }
    Ok(())
}

/// Changes received while PostgreSQL catches up. Keep the accounting incremental
/// since a wait can span many small CDC chunks.
struct PostgresWaitBuffer<'a> {
    chunks: &'a mut Vec<StreamChunk>,
    rows: usize,
    bytes: usize,
}

impl<'a> PostgresWaitBuffer<'a> {
    fn new(chunks: &'a mut Vec<StreamChunk>) -> Self {
        Self {
            rows: chunks.iter().map(|chunk| chunk.cardinality()).sum(),
            bytes: chunks.iter().map(EstimateSize::estimated_heap_size).sum(),
            chunks,
        }
    }

    fn push(&mut self, chunk: StreamChunk) {
        let chunk = chunk.compact_vis();
        self.rows += chunk.cardinality();
        self.bytes += chunk.estimated_heap_size();
        self.chunks.push(chunk);
    }

    async fn spill_if_needed<S: StateStore>(
        &mut self,
        state: &mut CdcBackfillState<S>,
    ) -> StreamExecutorResult<()> {
        // Once we spill, preserve the entire suffix. Recovering a newer write
        // from SQL and replaying an older spilled value would reverse their order.
        if state.has_spill()
            || self.rows >= MAX_WAIT_BUFFER_ROWS
            || self.bytes >= MAX_WAIT_BUFFER_BYTES
        {
            for chunk in self.chunks.drain(..) {
                state.spill(chunk).await?;
            }
            self.rows = 0;
            self.bytes = 0;
        }
        Ok(())
    }
}

/// Result of handling an upstream message while no snapshot is running.
enum NoSnapshotUpstreamOutcome {
    /// Forward the message downstream, if any, and keep going.
    /// `None` means nothing to emit: a watermark, or a chunk with no visible rows to emit.
    Continue(Option<Message>),
    /// The actor is stopped: forward the barrier and exit the executor.
    Stop(Barrier),
}

/// Snapshot cursor together with the PK comparisons needed to filter upstream changes
/// against it.
#[derive(Clone, Copy)]
struct SnapshotCursor<'a> {
    pk_pos: &'a OwnedRow,
    pk_needs_unsigned_i64_compare: &'a [bool],
}

struct NoSnapshotUpstreamHandler<'a, S: StateStore> {
    actor_ctx: &'a ActorContextRef,
    metrics: &'a CdcBackfillMetrics,
    table_id: TableId,
    upstream_table_name: &'a str,
    offset_parse_func: &'a mut CdcOffsetParseFunc,
    output_indices: &'a [usize],
    pk_indices: &'a [usize],
    pk_order: &'a [OrderType],
    /// `None` means the next snapshot starts from the beginning.
    cursor: Option<SnapshotCursor<'a>>,
    total_snapshot_row_count: u64,
    state_impl: &'a mut CdcBackfillState<S>,
    last_binlog_offset: &'a mut Option<CdcOffset>,
    // When a visibility check is in flight, preserve later changes separately.
    // Their XIDs belong in the checkpoint, but cannot extend this check.
    wait_buffer: Option<PostgresWaitBuffer<'a>>,
    is_snapshot_paused: &'a mut bool,
    rate_limit_rps: &'a mut Option<u32>,
}

impl<S: StateStore> NoSnapshotUpstreamHandler<'_, S> {
    async fn handle_upstream(
        &mut self,
        msg: Message,
    ) -> StreamExecutorResult<NoSnapshotUpstreamOutcome> {
        match msg {
            Message::Barrier(barrier) => {
                if let Some(mutation) = barrier.mutation.as_deref() {
                    match mutation {
                        Mutation::Pause => {
                            *self.is_snapshot_paused = true;
                            tracing::info!(
                                table_id = %self.table_id,
                                upstream_table_name = self.upstream_table_name,
                                "snapshot is paused by barrier"
                            );
                        }
                        Mutation::Resume => {
                            *self.is_snapshot_paused = false;
                            tracing::info!(
                                table_id = %self.table_id,
                                upstream_table_name = self.upstream_table_name,
                                "snapshot is resumed by barrier"
                            );
                        }
                        Mutation::Throttle(_) => {
                            if let Some(entry) =
                                mutation.backfill_throttle_config(self.actor_ctx.fragment_id)
                            {
                                *self.rate_limit_rps = entry.rate_limit;
                            }
                        }
                        mutation if mutation.is_stop(self.actor_ctx.id) => {
                            tracing::info!(
                                table_id = %self.table_id,
                                upstream_table_name = self.upstream_table_name,
                                "CdcBackfill has been dropped due to config change"
                            );
                            self.state_impl.commit_state(barrier.epoch).await?;

                            return Ok(NoSnapshotUpstreamOutcome::Stop(barrier));
                        }
                        _ => (),
                    }
                }

                let mut checkpoint = self.last_binlog_offset.clone();
                if let Some(buffer) = &self.wait_buffer {
                    remember_postgres_xids(&mut checkpoint, buffer.chunks, self.offset_parse_func)?;
                }
                self.state_impl
                    .mutate_and_commit_state(
                        self.cursor.map(|cursor| cursor.pk_pos.clone()),
                        checkpoint,
                        self.total_snapshot_row_count,
                        false,
                        barrier.epoch,
                    )
                    .await?;

                Ok(NoSnapshotUpstreamOutcome::Continue(Some(Message::Barrier(
                    barrier,
                ))))
            }
            Message::Chunk(chunk) => {
                let chunk = filter_postgres_snapshot(
                    chunk,
                    self.offset_parse_func,
                    self.last_binlog_offset,
                )?;
                if !chunk.has_visible_rows() {
                    return Ok(NoSnapshotUpstreamOutcome::Continue(None));
                }

                let Some(cursor) = self.cursor else {
                    if let Some(buffer) = &mut self.wait_buffer {
                        buffer.push(chunk);
                        buffer.spill_if_needed(self.state_impl).await?;
                    }
                    return Ok(NoSnapshotUpstreamOutcome::Continue(None));
                };

                let (chunk, consumed_offset) = CdcBackfillExecutor::<S>::filter_recovery_chunk(
                    self.offset_parse_func,
                    chunk,
                    cursor.pk_pos,
                    PkCompareInfo {
                        indices: self.pk_indices,
                        order: self.pk_order,
                        needs_unsigned_i64_compare: cursor.pk_needs_unsigned_i64_compare,
                    },
                    self.last_binlog_offset,
                    self.output_indices,
                    self.wait_buffer.as_mut(),
                )?;

                if let Some(buffer) = &mut self.wait_buffer {
                    buffer.spill_if_needed(self.state_impl).await?;
                }
                if let Some(consumed_offset) = consumed_offset {
                    advance_offset(self.last_binlog_offset, consumed_offset);
                }

                let chunk = chunk.map(|chunk| {
                    CdcBackfillExecutor::<S>::report_metrics(
                        self.metrics,
                        0,
                        chunk.cardinality() as u64,
                    );

                    Message::Chunk(chunk)
                });

                Ok(NoSnapshotUpstreamOutcome::Continue(chunk))
            }
            Message::Watermark(_) => Ok(NoSnapshotUpstreamOutcome::Continue(None)),
        }
    }

    async fn wait_for_reader<T>(
        &mut self,
        upstream: &mut (impl Stream<Item = StreamExecutorResult<Message>> + Unpin),
        future: &mut Pin<Box<impl Future<Output = T>>>,
    ) -> StreamExecutorResult<Either<NoSnapshotUpstreamOutcome, T>> {
        // Always poll upstream. PostgreSQL may be waiting for this very
        // source to acknowledge a checkpoint before the reader can progress.
        match build_reader_and_poll_upstream(upstream, future).await? {
            Either::Left(msg) => Ok(Either::Left(self.handle_upstream(msg).await?)),
            Either::Right(table_reader) => Ok(Either::Right(table_reader)),
        }
    }
}

// The TimestampHandling/TimestamptzHandling/TimeHandling parser's behavior depends on the debezium.time.precision.mode setting:
// - If left unset, Debezium defaults to time.precision.mode=microseconds (per debezium.properties), and the parser uses Micro.
// - If set to "connect", Debezium uses time.precision.mode=connect, and the parser uses Milli by design.
// - If set to any other value, Debezium applies that specific value, and the default parser is used to maintain backward compatibility.
pub(crate) fn get_cdc_json_parse_handling_from_properties(
    properties: &BTreeMap<String, String>,
) -> (
    Option<TimestampHandling>,
    Option<TimestamptzHandling>,
    Option<TimeHandling>,
    Option<BigintUnsignedHandlingMode>,
) {
    let (timestamp_handling, timestamptz_handling, time_handling) = match properties
        .get("debezium.time.precision.mode")
    {
        None => (
            Some(TimestampHandling::Micro),
            Some(TimestamptzHandling::Micro),
            Some(TimeHandling::Micro),
        ),
        Some(m) if m == "connect" => (
            Some(TimestampHandling::Milli),
            Some(TimestamptzHandling::Milli),
            Some(TimeHandling::Milli),
        ),
        Some(other) => {
            // backward compatibility.
            tracing::warn!(
                "Unsupported debezium.time.precision.mode = {other}, fall back to default parser."
            );
            (None, None, None)
        }
    };
    let bigint_unsigned_handling = properties
        .get("debezium.bigint.unsigned.handling.mode")
        .is_some_and(|v| v == "precise")
        .then_some(BigintUnsignedHandlingMode::Precise);
    (
        timestamp_handling,
        timestamptz_handling,
        time_handling,
        bigint_unsigned_handling,
    )
}

pub struct CdcBackfillExecutor<S: StateStore> {
    actor_ctx: ActorContextRef,

    /// The external table to be backfilled
    external_table: ExternalStorageTable,

    /// Upstream changelog stream which may contain metadata columns, e.g. `_rw_offset`
    upstream: Executor,

    /// The column indices need to be forwarded to the downstream from the upstream and table scan.
    output_indices: Vec<usize>,

    /// The schema of output chunk, including additional columns if any
    output_columns: Vec<ColumnDesc>,

    /// State table of the `CdcBackfill` executor
    state_impl: CdcBackfillState<S>,

    // TODO: introduce a CdcBackfillProgress to report finish to Meta
    // This object is just a stub right now
    progress: Option<CreateMviewProgressReporter>,

    metrics: CdcBackfillMetrics,

    /// Rate limit in rows/s.
    rate_limit_rps: Option<u32>,

    options: CdcScanOptions,

    properties: BTreeMap<String, String>,
}

impl<S: StateStore> CdcBackfillExecutor<S> {
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        actor_ctx: ActorContextRef,
        external_table: ExternalStorageTable,
        upstream: Executor,
        output_indices: Vec<usize>,
        output_columns: Vec<ColumnDesc>,
        progress: Option<CreateMviewProgressReporter>,
        metrics: Arc<StreamingMetrics>,
        state_table: StateTable<S>,
        rate_limit_rps: Option<u32>,
        options: CdcScanOptions,
        properties: BTreeMap<String, String>,
    ) -> Self {
        let pk_indices = external_table.pk_indices();
        let upstream_table_id = external_table.table_id();
        let state_impl = CdcBackfillState::new(
            upstream_table_id,
            state_table,
            pk_indices.len() + METADATA_STATE_LEN,
        );

        let metrics = metrics.new_cdc_backfill_metrics(external_table.table_id(), actor_ctx.id);
        Self {
            actor_ctx,
            external_table,
            upstream,
            output_indices,
            output_columns,
            state_impl,
            progress,
            metrics,
            rate_limit_rps,
            options,
            properties,
        }
    }

    fn report_metrics(
        metrics: &CdcBackfillMetrics,
        snapshot_processed_row_count: u64,
        upstream_processed_row_count: u64,
    ) {
        metrics
            .cdc_backfill_snapshot_read_row_count
            .inc_by(snapshot_processed_row_count);

        metrics
            .cdc_backfill_upstream_output_row_count
            .inc_by(upstream_processed_row_count);
    }

    /// Partitions buffered CDC rows into emitted and retained chunk views.
    ///
    /// Rows in the active binlog range with `PK <= current_pk_pos` are visible in
    /// the emitted chunks. Rows with `PK > current_pk_pos` are visible in the
    /// retained buffer.
    fn consume_upstream_chunk_buffer(
        offset_parse_func: &CdcOffsetParseFunc,
        upstream_chunk_buffer: &mut Vec<StreamChunk>,
        current_pk_pos: Option<&OwnedRow>,
        pk_compare: PkCompareInfo<'_>,
        last_binlog_offset: &Option<CdcOffset>,
        output_indices: &[usize],
    ) -> StreamExecutorResult<(Vec<StreamChunk>, u64, Option<CdcOffset>)> {
        let Some(current_pos) = current_pk_pos else {
            return Ok((vec![], 0, None));
        };

        let buffered_chunks = std::mem::take(upstream_chunk_buffer);
        let mut emitted_chunks = Vec::with_capacity(buffered_chunks.len());
        let mut upstream_processed_row_count = 0;
        let mut consumed_binlog_offset = None;
        let mut retained_chunks = Vec::with_capacity(buffered_chunks.len());
        let mut can_advance_consumed_offset = true;

        for chunk in buffered_chunks {
            let mut emitted_vis = BitmapBuilder::zeroed(chunk.capacity());
            let mut retained_vis = BitmapBuilder::zeroed(chunk.capacity());
            for idx in 0..chunk.capacity() {
                let (op, row, visible) = chunk.row_at(idx);
                if !visible {
                    // Buffered chunks may carry sparse visibility from previous filtering rounds.
                    continue;
                }
                let event_offset = (*offset_parse_func)(
                    row.iter()
                        .last()
                        .flatten()
                        .expect("cdc offset must exist")
                        .into_utf8(),
                )?;
                let in_binlog_range = last_binlog_offset
                    .as_ref()
                    .is_none_or(|binlog_low| *binlog_low <= event_offset);

                let row_pk = row.project(pk_compare.indices);
                let reached_current_pos = cmp_pk_unsigned_aware(
                    row_pk.iter(),
                    current_pos.iter(),
                    pk_compare.order,
                    pk_compare.needs_unsigned_i64_compare,
                )
                .is_le();
                if !in_binlog_range {
                    continue;
                }
                let should_emit = reached_current_pos;

                match op {
                    Op::Insert | Op::Delete => {
                        if should_emit {
                            emitted_vis.set(idx, true);
                            if can_advance_consumed_offset {
                                consumed_binlog_offset = Some(event_offset);
                            }
                            upstream_processed_row_count += 1;
                        } else {
                            retained_vis.set(idx, true);
                            can_advance_consumed_offset = false;
                        }
                    }
                    Op::UpdateDelete | Op::UpdateInsert => {
                        unreachable!("CDC buffered chunks should not contain update pairs")
                    }
                }
            }

            let emitted_vis = emitted_vis.finish();
            if emitted_vis.count_ones() > 0 {
                emitted_chunks.push(mapping_chunk(
                    chunk.clone_with_vis(emitted_vis),
                    output_indices,
                ));
            }

            let retained_vis = retained_vis.finish();
            if retained_vis.count_ones() > 0 {
                retained_chunks.push(chunk.clone_with_vis(retained_vis));
            }
        }

        *upstream_chunk_buffer = retained_chunks;

        Ok((
            emitted_chunks,
            upstream_processed_row_count,
            consumed_binlog_offset,
        ))
    }

    fn consume_postgres_spill<'a>(
        state: &'a mut CdcBackfillState<S>,
        parser: &'a mut CdcOffsetParseFunc,
        current_pos: Option<&'a OwnedRow>,
        pk: PkCompareInfo<'a>,
        low: &'a Option<CdcOffset>,
        output_indices: &'a [usize],
    ) -> impl Stream<Item = StreamExecutorResult<StreamChunk>> + 'a {
        state.partition_spill(move |chunk| {
            let mut retained = vec![chunk];
            let (mut emitted, _, _) = Self::consume_upstream_chunk_buffer(
                parser,
                &mut retained,
                current_pos,
                pk,
                low,
                output_indices,
            )?;
            Ok((emitted.pop(), retained.pop()))
        })
    }

    /// Returned chunk has rows safe to send downstream marked as visible, unsafe rows marked invisible.
    ///
    /// Rows are safe to send downstream if in binlog range and `PK <= current_pk_pos`.
    fn filter_recovery_chunk(
        offset_parse_func: &CdcOffsetParseFunc,
        chunk: StreamChunk,
        current_pos: &OwnedRow,
        pk_compare: PkCompareInfo<'_>,
        last_binlog_offset: &Option<CdcOffset>,
        output_indices: &[usize],
        wait_buffer: Option<&mut PostgresWaitBuffer<'_>>,
    ) -> StreamExecutorResult<(Option<StreamChunk>, Option<CdcOffset>)> {
        if let Some(wait_buffer) = wait_buffer {
            // Only unscanned keys depend on a future SELECT. Do not stall the
            // reader for an update we have already sent to the scanned prefix.
            let mut buffer = vec![chunk];
            let (mut emitted, _, _) = Self::consume_upstream_chunk_buffer(
                offset_parse_func,
                &mut buffer,
                Some(current_pos),
                pk_compare,
                last_binlog_offset,
                output_indices,
            )?;
            for retained in buffer {
                wait_buffer.push(retained);
            }
            // A previous chunk may still contain an unscanned key. Advancing
            // the lower bound here could skip it when the scan resumes.
            return Ok((emitted.pop(), None));
        }
        let chunk_offset = get_cdc_chunk_last_offset(offset_parse_func, &chunk)?;
        let chunk = mapping_chunk(
            mark_cdc_chunk(
                offset_parse_func,
                chunk,
                current_pos,
                pk_compare.indices,
                pk_compare.order,
                pk_compare.needs_unsigned_i64_compare,
                last_binlog_offset.clone(),
            )?,
            output_indices,
        );
        let chunk = (chunk.cardinality() > 0).then_some(chunk);
        let consumed_offset = chunk_offset.filter(|chunk_offset| {
            last_binlog_offset
                .as_ref()
                .is_none_or(|last| *last < *chunk_offset)
        });
        Ok((chunk, consumed_offset))
    }

    #[try_stream(ok = Message, error = StreamExecutorError)]
    async fn execute_inner(mut self) {
        // The indices to primary key columns
        let pk_indices = self.external_table.pk_indices().to_vec();
        let pk_order = self.external_table.pk_order_types().to_vec();
        let pk_needs_unsigned_i64_compare =
            self.external_table.pk_comparisons().map(|comparisons| {
                comparisons
                    .iter()
                    .map(|comparison| *comparison == CdcKeyComparison::UnsignedInt64)
                    .collect_vec()
            });

        let table_id = self.external_table.table_id();
        let upstream_table_name = self.external_table.qualified_table_name();
        let schema_table_name = self.external_table.schema_table_name().clone();
        let external_database_name = self.external_table.database_name().to_owned();

        let additional_columns = self
            .output_columns
            .iter()
            .filter(|col| col.additional_column.column_type.is_some())
            .cloned()
            .collect_vec();

        let mut upstream = self.upstream.execute();

        // Current position of the upstream_table storage primary key.
        // `None` means it starts from the beginning.
        let mut current_pk_pos: Option<OwnedRow>;

        // Poll the upstream to get the first barrier.
        let first_barrier = expect_first_barrier(&mut upstream).await?;

        let mut is_snapshot_paused = first_barrier.is_pause_on_startup();
        let first_barrier_epoch = first_barrier.epoch;
        // The first barrier message should be propagated.
        yield Message::Barrier(first_barrier);

        let mut state_impl = self.state_impl;

        state_impl.init_epoch(first_barrier_epoch).await?;

        // restore backfill state
        let state = state_impl.restore_state().await?;
        current_pk_pos = state.current_pk_pos.clone();

        let need_backfill = !self.options.disable_backfill && !state.is_finished;

        // Keep track of rows from the snapshot.
        let mut total_snapshot_row_count = state.row_count as u64;

        // Only postgres-cdc connector may trigger TOAST.
        let handle_postgres_toast_columns: bool =
            self.external_table.table_type() == &ExternalCdcTableType::Postgres;
        // Make sure to use mapping_message after transform_upstream.
        let mut upstream = transform_upstream(
            upstream,
            self.output_columns.clone(),
            self.properties.clone(),
            handle_postgres_toast_columns,
        )
        .boxed()
        .peekable();
        let mut last_binlog_offset = state.last_cdc_offset.clone();

        // CDC Backfill Algorithm:
        //
        // When the first barrier comes from upstream:
        //  - read the current binlog offset as `binlog_low`
        //  - start a snapshot read upon upstream table and iterate over the snapshot read stream
        //  - buffer the changelog event from upstream
        //
        // When a new barrier comes from upstream:
        //  - read the current binlog offset as `binlog_high`
        //  - for each row of the upstream change log, forward it to downstream if it in the range
        //    of [binlog_low, binlog_high] and its pk <= `current_pos`, otherwise keep buffering it
        //    until `current_pos` catches up
        //  - reconstruct the whole backfill stream with upstream changelog and a new table snapshot
        //
        // When a chunk comes from snapshot, we forward it to the downstream and raise
        // `current_pos`.
        // When we reach the end of the snapshot read stream, it means backfill has been
        // finished.
        //
        // Once the backfill loop ends, we forward the upstream directly to the downstream.
        if need_backfill {
            // After init the state table and forward the initial barrier to downstream,
            // we now try to create the table reader with retry.
            //
            // On recovery, preserve events for the scanned prefix while reader creation
            // is retried. PostgreSQL must also track writes the next scan needs to see.
            // Legacy MySQL graphs with Int64 PK columns must first recover
            // comparison metadata from the reader so events use unsigned-aware ordering if needed.
            let mut offset_parse_func = self.external_table.table_type().get_cdc_offset_parser()?;
            let is_postgres = self.external_table.table_type() == &ExternalCdcTableType::Postgres;
            if is_postgres && last_binlog_offset.is_none() {
                // Reader creation can span checkpoints before the initial SQL snapshot.
                last_binlog_offset = Some(CdcOffset::Postgres(Default::default()));
            }
            // Sample the initial PostgreSQL snapshot as part of reader setup so
            // a busy server or the connection limit cannot hold up a barrier.
            static CDC_CONN_SEMAPHORE: tokio::sync::Semaphore =
                tokio::sync::Semaphore::const_new(10);
            let mut upstream_chunk_buffer = vec![];
            let sample_postgres = is_postgres && current_pk_pos.is_none();
            let mut future = Box::pin(async {
                loop {
                    let reader = create_table_reader_with_retry(
                        self.external_table.clone(),
                        self.actor_ctx.id,
                        self.actor_ctx.fragment_id,
                    )
                    .await;
                    if sample_postgres && let ExternalTableReaderImpl::Postgres(pg) = &reader {
                        let _permit = CDC_CONN_SEMAPHORE.acquire().await.unwrap();
                        match tokio::time::timeout(
                            VISIBILITY_QUERY_TIMEOUT,
                            pg.serial_backfill_offset(),
                        )
                        .await
                        {
                            Ok(initial) => break (reader, Some(initial)),
                            Err(_) => {
                                tracing::warn!(%table_id, "initial PostgreSQL visibility query timed out; rebuilding reader");
                                continue;
                            }
                        }
                    }
                    break (reader, None);
                }
            });
            let (table_reader, initial_postgres) = if can_poll_upstream_while_creating_reader(
                current_pk_pos.as_ref(),
                pk_needs_unsigned_i64_compare.is_some(),
            ) {
                let mut handler = NoSnapshotUpstreamHandler {
                    actor_ctx: &self.actor_ctx,
                    metrics: &self.metrics,
                    table_id,
                    upstream_table_name: &upstream_table_name,
                    offset_parse_func: &mut offset_parse_func,
                    output_indices: &self.output_indices,
                    pk_indices: &pk_indices,
                    pk_order: &pk_order,
                    cursor: current_pk_pos.as_ref().map(|pk_pos| SnapshotCursor {
                        pk_pos,
                        pk_needs_unsigned_i64_compare: pk_needs_unsigned_i64_compare
                            .as_deref()
                            .expect("checked by can_poll_upstream_while_creating_reader"),
                    }),
                    total_snapshot_row_count,
                    state_impl: &mut state_impl,
                    last_binlog_offset: &mut last_binlog_offset,
                    wait_buffer: is_postgres
                        .then(|| PostgresWaitBuffer::new(&mut upstream_chunk_buffer)),
                    is_snapshot_paused: &mut is_snapshot_paused,
                    rate_limit_rps: &mut self.rate_limit_rps,
                };
                loop {
                    match handler.wait_for_reader(&mut upstream, &mut future).await? {
                        Either::Left(NoSnapshotUpstreamOutcome::Continue(msg)) => {
                            if let Some(msg) = msg {
                                yield msg;
                            }
                        }
                        Either::Left(NoSnapshotUpstreamOutcome::Stop(barrier)) => {
                            yield Message::Barrier(barrier);

                            return Ok(());
                        }
                        Either::Right(table_reader) => break table_reader,
                    }
                }
            } else {
                tracing::warn!(
                    %table_id,
                    upstream_table_name,
                    "waiting for the CDC table reader to recover legacy MySQL primary-key comparison metadata; checkpoint progress is paused"
                );
                future.as_mut().await
            };
            let pk_names = self.external_table.pk_names();
            let pk_needs_unsigned_i64_compare = match pk_needs_unsigned_i64_compare {
                Some(comparisons) => comparisons,
                None => {
                    let comparisons = table_reader.pk_column_comparisons(&pk_names)?;
                    assert_eq!(comparisons.len(), pk_indices.len());
                    comparisons
                        .into_iter()
                        .map(|comparison| comparison == CdcKeyComparison::UnsignedInt64)
                        .collect_vec()
                }
            };
            tracing::info!(
                %table_id,
                upstream_table_name,
                "table reader created successfully"
            );

            let mut upstream_table_reader =
                UpstreamTableReader::new(self.external_table.clone(), table_reader);

            if let Some(initial) = initial_postgres {
                let mut initial = initial?;
                if let Some(CdcOffset::Postgres(previous)) = &mut last_binlog_offset {
                    initial.pending_xids = std::mem::take(&mut previous.pending_xids);
                }
                last_binlog_offset = Some(CdcOffset::Postgres(initial));
                // Events received during reader creation predate our visibility
                // sample. Apply it in CDC order, including any recovered spill.
                let parser = &mut offset_parse_func;
                let low = &mut last_binlog_offset;
                #[for_await]
                for result in state_impl.partition_spill(move |chunk| {
                    let filtered = filter_postgres_snapshot(chunk, parser, low)?;
                    Ok((None, filtered.has_visible_rows().then_some(filtered)))
                }) {
                    result?;
                    unreachable!("initial filtering does not emit changes");
                }
                for chunk in &mut upstream_chunk_buffer {
                    *chunk = filter_postgres_snapshot(
                        chunk.clone(),
                        &offset_parse_func,
                        &mut last_binlog_offset,
                    )?
                    .compact_vis();
                }
                upstream_chunk_buffer.retain(|c| c.has_visible_rows());
            } else if last_binlog_offset.is_none() {
                let _permit = CDC_CONN_SEMAPHORE.acquire().await.unwrap();
                last_binlog_offset = upstream_table_reader.current_cdc_offset().await?;
            }

            tracing::info!(
                %table_id,
                upstream_table_name,
                initial_binlog_offset = ?last_binlog_offset,
                ?current_pk_pos,
                is_finished = state.is_finished,
                is_snapshot_paused,
                snapshot_row_count = total_snapshot_row_count,
                rate_limit = self.rate_limit_rps,
                disable_backfill = self.options.disable_backfill,
                snapshot_barrier_interval = self.options.snapshot_barrier_interval,
                snapshot_batch_size = self.options.snapshot_batch_size,
                "start cdc backfill",
            );

            // drive the upstream changelog first to ensure we can receive timely changelog event,
            // otherwise the upstream changelog may be blocked by the snapshot read stream
            let _ = Pin::new(&mut upstream).peek().await;

            // wait for a barrier to make sure the backfill starts after upstream source
            let mut handler = NoSnapshotUpstreamHandler {
                actor_ctx: &self.actor_ctx,
                metrics: &self.metrics,
                table_id,
                upstream_table_name: &upstream_table_name,
                offset_parse_func: &mut offset_parse_func,
                output_indices: &self.output_indices,
                pk_indices: &pk_indices,
                pk_order: &pk_order,
                cursor: current_pk_pos.as_ref().map(|pk_pos| SnapshotCursor {
                    pk_pos,
                    pk_needs_unsigned_i64_compare: &pk_needs_unsigned_i64_compare,
                }),
                total_snapshot_row_count,
                state_impl: &mut state_impl,
                last_binlog_offset: &mut last_binlog_offset,
                wait_buffer: is_postgres
                    .then(|| PostgresWaitBuffer::new(&mut upstream_chunk_buffer)),
                is_snapshot_paused: &mut is_snapshot_paused,
                rate_limit_rps: &mut self.rate_limit_rps,
            };
            #[for_await]
            for msg in upstream.by_ref() {
                match msg? {
                    Message::Chunk(chunk) if !is_postgres && handler.cursor.is_none() => {
                        if chunk.has_visible_rows()
                            && let Some(chunk_offset) =
                                get_cdc_chunk_last_offset(handler.offset_parse_func, &chunk)?
                            && handler
                                .last_binlog_offset
                                .as_ref()
                                .is_none_or(|last| *last < chunk_offset)
                        {
                            *handler.last_binlog_offset = Some(chunk_offset);
                        }
                    }
                    msg => match handler.handle_upstream(msg).await? {
                        NoSnapshotUpstreamOutcome::Continue(Some(msg)) => {
                            let is_barrier = matches!(msg, Message::Barrier(_));

                            yield msg;

                            if is_barrier {
                                break;
                            }
                        }
                        NoSnapshotUpstreamOutcome::Continue(None) => {}
                        NoSnapshotUpstreamOutcome::Stop(barrier) => {
                            yield Message::Barrier(barrier);

                            return Ok(());
                        }
                    },
                }
            }

            tracing::info!(%table_id,
                upstream_table_name,
                initial_binlog_offset = ?last_binlog_offset,
                ?current_pk_pos,
                is_snapshot_paused,
                "start cdc backfill loop");

            let mut needs_reader_rebuild = false;
            let mut last_drain_row_count = total_snapshot_row_count;
            let pk_compare = PkCompareInfo {
                indices: &pk_indices,
                order: &pk_order,
                needs_unsigned_i64_compare: &pk_needs_unsigned_i64_compare,
            };

            'backfill_loop: loop {
                let pending = match &last_binlog_offset {
                    Some(CdcOffset::Postgres(pg)) if !pg.pending_xids.is_empty() => {
                        Some(pg.pending_xids.clone())
                    }
                    _ => None,
                };
                if needs_reader_rebuild || pending.is_some() {
                    let mut handler = NoSnapshotUpstreamHandler {
                        actor_ctx: &self.actor_ctx,
                        metrics: &self.metrics,
                        table_id,
                        upstream_table_name: &upstream_table_name,
                        offset_parse_func: &mut offset_parse_func,
                        output_indices: &self.output_indices,
                        pk_indices: &pk_indices,
                        pk_order: &pk_order,
                        cursor: current_pk_pos.as_ref().map(|pk_pos| SnapshotCursor {
                            pk_pos,
                            pk_needs_unsigned_i64_compare: &pk_needs_unsigned_i64_compare,
                        }),
                        total_snapshot_row_count,
                        state_impl: &mut state_impl,
                        last_binlog_offset: &mut last_binlog_offset,
                        wait_buffer: is_postgres
                            .then(|| PostgresWaitBuffer::new(&mut upstream_chunk_buffer)),
                        is_snapshot_paused: &mut is_snapshot_paused,
                        rate_limit_rps: &mut self.rate_limit_rps,
                    };
                    if needs_reader_rebuild {
                        needs_reader_rebuild = false;
                        tracing::info!(
                            %table_id,
                            upstream_table_name,
                            "rebuilding CDC table reader after snapshot read failure"
                        );

                        if let Err(error) = upstream_table_reader.disconnect().await {
                            tracing::warn!(
                                error = %error.as_report(),
                                %table_id,
                                upstream_table_name,
                                "failed to disconnect CDC snapshot reader; continuing with rebuild"
                            );
                        }

                        let mut future = Box::pin(create_table_reader_with_retry(
                            self.external_table.clone(),
                            self.actor_ctx.id,
                            self.actor_ctx.fragment_id,
                        ));

                        let table_reader = loop {
                            match handler.wait_for_reader(&mut upstream, &mut future).await? {
                                Either::Left(NoSnapshotUpstreamOutcome::Continue(msg)) => {
                                    if let Some(msg) = msg {
                                        yield msg;
                                    }
                                }
                                Either::Left(NoSnapshotUpstreamOutcome::Stop(barrier)) => {
                                    yield Message::Barrier(barrier);

                                    return Ok(());
                                }
                                Either::Right(table_reader) => break table_reader,
                            }
                        };

                        upstream_table_reader =
                            UpstreamTableReader::new(self.external_table.clone(), table_reader);
                        tracing::info!(
                            %table_id,
                            upstream_table_name,
                            "CDC table reader rebuilt successfully"
                        );
                    }

                    if let (ExternalTableReaderImpl::Postgres(reader), Some(mut pending)) =
                        (&upstream_table_reader.reader, pending)
                    {
                        // Freeze the transactions the next SELECT must see. New
                        // changes stay buffered for replay as their keys are scanned.
                        let mut check = Box::pin(async {
                            loop {
                                tokio::time::timeout(
                                    VISIBILITY_QUERY_TIMEOUT,
                                    reader.retain_invisible_xids(&mut pending),
                                )
                                .await
                                .map_err(|_| {
                                    anyhow::anyhow!("PostgreSQL visibility query timed out")
                                })??;
                                if pending.is_empty() {
                                    return Ok::<_, StreamExecutorError>(());
                                }
                                tokio::time::sleep(VISIBILITY_RETRY_INTERVAL).await;
                            }
                        });
                        loop {
                            match handler.wait_for_reader(&mut upstream, &mut check).await? {
                                Either::Left(NoSnapshotUpstreamOutcome::Continue(msg)) => {
                                    if let Some(msg) = msg {
                                        yield msg;
                                    }
                                }
                                Either::Left(NoSnapshotUpstreamOutcome::Stop(barrier)) => {
                                    yield Message::Barrier(barrier);
                                    return Ok(());
                                }
                                Either::Right(Ok(())) => {
                                    let Some(CdcOffset::Postgres(pg)) = &mut last_binlog_offset
                                    else {
                                        unreachable!();
                                    };
                                    pg.pending_xids.clear();
                                    break;
                                }
                                Either::Right(Err(error)) => {
                                    tracing::warn!(error = %error.as_report(), %table_id, "failed to check PostgreSQL transaction visibility; rebuilding reader");
                                    needs_reader_rebuild = true;
                                    continue 'backfill_loop;
                                }
                            }
                        }
                    }
                }
                let mut should_bypass_snapshot_stream_patch =
                    self.rate_limit_rps.is_some_and(|val| val == 0);
                let left_upstream = upstream.by_ref().map(Either::Left);

                let mut snapshot_read_row_cnt: usize = 0;
                let read_args = SnapshotReadArgs::new(
                    current_pk_pos.clone(),
                    self.rate_limit_rps,
                    pk_indices.clone(),
                    additional_columns.clone(),
                    schema_table_name.clone(),
                    external_database_name.clone(),
                );
                let right_snapshot = pin!(
                    upstream_table_reader
                        .snapshot_read_full_table(read_args, self.options.snapshot_batch_size)
                        .map(Either::Right)
                );
                let (right_snapshot, snapshot_valve) = pausable(right_snapshot);
                if is_snapshot_paused {
                    snapshot_valve.pause();
                }

                // Prefer to select upstream, so we can stop snapshot stream when barrier comes.
                let mut backfill_stream =
                    select_with_strategy(left_upstream, right_snapshot, |_: &mut ()| {
                        stream::PollNext::Left
                    });

                let mut cur_barrier_snapshot_processed_rows: u64 = 0;
                let mut cur_barrier_upstream_processed_rows: u64 = 0;
                let mut barrier_count: u32 = 0;
                let mut pending_barrier = None;

                #[for_await]
                for either in &mut backfill_stream {
                    match either {
                        // Upstream
                        Either::Left(msg) => {
                            match msg? {
                                Message::Barrier(barrier) => {
                                    // increase the barrier count and check whether need to start a new snapshot
                                    barrier_count += 1;
                                    let mut needs_rebuild_snapshot =
                                        barrier_count == self.options.snapshot_barrier_interval;

                                    if let Some(mutation) = barrier.mutation.as_deref() {
                                        match mutation {
                                            Mutation::Pause => {
                                                is_snapshot_paused = true;
                                                snapshot_valve.pause();
                                            }
                                            Mutation::Resume => {
                                                is_snapshot_paused = false;
                                                snapshot_valve.resume();
                                            }
                                            Mutation::Throttle(_) => {
                                                if let Some(entry) = mutation
                                                    .backfill_throttle_config(
                                                        self.actor_ctx.fragment_id,
                                                    )
                                                    && entry.rate_limit != self.rate_limit_rps
                                                {
                                                    // If self.rate_limit_rps is 0, the snapshot stream does not establish a snapshot_read.
                                                    // Consequently, the later snapshot stream patch is bypassed.
                                                    should_bypass_snapshot_stream_patch = self
                                                        .rate_limit_rps
                                                        .is_some_and(|val| val == 0);
                                                    self.rate_limit_rps = entry.rate_limit;
                                                    needs_rebuild_snapshot = true;
                                                }
                                            }
                                            mutation if mutation.is_stop(self.actor_ctx.id) => {
                                                // the actor has been dropped, exit the backfill loop
                                                tracing::info!(
                                                    %table_id,
                                                    upstream_table_name,
                                                    "CdcBackfill has been dropped due to config change"
                                                );
                                                state_impl.commit_state(barrier.epoch).await?;
                                                yield Message::Barrier(barrier);
                                                break 'backfill_loop;
                                            }
                                            _ => (),
                                        }
                                    }

                                    // Buffer pressure alone must not force a blocking snapshot
                                    // read. Drain the scanned prefix and spill only future rows.
                                    if needs_rebuild_snapshot || needs_reader_rebuild {
                                        // staging the barrier
                                        pending_barrier = Some(barrier);
                                        tracing::debug!(
                                            %table_id,
                                            ?current_pk_pos,
                                            ?snapshot_read_row_cnt,
                                            "Prepare to start a new snapshot"
                                        );
                                        // Break the loop for consuming snapshot and prepare to start a new snapshot
                                        break;
                                    } else {
                                        // Only rows ahead of the cursor can spill. Revisit them when
                                        // it moves, before emitting any newer in-memory changes.
                                        if state_impl.has_spill()
                                            && total_snapshot_row_count != last_drain_row_count
                                        {
                                            #[for_await]
                                            for chunk in Self::consume_postgres_spill(
                                                &mut state_impl,
                                                &mut offset_parse_func,
                                                current_pk_pos.as_ref(),
                                                pk_compare,
                                                &last_binlog_offset,
                                                &self.output_indices,
                                            ) {
                                                let chunk = chunk?;
                                                cur_barrier_upstream_processed_rows +=
                                                    chunk.cardinality() as u64;
                                                yield Message::Chunk(chunk);
                                            }
                                        }
                                        last_drain_row_count = total_snapshot_row_count;
                                        // Drain the in-memory buffer to ensure no data is lost during the recovery process.
                                        let (
                                            emitted_upstream_chunks,
                                            consumed_upstream_row_count,
                                            consumed_binlog_offset,
                                        ) = Self::consume_upstream_chunk_buffer(
                                            &offset_parse_func,
                                            &mut upstream_chunk_buffer,
                                            current_pk_pos.as_ref(),
                                            pk_compare,
                                            &last_binlog_offset,
                                            &self.output_indices,
                                        )?;
                                        cur_barrier_upstream_processed_rows +=
                                            consumed_upstream_row_count;
                                        if !state_impl.has_spill()
                                            && let Some(consumed_binlog_offset) =
                                                consumed_binlog_offset
                                        {
                                            advance_offset(
                                                &mut last_binlog_offset,
                                                consumed_binlog_offset,
                                            );
                                        }
                                        for chunk in emitted_upstream_chunks {
                                            yield Message::Chunk(chunk);
                                        }

                                        Self::report_metrics(
                                            &self.metrics,
                                            cur_barrier_snapshot_processed_rows,
                                            cur_barrier_upstream_processed_rows,
                                        );

                                        if is_postgres {
                                            let mut buffer =
                                                PostgresWaitBuffer::new(&mut upstream_chunk_buffer);
                                            buffer.spill_if_needed(&mut state_impl).await?;
                                        }
                                        let mut checkpoint = last_binlog_offset.clone();
                                        remember_postgres_xids(
                                            &mut checkpoint,
                                            &upstream_chunk_buffer,
                                            &offset_parse_func,
                                        )?;
                                        state_impl
                                            .mutate_and_commit_state(
                                                current_pk_pos.clone(),
                                                checkpoint,
                                                total_snapshot_row_count,
                                                false,
                                                barrier.epoch,
                                            )
                                            .await?;

                                        // emit barrier and continue consume the backfill stream
                                        yield Message::Barrier(barrier);
                                    }
                                }
                                Message::Chunk(chunk) => {
                                    let chunk = filter_postgres_snapshot(
                                        chunk,
                                        &offset_parse_func,
                                        &mut last_binlog_offset,
                                    )?;
                                    // skip empty upstream chunk
                                    if chunk.cardinality() == 0 {
                                        continue;
                                    }

                                    let chunk_binlog_offset =
                                        get_cdc_chunk_last_offset(&offset_parse_func, &chunk)?;

                                    tracing::trace!(
                                        "recv changelog chunk: chunk_offset {:?}, capactiy {}",
                                        chunk_binlog_offset,
                                        chunk.capacity()
                                    );

                                    // Since we don't need changelog before the
                                    // `last_binlog_offset`, skip the chunk that *only* contains
                                    // events before `last_binlog_offset`.
                                    if let (Some(last_binlog_offset), Some(chunk_offset)) =
                                        (last_binlog_offset.as_ref(), chunk_binlog_offset)
                                        && chunk_offset < *last_binlog_offset
                                    {
                                        tracing::trace!(
                                            "skip changelog chunk: chunk_offset {:?}, capacity {}",
                                            chunk_offset,
                                            chunk.capacity()
                                        );
                                        continue;
                                    }

                                    // Buffer the upstream chunk.
                                    upstream_chunk_buffer.push(chunk.compact_vis());
                                }
                                Message::Watermark(_) => {
                                    // Ignore watermark during backfill.
                                }
                            }
                        }
                        // Snapshot read
                        Either::Right(msg) => {
                            match msg {
                                Ok(None) => {
                                    tracing::info!(
                                        %table_id,
                                        ?last_binlog_offset,
                                        ?current_pk_pos,
                                        "snapshot read stream ends"
                                    );
                                    // If the snapshot read stream ends, it means all historical
                                    // data has been loaded.
                                    // We should not mark the chunk anymore,
                                    // otherwise, we will ignore some rows in the buffer.
                                    #[for_await]
                                    for chunk in
                                        state_impl.partition_spill(|chunk| Ok((Some(chunk), None)))
                                    {
                                        yield Message::Chunk(mapping_chunk(
                                            chunk?,
                                            &self.output_indices,
                                        ));
                                    }
                                    for chunk in upstream_chunk_buffer.drain(..) {
                                        yield Message::Chunk(mapping_chunk(
                                            chunk,
                                            &self.output_indices,
                                        ));
                                    }

                                    // backfill has finished, exit the backfill loop and persist the state when we recv a barrier
                                    break 'backfill_loop;
                                }
                                Ok(Some(chunk)) => {
                                    // Raise the current position.
                                    // As snapshot read streams are ordered by pk, so we can
                                    // just use the last row to update `current_pos`.
                                    current_pk_pos = Some(get_new_pos(&chunk, &pk_indices));

                                    tracing::trace!(
                                        "got a snapshot chunk: len {}, current_pk_pos {:?}",
                                        chunk.cardinality(),
                                        current_pk_pos
                                    );
                                    let chunk_cardinality = chunk.cardinality() as u64;
                                    cur_barrier_snapshot_processed_rows += chunk_cardinality;
                                    total_snapshot_row_count += chunk_cardinality;
                                    yield Message::Chunk(mapping_chunk(
                                        chunk,
                                        &self.output_indices,
                                    ));
                                }
                                Err(error) => {
                                    needs_reader_rebuild = true;
                                    tracing::warn!(
                                        error = %error.as_report(),
                                        %table_id,
                                        upstream_table_name,
                                        "failed to read CDC snapshot; rebuilding reader after a barrier"
                                    );
                                }
                            }
                        }
                    }
                }

                assert!(pending_barrier.is_some(), "pending_barrier must exist");
                let pending_barrier = pending_barrier.unwrap();

                // The snapshot stream patch:
                // Here we have to ensure the snapshot stream is consumed at least once,
                // since the barrier event can kick in anytime.
                // Otherwise, the result set of the new snapshot stream may become empty.
                // It maybe a cancellation bug of the mysql driver.
                let (_, mut snapshot_stream) = backfill_stream.into_inner();
                // Resume the snapshot stream so that the snapshot stream patch won't block.
                if !should_bypass_snapshot_stream_patch && is_snapshot_paused {
                    snapshot_valve.resume();
                }
                if !should_bypass_snapshot_stream_patch
                    && let Some(msg) = snapshot_stream
                        .next()
                        .instrument_await("consume_snapshot_stream_once")
                        .await
                {
                    let Either::Right(msg) = msg else {
                        bail!("BUG: snapshot_read contains upstream messages");
                    };
                    match msg {
                        Ok(None) => {
                            tracing::info!(
                                %table_id,
                                ?last_binlog_offset,
                                ?current_pk_pos,
                                "snapshot read stream ends in the force emit branch"
                            );
                            // End of the snapshot read stream.
                            // Consume the buffered upstream chunk without filtering by `binlog_low`.
                            #[for_await]
                            for chunk in state_impl.partition_spill(|chunk| Ok((Some(chunk), None)))
                            {
                                yield Message::Chunk(mapping_chunk(chunk?, &self.output_indices));
                            }
                            for chunk in upstream_chunk_buffer.drain(..) {
                                yield Message::Chunk(mapping_chunk(chunk, &self.output_indices));
                            }

                            // mark backfill has finished
                            state_impl
                                .mutate_and_commit_state(
                                    current_pk_pos.clone(),
                                    last_binlog_offset.clone(),
                                    total_snapshot_row_count,
                                    true,
                                    pending_barrier.epoch,
                                )
                                .await?;

                            yield Message::Barrier(pending_barrier);
                            // end of backfill loop, since backfill has finished
                            break 'backfill_loop;
                        }
                        Ok(Some(_)) if is_snapshot_paused => {
                            // Since the snapshot stream is paused, drop the chunk.
                        }
                        Ok(Some(chunk)) => {
                            // Raise the current pk position.
                            current_pk_pos = Some(get_new_pos(&chunk, &pk_indices));

                            let row_count = chunk.cardinality() as u64;
                            cur_barrier_snapshot_processed_rows += row_count;
                            total_snapshot_row_count += row_count;
                            snapshot_read_row_cnt += row_count as usize;

                            tracing::debug!(
                                %table_id,
                                ?current_pk_pos,
                                ?snapshot_read_row_cnt,
                                "force emit a snapshot chunk"
                            );
                            yield Message::Chunk(mapping_chunk(chunk, &self.output_indices));
                        }
                        Err(error) => {
                            needs_reader_rebuild = true;
                            tracing::warn!(
                                error = %error.as_report(),
                                %table_id,
                                upstream_table_name,
                                "failed to read CDC snapshot; rebuilding reader after a barrier"
                            );
                        }
                    }
                }

                // If the number of barriers reaches the snapshot interval,
                // consume the buffered upstream chunks.
                let mut consumed_binlog_offset = None;

                if is_postgres {
                    // Only rows ahead of the cursor can spill. Revisit them when
                    // it moves, before emitting any newer in-memory changes.
                    if state_impl.has_spill() && total_snapshot_row_count != last_drain_row_count {
                        #[for_await]
                        for chunk in Self::consume_postgres_spill(
                            &mut state_impl,
                            &mut offset_parse_func,
                            current_pk_pos.as_ref(),
                            pk_compare,
                            &last_binlog_offset,
                            &self.output_indices,
                        ) {
                            let chunk = chunk?;
                            cur_barrier_upstream_processed_rows += chunk.cardinality() as u64;
                            yield Message::Chunk(chunk);
                        }
                    }
                    last_drain_row_count = total_snapshot_row_count;
                    let (emitted, count, consumed) = Self::consume_upstream_chunk_buffer(
                        &offset_parse_func,
                        &mut upstream_chunk_buffer,
                        current_pk_pos.as_ref(),
                        pk_compare,
                        &last_binlog_offset,
                        &self.output_indices,
                    )?;
                    cur_barrier_upstream_processed_rows += count;
                    if !state_impl.has_spill() {
                        consumed_binlog_offset = consumed;
                    }
                    for chunk in emitted {
                        yield Message::Chunk(chunk);
                    }
                    let mut buffer = PostgresWaitBuffer::new(&mut upstream_chunk_buffer);
                    buffer.spill_if_needed(&mut state_impl).await?;
                    remember_postgres_xids(
                        &mut last_binlog_offset,
                        &upstream_chunk_buffer,
                        &offset_parse_func,
                    )?;
                    upstream_chunk_buffer.clear();
                } else if let Some(current_pos) = &current_pk_pos {
                    for chunk in upstream_chunk_buffer.drain(..) {
                        cur_barrier_upstream_processed_rows += chunk.cardinality() as u64;

                        // record the consumed binlog offset that will be
                        // persisted later
                        consumed_binlog_offset =
                            get_cdc_chunk_last_offset(&offset_parse_func, &chunk)?;

                        yield Message::Chunk(mapping_chunk(
                            mark_cdc_chunk(
                                &offset_parse_func,
                                chunk,
                                current_pos,
                                &pk_indices,
                                &pk_order,
                                &pk_needs_unsigned_i64_compare,
                                last_binlog_offset.clone(),
                            )?,
                            &self.output_indices,
                        ));
                    }
                } else {
                    // If no current_pos, means we did not process any snapshot yet.
                    // we can just ignore the upstream buffer chunk in that case.
                    upstream_chunk_buffer.clear();
                }

                // Update last seen binlog offset
                if let Some(offset) = consumed_binlog_offset {
                    advance_offset(&mut last_binlog_offset, offset);
                }

                Self::report_metrics(
                    &self.metrics,
                    cur_barrier_snapshot_processed_rows,
                    cur_barrier_upstream_processed_rows,
                );

                // update and persist current backfill progress
                state_impl
                    .mutate_and_commit_state(
                        current_pk_pos.clone(),
                        last_binlog_offset.clone(),
                        total_snapshot_row_count,
                        false,
                        pending_barrier.epoch,
                    )
                    .await?;

                yield Message::Barrier(pending_barrier);
            }
            upstream_table_reader.disconnect().await?;
        } else if self.options.disable_backfill {
            // If backfill is disabled, we just mark the backfill as finished
            tracing::info!(
                %table_id,
                upstream_table_name,
                "CdcBackfill has been disabled"
            );
            state_impl
                .mutate_state(
                    current_pk_pos.clone(),
                    last_binlog_offset.clone(),
                    total_snapshot_row_count,
                    true,
                )
                .await?;
        }

        tracing::info!(
            %table_id,
            upstream_table_name,
            "CdcBackfill has already finished and will forward messages directly to the downstream"
        );

        // The scan can finish before a lagging source has passed the initial
        // snapshot. Keep the visibility filter across barriers and recovery.
        let mut snapshot_parser = if matches!(&last_binlog_offset, Some(CdcOffset::Postgres(pg)) if pg.snapshot.is_some())
        {
            Some(self.external_table.table_type().get_cdc_offset_parser()?)
        } else {
            None
        };
        let mut first_barrier = true;
        let mut offset_changed = false;
        #[for_await]
        for msg in upstream {
            let msg = match (msg?, &snapshot_parser) {
                (Message::Chunk(chunk), Some(parser)) => {
                    let filtered =
                        filter_postgres_snapshot(chunk, parser, &mut last_binlog_offset)?;
                    if matches!(&last_binlog_offset, Some(CdcOffset::Postgres(pg)) if pg.snapshot.is_none())
                    {
                        snapshot_parser = None;
                        offset_changed = true;
                    }
                    if !filtered.has_visible_rows() {
                        continue;
                    }
                    Message::Chunk(filtered)
                }
                (msg, _) => msg,
            };
            if let Some(msg) = mapping_message(msg, &self.output_indices) {
                if let Message::Barrier(barrier) = &msg {
                    if first_barrier || offset_changed {
                        state_impl
                            .mutate_and_commit_state(
                                current_pk_pos.clone(),
                                last_binlog_offset.clone(),
                                total_snapshot_row_count,
                                true,
                                barrier.epoch,
                            )
                            .await?;
                        offset_changed = false;
                    } else {
                        state_impl.commit_state(barrier.epoch).await?;
                    }
                    if first_barrier && let Some(progress) = self.progress.as_mut() {
                        progress.finish(barrier.epoch, total_snapshot_row_count);
                    }
                    first_barrier = false;
                }
                yield msg;
            }
        }
    }
}

#[try_stream(ok = Message, error = StreamExecutorError)]
pub async fn transform_upstream(
    upstream: BoxedMessageStream,
    output_columns: Vec<ColumnDesc>,
    properties: BTreeMap<String, String>,
    handle_postgres_toast_columns: bool,
) {
    let (timestamp_handling, timestamptz_handling, time_handling, bigint_unsigned_handling) =
        get_cdc_json_parse_handling_from_properties(&properties);
    let props = SpecificParserConfig {
        encoding_config: EncodingProperties::Json(JsonProperties {
            use_schema_registry: false,
            timestamp_handling,
            timestamptz_handling,
            time_handling,
            bigint_unsigned_handling,
            handle_postgres_toast_columns,
        }),
        // the cdc message is generated internally so the key must exist.
        protocol_config: ProtocolProperties::Debezium(DebeziumProps::default()),
    };

    // convert to source column desc to feed into parser
    let columns_with_meta = output_columns
        .iter()
        .map(SourceColumnDesc::from)
        .collect_vec();
    let mut parser = DebeziumParser::new(
        props,
        columns_with_meta.clone(),
        Arc::new(SourceContext::dummy()),
        properties.cdc_source_type().debezium_numeric_handling(),
    )
    .await
    .map_err(StreamExecutorError::connector_error)?;

    pin_mut!(upstream);
    #[for_await]
    for msg in upstream {
        let mut msg = msg?;
        if let Message::Chunk(chunk) = &mut msg {
            let parsed_chunk = parse_debezium_chunk(&mut parser, chunk).await?;
            let _ = std::mem::replace(chunk, parsed_chunk);
        }
        yield msg;
    }
}

async fn parse_debezium_chunk(
    parser: &mut DebeziumParser,
    chunk: &StreamChunk,
) -> StreamExecutorResult<StreamChunk> {
    // here we transform the input chunk in `(payload varchar, _rw_offset varchar, _rw_table_name varchar)` schema
    // to chunk with downstream table schema `info.schema` of MergeNode contains the schema of the
    // table job with `_rw_offset` in the end
    // see `gen_create_table_plan_for_cdc_source` for details

    // use `SourceStreamChunkBuilder` for convenience
    let mut builder = SourceStreamChunkBuilder::new(
        parser.columns().to_vec(),
        SourceCtrlOpts {
            chunk_size: chunk.capacity(),
            split_txn: false,
        },
    );

    // The schema of input chunk `(payload varchar, _rw_offset varchar, _rw_table_name varchar, _row_id)`
    // We should use the debezium parser to parse the first column,
    // then chain the parsed row with `_rw_offset` row to get a new row.
    let payloads = chunk.data_chunk().project(&[0]);
    let offsets = chunk.data_chunk().project(&[1]).compact_vis();

    // TODO: preserve the transaction semantics
    for payload in payloads.rows() {
        let ScalarRefImpl::Jsonb(jsonb_ref) = payload.datum_at(0).expect("payload must exist")
        else {
            panic!("payload must be jsonb");
        };

        parser
            .parse_inner(
                None,
                Some(jsonb_ref.to_string().as_bytes().to_vec()),
                builder.row_writer(),
            )
            .await
            .unwrap();
    }
    builder.finish_current_chunk();

    let parsed_chunk = {
        let mut iter = builder.consume_ready_chunks();
        assert_eq!(1, iter.len());
        iter.next().unwrap()
    };
    assert_eq!(parsed_chunk.capacity(), chunk.capacity()); // each payload is expected to generate one row
    let (ops, mut columns, vis) = parsed_chunk.into_inner();
    // note that `vis` is not necessarily the same as the original chunk's visibilities

    // concat the rows in the parsed chunk with the `_rw_offset` column
    columns.extend(offsets.into_parts().0);

    Ok(StreamChunk::from_parts(
        ops,
        DataChunk::from_parts(columns.into(), vis),
    ))
}

impl<S: StateStore> Execute for CdcBackfillExecutor<S> {
    fn execute(self: Box<Self>) -> BoxedMessageStream {
        self.execute_inner().boxed()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::str::FromStr;
    use std::time::Duration;

    use either::Either;
    use futures::{StreamExt, pin_mut, stream};
    use risingwave_common::array::{Array, DataChunk, Op, StreamChunk};
    use risingwave_common::catalog::{
        CdcKeyComparison, ColumnDesc, ColumnId, Field, Schema, TableId,
    };
    use risingwave_common::row::{OwnedRow, Row};
    use risingwave_common::types::{DataType, Datum, JsonbVal, ScalarImpl};
    use risingwave_common::util::epoch::test_epoch;
    use risingwave_common::util::iter_util::ZipEqFast;
    use risingwave_common::util::sort_util::OrderType;
    use risingwave_connector::source::cdc::CdcScanOptions;
    use risingwave_connector::source::cdc::external::mock_external_table::MockExternalTableReader;
    use risingwave_connector::source::cdc::external::mysql::MysqlOffset;
    use risingwave_connector::source::cdc::external::{
        CdcOffset, ExternalCdcTableType, ExternalTableConfig, ExternalTableReaderImpl,
        SchemaTableName,
    };
    use risingwave_storage::memory::MemoryStateStore;

    use super::{
        PkCompareInfo, build_reader_and_poll_upstream, can_poll_upstream_while_creating_reader,
    };
    use crate::common::table::test_utils::gen_pbtable;
    use crate::executor::backfill::cdc::cdc_backfill::transform_upstream;
    use crate::executor::backfill::cdc::state::CdcBackfillState;
    use crate::executor::monitor::StreamingMetrics;
    use crate::executor::prelude::StateTable;
    use crate::executor::test_utils::{MessageSender, MockSource};
    use crate::executor::{
        ActorContext, Barrier, CdcBackfillExecutor, ExternalStorageTable, Message,
    };

    #[tokio::test]
    async fn test_transform_upstream_chunk() {
        let schema = Schema::new(vec![
            Field::unnamed(DataType::Jsonb),   // debezium json payload
            Field::unnamed(DataType::Varchar), // _rw_offset
            Field::unnamed(DataType::Varchar), // _rw_table_name
        ]);
        let stream_key = vec![1];
        let (mut tx, source) = MockSource::channel();
        let source = source.into_executor(schema.clone(), stream_key.clone());
        // let payload = r#"{"before": null,"after":{"O_ORDERKEY": 5, "O_CUSTKEY": 44485, "O_ORDERSTATUS": "F", "O_TOTALPRICE": "144659.20", "O_ORDERDATE": "1994-07-30" },"source":{"version": "1.9.7.Final", "connector": "mysql", "name": "RW_CDC_1002", "ts_ms": 1695277757000, "snapshot": "last", "db": "mydb", "sequence": null, "table": "orders_new", "server_id": 0, "gtid": null, "file": "binlog.000008", "pos": 3693, "row": 0, "thread": null, "query": null},"op":"r","ts_ms":1695277757017,"transaction":null}"#.to_string();
        let payload = r#"{ "payload": { "before": null, "after": { "O_ORDERKEY": 5, "O_CUSTKEY": 44485, "O_ORDERSTATUS": "F", "O_TOTALPRICE": "144659.20", "O_ORDERDATE": "1994-07-30" }, "source": { "version": "1.9.7.Final", "connector": "mysql", "name": "RW_CDC_1002", "ts_ms": 1695277757000, "snapshot": "last", "db": "mydb", "sequence": null, "table": "orders_new", "server_id": 0, "gtid": null, "file": "binlog.000008", "pos": 3693, "row": 0, "thread": null, "query": null }, "op": "r", "ts_ms": 1695277757017, "transaction": null } }"#;

        let datums: Vec<Datum> = vec![
            Some(JsonbVal::from_str(payload).unwrap().into()),
            Some("file: 1.binlog, pos: 100".to_owned().into()),
            Some("mydb.orders".to_owned().into()),
        ];

        let mut builders = schema.create_array_builders(8);
        for (builder, datum) in builders.iter_mut().zip_eq_fast(datums.iter()) {
            builder.append(datum.clone());
        }
        let columns = builders
            .into_iter()
            .map(|builder| builder.finish().into())
            .collect();

        // one row chunk
        let chunk = StreamChunk::from_parts(vec![Op::Insert], DataChunk::new(columns, 1));

        tx.push_chunk(chunk);
        let upstream = Box::new(source).execute();

        // schema to the debezium parser
        let columns = vec![
            ColumnDesc::named("O_ORDERKEY", ColumnId::new(1), DataType::Int64),
            ColumnDesc::named("O_CUSTKEY", ColumnId::new(2), DataType::Int64),
            ColumnDesc::named("O_ORDERSTATUS", ColumnId::new(3), DataType::Varchar),
            ColumnDesc::named("O_TOTALPRICE", ColumnId::new(4), DataType::Decimal),
            ColumnDesc::named("O_ORDERDATE", ColumnId::new(5), DataType::Date),
            ColumnDesc::named("commit_ts", ColumnId::new(6), DataType::Timestamptz),
        ];

        let parsed_stream = transform_upstream(upstream, columns, BTreeMap::new(), false);
        pin_mut!(parsed_stream);
        let message = parsed_stream
            .next()
            .await
            .expect("transform stream should yield the input chunk")
            .expect("transforming the CDC chunk should succeed");
        let Message::Chunk(chunk) = message else {
            panic!("expected a transformed chunk");
        };
        assert_eq!(
            chunk
                .rows()
                .map(|(op, row)| (op, row.to_owned_row()))
                .collect::<Vec<_>>(),
            vec![(
                Op::Insert,
                OwnedRow::new(vec![
                    Some(ScalarImpl::Int64(5)),
                    Some(ScalarImpl::Int64(44485)),
                    Some(ScalarImpl::Utf8("F".into())),
                    Some(ScalarImpl::Decimal("144659.20".parse().unwrap())),
                    Some(ScalarImpl::Date("1994-07-30".parse().unwrap())),
                    None,
                    Some(ScalarImpl::Utf8("file: 1.binlog, pos: 100".into())),
                ]),
            )]
        );
    }

    #[tokio::test]
    async fn test_finished_backfill_forwards_without_reader() {
        let actor_context = ActorContext::for_test(1);
        let table_id = TableId::new(1234);
        let external_storage_table = ExternalStorageTable::new(
            table_id,
            SchemaTableName {
                schema_name: "public".to_owned(),
                table_name: "missing_table".to_owned(),
            },
            "mydb".to_owned(),
            ExternalTableConfig::default(),
            ExternalCdcTableType::Unspecified,
            Schema::new(vec![Field::with_name(DataType::Int64, "O_ORDERKEY")]),
            vec![OrderType::ascending()],
            Some(vec![CdcKeyComparison::Native]),
            vec![0],
        );
        let schema = Schema::new(vec![
            Field::unnamed(DataType::Jsonb),   // debezium json payload
            Field::unnamed(DataType::Varchar), // _rw_offset
            Field::unnamed(DataType::Varchar), // _rw_table_name
        ]);
        let stream_key = vec![1];
        let (mut tx, source) = MockSource::channel();
        let source = source
            .stop_on_finish(false)
            .into_executor(schema.clone(), stream_key.clone());
        let output_indices = vec![1, 0, 4]; //reorder
        let output_columns = vec![
            ColumnDesc::named("O_ORDERKEY", ColumnId::new(1), DataType::Int64),
            ColumnDesc::named("O_CUSTKEY", ColumnId::new(2), DataType::Int64),
            ColumnDesc::named("O_ORDERSTATUS", ColumnId::new(3), DataType::Varchar),
            ColumnDesc::named("O_TOTALPRICE", ColumnId::new(4), DataType::Decimal),
            ColumnDesc::named("O_DUMMY", ColumnId::new(5), DataType::Int64),
            ColumnDesc::named("commit_ts", ColumnId::new(6), DataType::Timestamptz),
        ];
        let store = MemoryStateStore::new();
        let mut persisted_state =
            CdcBackfillState::new(table_id, create_cdc_state_table(store.clone()).await, 5);
        persisted_state
            .init_epoch(Barrier::new_test_barrier(test_epoch(6)).epoch)
            .await
            .unwrap();
        persisted_state
            .mutate_and_commit_state(
                Some(OwnedRow::new(vec![Some(ScalarImpl::Int64(5))])),
                Some(CdcOffset::Mysql(MysqlOffset::new(
                    "1.binlog".to_owned(),
                    100,
                ))),
                1,
                true,
                Barrier::new_test_barrier(test_epoch(7)).epoch,
            )
            .await
            .unwrap();
        let state_table = create_cdc_state_table(store).await;
        let cdc = CdcBackfillExecutor::new(
            actor_context,
            external_storage_table,
            source,
            output_indices,
            output_columns,
            None,
            StreamingMetrics::unused().into(),
            state_table,
            None,
            CdcScanOptions::default(),
            BTreeMap::default(),
        );
        let s = cdc.execute_inner();
        pin_mut!(s);

        // send first barrier
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(8)));
        // send chunk
        {
            let payload = r#"{ "payload": { "before": null, "after": { "O_ORDERKEY": 5, "O_CUSTKEY": 44485, "O_ORDERSTATUS": "F", "O_TOTALPRICE": "144659.20", "O_DUMMY": 100 }, "source": { "version": "1.9.7.Final", "connector": "mysql", "name": "RW_CDC_1002", "ts_ms": 1695277757000, "snapshot": "last", "db": "mydb", "sequence": null, "table": "orders_new", "server_id": 0, "gtid": null, "file": "binlog.000008", "pos": 3693, "row": 0, "thread": null, "query": null }, "op": "r", "ts_ms": 1695277757017, "transaction": null } }"#;
            let datums: Vec<Datum> = vec![
                Some(JsonbVal::from_str(payload).unwrap().into()),
                Some("file: 1.binlog, pos: 100".to_owned().into()),
                Some("mydb.orders".to_owned().into()),
            ];
            let mut builders = schema.create_array_builders(8);
            for (builder, datum) in builders.iter_mut().zip_eq_fast(datums.iter()) {
                builder.append(datum.clone());
            }
            let columns = builders
                .into_iter()
                .map(|builder| builder.finish().into())
                .collect();
            // one row chunk
            let chunk = StreamChunk::from_parts(vec![Op::Insert], DataChunk::new(columns, 1));

            tx.push_chunk(chunk);
        }
        let _first_barrier = s.next().await.unwrap();
        let upstream_change_log = s.next().await.unwrap().unwrap();
        let Message::Chunk(chunk) = upstream_change_log else {
            panic!("expect chunk");
        };
        assert_eq!(chunk.columns().len(), 3);
        assert_eq!(chunk.rows().count(), 1);
        assert_eq!(
            chunk.columns()[0].as_int64().iter().collect::<Vec<_>>(),
            vec![Some(44485)]
        );
        assert_eq!(
            chunk.columns()[1].as_int64().iter().collect::<Vec<_>>(),
            vec![Some(5)]
        );
        assert_eq!(
            chunk.columns()[2].as_int64().iter().collect::<Vec<_>>(),
            vec![Some(100)]
        );

        drop(tx);
        assert!(s.next().await.is_none());
    }

    #[test]
    fn test_reader_startup_polling_selection() {
        let recovered_position = OwnedRow::new(vec![Some(ScalarImpl::Int64(1))]);

        assert!(!can_poll_upstream_while_creating_reader(
            Some(&recovered_position),
            false,
        ));
        assert!(can_poll_upstream_while_creating_reader(None, false));
        assert!(can_poll_upstream_while_creating_reader(
            Some(&recovered_position),
            true,
        ));
    }

    #[tokio::test]
    async fn test_snapshot_read_error_rebuilds_reader() {
        let external_table = create_mock_external_table().with_mock_snapshot_errors([1, 0]);
        let reader_create_probe = external_table.clone();
        let (tx, executor) = create_mock_cdc_backfill(
            external_table,
            create_cdc_state_table(MemoryStateStore::new()).await,
            CdcScanOptions {
                snapshot_barrier_interval: 1,
                ..Default::default()
            },
        );
        let executor = executor.execute_inner();
        pin_mut!(executor);

        tx.send_barrier(Barrier::new_test_barrier(test_epoch(1)));
        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));

        // The second barrier starts the snapshot. The first reader fails when it is polled.
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(2)));
        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));

        assert!(
            tokio::time::timeout(Duration::from_millis(20), executor.next())
                .await
                .is_err()
        );
        assert_eq!(reader_create_probe.mock_reader_create_count(), 1);

        // The next barrier checkpoints the resume position before the failed reader is replaced.
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(3)));
        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));

        // The replacement reader succeeds, proving that retries do not reuse the failed reader.
        let Message::Chunk(chunk) = executor.next().await.unwrap().unwrap() else {
            panic!("replacement reader should produce a snapshot chunk");
        };
        assert_eq!(chunk.cardinality(), 6);
        assert_eq!(reader_create_probe.mock_reader_create_count(), 2);

        tx.send_barrier(Barrier::new_test_barrier(test_epoch(4)));
        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));
    }

    #[tokio::test]
    async fn test_snapshot_read_error_before_first_chunk_survives_recovery() {
        let scan_options = || CdcScanOptions {
            snapshot_barrier_interval: 1,
            ..Default::default()
        };

        let memory_state_store = MemoryStateStore::new();

        // The first snapshot read fails before any row is emitted, and the next barrier
        // checkpoints while there is no snapshot cursor.
        {
            let (tx, executor) = create_mock_cdc_backfill(
                create_mock_external_table().with_mock_snapshot_errors([1]),
                create_cdc_state_table(memory_state_store.clone()).await,
                scan_options(),
            );
            let executor = executor.execute_inner();

            pin_mut!(executor);

            for epoch in 1..=3 {
                tx.send_barrier(Barrier::new_test_barrier(test_epoch(epoch)));
                assert!(matches!(
                    executor.next().await.unwrap().unwrap(),
                    Message::Barrier(_)
                ));
            }
        }

        let mut restored_state = CdcBackfillState::new(
            TableId::new(1234),
            create_cdc_state_table(memory_state_store.clone()).await,
            5,
        );
        restored_state
            .init_epoch(Barrier::new_test_barrier(test_epoch(4)).epoch)
            .await
            .unwrap();

        // No snapshot progress was made, so no backfill state should be persisted.
        let state = restored_state.restore_state().await.unwrap();
        assert!(!state.is_finished);
        assert_eq!(state.current_pk_pos, None);
        assert_eq!(state.last_cdc_offset, None);
        assert_eq!(state.row_count, 0);

        // After recovery, the snapshot must restart from the beginning instead of resuming
        // from a NULL cursor.
        let (tx, executor) = create_mock_cdc_backfill(
            create_mock_external_table(),
            create_cdc_state_table(memory_state_store).await,
            scan_options(),
        );
        let executor = executor.execute_inner();

        pin_mut!(executor);

        for epoch in 4..=5 {
            tx.send_barrier(Barrier::new_test_barrier(test_epoch(epoch)));
            assert!(matches!(
                executor.next().await.unwrap().unwrap(),
                Message::Barrier(_)
            ));
        }
        let Message::Chunk(chunk) = tokio::time::timeout(Duration::from_secs(5), executor.next())
            .await
            .expect("recovered backfill should read the snapshot")
            .unwrap()
            .unwrap()
        else {
            panic!("recovered reader should produce a snapshot chunk");
        };

        assert_eq!(chunk.cardinality(), 6);
    }

    #[tokio::test]
    async fn test_disabled_cdc_backfill_finishes_without_table_reader() {
        let actor_context = ActorContext::for_test(1);
        let external_storage_table = ExternalStorageTable::new(
            TableId::new(1234),
            SchemaTableName {
                schema_name: "public".to_owned(),
                table_name: "orders".to_owned(),
            },
            "db".to_owned(),
            ExternalTableConfig::default(),
            ExternalCdcTableType::Unspecified,
            Schema::new(vec![Field::with_name(DataType::Int64, "id")]),
            vec![OrderType::ascending()],
            Some(vec![CdcKeyComparison::Native]),
            vec![0],
        );
        let schema = Schema::new(vec![
            Field::unnamed(DataType::Jsonb),
            Field::unnamed(DataType::Varchar),
            Field::unnamed(DataType::Varchar),
        ]);
        let stream_key = vec![1];
        let (tx, source) = MockSource::channel();
        let source = source.into_executor(schema, stream_key);
        let output_columns = vec![ColumnDesc::named("id", ColumnId::new(1), DataType::Int64)];
        let memory_state_store = MemoryStateStore::new();
        let state_table = create_cdc_state_table(memory_state_store.clone()).await;
        let cdc = CdcBackfillExecutor::new(
            actor_context,
            external_storage_table,
            source,
            vec![0],
            output_columns,
            None,
            StreamingMetrics::unused().into(),
            state_table,
            None,
            CdcScanOptions {
                disable_backfill: true,
                ..CdcScanOptions::default()
            },
            BTreeMap::default(),
        );
        let executor = cdc.execute_inner();
        pin_mut!(executor);

        tx.send_barrier(Barrier::new_test_barrier(test_epoch(1)));
        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));

        tx.send_barrier(Barrier::new_test_barrier(test_epoch(2)));
        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));

        let mut restored_state = CdcBackfillState::new(
            TableId::new(1234),
            create_cdc_state_table(memory_state_store).await,
            5,
        );
        restored_state
            .init_epoch(Barrier::new_test_barrier(test_epoch(2)).epoch)
            .await
            .unwrap();
        let state = restored_state.restore_state().await.unwrap();
        assert!(state.is_finished);
        assert_eq!(state.last_cdc_offset, None);
    }

    #[tokio::test]
    async fn test_unfinished_cdc_backfill_rejects_null_offset_on_restore() {
        let memory_state_store = MemoryStateStore::new();
        let mut state_writer = CdcBackfillState::new(
            TableId::new(1234),
            create_cdc_state_table(memory_state_store.clone()).await,
            5,
        );
        state_writer
            .init_epoch(Barrier::new_test_barrier(test_epoch(1)).epoch)
            .await
            .unwrap();
        state_writer
            .mutate_and_commit_state(
                Some(OwnedRow::new(vec![Some(ScalarImpl::Int64(10))])),
                None,
                10,
                false,
                Barrier::new_test_barrier(test_epoch(2)).epoch,
            )
            .await
            .unwrap();

        let mut restored_state = CdcBackfillState::new(
            TableId::new(1234),
            create_cdc_state_table(memory_state_store).await,
            5,
        );
        restored_state
            .init_epoch(Barrier::new_test_barrier(test_epoch(2)).epoch)
            .await
            .unwrap();

        assert!(restored_state.restore_state().await.is_err());
    }

    fn create_raw_cdc_chunk(rows: &[(&str, &str)]) -> StreamChunk {
        let schema = Schema::new(vec![
            Field::unnamed(DataType::Jsonb),
            Field::unnamed(DataType::Varchar),
        ]);
        let mut builders = schema.create_array_builders(rows.len());
        for (payload, offset) in rows {
            let payload_datum: Datum = Some(JsonbVal::from_str(payload).unwrap().into());
            let offset_datum: Datum = Some((*offset).into());
            builders[0].append(payload_datum);
            builders[1].append(offset_datum);
        }
        let columns = builders
            .into_iter()
            .map(|builder| builder.finish().into())
            .collect();
        StreamChunk::from_parts(
            vec![Op::Insert; rows.len()],
            DataChunk::new(columns, rows.len()),
        )
    }

    fn create_mock_external_table() -> ExternalStorageTable {
        test_external_table(ExternalCdcTableType::Mock)
    }

    fn test_external_table(table_type: ExternalCdcTableType) -> ExternalStorageTable {
        ExternalStorageTable::new(
            TableId::new(1234),
            SchemaTableName {
                schema_name: "public".to_owned(),
                table_name: "mock_table".to_owned(),
            },
            "mydb".to_owned(),
            ExternalTableConfig::default(),
            table_type,
            Schema::new(vec![
                Field::with_name(DataType::Int64, "id"),
                Field::with_name(DataType::Float64, "price"),
            ]),
            vec![OrderType::ascending()],
            Some(vec![CdcKeyComparison::Native]),
            vec![0],
        )
    }

    /// Creates a CDC backfill executor over the `id`/`price` mock table, along with the sender
    /// for its upstream.
    fn create_mock_cdc_backfill(
        external_table: ExternalStorageTable,
        state_table: StateTable<MemoryStateStore>,
        scan_options: CdcScanOptions,
    ) -> (MessageSender, CdcBackfillExecutor<MemoryStateStore>) {
        let (tx, source) = MockSource::channel();
        let source = source.into_executor(
            Schema::new(vec![
                Field::unnamed(DataType::Jsonb),
                Field::unnamed(DataType::Varchar),
            ]),
            vec![0],
        );
        let executor = CdcBackfillExecutor::new(
            ActorContext::for_test(0x1a),
            external_table,
            source,
            vec![0, 1],
            vec![
                ColumnDesc::named("id", ColumnId::new(1), DataType::Int64),
                ColumnDesc::named("price", ColumnId::new(2), DataType::Float64),
            ],
            None,
            StreamingMetrics::unused().into(),
            state_table,
            None,
            scan_options,
            BTreeMap::default(),
        );
        (tx, executor)
    }

    async fn create_cdc_state_table(store: MemoryStateStore) -> StateTable<MemoryStateStore> {
        let state_schema = Schema::new(vec![
            Field::with_name(DataType::Varchar, "split_id"),
            Field::with_name(DataType::Int64, "id"),
            Field::with_name(DataType::Boolean, "backfill_finished"),
            Field::with_name(DataType::Int64, "row_count"),
            Field::with_name(DataType::Jsonb, "cdc_offset"),
        ]);
        let column_descs = vec![
            ColumnDesc::unnamed(ColumnId::from(0), state_schema[0].data_type.clone()),
            ColumnDesc::unnamed(ColumnId::from(1), state_schema[1].data_type.clone()),
            ColumnDesc::unnamed(ColumnId::from(2), state_schema[2].data_type.clone()),
            ColumnDesc::unnamed(ColumnId::from(3), state_schema[3].data_type.clone()),
            ColumnDesc::unnamed(ColumnId::from(4), state_schema[4].data_type.clone()),
        ];

        StateTable::from_table_catalog(
            &gen_pbtable(
                TableId::from(0x42),
                column_descs,
                vec![OrderType::ascending()],
                vec![0],
                0,
            ),
            store,
            None,
        )
        .await
    }

    async fn create_recovering_cdc_backfill() -> (
        MessageSender,
        CdcBackfillExecutor<MemoryStateStore>,
        MemoryStateStore,
    ) {
        let memory_state_store = MemoryStateStore::new();
        let mut state_writer = CdcBackfillState::new(
            TableId::new(1234),
            create_cdc_state_table(memory_state_store.clone()).await,
            5,
        );
        state_writer
            .init_epoch(Barrier::new_test_barrier(test_epoch(1)).epoch)
            .await
            .unwrap();
        state_writer
            .mutate_and_commit_state(
                Some(OwnedRow::new(vec![Some(ScalarImpl::Int64(5))])),
                Some(CdcOffset::Mysql(MysqlOffset::new("1.binlog".to_owned(), 2))),
                5,
                false,
                Barrier::new_test_barrier(test_epoch(2)).epoch,
            )
            .await
            .unwrap();

        let (tx, executor) = create_mock_cdc_backfill(
            create_mock_external_table(),
            create_cdc_state_table(memory_state_store.clone()).await,
            CdcScanOptions::default(),
        );
        (tx, executor, memory_state_store)
    }

    async fn assert_recovery_offset(
        memory_state_store: MemoryStateStore,
        expected_position: u64,
        epoch: u64,
    ) {
        let mut restored_state = CdcBackfillState::new(
            TableId::new(1234),
            create_cdc_state_table(memory_state_store).await,
            5,
        );
        restored_state
            .init_epoch(Barrier::new_test_barrier(epoch).epoch)
            .await
            .unwrap();
        let state = restored_state.restore_state().await.unwrap();
        assert_eq!(
            state.last_cdc_offset,
            Some(CdcOffset::Mysql(MysqlOffset::new(
                "1.binlog".to_owned(),
                expected_position,
            )))
        );
    }

    #[tokio::test]
    async fn test_recovery_filters_upstream_while_reader_is_pending() {
        let chunk = StreamChunk::from_rows(
            &[
                (
                    Op::Insert,
                    OwnedRow::new(vec![
                        Some(ScalarImpl::Int64(4)),
                        Some(ScalarImpl::Float64(44.04.into())),
                        Some(ScalarImpl::Utf8(
                            r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":3},"isHeartbeat":false}"#
                                .into(),
                        )),
                    ]),
                ),
                (
                    Op::Insert,
                    OwnedRow::new(vec![
                        Some(ScalarImpl::Int64(6)),
                        Some(ScalarImpl::Float64(66.06.into())),
                        Some(ScalarImpl::Utf8(
                            r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":4},"isHeartbeat":false}"#
                                .into(),
                        )),
                    ]),
                ),
            ],
            &[DataType::Int64, DataType::Float64, DataType::Varchar],
        );
        let mut upstream = stream::iter([
            Ok(Message::Chunk(chunk)),
            Ok(Message::Barrier(Barrier::new_test_barrier(test_epoch(4)))),
        ]);
        let mut reader_future = Box::pin(std::future::pending::<ExternalTableReaderImpl>());

        let Either::Left(Message::Chunk(chunk)) =
            build_reader_and_poll_upstream(&mut upstream, &mut reader_future)
                .await
                .unwrap()
        else {
            panic!("expected an upstream chunk while the reader is pending");
        };

        let parser = ExternalCdcTableType::Mock.get_cdc_offset_parser().unwrap();
        let (chunk, consumed_offset) =
            CdcBackfillExecutor::<MemoryStateStore>::filter_recovery_chunk(
                &parser,
                chunk,
                &OwnedRow::new(vec![Some(ScalarImpl::Int64(5))]),
                PkCompareInfo {
                    indices: &[0],
                    order: &[OrderType::ascending()],
                    needs_unsigned_i64_compare: &[false],
                },
                &Some(CdcOffset::Mysql(MysqlOffset::new("1.binlog".to_owned(), 2))),
                &[0, 1],
                None,
            )
            .unwrap();
        let chunk = chunk.expect("the scanned row should be emitted");
        assert_eq!(chunk.cardinality(), 1);
        assert_eq!(
            chunk.row_at(0).1.to_owned_row()[0],
            Some(ScalarImpl::Int64(4))
        );
        assert_eq!(
            consumed_offset,
            Some(CdcOffset::Mysql(MysqlOffset::new("1.binlog".to_owned(), 4)))
        );
        assert!(matches!(
            build_reader_and_poll_upstream(&mut upstream, &mut reader_future)
                .await
                .unwrap(),
            Either::Left(Message::Barrier(_))
        ));
    }

    #[tokio::test]
    async fn test_recovery_filters_updates_before_backfill_barrier() {
        let (mut tx, executor, memory_state_store) = create_recovering_cdc_backfill().await;
        let executor = executor.execute_inner();
        pin_mut!(executor);

        tx.send_barrier(Barrier::new_test_barrier(test_epoch(3)));
        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));

        tx.push_chunk(create_raw_cdc_chunk(&[
            (
                r#"{ "payload": { "before": { "id": 1, "price": 11.01 }, "after": { "id": 1, "price": 12.01 }, "source": { "version": "1.9.7.Final", "connector": "mysql", "name": "RW_CDC_1002" }, "op": "u", "ts_ms": 1695277757017, "transaction": null } }"#,
                r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":3},"isHeartbeat":false}"#,
            ),
            (
                r#"{ "payload": { "before": { "id": 6, "price": 66.06 }, "after": { "id": 6, "price": 67.06 }, "source": { "version": "1.9.7.Final", "connector": "mysql", "name": "RW_CDC_1002" }, "op": "u", "ts_ms": 1695277757017, "transaction": null } }"#,
                r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":4},"isHeartbeat":false}"#,
            ),
        ]));
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(4)));

        let Message::Chunk(chunk) = executor.next().await.unwrap().unwrap() else {
            panic!("expected the recovered update before the barrier");
        };
        let rows = chunk
            .rows()
            .map(|(op, row)| (op, row.to_owned_row()))
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, Op::Insert);
        assert_eq!(rows[0].1[0], Some(ScalarImpl::Int64(1)));
        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));
        assert_recovery_offset(memory_state_store, 4, test_epoch(4)).await;
    }

    #[tokio::test]
    async fn test_recovery_preserves_scanned_inserts_and_deletes() {
        let (mut tx, executor, _) = create_recovering_cdc_backfill().await;
        let executor = executor.execute_inner();
        pin_mut!(executor);

        tx.send_barrier(Barrier::new_test_barrier(test_epoch(3)));
        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));
        // This replayed event predates the saved offset and must not lower the offset filter.
        tx.push_chunk(create_raw_cdc_chunk(&[(
            r#"{ "payload": { "before": null, "after": { "id": 3, "price": 30.01 }, "op": "c" } }"#,
            r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":1},"isHeartbeat":false}"#,
        )]));
        tx.push_chunk(create_raw_cdc_chunk(&[
            (
                r#"{ "payload": { "before": null, "after": { "id": 3, "price": 31.01 }, "op": "c" } }"#,
                r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":1},"isHeartbeat":false}"#,
            ),
            (
                r#"{ "payload": { "before": null, "after": { "id": 4, "price": 44.04 }, "op": "c" } }"#,
                r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":2},"isHeartbeat":false}"#,
            ),
            (
                r#"{ "payload": { "before": { "id": 5, "price": 55.05 }, "after": null, "op": "d" } }"#,
                r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":3},"isHeartbeat":false}"#,
            ),
        ]));
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(4)));

        let Message::Chunk(chunk) = executor.next().await.unwrap().unwrap() else {
            panic!("expected the scanned-prefix changes before the barrier");
        };
        let rows = chunk
            .rows()
            .map(|(op, row)| (op, row.to_owned_row()))
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].0, Op::Insert);
        assert_eq!(rows[0].1[0], Some(ScalarImpl::Int64(4)));
        assert_eq!(rows[1].0, Op::Delete);
        assert_eq!(rows[1].1[0], Some(ScalarImpl::Int64(5)));
        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));
    }

    #[tokio::test]
    async fn test_recovery_does_not_leave_deleted_unscanned_row() {
        let (mut tx, mut executor, memory_state_store) = create_recovering_cdc_backfill().await;
        executor.options.snapshot_barrier_interval = 1;
        let executor = executor.execute_inner();
        pin_mut!(executor);

        tx.send_barrier(Barrier::new_test_barrier(test_epoch(3)));
        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));

        // Recover at PK 5, then receive an insert for an unscanned key during startup.
        tx.push_chunk(create_raw_cdc_chunk(&[(
            r#"{ "payload": { "before": null, "after": { "id": 100, "price": 100.01 }, "op": "c" } }"#,
            r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":3},"isHeartbeat":false}"#,
        )]));
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(4)));

        // Normal backfill receives its delete before the snapshot reaches PK 100.
        // The snapshot refresh at barrier 5 scans up to PK 8 and filters out the delete.
        tx.push_chunk(create_raw_cdc_chunk(&[(
            r#"{ "payload": { "before": { "id": 100, "price": 100.01 }, "after": null, "op": "d" } }"#,
            r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":4},"isHeartbeat":false}"#,
        )]));
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(5)));
        // The next snapshot is empty, so backfill completes at barrier 6.
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(6)));

        let mut materialized = BTreeMap::new();
        loop {
            match executor.next().await.unwrap().unwrap() {
                Message::Chunk(chunk) => {
                    for (op, row) in chunk.rows() {
                        let pk = row.datum_at(0).unwrap().into_int64();
                        match op {
                            Op::Insert => {
                                materialized.insert(pk, row.to_owned_row());
                            }
                            Op::Delete => {
                                materialized.remove(&pk);
                            }
                            _ => unreachable!("CDC updates are converted to inserts"),
                        }
                    }
                }
                Message::Barrier(barrier) if barrier.epoch.curr == test_epoch(6) => break,
                Message::Barrier(_) => {}
                Message::Watermark(_) => panic!("unexpected watermark during backfill"),
            }
        }

        assert!(!materialized.contains_key(&100));
        let mut restored_state = CdcBackfillState::new(
            TableId::new(1234),
            create_cdc_state_table(memory_state_store).await,
            5,
        );
        restored_state
            .init_epoch(Barrier::new_test_barrier(test_epoch(6)).epoch)
            .await
            .unwrap();
        assert!(restored_state.restore_state().await.unwrap().is_finished);
    }

    fn postgres_boundary() -> Option<CdcOffset> {
        use risingwave_connector::source::cdc::external::postgres::{
            PostgresOffset, PostgresSnapshot,
        };
        Some(CdcOffset::Postgres(PostgresOffset {
            lsn: 200,
            snapshot: Some(PostgresSnapshot {
                wal_upper: Some(200),
                xmax: 45,
                in_progress: [42].into(),
            }),
            ..Default::default()
        }))
    }

    fn postgres_chunk(events: &[(i64, u64, u64)]) -> StreamChunk {
        postgres_chunk_at(1, events)
    }

    fn postgres_chunk_at(pk: i64, events: &[(i64, u64, u64)]) -> StreamChunk {
        let mut rows = vec![];
        for &(txid, lsn, commit) in events {
            let offset = serde_json::json!({
                "sourcePartition": {},
                "sourceOffset": {"txId": txid, "lsn": lsn, "lsn_proc": lsn, "lsn_commit": commit},
                "isHeartbeat": false,
            });
            let row = OwnedRow::new(vec![Some(pk.into()), Some(offset.to_string().into())]);
            rows.push((Op::Insert, row));
        }
        StreamChunk::from_rows(&rows, &[DataType::Int64, DataType::Varchar])
    }

    fn postgres_wait_handler<'a>(
        executor: &'a mut CdcBackfillExecutor<MemoryStateStore>,
        parser: &'a mut super::CdcOffsetParseFunc,
        low: &'a mut Option<CdcOffset>,
        paused: &'a mut bool,
    ) -> super::NoSnapshotUpstreamHandler<'a, MemoryStateStore> {
        super::NoSnapshotUpstreamHandler {
            actor_ctx: &executor.actor_ctx,
            metrics: &executor.metrics,
            table_id: TableId::new(1234),
            upstream_table_name: "public.events",
            offset_parse_func: parser,
            output_indices: &[0],
            pk_indices: &[0],
            pk_order: executor.external_table.pk_order_types(),
            cursor: None,
            total_snapshot_row_count: 0,
            state_impl: &mut executor.state_impl,
            last_binlog_offset: low,
            wait_buffer: None,
            is_snapshot_paused: paused,
            rate_limit_rps: &mut executor.rate_limit_rps,
        }
    }

    #[tokio::test]
    async fn test_postgres_startup_buffers_and_checkpoints_invisible_writes() {
        let mut parser = ExternalCdcTableType::Postgres
            .get_cdc_offset_parser()
            .unwrap();
        let mut low = postgres_boundary();
        let store = MemoryStateStore::new();
        let (_, mut executor) = create_mock_cdc_backfill(
            create_mock_external_table(),
            create_cdc_state_table(store.clone()).await,
            CdcScanOptions::default(),
        );
        executor
            .state_impl
            .init_epoch(Barrier::new_test_barrier(test_epoch(1)).epoch)
            .await
            .unwrap();
        let mut buffer = vec![];
        let mut paused = false;
        let mut handler = postgres_wait_handler(&mut executor, &mut parser, &mut low, &mut paused);
        handler.wait_buffer = Some(super::PostgresWaitBuffer::new(&mut buffer));
        // 43 was visible. 42 wrote earlier but is still waiting for synchronous
        // replication when its change arrives before the first scan barrier.
        handler
            .handle_upstream(Message::Chunk(postgres_chunk(&[
                (43, 150, 110),
                (42, 100, 180),
            ])))
            .await
            .unwrap();
        handler
            .handle_upstream(Message::Barrier(Barrier::new_test_barrier(test_epoch(2))))
            .await
            .unwrap();

        let mut restored =
            CdcBackfillState::new(TableId::new(1234), create_cdc_state_table(store).await, 5);
        restored
            .init_epoch(Barrier::new_test_barrier(test_epoch(3)).epoch)
            .await
            .unwrap();
        let state = restored.restore_state().await.unwrap();
        assert!(state.current_pk_pos.is_none());
        let Some(CdcOffset::Postgres(pg)) = state.last_cdc_offset else {
            panic!("missing pending transaction")
        };
        assert_eq!(pg.pending_xids, [42].into());
        assert!(pg.snapshot.is_some());

        // Without a restart, emit the buffered event when its PK is reached.
        let pos = OwnedRow::new(vec![Some(1_i64.into())]);
        let (_, count, consumed) =
            CdcBackfillExecutor::<MemoryStateStore>::consume_upstream_chunk_buffer(
                &parser,
                &mut buffer,
                Some(&pos),
                PkCompareInfo {
                    indices: &[0],
                    order: &[OrderType::ascending()],
                    needs_unsigned_i64_compare: &[false],
                },
                &low,
                &[0],
            )
            .unwrap();
        assert_eq!(count, 1);
        assert_eq!(consumed, low);
        assert!(buffer.is_empty());
    }

    #[tokio::test]
    async fn test_postgres_visibility_wait_forwards_barriers_and_freezes_pending_xids() {
        use super::NoSnapshotUpstreamOutcome::Continue;

        let store = MemoryStateStore::new();
        let (_, mut executor) = create_mock_cdc_backfill(
            create_mock_external_table(),
            create_cdc_state_table(store.clone()).await,
            CdcScanOptions::default(),
        );
        let barrier = |n| Barrier::new_test_barrier(test_epoch(n));
        executor
            .state_impl
            .init_epoch(barrier(1).epoch)
            .await
            .unwrap();
        let mut parser = ExternalCdcTableType::Postgres
            .get_cdc_offset_parser()
            .unwrap();
        let mut low = postgres_boundary();
        let Some(CdcOffset::Postgres(pg)) = &mut low else {
            unreachable!()
        };
        pg.pending_xids.insert(42);
        let pos = OwnedRow::new(vec![Some(1_i64.into())]);
        let mut buffer = vec![];
        let mut paused = false;
        let mut handler = postgres_wait_handler(&mut executor, &mut parser, &mut low, &mut paused);
        handler.cursor = Some(super::SnapshotCursor {
            pk_pos: &pos,
            pk_needs_unsigned_i64_compare: &[false],
        });
        handler.wait_buffer = Some(super::PostgresWaitBuffer::new(&mut buffer));

        // While 42 waits on a standby, 46 writes ahead of the cursor and 47
        // writes behind it. Only the latter should be sent before the barrier.
        let mut upstream = stream::iter([
            Ok(Message::Chunk(postgres_chunk_at(2, &[(46, 210, 201)]))),
            Ok(Message::Chunk(postgres_chunk(&[(47, 230, 220)]))),
            Ok(Message::Barrier(barrier(2))),
        ]);
        let mut check = Box::pin(std::future::pending::<()>());
        assert!(matches!(
            handler
                .wait_for_reader(&mut upstream, &mut check)
                .await
                .unwrap(),
            Either::Left(Continue(None))
        ));
        assert!(
            matches!(handler.wait_for_reader(&mut upstream, &mut check).await.unwrap(),
            Either::Left(Continue(Some(Message::Chunk(chunk)))) if chunk.cardinality() == 1)
        );
        assert!(matches!(
            handler
                .wait_for_reader(&mut upstream, &mut check)
                .await
                .unwrap(),
            Either::Left(Continue(Some(Message::Barrier(_))))
        ));

        // Only recovery loses the live buffer and must wait for both XIDs.
        let mut restored =
            CdcBackfillState::new(TableId::new(1234), create_cdc_state_table(store).await, 5);
        restored.init_epoch(barrier(3).epoch).await.unwrap();
        let state = restored.restore_state().await.unwrap();
        assert_eq!(state.current_pk_pos, Some(pos));
        assert!(
            matches!(state.last_cdc_offset, Some(CdcOffset::Postgres(pg)) if pg.pending_xids == [42, 46].into())
        );
        assert!(matches!(&low, Some(CdcOffset::Postgres(pg)) if pg.pending_xids == [42].into()));

        let (_, count, _) = CdcBackfillExecutor::<MemoryStateStore>::consume_upstream_chunk_buffer(
            &parser,
            &mut buffer,
            Some(&OwnedRow::new(vec![Some(2_i64.into())])),
            PkCompareInfo {
                indices: &[0],
                order: &[OrderType::ascending()],
                needs_unsigned_i64_compare: &[false],
            },
            &low,
            &[0],
        )
        .unwrap();
        assert_eq!(count, 1);
        assert!(buffer.is_empty());
    }

    #[tokio::test]
    async fn test_postgres_scanned_burst_does_not_force_snapshot_read() {
        let store = MemoryStateStore::new();
        let mut state = CdcBackfillState::new(
            TableId::new(1234),
            create_cdc_state_table(store.clone()).await,
            5,
        );
        let barrier = |n| Barrier::new_test_barrier(test_epoch(n));
        state.init_epoch(barrier(1).epoch).await.unwrap();
        let pos = OwnedRow::new(vec![Some(5_i64.into())]);
        state
            .mutate_and_commit_state(
                Some(pos.clone()),
                postgres_boundary(),
                5,
                false,
                barrier(2).epoch,
            )
            .await
            .unwrap();
        let (mut tx, executor) = create_mock_cdc_backfill(
            test_external_table(ExternalCdcTableType::Postgres).with_mock_snapshot_errors([]),
            create_cdc_state_table(store.clone()).await,
            CdcScanOptions::default(),
        );
        let executor = executor.execute_inner();
        pin_mut!(executor);
        tx.send_barrier(barrier(3));
        tx.send_barrier(barrier(4));
        let payload = r#"{"payload":{"after":{"id":1,"price":2},"op":"c","source":{"connector":"postgres"}}}"#;
        let offset = r#"{"sourcePartition":{},"sourceOffset":{"txId":46,"lsn":210,"lsn_proc":210},"isHeartbeat":false}"#;
        tx.push_chunk(create_raw_cdc_chunk(&vec![
            (payload, offset);
            super::MAX_WAIT_BUFFER_ROWS
        ]));
        tx.send_barrier(barrier(5));

        for n in [3, 4] {
            assert!(
                matches!(executor.next().await.unwrap().unwrap(), Message::Barrier(b) if b.epoch == barrier(n).epoch)
            );
        }
        // A forced read would emit a mock snapshot chunk before these changes.
        let Message::Chunk(chunk) = executor.next().await.unwrap().unwrap() else {
            panic!("expected scanned changes before the barrier")
        };
        assert_eq!(chunk.cardinality(), super::MAX_WAIT_BUFFER_ROWS);
        assert!(
            matches!(executor.next().await.unwrap().unwrap(), Message::Barrier(b) if b.epoch == barrier(5).epoch)
        );
        let mut restored =
            CdcBackfillState::new(TableId::new(1234), create_cdc_state_table(store).await, 5);
        restored.init_epoch(barrier(6).epoch).await.unwrap();
        assert_eq!(
            restored.restore_state().await.unwrap().current_pk_pos,
            Some(pos)
        );
        assert!(!restored.has_spill());
    }

    #[tokio::test]
    async fn test_postgres_spill_forwards_checkpoint_and_recovers_in_order() {
        use futures::TryStreamExt;

        use super::NoSnapshotUpstreamOutcome::Continue;

        let store = MemoryStateStore::new();
        let (_, mut executor) = create_mock_cdc_backfill(
            create_mock_external_table(),
            create_cdc_state_table(store.clone()).await,
            CdcScanOptions::default(),
        );
        let epoch = |n| Barrier::new_test_barrier(test_epoch(n)).epoch;
        executor.state_impl.init_epoch(epoch(1)).await.unwrap();
        let mut parser = ExternalCdcTableType::Postgres
            .get_cdc_offset_parser()
            .unwrap();
        let mut low = postgres_boundary();
        let Some(CdcOffset::Postgres(pg)) = &mut low else {
            unreachable!()
        };
        pg.pending_xids.insert(42);
        let mut paused = false;
        let mut handler = postgres_wait_handler(&mut executor, &mut parser, &mut low, &mut paused);
        let mut chunks = vec![];
        let mut buffer = super::PostgresWaitBuffer::new(&mut chunks);
        buffer.rows = super::MAX_WAIT_BUFFER_ROWS - 1;
        handler.wait_buffer = Some(buffer);
        // The reader cannot see 42 until the source acknowledges this very
        // checkpoint. Newer changes must neither block it nor extend the wait.
        let delete = StreamChunk::from_parts(
            vec![Op::Delete],
            postgres_chunk_at(2, &[(48, 240, 230)]).into_parts().0,
        );
        let mut upstream = stream::iter([
            Ok(Message::Chunk(postgres_chunk(&[(46, 210, 201)]))),
            Ok(Message::Chunk(postgres_chunk_at(2, &[(47, 220, 211)]))),
            Ok(Message::Chunk(delete)),
            Ok(Message::Barrier(Barrier::new_test_barrier(test_epoch(2)))),
        ]);
        let mut check = Box::pin(std::future::pending::<()>());
        tokio::time::timeout(Duration::from_secs(5), async {
            for _ in 0..3 {
                assert!(matches!(
                    handler
                        .wait_for_reader(&mut upstream, &mut check)
                        .await
                        .unwrap(),
                    Either::Left(Continue(None))
                ));
            }
            assert!(matches!(
                handler
                    .wait_for_reader(&mut upstream, &mut check)
                    .await
                    .unwrap(),
                Either::Left(Continue(Some(Message::Barrier(_))))
            ));
        })
        .await
        .unwrap();
        assert!(chunks.is_empty());

        let mut restored = CdcBackfillState::new(
            TableId::new(1234),
            create_cdc_state_table(store.clone()).await,
            5,
        );
        restored.init_epoch(epoch(3)).await.unwrap();
        let state = restored.restore_state().await.unwrap();
        assert!(state.current_pk_pos.is_none());
        assert!(restored.has_spill());
        let mut low = state.last_cdc_offset;
        let Some(CdcOffset::Postgres(pg)) = &mut low else {
            unreachable!()
        };
        assert_eq!(pg.pending_xids, [42].into());
        pg.pending_xids.clear();

        let pos = OwnedRow::new(vec![Some(1_i64.into())]);
        let emitted: Vec<_> = CdcBackfillExecutor::consume_postgres_spill(
            &mut restored,
            &mut parser,
            Some(&pos),
            PkCompareInfo {
                indices: &[0],
                order: &[OrderType::ascending()],
                needs_unsigned_i64_compare: &[false],
            },
            &low,
            &[0],
        )
        .try_collect()
        .await
        .unwrap();
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].row_at(0).1.datum_at(0).unwrap().into_int64(), 1);
        restored
            .mutate_and_commit_state(Some(pos.clone()), low.clone(), 1, false, epoch(4))
            .await
            .unwrap();

        // Recover again after compacting the queue. Both changes to key 2
        // must survive in source order, including the final delete.
        let mut resumed = CdcBackfillState::new(
            TableId::new(1234),
            create_cdc_state_table(store.clone()).await,
            5,
        );
        resumed.init_epoch(epoch(5)).await.unwrap();
        assert_eq!(
            resumed.restore_state().await.unwrap().current_pk_pos,
            Some(pos)
        );
        let tail: Vec<_> = resumed
            .partition_spill(|c| Ok((Some(c), None)))
            .try_collect()
            .await
            .unwrap();
        assert_eq!(tail.len(), 2);
        assert_eq!(tail[0].ops(), &[Op::Insert]);
        assert_eq!(tail[1].ops(), &[Op::Delete]);
        assert!(
            tail.iter()
                .all(|c| c.row_at(0).1.datum_at(0).unwrap().into_int64() == 2)
        );
        assert!(!resumed.has_spill());
        resumed
            .mutate_and_commit_state(None, low, 2, true, epoch(6))
            .await
            .unwrap();
        let mut finished =
            CdcBackfillState::new(TableId::new(1234), create_cdc_state_table(store).await, 5);
        finished.init_epoch(epoch(7)).await.unwrap();
        assert!(finished.restore_state().await.unwrap().is_finished);
        assert!(!finished.has_spill());
    }

    #[tokio::test]
    async fn test_postgres_spill_cleared_before_first_cursor() {
        use futures::TryStreamExt;
        let store = MemoryStateStore::new();
        let mut state = CdcBackfillState::new(
            TableId::new(1234),
            create_cdc_state_table(store.clone()).await,
            5,
        );
        let epoch = |n| Barrier::new_test_barrier(test_epoch(n)).epoch;
        state.init_epoch(epoch(1)).await.unwrap();
        let mut chunks = vec![postgres_chunk(&[(43, 150, 110), (44, 160, 120)])];
        let mut buffer = super::PostgresWaitBuffer::new(&mut chunks);
        buffer.bytes = super::MAX_WAIT_BUFFER_BYTES;
        buffer.spill_if_needed(&mut state).await.unwrap();
        state
            .mutate_and_commit_state(None, postgres_boundary(), 0, false, epoch(2))
            .await
            .unwrap();
        let parser = ExternalCdcTableType::Postgres
            .get_cdc_offset_parser()
            .unwrap();
        let mut low = postgres_boundary();
        // A new SQL sample covers every event received during reader setup.
        state
            .partition_spill(|chunk| {
                let filtered = super::filter_postgres_snapshot(chunk, &parser, &mut low)?;
                Ok((None, filtered.has_visible_rows().then_some(filtered)))
            })
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(!state.has_spill());
        state
            .mutate_and_commit_state(None, low, 0, false, epoch(3))
            .await
            .unwrap();
        let mut restored =
            CdcBackfillState::new(TableId::new(1234), create_cdc_state_table(store).await, 5);
        restored.init_epoch(epoch(4)).await.unwrap();
        assert!(
            restored
                .restore_state()
                .await
                .unwrap()
                .current_pk_pos
                .is_none()
        );
        assert!(!restored.has_spill());
    }

    #[test]
    fn test_postgres_snapshot_visibility_across_chunks() {
        let parser = ExternalCdcTableType::Postgres
            .get_cdc_offset_parser()
            .unwrap();
        let mut low = postgres_boundary();
        let first =
            super::filter_postgres_snapshot(postgres_chunk(&[(42, 100, 110)]), &parser, &mut low)
                .unwrap();
        assert_eq!(first.cardinality(), 1);
        let consumed = super::get_cdc_chunk_last_offset(&parser, &first)
            .unwrap()
            .unwrap();
        super::advance_offset(&mut low, consumed);
        let mut low = serde_json::from_value(serde_json::to_value(low).unwrap()).unwrap();
        // Commit order need not be visibility order. Both later commits were
        // visible to the scan, even if a checkpoint separates these chunks.
        for row in [(43, 140, 130), (44, 170, 160)] {
            let old =
                super::filter_postgres_snapshot(postgres_chunk(&[row]), &parser, &mut low).unwrap();
            assert_eq!(old.cardinality(), 0);
        }
        let next =
            super::filter_postgres_snapshot(postgres_chunk(&[(46, 90, 190)]), &parser, &mut low)
                .unwrap();
        assert_eq!(next.cardinality(), 1);
        assert!(
            matches!(low, Some(CdcOffset::Postgres(ref pg)) if pg.txid == 42 && pg.snapshot.is_some())
        );
    }

    #[tokio::test]
    async fn test_finished_postgres_scan_filters_lagging_source_after_recovery() {
        let store = MemoryStateStore::new();
        let mut state = CdcBackfillState::new(
            TableId::new(1234),
            create_cdc_state_table(store.clone()).await,
            5,
        );
        let barrier = |n| Barrier::new_test_barrier(test_epoch(n));
        state.init_epoch(barrier(1).epoch).await.unwrap();
        state
            .mutate_and_commit_state(None, postgres_boundary(), 0, true, barrier(2).epoch)
            .await
            .unwrap();
        let (mut tx, executor) = create_mock_cdc_backfill(
            test_external_table(ExternalCdcTableType::Postgres),
            create_cdc_state_table(store.clone()).await,
            CdcScanOptions::default(),
        );
        let executor = executor.execute_inner();
        pin_mut!(executor);
        tx.send_barrier(barrier(3));
        let payload = r#"{"payload":{"after":{"id":1,"price":2},"op":"c","source":{"connector":"postgres"}}}"#;
        let old = r#"{"sourcePartition":{},"sourceOffset":{"txId":43,"lsn":150,"lsn_proc":150},"isHeartbeat":false}"#;
        let new = r#"{"sourcePartition":{},"sourceOffset":{"txId":46,"lsn":205,"lsn_proc":205},"isHeartbeat":false}"#;
        tx.push_chunk(create_raw_cdc_chunk(&[(payload, old)]));
        tx.send_barrier(barrier(4));
        tx.push_chunk(create_raw_cdc_chunk(&[(payload, new)]));
        tx.send_barrier(barrier(5));
        for is_chunk in [false, false, true, false] {
            let msg = executor.next().await.unwrap().unwrap();
            assert_eq!(matches!(msg, Message::Chunk(_)), is_chunk);
        }
        let mut restored =
            CdcBackfillState::new(TableId::new(1234), create_cdc_state_table(store).await, 5);
        restored.init_epoch(barrier(6).epoch).await.unwrap();
        let offset = restored.restore_state().await.unwrap().last_cdc_offset;
        assert!(matches!(offset, Some(CdcOffset::Postgres(pg)) if pg.snapshot.is_none()));
    }

    #[test]
    fn test_postgres_wal_proves_visibility_after_half_an_xid_cycle() {
        let parser = ExternalCdcTableType::Postgres
            .get_cdc_offset_parser()
            .unwrap();
        let xid = 45 + (1_i64 << 31);
        for event in [(xid, 201, 180), (xid, 100, 200)] {
            let mut low = postgres_boundary();
            let chunk = super::filter_postgres_snapshot(
                postgres_chunk(&[event, (43, 110, 205)]),
                &parser,
                &mut low,
            )
            .unwrap();
            assert_eq!(chunk.cardinality(), 2);
            assert!(matches!(low, Some(CdcOffset::Postgres(pg)) if pg.snapshot.is_none()));
        }
    }

    #[test]
    fn test_consume_upstream_chunk_buffer_retains_future_rows() {
        let mut upstream_chunk_buffer = vec![StreamChunk::from_rows(
            &[
                (
                    Op::Insert,
                    OwnedRow::new(vec![
                        Some(ScalarImpl::Int64(1)),
                        Some(ScalarImpl::Int64(100)),
                        Some(ScalarImpl::Utf8(
                            r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":3},"isHeartbeat":false}"#
                                .into(),
                        )),
                    ]),
                ),
                (
                    Op::Insert,
                    OwnedRow::new(vec![
                        Some(ScalarImpl::Int64(6)),
                        Some(ScalarImpl::Int64(600)),
                        Some(ScalarImpl::Utf8(
                            r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":4},"isHeartbeat":false}"#
                                .into(),
                        )),
                    ]),
                ),
            ],
            &[DataType::Int64, DataType::Int64, DataType::Varchar],
        )];

        let (emitted_chunks, drained_row_count, drained_offset) =
            CdcBackfillExecutor::<MemoryStateStore>::consume_upstream_chunk_buffer(
                &MockExternalTableReader::get_cdc_offset_parser(),
                &mut upstream_chunk_buffer,
                Some(&OwnedRow::new(vec![Some(ScalarImpl::Int64(5))])),
                PkCompareInfo {
                    indices: &[0],
                    order: &[OrderType::ascending()],
                    needs_unsigned_i64_compare: &[false],
                },
                &Some(CdcOffset::Mysql(MysqlOffset::new("1.binlog".to_owned(), 2))),
                &[0, 1],
            )
            .unwrap();

        assert_eq!(drained_row_count, 1);
        assert_eq!(
            drained_offset,
            Some(CdcOffset::Mysql(MysqlOffset::new("1.binlog".to_owned(), 3)))
        );
        assert_eq!(emitted_chunks.len(), 1);
        assert_eq!(emitted_chunks[0].rows().count(), 1);
        assert_eq!(
            emitted_chunks[0].rows().next().unwrap().1.to_owned_row(),
            OwnedRow::new(vec![
                Some(ScalarImpl::Int64(1)),
                Some(ScalarImpl::Int64(100))
            ])
        );

        assert_eq!(upstream_chunk_buffer.len(), 1);
        assert_eq!(upstream_chunk_buffer[0].rows().count(), 1);
        assert_eq!(
            upstream_chunk_buffer[0]
                .rows()
                .next()
                .unwrap()
                .1
                .to_owned_row(),
            OwnedRow::new(vec![
                Some(ScalarImpl::Int64(6)),
                Some(ScalarImpl::Int64(600)),
                Some(ScalarImpl::Utf8(
                    r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":4},"isHeartbeat":false}"#
                        .into(),
                )),
            ])
        );
    }

    #[test]
    fn test_consume_buffer_uses_unsigned_bigint_pk_order() {
        let mut upstream_chunk_buffer = vec![StreamChunk::from_rows(
            &[
                (
                    Op::Insert,
                    OwnedRow::new(vec![
                        Some(ScalarImpl::Int64(4)),
                        Some(ScalarImpl::Int64(400)),
                        Some(ScalarImpl::Utf8(
                            r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":3},"isHeartbeat":false}"#
                                .into(),
                        )),
                    ]),
                ),
                (
                    Op::Insert,
                    OwnedRow::new(vec![
                        // `u64::MAX` represented in RisingWave's `i64` storage.
                        Some(ScalarImpl::Int64(-1)),
                        Some(ScalarImpl::Int64(900)),
                        Some(ScalarImpl::Utf8(
                            r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":4},"isHeartbeat":false}"#
                                .into(),
                        )),
                    ]),
                ),
            ],
            &[DataType::Int64, DataType::Int64, DataType::Varchar],
        )];

        let (emitted_chunks, drained_row_count, drained_offset) =
            CdcBackfillExecutor::<MemoryStateStore>::consume_upstream_chunk_buffer(
                &MockExternalTableReader::get_cdc_offset_parser(),
                &mut upstream_chunk_buffer,
                Some(&OwnedRow::new(vec![Some(ScalarImpl::Int64(5))])),
                PkCompareInfo {
                    indices: &[0],
                    order: &[OrderType::ascending()],
                    needs_unsigned_i64_compare: &[true],
                },
                &Some(CdcOffset::Mysql(MysqlOffset::new("1.binlog".to_owned(), 2))),
                &[0, 1],
            )
            .unwrap();

        assert_eq!(drained_row_count, 1);
        assert_eq!(
            drained_offset,
            Some(CdcOffset::Mysql(MysqlOffset::new("1.binlog".to_owned(), 3)))
        );
        assert_eq!(emitted_chunks.len(), 1);
        assert_eq!(
            emitted_chunks[0].rows().next().unwrap().1.to_owned_row(),
            OwnedRow::new(vec![
                Some(ScalarImpl::Int64(4)),
                Some(ScalarImpl::Int64(400))
            ])
        );

        assert_eq!(upstream_chunk_buffer.len(), 1);
        assert_eq!(
            upstream_chunk_buffer[0]
                .rows()
                .next()
                .unwrap()
                .1
                .to_owned_row(),
            OwnedRow::new(vec![
                Some(ScalarImpl::Int64(-1)),
                Some(ScalarImpl::Int64(900)),
                Some(ScalarImpl::Utf8(
                    r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":4},"isHeartbeat":false}"#
                        .into(),
                )),
            ])
        );
    }

    #[test]
    fn test_consume_buffer_non_monotonic_pk_in_chunk() {
        let mut upstream_chunk_buffer = vec![StreamChunk::from_rows(
            &[
                (
                    Op::Insert,
                    OwnedRow::new(vec![
                        Some(ScalarImpl::Int64(1)),
                        Some(ScalarImpl::Int64(100)),
                        Some(ScalarImpl::Utf8(
                            r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":3},"isHeartbeat":false}"#
                                .into(),
                        )),
                    ]),
                ),
                (
                    Op::Insert,
                    OwnedRow::new(vec![
                        Some(ScalarImpl::Int64(6)),
                        Some(ScalarImpl::Int64(600)),
                        Some(ScalarImpl::Utf8(
                            r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":4},"isHeartbeat":false}"#
                                .into(),
                        )),
                    ]),
                ),
                (
                    Op::Insert,
                    OwnedRow::new(vec![
                        Some(ScalarImpl::Int64(2)),
                        Some(ScalarImpl::Int64(200)),
                        Some(ScalarImpl::Utf8(
                            r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":5},"isHeartbeat":false}"#
                                .into(),
                        )),
                    ]),
                ),
            ],
            &[DataType::Int64, DataType::Int64, DataType::Varchar],
        )];

        let (emitted_chunks, drained_row_count, drained_offset) =
            CdcBackfillExecutor::<MemoryStateStore>::consume_upstream_chunk_buffer(
                &MockExternalTableReader::get_cdc_offset_parser(),
                &mut upstream_chunk_buffer,
                Some(&OwnedRow::new(vec![Some(ScalarImpl::Int64(5))])),
                PkCompareInfo {
                    indices: &[0],
                    order: &[OrderType::ascending()],
                    needs_unsigned_i64_compare: &[false],
                },
                &Some(CdcOffset::Mysql(MysqlOffset::new("1.binlog".to_owned(), 2))),
                &[0, 1],
            )
            .unwrap();

        assert_eq!(drained_row_count, 2);
        assert_eq!(
            drained_offset,
            Some(CdcOffset::Mysql(MysqlOffset::new("1.binlog".to_owned(), 3)))
        );
        assert_eq!(emitted_chunks.len(), 1);
        assert_eq!(emitted_chunks[0].rows().count(), 2);
        assert_eq!(
            emitted_chunks[0]
                .rows()
                .map(|(_, row)| row.to_owned_row())
                .collect::<Vec<_>>(),
            vec![
                OwnedRow::new(vec![
                    Some(ScalarImpl::Int64(1)),
                    Some(ScalarImpl::Int64(100))
                ]),
                OwnedRow::new(vec![
                    Some(ScalarImpl::Int64(2)),
                    Some(ScalarImpl::Int64(200))
                ]),
            ]
        );

        assert_eq!(upstream_chunk_buffer.len(), 1);
        assert_eq!(upstream_chunk_buffer[0].rows().count(), 1);
        assert_eq!(
            upstream_chunk_buffer[0]
                .rows()
                .next()
                .unwrap()
                .1
                .to_owned_row(),
            OwnedRow::new(vec![
                Some(ScalarImpl::Int64(6)),
                Some(ScalarImpl::Int64(600)),
                Some(ScalarImpl::Utf8(
                    r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":4},"isHeartbeat":false}"#
                        .into(),
                )),
            ])
        );
    }

    #[test]
    fn test_consume_buffer_processes_chunks_after_future_row() {
        let mut upstream_chunk_buffer = vec![
            StreamChunk::from_rows(
                &[
                    (
                        Op::Insert,
                        OwnedRow::new(vec![
                            Some(ScalarImpl::Int64(1)),
                            Some(ScalarImpl::Int64(100)),
                            Some(ScalarImpl::Utf8(
                                r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":3},"isHeartbeat":false}"#
                                    .into(),
                            )),
                        ]),
                    ),
                    (
                        Op::Insert,
                        OwnedRow::new(vec![
                            Some(ScalarImpl::Int64(6)),
                            Some(ScalarImpl::Int64(600)),
                            Some(ScalarImpl::Utf8(
                                r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":4},"isHeartbeat":false}"#
                                    .into(),
                            )),
                        ]),
                    ),
                ],
                &[DataType::Int64, DataType::Int64, DataType::Varchar],
            ),
            StreamChunk::from_rows(
                &[(
                    Op::Insert,
                    OwnedRow::new(vec![
                        Some(ScalarImpl::Int64(2)),
                        Some(ScalarImpl::Int64(200)),
                        Some(ScalarImpl::Utf8(
                            r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":5},"isHeartbeat":false}"#
                                .into(),
                        )),
                    ]),
                )],
                &[DataType::Int64, DataType::Int64, DataType::Varchar],
            ),
        ];

        let (emitted_chunks, drained_row_count, drained_offset) =
            CdcBackfillExecutor::<MemoryStateStore>::consume_upstream_chunk_buffer(
                &MockExternalTableReader::get_cdc_offset_parser(),
                &mut upstream_chunk_buffer,
                Some(&OwnedRow::new(vec![Some(ScalarImpl::Int64(5))])),
                PkCompareInfo {
                    indices: &[0],
                    order: &[OrderType::ascending()],
                    needs_unsigned_i64_compare: &[false],
                },
                &Some(CdcOffset::Mysql(MysqlOffset::new("1.binlog".to_owned(), 2))),
                &[0, 1],
            )
            .unwrap();

        assert_eq!(drained_row_count, 2);
        assert_eq!(
            drained_offset,
            Some(CdcOffset::Mysql(MysqlOffset::new("1.binlog".to_owned(), 3)))
        );
        assert_eq!(emitted_chunks.len(), 2);
        assert_eq!(emitted_chunks[0].rows().count(), 1);
        assert_eq!(emitted_chunks[1].rows().count(), 1);
        assert_eq!(
            emitted_chunks[1].rows().next().unwrap().1.to_owned_row(),
            OwnedRow::new(vec![
                Some(ScalarImpl::Int64(2)),
                Some(ScalarImpl::Int64(200))
            ])
        );

        assert_eq!(upstream_chunk_buffer.len(), 1);
        assert_eq!(
            upstream_chunk_buffer[0]
                .rows()
                .next()
                .unwrap()
                .1
                .to_owned_row(),
            OwnedRow::new(vec![
                Some(ScalarImpl::Int64(6)),
                Some(ScalarImpl::Int64(600)),
                Some(ScalarImpl::Utf8(
                    r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":4},"isHeartbeat":false}"#
                        .into(),
                )),
            ])
        );
    }

    #[test]
    fn test_consume_buffer_advances_offset_after_preceding_rows_are_emitted() {
        let mut upstream_chunk_buffer = vec![StreamChunk::from_rows(
            &[
                (
                    Op::Insert,
                    OwnedRow::new(vec![
                        Some(ScalarImpl::Int64(6)),
                        Some(ScalarImpl::Int64(600)),
                        Some(ScalarImpl::Utf8(
                            r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":4},"isHeartbeat":false}"#
                                .into(),
                        )),
                    ]),
                ),
                (
                    Op::Insert,
                    OwnedRow::new(vec![
                        Some(ScalarImpl::Int64(2)),
                        Some(ScalarImpl::Int64(200)),
                        Some(ScalarImpl::Utf8(
                            r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":5},"isHeartbeat":false}"#
                                .into(),
                        )),
                    ]),
                ),
            ],
            &[DataType::Int64, DataType::Int64, DataType::Varchar],
        )];

        let (_, drained_row_count, drained_offset) =
            CdcBackfillExecutor::<MemoryStateStore>::consume_upstream_chunk_buffer(
                &MockExternalTableReader::get_cdc_offset_parser(),
                &mut upstream_chunk_buffer,
                Some(&OwnedRow::new(vec![Some(ScalarImpl::Int64(6))])),
                PkCompareInfo {
                    indices: &[0],
                    order: &[OrderType::ascending()],
                    needs_unsigned_i64_compare: &[false],
                },
                &Some(CdcOffset::Mysql(MysqlOffset::new("1.binlog".to_owned(), 3))),
                &[0, 1],
            )
            .unwrap();

        assert_eq!(drained_row_count, 2);
        assert_eq!(
            drained_offset,
            Some(CdcOffset::Mysql(MysqlOffset::new("1.binlog".to_owned(), 5)))
        );
        assert!(upstream_chunk_buffer.is_empty());
    }

    #[tokio::test]
    async fn test_cdc_backfill_persists_buffered_offset_on_checkpoint() {
        let memory_state_store = MemoryStateStore::new();
        let state_table = create_cdc_state_table(memory_state_store.clone()).await;

        let (mut tx, executor) = create_mock_cdc_backfill(
            create_mock_external_table(),
            state_table,
            CdcScanOptions {
                snapshot_barrier_interval: 10,
                ..Default::default()
            },
        );
        let executor = executor.execute_inner();
        pin_mut!(executor);

        tx.send_barrier(Barrier::new_test_barrier(test_epoch(1)));
        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));

        tx.send_barrier(Barrier::new_test_barrier(test_epoch(2)));
        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));

        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Chunk(_)
        ));

        tx.push_chunk(create_raw_cdc_chunk(&[
            (
                r#"{ "payload": { "before": null, "after": { "id": 1, "price": 10.01 }, "source": { "version": "1.9.7.Final", "connector": "mysql", "name": "RW_CDC_1002" }, "op": "r", "ts_ms": 1695277757017, "transaction": null } }"#,
                r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":3},"isHeartbeat":false}"#,
            ),
            (
                r#"{ "payload": { "before": null, "after": { "id": 6, "price": 66.06 }, "source": { "version": "1.9.7.Final", "connector": "mysql", "name": "RW_CDC_1002" }, "op": "r", "ts_ms": 1695277757017, "transaction": null } }"#,
                r#"{"sourcePartition":{},"sourceOffset":{"file":"1.binlog","pos":4},"isHeartbeat":false}"#,
            ),
        ]));
        tx.send_barrier(Barrier::new_test_barrier(test_epoch(3)));

        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Chunk(_)
        ));
        assert!(matches!(
            executor.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));

        let mut restored_state = CdcBackfillState::new(
            TableId::new(1234),
            create_cdc_state_table(memory_state_store).await,
            5,
        );
        restored_state
            .init_epoch(Barrier::new_test_barrier(test_epoch(3)).epoch)
            .await
            .unwrap();
        let state = restored_state.restore_state().await.unwrap();
        assert_eq!(
            state.last_cdc_offset,
            Some(CdcOffset::Mysql(MysqlOffset::new("1.binlog".to_owned(), 4)))
        );
    }
}
