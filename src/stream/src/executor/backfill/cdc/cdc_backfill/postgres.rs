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

//! PostgreSQL serial backfill. A decoded commit may still be waiting for a
//! synchronous standby, so even a *later* SELECT can return the old row.
//! Keep changes for the unscanned suffix in the same checkpoint as the cursor.
//! Once the cursor reaches a key, emit its snapshot row followed by its changes.

use std::ops::Bound;
use std::time::Duration;

use futures::{FutureExt, TryStreamExt};
use risingwave_common::hash::VirtualNode;
use risingwave_common::row;
use risingwave_common::types::ToOwnedDatum;
use risingwave_common::util::row_serde::OrderedRowSerde;
use risingwave_connector::source::cdc::external::postgres::{PostgresOffset, PostgresReplay};
use risingwave_storage::store::PrefetchOptions;

use super::*;

/// The progress row has a decimal table ID. Other keys in this singleton table
/// sort by primary key, then by source order within that key. Multiple updates
/// can have the same Debezium offset, so order them by epoch, source chunk and row.
struct PendingChanges {
    serde: OrderedRowSerde,
    // Exclusive lower bound, possibly inside the changes for one key.
    start: String,
    // The SQL cursor can be ahead of replay. Never advance it again until
    // the entire range has been replayed.
    end: Option<String>,
    epoch: u64,
    chunk_id: u64,
    // Transient only. The executor finishes a split group before polling a barrier.
    inside_chunk: bool,
}

const REPLAY_ROWS: usize = 256;
const REPLAY_BYTES: usize = 4 << 20;
const END_OF_TABLE: &str = "pg0";

impl PendingChanges {
    fn new(table: &ExternalStorageTable, epoch: u64, pos: Option<&OwnedRow>) -> Self {
        let types = table
            .pk_indices()
            .iter()
            .map(|&i| table.schema()[i].data_type.clone())
            .collect();
        let serde = OrderedRowSerde::new(types, table.pk_order_types().to_vec());
        let start = pos.map_or_else(
            || "pg/".to_owned(),
            |pos| format!("{}0", Self::key(&serde, pos)),
        );
        Self {
            serde,
            start,
            end: None,
            epoch,
            chunk_id: 0,
            inside_chunk: false,
        }
    }

    fn key(serde: &OrderedRowSerde, pk: impl Row) -> String {
        // Hex preserves byte order in the varchar split_id column.
        format!("pg/{:02x}", pk.memcmp_serialize(serde).iter().format(""))
    }

    fn insert<S: StateStore>(
        table: &mut StateTable<S>,
        id: String,
        payload: DatumRef<'_>,
        early_xid: Option<i64>,
    ) {
        // Store the source JSON, never a positional row decoded under a possibly
        // obsolete schema. Only changes received before sampling need an XID.
        let mut row = vec![None; table.get_data_types().len()];
        let len = row.len();
        row[0] = Some(id.into());
        row[len - 2] = early_xid.map(ScalarImpl::Int64);
        row[len - 1] = payload.to_owned_datum();
        table.insert(row.as_slice());
    }

    /// Live changes for the scanned prefix can go straight downstream. The
    /// suffix enters state before acknowledging the source's next barrier.
    async fn partition<S: StateStore>(
        &mut self,
        table: &mut StateTable<S>,
        pk_indices: &[usize],
        raw: &StreamChunk,
        chunks: Vec<StreamChunk>,
        low: &mut Option<PostgresOffset>,
        finished: bool,
    ) -> StreamExecutorResult<Vec<StreamChunk>> {
        if finished && low.as_ref().is_none_or(|pg| pg.snapshot.is_none()) {
            return Ok(chunks);
        }

        self.chunk_id += 1;
        let mut live = Vec::new();
        let mut inserted = false;
        let mut base = 0;
        for chunk in chunks {
            let mut emit = BitmapBuilder::zeroed(chunk.capacity());
            for (_, row) in chunk.rows() {
                let index = base + row.index();
                let source = raw.row_at(index).1;
                let event =
                    PostgresOffset::parse_debezium_offset(source.datum_at(1).unwrap().into_utf8())?;
                let early_xid = low.is_none().then_some(event.txid);
                if let Some(low) = low.as_mut()
                    && !accept_event(low, event)
                {
                    continue;
                }
                if !finished {
                    let key = Self::key(&self.serde, row.project(pk_indices));
                    // The complete ID orders a new write after any partially replayed key.
                    let id = format!(
                        "{key}/{:016x}{:016x}/{index:08x}",
                        self.epoch, self.chunk_id
                    );
                    if id >= self.start {
                        Self::insert(table, id, source.datum_at(0), early_xid);
                        inserted = true;
                        continue;
                    }
                }
                emit.set(row.index(), true);
            }
            // The JSONB limit may split one input into several parsed chunks.
            // Invisible rows still consume a position in the compacted input.
            base += chunk.capacity();
            let emit = emit.finish();
            if emit.count_ones() > 0 {
                live.push(chunk.clone_with_vis(emit));
            }
        }
        if inserted {
            table.try_flush().await?;
        }
        Ok(live)
    }

    fn begin_replay(&mut self, through: Option<&OwnedRow>) {
        // '/' precedes '0', so the exclusive end includes every event for the
        // cursor itself. At EOF include deletes past the final snapshot row.
        let end = through.map_or_else(
            || END_OF_TABLE.to_owned(),
            |pk| format!("{}0", Self::key(&self.serde, pk)),
        );
        self.end = (end != self.start).then_some(end);
    }

    fn checkpoint(&self, mut offset: PostgresOffset) -> CdcOffset {
        debug_assert!(!self.inside_chunk);
        offset.replay = self.end.as_ref().map(|end| PostgresReplay {
            after: self.start.clone(),
            at_eof: end == END_OF_TABLE,
        });
        CdcOffset::Postgres(offset)
    }

    fn restore(&mut self, replay: PostgresReplay) {
        // Initially start is the upper bound derived from the SQL cursor.
        self.end = Some(if replay.at_eof {
            END_OF_TABLE.to_owned()
        } else {
            self.start.clone()
        });
        self.start = replay.after;
    }

    /// Bound memory independently of checkpoint granularity. A source chunk can
    /// span multiple reads, but a barrier must never split its changes for one key.
    /// Do not cancel this future partway through applying the batch.
    async fn replay_batch<S: StateStore>(
        &mut self,
        table: &mut StateTable<S>,
        boundary: &PostgresOffset,
        parser: &mut DebeziumParser,
    ) -> StreamExecutorResult<Vec<StreamChunk>> {
        let end = self.end.as_ref().expect("replay range must be set");
        let range = (
            Bound::Excluded(row::once(Some(ScalarImpl::from(self.start.clone())))),
            Bound::Excluded(row::once(Some(ScalarImpl::from(end.clone())))),
        );
        let mut rows: Vec<OwnedRow> = Vec::with_capacity(REPLAY_ROWS);
        let mut bytes = 0;
        let finishing_chunk = std::mem::take(&mut self.inside_chunk);
        let exhausted = {
            let stream = table
                .iter_with_vnode(
                    VirtualNode::ZERO,
                    &range,
                    PrefetchOptions::prefetch_for_small_range_scan(),
                )
                .await?;
            pin_mut!(stream);
            loop {
                let Some(row) = stream.try_next().await? else {
                    break true;
                };
                let size = row.datum_at(row.len() - 1).unwrap().into_jsonb().capacity();
                // Look ahead by one row to distinguish a batch boundary from a
                // safe checkpoint. Always make progress on a single large event.
                let full = rows.len() == REPLAY_ROWS || bytes + size > REPLAY_BYTES;
                if (full || finishing_chunk)
                    && let Some(last) = rows.last()
                {
                    let same_chunk = source_chunk(last) == source_chunk(&row);
                    // Stop at the end of a continuation so a series of large
                    // source chunks cannot postpone a barrier indefinitely.
                    if full || !same_chunk {
                        self.inside_chunk = same_chunk;
                        break false;
                    }
                }
                bytes += size;
                rows.push(row);
            }
        };
        if exhausted {
            self.start = self.end.take().unwrap();
        } else {
            self.start = rows
                .last()
                .unwrap()
                .datum_at(0)
                .unwrap()
                .into_utf8()
                .to_owned();
        }
        let payloads = rows
            .iter()
            .filter_map(|row| {
                let len = row.len();
                let visible = row.datum_at(len - 2).is_some_and(|xid| {
                    boundary
                        .snapshot
                        .as_ref()
                        .expect("early changes require a snapshot")
                        .is_visible(xid.into_int64())
                });
                (!visible).then(|| row.datum_at(len - 1))
            })
            .collect_vec();
        let chunks = if payloads.is_empty() {
            vec![]
        } else {
            parse_payloads(parser, payloads.into_iter()).await?
        };
        for row in rows {
            table.delete(row);
        }
        table.try_flush().await?;
        Ok(chunks)
    }
}

/// Pending IDs have the form `pg/<key>/<epoch + source chunk>/<row>`.
fn source_chunk(row: &OwnedRow) -> &str {
    let id = row.datum_at(0).unwrap().into_utf8();
    id.split('/').nth(2).expect("pending row ID")
}

enum Scan {
    Boundary(PostgresOffset),
    Rows(StreamChunk),
}

#[try_stream(ok = Scan, error = StreamExecutorError)]
async fn scan<'a>(
    table: &'a ExternalStorageTable,
    actor: &'a ActorContextRef,
    reader: &'a mut Option<UpstreamTableReader<ExternalStorageTable>>,
    args: SnapshotReadArgs,
    batch_size: u32,
    sample: bool,
    retry: bool,
) {
    if retry {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    if reader.is_none() {
        let inner =
            create_table_reader_with_retry(table.clone(), actor.id, actor.fragment_id).await;
        *reader = Some(UpstreamTableReader::new(table.clone(), inner));
    }
    let reader = reader.as_ref().unwrap();
    if sample {
        let ExternalTableReaderImpl::Postgres(pg) = &reader.reader else {
            unreachable!("PostgreSQL scan requires a PostgreSQL reader")
        };
        static LIMIT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(10);
        let boundary = {
            let _permit = LIMIT.acquire().await.unwrap();
            tokio::time::timeout(Duration::from_secs(10), pg.serial_backfill_offset())
                .await
                .map_err(|_| anyhow::anyhow!("timed out sampling PostgreSQL snapshot"))??
        };
        tracing::info!(table_id = %table.table_id(), ?boundary, "start cdc backfill");
        yield Scan::Boundary(boundary);
    }
    #[for_await]
    for chunk in reader.snapshot_read_full_table(args, batch_size) {
        let Some(chunk) = chunk? else { break };
        yield Scan::Rows(chunk);
    }
}

/// Only actual source offsets are comparable with one another. For the initial
/// sample the row LSN can precede the scan even when the commit follows it.
fn accept_event(low: &mut PostgresOffset, mut event: PostgresOffset) -> bool {
    if let Some(snapshot) = &low.snapshot
        && !snapshot.passed_by(&event)
        && snapshot.is_visible(event.txid)
    {
        return false;
    }
    if (low.lsn_proc.is_some() || low.snapshot.is_none()) && event < *low {
        return false;
    }
    event.snapshot = low.snapshot.take();
    *low = event;
    true
}

impl<S: StateStore> CdcBackfillExecutor<S> {
    #[try_stream(ok = Message, error = StreamExecutorError)]
    pub(super) async fn execute_postgres(mut self) {
        let table = &self.external_table;
        let table_id = table.table_id();
        let mut upstream = self.upstream.execute();
        let first = expect_first_barrier(&mut upstream).await?;
        let mut paused = first.is_pause_on_startup();
        let epoch = first.epoch;
        yield Message::Barrier(first);

        let mut state = self.state_impl;
        state.init_epoch(epoch).await?;
        let restored = state.restore_state().await?;
        let mut pos = restored.current_pk_pos;
        let mut count = restored.row_count as u64;
        let mut finished = restored.is_finished || self.options.disable_backfill;
        let mut low = restored.last_cdc_offset.map(|offset| {
            let CdcOffset::Postgres(pg) = offset else {
                unreachable!("expected PostgreSQL state")
            };
            pg
        });
        let mut parser = debezium_parser(&self.output_columns, &self.properties, true).await?;
        let mut pending = PendingChanges::new(table, epoch.curr, pos.as_ref());
        if let Some(replay) = low.as_mut().and_then(|pg| pg.replay.take()) {
            pending.restore(replay);
        }
        let mut reader = None;
        let mut retry = false;
        let mut report_finish = true;
        let additional_columns = self
            .output_columns
            .iter()
            .filter(|col| col.additional_column.column_type.is_some())
            .cloned()
            .collect_vec();

        'restart: loop {
            let args = SnapshotReadArgs::new(
                pos.clone(),
                self.rate_limit_rps,
                table.pk_indices().to_vec(),
                additional_columns.clone(),
                table.schema_table_name(),
                table.database_name().to_owned(),
            );
            let mut scan = Box::pin(scan(
                table,
                &self.actor_ctx,
                &mut reader,
                args,
                self.options.snapshot_batch_size,
                low.is_none(),
                retry,
            ));
            retry = false;
            let mut advanced = false;
            let mut barriers = 0;
            loop {
                // Keep polling barriers during reader creation, retry, and slow
                // SELECTs. A synchronous primary may be waiting for our checkpoint.
                let next = if pending.end.is_some() && !paused {
                    let chunks = pending
                        .replay_batch(
                            &mut state.state_table,
                            low.as_ref().expect("snapshot precedes replay"),
                            &mut parser,
                        )
                        .await?;
                    for chunk in chunks {
                        Self::report_metrics(&self.metrics, 0, chunk.cardinality() as u64);
                        yield Message::Chunk(mapping_chunk(chunk, &self.output_indices));
                    }
                    if pending.inside_chunk {
                        continue;
                    }
                    finished = pending.start == END_OF_TABLE;
                    // Poll once per safe boundary. Idle sources must not stall replay, and
                    // busy sources must not starve it or overtake queued changes.
                    let Some(msg) = upstream.next().now_or_never() else {
                        continue;
                    };
                    Either::Left(msg)
                } else {
                    async {
                        tokio::select! {
                            msg = upstream.next() => Either::Left(msg),
                            row = scan.next(), if !finished && !paused => Either::Right(row),
                        }
                    }
                    .await
                };
                match next {
                    Either::Left(None) => return Ok(()),
                    Either::Left(Some(msg)) => match msg? {
                        Message::Barrier(barrier) => {
                            if !finished {
                                barriers += 1;
                            }
                            let mut restart =
                                advanced && barriers >= self.options.snapshot_barrier_interval;
                            let stop = barrier.is_stop(self.actor_ctx.id);
                            if let Some(mutation) = barrier.mutation.as_deref() {
                                match mutation {
                                    Mutation::Pause => paused = true,
                                    Mutation::Resume => paused = false,
                                    Mutation::Throttle(_) => {
                                        if let Some(entry) = mutation
                                            .backfill_throttle_config(self.actor_ctx.fragment_id)
                                            && self.rate_limit_rps != entry.rate_limit
                                        {
                                            self.rate_limit_rps = entry.rate_limit;
                                            restart = true;
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            // Actor replacement must save the same prefix, offset and
                            // pending writes as any other barrier, even before row one.
                            // Keep the boundary until all early entries are drained
                            // and the source has passed the sampled WAL position.
                            let mut save = !finished || report_finish;
                            if finished
                                && let Some(pg) = &mut low
                                && pg.lsn_proc.is_some()
                                && pg.snapshot.as_ref().is_some_and(|s| s.passed_by(pg))
                            {
                                pg.snapshot = None;
                                save = true;
                            }
                            if save {
                                state
                                    .mutate_state(
                                        pos.clone(),
                                        low.clone().map(|pg| pending.checkpoint(pg)),
                                        count,
                                        finished,
                                    )
                                    .await?;
                            }
                            state.commit_state(barrier.epoch).await?;
                            if finished && report_finish {
                                if let Some(progress) = &mut self.progress {
                                    progress.finish(barrier.epoch, count);
                                }
                                report_finish = false;
                            }
                            pending.epoch = barrier.epoch.curr;
                            pending.chunk_id = 0;
                            yield Message::Barrier(barrier);
                            if stop {
                                return Ok(());
                            }
                            if restart && !finished {
                                continue 'restart;
                            }
                        }
                        Message::Watermark(watermark) => {
                            if finished
                                && let Some(msg) = mapping_message(
                                    Message::Watermark(watermark),
                                    &self.output_indices,
                                )
                            {
                                yield msg;
                            }
                        }
                        Message::Chunk(raw) => {
                            if !raw.has_visible_rows() {
                                continue;
                            }
                            let raw = raw.compact_vis();
                            let chunks =
                                parse_payloads(&mut parser, raw.column_at(0).iter()).await?;
                            let live = pending
                                .partition(
                                    &mut state.state_table,
                                    table.pk_indices(),
                                    &raw,
                                    chunks,
                                    &mut low,
                                    finished,
                                )
                                .await?;
                            for chunk in live {
                                if !finished {
                                    Self::report_metrics(
                                        &self.metrics,
                                        0,
                                        chunk.cardinality() as u64,
                                    );
                                }
                                yield Message::Chunk(mapping_chunk(chunk, &self.output_indices));
                            }
                        }
                    },
                    Either::Right(Some(Err(error))) => {
                        tracing::warn!(%table_id, error = %error.as_report(), "failed to read CDC snapshot; rebuilding reader");
                        drop(scan);
                        reader = None;
                        retry = true;
                        continue 'restart;
                    }
                    Either::Right(Some(Ok(Scan::Boundary(boundary)))) => {
                        low = Some(boundary);
                        tracing::info!(%table_id, initial_binlog_offset = ?low, current_pk_pos = ?pos, "start cdc backfill loop");
                    }
                    Either::Right(Some(Ok(Scan::Rows(chunk)))) => {
                        pos = Some(get_new_pos(&chunk, table.pk_indices()));
                        advanced = true;
                        let rows = chunk.cardinality() as u64;
                        count += rows;
                        Self::report_metrics(&self.metrics, rows, 0);
                        pending.begin_replay(pos.as_ref());
                        yield Message::Chunk(mapping_chunk(chunk, &self.output_indices));
                    }
                    Either::Right(None) => {
                        pending.begin_replay(None);
                        drop(scan);
                        reader = None;
                        continue 'restart;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use risingwave_common::catalog::ColumnId;
    use risingwave_common::util::epoch::test_epoch;
    use risingwave_storage::memory::MemoryStateStore;

    use super::super::tests::{
        create_cdc_state_table, create_mock_cdc_backfill, create_raw_cdc_chunk, test_external_table,
    };
    use super::*;
    use crate::executor::{AddMutation, StopMutation};

    fn postgres_boundary() -> Option<CdcOffset> {
        use risingwave_connector::source::cdc::external::postgres::{
            PostgresOffset, PostgresSnapshot,
        };
        Some(CdcOffset::Postgres(PostgresOffset {
            lsn: 200,
            snapshot: Some(PostgresSnapshot {
                wal_upper: 200,
                xmax: 45,
                in_progress: [42].into(),
            }),
            ..Default::default()
        }))
    }

    #[tokio::test]
    async fn late_commit_updates_a_row_already_copied_by_the_scan() {
        let store = MemoryStateStore::new();
        let table =
            test_external_table(ExternalCdcTableType::Postgres).with_mock_snapshot_errors([]);
        let barrier = |n| Barrier::new_test_barrier(test_epoch(n));
        let mut state = CdcBackfillState::new(
            table.table_id(),
            create_cdc_state_table(store.clone()).await,
            5,
        );
        state.init_epoch(barrier(1).epoch).await.unwrap();
        state
            .mutate_and_commit_state(None, postgres_boundary(), 0, false, barrier(2).epoch)
            .await
            .unwrap();

        let (mut tx, mut executor) = create_mock_cdc_backfill(
            table,
            create_cdc_state_table(store).await,
            CdcScanOptions::default(),
        );
        executor.rate_limit_rps = Some(2);
        let mut stream = Box::pin(executor.execute_inner());
        tx.send_barrier(barrier(3));
        assert!(matches!(
            stream.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));
        let Message::Chunk(snapshot) = stream.next().await.unwrap().unwrap() else {
            panic!("expected the first snapshot chunk");
        };
        assert_eq!(snapshot.row_at(0).1.datum_at(0).unwrap().into_int64(), 1);

        // Both row LSNs precede the sampled WAL position (200). Only XID 42
        // was open when the snapshot was taken. Pause the scan while it commits.
        tx.send_barrier(barrier(4).with_mutation(Mutation::Pause));
        let payload = r#"{"payload":{"after":{"id":1,"price":-333},"op":"c","source":{"connector":"postgres"}}}"#;
        let old = r#"{"sourcePartition":{},"sourceOffset":{"txId":43,"lsn":150,"lsn_proc":150},"isHeartbeat":false}"#;
        let late = r#"{"sourcePartition":{},"sourceOffset":{"txId":42,"lsn":100,"lsn_proc":100,"lsn_commit":160},"isHeartbeat":false}"#;
        tx.push_chunk(create_raw_cdc_chunk(&[(payload, old), (payload, late)]));
        tx.send_barrier(barrier(5));
        assert!(matches!(
            stream.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));
        let Message::Chunk(changes) = stream.next().await.unwrap().unwrap() else {
            panic!("expected the late commit before the next barrier");
        };
        assert_eq!(changes.cardinality(), 1);
        assert_eq!(changes.rows().next().unwrap().1.index(), 1);
        assert!(matches!(
            stream.next().await.unwrap().unwrap(),
            Message::Barrier(_)
        ));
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
        let (mut tx, mut executor) = create_mock_cdc_backfill(
            test_external_table(ExternalCdcTableType::Postgres).with_mock_snapshot_errors([]),
            create_cdc_state_table(store.clone()).await,
            CdcScanOptions::default(),
        );
        executor.rate_limit_rps = Some(0);
        let executor = executor.execute_inner();
        pin_mut!(executor);
        tx.send_barrier(barrier(3));
        tx.send_barrier(barrier(4));
        let payload = r#"{"payload":{"after":{"id":1,"price":2},"op":"c","source":{"connector":"postgres"}}}"#;
        let offset = r#"{"sourcePartition":{},"sourceOffset":{"txId":46,"lsn":210,"lsn_proc":210},"isHeartbeat":false}"#;
        tx.push_chunk(create_raw_cdc_chunk(&vec![(payload, offset); 16_384]));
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
        assert_eq!(chunk.cardinality(), 16_384);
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
    fn visibility_is_independent_of_commit_order() {
        let Some(CdcOffset::Postgres(mut low)) = postgres_boundary() else {
            unreachable!()
        };
        let event = |txid, lsn, commit| PostgresOffset {
            txid,
            lsn,
            lsn_proc: Some(lsn),
            lsn_commit: Some(commit),
            ..Default::default()
        };
        // An old row WAL record belongs to an open transaction at the boundary.
        assert!(accept_event(&mut low, event(42, 100, 110)));
        let mut low = serde_json::from_value(serde_json::to_value(low).unwrap()).unwrap();
        assert!(!accept_event(&mut low, event(43, 140, 130)));
        assert!(!accept_event(&mut low, event(44, 170, 160)));
        assert!(accept_event(&mut low, event(46, 90, 190)));
        // Source order is inclusive, including events sharing the same offset.
        assert!(accept_event(&mut low, event(46, 90, 190)));
        assert!(!accept_event(&mut low, event(42, 100, 110)));
        let wrapped = (1_i64 << 31) + 46;
        assert!(accept_event(&mut low, event(wrapped, 201, 195)));
        assert!(accept_event(&mut low, event(wrapped + 1, 80, 205)));
    }

    #[tokio::test]
    async fn replacement_replays_only_reached_keys_under_the_new_schema() {
        // Exercise both a delayed initial reader and a scan stopped before its first row.
        for sampled in [false, true] {
            let store = MemoryStateStore::new();
            let barrier = |n| Barrier::new_test_barrier(test_epoch(n));
            let table =
                test_external_table(ExternalCdcTableType::Postgres).with_mock_snapshot_errors([]);
            if sampled {
                let mut state = CdcBackfillState::new(
                    table.table_id(),
                    create_cdc_state_table(store.clone()).await,
                    5,
                );
                state.init_epoch(barrier(1).epoch).await.unwrap();
                state
                    .mutate_and_commit_state(None, postgres_boundary(), 0, false, barrier(2).epoch)
                    .await
                    .unwrap();
            }
            let (mut tx, mut executor) = create_mock_cdc_backfill(
                table.clone(),
                create_cdc_state_table(store.clone()).await,
                CdcScanOptions::default(),
            );
            executor.rate_limit_rps = Some(0);
            let actor = executor.actor_ctx.id;
            let mut stream = Box::pin(executor.execute_inner());
            tx.send_barrier(barrier(3).with_mutation(Mutation::Add(AddMutation {
                pause: !sampled,
                ..Default::default()
            })));
            let old = r#"{"sourcePartition":{},"sourceOffset":{"txId":43,"lsn":90,"lsn_proc":90},"isHeartbeat":false}"#;
            let open = r#"{"sourcePartition":{},"sourceOffset":{"txId":42,"lsn":100,"lsn_proc":100},"isHeartbeat":false}"#;
            let first = r#"{"payload":{"after":{"id":2,"price":1,"label":"first"},"op":"c","source":{"connector":"postgres"}}}"#;
            let second = r#"{"payload":{"after":{"id":2,"price":2,"label":"second"},"op":"c","source":{"connector":"postgres"}}}"#;
            let future =
                r#"{"payload":{"before":{"id":300},"op":"d","source":{"connector":"postgres"}}}"#;
            tx.push_chunk(create_raw_cdc_chunk(&[
                (first, old),
                (future, open),
                (first, open),
            ]));
            tx.send_barrier(barrier(4));
            tx.push_chunk(create_raw_cdc_chunk(&[(second, open)]));
            tx.send_barrier(barrier(5).with_mutation(Mutation::Stop(StopMutation {
                dropped_actors: [actor].into(),
                ..Default::default()
            })));
            for n in 3..=5 {
                assert!(
                    matches!(stream.next().await.unwrap().unwrap(), Message::Barrier(b) if b.epoch == barrier(n).epoch)
                );
            }
            assert!(stream.next().await.is_none());
            drop(stream);
            let mut state =
                CdcBackfillState::new(table.table_id(), create_cdc_state_table(store).await, 5);
            state.init_epoch(barrier(6).epoch).await.unwrap();
            let restored = state.restore_state().await.unwrap();
            assert!(!restored.is_finished);
            assert!(restored.current_pk_pos.is_none());
            assert_eq!(restored.last_cdc_offset.is_some(), sampled);
            let Some(CdcOffset::Postgres(low)) =
                restored.last_cdc_offset.or_else(postgres_boundary)
            else {
                unreachable!()
            };
            let mut parser = debezium_parser(
                &[
                    ColumnDesc::named("id", ColumnId::new(1), DataType::Int64),
                    ColumnDesc::named("label", ColumnId::new(3), DataType::Varchar),
                ],
                &BTreeMap::default(),
                true,
            )
            .await
            .unwrap();
            let mut pending = PendingChanges::new(&table, barrier(6).epoch.curr, None);
            let pos = OwnedRow::new(vec![Some(2_i64.into())]);
            pending.begin_replay(Some(&pos));
            let chunks = pending
                .replay_batch(&mut state.state_table, &low, &mut parser)
                .await
                .unwrap();
            assert_eq!(chunks.len(), 1);
            let labels = chunks[0]
                .rows()
                .map(|(_, row)| row.datum_at(1).unwrap().into_utf8().to_owned())
                .collect_vec();
            assert_eq!(labels, ["first", "second"]);
            pending.begin_replay(None);
            let rest = pending
                .replay_batch(&mut state.state_table, &low, &mut parser)
                .await
                .unwrap();
            assert_eq!(rest.len(), 1);
            assert_eq!(rest[0].cardinality(), 1);
            assert_eq!(rest[0].row_at(0).0, Op::Delete);
            assert_eq!(rest[0].row_at(0).1.datum_at(0).unwrap().into_int64(), 300);
            // Reopen the full range so the in-memory cursor cannot hide stale entries.
            let mut pending = PendingChanges::new(&table, barrier(6).epoch.curr, None);
            pending.begin_replay(None);
            assert!(
                pending
                    .replay_batch(&mut state.state_table, &low, &mut parser)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    }

    #[tokio::test]
    async fn checkpoint_during_replay_preserves_same_key_order() {
        for at_eof in [false, true] {
            let store = MemoryStateStore::new();
            let barrier = |n| Barrier::new_test_barrier(test_epoch(n));
            let table =
                test_external_table(ExternalCdcTableType::Postgres).with_mock_snapshot_errors([]);
            let mut state = CdcBackfillState::new(
                table.table_id(),
                create_cdc_state_table(store.clone()).await,
                5,
            );
            state.init_epoch(barrier(1).epoch).await.unwrap();
            let mut pending = PendingChanges::new(&table, barrier(1).epoch.curr, None);
            let pos = OwnedRow::new(vec![Some(5_i64.into())]);
            let key = PendingChanges::key(&pending.serde, &pos);
            let Some(CdcOffset::Postgres(low)) = postgres_boundary() else {
                unreachable!()
            };
            // Simulate a checkpoint after the SQL scan emitted its rows. More
            // than two replay batches are pending for the very same key.
            for i in 0..2 * REPLAY_ROWS + 1 {
                let raw = create_raw_cdc_chunk(&[(
                    &format!(
                        r#"{{"payload":{{"after":{{"id":5,"price":{i}}},"op":"c","source":{{"connector":"postgres"}}}}}}"#
                    ),
                    "",
                )]);
                let id = format!("{key}/{:016x}{i:016x}/00000000", pending.epoch);
                PendingChanges::insert(
                    &mut state.state_table,
                    id,
                    raw.row_at(0).1.datum_at(0),
                    None,
                );
            }
            pending.begin_replay((!at_eof).then_some(&pos));
            state
                .mutate_and_commit_state(
                    Some(pos.clone()),
                    Some(pending.checkpoint(low)),
                    5,
                    false,
                    barrier(2).epoch,
                )
                .await
                .unwrap();
            drop(state);

            let (mut tx, mut executor) = create_mock_cdc_backfill(
                table.clone(),
                create_cdc_state_table(store.clone()).await,
                CdcScanOptions::default(),
            );
            executor.rate_limit_rps = Some(0);
            let actor = executor.actor_ctx.id;
            let mut stream = Box::pin(executor.execute_inner());
            tx.send_barrier(barrier(3));
            let payload = r#"{"payload":{"after":{"id":5,"price":-1},"op":"c","source":{"connector":"postgres"}}}"#;
            let offset = r#"{"sourcePartition":{},"sourceOffset":{"txId":46,"lsn":210,"lsn_proc":210},"isHeartbeat":false}"#;
            tx.push_chunk(create_raw_cdc_chunk(&[(payload, offset)]));
            tx.send_barrier(barrier(4).with_mutation(Mutation::Stop(StopMutation {
                dropped_actors: [actor].into(),
                ..Default::default()
            })));
            assert!(matches!(
                stream.next().await.unwrap().unwrap(),
                Message::Barrier(_)
            ));
            for batch in 0..2 {
                let Message::Chunk(chunk) = stream.next().await.unwrap().unwrap() else {
                    panic!("expected replay batch")
                };
                assert_eq!(chunk.cardinality(), REPLAY_ROWS);
                for (i, (_, row)) in chunk.rows().enumerate() {
                    assert_eq!(
                        row.datum_at(1).unwrap().into_float64().into_inner(),
                        (batch * REPLAY_ROWS + i) as f64
                    );
                }
            }
            assert!(
                matches!(stream.next().await.unwrap().unwrap(), Message::Barrier(b) if b.epoch == barrier(4).epoch)
            );
            assert!(stream.next().await.is_none());
            drop(stream);
            // Only the remaining old change and the live write should replay.
            let (tx, mut executor) = create_mock_cdc_backfill(
                table.clone(),
                create_cdc_state_table(store.clone()).await,
                CdcScanOptions::default(),
            );
            executor.rate_limit_rps = Some(0);
            let mut stream = Box::pin(executor.execute_inner());
            tx.send_barrier(barrier(5));
            tx.send_barrier(barrier(6));
            assert!(matches!(
                stream.next().await.unwrap().unwrap(),
                Message::Barrier(_)
            ));
            let Message::Chunk(tail) = stream.next().await.unwrap().unwrap() else {
                panic!("expected replay tail")
            };
            assert_eq!(
                tail.rows()
                    .map(|(_, row)| row.datum_at(1).unwrap().into_float64().into_inner())
                    .collect_vec(),
                [(2 * REPLAY_ROWS) as f64, -1.0]
            );
            assert!(matches!(
                stream.next().await.unwrap().unwrap(),
                Message::Barrier(_)
            ));
            drop(stream);
            let mut state =
                CdcBackfillState::new(table.table_id(), create_cdc_state_table(store).await, 5);
            state.init_epoch(barrier(7).epoch).await.unwrap();
            let restored = state.restore_state().await.unwrap();
            assert_eq!(restored.current_pk_pos, Some(pos));
            assert_eq!(restored.is_finished, at_eof);
            assert!(
                matches!(restored.last_cdc_offset, Some(CdcOffset::Postgres(pg)) if pg.replay.is_none())
            );
        }
    }

    #[tokio::test]
    async fn barrier_waits_for_same_key_changes_in_one_source_chunk() {
        // PostgreSQL committed no row for key 5. Force each replay limit to
        // fall between the insert and delete, with a barrier already waiting.
        for (copies, bytes) in [(REPLAY_ROWS, 0), (1, REPLAY_BYTES + 1)] {
            let store = MemoryStateStore::new();
            let barrier = |n| Barrier::new_test_barrier(test_epoch(n));
            let table = test_external_table(ExternalCdcTableType::Postgres);
            let mut state = CdcBackfillState::new(
                table.table_id(),
                create_cdc_state_table(store.clone()).await,
                5,
            );
            state.init_epoch(barrier(1).epoch).await.unwrap();
            let mut pending = PendingChanges::new(&table, barrier(1).epoch.curr, None);
            let Some(CdcOffset::Postgres(low)) = postgres_boundary() else {
                unreachable!()
            };
            let mut low = Some(low);
            let (tx, executor) = create_mock_cdc_backfill(
                table.clone(),
                create_cdc_state_table(store).await,
                CdcScanOptions::default(),
            );
            let mut parser = debezium_parser(&executor.output_columns, &executor.properties, true)
                .await
                .unwrap();
            let insert = format!(
                r#"{{"payload":{{"after":{{"id":5,"price":1,"body":"{}"}},"op":"c","source":{{"connector":"postgres"}}}}}}"#,
                "x".repeat(bytes)
            );
            let delete =
                r#"{"payload":{"before":{"id":5},"op":"d","source":{"connector":"postgres"}}}"#;
            let offset = r#"{"sourcePartition":{},"sourceOffset":{"txId":46,"lsn":210,"lsn_proc":210},"isHeartbeat":false}"#;
            let update = r#"{"payload":{"after":{"id":5,"price":2},"op":"u","source":{"connector":"postgres"}}}"#;
            let mut rows = vec![(update, offset); copies];
            rows[0] = (insert.as_str(), offset);
            rows.push((delete, offset));
            // A second chunk with the same key and offset must not delay the barrier.
            for raw in [
                create_raw_cdc_chunk(&rows),
                create_raw_cdc_chunk(&[(delete, offset)]),
            ] {
                // Simulate the parser splitting one raw chunk at its JSONB limit.
                let chunks = parse_payloads(&mut parser, raw.column_at(0).iter())
                    .await
                    .unwrap()[0]
                    .split(copies);
                let live = pending
                    .partition(
                        &mut state.state_table,
                        table.pk_indices(),
                        &raw,
                        chunks,
                        &mut low,
                        false,
                    )
                    .await
                    .unwrap();
                assert!(live.is_empty());
            }
            pending.begin_replay(None);
            state
                .mutate_and_commit_state(
                    None,
                    Some(pending.checkpoint(low.unwrap())),
                    0,
                    false,
                    barrier(2).epoch,
                )
                .await
                .unwrap();
            drop(state);
            let mut stream = Box::pin(executor.execute_inner());
            tx.send_barrier(barrier(3));
            tx.send_barrier(barrier(4));
            assert!(matches!(
                stream.next().await.unwrap().unwrap(),
                Message::Barrier(_)
            ));
            let mut ops = vec![];
            loop {
                match stream.next().await.unwrap().unwrap() {
                    Message::Chunk(chunk) => ops.extend(chunk.rows().map(|(op, _)| op)),
                    Message::Barrier(b) if b.epoch == barrier(4).epoch => break,
                    other => panic!("unexpected message {other:?}"),
                }
            }
            assert_eq!(ops.len(), copies + 1);
            assert_eq!(ops.first(), Some(&Op::Insert));
            assert_eq!(ops.last(), Some(&Op::Delete));
        }
    }

    #[tokio::test]
    async fn interleaved_chunks_replay_in_full_batches() {
        let table = test_external_table(ExternalCdcTableType::Postgres);
        let mut state = create_cdc_state_table(MemoryStateStore::new()).await;
        let epoch = Barrier::new_test_barrier(test_epoch(1)).epoch;
        state.init_epoch(epoch).await.unwrap();
        let mut pending = PendingChanges::new(&table, epoch.curr, None);
        let Some(CdcOffset::Postgres(low)) = postgres_boundary() else {
            unreachable!()
        };
        let mut parser = debezium_parser(
            &[ColumnDesc::named("id", ColumnId::new(1), DataType::Int64)],
            &BTreeMap::default(),
            true,
        )
        .await
        .unwrap();

        // Two source chunks touched every key. In PK order the chunks alternate.
        for i in 0..REPLAY_ROWS {
            let payload = format!(
                r#"{{"payload":{{"after":{{"id":{i}}},"op":"c","source":{{"connector":"postgres"}}}}}}"#
            );
            let raw = create_raw_cdc_chunk(&[(&payload, "")]);
            for chunk in 0..2 {
                PendingChanges::insert(
                    &mut state,
                    format!("pg/{i:08x}/{chunk}/{i:08x}"),
                    raw.row_at(0).1.datum_at(0),
                    None,
                );
            }
        }
        pending.begin_replay(None);
        for _ in 0..2 {
            let chunks = pending
                .replay_batch(&mut state, &low, &mut parser)
                .await
                .unwrap();
            assert_eq!(chunks[0].cardinality(), REPLAY_ROWS);
            assert!(!pending.inside_chunk);
        }
        assert!(pending.end.is_none());
    }

    #[tokio::test]
    async fn replay_limits_bytes_and_makes_progress_on_oversized_rows() {
        let table = test_external_table(ExternalCdcTableType::Postgres);
        let mut state = create_cdc_state_table(MemoryStateStore::new()).await;
        let epoch = Barrier::new_test_barrier(test_epoch(1)).epoch;
        state.init_epoch(epoch).await.unwrap();
        let mut pending = PendingChanges::new(&table, epoch.curr, None);
        let Some(CdcOffset::Postgres(low)) = postgres_boundary() else {
            unreachable!()
        };
        let mut parser = debezium_parser(
            &[ColumnDesc::named("id", ColumnId::new(1), DataType::Int64)],
            &BTreeMap::default(),
            true,
        )
        .await
        .unwrap();
        for (i, bytes) in [REPLAY_BYTES / 2, REPLAY_BYTES / 2, REPLAY_BYTES + 1]
            .into_iter()
            .enumerate()
        {
            let payload = format!(
                r#"{{"payload":{{"after":{{"id":{i},"body":"{}"}},"op":"c","source":{{"connector":"postgres"}}}}}}"#,
                "x".repeat(bytes)
            );
            let raw = create_raw_cdc_chunk(&[(&payload, "")]);
            PendingChanges::insert(
                &mut state,
                format!("pg/{i}/{i}/00000000"),
                raw.row_at(0).1.datum_at(0),
                None,
            );
        }
        pending.begin_replay(None);
        for i in 0..3 {
            let chunks = pending
                .replay_batch(&mut state, &low, &mut parser)
                .await
                .unwrap();
            assert_eq!(chunks.len(), 1);
            assert_eq!(chunks[0].cardinality(), 1);
            assert_eq!(chunks[0].row_at(0).1.datum_at(0).unwrap().into_int64(), i);
        }
        assert_eq!(pending.start, END_OF_TABLE);
        assert!(pending.end.is_none());
    }
}
