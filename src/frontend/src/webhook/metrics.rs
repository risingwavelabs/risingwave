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

//! Frontend-observed push ingestion. Retries count as new attempts, not unique business rows.
//! Completion means compute returned success (or an empty batch completed locally);
//! it does not prove the client received the response.
//! Cancelled attempts may still commit after the frontend stops waiting.

use std::sync::{Arc, LazyLock};
use std::time::Instant;

use prometheus::{
    HistogramOpts, HistogramVec, IntCounterVec, IntGauge, IntGaugeVec, Registry,
    exponential_buckets, register_histogram_vec_with_registry,
    register_int_counter_vec_with_registry, register_int_gauge_vec_with_registry,
};
use risingwave_common::catalog::TableId;
use risingwave_common::monitor::GLOBAL_METRICS_REGISTRY;

pub(super) static INGEST_METRICS: LazyLock<IngestMetrics> =
    LazyLock::new(|| IngestMetrics::new(&GLOBAL_METRICS_REGISTRY));

#[derive(Clone, Copy)]
pub(super) enum Protocol {
    Webhook,
    WebSocket,
}

impl Protocol {
    fn label(self) -> &'static str {
        match self {
            Self::Webhook => "webhook",
            Self::WebSocket => "websocket",
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum AckMode {
    Accepted,
    Persisted,
}

impl AckMode {
    pub(super) fn for_webhook(wait_for_persistence: bool) -> Self {
        if wait_for_persistence {
            Self::Persisted
        } else {
            Self::Accepted
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::Persisted => "persisted",
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum ErrorKind {
    Lookup,
    Auth,
    Payload,
    Write,
    Transport,
    Cancelled,
}

impl ErrorKind {
    fn label(self) -> &'static str {
        match self {
            Self::Lookup => "lookup",
            Self::Auth => "auth",
            Self::Payload => "payload",
            Self::Write => "write",
            Self::Transport => "transport",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Clone)]
pub(super) struct IngestMetrics {
    input_rows: IntCounterVec,
    input_bytes: IntCounterVec,
    completed_rows: IntCounterVec,
    batches: IntCounterVec,
    errors: IntCounterVec,
    latency: HistogramVec,
    inflight: IntGaugeVec,
    connections: IntGaugeVec,
}

impl IngestMetrics {
    fn new(registry: &Registry) -> Self {
        Self {
            input_rows: register_int_counter_vec_with_registry!(
                "frontend_ingest_input_rows_total",
                "Validated push-ingest change rows offered to the write path, including retries",
                &["protocol", "table_id"], registry
            ).unwrap(),
            input_bytes: register_int_counter_vec_with_registry!(
                "frontend_ingest_input_bytes_total",
                "Validated HTTP body or WebSocket DML text bytes, including batch envelopes, not wire bytes",
                &["protocol", "table_id"], registry
            ).unwrap(),
            completed_rows: register_int_counter_vec_with_registry!(
                "frontend_ingest_completed_rows_total",
                "Change rows for which the frontend observed successful compute completion",
                &["protocol", "table_id", "ack_mode"], registry
            ).unwrap(),
            batches: register_int_counter_vec_with_registry!(
                "frontend_ingest_batches_total",
                "Push-ingest attempts finished by the frontend; cancellation does not imply rollback",
                &["protocol", "table_id", "ack_mode", "result"], registry
            ).unwrap(),
            errors: register_int_counter_vec_with_registry!(
                "frontend_ingest_errors_total",
                "Push-ingest errors by bounded category; empty table_id means target context unavailable",
                &["protocol", "table_id", "error_type"], registry
            ).unwrap(),
            latency: register_histogram_vec_with_registry!(
                HistogramOpts::new("frontend_ingest_batch_duration_seconds",
                    "Time from receiving a push-ingest batch until completion, failure or cancellation")
                    .buckets(exponential_buckets(0.001, 2.0, 20).unwrap()),
                &["protocol", "table_id", "ack_mode", "result"], registry
            ).unwrap(),
            inflight: register_int_gauge_vec_with_registry!(
                "frontend_ingest_inflight_batches",
                "Resolved-target push-ingest attempts the frontend is processing or waiting for",
                &["protocol", "table_id"], registry
            ).unwrap(),
            connections: register_int_gauge_vec_with_registry!(
                "frontend_ingest_active_connections",
                "Active WebSocket ingest connections for resolved tables, including authentication",
                &["protocol", "table_id"], registry
            ).unwrap(),
        }
    }

    pub(super) fn unresolved_error(&self, protocol: Protocol, kind: ErrorKind) {
        self.errors
            .with_label_values(&[protocol.label(), "", kind.label()])
            .inc();
    }

    pub(super) fn for_table(
        &self,
        protocol: Protocol,
        table_id: TableId,
        mode: AckMode,
    ) -> Arc<TableMetrics> {
        Arc::new(TableMetrics {
            metrics: self.clone(),
            protocol,
            table_id: table_id.to_string(),
            mode,
        })
    }
}

/// `table_id` is obtained from the catalog, never from an unvalidated request path.
pub(super) struct TableMetrics {
    metrics: IngestMetrics,
    protocol: Protocol,
    table_id: String,
    mode: AckMode,
}

impl TableMetrics {
    fn labels(&self) -> [&str; 2] {
        [self.protocol.label(), &self.table_id]
    }

    fn completion_labels<'a>(&'a self, result: &'a str) -> [&'a str; 4] {
        [
            self.protocol.label(),
            &self.table_id,
            self.mode.label(),
            result,
        ]
    }

    pub(super) fn error(&self, kind: ErrorKind) {
        self.metrics
            .errors
            .with_label_values(&[self.protocol.label(), &self.table_id, kind.label()])
            .inc();
    }

    pub(super) fn start_batch(self: &Arc<Self>, started: Instant) -> BatchGuard {
        self.metrics
            .inflight
            .with_label_values(&self.labels())
            .inc();
        BatchGuard {
            metrics: self.clone(),
            started,
            rows: 0,
            stage: ErrorKind::Payload,
            finished: false,
        }
    }

    pub(super) fn connection(&self) -> ConnectionGuard {
        let gauge = self.metrics.connections.with_label_values(&self.labels());
        gauge.inc();
        ConnectionGuard(gauge)
    }
}

pub(super) struct ConnectionGuard(IntGauge);

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.0.dec();
    }
}

/// Kept until the corresponding compute result arrives, not inferred from batch-id differences.
pub(super) struct BatchGuard {
    metrics: Arc<TableMetrics>,
    started: Instant,
    rows: u64,
    stage: ErrorKind,
    finished: bool,
}

impl BatchGuard {
    pub(super) fn stage(&mut self, stage: ErrorKind) {
        self.stage = stage;
    }

    pub(super) fn accept(&mut self, rows: usize, bytes: usize) {
        self.rows = rows as u64;
        self.metrics
            .metrics
            .input_rows
            .with_label_values(&self.metrics.labels())
            .inc_by(self.rows);
        self.metrics
            .metrics
            .input_bytes
            .with_label_values(&self.metrics.labels())
            .inc_by(bytes as u64);
    }

    pub(super) fn complete(mut self) {
        self.metrics
            .metrics
            .completed_rows
            .with_label_values(&[
                self.metrics.protocol.label(),
                &self.metrics.table_id,
                self.metrics.mode.label(),
            ])
            .inc_by(self.rows);
        self.finish("success", None);
    }

    pub(super) fn fail(mut self) {
        self.finish("error", Some(self.stage));
    }

    fn finish(&mut self, result: &str, error: Option<ErrorKind>) {
        self.finished = true;
        let labels = self.metrics.completion_labels(result);
        self.metrics
            .metrics
            .batches
            .with_label_values(&labels)
            .inc();
        self.metrics
            .metrics
            .latency
            .with_label_values(&labels)
            .observe(self.started.elapsed().as_secs_f64());
        if let Some(error) = error {
            self.metrics.error(error);
        }
    }
}

impl Drop for BatchGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.finish("cancelled", Some(ErrorKind::Cancelled));
        }
        self.metrics
            .metrics
            .inflight
            .with_label_values(&self.metrics.labels())
            .dec();
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn webhook_completion_preserves_ack_mode_and_counts_attempts() {
        let metrics = IngestMetrics::new(&Registry::new());
        for wait in [false, true] {
            let mode = AckMode::for_webhook(wait);
            let table = metrics.for_table(Protocol::Webhook, 42.into(), mode);
            let mut batch = table.start_batch(Instant::now());
            batch.accept(3, 120);
            let completed =
                metrics
                    .completed_rows
                    .with_label_values(&["webhook", "42", mode.label()]);
            assert_eq!(completed.get(), 0);
            assert_eq!(
                metrics.inflight.with_label_values(&["webhook", "42"]).get(),
                1
            );
            batch.complete();
            assert_eq!(completed.get(), 3);

            // A failed retry adds input attempts, but never successful rows.
            let mut retry = table.start_batch(Instant::now());
            retry.accept(3, 120);
            retry.stage(ErrorKind::Write);
            retry.fail();
            assert_eq!(completed.get(), 3);
            assert_eq!(
                metrics
                    .batches
                    .with_label_values(&["webhook", "42", mode.label(), "success"])
                    .get(),
                1
            );
            assert_eq!(
                metrics
                    .batches
                    .with_label_values(&["webhook", "42", mode.label(), "error"])
                    .get(),
                1
            );
            assert_eq!(
                metrics
                    .latency
                    .with_label_values(&["webhook", "42", mode.label(), "error"])
                    .get_sample_count(),
                1
            );
        }
        assert_eq!(
            metrics
                .input_rows
                .with_label_values(&["webhook", "42"])
                .get(),
            12
        );
        assert_eq!(
            metrics
                .input_bytes
                .with_label_values(&["webhook", "42"])
                .get(),
            480
        );
        assert_eq!(
            metrics.inflight.with_label_values(&["webhook", "42"]).get(),
            0
        );
    }

    #[test]
    fn rejected_batches_do_not_count_as_ingested_rows() {
        let metrics = IngestMetrics::new(&Registry::new());
        let table = metrics.for_table(Protocol::Webhook, 42.into(), AckMode::Accepted);
        for kind in [ErrorKind::Auth, ErrorKind::Payload] {
            let mut batch = table.start_batch(Instant::now());
            batch.stage(kind);
            batch.fail();
            assert_eq!(
                metrics
                    .errors
                    .with_label_values(&["webhook", "42", kind.label()])
                    .get(),
                1
            );
        }
        metrics.unresolved_error(Protocol::Webhook, ErrorKind::Lookup);
        assert_eq!(
            metrics
                .errors
                .with_label_values(&["webhook", "", "lookup"])
                .get(),
            1
        );
        assert_eq!(
            metrics
                .input_rows
                .with_label_values(&["webhook", "42"])
                .get(),
            0
        );
        assert_eq!(
            metrics
                .completed_rows
                .with_label_values(&["webhook", "42", "accepted"])
                .get(),
            0
        );
        assert_eq!(
            metrics.inflight.with_label_values(&["webhook", "42"]).get(),
            0
        );
    }

    #[test]
    fn websocket_ack_gaps_and_disconnect_cleanup() {
        let metrics = IngestMetrics::new(&Registry::new());
        let table = metrics.for_table(Protocol::WebSocket, 42.into(), AckMode::Persisted);
        let connection = table.connection();
        let mut pending = BTreeMap::new();
        for (id, rows) in [(2, 4), (100, 7)] {
            let mut batch = table.start_batch(Instant::now());
            batch.accept(rows, rows * 10);
            pending.insert(id, batch);
        }
        assert_eq!(
            metrics
                .inflight
                .with_label_values(&["websocket", "42"])
                .get(),
            2
        );
        assert_eq!(
            metrics
                .connections
                .with_label_values(&["websocket", "42"])
                .get(),
            1
        );
        pending.remove(&2).unwrap().complete();
        assert_eq!(
            metrics
                .completed_rows
                .with_label_values(&["websocket", "42", "persisted"])
                .get(),
            4
        );
        // Failure to deliver a client ACK does not undo compute's successful completion.
        table.error(ErrorKind::Transport);
        let mut empty = table.start_batch(Instant::now());
        empty.accept(0, 29);
        empty.complete();
        drop(pending);
        drop(connection);
        assert_eq!(
            metrics
                .completed_rows
                .with_label_values(&["websocket", "42", "persisted"])
                .get(),
            4
        );
        assert_eq!(
            metrics
                .batches
                .with_label_values(&["websocket", "42", "persisted", "success"])
                .get(),
            2
        );
        assert_eq!(
            metrics
                .batches
                .with_label_values(&["websocket", "42", "persisted", "cancelled"])
                .get(),
            1
        );
        assert_eq!(
            metrics
                .errors
                .with_label_values(&["websocket", "42", "cancelled"])
                .get(),
            1
        );
        assert_eq!(
            metrics
                .inflight
                .with_label_values(&["websocket", "42"])
                .get(),
            0
        );
        assert_eq!(
            metrics
                .connections
                .with_label_values(&["websocket", "42"])
                .get(),
            0
        );
        // Opening a new connection to the same table must not reset its counters.
        let _next = metrics
            .for_table(Protocol::WebSocket, 42.into(), AckMode::Persisted)
            .connection();
        assert_eq!(
            metrics
                .input_rows
                .with_label_values(&["websocket", "42"])
                .get(),
            11
        );
        assert_eq!(
            metrics
                .input_bytes
                .with_label_values(&["websocket", "42"])
                .get(),
            139
        );
    }
}
