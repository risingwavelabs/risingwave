from .common import Panels, metric, quantile


def push_ingest_panels(outer_panels: Panels, table_id_filter_enabled=False):
    panels = outer_panels.sub_panel()

    def ingest_metric(name, filter=None):
        return metric(name, filter, table_id_filter_enabled=table_id_filter_enabled)

    # table_info is exported by compute. Selecting a frontend must not hide names.
    table_info = f"group({metric('table_info', node_filter_enabled=False, table_id_filter_enabled=table_id_filter_enabled)}) by (table_id, table_name)"
    successful_latency = ingest_metric(
        "frontend_ingest_batch_duration_seconds_bucket", filter='result="success"'
    )

    def named(expr):
        return f"({expr}) * on(table_id) group_left(table_name) {table_info}"

    return [
        outer_panels.row_collapsed(
            "Push Ingestion",
            [
                panels.timeseries_rowsps(
                    "Push Input Throughput (rows/s)",
                    "Validated Webhook/WebSocket change rows offered to the write path. Retries count as new attempts. This is separate from connector source throughput.",
                    [
                        panels.target(
                            named(f"sum(rate({ingest_metric('frontend_ingest_input_rows_total')}[$__rate_interval])) by (protocol, table_id)"),
                            "{{protocol}} {{table_id}} {{table_name}}",
                        ),
                    ],
                ),
                panels.timeseries_rowsps(
                    "Push Completed Throughput (rows/s)",
                    "Rows for which the frontend observed compute success. accepted: DML consumed, without waiting for persistence; persisted: persistence confirmed. WebSocket uses persisted. Client ACK delivery is not measured.",
                    [
                        panels.target(
                            named(f"sum(rate({ingest_metric('frontend_ingest_completed_rows_total')}[$__rate_interval])) by (protocol, table_id, ack_mode)"),
                            "{{protocol}} {{table_id}} {{table_name}} {{ack_mode}}",
                        ),
                    ],
                ),
                panels.timeseries_rowsps(
                    "Push Target Table Processing (rows/s)",
                    "Change rows entering Materialize for push targets, before conflict handling and persistence. Includes other writers to those tables. Never add this to input/completed throughput. Compute metrics ignore frontend node/component selection.",
                    [
                        panels.target(
                            named(f"sum(rate({metric('stream_mview_input_row_count', node_filter_enabled=False, table_id_filter_enabled=table_id_filter_enabled)}[$__rate_interval])) by (table_id) "
                                  f"and on(table_id) group({ingest_metric('frontend_ingest_input_rows_total')}) by (table_id)"),
                            "{{table_id}} {{table_name}}",
                        ),
                    ],
                ),
                panels.timeseries_bytesps(
                    "Push Input Throughput (MB/s)",
                    "Validated HTTP body or WebSocket DML text bytes, including batch envelopes. Excludes init/control messages and wire framing; retries count again.",
                    [
                        panels.target(
                            named(f"sum(rate({ingest_metric('frontend_ingest_input_bytes_total')}[$__rate_interval])) by (protocol, table_id) / 1e6"),
                            "{{protocol}} {{table_id}} {{table_name}}",
                        ),
                    ],
                ),
                panels.timeseries_latency(
                    "Push Successful Batch Latency",
                    "Frontend time from receiving a batch until successful compute completion (or local completion for empty batches), including validation and write/persistence wait. Excludes client ACK delivery. Only successful attempts are included.",
                    quantile(
                        lambda q, legend: panels.target(
                            f"histogram_quantile({q}, sum(rate({successful_latency}[$__rate_interval])) by (le, protocol, table_id, ack_mode))",
                            f"p{legend} " + "{{protocol}} {{table_id}} {{ack_mode}}",
                        ),
                        [50, 99],
                    ),
                ),
                panels.timeseries_ops(
                    "Push Finished Batches (batches/s)",
                    "Frontend-observed success, error and cancelled batch attempts, including empty batches. Cancelled means the frontend stopped waiting; the write may still commit.",
                    [
                        panels.target(
                            f"sum(rate({ingest_metric('frontend_ingest_batches_total')}[$__rate_interval])) by (protocol, table_id, ack_mode, result)",
                            "{{protocol}} {{table_id}} {{ack_mode}} {{result}}",
                        ),
                    ],
                ),
                panels.timeseries_ops(
                    "Push Errors (errors/s)",
                    "Bounded lookup/routing, auth, payload, write, transport and cancellation categories. Empty table_id means the target context is unavailable. Connection errors need not correspond to a failed batch.",
                    [
                        panels.target(
                            f"sum(rate({ingest_metric('frontend_ingest_errors_total')}[$__rate_interval])) by (protocol, table_id, error_type)",
                            "{{protocol}} {{table_id}} {{error_type}}",
                        ),
                    ],
                ),
                panels.timeseries_count(
                    "Push Inflight Batches",
                    "Batch attempts the frontend is processing or waiting to complete. Cleared on completion, failure, disconnect or task cancellation.",
                    [
                        panels.target(
                            f"sum({ingest_metric('frontend_ingest_inflight_batches')}) by (protocol, table_id)",
                            "{{protocol}} {{table_id}}",
                        ),
                    ],
                ),
                panels.timeseries_count(
                    "Push Active WebSocket Connections",
                    "Active WebSocket ingest connections with a resolved target, including authentication. Cleared on disconnect or task cancellation.",
                    [
                        panels.target(
                            f"sum({ingest_metric('frontend_ingest_active_connections')}) by (protocol, table_id)",
                            "{{protocol}} {{table_id}}",
                        ),
                    ],
                ),
            ],
        )
    ]
