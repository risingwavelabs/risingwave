# RisingWave Grafana Dashboard

The Grafana dashboard is generated with `grafanalib`. You'll need

- Python
- grafanalib
- jsonmerge
- jq: [instruction here](https://stedolan.github.io/jq/download/)

Preferably installed in a local Python virtual env (venv).

```bash
python3 -m venv 'venv'
source venv/bin/activate
pip install -r requirements.txt
```


## Generate Dashboard

```bash
./generate.sh
```

Don't forget to include the generated `risingwave-<xxx>-dashboard.json` in the commit.

A separate workflow generates production dashboards on merges to `main` when the
`RISINGWAVE_PROD_GRAFANA_DASHBOARD_UID` variable is configured, and uploads them as
an artifact named `grafana-prod-dashboards`.

## Update without Restarting Grafana (to localhost:3001)

```bash
./update.sh
```

## Webhook and WebSocket ingestion

The **Push Ingestion** section in both dashboards shows frontend ingress for
Webhook and WebSocket tables. These writes use DML and do not contribute to the
connector-specific **Source Throughput** panels.

The `frontend_ingest_*` metrics use `protocol=webhook|websocket` and a catalog
`table_id`. Table names are joined from meta's `table_info` in the throughput
panels; traffic remains visible by ID when metadata is unavailable. Queries keep
`cluster`, `namespace` and `risingwave_name` to distinguish deployment-local IDs
in a shared data source.

| Metric | Meaning |
| --- | --- |
| `input_rows_total`, `input_bytes_total` | Validated change rows and application payload bytes offered to the write path. |
| `completed_rows_total` | Rows for which the frontend observed successful completion. |
| `batches_total` | Finished batch attempts, with `result=success|error|cancelled`, including empty batches. |
| `batch_duration_seconds` | Time from receipt of a complete batch to frontend-observed completion, failure or cancellation. |
| `errors_total` | Errors grouped by bounded `error_type`: lookup (including compute routing), auth, payload, write, transport or cancelled. An empty `table_id` means the target context is unavailable. |
| `inflight_batches`, `active_connections` | Currently pending batches and active WebSocket connections. |

Completion metrics carry `ack_mode=accepted|persisted`. Webhook selects the mode
through `wait_for_persistence`: `accepted` waits for the DML reader to consume the
write, while `persisted` also waits for persistence. WebSocket uses `persisted`.
Empty batches add no rows; WebSocket acknowledges them locally. Completion is recorded
before sending the response and does not prove the client received its ACK.

Retries count as new attempts, not deduplicated business rows. Bytes include the
HTTP body or WebSocket DML text (including its batch envelope), but exclude
WebSocket init/control messages and network framing. Rejected payloads do not
add input rows/bytes. Transport or initialization errors can occur without a
batch. Framework-level rejections before the handler (for example, body limits
or a failed WebSocket upgrade) are outside these metrics.

WebSocket disconnects and cancelled handler tasks release inflight/connection gauges.
`cancelled` means the frontend stopped waiting; an outstanding write may still
commit. The **Push Target Table Processing** panel separately shows existing
`stream_mview_input_row_count` for these tables, including other writers and
before conflict handling/persistence. Do not add ingress, completion and table
processing together. Metrics live for the frontend process lifetime and counters
survive requests and reconnects; a frontend restart resets them.

## Multi-cluster Deployment

The `generate.sh` supports multi-cluster deployment. The following environment variables are helpful:

- `DASHBOARD_NAMESPACE_FILTER_ENABLED`: When set to `true`, a drop-down list will be added to the Grafana dashboard, and all Prometheus queries will be filtered by the selected namespace.
- `DASHBOARD_RISINGWAVE_NAME_FILTER_ENABLED`: When set to `true`, a drop-down list will be added to the Grafana dashboard, and all Prometheus queries will be filtered by the selected RisingWave name. This is useful when you have multiple RisingWave instances in the same namespace.
- `DASHBOARD_SOURCE_UID`: Set to the UID of your Prometheus source.
- `DASHBOARD_DYNAMIC_SOURCE`: Alternative to `DASHBOARD_SOURCE_UID`. When set to `true`, a drop-down list will be added to the Grafana dashboard to pick any one of the Prometheus sources.
- `DASHBOARD_UID`: Set to the UID of your Grafana dashboard.

See more details in the `common.py` file.

Examples:

```bash
DASHBOARD_NAMESPACE_FILTER_ENABLED=true \
DASHBOARD_RISINGWAVE_NAME_FILTER_ENABLED=true \
DASHBOARD_SOURCE_UID=<source_uid> \
DASHBOARD_UID=<dashboard_uid> \
./generate.sh
```

If you want to use multi-prometheus as the variable:

```bash
DASHBOARD_NAMESPACE_FILTER_ENABLED=true \
DASHBOARD_RISINGWAVE_NAME_FILTER_ENABLED=true \
DASHBOARD_DYNAMIC_SOURCE=true \
DASHBOARD_UID=<dashboard_uid> \
./generate.sh
```
