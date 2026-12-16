#!/usr/bin/env bash
# Run outside RisingWave, once per published database. Connection settings come
# from libpq (PGHOST, PGDATABASE, PGUSER, PGSERVICE, .pgpass, etc.).
set -euo pipefail

interval=${1-60}
count=${2-}
if [[ $# -gt 2 || ! $interval =~ ^[1-9][0-9]{0,4}$ || $interval -gt 86400 ||
      ( $# -eq 2 && ! $count =~ ^[1-9][0-9]*$ ) ]]; then
    echo "Usage: $0 [interval-seconds (1-86400, default 60) [positive-count]]" >&2
    exit 2
fi

# Require a writable server even if the endpoint now points at a standby.
# psql 16+ reuses one connection but commits each tick separately. Do not
# terminate the SELECT with a semicolon: \watch runs it immediately.
exec psql -XwqAt -v ON_ERROR_STOP=1 \
    -d 'target_session_attrs=read-write application_name=risingwave_cdc_heartbeat' <<SQL
SELECT pg_catalog.pg_logical_emit_message(true, 'heartbeat', now()::text)
\watch interval=$interval ${count:+count=$count}
SQL
