#!/usr/bin/env bash
set -euo pipefail

dir=$(dirname "$0")
rw_sql() {
    psql -XAtq -v ON_ERROR_STOP=1 -h "$SLT_HOST" -p "$SLT_PORT" -d "$SLT_DB" -U root -c "$1"
}

# Resume at the last committed transaction. An older offset could let the WAL
# locator finish immediately, masking a startup timeout on an idle publication.
state=$(rw_sql "SELECT name FROM rw_catalog.rw_internal_table_info
    WHERE schema_name = 'public' AND job_type = 'source' AND job_name = 'standby_cdc'")
txid=$(bash "$dir/standby_psql.sh" standby -c "SELECT xmin FROM standby_items WHERE id = 5")
for _ in {1..30}; do
    checkpoint=$(rw_sql "SELECT partition_id, saved FROM (
        SELECT partition_id, offset_info->'split_info'->'pg_split'->'inner'->>'start_offset' AS saved
        FROM \"$state\"
    ) WHERE saved::jsonb->'sourceOffset'->>'messageType' = 'COMMIT'
        AND saved::jsonb->'sourceOffset'->>'txId' = '$txid'
        AND saved::jsonb->'sourceOffset'->>'lsn_proc' IS NOT NULL")
    if [[ -n "$checkpoint" ]]; then
        break
    fi
    sleep 1
done
: "${checkpoint:?Timed out waiting for the final PostgreSQL commit checkpoint}"
IFS='|' read -r source_id offset <<<"$checkpoint"

rw_sql 'DROP SOURCE standby_cdc CASCADE'
for _ in {1..30}; do
    if bash "$dir/standby_psql.sh" standby -c \
        "SELECT NOT active FROM pg_replication_slots WHERE slot_name = 'rw_standby_slot'" | grep -qx t; then
        # A standalone JVM has no RisingWave JNI tracing library.
        exec java -Dslf4j.provider=org.slf4j.helpers.NOP_FallbackServiceProvider \
            -cp "${CONNECTOR_LIBS_PATH:-.risingwave/bin/connector-node/libs}/*" \
            "$dir/StandbyIdleRestartTest.java" "$source_id" "$offset"
    fi
    sleep 1
done
echo "Timed out waiting for the standby slot to become inactive" >&2
exit 1
