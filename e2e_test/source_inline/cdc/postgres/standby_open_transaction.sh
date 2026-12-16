#!/usr/bin/env bash
set -euo pipefail

wait_for_result() {
    local expected=$1
    shift
    for _ in {1..60}; do
        if "$@" | grep -qx "$expected"; then
            return 0
        fi
        sleep 0.5
    done
    echo "Timed out waiting for $expected from $*" >&2
    return 1
}

# Keep one primary transaction open across the RisingWave DDL. Closing the pipe
# on error disconnects psql and rolls the transaction back.
fixture="$(dirname "$0")/standby_psql.sh"
workdir=$(mktemp -d)
trap 'rm -rf "$workdir"' EXIT
mkfifo "$workdir/commands" "$workdir/results"
bash "$fixture" primary -q <"$workdir/commands" >"$workdir/results" &
writer=$!
exec 3>"$workdir/commands" 4<"$workdir/results"
echo 'BEGIN; UPDATE standby_items SET v = 111 WHERE id = 1; SELECT pg_current_wal_insert_lsn();' >&3
read -r -t 15 update_lsn <&4

# Flush the row record without committing its transaction. The standby must
# replay past it while SQL still sees the old value.
bash "$fixture" primary -c "SELECT pg_log_standby_snapshot()"
wait_for_result t bash "$fixture" standby -c \
    "SELECT pg_last_wal_replay_lsn() > '$update_lsn' AND v = 11 FROM standby_items WHERE id = 1"

rw_sql() {
    psql -XAt -v ON_ERROR_STOP=1 -h "$SLT_HOST" -p "$SLT_PORT" -d "$SLT_DB" -U root "$@"
}
rw_sql -c 'SET backfill_rate_limit = 5' \
    -c "CREATE TABLE standby_during_tx (*) WITH (snapshot.batch_size = '10') FROM standby_cdc TABLE 'public.standby_items'"
wait_for_result 11 rw_sql -c 'SELECT v FROM standby_during_tx WHERE id = 1'
echo 'COMMIT;' >&3
exec 3>&-
wait "$writer"
