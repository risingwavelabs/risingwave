#!/usr/bin/env bash
set -euo pipefail

# Keep the dedicated pair independent of PGHOST and other shared CDC fixtures.
case "$1" in
    primary)
        export PGHOST="${PG_CDC_PRIMARY_HOST:-pg-cdc-primary}" PGPORT="${PG_CDC_PRIMARY_PORT:-5432}"
        ;;
    standby)
        export PGHOST="${PG_CDC_STANDBY_HOST:-pg-cdc-standby}" PGPORT="${PG_CDC_STANDBY_PORT:-5432}"
        ;;
    *) exit 1 ;;
esac
shift
export PGPASSWORD=postgres PGDATABASE=rw_standby_test
exec psql -XAt -v ON_ERROR_STOP=1 -U postgres "$@"
