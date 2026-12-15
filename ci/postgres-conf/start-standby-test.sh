#!/bin/sh
# Run a PostgreSQL 16 primary and its physical standby in one isolated test container.
set -eu
primary=$(mktemp -d)
standby=$(mktemp -d)
initdb -D "$primary" --auth-local=trust --auth-host=scram-sha-256 --pwfile=/dev/stdin <<EOF
$PGPASSWORD
EOF
echo 'host all all all scram-sha-256' >> "$primary/pg_hba.conf"
pg_ctl -D "$primary" -o "-c listen_addresses='*' -c wal_level=logical" -w start
pg_basebackup -h 127.0.0.1 -D "$standby" --checkpoint=fast -R -C -S rw_physical
exec postgres -D "$standby" -p 5433 -c listen_addresses='*' -c wal_level=logical -c hot_standby_feedback=on
