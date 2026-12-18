#!/usr/bin/env bash

set -euo pipefail

source ci/scripts/common.sh

while getopts 'p:' opt; do
    case ${opt} in
        p )
            profile=$OPTARG
            ;;
        \? )
            echo "Invalid Option: -$OPTARG" 1>&2
            exit 1
            ;;
        : )
            echo "Invalid option: $OPTARG requires an argument" 1>&2
            ;;
    esac
done
shift $((OPTIND -1))

# Unmodified cron pipelines and local runs keep the combined entry point.
suite=${1:-all}
case "$suite" in
    inline|all) ;;
    legacy)
        # These SLTs share state across restarts and must run together.
        unset BUILDKITE_PARALLEL_JOB BUILDKITE_PARALLEL_JOB_COUNT
        ;;
    *) echo "Expected inline, legacy or all" >&2; exit 2 ;;
esac

source_test_env_setup "$profile" --risedev-profile ci-source-cdc-test --need-connector --need-python

export MYSQL_HOST=mysql MYSQL_TCP_PORT=3306 MYSQL_PWD=123456
# The legacy JDBC regression needs these variables even without sqlcmd.
export SQLCMDSERVER=sqlserver-server SQLCMDUSER=SA SQLCMDPASSWORD="SomeTestOnly@SA" SQLCMDDBNAME=mydb SQLCMDPORT=1433
if [[ "$suite" != legacy ]]; then
  install_sqlserver_client

  echo "--- Install mongosh"
  wget --no-verbose https://repo.mongodb.org/apt/ubuntu/dists/noble/mongodb-org/8.0/multiverse/binary-amd64/mongodb-mongosh_2.5.8_amd64.deb
  dpkg -i mongodb-mongosh_2.5.8_amd64.deb

  echo "--- Run inline CDC source tests"
  risedev slt './e2e_test/source_inline/cdc/**/*.slt' --skip 'cron_only' -j1 --label "can-use-recover"
  risedev slt './e2e_test/source_inline/cdc/**/*.slt.serial' --skip 'cron_only' --label "can-use-recover"
  echo "--- Run TVF source tests"
  risedev slt './e2e_test/source_inline/tvf/*.slt'
fi

if [[ "$suite" != inline ]]; then
  echo "--- Run SQL Server encrypted abort regression test"
  sqlserver_abort_test_classes=$(mktemp -d)
  source_cdc_jars=(./connector-node/libs/risingwave-source-cdc-*.jar)
  if [[ ${#source_cdc_jars[@]} -ne 1 || ! -f "${source_cdc_jars[0]}" ]]; then
    echo "Expected exactly one risingwave-source-cdc jar in connector-node/libs" >&2
    exit 1
  fi
  source_cdc_classpath="${source_cdc_jars[0]}:./connector-node/libs/*"
  javac -cp "${source_cdc_classpath}" \
    -d "${sqlserver_abort_test_classes}" \
    e2e_test/source_inline/cdc/sql_server/SqlServerEncryptedAbortTest.java
  java -cp "${sqlserver_abort_test_classes}:${source_cdc_classpath}" \
    io.debezium.connector.sqlserver.SqlServerEncryptedAbortTest
  rm -rf "${sqlserver_abort_test_classes}"
fi

echo "--- Kill cluster"
risedev ci-kill

if [[ "$suite" == inline ]]; then
  exit 0
fi

echo "--- Prepare CDC source fixtures"
mysql --host=mysql --port=3306 -u root -p123456 < ./e2e_test/source_legacy/cdc/mysql_cdc.sql

echo "--- Run mysql-async integration test"
cargo test --package risingwave_mysql_test -- --ignored

export PGHOST=db PGPORT=5432 PGUSER=postgres PGPASSWORD='post\tgres' PGDATABASE=cdc_test
createdb
psql < ./e2e_test/source_legacy/cdc/postgres_cdc.sql

echo "--- Start RisingWave cluster"
RUST_LOG="debug,risingwave_stream=info,risingwave_batch=info,risingwave_storage=info" \
risedev ci-start ci-1cn-1fe-with-recovery

echo "--- Run legacy CDC source tests"
source ci/scripts/e2e-source-mysql-offline-schema-change.sh
source ci/scripts/e2e-source-mysql-cdc-reset.sh
source ci/scripts/e2e-source-mariadb-cdc-reset.sh

echo "--- Restart RisingWave cluster"
RUST_LOG="debug,risingwave_stream=info,risingwave_batch=info,risingwave_storage=info" \
risedev ci-start ci-1cn-1fe-with-recovery

risedev slt './e2e_test/source_legacy/cdc_inline/**/*.slt'
risedev slt './e2e_test/source_legacy/cdc/cdc.validate.shared.slt'
risedev slt './e2e_test/source_legacy/cdc/cdc.share_stream.slt'

echo "--- Kill cluster"
risedev kill

echo "--- Prepare CDC recovery data"
mysql --protocol=tcp -u root mytest -e "INSERT INTO products
       VALUES (default,'RisingWave','Next generation Streaming Database'),
              (default,'Materialize','The Streaming Database You Already Know How to Use');
       UPDATE products SET name = 'RW' WHERE id <= 103;
       INSERT INTO orders VALUES (default, '2022-12-01 15:08:22', 'Sam', 1000.52, 110, false);"
mysql --host=mysql --port=3306 -u root -p123456 < ./e2e_test/source_legacy/cdc/mysql_cdc_insert.sql
psql < ./e2e_test/source_legacy/cdc/postgres_cdc_insert.sql

unset RISINGWAVE_CI
export RUST_LOG="risingwave_stream=debug,risingwave_batch=info,risingwave_storage=info"

risedev dev ci-1cn-1fe-with-recovery
if [[ "$suite" == legacy ]]; then
  # Wait for both upstreams before checking the complete values in the SLT.
  source ci/scripts/cdc-wait.sh
  wait_for_count "SELECT cnt FROM products_test_cnt" 13
  wait_for_count "SELECT cnt FROM orders_test_cnt" 5
  wait_for_count "SELECT COUNT(*) FROM orders_no_backfill" 1
  wait_for_count "SELECT cnt FROM person_new_cnt" 8
  wait_for_count "SELECT COUNT(*) FROM postgres_all_types" 8
  wait_for_count "SELECT COUNT(*) FROM json_table_shared" 8
else
  # Old sharded pipelines may not own the fixtures on this worker.
  sleep 20
fi
risedev slt './e2e_test/source_legacy/cdc/cdc.check_new_rows.slt'
risedev slt './e2e_test/source_legacy/cdc/cdc_share_stream_drop.slt'

echo "--- Kill cluster"
risedev ci-kill
export RISINGWAVE_CI=true
