#!/usr/bin/env bash

# Exits as soon as any line fails.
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

download_and_prepare_rw "$profile" iceberg

echo "--- Download connector node package"
buildkite-agent artifact download risingwave-connector.tar.gz ./
mkdir ./connector-node
tar xf ./risingwave-connector.tar.gz -C ./connector-node
export CONNECTOR_LIBS_PATH="./connector-node/libs"

echo "--- Testing multi-batch Iceberg compaction rounds"
risedev ci-start ci-iceberg-compaction-round
risedev slt './e2e_test/iceberg/compaction_round.slt'
risedev slt './e2e_test/iceberg/pk_index_compaction_round.slt'
risedev ci-kill

echo "--- starting risingwave cluster"
PGPASSWORD='post\tgres' psql -h db -p 5432 -U postgres -c "DROP DATABASE IF EXISTS metadata;" -c "CREATE DATABASE metadata;"
risedev ci-start ci-iceberg-test
set -a
# shellcheck source=/dev/null
source .risingwave/config/risedev-env
set +a


echo "--- Install Iceberg test dependencies"
cd e2e_test/iceberg
poetry --version
# Keep dependency failures visible in CI while disabling interactive output.
poetry update --no-interaction --no-ansi

echo "--- Running tests"
poetry run python main.py

echo "--- Running pure slt tests"
risedev slt './e2e_test/iceberg/test_case/pure_slt/**/*.slt'

echo "--- Running DataFusion query protocol test in extended mode"
risedev slt -e postgres-extended './e2e_test/iceberg/test_case/pure_slt/datafusion/query_protocol.slt'

# Run benchmarks separately (not parallelized)
echo "--- Running benchmarks"
poetry run python main.py -t ./benches/predicate_pushdown.toml

# Go back to repo root for CDC test
cd ../..

echo "--- Running PostgreSQL CDC with Iceberg sink schema change test"
bash ci/scripts/e2e-iceberg-sink-cdc-test.sh
