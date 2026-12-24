#!/usr/bin/env bash

# Exits as soon as any line fails.
set -euo pipefail

source ci/scripts/common.sh

if [[ "${RW_ENTERPRISE_PR:-}" == 1 ]]; then
    buildkite-agent artifact upload /seed/bin/nexmark-server
    exit 0
fi

############# INSTALL NEXMARK BENCH

echo "--- Installing nexmark-bench"
echo "CUR_DIR: $PWD"
pushd ..
git clone https://github.com/risingwavelabs/nexmark-bench.git
pushd nexmark-bench
# Nexmark pins its own compiler. Do not feed it RisingWave's nightly
# rustflags, wrappers or dependency resolution.
env -u RUSTC_WRAPPER -u RUSTC_WORKSPACE_WRAPPER CARGO_HOME="$PWD/.cargo" \
    cargo install --locked --path . --root "$PWD/install"
cp ./install/bin/nexmark-server ./nexmark-server
buildkite-agent artifact upload ./nexmark-server
popd
popd

############# SETUP RW

# TODO(kwannoel): Currently these are in `gen-flamegraph.sh`.
#
# That's sub-optimal as it takes up disk space, which could otherwise
# be used to store more nexmark events.
# This happens because we rely on `risedev` to start the cluster.
#
# To fix we need to decouple build and run steps for `risedev`,
# so they can run in separate buildkite steps.
#
# Specifically: Setup downloaded artifacts built by `risedev`
# such that they can be used directly by `risedev` when starting the cluster.
# Currently even when these artifacts are present in `target/release`,
# `risedev` still rebuilds them.