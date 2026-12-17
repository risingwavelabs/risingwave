#!/usr/bin/env bash

set -euo pipefail

# Cargo tracks this path as an input. Each Docker build has its own filesystem.
sync_dir=${RW_DASHBOARD_BUILD_SYNC_DIR:-$(mktemp -d)}
if [[ -n "${RW_DASHBOARD_BUILD_SYNC_DIR:-}" ]]; then
  mkdir "$sync_dir"
fi
dashboard_pid=
cleanup() {
  if [[ -n "$dashboard_pid" ]]; then
    kill -- "-$dashboard_pid" 2>/dev/null || true
    wait "$dashboard_pid" || true
  fi
  rm -rf -- "$sync_dir"
}
trap cleanup EXIT

# Give the Dashboard job a process group so cleanup also stops pnpm's children.
set -m
exec 9>"$sync_dir/lock"
flock --exclusive 9
(
  cd dashboard
  pnpm install --frozen-lockfile
  pnpm run build
  touch "$sync_dir/ready"
) &
dashboard_pid=$!
exec 9>&-

export RW_DASHBOARD_BUILD_SYNC_DIR="$sync_dir"
cargo fetch --locked
cargo build --locked "$@"
wait "$dashboard_pid"
dashboard_pid=
