#!/usr/bin/env bash
set -euo pipefail

# Do not embed the token in process arguments, logs, or the clone's remote.
export snapshot_url=https://github.com/risingwavelabs/sqlsmith-query-snapshots.git
snapshot_git() {
  GIT_TERMINAL_PROMPT=0 git -c credential.helper= \
    -c 'credential.helper=!f() { if [ "$1" = get ]; then printf "username=x-access-token\\npassword=%s\\n" "$GITHUB_TOKEN"; fi; }; f' "$@"
}

# Regular SLTs partition inside the runner. SQLSmith and extended mode
# instead need one invocation per original seed across the whole build.
shards=1
shard=0
if [[ "${1:-}" == --shard-queries ]]; then
  shards=${BUILDKITE_PARALLEL_JOB_COUNT:?}
  shard=${BUILDKITE_PARALLEL_JOB:?}
  [[ "$shards" =~ ^[1-9][0-9]*$ && "$shard" =~ ^(0|[1-9][0-9]*)$ ]]
  (( shard < shards ))
fi

shard_seeds() {
  seq "$((shard + 1))" "$shards" "$1"
}
