#!/usr/bin/env bash
# Resolve the moving fixture branch once, before the four PR jobs start.
set -euo pipefail

if buildkite-agent meta-data exists sqlsmith-snapshot; then
    exit 0
fi
source ci/scripts/sqlsmith-common.sh
ref=$(snapshot_git ls-remote --exit-code "$snapshot_url" refs/heads/main)
sha=${ref%%[[:space:]]*}
[[ "$sha" =~ ^[0-9a-f]{40}$ ]]
buildkite-agent meta-data set sqlsmith-snapshot "$sha"
