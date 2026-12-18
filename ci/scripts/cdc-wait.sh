#!/usr/bin/env bash
set -euo pipefail

wait_for_count() {
  local sql=$1 expected=$2
  local deadline=$((SECONDS + ${3:-30}))
  local remaining output
  local success_marker="__RW_EXPECTED_COUNT__"
  # Bound each query by both the per-attempt cap and the remaining budget.
  while (( (remaining = deadline - SECONDS) > 0 )); do
    if (( remaining > 5 )); then
      remaining=5
    fi
    if output=$(timeout --kill-after=1s "${remaining}s" risedev psql -tAc \
      "SELECT '${success_marker}' WHERE (${sql}) = ${expected}") \
      && grep -Fxq "${success_marker}" <<< "${output}"; then
      return 0
    fi
    if (( SECONDS < deadline )); then
      sleep 1
    fi
  done
  # Never issue an unbounded diagnostic query against an unresponsive database.
  echo "Timed out waiting for ${sql} to return ${expected}" >&2
  return 1
}
