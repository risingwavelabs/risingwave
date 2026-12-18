#!/usr/bin/env bash
set -euo pipefail

wait_for_count() {
  local sql=$1 expected=$2
  local success_marker="__RW_EXPECTED_COUNT__"
  wait_for_cdc_output "${3:-30}" "$success_marker" "${sql} to return ${expected}" \
    risedev psql -tAc "SELECT '${success_marker}' WHERE (${sql}) = ${expected}"
}

wait_for_cdc_output() {
  local deadline=$((SECONDS + $1)) marker=$2 description=$3
  shift 3
  local remaining output
  # Bound each query by both the per-attempt cap and the remaining budget.
  while (( (remaining = deadline - SECONDS) > 0 )); do
    if (( remaining > 5 )); then
      remaining=5
    fi
    if output=$(timeout --kill-after=1s "${remaining}s" "$@") \
      && grep -Fxq "$marker" <<< "${output}"; then
      return 0
    fi
    if (( SECONDS < deadline )); then
      sleep 1
    fi
  done
  # Never issue an unbounded diagnostic query against an unresponsive database.
  echo "Timed out waiting for ${description}" >&2
  return 1
}
