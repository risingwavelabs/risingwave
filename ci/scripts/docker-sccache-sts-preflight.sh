#!/usr/bin/env bash

set -euo pipefail
test "$(uname -m)" = "aarch64"
aws configure list | awk '$1 == "access_key" {print "AWS credential provider: " $3}'
set +e
output=$(aws sts assume-role \
  --role-arn "${DOCKER_SCCACHE_ROLE_ARN}" \
  --role-session-name "docker-sccache-${BUILDKITE_BUILD_NUMBER}" \
  --duration-seconds 14400 \
  --query 'Credentials.Expiration' \
  --output text 2>&1)
status=$?
set -e
if [ "$status" -eq 0 ]; then
  echo 'STS 14400-second request succeeded'
else
  case "$output" in
    *"1 hour session limit"*|*"role chaining"*) echo 'STS rejected 14400 seconds due to role chaining' ;;
    *"AccessDenied"*) echo 'STS preflight failed with AccessDenied' ;;
    *) echo 'STS preflight failed with a different error' ;;
  esac
  exit "$status"
fi
