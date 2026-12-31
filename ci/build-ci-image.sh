#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
if [[ ! $(<.env) =~ ^BUILD_ENV_VERSION=(v[0-9]{8})$ ]]; then
	echo "Expected BUILD_ENV_VERSION=vYYYYMMDD in ci/.env" >&2
	exit 1
fi
image="public.ecr.aws/w1p7b4n3/rw-build-env:${BASH_REMATCH[1]}"

# Check the registry directly, without cached logins or local image changes.
DOCKER_CONFIG=$(mktemp -d)
export DOCKER_CONFIG
trap 'rm -rf "$DOCKER_CONFIG"' EXIT
echo '{"auths":{"public.ecr.aws":{}}}' >"$DOCKER_CONFIG/config.json"

echo "--- Checking $image"
if error=$(docker manifest inspect "$image" 2>&1 >/dev/null); then
	echo "$image already exists, skipping build"
	exit 0
fi
if [[ $error != "no such manifest: $image" ]]; then
	echo "Failed to inspect $image: $error" >&2
	exit 1
fi

if [[ ${BUILDKITE_ORGANIZATION_SLUG:-} != risingwavelabs ||
	${BUILDKITE_PIPELINE_SLUG:-} != pull-request ||
	! ${BUILDKITE_PULL_REQUEST:-} =~ ^[1-9][0-9]*$ ||
	! ${BUILDKITE_COMMIT:-} =~ ^[a-f0-9]{40}$ ]]; then
	echo "$image is missing. Run this check in the RisingWave pull-request pipeline." >&2
	exit 1
fi

# Insert a synchronous trigger ahead of the existing wait step. The publisher
# verifies the request independently and derives the tag from the approved SHA.
echo "--- Requesting publication of $image"
buildkite-agent pipeline upload <<YAML
steps:
  - trigger: rw-ci-image-publisher
    async: false
    build:
      branch: ci-image-request
      commit: "$BUILDKITE_COMMIT"
      meta_data:
        ci-pr: "$BUILDKITE_PULL_REQUEST"
YAML
