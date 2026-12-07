#!/usr/bin/env bash

# Exits as soon as any line fails.
set -euo pipefail

ghcraddr="ghcr.io/risingwavelabs/risingwave"
dockerhubaddr="risingwavelabs/risingwave"
arch="$(uname -m)"
CARGO_PROFILE=${CARGO_PROFILE:-production}
ENABLE_DOCKER_SCCACHE=${ENABLE_DOCKER_SCCACHE:-false}
DOCKER_SCCACHE_REGION=${DOCKER_SCCACHE_REGION:-us-east-2}
PUSH_DOCKERHUB=${PUSH_DOCKERHUB:-true}

sanitize_cache_component() {
  local value="$1"
  value="${value//\//-}"
  value="$(printf "%s" "$value" | tr -c 'A-Za-z0-9._=-' '-')"
  value="${value##-}"
  value="${value%%-}"
  if [[ -z "${value}" ]]; then
    value="unknown"
  fi
  printf "%s" "$value"
}

echo "--- ghcr login"
echo "$GHCR_TOKEN" | docker login ghcr.io -u "$GHCR_USERNAME" --password-stdin

if [[ "${PUSH_DOCKERHUB}" == "true" ]]; then
  echo "--- dockerhub login"
  echo "$DOCKER_TOKEN" | docker login -u "risingwavelabs" --password-stdin
fi

if [[ -n "${ORIGINAL_IMAGE_TAG+x}" ]] && [[ -n "${NEW_IMAGE_TAG+x}" ]]; then
  echo "--- retag docker image"
  docker pull ${ghcraddr}:${ORIGINAL_IMAGE_TAG}
  docker tag ${ghcraddr}:${ORIGINAL_IMAGE_TAG} ${ghcraddr}:${NEW_IMAGE_TAG}-${arch}
  docker push ${ghcraddr}:${NEW_IMAGE_TAG}-${arch}
  exit 0
fi

echo "--- init Debezium submodule"
git submodule update --init java/debezium

# Build RisingWave docker image ${BUILDKITE_COMMIT}-${arch}
echo "--- docker build and tag"
echo "CARGO_PROFILE is set to ${CARGO_PROFILE}"
builder_name="pr26089-replay-${BUILDKITE_BUILD_NUMBER}"
docker buildx create \
  --name "$builder_name" \
  --driver=docker-container

cache_ref="ghcr.io/risingwavelabs/risingwave-build-cache:${arch}-pr26089-main-replay-o4q09h"
cache_mode=min
if [[ "${ENABLE_DOCKER_SCCACHE}" == "true" ]]; then
  # Keep the intermediate-layer cache when an opt-out build publishes its cache.
  cache_ref="${cache_ref}-sccache"
  cache_mode=max
fi

build_args=(
  -f docker/Dockerfile
  --build-arg "GIT_SHA=${BENCH_SOURCE_SHA:?}"
  --build-arg "CARGO_PROFILE=${CARGO_PROFILE}"
  --build-arg "ENABLE_DOCKER_SCCACHE=${ENABLE_DOCKER_SCCACHE}"
  --progress plain
  --builder="$builder_name"
  --cache-from "type=registry,ref=${cache_ref}"
)
pull_args=()
if [[ "${ALWAYS_PULL:-false}" = "true" ]]; then
  pull_args=(--pull)
fi

cleanup() {
  docker buildx rm "$builder_name" >/dev/null 2>&1 || true
  if [[ -n "${container_id:-}" ]]; then
    docker rm -f "$container_id" >/dev/null || true
  fi
  if [[ -n "${test_image:-}" ]]; then
    docker image rm "$test_image" >/dev/null 2>&1 || true
  fi
  if [[ -n "${docker_sccache_credentials_dir:-}" ]]; then
    rm -rf -- "$docker_sccache_credentials_dir"
  fi
}
trap cleanup EXIT

if [[ "${ENABLE_DOCKER_SCCACHE}" == "true" ]]; then
  echo "--- configure docker sccache"
  if [[ -z "${DOCKER_SCCACHE_BUCKET:-}" ]]; then
    echo "DOCKER_SCCACHE_BUCKET must be set when ENABLE_DOCKER_SCCACHE=true" >&2
    exit 1
  fi

  if [[ -n "${DOCKER_SCCACHE_ROLE_ARN:-}" ]]; then
    if ! command -v aws >/dev/null 2>&1; then
      echo "aws CLI is required to assume DOCKER_SCCACHE_ROLE_ARN" >&2
      exit 1
    fi

    credential_provider=$(aws configure list 2>/dev/null | awk '$1 == "access_key" {print $3}')
    echo "AWS credential provider: ${credential_provider}"
    read -r AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN < <(
      aws sts assume-role \
        --role-arn "${DOCKER_SCCACHE_ROLE_ARN}" \
        --role-session-name "${DOCKER_SCCACHE_ROLE_SESSION_NAME:-docker-sccache-${BUILDKITE_BUILD_NUMBER:-local}}" \
        --duration-seconds "${DOCKER_SCCACHE_SESSION_DURATION_SECONDS:-14400}" \
        --query 'Credentials.[AccessKeyId,SecretAccessKey,SessionToken]' \
        --output text
    )
    export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
  fi

  if [[ -z "${AWS_ACCESS_KEY_ID:-}" || -z "${AWS_SECRET_ACCESS_KEY:-}" ]]; then
    echo "AWS credentials are required for docker sccache. Set DOCKER_SCCACHE_ROLE_ARN or provide AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY in the environment." >&2
    exit 1
  fi

  docker_sccache_credentials_dir="$(mktemp -d)"
  {
    echo "[default]"
    printf "aws_access_key_id = %s\n" "${AWS_ACCESS_KEY_ID}"
    printf "aws_secret_access_key = %s\n" "${AWS_SECRET_ACCESS_KEY}"
    if [[ -n "${AWS_SESSION_TOKEN:-}" ]]; then
      printf "aws_session_token = %s\n" "${AWS_SESSION_TOKEN}"
    fi
  } >"${docker_sccache_credentials_dir}/credentials"
  chmod 0600 "${docker_sccache_credentials_dir}/credentials"

  {
    echo "[default]"
    printf "region = %s\n" "${DOCKER_SCCACHE_REGION}"
  } >"${docker_sccache_credentials_dir}/config"

  cache_branch="$(sanitize_cache_component "${BUILDKITE_BRANCH:-unknown}")"
  DOCKER_SCCACHE_PREFIX_ROOT="${DOCKER_SCCACHE_PREFIX_ROOT:-sccache/docker}"
  DOCKER_SCCACHE_PREFIX_ROOT="${DOCKER_SCCACHE_PREFIX_ROOT#/}"
  DOCKER_SCCACHE_PREFIX_ROOT="${DOCKER_SCCACHE_PREFIX_ROOT%/}"
  DOCKER_SCCACHE_PREFIX=${DOCKER_SCCACHE_PREFIX:-"${DOCKER_SCCACHE_PREFIX_ROOT}/${cache_branch}/${arch}/${CARGO_PROFILE}"}
  echo "Docker sccache prefix: ${DOCKER_SCCACHE_PREFIX}"

  build_args+=(
    --secret "id=aws_credentials,src=${docker_sccache_credentials_dir}/credentials"
    --secret "id=aws_config,src=${docker_sccache_credentials_dir}/config"
    --build-arg "DOCKER_SCCACHE_BUCKET=${DOCKER_SCCACHE_BUCKET}"
    --build-arg "DOCKER_SCCACHE_REGION=${DOCKER_SCCACHE_REGION}"
    --build-arg "DOCKER_SCCACHE_PREFIX=${DOCKER_SCCACHE_PREFIX}"
  )
fi
tag="$builder_name-${arch}"
test_image="risingwave-image-test:${tag}"

build_args+=("${pull_args[@]}")

docker buildx build "${build_args[@]}" \
  --target risingwave-nodwp --load -t "$test_image" \
  .

echo "--- check the image can start correctly"
container_id=$(docker run -d "$test_image" playground)
sleep 10
container_status=$(docker inspect --format='{{.State.Status}}' "$container_id")
if [ "$container_status" != "running" ]; then
  echo "docker run failed with status $container_status"
  docker inspect "$container_id"
  docker logs "$container_id"
  exit 1
fi

echo "--- export and push the image with debug symbols"
publish_tags=(-t "${ghcraddr}:${tag}")
if [[ "${PUSH_DOCKERHUB}" == "true" ]]; then
  publish_tags+=(-t "${dockerhubaddr}:${tag}")
fi

# Publish single-architecture manifests for multi-arch-docker.sh.
docker buildx build "${build_args[@]}" \
  --target risingwave --provenance=false --push \
  "${publish_tags[@]}" \
  --cache-to "type=registry,ref=${cache_ref},mode=${cache_mode}" \
  .
