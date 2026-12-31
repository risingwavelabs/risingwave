#!/usr/bin/env bash
# Offline regression checks. Never upload a pipeline or touch the registry.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export PATH="$tmp:$PATH" TMPDIR="$tmp" LOG="$tmp/log"
cp build-ci-image.sh "$tmp/"
cd "$tmp"
echo BUILD_ENV_VERSION=v20261028 >.env

cat >docker <<'STUB'
#!/usr/bin/env bash
set -eu
echo "$1" >>"$LOG"
[[ $1 == manifest && $2 == inspect && -f $DOCKER_CONFIG/config.json ]] || exit 2
case "$RESULT" in
	present) exit 0 ;;
	missing) echo "no such manifest: $3" >&2 ;;
	error) echo "registry unavailable" >&2 ;;
esac
exit 1
STUB
cat >buildkite-agent <<'STUB'
#!/usr/bin/env bash
set -eu
echo "$*" >>"$LOG"
cat >"$TMPDIR/upload"
exit "${UPLOAD_STATUS:-0}"
STUB
cat >aws <<'STUB'
#!/usr/bin/env bash
echo aws >>"$LOG"
exit 1
STUB
chmod +x docker aws buildkite-agent

check() {
	local status=0
	: >"$LOG"
	./build-ci-image.sh >output 2>&1 || status=$?
	if [[ $status != "$1" || $(paste -sd, "$LOG") != "$2" ]]; then
		cat output "$LOG" >&2
		exit 1
	fi
	[[ -z $(find "$tmp" -mindepth 1 -type d -print -quit) ]]
}

export BUILDKITE_ORGANIZATION_SLUG=risingwavelabs BUILDKITE_PIPELINE_SLUG=pull-request
export BUILDKITE_PULL_REQUEST=28640 BUILDKITE_COMMIT=0123456789abcdef0123456789abcdef01234567
RESULT=present check 0 manifest
RESULT=error check 1 manifest
grep -q 'registry unavailable' output
export RESULT=missing
BUILDKITE_PULL_REQUEST=false check 1 manifest
BUILDKITE_PULL_REQUEST=$'1\nsteps:' check 1 manifest
BUILDKITE_PIPELINE_SLUG=other check 1 manifest
BUILDKITE_ORGANIZATION_SLUG=other check 1 manifest
BUILDKITE_COMMIT=HEAD check 1 manifest
UPLOAD_STATUS=3 check 3 'manifest,pipeline upload'
check 0 'manifest,pipeline upload'
grep -Fxq '  - trigger: rw-ci-image-publisher' upload
grep -Fxq '    async: false' upload
grep -Fxq "      commit: \"$BUILDKITE_COMMIT\"" upload
grep -Fxq '        ci-pr: "28640"' upload
# shellcheck disable=SC2016
echo 'BUILD_ENV_VERSION=$(touch unexpected)' >.env
check 1 ''
[[ ! -e unexpected ]]
