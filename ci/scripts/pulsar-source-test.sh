#!/usr/bin/env bash

set -euo pipefail

source ci/scripts/common.sh

while getopts 'p:' opt; do
    case ${opt} in
        p )
            profile=$OPTARG
            ;;
        \? )
            echo "Invalid Option: -$OPTARG" 1>&2
            exit 1
            ;;
        : )
            echo "Invalid option: $OPTARG requires an argument" 1>&2
            ;;
    esac
done
shift $((OPTIND -1))

download_and_prepare_rw "$profile" common

echo "--- starting risingwave cluster with connector node"
risedev ci-start ci-1cn-1fe

echo "--- Run test"
python3 -m pip install --break-system-packages psycopg2-binary
if [[ "${RW_ENTERPRISE_PR:-}" == 1 ]]; then
  set +x
  # Verify TLS without credentials before running the community fixture.
  python3 - <<'PYTHON'
import socket
import ssl

host = "pulsar-gcp-useast1.streaming.datastax.com"
with socket.create_connection((host, 6651), timeout=20) as sock:
    with ssl.create_default_context().wrap_socket(sock, server_hostname=host) as channel:
        print("Astra TLS ready:", channel.version())
PYTHON
  ASTRA_STREAMING_TEST_TOKEN=$(cat /run/astra.json)
  # Never print SQL or exceptions that may include the fixture credential.
  trap - EXIT
  ASTRA_STREAMING_TEST_TOKEN="$ASTRA_STREAMING_TEST_TOKEN" python3 - <<'PYTHON'
import contextlib
import io
import runpy
import sys

with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
    try:
        runpy.run_path("e2e_test/source_legacy/pulsar/astra-streaming.py", run_name="__main__")
    except Exception as exc:
        detail = str(exc).lower()
        hints = ("timeout", "timed out", "dns", "resolve", "refused", "certificate",
                 "authentication", "permission", "authorization", "connection reset",
                 "unreachable", "lookup", "tls", "invalid", "schema", "not found")
        print("Astra check failed:", type(exc).__name__,
              [hint for hint in hints if hint in detail], file=sys.__stderr__)
        sys.exit(1)
PYTHON
  unset ASTRA_STREAMING_TEST_TOKEN
else
  python3 e2e_test/source_legacy/pulsar/astra-streaming.py
fi
# python3 e2e_test/source_legacy/pulsar/streamnative-cloud.py

echo "--- Kill cluster"
risedev ci-kill
