#!/usr/bin/env bash
# Copyright 2026 RisingWave Labs
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

# Use the official image's configuration converter without its intermediate
# starter shell, so this supervisor controls the complete shutdown sequence.
/opt/envtoconf.py --destination "$HADOOP_CONF_DIR"

# Docker creates a fresh bind mount as root on Linux. Only change the mount root,
# not the ownership of existing cluster files. The official image runs as hadoop.
sudo mkdir -p /data
sudo chown hadoop:users /data
mkdir -p /data/name /data/data

if [[ ! -f /data/name/current/VERSION ]]; then
    # Never format over a partial NameNode or an existing DataNode cluster.
    shopt -s nullglob dotglob
    existing=(/data/name/* /data/data/*)
    if (( ${#existing[@]} != 0 )); then
        echo "Refusing to format nonempty HDFS data without NameNode VERSION" >&2
        exit 1
    fi
    hdfs namenode -format -nonInteractive
fi

pids=()
# shellcheck disable=SC2329 # Invoked by the EXIT trap.
cleanup() {
    trap '' TERM INT
    if (( ${#pids[@]} != 0 )); then
        kill "${pids[@]}" 2>/dev/null || true
        wait "${pids[@]}" 2>/dev/null || true
    fi
}
trap cleanup EXIT
trap 'exit 0' TERM INT

# Run both daemons in the foreground so their logs go to the risedev tmux log.
hdfs namenode &
pids+=("$!")
hdfs datanode &
pids+=("$!")

# Even a successful daemon exit is unexpected: stop its sibling and fail.
status=0
wait -n "${pids[@]}" || status=$?
echo "HDFS daemon exited (status ${status}); stopping the cluster" >&2
exit 1
