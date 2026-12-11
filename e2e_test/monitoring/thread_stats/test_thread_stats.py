# Copyright 2026 RisingWave Labs
# SPDX-License-Identifier: Apache-2.0

r"""Run in a fresh Linux RisingWave image containing the new RPC.
docker run --rm --cap-add SYS_PTRACE -v "$PWD/e2e_test/monitoring/thread_stats:/test:ro" \
    --entrypoint python3 "$RW_IMAGE" /test/test_thread_stats.py
"""

import os
import re
import socket
import subprocess
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

RW = os.environ.get("RW_BIN", "/risingwave/bin/risingwave")
CTL_ENV = {**os.environ, "RW_META_ADDR": "http://127.0.0.1:5690", "RUST_LOG": "error"}


def ctl(*args, check=True):
    return subprocess.run(
        [RW, "ctl", *args],
        env=CTL_ENV,
        capture_output=True,
        text=True,
        check=check,
        timeout=30,
    )


def tids(pid):
    return {int(task.name) for task in Path(f"/proc/{pid}/task").iterdir()}


def check_snapshots(target, other):
    deadline = time.monotonic() + 30
    while True:
        info = ctl("meta", "cluster-info", check=False)
        worker = re.search(r"(\d+)@127\.0\.0\.1:5688", info.stdout)
        if info.returncode == 0 and worker:
            worker_id = worker[1]
            break
        assert time.monotonic() < deadline, (info.stdout, info.stderr)
        time.sleep(0.2)
    foreign_tids = tids(other)
    assert any(
        Path(f"/proc/{other}/task/{tid}/comm").read_text().strip() == "rw-stats-other"
        for tid in foreign_tids
    )
    for _ in range(2):
        before = tids(target)
        dump = ctl("profile", "thread-stats", "--worker-id", worker_id).stdout
        headers = re.findall(r"^Thread \d+ .*?LWP (\d+)\b", dump, re.M)
        captured = {int(tid) for tid in headers}
        # Threads that existed throughout the RPC must appear. GDB can also see transient threads.
        assert before.intersection(tids(target)) <= captured
        assert captured.isdisjoint(foreign_tids)
        thread = re.search(
            r'^Thread \d+ .*?LWP (\d+)\) "rw-stats-target"\):\n((?:^#.*\n)+)',
            dump,
            re.M,
        )
        assert thread, dump
        assert re.search(
            r"^#\d+ +0x[\da-f]+ in thread_stats_blocking_frame ", thread[2], re.M
        )
        assert "pause" in thread[2]
        comm = Path(f"/proc/{target}/task/{thread[1]}/comm")
        assert comm.read_text().strip() == "rw-stats-target"
        assert '"rw-stats-other"' not in dump
        status = Path(f"/proc/{target}/status").read_text()
        assert re.search(r"^TracerPid:\s+0$", status, re.M)
    unknown = ctl("profile", "thread-stats", "--worker-id", "4294967295", check=False)
    assert unknown.returncode and "unknown worker ID 4294967295" in unknown.stderr


def test_thread_stats():
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as processes:
        library = Path(tmp) / "fixture.so"
        source = Path(__file__).with_name("thread_fixture.c")
        subprocess.run(
            ["cc", "-shared", "-fPIC", "-pthread", source, "-o", library], check=True
        )

        def start(command, name):
            env = {**os.environ, "LD_PRELOAD": str(library), "RW_TEST_THREAD_NAME": name}
            proc = processes.enter_context(subprocess.Popen(command, cwd=tmp, env=env))
            processes.callback(proc.kill)
            return proc

        target = start(
            [RW, "single-node", "--in-memory", "--parallelism", "1"], "rw-stats-target"
        )
        other = start(["sleep", "infinity"], "rw-stats-other")
        deadline = time.monotonic() + 60
        while True:
            assert target.poll() is None, "RisingWave exited during startup"
            try:
                with socket.create_connection(("127.0.0.1", 4566), timeout=1):
                    break
            except OSError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.2)
        check_snapshots(target.pid, other.pid)


if __name__ == "__main__":
    test_thread_stats()
