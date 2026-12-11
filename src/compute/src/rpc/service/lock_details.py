# Copyright 2026 RisingWave Labs
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Embedded in the batch GDB command file for GetThreadStats."""

import os

import gdb


def load_native_symbols(executable):
    # The Rust DWP can be several GiB. The image indexes the executable's
    # embedded C DWARF before installing the DWP. Never index it during an RPC.
    cache = "/risingwave/lib/native-gdb-index"
    build_id = gdb.objfiles()[0].build_id
    if build_id and os.path.isfile(
        os.path.join(cache, build_id.lower() + ".gdb-index")
    ):
        gdb.execute("set index-cache directory " + cache)
        gdb.execute("set index-cache enabled on")
    elif os.path.exists(os.path.realpath(executable) + ".dwp"):
        # Keep minimal symbols in the executable. Shared libraries (including
        # libc) still load their own matching debug information at attach.
        return
    gdb.execute("symbol-file " + executable)


# Only inspect these argument/local pointers. Never expand strings or dump locals.
KAFKA_POINTERS = {
    "rd_kafka_toppar_handle_OffsetForLeaderEpoch": ("rk", "rktp"),
    "rd_kafka_metadata_refresh_topics": ("rk",),
    "rd_kafka_topic_leader_query0": ("rk",),
    "rd_kafka_toppar_fetch_start": ("rktp",),
    "rd_kafka_toppar_forget_leader": ("rktp",),
    "rd_kafka_destroy_app": ("rk",),
    "rd_kafka_consumer_close": ("rk",),
    "rd_kafka_assignment": ("rk",),
}


def local_pointer(frame, name):
    try:
        block = frame.block()
        while block and not (block.is_static or block.is_global):
            for symbol in block:
                if symbol.name == name and (symbol.is_argument or symbol.is_variable):
                    value = frame.read_var(symbol)
                    is_pointer = value.type.strip_typedefs().code == gdb.TYPE_CODE_PTR
                    if is_pointer and not value.is_optimized_out and int(value):
                        return value
                    return None
            if block.function:
                break
            block = block.superblock
    except (gdb.error, RuntimeError, ValueError):
        pass
    return None


def address(value):
    return "unknown" if value is None else hex(int(value))


def lock_frame(name):
    # glibc uses several aliases and sometimes inlines the actual acquisition.
    if name in (
        "pthread_mutex_lock",
        "pthread_mutex_lock_full",
        "lll_mutex_lock_optimized",
    ):
        return "mutex", "mutex"
    if name in ("pthread_rwlock_rdlock", "pthread_rwlock_rdlock_full64"):
        return "read", "rwlock"
    if name in ("pthread_rwlock_wrlock", "pthread_rwlock_wrlock_full64"):
        return "write", "rwlock"
    return None


def recorded_owner(lock, mode):
    # Use typed glibc fields from matching debug info. A reader count does not
    # identify individual readers. Special mutex protocols encode other state.
    try:
        data = lock.dereference()["__data"]
        if mode == "mutex":
            if int(data["__kind"]) in (0, 1, 2, 3):
                return int(data["__owner"])
        else:
            return int(data["__cur_writer"])
    except (gdb.error, RuntimeError, ValueError):
        pass
    return None


def kafka_reader_lock(partition, mutex):
    # In broker teardown, forget_leader takes rk_lock for reading immediately
    # before acquiring rktp_lock. Verify the exact partition mutex first.
    try:
        if int(partition["rktp_lock"].address) == int(mutex):
            return int(partition["rktp_rkt"]["rkt_rk"]["rk_lock"].address)
    except (gdb.error, RuntimeError, ValueError):
        pass
    return None


def inspect_thread(thread, tids, lines, edges):
    thread.switch()
    tid = thread.ptid[1]
    frame = gdb.newest_frame()
    waits_in_kernel = False
    condition_wait = False
    acquisition = None
    partition = None
    broker_fail = False
    for _ in range(64):
        if frame is None or frame.type() == gdb.SIGTRAMP_FRAME:
            break
        name = (frame.name() or "").split("@", 1)[0]
        libc_name = name.removeprefix("__GI_").lstrip("_")
        if libc_name.startswith(("futex_wait", "futex_abstimed_wait", "lll_lock_wait")):
            waits_in_kernel = True
        if libc_name.startswith("pthread_cond_") and "wait" in libc_name:
            condition_wait = True
        kind = lock_frame(libc_name)
        if kind and (
            acquisition is None
            or (acquisition[0] == kind[0] and acquisition[2] is None)
        ):
            mode, arg = kind
            acquisition = mode, name, local_pointer(frame, arg), waits_in_kernel

        if name in KAFKA_POINTERS:
            pointers = {arg: local_pointer(frame, arg) for arg in KAFKA_POINTERS[name]}
            if (
                name == "rd_kafka_toppar_handle_OffsetForLeaderEpoch"
                and pointers["rktp"] is None
            ):
                # librdkafka initializes rktp from this callback's opaque argument.
                pointers["rktp"] = local_pointer(frame, "opaque")
            values = " ".join(
                key + "=" + address(value) for key, value in pointers.items()
            )
            lines.append(f"TID {tid} frame={name} {values}")
            if name == "rd_kafka_toppar_forget_leader":
                partition = pointers["rktp"]
        if name == "rd_kafka_broker_fail":
            broker_fail = True
        frame = frame.older()

    if acquisition is None or condition_wait:
        return
    mode, name, lock, blocked = acquisition
    owner = recorded_owner(lock, mode) if lock is not None else None
    owner_known = owner in tids
    owner_text = f"{owner} (glibc)" if owner_known else "unknown"
    action = "waiting" if blocked else "acquiring"
    lines.append(
        f"TID {tid} {action} mode={mode} lock={address(lock)} frame={name} owner_tid={owner_text}"
    )
    if not blocked or lock is None:
        return

    # Resource nodes keep multiple waiters and possible rwlock readers distinct.
    # Only writers wait on inferred readers, so keep read and write requests separate.
    resource = f"{mode} {address(lock)}"
    edges.setdefault(f"TID {tid}", set()).add(resource)
    if owner_known:
        edges.setdefault(resource, set()).add(f"TID {owner}")
    if mode == "mutex" and partition is not None and broker_fail:
        held = kafka_reader_lock(partition, lock)
        if held is not None:
            lines.append(
                f"TID {tid} inferred read hold lock={held:#x} frame=rd_kafka_toppar_forget_leader (broker teardown source path)"
            )
            edges.setdefault(f"write {held:#x}", set()).add(f"TID {tid}")


def cycle_witnesses(edges):
    # Iterative DFS reports a concrete closed path for each back edge.
    done = set()
    for root in sorted(edges):
        if root in done:
            continue
        path = [root]
        active = {root: 0}
        stack = [iter(sorted(edges[root]))]
        while stack:
            child = next(stack[-1], None)
            if child is None:
                stack.pop()
                done.add(path[-1])
                del active[path.pop()]
            elif child in active:
                yield " -> ".join(path[active[child] :] + [child])
            elif child not in done:
                active[child] = len(path)
                path.append(child)
                stack.append(iter(sorted(edges.get(child, ()))))


def collect_lock_details():
    threads = sorted(
        gdb.selected_inferior().threads(), key=lambda thread: thread.ptid[1]
    )
    tids = {thread.ptid[1] for thread in threads}
    lines = ["Native lock details"]
    edges = {}
    for thread in threads:
        try:
            inspect_thread(thread, tids, lines, edges)
        except (gdb.error, RuntimeError, ValueError):
            lines.append(f"TID {thread.ptid[1]} lock evidence unavailable")
    cycles = list(cycle_witnesses(edges))
    lines.extend("Suspected cycle: " + cycle for cycle in cycles)
    if not cycles:
        lines.append("No cycle identified from the available lock evidence.")
    return "\n".join(lines) + "\n"
