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

import json
import os

import gdb


def load_native_symbols(executable):
    # The Rust DWP can be several GiB. Use a prebuilt native index when
    # available so the RPC does not have to index the DWP.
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
    return None if value is None else hex(int(value))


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


def member_address(pointer, member):
    try:
        if pointer is not None and int(pointer):
            return address(pointer[member].address)
    except (gdb.error, RuntimeError, ValueError):
        pass
    return None


def kafka_fields(frame, name):
    pointers = {arg: local_pointer(frame, arg) for arg in KAFKA_POINTERS[name]}
    if (
        name == "rd_kafka_toppar_handle_OffsetForLeaderEpoch"
        and pointers["rktp"] is None
    ):
        # librdkafka passes the partition as the opaque argument to this callback.
        pointers["rktp"] = local_pointer(frame, "opaque")
    fields = {key: address(value) for key, value in pointers.items()}
    if "rk" in pointers:
        fields["rk_lock"] = member_address(pointers["rk"], "rk_lock")
    if "rktp" in pointers:
        partition = pointers["rktp"]
        handle = None
        if partition is not None:
            try:
                target_type = partition.type.strip_typedefs().target().strip_typedefs()
                if target_type.code == gdb.TYPE_CODE_VOID:
                    partition_type = gdb.lookup_type("rd_kafka_toppar_t", frame.block())
                    partition = partition.cast(partition_type.pointer())
                handle = partition["rktp_rkt"]["rkt_rk"]
            except (gdb.error, RuntimeError, ValueError):
                pass
        fields["rktp_lock"] = member_address(partition, "rktp_lock")
        fields["rktp_rk_lock"] = member_address(handle, "rk_lock")
    return fields


def frame_evidence(frame, name):
    kind = lock_frame(name.removeprefix("__GI_").lstrip("_"))
    if kind:
        mode, arg = kind
        lock = local_pointer(frame, arg)
        owner = recorded_owner(lock, mode) if lock is not None else None
        owner_field = "glibc_owner_tid" if mode == "mutex" else "glibc_writer_tid"
        return {
            "mode": mode,
            "lock": address(lock),
            owner_field: owner if owner and owner > 0 else None,
        }
    if name in KAFKA_POINTERS:
        return kafka_fields(frame, name)
    return None


def collect_lock_evidence():
    lines = []
    for thread in sorted(gdb.selected_inferior().threads(), key=lambda t: t.ptid[1]):
        tid = thread.ptid[1]
        try:
            thread.switch()
            frame = gdb.newest_frame()
            for number in range(64):  # Match the depth of "thread apply all bt 64".
                if frame is None:
                    break
                name = (frame.name() or "").split("@", 1)[0]
                fields = frame_evidence(frame, name)
                if fields is not None:
                    record = {"tid": tid, "frame": number, "function": name, **fields}
                    lines.append(json.dumps(record) + "\n")
                frame = frame.older()
        except (gdb.error, RuntimeError, ValueError):
            error = {"tid": tid, "error": "frame inspection unavailable"}
            lines.append(json.dumps(error) + "\n")
    return "".join(lines)
