# Copyright 2026 RisingWave Labs
# SPDX-License-Identifier: Apache-2.0

# A ptrace stop can interrupt a syscall. Sample the running threads just before
# attach and keep the kernel's raw fields, including "running" and "-1".
python
import os
import time

pid = int(gdb.parse_and_eval("$worker_pid"))
task_dir = f"/proc/{pid}/task"
print("Pre-attach syscall samples: TID, Unix time ns, /proc syscall (nr arg1..arg6 sp pc, -1 sp pc, or running)")
try:
    tids = sorted(map(int, os.listdir(task_dir)))
except OSError as error:
    print(f"Thread enumeration unavailable (errno={error.errno})")
    tids = []
for tid in tids:
    sampled_at = time.time_ns()
    try:
        with open(f"{task_dir}/{tid}/syscall") as syscall:
            sample = syscall.read().strip()
    except OSError as error:
        sample = f"unavailable (errno={error.errno})"
    print(f"{tid} {sampled_at} {sample}")
end

eval "attach %d", $worker_pid
python print(f"GDB attach completed (Unix time ns): {time.time_ns()}")
show architecture
python
print("ELF build IDs (build ID, GDB object file):")
for obj in gdb.objfiles():
    if obj.owner is None:  # Skip separate debug files for already listed objects.
        name = obj.filename
        if name == f"/proc/{pid}/exe":
            name = os.path.realpath(name)
        print(f"{obj.build_id or 'unavailable'} {name!r}")
end
thread apply all bt 64
thread apply all info registers
info proc mappings
detach
