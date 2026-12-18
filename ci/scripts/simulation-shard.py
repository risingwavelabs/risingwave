"""Assign PR simulation tests from the current nextest inventory, longest first."""
import json
from pathlib import Path
import re
import sys


def partition(names, weights, count):
    # Rounded seconds for slow tests from Buildkite IT logs. The remaining
    # tests (including new ones) use a typical runtime. Break ties by name
    # so all workers agree even if nextest enumerates in a different order.
    loads = [0] * count
    groups = [[] for _ in loads]
    for name in sorted(names, key=lambda n: (-weights.get(n, 36), n)):
        index = min(range(count), key=lambda i: (loads[i], i))
        groups[index].append(name)
        loads[index] += weights.get(name, 36)
    return groups


def expression(suites, weights, count, index):
    if not 0 <= index < count:
        raise ValueError("invalid simulation partition")
    # Match identical names in different binaries together. Unknown syntax
    # falls back to nextest's hash partitioner on every worker.
    names = {name for suite in suites.values() for name, case in suite["testcases"].items()
             if case["filter-match"]["status"] == "matches" and not case["ignored"]}
    if len(names) < count or not all(re.fullmatch(r"[a-zA-Z0-9_:]+", n) for n in names):
        return ""
    group = partition(names, weights, count)[index]
    return " | ".join(f"test(={name})" for name in group)


if __name__ == "__main__":
    weights = json.loads(Path(__file__).with_name("simulation-weights.json").read_text())
    print(expression(json.load(sys.stdin)["rust-suites"], weights, int(sys.argv[1]), int(sys.argv[2])))
