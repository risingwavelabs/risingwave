"""Offline PR checks. Run with python3 -m unittest discover -s ci/scripts."""
import json
import os
from pathlib import Path
import re
import runpy
import subprocess
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
SHARD = runpy.run_path(str(HERE / "simulation-shard.py"))


class SimulationTests(unittest.TestCase):
    def test_inventory(self):
        names = [f"case::{i}" for i in range(80)]
        names += list(json.loads((HERE / "simulation-weights.json").read_text()))
        selected = {"filter-match": {"status": "matches"}, "ignored": False}
        cases = dict.fromkeys(names, selected)
        cases["log_store::skip"] = {"filter-match": {"status": "mismatch"}, "ignored": False}
        cases["ignored"] = dict(selected, ignored=True)
        for count in (1, 2, 3, 4, 7):
            scheduled = []
            for index in range(count):
                # The same inventory may arrive in a different order on another runner.
                cases = dict(reversed(list(cases.items())))
                suites = {"it": {"testcases": cases}}
                expr = SHARD["expression"](suites, {"case::1": 800}, count, index)
                scheduled.extend(re.findall(r"test\(=([a-zA-Z0-9_:]+)\)", expr))
            self.assertCountEqual(names, scheduled)

    def test_unusual_names_fall_back_to_hash(self):
        cases = {"not a literal": {"filter-match": {"status": "matches"}, "ignored": False}}
        self.assertEqual(SHARD["expression"]({"it": {"testcases": cases}}, {}, 1, 0), "")

    def test_snapshot_seeds(self):
        # Exercise the real shell dispatch without starting a cluster.
        dispatch = 'source ci/scripts/sqlsmith-common.sh; shard_seeds "$2"'
        for count in (1, 2, 3, 4, 7):
            for total in (64, 4):
                seeds = []
                for index in range(count):
                    result = subprocess.check_output(
                        ["bash", "-euc", dispatch, "test", "--shard-queries", str(total)], cwd=ROOT,
                        env=dict(os.environ, BUILDKITE_PARALLEL_JOB=str(index),
                                 BUILDKITE_PARALLEL_JOB_COUNT=str(count)), text=True)
                    seeds.extend(map(int, result.split()))
                self.assertCountEqual(seeds, range(1, total + 1))


class CdcTests(unittest.TestCase):
    def test_wait_for_count(self):
        with tempfile.TemporaryDirectory() as tmp:
            cli = Path(tmp) / "risedev"
            cli.write_text("#!/bin/bash\necho __RW_EXPECTED_COUNT__\n")
            cli.chmod(0o755)
            cmd = ["bash", "-c", 'source ci/scripts/cdc-wait.sh; wait_for_count "SELECT 1" 1 1']
            env = dict(os.environ, PATH=tmp + os.pathsep + os.environ["PATH"])
            subprocess.run(cmd, cwd=ROOT, env=env, timeout=5, check=True)
            # Also cover a query that ignores TERM, including the diagnostic path.
            cli.write_text("#!/bin/bash\ntrap '' TERM\nexec sleep 20\n")
            result = subprocess.run(cmd, cwd=ROOT, env=env, timeout=5, capture_output=True, text=True)
            self.assertEqual(result.returncode, 1)
            self.assertIn("Timed out", result.stderr)

    def test_cdc_suites(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "ci/scripts").mkdir(parents=True)
            (root / "connector-node/libs").mkdir(parents=True)
            (root / "connector-node/libs/risingwave-source-cdc-test.jar").touch()
            (root / "e2e_test").symlink_to(ROOT / "e2e_test")
            # Only mock the commands that interact with external services.
            for script in ("mysql-offline-schema-change", "mysql-cdc-reset", "mariadb-cdc-reset"):
                (root / f"ci/scripts/e2e-source-{script}.sh").write_text(f"echo {script}\\n")
            (root / "ci/scripts/cdc-wait.sh").write_text("wait_for_count() { :; }")
            (root / "ci/scripts/common.sh").write_text("""
for cmd in source_test_env_setup install_sqlserver_client wget dpkg javac mysql createdb psql sleep; do
    ln -sf /bin/true "./$cmd"
done
export PATH="$PWD:$PATH"
java() { test -n "$SQLCMDPASSWORD"; }
risedev() { echo "partition=${BUILDKITE_PARALLEL_JOB:-none} $*"; }
cargo() { echo "$*"; }
""")
            def run(suite):
                return subprocess.check_output(
                    ["bash", HERE / "e2e-source-cdc-test.sh", "-p", "ci-dev", *suite],
                    cwd=root, env=dict(os.environ, SQLCMDPASSWORD="", BUILDKITE_PARALLEL_JOB="1",
                                       BUILDKITE_PARALLEL_JOB_COUNT="2"), text=True)
            inline, legacy, original = run(["inline"]), run(["legacy"]), run([])
            def slts(log):
                return [line.split(" slt ")[1] for line in log.splitlines() if " slt " in line]
            self.assertCountEqual(slts(inline) + slts(legacy), slts(original))
            self.assertIn("partition=1 slt ./e2e_test/source_inline/tvf", inline)
            self.assertNotIn("partition=1 slt", legacy)
            for marker in ("risingwave_mysql_test", "mysql-offline-schema-change", "mysql-cdc-reset",
                           "mariadb-cdc-reset", "SQL Server encrypted abort", "cdc.check_new_rows.slt"):
                self.assertNotIn(marker, inline)
                self.assertEqual(legacy.count(marker), 1)
