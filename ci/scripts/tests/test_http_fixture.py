"""Regression tests for HTTP fixture lifetime, isolation, and retries."""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from urllib.error import URLError
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[3]
WRAPPER = ROOT / "ci/scripts/http-fixture.py"
FIXTURE = ROOT / "e2e_test/udf/http_fixture/todos/1"
PROBE = """
import json, os
from urllib.request import urlopen
url = os.environ['TEST_FIXTURE_URL']
for _ in range(4):
    assert json.load(urlopen(url))['todo'] == 'Do something nice for someone you care about'
print(url)
"""


class HttpFixtureTest(unittest.TestCase):
    def command(self, code, *options):
        return [sys.executable, str(WRAPPER), '--file', str(FIXTURE),
                '--env', 'TEST_FIXTURE_URL', *options, '--', sys.executable, '-c', code]

    def assert_closed(self, url):
        with self.assertRaises((URLError, ConnectionError)):
            urlopen(url, timeout=1)

    def test_concurrent_servers_and_repeated_requests(self):
        def run(_):
            return subprocess.check_output(self.command(PROBE), text=True).strip()
        with ThreadPoolExecutor(max_workers=4) as pool:
            urls = list(pool.map(run, range(4)))
        self.assertEqual(len(set(urls)), 4)
        for url in urls:
            self.assert_closed(url)

    def test_failed_command_preserves_status_and_cleans_up(self):
        result = subprocess.run(self.command(PROBE + '\nraise SystemExit(7)'), capture_output=True, text=True)
        self.assertEqual(result.returncode, 7)
        self.assert_closed(result.stdout.strip())

    def test_retry_keeps_server_alive(self):
        with tempfile.TemporaryDirectory() as td:
            marker = str(Path(td) / 'attempt')
            code = PROBE + f"""
from pathlib import Path
marker = Path({marker!r})
if not marker.exists():
    marker.touch()
    raise SystemExit(7)
"""
            result = subprocess.run(self.command(code, '--attempts', '3', '--backoff', '0'), capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(len(result.stdout.splitlines()), 1)
            self.assert_closed(result.stdout.strip())

    def test_termination_cleans_up_server_and_child(self):
        with tempfile.TemporaryDirectory() as td:
            state = Path(td) / 'state'
            code = f"import os,time; from pathlib import Path; Path({str(state)!r}).write_text(os.environ['TEST_FIXTURE_URL']+'\\n'+str(os.getpid())); time.sleep(60)"
            child = subprocess.Popen(self.command(code), stdout=subprocess.DEVNULL)
            try:
                for _ in range(100):
                    if state.exists():
                        break
                    time.sleep(.02)
                url, pid = state.read_text().splitlines()
                child.terminate()
                self.assertEqual(child.wait(timeout=7), 143)
                self.assert_closed(url)
                with self.assertRaises(ProcessLookupError):
                    os.kill(int(pid), 0)
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait()

    def test_slt_uses_file_database(self):
        slt = (ROOT / "e2e_test/udf/tests/language_specific/javascript_async.slt").read_text()
        setup, command = slt.split("system ok\n", 1)
        self.assertIn("control substitution on", setup)
        self.assertIn("control substitution off", command)
        command = command.splitlines()[0]
        self.assertIn('$__DATABASE__', command)
        with tempfile.TemporaryDirectory() as td:
            client = Path(td) / 'psql'
            client.write_text(f"#!{sys.executable}\n" + """
import json, sys
from urllib.request import urlopen
assert sys.argv[sys.argv.index('-d') + 1] == 'slt_parallel_database'
url = sys.argv[-1].split("'")[1]
print(json.load(urlopen(url))['todo'])
""")
            client.chmod(0o755)
            env = dict(os.environ, PATH=td + os.pathsep + os.environ['PATH'],
                       SLT_HOST='localhost', SLT_PORT='4566', SLT_DB='dev')
            result = subprocess.run(['bash', '-c', command.replace('$__DATABASE__', 'slt_parallel_database')],
                                    cwd=ROOT, env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.strip(), 'Do something nice for someone you care about')

    def test_missing_fixture_never_starts_command(self):
        with tempfile.TemporaryDirectory() as td:
            marker = Path(td) / 'marker'
            command = self.command(f"from pathlib import Path; Path({str(marker)!r}).touch()")
            command[command.index('--file') + 1] = str(marker)
            result = subprocess.run(command, capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(marker.exists())


if __name__ == '__main__':
    unittest.main()
