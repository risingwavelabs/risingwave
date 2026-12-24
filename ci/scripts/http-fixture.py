#!/usr/bin/env python3
"""Run a command with a verified, temporary loopback HTTP fixture."""

import argparse
import functools
import os
from pathlib import Path
import signal
import subprocess
import threading
import time
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import urlopen


class Handler(SimpleHTTPRequestHandler):
    def log_message(self, *_args):
        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", type=Path, required=True)
    parser.add_argument("--env", required=True)
    parser.add_argument("--attempts", type=int, default=1)
    parser.add_argument("--backoff", type=float, default=5)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command or args.attempts < 1:
        parser.error("a command and at least one attempt are required")
    fixture = args.file.resolve(strict=True)
    expected = fixture.read_bytes()
    handler = functools.partial(Handler, directory=str(fixture.parent))
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        url = f"http://127.0.0.1:{server.server_port}/{fixture.name}"
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            # Check our own bound socket and fixture content before starting the command.
            with urlopen(url, timeout=5) as response:
                if response.read() != expected:
                    raise RuntimeError("HTTP fixture content mismatch")
            env = dict(os.environ, **{args.env: url})
            command = [arg.replace("{url}", url) for arg in command]
            for attempt in range(args.attempts):
                # Retried commands are small probes; keep failed attempts off SLT stdout.
                with subprocess.Popen(command, env=env, stdout=subprocess.PIPE if args.attempts > 1 else None) as child:
                    try:
                        output, _ = child.communicate()
                    except BaseException:
                        child.terminate()
                        try:
                            child.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            child.kill()
                            child.wait()
                        raise
                if child.returncode == 0:
                    if output:
                        os.write(1, output)
                    return 0
                if attempt + 1 < args.attempts:
                    time.sleep(args.backoff)
            return child.returncode if child.returncode > 0 else 128 - child.returncode
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    def terminate(signum, _frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, terminate)
    raise SystemExit(main())
