"""Measure checked HTTP responses from two native Scriptw preview builds."""

import argparse
from contextlib import closing, contextmanager
import html
import http.client
import json
import os
from pathlib import Path
import secrets
from statistics import median
import subprocess
import tempfile
import time

from e2e import ROOT, free_port, http_req, run_cli


WORKER = """
function escape(t) {
  return t.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;")
          .replaceAll('"', "&quot;").replaceAll("'", "&#39;");
}
export default {async fetch(req) {
  const t = await req.text();
  return new Response(escape(t), {headers:{"content-type":"text/html"}});
}};
"""


@contextmanager
def worker(server, cli):
    with tempfile.TemporaryDirectory() as tmp:
        token = secrets.token_hex(24)
        public, private = free_port(), free_port()
        while private == public:
            private = free_port()
        env = dict(os.environ, DD_PRIVATE_TOKEN=token, PUBLIC_BASE_DOMAIN="example.com",
                   DD_SCRIPTW_NATIVE="required", DD_SCRIPTW_MEMO="0", DD_SCRIPTW_THREADS="1")
        proc = subprocess.Popen([
            server.resolve(), "--bind-public-addr", f"127.0.0.1:{public}",
            "--bind-private-addr", f"127.0.0.1:{private}", "--data-dir", str(Path(tmp) / "data")
        ], cwd=tmp, env=env, stdout=subprocess.DEVNULL)
        try:
            deadline = time.monotonic() + 15
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    if http_req(private, "GET", "/readyz")[0] == 200:
                        break
                except OSError:
                    pass
                time.sleep(0.05)
            else:
                raise RuntimeError(f"Could not start {server}")
            source = Path(tmp) / "escape.js"
            source.write_text(WORKER)
            run_cli(str(cli.resolve()), f"http://127.0.0.1:{private}", token,
                    ["deploy", "escape", str(source), "--public", "--scriptw"])
            with closing(http.client.HTTPConnection("127.0.0.1", public, timeout=30)) as conn:
                yield conn
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def measure(conn, body, expected):
    start = time.perf_counter_ns()
    conn.request("POST", "/", body, {"Host": "escape.example.com", "Content-Type": "text/plain"})
    response = conn.getresponse()
    content = response.read()
    elapsed = (time.perf_counter_ns() - start) / 1e6
    if response.status != 200 or content != expected:
        raise ValueError(f"Unexpected HTTP {response.status} for {len(body)} bytes, got {content[:100]!r}")
    return elapsed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous", type=Path, required=True, help="Older dd_server_scriptw binary")
    parser.add_argument("--current", type=Path, default=ROOT / "out/dd_server_scriptw")
    parser.add_argument("--cli", type=Path, default=ROOT / "out/dd")
    args = parser.parse_args()
    rich = 'Green tea 茶 & "cake" <b>ok</b> '
    inputs = ["Ada & Zoë", rich * 50, rich * 500, "Green tea and Cake " * 1500, rich * 1000]
    with worker(args.previous, args.cli) as before, worker(args.current, args.cli) as after:
        for text in inputs:
            cases = [(s.encode(), html.escape(s).replace("&#x27;", "&#39;").encode())
                     for s in (text + str(i) for i in range(3))]
            samples = [[], []]
            for conn in [before, after]:
                for case in cases:
                    measure(conn, *case)
            for i in range(8):
                for j in [i % 2, 1 - i % 2]:
                    for case in cases * 4:
                        samples[j].append(measure((before, after)[j], *case))
            old, new = map(median, samples)
            print(json.dumps(dict(input_bytes=len(cases[0][0]), responses_per_build=len(samples[0]),
                                  previous_ms=old, current_ms=new, speedup=old / new)), flush=True)


if __name__ == "__main__":
    main()
