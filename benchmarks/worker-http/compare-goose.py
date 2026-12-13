"""Compare release dd and Goose Scriptw with verified, warm HTTP requests."""
import argparse
from contextlib import closing, contextmanager, ExitStack
import http.client
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import statistics
import subprocess
import tempfile
import time

from run import EXPECTED, WORKER, port


@contextmanager
def serve(server, cli, scriptw, directory, connections):
    public, private = port(), port()
    while private == public:
        private = port()
    env = dict(os.environ, DD_PRIVATE_TOKEN=secrets.token_hex(24),
               DD_STORAGE_SYNC="full", PUBLIC_BASE_DOMAIN="example.com")
    with tempfile.TemporaryDirectory(dir=directory) as work, tempfile.TemporaryFile() as log:
        env.pop("DD_DATA_DIR", None)
        proc = subprocess.Popen(
            [server.resolve(), "--bind-public-addr", f"127.0.0.1:{public}",
             "--bind-private-addr", f"127.0.0.1:{private}"],
            env=env, cwd=work, stdout=log, stderr=log,
        )
        try:
            deadline = time.monotonic() + 60
            while True:
                try:
                    with socket.create_connection(("127.0.0.1", private), timeout=1):
                        break
                except OSError:
                    if proc.poll() is not None or time.monotonic() > deadline:
                        raise
                    time.sleep(0.05)
            for name, file in [("hello", WORKER), ("store", WORKER.with_name("kv.js"))]:
                shutil.copy(file, work)
                cmd = [cli.resolve(), "--server", f"http://127.0.0.1:{private}",
                       "deploy", name, file.name, "--public"]
                if name == "store":
                    cmd.extend(["--kv-binding", "STORE"])
                if scriptw:
                    cmd.append("--scriptw")
                subprocess.run(cmd, check=True, timeout=60, cwd=work, env=env,
                               stdout=log, stderr=log)
            with ExitStack() as stack:
                clients = [stack.enter_context(closing(http.client.HTTPConnection(
                    "127.0.0.1", public, timeout=30))) for _ in range(connections)]
                # Linux process CPU clock includes the server's runtime threads.
                yield clients, ((~proc.pid << 3) | 2)
        except Exception:
            log.seek(0)
            print(log.read().decode(errors="replace")[-2000:])
            raise
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def request(clients, path, expected, count=1):
    """Keep up to one request outstanding per connection, in rotation."""
    host = "hello" if path in EXPECTED else "store"
    headers = {"Host": host + ".example.com"}
    width = min(count, len(clients))
    for i in range(width):
        clients[i].request("GET", path, headers=headers)
    for i in range(count):
        conn = clients[i % width]
        response = conn.getresponse()
        body = response.read()
        if response.status != 200 or body != expected:
            raise ValueError(f"{path} returned {response.status}, {body[:160]!r}")
        if i + width < count:
            conn.request("GET", path, headers=headers)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-server", required=True, type=Path)
    parser.add_argument("--baseline-cli", required=True, type=Path)
    parser.add_argument("--server", type=Path, default=Path("out/dd_server"))
    parser.add_argument("--cli", type=Path, default=Path("out/dd"))
    parser.add_argument("--previous-goose", type=Path)
    parser.add_argument("--directory", type=Path, help="parent directory for fresh Turso databases")
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--requests", type=int, default=400)
    parser.add_argument("--writes", type=int, default=60)
    parser.add_argument("--connections", type=int, default=1)
    args = parser.parse_args()
    if min(args.rounds, args.requests, args.writes, args.connections) < 1:
        parser.error("counts must be positive")
    builds = [("release", args.baseline_server, args.baseline_cli, False),
              ("goose", args.server, args.cli, True)]
    if args.previous_goose:
        builds.append(("previous", args.previous_goose, args.cli, True))
    with ExitStack() as stack:
        servers = [(name, *stack.enter_context(serve(server, cli, scriptw, args.directory, args.connections)))
                   for name, server, cli, scriptw in builds]
        for route in [*EXPECTED, "/read", "/write"]:
            n = args.writes if route == "/write" else args.requests
            samples = {name: [] for name, *_ in servers}
            for _, conn, _ in servers:
                request(conn, "/a", b"a" * 32)
                request(conn, route if route != "/write" else "/a",
                        EXPECTED.get(route, b"a" * 32), min(n, max(30, args.connections)))
            for i in range(args.rounds):
                offset = i % len(servers)
                for name, conn, cpu in servers[offset:] + servers[:offset]:
                    path = ("/b" if i % 2 == 0 else "/a") if route == "/write" else route
                    body = EXPECTED.get(path, (b"b" if path == "/b" else b"a") * 32)
                    tick = time.clock_gettime_ns(cpu)
                    start = time.perf_counter_ns()
                    request(conn, path, body, n)
                    elapsed = time.perf_counter_ns() - start
                    used = time.clock_gettime_ns(cpu) - tick
                    if route == "/write":
                        request(conn, "/read", body)
                    samples[name].append((n * 1e9 / elapsed, used / n / 1000))
            for name, values in samples.items():
                rates, costs = zip(*values)
                print(json.dumps(dict(route=route, build=name, connections=args.connections,
                                      rps=round(statistics.median(rates)),
                                      cpu_us=round(statistics.median(costs), 2),
                                      rounds_rps=[round(v) for v in rates])), flush=True)


if __name__ == "__main__":
    main()
