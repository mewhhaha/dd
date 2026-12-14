"""Compare release dd and Goose with verified, warm HTTP requests."""
import argparse
from contextlib import closing, contextmanager, ExitStack
import http.client
import itertools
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
def serve(server, cli, scriptw, directory, connections, distinct=False):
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
            store = WORKER.with_name("kv-shards.js" if distinct else "kv.js")
            for name, file in [("hello", WORKER), ("store", store)]:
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


# Separate shards for worker store, binding STORE.
KEYS = ("0", "1", "2", "3", "5", "6", "7", "8")


def request(clients, path, expected, count=1, *, distinct=False, sequence=None):
    """Keep up to one request outstanding per connection, in rotation."""
    host = "hello" if path in EXPECTED else "store"
    headers = {"Host": host + ".example.com"}
    width = min(count, len(clients))

    def send(i):
        if sequence is not None:
            headers["X-Request-ID"] = str(next(sequence))
        if distinct:
            headers["X-Key"] = KEYS[i]
        clients[i].request("GET", path, headers=headers)

    for i in range(width):
        send(i)
    for i in range(count):
        conn = clients[i % width]
        response = conn.getresponse()
        body = response.read()
        if response.status != 200 or body != expected:
            raise ValueError(f"{path} returned {response.status}, {body[:160]!r}")
        if i + width < count:
            send(i % width)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-server", required=True, type=Path)
    parser.add_argument("--baseline-cli", required=True, type=Path)
    parser.add_argument("--server", type=Path, default=Path("out/dd_server"))
    parser.add_argument("--cli", type=Path, default=Path("out/dd"))
    parser.add_argument("--previous-goose", type=Path)
    parser.add_argument("--default-runtime", action="store_true", help="use ordinary JavaScript on both builds")
    parser.add_argument("--pause-ms", type=float, default=0,
                        help="pause between individual requests and report latency instead of throughput")
    parser.add_argument("--directory", type=Path, help="parent directory for fresh databases")
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--requests", type=int, default=400)
    parser.add_argument("--writes", type=int, default=60)
    parser.add_argument("--connections", type=int, default=1)
    parser.add_argument("--unique-requests", action="store_true",
                        help="send a unique header on every request to measure result reuse misses")
    parser.add_argument("--distinct-keys", action="store_true",
                        help="run KV routes with one key on a separate Goose shard per connection")
    args = parser.parse_args()
    if args.pause_ms < 0 or (args.pause_ms and args.connections != 1):
        parser.error("paced measurements require one connection and a positive pause")
    if args.distinct_keys and (args.connections > len(KEYS) or args.writes < args.connections):
        parser.error("distinct keys require at most eight connections and at least one write per connection")
    if min(args.rounds, args.requests, args.writes, args.connections) < 1:
        parser.error("counts must be positive")
    builds = [("release", args.baseline_server, args.baseline_cli, False),
              ("goose", args.server, args.cli, not args.default_runtime)]
    if args.previous_goose:
        builds.append(("previous", args.previous_goose, args.cli, not args.default_runtime))

    def run(name, clients, path, expected, count):
        request(clients, path, expected, count, distinct=args.distinct_keys,
                sequence=sequences[name])

    with ExitStack() as stack:
        servers = [(name, *stack.enter_context(serve(server, cli, scriptw, args.directory, args.connections, args.distinct_keys)))
                   for name, server, cli, scriptw in builds]
        sequences = {name: itertools.count() if args.unique_requests else None
                     for name, _, _ in servers}
        keys = args.connections if args.distinct_keys else 1
        routes = ["/read", "/write"] if args.distinct_keys else [*EXPECTED, "/read", "/write"]
        for route in routes:
            n = args.writes if route == "/write" else args.requests
            samples = {name: [] for name, *_ in servers}
            durations = {name: [] for name, *_ in servers}
            for name, conn, _ in servers:
                run(name, conn, "/a", b"a" * 32, keys)
                run(name, conn, route if route != "/write" else "/a",
                        EXPECTED.get(route, b"a" * 32), min(n, max(30, args.connections)))
            for i in range(args.rounds):
                offset = i % len(servers)
                for name, conn, cpu in servers[offset:] + servers[:offset]:
                    path = ("/b" if i % 2 == 0 else "/a") if route == "/write" else route
                    body = EXPECTED.get(path, (b"b" if path == "/b" else b"a") * 32)
                    tick = time.clock_gettime_ns(cpu)
                    start = time.perf_counter_ns()
                    if args.pause_ms:
                        for _ in range(n):
                            time.sleep(args.pause_ms / 1000)
                            sent = time.perf_counter_ns()
                            run(name, conn, path, body, 1)
                            durations[name].append((time.perf_counter_ns() - sent) / 1000)
                    else:
                        run(name, conn, path, body, n)
                    elapsed = time.perf_counter_ns() - start
                    used = time.clock_gettime_ns(cpu) - tick
                    if route == "/write":
                        run(name, conn, "/read", body, keys)
                    samples[name].append((n * 1e9 / elapsed, used / n / 1000))
            for name, values in samples.items():
                rates, costs = zip(*values)
                if args.pause_ms:
                    times = sorted(durations[name])
                    print(json.dumps(dict(route=route, build=name, count=len(times),
                                          median_us=round(statistics.median(times), 2),
                                          p99_us=round(times[(99 * len(times) - 1) // 100], 2),
                                          cpu_us=round(statistics.median(costs), 2))), flush=True)
                    continue
                print(json.dumps(dict(route=route, build=name, connections=args.connections,
                                      unique_requests=args.unique_requests, keys=0 if route in EXPECTED else keys,
                                      rps=round(statistics.median(rates)),
                                      cpu_us=round(statistics.median(costs), 2),
                                      rounds_rps=[round(v) for v in rates])), flush=True)


if __name__ == "__main__":
    main()
