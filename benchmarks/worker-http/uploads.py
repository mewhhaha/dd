"""Compare buffered uploads on two native dd servers on Linux.

Run from the repo root after building both servers and out/dd.
    python3 benchmarks/worker-http/uploads.py out/dd-before out/dd_server --rounds 6

Each JSON line reports the first request for that case, then mean and
median wall and server CPU times after two warmups. Peak RSS is the
server's cumulative high-water mark since launch.
"""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import random
import secrets
import statistics
import subprocess
import tempfile
import time

import edge


def upload(clients, size, chunk_size, requests):
    payload = random.Random(42).randbytes(size)
    headers = {"Host": "edge.example.com"}
    method = "POST" if size else "GET"
    body = payload if size else None
    if chunk_size:
        # Encode once so the benchmark includes network transport, but no
        # Python chunk formatting or per-chunk user-space sends.
        headers["Transfer-Encoding"] = "chunked"
        chunks = [payload[i:i + chunk_size] for i in range(0, size, chunk_size)]
        body = b"".join(f"{len(chunk):x}\r\n".encode() + chunk + b"\r\n" for chunk in chunks)
        body += b"0\r\n\r\n"

    order = list(clients)
    times = {name: [] for name in order}
    cpu = {name: [] for name in order}
    for i in range(requests + 2):
        for name in order:
            client, pid = clients[name]
            clock = (~pid << 3) | 2  # Linux server process CPU, all threads
            cpu_start = time.clock_gettime_ns(clock)
            start = time.perf_counter_ns()
            client.request(method, "/", body, headers)
            reply = client.getresponse()
            data = reply.read()
            if reply.status != 200 or data != payload:
                raise ValueError(f"{name}, {size} bytes, chunk {chunk_size}, HTTP {reply.status}: {data[:120]!r}")
            times[name].append(time.perf_counter_ns() - start)
            cpu[name].append(time.clock_gettime_ns(clock) - cpu_start)
        order.reverse()

    for name, (_, pid) in clients.items():
        status = Path(f"/proc/{pid}/status").read_text().splitlines()
        peak = next(int(line.split()[1]) for line in status if line.startswith("VmHWM:"))
        warm, server_cpu = times[name][2:], cpu[name][2:]
        yield dict(build=name, method=method, size=size, chunk=chunk_size, requests=requests,
                   first_us=times[name][0] / 1000, peak_kib=peak,
                   mean_us=statistics.fmean(warm) / 1000, p50_us=statistics.median(warm) / 1000,
                   cpu_us=statistics.fmean(server_cpu) / 1000, p50_cpu_us=statistics.median(server_cpu) / 1000)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("--rounds", default=3, type=int)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    env = {k: v for k, v in os.environ.items() if not k.startswith("DD_")}
    env["DD_PRIVATE_TOKEN"] = secrets.token_hex(24)
    mib = 1 << 20
    cases = [(1024, 1024, 200), (0, 0, 200), (mib, 0, 32), (mib, 16384, 32), (mib, 256, 32),
             (4 * mib, 4096, 10), (4 * mib, 256, 10), (8 * mib, 16384, 8), (8 * mib, 256, 8)]
    binaries = {"before": args.before, "after": args.after}
    order = list(binaries)
    for i in range(args.rounds):
        with ExitStack() as stack:
            clients = {}
            for name in order:
                tmp = stack.enter_context(tempfile.TemporaryDirectory(dir="out"))
                server = edge.server(tmp, env, binary=binaries[name])
                client, private, pid, _ = stack.enter_context(server)
                clients[name] = client, pid
                worker = Path(tmp) / "echo.js"
                worker.write_text("export default {async fetch(r) { return new Response(await r.arrayBuffer()); }}")
                subprocess.run([Path("out/dd").resolve(), "--server", f"http://127.0.0.1:{private}",
                                "deploy", "edge", worker.resolve(), "--public"], check=True,
                               env=env, cwd=tmp, stdout=subprocess.DEVNULL, timeout=60)
            for case in cases:
                for row in upload(clients, *case):
                    print(json.dumps(dict(server=str(binaries[row["build"]]), round=i + 1, **row)), flush=True)
        order.reverse()


if __name__ == "__main__":
    main()
