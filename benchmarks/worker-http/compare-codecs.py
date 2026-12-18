"""Interleave checked 64 KiB responses on the two release servers (Linux)."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import http.client
import json
import os
from pathlib import Path
import secrets
import statistics
import subprocess
import sys
import tempfile
import time

import edge

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tests"))
from e2e import decode_variant

# A mixed HTML body with repeated tags and changing values.
BLOCK = "".join(f'<p class="product" id="{i}">Product number {i} costs {3*i} cents</p>\n'
                for i in range(160))[:8192]
EXPECTED = BLOCK.encode() * 8
WORKER = """
const text = BLOCK;
export default { fetch(request) {
  const headers = {"Content-Type": "text/html", "Cache-Control": "public, max-age=300"};
  if (request.url.endsWith("/buffer")) return new Response(text.repeat(8), {headers});
  const tag = request.headers.get("X-Stream") || "";
  const data = new TextEncoder().encode(tag + text);
  return new Response(new ReadableStream({start(c) {
    for (let i=0; i<8; i++) c.enqueue(data);
    c.close();
  }}), {headers: {"Content-Type": "text/html", "Cache-Control": "no-store"}});
}};
""".replace("BLOCK", json.dumps(BLOCK))


def launch(stack, binary, env):
    work = Path(stack.enter_context(tempfile.TemporaryDirectory(dir="out")))
    source = work / "codec.js"
    source.write_text(WORKER)
    client, private, pid, _ = stack.enter_context(edge.server(work, env, binary=binary))
    for name, options in [("buffer", ["--cache"]), ("stream", [])]:
        subprocess.run(["out/dd", "--server", f"http://127.0.0.1:{private}", "deploy", name,
                        source, "--public", *options], env=env, check=True, stdout=subprocess.DEVNULL)
    return client, (~pid << 3) | 2


def request(client, clock, path, coding, tag=""):
    headers = {"Host": path[1:] + ".example.com", "Accept-Encoding": coding + ", identity;q=0"}
    if tag:
        headers["X-Stream"] = tag
    start = time.clock_gettime_ns(clock)
    client.request("GET", path, headers=headers)
    response = client.getresponse()
    data = response.read()
    cpu_ms = (time.clock_gettime_ns(clock) - start) / 1e6
    assert response.status == 200 and response.getheader("Content-Encoding") == coding, (path, coding, data[:100])
    assert response.chunked == (path == "/stream"), (path, coding, response.getheaders())
    expected = (tag.encode() + BLOCK.encode()) * 8 if tag else EXPECTED
    assert decode_variant(coding, data, len(expected)) == expected
    return cpu_ms, len(data)


def check_streams(server):
    client, clock = server

    def stream(i):
        with closing(http.client.HTTPConnection(client.host, client.port, timeout=30)) as connection:
            request(connection, clock, "/stream", ("gzip", "deflate", "br", "zstd")[i % 4], f"stream-{i}:")

    # Cycle through the same eight fetch slots with different contents.
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(stream, range(32)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--requests", type=int, default=30)
    parser.add_argument("--native", type=Path, default=Path("out/dd_server"))
    parser.add_argument("--goose", type=Path, default=Path("out/dd_server_codecs"))
    args = parser.parse_args()
    if args.requests < 1 or not __debug__:
        parser.error("Use a positive request count and enable Python assertions")
    env = {k: v for k, v in os.environ.items() if not k.startswith("DD_")}
    env["DD_PRIVATE_TOKEN"] = secrets.token_hex(24)
    with ExitStack() as stack:
        servers = {name: launch(stack, binary, env) for name, binary in
                   [("native", args.native), ("goose", args.goose)]}
        results = {}
        for path in ("/buffer", "/stream"):
            for coding in ("gzip", "deflate", "br", "zstd"):
                runs = {name: [] for name in servers}
                for i in range(-4, args.requests):
                    for name in list(servers)[::1 if i % 2 else -1]:
                        sample = request(*servers[name], path, coding)
                        if i >= 0:
                            runs[name].append(sample)
                results[f"{path} {coding}"] = {
                    name: dict(cpu_ms=statistics.mean(cpu for cpu, _ in rows),
                               bytes=statistics.mean(n for _, n in rows))
                    for name, rows in runs.items()}
        for server in servers.values():
            check_streams(server)
        print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
