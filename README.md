# dd

`dd` runs JavaScript and WebAssembly workers on a single machine. Public requests reach workers by hostname, and workers call each other through service bindings. KV, the Cache API, and keyed memory transactions keep state in local Turso storage.

JavaScript workers expose a `fetch(request, env, ctx)` handler. [Scriptw](https://github.com/mewhhaha/scriptw) compiles the JavaScript to WebAssembly, [wtime](https://github.com/mewhhaha/wtime) runs it, and Rust backs Web APIs such as `fetch`, `URL`, and Web Crypto. Workers can hibernate while waiting for I/O. A JavaScript worker holding a live Wasm memory buffer stays resident. Pure Wasm workers run directly on wtime.

## Run it locally

From the repository root, start the server in one terminal.

```sh
export DD_PRIVATE_TOKEN=local-dev
cargo run -p dd_server --bin dd_server -- \
  --bind-public-addr 127.0.0.1:8080 --bind-private-addr 127.0.0.1:8081
```

In a second terminal, deploy the example and make a request.

```sh
export DD_PRIVATE_TOKEN=local-dev
cargo run -p cli -- deploy hello examples/hello.js --public
curl -H 'Host: hello.example.com' http://127.0.0.1:8080/
# hello from worker
```

For a pure Wasm worker, pass its compiled module to the same command, e.g. `cargo run -p cli -- deploy hello worker.wasm --public`. A deploy config also accepts a `.wasm` entrypoint.

See the [worker examples](examples/), [architecture](docs/architecture.md), [Vite and Vitest guide](docs/development.md#vite-and-vitest-worker-development), and [Fly deployment guide](deploy/fly/README.md). Web API coverage is partial and tracked with [Web Platform Tests](docs/development.md#web-platform-tests).

## Benchmarks

Eight rotated rounds of the same JavaScript worker on an AMD Ryzen 7 7800X3D (`taskset -c 4-7`, `dist` profile, default settings), comparing `dd` against `workerd 2026-11-27`. First request is timed after deployment and TCP readiness on a fresh connection; idle PSS covers the server process tree 250 ms after the last connection closes.

![dd vs workerd benchmark. Warm /text median is 40.8 µs for dd vs 54.7 µs for workerd (1.34x faster, -63% server CPU, -35% p95, +36% req/s), /json median is 53.1 vs 62.6 µs (-15%, -43% server CPU, -15% p95, +18% req/s), first text request is 0.44 vs 0.58 ms (-24%), idle PSS is 23.0 vs 70.0 MiB (-67%), and the all-in-one dist binary is 60.3 vs 149.4 MiB (-60%; runtime-only dist-small is 23.6 MiB, -84%).](benchmarks/worker-http/dd-vs-workerd.svg)

A 3-round rotated scaling and concurrency suite (`taskset -c 4-11`, `dist` profile, default settings) compares `dd` against `workerd 2026-11-27` across 48 distinct workers (`c=8`), `POST /echo` JSON bodies, worker-to-worker service bindings, and 32-client I/O egress against a 15 ms origin:

![dd vs workerd scaling and concurrency benchmark. All 16 pills green: across 48 distinct workers at c=8, dd reaches 20.51k req/s (2.49x RPS vs 8.24k), cuts p50 by 8% (303 vs 329 µs), p95 by 5% (758 vs 800 µs), p99 by 92% (1.05 vs 12.78 ms), idle PSS by 32% (109.8 vs 162.2 MiB; active 153.4 MiB), and OS threads by 10 (7 vs 17); POST /echo sequential hits 58.1 vs 77.6 µs (-25%) and 16.18k vs 11.75k /s (1.38x), and c=8 matches the Python GIL ceiling (16.99k vs 17.25k /s, -2%; 50.7k–75.5k vs 33.6k–38.8k /s on raw sockets); service bindings beat workerd both sequentially (78.9 vs 88.1 µs, -10%, 11.73k vs 10.25k /s) and at c=8 (325 vs 341 µs, -5%, 20.72k vs 20.08k /s); I/O egress c=32 cuts p95 by 35% (25.1 vs 38.7 ms, 1.54x) with +5% RPS (1,813 vs 1,731 /s). After 5s idle, dd hibernates 48 parked workers to 79.9 MiB in RAM (41.4 MiB on disk) vs 162.2 MiB for workerd, waking in ~27–30 ms.](benchmarks/worker-http/scaling-vs-workerd.svg)

[Compact HTTP chart](benchmarks/worker-http/comparison.svg) · [dd baseline-to-current scaling chart](benchmarks/worker-http/scaling.svg) · [Method and measurements](benchmarks/worker-http/)

## Prior art

Cloudflare’s [workerd](https://github.com/cloudflare/workerd) is a reference for the worker and binding model. Deno’s [celld](https://github.com/denoland/celld) explores self-hosted workers with durable state.

[MIT License](LICENSE)
