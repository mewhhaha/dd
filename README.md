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

![dd vs workerd benchmark. Warm /text median is 40.7 µs for dd vs 50.9 µs for workerd (1.25x faster, -60% server CPU, -25% p95, +25% req/s), /json median is 50.7 vs 61.6 µs (1.21x faster, -44% server CPU, -11% p95, +20% req/s), first text request is 0.50 vs 0.57 ms (-13%), idle PSS is 23.6 vs 68.7 MiB (-66%), and the all-in-one dist binary is 85.1 vs 149.4 MiB (-43%; runtime-only dist-small is 23.5 MiB, -84%).](benchmarks/worker-http/dd-vs-workerd.svg)

A 3-round rotated scaling and concurrency suite (`taskset -c 4-11`, `dist` profile, default settings) compares `dd` against `workerd 2026-11-27` across 48 distinct workers (`c=8`), `POST /echo` JSON bodies, worker-to-worker service bindings, and 32-client I/O egress against a 15 ms origin:

![dd vs workerd scaling and concurrency benchmark. Across 48 distinct workers at c=8, dd reaches 15.14k req/s (1.56x RPS vs 9.72k) and cuts p99 by 83% (1.56 vs 8.92 ms); POST /echo sequential beats workerd on p50 (59.7 vs 78.4 µs, -24%), p95 (94.0 vs 111.5 µs, -16%), and RPS (15.00k vs 11.87k, +26%); paired service bindings beat workerd on both sequential (72.8 vs 86.3 µs p50, -16%, -22% p95, +21% RPS) and c=8 (308 vs 331 µs p50, -7%, 21.37k vs 20.32k req/s, +5%); I/O egress c=32 beats workerd on p95 (-37%, 25.6 vs 40.9 ms), p99 (-35%, 27.7 vs 42.5 ms), and RPS (+3%, 1,754 vs 1,702 req/s); after 5s idle, dd hibernates 48 parked workers to 97.5 MiB in RAM (41.6 MiB on disk) vs 163.0 MiB for workerd, waking in ~23.6–24.8 ms.](benchmarks/worker-http/scaling-vs-workerd.svg)

[Compact HTTP chart](benchmarks/worker-http/comparison.svg) · [dd baseline-to-current scaling chart](benchmarks/worker-http/scaling.svg) · [Method and measurements](benchmarks/worker-http/)

## Prior art

Cloudflare’s [workerd](https://github.com/cloudflare/workerd) is a reference for the worker and binding model. Deno’s [celld](https://github.com/denoland/celld) explores self-hosted workers with durable state.

[MIT License](LICENSE)
