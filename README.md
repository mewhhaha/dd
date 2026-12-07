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

![dd vs workerd benchmark. Warm /text median is 43.6 µs for dd vs 59.1 µs for workerd (1.35x faster, -62% server CPU, -27% p95, +32% req/s), /json median is 55.3 vs 69.9 µs (1.26x faster, -46% server CPU, -21% p95, +32% req/s), first text request is 0.45 vs 0.66 ms (-32%), idle PSS is 23.0 vs 68.1 MiB (-66%), and the all-in-one dist binary is 60.1 vs 149.4 MiB (-60%; runtime-only dist-small is 23.6 MiB, -84%).](benchmarks/worker-http/dd-vs-workerd.svg)

A 3-round rotated scaling and concurrency suite (`taskset -c 4-11`, `dist` profile, default settings) compares `dd` against `workerd 2026-11-27` across 48 distinct workers (`c=8`), `POST /echo` JSON bodies, worker-to-worker service bindings, and 32-client I/O egress against a 15 ms origin:

![dd vs workerd scaling and concurrency benchmark. Across 48 distinct workers at c=8, dd reaches 13.85k req/s (1.75x RPS vs 7.90k) and cuts p99 by 72% (1.83 vs 6.53 ms); POST /echo sequential beats workerd on p50 (74.5 vs 87.0 µs, -14%), p95 (135.3 vs 142.8 µs, -5%), and RPS (11.85k vs 10.41k, +14%); sequential service bindings beat workerd on p50 (81.8 vs 97.4 µs, -16%), p95 (147.2 vs 164.0 µs, -10%), and RPS (10.72k vs 9.17k, +17%); I/O egress c=32 cuts p95 by 20% (26.9 vs 33.5 ms); 48-worker resident PSS is 233 MiB idle (262 MiB active) with CoW leaf-snapshot sharing, and after 5s idle dd hibernates 48 parked workers to 79.9 MiB in RAM (41.4 MiB on disk) vs 162.2 MiB for workerd, waking in ~27–30 ms.](benchmarks/worker-http/scaling-vs-workerd.svg)

[Compact HTTP chart](benchmarks/worker-http/comparison.svg) · [dd baseline-to-current scaling chart](benchmarks/worker-http/scaling.svg) · [Method and measurements](benchmarks/worker-http/)

## Prior art

Cloudflare’s [workerd](https://github.com/cloudflare/workerd) is a reference for the worker and binding model. Deno’s [celld](https://github.com/denoland/celld) explores self-hosted workers with durable state.

[MIT License](LICENSE)
