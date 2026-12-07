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

![dd vs workerd benchmark. Warm /text median is 40.1 µs for dd vs 52.0 µs for workerd (1.30x faster, -60% server CPU, -33% p95, +31% req/s), /json median is 50.9 vs 61.5 µs (1.21x faster, -43% server CPU, -10% p95, +19% req/s), first text request is 0.53 vs 0.61 ms (-13%), idle PSS is 25.2 vs 68.3 MiB (-63%), and the all-in-one dist binary is 112.4 vs 149.4 MiB (-25%; runtime-only dist-small is 24.1 MiB, -84%).](benchmarks/worker-http/dd-vs-workerd.svg)

A 3-round rotated scaling and concurrency suite (`taskset -c 4-11`, `dist` profile, default settings) compares `dd` against `workerd 2026-11-27` across 48 distinct workers (`c=8`), `POST /echo` JSON bodies, worker-to-worker service bindings, and 32-client I/O egress against a 15 ms origin:

![dd vs workerd scaling and concurrency benchmark. Across 48 distinct workers at c=8, dd reaches 15.20k req/s (1.73x RPS vs 8.79k) and cuts p99 by 89% (1.41 vs 13.13 ms); POST /echo sequential beats workerd on p50 (61.9 vs 79.0 µs, -22%), p95 (93.7 vs 125.1 µs, -25%), and RPS (14.85k vs 11.69k, +27%); paired service bindings beat workerd on both sequential (82.0 vs 86.2 µs p50, -5%, -20% p95, +10% RPS) and c=8 (307 vs 335 µs p50, -8%, 20.73k vs 20.53k req/s); I/O egress c=32 beats workerd on p95 (-16%, 28.7 vs 34.1 ms) and p99 (-13%, 30.1 vs 34.7 ms); after 5s idle, dd hibernates 48 parked workers to 80.9 MiB in RAM (40.7 MiB on disk) vs 162.9 MiB for workerd, waking in ~24.5–25 ms.](benchmarks/worker-http/scaling-vs-workerd.svg)

[Compact HTTP chart](benchmarks/worker-http/comparison.svg) · [dd baseline-to-current scaling chart](benchmarks/worker-http/scaling.svg) · [Method and measurements](benchmarks/worker-http/)

## Prior art

Cloudflare’s [workerd](https://github.com/cloudflare/workerd) is a reference for the worker and binding model. Deno’s [celld](https://github.com/denoland/celld) explores self-hosted workers with durable state.

[MIT License](LICENSE)
