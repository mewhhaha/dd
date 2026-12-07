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

![dd vs workerd benchmark. Warm /text median is 40.4 µs for dd vs 52.3 µs for workerd (1.29x faster, -61% server CPU, -25% p95, +27% req/s), /json median is 53.0 vs 61.0 µs (1.15x faster, -41% server CPU, -8% p95, +14% req/s), first text request is 0.48 vs 0.64 ms (-25%), idle PSS is 26.1 vs 70.6 MiB (-63%), and the all-in-one dist binary is 112.3 vs 149.4 MiB (-25%; runtime-only dist-small is 24.1 MiB, -84%).](benchmarks/worker-http/dd-vs-workerd.svg)

A 3-round rotated scaling and concurrency suite (`taskset -c 4-11`, `dist` profile, default settings) compares `dd` against `workerd 2026-11-27` across 48 distinct workers (`c=8`), `POST /echo` JSON bodies, worker-to-worker service bindings, and 32-client I/O egress against a 15 ms origin:

![dd vs workerd scaling and concurrency benchmark. Across 48 distinct workers at c=8, dd reaches 13.04k req/s (1.42x RPS vs 9.20k) and cuts p99 by 34% (7.89 vs 12.01 ms); POST /echo sequential beats workerd on p50 (66.9 vs 75.1 µs, -11%) and RPS (13.45k vs 12.31k, +9%); I/O egress c=32 beats workerd on p95 (-22%, 30.6 vs 39.4 ms), p99 (-22%, 31.4 vs 40.2 ms), and RPS (1,765 vs 1,724 /s); paired service bindings reach 98.7 µs seq p50 (148.7 vs 152.1 µs p95, -2%) and 18.87k req/s at c=8 (351 vs 342 µs p50); after 5s idle, dd hibernates 48 parked workers to 80.7 MiB in RAM (40.7 MiB on disk) vs 163.2 MiB for workerd, waking in ~24–25 ms.](benchmarks/worker-http/scaling-vs-workerd.svg)

[Compact HTTP chart](benchmarks/worker-http/comparison.svg) · [dd baseline-to-current scaling chart](benchmarks/worker-http/scaling.svg) · [Method and measurements](benchmarks/worker-http/)

## Prior art

Cloudflare’s [workerd](https://github.com/cloudflare/workerd) is a reference for the worker and binding model. Deno’s [celld](https://github.com/denoland/celld) explores self-hosted workers with durable state.

[MIT License](LICENSE)
