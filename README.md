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

Six runs of the same JavaScript worker on a Ryzen 7 7800X3D, with one local HTTP request in flight. Lower is better. The first request starts after the server is ready. Idle memory covers the server and its children.

![Worker HTTP benchmark. Median text and JSON latency in microseconds: dd 336 and 380, workerd 69 and 94, celld 91 and 117. The chart also shows p95 latency, first request time and idle memory.](benchmarks/worker-http/comparison.svg)

On dd, a warm request to the Rust health endpoint took 41 µs. Returning a constant string through a worker took 336 µs. Parsing 128 JSON rows and returning their aggregate took 380 µs. Most of the latency was already present on the simple worker route.

Measured November 29, 2026 with dd `102af86` (release), workerd 2026-11-23 and celld v0.6.3 (`dev --no-watch`). [Method, measurements and engine comparisons](benchmarks/worker-http/)

## Prior art

Cloudflare’s [workerd](https://github.com/cloudflare/workerd) is a reference for the worker and binding model. Deno’s [celld](https://github.com/denoland/celld) explores self-hosted workers with durable state.

[MIT License](LICENSE)
