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

Eight runs of the same JavaScript worker on a Ryzen 7 7800X3D, with one local HTTP request in flight. Lower is better. The first request starts after the server is ready. Idle memory covers the server and its children.

![Worker HTTP benchmark. Median text and JSON latency in microseconds for dd is 41 and 56, for workerd 51 and 66, and for celld 60 and 81. First request is 0.66, 0.55 and 0.67 ms, and idle memory is 26.5, 38.6 and 116.5 MiB.](benchmarks/worker-http/comparison.svg)

The chart uses the December 2, 2026 run of dd `9e76e93` (`dist` profile, default settings; Scriptw `ed39e661`, wtime `2c02abad`), workerd 2026-11-23 and celld v0.6.3 (`dev --no-watch`). Separate runs also measured the runtime-only `dist-small` profile (24 MiB `dd_server` binary + 63 MiB companion assets; 0.54 ms first request, 29.9 MiB idle PSS), multi-client concurrency, and typed HTTP transfers. [dd vs workerd chart](benchmarks/worker-http/dd-vs-workerd.svg) · [Method and measurements](benchmarks/worker-http/)

## Prior art

Cloudflare’s [workerd](https://github.com/cloudflare/workerd) is a reference for the worker and binding model. Deno’s [celld](https://github.com/denoland/celld) explores self-hosted workers with durable state.

[MIT License](LICENSE)
