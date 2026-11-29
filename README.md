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

Local HTTP on a shared Ryzen 7 7800X3D under heavy CPU load. All three served the same JavaScript worker with one request in flight. Warm latency is p50 / p95 in milliseconds.

| Runtime | First text request | Warm text | Warm JSON¹ | Idle server PSS² |
| --- | ---: | ---: | ---: | ---: |
| dd (`7f95467`, release) | 17.68 ms | 0.83 / 5.07 | 1.01 / 3.97 | 214 MiB |
| workerd (2026-11-23) | 4.61 ms | 0.19 / 1.60 | 0.21 / 1.80 | 65 MiB |
| celld (v0.6.3, local dev server) | 49.93 ms | 0.20 / 1.47 | 0.26 / 1.97 | 128 MiB |

¹ Parse 128 rows and return their aggregate. ² Proportional resident memory of the whole server process tree after serving one worker. First requests start after the server is ready. Median of six runs on November 29, 2026, with 500 warm requests per route. [Method and engine revision comparison](benchmarks/worker-http/)

## Prior art

Cloudflare’s [workerd](https://github.com/cloudflare/workerd) is a reference for the worker and binding model. Deno’s [celld](https://github.com/denoland/celld) explores self-hosted workers with durable state.

[MIT License](LICENSE)
