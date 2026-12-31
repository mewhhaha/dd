# dd

**Run workers as WebAssembly on a single server you control.** Scriptw compiles worker JavaScript to Wasm at deployment. On Linux x86-64, wtime compiles that Wasm to native code ahead of time. Deploy a `fetch` handler and give it a hostname. One `dd_server` process handles HTTP, WebSockets and durable storage in SQLite.

[Quickstart](#quickstart) · [Examples](examples/) · [Benchmarks](#benchmarks) · [Runtime settings](docs/runtime.md) · [Development](docs/development.md)

## Quickstart

On Ubuntu 24.04 or Debian Trixie, install the build dependencies and compile the server and CLI. The first build downloads and verifies the pinned toolchains and compiler sources.

```sh
sudo apt-get install build-essential python3 clang curl git pkg-config libsqlite3-dev libbrotli-dev libzstd-dev zlib1g-dev libcurl4-openssl-dev libssl-dev ca-certificates
./build.sh server cli
```

<details>
<summary>Toolchain requirements for other systems</summary>

Install Python 3, Git, Clang, `pkg-config`, SQLite 3.35+, libcurl 7.85+, OpenSSL 3+, Brotli, Zstandard 1.4+ and zlib development files. On Linux x86-64, the pinned `goosew` needs glibc 2.38 or newer. The pinned `wtime-aot` is statically linked.

</details>

Start the server with both listeners on loopback. The public listener serves workers on port 8080. The CLI uses the private listener on port 8081.

```sh
export DD_PRIVATE_TOKEN=local-dev
./out/dd_server --bind-public-addr 127.0.0.1:8080 --bind-private-addr 127.0.0.1:8081
```

In a second terminal, deploy [hello.js](examples/hello.js). The `Host` header selects the worker without a DNS change.

```sh
export DD_PRIVATE_TOKEN=local-dev
./out/dd deploy hello examples/hello.js --public
curl -H 'Host: hello.example.com' http://127.0.0.1:8080/
# hello from worker
```

### Try a durable counter

Deploy the [Memory example](examples/memory.js) and run the request twice. On a fresh database the counter advances from 1 to 2. Restart the server with the same data directory and the next request returns 3.

```sh
./out/dd deploy counter examples/memory.js --public --memory-binding USER_MEMORY
curl -X POST -H 'Host: counter.example.com' 'http://127.0.0.1:8080/inc?user=ada'
```

## Workers and storage

- Use [KV](examples/wait-until-kv.js) for lookups, [Memory](examples/memory.js) for atomic updates and [WebSockets](examples/chat-worker/) for live rooms. Service bindings let workers call each other.
- Workers support ES modules, outbound fetch and the Cache API. To allow outbound requests to a host, add `--egress-allow-host api.example.com` at deployment.
- Deploy a WebAssembly worker with `./out/dd deploy hello worker.wasm --public`. [JavaScript entries and their private modules](docs/runtime.md#run-a-javascript-worker-with-scriptw) compile automatically. Vite keeps browser JavaScript in the public asset directory.
- For local development, see the [Vite and Vitest guide](docs/development.md#vite-and-vitest-worker-development). For production, see [deployment settings, resource limits and maintenance](docs/runtime.md).

## Benchmarks

On **December 31, 2026**, we compared [dd `bc429952`](https://github.com/mewhhaha/dd/commit/bc429952e6b2b9cdc25faef7f6e85107043f334f) with [Cloudflare’s workerd](https://github.com/cloudflare/workerd) 2026-12-27. Both servers ran the same worker bundles and shared four CPUs with the client on a cloud VM.

**dd starts 2.3 to 4.1 times faster and uses 2.3 to 4.2 times less memory on all nine workloads.** Under load it answers 2.4 to 15 times more requests on the edge workloads and 1.6 times more on Solid. workerd answers 1.2 to 1.6 times more on the three React routes.

### Many small sites

One host serves 24 shops and 8 social sites. Popular sites get most requests, and each server keeps eight of the 32 loaded, so about every second request has to start a worker. The requests browse, search, fill carts, check out, read feeds, like, comment and publish.

| | dd | workerd | |
| --- | ---: | ---: | ---: |
| Requests per second, 16 connections | 2,210 | 277 | 8.0x |
| Median latency, one connection | 0.85 ms | 5.72 ms | 6.7x |
| p95 latency, one connection | 2.13 ms | 7.87 ms | 3.7x |
| CPU per request | 0.86 ms | 4.06 ms | 4.7x |

On a site that is already loaded, workerd is faster at three of the twelve operations: publishing a post (1.1 ms against 5.0 ms), checking out and reading a feed. Publishing writes ten objects, and dd syncs each write to disk before the worker continues. [How this load works](benchmarks/worker-http/README.md#many-small-sites).

### Requests per second

Sixteen connections without a pause. Median of three rounds.

| Workload | dd | workerd | |
| --- | ---: | ---: | ---: |
| URL routing | 109,652 | 28,792 | 3.8x |
| JSON filter | 100,896 | 25,382 | 4.0x |
| Hot KV read | 94,499 | 6,324 | 14.9x |
| Durable counter | 15,596 | 3,085 | 5.1x |
| Hono cart | 4,082 | 1,701 | 2.4x |
| Solid 2.0 SSR | 2,619 | 1,669 | 1.6x |
| React Router | 380 | 588 | 0.6x |
| RSC document | 170 | 269 | 0.6x |
| RSC Flight payload | 615 | 736 | 0.8x |

### Start, latency and memory

Each bar shows the median of **20 paired rounds**. Lower is better. Cold start runs from process launch through the first complete response after deployment. Memory is the proportional set size (PSS) of the server and its child processes, sampled 250 ms after disconnect. dd was lower in all 180 pairs on both.

Warm latency is the median of 60 requests per round on one connection, with a 3 ms pause before each. Waking an idle CPU takes most of the time on the small workloads, so both servers look alike there.

![Cold start in milliseconds, dd vs workerd. URL routing 6.9 vs 28.1. JSON filter 7.1 vs 27.6. Hot KV read 7.4 vs 29.1. Durable counter 8.7 vs 30.3. Hono cart 17.3 vs 40.6.](benchmarks/worker-http/charts/edge-cold.svg)

![Warm latency in microseconds, dd vs workerd. URL routing 415 vs 425. JSON filter 382 vs 423. Hot KV read 444 vs 667. Durable counter 1,115 vs 1,093. Hono cart 1,760 vs 3,217.](benchmarks/worker-http/charts/edge-warm.svg)

![Server memory in MiB, dd vs workerd. URL routing 13.8 vs 54.4. JSON filter 13.9 vs 58.8. Hot KV read 14.2 vs 60.1. Durable counter 15.0 vs 60.1. Hono cart 20.9 vs 66.6.](benchmarks/worker-http/charts/edge-memory.svg)

![Cold start in milliseconds, dd vs workerd. Solid 2.0 SSR 19.5 vs 44.2. React Router 25.8 vs 64.0. RSC document 34.0 vs 81.3. RSC Flight payload 26.0 vs 62.6.](benchmarks/worker-http/charts/framework-cold.svg)

![Warm latency in milliseconds, dd vs workerd. Solid 2.0 SSR 2.84 vs 3.33. React Router 7.01 vs 4.56. RSC document 11.96 vs 6.35. RSC Flight payload 5.51 vs 4.26.](benchmarks/worker-http/charts/framework-warm.svg)

![Server memory in MiB, dd vs workerd. Solid 2.0 SSR 23.9 vs 69.4. React Router 33.5 vs 87.1. RSC document 39.9 vs 110.7. RSC Flight payload 36.4 vs 84.0.](benchmarks/worker-http/charts/framework-memory.svg)

These local HTTP measurements exclude TLS, internet latency and browser rendering. See the [benchmark report](benchmarks/worker-http/README.md#scriptw-aot) for the raw rounds and reproduction commands.

## Architecture

`dd` is written in [Goose](https://github.com/mewhhaha/goose-to-wasm). The [server](src/dd_server.goose) routes requests by hostname and exposes a private control API for the [CLI](src/dd_cli.goose). The [development runtime](src/dd_dev_runtime.goose) runs workers locally for Vite and Vitest.

- [Scriptw](src/scriptw/) compiles the worker and its Web APIs into one Wasm module. [wtime](src/dd_wasm.goose) runs the module. Each warm instance has its own memory and globals. No V8 process is required.
- The [storage layer](src/dd_storage.goose) keeps deployments in `control.db`, the Cache API in `cache.db`, and KV and Memory in 32 SQLite shards. KV versions remain monotonic across restarts. Memory can [batch updates to a busy object](benchmarks/worker-http/README.md#concurrent-memory-updates) and acknowledges them after the durable commit.
- The experimental [standalone Goose server](docs/development.md#standalone-goose-server) runs the server and workers through Wasm AOT on Linux x86-64. It requires the provider checkouts and disposable storage.
- The [architecture guide](docs/architecture.md) covers HTTP and WebSocket handling, worker scheduling, durability, and the native libraries used by the Goose runtime.

See [build targets and tests](docs/development.md#build-targets-and-tests) for incremental builds, runtime checks and crash recovery.

## Prior art

Cloudflare’s [workerd](https://github.com/cloudflare/workerd) is a reference for the worker and binding model. Deno’s [celld](https://github.com/denoland/celld) explores self-hosted workers with durable state.

[MIT License](LICENSE) · [Third-Party Notices](NOTICE)
