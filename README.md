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

On **December 31, 2026**, we compared [dd `0ab834f3`](https://github.com/mewhhaha/dd/commit/0ab834f33fe5b4e5b48ad6e63320a4517ee805df) with [Cloudflare’s workerd](https://github.com/cloudflare/workerd) 2026-12-27. Both servers ran the same worker bundles and shared four CPUs with the client on a cloud VM.

**Under load dd answers 2.1 to 3.3 times more requests on five realistic sites, and 7.3 times more when 32 sites start and stop on one server.** It also starts 2.3 to 4.3 times faster on nine small workloads and uses 2.2 to 3.4 times less memory there. Three React pages don’t reach twice workerd’s speed: dd answers 1.4 to 1.7 times more requests on them.

### Realistic sites

Each site is one worker with its own stored data, and its mixture of requests follows what visitors of such a site do. Sixteen connections without a pause, median of three rounds.

| Site | Requests | dd | workerd | |
| --- | --- | ---: | ---: | ---: |
| Shop | browse, search, fill a cart, check out | 15,663 | 4,723 | 3.3x |
| Blog | read Markdown articles, RSS, comment, edit | 15,841 | 5,446 | 2.9x |
| Chat | read channels, send, react, search | 8,917 | 3,580 | 2.5x |
| Social | read feeds and profiles, like, comment, publish | 10,692 | 4,606 | 2.3x |
| Analytics | record page views, dashboard, CSV export | 4,408 | 2,094 | 2.1x |

dd gets there by running JavaScript on several cores, while workerd runs a worker on one. dd needs about as much CPU per request on the shop and 1.2 to 1.7 times more on the others. With one request at a time it is faster on the shop, level on the social site and 1.2 to 1.3 times slower on the other three. It also holds 200 to 390 MiB after this load, workerd about 160 MiB. [All numbers](benchmarks/worker-http/README.md#realistic-sites).

### Many small sites

One host serves 24 shops and 8 social sites. Popular sites get most requests, and each server keeps at most 16 of the 32 loaded, so one in four requests has to start a worker.

| | dd | workerd | |
| --- | ---: | ---: | ---: |
| Requests per second, 16 connections | 3,804 | 518 | 7.3x |
| Median latency, one connection | 0.44 ms | 0.77 ms | 1.7x |
| p95 latency, one connection | 1.48 ms | 6.78 ms | 4.6x |
| CPU per request | 0.51 ms | 2.25 ms | 4.5x |

On a site that is already loaded, workerd is faster at two of the twelve operations: publishing a post (1.0 ms against 2.0 ms) and checking out (1.0 ms against 1.1 ms). Publishing writes ten objects, and dd syncs each write to disk before the worker continues. [How this load works](benchmarks/worker-http/README.md#many-small-sites).

### Requests per second

Sixteen connections without a pause. Median of three rounds.

| Workload | dd | workerd | |
| --- | ---: | ---: | ---: |
| URL routing | 113,917 | 31,149 | 3.7x |
| JSON filter | 115,968 | 25,277 | 4.6x |
| Hot KV read | 100,798 | 7,158 | 14.1x |
| Durable counter | 20,434 | 3,482 | 5.9x |
| Hono cart | 6,306 | 1,860 | 3.4x |
| Solid 2.0 SSR | 5,195 | 1,818 | 2.9x |
| React Router | 877 | 618 | 1.4x |
| RSC document | 394 | 290 | 1.4x |
| RSC Flight payload | 1,236 | 746 | 1.7x |

### Start, latency and memory

Each bar shows the median of **20 paired rounds**. Lower is better. Cold start runs from process launch through the first complete response after deployment. Memory is the proportional set size (PSS) of the server and its child processes, sampled 250 ms after disconnect. dd was lower in all 180 pairs on both.

Warm latency is the median of 60 requests per round on one connection, with a 3 ms pause before each. Waking an idle CPU takes most of the time on the small workloads, so both servers look alike there.

![Cold start in milliseconds, dd vs workerd. URL routing 6.2 vs 26.2. JSON filter 6.2 vs 26.3. Hot KV read 6.8 vs 26.3. Durable counter 8.0 vs 27.1. Hono cart 14.7 vs 37.5.](benchmarks/worker-http/charts/edge-cold.svg)

![Warm latency in microseconds, dd vs workerd. URL routing 336 vs 360. JSON filter 331 vs 360. Hot KV read 353 vs 600. Durable counter 882 vs 984. Hono cart 1,437 vs 3,192.](benchmarks/worker-http/charts/edge-warm.svg)

![Server memory in MiB, dd vs workerd. URL routing 17.5 vs 55.0. JSON filter 17.8 vs 59.5. Hot KV read 17.9 vs 60.6. Durable counter 18.8 vs 60.7. Hono cart 24.4 vs 67.3.](benchmarks/worker-http/charts/edge-memory.svg)

![Cold start in milliseconds, dd vs workerd. Solid 2.0 SSR 18.8 vs 42.9. React Router 22.7 vs 60.4. RSC document 28.0 vs 79.1. RSC Flight payload 20.6 vs 57.7.](benchmarks/worker-http/charts/framework-cold.svg)

![Warm latency in milliseconds, dd vs workerd. Solid 2.0 SSR 2.43 vs 3.27. React Router 5.03 vs 4.41. RSC document 8.19 vs 6.07. RSC Flight payload 4.30 vs 4.07.](benchmarks/worker-http/charts/framework-warm.svg)

![Server memory in MiB, dd vs workerd. Solid 2.0 SSR 27.2 vs 69.9. React Router 38.3 vs 87.3. RSC document 42.8 vs 111.3. RSC Flight payload 39.2 vs 84.5.](benchmarks/worker-http/charts/framework-memory.svg)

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
