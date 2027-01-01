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

On **January 1, 2027**, we compared [dd `6e6f6f10`](https://github.com/mewhhaha/dd/commit/6e6f6f10fb8ad16279cb380a3b8f7d8359bb7c00) with [Cloudflare’s workerd](https://github.com/cloudflare/workerd) 2026-12-27. Both servers ran the same worker bundles and shared four CPUs with the client on a cloud VM.

**Under load dd answers 2.5 to 3.4 times more requests on five realistic sites, and 7.5 times more when 32 sites start and stop on one server.** It also starts 2.2 to 4.3 times faster on nine small workloads and uses 2.5 to 4.3 times less memory there. Three React pages don’t reach twice workerd’s speed: dd answers 1.3 to 1.6 times more requests on them.

### Realistic sites

Each site is one worker with its own stored data, and its mixture of requests follows what visitors of such a site do. Sixteen connections without a pause, median of three rounds.

| Site | Requests | dd | workerd | |
| --- | --- | ---: | ---: | ---: |
| Shop | browse, search, fill a cart, check out | 18,685 | 5,434 | 3.4x |
| Blog | read Markdown articles, RSS, comment, edit | 16,727 | 6,007 | 2.8x |
| Chat | read channels, send, react, search | 9,927 | 3,880 | 2.6x |
| Social | read feeds and profiles, like, comment, publish | 12,261 | 4,969 | 2.5x |
| Analytics | record page views, dashboard, CSV export | 5,523 | 2,249 | 2.5x |

dd gets there by running JavaScript on several cores, while workerd runs a worker on one. dd needs about as much CPU per request on the shop and 1.2 to 1.5 times more on the others. With one request at a time it is faster on the shop, level on the social site and analytics, 1.2 times slower on the chat and 1.4 times on the blog. After this load it holds 86 to 118 MiB on four of the sites and 217 MiB on analytics, workerd about 160 MiB on each. [All numbers](benchmarks/worker-http/README.md#realistic-sites).

### Many small sites

One host serves 24 shops and 8 social sites. Popular sites get most requests, and each server keeps at most 16 of the 32 loaded, so one in four requests has to start a worker.

| | dd | workerd | |
| --- | ---: | ---: | ---: |
| Requests per second, 16 connections | 3,943 | 527 | 7.5x |
| Median latency, one connection | 0.45 ms | 0.76 ms | 1.7x |
| p95 latency, one connection | 1.35 ms | 6.73 ms | 5.0x |
| CPU per request | 0.49 ms | 2.22 ms | 4.5x |

On a site that is already loaded, workerd is faster at two of the twelve operations: publishing a post (0.9 ms against 2.0 ms) and checking out (1.0 ms against 1.1 ms). Publishing writes ten objects, and dd syncs each write to disk before the worker continues. [How this load works](benchmarks/worker-http/README.md#many-small-sites).

### Load test per kind of storage

One worker has a route for each operation. The load rises from 1 to 1,024 connections, and the table shows the most requests per second each server reached. Values are about 1 KB. Median of three rounds, measured with [dd `d27c40a`](https://github.com/mewhhaha/dd/commit/d27c40a).

| Operation | dd | workerd | |
| --- | ---: | ---: | ---: |
| No storage | 111,017 | 29,398 | 3.8x |
| KV read, one key | 95,860 | 10,724 | 8.9x |
| KV read, 10,000 keys | 44,341 | 9,918 | 4.5x |
| KV list, 100 keys | 3,023 | 3,440 | 0.9x |
| Memory read, one object | 27,391 | 10,900 | 2.5x |
| Memory read, 1,000 objects | 43,447 | 10,297 | 4.2x |
| Cache read, 1,000 entries | 31,695 | 14,687 | 2.2x |
| KV write, one key | 47,194 | 8,894 | 5.3x |
| KV write, 10,000 keys | 23,444 | 7,965 | 2.9x |
| KV, 9 reads to 1 write | 37,205 | 9,324 | 4.0x |
| Memory update, one object | 18,932 | 5,049 | 3.7x |
| Memory update, 1,000 objects | 17,986 | 5,215 | 3.4x |
| Memory update, 10 items | 5,119 | 3,618 | 1.4x |
| Cache write, 1,000 entries | 10,990 | 5,308 | 2.1x |

On workerd, Memory is a Durable Object with its own storage and the cache is its experimental disk cache. workerd has a KV binding but no store behind it, so KV ran both with the store that `wrangler dev` uses and directly on a Durable Object, which was faster and is the number here. dd is slower at listing keys, and with a single connection also at updates that change ten items (1,107 against 1,993) and at cache reads (6,197 against 9,347). The load generator shares the four CPUs with the server, which costs dd the most on the quickest operations. [Every level and how it works](benchmarks/worker-http/README.md#load-test-per-kind-of-storage).

### Requests per second

Sixteen connections without a pause. Median of three rounds.

| Workload | dd | workerd | |
| --- | ---: | ---: | ---: |
| URL routing | 111,915 | 29,840 | 3.8x |
| JSON filter | 117,656 | 24,987 | 4.7x |
| Hot KV read | 105,131 | 7,344 | 14.3x |
| Durable counter | 21,354 | 3,600 | 5.9x |
| Hono cart | 6,596 | 1,926 | 3.4x |
| Solid 2.0 SSR | 5,184 | 1,791 | 2.9x |
| React Router | 922 | 651 | 1.4x |
| RSC document | 423 | 315 | 1.3x |
| RSC Flight payload | 1,236 | 764 | 1.6x |

### Start, latency and memory

Each bar shows the median of **20 paired rounds**. Lower is better. Cold start runs from process launch through the first complete response after deployment. Memory is the proportional set size (PSS) of the server and its child processes, sampled 250 ms after disconnect. dd was lower in all 180 pairs on both.

Warm latency is the median of 60 requests per round on one connection, with a 3 ms pause before each. Waking an idle CPU takes most of the time on the small workloads, so both servers look alike there.

![Cold start in milliseconds, dd vs workerd. URL routing 6.3 vs 26.6. JSON filter 6.1 vs 26.3. Hot KV read 6.8 vs 26.3. Durable counter 8.0 vs 27.2. Hono cart 15.2 vs 37.4.](benchmarks/worker-http/charts/edge-cold.svg)

![Warm latency in microseconds, dd vs workerd. URL routing 313 vs 351. JSON filter 320 vs 359. Hot KV read 340 vs 595. Durable counter 882 vs 955. Hono cart 1,406 vs 3,174.](benchmarks/worker-http/charts/edge-warm.svg)

![Server memory in MiB, dd vs workerd. URL routing 13.8 vs 55.2. JSON filter 14.1 vs 59.7. Hot KV read 14.2 vs 60.9. Durable counter 15.2 vs 61.0. Hono cart 20.7 vs 67.5.](benchmarks/worker-http/charts/edge-memory.svg)

![Cold start in milliseconds, dd vs workerd. Solid 2.0 SSR 18.2 vs 40.1. React Router 23.4 vs 61.6. RSC document 27.9 vs 76.8. RSC Flight payload 21.2 vs 58.3.](benchmarks/worker-http/charts/framework-cold.svg)

![Warm latency in milliseconds, dd vs workerd. Solid 2.0 SSR 2.50 vs 3.29. React Router 5.28 vs 4.46. RSC document 8.67 vs 6.18. RSC Flight payload 4.48 vs 4.14.](benchmarks/worker-http/charts/framework-warm.svg)

![Server memory in MiB, dd vs workerd. Solid 2.0 SSR 23.3 vs 69.9. React Router 34.3 vs 87.5. RSC document 40.6 vs 111.6. RSC Flight payload 34.2 vs 84.7.](benchmarks/worker-http/charts/framework-memory.svg)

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
