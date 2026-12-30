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

On **December 30, 2026**, we compared [dd `8add3d32`](https://github.com/mewhhaha/dd/commit/8add3d32095143a62bc31882b9fec648e4d2be59) with [Cloudflare’s workerd](https://github.com/cloudflare/workerd) 2026-12-27. The default Linux build of dd used [Scriptw `dfddbfcc` and wtime `47afe324`](https://github.com/mewhhaha/dd/blob/8add3d32095143a62bc31882b9fec648e4d2be59/NOTICE). Both servers ran the same worker bundles and shared CPUs 0–3 with the client on an AMD EPYC 9V74 VM.

Each bar shows the median of **20 paired rounds**. Lower is better on all six graphs. Warm latency is the median of 60 requests per round on one connection. Cold start runs from process launch through the first complete response after deployment. For storefronts it includes [creating storage and loading the catalog](benchmarks/worker-http/README.md#where-cold-start-time-goes). Memory is the proportional set size (PSS) of the server and its child processes, sampled 250 ms after disconnect.

### Edge workloads

dd had lower median warm latency and cold start times for routing, JSON filtering, KV reads and the durable counter. A hot KV read took 933 µs on dd and 2,236 µs on workerd. The Hono cart took 5,609 µs on dd and 4,855 µs on workerd, with workerd faster in 12 of 20 warm pairs.

![Warm latency in microseconds, dd vs workerd. URL routing 821 vs 1,285. JSON filter 972 vs 1,417. Hot KV read 933 vs 2,236. Durable counter 3,255 vs 4,236. Hono cart 5,609 vs 4,855.](benchmarks/worker-http/charts/edge-warm.svg)

![Cold start in milliseconds, dd vs workerd. URL routing 24.7 vs 93.3. JSON filter 25.2 vs 73.9. Hot KV read 30.5 vs 61.7. Durable counter 31.9 vs 59.9. Hono cart 110.8 vs 96.0.](benchmarks/worker-http/charts/edge-cold.svg)

![Server memory in MiB, dd vs workerd. URL routing 18.3 vs 57.4. JSON filter 18.2 vs 62.3. Hot KV read 18.5 vs 63.7. Durable counter 19.7 vs 63.9. Hono cart 24.5 vs 70.8.](benchmarks/worker-http/charts/edge-memory.svg)

### Framework workloads

workerd had lower median warm latency on all four framework routes. Rendering the React Server Components (RSC) document took 27.30 ms on dd and 12.81 ms on workerd. Serving the Flight payload alone took 10.98 ms on dd and 7.40 ms on workerd.

![Warm latency in milliseconds, dd vs workerd. Solid 2.0 SSR 6.82 vs 5.38. React Router 15.60 vs 8.83. RSC document 27.30 vs 12.81. RSC Flight payload 10.98 vs 7.40.](benchmarks/worker-http/charts/framework-warm.svg)

![Cold start in milliseconds, dd vs workerd. Solid 2.0 SSR 112.3 vs 116.5. React Router 164.1 vs 163.4. RSC document 146.4 vs 194.6. RSC Flight payload 126.5 vs 141.7.](benchmarks/worker-http/charts/framework-cold.svg)

![Server memory in MiB, dd vs workerd. Solid 2.0 SSR 25.9 vs 72.8. React Router 37.2 vs 90.4. RSC document 41.0 vs 115.2. RSC Flight payload 35.1 vs 87.8.](benchmarks/worker-http/charts/framework-memory.svg)

dd used less memory in 173 of the 180 pairs and had lower median memory use on all nine workloads. These local HTTP measurements exclude TLS, internet latency and browser rendering. Small differences can reflect contention on the shared host. See the [benchmark report](benchmarks/worker-http/README.md#scriptw-aot) for the raw rounds, server order and reproduction commands.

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
