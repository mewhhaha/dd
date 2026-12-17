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

Install Python 3, Git, Clang, `pkg-config`, SQLite 3.35+, libcurl 7.85+, OpenSSL 3+, Brotli, Zstandard 1.4+ and zlib development files. On Linux x86-64, the pinned toolchain needs glibc 2.38 for `goosew` and 2.39 for `wtime-aot` when building native Scriptw support or standalone tests.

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

We ran nine workers on dd and [Cloudflare’s workerd](https://github.com/cloudflare/workerd) on a shared Ryzen 7 7800X3D Linux host. Both servers received the same worker bundles and private modules. Each chart shows the median of three paired rounds with 60 warm requests per round. Lower is better.

Cold start covers process launch through the first complete response after deployment. Warm latency is the median on a persistent connection. Memory is the server’s proportional set size (PSS) 250 ms after disconnect.

### Edge workloads

A hot KV read took 0.14 ms on dd and 0.34 ms on workerd. The two servers were close on durable increments. Workerd started faster on all five workloads.

![Edge cold starts in milliseconds](benchmarks/worker-http/charts/edge-cold.svg)

![Warm edge request latency in milliseconds](benchmarks/worker-http/charts/edge-warm.svg)

![Edge server memory in MiB](benchmarks/worker-http/charts/edge-memory.svg)

### Framework workloads

React rendering remains the largest gap. The warm RSC document took 35.2 ms on dd and 4.2 ms on workerd. The Flight payload alone took 8.4 ms and 3.0 ms.

![Framework cold starts in milliseconds](benchmarks/worker-http/charts/framework-cold.svg)

![Warm framework request latency in milliseconds](benchmarks/worker-http/charts/framework-warm.svg)

![Framework server memory in MiB](benchmarks/worker-http/charts/framework-memory.svg)

The runs include host contention and exclude TLS, internet latency and browser rendering. See the [benchmark report](benchmarks/worker-http/README.md#scriptw-aot) for commands, raw results and limitations.

## Architecture

`dd` is written in [Goose](https://github.com/mewhhaha/goose-to-wasm). The [server](src/dd_server.goose) routes requests by hostname and exposes a private control API for the [CLI](src/dd_cli.goose). The [development runtime](src/dd_dev_runtime.goose) runs workers locally for Vite and Vitest.

- [Scriptw](src/scriptw/) compiles the worker and its Web APIs into one Wasm module. [wtime](src/dd_wasm.goose) runs the module. Each warm instance has its own memory and globals. No V8 process is required.
- The [storage layer](src/dd_storage.goose) keeps deployments in `control.db`, the Cache API in `cache.db`, and KV and Memory in 32 SQLite shards. KV versions remain monotonic across restarts.
- The experimental [standalone Goose server](docs/development.md#standalone-goose-server) runs the server and workers through Wasm AOT on Linux x86-64. It requires private provider checkouts and disposable storage.
- The [architecture guide](docs/architecture.md) covers HTTP and WebSocket handling, worker scheduling, durability, and the native libraries used by the Goose runtime.

See [build targets and tests](docs/development.md#build-targets-and-tests) for incremental builds, runtime checks and crash recovery.

## Prior art

Cloudflare’s [workerd](https://github.com/cloudflare/workerd) is a reference for the worker and binding model. Deno’s [celld](https://github.com/denoland/celld) explores self-hosted workers with durable state.

[MIT License](LICENSE) · [Third-Party Notices](NOTICE)
