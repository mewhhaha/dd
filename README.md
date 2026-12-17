# dd

**Run JavaScript and WebAssembly workers on a single server you control.** Deploy a `fetch` handler and give it a hostname. One `dd_server` process handles HTTP, WebSockets and durable storage in SQLite.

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
- The default JavaScript runtime supports ES modules, outbound fetch and the Cache API. To allow outbound requests to a host, add `--egress-allow-host api.example.com` at deployment.
- Deploy a WebAssembly worker with `./out/dd deploy hello worker.wasm --public`. To compile a JavaScript worker and its private modules to Wasm, try [Scriptw](docs/runtime.md#run-a-javascript-worker-with-scriptw) with `--scriptw`.
- For local development, see the [Vite and Vitest guide](docs/development.md#vite-and-vitest-worker-development). For production, see [deployment settings, resource limits and maintenance](docs/runtime.md).

## Benchmarks

The charts below predate the latest JavaScript VM changes. See the [follow-up measurements](benchmarks/worker-http/README.md#default-javascript-vm-improvements) for the effect on startup, memory and warm requests.

We ran identical worker bundles on dd and [Cloudflare’s workerd](https://github.com/cloudflare/workerd) on a shared Ryzen 7 7800X3D Linux host. Each server used local SQLite and one local HTTP client. The results are medians across six paired rounds, with 100 warm requests per round.

**Lower is better** in all six charts. Cold start includes process launch through the first complete response. Warm latency is the median on a persistent connection. Memory is the server’s proportional set size (PSS) 250 ms after disconnect.

### Edge workloads

dd started faster on the four small workers. The [Hono cart](benchmarks/worker-http/README.md#hono-with-persistent-artifacts) used Scriptw with a saved compiled artifact and took longer to start. All other dd workloads used the default JavaScript runtime.

![Cold starts for five edge workloads. URL routing took 25 ms on dd and 32 ms on workerd.](benchmarks/worker-http/charts/edge-cold.svg)

![Warm edge latency. A hot KV read took 0.35 ms on dd and 0.39 ms on workerd.](benchmarks/worker-http/charts/edge-warm.svg)

![Edge memory use. dd used less memory on all five workloads.](benchmarks/worker-http/charts/edge-memory.svg)

### Framework workloads

On the four product page workloads, dd used **58–73% less memory** and its warm requests took **3.8–5.3 times as long** as workerd’s. Each request loads a product and cart, increments a durable counter and waits on a 1 ms timer. The React Server Components (RSC) document includes HTML and Flight data. The Flight request measures a separate navigation.

![Cold starts for Solid, React Router and two RSC workloads. Workerd started faster on all four.](benchmarks/worker-http/charts/framework-cold.svg)

![Warm framework latency. The RSC document took 63.7 ms on dd and 13.9 ms on workerd.](benchmarks/worker-http/charts/framework-warm.svg)

![Framework memory use. The Solid page used 21.4 MiB on dd and 79.9 MiB on workerd.](benchmarks/worker-http/charts/framework-memory.svg)

The runs include host contention and exclude TLS, internet latency and browser rendering. See the [benchmark report](benchmarks/worker-http/README.md#paired-runs-with-workerd) for raw results, p95 latency, CPU time, storage differences and reproduction steps.

## Architecture

`dd` is written in [Goose](https://github.com/mewhhaha/goose-to-wasm). The [server](src/dd_server.goose) routes requests by hostname and exposes a private control API for the [CLI](src/dd_cli.goose). The [development runtime](src/dd_dev_runtime.goose) runs workers locally for Vite and Vitest.

- The [default JavaScript runtime](src/dd_worker.goose) runs ES modules and provides [Web APIs](src/dd_web_runtime.js). [Goose wtime](src/dd_wasm.goose) runs WebAssembly workers. The optional [Scriptw compiler](https://github.com/mewhhaha/scriptw) compiles JavaScript and [private server modules](docs/development.md#private-server-modules) to WebAssembly.
- The [storage layer](src/dd_storage.goose) keeps deployments in `control.db`, the Cache API in `cache.db`, and KV and Memory in 32 SQLite shards. KV versions remain monotonic across restarts.
- The [architecture guide](docs/architecture.md) covers HTTP and WebSocket handling, worker scheduling, durability, and the native libraries used by the Goose runtime.

See [build targets and tests](docs/development.md#build-targets-and-tests) for incremental builds, runtime checks and crash recovery.

## Prior art

Cloudflare’s [workerd](https://github.com/cloudflare/workerd) is a reference for the worker and binding model. Deno’s [celld](https://github.com/denoland/celld) explores self-hosted workers with durable state.

[MIT License](LICENSE) · [Third-Party Notices](NOTICE)
