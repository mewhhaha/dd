# dd

**Run JavaScript and WebAssembly workers on a single server you control.** Deploy a `fetch` handler, give it a hostname, and keep its data on the same machine. One `dd_server` process handles HTTP, WebSockets, and durable storage in SQLite.

Use [KV](examples/wait-until-kv.js) for lookups, [Memory](examples/memory.js) for atomic updates to a cart or counter, and [WebSockets](examples/chat-worker/) for live rooms. Workers can call each other through service bindings.

[Quickstart](#quickstart) · [Examples](examples/) · [Architecture](docs/architecture.md) · [Deploy on Fly](deploy/fly/README.md)

## Edge workloads

We ran the same worker bundles on `dd` and [Cloudflare’s workerd](https://github.com/cloudflare/workerd) on a shared Ryzen 7 7800X3D Linux host. Both served one local HTTP client. The [Hono cart rerun](benchmarks/worker-http/README.md#hono-with-persistent-artifacts) uses [Scriptw](#run-a-javascript-worker-with-scriptw) with compiled code saved at deployment. All other rows use the default JavaScript runtime on `dd`.

| Workload | dd cold | workerd cold | dd warm | workerd warm | dd RAM | workerd RAM |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Route a URL | 25 ms | 32 ms | 0.36 ms | 0.28 ms | 14.7 MiB | 61.5 MiB |
| Filter 128 JSON rows | 22 ms | 34 ms | 0.43 ms | 0.31 ms | 15.2 MiB | 67.3 MiB |
| Read a hot KV key | 22 ms | 33 ms | 0.35 ms | 0.39 ms | 16.0 MiB | 70.1 MiB |
| Increment a durable counter | 27 ms | 39 ms | 2.13 ms | 1.79 ms | 25.7 MiB | 68.9 MiB |
| Render a Hono cart | 293 ms | 81 ms | 4.39 ms | 2.52 ms | 64.6 MiB | 76.3 MiB |

**Cold** measures process launch through the first complete response. **Warm** is median latency on a persistent connection. **RAM** is proportional set size (PSS) for the whole server, sampled 250 ms after traffic stopped.

### Framework workloads

Across the four product page workloads below, **dd used 58–73% less resident memory**. Its median warm requests took **3.8–5.3 times as long** as workerd’s. Each request loads a product and cart, increments a durable counter, and waits on a 1 ms timer.

| Workload | dd cold | workerd cold | dd warm | workerd warm | dd RAM | workerd RAM |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Solid 2.0 SSR | 235 ms | 86 ms | 14.9 ms | 3.88 ms | 21.4 MiB | 79.9 MiB |
| React Router framework mode | 426 ms | 225 ms | 57.0 ms | 10.8 ms | 33.2 MiB | 99.9 MiB |
| RSC document | 495 ms | 162 ms | 63.7 ms | 13.9 ms | 42.7 MiB | 137.8 MiB |
| RSC Flight payload | 376 ms | 183 ms | 34.6 ms | 6.53 ms | 39.1 MiB | 94.0 MiB |

Solid renders a smaller page than the React storefront. The React Server Components (RSC) document includes HTML and Flight data. The Flight row measures a separate navigation request. The first request also seeds the KV catalog.

These are medians of six paired rounds with 100 warm requests per round. Both servers use local SQLite for state. The workerd benchmark uses a Durable Object adapter. The measurements include host contention and exclude TLS, internet latency and browser rendering. [See first-request latency, warm p95, CPU time, storage differences and reproduction steps](benchmarks/worker-http/README.md#paired-runs-with-workerd).

## Quickstart

Install Python 3, Git, Clang, `pkg-config`, SQLite 3.35+, libcurl 7.85+, OpenSSL 3+, Brotli, Zstandard 1.4+ and zlib development files. On Linux x86-64, the pinned toolchain needs glibc 2.38 for `goosew` and 2.39 for `wtime-aot` when building native Scriptw support or standalone tests. On Debian Trixie or Ubuntu 24.04, install the native dependencies with the following command.

```sh
sudo apt-get install build-essential python3 clang curl git pkg-config libsqlite3-dev libbrotli-dev libzstd-dev zlib1g-dev libcurl4-openssl-dev libssl-dev ca-certificates
```

Build all targets. The first run downloads pinned tools and compiler sources into `toolchain/` and verifies the archives.

```sh
./build.sh
```

Start the server in one terminal.

```sh
export DD_PRIVATE_TOKEN=local-dev
./out/dd_server --bind-public-addr 127.0.0.1:8080 --bind-private-addr 127.0.0.1:8081
```

Deploy an example worker and make a request from a second terminal.

```sh
export DD_PRIVATE_TOKEN=local-dev
./out/dd deploy hello examples/hello.js --public
curl -H 'Host: hello.example.com' http://127.0.0.1:8080/
# hello from worker
```

To try a durable counter, deploy [the Memory example](examples/memory.js) and run the same request twice. On a fresh database, the value advances from 1 to 2. Restart the server with the same data directory and the next request returns 3.

```sh
./out/dd deploy counter examples/memory.js --public --memory-binding USER_MEMORY
curl -X POST -H 'Host: counter.example.com' 'http://127.0.0.1:8080/inc?user=ada'
```

For a pure Wasm worker, pass its `.wasm` file to the same command (`./out/dd deploy hello worker.wasm --public`).

### Deployment settings

- Production JavaScript workers start with outbound HTTP disabled. Add `--egress-allow-host api.example.com` to `dd deploy` for each permitted host, or set `"egress_allow_hosts": ["api.example.com:443"]` in the deployment config. A host without a port matches any port. Redirects and WebSocket wake handlers use the same rules. The local development runtime allows outbound HTTP by default.
- When a proxy terminates TLS, set `DD_PUBLIC_SCHEME=https` so workers see the public URL. The Fly configuration sets it. Local servers default to `http`.
- Use `asset_excludes` in `deploy-config` for files or directories relative to `assets_dir`. The CLI also skips the entrypoint, deployment config and declared module files.
- `mint-token --max-asset-bytes N` limits the combined decoded bytes of public assets and private server modules. A rejected upload leaves the token's remaining uses unchanged.
- Scoped deployment tokens require permission for each binding, including the target of a service binding. Use `mint-token --any-binding` only when the token should allow all bindings. The token-free development option `--allow-insecure-private-loopback` applies only to private listeners on `127.0.0.1` or `[::1]`.

### JavaScript workers and WebSockets

The default runtime keeps up to eight warm JavaScript workers. Each has a separate Goose thread, heap and garbage collector. Under pressure, the least recently used idle worker gives up its slot. A cold request reruns module initialization. Keep durable state in Memory or KV.

| Environment variable | Default | Effect |
| --- | --- | --- |
| `DD_JS_ISOLATES` | `8` | Set the number of resident default JavaScript workers from 1 to 8. |
| `DD_JS_HEAP_MB` | `128` | Set the estimated JavaScript heap budget per worker in MiB from 8 to 2048. Native allocations and queue storage are separate. |
| `DD_WS_WAKE_TIMEOUT_MS` | `30000` | Set the WebSocket callback deadline, including time queued, from 1 to 86400000 ms. |

The server delivers WebSocket events in order for each Memory entity. Different rooms can make progress while a handler awaits I/O. If a callback times out, DD closes the affected socket and discards the affected JavaScript isolate. Other requests sharing that isolate can fail. The next request can reload it. See [scheduling and memory accounting](docs/architecture.md#default-javascript-runtime) for limits and metrics.

### Maintenance drain

`POST /v1/admin/drain` stops new requests to workers and pauses WebSocket input. The server continues running admitted requests, timers, service calls, and callbacks. It returns HTTP 200 after they settle. If the deadline expires, it returns HTTP 503 with drain status and keeps admission paused. The default is 20 seconds. Set `DD_DRAIN_TIMEOUT_MS` to override it.

Only checkpoint and snapshot after a successful drain. During drain, checkpoint returns HTTP 409 while work remains. Retry drain or call `POST /v1/admin/resume` to reopen admission. Long-lived timers can prevent a successful drain.

### HTTP response compression

`dd_server` automatically negotiates Brotli (`br`), Zstandard (`zstd`), gzip and deflate for worker responses and static assets. It normally compresses text, JSON, XML, SVG and Wasm bodies of at least 1 KiB when the result saves space. Direct JavaScript and Scriptw streams flush after each chunk. Server-sent events, range responses and already encoded bodies pass through unchanged.

Return `Cache-Control: no-transform` to skip compression for a response. Set `DD_COMPRESSION=0` to turn it off for the server. See [negotiation and backpressure](docs/architecture.md#response-compression) for ordering, limits and overload behavior.

### Run a JavaScript worker with Scriptw

```sh
./out/dd deploy router examples/router.js --scriptw --public
curl -H 'Host: router.example.com' --data 'hello' http://127.0.0.1:8080/echo
```

The equivalent deployment setting is `"config": { "runtime": "scriptw" }`. This experimental option accepts one bundled module with a default object export and a `fetch` method. It supports text, JSON, byte buffers, form fields, streaming HTTP responses, headers, URL parsing, async handlers, text KV, transactional Memory and WebSocket rooms. Use `--memory-binding EXAMPLE_MEMORY` or declare `{"type":"memory","binding":"EXAMPLE_MEMORY"}` in the configuration’s bindings array.

A Memory stub supports `read` and `atomic`. Keep the callback synchronous and await the returned promise. dd persists structured values in SQLite and orders updates to the same entity. The following worker increments a durable counter.

```js
export default {
  async fetch(request, env) {
    const m = env.EXAMPLE_MEMORY;
    const counter = m.get(m.idFromName("vite-hono"));
    const count = await counter.atomic(tx => {
      const next = (tx.get("requests") ?? 0) + 1;
      tx.put("requests", next);
      return next;
    });
    return Response.json({ count });
  }
};
```

[The Hono benchmark](benchmarks/worker-http/README.md#stateful-hono-cart) uses the regular server with a bundled storefront worker.

Scriptw uses [Goose code](src/scriptw/web.goose) to emit the worker’s `Request`, `Response`, `Headers`, `waitUntil` and storage methods as Wasm. It shares the [URL implementation](src/dd_url.js) and [readable streams](src/dd_readable.js) with the default runtime.

Use `await request.arrayBuffer()` to read binary data. Both `Request` and `Response` support `formData()` for URL-encoded and multipart text fields. Multipart file uploads are unsupported. For direct HTTP requests without the front cache, return a `Response` with a `ReadableStream` of byte chunks. Use `new TextEncoder().encode(text)` to turn a string into a chunk. A slow reader pauses the next pull until the previous chunk drains.

At deployment, dd starts a short-lived compiler process to turn JavaScript into Wasm and, on supported hosts, native code. The server runs the initializer before publishing the worker. On restart or after module eviction, dd [loads the saved code](docs/architecture.md#scriptw-artifacts) from `scriptw-artifacts/` under its data directory. Treat this directory as trusted executable code. You can delete it while the server is stopped and dd will rebuild it from saved deployments.

Each fetch has a 10 million fuel budget including any initialization, and each instance has a 64 MiB linear memory limit. The worker suspends for KV and Memory operations so Goose can check the binding and perform the operation.

Direct Scriptw HTTP requests without the front cache [reuse warm instances](docs/architecture.md#wasm-and-scriptw) by default. A lazily built router can serve many requests. **Module globals can be shared across users.** Keep request data inside the handler and use KV or Memory for persistent state. Concurrent requests can land on separate instances. Each fetch gets fresh bindings, context, timers and a new `waitUntil` queue.

DD keeps up to eight instances and releases them after 60 seconds of inactivity. When all slots are occupied, it replaces the least recently used idle instance or waits if every slot is busy. Set `DD_SCRIPTW_IDLE_MS` to change the timeout in milliseconds. Use `0` for the previous isolated snapshot behavior. Service calls, WebSocket events and requests routed through the front cache still use the isolated path.

Compiled code can outlive an idle instance. The server caches up to eight deployments and 24 MiB of Wasm bytes, plus their native code when available. Starting a new instance from cached code still runs the module initializer with fresh memory. A restart clears the cache.

On Linux x86-64, dd runs Scriptw workers as native code through the embedded Goose wtime compiler. Workers can suspend and resume during storage calls. Other platforms use the interpreter. Set `DD_SCRIPTW_NATIVE=0` to select the interpreter or `DD_SCRIPTW_NATIVE=required` to fail if native execution is unavailable. The default JavaScript VM and direct Wasm workers keep their existing execution paths.

For direct HTTP requests without the front cache, dd can run up to eight Scriptw requests concurrently. While one SQLite shard commits, other shards can serve requests. Ready KV writes or independent Memory commits on the same shard can share a disk sync. Native executors run another ready request while a guest waits for SQLite or a timer. `DD_SCRIPTW_THREADS` limits simultaneous tasks to 1–8 (default 1). For CPU-heavy work on Linux x86-64, `DD_SCRIPTW_CORES=2` overrides that limit and gives each executor its own wtime library. This costs more memory and can slow storage-heavy workloads. The optional `DD_SCRIPTW_TIMEOUT_MS` sets a deadline for scheduled fetches. A timed-out transaction may already have committed. See [scheduling and durability](docs/architecture.md#scheduling-and-durable-kv-commits) for ordering and limits.

Scriptw supports `crypto.randomUUID()`, `setTimeout` and `clearTimeout`. Pending fetch and `waitUntil` promises can wait on timers during scheduled requests. Positive delays require a scheduled fetch. A synchronous service call, WebSocket callback or front-cache invocation cannot sleep. Without a configured deadline, cumulative timer waits are limited to 30 seconds per fetch.

Warm workers run every fetch, including byte-identical GETs. In isolated mode, dd can reuse a deterministic Scriptw result for byte-identical public GET requests. A KV read requires the same shard version and an idle shard. A repeated put or delete still takes a new version and waits for a full-sync commit. Set `DD_SCRIPTW_MEMO=0` to disable both [result and row reuse](docs/architecture.md#scriptw-result-reuse). The private metric `dd_scriptw_reused_results` counts reused responses and mutation plans. The [storage bridge](src/scriptw/storage.goose) lets a warm worker reuse one KV row and one Memory lookup after checking for queued writes and SQLite commits. The private counters `dd_scriptw_local_kv_reads` and `dd_scriptw_local_memory_reads` record reads that skipped a scheduler round trip. `dd_scriptw_memory_point_hits` also includes hits in the scheduler’s per-shard cache.

Use the default JavaScript runtime for module graphs, outbound fetch, service clients and the Cache API. Scriptw buffers incoming bodies and requires a buffered response for service calls and the front cache. Default workers can call Scriptw workers through service bindings. A failed Scriptw compilation rejects the deployment and leaves the active version in place.

### Run a Scriptw worker

The server and dev runtime use [Scriptw at `cb96273`](https://github.com/mewhhaha/scriptw/commit/cb962733e4f40def15579b6a2e6d3d95ac45300f) for `--scriptw` deployments. The default JavaScript runtime remains the Goose ES VM. The example below uses private fields, generators, Unicode normalization and `Intl.NumberFormat`.

```sh
./build.sh server cli
export DD_PRIVATE_TOKEN=local-dev
./out/dd_server --data-dir ./out/scriptw-data \
  --bind-public-addr 127.0.0.1:8082 --bind-private-addr 127.0.0.1:8083
```

In another terminal, deploy a worker that groups equivalent Unicode names and formats the total.

```sh
export DD_PRIVATE_TOKEN=local-dev
./out/dd --server http://127.0.0.1:8083 deploy report examples/scriptw-preview.js --scriptw --public
curl -H 'Host: report.example.com' --data '[["café",12000],["cafe\u0301",345]]' http://127.0.0.1:8082/
# [["café","12,345"]]
```

Run `just test-e2e` to exercise this example with the regular worker suite.

## Architecture

`dd` is written in [Goose](https://github.com/mewhhaha/goose-to-wasm). The [server](src/dd_server.goose) routes requests by hostname and exposes a private control API for the [CLI](src/dd_cli.goose). The [development runtime](src/dd_dev_runtime.goose) runs workers locally for Vite and Vitest.

- The [default JavaScript runtime](src/dd_worker.goose) runs ES modules and provides [Web APIs](src/dd_web_runtime.js). [Goose wtime](src/dd_wasm.goose) runs WebAssembly workers. The optional [Scriptw compiler](https://github.com/mewhhaha/scriptw) compiles bundled JavaScript to WebAssembly.
- The [storage layer](src/dd_storage.goose) keeps deployments in `control.db`, the Cache API in `cache.db`, and KV and Memory in 32 SQLite shards. KV versions remain monotonic across restarts.
- The [architecture guide](docs/architecture.md) covers HTTP and WebSocket handling, worker scheduling, durability, and the native libraries used by the Goose runtime.

## Fast-turnaround compilation & tests

`./build.sh` downloads pinned tools. It emits C for the threaded programs, compiles independent units in parallel, and reuses unchanged objects under `out/native/`. The resulting binaries run directly. Run a normal build after using `DD_FAST=1` to restore optimization.

```sh
./build.sh server      # rebuild only dd_server
DD_FAST=1 ./build.sh server  # quick build without C optimization
./build.sh dev         # rebuild only dd_dev_runtime
./build.sh cli         # rebuild only dd CLI
./build.sh test        # rebuild standalone zero-libc out/dd_test

./out/dd_test                                                # standalone Goose unit tests
python3 tests/e2e.py                                         # 10-suite server + CLI E2E tests
python3 scripts/verify-durable-state.py --server out/dd_server # 5-gen SIGKILL crash recovery
node scripts/check-dd-dev-transport.mjs                      # dd-vite dev runtime + streaming + WS + chat
```

The server embeds the decoder, validator and interpreter from [Goose wtime](https://github.com/mewhhaha/wtime/commit/b7bbde582cb0343fb404662cf60cf46708744858) at `b7bbde5`. Linux x86-64 builds also include its native guest library. Use `DD_BUILD_NATIVE_GUEST=0 ./build.sh server` to omit the library.

On Linux x86-64, the released `wtime-aot` bootstraps the pinned Goose compiler, which builds `out/dd_test`. Other hosts use the release compiler directly. Run `./build.sh test-bootstrap && ./out/dd_test_bootstrap` to check the release compiler separately.

See the [worker examples](examples/), [architecture](docs/architecture.md), [Vite and Vitest guide](docs/development.md#vite-and-vitest-worker-development), and [Fly deployment guide](deploy/fly/README.md).

## Prior art

Cloudflare’s [workerd](https://github.com/cloudflare/workerd) is a reference for the worker and binding model. Deno’s [celld](https://github.com/denoland/celld) explores self-hosted workers with durable state.

[MIT License](LICENSE) · [Third-Party Notices](NOTICE)
