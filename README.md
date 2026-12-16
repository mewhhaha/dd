# dd

`dd` runs JavaScript and WebAssembly workers on a single machine. It is written in [Goose](https://github.com/mewhhaha/goose-to-wasm). The server, development runtime and CLI use the native backend of `goosew`. The standalone test suite uses `goosew` and [wtime-aot](https://github.com/mewhhaha/wtime).

Public requests reach workers by hostname (`<worker>.<base-domain>`), and workers call each other through service bindings. KV, the Cache API, and keyed memory transactions keep durable state in local SQLite databases across 32 fixed state shards.

## Architecture

- **Goose application & runtime (`src/`)**:
  - `src/dd_server.goose` — Dual-port public/private HTTP/1.1 + RFC 6455 WebSocket server, control plane (`/v1/deploy`, `/v1/admin/*`, `/v1/invoke/*`, `/healthz`, `/readyz`, `/metrics`), scoped deploy tokens, hostname routing, static assets + `_headers`, and front cache.
  - `src/dd_dev_runtime.goose` — `dd-vite` development runtime (`--stdio` NDJSON control protocol + per-worker loopback HTTP/1.1 full-duplex streaming & WebSocket servers).
  - `src/dd_cli.goose` — Control-plane CLI (`deploy`, `deploy-config`, `invoke`, `list-deployments`, `inspect-deployment`, `rollback`, `undeploy`, `mint-token`, `list-tokens`, `get-token`, `delete-token`, `auth`).
  - `src/dd_storage.goose` — `control.db`, `cache.db`, and 32 SQLite state shards (`state/shard-00.db` through `state/shard-31.db`) with write-last monotonic version ordering, persisted `state_floor` across restarts, and contention-safe transactional memory + idempotency replay.
  - `src/dd_wasm.goose` runs Wasm workers using the Goose [wtime rewrite](https://github.com/mewhhaha/wtime/pull/7). The Goose [Scriptw compiler](https://github.com/mewhhaha/scriptw/pull/57) can also compile a JavaScript worker to Wasm at deployment.
  - `src/dd_worker.goose` + `src/dd_web_runtime.js` + `src/es_*.goose` — Pure-Goose ES202x + WebAssembly VM hosting ES multi-module graphs (`ESModule`, `Json`, `Text`, `Data`, `CompiledWasm`), service bindings, and Web Platform APIs (`fetch`, `Request`, `Response`, `Headers`, `URL`, `ReadableStream`/`WritableStream`/`TransformStream`, `caches.default`, `crypto.subtle`, `WebAssembly`, `structuredClone`).
  - `src/dd_http.goose`, `src/dd_conn.goose`, `src/dd_crypto.goose`, `src/dd_common.goose` — Pure-Goose HTTP/1.1 parser/serializer, incremental chunked streaming, RFC 6455 WebSocket framing, SHA-256/HMAC-SHA256/SHA-1, and DeployConfig validation.
  - `src/dd_test.goose` — Standalone Goose unit test suite compiled directly via `goosew` + `wtime-aot --backend x64` into a statically linked zero-libc native ELF (`out/dd_test`).
- **Platform and host** — [Runtime boundaries](docs/architecture.md#4-platform-and-host-boundaries) separate Goose application code from each native dependency.
  - `src/platform/` handles socket readiness, process control, outbound HTTP requests and WebCrypto argument handling. Small C adapters in `host/native/` call POSIX, libcurl, OpenSSL and the compression libraries.
  - Goose owns the event loop, execution permits, deadlines, typed queues, Scriptw execution and SQLite transactions. The SQLite adapter in `host/native/sqlite.c` owns the connection and prepared statement handles.

## Quickstart

Install Python 3, Clang, `pkg-config`, SQLite 3.35+, libcurl 7.85+, OpenSSL 3+, Brotli, Zstandard 1.4+ and zlib development files. On Linux x86-64, the pinned toolchain needs glibc 2.38 for `goosew` and 2.39 for `wtime-aot` when building native Scriptw support or standalone tests. On Debian Trixie or Ubuntu 24.04, install the native dependencies with the following command.

```sh
sudo apt-get install build-essential python3 clang curl pkg-config libsqlite3-dev libbrotli-dev libzstd-dev zlib1g-dev libcurl4-openssl-dev libssl-dev ca-certificates
```

Build all targets (fetches pinned `goosew` and `wtime-aot` automatically into `toolchain/` on first run):

```sh
./build.sh
```

Start the server in one terminal:

```sh
export DD_PRIVATE_TOKEN=local-dev
./out/dd_server --bind-public-addr 127.0.0.1:8080 --bind-private-addr 127.0.0.1:8081
```

In a second terminal, deploy an example worker and make a request:

```sh
export DD_PRIVATE_TOKEN=local-dev
./out/dd deploy hello examples/hello.js --public
curl -H 'Host: hello.example.com' http://127.0.0.1:8080/
# hello from worker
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

[The Hono benchmark](benchmarks/worker-http/README.md#stateful-hono-cart) uses the **preview** compiler for the bundled storefront. The regular compiler supports the counter above but rejects the larger Hono bundle during Wasm validation.

Both Scriptw builds use [Goose code](src/scriptw/web.goose) to emit the worker’s `Request`, `Response`, `Headers`, `waitUntil` and storage methods as Wasm. They share the [URL implementation](src/dd_url.js) and [readable streams](src/dd_readable.js) with the default runtime.

Use `await request.arrayBuffer()` to read binary data. Both `Request` and `Response` support `formData()` for URL-encoded and multipart text fields. Multipart file uploads are unsupported. For direct HTTP requests without the front cache, return a `Response` with a `ReadableStream` of byte chunks. Use `new TextEncoder().encode(text)` to turn a string into a chunk. A slow reader pauses the next pull until the previous chunk drains.

At deployment, Scriptw compiles JavaScript to Wasm. Goose wtime validates the module and runs its initializer before publication. Each fetch has a 10 million fuel budget including any initialization, and each instance has a 64 MiB linear memory limit. The worker suspends for KV and Memory operations so Goose can check the binding and perform the operation.

Direct Scriptw HTTP requests without the front cache [reuse warm instances](docs/architecture.md#wasm-and-scriptw) by default. A lazily built router can serve many requests. **Module globals can be shared across users.** Keep request data inside the handler and use KV or Memory for persistent state. Concurrent requests can land on separate instances. Each fetch gets fresh bindings, context, timers and a new `waitUntil` queue.

DD keeps up to eight instances and releases them after 60 seconds of inactivity. When all slots are occupied, it replaces the least recently used idle instance or waits if every slot is busy. Set `DD_SCRIPTW_IDLE_MS` to change the timeout in milliseconds. Use `0` for the previous isolated snapshot behavior. Service calls, WebSocket events and requests routed through the front cache still use the isolated path.

Compiled code can outlive an idle instance. The server caches up to eight deployments and 24 MiB of Wasm bytes, plus their native code when available. Starting a new instance from cached code still runs the module initializer with fresh memory. A restart clears the cache.

On Linux x86-64, dd runs Scriptw workers as native code through the embedded Goose wtime compiler. Both the standard and preview compilers support suspension and resumption during storage calls. Other platforms use the interpreter. Set `DD_SCRIPTW_NATIVE=0` to select the interpreter or `DD_SCRIPTW_NATIVE=required` to fail if native execution is unavailable. The default JavaScript VM and direct Wasm workers keep their existing execution paths.

For direct HTTP requests without the front cache, dd can run up to eight Scriptw requests concurrently. While one SQLite shard commits, other shards can serve requests. Ready KV writes or independent Memory commits on the same shard can share a disk sync. Native executors run another ready request while a guest waits for SQLite or a timer. `DD_SCRIPTW_THREADS` limits simultaneous tasks to 1–8 (default 1). For CPU-heavy work on Linux x86-64, `DD_SCRIPTW_CORES=2` overrides that limit and gives each executor its own wtime library. This costs more memory and can slow storage-heavy workloads. The optional `DD_SCRIPTW_TIMEOUT_MS` sets a deadline for scheduled fetches. A timed-out transaction may already have committed. See [scheduling and durability](docs/architecture.md#scheduling-and-durable-kv-commits) for ordering and limits.

Scriptw supports `crypto.randomUUID()`, `setTimeout` and `clearTimeout`. Pending fetch and `waitUntil` promises can wait on timers during scheduled requests. Positive delays require a scheduled fetch. A synchronous service call, WebSocket callback or front-cache invocation cannot sleep. Without a configured deadline, cumulative timer waits are limited to 30 seconds per fetch.

Warm workers run every fetch, including byte-identical GETs. In isolated mode, dd can reuse a deterministic Scriptw result for byte-identical public GET requests. A KV read requires the same shard version and an idle shard. A repeated put or delete still takes a new version and waits for a full-sync commit. Set `DD_SCRIPTW_MEMO=0` to disable both [result and row reuse](docs/architecture.md#scriptw-result-reuse). The private metric `dd_scriptw_reused_results` counts reused responses and mutation plans. The [storage bridge](src/scriptw/storage.goose) lets a warm worker reuse one KV row and one Memory lookup after checking for queued writes and SQLite commits. The private counters `dd_scriptw_local_kv_reads` and `dd_scriptw_local_memory_reads` record reads that skipped a scheduler round trip. `dd_scriptw_memory_point_hits` also includes hits in the scheduler’s per-shard cache.

Use the default JavaScript runtime for module graphs, outbound fetch, service clients and the Cache API. Scriptw buffers incoming bodies and requires a buffered response for service calls and the front cache. Default workers can call Scriptw workers through service bindings. A failed Scriptw compilation rejects the deployment and leaves the active version in place.

### Try the Scriptw Goose preview

The optional server uses [Scriptw PR #57 at `9805181`](https://github.com/mewhhaha/scriptw/commit/980518196ccb4dea6aeabf3b1b9537aad70f8d49) for `--scriptw` deployments. The regular server keeps `90ca824`. Both use the Goose ES VM for ordinary JavaScript deployments. The preview supports more JavaScript features, including private fields, generators, Unicode normalization and `Intl.NumberFormat`. Its compiled server module is about twice as large and fresh requests can take longer.

The build downloads and verifies the pinned archive, then applies dd's [HTTP and storage integration](src/scriptw/preview). Use separate ports and a separate data directory so the regular server never has to reload preview-only workers.

```sh
./build.sh scriptw-preview
export DD_PRIVATE_TOKEN=local-dev
./out/dd_server_scriptw --data-dir ./out/scriptw-data \
  --bind-public-addr 127.0.0.1:8082 --bind-private-addr 127.0.0.1:8083
```

In another terminal, deploy a worker that groups equivalent Unicode names and formats the total.

```sh
export DD_PRIVATE_TOKEN=local-dev
./out/dd --server http://127.0.0.1:8083 deploy report examples/scriptw-preview.js --scriptw --public
curl -H 'Host: report.example.com' --data '[["café",12000],["cafe\u0301",345]]' http://127.0.0.1:8082/
# [["café","12,345"]]
```

Run `just test-scriptw-preview` to build this server and exercise the full end-to-end suite with the preview example.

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

The server embeds the decoder, validator and interpreter from [wtime PR #7](https://github.com/mewhhaha/wtime/pull/7) at `194877f`. The Linux x86-64 server and dev runtime also include its native embedding library. Use `DD_BUILD_NATIVE_GUEST=0 ./build.sh server` to omit the library. On Linux, run `./build.sh wtime-preview && ./out/dd_test_wtime` to try its Goose AOT compiler too. The build verifies the pinned archive, bootstraps the compiler with the released `wtime-aot` and produces a separate standalone test binary.

See the [worker examples](examples/), [architecture](docs/architecture.md), [Vite and Vitest guide](docs/development.md#vite-and-vitest-worker-development), and [Fly deployment guide](deploy/fly/README.md).

## Prior art

Cloudflare’s [workerd](https://github.com/cloudflare/workerd) is a reference for the worker and binding model. Deno’s [celld](https://github.com/denoland/celld) explores self-hosted workers with durable state.

[MIT License](LICENSE) · [Third-Party Notices](NOTICE)
