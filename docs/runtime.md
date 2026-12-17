# Running workers

Start with the [quickstart](../README.md#quickstart). Run these commands from the repository root.

## Deployment settings

- Production JavaScript workers start with outbound HTTP disabled. Add `--egress-allow-host api.example.com` to `dd deploy` for each permitted host, or set `"egress_allow_hosts": ["api.example.com:443"]` in the deployment config. A host without a port matches any port. Redirects and WebSocket wake handlers use the same rules. The local development runtime allows outbound HTTP by default.
- When a proxy terminates TLS, set `DD_PUBLIC_SCHEME=https` so workers see the public URL. Local servers default to `http`.
- Use `asset_excludes` in `deploy-config` for files or directories relative to `assets_dir`. The CLI also skips the entrypoint, deployment config and declared module files.
- `mint-token --max-asset-bytes N` limits the combined decoded bytes of public assets and private server modules. A rejected upload leaves the token's remaining uses unchanged.
- Scoped deployment tokens require permission for each binding, including the target of a service binding. Use `mint-token --any-binding` only when the token should allow all bindings. The token-free development option `--allow-insecure-private-loopback` applies only to private listeners on `127.0.0.1` or `[::1]`.

## JavaScript workers and WebSockets

The default runtime keeps up to eight warm JavaScript workers. Each has a separate Goose thread, heap and garbage collector. Under pressure, the least recently used idle worker gives up its slot. A cold request reruns module initialization. Keep durable state in Memory or KV.

On disk, dd saves compiled JavaScript under `js-bytecode/` in the data directory. Workers reuse the same on-disk copy of the built-in runtime code. Entry modules of at least 16 KiB can also reuse bytecode on restart or after eviction. A missing or damaged file triggers recompilation. In-memory servers skip this cache.

Keep the directory private to the server account. The cache can contain worker source and constants. It has no automatic eviction. You can delete it while the server is stopped or omit it from backups.

- `DD_JS_ISOLATES` sets the number of resident JavaScript workers from 1 to 8. The default is 8.
- `DD_JS_HEAP_MB` sets the estimated heap budget per worker from 8 to 2048 MiB. The default is 128 MiB. Native allocations and queue storage are separate.
- `DD_WS_WAKE_TIMEOUT_MS` sets the WebSocket callback deadline from 1 to 86400000 ms, including time queued. The default is 30000 ms.

The server delivers WebSocket events in order for each Memory entity. Different rooms can make progress while a handler awaits I/O. If a callback times out, DD closes the affected socket and discards the affected JavaScript isolate. Other requests sharing that isolate can fail. The next request can reload it. See [scheduling and memory accounting](architecture.md#default-javascript-runtime) for limits and metrics.

## Maintenance drain

`POST /v1/admin/drain` stops new requests to workers and pauses WebSocket input. The server continues running admitted requests, timers, service calls, and callbacks. It returns HTTP 200 after they settle. If the deadline expires, it returns HTTP 503 with drain status and keeps admission paused. The default is 20 seconds. Set `DD_DRAIN_TIMEOUT_MS` to override it.

Only checkpoint and snapshot after a successful drain. During drain, checkpoint returns HTTP 409 while work remains. Retry drain or call `POST /v1/admin/resume` to reopen admission. Long-lived timers can prevent a successful drain.

## HTTP response compression

`dd_server` automatically negotiates Brotli (`br`), Zstandard (`zstd`), gzip and deflate for worker responses and static assets. It normally compresses text, JSON, XML, SVG and Wasm bodies of at least 1 KiB when the result saves space. Direct JavaScript and Scriptw streams flush after each chunk. Server-sent events, range responses and already encoded bodies pass through unchanged.

Return `Cache-Control: no-transform` to skip compression for a response. Set `DD_COMPRESSION=0` to turn it off for the server. See [negotiation and backpressure](architecture.md#response-compression) for ordering, limits and overload behavior.

## Run a JavaScript worker with Scriptw

```sh
./out/dd deploy router examples/router.js --scriptw --public
curl -H 'Host: router.example.com' --data 'hello' http://127.0.0.1:8080/echo
```

The equivalent deployment setting is `"config": { "runtime": "scriptw" }`. This experimental option accepts a JavaScript entry with a default object export and a `fetch` method. Declare its private dependencies in [`server_modules`](development.md#private-server-modules). It supports text, JSON, byte buffers, form fields, streaming HTTP responses, headers, URL parsing, async handlers, text KV, transactional Memory and WebSocket rooms. Use `--memory-binding EXAMPLE_MEMORY` or declare `{"type":"memory","binding":"EXAMPLE_MEMORY"}` in the configuration’s bindings array.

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

[The Hono benchmark](../benchmarks/worker-http/README.md#stateful-hono-cart) uses the regular server with a bundled storefront worker.

Scriptw uses [Goose code](../src/scriptw/web.goose) to emit the worker’s `Request`, `Response`, `Headers`, `waitUntil` and storage methods as Wasm. It shares the [URL implementation](../src/dd_url.js) and [readable streams](../src/dd_readable.js) with the default runtime.

Use `await request.arrayBuffer()` to read binary data. Both `Request` and `Response` support `formData()` for URL-encoded and multipart text fields. Multipart file uploads are unsupported. For direct HTTP requests without the front cache, return a `Response` with a `ReadableStream` of byte chunks. Use `new TextEncoder().encode(text)` to turn a string into a chunk. A slow reader pauses the next pull until the previous chunk drains.

At deployment, dd starts a short-lived compiler process to turn JavaScript into Wasm and, on supported hosts, native code. The server runs the initializer before publishing the worker. On restart or after module eviction, dd [loads the saved code](architecture.md#scriptw-artifacts) from `scriptw-artifacts/` under its data directory. Treat this directory as trusted executable code. You can delete it while the server is stopped and dd will rebuild it from saved deployments.

Each fetch has a 10 million fuel budget including any initialization, and each instance has a 64 MiB linear memory limit. The worker suspends for KV and Memory operations so Goose can check the binding and perform the operation.

Direct Scriptw HTTP requests without the front cache [reuse warm instances](architecture.md#wasm-and-scriptw) by default. A lazily built router can serve many requests. **Module globals can be shared across users.** Keep request data inside the handler and use KV or Memory for persistent state. Concurrent requests can land on separate instances. Each fetch gets fresh bindings, context, timers and a new `waitUntil` queue.

DD keeps up to eight instances and releases them after 60 seconds of inactivity. When all slots are occupied, it replaces the least recently used idle instance or waits if every slot is busy. Set `DD_SCRIPTW_IDLE_MS` to change the timeout in milliseconds. Use `0` to start each request from an isolated snapshot. Service calls, WebSocket events and requests routed through the front cache still use the isolated path.

Compiled code can outlive an idle instance. The server caches up to eight deployments and 24 MiB of Wasm bytes, plus their native code when available. Starting a new instance from cached code still runs the module initializer with fresh memory. A restart clears the cache.

On Linux x86-64, dd runs Scriptw workers as native code through the embedded Goose wtime compiler. Workers can suspend and resume during storage calls. Other platforms use the interpreter. Set `DD_SCRIPTW_NATIVE=0` to select the interpreter or `DD_SCRIPTW_NATIVE=required` to fail if native execution is unavailable. The default JavaScript VM and direct Wasm workers keep their existing execution paths.

For direct HTTP requests without the front cache, dd can run up to eight Scriptw requests concurrently. While one SQLite shard commits, other shards can serve requests. Ready KV writes or independent Memory commits on the same shard can share a disk sync. Native executors run another ready request while a guest waits for SQLite or a timer. `DD_SCRIPTW_THREADS` limits simultaneous tasks to 1–8 (default 1). For CPU-heavy work on Linux x86-64, `DD_SCRIPTW_CORES=2` overrides that limit and gives each executor its own wtime library. This costs more memory and can slow storage-heavy workloads. The optional `DD_SCRIPTW_TIMEOUT_MS` sets a deadline for scheduled fetches. A timed-out transaction may already have committed. See [scheduling and durability](architecture.md#scheduling-and-durable-kv-commits) for ordering and limits.

Scriptw supports `crypto.randomUUID()`, `setTimeout` and `clearTimeout`. Pending fetch and `waitUntil` promises can wait on timers during scheduled requests. Positive delays require a scheduled fetch. A synchronous service call, WebSocket callback or front-cache invocation cannot sleep. Without a configured deadline, cumulative timer waits are limited to 30 seconds per fetch.

Warm workers run every fetch, including byte-identical GETs. In isolated mode, dd can reuse a deterministic Scriptw result for byte-identical public GET requests. A KV read requires the same shard version and an idle shard. A repeated put or delete still takes a new version and waits for a full-sync commit. Set `DD_SCRIPTW_MEMO=0` to disable both [result and row reuse](architecture.md#scriptw-result-reuse). The private metric `dd_scriptw_reused_results` counts reused responses and mutation plans. The [storage bridge](../src/scriptw/storage.goose) lets a warm worker reuse one KV row and one Memory lookup after checking for queued writes and SQLite commits. The private counters `dd_scriptw_local_kv_reads` and `dd_scriptw_local_memory_reads` record reads that skipped a scheduler round trip. `dd_scriptw_memory_point_hits` also includes hits in the scheduler’s per-shard cache.

Use the default JavaScript runtime for `CompiledWasm` imports, outbound fetch, service clients and the Cache API. Scriptw buffers incoming bodies and requires a buffered response for service calls and the front cache. Default workers can call Scriptw workers through service bindings. A failed Scriptw compilation rejects the deployment and leaves the active version in place.

### Unicode and number formatting

The server and dev runtime use [Scriptw v0.2.0-preview.2](https://github.com/mewhhaha/scriptw/commit/1238f96f6676a2a218ba57d2a5a98d9e6079c61b) for `--scriptw` deployments. The default JavaScript runtime remains the Goose ES VM. The example below uses private fields, generators, Unicode normalization and `Intl.NumberFormat`.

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
