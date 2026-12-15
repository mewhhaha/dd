# Runtime architecture

The server runs as one native process. The HTTP loop owns worker metadata and sockets. Scriptw and SQLite workers communicate through typed Goose queues and a nonblocking notification pipe.

```mermaid
flowchart LR
  Loop[Goose event loop] -->|fetch| Guest[Scriptw and Goose wtime]
  Guest -->|suspended KV request| Loop
  Loop -->|shard batch| Pool[Goose SQLite workers]
  Pool -->|full sync| DB[SQLite]
  Pool -->|completion| Loop
  Loop -->|ready sockets| TCP[POSIX poll]
```

## Compilation pipeline

`build.sh` uses `goosew --target c` for `dd_server`, `dd_dev_runtime`, `dd` and `dd_storage_bench`. The native backend supports Goose threads and typed channels. [The build helper](../scripts/build-native.py) compiles the emitted runtime and program units separately, hashes their preprocessed source and compiler settings, and links the objects with the C adapters.

On Linux x86-64, [the guest build](../scripts/build-guest.py) adds dd’s [Goose driver](../src/guest/driver.goose) to the pinned wtime embedding library. It uses `goosew` and `wtime-aot` to build the library and its private linker. The server and dev runtime embed the resulting ELF image. The first Scriptw deployment loads it using `memfd_create` and `/proc/self/fd`. Hosts without those facilities can use the interpreter. No compiler or separate shared object needs to be installed at runtime.

For standalone tests, `goosew --target wasm-direct --wasm-bundled-host --wasm-memory64` emits `dd_test.wasm` and `wtime-aot` produces a zero-libc executable. The `wtime-preview` target bootstraps the Goose version of that compiler with the pinned release.

## Runtime layers

### 1. HTTP/1.1 & WebSocket transport (`src/dd_http.goose`, `src/dd_conn.goose`)
- The Goose event loop builds a `tcp::PollSet` for the listeners and active connections. A generation counter distinguishes a new connection from an earlier one that used the same file descriptor.
- Full HTTP/1.1 parser & serializer supporting keep-alive, `Content-Length`, and chunked transfer encoding.
- In `dd_dev_runtime`, full-duplex incremental chunked streaming (`http_parse_headers` + per-connection byte-streaming chunk decoder + `Transfer-Encoding: chunked` streaming responses) delivers request chunks to `request.body` before upload EOF and cancels worker `ReadableStream`s immediately on client disconnect or abort.
- RFC 6455 WebSocket handshake (`SHA-1` + `258EAFA5-E914-47DA-95CA-C5AB0DC85B11`), masked client frame unmasking, text/binary/ping/pong/close handling, and durable socket wake dispatch.

### 2. Storage & durability (`src/dd_storage.goose`, `src/sqlite/host.goose`)
- Uses SQLite in WAL mode for disk databases with a 500 ms busy timeout, `PRAGMA synchronous = FULL`, `PRAGMA foreign_keys = ON`, and 8-attempt bounded backoff retries on busy/locked conflicts.
- `control.db`: persists deployments, active worker pointers, temporary expiration metadata, and scoped deploy tokens (SHA-256 hashed secrets).
- `state/shard-00.db` through `state/shard-31.db`: 32 fixed state shards routed deterministically via SHA-256 of `(worker, binding, key)`.
  - Persisted `state_floor` table enforces a monotonic version floor across crashes and restarts.
  - KV implements write-last semantics with monotonic versions and TTL expiration.
  - Keyed Memory implements atomic transactions (`atomic` / `read`), structured value persistence (`Date`, `Map`, `Set`, `RegExp`, `BigInt`, `Uint8Array`, `ArrayBuffer`, cyclic graphs), idempotency key replay, and outbox/socket effect persistence.
- `cache.db`: persists Cache API entries with Vary header metadata and expiration timestamps.

### 3. Worker execution

`src/dd_worker.goose` prepares a candidate before updating the active deployment in SQLite. Deployment, restore and rollback all validate the source and build the executable worker. The server publishes the new in-memory entry after the database operation succeeds.

#### Wasm and Scriptw

`src/dd_wasm.goose` embeds the Goose interpreter from [wtime #7](https://github.com/mewhhaha/wtime/pull/7) and the Goose compiler from [Scriptw #57](https://github.com/mewhhaha/scriptw/pull/57). [NOTICE](../NOTICE) records the source revisions and licenses.

- Direct and service requests to Wasm workers share the same interpreter and response handling. A pure Wasm module exports `memory`, optionally `dd_alloc(i32) -> i32`, and either `dd_handle(i32, i32) -> i64` or `dd_fetch(i32, i32) -> i64`. The low 32 bits of the return value hold the response pointer and the high 32 bits hold its length.
- Each Wasm request gets a fresh store. A worker retains the module index and its pool identity. Before compiling another module, dd resets the pool if it holds 16 modules, 500,000 instructions or 16 MiB of module bytes. The next request for an evicted worker recompiles from its saved binary, even if a different worker has reused the index.
- The embedded sources under `src/wtime/` follow the imports of upstream `runtime.exec`, with internal imports qualified by `wtime.`. In `runtime/exec.goose`, dd dispatches local variable operations, i32 constants, addition and subtraction directly for fuel-metered workers. Each still goes through the instruction fuel and operand stack checks.
- For `config.runtime = "scriptw"`, dd compiles the worker with `dd_url.js`, the shared JavaScript implementation of `URL` and `URLSearchParams`. Both versions of Scriptw lower the default export to a handler. The initializer checks that the handler has a callable `fetch` method.
- [The Goose web adapter](../src/scriptw/web.goose) emits Wasm for `Request`, `Response`, `Headers`, buffered body methods, the KV bindings and `waitUntil`. The compiler interns binding names as data and assigns each KV method a binding index and operation. Extracting a method preserves its binding. The worker suspends for KV only. Goose checks access on every operation. The adapter runs queued promise jobs and checks the handler result and background tasks before writing the response. A rejection or unresolved promise fails the request.
- Linux x86-64 builds run validated Scriptw output through wtime’s native Store ABI 5 by default. Lanes running the same deployment can share the compiled module. Each lane owns its own store, memory and stacks. A native compile or loader failure can fall back to interpretation before execution starts. A guest trap fails the current request without replaying effects. `DD_SCRIPTW_NATIVE=required` disables fallback and `DD_SCRIPTW_NATIVE=0` selects interpretation.
- The driver intercepts the exported `dd_bridge` tag and returns its seven arguments to the Goose thread. Ordinary Wasm stack switches stay inside wtime. During a KV wait the native frame retains the stack, remaining fuel and any nested fiber chain. The driver resumes with the reply status and handles the guest’s `bridge_read` import through the same bounds-checked host interface as the interpreter. wtime serializes entry into its embedding library. No call holds that lock while waiting for SQLite.
- The executing lane validates generated Wasm under the untrusted worker limits before initialization. Only the interpreter builds and keeps decoded instruction pools. A native lane can retain a validated module from a live lane for the same deployment ID. The HTTP loop reserves the reference, and the worker thread enters wtime. On a miss in both the registry and module cache, dd rebuilds from the stored source and binding names.
- The server keeps up to four recently used native modules in the process. A match requires identical bundled JavaScript and ordered binding names. The compiler, adapter and native profile are fixed for the process lifetime. The cache accepts inputs up to 1 MiB and combined mapped code and serialized image sizes up to 32 MiB per entry, plus linker and export metadata. It retains a separate linker without a store. Redeployments receive a fresh ID and rerun initialization. After a lane changes workers, an exact cache hit can also avoid recompiling the evicted worker. Restarting clears the cache.
- After deterministic native initialization, the synchronous deployment lane offers one pristine store to the first public request for that deployment ID. The receiving lane takes exclusive ownership, binds its own interrupt word and starts with the fuel remaining after initialization. The service lane keeps a separate handle. Changing deployments discards an unclaimed store. Other lanes initialize their own private stores, and suspended requests keep their stores until the server returns the authorized KV result.
- A native worker can snapshot up to 4 MiB of linear memory plus numeric globals and remaining fuel. The native driver discards pages grown during fetch and restores the original memory bounds. If the OS cannot reset those pages, the next request uses a fresh instance. The interpreter retains up to 2 MiB for Scriptw and retires a store on growth. Clock reads and logs during initialization, random state changes, live continuations, traps or errors force fresh initialization. Clock reads and logs during fetch prevent response reuse but allow restoration of a clean pre-fetch snapshot. The interpreter retires stores after 64 requests. Native stores also check for retained exception pages and live fiber handles before restoring, and retire after at most 1,024 requests.
- [The HTTP adapter](../src/scriptw/http.goose) decodes both direct and service calls into a `Request`. A leading zero precedes length-prefixed method, URL, body and alternating header names and values. Responses start with status and header count, then pairs of strings and the remaining body bytes. Counts and lengths use little-endian u32. Both sides check lengths and Goose validates returned headers before writing HTTP. For service calls, `scriptw_service` converts the ES runtime’s JSON and base64 envelope to the same binary frame and converts the reply back.
- With the standard compiler, async functions without an await settle their promise directly through the same exception handler as suspended functions.
- The standard compiler parses JSON directly from the UTF-8 input. It passes the cursor between Wasm functions and builds small objects in one allocation. Wider objects use a temporary index to resolve duplicate names while preserving insertion order. Serialization measures the encoded fields before copying them into one output string. The number parser retains up to 18 significant decimal digits, so extreme values may round differently from other engines. Escaped surrogate pairs decode to a single scalar and isolated surrogates become U+FFFD.

#### Scriptw preview

`./build.sh scriptw-preview` assembles an independent source tree under `out/scriptw-preview`. [The preparation script](../scripts/prepare-scriptw-preview.py) adapts the pinned upstream compiler to dd's namespace and omits the CLI and filesystem module loader. The [preview compiler](../src/scriptw/preview/compiler.goose) requires a bundled module and rejects imports, re-exports and top-level await. The [adapter](../src/scriptw/preview/adapter.goose) drains Scriptw's promise jobs and uses Wasm stack switching for the KV bridge. Both builds share the web API implementations, HTTP encoding and Goose scheduler.

The preview's Unicode, locale and calendar tables raise the initial memory footprint to about 1.9 MB for a small worker. The preview uses the same snapshot policy as the standard compiler. Its compiler also checks for pending timers before permitting reuse.

#### Scriptw result reuse

`src/dd_memo.goose` keeps up to 64 results for the direct Scriptw path in process memory. Goose records a fingerprint on first sight and starts tracking results when it sees that fingerprint again. A hash selects a candidate. The entire HTTP request, including Host and every header, must match a previously validated request byte for byte. The worker must still be public and active at the same generation. Only bodyless public keep-alive GETs with a 200 response qualify. Authorization, Proxy-Authorization, Cookie, Cache-Control and Pragma on the request, or Set-Cookie or Cache-Control on the response, prevent reuse. The request, serialized guest input and mutation are each limited to 4 KiB for reuse. The response limit is 16 KiB.

A candidate must finish in a resettable realm without clock reads, random number generation or console output. Goose accounts for each bridge suspension. It can reuse a pure response, a response dependent on one successful KV get, or the computation around one successful put or delete. Multiple operations, missing rows and failed calls do not qualify.

- A cached read requires the same version on the local shard and no queued or in-flight operations there. Each shard can also retain one KV row of up to 16 KiB including binding and key, subject to the same checks. This lets a different request execute the worker and read the row without scheduling another database lookup. For disk shards, both checks also require an unchanged SQLite `PRAGMA data_version` on the same connection. This detects commits from other connections. The server samples the counter before submitting the original read, so a concurrent commit can cause a cache miss.
- For a repeated mutation, Goose queues the saved binding, key and value in shard order and waits for a new commit before returning the saved response. On failure it runs the handler with the original input and supplies the rejection at the first suspension so the worker can handle it without issuing the mutation twice.

Set `DD_SCRIPTW_MEMO=0` to disable both tables. The private counter `dd_scriptw_reused_results` includes responses and queued mutation plans. It excludes row hits during fresh worker execution.

#### Scheduling and durable KV commits

`src/dd_scheduler.goose` tracks up to eight direct Scriptw fetches across HTTP connections. Each socket has at most one outstanding fetch. The server pauses admission when all slots are occupied or their combined input reaches 8 MiB. It leaves further requests buffered on their sockets and retries them in order as capacity returns. Pipelined responses stay in order even when the client has finished sending.

Each slot starts a Goose thread on demand. A separate thread handles synchronous initialization and service calls. [The executor](../src/runtime/executor.goose) uses a typed queue of permits to limit simultaneous scheduled guest execution. `DD_SCRIPTW_THREADS` sets the permit count from 1 to 8, defaulting to 1. A suspended guest returns its permit while awaiting KV and reacquires one before resuming.

`DD_SCRIPTW_TIMEOUT_MS` optionally sets a monotonic deadline from 1 to 86,400,000 ms for a scheduled fetch. The interpreter checks every 16,384 instructions. The event loop sets a per-slot interrupt word for running native guests, which poll at function entries and loops. Both paths check around KV suspension and resumption. Compilation and store creation can delay the timeout response. Queued work wakes the event loop on expiry. A queued mutation is cancelled before submission. A submitted SQLite transaction finishes before the server replies. HTTP 504 therefore does not imply rollback. Fuel limits remain active independently.

Goose checks each binding and queues operations in the order they reach the bridge on that shard. Consecutive puts and deletes can share a transaction. An uninterrupted sequence of mutations to the same worker, binding and key reserves one version per command and persists only the final row in the transaction. Reads never cross a queued mutation. Identical adjacent gets within one batch share a single lookup. A read followed by a write in a worker is still two separate operations.

Four Goose threads handle read and write batches. The event loop lends each connection to one batch at a time. Each connection caches up to 64 statements. Under `BEGIN IMMEDIATE`, a write group reserves consecutive versions above both the cached and persisted floors. Every upsert must change one row. A failed group rolls back together. The server resumes writers after the full-sync commit or a reported failure. Independent shards can commit concurrently.

Background tasks publish their results to bounded queues and signal a shared pipe watched by the HTTP event loop. Goose drains notifications before checking the queues and resumes whichever requests are ready. The private `/metrics` endpoint counts overlapping scheduled requests (`dd_scriptw_parallel_requests`) and successful multi-write transactions (`dd_kv_group_commits`).

First use of a shard still opens the database and restores its floor on the server thread. CPU work on that thread can delay polling. Deployments, checkpoints, shutdown and synchronous handlers that need shared storage wait for active fetches. Front-cache workers, WebSockets, service calls and the development runtime retain synchronous dispatch.

#### Default JavaScript runtime
- Hosts a pure-Goose ES202x + WebAssembly VM (`src/es_*.goose`) with generational/mark-sweep + text-compacting GC (`es_gc.goose`) invoked between requests.
- Supports ES multi-module graphs (`ESModule`, `Json`, `Text`, `Data`, `CompiledWasm`), service bindings to JS, Scriptw and pure Wasm workers, static assets with `_headers` glob rules, `ctx.waitUntil`, WebCrypto (`src/platform/crypto.goose`), and native AOT-accelerated UTF-8/Base64/TypedArray linear buffer ops.
- `dd_dev_runtime` implements the `--stdio` NDJSON control protocol and per-worker loopback `127.0.0.1:0` HTTP/WebSocket listeners expected by `packages/dd-vite`, preserving listener ports across hot redeploys and reporting live `DdRuntimeWorkerStats`.

### 4. Platform and host boundaries

The server, development runtime and CLI import only the modules they use. The platform modules have no dependencies on dd application code. The table shows where to change each interface and its implementation.

| Concern | Goose interface and responsibilities | Native implementation |
| --- | --- | --- |
| Process and TCP | `src/platform/process.goose`, `tcp.goose` handle exit, signals, address parsing, connection IDs and poll sets | `host/native/posix.c` calls POSIX socket, poll and signal functions. The same adapter signals background completions |
| Outbound HTTP | `src/platform/http.goose` validates requests, sets redirect limits and selects headers for the decoded response | `host/native/curl.c` reuses a libcurl connection pool for synchronous HTTP and HTTPS |
| WebCrypto | `src/platform/crypto.goose` decodes byte strings, validates parameters and allocates results | `host/native/crypto.c` uses OpenSSL for digests, HMAC, AES-GCM, PBKDF2 and HKDF |
| Local SQL | `src/sqlite/host.goose` binds parameters, decodes rows, retries lock conflicts and performs batches. `dd_storage.goose` owns schemas and version floors | `host/native/sqlite.c` calls SQLite and caches prepared statements |
| Scriptw | `src/scriptw/host.goose` manages wtime stores, worker threads, continuations and snapshot restoration | `src/guest/driver.goose` drives native wtime. `host/native/guest.c` loads it and manages handle lifetimes and interrupt words |

Native calls borrow Goose slices for the duration of a call. SQLite copies bound values. The worker stores receive only the imports linked by the corresponding Goose adapter.
