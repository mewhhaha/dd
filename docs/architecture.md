# Runtime architecture

`dd` is written in Goose (`src/`) and compiled with `goosew` (Direct WebAssembly memory64) and `wtime-aot` into ahead-of-time native x86-64/aarch64 code.

```mermaid
flowchart LR
  Goose[Goose Sources src/*.goose] -->|goosew wasm-direct memory64| Wasm[out/*.wasm]
  Wasm -->|wtime-aot --precompile| AOT[out/*.wtaot]
  Wasm -->|wtime-aot --backend x64| ELF[out/dd_test standalone ELF]
  AOT --> Host[Thin dd-host runner]
  Host --> Turso[Local Turso control.db + 32 state shards + cache.db]
  Host --> Native[Native adapters]
  Native --> POSIX[TCP and poll]
  Native --> Curl[libcurl]
  Native --> EVP[OpenSSL libcrypto]
```

## Compilation pipeline

- **Hosted binaries (`dd_server`, `dd_dev_runtime`, `dd` CLI)**:
  1. `goosew` compiles Goose source modules (plus the embedded JavaScript adapters) into Direct WebAssembly memory64 modules (`out/*.wasm`) using an incremental build cache (`out/goose-cache`).
  2. `dd-host --precompile` compiles each `.wasm` module to native machine code via `wtime-aot` (`wtime-aot-host`) with both a module cache (`out/*.wtaot`) and incremental function cache (`out/aot-inc`).
  3. Wrapper scripts (`out/dd_server`, `out/dd_dev_runtime`, `out/dd`) load the precompiled `.wtaot` directly in milliseconds.
- **Standalone zero-libc test binary (`out/dd_test`)**:
  - `src/dd_test.goose` compiles directly via `goosew --target wasm-direct --wasm-bundled-host --wasm-memory64` and `wtime-aot --backend x64` into a statically linked ELF binary with no host runner or libc dependency.

## Runtime layers

### 1. HTTP/1.1 & WebSocket transport (`src/dd_http.goose`, `src/dd_conn.goose`)
- The Goose event loop builds a `tcp::PollSet` for the listeners and active connections. A generation counter distinguishes a new connection from an earlier one that used the same file descriptor.
- Full HTTP/1.1 parser & serializer supporting keep-alive, `Content-Length`, and chunked transfer encoding.
- In `dd_dev_runtime`, full-duplex incremental chunked streaming (`http_parse_headers` + per-connection byte-streaming chunk decoder + `Transfer-Encoding: chunked` streaming responses) delivers request chunks to `request.body` before upload EOF and cancels worker `ReadableStream`s immediately on client disconnect or abort.
- RFC 6455 WebSocket handshake (`SHA-1` + `258EAFA5-E914-47DA-95CA-C5AB0DC85B11`), masked client frame unmasking, text/binary/ping/pong/close handling, and durable socket wake dispatch.

### 2. Storage & durability (`src/dd_storage.goose`, `host/src/turso.rs`)
- Uses the local `turso` crate directly (never `libsql`) with `busy_timeout(5s)`, `PRAGMA synchronous = FULL`, `PRAGMA foreign_keys = ON`, and 8-attempt bounded backoff retries on busy/locked conflicts.
- `control.db`: persists deployments, active worker pointers, temporary expiration metadata, and scoped deploy tokens (SHA-256 hashed secrets).
- `state_00.db`..`state_31.db`: 32 fixed state shards routed deterministically via SHA-256 of `(worker, binding, key)`.
  - Persisted `state_floor` table enforces a monotonic version floor across crashes and restarts.
  - KV implements write-last semantics with monotonic versions and TTL expiration.
  - Keyed Memory implements atomic transactions (`atomic` / `read`), structured value persistence (`Date`, `Map`, `Set`, `RegExp`, `BigInt`, `Uint8Array`, `ArrayBuffer`, cyclic graphs), idempotency key replay, and outbox/socket effect persistence.
- `cache.db`: persists Cache API entries with Vary header metadata and expiration timestamps.

### 3. Worker execution

`src/dd_worker.goose` prepares a candidate before updating the active deployment in Turso. Deployment, restore and rollback all validate the source and build the executable worker. The server publishes the new in-memory entry after the database operation succeeds.

#### Wasm and Scriptw

`src/dd_wasm.goose` embeds the Goose interpreter from [wtime #7](https://github.com/mewhhaha/wtime/pull/7) and the Goose compiler from [Scriptw #57](https://github.com/mewhhaha/scriptw/pull/57). [NOTICE](../NOTICE) records the source revisions and licenses. The hosted binaries link the Rust `wtime-aot-host` and `wtime-aot-rt` crates through `dd-host`. The Goose branch supplies a standalone compiler and a C API. Moving the launcher would also require porting the incremental cache, import bindings and Scriptw suspension and resumption. The `wtime-preview` build exercises the standalone Goose compiler independently.

- Direct and service requests to Wasm workers share the same interpreter and response handling. A pure Wasm module exports `memory`, optionally `dd_alloc(i32) -> i32`, and either `dd_handle(i32, i32) -> i64` or `dd_fetch(i32, i32) -> i64`. The low 32 bits of the return value hold the response pointer and the high 32 bits hold its length.
- Each Wasm request gets a fresh store. A worker retains the module index and its pool identity. Before compiling another module, dd resets the pool if it holds 16 modules, 500,000 instructions or 16 MiB of module bytes. The next request for an evicted worker recompiles from its saved binary, even if a different worker has reused the index.
- The embedded sources under `src/wtime/` follow the imports of upstream `runtime.exec`, with internal imports qualified by `wtime.`. In `runtime/exec.goose`, dd dispatches local variable operations, i32 constants, addition and subtraction directly for fuel-metered workers. Each still goes through the instruction fuel and operand stack checks.
- For `config.runtime = "scriptw"`, dd compiles the worker with `dd_url.js`, the shared JavaScript implementation of `URL` and `URLSearchParams`. Both versions of Scriptw lower the default export to a handler. The initializer checks that the handler has a callable `fetch` method.
- [The Goose web adapter](../src/scriptw/web.goose) emits Wasm for `Request`, `Response`, `Headers`, buffered body methods, the KV bindings and `waitUntil`. The compiler interns binding names as data and assigns each KV method a binding index and operation. Extracting a method preserves its binding. The worker suspends for KV only. Goose checks access on every operation. The adapter runs queued promise jobs and checks the handler result and background tasks before writing the response. A rejection or unresolved promise fails the request.
- wtime decodes and validates the module at deployment. The Scriptw adapter compiles it with wtime-aot and runs the initializer before publication. It caches up to 16 compiled modules with a combined Wasm input limit of 16 MiB. Goose assigns a process-local ID before initialization and keeps the original source and binding names. On a cache miss the host asks Goose to rebuild the module before executing any worker code. Resuming a suspended operation uses its existing instance, even after eviction. The primary slot caches up to 16 reset instances. Each of the other seven slots keeps at most one. A reset instance is reused only for the exact compiled plan that created it. Requests suspend for Goose to check binding access and run KV operations. Goose extracts binding names at deployment and still scopes each operation to the active worker.
- The first request snapshots linear memory and numeric globals after initialization. The snapshot also records the remaining fuel so each request pays for initialization. An initializer that reads a clock, produces console output, exceeds the snapshot limit (1 MiB for the standard compiler, 2 MiB for the preview) or leaves a continuation active requires fresh instantiation. The compiler can reserve one extra 64 KiB page for request allocations before snapshotting.
- After a successful call, the host restores the snapshot and clears per-request data. A trap, failed fetch, memory growth, changed continuation table size or occupied continuation slot discards the instance. The host retires an instance after at most 1,024 reuses. The function table is immutable. The standard compiler uses a monotonic allocator within a request. Fresh Wasm pages are zeroed, and restoring the snapshot also restores the unused heap. wtime scrubs continuation stacks before reuse and keeps the top 16 KiB resident per available stack, with up to 32 warm slots.
- [The HTTP adapter](../src/scriptw/http.goose) decodes both direct and service calls into a `Request`. A leading zero precedes length-prefixed method, URL, body and alternating header names and values. Responses start with status and header count, then pairs of strings and the remaining body bytes. Counts and lengths use little-endian u32. Both sides check lengths and Goose validates returned headers before writing HTTP. For service calls, `scriptw_service` converts the ES runtime’s JSON and base64 envelope to the same binary frame and converts the reply back.
- With the standard compiler, async functions without an await settle their promise directly through the same exception handler as suspended functions.
- The standard compiler parses JSON directly from the UTF-8 input. It passes the cursor between Wasm functions and builds small objects in one allocation. Wider objects use a temporary index to resolve duplicate names while preserving insertion order. Serialization measures the encoded fields before copying them into one output string. The number parser retains up to 18 significant decimal digits, so extreme values may round differently from other engines. Escaped surrogate pairs decode to a single scalar and isolated surrogates become U+FFFD.

#### Scriptw preview

`./build.sh scriptw-preview` assembles an independent source tree under `out/scriptw-preview`. [The preparation script](../scripts/prepare-scriptw-preview.py) adapts the pinned upstream compiler to dd's namespace and omits the CLI and filesystem module loader. The [preview compiler](../src/scriptw/preview/compiler.goose) requires a bundled module and rejects imports, re-exports and top-level await. The [adapter](../src/scriptw/preview/adapter.goose) drains Scriptw's promise jobs and uses Wasm stack switching for the KV bridge. Both builds share the web API implementations, HTTP encoding and Goose scheduler.

The preview's Unicode, locale and calendar tables raise the initial memory footprint to about 1.9 MB for a small worker. During snapshot creation the compiler's `dd_lookup_table` export identifies large read-only ranges. The host checks their order and bounds and leaves them in place. It restores all remaining memory and numeric globals between calls. A pending timer or a changed random generator state also prevents instance reuse. The request memory and fuel limits are unchanged.

#### Scriptw result reuse

`src/dd_memo.goose` keeps up to 64 results for the direct Scriptw path in process memory. Goose records a fingerprint on first sight and starts tracking results when it sees that fingerprint again. A hash selects a candidate. The entire HTTP request, including Host and every header, must match a previously validated request byte for byte. The worker must still be public and active at the same generation. Only bodyless public keep-alive GETs with a 200 response qualify. Authorization, Proxy-Authorization, Cookie, Cache-Control and Pragma on the request, or Set-Cookie or Cache-Control on the response, prevent reuse. The request, serialized guest input and mutation are each limited to 4 KiB for reuse. The response limit is 16 KiB.

A candidate must finish in a resettable realm without clock reads, random number generation or console output. Goose accounts for each bridge suspension. It can reuse a pure response, a response dependent on one successful KV get, or the computation around one successful put or delete. Multiple operations, missing rows and failed calls do not qualify.

- A cached read requires the same version on the local shard and no queued or in-flight operations there. Each shard can also retain one KV row of up to 16 KiB including binding and key, subject to the same checks. This lets a different request execute the worker and read the row without scheduling another database lookup. Both forms of read reuse rely on Turso's exclusive file lock and turn off when `LIMBO_DISABLE_FILE_LOCK` is set.
- For a repeated mutation, Goose queues the saved binding, key and value in shard order and waits for a new commit before returning the saved response. On failure it runs the handler with the original input and supplies the rejection at the first suspension so the worker can handle it without issuing the mutation twice.

Set `DD_SCRIPTW_MEMO=0` to disable both tables. The private counter `dd_scriptw_reused_results` includes responses and queued mutation plans. It excludes row hits during fresh worker execution.

#### Scheduling and durable KV commits

`src/dd_scheduler.goose` tracks up to eight direct Scriptw fetches across HTTP connections. Each socket has at most one outstanding fetch. The server pauses admission when all slots are occupied or their combined input reaches 8 MiB. It leaves further requests buffered on their sockets and retries them in order as capacity returns. Pipelined responses stay in order even when the client has finished sending.

`DD_SCRIPTW_THREADS` selects 1–8 execution threads including the server thread. The default runs JavaScript on the server thread. A one-off request without KV bindings can finish inline. Higher values allow CPU work to run in parallel. Each slot stays on one thread for all suspensions. Compiled code is shared. Each invocation has its own globals, linear memory, fuel and bridge replies.

Goose checks each binding and queues operations in the order they reach the bridge on that shard. Consecutive puts and deletes can share a transaction. An uninterrupted sequence of mutations to the same worker, binding and key reserves one version per command and persists only the final row in the transaction. Reads never cross a queued mutation. Identical adjacent gets within one batch share a single lookup. A read followed by a write in a worker is still two separate operations.

The Turso adapter lends each shard connection to one batch at a time. Goose supplies the SQL and parameters. The server polls a read batch once and collects a ready result immediately. If the read is pending, a background thread continues the same future, including any lock backoff. Writes always run on background threads. A synchronous filesystem operation inside the first poll can still delay the server loop. Under `BEGIN IMMEDIATE`, a write group reserves consecutive versions above both the cached and persisted floors. Every upsert must change one row. A failed group rolls back together. The server resumes writers after the full-sync commit or a reported failure. Independent shards can commit concurrently.

Background tasks publish their results to bounded queues and signal a shared socket watched by the HTTP event loop. Goose drains notifications before checking the queues and resumes whichever requests are ready. The private `/metrics` endpoint counts overlapping scheduled requests (`dd_scriptw_parallel_requests`) and successful multi-write transactions (`dd_kv_group_commits`).

First use of a shard still opens the database and restores its floor on the server thread. CPU work on that thread can delay polling. Deployments, checkpoints, shutdown and synchronous handlers that need shared storage wait for active fetches. Front-cache workers, WebSockets, service calls and the development runtime retain synchronous dispatch.

#### Default JavaScript runtime
- Hosts a pure-Goose ES202x + WebAssembly VM (`src/es_*.goose`) with generational/mark-sweep + text-compacting GC (`es_gc.goose`) invoked between requests.
- Supports ES multi-module graphs (`ESModule`, `Json`, `Text`, `Data`, `CompiledWasm`), service bindings to JS, Scriptw and pure Wasm workers, static assets with `_headers` glob rules, `ctx.waitUntil`, WebCrypto (`src/platform/crypto.goose`), and native AOT-accelerated UTF-8/Base64/TypedArray linear buffer ops.
- `dd_dev_runtime` implements the `--stdio` NDJSON control protocol and per-worker loopback `127.0.0.1:0` HTTP/WebSocket listeners expected by `packages/dd-vite`, preserving listener ports across hot redeploys and reporting live `DdRuntimeWorkerStats`.

### 4. Platform and host boundaries

The server, development runtime and CLI import only the modules they use. The platform modules have no dependencies on dd application code. The table shows where to change each interface and its implementation.

| Concern | Goose interface and responsibilities | Native implementation |
| --- | --- | --- |
| Process and TCP | `src/platform/process.goose`, `tcp.goose` handle exit, signals, address parsing, connection IDs and poll sets | `host/native/posix.c` calls POSIX socket, poll and signal functions. `host/src/wake.rs` signals background completions |
| Outbound HTTP | `src/platform/http.goose` validates requests, sets redirect limits and selects headers for the decoded response | `host/native/curl.c` reuses a libcurl connection pool for synchronous HTTP and HTTPS |
| WebCrypto | `src/platform/crypto.goose` decodes byte strings, validates parameters and allocates results | `host/native/crypto.c` uses OpenSSL for digests, HMAC, AES-GCM, PBKDF2 and HKDF |
| Local SQL | `src/turso/host.goose` exposes SQL operations to `dd_storage.goose`, which owns schemas, transactions and version floors | `host/src/turso.rs` owns connections, cached statements, bounded retries, batch execution and the lazy Tokio runtime |
| Scriptw | `src/scriptw/host.goose` exposes compilation and execution to `dd_wasm.goose` | `host/src/scriptw.rs` owns the native module cache, isolated wtime stores and snapshot restoration |

`host/src/main.rs` launches wtime and links imports. `host/src/goose.rs` implements standard Goose imports such as file access, clocks, arguments and math. `host/src/native.rs` checks memory64 slice ranges before lending them to C. Native calls finish before Goose can grow its memory. Worker stores use separate linkers and receive no native platform imports.
