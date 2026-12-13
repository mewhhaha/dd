# Runtime architecture

`dd` is written in Goose (`src/`) and compiled with `goosew` (Direct WebAssembly memory64) and `wtime-aot` into ahead-of-time native x86-64/aarch64 code.

```mermaid
flowchart LR
  Goose[Goose Sources src/*.goose] -->|goosew wasm-direct memory64| Wasm[out/*.wasm]
  Wasm -->|wtime-aot --precompile| AOT[out/*.wtaot]
  Wasm -->|wtime-aot --backend x64| ELF[out/dd_test standalone ELF]
  AOT --> Host[Thin dd-host runner]
  Host --> Turso[Local Turso control.db + 32 state shards + cache.db]
  Host --> Net[Non-blocking POSIX TCP/poll + reqwest + aws-lc-rs]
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
- Non-blocking TCP connection slab pool driven by `dd_net_poll` (`libc::poll`).
- Full HTTP/1.1 parser & serializer supporting keep-alive, `Content-Length`, and chunked transfer encoding.
- In `dd_dev_runtime`, full-duplex incremental chunked streaming (`http_parse_headers` + per-connection byte-streaming chunk decoder + `Transfer-Encoding: chunked` streaming responses) delivers request chunks to `request.body` before upload EOF and cancels worker `ReadableStream`s immediately on client disconnect or abort.
- RFC 6455 WebSocket handshake (`SHA-1` + `258EAFA5-E914-47DA-95CA-C5AB0DC85B11`), masked client frame unmasking, text/binary/ping/pong/close handling, and durable socket wake dispatch.

### 2. Storage & durability (`src/dd_storage.goose`, `host/src/db.rs`)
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

`src/dd_wasm.goose` embeds the Goose interpreter from [wtime #7](https://github.com/mewhhaha/wtime/pull/7) and the Goose compiler from [Scriptw #57](https://github.com/mewhhaha/scriptw/pull/57). [NOTICE](../NOTICE) records the source revisions and licenses. The released wtime-aot toolchain still compiles dd itself.

- Direct and service requests to Wasm workers share the same interpreter and response handling. A pure Wasm module exports `memory`, optionally `dd_alloc(i32) -> i32`, and either `dd_handle(i32, i32) -> i64` or `dd_fetch(i32, i32) -> i64`. The low 32 bits of the return value hold the response pointer and the high 32 bits hold its length.
- For `config.runtime = "scriptw"`, dd combines `dd_url.js`, `dd_scriptw.js` and the worker source. Scriptw lowers the default export to a handler, emits Wasm with stack switching for pending awaits, and exposes initialization and invocation functions. The host resolves text KV operations against the deployed worker and its declared bindings.
- wtime decodes and validates the module at deployment. The process periodically clears its decoded module pool and can reconstruct entries from the worker binaries. Every request starts with a new store and fuel budget. For consecutive calls to one Scriptw module, dd can copy its initialized memory and globals from a single cached image. Initialization with continuations or more than 4 MiB of populated pages skips this optimization.

#### Default JavaScript runtime
- Hosts a pure-Goose ES202x + WebAssembly VM (`src/es_*.goose`) with generational/mark-sweep + text-compacting GC (`es_gc.goose`) invoked between requests.
- Supports ES multi-module graphs (`ESModule`, `Json`, `Text`, `Data`, `CompiledWasm`), service bindings to JS, Scriptw and pure Wasm workers, static assets with `_headers` glob rules, `ctx.waitUntil`, WebCrypto (`aws-lc-rs`), and native AOT-accelerated UTF-8/Base64/TypedArray linear buffer ops.
- `dd_dev_runtime` implements the `--stdio` NDJSON control protocol and per-worker loopback `127.0.0.1:0` HTTP/WebSocket listeners expected by `packages/dd-vite`, preserving listener ports across hot redeploys and reporting live `DdRuntimeWorkerStats`.

### 4. Minimal host bridge (`host/src/`)
- Only 19 small `env::dd_*` primitives bridge POSIX TCP/poll (`net.rs`), local Turso SQL (`db.rs`), outbound HTTPS (`reqwest` in `net.rs`), and WebCrypto (`aws-lc-rs` in `crypto.rs`) plus standard Goose OS/math imports (`main.rs`, `float.rs`).
