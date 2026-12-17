# Runtime architecture

One native server process handles requests. When a Scriptw worker needs compilation, a short-lived child process handles it. The HTTP loop owns worker metadata and sockets. Scriptw, SQLite, compression and HTTP transfer workers communicate through typed Goose queues and a nonblocking notification pipe.

```mermaid
flowchart LR
  Loop[Goose event loop] -->|fetch| Guest[Scriptw and Goose wtime]
  Guest -->|suspended KV request| Loop
  Loop -->|shard batch| Pool[Goose SQLite workers]
  Pool -->|full sync| DB[SQLite]
  Pool -->|completion| Loop
  Loop -->|one pull at a time| JS[Default JS isolate pool]
  JS -->|outbound request| Transfers[Goose HTTP workers]
  Transfers -->|completion| Loop
  Loop -->|ready sockets| TCP[POSIX poll]
```

## Compilation pipeline

`build.sh` uses `goosew --target c` for `dd_server`, `dd_dev_runtime`, `dd` and `dd_storage_bench`. The native backend supports Goose threads and typed channels. [The build helper](../scripts/build-native.py) compiles the emitted runtime and program units separately, hashes their preprocessed source and compiler settings, and links the objects with the C adapters.

On Linux x86-64, [the guest build](../scripts/build-guest.py) adds dd’s [Goose driver](../src/guest/driver.goose) to the pinned wtime embedding library. It uses `goosew` and `wtime-aot` to build the library and its private linker. The server and dev runtime embed the resulting ELF image. The first Scriptw deployment loads it using `memfd_create` and `/proc/self/fd`. Hosts without those facilities can use the interpreter. No compiler or separate shared object needs to be installed at runtime.

For standalone tests, `goosew --target wasm-direct --wasm-bundled-host --wasm-memory64` emits `dd_test.wasm` and `wtime-aot` produces a zero-libc executable. On Linux x86-64 the build bootstraps Goose wtime-aot from the pinned release. CI also compiles and runs the same tests directly with the release.

## Runtime layers

### 1. HTTP/1.1 & WebSocket transport (`src/dd_http.goose`, `src/dd_conn.goose`)
- The Goose event loop builds a `tcp::PollSet` for the listeners and active connections. A generation counter distinguishes a new connection from an earlier one that used the same file descriptor.
- Each ready socket gets one read per turn. The input buffer is limited to the body limit plus 64 KiB for framing. Public request URLs use the server's configured `DD_PUBLIC_SCHEME`.
- The optional front cache stores a single buffered variant per deployment and URL. A hit requires matching request headers named by `Vary`. Requests with cookies or authorization bypass both reads and writes. The server skips storage for `Set-Cookie`, `Vary: *`, private responses and responses that forbid reuse. A namespace change leaves prior entries unused.
- Full HTTP/1.1 parser & serializer supporting keep-alive, `Content-Length`, and chunked transfer encoding.
- In `dd_dev_runtime`, full-duplex incremental chunked streaming (`http_parse_headers` + per-connection byte-streaming chunk decoder + `Transfer-Encoding: chunked` streaming responses) delivers request chunks to `request.body` before upload EOF and schedules cancellation of worker `ReadableStream`s on client disconnect or abort.
- RFC 6455 WebSocket handshake (`SHA-1` + `258EAFA5-E914-47DA-95CA-C5AB0DC85B11`), masked client frame unmasking, text/binary/ping/pong/close handling, and durable socket wake dispatch.

#### Response compression

The [HTTP policy](../src/http_encoding.goose) selects a representation for each worker response delivered by `dd_server`, including direct Scriptw calls, the default VM, Wasm, front-cache hits and static assets. The front cache keeps the original bytes. Development transport, service calls inside the runtime, WebSocket frames and administrative responses bypass the encoder.

- The client’s [Accept-Encoding weights](https://www.rfc-editor.org/rfc/rfc9110.html#section-12.5.3) take priority. Ties prefer `br`, `zstd`, `gzip`, then `deflate`. A wildcard applies only to unlisted codings. Missing and empty fields select identity. If the client rules out identity and no supported variant is acceptable, the server returns 406. The worker retains control of an existing `Content-Encoding`.
- Text except `text/event-stream`, JSON, XML, structured JSON and XML types including SVG, JavaScript and Wasm are eligible. The server skips requests with `Range`, status 206, responses with a range or digest header, bodyless statuses and requests or responses with `Cache-Control: no-transform`. Set `DD_COMPRESSION=0` to disable automatic encoding.
- Eligible representations vary on `Accept-Encoding`. Encoded responses use a weak validator for a worker's strong ETag, drop byte-range advertising and compute the length from the encoded bytes. HEAD sends headers only. Buffered responses normally need at least 1,024 input bytes and savings of more than 32 bytes. When identity is forbidden, an acceptable coding can still be used below these thresholds.
- [Two Goose threads](../src/dd_encoding.goose) start on demand. Up to 16 buffered jobs and active streams combined can reserve capacity. Buffered jobs share a 16 MiB input budget including response headers. If capacity runs out, DD serves identity when allowed or returns 503. Workers return complete wire bytes to the event loop, which verifies the connection generation before writing and preserves pipeline order.
- Direct default JavaScript and Scriptw streams negotiate before sending headers, without a size threshold. The guest waits while the encoder flushes one application chunk and the socket drains. Only then can it supply the next chunk. The final job emits the codec trailer before the HTTP terminator. A failed stream closes the connection without a successful terminator.

### 2. Storage & durability (`src/dd_storage.goose`, `src/sqlite/host.goose`)
- Uses SQLite in WAL mode for disk databases with a 500 ms busy timeout, `PRAGMA synchronous = FULL`, `PRAGMA foreign_keys = ON`, and 8-attempt bounded backoff retries on busy/locked conflicts.
- `control.db`: persists deployments, active worker pointers, temporary expiration metadata, and scoped deploy tokens (SHA-256 hashed secrets).
- `state/shard-00.db` through `state/shard-31.db`: 32 fixed state shards routed deterministically via SHA-256 of `(worker, binding, key)`.
  - Persisted `state_floor` table enforces a monotonic version floor across crashes and restarts.
  - KV implements write-last semantics with monotonic versions and TTL expiration.
  - Keyed Memory implements atomic transactions (`atomic` / `read`), structured value persistence (`Date`, `Map`, `Set`, `RegExp`, `BigInt`, `Uint8Array`, `ArrayBuffer`, cyclic graphs), idempotency key replay, and outbox/socket effect persistence.
  - In both runtimes, `tx.emit(kind, payload)` stages a structured payload in the same SQLite transaction as the state changes. The outbox records the entity revision and the effect's position within the transaction. Replaying a command returns the saved result without adding effects. The outbox persists pending records. Delivery to external consumers is outside this implementation.
  - The default JavaScript VM reads the entity version and values in one SQLite statement. A failed snapshot read rejects before invoking the callback. A concurrent change before commit rejects `atomic` with `error.name === "MemoryConflictError"`. DD never reruns a callback automatically. Applications can retry the operation if their callback is safe to repeat.
- `cache.db`: persists Cache API entries with Vary header metadata and expiration timestamps.

### 3. Worker execution

`src/dd_worker.goose` prepares a candidate before updating the active deployment in SQLite. Deployment, restore and rollback all validate the source and build the executable worker. The server publishes the new in-memory entry after the database operation succeeds.

Both `/readyz` endpoints return 503 when restoration fails. The private admin status lists failed workers, and `dd_ready` stays at zero until all failures clear. Redeploying, rolling back or removing a failed worker clears its entry on success. If DD could not read the active deployment list, restart after restoring access to the control database. The liveness probe remains available during recovery.

#### Wasm and Scriptw

`src/dd_wasm.goose` embeds the Goose interpreter from [wtime #7](https://github.com/mewhhaha/wtime/pull/7) and the Goose compiler from [Scriptw v0.2.0-preview.2](https://github.com/mewhhaha/scriptw/releases/tag/v0.2.0-preview.2). [NOTICE](../NOTICE) records the source revisions and licenses.

- Direct and service requests to Wasm workers share the same interpreter and response handling. A pure Wasm module exports `memory`, optionally `dd_alloc(i32) -> i32`, and either `dd_handle(i32, i32) -> i64` or `dd_fetch(i32, i32) -> i64`. The low 32 bits of the return value hold the response pointer and the high 32 bits hold its length.
- Each Wasm request gets a fresh store. A worker retains the module index and its pool identity. Before compiling another module, dd resets the pool if it holds 16 modules, 500,000 instructions or 16 MiB of module bytes. The next request for an evicted worker recompiles from its saved binary, even if a different worker has reused the index.
- The embedded sources under `src/wtime/` follow the imports of upstream `runtime.exec`, with internal imports qualified by `wtime.`. In `runtime/exec.goose`, dd dispatches local variable operations, i32 constants, addition and subtraction directly for fuel-metered workers. Each still goes through the instruction fuel and operand stack checks.
- For `config.runtime = "scriptw"`, dd compiles the worker with `dd_url.js`, the shared JavaScript implementation of `URL` and `URLSearchParams`. Scriptw lowers the default export to a handler. The initializer checks that the handler has a callable `fetch` method.
- [The Goose web adapter](../src/scriptw/web.goose) emits Wasm for `Request`, `Response`, `Headers`, buffered body methods, KV, Memory, UUID generation and `waitUntil`. The compiler interns binding names as data and assigns each KV method a binding index and operation. Extracting a method preserves its binding. The worker suspends at the host bridge. Goose verifies the binding name and type for every storage operation. The adapter runs queued promise jobs and checks the handler result and background tasks before writing the response. A rejection or unresolved promise fails the request.
- Linux x86-64 builds run validated Scriptw output through wtime’s native Store ABI 5 by default. Lanes running the same deployment can share the compiled module. Each lane owns its own store, memory and stacks. A native compile or loader failure can fall back to interpretation before execution starts. A guest trap fails the current request without replaying effects. `DD_SCRIPTW_NATIVE=required` disables fallback and `DD_SCRIPTW_NATIVE=0` selects interpretation.
- The driver intercepts the exported `dd_bridge` tag and returns its seven arguments to the Goose thread. Ordinary Wasm stack switches stay inside wtime. During a storage or timer wait the native frame retains the stack, remaining fuel and any nested fiber chain. When wtime saves the fiber chain, the driver reuses the store's private mapping if the serialized state still fits. The driver resumes with the reply status and handles the guest’s `bridge_read` import through the same bounds-checked host interface as the interpreter. wtime serializes entry within each embedding library. No call holds that lock while waiting for SQLite.
- The event loop keeps a least recently used cache keyed by deployment ID. The cache holds up to eight modules with a combined 24 MiB of Wasm bytes. Native code uses additional memory. A native template retains the engine and module without creating an instance. A lane takes its own reference, so removing the template cannot invalidate a running fetch. The interpreter decodes cached Wasm into its own engine. On a miss in both the lane and the cache, dd checks the [disk cache](#scriptw-artifacts) before recompiling. The private metrics `dd_scriptw_cached_modules` and `dd_scriptw_native_module_loads` report the current cache size and cumulative native loads, including initialization.
- For direct HTTP without the front cache, dd retains the JavaScript heap and globals after successful fetches. The scheduler prefers the most recently used idle instance of the same deployment, then an empty slot, then the least recently used idle slot. Suspended requests keep their slots. A replacement gets a new deployment ID and the scheduler releases obsolete instances. `DD_SCRIPTW_IDLE_MS` accepts 0 to 86,400,000 ms and defaults to 60,000. The event loop checks expiry before admission and during polling.
- Each fetch has fresh fuel, deadlines, request and binding objects, context and task list. The adapter drains awaited tasks and discards leftover timers. Globals can hold data across users of the same deployment, so keep request data local. Use Memory or KV for shared durable state. Retire an instance on execution failure, deadline expiry, unsafe continuation state or linear memory above 32 MiB. This leaves at least half the 64 MiB limit free when another fetch starts. Native stores also check for retained exception pages and live fiber handles. Stores retire after at most 64 interpreted or 1,024 native requests.
- With `DD_SCRIPTW_IDLE_MS=0` or on the synchronous path, eligible instances restore up to 3 MiB of dense memory, numeric globals and remaining fuel from a snapshot taken after initialization. Clock reads or logs at initialization, random state changes, live continuations, traps or errors force fresh initialization. The native driver discards extra pages before restoring the image. The interpreter discards a grown store.
- [The HTTP adapter](../src/scriptw/http.goose) decodes both direct and service calls into a `Request`. A leading zero precedes length-prefixed method, URL, body and alternating header names and values. Responses start with status and header count, then pairs of strings and the remaining body bytes. Counts and lengths use little-endian u32. Both sides check lengths and Goose validates returned headers before writing HTTP. For service calls, `scriptw_service` converts the ES runtime’s JSON and base64 envelope to the same binary frame and converts the reply back.
- With the standard compiler, async functions without an await settle their promise directly through the same exception handler as suspended functions.
- The standard compiler parses JSON directly from the UTF-8 input. It passes the cursor between Wasm functions and builds small objects in one allocation. Within each parse, a 16-entry table reuses immutable property names when up to seven bytes of source and the closing quote match exactly. It clears on entry, even after a parse error. Wider objects use a temporary index to resolve duplicate names while preserving insertion order. Serialization measures the encoded fields before copying them into one output string. The number parser retains up to 18 significant decimal digits, so extreme values may round differently from other engines. Escaped surrogate pairs decode to a single scalar and isolated surrogates become U+FFFD.

#### Scriptw artifacts

The [artifact loader](../src/dd_artifact.goose) handles deployment, rollback, restart and eviction. Its cache key covers the server build (including the compiler, web helpers, embedding ABI and guest library), native execution mode, ordered binding names and types, the complete private module manifest and contents, and worker source. Identical workers can share the immutable artifact. Each deployment gets its own runtime handles and initializes its own state. The cache contains no live heap, storage connections or request data.

On a miss the server starts a fresh copy of its own executable using [posix_spawn](../host/native/compiler.c). The child compiles JS, validates Wasm and generates a native image when available. The caller waits for the result. The child exits before the server loads the module, so its compiler allocations go away. The in-memory dev runtime uses the same child without writing a disk cache.

The server atomically writes one file per key in `scriptw-artifacts/` under the data directory. The file holds the key, Wasm size, bridge tag, Wasm bytes, optional wtime image and a SHA-256 checksum. A native hit goes directly through wtime deserialization. The interpreter still decodes Wasm in its own engine. A missing, damaged or incompatible file triggers a rebuild from source. The private metrics `dd_scriptw_artifact_hits` and `dd_scriptw_compilations` count successful disk loads and compiler launches.

Keep the data directory under trusted operator control. The cache directory must be private to the server user. A checksum detects accidental damage but cannot authenticate code supplied by someone else. Omit these files from backups and rebuild them locally after moving a deployment. Source and bindings remain in SQLite. Old artifacts remain on disk until removed. To reclaim the space, stop the server and remove the cache directory. The next startup recompiles active workers.

#### Scriptw integration

The server and dev runtime share one compiler. [The preparation script](../scripts/prepare-scriptw.py) assembles the verified upstream archive and DD's [Goose adapters](../src/scriptw) under `out/scriptw-<revision>/`. It applies [the integration patch](../src/scriptw/upstream.patch) and replaces the CLI's filesystem loader with a [manifest of uploaded files](../src/scriptw/manifest.goose). The compiler resolves relative imports at deployment. Computed imports can select declared files at runtime. Each linked module gets a compiled initializer and live export bindings. Concurrent imports share its evaluation promise and namespace within the instance.

The graph shares a JavaScript heap, a Wasm module and a native image. Changing a private file invalidates the deployment artifact. Static dependencies initialize before the importing module. Dynamic dependencies initialize on demand. The entry and its static dependencies must finish synchronously.

Scriptw-generated Wasm includes the runtime and application. The compiler allows up to 4 million instructions, 4 million units of type validation work and 131,072 locals per generated module. Direct Wasm uploads retain the original limits. The per-request fuel, memory and stack limits are unchanged.

The [adapter](../src/scriptw/adapter.goose) drains Scriptw's promise jobs and uses Wasm stack switching for the host bridge. Snapshots save and restore mutable globals only. Scriptw's immutable primitive constants retain their initial values.

Before allocating the next input, the adapter checks for 1 MiB of allocations since the previous collection. The 8 MiB threshold still applies between promise jobs within a request. Collecting smaller heaps more frequently reduces pause length at a cost in CPU. The HTTP adapter keeps the request and response reachable through Wasm globals while promise jobs run. During streaming these globals keep the packed headers and stream promise alive.

#### Scriptw request bodies and response streams

The [body methods](../src/dd_scriptw_body.js) consume buffered request or response bytes once. The Wasm adapter checks the ArrayBuffer brand and byte range before copying. Typed array views retain their byte offset and length. Both runtimes share the [readable stream queue, controller and reader](../src/dd_readable.js).

For direct HTTP requests without the front cache, Scriptw suspends with a header frame before pulling a stream. The event loop validates the status and headers, removes any supplied length and transfer encoding, and writes chunked HTTP/1.1. Each subsequent suspension carries the byte range of one chunk. Empty chunks carry no wire data. A short write parks the guest and releases its execution permit until the socket drains. A pending write times out after 30 seconds or at the fetch deadline, whichever comes first. The connection handle includes its generation so a late completion cannot write to a reused connection.

Only a successful completion writes the terminating chunk. If a reader fails or the deadline expires after the headers were sent, the server closes the connection. HEAD requests skip the reader. Streamed responses bypass result reuse. The synchronous lane used for service calls and front-cache requests accepts buffered responses only.

#### Scriptw Memory and timers

[The Memory adapter](../src/dd_scriptw_memory.js) gets an entity snapshot through a binding-specific Wasm method. The scheduler grants one writer at a time per worker, binding and entity. The first storage operation acquires the reservation. An idempotency key forces acquisition before the callback so a replay skips it. No SQLite transaction stays open across the callback. The callback reads a private view and stages puts and deletes. Returning a promise or throwing aborts the transaction. Traps, errors and expiry release the reservation when the invocation ends. The guest cannot supply a worker name or choose a snapshot version.

SQLite workers use the same Memory tables, [structured value codec](../src/dd_structured.js), idempotency records, transaction and version floor as the default VM. The commit checks the entity version again under `BEGIN IMMEDIATE`. A conflicting external write rejects the transaction. The host never reruns a callback automatically. A callback with no mutations, socket actions or idempotency key releases its reservation without a durable commit. Memory operations bypass HTTP result reuse.

When a callback starts with `get` or `delete`, one SQLite statement reads the entity revision and the requested key. A read-only lookup returns the encoded bytes directly. A zero-length reply means the row is absent. Other operations start with up to four values of at most 4 KiB each. Additional keys or larger values make that page partial.

For a partial snapshot the host keeps the reservation until the callback finishes. The adapter fetches additional keys or matching prefixes on demand and checks the original revision on each lookup. Staged puts and deletes take precedence over fetched rows. A list without a prefix still loads the whole entity. Scriptw passes the parsed mutation array directly to the commit transaction.

A successful transaction can accept a socket, send text or binary frames, or close sockets in the same room. The event loop applies these actions only after commit and skips them on idempotent replay. Scriptw upgrades use the synchronous lane. Production wake events use the same scheduler, storage queues and execution permits as direct Scriptw requests. Frame type 1 carries a binding, entity and event to `wake(event, env)`. Ordinary HTTP frames always use type 0. Open connections and pending socket actions live in the server process.

[Timers](../src/dd_scriptw_timers.js) run after promise jobs when `fetch` or a `waitUntil` task is pending. The scheduler parks a delayed invocation until its monotonic wake time or deadline. With no deadline, the scheduler permits up to 30 seconds of cumulative sleep. Other lanes can run during the wait. The synchronous lane rejects positive delays. A UUID request draws random bytes locally on the guest thread and prevents result reuse.

#### Scriptw result reuse

Warm instances always execute the handler because any fetch can update module state. The version-checked KV row cache remains available in both modes.

With `DD_SCRIPTW_IDLE_MS=0`, `src/dd_memo.goose` keeps up to 64 results for the direct Scriptw path in process memory. Goose records a fingerprint on first sight and starts tracking results when it sees that fingerprint again. A hash selects a candidate. The entire HTTP request, including Host and every header, must match a previously validated request byte for byte. The worker must still be public and active at the same generation. Only bodyless public keep-alive GETs with a 200 response qualify. Authorization, Proxy-Authorization, Cookie, Cache-Control and Pragma on the request, or Set-Cookie or Cache-Control on the response, prevent reuse. The request, serialized guest input and mutation are each limited to 4 KiB for reuse. The response limit is 16 KiB.

A candidate must finish in a resettable realm without clock reads, random number generation or console output. Goose accounts for each bridge suspension. It can reuse a pure response, a response dependent on one successful KV get, or the computation around one successful put or delete. Multiple operations, missing rows and failed calls do not qualify.

- A cached read requires the same version on the local shard and no queued or in-flight operations there. Each shard can also retain one KV row of up to 16 KiB including binding and key, subject to the same checks. This lets a different request execute the worker and read the row without scheduling another database lookup. For disk shards, both checks also require an unchanged SQLite `PRAGMA data_version` on the same connection. This detects commits from other connections. The server samples the counter before submitting the original read, so a concurrent commit can cause a cache miss.
- For a repeated mutation, Goose queues the saved binding, key and value in shard order and waits for a new commit before returning the saved response. On failure it runs the handler with the original input and supplies the rejection at the first suspension so the worker can handle it without issuing the mutation twice.

The [shared storage bridge](../src/scriptw/storage.goose) lets each warm execution lane keep up to eight authorized KV rows in a shared 16 KiB buffer and one read-only Memory lookup of up to 16 KiB for its deployment. Both limits include query bytes. The next insertion after either KV limit clears the KV buffer. A disk shard opens one read-only SQLite observer on demand. The lane matches all query bytes and field boundaries, then checks the observer version at the actual read. A pending KV write, a busy observer or a changed version sends the request to the scheduler. The private counter `dd_scriptw_local_kv_reads` records KV reads completed on the lane.

A Memory lookup includes the binding, entity and item key. A cached miss is valid under the same checks as a value. Before checking the observer, the lane must reserve an idle shard. A single atomic counter in the SQLite binding tracks this reservation and pending scheduler callbacks. The scheduler registers each Memory callback before it queues and stays registered until completion or cancellation. A local reader therefore cannot pass a waiting writer. While the lane holds the reservation, new Memory callbacks on the same shard wait, even for other entities. KV and other shards can proceed.

A single-key read releases the local reservation when the callback finishes. A second key or a prefix lookup hands the original revision to the scheduler, which registers the entity before releasing the shard. The scheduler checks that revision on further queries. The guest cannot supply the version. A trap or timeout also releases the reservation.

The scheduler retains a separate Memory lookup per shard with the same size limit. It checks queue order, authorization, the local version floor and the SQLite observer. A scheduled read releases its reservation through a one-way message ordered before the next operation or response from that lane. A commit still waits for SQLite. The private counter `dd_scriptw_memory_point_hits` includes both paths, and `dd_scriptw_local_memory_reads` counts those served on the lane.

Set `DD_SCRIPTW_MEMO=0` to disable all row and result reuse. The private counter `dd_scriptw_reused_results` includes responses and queued mutation plans. It excludes row hits during fresh worker execution.

#### Scheduling and durable KV commits

`src/dd_scheduler.goose` tracks up to eight direct Scriptw fetches across HTTP connections. Each socket has at most one outstanding fetch. The server pauses admission when all slots are occupied or their combined input reaches 8 MiB. It leaves further requests buffered on their sockets and retries them in order as capacity returns. Pipelined responses stay in order even when the client has finished sending.

Each native slot belongs to one Goose executor for its lifetime. Slot number modulo executor count selects the owner. Its inbox receives new requests, storage replies, timer wakeups and evictions. On suspension the executor saves the remaining fuel and returns to the inbox. The lane retains its own guest, logs, pending query and deadline. Several suspended lanes can therefore share one OS thread. The interpreter retains a thread per active slot. Synchronous initialization and service calls use a separate thread.

[Execution permits](../src/runtime/executor.goose) limit simultaneous tasks across native and interpreted workers. `DD_SCRIPTW_THREADS` sets the number of permits and native executors from 1 to 8, defaulting to 1. The default configuration uses a shared native embedding library, which serializes guest code even with several threads.

On Linux x86-64, `DD_SCRIPTW_CORES` (1–8) overrides the thread count, requests affinity to successive CPUs allowed by the process and lazily loads one independent copy of the wtime library per executor. If affinity is unavailable the OS schedules that executor normally. Core zero owns the module template. Other cores load its immutable machine image into their own engines and stores on first use of a lane. No guest is recompiled for that transfer. Each additional library costs a file descriptor, a private mapping of the embedded library and runtime memory. This option is intended for concurrent CPU-heavy requests. Network admission, binding checks, shard ordering and socket writes remain on the server thread.

`DD_SCRIPTW_TIMEOUT_MS` optionally sets a monotonic deadline from 1 to 86,400,000 ms for a scheduled fetch. The interpreter checks every 16,384 instructions. The event loop sets a per-slot interrupt word for running native guests, which poll at function entries and loops. Both paths check around bridge suspension and resumption. Compilation and store creation can delay the timeout response. Queued work wakes the event loop on expiry. A queued mutation is cancelled before submission. A submitted SQLite transaction finishes before the server replies. HTTP 504 therefore does not imply rollback. Fuel limits remain active independently.

Goose checks each binding and queues operations in the order they reach the bridge on that shard. Consecutive puts and deletes can share a transaction. An uninterrupted sequence of mutations to the same worker, binding and key reserves one version per command and persists only the final row in the transaction. Reads never cross a queued mutation. Identical adjacent gets within one batch share a single lookup. A read followed by a write in a worker is still two separate operations.

Four Goose threads handle read and write batches. The event loop lends each connection to one batch at a time. Each connection caches up to 64 statements. Under `BEGIN IMMEDIATE`, a write group reserves consecutive versions above both the cached and persisted floors. Every upsert must change one row. A failed group rolls back together. The server resumes writers after the full-sync commit or a reported failure. Independent shards can commit concurrently.

Independent Memory callbacks keep separate entity reservations. Once callbacks have issued their commits, adjacent ready commits on the same shard can share one immediate transaction. The first ready commit never waits for a group to fill. Each command checks idempotency and the expected revision inside a savepoint. A failed command rolls back to its savepoint and restores the local version floor. A failed outer commit fails the group. DD delivers results and WebSocket actions only after the outer commit succeeds. The private metrics `dd_memory_pending` and `dd_memory_group_commits` report queued or running Memory operations and successful transactions with multiple new commits.

Background tasks publish their results to bounded queues and signal a shared pipe watched by the HTTP event loop. Goose drains notifications before checking the queues and resumes whichever requests are ready. The private `/metrics` endpoint counts overlapping scheduled requests (`dd_scriptw_parallel_requests`) and successful multi-write transactions (`dd_kv_group_commits`).

First use of a shard still opens the database and restores its floor on the server thread. CPU work on that thread can delay polling. Deployments, checkpoints, shutdown and synchronous handlers that need shared storage wait for active fetches. Scriptw front-cache workers and Scriptw service targets retain synchronous dispatch.

#### Default JavaScript runtime

[The isolate pool](../src/dd_isolates.goose) assigns one Goose thread to each warm deployment. Each thread constructs its own VM, native prototypes, module graph, timers, job queue and garbage collector. Threads share a process. A process crash still affects every worker. Up to eight isolates can run concurrently. A single isolate runs one JavaScript turn at a time.

[The bytecode cache](../src/dd_bytecode.goose) saves the compiled Web API prelude and the first large module in a fresh isolate. Each entry contains bytecode, constants, string metadata, function templates and source positions. The prelude key identifies the server build. The module key also covers the source and the initial string tables because the compiler uses absolute indices. Dependencies compile normally. The loader checks the key, SHA-256 checksum and section boundaries before installing an image. The private directory is trusted in the same way as the Scriptw artifact directory.

Each isolate runs the prelude and module initializers on a fresh heap. [The interpreter](../src/es_vm.goose) counts ordinary function calls and tries [specialized execution](../src/es_tier.goose) after 16 calls. When a function cannot use a fast path for its entire body, frequently executed variable loads can still pack the scope depth and slot number into one opcode. The VM runs consecutive loads together and charges each instruction against the turn budget. The original operands stay in place so jumps, loop optimizations and stack traces keep their offsets. This specialization stays local to the isolate.

The interpreter also combines a local assignment with a discarded result and a comparison with its conditional jump. When both sides of a `typeof` comparison are known strings, it compares the type name directly to the interned literal. Each shortcut stops at the next heap or execution budget checkpoint.

[Typed array constructors, getters and copies](../src/es_typed.goose) run in Goose. The constructors use the subclass prototype and track the backing buffer when the caller omits a length on a resizable buffer. Matching layouts use an overlap-safe byte copy. Conversions between different layouts snapshot the source when the byte ranges overlap. An array-like source can execute JavaScript while reading or converting each element, so the runtime checks the destination again before each write.

The socket poll timeout accounts for the earliest pending timer on an idle JavaScript isolate. A running isolate sends its next deadline when it completes a turn. Module validation and the development server use the same deadline calculation.

The event loop owns sockets, host policy and SQLite connections. Queues carry copied bytes, IDs and numbers. JavaScript service calls serialize the request, start a separate task in the target VM and deliver the result to the original promise. The host checks a unique instance ID before delivering a network completion. An old completion cannot enter a replacement heap. A synchronous host operation can wait for an outstanding SQLite batch to finish.

Deployment waits for validation. When all slots are occupied, the least recently used idle isolate can be evicted. Active streams, service calls, wake callbacks and outbound transfers hold their slots. A request to an evicted deployment waits for module initialization in the new VM. Requests that need a slot when all slots are busy can fail. A WebSocket connection alone does not pin the heap. Store room data in Memory.

[Production HTTP](../src/dd_js_http.goose) schedules both ordinary fetches and default JavaScript WebSocket upgrades. The server buffers the handshake and any early frames until the handler returns the accepted handle. Production request bodies and outbound HTTP responses are buffered.

For a streamed response, the socket loop grants one pull after the previous write has passed through compression and drained from the socket. That pull also acknowledges the previous write. The development transport still acknowledges each message because it has no pull loop. Concurrent readers of a tee share one upstream pull.

The [response bridge](../src/dd_web_runtime.js) can combine up to 16 adjacent byte views already in the stream queue into one write of up to 32 KiB. It sends a larger chunk on its own and never waits for more bytes to fill a batch. The isolate copies the exact byte range into the host queue. Empty chunks keep the stream open and only a separate end marker finishes it.

[Wake scheduling](../src/dd_wakes.goose) orders events by worker, binding and entity across connections. The queue holds at most 64 events per room, 512 in total and 16 MiB of serialized events. Overload closes the sending socket with code 1013. A failed or expired callback closes its socket with 1011. A default JavaScript wake timeout discards the isolate and rejects late host calls. Other in-flight requests in that isolate can fail. DD leaves committed transactions intact and does not replay the event. The development transport uses the asynchronous default JavaScript path. Scriptw wake events in development still use the synchronous adapter.

Each VM turn gets ten million work units, including microtasks and optimized loops. A pending production fetch has 30 seconds to produce response headers. A stream can continue after that. The work budget cannot interrupt a native function in progress.

The VM checks an estimate of heap use periodically during execution, before allocating JavaScript ArrayBuffers and at turn boundaries. It accounts for object, element, property, environment, text, byte, code and map storage. It can discard an over-budget isolate. Allocator capacity, native memory and transient copies can exceed the estimate. Use process-level limits when a hard memory ceiling is required.

The private `/metrics` endpoint exposes `dd_js_heap_bytes` and cumulative `dd_js_gc_nanoseconds` per resident worker. These gauges reset on replacement. `dd_js_evictions_total` counts slot replacements under pressure. `dd_ws_pending` includes queued and running callbacks.

[Outbound transfers](../src/dd_outbound.goose) use four threads with at most 16 requests queued or running. The host checks the destination parsed by libcurl before every transfer. Automatic redirects are disabled in libcurl so each redirect passes through the same check. A completion carries the initiating instance and request ID back to the event loop.

- Supports ES multi-module graphs (`ESModule`, `Json`, `Text`, `Data`, `CompiledWasm`), service bindings to JS, Scriptw and pure Wasm workers, static assets with `_headers` glob rules, `ctx.waitUntil`, WebCrypto (`src/platform/crypto.goose`), and native AOT-accelerated UTF-8/Base64/TypedArray linear buffer ops.
- `dd_dev_runtime` implements the `--stdio` NDJSON control protocol and per-worker loopback `127.0.0.1:0` HTTP/WebSocket listeners expected by `packages/dd-vite`, preserving listener ports across hot redeploys and reporting live `DdRuntimeWorkerStats`.

### 4. Platform and host boundaries

The server, development runtime and CLI import only the modules they use. The platform modules have no dependencies on dd application code. The table shows where to change each interface and its implementation.

| Concern | Goose interface and responsibilities | Native implementation |
| --- | --- | --- |
| Process and TCP | `src/platform/process.goose`, `tcp.goose` handle exit, signals, address parsing, connection IDs and poll sets | `host/native/posix.c` calls POSIX socket, poll and signal functions. The same adapter signals background completions |
| Response compression | `src/http_encoding.goose` selects variants and `src/dd_encoding.goose` schedules buffered and streaming work | `host/native/encoding.c` owns the Brotli, Zstandard and zlib encoder handles |
| Outbound HTTP | `src/platform/http.goose` validates requests and selects headers for the decoded response | `host/native/curl.c` parses destinations and reuses a libcurl handle per transfer thread |
| WebCrypto | `src/platform/crypto.goose` decodes byte strings, validates parameters and allocates results | `host/native/crypto.c` uses OpenSSL for digests, HMAC, AES-GCM, PBKDF2 and HKDF |
| Local SQL | `src/sqlite/host.goose` binds parameters, decodes rows, retries lock conflicts and performs batches. `dd_storage.goose` owns schemas and version floors | `host/native/sqlite.c` calls SQLite and caches prepared statements |
| Scriptw | `src/scriptw/host.goose` manages wtime stores, worker threads, continuations, warm reuse and snapshot restoration | `src/guest/driver.goose` drives native wtime. `host/native/guest.c` loads it and manages handle lifetimes and interrupt words |

Native calls borrow Goose slices for the duration of a call. SQLite copies bound values. The worker stores receive only the imports linked by the corresponding Goose adapter.
