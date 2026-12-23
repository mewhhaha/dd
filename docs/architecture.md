# Runtime architecture

One native server process handles requests. When a Scriptw worker needs compilation, a short-lived child process handles it. The HTTP loop owns worker metadata and sockets. Scriptw, SQLite, compression and HTTP transfer workers communicate through typed Goose queues and a nonblocking notification pipe.

```mermaid
flowchart LR
  Loop[Goose event loop] -->|fetch| Guest[Scriptw and Goose wtime]
  Guest -->|suspended KV request| Loop
  Loop -->|shard batch| Pool[Goose SQLite workers]
  Pool -->|full sync| DB[SQLite]
  Pool -->|completion| Loop
  Loop -->|outbound request| Transfers[Goose HTTP workers]
  Transfers -->|completion| Loop
  Loop -->|ready sockets| TCP[POSIX poll]
```

## Compilation pipeline

`build.sh` uses `goosew --target c` for `dd_server`, `dd_dev_runtime`, `dd` and `dd_storage_bench`. The native backend supports Goose threads and typed channels. [The build helper](../scripts/build-native.py) compiles the emitted runtime and program units separately, hashes their preprocessed source and compiler settings, and links the objects with the C adapters.

On Linux x86-64, [the guest build](../scripts/build-guest.py) adds dd’s [Goose driver](../src/guest/driver.goose) to the pinned wtime embedding library. It uses `goosew` and `wtime-aot` to build the library and its private linker. The server and dev runtime embed the resulting ELF image. The first Scriptw deployment loads it using `memfd_create` and `/proc/self/fd`. Native builds require those facilities. No compiler or separate shared object needs to be installed at runtime.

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

The [HTTP policy](../src/http_encoding.goose) selects a representation for each worker response delivered by `dd_server`, including direct Scriptw calls, Wasm, front-cache hits and static assets. The front cache keeps the original bytes. Development transport, service calls inside the runtime, WebSocket frames and administrative responses bypass the encoder.

- The client’s [Accept-Encoding weights](https://www.rfc-editor.org/rfc/rfc9110.html#section-12.5.3) take priority. Ties prefer `br`, `zstd`, `gzip`, then `deflate`. A wildcard applies only to unlisted codings. Missing and empty fields select identity. If the client rules out identity and no supported variant is acceptable, the server returns 406. The worker retains control of an existing `Content-Encoding`.
- Text except `text/event-stream`, JSON, XML, structured JSON and XML types including SVG, JavaScript and Wasm are eligible. The server skips requests with `Range`, status 206, responses with a range or digest header, bodyless statuses and requests or responses with `Cache-Control: no-transform`. Set `DD_COMPRESSION=0` to disable automatic encoding.
- Eligible representations vary on `Accept-Encoding`. Encoded responses use a weak validator for a worker's strong ETag, drop byte-range advertising and compute the length from the encoded bytes. HEAD sends headers only. Buffered responses normally need at least 1,024 input bytes and savings of more than 32 bytes. When identity is forbidden, an acceptable coding can still be used below these thresholds.
- [Two Goose threads](../src/dd_encoding.goose) start on demand. Up to 16 buffered jobs and active streams combined can reserve capacity. Buffered jobs share a 16 MiB input budget including response headers. If capacity runs out, DD serves identity when allowed or returns 503. Workers return complete wire bytes to the event loop, which verifies the connection generation before writing and preserves pipeline order.
- Direct worker streams negotiate before sending headers, without a size threshold. The guest waits while the encoder flushes one application chunk and the socket drains. Only then can it supply the next chunk. The final job emits the codec trailer before the HTTP terminator. A failed stream closes the connection without a successful terminator.

### 2. Storage & durability (`src/dd_storage.goose`, `src/sqlite/host.goose`)
- Uses SQLite in WAL mode for disk databases with a 500 ms busy timeout, `PRAGMA synchronous = FULL`, `PRAGMA foreign_keys = ON`, and 8-attempt bounded backoff retries on busy/locked conflicts.
- `control.db`: persists deployments, active worker pointers, temporary expiration metadata, and scoped deploy tokens (SHA-256 hashed secrets).
- `state/shard-00.db` through `state/shard-31.db`: 32 fixed state shards routed deterministically via SHA-256 of `(worker, binding, key)`.
  - Shards open on demand. The native server creates the six tables and the initial version floor in one immediate transaction. It rolls back on failure and publishes the handle only after initialization succeeds. The standalone Goose SQLite provider provisions its own schema.
  - Memory routes by entity key, so all items, revisions, command results and outbox records of one object share a transaction boundary. Objects on the same shard can share a commit. Objects on different shards can write independently, even within one worker. See the [schema and concurrency measurements](../benchmarks/worker-http/README.md#sqlite-schema-batching).
  - Persisted `state_floor` table enforces a monotonic version floor across crashes and restarts.
  - KV implements write-last semantics with monotonic versions and TTL expiration.
  - Keyed Memory implements atomic transactions (`atomic` / `read`), structured value persistence (`Date`, `Map`, `Set`, `RegExp`, `BigInt`, `Uint8Array`, `ArrayBuffer`, cyclic graphs), idempotency key replay, and outbox/socket effect persistence.
  - In both runtimes, `tx.emit(kind, payload)` stages a structured payload in the same SQLite transaction as the state changes. The outbox records the entity revision and the effect's position within the transaction. Replaying a command returns the saved result without adding effects. The outbox persists pending records. Delivery to external consumers is outside this implementation.

- `cache.db`: persists Cache API entries with Vary header metadata and expiration timestamps.

### 3. Worker execution

`src/dd_worker.goose` prepares a candidate before updating the active deployment in SQLite. Deployment, restore and rollback all validate the source and build the executable worker. The server publishes the new in-memory entry after the database operation succeeds.

Both `/readyz` endpoints return 503 when restoration fails. The private admin status lists failed workers, and `dd_ready` stays at zero until all failures clear. Redeploying, rolling back or removing a failed worker clears its entry on success. If DD could not read the active deployment list, restart after restoring access to the control database. The liveness probe remains available during recovery.

#### Wasm and Scriptw

The [worker adapter](../src/dd_wasm.goose) uses the [verified Scriptw and wtime revisions](../NOTICE).

- Direct and service requests to Wasm workers share the same interpreter and response handling. A pure Wasm module exports `memory`, optionally `dd_alloc(i32) -> i32`, and either `dd_handle(i32, i32) -> i64` or `dd_fetch(i32, i32) -> i64`. The low 32 bits of the return value hold the response pointer and the high 32 bits hold its length.
- Each Wasm request gets a fresh store. A worker retains the module index and its pool identity. Before compiling another module, dd resets the pool if it holds 16 modules, 500,000 instructions or 16 MiB of module bytes. The next request for an evicted worker recompiles from its saved binary, even if a different worker has reused the index.
- The [build](../scripts/prepare-scriptw.py) stages the decoder, validator and runtime from the same upstream archive as the native compiler. The [local patch](../src/wtime/upstream.patch) lets the portable runtime keep snapshots in dense memory.
- For JavaScript entries, dd compiles the worker with `dd_url.js`, the shared JavaScript implementation of `URL` and `URLSearchParams`. Scriptw lowers the default export to a handler. The initializer checks that the handler has a callable `fetch` method.
- [The Goose web adapter](../src/scriptw/web.goose) emits Wasm for `Request`, `Response`, `Headers`, buffered body methods, KV, Memory, UUID generation and `waitUntil`. The compiler interns binding names as data and assigns each KV method a binding index and operation. Extracting a method preserves its binding. The worker suspends at the host bridge. Goose verifies the binding name and type for every storage operation. The adapter runs queued promise jobs and checks the handler result and background tasks before writing the response. A rejection or unresolved promise fails the request.
- Linux x86-64 builds run validated Scriptw output through wtime’s native Store ABI 5 by default. Lanes running the same deployment can share the compiled module. Each lane owns its own store, memory and stacks. Compilation and loading must succeed before execution. A trap terminates the current request without replaying effects.
- The driver intercepts the exported `dd_bridge` tag and returns its seven arguments to the Goose thread. Ordinary Wasm stack switches stay inside wtime. During a storage or timer wait the native frame retains the stack, remaining fuel and any nested fiber chain. When wtime saves the fiber chain, the driver reuses the store's private mapping if the serialized state still fits. The driver resumes with the reply status and handles the guest’s `bridge_read` import through the same bounds-checked host interface as the interpreter. wtime serializes entry within each embedding library. No call holds that lock while waiting for SQLite.
- The event loop keeps a least recently used cache keyed by deployment ID. The cache holds up to eight modules with a combined 24 MiB of Wasm bytes. Native code uses additional memory. A native template retains the engine and module. [Parked workers](#parked-workers) have a separate limit because they hold no engine and their pages belong to the page cache. A lane takes its own reference, so removing the template cannot invalidate a running fetch. The interpreter decodes cached Wasm into its own engine. On a miss in both the lane and the cache, dd checks the [disk cache](#scriptw-artifacts) before recompiling. The private metrics `dd_scriptw_cached_modules` and `dd_scriptw_native_module_loads` report the current cache size and cumulative native loads, including initialization.
- For direct HTTP without the front cache, dd retains the JavaScript heap and globals after successful fetches. The scheduler prefers the most recently used idle instance of the same deployment, then an empty slot, then the least recently used idle slot. Suspended requests keep their slots. A replacement gets a new deployment ID and the scheduler releases obsolete instances. `DD_SCRIPTW_IDLE_MS` accepts 0 to 86,400,000 ms and defaults to 60,000. The event loop checks expiry before admission and during polling.
- A caught exception can leave one 64 KiB allocator slab in a native store. The [driver](../src/guest/driver.goose) retains that slab only for reuse by the same warm instance. A second slab or a live fiber prevents reuse. Snapshot restoration requires an empty exception arena.
- Each fetch has fresh fuel, deadlines, request and binding objects, context and task list. The adapter drains awaited tasks and discards leftover timers. Globals can hold data across users of the same deployment, so keep request data local. Use Memory or KV for shared durable state. Retire an instance on execution failure, deadline expiry, unsafe continuation state or linear memory above 32 MiB. This leaves at least half the 64 MiB limit free when another fetch starts. Native stores also check for retained exception pages and live fiber handles. Stores retire after at most 64 interpreted or 1,024 native requests.
- With `DD_SCRIPTW_IDLE_MS=0` or on the synchronous path, every fetch starts from the state after initialization. Native lanes resume the [parked worker](#parked-workers), or initialize again if it could not be parked. The interpreter restores up to 3 MiB of dense memory, numeric globals and remaining fuel from its own snapshot. Clock reads or logs at initialization, random state changes, live continuations, traps or errors force the interpreter to initialize again. It discards a grown store.
- [The HTTP adapter](../src/scriptw/http.goose) decodes both direct and service calls into a `Request`. A leading zero precedes length-prefixed method, URL, body and alternating header names and values. Responses start with status and header count, then pairs of strings and the remaining body bytes. Counts and lengths use little-endian u32. Both sides check lengths and Goose validates returned headers before writing HTTP. For service calls, `scriptw_service` converts the ES runtime’s JSON and base64 envelope to the same binary frame and converts the reply back.
- With the standard compiler, async functions without an await settle their promise directly through the same exception handler as suspended functions.
- The standard compiler parses JSON directly from the UTF-8 input. It passes the cursor between Wasm functions and builds small objects in one allocation. Within each parse, a 16-entry table reuses immutable property names when up to seven bytes of source and the closing quote match exactly. It clears on entry, even after a parse error. Wider objects use a temporary index to resolve duplicate names while preserving insertion order. Serialization measures the encoded fields before copying them into one output string. The number parser retains up to 18 significant decimal digits, so extreme values may round differently from other engines. Escaped surrogate pairs decode to a single scalar and isolated surrogates become U+FFFD.

#### Scriptw artifacts

The [artifact loader](../src/dd_artifact.goose) handles deployment, rollback, restart and eviction. Its cache key covers the server build (including the compiler, web helpers, embedding ABI and guest library), native execution mode, ordered binding names and types, the complete private module manifest and contents, and worker source. Identical workers can share the immutable artifact. Each deployment gets its own runtime handles and state. The disk cache can contain the heap left by initialization, which depends only on the worker's source. It never contains storage connections, request data or the heap of an instance that served a request.

On a miss the server starts a fresh copy of its own executable using [posix_spawn](../host/native/compiler.c). The child compiles JS, validates Wasm and generates a native image when available. The caller waits for the result. The child exits before the server loads the module, so its compiler allocations go away. The in-memory dev runtime uses the same child without writing a disk cache.

The server atomically writes one file per key in `scriptw-artifacts/` under the data directory. On Linux x86-64 most files hold a [parked worker](#parked-workers), about 6 MiB for a small one. Otherwise the file holds the key, Wasm size, bridge tag, Wasm bytes, optional wtime image and a SHA-256 checksum. A native hit goes directly through wtime deserialization. The interpreter still decodes Wasm in its own engine. A missing, damaged or incompatible file triggers a rebuild from source. The private metrics `dd_scriptw_artifact_hits` and `dd_scriptw_compilations` count successful disk loads and compiler launches.

On Linux x86-64 the [native loader](../host/native/guest.c) maps a file without a parked worker privately. It checks ownership and permissions on the open descriptor, faults private pages before verification, makes them read-only and verifies both the request ID and the checksum. On kernels without this mapping support it uses the buffered loader. The temporary file mapping is gone before a worker runs. Both paths charge the Wasm length against the module cache limit.

Both Linux server builds use [wtime’s module loader](https://github.com/mewhhaha/wtime/blob/main/src/c_api/modules.goose) to keep the serialized image and executable code in one protected mapping when the ELF layout permits it. The loader verifies the full image and the target CPU. Each new Store reads descriptor data from the read-only segment, avoiding a copy of the executable text. The original layout remains available for transfer to another engine.

Keep the data directory under trusted operator control. The cache directory must be private to the server user. A checksum detects accidental damage but cannot authenticate code supplied by someone else. Omit these files from backups and rebuild them locally after moving a deployment. Source and bindings remain in SQLite. Old artifacts remain on disk until removed. To reclaim the space, stop the server and remove the cache directory. The next startup recompiles active workers.

#### Parked workers

On Linux x86-64 a worker is parked on disk right after initialization and resumed from there. Starting it skips decoding, linking, instantiation and `dd_init`. No idle instance has to stay in memory.

The compiler process [parks the worker](../src/guest/park.goose). It runs `dd_init` twice in two independent mappings and compares the results. The worker is parked only if neither run called the host, both left identical linear memory, no fiber or pending job is live, and every differing word in the wtime frame is a pointer into the code, the memory or the frame. Those pointers become relocations. A worker that reads the clock or writes a log during initialization fails the first test. It keeps a regular artifact and initializes again in each new instance.

The file contains a header page, the native image, linear memory without its trailing zeroes, the nonzero parts of the frame, the fiber and export directories, the relocations and a SHA-256 checksum. The image and the memory start on page boundaries. The server maps the file once and shares the code between instances. Each instance maps linear memory with copy-on-write, expands its frame and applies the relocations.

- **Shells.** Clearing an instance after its last response returns its pages and keeps up to 16 empty address ranges per wtime library. A worker of any deployment can resume in one. The lane sends the response before it closes the previous instance.
- **Learned pages.** The first complete fetch records which pages it wrote. Later instances take those pages in one system call instead of one fault each.
- **Verification.** The loader checks ownership, permissions and the request ID on every open. It checks the full digest once, calls `fsync`, and records the inode, size and modification time in the `user.dd.verified` extended attribute. An edit or a copy no longer matches and gets a full check. Without extended attributes the server checks the digest on each load.
- **Limits.** Each parked worker keeps one descriptor. The server raises its soft descriptor limit and lets parked workers use a quarter of it, up to 4,096. The regular module cache limits do not apply to them.

The mapped file provides the running code. Another program that changes it in place, as the server's own user, changes the code of running workers. Replace or delete the file instead. Deleting is safe at any time because the mapping keeps the old contents.

DD does not remove artifacts of deleted workers or older builds. Every server build uses new keys, so each upgrade writes about 6 MiB per small worker and leaves the old files behind. [Remove the cache directory](#scriptw-artifacts) while the server is stopped to reclaim the space.

`dd_scriptw_parked_workers` reports the parked workers currently loaded and `dd_scriptw_resumes` counts resumed instances. `dd_scriptw_mapped_artifacts` counts artifacts loaded from disk without a copy. The [churn comparison](../benchmarks/worker-http/README.md#starting-a-different-worker-on-every-request) measures them. Standalone Goose keeps validation and fetch in separate processes and transfers only compiled code.

#### Scriptw integration

The server and dev runtime share one compiler. [The preparation script](../scripts/prepare-scriptw.py) assembles the verified upstream archive and DD's [Goose adapters](../src/scriptw) under `out/scriptw-<revision>/`. It applies [the integration patch](../src/scriptw/upstream.patch) and replaces the CLI's filesystem loader with a [manifest of uploaded files](../src/scriptw/manifest.goose). The compiler resolves relative imports at deployment. Computed imports can select declared files at runtime. Each linked module gets a compiled initializer and live export bindings. Concurrent imports share its evaluation promise and namespace within the instance.

The graph shares a JavaScript heap, a Wasm module and a native image. Changing a private file invalidates the deployment artifact. Static dependencies initialize before the importing module. Dynamic dependencies initialize on demand. The entry and its static dependencies must finish synchronously.

Scriptw-generated Wasm includes the runtime and application. The compiler allows up to 4 million instructions, 4 million units of type validation work and 131,072 locals per generated module. Direct Wasm uploads retain the original limits. The per-request fuel, memory and stack limits are unchanged.

The [adapter](../src/scriptw/adapter.goose) drains Scriptw's promise jobs and uses Wasm stack switching for the host bridge. Snapshots save and restore mutable globals only. Scriptw's immutable primitive constants retain their initial values.

Before allocating the next input, the adapter checks for 1 MiB of allocations since the previous collection. The 8 MiB threshold still applies between promise jobs within a request. Collecting smaller heaps more frequently reduces pause length at a cost in CPU. The HTTP adapter keeps the request and response reachable through Wasm globals while promise jobs run. During streaming these globals keep the packed headers and stream promise alive.

#### Scriptw request bodies and response streams

The [body methods](../src/dd_scriptw_body.js) consume buffered request or response bytes once. The Wasm adapter checks the ArrayBuffer brand and byte range before copying. Typed array views retain their byte offset and length. The guest includes the [readable stream queue, controller and reader](../src/dd_readable.js).

For direct HTTP requests without the front cache, Scriptw suspends with a header frame before pulling a stream. The event loop validates the status and headers, removes any supplied length and transfer encoding, and writes chunked HTTP/1.1. Each subsequent suspension carries the byte range of one chunk. Empty chunks carry no wire data. A short write parks the guest and releases its execution permit until the socket drains. A pending write times out after 30 seconds or at the fetch deadline, whichever comes first. The connection handle includes its generation so a late completion cannot write to a reused connection.

Only a successful completion writes the terminating chunk. If a reader fails or the deadline expires after the headers were sent, the server closes the connection. HEAD requests skip the reader. Streamed responses bypass result reuse. The synchronous lane used for service calls and front-cache requests accepts buffered responses only.

#### Scriptw Memory and timers

[The Memory adapter](../src/dd_scriptw_memory.js) gets an entity snapshot through a binding-specific Wasm method. The scheduler orders writers by worker, binding and entity. A dependent update can start from the preceding staged value under the [commit rules below](#scheduling-and-durable-kv-commits). The first storage operation acquires the reservation. An idempotency key forces acquisition before the callback so a replay skips it. No SQLite transaction stays open across the callback. The callback reads a private view and stages puts and deletes. Returning a promise or throwing aborts the transaction. Traps, errors and expiry release the reservation when the invocation ends. The guest cannot supply a worker name or choose a snapshot version.

SQLite workers use the Memory tables, [structured value codec](../src/dd_structured.js), idempotency records, transaction and version floor. The commit checks the entity version again under `BEGIN IMMEDIATE`. A conflicting external write rejects the transaction with `MemoryConflictError`. The host never reruns a callback automatically. A callback with no mutations, socket actions or idempotency key releases its reservation without a durable commit. Memory operations bypass HTTP result reuse.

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

In the native server, the [shared storage bridge](../src/scriptw/storage.goose) lets each warm execution lane keep up to eight authorized KV rows in a shared 16 KiB buffer and one read-only Memory lookup of up to 16 KiB for its deployment. Both limits include query bytes. The next insertion after either KV limit clears the KV buffer. A disk shard opens one read-only SQLite observer on demand. The lane matches all query bytes and field boundaries, then checks the observer version at the actual read. A pending KV write, a busy observer or a changed version sends the request to the scheduler. The private counter `dd_scriptw_local_kv_reads` records KV reads completed on the lane.

A Memory lookup includes the binding, entity and item key. A cached miss is valid under the same checks as a value. Before checking the observer, the lane must reserve an idle shard. A single atomic counter in the SQLite binding tracks this reservation and pending scheduler callbacks. The scheduler registers each Memory callback before it queues and stays registered until completion or cancellation. A local reader therefore cannot pass a waiting writer. While the lane holds the reservation, new Memory callbacks on the same shard wait, even for other entities. KV and other shards can proceed.

A single-key read releases the local reservation when the callback finishes. A second key or a prefix lookup hands the original revision to the scheduler, which registers the entity before releasing the shard. The scheduler checks that revision on further queries. The guest cannot supply the version. A trap or timeout also releases the reservation.

The scheduler shares immutable snapshots across lanes, with up to 16 KiB per entry including the query. It caches the initial point or page before appending current socket information. The key includes the worker, binding, entity and exact operation bytes. A command with an idempotency key always checks storage for a replay. The scheduler checks queue order, authorization, the local version floor and the SQLite observer. It keeps eight entries per shard, replacing the oldest first. The `dd_memory_snapshot_hits` counter includes both reads and initial snapshots used by updates. A scheduled read releases its reservation through a one-way message ordered before the next operation or response from that lane. A commit still waits for SQLite.

On standalone Goose, worker processes cannot share the scheduler's SQLite handles. The [standalone storage bridge](../experiments/standalone/storage_reply.goose) uses the same eight-entry KV buffer. When the lane matches a binding and key, it sends the query and a generation number issued by the scheduler. The scheduler checks authorization, shard order, worker identity, the version floor and SQLite observation. All keys read by the same worker on an unchanged shard share a generation. This lets a lane alternate keys even though the scheduler keeps only the last row. An explicit acknowledgement tells the lane to use its value. This also distinguishes a hit from a new empty value.

Each warm lane also keeps one Memory value and the unique scheduler sequence number of the lookup that filled the cache. A new point read sends the query and that number to the scheduler. After checking the full query, shard state and observer, the scheduler can confirm the same lookup without sending the value again. It holds the entity reservation for follow-up reads. Retiring the worker drops its copy.

The private counter `dd_scriptw_memory_point_hits` includes both scheduler and lane hits. The subset `dd_scriptw_local_memory_reads` counts values reused on the lane. On standalone Goose both KV and Memory hits still require a scheduler round trip. The [storage benchmark](../benchmarks/worker-http/README.md#storage-read-measurements) tracks KV round trips, SQL selects and value bytes separately.

Set `DD_SCRIPTW_MEMO=0` to disable all row and result reuse. The private counter `dd_scriptw_reused_results` includes responses and queued mutation plans. It excludes row hits during fresh worker execution.

#### Scheduling and durable KV commits

`src/dd_scheduler.goose` admits eight direct Scriptw fetches by default. On the native AOT server `DD_SCRIPTW_SLOTS` can raise the limit to 128. Each additional active slot can retain a separate guest heap. Standalone Goose has eight process lanes. Each socket has at most one outstanding fetch. The server pauses admission when all slots are occupied or their combined input reaches 8 MiB. It leaves further requests buffered on their sockets and retries them in order as capacity returns. Pipelined responses stay in order even when the client has finished sending.

A keep-alive connection prefers its last lane if that lane is idle and still runs the requested module. Each native slot belongs to one Goose executor for its lifetime. Slot number modulo executor count selects the owner. Its inbox receives new requests, storage replies, timer wakeups and evictions. On suspension the executor saves the remaining fuel and returns to the inbox. The lane retains its own guest, logs, pending query and deadline. Several suspended lanes can therefore share one OS thread. The interpreter retains a thread per active slot. Synchronous initialization and service calls use a separate thread.

[Execution permits](../src/runtime/executor.goose) limit simultaneous tasks across native and interpreted workers. `DD_SCRIPTW_THREADS` sets the number of permits from 1 to 8, defaulting to 1. The executor count is at least the number of permits and at least one per 16 slots. Extra executors share the existing permits. The default configuration uses a shared native embedding library, which serializes guest code even with several threads.

On Linux x86-64, `DD_SCRIPTW_CORES` (1–8) overrides the thread count, requests affinity to successive CPUs allowed by the process and lazily loads one independent copy of the wtime library per executor. If affinity is unavailable the OS schedules that executor normally. Core zero owns the module template. Other cores load its immutable machine image into their own engines and stores on first use of a lane. No guest is recompiled for that transfer. Each additional library costs a file descriptor, a private mapping of the embedded library and runtime memory. This option is intended for concurrent CPU-heavy requests. Network admission, binding checks, shard ordering and socket writes remain on the server thread.

`DD_SCRIPTW_TIMEOUT_MS` optionally sets a monotonic deadline from 1 to 86,400,000 ms for a scheduled fetch. The interpreter checks every 16,384 instructions. The event loop sets a per-slot interrupt word for running native guests, which poll at function entries and loops. Both paths check around bridge suspension and resumption. Compilation and store creation can delay the timeout response. Queued work wakes the event loop on expiry. A queued mutation is cancelled before submission. A submitted SQLite transaction finishes before the server replies. HTTP 504 therefore does not imply rollback. Fuel limits remain active independently.

Goose checks each binding and queues operations in the order they reach the bridge on that shard. Consecutive puts and deletes can share a transaction. An uninterrupted sequence of mutations to the same worker, binding and key reserves one version per command and persists only the final row in the transaction. Reads never cross a queued mutation. Identical adjacent gets within one batch share a single lookup. A read followed by a write in a worker is still two separate operations.

Each native shard owns one writer connection and opens up to two query-only readers on demand. A read of an independent Memory object can proceed during a stalled commit. The event loop lends each connection to one batch at a time. The native SQL thread pool grows with outstanding work, up to 32 primary jobs and eight extra reads. Idle threads can serve other shards. Standalone Goose uses four SQL dispatch channels and keeps the reader slot in the supervisor so a reply can only resume the originating request. Each connection caches up to 64 statements. Under `BEGIN IMMEDIATE`, a write group reserves consecutive versions above both the cached and persisted floors. Every upsert must change one row. A failed group rolls back together. The server resumes writers after the full-sync commit or a reported failure. Independent shards can commit concurrently.

Independent Memory callbacks keep separate entity reservations. Once callbacks have issued their commits, adjacent ready commits on the same shard can share one immediate transaction. The first ready commit never waits for a group to fill. Each command checks idempotency and the expected revision inside a savepoint. A failed command rolls back to its savepoint and restores the local version floor. A failed outer commit fails the group. DD delivers results and WebSocket actions only after the outer commit succeeds. The private metrics `dd_memory_pending` and `dd_memory_group_commits` report queued or running Memory operations and successful transactions with multiple new commits.

An ordinary put or delete of one key can supply the initial value for the next atomic callback that starts by accessing that key. The commit envelope must fit in 16 KiB, with no command token, outbox records or socket actions. A callback that needs another key, a list or a release waits for the predecessor. Read-only callbacks always wait for committed state. A ready chain can share one transaction. Each dependent mutation checks the revision allocated to its predecessor. Native SQLite also checks the stored point against the prediction to detect trigger changes. The standalone provider sends each applied revision in its sealed receipt.

Until the dependency succeeds the scheduler withholds replies and effects. A failed prediction discards dependent continuations and their guest instances, including any module globals they changed. Their requests fail without replaying JavaScript. Independent commands retain their own savepoints. `dd_memory_pipelined` counts overlapping callbacks, `dd_memory_parallel_reads` counts borrowed readers and `dd_memory_largest_commit` records the largest successful group so far. The native limit is 128 requests with a 1 MiB grouping budget. A single larger operation goes through on its own. The standalone Memory envelope fits at most eight requests and 48 KiB.

Background tasks publish their results to bounded queues and signal a shared pipe watched by the HTTP event loop. Goose drains notifications before checking the queues and resumes whichever requests are ready. The private `/metrics` endpoint counts overlapping scheduled requests (`dd_scriptw_parallel_requests`) and successful multi-write transactions (`dd_kv_group_commits`).

First use of a shard still opens the database and restores its floor on the server thread. CPU work on that thread can delay polling. Deployments, checkpoints, shutdown and synchronous handlers that need shared storage wait for active fetches. Scriptw front-cache workers and Scriptw service targets retain synchronous dispatch.

#### Host operations

The [platform adapter](../src/dd_scriptw_platform.js) compiles into the guest. The host resolves bindings and egress policy from the active deployment. [Outbound transfers](../src/dd_outbound.goose) run on a bounded thread pool. The event loop resumes the owning lane and cancels outstanding transfers on a reset or deadline. A service call enters a separate synchronous store. The callee cannot chain another service call.

On standalone Goose, a new executor inherits up to eight compiled Scriptw templates. To update running executors, the supervisor copies one verified AOT image into a sparse shared mapping. It sends the deployment key, tag, image length, retained keys and transfer serial through each core’s ordered inbox. Each core [opens its own template](../experiments/standalone/image_transfer.goose) in a spare slot. Live instances keep their own heaps, even when their template leaves the cache.

The [runner](../experiments/standalone/image_runner.goose) checks the executor generation and serial on reads and acknowledgments. The supervisor gives all recipients a shared two-second deadline. A rejection or missing acknowledgment cancels publication. Healthy cores discard the candidate before their next job. The supervisor reaps a dead or stalled recipient before clearing its private queue and lane assignments. A later request starts a replacement with the published templates. This recovery applies only to idle cores during distribution. DD never replays a running request.

If a service target has been evicted, the [synchronous executor](../experiments/standalone/service.goose) receives one extra template when the server forks it. The parent releases its temporary copy after the fork. The caller retains its suspended frame and the other cores keep their snapshots. Repeated calls to the same target can reuse its instance. Switching between evicted targets can require another artifact load and fork.

Service calls wait for outstanding storage batches before entering the target. KV puts and deletes reserve versions using the same SQL as scheduled writes. The synchronous path reads the reserved version inside the transaction and publishes it to the scheduler after commit.

[WebSocket wakes](../src/dd_wakes.goose) preserve order per room. Independent rooms use the same execution slots as direct HTTP requests. Upgrades transfer connection ownership synchronously after outstanding SQLite batches return.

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
