# dd

`dd` runs JavaScript and WebAssembly workers on a single machine, written in [Goose](https://github.com/mewhhaha/goose-to-wasm) and compiled with `goosew` (Direct WebAssembly memory64) and [wtime-aot](https://github.com/mewhhaha/wtime) with incremental compilation.

Public requests reach workers by hostname (`<worker>.<base-domain>`), and workers call each other through service bindings. KV, the Cache API, and keyed memory transactions keep durable state in local [Turso](https://github.com/tursodatabase/turso) databases across 32 fixed state shards.

## Architecture

- **Goose application & runtime (`src/`)**:
  - `src/dd_server.goose` — Dual-port public/private HTTP/1.1 + RFC 6455 WebSocket server, control plane (`/v1/deploy`, `/v1/admin/*`, `/v1/invoke/*`, `/healthz`, `/readyz`, `/metrics`), scoped deploy tokens, hostname routing, static assets + `_headers`, and front cache.
  - `src/dd_dev_runtime.goose` — `dd-vite` development runtime (`--stdio` NDJSON control protocol + per-worker loopback HTTP/1.1 full-duplex streaming & WebSocket servers).
  - `src/dd_cli.goose` — Control-plane CLI (`deploy`, `deploy-config`, `invoke`, `list-deployments`, `inspect-deployment`, `rollback`, `undeploy`, `mint-token`, `list-tokens`, `get-token`, `delete-token`, `auth`).
  - `src/dd_storage.goose` — `control.db`, `cache.db`, and 32 fixed Turso state shards (`state_00.db`..`state_31.db`) with write-last monotonic version ordering, persisted `state_floor` across restarts, and contention-safe transactional memory + idempotency replay.
  - `src/dd_wasm.goose` runs Wasm workers using the Goose [wtime rewrite](https://github.com/mewhhaha/wtime/pull/7). The Goose [Scriptw compiler](https://github.com/mewhhaha/scriptw/pull/57) can also compile a JavaScript worker to Wasm at deployment.
  - `src/dd_worker.goose` + `src/dd_web_runtime.js` + `src/es_*.goose` — Pure-Goose ES202x + WebAssembly VM hosting ES multi-module graphs (`ESModule`, `Json`, `Text`, `Data`, `CompiledWasm`), service bindings, and Web Platform APIs (`fetch`, `Request`, `Response`, `Headers`, `URL`, `ReadableStream`/`WritableStream`/`TransformStream`, `caches.default`, `crypto.subtle`, `WebAssembly`, `structuredClone`).
  - `src/dd_http.goose`, `src/dd_conn.goose`, `src/dd_crypto.goose`, `src/dd_common.goose` — Pure-Goose HTTP/1.1 parser/serializer, incremental chunked streaming, RFC 6455 WebSocket framing, SHA-256/HMAC-SHA256/SHA-1, and DeployConfig validation.
  - `src/dd_test.goose` — Standalone Goose unit test suite compiled directly via `goosew` + `wtime-aot --backend x64` into a statically linked zero-libc native ELF (`out/dd_test`).
- **Platform and host** — [Runtime boundaries](docs/architecture.md#4-platform-and-host-boundaries) separate Goose application code from each native dependency.
  - `src/platform/` handles socket readiness, process control, outbound HTTP requests and WebCrypto argument handling. Small C adapters in `host/native/` call POSIX, libcurl and OpenSSL.
  - The Rust launcher links the Goose runtime to wtime and caches compiled code in `.wtaot` files. Scriptw execution and local Turso access each have their own host module. Only Turso starts a Tokio runtime.

## Quickstart

Building the host requires Rust 1.99, a C11 compiler, `pkg-config`, libcurl 7.85+ and OpenSSL 3+ development files. On Linux x86-64, the pinned toolchain needs glibc 2.38 for `goosew` and 2.39 for the standalone `wtime-aot` test build. On Debian Trixie or Ubuntu 24.04, install the native dependencies with the following command.

```sh
sudo apt-get install build-essential pkg-config libcurl4-openssl-dev libssl-dev ca-certificates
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

### Run a JavaScript worker with Scriptw

```sh
./out/dd deploy router examples/router.js --scriptw --public
curl -H 'Host: router.example.com' --data 'hello' http://127.0.0.1:8080/echo
```

The equivalent deployment setting is `"config": { "runtime": "scriptw" }`. This experimental option accepts one bundled module with a default object export and a `fetch` method. It supports buffered text and JSON, headers, URL parsing, async handlers and text KV bindings. Persist data in KV.

Both Scriptw builds use [Goose code](src/scriptw/web.goose) to emit the worker’s `Request`, `Response`, `Headers`, `waitUntil` and KV methods as Wasm. They share the [JavaScript URL implementation](src/dd_url.js) with the default runtime.

At deployment, Goose compiles the worker with Scriptw and validates its Wasm with wtime. The host then compiles it to native code with `wtime-aot` and checks initialization before dd publishes the deployment. The process caches up to 16 compiled modules. Each deployment gets a unique ID. After a restart or cache eviction, dd recompiles from the original JavaScript and binding names. Every invocation starts from isolated worker state with a 64 MiB linear memory limit and a 10 million fuel budget including initialization. For eligible workers, dd [restores an initialized instance](docs/architecture.md#wasm-and-scriptw) between requests. The worker suspends for KV operations so Goose can check the binding and perform the operation.

For direct HTTP requests without the front cache, dd can run up to eight Scriptw requests concurrently. While one Turso shard commits, other shards can serve requests. Ready writes on the same shard can share a transaction. Workers resume only after their write commits or fails. Set `DD_SCRIPTW_THREADS` to 1–8 on the server to tune CPU usage. The default interleaves requests on the server thread. Higher values enable parallel execution and include the server thread in the count. See [scheduling and durability](docs/architecture.md#scheduling-and-durable-kv-commits) for ordering and limits.

For byte-identical public GET requests, dd can reuse a deterministic Scriptw result. A KV read requires the same shard version and an idle shard. A repeated put or delete still takes a new version and waits for a full-sync commit. Set `DD_SCRIPTW_MEMO=0` to disable both [result and row reuse](docs/architecture.md#scriptw-result-reuse). The private metric `dd_scriptw_reused_results` counts reused responses and mutation plans.

Use the default JavaScript runtime for module graphs, binary bodies, streaming, WebSockets, Memory, outbound fetch, service clients and the Cache API. Default workers can call Scriptw workers through service bindings. A failed Scriptw compilation rejects the deployment and leaves the active version in place.

### Try the Scriptw Goose preview

The optional server uses [Scriptw PR #57 at `8763534`](https://github.com/mewhhaha/scriptw/commit/8763534ab4fc569cc71cd439b13cbbfb599ad911) for `--scriptw` deployments. The regular server keeps `90ca824`. Both use the Goose ES VM for ordinary JavaScript deployments. The preview supports more JavaScript features, including private fields, generators, Unicode normalization and `Intl.NumberFormat`. Its compiled server module is about twice as large and fresh requests can take longer.

The build downloads and verifies the pinned archive, then applies dd's [HTTP and KV integration](src/scriptw/preview). Use separate ports and a separate data directory so the regular server never has to reload preview-only workers.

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

Once `dd-host` is built, Goose edits go through `goosew` and `wtime-aot` without re-invoking Cargo. The default optimized build reuses compiled functions. For larger edits that invalidate the AOT cache, `DD_FAST=1` skips native optimization at the cost of slower execution. Rerun the normal build to switch back.

```sh
./build.sh server      # rebuild only dd_server
DD_FAST=1 ./build.sh server  # quick unoptimized AOT build
./build.sh dev         # rebuild only dd_dev_runtime
./build.sh cli         # rebuild only dd CLI
./build.sh test        # rebuild standalone zero-libc out/dd_test

./out/dd_test                                                # standalone Goose unit tests
python3 tests/e2e.py                                         # 10-suite server + CLI E2E tests
python3 scripts/verify-durable-state.py --server out/dd_server # 5-gen SIGKILL crash recovery
node scripts/check-dd-dev-transport.mjs                      # dd-vite dev runtime + streaming + WS + chat
```

The server embeds the decoder, validator and interpreter from [wtime PR #7](https://github.com/mewhhaha/wtime/pull/7) at `194877f`. On Linux, run `./build.sh wtime-preview && ./out/dd_test_wtime` to try its Goose AOT compiler too. The build verifies the pinned archive, bootstraps the compiler with the released `wtime-aot` and produces a separate standalone test binary. Hosted binaries and native Scriptw execution still use the Rust wtime host libraries.

See the [worker examples](examples/), [architecture](docs/architecture.md), [Vite and Vitest guide](docs/development.md#vite-and-vitest-worker-development), and [Fly deployment guide](deploy/fly/README.md).

## Prior art

Cloudflare’s [workerd](https://github.com/cloudflare/workerd) is a reference for the worker and binding model. Deno’s [celld](https://github.com/denoland/celld) explores self-hosted workers with durable state.

[MIT License](LICENSE) · [Third-Party Notices](NOTICE)
