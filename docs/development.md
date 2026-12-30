# Development Guide

Contributor-focused notes moved here so the root README can stay product- and usage-focused.

## Prerequisites

- [Native toolchain and libraries](../README.md#quickstart) for `./build.sh`
- Node.js 24 or newer and the pnpm version declared in `package.json`

Run `pnpm install --frozen-lockfile` and `./build.sh cli dev` before
`pnpm check:runtime-contract`. This checks the schema and shared config
fixtures against native packaging, Vite generation and stdio responses.
Use `DD_CLI_BIN="$PWD/out/dd" pnpm check:dd-vite-config` for the full bundle test.

## Local run

`./out/dd_server` defaults to:

- public listener: `http://127.0.0.1:8080`
- private listener: `http://127.0.0.1:8081`
- public base domain: `example.com`

Private control plane bearer auth is required by default:

```bash
export DD_PRIVATE_TOKEN=dev-token
./build.sh server cli
./out/dd_server
```

CLI default server is `http://127.0.0.1:8081`. To override it, pass `--server`,
set `DD_SERVER`, or put `base_url` in the nearest `dd.json`:

```bash
export DD_SERVER=http://127.0.0.1:8081
```

```json
{
  "$schema": "./schema/dd.schema.json",
  "schema_version": 1,
  "name": "my-worker",
  "entrypoint": "src/worker.ts",
  "base_url": "https://dd.example.com",
  "config": { "public": true }
}
```

The CLI selects the server from `--server`, then `DD_SERVER`, then `base_url`
in the current directory's `dd.json`, then the local default. Each saved
login belongs to one server URL. Surrounding whitespace and trailing slashes
are ignored. The scheme, port and base path are part of the URL.

```bash
./out/dd auth login --token "$DEPLOY_TOKEN"
./out/dd auth status
./out/dd auth logout
```

The CLI saves each login in a separate plaintext file under `~/.config/dd/`.
Logout removes only the selected server's login. If you used the old
`auth.json`, log in again for each server. DD ignores that file because it
doesn't identify a server.

`DD_TOKEN`, `DD_PRIVATE_TOKEN` and `PRIVATE_BEARER_TOKEN` override saved
logins in that order. They apply to any selected server, including for
`auth status`. Unset them when switching between saved logins.

Runtime fields at the top level of `dd.json` replace the corresponding nested
`config` fields in both CLI packaging and Vite. For example, top-level
`bindings: []` clears nested bindings. An explicit Vite plugin `config` replaces
the resolved project runtime configuration.

Scriptw compiles every JavaScript worker and its private modules to Wasm at deployment. Browser assets remain ordinary files.

## Build targets and tests

Run `just update-compilers` with the GitHub CLI installed to refresh the verified revisions from Scriptw and wtime on `main` and the latest stable goosew and wtime-aot binaries, then run the test suites. Use `python3 scripts/update-compilers.py --check` to check for drift. Scheduled CI builds try the newest revisions daily. Regular builds use the recorded revisions and SHA-256 digests in `build.sh`. Commit the updated pins and notices after validating any adapter changes.

After building a new Scriptw pin, run `python3 tests/scriptw-archive.py toolchain/scriptw-*.tar.gz` to compare extraction with a full scan. The build verifies the entire archive, then stops reading Git's contiguous `src/` tree once it has the sources and notices. This avoids walking the vendored Test262 corpus on every rebuild.

`./build.sh` downloads pinned tools. It emits C for the threaded programs, compiles independent units in parallel, and reuses unchanged objects under `out/native/` in separate fast and optimized directories. The resulting binaries run directly. Run a normal build after using `DD_FAST=1` to restore optimization.

The server and dev runtime share each target's Goose translation across profiles. In `out/native/<target>/goose`, goosew checks compiler and input contents, including embedded files. The build keeps the latest C blob for each target (about 57 MiB for the server). Remove the target's cache directory for a fresh build.

The compiler emits one C file with sections guarded by `G_IN_UNIT`. Each C preprocessor still reads the declarations, includes and guards, but sees a short error directive in place of large inactive bodies. A changed layout falls back to the full file. After changing goosew, run `./build.sh server` and `python3 tests/native-build.py --compare-server` to compare all 17 preprocessed units against the full generated program under both optimization levels. The default `python3 tests/native-build.py` runs the small layout and CLI checks.

```sh
./build.sh server      # rebuild only dd_server
DD_FAST=1 ./build.sh server  # quick build without C optimization
./build.sh dev         # rebuild only dd_dev_runtime
./build.sh cli         # rebuild only dd CLI
./build.sh test        # rebuild standalone zero-libc out/dd_test
./build.sh storage-bench  # build the storage probe

./out/dd_test                                                # standalone Goose unit tests
./out/dd_storage_bench                                       # storage checks and timings
python3 tests/e2e.py                                         # 10-suite server + CLI E2E tests
python3 tests/e2e.py --only storage-views                    # one independent worker check
python3 scripts/verify-durable-state.py --server out/dd_server # 5-gen SIGKILL crash recovery
node scripts/check-dd-dev-transport.mjs                      # dd-vite dev runtime + streaming + WS + chat
```

For a quick rerun, `python3 tests/e2e.py --help` lists the checks available with `--only`. Each starts a fresh server and uses a temporary data directory. Add `--standalone` to exercise the same check on the standalone Goose server. Run without `--only` for the full ten groups, including the tests that depend on earlier deployments and restarts.

The server embeds the decoder, validator and interpreter from the [pinned wtime revision](../NOTICE). Linux x86-64 builds also include its native guest library. Use `DD_BUILD_NATIVE_GUEST=0 ./build.sh server` to omit the library.

The full E2E suite builds a small native helper with `DD_FAST=1 ./build.sh restore-fixture`. It uses the SQLite adapter to save a worker that fails during initialization on restart. The suite needs a C compiler, pkg-config and SQLite development headers even with `--standalone` or a prebuilt server.

On Linux x86-64, the released `wtime-aot` bootstraps the pinned Goose compiler, which builds `out/dd_test`. Other hosts use the release compiler directly. Run `./build.sh test-bootstrap && ./out/dd_test_bootstrap` to check the release compiler separately.

When updating wtime, check the three patches applied by `prepare_wtime` in `build.sh`. The first lets the x64 compiler keep worker values in registers across more instructions. The second reuses the runtime's machine code between workers, and `python3 tests/bodies.py` compares it with newly compiled code. The third skips validating the runtime functions that already passed. A new validation rule must be covered by `reuse_context` or `reuse_op` in that patch. Run `./build.sh test-goose-server` to check exception handling, suspended storage calls and recovery after a worker exhausts its execution budget.

### Experimental Goose providers

These Linux x86-64 targets use sibling repositories. The default paths are `../goose-codecs`, `../goose-https`, `../goose-linux` and `../goose-sqlite`. To use different checkouts set `GOOSE_CODECS`, `GOOSE_HTTPS`, `GOOSE_LINUX` and `GOOSE_SQLITE`. All current dd targets use the commits in [providers.json](../experiments/standalone/providers.json). Each required checkout must contain its pinned commit. The separate historical deployment fixture uses the Linux provider’s own dependency versions. Normal native builds and public unit tests need none of these checkouts.

[CI](../.github/workflows/ci.yml) runs the direct Wasm unit suite with both compilers alongside the native reference job on every pull request. The standalone server matrix also runs `./build.sh test-goose-server` at `-O0` and `-O2`, including its IPv6 checks. It checks out the public provider repositories at the revisions in `experiments/standalone/providers.json`.

#### Standalone Goose server

See the [Goose parity plan](goose-parity.md) for measured differences and the checks required to switch the default build and CI.

On Linux x86-64, use all four provider checkouts above, Python 3.12+ with SQLite, Git, curl, tar, patch, strace and the OpenSSL command line. The build downloads pinned sources and bootstrap tools. Those tools still need glibc. The linked server runs without a dynamic loader or the C adapters in `host/native`.

```sh
./build.sh server-goose             # build the server
./build.sh test-goose-server        # build and exercise it over loopback
GOOSE_OPT=-O0 ./build.sh test-goose-server  # faster compiler profile
./build.sh cli
python3 -B tests/e2e.py --standalone  # same suite and CLI as native DD
```

See the [E2E comparison](goose-parity.md#current-e2e-result) for deployment and worker reuse results. The standalone server checks exercise HTTP and HTTPS independently.

The build produces `out/dd_server_goose.wasm` and `out/dd_server_goose`. Run the latter, a static executable built from the memory64 module by the wtime AOT toolchain. The module uses Linux-specific host imports. A generic WASI runtime cannot run it. The build checks the SQLite ABI, traces compiler inputs and inspects the ELF headers. The test publishes its outputs only after the HTTP checks pass.

**Use a fresh disposable directory and trusted test workers only.** Goose SQLite implements a bounded subset of dd's queries and storage format. Keep live databases away from this build. The regular server and release packages still use native adapters.

```sh
server="$PWD/out/dd_server_goose"
root="$(mktemp -d)"
export DD_PRIVATE_TOKEN="$(openssl rand -hex 24)"
(
  cd "$root" || exit 1
  exec "$server" --allow-files . --allow-env DD_PRIVATE_TOKEN -- --data-dir= \
    --public-base-domain example.com --bind-public-addr 127.0.0.1:8080 \
    --bind-private-addr 127.0.0.1:8081
)
```

Each listener accepts one loopback address. For IPv6 use `--bind-public-addr '[::1]:8080' --bind-private-addr '[::1]:8081'`. You can choose IPv4 and IPv6 independently. Use the private API on port 8081 for authenticated deployment. Send worker requests to port 8080 with `Host: <worker>.example.com`. Stop with Ctrl+C. Reuse the same directory to test restart. The directory holds databases and executable worker artifacts. Keep it private to the server user. The cache checks ownership, permissions, build identity and checksums before loading an image.

A private deployment or rollback waits up to two seconds for active requests to drain. Scriptw compiles cold deployments in a separate process. DD then gives all running fetch executors a further two seconds to acknowledge the compiled image before publishing the route. An unsuccessful transfer returns HTTP 503 and leaves the previous route active. Only a failed executor loses its warm instances. DD replaces it on demand.

The server caches up to eight compiled templates. On restart it checks the saved image, installs the native template and releases the temporary image buffer. The original Wasm size still counts toward the cache limit. A warm instance can serve requests after its template leaves the cache. If both are gone and another request is active, DD returns HTTP 503. Retry after the active request finishes.

By default the standalone server has no cumulative byte limit for writing deployment objects and Scriptw images. Individual objects are limited to 64 MiB and images to 128 MiB. To cap these writes for the lifetime of the process, pass `--output-limit BYTES` before `--`. An image that exceeds the remaining budget can still run from memory. If the server cannot save a required deployment object, it returns HTTP 503 and keeps the previous route active. Restarting resets the counter. This setting also affects wtime file reads and directory listings. It does not bound SQLite growth or total disk use.

The test needs both IPv4 and IPv6 loopback. It covers replacement during an HTTPS request, rollback, persistence across restart, cache corruption and eviction, text and binary KV, Memory transactions, stock SQLite integrity, gzip, SHA-256, HMAC, HKDF, PBKDF2 and AES-GCM. It also tests a 1 MiB source with public assets and private modules, damaged deployment objects, DNS pins, blocked internal addresses, hostname checks and CA rotation.

With `--cache`, DD stores eligible responses in `cache.db` before applying HTTP compression. A matching GET or HEAD returns `x-dd-cache: HIT`. Requests with cookies or authorization bypass the shared cache. The SQLite provider accepts up to 512 KiB per response body, subject to the server’s separate limits on encoded calls, headers and keys. A new deployment gets its own cache namespace.

The standalone Memory writer supports split state tables and primary indexes on SQLite shards of up to 128 pages. Encoded state values may span pages up to 12,288 bytes per value, including serialization overhead. The metadata, command receipt and outbox tables still have single-leaf limits. A multi-page transaction in the durability suite writes 33 items including a 5,000-byte string and verifies recovery with stock SQLite.

Each standalone SQL worker keeps up to eight KV and Memory shards open. On Linux filesystems with `O_TMPFILE`, DD can write and sync a new shard before linking it into the state directory. If this is unavailable, the SQLite provider creates the shard with its usual rollback journal. Neither path replaces a competing writer’s file.

A writer syncs each commit to the write-ahead log before sending a receipt. A checkpoint copies committed pages into the database and resets the log. At 48 frames (about 193 KiB), the worker schedules a checkpoint after 64 ms of inactivity or when it evicts that shard. Under continuous load, it attempts one at 1,000 frames (about 3.9 MiB). The larger log during a burst trades extra space and potential recovery work for fewer pauses on requests that follow a write. A reader holding a snapshot or another writer holding a lock can delay the checkpoint past either threshold. The next successful write can retry.

The standalone provider recognizes a narrow form of trigger installed by SQLite on a complete shard. Its definition must fit on the schema page.

```sql
CREATE TRIGGER reject_effect BEFORE INSERT ON memory_outbox
WHEN NEW.kind = 'reject' BEGIN SELECT RAISE(ABORT, 'blocked'); END;
```

The name, kind and message can vary. DD compares the kind byte for byte. A match fails the insert and DD rolls back the Memory command, including any earlier effects. In a group, successful sibling commands can still commit. Other trigger forms remain unsupported and prevent opening the shard.

The durability checks kill the server process group with `SIGKILL` after acknowledged writes. Across restarts they verify active deployments, KV deletes and rewrites, increasing versions, concurrent Memory updates and idempotent command replay. Stock SQLite independently checks database copies without the shared-memory index. Other copies simulate torn KV and Memory commits and a bad checksum in a complete WAL frame. DD discards an incomplete append, refuses a corrupt shard and keeps unrelated shards available. These tests cover process crashes and simulated file damage. Physical power loss remains untested.

##### Deployment size and backups

`POST /v1/deploy` uses DD's 64 MiB request body budget, including JSON, Base64 assets and private modules. There is no separate 12 KiB source cap. The compiler still enforces its code and artifact limits. Other HTTP requests and encoded Scriptw calls remain bounded to 512 KiB. Outbound messages allow 60,000 bytes including framing. Crypto inputs are bounded to 64 KiB. AES-GCM requires a 12-byte IV and accepts tags of 4, 8 or 12–16 bytes.

Large source, configuration, asset, module and header fields live in `dd-object-v1-*` files. DD syncs them before the SQLite transaction publishes a deployment. Readback, restart and rollback check the SHA-256 digest. Missing or damaged files prevent activation. **Keep the objects with the databases**, including when restoring a backup. Stop the experimental server before copying its directory. The `scriptw-*` files are rebuildable. Deployment objects are retained for history and have no automatic garbage collection. Older binaries cannot restore deployments that reference objects.

##### Outbound HTTPS

Outbound HTTPS is disabled when no HTTPS options are supplied. To enable it with the host's public CA bundle and resolver settings, run the following from the repository root with the server stopped. Use the same private directory and token as above.

```sh
./scripts/prepare-goose-https.sh "$root"
(
  cd "$root" || exit 1
  exec "$server" --allow-files . --allow-env DD_PRIVATE_TOKEN -- --data-dir= \
    --public-base-domain example.com --bind-public-addr 127.0.0.1:8080 \
    --bind-private-addr 127.0.0.1:8081 \
    --https-ca-file https-ca.pem --https-resolv-conf https-resolv.conf
)
```

The optional setup script copies a PEM bundle and `/etc/resolv.conf` into the private directory. Set `DD_HTTPS_CA_FILE` or `DD_HTTPS_RESOLV_CONF` to select different input files. This is a snapshot of the exported PEM certificates, independent of OS-specific trust policies. The server requires regular files and rejects invalid settings at startup. Rerun the script after system updates. It replaces each file atomically. New exchanges reread the CA bundle and fail closed on invalid updates. Restart to pick up resolver or route changes.

- Give each worker an explicit `egress_allow_hosts` list, for example `["api.example.com:443"]`. DD checks the list before DNS and verifies TLS against the requested hostname. Both request handlers and WebSocket wake handlers use the same policy.
- Scriptw follows redirects by default. DD checks each destination again, including changes in scheme, hostname or port. Use `redirect: "manual"` to return the redirect response or `redirect: "error"` to reject it.
- Use a trusted IPv4 or IPv6 resolver that accepts [DNS over TCP](https://www.rfc-editor.org/rfc/rfc7766.html). DD uses up to three nameservers and looks up absolute names without search suffixes. Use `nameserver ::1` for the default port or `nameserver [::1]:5353` for a custom port.
- Use DNS names in HTTPS URLs. DD tries [AAAA records](https://www.rfc-editor.org/rfc/rfc3596.html) first, allowing up to 2.5 seconds and at most half the remaining request time for IPv6 resolution and connection. If no eligible IPv6 address connects, DD tries A records. Fallback ends before TLS starts so a failed exchange cannot replay a request.
- Automatic routing excludes private, loopback, link-local and other special-use ranges for [IPv4](https://www.iana.org/assignments/iana-ipv4-special-registry/iana-ipv4-special-registry.xhtml) and [IPv6](https://www.iana.org/assignments/iana-ipv6-special-registry/iana-ipv6-special-registry.xhtml), plus the [Azure platform address](https://learn.microsoft.com/en-us/azure/virtual-network/what-is-ip-address-168-63-129-16). Keep network-level egress rules in place.
- For an operator-approved destination, add `--https-routes FILE`. Each line contains an exact `hostname:port` and an IPv4 or unbracketed IPv6 address. For example, `api.example.com:443 =fd00::8` requires that exact AAAA answer. A pin never falls back to another address. Omit the equals sign for a static route without DNS. Scoped addresses and IPv4-mapped IPv6 addresses are unsupported. These mappings explicitly allow private destinations. Omit `--https-resolv-conf` to restrict the server to static routes. A route never bypasses the worker's allowlist or certificate verification.
- To migrate from the previous preview, supply the existing route file explicitly and convert a DER root with `openssl x509 -inform DER -in https-root.der -out https-ca.pem`. DD no longer discovers either file implicitly.

##### Outbound HTTP

Cleartext HTTP is disabled by default. To reach a trusted test origin, put its exact authority and address in a separate file inside the server directory. Include the port even for port 80. For example, to allow a local service on port 9000 through three different URLs, run the following.

```sh
cat > "$root/http.routes" <<'EOF'
127.0.0.1:9000 127.0.0.1
[::1]:9000 ::1
fixture.test:9000 127.0.0.1
EOF
```

Add `--http-routes http.routes` after `--` in the server command and grant the worker only the authorities it needs in `egress_allow_hosts`, such as `["127.0.0.1:9000"]`. Restart after changing routes. The server checks both permissions on each redirect, including requests from WebSocket handlers. HTTP uses static addresses only. An IP literal must match the address on its line. DNS pins with `=`, scoped addresses and IPv4-mapped IPv6 addresses are rejected.

HTTP needs no CA bundle. It provides no encryption or peer authentication. HTTPS settings never grant HTTP access and failed TLS verification never triggers a cleartext retry. Both transports support GET, HEAD and POST. The HTTP client also accepts HTTP/1.0 responses and bodies delimited by a clean connection close.

These options apply to worker fetches. Both server listeners still use loopback HTTP. See [runtime settings](runtime.md) for inbound TLS termination.

#### Response compression

```sh
./build.sh server cli server-codecs
python3 -B tests/e2e.py --server "$PWD/out/dd_server_codecs"
python3 -B benchmarks/worker-http/compare-codecs.py --requests 50
```

`out/dd_server_codecs` runs the current server with Goose encoders for gzip, deflate, Brotli and Zstandard. Two encoder threads own separate histories. Each fetch slot always returns to the same thread, and the next stream resets the previous state even after a disconnect. The build omits `host/native/encoding.c` and its direct codec dependencies. Other dependencies, including libcurl, may still load those libraries. The server still builds through Goose’s C backend.

The [paired measurements](../benchmarks/worker-http/README.md#optional-goose-compression) explain why the regular server keeps native compression. The alternate binary is for local evaluation. The private dependency and its release checks are separate from dd distribution builds.

#### HTTPS

`./build.sh test-https` compiles dd’s header helpers with Goose TLS and the same goose-codecs revision as the standalone server. It needs Python 3, Git, patch, tar and the OpenSSL command line. A local Python TLS peer checks an HTTP/1.1 POST, repeated headers, four response codings, malformed and oversized results, redirects, truncation and certificate failures. The fixture uses a socket pair and a temporary certificate authority. Production transfers still use libcurl for DNS, connection pooling, trust and cancellation.

For the upstream loopback and connection reuse tests, run `sh scripts/toolchain.sh` in the goose-https checkout. Put its `build/tools/goose-to-wasm-v2026.6-11-linux-x64/bin` and `build/tools` first on `PATH`. Run `python3 -B tests/dd/compare.py --profile release` and `python3 -B tests/dd/serial.py --profile release` there. Those tests use the provider’s pinned dd snapshot, libcurl 8.14.1 and the Debian 13 CA fixture.

#### Static Scriptw worker

Run `./build.sh test-goose-worker` on Linux x86-64 with the goose-linux checkout and strace. Set `GOOSE_OPT=-O0` for the fast profile. The default is `-O2`. This target uses the current dd compiler, HTTP parser, Scriptw fetch queues and guest driver. Goose Linux stages these in a temporary tree and supplies the listener, process workers and static linker. The build checks the compiler trace and ELF headers before running HTTP requests.

The target saves `out/dd_worker_preview.wasm` and the linked executable `out/dd_worker_preview`. Run the executable to print a loopback address, then send a GET or POST to that address. The embedded worker echoes the method, path and body. Each request starts with fresh globals. Stop it with SIGTERM or Ctrl+C.

This preview compiles one fixed worker at startup. It tests a corrupt image checksum, request isolation, rejected outbound fetch, subsequent recovery and clean shutdown. It has no deployment API, disk cache, storage or outbound service. Use the standalone Goose server above to test those services together.

#### Linux host and SQLite

`./build.sh test-goose-host` needs all four repositories, Python 3.11+, Git, curl, tar, patch, binutils, wabt, strace, dpkg-deb, OpenSSL and the provider’s fixture versions of Node (24.22.3 with OpenSSL 3.5.9), Brotli (1.1.0) and Zstandard (1.5.7). It downloads additional pinned build tools and SQLite reference packages. All database work uses disposable fixtures. Never point the experimental pager at live data.

The command performs two separate checks.

1. Compile the current server with Goose compression, the Linux socket, polling, signal and completion adapters, and 22 Goose SQLite bindings. Inspect the imports in `out/dd_host_preview.wasm`. This target stops at import inspection for the current server. The standalone Goose server target completes the link and executes it.
2. Build and execute the Linux provider’s **older dd fixture** at `ca6dff2` as a static ELF with all four providers. It exercises authenticated deployment, gzip, KV and Memory recovery, rollback, restart and stock SQLite integrity. Its 12,288-byte deployment limit, fixture-specific network permissions and bounded SQLite implementation preclude using it as a production server.

## Distribution builds

Run `./build.sh all` for the server, CLI, development runtime and standalone tests. The release workflow packages the native binaries and smoke-tests a deployment in a temporary directory. To build a container image, run `docker build -f deploy/Dockerfile -t dd-server .` from the repository root.

## Vite and Vitest worker development

The repo includes a native dev runtime and a source-only Vite package:

- [src/dd_dev_runtime.goose](../src/dd_dev_runtime.goose)
- [packages/dd-vite](../packages/dd-vite)
- [packages/dd-runtime](../packages/dd-runtime)

The JS helper launches `dd_dev_runtime` and sends deployment and control commands
over stdio. Each worker receives a loopback HTTP listener sharing the production
streaming and WebSocket transport. Requests preserve their original URLs and stream
bodies in both directions; disconnects cancel the native invocation.

`@mewhhaha/vite-plugin-dd` can use the optional `@mewhhaha/dd` wrapper package. That wrapper has
platform-specific optional dependencies such as `@mewhhaha/dd-linux-x64`,
`@mewhhaha/dd-linux-arm64`, `@mewhhaha/dd-darwin-arm64`, and
`@mewhhaha/dd-win32-x64`, so package managers install only the runtime binary for
the current `os` and `cpu`. In a source checkout, run `./build.sh dev` to build `out/dd_dev_runtime` for the JS client.

Vitest example:

```js
import { afterAll, expect, test } from "vitest";
import { createWorkerTestRuntime } from "@mewhhaha/vite-plugin-dd/vitest";

const worker = await createWorkerTestRuntime({
  entry: new URL("./src/worker.js", import.meta.url),
});

afterAll(() => worker.close());

test("worker fetch runs in dd", async () => {
  const response = await worker.fetch("https://worker.test/");
  expect(response.status).toBe(200);
});
```

Vite example:

```js
import { defineConfig } from "vite";
import dd from "@mewhhaha/vite-plugin-dd";

export default defineConfig({
  plugins: [
    dd(),
  ],
});
```

The package default export is the plugin factory, so local configs can name it
however they prefer. The named `ddVitePlugin` export still exists. By default,
the plugin looks for `dd.json` in the nearest package root and uses that file
for the worker name, source `entrypoint`, and deploy `config`. Inline plugin
options override `dd.json`.

By default, app requests to the Vite dev server hit the worker at the root, so
`localhost:5173/anything` behaves like the eventual deployed app. Vite's own
HMR, module, and source requests bypass the worker. The plugin also registers a
Vite Environment API environment for the entry worker, backed by Vite's fetchable dev
environment API. Framework code can dispatch a `Request` to that environment
while the worker still runs in the native `dd` runtime.
Closing a Vite environment or the dev server closes its native runtime. An
unused environment does not start a runtime, and failed initialization releases
the runtime it created.
During Vite hot updates, the plugin leaves Vite's normal browser and framework
HMR path alone, discards the deployed worker, and lazily rebuilds it on the next
worker request.

For React Router framework mode, use the dedicated subpath preset:

```js
import { reactRouter } from "@react-router/dev/vite";
import { defineConfig } from "vite";
import ddReactRouter from "@mewhhaha/vite-plugin-dd/react-router";

export default defineConfig({
  plugins: [
    ddReactRouter(),
    reactRouter(),
  ],
});
```

React Router RSC uses `@mewhhaha/vite-plugin-dd/react-router-rsc`, which sets
up the dd-backed `rsc` environment and runnable `ssr` child environment expected
by `@vitejs/plugin-rsc`.

The plugin uses Vite's Environment API and lets frameworks merge their SSR
environments. On a hot update the plugin bundles the changed worker and redeploys it to the native runtime.

During `vite build`, the plugin also writes a deployment config into Vite's
output directory:

```text
dist/client/
dist/<entry-worker>/dd.deploy.json
dist/<entry-worker>/worker.js
dist/dd.workers.json
```

Set `deploymentConfig: false` or `deploymentConfig: { enabled: false }` to
build worker bundles without deployment configs, private-module copies, or
generated asset policy files. The worker manifest then omits `deployConfig`.
Use `deploymentConfig.entrypoint` and `deploymentConfig.output` to change the
bundle and config filenames inside the entry worker's output directory, for
example `bundle/main.js` and `metadata/deploy.json`. Auxiliary workers accept
the same options under `deployment`. Generated config paths are relative to
the config's directory, including private modules staged beside that config.

By default, the plugin uses root `dd.json` as the source config. That file can
point at `src/worker.ts` and source assets. The generated output config
preserves only the deploy fields the CLI consumes, such as `name`, `config`,
`base_url`, and `temporary`, then replaces `entrypoint` with the bundled worker
path and `assets_dir` with the sibling client output directory. It also excludes the
generated worker and config file from static asset packaging. Unknown source
config keys are rejected against `schema/dd.schema.json`. The plugin
also writes `_headers` in the client output directory with an immutable cache policy for Vite's
fingerprinted build assets, such as `/assets/*`.

The plugin writes the entry, private JavaScript chunks and a manifest. Deploy
the generated `dd.deploy.json` with `dd deploy-config` so dd receives all three.
Scriptw compiles the worker at deployment. The browser continues to receive
JavaScript from the client directory for hydration, navigation and prefetching.

## Private server modules

Server-only module assets can be listed in `server_modules`. These files are
uploaded with the worker, are not served as public static assets, and can be
imported from the worker module graph:

```json
{
  "server_modules": [
    { "type": "Json", "path": "./data/config.json", "file": "./data/config.json" },
    { "type": "Text", "path": "./sql/query.sql", "file": "./sql/query.sql" },
    { "type": "Data", "path": "./fixtures/blob.bin", "file": "./fixtures/blob.bin" },
    { "type": "CompiledWasm", "path": "./wasm/filter.wasm", "file": "./wasm/filter.wasm" }
  ]
}
```

File paths are relative to the source config directory. Vite stages the private
files into `dist/<entry-worker>/server-modules/` and rewrites the generated
config, so the worker output can be moved without retaining the source tree.

Scriptw accepts `ESModule`, `Json`, `Text` and `Data`. Resolve modules with relative specifiers such as
`await import("./lib/report.js")`. A dynamically selected module must be in the
manifest. Scriptw compiles its initializer at deployment and runs it once per
instance on first import. Static dependencies of the worker entry cannot use
top-level await. A changed module causes the server to rebuild the linked image.

Use import attributes for JSON, text, and bytes modules, for example
`import config from "./data/config.json" with { type: "json" }`. `CompiledWasm`
imports default-export a `WebAssembly.Module`.

```js
dd({
  // Optional: override the root dd.json or provide the config inline.
  deploymentConfig: {
    input: { name: "local-dev", entrypoint: "src/worker.ts", config: { public: true } },
  },
});
```

Package or deploy the generated config with:

```bash
./out/dd package-deploy-config dist/<entry-worker>/dd.deploy.json --allow-outside-config-root
./out/dd deploy-config dist/<entry-worker>/dd.deploy.json --allow-outside-config-root
./out/dd deploy-config dist/<entry-worker>/dd.deploy.json --allow-outside-config-root --temporary
```

The generated config points at sibling client assets, so the CLI requires the
explicit `--allow-outside-config-root` flag. Check that path before deploying.

`--temporary` keeps a worker deployed for one hour. Redeploying the same
temporary worker with `--temporary` refreshes that hour, and a normal redeploy
makes it permanent. A temporary deploy over an existing permanent worker is
rejected.

For CI, mint a scoped token once through the private control plane, then
deploy through the public endpoint:

```bash
./out/dd --server http://127.0.0.1:8081 mint-token \
  --name my-worker-ci \
  --worker my-worker \
  --public \
  --memory-binding ROOM \
  --max-source-bytes 1048576 \
  --max-assets 256 \
  --max-asset-bytes 16777216

export DD_TOKEN=dddt_...
./out/dd --server https://dd.example.com deploy-config dist/<entry-worker>/dd.deploy.json --allow-outside-config-root
```

The token capability set controls worker names, public/private deploys,
bindings, internal trace configuration, source and asset size limits, expiry,
and max uses. The token `--name` is a unique lowercase, dash-delimited id used
for listing, reading, and deleting the token. Omit expiry for a long-lived
repository token. For local use, store the returned token with:

```bash
./out/dd --server https://dd.example.com auth login --token "$DEPLOY_TOKEN"
./out/dd --server https://dd.example.com deploy-config dist/<entry-worker>/dd.deploy.json --allow-outside-config-root
```

Revoke with:

```bash
./out/dd --server http://127.0.0.1:8081 delete-token my-worker-ci
```

Deployment history and deploy-token metadata live in the durable
`store/control.db`. Each worker retains its five newest successful deployments.
The private control plane exposes the matching lifecycle commands:

```bash
./out/dd list-deployments --worker my-worker
./out/dd inspect-deployment DEPLOYMENT_ID
./out/dd rollback my-worker DEPLOYMENT_ID
./out/dd undeploy my-worker
```

On the first startup after upgrading, recognized `workers/*.json` and
`tokens.json` stores are imported transactionally. Unknown formats stop startup
instead of being skipped.

`dd_dev_runtime` is for local development and testing. Keep it off production networks.

For faster startup outside this source checkout, build the bridge once and point
the JS client at it:

```bash
./build.sh dev
export DD_DEV_RUNTIME_BIN="$PWD/out/dd_dev_runtime"
```

To produce the package runtime binary for the current host, run the package helper.

```bash
./scripts/build-dd-runtime-package.sh
```

That writes the binary into the matching `packages/dd-runtime-*/bin` directory.


### Development runtime options

The client starts `dd_dev_runtime --stdio`. A streaming upload is read on demand in this local process, so a stalled upload can delay other dev requests.

Use `onConsole` for worker logs. The native runtime rejects inspector,
code generation and wtime tuning flags. Run `out/dd_dev_runtime --help` for
the supported flags.

## Raw deploy/invoke API

Deploy:

```bash
curl -X POST http://127.0.0.1:8081/v1/deploy \
  -H "authorization: Bearer dev-token" \
  -H "content-type: application/json" \
  -d @- <<'JSON'
{
  "name": "hello",
  "source": "export default { async fetch() { return new Response('hello from worker'); } }",
  "config": {
    "public": true,
    "bindings": [
      { "type": "kv", "binding": "MY_KV" },
      { "type": "service", "binding": "AUTH", "service": "auth-worker" }
    ]
  }
}
JSON
```

Invoke:

```bash
curl -H "authorization: Bearer dev-token" http://127.0.0.1:8081/v1/invoke/hello/
```

Public invoke shape uses host routing:

```bash
curl -H "host: hello.example.com" http://127.0.0.1:8080/
```

## Contributor checks

Run `just check` for the standalone suite, storage and version checks, HTTP integration, crash recovery and development transport tests. The HTTP suite covers the pinned Scriptw compiler, including Unicode, private fields and generators. See [the HTTP benchmark](../benchmarks/worker-http/README.md) for release comparisons.
