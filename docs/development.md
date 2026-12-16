# Development Guide

Contributor-focused notes moved here so the root README can stay product- and usage-focused.

## Prerequisites

- [Native toolchain and libraries](../README.md#quickstart) for `./build.sh`
- Node.js 24 or newer and the pnpm version declared in `package.json`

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
  "base_url": "https://your-dd-app.fly.dev",
  "config": { "public": true }
}
```

Set `DD_RUNTIME_PREWARM_WORKERS=worker-a,worker-b` on the server to start one
serving isolate before publishing each selected deployment. Startup uses the
regular isolate budget. Deployments use lazy startup when the budget is full.
The isolate follows the normal idle retirement policy after publication.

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

The default JavaScript worker uses the Goose ES VM with `src/dd_web_runtime.js`. For single-module workers, `--scriptw` selects the optional compiler and Goose wtime interpreter. See [runtime architecture](architecture.md) for the execution and database boundaries.

## Distribution builds

Run `./build.sh all` for the server, CLI, development runtime and standalone tests. The release workflow packages the native binaries and smoke-tests a deployment in a temporary directory. The Fly image installs the runtime libraries and runs `dd_server` directly.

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
environments. A development module runner loads Vite-transformed modules inside
the native isolate and invalidates them on hot updates.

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
just fly-worker-deploy-config dist/<entry-worker>/dd.deploy.json --allow-outside-config-root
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
./out/dd --server http://127.0.0.1:18081 mint-token \
  --name my-worker-ci \
  --worker my-worker \
  --public \
  --memory-binding ROOM \
  --max-source-bytes 1048576 \
  --max-assets 256 \
  --max-asset-bytes 16777216

export DD_TOKEN=dddt_...
./out/dd --server https://your-dd-app.fly.dev deploy-config dist/<entry-worker>/dd.deploy.json --allow-outside-config-root
```

The token capability set controls worker names, public/private deploys,
bindings, internal trace configuration, source and asset size limits, expiry,
and max uses. The token `--name` is a unique lowercase, dash-delimited id used
for listing, reading, and deleting the token. Omit expiry for a long-lived
repository token. For local use, store the returned token with:

```bash
./out/dd --server https://your-dd-app.fly.dev auth login --token "$DEPLOY_TOKEN"
./out/dd --server https://your-dd-app.fly.dev deploy-config dist/<entry-worker>/dd.deploy.json --allow-outside-config-root
```

Revoke with:

```bash
./out/dd --server http://127.0.0.1:18081 delete-token my-worker-ci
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

`dd_dev_runtime` is explicitly a debug/dev surface. The JS client starts it with
`--allow-code-generation` by default so worker code using `eval` or
`new Function` can run during local test/dev. Do not expose this binary as a
production control plane.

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


### Debugging workers

The development runtime can serve Chrome DevTools for every worker isolate:
breakpoints, stepping, scopes, the console with inspectable objects, and
pausing a busy loop. Turn it on in the Vite plugin:

```js
export default defineConfig({
  plugins: [dd({ inspect: true })],
});
```

`inspect: true` listens on `127.0.0.1:9229`; `inspect: "127.0.0.1:9339"` picks
another address. The same option works on `createDdRuntime({ inspect: true })`,
and the runtime itself takes `dd_dev_runtime --stdio --inspect[=[host:]port]`.
Vite's log then shows where the debugger listens and, as each worker isolate
starts, a `devtools://` URL that opens DevTools on it.

To attach, open `chrome://inspect` in Chrome. Each isolate is listed as
`<worker> (isolate <n>)`; click **inspect**. **Open dedicated DevTools for
Node** keeps one window that reattaches by itself whenever a new isolate
starts. For an address other than `127.0.0.1:9229`, add it under **Configure**
first. Pasting a printed `devtools://` URL into the address bar works too. The
endpoints are Chrome's usual ones: `/json/list` (one target per isolate, with a
random WebSocket path), `/json/version`, and the WebSocket itself.

While inspecting, the runtime keeps one isolate per worker running, so the
isolate you attached to is the one that serves requests, and it drops the
request wall-time, queue-wait and startup limits, so a request paused at a
breakpoint waits for you instead of being terminated. A redeploy starts a new
isolate, which is a new target; DevTools keeps breakpoints by script URL and
sets them again when it reattaches. Inline workers appear as
`file:///dd/worker.js`, module graphs under `dd-module://graph/...`; bundling
with `sourcemap: "inline"` lets DevTools show the original sources.

Console calls still print in the terminal. While a DevTools session is
attached they also appear in DevTools at the worker's call site, with objects
you can expand; calls from before you attached are not replayed.

Top-level module code runs as soon as an isolate starts, before you can set a
breakpoint. `dd_dev_runtime --inspect-wait` holds each isolate's worker
evaluation until a debugger attaches and lets it run: DevTools does so right
after setting its breakpoints, so breakpoints it remembers by URL hold in
top-level code too. Stopping the runtime still ends a paused or waiting
isolate; after a redeploy, a request paused in the old isolate finishes once
you resume it.

The inspector runs any code it is sent. It binds to loopback by default and
refuses a host name that resolves anywhere else; listening beyond this machine
takes an explicit IP address (`--inspect=0.0.0.0:9229`) and prints a warning.
Requests whose `Host` is not an IP address or `localhost` are refused, which
keeps web pages from reaching it through DNS rebinding. `dd_server` never
creates an inspector.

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

## Fly helpers

- proxy private port: `just fly-proxy <app>`
- deploy worker through proxy: `just fly-worker-deploy <name> <file> [flags...]`
- deploy a generated worker config through proxy: `just fly-worker-deploy-config <config> [flags...]`

Canonical operational guide: [deploy/fly/README.md](../deploy/fly/README.md)
