# Switching DD to standalone Goose

Keep the native server as the reference until the same client, workload and stored data work on both builds. Switch the server first. Switch the CLI, development runtime and storage benchmark separately before retiring C from the default build.

The target is a static wtime AOT executable for each shipped program. Workers still arrive as JavaScript or Wasm. Scriptw compiles worker JavaScript, and browser assets remain browser assets. Python, Node and stock SQLite can remain independent build and test tools.

## Current progress

Public CI runs Goose AOT unit tests alongside native CI. The standalone server matrix on main needs [private provider access](development.md#experimental-goose-providers). [Goose SQLite 1163af1](https://github.com/mewhhaha/goose-sqlite/commit/1163af106391abae718c98ef2dd4dd49aa13c55a) adds multi-page Memory state and index writes, including overflow and rollback. The original 33-item storage check passes with the standalone launcher. The 4,100-byte and 5,000-byte writes now return HTTP 200.

[Goose SQLite 4e359d8](https://github.com/mewhhaha/goose-sqlite/commit/4e359d8c807246ef43a07329209cebc02a953991) supports [conditional outbox aborts](development.md#standalone-goose-server). Previously, installing the trigger made even reads fail before the transaction started. The original `check_memory_effects` test now passes.

[Goose SQLite 0ab9799](https://github.com/mewhhaha/goose-sqlite/commit/0ab979907b23aec2619040a25dc16e4b53a198ed) stores cache bodies up to 512 KiB. The old 12 KiB limit excluded the 28,672-byte encoding fixture. Separately, the server stopped the synchronous worker on every completion. Keeping it warm across successful fetches restores the native counter sequence `1,2,3,1,4` in the cache case below.

Warm standalone workers now [reuse a Memory value](architecture.md#scriptw-result-reuse) after scheduler validation. On the `/point`, `/point`, `/follow` sequence, local reads increased from zero to four while total point hits stayed at four. The next read after an external SQLite commit observed the new value and counted no hit.

Warm workers can now reuse [several KV keys on one shard](../benchmarks/worker-http/README.md#storage-read-measurements). The 70 distinct `/fresh/` requests, an external SQLite write and subsequent KV mutations pass.

The [standalone service checks](../tests/goose_server.py) cover private Scriptw and pure Wasm targets, cold reload, KV writes and deletes, and replacement with a Memory-backed worker.

The [E2E suite](../tests/e2e.py) now deploys the crypto/WebSocket worker (`cws`). In the original failing run, the supervisor had written about 250 MiB. Saving the 8.3 MiB Scriptw image exceeded wtime’s cumulative 256 MiB output budget. The [standalone server](development.md#standalone-goose-server) now handles an explicit budget as a fallible write and defaults to no lifetime cap on these writes.

The suite passes `/crypto`, `/keys` and `/tags` with [Goose HTTPS d174398](https://github.com/mewhhaha/goose-https/commit/d1743988452d1d164f784b9dc1cb635b6493a039). The AES-GCM response matches native byte for byte at all seven tag lengths, including rejection of altered tags.

### Outbound requests from WebSocket handlers

Previously, both ordinary fetch and WebSocket wake returned an allowlist error for an approved loopback HTTP URL. The HTTPS parser rejected the URL before the worker grant was checked. [Goose HTTPS a143788](https://github.com/mewhhaha/goose-https/commit/a1437881cddd78d3647509521a8a8b567e591621) adds an explicit single-use HTTP exchange. DD requires [a separate static route](development.md#outbound-http) and a worker grant. HTTP and HTTPS share cancellation, response limits and decoding. [Scriptw](../src/dd_scriptw_platform.js) follows redirects one hop at a time and DD checks each destination.

The [standalone tests](../tests/goose_server.py) run the same [worker](../tests/crypto_ws.js) and loopback origin as native DD. They check IPv4, IPv6, hostnames, blocked destinations, manual redirects, gzip and escaped paths. The HTTPS tests check both handlers and count DNS lookups, including a redirect to an unlisted host. The isolated `check_worker_runtime` passes with the same loopback route and timeout settings as the full suite, including streaming, abort, timeout and drain.

### Current E2E result

Run `python3 -B tests/e2e.py --standalone` after building the CLI and standalone server. The launcher grants a temporary directory, forwards the test settings and adds one static HTTP route. Native DD and standalone Goose both pass all ten groups on Linux x86-64. The listeners use the same address reuse setting as native DD so an immediate restart can bind while closed connections remain in `TIME_WAIT`.

In group 10, calling A twice, deploying B and calling A again used to return `1, 2, 1` on standalone. Both builds now return `1, 2, 3`. [Compiled images](../experiments/standalone/image_transfer.goose) reach running executors without restarting them. A separate comparison found zero unexpected resets across the eight deployment and rollback cases that previously reset A. Replacing A itself still starts its counter at 1.

The [standalone transfer test](../tests/goose_server.py) stops an executor during deployment and kills a replacement before rollback. It checks that failed publication leaves the route unchanged, a healthy core keeps its counter and a retry succeeds. A cold request can still receive HTTP 503 if another request is active and both its template and instance have been evicted.

## Baseline at DD `6edda03`

The [standalone suite](../tests/goose_server.py) passed at `-O0` and `-O2`. It covers Linux IPv4 and IPv6 loopback, HTTPS, crypto, gzip, deployment objects, rollback, artifact eviction and [crash recovery](../tests/goose_durability.py). The linked server has no dynamic loader. The separate .wasm file uses Linux host imports.

I compared the local Linux binaries using disposable directories and the same CLI. For the standalone tests below, a temporary launcher selected the data directory as the working directory, granted file access there, forwarded DD settings and passed `--data-dir=`. This isolates application behavior from startup differences.

- **Launch fails first.** The [release smoke test](../scripts/package-release-artifacts.py) passed with native DD, exited with status 1 on the unmodified standalone binary, then passed with the launcher. A separate public wildcard bind failed. The [container](../deploy/Dockerfile) expects wildcard listeners and a persistent volume.
- **Memory capacity blocked the main suite.** With the launcher, [E2E](../tests/e2e.py) passed temporary deployments, auth, routing, Web APIs, HTTP bodies and KV pagination. The first failure was HTTP 500 on the `/partial` transaction in `check_storage_values`. A single Memory key accepted a 3,900-byte ASCII string, rejected 4,100 and 5,000 bytes, and retained the previous value. Native accepted all three. These are sample sizes. The exact boundary depends on encoded record size. In [goose-sqlite](https://github.com/mewhhaha/goose-sqlite/blob/4c7127135403798895d977941f8895771c30d966/sqlite/leaf.goose), `append_change` defaults to one page minus 35 bytes and Memory state used a single leaf. Increasing the SQL parameter buffer alone cannot fix this.
- **Two isolated checks also diverged.** In `check_memory_effects`, the read after a trigger-induced rollback failed its assertion. In `check_worker_runtime`, the cookie request returned an unexpected counter. A reduced worker with caching enabled yielded counters `1,1,1,1,1` on Goose and `1,2,3,1,4` on native for anonymous, cookie, authorization, anonymous and language-variant requests. Both saw the request headers, and both counted from 1 to 5 with caching disabled. Trace instance reuse and cache decisions separately before attributing the difference to cache lookup.
- **Useful passing controls.** Isolated checks for structured storage views, asset allowances, Scriptw and configuration modules, writable stream ordering and Wasm request headers passed on both. The full standalone E2E run stopped at the first Memory failure. Later groups still need a complete run.

### Reproduce the two reduced cases

Deploy the following as a public test worker with a Memory binding named `M` on a fresh instance of each server. Use the same CLI for both. Run the [standalone launch command](development.md#standalone-goose-server) until the ordinary startup contract works.

```js
export default {
  async fetch(req, env) {
    const n = Number(new URL(req.url).pathname.slice(1));
    const m = env.M.get("box");
    if (n) await m.atomic(tx => tx.put("a", "a".repeat(n)));
    return Response.json(await m.read(tx => tx.get("a").length));
  }
};
```

Request `/1`, `/2000`, `/3900`, `/4100`, `/5000` and `/0` in order. Expect HTTP 200 on every request and 5,000 on the last read. A failed write must leave the preceding value intact.

For the cache case, deploy the following twice under different names, once with `--cache` and once without. Use `DD_SCRIPTW_IDLE_MS=250` and send the five requests from the evidence section back to back on the same path. Use `Cookie: theme=dark`, `Authorization: Bearer fixture` and `Accept-Language: fr` on the second, third and fifth requests respectively. Inspect the header booleans as well as the counter.

```js
let n = 0;
export default {
  fetch(req) {
    const result = [++n, req.headers.has("Cookie"), req.headers.has("Authorization")];
    return new Response(JSON.stringify(result), {
      headers: {"Cache-Control": "public, max-age=60", "Vary": "Accept-Language"}
    });
  }
};
```

## Work in dependency order

Effort estimates assume one engineer familiar with the providers. They describe implementation scope, not elapsed release dates. Steps 2–5 can proceed independently once the comparison job exists.

### 1. Make the comparison reproducible · days

- [x] Share [provider pins](../experiments/standalone/providers.json) between CI and local builds, with local checkout overrides. Run public unit tests on PRs and configure both standalone server profiles on trusted main builds.
- [ ] Provision read-only CI access. Verify a clean hosted build of both profiles. Resolve distribution rights before requiring private provider sources for public builds. Keep private sources and credentials out of untrusted PR jobs.
- [ ] Run the same [E2E tests](../tests/e2e.py) with `--server` and `--cli` selectors. Give each group its own fixture so one failure cannot hide later failures. Save assertion names and bounded diagnostics. Keep native required and track every candidate failure explicitly. Require the candidate job for cutover with no skipped groups or expected failures.

### 2. Preserve startup and packaging · days to a week

- [ ] Restore the normal argument and environment contract from [dd_server.goose](../src/dd_server.goose). Cover default data paths, explicit directories, token handling, public scheme, worker counts, deadlines, compression and shutdown. Scope filesystem access to the chosen directory. Keep runner flags internal.
- [ ] Add explicit non-loopback binds in goose-linux for container use, with authenticated private access. Test loopback and wildcard IPv4 and IPv6 independently. Preserve the loopback restriction on insecure private mode.
- [ ] Pass the documented quickstart and the unmodified release smoke test against the actual candidate executable. Update the Docker build inputs and run [container persistence checks](../scripts/smoke_container.sh) across volume reuse.

### 3. Make storage and rollback safe · several weeks, highest uncertainty

- [x] Support multi-page Memory state, indexes and overflow values in the compact writer. Exercise page reuse, grouped savepoint rollback, restart and stock integrity checks.
- [ ] Extend metadata, receipts and outbox growth. Handle writes beyond the current compact shard and dirty-page budgets, including recovery after failed allocations.
- [ ] Update the SQL inventory against current DD, including dynamically assembled KV cursor ranges. Compare actual results, conflicts and version floors across all 32 shards. Test cache expiry, control catalog growth, token use under contention, busy readers during checkpoints, two server processes, WAL rollover and recovery at capacity. The [provider readiness notes](https://github.com/mewhhaha/goose-sqlite/blob/4c7127135403798895d977941f8895771c30d966/READINESS.md) refer to an older DD revision.
- [x] Abort the second outbox insert using a live SQLite trigger. Check state, version floor, metadata, receipt and effects against the pre-command rows. Verify unrelated writes, retry after dropping the trigger and replay after restart.
- [ ] Replace the native-only sync interception in [the five-generation crash test](../scripts/verify-durable-state.py) with a test-only provider barrier for static binaries. Preserve grouped writes, cancellation before and after commit, namespace isolation and process cleanup. Keep the torn-WAL tests too.
- [ ] Rehearse native → Goose → native on copies with intervening writes. Include the databases, WAL and `dd-object-v1-*` files. Native DD cannot resolve those object references today. Implement a compatible reader or a verified offline export before promising downgrade without lost writes. Restoring a pre-upgrade backup alone loses newer writes. Process kills do not establish device power-loss durability.

### 4. Close server behavior gaps · weeks

- [x] Match the cache counter sequence and serve compressed and identity requests from the same stored body. Check bypass, variants, restart and redeployment in the [standalone suite](../tests/goose_server.py).
- [x] Count warm Memory value reuse once per hit. Check follow-up gets, lists, cancellation, worker retirement and invalidation by DD and stock SQLite in the [standalone suite](../tests/goose_durability.py).
- [x] Restore local KV reads on warm workers. Check alternating keys on one shard, empty values, external writes, deletes and worker retirement.
- [x] Run the multi-module service binding case with Scriptw and pure Wasm targets, including eviction and caller resumption.
- [x] Deploy `cws` after cumulative writes exceed 256 MiB. Exercise explicit budget exhaustion, the active route and restart.
- [x] Match native AES-GCM tag lengths and reject tampered tags at every length.
- [x] Run all ten E2E groups, including deployment, token, pure Wasm, WebSocket wake, streaming, compression, drain, timeout, readiness and restoration cases. Exercise replacement with suspended requests and eviction with more than eight worker identities.
- [ ] Allow a cold worker to reload while another request is active. The current [staging code](../experiments/standalone/stage.py) returns 503 in this case.
- [ ] Compare request, response, log, crypto and outbound size boundaries. The 64 MiB deploy budget coexists with a 512 KiB limit on ordinary request bodies and encoded calls, 60,000-byte transfer messages and 64 KiB crypto inputs. Stream or chunk large payloads and test cancellation and backpressure. Record any intentionally changed public limit before switching.
- [x] Check HTTPS fetches, redirects, gzip and per-hop egress checks from both ordinary and WebSocket wake handlers.
- [x] Support HTTP via explicit static routes for hostnames and IP literals. Keep HTTPS routes separate and retain destination checks on every hop.

### 5. Remove the other native targets · weeks, independent of server rollout

- [ ] **CLI** — port filesystem traversal, login file permissions, environment access, stdin, local HTTP and remote HTTPS. Run old and new CLIs against both servers. Replace the 17-object and libcurl assertions in [native-build.py](../tests/native-build.py) with profile isolation, source invalidation, warm rebuild and static-link checks.
- [ ] **Development runtime** — preserve NDJSON stdio, ephemeral listeners, reload, streaming, WebSockets, chat, Vite and Vitest. Exercise the packaged `dd_dev_runtime` via [the runtime build](../scripts/build-dd-runtime-package.sh) and the existing Node checks.
- [ ] **Storage benchmark** — port its separate SQL workload to Goose or drive equivalent operations through the server. Keep an independent stock comparison for values, tombstones, contention and version ordering. Do not remove the current assertions when changing the benchmark.

### 6. Switch defaults and verify distribution · days after parity

- [ ] Run [benchmarks](../.github/workflows/benchmarks.yml) with identical fixtures, compiler pins, hardware, concurrency and sync settings. Compare cold deployment, warm throughput, p50/p95/p99, errors, memory and disk growth. Retain the native baseline explicitly across the switch. Agree on a regression budget from measured variance before promotion.
- [ ] Switch Linux x86-64 `server` to produce `out/dd_server` when steps 1–4 and the server benchmarks pass. Keep an explicit native reference during the rollback window. Preserve or explicitly scope other host targets. Switch `all`, `cli`, `dev` and `storage-bench` after step 5. Keep unit and bootstrap tests, JS checks and durable-state verification in [CI](../.github/workflows/ci.yml).
- [ ] Verify [release artifacts](../.github/workflows/release.yml), archive names, executable permissions, SBOM, provenance and extracted live deployment. Update the [justfile](../justfile), Dockerfile, quickstart and dependency notices. Retire native runtime dependencies only after a clean build, test and package run proves they are unused.

## Longer-term simplification

Replace the Python source rewrites in the standalone staging pipeline with explicit Goose provider interfaces for sockets, storage, execution and outbound requests. This is a multi-week change that should reduce compiler-update breakage and let the server and development runtime share one implementation. Start by moving one provider at a time behind the comparison tests. Rewriting the whole build first would delay feedback on the known storage and lifecycle failures.
