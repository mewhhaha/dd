# Worker HTTP benchmark

Each runtime serves [the same worker](worker.js). `/text` returns a constant string. `/json` parses a fixed 128-row document, sums the selected IDs and returns two integers. The Python client checks the HTTP status and exact body on every request.

Build dd with the `dist` profile (matching the Linux release workflow). Put the workerd, celld and esbuild executables on your path, then run from the repository root with default runtime settings (no `DD_*` env flags).

```sh
cargo build --locked --profile dist -p dd_server --bin dd_server -p cli --bin cli \
  --no-default-features --features dd_server/websocket,dd_server/otel,dd_server/js-compiler,dd_server/embed-bootstrap
taskset -c 4-7 python3 -B benchmarks/worker-http/run.py \
  --dd target/dist/dd_server --cli target/dist/cli \
  --workerd workerd --celld celld --rounds 8 --warmup 80 --requests 400 \
  --thread-cpu --output /tmp/worker-http.json
```

The December 2, 2026 run used Linux x86-64, a Ryzen 7 7800X3D, dd `9e76e93` (`dist` profile with raw HTTP/1.1 keep-alive fast lane, zstd-compressed in-RAM bootstrap heap snapshot, and `MADV_NOHUGEPAGE`/`MADV_RANDOM`/`MADV_DONTNEED` clean VMA reclaim; Scriptw `ed39e661`, wtime `2c02abad`), workerd 2026-11-23, celld v0.6.3 and esbuild 0.28.2. Celld accepts an explicit bundler path through `CELLD_ESBUILD`. Adjust the CPU set to match the machine.

Each round starts fresh processes and rotates runtime order. Each route gets 80 warmups followed by 400 sequential requests on one persistent HTTP/1.1 connection. Timing includes the client, loopback, routing and worker response. The chart reports the median across rounds for each percentile. The p95 is the time within which 95% of requests completed in that round. Celld runs through `celld dev --no-watch`; its deployed service can have different costs. Startup, saturation throughput and hibernation require separate measurements. For size-constrained deployments, building runtime-only `dd_server` with `--profile dist-small --no-default-features --features dd_server/websocket,dd_server/otel,dd_server/external-assets` produces a 24 MiB `dd_server` binary plus 63 MiB of companion assets (0.54 ms first request, 44.1 µs text p50, 58.6 µs JSON p50, and 29.9 MiB idle PSS across three quiet rounds on the same cores).

The first request is timed after deployment and TCP readiness, using a fresh connection. dd stages and keeps the validated serving isolate on deploy by default when global capacity allows. Idle PSS sums Linux `smaps_rollup` across the server and its children 250 ms after the last connection closes. It includes each runtime’s local serving infrastructure. The paired runs below estimate changes between earlier dd revisions under shared conditions. The eight chart rounds are recorded in [results.json](results.json) and rendered in [comparison.svg](comparison.svg) (three-runtime) and [dd-vs-workerd.svg](dd-vs-workerd.svg) (head-to-head vs workerd including server CPU, throughput, and release footprint). Use Matplotlib to plot a new run.

```sh
python3 -B benchmarks/worker-http/plot.py /tmp/worker-http.json /tmp/worker-http.svg
```

### Where dd spends time

The Rust health endpoint took 38 µs at p50, versus 224 µs for a worker returning text. In a separate instrumented run on the baseline build (`2402c8d`), median server-side intervals for the text route were 7 µs in the HTTP handler before dispatch, 8 µs to reach the scheduler, and 11 µs from the scheduler to the isolate. The isolate took 130 µs from entering request dispatch to calling the response-start op. The scheduler received that event 55 µs later. Once the scheduler received the response chunk, the isolate took another 25 µs to complete the request. These are medians of individual intervals.

A second trace on `0eb55cc` measured smaller intervals inside the isolate. Receiving and decoding the request descriptor took 13 µs. Running the text handler took 19 µs. Publishing its already-built response headers and first chunk took 51 µs. A pair of consecutive probes measured about 6 µs of instrumentation overhead.

dd combines headers, a small static text body, and request completion into one host call. That replaces separate encoding, header staging, response start, and completion calls. Eight paired release runs against `0eb55cc` reduced warm text p50 from 300 to 216 µs and warm JSON p50 from 331 to 252 µs. The paired runs used 500 measured requests per route and alternated which build ran first.

dd canonicalizes request URLs and normalizes headers before sending the request into JavaScript. A small static response can carry its completed body with the terminal event. Hyper then writes the body directly. Larger and incremental bodies still use the streaming writer's backpressure.

The earlier metadata and body admission changes in `3941dc8` also improved latency. Alternating against `2402c8d` over eight rounds gave these results. Both builds used the same Scriptw and wtime revisions, CPU affinity, worker and request count.

| Route | Previous p50 | Updated p50 | Previous p95 | Updated p95 |
| --- | ---: | ---: | ---: | ---: |
| Text | 400 µs | 346 µs | 978 µs | 695 µs |
| JSON | 442 µs | 383 µs | 1,120 µs | 747 µs |

### Dispatch and HTTP delivery

A socket and runtime trace on `0db24a6` used the same listener and keep-alive connection for the health endpoint, two native handlers matching the worker's text response, and the worker. The native full body took 52 µs and the native chunked body took 64 µs. Both wrote to the socket once. The worker also wrote once. On the worker route, dispatch to isolate entry took 21 µs, isolate entry to the response op took 84 µs, and response op to scheduler delivery took 32 µs. The timestamps include probe overhead. These are interval medians.

The terminal event removes the body-channel handoff for completed responses. Ordinary requests send the invocation descriptor directly into JavaScript, skipping the staged request lookup and host callback. The worker also avoids allocating a dispatch callback and eagerly constructing a consumed body for each static text response.

Eight paired runs on the same host, alternating build order, took text p50 from 246 to 227 µs and JSON p50 from 285 to 262 µs between `0db24a6` and `41078aa`. Text p95 varied across comparisons. In this run it went from 401 to 411 µs, and JSON p95 fell from 441 to 417 µs.

`46b08cf` sends the terminal event to the scheduler immediately when the isolate has no earlier events queued and the scheduler has room. In two comparisons of eight paired rounds each against `eb2ce13`, text p50 went from 199 to 189 µs and from 192 to 176 µs. JSON p50 went from 229 to 221 µs and from 229 to 216 µs. A compact delimiter-separated request descriptor gave similar text latency and raised JSON p50 by 9 µs, so dd keeps the JSON descriptor. The paired runs and the three-runtime chart used separate samples.

A separate `/proc` thread CPU sample on the updated path used four rounds of 3,000 requests per route. The isolate used about 104 µs of CPU per text request and 146 µs per JSON request. The scheduler used 25–26 µs and HTTP threads used 42–43 µs. These are median CPU totals per request across rounds.

Splitting the JSON fixture into parse, prebuilt traversal and stringify routes put the largest incremental cost in parsing. In six rotated rounds, parse-only added 31 µs over dd's control route, and traversal and stringify each added about 5 µs. The route totals include HTTP delivery and ordinary response construction.

Scriptw's AOT-generated parser reuses the next code unit from its whitespace scan. With dd's pinned wtime and the same 128-row document, parser CPU time fell from 19.51 to 18.07 µs per parse across nine paired rounds. Small-object and unique-key fixtures also improved. An earlier key cache slowed small objects and was dropped.

### Typed HTTP and body transfers

Against `46b08cf`, eight alternating release runs of `bd0c89c` reduced warm text p50 from 201 to 189 µs and JSON p50 from 249 to 225 µs. An earlier comparison measured 163 to 159 µs and 204 to 199 µs, respectively. A separate allocator probe counted 121 to 109 calls per text request and 143 to 131 per JSON request across the Rust server process, excluding allocations inside the Wasm GC heap.

Rust passes a compact request descriptor into the guest. Headers stay encoded until JavaScript uses them. At identical engine revisions, the typed descriptor and the JSON descriptor produced similar text and JSON latency. Keeping headers in Rust until the first read added about 23 µs of isolate CPU for that read, so the deployed path transfers them with the descriptor.

Body chunks stay in Rust until the worker reads them. In six alternating runs, a worker that reads an 8 MiB POST as an `ArrayBuffer`, modifies one byte and returns the buffer improved from 59.1 to 46.2 ms. Streaming the same request body straight back took 4.69 to 5.13 ms. Each comparison checked the entire response body. Exact-size owned response buffers can be forwarded while holding a budget for the whole allocation. Slices of unknown backing size still get copied into bounded chunks.

### Outbound I/O, scheduler and cold paths

- Reusing the outbound pool cut median fetch latency from 4.96 ms to 0.97 ms and connections from 220 to one per round on an HTTP/1.1 keep-alive origin on loopback. dd resolves and validates every destination before looking up a pool. Empty request bodies skip the upload producer task.
- Publishing idle state only on change improved throughput from about 9,585 to 11,115 requests per second for four workers and 14,889 to 15,649 for 24 workers in one repeated scheduler comparison. The 24-worker quiet tenant's p99 rose from 7.14 to 7.60 ms while its median fell from 896 to 726 µs. A two-thread scheduler improved one 24-worker tail measurement and regressed the four-worker case, so dd keeps one scheduler thread.
- With prepared host linkage and the scheduler change, the direct service fixture's first response fell from 2.77 to 2.64 ms and its I/O wake fell from 14.30 to 13.65 ms. The compressed I/O image was about 951 KB. An uncompressed image was about 4.4 MB and took 22.2 ms to wake in a separate comparison.
- A 75 ms upstream wait stayed live at the 250 ms hibernation threshold. Over a 750 ms wait, memory hibernation at that threshold freed about 5.4 MiB of process RSS for roughly 477 ms, or 2.6 MiB-seconds. Time from upstream release to response rose from 1.4 ms live to 12.7 ms with a memory image and 13.1 ms with a disk image. This was a single blocked isolate on local I/O.
- In the local bulk-stream fixture, changing acknowledgement chunks from 64 to 256 KiB improved completion from 34.8 to 33.4 ms for 8 MiB, and raised time to first byte from 30.9 to 31.3 ms. Completion also rose from 11.65 to 11.83 ms for 1 MiB. dd keeps 64 KiB.

In a separate startup experiment, the same `bd0c89c` binary with `DD_RUNTIME_PREWARM_WORKERS=hello` reduced the median first HTTP response after deployment from 3.19 to 1.08 ms. Deployment took about 84 ms in both cases. With a 50 ms top-level `await`, the first response fell from 54.57 to 0.86 ms, and deployment plus first response fell from 191 to 134 ms. Each case used eight rotated release runs. Prewarming uses an ordinary isolate admission slot.

A repeated Rust module-loader fixture measured 53.3 to 0.22 µs for the 410-byte benchmark worker and 5.00 ms to 8.58 µs for a generated 47,390-byte module once the immutable transform was cached. This measures the loader and source transform. Each isolate still resolves and evaluates its modules in its own Store.

## Matched V8 experiment

The experimental branch passes request metadata as scalar arguments and keeps the default text or JSON content type lazy until JavaScript asks for the headers. The native inline response path receives those standard headers directly. Custom headers, body limits and streamed-response fallback use the ordinary paths.

Nine rotated rounds on Linux x86-64 with a Ryzen 7 7800X3D compared the release builds against workerd 2026-11-23. Both dd builds use Scriptw `44972966` and wtime `fbf56fc7`. Each route had 350 warmups and 1,800 measured requests per round. The host was busy, with a one-minute load average of 13.05 at the start. Values are medians across rounds in µs per request.

| Runtime | Text p50 / p95 | JSON p50 / p95 | Text server CPU | JSON server CPU |
| --- | ---: | ---: | ---: | ---: |
| dd main (`37c6031`) | 244.7 / 275.6 | 306.4 / 351.6 | 193.4 | 258.8 |
| dd experimental | 230.1 / 262.7 | 290.5 / 337.9 | 178.7 | 244.0 |
| workerd (V8) | 91.4 / 144.7 | 110.5 / 152.3 | 48.3 | 68.0 |

```sh
taskset -c 0,7,8,15 python3 -B benchmarks/worker-http/run.py \
  --dd target/release/dd_server --baseline-dd /path/to/main/dd_server \
  --cli target/release/cli --workerd workerd \
  --rounds 9 --warmup 350 --requests 1800 --thread-cpu --output /tmp/dd-v8.json
```

In dd experimental, the isolate accounts for 105.1 µs of text CPU time and 164.7 µs of JSON CPU time. The HTTP executor accounts for 47.0 and 47.2 µs. The scheduler accounts for 26.5 and 32.1 µs. These are separate medians from Linux thread CPU counters. They omit client and off-CPU time. In an earlier five-round baseline, dd's isolate took 80 µs for text and 110 µs for JSON. The JSON diagnostic routes used 109 µs for parse with a text response, 87 µs for traversal of prebuilt rows with a JSON response, and 83 µs for stringify of the two-field result.

The binary response-clock experiment improved text on one comparison and left JSON p50 flat while increasing its p95. The branch keeps the existing clock format.

### Scheduler experiment

A separate nine-round comparison placed the JavaScript Store and its scheduler on the same Tokio local executor. Compared with this branch, server CPU fell from 152 to 132 µs for text and from 182 to 168 µs for JSON. Text p50 rose from 179 to 187 µs and JSON p50 rose from 212 to 217 µs. P95 also rose on both routes. This branch keeps the separate threads. The local executor probe also needs deadline enforcement outside the thread running the Store before it can serve general worker traffic.

### Request bookkeeping after PR 64

With the same Scriptw `876d8c5b` and wtime `576f13ad` pins as the merged baseline, dd uses one JavaScript request record and registers it for abort only when the handler or response needs an asynchronous continuation. Rust drops the unused reply channel for streamed invocations and reuses the validated public URL path for ordinary DNS hosts.

Nine rotated rounds used the release command above with `55fe6f2` as `--baseline-dd`, workerd 2026-11-23, 350 warmups and 1,800 measured requests per route. Times are medians across rounds in µs per request.

| Runtime | Text p50 / p95 | JSON p50 / p95 | Text server CPU | JSON server CPU |
| --- | ---: | ---: | ---: | ---: |
| dd `55fe6f2` | 141.1 / 175.4 | 164.9 / 195.2 | 124.1 | 143.2 |
| dd with less request bookkeeping | 141.3 / 173.8 | 161.5 / 196.6 | 120.7 | 139.3 |
| workerd | 89.8 / 101.4 | 99.8 / 118.2 | 38.6 | 49.9 |

A separate pilot gave eligible synchronous inline responses a reply slot shared with the scheduler. Eight paired rounds on each of two CPU sets compared both modes of the same binary. With four simultaneous clients hitting four workers, median throughput went from 8.80 to 9.36k requests/sec on two physical cores and from 9.98 to 10.76k on four. The first CPU set also raised single-worker p95 from 183 to 197 µs for text and 203 to 239 µs for JSON. Single-worker results varied on the second CPU set. The pilot was dropped because the latency gain did not reproduce across both CPU sets.

### Scriptw and wtime handoff

A guest-only benchmark repeated the same 128-row parse, sum and stringify kernel in one live process. Each sample ran 5,000 checked iterations and excluded process start, compilation, HTTP and Web API code. It compared dd’s dynamically compiled JavaScript with a directly compiled `NativeHost` module using the same Scriptw and wtime pins. Across two runs, median times ranged from 10.3–10.8 µs on Node 26.13.1 (V8 14.6), 18.7–23.7 µs through dd, and 19.6–20.3 µs in the directly compiled module. Parse alone took 10.0–10.1, 17.0–17.2 and 16.5–17.8 µs respectively. Compiling earlier can remove cold-path work. The direct module still shows a warm parser gap.

- **Scriptw parser.** The current private object builder follows canonical shape transitions, but hashes buffered keys after parsing them. Try matching an expected sequence of plain keys against source code units before materializing strings. Publish values directly into the existing shape on a match. Measure repeated-shape, unique-key, escaped-key and small-object inputs with the same emitted Wasm and pinned backend. Keep the normal parser for mismatch, escaped keys, duplicates, revivers and numeric property ordering. The V8 comparison suggests roughly 7 µs per request of parse headroom on this fixture. [Scriptw parser](https://github.com/mewhhaha/scriptw/blob/44972966edbe12c7fe4c32b9719ee40405c520ba/crates/scriptw-aot-wasm/src/builtins/json/parse_object.rs) · [V8's repeated-shape fast path](https://v8.dev/blog/json-stringify#the-express-lane-on-the-fast-path)
- **Scriptw embedding.** Each host call constructs a guest argument array with boxed entries. In a separate bridge-only check, replacing the 56-byte packet and its ten DataView reads with scalars cut the call from 3.18 to 1.16 µs. A typed entrypoint could skip this boxing across request entry and other frequent host calls. The measured bare-call gain sets the scale. Profile request construction and post-fetch completion separately before changing the public embedding ABI. [Scriptw host call](https://github.com/mewhhaha/scriptw/blob/44972966edbe12c7fe4c32b9719ee40405c520ba/crates/scriptw-engine/src/embedding/operations.rs#L710)
- **wtime backend.** Retest the same emitted Wasm when the parser register-allocation changes from local wtime commit `52f073e` land on dd's integration branch. This run holds wtime fixed and cannot assign the guest-only gap to Scriptw or wtime individually.

## Comparing wtime revisions inside dd

Use the [Rust example](../../crates/runtime/examples/bench_engine_revision.rs) to measure the worker service directly. For this comparison dd was `358beaa` and Scriptw was `d8083e4c`. Each build used the same benchmark source, Rust 1.99.0, release flags and CPU set. Six runs per revision, with order rotated, gave these medians.

| wtime | First JSON request | Warm JSON p50 | Idle RSS per worker | Wake to response |
| --- | ---: | ---: | ---: | ---: |
| v0.1.17 (`8a33097`) | 3.20 ms | 143 µs | 4.84 MiB | 24.0 ms |
| main (`c9eec1e`) | 2.90 ms | 147 µs | 4.84 MiB | 20.9 ms |
| performance branch (`2869b04`) | 2.99 ms | 144 µs | 4.84 MiB | 14.0 ms |

First and warm latency measure `RuntimeService::invoke` after deployment. The idle figure is the server’s RSS increase after invoking 24 predeployed workers, each verified to have one idle, live isolate. The wake measurement releases a blocked HTTP response only after the server reports the worker hibernated. It ends when the worker delivers its response. The compressed image was about 920 KiB on all three revisions.

In a separate six-run comparison, the build with accelerated SHA-256 for module identity and snapshot checksums woke in 14.1 ms against 23.6 ms on v0.1.17. First requests took 3.47 and 2.91 ms respectively, and warm JSON p50 was 146 and 156 µs. dd selected those two hashing changes from the performance branch.

The earlier dd build (`7f95467`, Scriptw `c4617c8e`, wtime `3eab156`) was also measured end to end against the original dd build (`358beaa`, wtime v0.1.17). Alternating the two builds for six runs each on the loaded host gave these medians.

| dd build | First JSON request | Warm JSON p50 | Idle RSS per worker | Wake to response |
| --- | ---: | ---: | ---: | ---: |
| Original | 7.23 ms | 238 µs | 4.84 MiB | 41.6 ms |
| `7f95467` | 8.79 ms | 263 µs | 4.90 MiB | 33.6 ms |

For a register-only Wasm checksum, adding a cancellation check at each native loop header changed the median CPU time for five million iterations from 4.138 to 4.148 ms (+0.25%). A longer, finite checksum took another 80 ms to finish on the old engine after cancellation was requested. The new engine trapped within 1 µs at the timer’s resolution, and the same Store ran its next call. Both builds used the same input and CPU.

```sh
cargo run --locked --release -p runtime --example bench_engine_revision
```

To compare against another revision, check it out separately. In a scratch dd checkout, add a Cargo patch pointing `wtime-aot-host` at the local host crate, then run `cargo tree -i wtime-aot-host` to verify the source for both Scriptw and dd. Run the same example in release mode and record the exact commit.
