# Worker HTTP benchmark

Each runtime serves [the same worker](worker.js). `/text` returns a constant string. `/json` parses a fixed 128-row document, sums the selected IDs and returns two integers. The Python client checks the HTTP status and exact body on every request.

Build dd in release mode. Put the workerd, celld and esbuild executables on your path, then run from the repository root.

```sh
cargo build --locked --release -p dd_server --bin dd_server -p cli --bin cli
taskset -c 4-7 python3 -B benchmarks/worker-http/run.py \
  --dd target/release/dd_server --cli target/release/cli \
  --workerd workerd --celld celld --rounds 6 --requests 500
```

The published run used Linux x86-64, a Ryzen 7 7800X3D, workerd 2026-11-23, celld v0.6.3 and esbuild 0.28.2. Celld accepts an explicit bundler path through `CELLD_ESBUILD`. Adjust the CPU set to match the machine.

Each round starts fresh processes and rotates runtime order. Each route gets 50 warmups followed by 500 sequential requests on one persistent HTTP/1.1 connection. Timing includes the client, loopback, routing and worker response. The table reports the median across rounds for each percentile. Celld runs through `celld dev --no-watch`; its deployed service can have different costs. Startup, saturation throughput and hibernation require separate measurements.

The first request is timed after deployment and TCP readiness, using a fresh connection. Idle PSS sums Linux `smaps_rollup` across the server and its children 250 ms after the last connection closes. It includes each runtime’s local serving infrastructure. On dd `7f95467`, the JSON route sustained 657 requests/s, compared with 2,090 for workerd and 1,693 for celld. Other builds were running on the shared host. Its one-minute load average was about 44 on 16 logical CPUs shortly after the run. First-request and tail latency include that scheduling delay.

## Comparing wtime revisions inside dd

Use the [Rust example](../../crates/runtime/examples/bench_engine_revision.rs) to measure the worker service directly. For this comparison dd was `358beaa` and Scriptw was `d8083e4c`. Each build used the same benchmark source, Rust 1.99.0, release flags and CPU set. Six runs per revision, with order rotated, gave these medians.

| wtime | First JSON request | Warm JSON p50 | Idle RSS per worker | Wake to response |
| --- | ---: | ---: | ---: | ---: |
| v0.1.17 (`8a33097`) | 3.20 ms | 143 µs | 4.84 MiB | 24.0 ms |
| main (`c9eec1e`) | 2.90 ms | 147 µs | 4.84 MiB | 20.9 ms |
| performance branch (`2869b04`) | 2.99 ms | 144 µs | 4.84 MiB | 14.0 ms |

First and warm latency measure `RuntimeService::invoke` after deployment. The idle figure is the server’s RSS increase after invoking 24 predeployed workers, each verified to have one idle, live isolate. The wake measurement releases a blocked HTTP response only after the server reports the worker hibernated. It ends when the worker delivers its response. The compressed image was about 920 KiB on all three revisions.

In a separate six-run comparison, the build with accelerated SHA-256 for module identity and snapshot checksums woke in 14.1 ms against 23.6 ms on v0.1.17. First requests took 3.47 and 2.91 ms respectively, and warm JSON p50 was 146 and 156 µs. dd selected those two hashing changes from the performance branch.

The final dd build (`7f95467`, Scriptw `c4617c8e`, wtime `3eab156`) was also measured end to end against the original dd build (`358beaa`, wtime v0.1.17). Alternating the two builds for six runs each on the loaded host gave these medians.

| dd build | First JSON request | Warm JSON p50 | Idle RSS per worker | Wake to response |
| --- | ---: | ---: | ---: | ---: |
| Original | 7.23 ms | 238 µs | 4.84 MiB | 41.6 ms |
| Final | 8.79 ms | 263 µs | 4.90 MiB | 33.6 ms |

For a register-only Wasm checksum, adding a cancellation check at each native loop header changed the median CPU time for five million iterations from 4.138 to 4.148 ms (+0.25%). A longer, finite checksum took another 80 ms to finish on the old engine after cancellation was requested. The new engine trapped within 1 µs at the timer’s resolution, and the same Store ran its next call. Both builds used the same input and CPU.

```sh
cargo run --locked --release -p runtime --example bench_engine_revision
```

To compare against another revision, check it out separately. In a scratch dd checkout, add a Cargo patch pointing `wtime-aot-host` at the local host crate, then run `cargo tree -i wtime-aot-host` to verify the source for both Scriptw and dd. Run the same example in release mode and record the exact commit.
