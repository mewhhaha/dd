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
