set shell := ["bash", "-euo", "pipefail", "-c"]

default_app := "your-dd-app"
default_fly_config := "deploy/fly/fly.toml"
default_private_server := "http://127.0.0.1:18081"

# Deploy the dd_server app to Fly.
fly-deploy app=default_app config=default_fly_config:
  FLYCTL_BIN="${FLYCTL_BIN:-$(if command -v flyctl >/dev/null 2>&1; then command -v flyctl; elif [ -x "$HOME/.fly/bin/flyctl" ]; then printf %s "$HOME/.fly/bin/flyctl"; elif command -v fly >/dev/null 2>&1; then command -v fly; else echo "flyctl not found (set FLYCTL_BIN or install flyctl)" >&2; exit 1; fi)}"; \
  "$FLYCTL_BIN" deploy --app {{app}} --config {{config}} --remote-only

# Drain writes, checkpoint every database, schedule a Fly volume snapshot, and always resume.
fly-snapshot app volume_id port='18081':
  ./deploy/fly/snapshot.sh {{app}} {{volume_id}} {{port}}

# Open a local proxy to the private deploy port on Fly.
fly-proxy app=default_app local_port='18081' remote_port='8081':
  ./deploy/fly/proxy-private-deploy.sh {{app}} {{local_port}} {{remote_port}}

# Deploy a worker into the running Fly app through the private proxy.
fly-worker-deploy name file +flags:
  ./deploy/fly/post-worker-deploy.sh {{default_private_server}} {{name}} {{file}} {{flags}}

# Deploy a generated worker config into the running Fly app through the private proxy.
fly-worker-deploy-config config *flags:
  cargo run -p cli -- --server {{default_private_server}} deploy-config {{config}} {{flags}}

# Mint a scoped token through the private proxy.
fly-worker-mint-token +flags:
  cargo run -p cli -- --server {{default_private_server}} mint-token {{flags}}

# List token metadata through the private proxy.
fly-worker-list-tokens:
  cargo run -p cli -- --server {{default_private_server}} list-tokens

# Delete a token through the private proxy.
fly-worker-delete-token id:
  cargo run -p cli -- --server {{default_private_server}} delete-token {{id}}

# Deploy a generated worker config through the public Fly endpoint with DD_TOKEN.
fly-worker-public-deploy-config app=default_app config='dist/dev-worker/dd.deploy.json' *flags:
  cargo run -p cli -- --server https://{{app}}.fly.dev deploy-config {{config}} {{flags}}

# Deploy a worker into the running Fly app through an explicitly chosen private proxy endpoint.
fly-worker-deploy-at server name file +flags:
  ./deploy/fly/post-worker-deploy.sh {{server}} {{name}} {{file}} {{flags}}

# Deploy a generated worker config through an explicitly chosen private proxy endpoint.
fly-worker-deploy-config-at server config *flags:
  cargo run -p cli -- --server {{server}} deploy-config {{config}} {{flags}}

# Contributor check path.
check:
  bash scripts/check_public_memory_naming.sh
  python3 scripts/test-bench-fly-api.py
  just check-js
  cargo fmt --all -- --check
  mkdir -p target/ci-assets
  SCRIPTW_EXPORT_ASSETS_DIR="$PWD/target/ci-assets" SCRIPTW_INTL_DATA_PATH="$PWD/target/ci-assets/intl-data.pack" SCRIPTW_RUNTIME_NATIVE_PATH="$PWD/target/ci-assets/scriptw-runtime.so" DD_EXPORT_ASSETS_DIR="$PWD/target/ci-assets" cargo check --workspace --all-targets --all-features
  SCRIPTW_EXPORT_ASSETS_DIR="$PWD/target/ci-assets" SCRIPTW_INTL_DATA_PATH="$PWD/target/ci-assets/intl-data.pack" SCRIPTW_RUNTIME_NATIVE_PATH="$PWD/target/ci-assets/scriptw-runtime.so" DD_EXPORT_ASSETS_DIR="$PWD/target/ci-assets" cargo clippy --workspace --all-targets --all-features -- -D warnings
  cargo test --workspace

# Build the full dd_server artifact and write a size report.
server-full profile="dist":
  ./scripts/measure-binary-size.sh {{profile}} full

# Build the lean dd_server artifact and write a size report.
server-lean profile="dist":
  ./scripts/measure-binary-size.sh {{profile}} lean

# Build dd_server with the selected distribution profile, variant, and size report.
size-report profile="dist" variant="full":
  ./scripts/measure-binary-size.sh {{profile}} {{variant}}

# Build full and lean dd_server artifacts with comparable size reports.
size-report-all profile="dist":
  ./scripts/measure-binary-size.sh {{profile}} full
  ./scripts/measure-binary-size.sh {{profile}} lean

# Check JS integration, runtime contracts, and release packaging.
check-js:
  pnpm check:js
  node scripts/check-worker-js.mjs
  node scripts/check-runtime-contract.mjs
  node scripts/generate-runtime-types.mjs --check
  node --test scripts/runtime-client.test.mjs
  node --test scripts/memory-results.test.mjs
  node scripts/check-dd-vite-config.mjs
  node scripts/check-dd-vite-exports.mjs
  node scripts/check-release-version.mjs
  node --test scripts/check-release-version.test.mjs
  python3 scripts/test-release-artifacts.py
  python3 scripts/test-memory-profile.py
  node --check crates/runtime/src/bin/bench_memory_fanout/worker.js
  node --check scripts/fly-api-case-studies/inventory.js
  node --check scripts/check-dd-dev-transport.mjs
  node --check scripts/check-dd-vite-lifecycle.mjs
  node --check scripts/check-dd-vite-reload.mjs
  node --check benchmarks/run.mjs
  node --check benchmarks/summarize.mjs
  node --check benchmarks/check-regression.mjs
  node --check benchmarks/compare-commits.mjs
  node --check benchmarks/lib/runner-config.mjs
  node --check benchmarks/lib/results.mjs
  node --check benchmarks/lib/metadata.mjs
  node --test benchmarks/lib/runner-config.test.mjs
  node --test benchmarks/lib/summarize.test.mjs
  node --test benchmarks/lib/check-regression.test.mjs
  node --test benchmarks/lib/compare-commits.test.mjs
  node --check packages/dd-vite/src/index.js
  node --check packages/dd-vite/src/memory.js
  node --check packages/dd-runtime/index.cjs
  node --check packages/dd-vite/src/runtime.js
  node --check packages/dd-vite/src/vite.js
  node --check packages/dd-vite/src/vitest.js
  node --check packages/dd-vite/src/vitest-environment.js
  pnpm --filter dd-vite-hono-example exec tsc -p ../../scripts/kv-contract.tsconfig.json

# Fuzz one dd_v8 target (deserialize, serde_roundtrip or js_values) with cargo-fuzz on nightly; args after `--` go to libFuzzer.
fuzz-dd-v8 target *args:
  cd crates/dd_v8 && cargo +nightly fuzz run {{target}} {{args}}

# Run the web-platform-tests against the worker runtime, fetching the pinned checkout first if it is missing.
# Arguments go to the runner: path filters, --update, --jobs N, -v.
wpt *args:
  bash scripts/wpt/fetch.sh
  cargo run --locked -p runtime --bin wpt -- {{args}}

# Verify acknowledged state mutations across forced server termination in a disposable store.
check-state-crash:
  cargo build --locked -p dd_server --bin dd_server
  python3 scripts/verify-durable-state.py

# Regenerate the checked-in keyed-memory scaling summary from local ignored JSON.
benchmark-summary fixed='benchmarks/results/local-atomic-memory-scaling-matrix.json' core='benchmarks/results/local-atomic-memory-scaling-matrix.json':
  node benchmarks/summarize.mjs --fixed {{fixed}} --core {{core}} --out benchmarks/SCALING.md

# Build the size-optimized dd dev runtime binary into the current host package.
build-dd-runtime-package package='':
  ./scripts/build-dd-runtime-package.sh {{package}}

