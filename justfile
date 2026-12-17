set shell := ["bash", "-euo", "pipefail", "-c"]

default_app := "your-dd-app"
default_fly_config := "deploy/fly/fly.toml"
default_private_server := "http://127.0.0.1:18081"

# Build all Goose targets (dd_server, dd_dev_runtime, dd CLI, dd_test) with goosew and standalone tests with wtime-aot.
build *targets:
  ./build.sh {{targets}}

# Build and run the standalone zero-libc Goose unit test binary (out/dd_test).
test-unit:
  ./build.sh test
  ./out/dd_test

# Build and run the 10-suite end-to-end integration test against out/dd_server and out/dd.
test-e2e:
  ./build.sh server cli
  python3 tests/e2e.py

# Build and run the 5-generation SIGKILL crash recovery verification.
test-crash:
  ./build.sh server
  python3 scripts/verify-durable-state.py --server out/dd_server

# Build and run the dd-vite dev runtime transport, streaming, WebSocket, and chat checks.
test-dev:
  ./build.sh dev
  node scripts/check-dd-dev-transport.mjs

# Run all Goose, host, end-to-end, crash-recovery, and dev-runtime checks.
test:
  ./build.sh all storage-bench vm-bench
  ./out/dd_test
  ./out/dd_storage_bench
  ./out/dd_vm_bench
  python3 tests/e2e.py
  python3 scripts/verify-durable-state.py --server out/dd_server
  node scripts/check-dd-dev-transport.mjs

# Contributor check path.
check:
  bash scripts/check_public_memory_naming.sh
  node --check src/dd_web_runtime.js
  node --check src/dd_readable.js
  node --check src/dd_scriptw_body.js
  node --check src/dd_structured.js
  node --check src/dd_scriptw_memory.js
  node --check src/dd_scriptw_timers.js
  node --check src/dd_url.js
  just test
  just check-js

# Check JS integration, dd-vite packages, and runtime client tests.
check-js:
  node --test scripts/runtime-client.test.mjs scripts/runtime-native.test.mjs
  pnpm check:worker-js
  node scripts/check-runtime-contract.mjs
  DD_CLI_BIN="$PWD/out/dd" node scripts/check-dd-vite-config.mjs
  node --check scripts/check-dd-dev-transport.mjs
  node --check packages/dd-vite/src/index.js
  node --check packages/dd-vite/src/memory.js
  node --check packages/dd-runtime/index.cjs
  node --check packages/dd-vite/src/runtime.js
  node --check packages/dd-vite/src/vite.js
  node --check packages/dd-vite/src/vitest.js
  node --check packages/dd-vite/src/vitest-environment.js

# Run dd_server locally.
server *args:
  ./build.sh server
  ./out/dd_server {{args}}

# Run the dd CLI.
cli *args:
  ./build.sh cli
  ./out/dd {{args}}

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
  ./out/dd --server {{default_private_server}} deploy-config {{config}} {{flags}}

# Mint a scoped token through the private proxy.
fly-worker-mint-token +flags:
  ./out/dd --server {{default_private_server}} mint-token {{flags}}

# List token metadata through the private proxy.
fly-worker-list-tokens:
  ./out/dd --server {{default_private_server}} list-tokens

# Delete a token through the private proxy.
fly-worker-delete-token id:
  ./out/dd --server {{default_private_server}} delete-token {{id}}

# Deploy a generated worker config through the public Fly endpoint with DD_TOKEN.
fly-worker-public-deploy-config app=default_app config='dist/dev-worker/dd.deploy.json' *flags:
  ./out/dd --server https://{{app}}.fly.dev deploy-config {{config}} {{flags}}

# Deploy a worker into the running Fly app through an explicitly chosen private proxy endpoint.
fly-worker-deploy-at server name file +flags:
  ./deploy/fly/post-worker-deploy.sh {{server}} {{name}} {{file}} {{flags}}

# Deploy a generated worker config through an explicitly chosen private proxy endpoint.
fly-worker-deploy-config-at server config *flags:
  ./out/dd --server {{server}} deploy-config {{config}} {{flags}}

# Exercise the pinned upstream Goose compiler with the full HTTP and KV suite.
test-scriptw-preview:
  ./build.sh scriptw-preview
  python3 tests/e2e.py --server out/dd_server_scriptw --scriptw-preview
