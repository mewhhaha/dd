#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

mkdir -p toolchain out out/goose-cache out/aot-inc

OS="$(uname -s)"
ARCH="$(uname -m)"
WTIME_BACKEND=x64
if [[ "$ARCH" == arm64 || "$ARCH" == aarch64 ]]; then WTIME_BACKEND=aarch64; fi

GOOSE_VERSION="v2026.6-2"
WTIME_VERSION="v0.14.0"

fetch_verified() {
  local url="$1" dest="$2" sha256="$3"
  if [[ ! -f "$dest" ]]; then
    echo "downloading $url" >&2
    curl --fail --location --silent --show-error --output "$dest.tmp" "$url"
    mv "$dest.tmp" "$dest"
  fi
  if command -v sha256sum >/dev/null 2>&1; then
    printf '%s  %s\n' "$sha256" "$dest" | sha256sum --check --status
  elif command -v shasum >/dev/null 2>&1; then
    printf '%s  %s\n' "$sha256" "$dest" | shasum -a 256 --check --status
  else
    echo "install sha256sum or shasum to verify $dest" >&2
    return 1
  fi
}

resolve_goosew() {
  if [[ -n "${GOOSEW:-}" && -x "$GOOSEW" ]]; then
    echo "$GOOSEW"
    return
  fi
  local pkg sha
  case "$OS/$ARCH" in
    Linux/x86_64)
      pkg="goose-to-wasm-${GOOSE_VERSION}-linux-x64"
      sha="657e8b1a0c5cda9d3ee6511df7162bd46efd991dbfda9a17d563f0ebea4c1228"
      ;;
    Darwin/arm64)
      pkg="goose-to-wasm-${GOOSE_VERSION}-macos-arm64"
      sha="a45c01647b89ef334bd75f75e4093bee0709ccb7885fd72ebf96ce1a9d649af9"
      ;;
    Darwin/x86_64)
      pkg="goose-to-wasm-${GOOSE_VERSION}-macos-x64"
      sha="16163ad83c9cfea5de7ecdb17412c950f6ca42202255ecd4464369462d474af8"
      ;;
    *)
      echo "unsupported platform for automatic goosew fetch: $OS/$ARCH (set GOOSEW=/path/to/goosew)" >&2
      exit 1
      ;;
  esac
  if [[ -x "$ROOT/toolchain/$pkg/bin/goosew" ]]; then
    echo "$ROOT/toolchain/$pkg/bin/goosew"
    return
  fi
  if command -v goosew >/dev/null 2>&1 && goosew --version 2>/dev/null | grep -q "v2026\.6"; then
    command -v goosew
    return
  fi
  fetch_verified \
    "https://github.com/mewhhaha/goose-to-wasm/releases/download/${GOOSE_VERSION}/${pkg}.tar.gz" \
    "$ROOT/toolchain/${pkg}.tar.gz" \
    "$sha"
  tar -xf "$ROOT/toolchain/${pkg}.tar.gz" -C "$ROOT/toolchain"
  echo "$ROOT/toolchain/$pkg/bin/goosew"
}

resolve_wtime_aot() {
  if [[ -n "${WTIME_AOT:-}" && -x "$WTIME_AOT" ]]; then
    echo "$WTIME_AOT"
    return
  fi
  if [[ -x "$ROOT/toolchain/wtime/wtime-aot" ]]; then
    echo "$ROOT/toolchain/wtime/wtime-aot"
    return
  fi
  local asset sha
  case "$OS/$ARCH" in
    Linux/x86_64)
      asset="wtime-aot-${WTIME_VERSION}-x86_64-unknown-linux-gnu.tar.gz"
      sha="a644f9a08e5052436e789c1bdd5c9bfed0be24699f2f9012e5482bda67516e44"
      ;;
    Linux/aarch64)
      asset="wtime-aot-${WTIME_VERSION}-aarch64-unknown-linux-gnu.tar.gz"
      sha="741af692e0219bc354944af3a26daca39199201cb365bd8a4bd1bc33c47d122d"
      ;;
    Darwin/arm64)
      asset="wtime-aot-${WTIME_VERSION}-aarch64-apple-darwin.tar.gz"
      sha="fbf69ca87a4a8170e76904948acd640a95755d0f2c1641812618de35732f0f97"
      ;;
    *)
      if command -v wtime-aot >/dev/null 2>&1; then
        command -v wtime-aot
        return
      fi
      echo "unsupported platform for automatic wtime-aot fetch: $OS/$ARCH (set WTIME_AOT=/path/to/wtime-aot)" >&2
      exit 1
      ;;
  esac
  fetch_verified \
    "https://github.com/mewhhaha/wtime/releases/download/${WTIME_VERSION}/${asset}" \
    "$ROOT/toolchain/${asset}" \
    "$sha"
  mkdir -p "$ROOT/toolchain/wtime"
  tar -xf "$ROOT/toolchain/${asset}" -C "$ROOT/toolchain/wtime"
  echo "$ROOT/toolchain/wtime/wtime-aot"
}

find_host_bin() {
  if [[ -x "$ROOT/target/release/dd-host" ]]; then
    echo "$ROOT/target/release/dd-host"
  elif [[ -x "$ROOT/host/target/release/dd-host" ]]; then
    echo "$ROOT/host/target/release/dd-host"
  else
    echo ""
  fi
}

build_host() {
  local existing
  existing="$(find_host_bin)"
  if [[ "${DD_FORCE_HOST_BUILD:-0}" != "1" && -n "$existing" ]]; then
    if [[ -z "$(find "$ROOT/host/src" "$ROOT/host/native" "$ROOT/host/build.rs" "$ROOT/host/Cargo.toml" "$ROOT/Cargo.toml" "$ROOT/Cargo.lock" -type f -newer "$existing" 2>/dev/null)" ]]; then
      echo "$existing"
      return
    fi
  fi
  if grep -q 'members.*=.*\["host"\]' "$ROOT/Cargo.toml" 2>/dev/null; then
    cargo build --release --manifest-path "$ROOT/Cargo.toml" >&2
    echo "$ROOT/target/release/dd-host"
  else
    cargo build --release --manifest-path "$ROOT/host/Cargo.toml" >&2
    echo "$ROOT/host/target/release/dd-host"
  fi
}

# The host cache stamp includes the optimization level. Use the same mode
# for precompilation and every launch of the resulting wrapper.
AOT_MODE=""
if [[ "${DD_FAST:-0}" == 1 ]]; then
  AOT_MODE=--fast
fi

write_wrapper() {
  local wrapper_path="$1" wasm_name="$2"
  cat > "$wrapper_path" <<EOF
#!/usr/bin/env bash
set -euo pipefail
DIR="\$(cd "\$(dirname "\${BASH_SOURCE[0]}")" && pwd)"
REPO="\$(cd "\$DIR/.." && pwd)"
HOST_BIN="\$REPO/target/release/dd-host"
if [[ ! -x "\$HOST_BIN" ]]; then
  HOST_BIN="\$REPO/host/target/release/dd-host"
fi
exec "\$HOST_BIN" ${AOT_MODE} --cache "\$DIR/${wasm_name}.wtaot" --inc-cache "\$DIR/aot-inc" "\$DIR/${wasm_name}.wasm" -- "\$@"
EOF
  chmod +x "$wrapper_path"
}

build_hosted_module() {
  local src="$1" base="$2" wrapper="$3" max_pages="${4:-262144}"
  "$GOOSEW_BIN" "$src" \
    --target wasm-direct \
    --wasm-memory64 \
    --wasm-max-pages "$max_pages" \
    --cache-dir "$ROOT/out/goose-cache" \
    -O2 \
    -o "$ROOT/out/${base}.wasm"
  "$HOST_BIN" \
    --precompile ${AOT_MODE} \
    --cache "$ROOT/out/${base}.wtaot" \
    --inc-cache "$ROOT/out/aot-inc" \
    "$ROOT/out/${base}.wasm"
  write_wrapper "$ROOT/out/${wrapper}" "$base"
}

build_standalone_test() {
  local output="${1:-dd_test}"
  "$GOOSEW_BIN" "$ROOT/src/dd_test.goose" \
    --target wasm-direct \
    --wasm-bundled-host \
    --wasm-memory64 \
    --wasm-max-pages 65536 \
    --cache-dir "$ROOT/out/goose-cache" \
    -O2 \
    -o "$ROOT/out/dd_test.wasm"
  "$WTIME_AOT_BIN" "$ROOT/out/dd_test.wasm" --backend "$WTIME_BACKEND" -o "$ROOT/out/$output"
}

TARGETS=("$@")
if [[ ${#TARGETS[@]} -eq 0 ]]; then
  TARGETS=(all)
fi

GOOSEW_BIN="$(resolve_goosew)"
HOST_BIN=""
WTIME_AOT_BIN=""

for target in "${TARGETS[@]}"; do
  case "$target" in
    all)
      HOST_BIN="$(build_host)"
      WTIME_AOT_BIN="$(resolve_wtime_aot)"
      build_hosted_module src/dd_server.goose dd_server dd_server
      build_hosted_module src/dd_dev_runtime.goose dd_dev_runtime dd_dev_runtime
      build_hosted_module src/dd_cli.goose dd_cli dd
      build_standalone_test
      ;;
    host)
      DD_FORCE_HOST_BUILD=1 build_host >/dev/null
      ;;
    server)
      HOST_BIN="$(build_host)"
      build_hosted_module src/dd_server.goose dd_server dd_server
      ;;
    wtime-preview)
      # Bootstrap the Goose AOT compiler from the same commit as src/wtime.
      rev=194877f38255c3f9fe77a64e1525d79a1fa168e6
      archive="$ROOT/toolchain/wtime-$rev.tar.gz"
      stage="$ROOT/out/wtime-$rev"
      fetch_verified "https://codeload.github.com/mewhhaha/wtime/tar.gz/$rev" "$archive" \
        591aeec84c6938563222ae03f39f51448d1a22e236a02a3d689e9fac057cba03
      mkdir -p "$stage"
      tar -xzf "$archive" -C "$stage" --strip-components=1 "wtime-$rev/src" "wtime-$rev/scripts"
      python3 "$stage/scripts/build.py" --target wtime-aot --backend "$WTIME_BACKEND" \
        --goosew "$GOOSEW_BIN" --wtime-aot "$(resolve_wtime_aot)"
      WTIME_AOT_BIN="$stage/build/wtime-aot"
      build_standalone_test dd_test_wtime
      ;;
    scriptw-preview)
      # Pin the tested head of Scriptw PR #57. Never build a moving branch.
      rev=8763534ab4fc569cc71cd439b13cbbfb599ad911
      archive="$ROOT/toolchain/scriptw-$rev.tar.gz"
      fetch_verified "https://codeload.github.com/mewhhaha/scriptw/tar.gz/$rev" "$archive" \
        e19c6e0e00b4fd8ba83b45bcc5c76077e6ebb09cc0fb40814f2220cf5a969ae7
      python3 scripts/prepare-scriptw-preview.py "$archive" "$rev"
      HOST_BIN="$(build_host)"
      build_hosted_module out/scriptw-preview/dd_server.goose dd_server_scriptw dd_server_scriptw
      build_hosted_module src/dd_cli.goose dd_cli dd
      ;;
    dev)
      HOST_BIN="$(build_host)"
      build_hosted_module src/dd_dev_runtime.goose dd_dev_runtime dd_dev_runtime
      ;;
    cli)
      HOST_BIN="$(build_host)"
      build_hosted_module src/dd_cli.goose dd_cli dd
      ;;
    storage-bench)
      HOST_BIN="$(build_host)"
      build_hosted_module src/dd_storage_bench.goose dd_storage_bench dd_storage_bench
      ;;
    test)
      WTIME_AOT_BIN="$(resolve_wtime_aot)"
      build_standalone_test
      ;;
    *)
      echo "unknown target: $target (expected: all, host, server, scriptw-preview, wtime-preview, dev, cli, test, storage-bench)" >&2
      exit 1
      ;;
  esac
done
