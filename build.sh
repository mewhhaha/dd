#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

mkdir -p toolchain out out/goose-cache

OS="$(uname -s)"
ARCH="$(uname -m)"
WTIME_BACKEND=x64
if [[ "$ARCH" == arm64 || "$ARCH" == aarch64 ]]; then WTIME_BACKEND=aarch64; fi

GOOSE_VERSION="v2026.6-37"
WTIME_VERSION="v0.18.61"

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
      sha="20c57ea9def5ac68da7521bdf53628f5366e8768d2f73b4cd551da5e12e79f41"
      ;;
    Darwin/arm64)
      pkg="goose-to-wasm-${GOOSE_VERSION}-macos-arm64"
      sha="a4ed9b1b3b325a332d39f17cd631641f5e40382d7093c262efe9d982e7a0f710"
      ;;
    Darwin/x86_64)
      pkg="goose-to-wasm-${GOOSE_VERSION}-macos-x64"
      sha="12cba6d090a77a41561b3e82b660942f5a813dc797bbb1bafa379cf677c75105"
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
  if command -v goosew >/dev/null 2>&1 && goosew --version 2>/dev/null | grep -Fq "goose-to-wasm $GOOSE_VERSION "; then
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
  if [[ -x "$ROOT/toolchain/wtime-$WTIME_VERSION/wtime-aot" ]]; then
    echo "$ROOT/toolchain/wtime-$WTIME_VERSION/wtime-aot"
    return
  fi
  local asset sha
  case "$OS/$ARCH" in
    Linux/x86_64)
      asset="wtime-aot-${WTIME_VERSION}-x86_64-unknown-linux-gnu.tar.gz"
      sha="c4983f7d27e3e46e32c82a49d00dee771cc86b3a91c55205e881f4ebd6b85ae9"
      ;;
    Linux/aarch64)
      asset="wtime-aot-${WTIME_VERSION}-aarch64-unknown-linux-gnu.tar.gz"
      sha="177f56b810fce2fdbed1eaa03fd1d00d3807837e725feaf367d683c1b71a9cbf"
      ;;
    Darwin/arm64)
      asset="wtime-aot-${WTIME_VERSION}-aarch64-apple-darwin.tar.gz"
      sha="572e5d4f08e1f7f1e83edd5fbd2ade207551d098d9c66909e2228357b57dc208"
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
  mkdir -p "$ROOT/toolchain/wtime-$WTIME_VERSION"
  tar -xf "$ROOT/toolchain/${asset}" -C "$ROOT/toolchain/wtime-$WTIME_VERSION"
  echo "$ROOT/toolchain/wtime-$WTIME_VERSION/wtime-aot"
}

prepare_wtime() {
  # Bootstrap the Goose AOT compiler from the same commit as the embedded Wasm runtime.
  if [[ -n "$WTIME_SRC" ]]; then return; fi
  local rev=1b8ec286c2f3dde52de5f1695e09805a59910c2b
  local archive="$ROOT/toolchain/wtime-$rev.tar.gz"
  WTIME_SRC="$ROOT/out/wtime-$rev"
  fetch_verified "https://codeload.github.com/mewhhaha/wtime/tar.gz/$rev" "$archive" \
    28342e6df63a6588f062a93d9f36fd058343aabafded8a03b809b05b80b9eb9b
  # A local patch can add files, so unpack over nothing.
  rm -rf "$WTIME_SRC/src"
  mkdir -p "$WTIME_SRC"
  tar -xzf "$archive" -C "$WTIME_SRC" --strip-components=1 "wtime-$rev/src" "wtime-$rev/scripts"
  git apply --directory="out/wtime-$rev" src/wtime/store-optimization.patch
  git apply --directory="out/wtime-$rev" src/wtime/baseline-reuse.patch
  git apply --directory="out/wtime-$rev" src/wtime/validation-reuse.patch
  git apply --directory="out/wtime-$rev" src/wtime/worker-speed.patch
  # The standalone server keeps the Store compiler, which goose-linux checks.
  rm -rf "$WTIME_SRC/store"
  mkdir "$WTIME_SRC/store"
  cp -R "$WTIME_SRC/src" "$WTIME_SRC/scripts" "$WTIME_SRC/store/"
  # Workers are compiled by the passes of wtime's onepass experiment, which
  # the release above doesn't have in this form yet.
  local passes=f8b0d2ce424c9cb152472233e4be19c802bc4920
  archive="$ROOT/toolchain/wtime-$passes.tar.gz"
  fetch_verified "https://codeload.github.com/mewhhaha/wtime/tar.gz/$passes" "$archive" \
    55cd99d7a40c6f27f35d1b0abc4ed23d27ff30e23490f2cfd7196abc1aed5882
  mkdir -p "$WTIME_SRC/src/onepass"
  tar -xzf "$archive" -C "$WTIME_SRC/src/onepass" --strip-components=3 \
    "wtime-$passes/experiments/onepass/"{alloc,asm,build,emit,fold,ir,lanes,range,refine,scan}.goose
  git apply --directory="out/wtime-$rev" src/wtime/registers.patch
}

prepare_scriptw() {
  local rev=7b9de0ad17bd8fa79c3b12fe1f6d06e6b197ce27
  local archive="$ROOT/toolchain/scriptw-$rev.tar.gz"
  fetch_verified "https://codeload.github.com/mewhhaha/scriptw/tar.gz/$rev" "$archive" \
    c72b9ef5f9046cd7a1ddd3719df2e805d17d4ccfa4849787338cb267d74f6d30
  prepare_wtime
  python3 scripts/prepare-scriptw.py "$archive" "$rev" "$WTIME_SRC/src"
  SCRIPTW_SRC="out/scriptw-$rev"
}

build_native() {
  local guest="" source="$1"
  if [[ "$2" == dd_server || "$2" == dd_server_codecs || "$2" == dd_dev_runtime ]]; then
    if [[ -z "$SCRIPTW_SRC" ]]; then prepare_scriptw; fi
    source="$SCRIPTW_SRC/${1##*/}"
    if [[ "$2" == dd_server_codecs ]]; then
      python3 scripts/prepare-codecs.py "$SCRIPTW_SRC"
      source="$SCRIPTW_SRC-codecs/${1##*/}"
    fi
  fi
  if [[ "$OS/$ARCH" == Linux/x86_64 && "$2" =~ ^dd_(server|dev_runtime) && "${DD_BUILD_NATIVE_GUEST:-1}" != 0 ]]; then
    prepare_wtime
    python3 scripts/build-guest.py "$WTIME_SRC" "$GOOSEW_BIN" "$(resolve_wtime_aot)"
    guest="$WTIME_SRC/dd-guest.so"
  fi
  DD_GUEST_LIB="$guest" python3 scripts/build-native.py "$GOOSEW_BIN" "$source" "$ROOT/out/$2"
}

prepare_test_aot() {
  local output="$1"
  TEST_AOT="$(resolve_wtime_aot)"
  # The upstream bootstrap produces a Linux host executable. Keep the
  # release compiler available for comparison and on other hosts.
  if [[ "$output" == dd_test_wtime || ( "$OS/$ARCH" == Linux/x86_64 && "$output" == dd_test ) ]]; then
    prepare_wtime
    python3 "$WTIME_SRC/scripts/build.py" --target wtime-aot --backend "$WTIME_BACKEND" \
      --goosew "$GOOSEW_BIN" --wtime-aot "$TEST_AOT"
    TEST_AOT="$WTIME_SRC/build/wtime-aot"
  fi
}

build_standalone_test() {
  local output="${1:-dd_test}"
  prepare_test_aot "$output"
  "$GOOSEW_BIN" "$ROOT/src/dd_test.goose" \
    --target wasm-direct \
    --wasm-bundled-host \
    --wasm-memory64 \
    --wasm-max-pages 65536 \
    --cache-dir "$ROOT/out/goose-cache" \
    -O2 \
    -o "$ROOT/out/dd_test.wasm"
  "$TEST_AOT" "$ROOT/out/dd_test.wasm" --backend "$WTIME_BACKEND" -o "$ROOT/out/$output"
}

TARGETS=("$@")
if [[ ${#TARGETS[@]} -eq 0 ]]; then
  TARGETS=(all)
fi

GOOSEW_BIN="$(resolve_goosew)"
WTIME_SRC=""
SCRIPTW_SRC=""

for target in "${TARGETS[@]}"; do
  case "$target" in
    all)
      build_native src/dd_server.goose dd_server
      build_native src/dd_dev_runtime.goose dd_dev_runtime
      build_native src/dd_cli.goose dd
      build_standalone_test
      ;;
    server)
      build_native src/dd_server.goose dd_server
      ;;
    server-codecs)
      build_native src/dd_server.goose dd_server_codecs
      ;;
    server-goose|test-goose-server)
      if [[ -z "$SCRIPTW_SRC" ]]; then prepare_scriptw; fi
      python3 scripts/prepare-codecs.py "$SCRIPTW_SRC"
      PATH="$(dirname "$GOOSEW_BIN"):$PATH" python3 -B tests/goose_server.py \
        "$GOOSEW_BIN" "$SCRIPTW_SRC-codecs" "$WTIME_SRC/store" "$(resolve_wtime_aot)" "$target"
      ;;
    test-goose-worker)
      if [[ -z "$SCRIPTW_SRC" ]]; then prepare_scriptw; fi
      python3 -B tests/goose_host.py "$GOOSEW_BIN" "$SCRIPTW_SRC" "$WTIME_SRC/store" "$(resolve_wtime_aot)"
      ;;
    test-goose-host)
      if [[ -z "$SCRIPTW_SRC" ]]; then prepare_scriptw; fi
      python3 scripts/prepare-codecs.py "$SCRIPTW_SRC"
      python3 -B tests/goose_host.py "$GOOSEW_BIN" "$SCRIPTW_SRC-codecs"
      ;;
    test-https)
      prepare_test_aot dd_test
      PATH="$(dirname "$GOOSEW_BIN"):$(dirname "$TEST_AOT"):$PATH" python3 -B tests/goose_https.py
      ;;
    test-bootstrap)
      build_standalone_test dd_test_bootstrap
      ;;
    wtime-preview)
      build_standalone_test dd_test_wtime
      ;;
    scriptw-preview)
      # Compatibility for callers of the old preview target.
      build_native src/dd_server.goose dd_server
      ln -sf dd_server out/dd_server_scriptw
      build_native src/dd_cli.goose dd
      ;;
    dev)
      build_native src/dd_dev_runtime.goose dd_dev_runtime
      ;;
    cli)
      build_native src/dd_cli.goose dd
      ;;
    storage-bench)
      build_native src/dd_storage_bench.goose dd_storage_bench
      ;;
    restore-fixture)
      build_native src/dd_restore_fixture.goose dd_restore_fixture
      ;;
    test)
      build_standalone_test
      ;;
    *)
      echo "unknown target: $target (expected: all, server, server-codecs, server-goose, test-goose-server, scriptw-preview, wtime-preview, dev, cli, test, test-https, test-goose-worker, test-goose-host, test-bootstrap, storage-bench, restore-fixture)" >&2
      exit 1
      ;;
  esac
done
