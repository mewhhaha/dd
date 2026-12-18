#!/usr/bin/env bash
set -euo pipefail

package_name="${1:-}"
local_package="$(node -e 'console.log(require("./packages/dd-runtime").runtimePackageName())')"
package_name="${package_name:-$local_package}"
if [[ "$package_name" != "$local_package" ]]; then
  echo "Build $package_name on its target platform (local package is $local_package)" >&2
  exit 1
fi
binary_name=dd_dev_runtime
package_dir="packages/dd-runtime-${package_name#@mewhhaha/dd-}"
if [ ! -d "$package_dir" ]; then
  echo "runtime package directory not found: $package_dir" >&2
  exit 1
fi

./build.sh dev
built_binary=out/dd_dev_runtime

mkdir -p "$package_dir/bin"
cp "$built_binary" "$package_dir/bin/$binary_name"
chmod 755 "$package_dir/bin/$binary_name"

if command -v strip >/dev/null 2>&1 && [ "$binary_name" = "dd_dev_runtime" ]; then
  strip "$package_dir/bin/$binary_name" 2>/dev/null || true
fi

bytes="$(wc -c < "$package_dir/bin/$binary_name" | tr -d '[:space:]')"
echo "Wrote $package_dir/bin/$binary_name ($bytes bytes)"
