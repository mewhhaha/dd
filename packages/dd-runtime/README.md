# @mewhhaha/dd

Small platform selector for the `dd_dev_runtime` binary used by `@mewhhaha/vite-plugin-dd`.

This package follows the same shape as `workerd`: it is a tiny wrapper with
platform-specific optional dependencies. Package managers install only the
runtime package matching the current `os` and `cpu`.

The packaged binary is for local test/dev only. Build it from the repository root with `./scripts/build-dd-runtime-package.sh`.
