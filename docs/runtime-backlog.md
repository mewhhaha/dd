# Runtime follow-ups

The cleanup is complete. These are separate behavior and platform tasks.

- Keep strict request failures for unhandled rejections, `reportError()` and
  exceptions thrown in event listeners; this is documented in the README.
- Keep `storage::claim_outbox_records` and its per-entity filter. The storage
  tests exercise that path; production drains use the shard-level entry point.
- Keep the memory fan-out comparison, summarization and profile tools together.
- Re-review the RSA advisory exception before **2027-03-01**; see
  [SECURITY.md](../SECURITY.md).

## Web platform

- P-521 ECDSA sign and verify are unsupported.
- Transferable platform objects beyond `ArrayBuffer` (e.g. `MessagePort`,
  `ReadableStream`) are not yet transferable in `structuredClone`.
- The global is not an `EventTarget`.

## Runtime internals

- Upstream `wtime` / `scriptw`: expose a `StoreSnapshot::from_trusted_bytes`
  (or `EmbeddedSnapshot::from_trusted_bytes`) path for per-process HMAC-verified
  hibernation images so idle/I/O hibernation wake skips `SnapshotValidator`
  (`~17 ms` out of `~25 ms`) and wakes in `< 8 ms` with zero RAM tradeoff.
- Upstream `scriptw`: support `Expression::Await` inside ternary conditional
  expressions (required by `react-router@8.5.3` SSR dev transforms in
  `examples/vite-react-router`).
- Sharing a context with worker code leaves Promise species and `then` on
  `Object.prototype` as hardening limits. See the header of
  `crates/runtime/js/execute_worker/core.js`.
- Try the DevTools inspector (`--inspect`) against a real Chrome.
