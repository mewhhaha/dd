// Pass module bytes to start a fresh invocation, or an empty module to resume
// with a bridge reply. Ops 0..4 return three arguments. On completion (-2)
// or failure (-1) the fields contain the result or error, stdout and stderr.
extern fn dd_scriptw_step(wasm: const u8[:], data: const u8[:], status: i64, a: u8[>..]&, b: u8[>..]&, c: u8[>..]&) -> i64 = "dd_scriptw_step";

// Slots 1..7 run on native threads. Submit copies the input before returning.
// Collect exactly once per successful submit, then resume on the same slot.
extern fn dd_scriptw_submit(slot: i64, wasm: const u8[:], data: const u8[:], status: i64) -> i64 = "dd_scriptw_submit";
extern fn dd_scriptw_collect(slot: i64, a: u8[>..]&, b: u8[>..]&, c: u8[>..]&) -> i64 = "dd_scriptw_collect";
