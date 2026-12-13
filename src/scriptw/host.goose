// module_key is the offset of immutable Wasm in the append-only worker
// arena plus one. Use zero for validation, before publication, and resumes.
// Pass module bytes to start a fresh invocation, or an empty module to resume
// with a bridge reply. Ops 0..4 return three arguments. On completion (-2)
// or failure (-1) the fields contain the result or error, stdout and stderr.
extern fn dd_scriptw_step(module_key: i64, wasm: const u8[:], data: const u8[:], status: i64, a: u8[>..]&, b: u8[>..]&, c: u8[>..]&) -> i64 = "dd_scriptw_step";

// A successful submit copies the input and produces one poll result. Resume
// on the same slot. Poll returns -1 when empty, otherwise slot * 8 + op + 2.
// Op 5 is success with a resettable realm and no clock or console effects.
// The caller must track bridge effects independently.
extern fn dd_scriptw_submit(slot: i64, module_key: i64, wasm: const u8[:], data: const u8[:], status: i64) -> i64 = "dd_scriptw_submit";
extern fn dd_scriptw_poll(a: u8[>..]&, b: u8[>..]&, c: u8[>..]&) -> i64 = "dd_scriptw_poll";
