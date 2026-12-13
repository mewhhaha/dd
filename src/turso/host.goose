// --- Local Turso SQL database bridge ---
extern fn dd_db_open(path: const u8[:]) -> i64 = "dd_db_open";
extern fn dd_db_exec(db: i64, sql: const u8[:], params: const u8[:]) -> i64 = "dd_db_exec";
extern fn dd_db_query(db: i64, sql: const u8[:], params: const u8[:], out: u8[>..]&) -> i64 = "dd_db_query";
extern fn dd_db_checkpoint(db: i64) -> i64 = "dd_db_checkpoint";
extern fn dd_db_last_error(out: u8[>..]&) = "dd_db_last_error";
extern fn dd_db_close(db: i64) = "dd_db_close";

// Submit length-prefixed SQL/parameter pairs. Returns 1 for an already
// queued completion (poll immediately), 0 when a wakeup will follow, or
// -1 on submission failure. Writes run atomically, each
// mutation must affect one row, and the final statement is a query. Poll
// appends length-prefixed row sets and returns token, -2-token on failure,
// or -1 when empty. The database is exclusively borrowed until completion.
extern fn dd_db_submit(db: i64, token: i64, write: i64, batch: const u8[:]) -> i64 = "dd_db_submit";
extern fn dd_db_poll(out: u8[>..]&) -> i64 = "dd_db_poll";
