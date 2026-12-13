// --- Local Turso SQL database bridge ---
extern fn dd_db_open(path: const u8[:]) -> i64 = "dd_db_open";
extern fn dd_db_exec(db: i64, sql: const u8[:], params: const u8[:]) -> i64 = "dd_db_exec";
extern fn dd_db_query(db: i64, sql: const u8[:], params: const u8[:], out: u8[>..]&) -> i64 = "dd_db_query";
extern fn dd_db_checkpoint(db: i64) -> i64 = "dd_db_checkpoint";
extern fn dd_db_last_error(out: u8[>..]&) = "dd_db_last_error";
extern fn dd_db_close(db: i64) = "dd_db_close";
