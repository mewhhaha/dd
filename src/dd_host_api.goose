// Host OS bridge declarations provided by `dd-host` (wtime-aot-host + Turso).
// All business logic lives in Goose; the host provides only non-blocking TCP/poll,
// local Turso SQL execution, outbound HTTPS, native WebCrypto, and signal status.

import os;

// --- Non-blocking TCP networking & poll ---
extern fn dd_net_listen(addr: const u8[:]) -> i64 = "dd_net_listen";
extern fn dd_net_local_port(listener: i64) -> i64 = "dd_net_local_port";
extern fn dd_net_accept(listener: i64) -> i64 = "dd_net_accept";
extern fn dd_net_read(conn: i64, max_bytes: i64, out: u8[>..]&) -> i64 = "dd_net_read";
extern fn dd_net_write(conn: i64, data: const u8[:]) -> i64 = "dd_net_write";
extern fn dd_net_close(handle: i64) = "dd_net_close";
extern fn dd_net_poll(timeout_ms: i64, watch_stdin: i64, write_handles: const u8[:], ready_out: u8[>..]&) -> i64 = "dd_net_poll";
extern fn dd_stdin_read_nb(max_bytes: i64, out: u8[>..]&) -> i64 = "dd_stdin_read_nb";
extern fn dd_signal_interrupted() -> i64 = "dd_signal_interrupted";

// --- Local Turso SQL database bridge ---
extern fn dd_db_open(path: const u8[:]) -> i64 = "dd_db_open";
extern fn dd_db_exec(db: i64, sql: const u8[:], params: const u8[:]) -> i64 = "dd_db_exec";
extern fn dd_db_query(db: i64, sql: const u8[:], params: const u8[:], out: u8[>..]&) -> i64 = "dd_db_query";
extern fn dd_db_checkpoint(db: i64) -> i64 = "dd_db_checkpoint";
extern fn dd_db_last_error(out: u8[>..]&) = "dd_db_last_error";
extern fn dd_db_close(db: i64) = "dd_db_close";

// --- Outbound HTTP/HTTPS client ---
extern fn dd_http_request(req_frame: const u8[:], resp_out: u8[>..]&) -> i64 = "dd_http_request";

// --- Native WebCrypto primitives (SHA/HMAC/AES-GCM/PBKDF2/HKDF) ---
extern fn dd_crypto_op(op: i64, payload: const u8[:], out: u8[>..]&) -> i64 = "dd_crypto_op";

// --- Process helpers ---
extern fn dd_os_cwd(out: u8[>..]&) -> i64 = "dd_os_cwd";
extern fn dd_os_pid() -> i64 = "dd_os_pid";
extern fn dd_os_exit(code: i64) = "dd_os_exit";
