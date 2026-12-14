import std;
import os;
import dd_common;
import runtime.notify;

extern fn sql_open(path: const u8[:]) -> i64 = "sql_open";
extern fn dd_db_close(db: i64) = "dd_db_close";
extern fn dd_db_checkpoint(db: i64) -> i64 = "dd_db_checkpoint";
extern fn sql_prepare(db: i64, sql: const u8[:]) -> i64 = "sql_prepare";
extern fn sql_parameters(stmt: i64) -> i64 = "sql_parameters";
extern fn sql_bind_number(stmt: i64, index: i64, tag: i64, v: i64) -> i64 = "sql_bind_number";
extern fn sql_bind_bytes(stmt: i64, index: i64, tag: i64, v: const u8[:]) -> i64 = "sql_bind_bytes";
extern fn sql_columns(stmt: i64) -> i64 = "sql_columns";
extern fn sql_type(stmt: i64, col: i64) -> i64 = "sql_type";
extern fn sql_number(stmt: i64, col: i64) -> i64 = "sql_number";
extern fn sql_size(stmt: i64, col: i64) -> i64 = "sql_size";
extern fn sql_copy(stmt: i64, col: i64, dst: u8[:]) -> i64 = "sql_copy";
extern fn sql_next(stmt: i64) -> i64 = "sql_next";
extern fn sql_changes(stmt: i64) -> i64 = "sql_changes";
extern fn sql_finish(stmt: i64) = "sql_finish";

fn db_bind(stmt: i64, data: const u8[:]) -> bool {
    if data.len == 0 { return sql_parameters(stmt) == 0; }
    if data.len < 4 { return false; }
    let count: i64 = get_u32_le(data, 0);
    if count != sql_parameters(stmt) { return false; }
    var off: i64 = 4;
    for i in count {
        if off >= data.len { return false; }
        let tag: i64 = data[off];
        off += 1;
        if tag <= 2 {
            if tag != 0 && off + 8 > data.len { return false; }
            let n = if tag == 0 { 0 } else { get_i64_le(data, off) };
            if tag != 0 { off += 8; }
            if sql_bind_number(stmt, i + 1, tag, n) < 0 { return false; }
        } else {
            if tag > 4 || off + 4 > data.len { return false; }
            let n: i64 = get_u32_le(data, off);
            off += 4;
            if off + n > data.len || sql_bind_bytes(stmt, i + 1, tag, data[off..off+n]) < 0 { return false; }
            off += n;
        }
    }
    return off == data.len;
}

fn db_rows(stmt: i64, query: bool, out: u8[>..]&) -> i64 {
    let start = out.len;
    let cols = sql_columns(stmt);
    if query {
        put_u32_le(out, 0);
        put_u32_le(out, cols as! u32);
    }
    var rows: i64 = 0;
    loop {
        let rc = sql_next(stmt);
        if rc < 0 { return rc; }
        if rc == 0 { break; }
        if !query { continue; }
        for i in cols {
            let tag = sql_type(stmt, i);
            out.push(tag as! u8);
            if tag == 1 || tag == 2 { put_i64_le(out, sql_number(stmt, i)); }
            if tag == 3 || tag == 4 {
                let n = sql_size(stmt, i);
                put_u32_le(out, n as! u32);
                if n > 0 {
                    let pos = out.len;
                    out.resize(pos + n, 0);
                    if sql_copy(stmt, i, out[pos..]) < 0 { return -1; }
                }
            }
        }
        rows += 1;
    }
    if !query { return sql_changes(stmt); }
    for i in 4 { out[start+i] = (rows >> (8*i)) as! u8; }
    return rows;
}

// SQLite's busy handler runs first. Retry only lock conflicts and discard
// partial rows before each attempt. A constraint failure is never retried.
fn db_run(db: i64, sql: const u8[:], params: const u8[:], query: bool, out: u8[>..]&) -> i64 {
    if db <= 0 { return -1; }
    let start = out.len;
    for attempt in 8 {
        if attempt > 0 { sleep_ms(5 * attempt); }
        let stmt = sql_prepare(db, sql);
        if stmt == -2 { continue; }
        if stmt <= 0 { return -1; }
        let rc = if db_bind(stmt, params) { db_rows(stmt, query, out) } else { -1 };
        sql_finish(stmt);
        if rc < 0 { out.resize(start, 0); }
        if rc != -2 { return rc; }
    }
    return -2;
}

fn dd_db_exec(db: i64, sql: const u8[:], params: const u8[:]) -> i64 {
    var unused: u8[>..] = [];
    return db_run(db, sql, params, false, unused);
}

fn dd_db_query(db: i64, sql: const u8[:], params: const u8[:], out: u8[>..]&) -> i64 {
    return db_run(db, sql, params, true, out);
}

fn dd_db_open(path: const u8[:]) -> i64 {
    let db = sql_open(path);
    if db <= 0 { return -1; }
    if dd_db_exec(db, "PRAGMA journal_mode=WAL", "") < 0 ||
       dd_db_exec(db, "PRAGMA synchronous=FULL", "") < 0 ||
       dd_db_exec(db, "PRAGMA foreign_keys=ON", "") < 0 {
        dd_db_close(db);
        return -1;
    }
    return db;
}

struct SqlJob { db: i64, token: i64, write: bool, batch: u8[>..] }
struct SqlDone { token: i64, data: u8[>..] }

fn db_batch(job: const SqlJob&, out: u8[>..]&) -> bool {
    let data = job.batch[..];
    var pos: i64 = 0;
    while pos < data.len {
        if pos + 4 > data.len { return false; }
        let n: i64 = get_u32_le(data, pos);
        pos += 4;
        if pos + n + 4 > data.len { return false; }
        let sql = data[pos..pos+n];
        pos += n;
        let size: i64 = get_u32_le(data, pos);
        pos += 4;
        if pos + size > data.len { return false; }
        let params = data[pos..pos+size];
        pos += size;
        if job.write && pos < data.len {
            if dd_db_exec(job.db, sql, params) != 1 { return false; }
        } else {
            let mark = out.len;
            put_u32_le(out, 0);
            if dd_db_query(job.db, sql, params, out) < 0 { return false; }
            let len = out.len - mark - 4;
            for i in 4 { out[mark+i] = (len >> (8*i)) as! u8; }
        }
    }
    return pos > 0;
}

// A shard remains busy until its completion is consumed by the event loop.
// All operations in a write job are acknowledged together after COMMIT.
thread_fn sql_worker() {
    loop {
        let job = qget<SqlJob>();
        if job.db == 0 { return; }
        var rows: u8[>..] = [];
        var ok = !job.write || dd_db_exec(job.db, "BEGIN IMMEDIATE", "") >= 0;
        if ok {
            ok = db_batch(job, rows);
            if job.write {
                if ok { ok = dd_db_exec(job.db, "COMMIT", "") >= 0; }
                if !ok { let _ = dd_db_exec(job.db, "ROLLBACK", ""); }
            }
        }
        if !ok { rows.clear(); }
        let token = if ok { job.token } else { -2 - job.token };
        assert(qput(SqlDone { token, copy(rows) }));
        dd_notify();
    }
}

var db_threads: i64[>..] = [];

fn dd_db_submit(db: i64, token: i64, write: i64, batch: const u8[:]) -> i64 {
    if db_threads.len == 0 {
        qlimit<SqlJob>(8);
        qlimit<SqlDone>(8);
        for _ in 4 { db_threads.push(thread_spawn(sql_worker)); }
    }
    var owned: u8[>..] = [];
    owned.append(batch);
    return if qput(SqlJob { db, token, write != 0, copy(owned) }) { 0 } else { -1 };
}

fn dd_db_poll(out: u8[>..]&) -> i64 {
    let done, ok = qpoll<SqlDone>();
    if !ok { return -1; }
    out.append(done.data);
    return done.token;
}

fn db_drain_workers() {
    for _ in db_threads { assert(qput(SqlJob { 0, 0, false, [] })); }
    for tid in db_threads { thread_wait(tid); }
    db_threads.clear();
}
