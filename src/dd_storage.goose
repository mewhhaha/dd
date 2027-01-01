// Complete persistent storage layer in Goose backed by local SQLite (`dd_db_*`).
// Implements:
//   - Control DB (`control.db`): deployments, active generations, rollback, deploy tokens
//   - 32 fixed State Shards (`state/shard-00.db` .. `shard-31.db`):
//     write-last KV + keyed Memory transactions with persisted version floors,
//     idempotency command replay, and durable outbox
//   - Response Cache DB (`cache.db`): Cache API and deployment-scoped front cache

import std;
import os;
import json;
import base64;
import dd_common;
import dd_crypto;
import sqlite.host;
import runtime.notify;
import platform.process;

const STATE_SHARDS: i64 = 32;
// SQLite runs in this process, so the event loop may read an idle shard
// itself and prepare new shard files ahead of use.
const LOCAL_STORAGE: bool = true;

// --- Parameterized SQL encoding ---
root struct SqlParams {
    count: i64 = 0,
    buf: u8[>..] = [],
}

fn sqlp_reset(p: SqlParams&) {
    p.count = 0;
    p.buf.clear();
    put_u32_le(p.buf, 0);
}

fn sqlp_finish(p: SqlParams&) -> const u8[:] {
    if p.buf.len < 4 {
        put_u32_le(p.buf, 0);
    }
    let c: u32 = p.count as! u32;
    p.buf[0] = (c & 0xff) as! u8;
    p.buf[1] = ((c >> 8) & 0xff) as! u8;
    p.buf[2] = ((c >> 16) & 0xff) as! u8;
    p.buf[3] = ((c >> 24) & 0xff) as! u8;
    return p.buf[..];
}

fn sqlp_null(p: SqlParams&) {
    if p.buf.len < 4 { sqlp_reset(p); }
    p.buf.push(0);
    p.count += 1;
}

fn sqlp_i64(p: SqlParams&, v: i64) {
    if p.buf.len < 4 { sqlp_reset(p); }
    p.buf.push(1);
    put_i64_le(p.buf, v);
    p.count += 1;
}

fn sqlp_text(p: SqlParams&, s: const u8[:]) {
    if p.buf.len < 4 { sqlp_reset(p); }
    p.buf.push(3);
    put_bytes_u32(p.buf, s);
    p.count += 1;
}

fn sqlp_blob(p: SqlParams&, b: const u8[:]) {
    if p.buf.len < 4 { sqlp_reset(p); }
    p.buf.push(4);
    put_bytes_u32(p.buf, b);
    p.count += 1;
}

// --- Framed SQL row reader ---
struct CellRef {
    tag: u8 = 0,
    off: i64 = 0,
    len: i64 = 0,
    int_val: i64 = 0,
}

root struct SqlResult {
    row_count: i64 = 0,
    col_count: i64 = 0,
    raw: u8[>..] = [],
    cells: CellRef[>..] = [],
}

fn sql_query(db: i64, sql: const u8[:], p: SqlParams&, res: SqlResult&) -> bool {
    res.raw.clear();
    let rc = dd_db_query(db, sql, sqlp_finish(p), res.raw);
    if rc < 0 { return false; }
    return sql_decode(res);
}

fn sql_batch_next(data: const u8[:], off: i64&, res: SqlResult&) -> bool {
    if off + 4 > data.len { return false; }
    let size: i64 = get_u32_le(data, off);
    off += 4;
    if off + size > data.len { return false; }
    res.raw.clear();
    res.raw.append(data[off..off + size]);
    off += size;
    return sql_decode(res);
}

fn sql_decode(res: SqlResult&) -> bool {
    res.cells.clear();
    if res.raw.len < 8 { return false; }
    res.row_count = get_u32_le(res.raw[..], 0);
    res.col_count = get_u32_le(res.raw[..], 4);
    var off: i64 = 8;
    let total = res.row_count * res.col_count;
    for _ in total {
        if off >= res.raw.len { return false; }
        let tag = res.raw[off];
        off += 1;
        if tag == 0 {
            res.cells.push(CellRef { tag: 0, off: 0, len: 0, int_val: 0 });
        } else if tag == 1 {
            let v = get_i64_le(res.raw[..], off);
            off += 8;
            res.cells.push(CellRef { tag: 1, off: 0, len: 0, int_val: v });
        } else if tag == 2 {
            let v_off = off;
            off += 8;
            res.cells.push(CellRef { tag: 2, off: v_off, len: 8, int_val: 0 });
        } else if tag == 3 || tag == 4 {
            let slen: i64 = get_u32_le(res.raw[..], off);
            off += 4;
            res.cells.push(CellRef { tag: tag, off: off, len: slen, int_val: 0 });
            off += slen;
        } else {
            return false;
        }
    }
    return true;
}

fn sql_cell(res: const SqlResult&, row: i64, col: i64) -> CellRef {
    return res.cells[row * res.col_count + col];
}

fn sql_cell_bytes(res: const SqlResult&, row: i64, col: i64) -> const u8[:] {
    let c = sql_cell(res, row, col);
    return res.raw[c.off..c.off + c.len];
}

fn sql_cell_i64(res: const SqlResult&, row: i64, col: i64) -> i64 {
    return sql_cell(res, row, col).int_val;
}

fn sql_cell_is_null(res: const SqlResult&, row: i64, col: i64) -> bool {
    return sql_cell(res, row, col).tag == 0;
}

// Replies for gathered reads, ready to copy. All go at once when the
// bytes are full, so a removed worker leaves nothing to clean.
// An entry counts while its shard has the same epoch, which another
// connection's commit ends, and no write of this process has gone to the
// shard's KV rows since. Commits to Memory keep it.
extern fn sql_epoch(db: i64, idle: i64) -> i64 = "sql_epoch";
const KV_CACHE_ENTRIES: i64 = 4096;
const KV_CACHE_BYTES: i64 = 1 << 21;
struct KvCached {
    hash: i64 = 0,
    round: i64 = -1,
    start: i64 = 0,
    split: i64 = 0,  // length of worker, binding and key
    len: i64 = 0,
    worker_len: i64 = 0,
    binding_len: i64 = 0,
    shard: i64 = 0,
    epoch: i64 = -1,
    writes: i64 = -1,
}
root struct KvCache {
    entries: KvCached[>..] = [],
    bytes: u8[>..] = [],
    round: i64 = 0, // counts how often `bytes` was emptied
    writes: i64[32] = [0; 32],
    hits: i64 = 0,
}
var g_kv_cache = KvCache {};

// --- Storage root state ---
root struct DdStorage {
    data_dir: u8[>..] = [],
    control_db: i64 = -1,
    cache_db: i64 = -1,
    shard_dbs: i64[32] = [-1; 32],
    shard_versions: i64[32] = [0; 32],
    memory_mode: bool = false,
    ready: bool = false,
    committed_commands: i64 = 0,
    group_commits: i64 = 0,
    memory_group_commits: i64 = 0,
    grouping_memory: bool = false,
    verify_point: bool = false,
    verified_revision: i64 = -1,
    storage_retries: i64 = 0,
}

fn now_unix_ms() -> i64 {
    return time_ns() / 1000000;
}

fn now_unix_s() -> i64 {
    return time_ns() / 1000000000;
}

fn storage_init(st: DdStorage&, dir: const u8[:], in_memory: bool) -> bool {
    st.data_dir.clear();
    st.data_dir.append(dir);
    st.memory_mode = in_memory;
    st.ready = false;
    for i in STATE_SHARDS {
        st.shard_dbs[i] = -1;
        st.shard_versions[i] = 0;
    }

    var ctrl_path: u8[>..] = [];
    var cache_path: u8[>..] = [];
    if in_memory {
        ctrl_path.append(":memory:");
        cache_path.append(":memory:");
    } else {
        if dir.len > 0 {
            let _mk = make_dir(dir);
            ctrl_path.append(dir);
            ctrl_path.push('/');
            cache_path.append(dir);
            cache_path.push('/');
        }
        ctrl_path.append("control.db");
        cache_path.append("cache.db");
    }

    st.control_db = dd_db_open(ctrl_path[..]);
    if st.control_db < 0 { return false; }
    if !init_control_schema(st.control_db) { return false; }

    st.cache_db = dd_db_open(cache_path[..]);
    if st.cache_db < 0 { return false; }
    if !init_cache_schema(st.cache_db) { return false; }

    st.ready = true;
    return true;
}

fn init_control_schema(db: i64) -> bool {
    var p = SqlParams {};
    sqlp_reset(p);
    if dd_db_exec(db, "CREATE TABLE IF NOT EXISTS deployments (deployment_id TEXT PRIMARY KEY, worker_name TEXT NOT NULL, source TEXT NOT NULL, config_json TEXT NOT NULL, assets_json TEXT NOT NULL, server_modules_json TEXT NOT NULL, asset_headers TEXT, created_at_ms INTEGER NOT NULL, temporary INTEGER NOT NULL DEFAULT 0, expires_at_ms INTEGER)", sqlp_finish(p)) < 0 {
        return false;
    }
    if dd_db_exec(db, "CREATE TABLE IF NOT EXISTS active_deployments (worker_name TEXT PRIMARY KEY, deployment_id TEXT NOT NULL, updated_at_ms INTEGER NOT NULL)", sqlp_finish(p)) < 0 {
        return false;
    }
    if dd_db_exec(db, "CREATE TABLE IF NOT EXISTS deploy_tokens (id TEXT PRIMARY KEY, name TEXT, token_hash TEXT NOT NULL UNIQUE, created_at_unix INTEGER NOT NULL, expires_at_unix INTEGER, max_uses INTEGER, uses INTEGER NOT NULL DEFAULT 0, last_used_at_unix INTEGER, capabilities_json TEXT NOT NULL)", sqlp_finish(p)) < 0 {
        return false;
    }
    return true;
}

fn init_cache_schema(db: i64) -> bool {
    var p = SqlParams {};
    sqlp_reset(p);
    if dd_db_exec(db, "CREATE TABLE IF NOT EXISTS cache_entries (namespace TEXT NOT NULL, cache_key TEXT NOT NULL, status INTEGER NOT NULL, headers_json TEXT NOT NULL, body BLOB NOT NULL, vary TEXT NOT NULL, expires_at_ms INTEGER, updated_at_ms INTEGER NOT NULL, PRIMARY KEY(namespace, cache_key))", sqlp_finish(p)) < 0 {
        return false;
    }
    return true;
}

fn init_state_shard_schema(db: i64) -> bool {
    // A new shard needs six tables and one floor row. Commit them together
    // so the first request pays for one durable commit and sees all or none.
    if dd_db_exec(db, "BEGIN IMMEDIATE", "") < 0 { return false; }
    if create_state_shard_schema(db) && dd_db_exec(db, "COMMIT", "") >= 0 { return true; }
    let _ = dd_db_exec(db, "ROLLBACK", "");
    return false;
}

fn create_state_shard_schema(db: i64) -> bool {
    var p = SqlParams {};
    sqlp_reset(p);
    if dd_db_exec(db, "CREATE TABLE IF NOT EXISTS state_floor (singleton INTEGER PRIMARY KEY, version INTEGER NOT NULL)", sqlp_finish(p)) < 0 { return false; }
    if dd_db_exec(db, "INSERT INTO state_floor (singleton, version) VALUES (1, 0) ON CONFLICT(singleton) DO NOTHING", sqlp_finish(p)) < 0 { return false; }
    if dd_db_exec(db, "CREATE TABLE IF NOT EXISTS worker_kv (worker TEXT NOT NULL, binding TEXT NOT NULL, key TEXT NOT NULL, value BLOB NOT NULL, encoding TEXT NOT NULL, deleted INTEGER NOT NULL, version INTEGER NOT NULL, PRIMARY KEY(worker, binding, key))", sqlp_finish(p)) < 0 { return false; }
    if dd_db_exec(db, "CREATE TABLE IF NOT EXISTS memory_state (worker TEXT NOT NULL, binding TEXT NOT NULL, entity_key TEXT NOT NULL, item_key TEXT NOT NULL, value BLOB NOT NULL, encoding TEXT NOT NULL, deleted INTEGER NOT NULL, version INTEGER NOT NULL, PRIMARY KEY(worker, binding, entity_key, item_key))", sqlp_finish(p)) < 0 { return false; }
    if dd_db_exec(db, "CREATE TABLE IF NOT EXISTS memory_meta (worker TEXT NOT NULL, binding TEXT NOT NULL, entity_key TEXT NOT NULL, max_version INTEGER NOT NULL, owner_epoch INTEGER NOT NULL, PRIMARY KEY(worker, binding, entity_key))", sqlp_finish(p)) < 0 { return false; }
    if dd_db_exec(db, "CREATE TABLE IF NOT EXISTS memory_commands (worker TEXT NOT NULL, binding TEXT NOT NULL, entity_key TEXT NOT NULL, idempotency_key TEXT NOT NULL, result_blob BLOB NOT NULL, revision INTEGER NOT NULL, PRIMARY KEY(worker, binding, entity_key, idempotency_key))", sqlp_finish(p)) < 0 { return false; }
    if dd_db_exec(db, "CREATE TABLE IF NOT EXISTS memory_outbox (worker TEXT NOT NULL, binding TEXT NOT NULL, entity_key TEXT NOT NULL, effect_id TEXT NOT NULL, revision INTEGER NOT NULL, ordinal INTEGER NOT NULL DEFAULT 0, kind TEXT NOT NULL, payload_blob BLOB NOT NULL, status TEXT NOT NULL, attempt_count INTEGER NOT NULL, next_attempt_at_ms INTEGER NOT NULL, PRIMARY KEY(worker, binding, entity_key, effect_id))", sqlp_finish(p)) < 0 { return false; }
    return true;
}

fn shard_file(st: const DdStorage&, idx: i64, path: u8[>..]&) {
    if st.memory_mode {
        path.append(":memory:");
    } else {
        if st.data_dir.len > 0 {
            path.append(st.data_dir[..]);
            path.push('/');
        }
        path.append("state/shard-");
        if idx < 10 { path.push('0'); }
        format_int(path, idx);
        path.append(".db");
    }
}

fn spare_file(shard: const u8[:], path: u8[>..]&) {
    path.append(shard);
    path.append(".new");
}

// Creating a shard costs several disk syncs, and a first request can need
// many shards. Lay out one empty shard and copy it for every shard that a
// new data directory still lacks. The first use of a shard renames its copy.
struct ShardSpares { dir: u8[>..] }

thread_fn prepare_shards() {
    let job = qget<ShardSpares>();
    var st = DdStorage {};
    st.data_dir.append(job.dir);
    var missing: i64[>..] = [];
    var path: u8[>..] = [];
    var spare: u8[>..] = [];
    for i in STATE_SHARDS {
        path.clear();
        spare.clear();
        shard_file(st, i, path);
        spare_file(path[..], spare);
        if !file_exists(path[..]) && !file_exists(spare[..]) { missing.push(i); }
    }
    if missing.len == 0 { return; }
    var layout: u8[>..] = [];
    layout.append(job.dir);
    if job.dir.len > 0 { layout.push('/'); }
    layout.append("state/layout.tmp");
    let _ = delete_file(layout[..]);
    for suffix in ["-wal", "-shm", "-journal"] { let _ = delete_file("{layout[..]}{suffix}"); }
    let db = dd_db_open(layout[..]);
    if db < 0 { return; }
    // Closing the only connection moves the log into the file.
    let ready = init_state_shard_schema(db);
    dd_db_close(db);
    var image: u8[>..] = [];
    if ready && !file_exists("{layout[..]}-wal") && read_file(layout[..], image) && image.len > 0 {
        for i in missing {
            path.clear();
            spare.clear();
            shard_file(st, i, path);
            spare_file(path[..], spare);
            if !write_file_atomic(spare[..], image[..]) { break; }
        }
    }
    let _ = delete_file(layout[..]);
}

var spare_thread: i64 = -1;

fn start_shard_spares(st: const DdStorage&) {
    if !LOCAL_STORAGE || st.memory_mode || spare_thread >= 0 { return; }
    var job = ShardSpares { dir: [] };
    job.dir.append(st.data_dir[..]);
    spare_thread = thread_spawn(prepare_shards);
    assert(qput(job));
}

fn ensure_state_shard(st: DdStorage&, idx: i64) -> i64 {
    if idx < 0 || idx >= STATE_SHARDS { return -1; }
    if st.shard_dbs[idx] >= 0 { return st.shard_dbs[idx]; }
    var path: u8[>..] = [];
    shard_file(st,idx,path);
    if LOCAL_STORAGE && !st.memory_mode {
        // Never replaces a shard. The first commit syncs the directory when
        // it creates the log, so the new name is durable before any reply.
        var spare: u8[>..] = [];
        spare_file(path[..], spare);
        let _ = process::rename_new(spare[..], path[..]);
    }
    let db = dd_db_open(path[..]);
    if db < 0 { return -1; }
    if !init_state_shard_schema(db) {
        dd_db_close(db);
        return -1;
    }
    // Load persisted monotonic version floor across all tables so restarts never regress.
    var floor_v: i64 = 0;
    var p = SqlParams {};
    var res = SqlResult {};
    sqlp_reset(p);
    if sql_query(db, "SELECT version FROM state_floor WHERE singleton = 1", p, res) && res.row_count > 0 {
        let v = sql_cell_i64(res, 0, 0);
        if v > floor_v { floor_v = v; }
    }
    sqlp_reset(p);
    if sql_query(db, "SELECT COALESCE(MAX(version), 0) FROM worker_kv", p, res) && res.row_count > 0 {
        let v = sql_cell_i64(res, 0, 0);
        if v > floor_v { floor_v = v; }
    }
    sqlp_reset(p);
    if sql_query(db, "SELECT COALESCE(MAX(version), 0) FROM memory_state", p, res) && res.row_count > 0 {
        let v = sql_cell_i64(res, 0, 0);
        if v > floor_v { floor_v = v; }
    }
    sqlp_reset(p);
    if sql_query(db, "SELECT COALESCE(MAX(max_version), 0) FROM memory_meta", p, res) && res.row_count > 0 {
        let v = sql_cell_i64(res, 0, 0);
        if v > floor_v { floor_v = v; }
    }
    st.shard_dbs[idx] = db;
    st.shard_versions[idx] = floor_v;
    return db;
}

fn shard_bump_floor(st: DdStorage&, idx: i64, db: i64) -> i64 {
    var next_v = st.shard_versions[idx] + 1;
    var p = SqlParams {};
    sqlp_reset(p);
    sqlp_i64(p, next_v);
    sqlp_i64(p, next_v);
    let rc = dd_db_exec(db, "UPDATE state_floor SET version = ? WHERE singleton = 1 AND version < ?", sqlp_finish(p));
    if rc < 0 { return -1; }
    if rc == 0 {
        // Another writer advanced the persisted floor beyond our cached
        // value. We still own the write transaction, so reserve the next
        // version here before touching any KV or memory rows.
        sqlp_reset(p);
        var res = SqlResult {};
        if !sql_query(db, "UPDATE state_floor SET version = version + 1 WHERE singleton = 1 RETURNING version", p, res)
            || res.row_count != 1 { return -1; }
        next_v = sql_cell_i64(res, 0, 0);
        if next_v <= st.shard_versions[idx] { return -1; }
    }
    st.shard_versions[idx] = next_v;
    return next_v;
}

// --- Control store operations ---
fn ctrl_save_deployment(
    st: DdStorage&,
    worker: const u8[:],
    source: const u8[:],
    config_json: const u8[:],
    assets_json: const u8[:],
    server_modules_json: const u8[:],
    has_asset_headers: bool,
    asset_headers: const u8[:],
    temporary: bool,
    expires_at_ms: i64,
    dep_id: const u8[:],
) -> bool {
    let now_ms = now_unix_ms();

    var p = SqlParams {};
    sqlp_reset(p);
    if dd_db_exec(st.control_db, "BEGIN IMMEDIATE", sqlp_finish(p)) < 0 { return false; }

    sqlp_reset(p);
    sqlp_text(p, dep_id[..]);
    sqlp_text(p, worker);
    sqlp_text(p, source);
    sqlp_text(p, config_json);
    sqlp_text(p, assets_json);
    sqlp_text(p, server_modules_json);
    if has_asset_headers { sqlp_text(p, asset_headers); } else { sqlp_null(p); }
    sqlp_i64(p, now_ms);
    sqlp_i64(p, if temporary { 1 } else { 0 });
    if temporary && expires_at_ms > 0 { sqlp_i64(p, expires_at_ms); } else { sqlp_null(p); }
    if dd_db_exec(st.control_db, "INSERT INTO deployments (deployment_id, worker_name, source, config_json, assets_json, server_modules_json, asset_headers, created_at_ms, temporary, expires_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", sqlp_finish(p)) < 0 {
        sqlp_reset(p);
        let _r = dd_db_exec(st.control_db, "ROLLBACK", sqlp_finish(p));
        return false;
    }

    sqlp_reset(p);
    sqlp_text(p, worker);
    sqlp_text(p, dep_id[..]);
    sqlp_i64(p, now_ms);
    if dd_db_exec(st.control_db, "INSERT INTO active_deployments (worker_name, deployment_id, updated_at_ms) VALUES (?, ?, ?) ON CONFLICT(worker_name) DO UPDATE SET deployment_id = excluded.deployment_id, updated_at_ms = excluded.updated_at_ms", sqlp_finish(p)) < 0 {
        sqlp_reset(p);
        let _r = dd_db_exec(st.control_db, "ROLLBACK", sqlp_finish(p));
        return false;
    }

    sqlp_reset(p);
    if dd_db_exec(st.control_db, "COMMIT", sqlp_finish(p)) < 0 {
        sqlp_reset(p);
        let _r = dd_db_exec(st.control_db, "ROLLBACK", sqlp_finish(p));
        return false;
    }

    return true;
}

// Only remove pointers whose current deployment has expired. Keep history
// and never clear a replacement published under the same worker name.
fn ctrl_expire_deployments(st: DdStorage&, now: i64) -> bool {
    var p = SqlParams {};
    sqlp_reset(p);
    sqlp_i64(p, now);
    return dd_db_exec(st.control_db, "DELETE FROM active_deployments WHERE EXISTS (SELECT 1 FROM deployments d WHERE d.deployment_id = active_deployments.deployment_id AND d.worker_name = active_deployments.worker_name AND d.temporary = 1 AND d.expires_at_ms <= ?)", sqlp_finish(p)) >= 0;
}

fn ctrl_undeploy(st: DdStorage&, worker: const u8[:]) -> i64 {
    var p = SqlParams {};
    sqlp_reset(p);
    sqlp_text(p, worker);
    return dd_db_exec(st.control_db, "DELETE FROM active_deployments WHERE worker_name = ?", sqlp_finish(p));
}

fn ctrl_rollback(st: DdStorage&, worker: const u8[:], deployment_id: const u8[:]) -> i64 {
    var p = SqlParams {};
    var res = SqlResult {};
    sqlp_reset(p);
    sqlp_text(p, deployment_id);
    sqlp_text(p, worker);
    if !sql_query(st.control_db, "SELECT deployment_id FROM deployments WHERE deployment_id = ? AND worker_name = ?", p, res) {
        return -1;
    }
    if res.row_count == 0 { return 0; }
    let now_ms = now_unix_ms();
    sqlp_reset(p);
    sqlp_text(p, worker);
    sqlp_text(p, deployment_id);
    sqlp_i64(p, now_ms);
    if dd_db_exec(st.control_db, "INSERT INTO active_deployments (worker_name, deployment_id, updated_at_ms) VALUES (?, ?, ?) ON CONFLICT(worker_name) DO UPDATE SET deployment_id = excluded.deployment_id, updated_at_ms = excluded.updated_at_ms", sqlp_finish(p)) < 0 {
        return -1;
    }
    return 1;
}

fn ctrl_list_deployments_json(st: DdStorage&, worker_filter: const u8[:], out: u8[>..]&) -> bool {
    var p = SqlParams {};
    var res = SqlResult {};
    sqlp_reset(p);
    var ok = false;
    if worker_filter.len > 0 {
        sqlp_text(p, worker_filter);
        ok = sql_query(st.control_db, "SELECT d.worker_name, d.deployment_id, d.created_at_ms, CASE WHEN a.deployment_id = d.deployment_id THEN 1 ELSE 0 END, d.temporary, d.expires_at_ms FROM deployments d LEFT JOIN active_deployments a ON a.worker_name = d.worker_name WHERE d.worker_name = ? ORDER BY d.created_at_ms DESC", p, res);
    } else {
        ok = sql_query(st.control_db, "SELECT d.worker_name, d.deployment_id, d.created_at_ms, CASE WHEN a.deployment_id = d.deployment_id THEN 1 ELSE 0 END, d.temporary, d.expires_at_ms FROM deployments d LEFT JOIN active_deployments a ON a.worker_name = d.worker_name ORDER BY d.created_at_ms DESC", p, res);
    }
    if !ok { return false; }
    out.append("{\"ok\":true,\"deployments\":[");
    for r in res.row_count {
        if r > 0 { out.push(','); }
        out.append("{\"worker\":");
        json::format_string(out, sql_cell_bytes(res, r, 0));
        out.append(",\"deployment_id\":");
        json::format_string(out, sql_cell_bytes(res, r, 1));
        out.append(",\"created_at_ms\":");
        format_int(out, sql_cell_i64(res, r, 2));
        out.append(",\"active\":");
        json::format_bool(out, sql_cell_i64(res, r, 3) != 0);
        out.append(",\"temporary\":");
        json::format_bool(out, sql_cell_i64(res, r, 4) != 0);
        out.append(",\"expires_at_ms\":");
        if sql_cell_is_null(res, r, 5) { out.append("null"); }
        else { format_int(out, sql_cell_i64(res, r, 5)); }
        out.push('}');
    }
    out.append("]}");
    return true;
}

fn ctrl_get_deployment_json(st: DdStorage&, deployment_id: const u8[:], out: u8[>..]&) -> i64 {
    var p = SqlParams {};
    var res = SqlResult {};
    sqlp_reset(p);
    sqlp_text(p, deployment_id);
    if !sql_query(st.control_db, "SELECT d.worker_name, d.deployment_id, d.created_at_ms, CASE WHEN a.deployment_id = d.deployment_id THEN 1 ELSE 0 END, d.temporary, d.expires_at_ms, d.source, d.config_json, d.assets_json, d.server_modules_json, d.asset_headers FROM deployments d LEFT JOIN active_deployments a ON a.worker_name = d.worker_name WHERE d.deployment_id = ?", p, res) {
        return -1;
    }
    if res.row_count == 0 { return 0; }
    out.append("{\"ok\":true,\"deployment\":{\"worker\":");
    json::format_string(out, sql_cell_bytes(res, 0, 0));
    out.append(",\"deployment_id\":");
    json::format_string(out, sql_cell_bytes(res, 0, 1));
    out.append(",\"created_at_ms\":");
    format_int(out, sql_cell_i64(res, 0, 2));
    out.append(",\"active\":");
    json::format_bool(out, sql_cell_i64(res, 0, 3) != 0);
    out.append(",\"temporary\":");
    json::format_bool(out, sql_cell_i64(res, 0, 4) != 0);
    out.append(",\"expires_at_ms\":");
    if sql_cell_is_null(res, 0, 5) { out.append("null"); }
    else { format_int(out, sql_cell_i64(res, 0, 5)); }
    out.append(",\"source\":");
    json::format_string(out, sql_cell_bytes(res, 0, 6));
    out.append(",\"config\":");
    out.append(sql_cell_bytes(res, 0, 7));
    out.append(",\"assets\":");
    out.append(sql_cell_bytes(res, 0, 8));
    out.append(",\"server_modules\":");
    out.append(sql_cell_bytes(res, 0, 9));
    out.append(",\"asset_headers\":");
    if sql_cell_is_null(res, 0, 10) { out.append("null"); }
    else { json::format_string(out, sql_cell_bytes(res, 0, 10)); }
    out.append("}}");
    return 1;
}

fn ctrl_load_active_deployments(st: DdStorage&, res: SqlResult&) -> bool {
    var p = SqlParams {};
    sqlp_reset(p);
    return sql_query(st.control_db, "SELECT a.worker_name, d.deployment_id, d.source, d.config_json, d.assets_json, d.server_modules_json, d.asset_headers, d.temporary, d.expires_at_ms FROM active_deployments a LEFT JOIN deployments d ON a.deployment_id = d.deployment_id AND a.worker_name = d.worker_name", p, res);
}

// --- Deploy Token operations ---
fn ctrl_insert_token(
    st: DdStorage&,
    id: const u8[:],
    has_name: bool,
    name: const u8[:],
    token_hash: const u8[:],
    created_at_unix: i64,
    has_exp: bool,
    expires_at_unix: i64,
    has_max: bool,
    max_uses: i64,
    caps_json: const u8[:],
) -> i64 {
    var p = SqlParams {};
    sqlp_reset(p);
    sqlp_text(p, id);
    if has_name { sqlp_text(p, name); } else { sqlp_null(p); }
    sqlp_text(p, token_hash);
    sqlp_i64(p, created_at_unix);
    if has_exp { sqlp_i64(p, expires_at_unix); } else { sqlp_null(p); }
    if has_max { sqlp_i64(p, max_uses); } else { sqlp_null(p); }
    sqlp_text(p, caps_json);
    return dd_db_exec(st.control_db, "INSERT INTO deploy_tokens (id, name, token_hash, created_at_unix, expires_at_unix, max_uses, uses, last_used_at_unix, capabilities_json) VALUES (?, ?, ?, ?, ?, ?, 0, NULL, ?)", sqlp_finish(p));
}

fn format_token_row_json(res: const SqlResult&, r: i64, out: u8[>..]&) {
    out.append("{\"id\":");
    json::format_string(out, sql_cell_bytes(res, r, 0));
    out.append(",\"name\":");
    if sql_cell_is_null(res, r, 1) { out.append("null"); }
    else { json::format_string(out, sql_cell_bytes(res, r, 1)); }
    out.append(",\"created_at_unix\":");
    format_int(out, sql_cell_i64(res, r, 2));
    out.append(",\"expires_at_unix\":");
    if sql_cell_is_null(res, r, 3) { out.append("null"); }
    else { format_int(out, sql_cell_i64(res, r, 3)); }
    out.append(",\"max_uses\":");
    if sql_cell_is_null(res, r, 4) { out.append("null"); }
    else { format_int(out, sql_cell_i64(res, r, 4)); }
    out.append(",\"uses\":");
    format_int(out, sql_cell_i64(res, r, 5));
    out.append(",\"last_used_at_unix\":");
    if sql_cell_is_null(res, r, 6) { out.append("null"); }
    else { format_int(out, sql_cell_i64(res, r, 6)); }
    out.append(",\"capabilities\":");
    out.append(sql_cell_bytes(res, r, 7));
    out.push('}');
}

fn ctrl_list_tokens_json(st: DdStorage&, out: u8[>..]&) -> bool {
    var p = SqlParams {};
    var res = SqlResult {};
    sqlp_reset(p);
    if !sql_query(st.control_db, "SELECT id, name, created_at_unix, expires_at_unix, max_uses, uses, last_used_at_unix, capabilities_json FROM deploy_tokens ORDER BY created_at_unix DESC", p, res) {
        return false;
    }
    out.append("{\"ok\":true,\"tokens\":[");
    for r in res.row_count {
        if r > 0 { out.push(','); }
        format_token_row_json(res, r, out);
    }
    out.append("]}");
    return true;
}

fn ctrl_get_token_json(st: DdStorage&, id: const u8[:], out: u8[>..]&) -> i64 {
    var p = SqlParams {};
    var res = SqlResult {};
    sqlp_reset(p);
    sqlp_text(p, id);
    if !sql_query(st.control_db, "SELECT id, name, created_at_unix, expires_at_unix, max_uses, uses, last_used_at_unix, capabilities_json FROM deploy_tokens WHERE id = ?", p, res) {
        return -1;
    }
    if res.row_count == 0 { return 0; }
    out.append("{\"ok\":true,\"token\":");
    format_token_row_json(res, 0, out);
    out.push('}');
    return 1;
}

fn ctrl_delete_token(st: DdStorage&, id: const u8[:]) -> i64 {
    var p = SqlParams {};
    sqlp_reset(p);
    sqlp_text(p, id);
    return dd_db_exec(st.control_db, "DELETE FROM deploy_tokens WHERE id = ?", sqlp_finish(p));
}

fn ctrl_find_token_by_hash(st: DdStorage&, hash: const u8[:], res: SqlResult&) -> bool {
    var p = SqlParams {};
    sqlp_reset(p);
    sqlp_text(p, hash);
    return sql_query(st.control_db, "SELECT id, expires_at_unix, max_uses, uses, capabilities_json FROM deploy_tokens WHERE token_hash = ?", p, res);
}

fn ctrl_consume_token(st: DdStorage&, id: const u8[:], now_s: i64) -> bool {
    var p = SqlParams {};
    sqlp_reset(p);
    sqlp_i64(p, now_s);
    sqlp_text(p, id);
    let n = dd_db_exec(st.control_db, "UPDATE deploy_tokens SET uses = uses + 1, last_used_at_unix = ? WHERE id = ? AND (max_uses IS NULL OR uses < max_uses)", sqlp_finish(p));
    return n > 0;
}

// --- Sharded KV operations (write-last monotonic versions) ---
fn state_kv_get(st: DdStorage&, worker: const u8[:], binding: const u8[:], key: const u8[:], val_out: u8[>..]&, enc_out: u8[>..]&) -> i64 {
    let idx = state_shard_index(worker, binding, key);
    let db = ensure_state_shard(st, idx);
    if db < 0 { return -1; }
    var p = SqlParams {};
    var res = SqlResult {};
    kv_params(p, worker, binding, key);
    if !sql_query(db, "SELECT value, encoding, deleted FROM worker_kv WHERE worker = ? AND binding = ? AND key = ?", p, res) {
        return -1;
    }
    if res.row_count == 0 { return 0; }
    if sql_cell_i64(res, 0, 2) != 0 { return 0; }
    val_out.append(sql_cell_bytes(res, 0, 0));
    enc_out.append(sql_cell_bytes(res, 0, 1));
    return 1;
}

// A group owns a single shard's write transaction. No worker resumes until
// finish succeeds or rolls the whole group back. The in-memory version may
// skip numbers on rollback, but a committed version is never reused.
struct KvGroup {
    shard: i64 = -1,
    db: i64 = -1,
    count: i64 = 0,
    failed: bool = false,
}

fn kv_group_begin(st: DdStorage&, shard: i64) -> KvGroup {
    g_kv_cache.writes[shard] += 1;
    let db = ensure_state_shard(st, shard);
    var p = SqlParams {};
    if db < 0 || dd_db_exec(db, "BEGIN IMMEDIATE", sqlp_finish(p)) < 0 {
        return KvGroup { shard: shard, failed: true };
    }
    return KvGroup { shard: shard, db: db };
}

// A batch reserves consecutive versions inside its write transaction.
// The final parameter counts backwards from that floor, ending at zero.
const KV_UPSERT_SQL: const u8[:] = "INSERT INTO worker_kv (worker, binding, key, value, encoding, deleted, version) VALUES (?, ?, ?, ?, ?, ?, (SELECT version FROM state_floor WHERE singleton = 1) - ?) ON CONFLICT(worker, binding, key) DO UPDATE SET value = excluded.value, encoding = excluded.encoding, deleted = excluded.deleted, version = excluded.version WHERE excluded.version > worker_kv.version";

fn kv_params(p: SqlParams&, worker: const u8[:], binding: const u8[:], key: const u8[:]) {
    sqlp_reset(p);
    sqlp_text(p, worker);
    sqlp_text(p, binding);
    sqlp_text(p, key);
}

fn kv_write_params(p: SqlParams&, val: const u8[:], enc: const u8[:], deleted: bool, remaining: i64) {
    sqlp_blob(p, val);
    sqlp_text(p, enc);
    sqlp_i64(p, if deleted { 1 } else { 0 });
    sqlp_i64(p, remaining);
}

fn sql_batch_add(batch: u8[>..]&, sql: const u8[:], p: SqlParams&) {
    put_bytes_u32(batch, sql);
    put_bytes_u32(batch, sqlp_finish(p));
}

const KV_RESERVE_SQL: const u8[:] = "UPDATE state_floor SET version = MAX(version, ?) + ? WHERE singleton = 1";

fn kv_batch_begin(batch: u8[>..]&, floor: i64, count: i64) {
    var p = SqlParams {};
    sqlp_i64(p, floor);
    sqlp_i64(p, count);
    sql_batch_add(batch, KV_RESERVE_SQL, p);
}

fn kv_batch_end(batch: u8[>..]&) {
    var p = SqlParams {};
    sql_batch_add(batch, "SELECT version FROM state_floor WHERE singleton = 1", p);
}

fn kv_group_write(st: DdStorage&, group: KvGroup&, worker: const u8[:], binding: const u8[:],
    key: const u8[:], val: const u8[:], enc: const u8[:], deleted: bool) {
    if group.failed { return; }
    // Service calls use the same KV reservation as scheduled writes.
    // The Memory floor update starts a different transaction in Goose SQLite.
    var p = SqlParams {};
    sqlp_i64(p, st.shard_versions[group.shard]);
    sqlp_i64(p, 1);
    if dd_db_exec(group.db, KV_RESERVE_SQL, sqlp_finish(p)) != 1 { group.failed = true; return; }
    kv_params(p, worker, binding, key);
    kv_write_params(p, val, enc, deleted, 0);
    let changed = dd_db_exec(group.db, KV_UPSERT_SQL, sqlp_finish(p));
    if changed != 1 { group.failed = true; return; }
    group.count += 1;
}

fn kv_group_finish(st: DdStorage&, group: KvGroup) -> bool {
    if group.db < 0 { return false; }
    var p = SqlParams {};
    // Read the reserved floor while the transaction still owns the shard.
    // An external writer may have advanced it beyond the cached hint.
    var res = SqlResult {};
    if group.failed || !sql_query(group.db, "SELECT version FROM state_floor WHERE singleton = 1", p, res) ||
        res.row_count != 1 || dd_db_exec(group.db, "COMMIT", sqlp_finish(p)) < 0 {
        let _r = dd_db_exec(group.db, "ROLLBACK", sqlp_finish(p));
        return false;
    }
    st.shard_versions[group.shard] = sql_cell_i64(res, 0, 0);
    st.committed_commands += group.count;
    if group.count > 1 { st.group_commits += 1; }
    return true;
}

fn state_kv_put(st: DdStorage&, worker: const u8[:], binding: const u8[:], key: const u8[:], val: const u8[:], enc: const u8[:]) -> bool {
    var group = kv_group_begin(st, state_shard_index(worker, binding, key));
    kv_group_write(st, group, worker, binding, key, val, enc, false);
    return kv_group_finish(st, group);
}

fn state_kv_delete(st: DdStorage&, worker: const u8[:], binding: const u8[:], key: const u8[:]) -> bool {
    var group = kv_group_begin(st, state_shard_index(worker, binding, key));
    kv_group_write(st, group, worker, binding, key, "", "json", true);
    return kv_group_finish(st, group);
}

struct ListRow {
    key: i64 = 0,
    val: i64 = 0,
    enc: i64 = 0,
    end: i64 = 0,
}

// Rows read from the shards, and each shard's place in its own.
root struct ListRows {
    bytes: u8[>..] = [],
    rows: ListRow[>..] = [],
    next: i64[32] = [0; 32],
    ends: i64[32] = [0; 32],
    more: bool[32] = [false; 32],
}

fn list_key(list: const ListRows&, row: i64) -> const u8[:] {
    return list.bytes[list.rows[row].key..list.rows[row].val];
}

fn cmp_bytes(a: const u8[:], b: const u8[:]) -> i64 {
    let n = if a.len < b.len { a.len } else { b.len };
    for i in n {
        if a[i] < b[i] { return -1; }
        if a[i] > b[i] { return 1; }
    }
    if a.len < b.len { return -1; }
    if a.len > b.len { return 1; }
    return 0;
}

// Whether JSON escapes none of these eight bytes: every byte is at least
// 0x20 and neither a quote nor a backslash. No sum leaves its byte.
fn json_plain_word(word: u64) -> bool {
    let low: u64 = 0x7f7f7f7f7f7f7f7f;
    let quote = word ^ 0x2222222222222222;
    let slash = word ^ 0x5c5c5c5c5c5c5c5c;
    let text = (word & low) + 0x6060606060606060 | word;
    return text & ((quote & low) + low | quote) & ((slash & low) + low | slash) & ~low == ~low;
}

// The same bytes as json::format_string, quicker for long values.
fn append_json_text(out: u8[>..]&, s: const u8[:]) {
    out.push('"');
    var at: i64 = 0;
    while at < s.len {
        let start = at;
        while at + 8 <= s.len && json_plain_word(get_i64_le(s, at) as! u64) { at += 8; }
        out.append(s[start..at]);
        let end = min(at + 8, s.len);
        json::format_escaped(out, s[at..end]);
        at = end;
    }
    out.push('"');
}

// Text goes as a JSON string. Base64 is only for values that are bytes.
fn append_kv_value_fields(out: u8[>..]&, value: const u8[:], encoding: const u8[:]) {
    out.append("\"val\":");
    if encoding == "bytes" || encoding == "arrayBuffer" {
        out.push('"');
        base64::encode(out, value);
        out.push('"');
    } else { append_json_text(out, value); }
    out.append(",\"enc\":");
    json::format_string(out, encoding);
}

// The standalone provider takes only the statements it knows. There is none
// for keys with their values, so it reads each value by its key.
fn kv_list_read(st: DdStorage&, list: ListRows&, db: i64, shard: i64, seek: bool, worker: const u8[:], binding: const u8[:], prefix: const u8[:], from: const u8[:], rows: i64) -> bool {
    var query: u8[>..] = [];
    query.append(if LOCAL_STORAGE { "SELECT key,value,encoding" } else { "SELECT key" });
    query.append(" FROM worker_kv WHERE worker=?1 AND binding=?2 AND deleted=0 AND key");
    query.append(if seek { ">?3" } else { ">=?3" });
    if prefix.len > 0 { query.append(" AND key<(?5||x'ff')"); }
    query.append(" ORDER BY key LIMIT ?4");
    var p = SqlParams {};
    var res = SqlResult {};
    sqlp_text(p, worker);
    sqlp_text(p, binding);
    sqlp_text(p, from);
    sqlp_i64(p, rows);
    if prefix.len > 0 { sqlp_text(p, prefix); }
    if !sql_query(db, query[..], p, res) { return false; }
    var val: u8[>..] = [];
    var enc: u8[>..] = [];
    list.next[shard] = list.rows.len;
    for r in res.row_count {
        var row = ListRow { key: list.bytes.len };
        list.bytes.append(sql_cell_bytes(res, r, 0));
        row.val = list.bytes.len;
        if LOCAL_STORAGE {
            list.bytes.append(sql_cell_bytes(res, r, 1));
            row.enc = list.bytes.len;
            list.bytes.append(sql_cell_bytes(res, r, 2));
        } else {
            val.clear();
            enc.clear();
            if state_kv_get(st, worker, binding, sql_cell_bytes(res, r, 0), val, enc) <= 0 { return false; }
            list.bytes.append(val[..]);
            row.enc = list.bytes.len;
            list.bytes.append(enc[..]);
        }
        row.end = list.bytes.len;
        list.rows.push(row);
    }
    list.ends[shard] = list.rows.len;
    list.more[shard] = res.row_count == rows;
    return true;
}

fn state_kv_list_json(st: DdStorage&, worker: const u8[:], binding: const u8[:], prefix: const u8[:], limit: i64, has_cursor: bool, cursor: const u8[:], out: u8[>..]&) -> bool {
    var lim = limit;
    if lim <= 0 || lim > 1000 { lim = 1000; }
    // BINARY compares UTF-8 bytes. FF sorts beyond every possible next
    // byte, including after U+10FFFF. An empty prefix has no upper bound.
    let seek = has_cursor && cmp_bytes(cursor, prefix) >= 0;
    if seek && !ascii_starts_with(cursor, prefix) { out.append("[]"); return true; }
    // Keys spread evenly over the shards, so each one is asked for about
    // twice its share. A shard that runs out is asked again.
    let share = min(lim, lim * 2 / STATE_SHARDS + 4);
    var list = ListRows {};
    for s in STATE_SHARDS {
        // Avoid creating empty shard files on disk during list if shard doesn't exist yet.
        if !st.memory_mode && st.shard_dbs[s] < 0 {
            var spath: u8[>..] = [];
            if st.data_dir.len > 0 { spath.append(st.data_dir[..]); spath.push('/'); }
            spath.append("state/shard-");
            if s < 10 { spath.push('0'); }
            format_int(spath, s);
            spath.append(".db");
            if !file_exists(spath[..]) { continue; }
        } else if st.memory_mode && st.shard_dbs[s] < 0 {
            continue;
        }
        let db = ensure_state_shard(st, s);
        if db < 0 { return false; }
        if !kv_list_read(st, list, db, s, seek, worker, binding, prefix, if seek { cursor } else { prefix }, share) { return false; }
    }
    var last: u8[>..] = [];
    out.push('[');
    for count in lim {
        var best: i64 = -1;
        for s in STATE_SHARDS {
            if list.next[s] == list.ends[s] {
                if !list.more[s] { continue; }
                last.clear();
                last.append(list_key(list, list.ends[s] - 1));
                if !kv_list_read(st, list, ensure_state_shard(st, s), s, true, worker, binding, prefix, last[..], share) { return false; }
                if list.next[s] == list.ends[s] { continue; }
            }
            if best < 0 || cmp_bytes(list_key(list, list.next[s]), list_key(list, list.next[best])) < 0 { best = s; }
        }
        if best < 0 { break; }
        let row = list.rows[list.next[best]];
        list.next[best] += 1;
        if count > 0 { out.push(','); }
        out.append("{\"key\":");
        json::format_string(out, list.bytes[row.key..row.val]);
        out.push(',');
        append_kv_value_fields(out, list.bytes[row.val..row.enc], list.bytes[row.enc..row.end]);
        out.push('}');
    }
    out.push(']');
    return true;
}

// Ordinary text stays on the direct byte path. Only non-text values and
// strings beginning with NUL need a type prefix on the guest interface.
fn kv_reply(val: const u8[:], enc: const u8[:], out: u8[>..]&) {
    if enc == "bytes" || enc == "arrayBuffer" {
        out.push(0); out.push(if enc == "bytes" { 'b' } else { 'a' });
        base64::encode(out, val);
        return;
    }
    if enc == "json" { out.push(0); out.push('j'); }
    else if val.len > 0 && val[0] == 0 { out.push(0); out.push('t'); }
    out.append(val);
}

fn kv_cache_hash(worker: const u8[:], binding: const u8[:], key: const u8[:]) -> i64 {
    var hash: i64 = 5381;
    for c in worker { hash = (hash * 33 + c) & 0xffffffffffff; }
    hash = (hash * 33 + 256) & 0xffffffffffff;
    for c in binding { hash = (hash * 33 + c) & 0xffffffffffff; }
    hash = (hash * 33 + 256) & 0xffffffffffff;
    for c in key { hash = (hash * 33 + c) & 0xffffffffffff; }
    return hash;
}

fn kv_cache_find(hash: i64, worker: const u8[:], binding: const u8[:], key: const u8[:]) -> i64 {
    if g_kv_cache.entries.len == 0 { return -1; }
    let index = (hash ^ (hash >> 17)) & (KV_CACHE_ENTRIES - 1);
    let entry = g_kv_cache.entries[index];
    if entry.hash != hash || entry.round != g_kv_cache.round ||
        entry.worker_len != worker.len || entry.binding_len != binding.len ||
        entry.split != worker.len + binding.len + key.len { return -1; }
    let name = g_kv_cache.bytes[entry.start..entry.start + entry.split];
    if name[..worker.len] != worker || name[worker.len..worker.len + binding.len] != binding ||
        name[worker.len + binding.len..] != key { return -1; }
    return index;
}

fn kv_cache_save(hash: i64, shard: i64, epoch: i64, worker: const u8[:], binding: const u8[:],
    key: const u8[:], reply: const u8[:]) {
    let split = worker.len + binding.len + key.len;
    let len = split + reply.len;
    if epoch < 0 || len > 65536 { return; }
    if g_kv_cache.entries.len == 0 { g_kv_cache.entries.resize(KV_CACHE_ENTRIES, KvCached {}); }
    if g_kv_cache.bytes.len + len > KV_CACHE_BYTES {
        g_kv_cache.bytes.clear();
        g_kv_cache.round += 1;
    }
    let start = g_kv_cache.bytes.len;
    g_kv_cache.bytes.append(worker);
    g_kv_cache.bytes.append(binding);
    g_kv_cache.bytes.append(key);
    g_kv_cache.bytes.append(reply);
    g_kv_cache.entries[(hash ^ (hash >> 17)) & (KV_CACHE_ENTRIES - 1)] = KvCached { hash: hash, round: g_kv_cache.round,
        start: start, split: split, len: len, worker_len: worker.len, binding_len: binding.len,
        shard: shard, epoch: epoch, writes: g_kv_cache.writes[shard] };
}

// Several point reads of one binding, with the keys separated by line feeds.
// The reply is a JSON array: the wire value, null for an absent key, or 1
// for a key the caller must read by itself. Shards with a batch in progress
// are read through their read-only handles.
fn state_kv_get_many(st: DdStorage&, busy: const bool[:], worker: const u8[:], binding: const u8[:], keys: const u8[:], out: u8[>..]&) -> bool {
    var p = SqlParams {};
    var res = SqlResult {};
    var wire: u8[>..] = [];
    out.push('[');
    var pos: i64 = 0;
    while pos <= keys.len {
        let start = pos;
        while pos < keys.len && keys[pos] != '\n' { pos += 1; }
        let key = keys[start..pos];
        pos += 1;
        if start > 0 { out.push(','); }
        let hash = kv_cache_hash(worker, binding, key);
        let found = kv_cache_find(hash, worker, binding, key);
        let shard = if found >= 0 { g_kv_cache.entries[found].shard } else { state_shard_index(worker, binding, key) };
        var db = ensure_state_shard(st, shard);
        // Taken before the row is read, so that a commit in between can
        // only make the saved reply look older than it is.
        let idle = !busy[shard];
        let epoch = if !LOCAL_STORAGE || db < 0 || st.memory_mode { -1 } else { sql_epoch(db, if idle { 1 } else { 0 }) };
        if found >= 0 && epoch >= 0 {
            let entry = g_kv_cache.entries[found];
            if entry.epoch == epoch && entry.writes == g_kv_cache.writes[shard] {
                out.append(g_kv_cache.bytes[entry.start + entry.split..entry.start + entry.len]);
                g_kv_cache.hits += 1;
                continue;
            }
        }
        var reader: i64 = -1;
        if db >= 0 && !idle {
            if !st.memory_mode { reader = borrow_reader(st, shard); }
            db = if reader >= 0 { reader_handle(reader) } else { -1 };
        }
        kv_params(p, worker, binding, key);
        let ok = db >= 0 && sql_query(db, "SELECT value, encoding FROM worker_kv WHERE worker = ? AND binding = ? AND key = ? AND deleted = 0", p, res) &&
            res.col_count == 2;
        if reader >= 0 { release_reader(reader); }
        if !ok || res.row_count > 1 { out.push('1'); continue; }
        let reply = out.len;
        if res.row_count == 0 { out.append("null"); }
        else {
            wire.clear();
            kv_reply(sql_cell_bytes(res, 0, 0), sql_cell_bytes(res, 0, 1), wire);
            append_json_text(out, wire[..]);
        }
        // A read beside a running batch may see the rows from before it.
        if idle { kv_cache_save(hash, shard, epoch, worker, binding, key, out[reply..]); }
    }
    out.push(']');
    return true;
}

// --- Keyed Memory operations (atomic transactions, read snapshots, idempotency, outbox) ---
fn state_mem_load_snapshot_json(st: DdStorage&, worker: const u8[:], binding: const u8[:], entity_key: const u8[:], out: u8[>..]&) -> bool {
    let idx = state_shard_index(worker, binding, entity_key);
    let db = ensure_state_shard(st, idx);
    if db < 0 { return false; }
    var p = SqlParams {};
    var res = SqlResult {};
    kv_params(p, worker, binding, entity_key);
    // The NULL key sorts first, even for an empty entity. Read both the
    // revision and values in one SQLite snapshot, as in memory_items.
    let query = "SELECT NULL AS item_key,COALESCE((SELECT max_version FROM memory_meta WHERE worker=?1 AND binding=?2 AND entity_key=?3),0),NULL UNION ALL SELECT item_key,value,encoding FROM memory_state WHERE worker=?1 AND binding=?2 AND entity_key=?3 AND deleted=0 ORDER BY item_key";
    if !sql_query(db, query, p, res) || res.row_count == 0 { return false; }
    let version = sql_cell_i64(res, 0, 1);
    if version < 0 { return false; }
    // Preserve all 64 bits when the JavaScript bridge echoes the revision.
    out.append("{\"version\":\"");
    format_int(out, version);
    out.append("\",\"items\":[");
    for r in 1..res.row_count {
        if r > 1 { out.push(','); }
        out.append("{\"k\":");
        json::format_string(out, sql_cell_bytes(res, r, 0));
        out.append(",\"v\":");
        json::format_string(out, sql_cell_bytes(res, r, 1));
        out.append(",\"e\":");
        json::format_string(out, sql_cell_bytes(res, r, 2));
        out.push('}');
    }
    out.append("]}");
    return true;
}

fn state_mem_get_command(st: DdStorage&, worker: const u8[:], binding: const u8[:], entity_key: const u8[:], idem_key: const u8[:], out_blob: u8[>..]&) -> i64 {
    let idx = state_shard_index(worker, binding, entity_key);
    let db = ensure_state_shard(st, idx);
    if db < 0 { return -1; }
    var p = SqlParams {};
    var res = SqlResult {};
    sqlp_reset(p);
    sqlp_text(p, worker);
    sqlp_text(p, binding);
    sqlp_text(p, entity_key);
    sqlp_text(p, idem_key);
    if !sql_query(db, "SELECT result_blob FROM memory_commands WHERE worker = ? AND binding = ? AND entity_key = ? AND idempotency_key = ?", p, res) {
        return -1;
    }
    if res.row_count == 0 { return 0; }
    out_blob.append(sql_cell_bytes(res, 0, 0));
    return 1;
}

// Commit a staged memory batch atomically inside a single `BEGIN IMMEDIATE ... COMMIT` transaction.
// `ops_json`: JSON array of `{"op":"put","k":"...","e":"..."}` or `{"op":"del","k":"..."}`.
// `values`: the encoded value of every put, in order, with 0x1e between them.
// `outbox_json`: JSON array of `{"kind":"...","payload":"..."}`.
// Returns: 1 = committed, 2 = replayed idempotency result, 0 = error, -1 = stale snapshot.
fn state_mem_commit(
    st: DdStorage&,
    worker: const u8[:],
    binding: const u8[:],
    entity_key: const u8[:],
    ops_json: const u8[:],
    values: const u8[:],
    has_idem: bool,
    idem_key: const u8[:],
    idem_result_blob: const u8[:],
    outbox_json: const u8[:],
    replay_out: u8[>..]&,
    expected: i64,
) -> i64 {
    var doc: json::Node[>..] = [];
    var dec: u8[>..] = [];
    let ops, err = json::parse(ops_json, doc, dec);
    if err.len > 0 || !ops { return 0; }
    var odoc: json::Node[>..] = [];
    var odec: u8[>..] = [];
    let outbox, oerr = json::parse(outbox_json, odoc, odec);
    if oerr.len > 0 || !outbox { return 0; }
    return state_mem_commit_nodes(st, worker, binding, entity_key, ops, values, has_idem,
        idem_key, idem_result_blob, outbox, false, replay_out, expected);
}

fn state_mem_commit_nodes(
    st: DdStorage&,
    worker: const u8[:],
    binding: const u8[:],
    entity_key: const u8[:],
    ops: const json::Node&,
    values: const u8[:],
    has_idem: bool,
    idem_key: const u8[:],
    idem_result_blob: const u8[:],
    outbox: const json::Node?,
    socket_effect: bool,
    replay_out: u8[>..]&,
    expected: i64,
) -> i64 {
    let idx = state_shard_index(worker, binding, entity_key);
    let db = ensure_state_shard(st, idx);
    if db < 0 { return 0; }

    if !json_is_arr(ops) || (outbox && !json_is_arr(outbox)) { return 0; }
    if !ops.first && !has_idem && !socket_effect && !(outbox && outbox.first) {
        let actual = memory_version(db, worker, binding, entity_key);
        if actual < 0 { return 0; }
        return if expected < 0 || actual == expected { 1 } else { -1 };
    }
    if !st.grouping_memory && dd_db_exec(db, "BEGIN IMMEDIATE", "") < 0 { return 0; }
    let floor = st.shard_versions[idx];
    let rc = apply_memory_nodes(st, worker, binding, entity_key, ops, values, has_idem, idem_key,
        idem_result_blob, outbox, replay_out, expected, idx, db);
    if !st.grouping_memory && (rc != 1 || dd_db_exec(db, "COMMIT", "") < 0) {
        let _ = dd_db_exec(db, "ROLLBACK", "");
        st.shard_versions[idx] = floor;
        return if rc == 1 { 0 } else { rc };
    }
    if rc == 1 { st.committed_commands += 1; }
    return rc;
}

// The caller owns the transaction or per-command savepoint.
fn apply_memory_nodes(
    st: DdStorage&,
    worker: const u8[:],
    binding: const u8[:],
    entity_key: const u8[:],
    ops: const json::Node&,
    values: const u8[:],
    has_idem: bool,
    idem_key: const u8[:],
    idem_result_blob: const u8[:],
    outbox: const json::Node?,
    replay_out: u8[>..]&,
    expected: i64,
    idx: i64,
    db: i64,
) -> i64 {
    var p = SqlParams {};
    var res = SqlResult {};
    // Check idempotency key inside the exclusive transaction.
    if has_idem && idem_key.len > 0 {
        sqlp_reset(p);
        sqlp_text(p, worker);
        sqlp_text(p, binding);
        sqlp_text(p, entity_key);
        sqlp_text(p, idem_key);
        if !sql_query(db, "SELECT result_blob FROM memory_commands WHERE worker = ? AND binding = ? AND entity_key = ? AND idempotency_key = ?", p, res) {
            return 0;
        }
        if res.row_count > 0 {
            replay_out.append(sql_cell_bytes(res, 0, 0));
            return 2;
        }
    }

    // The worker callback runs outside SQLite. Another process can write
    // during that interval even though dd serializes this entity locally.
    if expected >= 0 {
        let actual = memory_version(db, worker, binding, entity_key);
        if actual < 0 { return 0; }
        if actual != expected { return -1; }
    }

    let ver = shard_bump_floor(st, idx, db);
    if ver < 0 {
        return 0;
    }

    // Scriptw already parsed the mutations in the commit envelope.
    var rest = values;
    var cur .= ops.first;
    while cur {
        let op_n = json::member(cur, "op");
        let k_n = json::member(cur, "k");
        if op_n && k_n {
            let op_s, ok_op = json::as_string(op_n);
            let k_s, ok_k = json::as_string(k_n);
            if ok_op && ok_k {
                if op_s == "put" {
                    let e_n = json::member(cur, "e");
                    var e_s: u8[>..] = [];
                    // Every encoded value has at least one byte.
                    let value, others = memory_frame(rest);
                    rest = others;
                    if value.len == 0 { return 0; }
                    if e_n { let es, oke = json::as_string(e_n); if oke { e_s.append(es); } }
                    if e_s.len == 0 { e_s.append("v1"); }
                    sqlp_reset(p);
                    sqlp_text(p, worker);
                    sqlp_text(p, binding);
                    sqlp_text(p, entity_key);
                    sqlp_text(p, k_s);
                    sqlp_blob(p, value);
                    sqlp_text(p, e_s[..]);
                    sqlp_i64(p, ver);
                    if dd_db_exec(db, "INSERT INTO memory_state (worker, binding, entity_key, item_key, value, encoding, deleted, version) VALUES (?, ?, ?, ?, ?, ?, 0, ?) ON CONFLICT(worker, binding, entity_key, item_key) DO UPDATE SET value = excluded.value, encoding = excluded.encoding, deleted = 0, version = excluded.version", sqlp_finish(p)) < 0 {
                        return 0;
                    }
                } else if op_s == "del" {
                    sqlp_reset(p);
                    sqlp_text(p, worker);
                    sqlp_text(p, binding);
                    sqlp_text(p, entity_key);
                    sqlp_text(p, k_s);
                    if dd_db_exec(db, "DELETE FROM memory_state WHERE worker = ? AND binding = ? AND entity_key = ? AND item_key = ?", sqlp_finish(p)) < 0 {
                        return 0;
                    }
                }
            }
        }
        cur .= cur.next;
    }

    // Update memory_meta version floor.
    sqlp_reset(p);
    sqlp_text(p, worker);
    sqlp_text(p, binding);
    sqlp_text(p, entity_key);
    sqlp_i64(p, ver);
    if dd_db_exec(db, "INSERT INTO memory_meta (worker, binding, entity_key, max_version, owner_epoch) VALUES (?, ?, ?, ?, 1) ON CONFLICT(worker, binding, entity_key) DO UPDATE SET max_version = excluded.max_version", sqlp_finish(p)) < 0 {
        return 0;
    }

    // Store idempotency result atomically in the same transaction.
    if has_idem && idem_key.len > 0 {
        sqlp_reset(p);
        sqlp_text(p, worker);
        sqlp_text(p, binding);
        sqlp_text(p, entity_key);
        sqlp_text(p, idem_key);
        sqlp_blob(p, idem_result_blob);
        sqlp_i64(p, ver);
        if dd_db_exec(db, "INSERT INTO memory_commands (worker, binding, entity_key, idempotency_key, result_blob, revision) VALUES (?, ?, ?, ?, ?, ?)", sqlp_finish(p)) < 0 {
            return 0;
        }
    }

    // The entity revision and ordinal uniquely identify an effect. A replay
    // returns above before allocating a revision or publishing any effects.
    if outbox {
        if !json_is_arr(outbox) { return 0; }
        var effect .= outbox.first;
        var ordinal: i64 = 0;
        while effect {
            let kind = json::member(effect, "kind");
            let payload = json::member(effect, "payload");
            if !kind || !payload { return 0; }
            let name, named = json::as_string(kind);
            let blob, encoded = json::as_string(payload);
            if !named || ascii_trim(name).len == 0 || !encoded { return 0; }
            var id: u8[>..] = [];
            format_int(id, ver);
            id.push(':');
            format_int(id, ordinal);
            sqlp_reset(p);
            sqlp_text(p, worker);
            sqlp_text(p, binding);
            sqlp_text(p, entity_key);
            sqlp_text(p, id[..]);
            sqlp_i64(p, ver);
            sqlp_i64(p, ordinal);
            sqlp_text(p, name);
            sqlp_blob(p, blob);
            sqlp_i64(p, now_unix_ms());
            if dd_db_exec(db, "INSERT INTO memory_outbox (worker, binding, entity_key, effect_id, revision, ordinal, kind, payload_blob, status, attempt_count, next_attempt_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', 0, ?)", sqlp_finish(p)) < 0 {
                return 0;
            }
            ordinal += 1;
            effect .= effect.next;
        }
    }

    return 1;
}

// --- Cache store operations ---
fn cache_get_json(st: DdStorage&, ns: const u8[:], key: const u8[:], out: u8[>..]&) -> i64 {
    let now_ms = now_unix_ms();
    var p = SqlParams {};
    var res = SqlResult {};
    sqlp_reset(p);
    sqlp_text(p, ns);
    sqlp_text(p, key);
    if !sql_query(st.cache_db, "SELECT status, headers_json, body, vary, expires_at_ms FROM cache_entries WHERE namespace = ? AND cache_key = ?", p, res) {
        return -1;
    }
    if res.row_count == 0 { return 0; }
    if !sql_cell_is_null(res, 0, 4) {
        let exp = sql_cell_i64(res, 0, 4);
        if exp <= now_ms {
            sqlp_reset(p);
            sqlp_text(p, ns);
            sqlp_text(p, key);
            let _d = dd_db_exec(st.cache_db, "DELETE FROM cache_entries WHERE namespace = ? AND cache_key = ?", sqlp_finish(p));
            return 0;
        }
    }
    var b64: u8[>..] = [];
    base64::encode(b64, sql_cell_bytes(res, 0, 2));
    out.append("{\"status\":");
    format_int(out, sql_cell_i64(res, 0, 0));
    out.append(",\"headers\":");
    out.append(sql_cell_bytes(res, 0, 1));
    out.append(",\"body_b64\":");
    json::format_string(out, b64[..]);
    out.append(",\"vary\":");
    json::format_string(out, sql_cell_bytes(res, 0, 3));
    out.push('}');
    return 1;
}

fn cache_put(st: DdStorage&, ns: const u8[:], key: const u8[:], status: i64, headers_json: const u8[:], body: const u8[:], vary: const u8[:], expires_at_ms: i64) -> bool {
    let now_ms = now_unix_ms();
    var p = SqlParams {};
    sqlp_reset(p);
    sqlp_text(p, ns);
    sqlp_text(p, key);
    sqlp_i64(p, status);
    sqlp_text(p, headers_json);
    sqlp_blob(p, body);
    sqlp_text(p, vary);
    if expires_at_ms > 0 { sqlp_i64(p, expires_at_ms); } else { sqlp_null(p); }
    sqlp_i64(p, now_ms);
    return dd_db_exec(st.cache_db, "INSERT INTO cache_entries (namespace, cache_key, status, headers_json, body, vary, expires_at_ms, updated_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(namespace, cache_key) DO UPDATE SET status = excluded.status, headers_json = excluded.headers_json, body = excluded.body, vary = excluded.vary, expires_at_ms = excluded.expires_at_ms, updated_at_ms = excluded.updated_at_ms", sqlp_finish(p)) >= 0;
}

fn cache_delete(st: DdStorage&, ns: const u8[:], key: const u8[:]) -> bool {
    var p = SqlParams {};
    sqlp_reset(p);
    sqlp_text(p, ns);
    sqlp_text(p, key);
    let n = dd_db_exec(st.cache_db, "DELETE FROM cache_entries WHERE namespace = ? AND cache_key = ?", sqlp_finish(p));
    return n > 0;
}

fn storage_checkpoint_json(st: DdStorage&, out: u8[>..]&) -> bool {
    let ctrl_ok = st.control_db >= 0 && dd_db_checkpoint(st.control_db) == 0;
    let cache_ok = st.cache_db >= 0 && dd_db_checkpoint(st.cache_db) == 0;
    var shards: i64 = 0;
    var all_shards_ok = true;
    for i in STATE_SHARDS {
        if st.shard_dbs[i] >= 0 {
            shards += 1;
            if dd_db_checkpoint(st.shard_dbs[i]) != 0 { all_shards_ok = false; }
        }
    }
    if !ctrl_ok || !cache_ok || !all_shards_ok { return false; }
    out.append("{\"ok\":true,\"checkpoint\":{\"state_shards\":");
    format_int(out, shards);
    out.append(",\"cache\":");
    json::format_bool(out, cache_ok);
    out.append(",\"control\":");
    json::format_bool(out, ctrl_ok);
    out.append("}}");
    return true;
}

fn storage_close(st: DdStorage&) {
    db_drain_workers();
    if st.control_db >= 0 { dd_db_close(st.control_db); st.control_db = -1; }
    if st.cache_db >= 0 { dd_db_close(st.cache_db); st.cache_db = -1; }
    for i in STATE_SHARDS {
        if st.shard_dbs[i] >= 0 {
            dd_db_close(st.shard_dbs[i]);
            st.shard_dbs[i] = -1;
        }
    }
}


// Scriptw keeps the snapshot version in Goose between calls.
fn memory_version(db: i64, worker: const u8[:], binding: const u8[:], entity: const u8[:]) -> i64 {
    var p = SqlParams {};
    kv_params(p, worker, binding, entity);
    var rows = SqlResult {};
    if !sql_query(db, "SELECT max_version FROM memory_meta WHERE worker = ? AND binding = ? AND entity_key = ?", p, rows) { return -1; }
    return if rows.row_count == 0 { 0 } else { sql_cell_i64(rows, 0, 0) };
}

const MEMORY_VALUE_END: u8 = 0x1e;

// Split at the first separator. A commit has its JSON first and then the
// value of every put, in order.
fn memory_frame(data: const u8[:]) -> const u8[:], const u8[:] {
    for c, i in data {
        if c == MEMORY_VALUE_END { return data[..i], data[i+1..]; }
    }
    return data, "";
}

// Keep small entities on the one-query path. Bound the initial values
// before copying out of SQLite. The fifth row only signals more keys.
fn memory_items(db: i64, worker: const u8[:], binding: const u8[:], entity: const u8[:],
    kind: u8, key: const u8[:], expected: i64&, reply: u8[>..]&) -> bool {
    var p = SqlParams {};
    kv_params(p, worker, binding, entity);
    var rows = SqlResult {};
    let lookup = kind == 'g' || kind == 'l';
    if lookup {
        if expected < 0 { return false; }
        sqlp_text(p, key);
        // SQLite BINARY order. No UTF-8 suffix starts with FF.
        let query = if kind == 'g' {
            "SELECT item_key,value FROM memory_state WHERE worker=? AND binding=? AND entity_key=? AND deleted=0 AND item_key=?"
        } else {
            "SELECT item_key,value FROM memory_state WHERE worker=? AND binding=? AND entity_key=? AND deleted=0 AND item_key>=?4 AND item_key<(?4||x'ff') ORDER BY item_key"
        };
        if !sql_query(db, query, p, rows) { return false; }
        // Reject a mixed revision, including changes by another process.
        if memory_version(db, worker, binding, entity) != expected { return false; }
    } else {
        // The NULL key sorts first, even for an empty entity. Observe its
        // revision and the page in one SQLite statement and one snapshot.
        let query = "SELECT NULL AS item_key,COALESCE((SELECT max_version FROM memory_meta WHERE worker=?1 AND binding=?2 AND entity_key=?3),0) UNION ALL SELECT item_key,CASE WHEN length(value)<=4096 THEN value END FROM memory_state WHERE worker=?1 AND binding=?2 AND entity_key=?3 AND deleted=0 ORDER BY item_key LIMIT 6";
        if !sql_query(db, query, p, rows) || rows.row_count == 0 { return false; }
        expected = sql_cell_i64(rows, 0, 1);
        if expected < 0 { return false; }
    }
    // Values go before the JSON that names them, each followed by a byte
    // that JSON text never contains. They are JSON already, so quoting
    // them again would make both sides handle every character twice.
    var partial = false;
    var names: u8[>..] = [];
    for r in rows.row_count {
        if !lookup && r == 0 { continue; }
        if !lookup && (r == 5 || sql_cell_is_null(rows, r, 1)) { partial = true; continue; }
        if names.len > 0 { names.push(','); }
        json::format_string(names, sql_cell_bytes(rows, r, 0));
        reply.append(sql_cell_bytes(rows, r, 1));
        reply.push(MEMORY_VALUE_END);
    }
    reply.append("{\"keys\":[");
    reply.append(names);
    reply.push(']');
    if partial {
        reply.append(",\"partial\":true");
    }
    reply.push('}');
    if kind == 'r' && !partial { expected = -1; }
    return true;
}

// Open a snapshot at a specific key. Both subqueries share a SQLite
// snapshot, including when the row or the entity does not yet exist.
fn memory_point(db: i64, read_only: bool, worker: const u8[:], binding: const u8[:], entity: const u8[:],
    key: const u8[:], expected: i64&, reply: u8[>..]&) -> bool {
    var p = SqlParams {};
    kv_params(p, worker, binding, entity);
    sqlp_text(p, key);
    var rows = SqlResult {};
    let query = "SELECT COALESCE((SELECT max_version FROM memory_meta WHERE worker=?1 AND binding=?2 AND entity_key=?3),0),(SELECT value FROM memory_state WHERE worker=?1 AND binding=?2 AND entity_key=?3 AND item_key=?4 AND deleted=0)";
    if !sql_query(db, query, p, rows) || rows.row_count != 1 { return false; }
    expected = sql_cell_i64(rows, 0, 0);
    if expected < 0 { return false; }
    // Read-only callers need only the persisted codec bytes. The encoding
    // of every value (including the empty string) is nonempty.
    if read_only {
        if !sql_cell_is_null(rows, 0, 1) { reply.append(sql_cell_bytes(rows, 0, 1)); }
        return true;
    }
    update_snapshot(key,sql_cell_bytes(rows,0,1),reply);
    return true;
}

fn update_snapshot(key: const u8[:], value: const u8[:], reply: u8[>..]&) {
    if value.len > 0 {
        reply.append(value);
        reply.push(MEMORY_VALUE_END);
    }
    reply.append("{\"partial\":true,\"keys\":[");
    if value.len > 0 { json::format_string(reply,key); }
    reply.append("]}");
}

// Only an ordinary single-key update can lend its value to another
// callback. Replays, socket actions and emitted effects stay serialized.
fn staged_point(root: const json::Node&, values: const u8[:], key: u8[>..]&, value: u8[>..]&) -> bool {
    let ops = json::member(root,"ops");
    let actions = json::member(root,"actions");
    let outbox = json::member(root,"outbox");
    let idem = json::member(root,"idem_key");
    if !ops || !actions || actions.first ||
       !outbox || outbox.first || !idem { return false; }
    let id, valid = json::as_string(idem);
    if !valid || id.len > 0 { return false; }
    let item = ops.first;
    if !item || item.next { return false; }
    let kind = json::member(item,"op");
    let k = json::member(item,"k");
    if !kind || !k { return false; }
    let name, ok = json::as_string(k);
    let operation, good = json::as_string(kind);
    if !ok || !good { return false; }
    key.append(name);
    if operation == "del" { return true; }
    if operation != "put" || values.len == 0 { return false; }
    value.append(values);
    return true;
}

// The synchronous service lane and scheduled fetches use the same protocol.
// p = read at key, u = begin update at key.
// r = read, b = begin with an optional idempotency key, c = commit,
// v = validate and release an observation, a = abort.
// A partial snapshot may request g + key or l + prefix under its lease.
fn memory_step(st: DdStorage&, worker: const u8[:], binding: const u8[:], entity: const u8[:],
    request: const u8[:], expected: i64&, reply: u8[>..]&) -> bool {
    if request.len == 0 { return false; }
    let kind = request[0];
    let payload = request[1..];
    if kind == 'a' { expected = -1; return true; }
    if kind == 'c' {
        let version = expected;
        expected = -1;
        if version < 0 { return false; }
        var doc: json::Node[>..] = [];
        var dec: u8[>..] = [];
        let command, values = memory_frame(payload);
        let root, err = json::parse(command, doc, dec);
        if err.len > 0 || !root { return false; }
        let ops = json::member(root, "ops");
        guard ops else { return false; }
        if !json_is_arr(ops) { return false; }
        let key = json::member(root, "idem_key");
        guard key else { return false; }
        let result = json::member(root, "idem_result");
        guard result else { return false; }
        let k, ok = json::as_string(key);
        let v, valid = json::as_string(result);
        if !ok || !valid { return false; }
        var replay: u8[>..] = [];
        let actions = json::member(root, "actions");
        let socket_effect = actions && actions.first;
        let rc = state_mem_commit_nodes(st, worker, binding, entity, ops, values, k.len > 0, k, v, json::member(root, "outbox"), socket_effect, replay, version);
        // A version mismatch is reported before any mutation. Preserve it
        // across the guest boundary without classifying IO errors as retries.
        if rc == -1 { reply.append("{\"conflict\":true}"); return true; }
        if rc == 0 { return false; }
        if rc == 2 { memory_replay(reply, replay[..]); return true; }
        // A trigger may transform or suppress a write. Only confirm a
        // predicted value if SQLite actually stored it at this revision.
        if st.verify_point && payload.len <= 16384 {
            var point: u8[>..] = [];
            var predicted: u8[>..] = [];
            if staged_point(root,values,point,predicted) {
                let idx = state_shard_index(worker,binding,entity);
                var actual: u8[>..] = [];
                var revision: i64 = -1;
                if memory_point(st.shard_dbs[idx],true,worker,binding,entity,point[..],revision,actual) &&
                    revision == st.shard_versions[idx] && actual[..] == predicted[..] {
                    st.verified_revision = revision;
                }
            }
        }
        // Only a freshly committed transaction can publish socket actions.
        if actions && actions.first { json_serialize_node(actions, reply); }
        else { reply.append("{}"); }
        return true;
    }
    let db = ensure_state_shard(st, state_shard_index(worker, binding, entity));
    if db < 0 { return false; }
    if kind == 'v' {
        let version = expected;
        expected = -1;
        return version >= 0 && memory_version(db, worker, binding, entity) == version;
    }
    if kind == 'g' || kind == 'l' {
        return memory_items(db, worker, binding, entity, kind, payload, expected, reply);
    }
    if expected >= 0 { return false; }
    if kind == 'p' || kind == 'u' {
        return memory_point(db, kind == 'p', worker, binding, entity, payload, expected, reply);
    }
    if kind != 'r' && kind != 'b' { return false; }
    if kind == 'b' && payload.len > 0 {
        var replay: u8[>..] = [];
        let rc = state_mem_get_command(st, worker, binding, entity, payload, replay);
        if rc < 0 { return false; }
        if rc > 0 { memory_replay(reply, replay[..]); return true; }
    }
    if !memory_items(db, worker, binding, entity, kind, "", expected, reply) {
        expected = -1;
        return false;
    }
    return true;
}

fn memory_replay(reply: u8[>..]&, data: const u8[:]) {
    reply.append("{\"replay\":");
    json::format_string(reply, data);
    reply.push('}');
}

struct SqlJob {
    db: i64, token: i64, write: bool,
    reader_shard: i64 = -1, group_count: i64 = 0, memory: bool = false, floor: i64 = 0, expected: i64 = -1,
    name_len: i64 = 0, binding_len: i64 = 0, key_end: i64 = 0, batch: u8[>..],
}
struct MemoryResult {
    expected: i64 = -1, floor: i64 = 0, committed: i64 = 0,
    revisions: i64[128] = [-1; 128],
}
struct SqlDone { token: i64, memory: MemoryResult, data: u8[>..] }

// Only adjacent commits with a reserved entity enter this envelope.
fn add_memory_commit(batch: u8[>..]&, worker: const u8[:], args: const u8[:],
    binding_len: i64, key_end: i64, expected: i64) {
    put_u32_le(batch,worker.len as! u32);
    put_u32_le(batch,binding_len as! u32);
    put_u32_le(batch,key_end as! u32);
    put_u32_le(batch,args.len as! u32);
    put_i64_le(batch,expected);
    batch.append(worker);
    batch.append(args);
}

// A stale version or a rejected mutation fails only that caller. Failure
// of the enclosing transaction discards every result, including actions.
fn apply_memory_group(job: const SqlJob&, result: MemoryResult&, rows: u8[>..]&) -> bool {
    if job.group_count > result.revisions.len { return false; }
    var st = DdStorage { grouping_memory: true, verify_point: true, .. };
    st.shard_dbs[job.token] = job.db;
    st.shard_versions[job.token] = job.floor;
    var off: i64 = 0;
    for pos in job.group_count {
        let n = get_u32_le(job.batch,off) as i64;
        let binding = get_u32_le(job.batch,off+4) as i64;
        let key = get_u32_le(job.batch,off+8) as i64;
        let len = get_u32_le(job.batch,off+12) as i64;
        var expected = get_i64_le(job.batch,off+16);
        off += 24;
        let worker = job.batch[off..off+n];
        off += n;
        let args = job.batch[off..off+len];
        off += len;
        // Negative references resolve only to earlier verified commands
        // in this transaction. Never bypass the entity revision check.
        if expected < -1 {
            let parent = -2 - expected;
            if parent < 0 || parent >= pos { return false; }
            expected = result.revisions[parent];
            if expected < 0 { put_u32_le(rows,0xffffffff); continue; }
        }
        st.verified_revision = -1;
        let floor = st.shard_versions[job.token];
        var reply: u8[>..] = [];
        if dd_db_exec(job.db,"SAVEPOINT dd_item","") < 0 { return false; }
        if memory_step(st,worker,args[..binding],args[binding..key],args[key..],expected,reply) {
            result.revisions[pos] = st.verified_revision;
            put_u32_le(rows,reply.len as! u32);
            rows.append(reply);
        } else {
            if dd_db_exec(job.db,"ROLLBACK TO dd_item","") < 0 { return false; }
            st.shard_versions[job.token] = floor;
            put_u32_le(rows,0xffffffff);
        }
        if dd_db_exec(job.db,"RELEASE dd_item","") < 0 { return false; }
    }
    result.floor = st.shard_versions[job.token];
    result.committed = st.committed_commands;
    return true;
}

// Borrow this shard exclusively for one operation. Only the event loop
// publishes its new floor after the commit.
fn run_memory(job: const SqlJob&, memory: MemoryResult&, rows: u8[>..]&) -> bool {
    var st = DdStorage { verify_point: true, .. };
    st.shard_dbs[job.token] = job.db;
    st.shard_versions[job.token] = job.floor;
    memory.expected = job.expected;
    let data = job.batch[job.name_len..];
    let ok = memory_step(st, job.batch[..job.name_len], data[..job.binding_len],
        data[job.binding_len..job.key_end], data[job.key_end..], memory.expected, rows);
    memory.floor = st.shard_versions[job.token];
    memory.committed = st.committed_commands;
    memory.revisions[0] = st.verified_revision;
    return ok;
}

// Lists read any number of rows, so they keep a SQL thread.
fn memory_lookup(request: const u8[:]) -> bool {
    return request.len > 0 && (request[0] == 'p' || request[0] == 'u' || request[0] == 'g' ||
        request[0] == 'v' || request[0] == 'r' || request[0] == 'b');
}

// A shard remains busy until its completion is consumed by the event loop.
// All operations in a write job are acknowledged together after COMMIT.
thread_fn sql_worker() {
    loop {
        let job = qget<SqlJob>();
        if job.db == 0 { return; }
        if job.token >= STATE_SHARDS {
            run_reader(job);
            continue;
        }
        var rows: u8[>..] = [];
        var ok = false;
        var memory = MemoryResult {};
        if job.memory {
            ok = run_memory(job, memory, rows);
        } else if !job.write || dd_db_exec(job.db, "BEGIN IMMEDIATE", "") >= 0 {
            if job.group_count > 1 { ok = apply_memory_group(job,memory,rows); }
            else { ok = db_batch(job.db, job.write, job.batch[..], rows); }
            if job.write {
                if ok { ok = dd_db_exec(job.db, "COMMIT", "") >= 0; }
                if !ok { let _ = dd_db_exec(job.db, "ROLLBACK", ""); }
            }
        }
        if !ok { rows.clear(); }
        let token = if ok { job.token } else { -2 - job.token };
        assert(qput(SqlDone { token, memory, copy(rows) }));
        dd_notify();
    }
}

var db_threads: i64[>..] = [];

// Each open shard has an exclusive writer connection. Give every busy
// shard a worker even if other writers are stalled in fsync. Threads
// grow only with concurrency, and are reused when ownership changes.
const EXTRA_READERS: i64 = 8;
var sql_outstanding: i64 = 0;
var reader_count: i64 = 0;
var reader_dbs: i64[64] = [-1; 64];
var reader_busy: bool[64] = [false; 64];

fn start_sql_workers() {
    if db_threads.len == 0 {
        qlimit<SqlJob>(STATE_SHARDS + EXTRA_READERS);
        qlimit<SqlDone>(STATE_SHARDS + EXTRA_READERS);
    }
    if sql_outstanding == db_threads.len { db_threads.push(thread_spawn(sql_worker)); }
}

fn enqueue_sql(job: SqlJob) -> bool {
    start_sql_workers();
    if !qput(job) { return false; }
    sql_outstanding += 1;
    return true;
}

fn borrow_reader(st: const DdStorage&, shard: i64) -> i64 {
    if reader_count >= EXTRA_READERS { return -1; }
    for i in 2 {
        let id = shard * 2 + i;
        if reader_busy[id] { continue; }
        if reader_dbs[id] < 0 {
            var path: u8[>..] = [];
            shard_file(st,shard,path);
            let handle = sql_open(path[..]);
            if handle <= 0 { return -1; }
            if dd_db_exec(handle,"PRAGMA query_only=ON","") < 0 {
                dd_db_close(handle);
                return -1;
            }
            reader_dbs[id] = handle;
        }
        reader_count += 1;
        reader_busy[id] = true;
        return id;
    }
    return -1;
}

fn reader_handle(id: i64) -> i64 { return reader_dbs[id]; }

fn release_reader(id: i64) {
    reader_busy[id] = false;
    reader_count -= 1;
}

fn submit_reader(reader: i64, slot: i64, shard: i64, expected: i64, name_len: i64,
    binding: i64, end: i64, data: const u8[:]) -> bool {
    var msg = SqlJob { db: reader_dbs[reader], token: STATE_SHARDS + slot, write: false,
        reader_shard: shard, expected: expected, name_len: name_len, binding_len: binding, key_end: end, batch: [], .. };
    msg.batch.append(data);
    return enqueue_sql(copy(msg));
}

fn run_reader(job: const SqlJob&) {
    var st = DdStorage {};
    st.shard_dbs[job.reader_shard] = job.db;
    var rows: u8[>..] = [];
    var memory = MemoryResult { expected: job.expected, .. };
    let args = job.batch[job.name_len..];
    let ok = memory_step(st,job.batch[..job.name_len],args[..job.binding_len],
        args[job.binding_len..job.key_end],args[job.key_end..],memory.expected,rows);
    let token = if ok { job.token } else { -2 - job.token };
    assert(qput(SqlDone { token, memory, copy(rows) }));
    dd_notify();
}

fn dd_db_submit(db: i64, token: i64, write: i64, batch: const u8[:]) -> i64 {
    var owned: u8[>..] = [];
    owned.append(batch);
    return if enqueue_sql(SqlJob { db: db, token: token, write: write != 0, batch: copy(owned), .. }) { 0 } else { -1 };
}

fn dd_db_poll(out: u8[>..]&, memory: MemoryResult&) -> i64 {
    let done, ok = qpoll<SqlDone>();
    if !ok { return -1; }
    sql_outstanding -= 1;
    memory = done.memory;
    out.append(done.data);
    return done.token;
}

fn db_drain_workers() {
    if spare_thread >= 0 { thread_wait(spare_thread); spare_thread = -1; }
    for _ in db_threads { assert(qput(SqlJob { db: 0, token: 0, write: false, batch: [], .. })); }
    for tid in db_threads { thread_wait(tid); }
    db_threads.clear();
    for db, i in reader_dbs {
        if db >= 0 { dd_db_close(db); reader_dbs[i] = -1; }
    }
}
