// Reuse deterministic Scriptw results for byte-identical public requests.
// Check the local committed version and SQLite's connection-specific
// change counter. Only consult the connection while its shard is idle.
import dd_storage;
import sqlite.host;
import std;
import os;
import dd_common;
import dd_conn;
import dd_http;
import dd_worker;

const MEMO_COUNT: i64 = 64;
const MEMO_INPUT: i64 = 4096;
const MEMO_OUTPUT: i64 = 16384;

struct MemoEntry {
    worker: i64 = -1,
    generation: i64 = -1,
    shard: i64 = -1,
    version: i64 = -1,
    external_version: i64 = -1,
    size: i64 = 0,
    op: i64 = 0,
    guest_len: i64 = 0,
    command_len: i64 = 0,
    binding_len: i64 = 0,
    key_end: i64 = 0,
}

// Shared, immutable wire snapshots. Keep the revision and the full
// authorized request beside each value. Socket lists are added on delivery.
const SNAPSHOT_WAYS: i64 = 8;
struct MemoryPoint {
    point_id: i64 = 0,
    worker: i64 = -1,
    binding_len: i64 = 0,
    entity_end: i64 = 0,
    query_len: i64 = 0,
    revision: i64 = -1,
    external_version: i64 = -1,
    floor: i64 = -1,
}

struct HotRow {
    generation: i64 = 0,
    missing: bool = false,
    worker: i64 = -1,
    version: i64 = -1,
    external_version: i64 = -1,
    binding_len: i64 = 0,
    key_end: i64 = 0,
}

root struct MemoTable {
    rows: HotRow[>..] = [],
    points: MemoryPoint[>..] = [],
    point_hits: i64 = 0,
    entries: MemoEntry[>..] = [],
    enabled: bool = true,
    hits: i64 = 0,
    recent: u32[256] = [0; 256],
}

var g_memo = MemoTable {};
var g_results = ConnPool {};

fn memo_init() {
    var tmp: u8[>..] = [];
    if env("DD_SCRIPTW_MEMO", tmp) && tmp[..] == "0" { g_memo.enabled = false; return; }
    for _ in STATE_SHARDS {
        g_memo.rows.push(HotRow {});
        for _ in SNAPSHOT_WAYS { g_memo.points.push(MemoryPoint {}); }
    }
    for _ in MEMO_COUNT { g_memo.entries.push(MemoEntry {}); }
    for _ in (MEMO_COUNT + (1 + SNAPSHOT_WAYS) * STATE_SHARDS) {
        let _slot = pool_alloc_slot(g_results, 512);
    }
}

fn memo_version(shard: i64) -> i64 {
    let db = g_storage.shard_dbs[shard];
    if db < 0 { return -1; }
    if g_storage.memory_mode { return 0; }
    let observer = sql_observer(db);
    return if observer < 0 { -1 } else { sql_version(observer) };
}

// A different HTTP input still executes JavaScript. If the worker asks
// for the same row, avoid a second trip through the blocking task pool.
fn memo_row(slot: i64, job: FetchJob&, binding: const u8[:], key: const u8[:]) -> bool {
    if !g_memo.enabled { return false; }
    let row = g_memo.rows[job.shard];
    if row.worker != job.worker || row.version != g_storage.shard_versions[job.shard] ||
        g_fetch.busy[job.shard] || next_waiter(job.shard) >= 0 { return false; }
    // A process lane already matched the full binding and key in its own
    // arena. The scheduler's most recent row may be another key on this shard.
    let reuse = job.offered_id > 0 && job.offered_id == row.generation;
    if !reuse && (row.binding_len != binding.len || row.key_end != binding.len + key.len) { return false; }
    job.external_version = memo_version(job.shard);
    if row.external_version != job.external_version { return false; }
    let bytes = pool_slot_slice(g_results, MEMO_COUNT + job.shard);
    if !reuse && (bytes[..row.binding_len] != binding || bytes[row.binding_len..row.key_end] != key) { return false; }
    job.read_version = row.version;
    g_fetch.jobs[slot] = job;
    // A generation can cover several keys. A lane offering a validated
    // value still owns that value even when our last lookup was a miss.
    if reuse { submit_kv_read(slot, "", row.generation, true); }
    else if row.missing {
        g_fetch.jobs[slot].can_memoize = false;
        g_fetch.jobs[slot].missing = true;
        submit_fetch(slot, 0, "", -2);
    }
    else { submit_kv_read(slot, bytes[row.key_end..], row.generation, false); }
    return true;
}

fn memo_save_row(job: FetchJob, data: const u8[:], value: const u8[:], missing: bool) -> i64 {
    if !g_memo.enabled || job.external_version < 0 || data.len + value.len > MEMO_OUTPUT { return 0; }
    // Keep an opaque generation only while the same worker, local floor and
    // SQLite observation apply. No observer or database ID leaves this process.
    let old = g_memo.rows[job.shard];
    let version = g_storage.shard_versions[job.shard];
    let generation = if old.worker == job.worker && old.version == version &&
        old.external_version == job.external_version { old.generation } else { job.order };
    let i = MEMO_COUNT + job.shard;
    pool_slot_consume(g_results, i, g_results.slots[i].len);
    pool_slot_append(g_results, i, data);
    pool_slot_append(g_results, i, value);
    g_memo.rows[job.shard] = HotRow { generation: generation, missing: missing, worker: job.worker, version: version,
        external_version: job.external_version, binding_len: job.binding_len, key_end: job.key_end };
    return generation;
}

// Called only for the next eligible operation on an idle shard. A hit
// still owns the entity until the callback commits or releases it.
fn memo_memory_point(slot: i64, job: FetchJob, query: const u8[:]) -> bool {
    if !g_memo.enabled || job.expected >= 0 || query.len <= job.key_end { return false; }
    let kind = query[job.key_end];
    if kind != 'p' && kind != 'u' && kind != 'r' && !(kind == 'b' && query.len == job.key_end + 1) {
        return false;
    }
    let version = memo_version(job.shard);
    if version < 0 { return false; }
    for way in SNAPSHOT_WAYS {
        let index = job.shard * SNAPSHOT_WAYS + way;
        let row = g_memo.points[index];
        if row.worker != job.worker || row.external_version != version ||
           row.floor != g_storage.shard_versions[job.shard] || row.binding_len != job.binding_len ||
           row.entity_end != job.key_end || row.query_len != query.len { continue; }
        let data = pool_slot_slice(g_results, MEMO_COUNT + STATE_SHARDS + index);
        if data[..row.query_len] != query { continue; }
        g_fetch.snapshot_hits += 1;
        if kind != 'p' {
            // An update still needs its lease and a version check at commit.
            var snapshot: u8[>..] = [];
            snapshot.append(data[row.query_len..]);
            finish_memory(slot,true,snapshot[..],row.revision);
            return true;
        }
        g_fetch.jobs[slot].expected = row.revision;
        g_fetch.jobs[slot].external_version = version;
        g_pending.slots[slot].len = job.key_end;
        if row.point_id > 0 && job.offered_id == row.point_id {
            submit_fetch_reply(slot, 0, "", 0, row.point_id, true);
        } else {
            g_memo.point_hits += 1;
            submit_fetch_reply(slot, 0, data[row.query_len..], 0, row.point_id, false);
        }
        return true;
    }
    // Sample before submitting the query. A concurrent commit invalidates
    // this observation even if it happens before SQLite reads the row.
    g_fetch.jobs[slot].external_version = version;
    return false;
}

fn memo_save_point(job: FetchJob, query: const u8[:], data: const u8[:]) -> i64 {
    if !g_memo.enabled || job.external_version < 0 ||
        query.len + data.len > MEMO_OUTPUT { return 0; }
    var index = job.shard * SNAPSHOT_WAYS;
    for way in SNAPSHOT_WAYS {
        let candidate = job.shard * SNAPSHOT_WAYS + way;
        if g_memo.points[candidate].point_id < g_memo.points[index].point_id { index = candidate; }
    }
    let idx = MEMO_COUNT + STATE_SHARDS + index;
    pool_slot_consume(g_results, idx, g_results.slots[idx].len);
    pool_slot_append(g_results, idx, query);
    pool_slot_append(g_results, idx, data);
    // The scheduler assigns a unique order to every lookup. Different keys
    // can have the same entity revision, even within a single transaction.
    g_memo.points[index] = MemoryPoint { point_id: job.order, worker: job.worker, binding_len: job.binding_len,
        entity_end: job.key_end, query_len: query.len, revision: job.expected,
        external_version: job.external_version, floor: g_storage.shard_versions[job.shard] };
    return job.order;
}

fn memo_eligible(req: const HttpRequest&, size: i64) -> bool {
    if !g_memo.enabled || req.method[..] != "GET" || !req.keep_alive || req.body.len != 0 || size > MEMO_INPUT { return false; }
    for h in req.headers {
        let name = req.hdr_buf[h.name_off..h.name_off + h.name_len];
        if name == "authorization" || name == "proxy-authorization" ||
            name == "cookie" || name == "cache-control" || name == "pragma" { return false; }
    }
    return true;
}

// A collision only replaces an entry. Hits still compare every byte.
fn memo_hash(data: const u8[:]) -> u32 {
    var hash: u32 = 5381;
    for c in data { hash = (hash * 33 + c) as! u32; }
    return hash ^ (hash >> 16);
}

// Match only a complete, previously parsed HTTP request, including Host
// and every header. Pipelined and partial input takes the normal parser.
fn memo_serve(cidx: i64, repeated: bool&) -> bool {
    // A warm module may read or mutate globals on any fetch. Only the
    // version-checked KV row cache is safe when retaining JavaScript state.
    if g_srv.script_idle_ms > 0 || !g_memo.enabled { return false; }
    let input = pool_slot_slice(g_pool, g_pool.conns[cidx].in_slot);
    if input.len > MEMO_INPUT || input.len < 4 || input[..4] != "GET " { return false; }
    // Keep only a fingerprint on first sight. The second observation
    // justifies copying the request and tracking the worker's effects.
    let hash = memo_hash(input);
    let pos = hash % g_memo.recent.len;
    repeated = g_memo.recent[pos] == hash;
    g_memo.recent[pos] = hash;
    let i = hash % MEMO_COUNT;
    let e = g_memo.entries[i];
    if e.worker < 0 { return false; }
    let worker = e.worker;
    if e.size != input.len || !rt_worker_active(g_rt.workers[worker]) || !g_rt.workers[worker].is_public ||
        e.generation != g_rt.workers[worker].generation { return false; }
    let bytes = pool_slot_slice(g_results, i);
    if bytes[..e.size] != input { return false; }
    if e.op == 2 || e.op == 3 {
        if fetch_full() { return false; }
        // Only reuse the computation. The actual mutation must still
        // take its place in the shard queue and commit a new version.
        let slot = admit_fetch(cidx, worker, false, true, e.guest_len);
        let start = e.size + e.guest_len;
        let end = start + e.command_len;
        pool_slot_append(g_pending, slot, bytes[start..end]);
        pool_slot_append(g_pending, scratch_slot(slot), bytes[e.size..start]);
        pool_slot_append(g_pending, scratch_slot(slot), bytes[end..]);
        g_fetch.sequence += 1;
        var job = g_fetch.jobs[slot];
        job.state = FETCH_WAIT;
        job.shard = e.shard;
        job.op = e.op;
        job.order = g_fetch.sequence;
        job.binding_len = e.binding_len;
        job.key_end = e.key_end;
        job.replay_write = true;
        g_fetch.jobs[slot] = job;
        pool_slot_consume(g_pool, g_pool.conns[cidx].in_slot, e.size);
        g_memo.hits += 1;
        return true;
    }
    if e.shard >= 0 && (g_storage.shard_versions[e.shard] != e.version ||
        g_fetch.busy[e.shard] || next_waiter(e.shard) >= 0 || memo_version(e.shard) != e.external_version) { return false; }
    g_rt.workers[worker].reuse_count += 1;
    g_memo.hits += 1;
    pool_slot_consume(g_pool, g_pool.conns[cidx].in_slot, e.size);
    pool_send_response(g_pool, cidx, bytes[e.size..]);
    return true;
}

// Scratch contains the raw HTTP request, serialized guest input and
// (for one write) the authorized binding, key and value.
fn memo_save(job: FetchJob, scratch: const u8[:], headers: const u8[:], response: const u8[:]) {
    if response.len > MEMO_OUTPUT || job.request_bytes > MEMO_INPUT ||
        (job.op == 1 && (job.external_version < 0 || job.read_version < 0)) { return; }
    var lower: u8[>..] = [];
    append_ascii_lower(lower, headers);
    if find_sub(lower[..], "set-cookie", 0) >= 0 || find_sub(lower[..], "cache-control", 0) >= 0 { return; }
    let i = memo_hash(scratch[..job.raw_size]) % MEMO_COUNT;
    pool_slot_consume(g_results, i, g_results.slots[i].len);
    if job.op == 2 || job.op == 3 { pool_slot_append(g_results, i, scratch); }
    else { pool_slot_append(g_results, i, scratch[..job.raw_size]); }
    pool_slot_append(g_results, i, response);
    g_memo.entries[i] = MemoEntry { worker: job.worker, generation: g_rt.workers[job.worker].generation,
        shard: job.shard, version: job.read_version, external_version: job.external_version, size: job.raw_size, op: job.op,
        guest_len: job.request_bytes,
        command_len: scratch.len - job.raw_size - job.request_bytes, binding_len: job.binding_len, key_end: job.key_end };
}
