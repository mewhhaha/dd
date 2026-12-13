// Each slot owns one suspended invocation. Only the Goose event loop touches
// sockets, worker metadata and the per-shard queues.
import std;
import base64;
import dd_common;
import dd_http;
import dd_conn;
import dd_worker;
import dd_storage;
import scriptw.host;
import turso.host;
import platform.tcp;

const SCRIPTW_SLOTS: i64 = 8;
const SCRIPTW_INPUT_LIMIT: i64 = 8 << 20;
const FETCH_FREE: i64 = 0;
const FETCH_JS: i64 = 1;
const FETCH_WAIT: i64 = 2;
const FETCH_IO: i64 = 3;

struct FetchJob {
    worker: i64 = -1,
    conn: i64 = -1,
    head: bool = false,
    keep: bool = false,
    state: i64 = FETCH_FREE,
    request_bytes: i64 = 0,
    overlapped: bool = false,
    shard: i64 = -1,
    op: i64 = 0,
    order: i64 = 0,
    position: i64 = 0,
    same_read: bool = false,
    binding_len: i64 = 0,
    key_end: i64 = 0,
}

root struct FetchQueue {
    jobs: FetchJob[>..] = [],
    busy: bool[32] = [false; 32],
    active: i64 = 0,
    sequence: i64 = 0,
    fd: i64 = -1,
    buffered: i64[>..] = [],
    input_bytes: i64 = 0,
    parallel_requests: i64 = 0,
}

var g_fetch = FetchQueue {};
var g_pending = ConnPool {};

fn init_fetches() {
    g_fetch.fd = tcp::completion_fd();
    for _ in SCRIPTW_SLOTS {
        g_fetch.jobs.push(FetchJob {});
        let _slot = pool_alloc_slot(g_pending, 256);
    }
}

fn finish_fetch(job: FetchJob, op: i64, result: const u8[:], logs: const u8[:], errors: const u8[:]) {
    if logs.len > 0 || errors.len > 0 {
        let w = g_rt.workers[job.worker];
        g_rt.active_worker_name.clear();
        g_rt.active_worker_name.append(g_rt.str_buf[w.name_off..w.name_off + w.name_len]);
        if logs.len > 0 { rt_record_console("log", logs); }
        if errors.len > 0 { rt_record_console("error", errors); }
    }
    if op != -2 {
        send_error(job.conn, ERR_RUNTIME, result, job.head, job.keep);
        return;
    }
    var status: i64 = 0;
    var headers: u8[>..] = [];
    var body: u8[>..] = [];
    if !scriptw_response(result, status, headers, body) {
        send_error(job.conn, ERR_RUNTIME, "invalid Scriptw response", job.head, job.keep);
        return;
    }
    var response: u8[>..] = [];
    http_write_response(status, "", headers[..], body[..], job.head, job.keep, response);
    pool_queue_write(g_pool, job.conn, response[..]);
    if !job.keep { g_pool.conns[job.conn].close_after_write = true; }
    pool_flush_write(g_pool, job.conn);
}

fn fetch_full() -> bool {
    return g_fetch.active == SCRIPTW_SLOTS || g_fetch.input_bytes >= SCRIPTW_INPUT_LIMIT;
}

// Deferred sockets are excluded from poll until their turn. They retain
// their input and connection index, including any pipelined requests.
fn defer_fetch(cidx: i64) {
    g_pool.conns[cidx].fetch_deferred = true;
    g_fetch.buffered.push(cidx);
}

fn complete_fetch(slot: i64, op: i64, result: const u8[:], logs: const u8[:], errors: const u8[:]) {
    let job = g_fetch.jobs[slot];
    g_fetch.jobs[slot] = FetchJob {};
    g_fetch.active -= 1;
    g_fetch.input_bytes -= job.request_bytes;
    g_pool.conns[job.conn].fetch_pending = false;
    finish_fetch(job, op, result, logs, errors);
    let conn = g_pool.conns[job.conn];
    if conn.active && !conn.close_after_write && g_pool.slots[conn.in_slot].len > 0 {
        defer_fetch(job.conn);
    }
}

fn submit_fetch(slot: i64, wasm: const u8[:], input: const u8[:], status: i64) {
    g_fetch.jobs[slot].state = FETCH_JS;
    if dd_scriptw_submit(slot, wasm, input, status) != 0 {
        complete_fetch(slot, -1, "Scriptw worker unavailable", "", "");
    }
}

fn queue_fetch(cidx: i64, worker: i64, url: const u8[:], req: const HttpRequest&) {
    if fetch_full() {
        // Leave the request bytes on this socket. Other ready connections
        // (including health probes) can still make progress at capacity.
        defer_fetch(cidx);
        return;
    }
    let head = req.method[..] == "HEAD";
    var input: u8[>..] = [];
    if !scriptw_request(req, req.method[..], url, input) {
        send_error(cidx, ERR_BAD_REQUEST, "invalid request header", head, req.keep_alive);
        return;
    }
    // Give the first slot to a background worker when parallelism is enabled.
    var slot: i64 = if g_srv.parallel_scriptw { 1 } else { 0 };
    while g_fetch.jobs[slot].state != FETCH_FREE { slot = (slot + 1) % SCRIPTW_SLOTS; }
    g_fetch.jobs[slot] = FetchJob { worker: worker, conn: cidx, head: head, keep: req.keep_alive,
        request_bytes: input.len, state: FETCH_JS };
    g_fetch.active += 1;
    g_fetch.input_bytes += input.len;
    if g_fetch.active > 1 {
        for i in SCRIPTW_SLOTS {
            if g_fetch.jobs[i].state != FETCH_FREE && !g_fetch.jobs[i].overlapped {
                g_fetch.jobs[i].overlapped = true;
                g_fetch.parallel_requests += 1;
            }
        }
    }
    g_pool.conns[cidx].fetch_pending = true;
    g_rt.workers[worker].reuse_count += 1;
    let w = g_rt.workers[worker];
    submit_fetch(slot, g_rt.str_buf[w.wasm_off..w.wasm_off + w.wasm_len], input[..], 0);
}

fn handle_bridge(slot: i64, op: i64, a: const u8[:], b: const u8[:], c: const u8[:]) {
    if op < 0 { complete_fetch(slot, op, a, b, c); return; }
    if op == 0 || op == 4 {
        var reply: u8[>..] = [];
        var rc: i64 = 0;
        if op == 0 { base64::encode(reply, a); }
        else if !base64::decode(reply, a) { rc = -2; }
        submit_fetch(slot, "", reply[..], rc);
        return;
    }
    var job = g_fetch.jobs[slot];
    if !rt_scriptw_bound(job.worker, a) { submit_fetch(slot, "", "", -2); return; }
    let w = g_rt.workers[job.worker];
    job.shard = state_shard_index(g_rt.str_buf[w.name_off..w.name_off + w.name_len], a, b);
    g_fetch.sequence += 1;
    job.order = g_fetch.sequence;
    job.op = op;
    job.same_read = false;
    job.state = FETCH_WAIT;
    job.binding_len = a.len;
    job.key_end = a.len + b.len;
    pool_slot_append(g_pending, slot, a);
    pool_slot_append(g_pending, slot, b);
    if op == 2 { pool_slot_append(g_pending, slot, c); }
    g_fetch.jobs[slot] = job;
}

// Preserve bridge arrival order. Only consecutive operations of the same
// kind can share a batch, so a read never crosses a pending mutation.
fn next_waiter(shard: i64) -> i64 {
    var first: i64 = -1;
    for i in SCRIPTW_SLOTS {
        let job = g_fetch.jobs[i];
        if job.state == FETCH_WAIT && job.shard == shard &&
            (first < 0 || job.order < g_fetch.jobs[first].order) { first = i; }
    }
    return first;
}

fn start_batch(shard: i64) -> bool {
    var slot = next_waiter(shard);
    let write = g_fetch.jobs[slot].op != 1;
    var slots: i64[>..] = [];
    while slot >= 0 && (g_fetch.jobs[slot].op != 1) == write {
        g_fetch.jobs[slot].state = FETCH_IO;
        g_fetch.jobs[slot].position = slots.len;
        slots.push(slot);
        slot = next_waiter(shard);
    }
    let db = ensure_state_shard(g_storage, shard);
    var batch: u8[>..] = [];
    if write { kv_batch_begin(batch, g_storage.shard_versions[shard], slots.len); }
    var p = SqlParams {};
    // Identical adjacent gets can share one observation of the row.
    // Keep no cached values beyond this batch.
    var prev: i64 = -1;
    for i in slots {
        let job = g_fetch.jobs[i];
        let w = g_rt.workers[job.worker];
        let data = pool_slot_slice(g_pending, i);
        if !write && prev >= 0 && g_fetch.jobs[prev].worker == job.worker &&
            g_fetch.jobs[prev].binding_len == job.binding_len && pool_slot_slice(g_pending, prev) == data {
            g_fetch.jobs[i].same_read = true;
            continue;
        }
        prev = i;
        kv_params(p, g_rt.str_buf[w.name_off..w.name_off + w.name_len], data[..job.binding_len], data[job.binding_len..job.key_end]);
        if write {
            kv_write_params(p, data[job.key_end..], if job.op == 3 { "json" } else { "text" },
                job.op == 3, slots.len - 1 - job.position);
            sql_batch_add(batch, KV_UPSERT_SQL, p);
        } else {
            sql_batch_add(batch, "SELECT value FROM worker_kv WHERE worker = ? AND binding = ? AND key = ? AND deleted = 0", p);
        }
    }
    for i in slots {
        pool_slot_consume(g_pending, i, g_pending.slots[i].len);
    }
    if write { kv_batch_end(batch); }
    if db < 0 || dd_db_submit(db, shard, if write { 1 } else { 0 }, batch[..]) < 0 {
        finish_batch(shard, false, "");
        return false;
    }
    g_fetch.busy[shard] = true;
    return true;
}

fn finish_batch(shard: i64, ok: bool, data: const u8[:]) {
    g_fetch.busy[shard] = false;
    var slots: i64[8] = [0; 8];
    var count: i64 = 0;
    for i in SCRIPTW_SLOTS {
        let job = g_fetch.jobs[i];
        if job.state == FETCH_IO && job.shard == shard {
            slots[job.position] = i;
            count += 1;
        }
    }
    var res = SqlResult {};
    var off: i64 = 0;
    if g_fetch.jobs[slots[0]].op != 1 {
        let committed = ok && sql_batch_next(data, off, res) && res.row_count == 1 && res.col_count == 1;
        if committed {
            g_storage.shard_versions[shard] = sql_cell_i64(res, 0, 0);
            g_storage.committed_commands += count;
            if count > 1 { g_storage.group_commits += 1; }
        }
        for i in count { submit_fetch(slots[i], "", "", if committed { -4 } else { -3 }); }
        return;
    }
    var found = false;
    for i in count {
        if !g_fetch.jobs[slots[i]].same_read {
            found = ok && sql_batch_next(data, off, res) && res.row_count == 1 && res.col_count == 1;
        }
        if found {
            submit_fetch(slots[i], "", sql_cell_bytes(res, 0, 0), 0);
        } else {
            submit_fetch(slots[i], "", "", -2);
        }
    }
}

fn pump_fetches() {
    var a: u8[>..] = [];
    var b: u8[>..] = [];
    var c: u8[>..] = [];
    while g_fetch.active > 0 {
        a.clear(); b.clear(); c.clear();
        let event = dd_scriptw_poll(a, b, c);
        if event >= 0 {
            handle_bridge(event / 8, event % 8 - 2, a[..], b[..], c[..]);
            continue;
        }
        let done = dd_db_poll(a);
        if done != -1 {
            finish_batch(if done >= 0 { done } else { -2 - done }, done >= 0, a[..]);
            continue;
        }
        var retry = false;
        for i in SCRIPTW_SLOTS {
            let job = g_fetch.jobs[i];
            if job.state == FETCH_WAIT && !g_fetch.busy[job.shard] && !start_batch(job.shard) { retry = true; }
        }
        if !retry { break; }
    }
}

fn drain_fetches() {
    var poll = tcp::PollSet {};
    while g_fetch.active > 0 {
        pump_fetches();
        if g_fetch.active == 0 { break; }
        tcp::reset(poll);
        tcp::watch(poll, g_fetch.fd, false);
        let _n = tcp::wait(poll, 250);
        let _fd = tcp::completion_fd();
    }
}
