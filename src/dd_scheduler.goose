// Each slot owns one suspended invocation. Only the Goose event loop touches
// sockets, worker metadata and the per-shard queues.
import std;
import os;
import json;
import dd_memo;
import runtime.executor;
import dd_common;
import dd_http;
import http_encoding;
import dd_encoding;
import dd_conn;
import dd_worker;
import dd_outbound;
import dd_storage;
import dd_wakes;
import scriptw.host;
import sqlite.host;
import platform.tcp;

const SCRIPTW_SLOTS: i64 = 8;
// Native guests at a time by default, and idle instances kept for a minute.
const NATIVE_FETCHES: i64 = 16;
const EXTRA_IDLE_NS: i64 = 1000000000;
// Queued work that makes a request go to another core.
const CORE_BACKLOG_NS: i64 = 500000;
const SCRIPTW_INPUT_LIMIT: i64 = 8 << 20;
const WRITE_GROUP_BYTES: i64 = 1 << 20;
const FETCH_FREE: i64 = 0;
const FETCH_RUNNING: i64 = 1;
const FETCH_WAIT: i64 = 2;
const FETCH_IO: i64 = 3;
const FETCH_TIMER: i64 = 4;
const FETCH_WRITE: i64 = 5;
const FETCH_ENCODING: i64 = 6;
const FETCH_OUTBOUND: i64 = 7;
const FETCH_COMMITS: i64 = 8; // waits for the commits it has handed over
const FETCH_DONE: i64 = 9; // a finished commit whose result nobody has read
// Commits that go on while the worker that started them does other work.
// They follow the slots in the job list, with the same fields, so that every
// rule about the order and the owners of an entity also holds for them.
const DETACHED: i64 = 16;

struct FetchJob {
    offered_id: i64 = 0,
    wake_id: i64 = 0,
    worker: i64 = -1,
    conn: i64 = -1,
    stream_handle: i64 = -1,
    encoding: EncodingChoice = EncodingChoice {},
    codec: i64 = 0,
    encoder: i64 = 0,
    refused: i64 = 0,
    head: bool = false,
    keep: bool = false,
    state: i64 = FETCH_FREE,
    deadline: i64 = 0,
    interrupted: bool = false,
    wake: i64 = 0,
    timer_ms: i64 = 0,
    request_bytes: i64 = 0,
    overlapped: bool = false,
    can_memoize: bool = false,
    read_version: i64 = -1,
    external_version: i64 = -1,
    raw_size: i64 = 0,
    replay_write: bool = false,
    deliver_failure: bool = false,
    shard: i64 = -1,
    op: i64 = 0,
    order: i64 = 0,
    position: i64 = 0,
    same_read: bool = false,
    missing: bool = false,
    write_db: i64 = -1,
    // Time on the core so far.
    busy_ns: i64 = 0,
    // The slot that detached this commit, or -1 when it has gone away. On a
    // slot, ticket counts its commits and commits those still running.
    parent: i64 = -1,
    ticket: i64 = 0,
    commits: i64 = 0,
    memory_db: i64 = -1,
    reader: i64 = -1,
    predecessor: i64 = -1,
    successor: i64 = -1,
    discarded: bool = false,
    read_only: bool = false,
    expected: i64 = -1, // Memory snapshot version while the callback owns this entity
    binding_len: i64 = 0,
    key_end: i64 = 0,
}

root struct FetchQueue {
    jobs: FetchJob[>..] = [],
    busy: bool[32] = [false; 32],
    idle_since: i64[128] = [0; 128],
    active: i64 = 0,
    sequence: i64 = 0,
    fd: i64 = -1,
    buffered: i64[>..] = [],
    input_bytes: i64 = 0,
    parallel_requests: i64 = 0,
    kv_bridge_reads: i64 = 0,
    kv_selects: i64 = 0,
    kv_reply_bytes: i64 = 0,
    local_reads: i64 = 0,
    local_points: i64 = 0,
    parallel_reads: i64 = 0,
    inline_reads: i64 = 0,
    max_group: i64 = 0,
    snapshot_hits: i64 = 0,
    pipelined: i64 = 0,
}

var g_fetch = FetchQueue {};
var g_pending = ConnPool {};

// Jobs that can own or wait for an entity.
var detached_count: i64 = 0;
fn job_span() -> i64 { return if detached_count > 0 { fetch_slots + DETACHED } else { fetch_slots }; }

// Request bytes of a slot, for isolated workers.
fn scratch_slot(slot: i64) -> i64 { return fetch_slots + DETACHED + slot; }

fn init_fetches() {
    // Native admission
    var limit: u8[>..] = [];
    if dd_guest_enabled() {
        // Enough slots for every request on the executors that light
        // workers use. An empty slot costs no guest memory.
        fetch_limit = NATIVE_FETCHES;
        fetch_slots = NATIVE_FETCHES * max(2, script_core_count) / 2;
        if env("DD_SCRIPTW_SLOTS", limit) {
            let n, valid = parse_i64_decimal(limit[..]);
            if valid && n >= SCRIPTW_SLOTS && n <= SYNC_LANE {
                fetch_slots = n;
                fetch_limit = n;
                script_core_count = max(script_core_count, (n + CORE_LANES - 1) / CORE_LANES);
            }
        }
    }
    g_fetch.fd = tcp::completion_fd();
    executor::init(g_srv.script_threads);
    // Each lane can have one unacknowledged read release followed by
    // one ordinary message. A new read requires a reply from this loop.
    qlimit<ScriptResult>(2 * fetch_slots);
    memo_init();
    for _ in fetch_slots + DETACHED {
        g_fetch.jobs.push(FetchJob {});
        let _slot = pool_alloc_slot(g_pending, 256);
    }
    for _ in fetch_slots { let _slot = pool_alloc_slot(g_pending, 256); }
}

fn finish_fetch(slot: i64, job: FetchJob, op: i64, result: const u8[:], logs: const u8[:], errors: const u8[:]) {
    if logs.len > 0 || errors.len > 0 {
        let w = g_rt.workers[job.worker];
        g_rt.active_worker_name.clear();
        g_rt.active_worker_name.append(g_rt.str_buf[w.name_off..w.name_off + w.name_len]);
        if logs.len > 0 { rt_record_console("log", logs); }
        if errors.len > 0 { rt_record_console("error", errors); }
    }
    if job.refused > 0 {
        var wire: u8[>..] = [];
        http_write_response(job.refused, "", "vary: Accept-Encoding\n", "", job.head, job.keep, wire);
        if !job.keep { g_pool.conns[job.conn].close_after_write = true; }
        pool_send_response(g_pool, job.conn, wire[..]);
        return;
    }
    if job.stream_handle >= 0 {
        // Headers are already visible. A failed stream is an incomplete
        // response, never a second status line or a successful chunk end.
        let live = g_pool.conns[job.conn].handle == job.stream_handle;
        if !live || (op != -2 && op != 5) || executor::expired(job.deadline) {
            if job.codec > 0 {
                encoder_drop(job.encoder);
                g_encoding.reserved -= 1;
            }
            if live { pool_close_conn(g_pool, job.conn); }
            return;
        }
        if !job.keep { g_pool.conns[job.conn].close_after_write = true; }
        if job.codec > 0 {
            queue_stream_encoding(ENCODE_END, job, "");
            return;
        }
        var end: u8[>..] = [];
        http_write_chunk_end(end);
        pool_send_response(g_pool, job.conn, end[..]);
        return;
    }
    if op != -2 && op != 5 {
        send_error(job.conn, ERR_RUNTIME, result, job.head, job.keep);
        return;
    }
    var status: i64 = 0;
    var headers: u8[>..] = [];
    let offset = scriptw_response_headers(result, status, headers, false);
    if offset < 0 {
        send_error(job.conn, ERR_RUNTIME, "invalid Scriptw response", job.head, job.keep);
        return;
    }
    var response: u8[>..] = [];
    if !job.keep { g_pool.conns[job.conn].close_after_write = true; }
    if prepare_buffered(job.conn, job.encoding, status, headers[..], result[offset..], job.head, job.keep, response) {
        return;
    }
    if op == 5 && job.can_memoize && status == 200 && !job.encoding.required {
        memo_save(job, pool_slot_slice(g_pending, scratch_slot(slot)), headers[..], response[..]);
    }
    pool_send_response(g_pool, job.conn, response[..]);
}

fn fetch_full() -> bool {
    return g_fetch.active >= fetch_limit || g_fetch.input_bytes >= SCRIPTW_INPUT_LIMIT;
}

// Deferred sockets are excluded from poll until their turn. They retain
// their input and connection index, including any pipelined requests.
fn defer_fetch(cidx: i64) {
    g_pool.conns[cidx].fetch_deferred = true;
    g_fetch.buffered.push(cidx);
}

fn complete_fetch(slot: i64, op: i64, result: const u8[:], logs: const u8[:], errors: const u8[:]) {
    let job = g_fetch.jobs[slot];
    time_request(job);
    if job.predecessor >= 0 { g_fetch.jobs[job.predecessor].successor = -1; }
    release_successor(slot,-1);
    leave_commits(slot);
    if job.wake_id > 0 {
        let w = g_rt.workers[job.worker];
        let name = g_rt.str_buf[w.name_off..w.name_off+w.name_len];
        if logs.len > 0 { record_worker_console(name, "log", logs); }
        if errors.len > 0 { record_worker_console(name, "error", errors); }
        if executor::expired(job.deadline) { wake_done(job.wake_id, "WebSocket wake deadline exceeded"); }
        else if op == -2 || op == 5 { wake_done(job.wake_id, ""); }
        else { wake_done(job.wake_id, "Scriptw wake failed"); }
    } else if job.stream_handle < 0 && executor::expired(job.deadline) {
        var response: u8[>..] = [];
        http_write_response(504, "Gateway Timeout", "", "Scriptw deadline exceeded", job.head, job.keep, response);
        if !job.keep { g_pool.conns[job.conn].close_after_write = true; }
        pool_send_response(g_pool, job.conn, response[..]);
    } else if job.replay_write {
        let saved = pool_slot_slice(g_pending, scratch_slot(slot));
        pool_send_response(g_pool, job.conn, saved[job.request_bytes..]);
    } else {
        finish_fetch(slot, job, op, result, logs, errors);
    }
    pool_slot_consume(g_pending, slot, g_pending.slots[slot].len);
    end_memory(slot);
    // Keep only the owner so replacement or undeploy can release the slot.
    g_fetch.jobs[slot] = FetchJob { worker: job.worker, .. };
    if g_srv.script_idle_ms > 0 && (op == -1 || executor::expired(job.deadline)) {
        script_evict(slot);
    }
    g_fetch.idle_since[slot] = if script_keys[slot] > 0 { clock_ns() } else { 0 };
    g_fetch.active -= 1;
    g_fetch.input_bytes -= job.request_bytes;
    let scratch = scratch_slot(slot);
    pool_slot_consume(g_pending, scratch, g_pending.slots[scratch].len);
    if job.wake_id > 0 { return; }
    let conn = g_pool.conns[job.conn];
    if job.stream_handle >= 0 && conn.handle != job.stream_handle { return; }
    if conn.encoding_pending { return; }
    g_pool.conns[job.conn].fetch_pending = false;
    if conn.active && !conn.close_after_write && g_pool.slots[conn.in_slot].len > 0 {
        defer_fetch(job.conn);
    }
}

// Move a slot's entity and its commit to a job of their own. Return false if
// the slot has to commit itself: it does not own the entity for certain, or
// there is no place.
fn detach_commit(slot: i64, a: const u8[:], b: const u8[:], c: const u8[:]) -> bool {
    let job = g_fetch.jobs[slot];
    if job.expected < 0 || job.read_only || job.discarded || job.predecessor >= 0 || g_storage.memory_mode { return false; }
    let held = pool_slot_slice(g_pending, slot);
    if held[..job.binding_len] != a || held[job.binding_len..] != b { return false; }
    var at = fetch_slots;
    while at < g_fetch.jobs.len && g_fetch.jobs[at].state != FETCH_FREE { at += 1; }
    if at == g_fetch.jobs.len { return false; }
    g_fetch.sequence += 1;
    g_fetch.jobs[at] = FetchJob { worker: job.worker, state: FETCH_WAIT, external_version: -1,
        shard: job.shard, op: 4, order: g_fetch.sequence, parent: slot, ticket: job.ticket,
        memory_db: job.memory_db, expected: job.expected, binding_len: job.binding_len, key_end: job.key_end };
    pool_slot_append(g_pending, at, a);
    pool_slot_append(g_pending, at, b);
    pool_slot_append(g_pending, at, "c");
    pool_slot_append(g_pending, at, c[1..]);
    pool_slot_consume(g_pending, slot, g_pending.slots[slot].len);
    detached_count += 1;
    g_fetch.jobs[slot].memory_db = -1;
    g_fetch.jobs[slot].expected = -1;
    g_fetch.jobs[slot].op = 0;
    g_fetch.jobs[slot].can_memoize = false;
    g_fetch.jobs[slot].ticket += 1;
    g_fetch.jobs[slot].commits += 1;
    var reply: u8[>..] = [];
    format_int(reply, job.ticket);
    submit_fetch(slot, 0, reply[..], 0);
    return true;
}

fn free_commit(at: i64) {
    pool_slot_consume(g_pending, at, g_pending.slots[at].len);
    g_fetch.jobs[at] = FetchJob {};
    detached_count -= 1;
}

fn finish_commit(at: i64, ok: bool, reply: const u8[:]) {
    end_memory(at);
    let slot = g_fetch.jobs[at].parent;
    if slot < 0 { free_commit(at); return; }
    pool_slot_consume(g_pending, at, g_pending.slots[at].len);
    if ok { pool_slot_append(g_pending, at, reply); }
    g_fetch.jobs[at].expected = -1;
    g_fetch.jobs[at].op = 0;
    g_fetch.jobs[at].state = FETCH_DONE;
    g_fetch.jobs[slot].commits -= 1;
    if g_fetch.jobs[slot].state == FETCH_COMMITS { answer_commits(slot); }
}

// Reply with the results of all detached commits once they have finished:
// [ticket, result] for each, where a failed one has 0 as its result.
fn answer_commits(slot: i64) {
    if g_fetch.jobs[slot].commits > 0 { g_fetch.jobs[slot].state = FETCH_COMMITS; return; }
    var reply: u8[>..] = [];
    reply.push('[');
    for at in fetch_slots..g_fetch.jobs.len {
        let done = g_fetch.jobs[at];
        if done.state != FETCH_DONE || done.parent != slot { continue; }
        if reply.len > 1 { reply.push(','); }
        reply.push('[');
        format_int(reply, done.ticket);
        reply.push(',');
        if g_pending.slots[at].len > 0 { reply.append(pool_slot_slice(g_pending, at)); } else { reply.push('0'); }
        reply.push(']');
        free_commit(at);
    }
    reply.push(']');
    submit_fetch(slot, 0, reply[..], 0);
}

// A request that ends early leaves its commits running. SQLite may already
// have them, and other requests can wait for their entities.
fn leave_commits(slot: i64) {
    if g_fetch.jobs[slot].ticket == 0 { return; }
    for at in fetch_slots..g_fetch.jobs.len {
        if g_fetch.jobs[at].state == FETCH_FREE || g_fetch.jobs[at].parent != slot { continue; }
        if g_fetch.jobs[at].state == FETCH_DONE { free_commit(at); } else { g_fetch.jobs[at].parent = -1; }
    }
}

fn end_memory(slot: i64) {
    let db = g_fetch.jobs[slot].memory_db;
    if db >= 0 {
        sql_memory_pending(db, -1);
        g_fetch.jobs[slot].memory_db = -1;
    }
}

fn submit_fetch(slot: i64, module_key: i64, input: const u8[:], status: i64) {
    submit_fetch_reply(slot, module_key, input, status, 0, false);
}

fn submit_kv_read(slot: i64, input: const u8[:], generation: i64, reuse: bool) {
    g_fetch.kv_reply_bytes += input.len;
    submit_fetch_reply(slot, 0, input, 0, generation, reuse);
}

fn submit_fetch_reply(slot: i64, module_key: i64, input: const u8[:], status: i64, cache_id: i64, reuse: bool) {
    g_fetch.jobs[slot].state = FETCH_RUNNING;
    let job = g_fetch.jobs[slot];
    // A queued write releases its place on completion or cancellation,
    // before its continuation can issue another operation.
    if job.write_db >= 0 {
        sql_pending_write(job.write_db, -1);
        g_fetch.jobs[slot].write_db = -1;
    }
    if job.expected < 0 { end_memory(slot); }
    // Warm workers never memoize a full HTTP response. Only give them a
    // version token after an authorized, successful, disk-backed read.
    var token = StorageToken {};
    if job.op == 4 && job.read_only { token.expected = job.expected; }
    let read = job.op == 1 || token.expected >= 0;
    token.missing = job.missing;
    g_fetch.jobs[slot].missing = false;
    if module_key == 0 && (status == 0 || token.missing) && read && job.external_version >= 0 &&
        g_srv.script_idle_ms > 0 && !g_storage.memory_mode {
        token.observer = sql_observer(g_storage.shard_dbs[job.shard]);
        token.version = job.external_version;
        token.cache_id = cache_id;
        token.reuse = reuse;
    }
    var rc = dd_scriptw_submit(slot, module_key, input, status, job.deadline, g_srv.script_idle_ms > 0, token);
    if rc == SCRIPTW_COLD {
        var err: u8[>..] = [];
        if !scriptw_rebuild(g_fetch.jobs[slot].worker, err) {
            complete_fetch(slot, -1, err[..], "", "");
            return;
        }
        rc = dd_scriptw_submit(slot, module_key, input, status, job.deadline, g_srv.script_idle_ms > 0, token);
    }
    if rc != 0 {
        complete_fetch(slot, -1, "Scriptw worker unavailable", "", "");
    }
}

// The first request includes the start of an instance, so limit each sample.
fn time_request(job: FetchJob) {
    let average = g_rt.workers[job.worker].request_ns;
    g_rt.workers[job.worker].request_ns = average + (min(job.busy_ns, 2 * CORE_BACKLOG_NS) - average) / 16;
}

// How much worse each core is for a new request. Zero for a base core
// without a backlog. Small requests then stay on two cores, where fewer
// threads have to wake up. Long ones spread over all cores.
fn core_costs() -> i64[8] {
    var costs: i64[8] = [0; 8];
    if g_fetch.active > 0 {
        for i in fetch_slots {
            let job = g_fetch.jobs[i];
            if job.state != FETCH_FREE { costs[i % script_core_count] += g_rt.workers[job.worker].request_ns; }
        }
    }
    let base = if g_srv.script_base > 0 { g_srv.script_base } else { script_core_count };
    for i in script_core_count {
        if i >= base { costs[i] = max(costs[i], 1); }
        else if costs[i] < CORE_BACKLOG_NS { costs[i] = 0; }
    }
    return costs;
}

fn admit_fetch(cidx: i64, worker: i64, head: bool, keep: bool, size: i64) -> i64 {
    // Keep a connection's validated row cache warm when its last lane
    // is still available. Never wait for it or cross a module change.
    expire_idle_fetches();
    let key = g_rt.workers[worker].scriptw_id;
    var slot: i64 = -1;
    let costs = core_costs();
    if cidx >= 0 && g_srv.script_idle_ms > 0 {
        let last = g_pool.conns[cidx].last_lane;
        if last >= 0 && script_keys[last] == key && g_fetch.jobs[last].state == FETCH_FREE &&
            costs[last % script_core_count] == 0 { slot = last; }
    }
    let scan = if slot < 0 { fetch_slots } else { 0 };
    for i in scan {
        if g_fetch.jobs[i].state != FETCH_FREE { continue; }
        if slot < 0 { slot = i; continue; }
        let more = costs[i % script_core_count] - costs[slot % script_core_count];
        if more != 0 {
            if more < 0 { slot = i; }
            continue;
        }
        if script_keys[i] == key {
            if script_keys[slot] != key || g_fetch.idle_since[i] > g_fetch.idle_since[slot] { slot = i; }
        } else if script_keys[slot] != key && g_fetch.idle_since[i] < g_fetch.idle_since[slot] { slot = i; }
    }
    assert(slot >= 0);
    // A paused instance can only wake on the core that saved it.
    let home = if script_keys[slot] == key { -1 } else { script_paused_core(key) };
    if home >= 0 && slot % script_core_count != home {
        var best: i64 = -1;
        for i in fetch_slots {
            if i % script_core_count == home && g_fetch.jobs[i].state == FETCH_FREE &&
                (best < 0 || g_fetch.idle_since[i] < g_fetch.idle_since[best]) { best = i; }
        }
        if best >= 0 { slot = best; }
    }
    g_fetch.idle_since[slot] = 0;
    if g_srv.script_timeout_ms > 0 { dd_guest_interrupt(slot,0); }
    g_fetch.jobs[slot] = FetchJob { worker: worker, conn: cidx, head: head, keep: keep,
        state: FETCH_RUNNING, deadline: executor::deadline(g_srv.script_timeout_ms), request_bytes: size };
    g_fetch.active += 1;
    g_fetch.input_bytes += size;
    if g_fetch.active > 1 {
        for i in fetch_slots {
            if g_fetch.jobs[i].state != FETCH_FREE && !g_fetch.jobs[i].overlapped {
                g_fetch.jobs[i].overlapped = true;
                g_fetch.parallel_requests += 1;
            }
        }
    }
    if cidx >= 0 {
        g_pool.conns[cidx].last_lane = slot;
        g_pool.conns[cidx].fetch_pending = true;
    }
    g_rt.workers[worker].reuse_count += 1;
    return slot;
}

// Wake frames use the same execution permits, asynchronous Memory
// operations and real timer suspensions as direct Scriptw requests.
fn queue_script_wakes() {
    for job, i in wakes {
        if fetch_full() { break; }
        if job.id == 0 || job.script < 0 || job.started { continue; }
        var input: u8[>..] = [];
        script_wake_payload(job, input);
        let slot = admit_fetch(-1, job.script, false, false, input.len);
        wakes[i].started = true;
        g_fetch.jobs[slot].wake_id = job.id;
        let end = g_fetch.jobs[slot].deadline;
        if end == 0 || end > job.deadline { g_fetch.jobs[slot].deadline = job.deadline; }
        dd_guest_interrupt(slot, 0);
        submit_fetch(slot, g_rt.workers[job.script].scriptw_id, input[..], 0);
    }
}

fn queue_fetch(cidx: i64, worker: i64, url: const u8[:], req: const HttpRequest&, repeated: bool) {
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
    let can_memoize = repeated && input.len <= MEMO_INPUT && memo_eligible(req, req.consumed);
    let slot = admit_fetch(cidx, worker, head, req.keep_alive, input.len);
    g_fetch.jobs[slot].encoding = encoding_request(req);
    if can_memoize {
        let raw = pool_slot_slice(g_pool, g_pool.conns[cidx].in_slot);
        g_fetch.jobs[slot].can_memoize = true;
        g_fetch.jobs[slot].raw_size = req.consumed;
        pool_slot_append(g_pending, scratch_slot(slot), raw[..req.consumed]);
        pool_slot_append(g_pending, scratch_slot(slot), input[..]);
    }
    let w = g_rt.workers[worker];
    submit_fetch(slot, w.scriptw_id, input[..], 0);
}

// Only the event loop owns the socket. Keep the guest suspended while a
// short write drains, so at most one chunk is buffered per active stream.
fn stream_write(slot: i64, op: i64, data: const u8[:]) {
    var job = g_fetch.jobs[slot];
    let conn = g_pool.conns[job.conn];
    if !conn.active || job.head || job.refused > 0 || executor::expired(job.deadline) ||
        (job.stream_handle >= 0 && job.stream_handle != conn.handle) ||
        (op == SCRIPTW_STREAM_START) != (job.stream_handle < 0) {
        submit_fetch(slot, 0, "", -3);
        return;
    }
    var wire: u8[>..] = [];
    if op == SCRIPTW_STREAM_START {
        var status: i64 = 0;
        var headers: u8[>..] = [];
        if scriptw_response_headers(data, status, headers, false) != data.len ||
            status < 200 || status == 204 || status == 205 || status == 304 {
            submit_fetch(slot, 0, "", -3);
            return;
        }
        var vary = false;
        let codec = choose_encoding(job.encoding, status, headers[..], vary);
        if codec > 0 && reserve_encoding() { job.codec = codec; }
        if codec < 0 || (codec > 0 && job.codec == 0 && job.encoding.required) {
            g_fetch.jobs[slot].refused = if codec < 0 || !g_encoding.enabled { 406 } else { 503 };
            submit_fetch(slot, 0, "", -3);
            return;
        }
        job.can_memoize = false;
        job.stream_handle = conn.handle;
        // A half-closed client can still receive the complete response.
        if conn.close_after_write {
            job.keep = false;
            g_pool.conns[job.conn].close_after_write = false;
        }
        var fields: u8[>..] = [];
        encoding_headers(headers[..], job.codec, vary, fields);
        http_write_chunked_head(status, fields[..], job.keep, wire);
    } else if data.len > 0 {
        if job.codec > 0 {
            g_fetch.jobs[slot].state = FETCH_ENCODING;
            g_fetch.jobs[slot].encoder = 0;
            queue_stream_encoding(slot, job, data);
            return;
        }
        http_write_chunk(data, wire);
    }
    g_fetch.jobs[slot] = job;
    send_stream_wire(slot, wire[..]);
}

fn send_stream_wire(slot: i64, wire: const u8[:]) {
    let job = g_fetch.jobs[slot];
    let conn = g_pool.conns[job.conn];
    if wire.len > 0 { pool_send_response(g_pool, job.conn, wire); }
    if !g_pool.conns[job.conn].active {
        submit_fetch(slot, 0, "", -3);
    } else if g_pool.slots[conn.out_slot].len > 0 {
        g_fetch.jobs[slot].state = FETCH_WRITE;
        g_fetch.jobs[slot].wake = executor::deadline(30000);
    } else { submit_fetch(slot, 0, "", 0); }
}

fn handle_bridge(slot: i64, op: i64, transfer: StorageToken, a: const u8[:], b: const u8[:], c: const u8[:]) {
    if op == 4 && c.len > 0 && c[0] == 'w' { answer_commits(slot); return; }
    if op != 4 || c.len == 0 || c[0] != 'd' { run_operation(slot, op, transfer, a, b, c); return; }
    if detach_commit(slot, a, b, c) { return; }
    var commit: u8[>..] = [];
    commit.append(c);
    commit[0] = 'c';
    run_operation(slot, op, transfer, a, b, commit[..]);
}

fn run_operation(slot: i64, op: i64, transfer: StorageToken, a: const u8[:], b: const u8[:], c: const u8[:]) {
    // No continuation or side effect may escape a failed dependency.
    let pending = g_fetch.jobs[slot];
    if pending.discarded || (pending.predecessor >= 0 && op != 4) {
        discard_snapshot(slot);
        return;
    }
    if op == SCRIPTW_RELEASE_READ {
        // Only this lane's own read can be released. The lane is already
        // running, so do not enqueue a reply or change its execution state.
        assert(g_fetch.jobs[slot].read_only && g_fetch.jobs[slot].expected >= 0);
        pool_slot_consume(g_pending, slot, g_pending.slots[slot].len);
        g_fetch.jobs[slot].expected = -1;
        end_memory(slot);
        return;
    }
    if op < 0 || op == 5 { complete_fetch(slot, op, a, b, c); return; }
    if op == SCRIPTW_STREAM_START || op == SCRIPTW_STREAM_CHUNK {
        if g_fetch.jobs[slot].wake_id > 0 { submit_fetch(slot, 0, "", -3); return; }
        stream_write(slot, op, a);
        return;
    }
    if op >= 9 {
        g_fetch.jobs[slot].can_memoize = false;
        let job = g_fetch.jobs[slot];
        if job.expected >= 0 { submit_fetch(slot, 0, "", -3); return; }
        if op == 12 {
            let w = g_rt.workers[job.worker];
            if submit_transfer(slot, g_rt.str_buf[w.rules_off..w.rules_off+w.rules_len], a) == 0 {
                submit_fetch(slot, 0, "", -3);
            } else {
                let ms, valid = parse_i64_decimal(b);
                g_fetch.jobs[slot].wake = if valid && ms > 0 { executor::deadline(min(ms, 2147483647)) } else { 0 };
                g_fetch.jobs[slot].state = FETCH_OUTBOUND;
            }
            return;
        }
        var reply: u8[>..] = [];
        if op == 15 || op == 17 || (op == 18 && !LOCAL_STORAGE) { finish_storage_batches(); }
        let ok = if op == 15 { rt_service_call(job.worker, a, b, reply) }
            else { rt_web_call(job.worker, op, a, b, c, reply, g_fetch.busy[..]) };
        submit_fetch(slot, 0, reply[..], if ok { 0 } else { -3 });
        return;
    }
    if op == 0 {
        g_fetch.jobs[slot].can_memoize = false;
        let delay: i64 = get_u32_le(a, 0);
        // Synchronous work and shutdown drain scheduled fetches. Bound
        // cumulative sleep even when there is no configured fetch deadline.
        g_fetch.jobs[slot].timer_ms += delay;
        if g_srv.script_timeout_ms == 0 && g_fetch.jobs[slot].timer_ms > 30000 {
            submit_fetch(slot, 0, "", -3);
            return;
        }
        g_fetch.jobs[slot].state = FETCH_TIMER;
        g_fetch.jobs[slot].wake = clock_ns() + delay * 1000000;
        return;
    }
    if g_fetch.jobs[slot].deliver_failure {
        // The first mutation already failed. Deliver the rejection at the
        // original await so catch/finally run without retrying the write.
        g_fetch.jobs[slot].deliver_failure = false;
        submit_fetch(slot, 0, "", -3);
        return;
    }
    // Only a single successful KV operation can be represented.
    if op == 4 || g_fetch.jobs[slot].shard >= 0 { g_fetch.jobs[slot].can_memoize = false; }
    var job = g_fetch.jobs[slot];
    if job.expected >= 0 {
        let held = pool_slot_slice(g_pending, slot);
        if op != 4 || c.len == 0 || (c[0] != 'c' && c[0] != 'v' && c[0] != 'a' && c[0] != 'g' && c[0] != 'l') ||
            (job.read_only && c[0] == 'c') ||
            held[..job.binding_len] != a || held[job.binding_len..] != b {
            if job.predecessor >= 0 { discard_snapshot(slot); return; }
            submit_fetch(slot, 0, "", -3);
            return;
        }
        pool_slot_consume(g_pending, slot, held.len);
        if c[0] == 'a' && job.predecessor < 0 {
            g_fetch.jobs[slot].expected = -1;
            submit_fetch(slot, 0, "", 0);
            return;
        }
    }
    if op == 4 && job.expected < 0 { job.read_only = c.len > 0 && (c[0] == 'r' || c[0] == 'p'); }
    if !rt_scriptw_bound(job.worker, a, op == 4) {
        g_fetch.jobs[slot].can_memoize = false;
        submit_fetch(slot, 0, "", -2);
        return;
    }
    let w = g_rt.workers[job.worker];
    job.shard = state_shard_index(g_rt.str_buf[w.name_off..w.name_off + w.name_len], a, b);
    g_fetch.sequence += 1;
    job.order = g_fetch.sequence;
    job.offered_id = transfer.cache_id;
    job.op = op;
    job.same_read = false;
    job.external_version = -1;
    job.binding_len = a.len;
    job.key_end = a.len + b.len;
    if op == 1 {
        g_fetch.kv_bridge_reads += 1;
        if memo_row(slot, job, a, b) { return; }
    }
    // Register before making the job visible or dropping a lane pin.
    // Keep it registered across all operations until release or failure.
    if op == 4 && job.memory_db < 0 && g_srv.script_idle_ms > 0 && g_memo.enabled && !g_storage.memory_mode {
        job.memory_db = ensure_state_shard(g_storage, job.shard);
        if job.memory_db < 0 { submit_fetch(slot, 0, "", -3); return; }
        if transfer.observer >= 0 {
            assert(transfer.observer == job.memory_db);
            job.expected = transfer.expected;
            job.read_only = true;
        }
        sql_memory_pending(job.memory_db, 1);
    }
    if (op == 2 || op == 3) && g_srv.script_idle_ms > 0 && g_memo.enabled && !g_storage.memory_mode {
        job.write_db = ensure_state_shard(g_storage, job.shard);
        if job.write_db < 0 { submit_fetch(slot, 0, "", -3); return; }
        sql_pending_write(job.write_db, 1);
    }
    job.state = FETCH_WAIT;
    pool_slot_append(g_pending, slot, a);
    pool_slot_append(g_pending, slot, b);
    if op == 2 || op == 4 { pool_slot_append(g_pending, slot, c); }
    if job.can_memoize && op != 1 {
        if g_pending.slots[slot].len > MEMO_INPUT { job.can_memoize = false; }
        else {
            pool_slot_append(g_pending, scratch_slot(slot), a);
            pool_slot_append(g_pending, scratch_slot(slot), b);
            if op == 2 { pool_slot_append(g_pending, scratch_slot(slot), c); }
        }
    }
    g_fetch.jobs[slot] = job;
}

// A callback owns its entity between snapshot and commit. Let its commit
// pass waiting snapshots without holding a SQLite transaction or CPU permit.
fn memory_blocked(slot: i64, job: FetchJob) -> bool {
    if job.discarded { return true; }
    if job.predecessor >= 0 && !pending_commit(slot) { return true; }
    if job.op != 4 || job.expected >= 0 { return false; }
    if job.memory_db >= 0 && sql_memory_pinned(job.memory_db) != 0 { return true; }
    for i in job_span() {
        let other = g_fetch.jobs[i];
        if (other.expected >= 0 || (other.op == 4 && other.state == FETCH_IO)) && other.worker == job.worker && other.shard == job.shard &&
           other.binding_len == job.binding_len && other.key_end == job.key_end &&
           pool_slot_slice(g_pending, i)[..job.key_end] == pool_slot_slice(g_pending, slot)[..job.key_end] {
            return true;
        }
    }
    return false;
}

// Preserve bridge arrival order. Only consecutive operations of the same
// kind can share a batch, so a read never crosses a pending mutation.
fn next_waiter(shard: i64) -> i64 {
    var first: i64 = -1;
    for i in job_span() {
        let job = g_fetch.jobs[i];
        if job.state == FETCH_WAIT && job.shard == shard &&
            (first < 0 || job.order < g_fetch.jobs[first].order) && !memory_blocked(i,job) { first = i; }
    }
    return first;
}

fn pending_commit(slot: i64) -> bool {
    if slot < 0 { return false; }
    let job = g_fetch.jobs[slot];
    return job.op == 4 && job.expected >= 0 && pool_slot_slice(g_pending,slot)[job.key_end] == 'c';
}

// Return true only if we need a wakeup to collect this batch.
fn start_batch(shard: i64) -> bool {
    var slot = next_waiter(shard);
    if slot < 0 { return true; }
    if g_fetch.jobs[slot].op == 4 {
        let job = g_fetch.jobs[slot];
        let w = g_rt.workers[job.worker];
        let db = ensure_state_shard(g_storage, shard);
        if db >= 0 && memo_memory_point(slot, job, pool_slot_slice(g_pending, slot)) { return false; }
        var request = SqlJob { db: db, token: shard, write: false, memory: true,
            floor: g_storage.shard_versions[shard], expected: job.expected, name_len: w.name_len,
            binding_len: job.binding_len, key_end: job.key_end, batch: [], .. };
        g_fetch.jobs[slot].position = 0;
        g_fetch.jobs[slot].state = FETCH_IO;
        // Never delay an isolated commit. Only group already runnable
        // callbacks, stopping at the first other operation in shard order.
        if pending_commit(slot) && pending_commit(next_waiter(shard)) {
            request.memory = false;
            request.write = true;
            var i = slot;
            loop {
                let part = g_fetch.jobs[i];
                let owner = g_rt.workers[part.worker];
                let size = 24 + owner.name_len + g_pending.slots[i].len;
                if request.group_count > 0 && (request.batch.len + size > WRITE_GROUP_BYTES || request.group_count == SYNC_LANE) { break; }
                var revision = part.expected;
                if part.predecessor >= 0 {
                    let parent = g_fetch.jobs[part.predecessor];
                    assert(parent.state == FETCH_IO && parent.position < request.group_count);
                    revision = -2 - parent.position;
                }
                add_memory_commit(request.batch, g_rt.str_buf[owner.name_off..owner.name_off + owner.name_len],
                    pool_slot_slice(g_pending, i), part.binding_len, part.key_end, revision);
                g_fetch.jobs[i].position = request.group_count;
                g_fetch.jobs[i].state = FETCH_IO;
                request.group_count += 1;
                i = next_waiter(shard);
                if !pending_commit(i) { break; }
            }
        }
        if request.group_count < 2 {
            request.memory = true;
            request.write = false;
            request.group_count = 0;
            request.batch.clear();
            request.batch.append(g_rt.str_buf[w.name_off..w.name_off + w.name_len]);
            request.batch.append(pool_slot_slice(g_pending, slot));
        }
        // A lookup in an idle shard takes less time than waking a SQL thread
        // and being woken by it. Commits wait for the disk, so never here.
        if LOCAL_STORAGE && db >= 0 && request.memory && memory_lookup(pool_slot_slice(g_pending, slot)[job.key_end..]) {
            var rows: u8[>..] = [];
            var memory = MemoryResult {};
            let ok = run_memory(request, memory, rows);
            g_fetch.inline_reads += 1;
            finish_batch(shard, ok, if ok { rows[..] } else { "" }, memory);
            return false;
        }
        if db < 0 || !enqueue_sql(copy(request)) {
            finish_batch(shard, false, "", MemoryResult {});
            return false;
        }
        g_fetch.busy[shard] = true;
        return true;
    }
    let write = g_fetch.jobs[slot].op != 1;
    var slots: i64[>..] = [];
    var payload_bytes: i64 = 0;
    while slot >= 0 && g_fetch.jobs[slot].op != 4 && (g_fetch.jobs[slot].op != 1) == write {
        payload_bytes += g_pending.slots[slot].len;
        if write && slots.len > 0 && payload_bytes > WRITE_GROUP_BYTES { break; }
        g_fetch.jobs[slot].state = FETCH_IO;
        g_fetch.jobs[slot].position = slots.len;
        slots.push(slot);
        slot = next_waiter(shard);
    }
    let db = ensure_state_shard(g_storage, shard);
    // Capture before the read so an intervening commit can only cause a miss.
    if !write && g_memo.enabled {
        let version = memo_version(shard);
        for i in slots { g_fetch.jobs[i].external_version = version; }
    }
    var batch: u8[>..] = [];
    if write { g_kv_cache.writes[shard] += 1; kv_batch_begin(batch, g_storage.shard_versions[shard], slots.len); }
    var p = SqlParams {};
    // Identical adjacent gets can share one observation of the row.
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
        // An uninterrupted run of mutations of one key has only one
        // observable value. Reserve every version, persist the last row,
        // and acknowledge all callers together after the full-sync commit.
        if write && job.position + 1 < slots.len {
            let j = slots[job.position + 1];
            let after = g_fetch.jobs[j];
            if after.worker == job.worker && after.binding_len == job.binding_len &&
                after.key_end == job.key_end && pool_slot_slice(g_pending, j)[..after.key_end] == data[..job.key_end] {
                continue;
            }
        }
        prev = i;
        kv_params(p, g_rt.str_buf[w.name_off..w.name_off + w.name_len], data[..job.binding_len], data[job.binding_len..job.key_end]);
        if write {
            let val = data[job.key_end..];
            if job.op == 2 && val.len >= 2 && val[0] == 0 {
                var raw: u8[>..] = [];
                let enc = kv_decode(val, raw);
                kv_write_params(p, raw[..], enc, false, slots.len - 1 - job.position);
            } else {
                kv_write_params(p, val, if job.op == 3 { "json" } else { "text" },
                    job.op == 3, slots.len - 1 - job.position);
            }
            sql_batch_add(batch, KV_UPSERT_SQL, p);
        } else {
            g_fetch.kv_selects += 1;
            sql_batch_add(batch, "SELECT value, encoding FROM worker_kv WHERE worker = ? AND binding = ? AND key = ? AND deleted = 0", p);
        }
    }
    if write {
        for i in slots { pool_slot_consume(g_pending, i, g_pending.slots[i].len); }
        kv_batch_end(batch);
    }
    if LOCAL_STORAGE && db >= 0 && !write {
        var rows: u8[>..] = [];
        let ok = db_batch(db, false, batch[..], rows);
        g_fetch.inline_reads += 1;
        finish_batch(shard, ok, if ok { rows[..] } else { "" }, MemoryResult {});
        return false;
    }
    let rc = if db < 0 { -1 } else { dd_db_submit(db, shard, if write { 1 } else { 0 }, batch[..]) };
    if rc < 0 {
        finish_batch(shard, false, "", MemoryResult {});
        return false;
    }
    g_fetch.busy[shard] = true;
    return rc == 0;
}

fn finish_memory(slot: i64, ok: bool, data: const u8[:], expected: i64) {
    var point_id: i64 = 0;
    let version = if ok { expected } else { -1 };
    g_fetch.jobs[slot].expected = version;
    var reply: u8[>..] = [];
    if ok {
        reply.append(data);
        let job = g_fetch.jobs[slot];
        let w = g_rt.workers[job.worker];
        let args = pool_slot_slice(g_pending, slot);
        let kind = args[job.key_end];
        if job.external_version >= 0 {
            let saved = memo_save_point(job,args,data);
            if kind == 'p' { point_id = saved; }
        }
        if kind == 'b' || kind == 'u' || kind == 'c' {
            scriptw_memory_reply(g_rt.str_buf[w.name_off..w.name_off + w.name_len], args[..job.binding_len],
                args[job.binding_len..job.key_end], version, reply, false);
        }
        if g_rt.ws_out.len > 0 { pool_flush_ws_actions(g_pool); }
    }
    if slot >= fetch_slots { finish_commit(slot, ok, reply[..]); return; }
    let size = g_pending.slots[slot].len;
    if version < 0 { pool_slot_consume(g_pending, slot, size); }
    else { g_pending.slots[slot].len = g_fetch.jobs[slot].key_end; }
    if ok { submit_fetch_reply(slot, 0, reply[..], 0, point_id, false); }
    else { submit_fetch(slot, 0, "", -3); }
}

fn finish_batch(shard: i64, ok: bool, data: const u8[:], memory: MemoryResult) {
    g_fetch.busy[shard] = false;
    var slots: i64[SYNC_LANE+DETACHED] = [0; SYNC_LANE+DETACHED];
    var count: i64 = 0;
    for i in job_span() {
        let job = g_fetch.jobs[i];
        if job.state == FETCH_IO && job.reader < 0 && job.shard == shard {
            slots[job.position] = i;
            count += 1;
        }
    }
    let first = slots[0];
    if ok && memory.committed > g_fetch.max_group { g_fetch.max_group = memory.committed; }
    if g_fetch.jobs[first].op == 4 {
        if ok {
            g_storage.shard_versions[shard] = memory.floor;
            g_storage.committed_commands += memory.committed;
            if memory.committed > 1 { g_storage.memory_group_commits += 1; }
        }
        var cursor: i64 = 0;
        for i in count {
            let slot = slots[i];
            release_successor(slot,if ok { memory.revisions[i] } else { -1 });
            if g_fetch.jobs[slot].discarded {
                if ok && count > 1 {
                    let size = get_u32_le(data,cursor);
                    assert(size == 0xffffffff);
                    cursor += 4;
                }
                discard_snapshot(slot);
                continue;
            }
            if count == 1 || !ok {
                finish_memory(slots[i],ok,data,memory.expected);
            } else {
                let size = get_u32_le(data,cursor);
                cursor += 4;
                if size == 0xffffffff { finish_memory(slots[i],false,"",-1); }
                else {
                    finish_memory(slots[i],true,data[cursor..cursor+size],-1);
                    cursor += size;
                }
            }
        }
        return;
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
        for i in count {
            let slot = slots[i];
            let job = g_fetch.jobs[slot];
            if !committed { g_fetch.jobs[slot].can_memoize = false; }
            if !job.replay_write {
                submit_fetch(slot, 0, "", if committed { -4 } else { -3 });
            } else if committed {
                complete_fetch(slot, -2, "", "", "");
            } else {
                // Recreate the suspended frame only on failure.
                let w = g_rt.workers[job.worker];
                g_fetch.jobs[slot].replay_write = false;
                g_fetch.jobs[slot].deliver_failure = true;
                let input = pool_slot_slice(g_pending, scratch_slot(slot));
                submit_fetch(slot, w.scriptw_id, input[..job.request_bytes], 0);
            }
        }
        return;
    }
    var found = false;
    var absent = false;
    var encoded: u8[>..] = [];
    var generation: i64 = 0;
    for i in count {
        let slot = slots[i];
        let job = g_fetch.jobs[slot];
        if !job.same_read {
            let valid = ok && sql_batch_next(data, off, res) && res.col_count == 2;
            found = valid && res.row_count == 1;
            absent = valid && res.row_count == 0;
            if found {
                encoded.clear();
                kv_reply(sql_cell_bytes(res, 0, 0), sql_cell_bytes(res, 0, 1), encoded);
                generation = memo_save_row(job, pool_slot_slice(g_pending, slot), encoded[..], false);
            } else if absent {
                let _ = memo_save_row(job, pool_slot_slice(g_pending, slot), "", true);
            }
        }
        pool_slot_consume(g_pending, slot, g_pending.slots[slot].len);
        if found {
            g_fetch.jobs[slots[i]].read_version = g_storage.shard_versions[shard];
            submit_kv_read(slot, encoded[..], generation, false);
        } else {
            g_fetch.jobs[slots[i]].can_memoize = false;
            // Absence can be reused by the lane like a value, but a failed
            // read says nothing about the key.
            g_fetch.jobs[slot].missing = absent;
            submit_fetch(slot, 0, "", -2);
        }
    }
}

// Interrupt active native code without taking the embedding library lock.
// Never cancel an operation already submitted to SQLite.
fn fetch_wait_ms(maximum: i64) -> i64 {
    var delay = maximum;
    for job in g_fetch.jobs {
        if job.state == FETCH_OUTBOUND && !job.interrupted {
            delay = executor::wait_ms(job.wake, executor::wait_ms(job.deadline, delay));
        }
        if job.state == FETCH_TIMER || job.state == FETCH_WRITE { delay = executor::wait_ms(job.wake, delay); }
        if job.state == FETCH_TIMER || job.state == FETCH_WRITE || job.state == FETCH_WAIT || job.state == FETCH_COMMITS ||
            (job.state == FETCH_RUNNING && !job.interrupted) {
            delay = executor::wait_ms(job.deadline, delay);
        }
    }
    return delay;
}

fn wake_fetches() {
    for slot in fetch_slots {
        let job = g_fetch.jobs[slot];
        if job.state == FETCH_OUTBOUND && !job.interrupted && (executor::expired(job.wake) || executor::expired(job.deadline)) {
            cancel_transfer(slot);
            g_fetch.jobs[slot].interrupted = true;
            continue;
        }
        if job.state == FETCH_WRITE {
            let conn = g_pool.conns[job.conn];
            if conn.handle != job.stream_handle || executor::expired(job.wake) || executor::expired(job.deadline) {
                submit_fetch(slot, 0, "", -3);
            } else {
                pool_flush_write(g_pool, job.conn);
                if !g_pool.conns[job.conn].active { submit_fetch(slot, 0, "", -3); }
                else if g_pool.slots[conn.out_slot].len == 0 { submit_fetch(slot, 0, "", 0); }
            }
            continue;
        }
        if job.state == FETCH_TIMER && (executor::expired(job.wake) || executor::expired(job.deadline)) {
            submit_fetch(slot, 0, "", 0);
            continue;
        }
        if job.state == FETCH_RUNNING && !job.interrupted && executor::expired(job.deadline) {
            dd_guest_interrupt(slot,1);
            g_fetch.jobs[slot].interrupted = true;
        }
        if job.state == FETCH_COMMITS && executor::expired(job.deadline) { submit_fetch(slot, 0, "", -3); continue; }
        if job.state != FETCH_WAIT { continue; }
        if job.discarded { discard_snapshot(slot); continue; }
        if !executor::expired(job.deadline) { continue; }
        if job.predecessor >= 0 { discard_snapshot(slot); continue; }
        release_successor(slot,-1);
        pool_slot_consume(g_pending, slot, g_pending.slots[slot].len);
        g_fetch.jobs[slot].expected = -1;
        if job.replay_write { complete_fetch(slot, -1, "", "", ""); }
        else { submit_fetch(slot, 0, "", -3); }
    }
}

fn expire_idle_fetches() {
    if g_srv.script_idle_ms == 0 { return; }
    script_expire_paused();
    let now = clock_ns();
    let cutoff = now - g_srv.script_idle_ms * 1000000;
    var resident: i64 = 0;
    for i in fetch_slots { if g_fetch.idle_since[i] != 0 { resident += 1; } }
    // A burst can leave an instance in every slot. Release the oldest soon.
    while resident > SCRIPTW_SLOTS {
        var oldest: i64 = -1;
        for i in fetch_slots {
            let idle = g_fetch.idle_since[i];
            if idle != 0 && (oldest < 0 || idle < g_fetch.idle_since[oldest]) { oldest = i; }
        }
        if g_fetch.idle_since[oldest] > now - EXTRA_IDLE_NS { break; }
        let worker = g_fetch.jobs[oldest].worker;
        script_evict(oldest, g_rt.workers[worker].active && g_rt.workers[worker].scriptw_id == script_keys[oldest]);
        g_fetch.idle_since[oldest] = 0;
        resident -= 1;
    }
    for i in fetch_slots {
        let idle = g_fetch.idle_since[i];
        if idle == 0 || g_fetch.jobs[i].state != FETCH_FREE { continue; }
        let worker = g_fetch.jobs[i].worker;
        let current = g_rt.workers[worker].active && g_rt.workers[worker].scriptw_id == script_keys[i];
        if idle <= cutoff || !current {
            script_evict(i,current);
            g_fetch.idle_since[i] = 0;
        }
    }
}

fn poll_batch(rows: u8[>..]&) -> bool {
    rows.clear();
    var memory = MemoryResult {};
    let done = dd_db_poll(rows, memory);
    if done == -1 { return false; }
    let token = if done >= 0 { done } else { -2 - done };
    // Reader completion
    if token >= STATE_SHARDS {
        let slot = token - STATE_SHARDS;
        let reader = g_fetch.jobs[slot].reader;
        assert(reader >= 0);
        g_fetch.jobs[slot].reader = -1;
        release_reader(reader);
        finish_memory(slot, done >= 0, rows[..], memory.expected);
        return true;
    }
    finish_batch(token, done >= 0, rows[..], memory);
    return true;
}

// Synchronous service calls, upgrades and list operations may visit any
// shard. Wait only for borrowed SQLite connections, never unrelated HTTP.
fn finish_storage_batches() {
    var rows: u8[>..] = [];
    while batch_in_progress() {
        if !poll_batch(rows) { sleep_ms(1); }
    }
}

fn batch_in_progress() -> bool {
    if g_fetch.active + detached_count > 0 {
        for job in g_fetch.jobs { if job.reader >= 0 { return true; } }
        for busy in g_fetch.busy { if busy { return true; } }
    }
    return false;
}

fn pump_fetches() {
    pump_encodings();
    expire_idle_fetches();
    var a: u8[>..] = [];
    while g_fetch.active + detached_count > 0 {
        if transfer_count > 0 {
            let result, ready = qpoll<TransferResult>();
            if ready {
                let active = finish_transfer(result.slot);
                let lane = active.lane;
                let timed_out = executor::expired(g_fetch.jobs[lane].wake);
                g_fetch.jobs[lane].interrupted = false;
                if timed_out { submit_fetch(lane, 0, "{\"timeout\":true}", 0); }
                else { submit_fetch(lane, 0, result.bytes[..], 0); }
                continue;
            }
        }
        let reply, ok = qpoll<ScriptResult>();
        if ok {
            if reply.op != SCRIPTW_RELEASE_READ { g_fetch.jobs[reply.lane].busy_ns += reply.busy_ns; }
            g_fetch.local_reads += reply.local_reads;
            g_fetch.local_points += reply.local_points;
            let end = reply.first + reply.second;
            handle_bridge(reply.lane, reply.op, reply.transfer, reply.data[..reply.first],
                reply.data[reply.first..end], reply.data[end..]);
            if reply.transfer.observer >= 0 { let _ = sql_memory_unpin(reply.transfer.observer); }
            continue;
        }
        if poll_batch(a) { continue; }
        wake_fetches();
        if g_fetch.active + detached_count > 1 { pipeline_updates(); }
        var retry = false;
        // A shard with no eligible waiter cannot become runnable until
        // another completion arrives. Scan it once per pass.
        var checked: bool[32] = [false; 32];
        for i in job_span() {
            let job = g_fetch.jobs[i];
            if job.state != FETCH_WAIT { continue; }
            if g_fetch.busy[job.shard] {
                if job.op == 4 { parallel_read(i, job); }
            } else if !checked[job.shard] {
                checked[job.shard] = true;
                if !start_batch(job.shard) { retry = true; }
            }
        }
        if !retry { break; }
    }
}

fn cancel_disconnected_fetch(conn: i64) {
    for slot in fetch_slots {
        let job = g_fetch.jobs[slot];
        if job.state == FETCH_OUTBOUND && job.conn == conn {
            cancel_transfer(slot);
            g_fetch.jobs[slot].interrupted = true;
        }
    }
}

fn watch_fetch_writes(poll: tcp::PollSet&) {
    for job in g_fetch.jobs {
        if job.state == FETCH_OUTBOUND && job.conn >= 0 && !job.interrupted {
            tcp::watch_disconnect(poll, g_pool.conns[job.conn].handle);
        }
        if job.state == FETCH_WRITE { tcp::watch_write(poll, job.stream_handle); }
    }
}

fn drain_fetches() {
    var poll = tcp::PollSet {};
    while g_fetch.active + detached_count > 0 {
        pump_fetches();
        if g_fetch.active + detached_count == 0 { break; }
        tcp::reset(poll);
        tcp::watch(poll, g_fetch.fd, false);
        watch_fetch_writes(poll);
        let _n = tcp::wait(poll, fetch_wait_ms(250));
        let _fd = tcp::completion_fd();
    }
}

// The primary handle belongs to the shard's ordered queue. When it is
// occupied, independent Memory snapshots may use either read-only handle.
// Do not bypass an older request or a reservation for this entity.
fn parallel_read(slot: i64, job: FetchJob) {
    if g_storage.memory_mode || pending_commit(slot) || memory_blocked(slot,job) { return; }
    let data = pool_slot_slice(g_pending,slot);
    for other, i in g_fetch.jobs {
        if other.state == FETCH_WAIT && other.op == 4 && other.worker == job.worker &&
           other.order < job.order && other.binding_len == job.binding_len && other.key_end == job.key_end &&
           pool_slot_slice(g_pending,i)[..job.key_end] == data[..job.key_end] { return; }
    }
    let reader = borrow_reader(g_storage,job.shard);
    if reader < 0 { return; }
    let w = g_rt.workers[job.worker];
    var batch: u8[>..] = [];
    batch.append(g_rt.str_buf[w.name_off..w.name_off+w.name_len]);
    batch.append(data);
    // The slot token is disjoint from normal shard completions.
    if !submit_reader(reader,slot,job.shard,job.expected,w.name_len,job.binding_len,job.key_end,batch[..]) {
        release_reader(reader);
        return;
    }
    g_fetch.jobs[slot].state = FETCH_IO;
    g_fetch.jobs[slot].reader = reader;
    g_fetch.parallel_reads += 1;
}

// A callback can start from an immutable staged point while a prior
// commit is flushing. All other reads wait. A second lookup, abort or
// validation also waits until the previous revision is durable.
fn pipeline_updates() {
    for parent, i in g_fetch.jobs {
        if (parent.state != FETCH_WAIT && parent.state != FETCH_IO) || parent.successor >= 0 ||
            parent.discarded || !pending_commit(i) { continue; }
        let args = pool_slot_slice(g_pending,i);
        if args.len - parent.key_end > MEMO_OUTPUT { continue; }
        var slot: i64 = -1;
        for job, j in g_fetch.jobs {
            if job.state != FETCH_WAIT || job.expected >= 0 || job.op != 4 || j == parent.parent ||
                job.worker != parent.worker || job.shard != parent.shard ||
                job.binding_len != parent.binding_len || job.key_end != parent.key_end ||
                (slot >= 0 && job.order >= g_fetch.jobs[slot].order) { continue; }
            if pool_slot_slice(g_pending,j)[..job.key_end] == args[..parent.key_end] { slot = j; }
        }
        if slot < 0 { continue; }
        let child = g_fetch.jobs[slot];
        let query = pool_slot_slice(g_pending,slot)[child.key_end..];
        if query.len == 0 || query[0] != 'u' || script_owners[slot] < 0 { continue; }
        var doc: json::Node[>..] = [];
        var text: u8[>..] = [];
        let command, values = memory_frame(args[parent.key_end+1..]);
        let root, err = json::parse(command,doc,text);
        var key: u8[>..] = [];
        var value: u8[>..] = [];
        if err.len > 0 || !root || !staged_point(root,values,key,value) || query[1..] != key[..] { continue; }
        var snapshot: u8[>..] = [];
        update_snapshot(key[..],value[..],snapshot);
        g_fetch.jobs[i].successor = slot;
        g_fetch.jobs[slot].predecessor = i;
        g_fetch.pipelined += 1;
        // The provisional lease is replaced by the verified revision
        // before any SQL operation, including inside the same group.
        finish_memory(slot,true,snapshot[..],parent.expected);
    }
}

fn release_successor(slot: i64, revision: i64) {
    var current = slot;
    loop {
        let child = g_fetch.jobs[current].successor;
        if child < 0 { return; }
        g_fetch.jobs[current].successor = -1;
        g_fetch.jobs[child].predecessor = -1;
        if revision >= 0 {
            g_fetch.jobs[child].expected = revision;
            return;
        }
        g_fetch.jobs[child].discarded = true;
        current = child;
    }
}

fn discard_snapshot(slot: i64) {
    // Drop the suspended instance as well as its response. A callback
    // may have copied a provisional value into a module global.
    script_evict(slot);
    complete_fetch(slot,-1,"Memory predecessor failed","","");
}
