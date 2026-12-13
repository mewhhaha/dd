// One poll turn admits at most one request per socket to a group. The server
// drains the group before deploying or reusing a connection. JS runs in
// parallel, while Goose alone owns routing, storage, and socket writes.
import std;
import base64;
import dd_common;
import dd_http;
import dd_conn;
import dd_worker;
import dd_storage;
import scriptw.host;

const SCRIPTW_SLOTS: i64 = 8;
const SCRIPTW_INPUT_LIMIT: i64 = 8 << 20;

struct FetchJob {
    worker: i64 = -1,
    conn: i64 = -1,
    head: bool = false,
    keep: bool = false,
    input: Span = Span {},
    status: i64 = 0,
    done: bool = false,
}

struct PendingWrite {
    slot: i64 = -1,
    shard: i64 = -1,
    binding: Span = Span {},
    key: Span = Span {},
    value: Span = Span {},
    deleted: bool = false,
}

root struct FetchQueue {
    jobs: FetchJob[>..] = [],
    input: u8[>..] = [],
    writes: PendingWrite[>..] = [],
    bytes: u8[>..] = [],
    parallel_requests: i64 = 0,
}

var g_fetch = FetchQueue {};

fn queue_fetch(cidx: i64, worker: i64, url: const u8[:], req: const HttpRequest&) {
    let head = req.method[..] == "HEAD";
    let start = g_fetch.input.len;
    if !scriptw_request(req, req.method[..], url, g_fetch.input) {
        g_fetch.input.resize(start, 0);
        send_error(cidx, ERR_BAD_REQUEST, "invalid request header", head, req.keep_alive);
        return;
    }
    g_rt.workers[worker].reuse_count += 1;
    g_fetch.jobs.push(FetchJob {
        worker: worker, conn: cidx, head: head, keep: req.keep_alive,
        input: Span { off: start, len: g_fetch.input.len - start }
    });
    if g_fetch.jobs.len == SCRIPTW_SLOTS || g_fetch.input.len >= SCRIPTW_INPUT_LIMIT { drain_fetches(); }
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

fn save_write_field(bytes: const u8[:]) -> Span {
    let field = Span { off: g_fetch.bytes.len, len: bytes.len };
    g_fetch.bytes.append(bytes);
    return field;
}

fn queue_write(slot: i64, binding: const u8[:], key: const u8[:], value: const u8[:], deleted: bool) {
    let worker = g_fetch.jobs[slot].worker;
    g_fetch.jobs[slot].status = -3; // resolve as failed unless COMMIT succeeds
    if !rt_scriptw_bound(worker, binding) { return; }
    let w = g_rt.workers[worker];
    let name = g_rt.str_buf[w.name_off..w.name_off + w.name_len];
    let shard = state_shard_index(name, binding, key);
    let b = save_write_field(binding);
    let k = save_write_field(key);
    var v = Span {};
    if !deleted { v = save_write_field(value); }
    g_fetch.writes.push(PendingWrite { slot: slot, shard: shard, binding: b, key: k, value: v, deleted: deleted });
}

// Every slot has reached a suspension or finished. Reads in this round have
// observed the previous commit. Apply writes in admission order per shard.
fn commit_fetch_writes() {
    for i in g_fetch.writes.len {
        let shard = g_fetch.writes[i].shard;
        if shard < 0 { continue; }
        var group = kv_group_begin(g_storage, shard);
        for j in i..g_fetch.writes.len {
            let item = g_fetch.writes[j];
            if item.shard != shard { continue; }
            let w = g_rt.workers[g_fetch.jobs[item.slot].worker];
            kv_group_write(g_storage, group, g_rt.str_buf[w.name_off..w.name_off + w.name_len],
                g_fetch.bytes[item.binding.off..item.binding.off + item.binding.len],
                g_fetch.bytes[item.key.off..item.key.off + item.key.len],
                g_fetch.bytes[item.value.off..item.value.off + item.value.len],
                if item.deleted { "json" } else { "text" }, item.deleted);
        }
        let ok = kv_group_finish(g_storage, group);
        for j in i..g_fetch.writes.len {
            let item = g_fetch.writes[j];
            if item.shard != shard { continue; }
            if ok { g_fetch.jobs[item.slot].status = -4; }
            g_fetch.writes[j].shard = -1;
        }
    }
    g_fetch.writes.clear();
    g_fetch.bytes.clear();
}

fn drain_fetches() {
    let count = g_fetch.jobs.len;
    if count == 0 { return; }
    if count > 1 { g_fetch.parallel_requests += count; }
    var active = count;
    var first = true;
    var a: u8[>..] = [];
    var b: u8[>..] = [];
    var c: u8[>..] = [];
    while active > 0 {
        // Dispatch background slots before executing slot zero inline.
        var op: i64 = -1;
        for offset in count {
            let slot = (offset + 1) % count;
            let job = g_fetch.jobs[slot];
            if job.done { continue; }
            let w = g_rt.workers[job.worker];
            let wasm = g_rt.str_buf[w.wasm_off..w.wasm_off + (if first { w.wasm_len } else { 0 })];
            let input = g_fetch.input[job.input.off..job.input.off + job.input.len];
            if slot == 0 {
                a.clear(); b.clear(); c.clear();
                op = dd_scriptw_step(wasm, input, job.status, a, b, c);
            } else if dd_scriptw_submit(slot, wasm, input, job.status) != 0 {
                send_error(job.conn, ERR_RUNTIME, "Scriptw worker unavailable", job.head, job.keep);
                g_fetch.jobs[slot].done = true;
                active -= 1;
            }
        }
        first = false;
        g_fetch.input.clear();
        for slot in count {
            let job = g_fetch.jobs[slot];
            if job.done { continue; }
            if slot != 0 {
                a.clear(); b.clear(); c.clear();
                op = dd_scriptw_collect(slot, a, b, c);
            }
            if op < 0 {
                finish_fetch(job, op, a[..], b[..], c[..]);
                g_fetch.jobs[slot].done = true;
                active -= 1;
                continue;
            }
            let off = g_fetch.input.len;
            g_fetch.jobs[slot].status = 0;
            if op == 2 || op == 3 {
                queue_write(slot, a[..], b[..], c[..], op == 3);
            } else if op == 0 {
                base64::encode(g_fetch.input, a[..]);
            } else if op == 4 {
                if !base64::decode(g_fetch.input, a[..]) { g_fetch.jobs[slot].status = -2; }
            } else {
                let rc = rt_scriptw_kv(job.worker, op as! i32, a[..], b[..], c[..], g_fetch.input);
                g_fetch.jobs[slot].status = rc;
            }
            g_fetch.jobs[slot].input = Span { off: off, len: g_fetch.input.len - off };
        }
        commit_fetch_writes();
    }
    g_fetch.jobs.clear();
}
