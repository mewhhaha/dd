// The event loop reserves one queue place per buffered response or live
// encoder. Only one chunk per stream can be in flight, including its flush.
import std;
import os;
import dd_common;
import dd_conn;
import dd_http;
import http_encoding;
import runtime.notify;
import platform.tcp;

extern fn encoder_new(codec: i64) -> i64 = "dd_encoder_new";
extern fn encoder_write(ctx: i64, data: const u8[:], output: u8[:], finish: i64) -> i64 = "dd_encoder_write";
extern fn encoder_drop(ctx: i64) = "dd_encoder_drop";

const ENCODE_MIN: i64 = 1024;
const ENCODE_LIMIT: i64 = 16;
const ENCODE_BYTES: i64 = 16 << 20;
const ENCODE_BODY: i64 = -1;
const ENCODE_END: i64 = -2;
const ENCODE_STOP: i64 = -3;
const ENCODE_JS_PART: i64 = -4;
const ENCODE_JS_END: i64 = -5;

struct EncodeJob {
    sid: i64 = 0,
    slot: i64 = ENCODE_BODY,
    conn: i64 = -1,
    handle: i64 = -1,
    codec: i64 = 0,
    encoder: i64 = 0,
    status: i64 = 200,
    head: bool = false,
    keep: bool = false,
    vary: bool = false,
    required: bool = false,
    offset: i64 = 0,
    bytes: u8[>..] = [],
}

struct Encoded {
    sid: i64 = 0,
    slot: i64, conn: i64, handle: i64,
    encoder: i64 = 0,
    size: i64 = 0,
    failed: bool = false,
    wire: u8[>..] = [],
}

struct EncodingPool {
    enabled: bool = true,
    reserved: i64 = 0,
    pending: i64 = 0,
    buffered: i64 = 0,
    threads: i64[>..] = [],
}

var g_encoding = EncodingPool {};

fn encode_work(job: const EncodeJob&, result: Encoded&) {
    let finish = job.slot < 0 && job.slot != ENCODE_JS_PART;
    let ctx = if job.encoder == 0 { encoder_new(job.codec) } else { job.encoder };
    let body = job.bytes[job.offset..];
    var data: u8[>..] = [];
    // Space for an incompressible frame and codec flush overhead.
    data.resize(body.len + body.len / 8 + 1024, 0);
    let n = encoder_write(ctx, body, data[..], if finish { 1 } else { 0 });
    if finish || n < 0 { encoder_drop(ctx); }
    else { result.encoder = ctx; }
    if job.slot == ENCODE_BODY {
        let headers = job.bytes[..job.offset];
        var fields: u8[>..] = [];
        if n < 0 && job.required {
            http_write_response(503, "", "vary: Accept-Encoding\n", "", job.head, job.keep, result.wire);
        } else if n < 0 || (!job.required && n + 32 >= body.len) {
            encoding_headers(headers, 0, job.vary, fields);
            http_write_response(job.status, "", fields[..], body, job.head, job.keep, result.wire);
        } else {
            encoding_headers(headers, job.codec, job.vary, fields);
            http_write_response(job.status, "", fields[..], data[..n], job.head, job.keep, result.wire);
        }
    } else if n < 0 {
        // Headers are already on the wire. Never switch coding or emit a
        // successful terminal chunk after a failed stream operation.
        result.failed = true;
    } else {
        http_write_chunk(data[..n], result.wire);
        if finish { http_write_chunk_end(result.wire); }
    }
}

thread_fn encoding_worker() {
    loop {
        let job = qget<EncodeJob>();
        if job.slot == ENCODE_STOP { return; }
        var result = Encoded { sid: job.sid, slot: job.slot, conn: job.conn, handle: job.handle, size: job.bytes.len, .. };
        encode_work(job, result);
        assert(qput(result));
        dd_notify();
    }
}

fn reserve_encoding() -> bool {
    if !g_encoding.enabled || g_encoding.reserved >= ENCODE_LIMIT { return false; }
    if g_encoding.threads.len == 0 {
        qlimit<EncodeJob>(ENCODE_LIMIT);
        qlimit<Encoded>(ENCODE_LIMIT);
        for _ in 2 { g_encoding.threads.push(thread_spawn(encoding_worker)); }
    }
    g_encoding.reserved += 1;
    return true;
}

fn track_encoding(cidx: i64, slot: i64) {
    g_encoding.pending += 1;
    if slot < 0 {
        g_pool.conns[cidx].encoding_pending = true;
        g_pool.conns[cidx].fetch_pending = true;
    }
}

// Return true when the encoder owns the response. A busy pool never stalls
// HTTP admission. Fall back to identity only when the client allows it.
fn prepare_buffered(cidx: i64, choice: EncodingChoice, status: i64, headers: const u8[:],
    body: const u8[:], head: bool, keep: bool, wire: u8[>..]&) -> bool {
    if !choice.required && !g_encoding.enabled {
        http_write_response(status, "", headers, body, head, keep, wire);
        return false;
    }
    var vary = false;
    let codec = choose_encoding(choice, status, headers, vary);
    if head && body.len == 0 && codec > 0 && choice.required && g_encoding.enabled {
        // There is no representation to compress. Do not report the size
        // of a compressed empty frame for a stream of unknown length.
        var fields: u8[>..] = [];
        encoding_headers(headers, codec, vary, fields);
        http_write_response(status, "", fields[..], body, true, keep, wire);
        return false;
    }
    if codec > 0 && (body.len >= ENCODE_MIN || choice.required) &&
        g_encoding.buffered + headers.len + body.len <= ENCODE_BYTES && reserve_encoding() {
        var job = EncodeJob { conn: cidx, handle: g_pool.conns[cidx].handle, codec: codec,
            status: status, head: head, keep: keep, required: choice.required, vary: vary, offset: headers.len, .. };
        job.bytes.append(headers);
        job.bytes.append(body);
        g_encoding.buffered += job.bytes.len;
        track_encoding(cidx, ENCODE_BODY);
        assert(qput(job));
        return true;
    }
    if codec < 0 || (codec > 0 && choice.required) {
        http_write_response(if codec < 0 || !g_encoding.enabled { 406 } else { 503 }, "", "vary: Accept-Encoding\n", "", head, keep, wire);
    } else if vary {
        var fields: u8[>..] = [];
        encoding_headers(headers, 0, true, fields);
        http_write_response(status, "", fields[..], body, head, keep, wire);
    } else {
        http_write_response(status, "", headers, body, head, keep, wire);
    }
    return false;
}

fn send_worker_response(cidx: i64, req: const HttpRequest&, status: i64, headers: const u8[:], body: const u8[:]) {
    var wire: u8[>..] = [];
    if !req.keep_alive { g_pool.conns[cidx].close_after_write = true; }
    if !prepare_buffered(cidx, encoding_request(req), status, headers, body,
        req.method[..] == "HEAD", req.keep_alive, wire) {
        pool_send_response(g_pool, cidx, wire[..]);
    }
}

fn queue_stream_encoding(slot: i64, job: FetchJob, data: const u8[:]) {
    var work = EncodeJob { slot: slot, conn: job.conn, handle: job.stream_handle,
        codec: job.codec, encoder: job.encoder, keep: job.keep, .. };
    work.bytes.append(data);
    track_encoding(job.conn, slot);
    assert(qput(work));
}

fn pump_encodings() {
    while g_encoding.pending > 0 {
        let done, ok = qpoll<Encoded>();
        if !ok { break; }
        g_encoding.pending -= 1;
        let conn = g_pool.conns[done.conn];
        // TCP handles include a generation, so even descriptor reuse can't
        // send a late completion to a new connection.
        let live = conn.active && conn.handle == done.handle;
        if done.slot == ENCODE_JS_PART || done.slot == ENCODE_JS_END {
            finish_js_encoding(done, live);
            continue;
        }
        if done.slot >= 0 {
            if !live || done.failed {
                if live { pool_close_conn(g_pool, done.conn); }
                encoder_drop(done.encoder);
                submit_fetch(done.slot, 0, "", -3);
            } else {
                g_fetch.jobs[done.slot].encoder = done.encoder;
                send_stream_wire(done.slot, done.wire[..]);
            }
            continue;
        }
        g_encoding.reserved -= 1;
        if done.slot == ENCODE_BODY { g_encoding.buffered -= done.size; }
        if !live { continue; }
        g_pool.conns[done.conn].encoding_pending = false;
        g_pool.conns[done.conn].fetch_pending = false;
        if done.failed { pool_close_conn(g_pool, done.conn); continue; }
        pool_send_response(g_pool, done.conn, done.wire[..]);
        if g_pool.conns[done.conn].active && !conn.close_after_write && g_pool.slots[conn.in_slot].len > 0 {
            defer_fetch(done.conn);
        }
    }
}

fn stop_encodings() {
    var poll = tcp::PollSet {};
    while g_encoding.pending > 0 {
        pump_encodings();
        if g_encoding.pending == 0 { break; }
        tcp::reset(poll);
        tcp::watch(poll, g_fetch.fd, false);
        let _n = tcp::wait(poll, 250);
        let _fd = tcp::completion_fd();
    }
    for _ in g_encoding.threads { assert(qput(EncodeJob { slot: ENCODE_STOP, .. })); }
    for thread in g_encoding.threads { thread_wait(thread); }
}
