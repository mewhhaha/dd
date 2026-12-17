// Production ES responses. The event loop owns sockets and grants one
// stream pull at a time. Neither an HTTP transfer nor a codec owns the VM.
import std;
import os;
import dd_common;
import dd_http;
import dd_worker;
import dd_isolates;
import dd_conn;
import dd_encoding;
import http_encoding;
import dd_outbound;

struct JsReply {
    conn: i64,
    sid: i64,
    head: bool,
    keep: bool,
    choice: EncodingChoice,
    deadline: i64,
    cache: i64 = -1,
    ns_end: i64 = 0,
    url_end: i64 = 0,
    started: bool = false,
    pull: bool = false,
    encoding: bool = false,
    codec: i64 = 0,
    encoder: i64 = 0,
}

var js_replies: JsReply[>..] = [];
var js_keys = ConnPool {};

fn start_js_http(cidx: i64, worker: i64, url: const u8[:], req: const HttpRequest&, ns: const u8[:]) {
    let c = g_pool.conns[cidx];
    let sid = rt_start_stream_fetch(worker, req.method[..], url, req, false, c.handle);
    var job = JsReply { conn: cidx, sid: sid, head: req.method[..] == "HEAD", keep: req.keep_alive,
        choice: encoding_request(req), deadline: clock_ns() + 30000000000, .. };
    // Only cacheable GETs need request fields after suspension.
    if ns.len > 0 && !job.head {
        let raw = pool_slot_slice(g_pool, c.in_slot);
        let end = find_sub(raw, "\r\n\r\n", 0);
        if end >= 0 {
            job.cache = pool_alloc_slot(js_keys, 1024);
            job.ns_end = ns.len;
            job.url_end = ns.len + url.len;
            pool_slot_append(js_keys, job.cache, ns);
            pool_slot_append(js_keys, job.cache, url);
            pool_slot_append(js_keys, job.cache, raw[..end + 4]);
        }
    }
    g_pool.conns[cidx].mode = CONN_STREAM;
    g_pool.conns[cidx].stream_id = sid;
    js_replies.push(job);
}

fn js_reply_index(sid: i64) -> i64 {
    for job, i in js_replies { if job.sid == sid { return i; } }
    return -1;
}

fn release_js(i: i64) {
    let job = js_replies[i];
    if job.cache >= 0 { pool_free_slot(js_keys, job.cache); }
    if job.codec > 0 && !job.encoding {
        encoder_drop(job.encoder);
        g_encoding.reserved -= 1;
    }
    let last = js_replies.pop();
    if i < js_replies.len { js_replies[i] = last; }
}

fn end_js_http(i: i64) {
    let job = js_replies[i];
    release_js(i);
    let idx = job.conn;
    let c = g_pool.conns[idx];
    if c.stream_id != job.sid { return; }
    g_pool.conns[idx].mode = CONN_HTTP;
    g_pool.conns[idx].stream_id = 0;
    let more = g_pool.slots[c.in_slot].len > 0;
    if !job.keep || (c.eof && !more) { g_pool.conns[idx].close_after_write = true; }
    if c.fetch_pending { return; }
    if more && job.keep { defer_fetch(idx); }
    else { pool_flush_write(g_pool, idx); }
}

fn fail_js_http(i: i64, message: const u8[:]) {
    let job = js_replies[i];
    pool_discard_upgrade(g_pool, job.conn);
    if job.started {
        // Never send a successful terminal chunk on a failed response.
        pool_close_conn(g_pool, job.conn);
    } else {
        send_error(job.conn, ERR_RUNTIME, message, job.head, job.keep);
        rt_stream_cancel(job.sid);
    }
    end_js_http(i);
}

fn js_metadata(i: i64, streaming: bool, payload: const u8[:]) {
    let job = js_replies[i];
    var status: i64 = 0;
    var fields: u8[>..] = [];
    var body: u8[>..] = [];
    var handle: u8[>..] = [];
    var err: u8[>..] = [];
    if !decode_response(payload, status, fields, body, handle, err) {
        fail_js_http(i, err[..]);
        return;
    }
    var wire: u8[>..] = [];
    if status == 101 {
        release_js(i);
        pool_finish_upgrade(g_pool, job.conn, handle[..]);
        return;
    }
    pool_discard_upgrade(g_pool, job.conn);
    if !streaming {
        if job.cache >= 0 {
            let key = pool_slot_slice(js_keys, job.cache);
            var req = HttpRequest {};
            if http_parse_headers(key[job.url_end..], req) == 1 {
                store_front(req, key[..job.ns_end], key[job.ns_end..job.url_end], status, fields[..], body[..]);
            }
        }
        if !prepare_buffered(job.conn, job.choice, status, fields[..], body[..], job.head, job.keep, wire) {
            pool_send_response(g_pool, job.conn, wire[..]);
        }
        end_js_http(i);
        return;
    }
    var vary = false;
    let coding = choose_encoding(job.choice, status, fields[..], vary);
    if coding > 0 && reserve_encoding() { js_replies[i].codec = coding; }
    if coding < 0 || (job.choice.required && js_replies[i].codec == 0) {
        http_write_response(if coding < 0 || !g_encoding.enabled { 406 } else { 503 }, "",
            "vary: Accept-Encoding\n", "", job.head, job.keep, wire);
        pool_send_response(g_pool, job.conn, wire[..]);
        rt_stream_cancel(job.sid);
        end_js_http(i);
        return;
    }
    var headers: u8[>..] = [];
    encoding_headers(fields[..], js_replies[i].codec, vary, headers);
    http_write_chunked_head(status, headers[..], job.keep, wire);
    pool_send_response(g_pool, job.conn, wire[..]);
    js_replies[i].started = true;
    js_replies[i].pull = true;
}

fn js_chunk(i: i64, last: bool, data: const u8[:]) {
    let job = js_replies[i];
    if job.codec > 0 && (last || data.len > 0) {
        var work = EncodeJob { sid: job.sid, slot: if last { ENCODE_JS_END } else { ENCODE_JS_PART },
            conn: job.conn, handle: g_pool.conns[job.conn].handle,
            codec: job.codec, encoder: job.encoder, .. };
        work.bytes.append(data);
        js_replies[i].encoding = true;
        js_replies[i].encoder = 0;
        g_encoding.pending += 1;
        assert(qput(work));
        return;
    }
    var wire: u8[>..] = [];
    if last { http_write_chunk_end(wire); }
    else if data.len > 0 { http_write_chunk(data, wire); }
    if wire.len > 0 { pool_send_response(g_pool, job.conn, wire[..]); }
    if last { end_js_http(i); }
    else { js_replies[i].pull = true; }
}

fn finish_js_encoding(done: const Encoded&, live: bool) {
    let i = js_reply_index(done.sid);
    if i < 0 {
        encoder_drop(done.encoder);
        g_encoding.reserved -= 1;
        return;
    }
    js_replies[i].encoding = false;
    js_replies[i].encoder = done.encoder;
    if !live || done.failed {
        if live { pool_close_conn(g_pool, done.conn); }
        release_js(i);
        return;
    }
    pool_send_response(g_pool, done.conn, done.wire[..]);
    if done.slot == ENCODE_JS_END { end_js_http(i); }
    else { js_replies[i].pull = true; }
}

fn js_wait_ms() -> i64 {
    if batch_in_progress() { return 250; }
    if g_rt.stream_out.len > 0 || g_rt.cancelled_streams.len > 0 { return 0; }
    for job in js_replies {
        let conn = g_pool.conns[job.conn];
        if conn.stream_id != job.sid || (job.pull && g_pool.slots[conn.out_slot].len == 0) { return 0; }
    }
    return if g_rt.active_streams > 0 || js_pending() { js_timer_wait(5) } else { 250 };
}

fn pump_js_http() {
    if js_replies.len == 0 && g_rt.stream_out.len == 0 && transfer_count == 0 && g_rt.active_streams == 0 && g_rt.cancelled_streams.len == 0 && !js_pending() && g_rt.ws_out.len == 0 { return; }
    // An ES continuation can synchronously use any storage shard. Publish
    // completed version floors before resuming it, and yield to any batch
    // that still owns a connection. Timers and suspended Scriptw fetches
    // without outstanding SQLite work do not prevent an ES turn.
    if batch_in_progress() {
        var rows: u8[>..] = [];
        while poll_batch(rows) {}
        if batch_in_progress() { return; }
    }
    rt_tick_streams();
    queue_script_wakes();
    var n = js_replies.len;
    while n > 0 {
        n -= 1;
        let job = js_replies[n];
        let conn = g_pool.conns[job.conn];
        if conn.stream_id != job.sid { release_js(n); continue; }
        if !job.started && clock_ns() >= job.deadline {
            fail_js_http(n, "worker fetch did not settle");
        } else if job.pull && g_pool.slots[conn.out_slot].len == 0 {
            js_replies[n].pull = false;
            stream_signal(job.sid, "__dd_stream_pull");
        }
    }
    var k: i64 = 0;
    while k < g_rt.stream_out.len {
        let act = g_rt.stream_out[k];
        k += 1;
        let i = js_reply_index(act.stream_id);
        if i < 0 { continue; }
        let job = js_replies[i];
        if g_pool.conns[job.conn].stream_id != act.stream_id { release_js(i); continue; }
        let data = g_rt.stream_out_buf[act.data_off..act.data_off + act.data_len];
        if act.kind == 1 || act.kind == 5 { js_metadata(i, act.kind == 1, data); }
        else if act.kind == 4 { fail_js_http(i, data); }
        else { js_chunk(i, act.kind == 3, data); }
    }
    g_rt.stream_out.clear();
    g_rt.stream_out_buf.clear();
    pool_flush_ws_actions(g_pool);
}

fn stop_js_http() {
    while js_replies.len > 0 { release_js(js_replies.len - 1); }
}
