// Shared non-blocking TCP connection table, HTTP/1.1 + WebSocket transport,
// and JSON deploy/token serialization helpers for `dd_server` and `dd_dev_runtime`.

import std;
import os;
import json;
import base64;
import dd_common;
import dd_crypto;
import dd_http;
import dd_worker;
import dd_isolates;
import platform.tcp;

const CONN_HTTP: i64 = 0;
const CONN_WS: i64 = 1;
const CONN_STREAM: i64 = 2;
const WS_MESSAGE_LIMIT: i64 = 1048576;

struct ConnEntry {
    active: bool = false,
    handle: i64 = -1,
    role: i64 = 0,          // 0 = public, 1 = private, >= 100 = dev worker_idx + 100
    mode: i64 = CONN_HTTP,
    close_after_write: bool = false,
    fetch_pending: bool = false,
    encoding_pending: bool = false,
    fetch_deferred: bool = false,
    eof: bool = false,
    stream_id: i64 = 0,
    upgrade: i64 = -1,
    upgrade_close: bool = false,
    ws_fragments: i64 = -1,
    ws_opcode: i64 = 0,
    stream_req_chunked: bool = false,
    stream_req_done: bool = false,
    stream_chunk_state: i64 = 0, // 0 = size line, 1 = chunk data, 2 = trailing CRLF, 3 = final CRLF/trailers
    stream_chunk_rem: i64 = 0,
    stream_resp_started: bool = false,
    stream_keep_alive: bool = true,
    stream_is_head: bool = false,
    // Read buffer stored in per-connection slot or flat arena:
    // Because Goose disallows indexing arrays of variable structs, we store
    // fixed-capacity or dynamic pools via compact slab indices!
    in_slot: i64 = -1,
    out_slot: i64 = -1,
}

// Growable byte-slab pool for active connections (compact & GC-free).
struct ByteSlot {
    in_use: bool = false,
    off: i64 = 0,
    len: i64 = 0,
    cap: i64 = 0,
}

root struct ConnPool {
    pause_ws: bool = false,
    conns: ConnEntry[>..] = [],
    slots: ByteSlot[>..] = [],
    slab: u8[>..] = [],
}

fn pool_alloc_slot(p: ConnPool&, initial_cap: i64) -> i64 {
    for i in p.slots.len {
        if !p.slots[i].in_use && p.slots[i].cap >= initial_cap {
            p.slots[i].in_use = true;
            p.slots[i].len = 0;
            return i;
        }
    }
    let off = p.slab.len;
    p.slab.resize(off + initial_cap, 0);
    p.slots.push(ByteSlot { in_use: true, off: off, len: 0, cap: initial_cap });
    return p.slots.len - 1;
}

fn pool_free_slot(p: ConnPool&, idx: i64) {
    if idx >= 0 && idx < p.slots.len {
        p.slots[idx].in_use = false;
        p.slots[idx].len = 0;
    }
}

fn pool_slot_append(p: ConnPool&, idx: i64, data: const u8[:]) {
    if data.len == 0 { return; }
    let s = p.slots[idx];
    if s.len + data.len > s.cap {
        var new_cap = s.cap * 2;
        if new_cap < s.len + data.len { new_cap = s.len + data.len + 4096; }
        let new_off = p.slab.len;
        p.slab.resize(new_off + new_cap, 0);
        for i in s.len { p.slab[new_off + i] = p.slab[s.off + i]; }
        p.slots[idx].off = new_off;
        p.slots[idx].cap = new_cap;
    }
    let cur = p.slots[idx];
    for i in data.len {
        p.slab[cur.off + cur.len + i] = data[i];
    }
    p.slots[idx].len = cur.len + data.len;
}

fn pool_slot_consume(p: ConnPool&, idx: i64, n: i64) {
    let s = p.slots[idx];
    if n <= 0 { return; }
    if n >= s.len {
        p.slots[idx].len = 0;
        return;
    }
    let rem = s.len - n;
    for i in rem {
        p.slab[s.off + i] = p.slab[s.off + n + i];
    }
    p.slots[idx].len = rem;
}

fn pool_slot_slice(p: const ConnPool&, idx: i64) -> const u8[:] {
    let s = p.slots[idx];
    return p.slab[s.off..s.off + s.len];
}

fn pool_add_conn(p: ConnPool&, handle: i64, role: i64) -> i64 {
    let in_s = pool_alloc_slot(p, 8192);
    let out_s = pool_alloc_slot(p, 8192);
    for i in p.conns.len {
        if !p.conns[i].active {
            p.conns[i] = ConnEntry {
                active: true,
                handle: handle,
                role: role,
                mode: CONN_HTTP,
                close_after_write: false,
                in_slot: in_s,
                out_slot: out_s,
            };
            return i;
        }
    }
    p.conns.push(ConnEntry {
        active: true,
        handle: handle,
        role: role,
        mode: CONN_HTTP,
        close_after_write: false,
        in_slot: in_s,
        out_slot: out_s,
    });
    return p.conns.len - 1;
}

fn pool_find_by_handle(p: const ConnPool&, handle: i64) -> i64 {
    for i in p.conns.len {
        if p.conns[i].active && p.conns[i].handle == handle { return i; }
    }
    return -1;
}

// Keep the handshake and any early frames together until fetch returns
// the accepted handle. A failed upgrade must never write partial frames.
fn pool_begin_upgrade(p: ConnPool&, idx: i64, req: const HttpRequest&) -> bool {
    var wire: u8[>..] = [];
    if !ws_write_handshake_response(req, wire) { return false; }
    let slot = pool_alloc_slot(p, 256);
    pool_slot_append(p, slot, wire[..]);
    p.conns[idx].upgrade = slot;
    return true;
}

fn pool_discard_upgrade(p: ConnPool&, idx: i64) {
    let c = p.conns[idx];
    if c.upgrade < 0 { return; }
    pool_free_slot(p, c.upgrade);
    p.conns[idx].upgrade = -1;
    p.conns[idx].upgrade_close = false;
    ws_detach(c.handle);
    // The isolate can still send an accept after the client disconnects.
    for stream, i in js_live {
        if stream.id == c.stream_id { js_live[i].upgrade = -1; }
    }
}

fn pool_finish_upgrade(p: ConnPool&, idx: i64, handle: const u8[:]) {
    let c = p.conns[idx];
    var accepted = false;
    for s in g_rt.ws_sessions {
        if s.conn_handle == c.handle && g_rt.ws_buf[s.id_off..s.id_off+s.id_len] == handle { accepted = true; break; }
    }
    if !accepted || c.upgrade < 0 { pool_close_conn(p, idx); return; }
    var wire: u8[>..] = [];
    wire.append(pool_slot_slice(p, c.upgrade));
    pool_free_slot(p, c.upgrade);
    p.conns[idx].upgrade = -1;
    p.conns[idx].stream_id = 0;
    p.conns[idx].mode = CONN_WS;
    p.conns[idx].close_after_write = c.upgrade_close;
    pool_queue_write(p, idx, wire[..]);
    pool_flush_write(p, idx);
    if p.conns[idx].active && p.slots[c.in_slot].len > 0 { pool_pump_ws_frames(p, idx); }
}

fn pool_close_conn(p: ConnPool&, idx: i64) {
    if idx < 0 || idx >= p.conns.len { return; }
    if !p.conns[idx].active { return; }
    let h = p.conns[idx].handle;
    pool_discard_upgrade(p, idx);
    let was_ws = p.conns[idx].mode == CONN_WS;
    let old_sid = p.conns[idx].stream_id;
    tcp::close(h);
    pool_free_slot(p, p.conns[idx].ws_fragments);
    pool_free_slot(p, p.conns[idx].in_slot);
    pool_free_slot(p, p.conns[idx].out_slot);
    p.conns[idx].active = false;
    p.conns[idx].handle = -1;
    p.conns[idx].stream_id = 0;
    p.conns[idx].in_slot = -1;
    p.conns[idx].out_slot = -1;
    if old_sid > 0 && g_rt.streams.contains(old_sid) {
        g_rt.cancelled_streams.push(old_sid);
    }
    if was_ws {
        rt_invoke_ws_wake(h, "socketclose", false, "", 1006, "");
        ws_detach(h);
    }
}

fn pool_queue_write(p: ConnPool&, idx: i64, data: const u8[:]) {
    if idx < 0 || idx >= p.conns.len || !p.conns[idx].active { return; }
    pool_slot_append(p, p.conns[idx].out_slot, data);
}

// Avoid a slab copy for a complete response on a writable keep-alive
// connection. Queue a short write behind any previously buffered output.
fn pool_send_response(p: ConnPool&, idx: i64, data: const u8[:]) {
    let c = p.conns[idx];
    if p.slots[c.out_slot].len != 0 {
        pool_queue_write(p, idx, data);
        pool_flush_write(p, idx);
        return;
    }
    let written = tcp::write(c.handle, data);
    if written < 0 { pool_close_conn(p, idx); return; }
    if written < data.len { pool_queue_write(p, idx, data[written..]); }
    else if c.close_after_write { pool_close_conn(p, idx); }
}

fn pool_flush_write(p: ConnPool&, idx: i64) {
    if idx < 0 || idx >= p.conns.len || !p.conns[idx].active { return; }
    let os = p.conns[idx].out_slot;
    let h = p.conns[idx].handle;
    while p.slots[os].len > 0 {
        let slice = pool_slot_slice(p, os);
        let written = tcp::write(h, slice);
        if written < 0 {
            pool_close_conn(p, idx);
            return;
        }
        if written == 0 { break; }
        pool_slot_consume(p, os, written);
    }
    if p.conns[idx].active && p.conns[idx].close_after_write && p.slots[os].len == 0 {
        pool_close_conn(p, idx);
    }
}

fn pool_finish_script_upgrade(p: ConnPool&, idx: i64, req: const HttpRequest&) -> bool {
    var hs: u8[>..] = [];
    if !ws_write_handshake_response(req, hs) {
        ws_detach(p.conns[idx].handle);
        g_rt.script_frames.clear();
        return false;
    }
    p.conns[idx].mode = CONN_WS;
    pool_queue_write(p, idx, hs[..]);
    pool_queue_write(p, idx, g_rt.script_frames[..]);
    g_rt.script_frames.clear();
    p.conns[idx].close_after_write = g_rt.script_close;
    pool_flush_write(p, idx);
    pool_flush_ws_actions(p);
    return true;
}

fn pool_flush_ws_actions(p: ConnPool&) {
    for i in g_rt.ws_out.len {
        let act = g_rt.ws_out[i];
        let cidx = pool_find_by_handle(p, act.conn_handle);
        if cidx < 0 { continue; }
        let data = g_rt.ws_out_buf[act.data_off..act.data_off + act.data_len];
        var frame: u8[>..] = [];
        ws_encode_action(act, data, frame);
        let upgrade = p.conns[cidx].upgrade;
        if upgrade >= 0 {
            pool_slot_append(p, upgrade, frame[..]);
            if act.kind == 3 { p.conns[cidx].upgrade_close = true; }
            continue;
        }
        if p.conns[cidx].mode != CONN_WS { continue; }
        pool_queue_write(p, cidx, frame[..]);
        if act.kind == 3 { p.conns[cidx].close_after_write = true; }
        pool_flush_write(p, cidx);
    }
    g_rt.ws_out.clear();
    g_rt.ws_out_buf.clear();
}

fn pool_find_by_stream(p: const ConnPool&, stream_id: i64) -> i64 {
    if stream_id <= 0 { return -1; }
    for i in p.conns.len {
        if p.conns[i].active && p.conns[i].stream_id == stream_id { return i; }
    }
    return -1;
}

fn pool_flush_stream_actions(p: ConnPool&) {
    var i: i64 = 0;
    while i < g_rt.stream_out.len {
        let act = g_rt.stream_out[i];
        i += 1;
        let cidx = pool_find_by_stream(p, act.stream_id);
        if cidx < 0 { continue; }
        let payload = g_rt.stream_out_buf[act.data_off..act.data_off + act.data_len];
        if act.kind == 1 {
            // Response metadata JSON
            var doc: json::Node[>..] = [];
            var dec: u8[>..] = [];
            let root, err = json::parse(payload, doc, dec);
            if err.len > 0 || !root { continue; }
            var status: i64 = 200;
            let stn = json::member(root, "status");
            if stn { let n, ok = json::as_i64(stn); if ok { status = n; } }
            if status == 101 {
                let hn = json::member(root, "ws_handle");
                if hn {
                    let handle, valid = json::as_string(hn);
                    if valid { pool_finish_upgrade(p, cidx, handle); continue; }
                }
                pool_close_conn(p, cidx);
                continue;
            }
            pool_discard_upgrade(p, cidx);
            var streaming = false;
            let smn = json::member(root, "streaming");
            if smn { let b, ok = json::as_bool(smn); if ok { streaming = b; } }
            var hdrs: u8[>..] = [];
            let hdn = json::member(root, "headers");
            if hdn {
                var cur .= hdn.first;
                while cur {
                    let f0 .= cur.first;
                    if f0 {
                        let k, _ok0 = json::as_string(f0);
                        let f1 .= f0.next;
                        if f1 {
                            let v, _ok1 = json::as_string(f1);
                            hdrs.append(k);
                            hdrs.append(": ");
                            hdrs.append(v);
                            hdrs.push('\n');
                        }
                    }
                    cur .= cur.next;
                }
            }
            let keep = p.conns[cidx].stream_keep_alive;
            let is_head = p.conns[cidx].stream_is_head;
            p.conns[cidx].stream_resp_started = true;
            if streaming {
                var head_wire: u8[>..] = [];
                http_write_chunked_head(status, hdrs[..], keep, head_wire);
                pool_queue_write(p, cidx, head_wire[..]);
                pool_flush_write(p, cidx);
            } else {
                var body: u8[>..] = [];
                let bn = json::member(root, "body_b64");
                if bn {
                    let sb64, okb = json::as_string(bn);
                    if okb && sb64.len > 0 { let _d = base64::decode(body, sb64); }
                }
                var resp_wire: u8[>..] = [];
                http_write_response(status, "", hdrs[..], body[..], is_head, keep, resp_wire);
                p.conns[cidx].stream_id = 0;
                p.conns[cidx].mode = CONN_HTTP;
                pool_queue_write(p, cidx, resp_wire[..]);
                if !keep { p.conns[cidx].close_after_write = true; }
                pool_flush_write(p, cidx);
            }
        } else if act.kind == 2 {
            // Response chunk
            var chunk_wire: u8[>..] = [];
            http_write_chunk(payload, chunk_wire);
            pool_queue_write(p, cidx, chunk_wire[..]);
            pool_flush_write(p, cidx);
        } else if act.kind == 3 {
            // Response stream EOF
            var end_wire: u8[>..] = [];
            http_write_chunk_end(end_wire);
            let keep = p.conns[cidx].stream_keep_alive;
            p.conns[cidx].stream_id = 0;
            p.conns[cidx].mode = CONN_HTTP;
            pool_queue_write(p, cidx, end_wire[..]);
            if !keep { p.conns[cidx].close_after_write = true; }
            pool_flush_write(p, cidx);
        } else if act.kind == 4 {
            // Error
            pool_discard_upgrade(p, cidx);
            let keep = p.conns[cidx].stream_keep_alive;
            let is_head = p.conns[cidx].stream_is_head;
            let started = p.conns[cidx].stream_resp_started;
            p.conns[cidx].stream_id = 0;
            p.conns[cidx].mode = CONN_HTTP;
            if !started {
                var ebody: u8[>..] = [];
                write_error_json(ERR_RUNTIME, payload, "", ebody);
                var eresp: u8[>..] = [];
                http_write_response(500, "application/json", "", ebody[..], is_head, keep, eresp);
                pool_queue_write(p, cidx, eresp[..]);
                if !keep { p.conns[cidx].close_after_write = true; }
                pool_flush_write(p, cidx);
            } else {
                p.conns[cidx].close_after_write = true;
                pool_flush_write(p, cidx);
            }
        }
    }
    g_rt.stream_out.clear();
    g_rt.stream_out_buf.clear();
}

fn pool_ws_error(p: ConnPool&, idx: i64, code: i64, reason: const u8[:]) {
    var reply: u8[>..] = [];
    ws_encode_close(code, reason, reply);
    pool_queue_write(p, idx, reply[..]);
    p.conns[idx].close_after_write = true;
    pool_flush_write(p, idx);
}

fn pool_pump_ws_frames(p: ConnPool&, idx: i64) {
    if p.pause_ws { return; }
    if idx < 0 || idx >= p.conns.len || !p.conns[idx].active { return; }
    let ins = p.conns[idx].in_slot;
    let h = p.conns[idx].handle;
    var frame = WsFrame {};
    loop {
        if !p.conns[idx].active || p.conns[idx].close_after_write { break; }
        let raw = pool_slot_slice(p, ins);
        if raw.len == 0 { break; }
        let rc = ws_decode_frame(raw, WS_MESSAGE_LIMIT, frame);
        if rc == 0 { break; }
        if rc < 0 {
            pool_ws_error(p, idx, 1009, "frame too large");
            break;
        }
        pool_slot_consume(p, ins, frame.consumed);
        if frame.opcode >= 8 && (!frame.fin || frame.payload.len > 125) {
            pool_ws_error(p, idx, 1002, "invalid control frame");
            break;
        }
        if frame.opcode == WS_OP_PING {
            var pong: u8[>..] = [];
            ws_encode_frame(WS_OP_PONG, frame.payload[..], pong);
            pool_queue_write(p, idx, pong[..]);
            pool_flush_write(p, idx);
        } else if frame.opcode == WS_OP_PONG {
            // ignore
        } else if frame.opcode == WS_OP_CLOSE {
            var code: i64 = 1000;
            var reason: u8[>..] = [];
            if frame.payload.len >= 2 {
                let hi: i64 = frame.payload[0];
                let lo: i64 = frame.payload[1];
                code = (hi << 8) | lo;
                if frame.payload.len > 2 { reason.append(frame.payload[2..]); }
            }
            var reply: u8[>..] = [];
            ws_encode_close(code, reason[..], reply);
            pool_queue_write(p, idx, reply[..]);
            p.conns[idx].close_after_write = true;
            // Flushing can close the socket immediately and report 1006.
            // Queue the peer's close frame first so its code and reason win.
            rt_invoke_ws_wake(h, "socketclose", false, "", code, reason[..]);
            pool_flush_write(p, idx);
            pool_flush_ws_actions(p);
            break;
        } else if frame.opcode == WS_OP_CONT {
            let slot = p.conns[idx].ws_fragments;
            if slot < 0 {
                pool_ws_error(p, idx, 1002, "unexpected continuation");
                break;
            }
            if p.slots[slot].len + frame.payload.len > WS_MESSAGE_LIMIT {
                pool_ws_error(p, idx, 1009, "message too large");
                break;
            }
            pool_slot_append(p, slot, frame.payload[..]);
            if !frame.fin { continue; }
            let binary = p.conns[idx].ws_opcode == WS_OP_BINARY;
            rt_invoke_ws_wake(h, "socketmessage", binary, pool_slot_slice(p, slot), 0, "");
            pool_free_slot(p, slot);
            p.conns[idx].ws_fragments = -1;
            pool_flush_ws_actions(p);
        } else if frame.opcode == WS_OP_TEXT || frame.opcode == WS_OP_BINARY {
            if p.conns[idx].ws_fragments >= 0 {
                pool_ws_error(p, idx, 1002, "expected continuation");
                break;
            }
            if !frame.fin {
                // Buffer raw bytes because a UTF-8 character may span frames.
                let slot = pool_alloc_slot(p, 4096);
                pool_slot_append(p, slot, frame.payload[..]);
                p.conns[idx].ws_fragments = slot;
                p.conns[idx].ws_opcode = frame.opcode;
                continue;
            }
            rt_invoke_ws_wake(h, "socketmessage", frame.opcode == WS_OP_BINARY, frame.payload[..], 0, "");
            pool_flush_ws_actions(p);
        } else {
            pool_ws_error(p, idx, 1002, "unknown opcode");
            break;
        }
    }
}

fn pool_active_count(p: const ConnPool&) -> i64 {
    var n: i64 = 0;
    for i in p.conns.len {
        if p.conns[i].active { n += 1; }
    }
    return n;
}

fn pool_watch(p: const ConnPool&, poll: tcp::PollSet&) {
    for conn in p.conns {
        if p.pause_ws && conn.mode == CONN_WS { continue; }
        if conn.active && !conn.fetch_pending && !conn.fetch_deferred { tcp::watch(poll, conn.handle, p.slots[conn.out_slot].len > 0); }
    }
}
