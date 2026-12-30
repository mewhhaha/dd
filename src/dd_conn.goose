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
import platform.tcp;

const CONN_HTTP: i64 = 0;
const CONN_WS: i64 = 1;
const WS_MESSAGE_LIMIT: i64 = 1048576;

struct ConnEntry {
    active: bool = false,
    handle: i64 = -1,
    role: i64 = 0,          // 0 = public, 1 = private, >= 100 = dev worker_idx + 100
    mode: i64 = CONN_HTTP,
    close_after_write: bool = false,
    fetch_pending: bool = false,
    last_lane: i64 = -1,
    encoding_pending: bool = false,
    fetch_deferred: bool = false,
    eof: bool = false,
    chunks: HttpChunks = HttpChunks {},
    ws_fragments: i64 = -1,
    ws_opcode: i64 = 0,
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
        p.slab[new_off..new_off + s.len].move_from(p.slab[s.off..s.off + s.len]);
        p.slots[idx].off = new_off;
        p.slots[idx].cap = new_cap;
    }
    let start = p.slots[idx].off + s.len;
    p.slab[start..start + data.len].move_from(data);
    p.slots[idx].len = s.len + data.len;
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
fn pool_close_conn(p: ConnPool&, idx: i64) {
    if idx < 0 || idx >= p.conns.len { return; }
    if !p.conns[idx].active { return; }
    let h = p.conns[idx].handle;
    let was_ws = p.conns[idx].mode == CONN_WS;
    tcp::close(h);
    pool_free_slot(p, p.conns[idx].ws_fragments);
    pool_free_slot(p, p.conns[idx].in_slot);
    pool_free_slot(p, p.conns[idx].out_slot);
    p.conns[idx].active = false;
    p.conns[idx].handle = -1;
    p.conns[idx].in_slot = -1;
    p.conns[idx].out_slot = -1;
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
        if p.conns[cidx].mode != CONN_WS { continue; }
        pool_queue_write(p, cidx, frame[..]);
        if act.kind == 3 { p.conns[cidx].close_after_write = true; }
        pool_flush_write(p, cidx);
    }
    g_rt.ws_out.clear();
    g_rt.ws_out_buf.clear();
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
