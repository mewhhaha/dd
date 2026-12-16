// Worker runtime in Goose: hosts the ES VM and Scriptw/wtime,
// loads JS and pure-Wasm workers, serves static assets, and bridges KV, Memory,
// Cache, Service bindings, WebSockets, WebCrypto, console, and outbound fetch.

import std;
import os;
import json;
import base64;
import es_lib;
import es_lib2;
import es_lib3;
import es_regex;
import es_run;
import es_gc;
import es_typed;
import es_wasm_run;
import dd_common;
import dd_wasm;
import wtime.runtime.engine;
import wtime.runtime.store;
import wtime.runtime.exec;
import wtime.types.types;
import wtime.types.error;
import dd_crypto;
import dd_http;
import dd_storage;
import platform.http;
import dd_outbound;
import platform.tcp;
import platform.crypto;

const WEB_RUNTIME_JS: const u8[:] = embed_file("dd_web_runtime.js");

struct WorkerEntry {
    realm: i64 = -1,
    active: bool = false,
    name_off: i64 = 0,
    name_len: i64 = 0,
    dep_off: i64 = 0,
    dep_len: i64 = 0,
    cfg_off: i64 = 0,
    cfg_len: i64 = 0,
    assets_off: i64 = 0,
    assets_len: i64 = 0,
    hdrs_off: i64 = 0,
    hdrs_len: i64 = 0,
    wasm_module: wrt::ModuleHandle = wrt::ModuleHandle {},
    // Original JS source for Scriptw, binary bytes for Wasm.
    scriptw_id: i64 = 0,
    code_off: i64 = 0,
    code_len: i64 = 0,
    scriptw: bool = false,
    bindings_off: i64 = 0,
    bindings_len: i64 = 0,
    is_wasm: bool = false,
    is_public: bool = false,
    cache_enabled: bool = false,
    temporary: bool = false,
    expires_at_ms: i64 = 0,
    generation: i64 = 0,
    listener_handle: i64 = -1,
    listener_port: i64 = 0,
    reuse_count: i64 = 0,
    spawn_count: i64 = 0,
    inflight_total: i64 = 0,
}

struct StreamOutAction {
    stream_id: i64 = 0,
    kind: i64 = 0, // 1 = resp_meta (JSON), 2 = resp_chunk (raw bytes), 3 = resp_done, 4 = resp_error (text)
    data_off: i64 = 0,
    data_len: i64 = 0,
}

struct WsSessionRec {
    open: bool = false,
    id_off: i64 = 0,
    id_len: i64 = 0,
    conn_handle: i64 = -1,
    worker_off: i64 = 0,
    worker_len: i64 = 0,
    binding_off: i64 = 0,
    binding_len: i64 = 0,
    entity_off: i64 = 0,
    entity_len: i64 = 0,
}

struct WsOutAction {
    conn_handle: i64 = -1,
    kind: i64 = 0, // 1 = text, 2 = binary, 3 = close
    code: i64 = 1000,
    data_off: i64 = 0,
    data_len: i64 = 0,
}

struct ConsoleRec {
    worker_off: i64 = 0,
    worker_len: i64 = 0,
    level_off: i64 = 0,
    level_len: i64 = 0,
    msg_off: i64 = 0,
    msg_len: i64 = 0,
}

root struct DdRuntime {
    initialized: bool = false,
    dev_mode: bool = false,
    str_buf: u8[>..] = [],
    workers: WorkerEntry[>..] = [],
    next_scriptw_id: i64 = 1,
    // WebSocket state
    ws_buf: u8[>..] = [],
    ws_sessions: WsSessionRec[>..] = [],
    ws_pending_conn: i64 = -1,
    script_accept: i64 = -1,
    ws_out_buf: u8[>..] = [],
    ws_out: WsOutAction[>..] = [],
    // Console capture
    active_worker_name: u8[>..] = [],
    console_buf: u8[>..] = [],
    console_recs: ConsoleRec[>..] = [],
    // Stats
    restore_failures: Span[>..] = [],
    ws_seq: i64 = 1,
    // Full-duplex streaming state (used by dd_dev_runtime)
    boot: i64[>..] = [],
    streams: dictionary<i64, i64> = dictionary<i64, i64> {},
    next_stream_id: i64 = 1,
    active_streams: i64 = 0,
    cancelled_streams: i64[>..] = [],
    stream_out_buf: u8[>..] = [],
    stream_out: StreamOutAction[>..] = [],
}

var g_storage = DdStorage {};
var g_rt = DdRuntime {};
var g_es = Es {};

// --- ES VM required host hooks ---
fn host_leaf(es: Es&, op: i64, base: i64, argc: i64) -> bool {
    let _e = es.sp;
    let _o = op;
    let _b = base;
    let _a = argc;
    return false;
}

fn host_clock(es: Es&) {
    es.now_ms = clock_ns() / 1000000;
}

fn host_now_ms(es: Es&) -> f64 {
    let _e = es.sp;
    return (time_ns() as f64) / 1000000.0;
}

fn console_call(es: Es&, id: i64, ab: i64, argc: i64) {
    let _e = es.sp;
    let _i = id;
    let _a = ab;
    let _c = argc;
}

recursive fn host_report(es: Es&, e: Val) {
    report_uncaught(es, e);
}

fn rt_push_str(s: const u8[:]) -> i64, i64 {
    let off = g_rt.str_buf.len;
    g_rt.str_buf.append(s);
    return off, s.len;
}

fn rt_record_console(level: const u8[:], msg: const u8[:]) {
    record_worker_console(g_rt.active_worker_name[..], level, msg);
}

fn record_worker_console(worker: const u8[:], level: const u8[:], msg: const u8[:]) {
    let capped = if msg.len > 16384 { msg[..16384] } else { msg };
    if !g_rt.dev_mode {
        var line: u8[>..] = [];
        line.append("[dd:");
        if worker.len > 0 { line.append(worker); }
        else { line.append("worker"); }
        line.append("] ");
        line.append(capped);
        line.push('\n');
        write_stderr(line[..]);
        return;
    }
    let woff = g_rt.console_buf.len;
    g_rt.console_buf.append(worker);
    let wlen = g_rt.console_buf.len - woff;
    let loff = g_rt.console_buf.len;
    g_rt.console_buf.append(level);
    let llen = g_rt.console_buf.len - loff;
    let moff = g_rt.console_buf.len;
    g_rt.console_buf.append(capped);
    let mlen = g_rt.console_buf.len - moff;
    g_rt.console_recs.push(ConsoleRec {
        worker_off: woff,
        worker_len: wlen,
        level_off: loff,
        level_len: llen,
        msg_off: moff,
        msg_len: mlen,
    });
}

fn rt_clear_console() {
    g_rt.console_buf.clear();
    g_rt.console_recs.clear();
}

fn host_init(es: Es&) {
    let _b = def_fn(es, es.global, "__dd_bridge", 2000, 5);
    let _m = def_fn(es, es.global, "__dd_compile_module", 2001, 2);
    // Expose Goose WebAssembly engine intrinsics (1540..1564)
    let _w0 = def_fn(es, es.global, "__dd_wasm_module", 1540, 3);
    let _w1 = def_fn(es, es.global, "__dd_wasm_names", 1541, 2);
    let _w2 = def_fn(es, es.global, "__dd_wasm_bytes", 1542, 3);
    let _w3 = def_fn(es, es.global, "__dd_wasm_instance", 1543, 2);
    let _w4 = def_fn(es, es.global, "__dd_wasm_link", 1544, 3);
    let _w5 = def_fn(es, es.global, "__dd_wasm_start", 1545, 1);
    let _w6 = def_fn(es, es.global, "__dd_wasm_thing", 1546, 3);
    let _w7 = def_fn(es, es.global, "__dd_wasm_func", 1547, 2);
    let _w8 = def_fn(es, es.global, "__dd_wasm_func_of", 1548, 1);
    let _w9 = def_fn(es, es.global, "__dd_wasm_func_obj", 1549, 1);
    let _w10 = def_fn(es, es.global, "__dd_wasm_call", 1550, 2);
    let _w11 = def_fn(es, es.global, "__dd_wasm_global", 1551, 3);
    let _w12 = def_fn(es, es.global, "__dd_wasm_global_get", 1552, 1);
    let _w13 = def_fn(es, es.global, "__dd_wasm_global_set", 1553, 2);
    let _w14 = def_fn(es, es.global, "__dd_wasm_table", 1554, 5);
    let _w15 = def_fn(es, es.global, "__dd_wasm_table_do", 1555, 4);
    let _w16 = def_fn(es, es.global, "__dd_wasm_info", 1556, 4);
    let _w17 = def_fn(es, es.global, "__dd_wasm_mem", 1557, 5);
    let _w18 = def_fn(es, es.global, "__dd_wasm_mem_buf", 1558, 3);
    let _w19 = def_fn(es, es.global, "__dd_wasm_mem_grow", 1559, 2);
    let _w20 = def_fn(es, es.global, "__dd_wasm_hooks", 1564, 4);
    // Expose Goose TypedArray / ArrayBuffer engine intrinsics (1464..1472, 1500..1505)
    let tb = obj_new(es, P_OBJECT, OC_PLAIN);
    let _t0 = def_fn(es, tb, "buffer", 1464, 2);
    let _t1 = def_fn(es, tb, "bufferLength", 1465, 1);
    let _t2 = def_fn(es, tb, "typed", 1466, 5);
    let _t3 = def_fn(es, tb, "typedInfo", 1467, 2);
    let _t4 = def_fn(es, tb, "bytesCopy", 1468, 5);
    let _t5 = def_fn(es, tb, "bytesGet", 1469, 4);
    let _t6 = def_fn(es, tb, "bytesSet", 1470, 5);
    let _t7 = def_fn(es, tb, "latin1", 1471, 3);
    let _t8 = def_fn(es, tb, "unlatin1", 1472, 2);
    let _t9 = def_fn(es, tb, "bufferInfo", 1500, 2);
    let _t10 = def_fn(es, tb, "bufferMark", 1501, 3);
    let _t11 = def_fn(es, tb, "bufferResize", 1502, 2);
    let _t12 = def_fn(es, tb, "detach", 1503, 1);
    let _t13 = def_fn(es, tb, "move", 1504, 2);
    let _t14 = def_fn(es, tb, "classOf", 1505, 1);
    let _t15 = def_fn(es, tb, "utf8Encode", 2010, 2);
    let _t16 = def_fn(es, tb, "utf8Decode", 2011, 3);
    let _t17 = def_fn(es, tb, "bytesToBase64", 2012, 3);
    let _t18 = def_fn(es, tb, "base64ToBytes", 2013, 2);
    put_prop(es, es.global, atom(es, "__dd_typed"), v_obj(tb), PF_HIDDEN);
}

fn js_val_to_utf8(es: Es&, v: Val, out: u8[>..]&) {
    if v.k == VK_STR {
        str_utf8(es, v.r, out);
    }
}

fn dd_module_value(es: Es&, t: i64) -> i64 {
    let out = array_new(es);
    let f = make_closure(es, t, -1);
    el_push(es, out, v_obj(f));
    var at: i64 = 0;
    for part in 3 {
        var width: i64 = 2;
        if part == 2 { width = 3; }
        let l = array_new(es);
        let n = es.mod_out[at];
        at += 1;
        for _ in n {
            let row = array_new(es);
            for j in width {
                let x = es.mod_out[at];
                at += 1;
                let is_num = (part == 1 && j == 0) || (part == 2 && j == 1);
                if is_num { el_push(es, row, v_int(x)); }
                else if x < 0 { el_push(es, row, v_null()); }
                else { el_push(es, row, v_str(x)); }
            }
            el_push(es, l, v_obj(row));
        }
        el_push(es, out, v_obj(l));
    }
    el_push(es, out, v_bool(es.mod_out[at] == 1));
    return out;
}

fn rt_find_worker(name: const u8[:]) -> i64 {
    for i in g_rt.workers.len {
        let w = g_rt.workers[i];
        if !w.active { continue; }
        if g_rt.str_buf[w.name_off..w.name_off + w.name_len] == name {
            return i;
        }
    }
    return -1;
}

fn rt_active_worker_count() -> i64 {
    var n: i64 = 0;
    for i in g_rt.workers.len {
        if g_rt.workers[i].active { n += 1; }
    }
    return n;
}

// --- Static asset lookup ---
fn rt_lookup_asset(worker_idx: i64, req_path: const u8[:], out_status: i64&, out_headers: u8[>..]&, out_body: u8[>..]&) -> bool {
    if worker_idx < 0 || worker_idx >= g_rt.workers.len { return false; }
    let w = g_rt.workers[worker_idx];
    if w.assets_len <= 2 { return false; }
    let assets_json = g_rt.str_buf[w.assets_off..w.assets_off + w.assets_len];

    var norm_path: u8[>..] = [];
    if req_path.len == 0 || req_path == "/" {
        norm_path.append("/index.html");
    } else {
        norm_path.append(req_path);
    }

    var doc: json::Node[>..] = [];
    var dec: u8[>..] = [];
    let root, err = json::parse(assets_json, doc, dec);
    if err.len > 0 || !root { return false; }

    var matched_b64: u8[>..] = [];
    var matched_path: u8[>..] = [];
    var cur .= root.first;
    while cur {
        let pn = json::member(cur, "path");
        let cn = json::member(cur, "content_base64");
        if pn && cn {
            let ps, okp = json::as_string(pn);
            let cs, okc = json::as_string(cn);
            if okp && okc {
                var cand: u8[>..] = [];
                if ps.len == 0 || ps[0] != '/' { cand.push('/'); }
                cand.append(ps);
                var hit = cand[..] == req_path || cand[..] == norm_path[..];
                if !hit && ascii_ends_with(req_path, "/") {
                    var with_idx: u8[>..] = [];
                    with_idx.append(req_path);
                    with_idx.append("index.html");
                    if cand[..] == with_idx[..] { hit = true; }
                }
                if hit {
                    matched_path.append(cand[..]);
                    matched_b64.append(cs);
                    break;
                }
            }
        }
        cur .= cur.next;
    }
    if matched_path.len == 0 { return false; }

    if !base64::decode(out_body, matched_b64[..]) { return false; }
    out_status = 200;
    out_headers.append("content-type: ");
    out_headers.append(guess_content_type(matched_path[..]));
    out_headers.push('\n');
    if w.hdrs_len > 0 {
        let rules = g_rt.str_buf[w.hdrs_off..w.hdrs_off + w.hdrs_len];
        apply_asset_headers(rules, matched_path[..], out_headers);
    }
    return true;
}

// Resolve the worker on the host and verify its declared binding on every storage call.
fn rt_scriptw_bound(idx: i64, binding: const u8[:], memory: bool) -> bool {
    if idx < 0 { return false; }
    let w = g_rt.workers[idx];
    let bindings = g_rt.str_buf[w.bindings_off..w.bindings_off + w.bindings_len];
    var pos: i64 = 0;
    while pos < bindings.len {
        let is_memory = bindings[pos] == 1;
        pos += 1;
        let n: i64 = get_u32_le(bindings, pos);
        pos += 4;
        if bindings[pos..pos + n] == binding { return memory == is_memory; }
        pos += n;
    }
    return false;
}

fn rt_scriptw_kv(idx: i64, op: i32, binding: const u8[:], key: const u8[:], value: const u8[:], out: u8[>..]&) -> i32 {
    if !rt_scriptw_bound(idx, binding, false) { return -2; }
    let w = g_rt.workers[idx];
    let name = g_rt.str_buf[w.name_off..w.name_off + w.name_len];
    if op == 1 {
        var enc: u8[>..] = [];
        if state_kv_get(g_storage, name, binding, key, out, enc) <= 0 { return -2; }
        return 0;
    }
    if op == 2 { return if state_kv_put(g_storage, name, binding, key, value, "text") { -4 } else { -3 }; }
    if op == 3 { return if state_kv_delete(g_storage, name, binding, key) { -4 } else { -3 }; }
    return -2;
}

// Direct requests and JS service bindings use the same guest ABI.
fn rt_run_wasm(idx: i64, request: const u8[:], out: u8[>..]&, err: u8[>..]&) -> bool {
    var w = g_rt.workers[idx];
    if w.scriptw {
        return scriptw_run(w.scriptw_id, idx, request, out, err);
    }
    let wasm = g_rt.str_buf[w.code_off..w.code_off + w.code_len];
    if !wrt::module_handle_valid(g_wtime, w.wasm_module) {
        w.wasm_module = wasm_compile(wasm, err);
        if w.wasm_module.index < 0 { return false; }
        g_rt.workers[idx].wasm_module = w.wasm_module;
    }
    var doc: json::Node[>..] = [];
    var dec: u8[>..] = [];
    let root, parse_err = json::parse(request, doc, dec);
    if parse_err.len > 0 || !root { err.append("invalid Wasm request"); return false; }
    let mn = json::member(root, "method");
    let un = json::member(root, "url");
    let bn = json::member(root, "body_b64");
    if !mn || !un || !bn { err.append("incomplete Wasm request"); return false; }
    let method, _ = json::as_string(mn);
    let url, _ = json::as_string(un);
    let encoded, _ = json::as_string(bn);
    var body: u8[>..] = [];
    if !base64::decode(body, encoded) { err.append("invalid Wasm body"); return false; }
    var s = wrt::Store {};
    let inst, e = wasm_start(s, w.wasm_module);
    if !wtype::err_is_ok(e) { wtype::format_error(err, e); return false; }
    let mem, found = wrt::store_instance_export(s, inst, "memory");
    if !found || mem.kind != wtype::ExternalKind.Memory { err.append("missing Wasm memory"); return false; }
    let _, fetch = wrt::store_instance_export(s, inst, "dd_fetch");
    var payload: u8[>..] = [];
    if fetch {
        put_u32_le(payload, method.len as! u32);
        put_u32_le(payload, url.len as! u32);
        put_u32_le(payload, 0);
        put_u32_le(payload, body.len as! u32);
        payload.append(method);
        payload.append(url);
    }
    payload.append(body[..]);
    let ptr = wasm_copy_in(s, inst, mem.addr, payload[..], err);
    if err.len > 0 { return false; }
    let args: wtype::Value[>..] = [wtype::val_u32(ptr), wtype::val_u32(payload.len as! u32)];
    let fn_name: const u8[:] = if fetch { "dd_fetch" } else { "dd_handle" };
    let packed = wasm_invoke(s, inst, fn_name, args, wtype::ValKind.I64, err);
    var raw: u8[>..] = [];
    if !wasm_copy_out(s, mem.addr, packed, raw, err) { return false; }
    var pos: i64 = 0;
    var len = raw.len;
    if fetch {
        if len < 12 { err.append("truncated dd_fetch response"); return false; }
        let status: i64 = get_u32_le(raw[..], 0);
        let count: i64 = get_u32_le(raw[..], 4);
        len = get_u32_le(raw[..], 8);
        format(out, "{\"status\":", status, ",\"headers\":[");
        pos = 12;
        for i in count {
            if pos + 8 > raw.len { err.append("truncated dd_fetch header"); return false; }
            let kl: i64 = get_u32_le(raw[..], pos);
            let vl: i64 = get_u32_le(raw[..], pos + 4);
            pos += 8;
            if pos + kl + vl > raw.len { err.append("truncated dd_fetch header value"); return false; }
            if i > 0 { out.push(','); }
            out.push('[');
            json::format_string(out, raw[pos..pos + kl]);
            out.push(',');
            json::format_string(out, raw[pos + kl..pos + kl + vl]);
            out.push(']');
            pos += kl + vl;
        }
        if pos + len > raw.len { err.append("truncated dd_fetch body"); return false; }
    } else {
        out.append("{\"status\":200,\"headers\":[[\"content-type\",\"application/octet-stream\"]");
    }
    out.append("],\"body_b64\":\"");
    var b64: u8[>..] = [];
    base64::encode(b64, raw[pos..pos + len]);
    out.append(b64[..]);
    out.append("\"}");
    return true;
}

fn ws_register(w: const u8[:], b: const u8[:], ent: const u8[:], opened: bool, sid: u8[>..]&) -> i64 {
    sid.append("ws-");
    format_int(sid, g_rt.ws_seq);
    g_rt.ws_seq += 1;
    let ioff = g_rt.ws_buf.len; g_rt.ws_buf.append(sid[..]);
    let woff = g_rt.ws_buf.len; g_rt.ws_buf.append(w);
    let boff = g_rt.ws_buf.len; g_rt.ws_buf.append(b);
    let eoff = g_rt.ws_buf.len; g_rt.ws_buf.append(ent);
    g_rt.ws_sessions.push(WsSessionRec {
        open: opened,
        id_off: ioff, id_len: sid.len,
        conn_handle: g_rt.ws_pending_conn,
        worker_off: woff, worker_len: w.len,
        binding_off: boff, binding_len: b.len,
        entity_off: eoff, entity_len: ent.len,
    });
    return g_rt.ws_sessions.len - 1;
}

fn ws_matches(s: WsSessionRec, worker: const u8[:], binding: const u8[:], entity: const u8[:]) -> bool {
    return s.open && g_rt.ws_buf[s.worker_off..s.worker_off + s.worker_len] == worker
        && g_rt.ws_buf[s.binding_off..s.binding_off + s.binding_len] == binding
        && g_rt.ws_buf[s.entity_off..s.entity_off + s.entity_len] == entity;
}

fn ws_list(worker: const u8[:], binding: const u8[:], entity: const u8[:], out: u8[>..]&) {
    out.push('[');
    var first = true;
    for s in g_rt.ws_sessions {
        if !ws_matches(s, worker, binding, entity) { continue; }
        if !first { out.push(','); }
        first = false;
        json::format_string(out, g_rt.ws_buf[s.id_off..s.id_off + s.id_len]);
    }
    out.push(']');
}

// Runs on the event loop, never a SQLite thread. Only operate on handles
// in the authorized worker, binding and entity. Replay has no socket effects.
fn scriptw_memory_reply(worker: const u8[:], binding: const u8[:], entity: const u8[:],
    expected: i64, reply: u8[>..]&, upgrade: bool) {
    if expected >= 0 {
        let _ = reply.pop();
        reply.append(",\"sockets\":");
        ws_list(worker, binding, entity, reply);
        if upgrade && g_rt.script_accept < 0 {
            reply.append(",\"accept\":\"ws-");
            format_int(reply, g_rt.ws_seq);
            reply.push('"');
        }
        reply.push('}');
        return;
    }
    if reply.len == 0 || reply[0] != '[' { return; }
    var doc: json::Node[>..] = [];
    var dec: u8[>..] = [];
    let root, err = json::parse(reply[..], doc, dec);
    if err.len > 0 || !root { return; }
    var act .= root.first;
    while act {
        let kn = json::member(act, "kind");
        let hn = json::member(act, "handle");
        let dn = json::member(act, "data");
        if kn && hn && dn {
            let kind, _ = json::as_string(kn);
            let handle, _ = json::as_string(hn);
            let data, _ = json::as_string(dn);
            if kind == "accept" && upgrade && g_rt.script_accept < 0 {
                var sid: u8[>..] = [];
                g_rt.script_accept = ws_register(worker, binding, entity, false, sid);
            } else {
                for i in g_rt.ws_sessions.len {
                    let s = g_rt.ws_sessions[i];
                    if !ws_matches(s, worker, binding, entity) || g_rt.ws_buf[s.id_off..s.id_off+s.id_len] != handle { continue; }
                    var code: i64 = 1000;
                    let cn = json::member(act, "code");
                    if cn { let c, ok = json::as_i64(cn); if ok && c >= 1000 && c < 5000 { code = c; } }
                    let off = g_rt.ws_out_buf.len;
                    if kind == "binary" { let _ = base64::decode(g_rt.ws_out_buf, data); }
                    else { g_rt.ws_out_buf.append(data); }
                    if kind == "close" { g_rt.ws_sessions[i].open = false; }
                    g_rt.ws_out.push(WsOutAction { conn_handle: s.conn_handle,
                        kind: if kind == "close" { 3 } else if kind == "binary" { 2 } else { 1 },
                        code: code, data_off: off, data_len: g_rt.ws_out_buf.len - off });
                    break;
                }
            }
        }
        act .= act.next;
    }
    reply.clear();
    reply.append("{}");
}

// --- Native host bridge called by JS `dd_web_runtime.js` ---
recursive fn native_host(es: Es&, id: i64, f: i64, this: Val, ab: i64, argc: i64, construct: bool, nt: Val) -> Val, bool {
    let _f = f;
    let _t = this;
    let _c = construct;
    let _n = nt;
    if (id >= 1464 && id <= 1472) || (id >= 1500 && id <= 1505) {
        return native_bytes(es, id, ab, argc);
    }
    if id >= 1540 && id <= 1564 {
        return native_wasm(es, id, ab, argc);
    }
    if id == 2010 {
        // $.utf8Encode(str, abProto) -> ArrayBuffer
        let a0 = arg(es, ab, argc, 0);
        let a1 = arg(es, ab, argc, 1);
        var raw: u8[>..] = [];
        js_val_to_utf8(es, a0, raw);
        let o = buffer_new(es, raw.len, a1.r);
        let dst = es.objs[o].a;
        for i in raw.len { es.bytes[dst + i] = raw[i]; }
        return v_obj(o), true;
    }
    if id == 2011 {
        // $.utf8Decode(ab, off, len) -> string
        let a0 = arg(es, ab, argc, 0);
        let a1 = arg(es, ab, argc, 1);
        let a2 = arg(es, ab, argc, 2);
        if a0.k != VK_OBJ || es.objs[a0.r].cls != OC_BUFFER { return v_str(A_EMPTY), true; }
        let base = es.objs[a0.r].a;
        let blen = es.objs[a0.r].b;
        var off = a1.n as! i64;
        var n = a2.n as! i64;
        if off < 0 { off = 0; }
        if n < 0 { n = 0; }
        if off + n > blen { n = blen - off; if n < 0 { n = 0; } }
        var tmp: u8[>..] = [];
        tmp.append(es.bytes[base + off..base + off + n]);
        return fresh_text_result(es, str_new(es, tmp[..])), true;
    }
    if id == 2012 {
        // $.bytesToBase64(ab, off, len) -> string
        let a0 = arg(es, ab, argc, 0);
        let a1 = arg(es, ab, argc, 1);
        let a2 = arg(es, ab, argc, 2);
        if a0.k != VK_OBJ || es.objs[a0.r].cls != OC_BUFFER { return v_str(A_EMPTY), true; }
        let base = es.objs[a0.r].a;
        let blen = es.objs[a0.r].b;
        var off = a1.n as! i64;
        var n = a2.n as! i64;
        if off < 0 { off = 0; }
        if n < 0 { n = 0; }
        if off + n > blen { n = blen - off; if n < 0 { n = 0; } }
        var b64: u8[>..] = [];
        base64::encode(b64, es.bytes[base + off..base + off + n]);
        return fresh_text_result(es, str_new(es, b64[..])), true;
    }
    if id == 2013 {
        // $.base64ToBytes(str, abProto) -> ArrayBuffer or null
        let a0 = arg(es, ab, argc, 0);
        let a1 = arg(es, ab, argc, 1);
        var src: u8[>..] = [];
        js_val_to_utf8(es, a0, src);
        var clean: u8[>..] = [];
        for i in src.len {
            let c = src[i];
            if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == 12 { continue; }
            clean.push(c);
        }
        var raw: u8[>..] = [];
        if clean.len > 0 && !base64::decode(raw, clean[..]) {
            return v_null(), true;
        }
        let o = buffer_new(es, raw.len, a1.r);
        let dst = es.objs[o].a;
        for i in raw.len { es.bytes[dst + i] = raw[i]; }
        return v_obj(o), true;
    }
    if id == 2002 {
        return v_undef(), true;
    }
    if id == 2001 {
        // __dd_compile_module(source, url)
        let a0 = arg(es, ab, argc, 0);
        if a0.k != VK_STR { return v_undef(), false; }
        let start = es.src.len;
        str_utf8(es, a0.r, es.src);
        let end = es.src.len;
        es.compile_world = realm_now(es) * 2;
        let tmpl = compile_module_source(es, start, end);
        es.compile_world = 0;
        if tmpl < 0 { return v_undef(), false; }
        return v_obj(dd_module_value(es, tmpl)), true;
    }
    if id != 2000 { return v_undef(), true; }

    let op = arg(es, ab, argc, 0).n as! i64;
    let a1 = arg(es, ab, argc, 1);
    let a2 = arg(es, ab, argc, 2);
    let a3 = arg(es, ab, argc, 3);
    let a4 = arg(es, ab, argc, 4);

    if op == 1 {
        // KV get(worker, binding, key)
        var w: u8[>..] = []; js_val_to_utf8(es, a1, w);
        var b: u8[>..] = []; js_val_to_utf8(es, a2, b);
        var k: u8[>..] = []; js_val_to_utf8(es, a3, k);
        var val: u8[>..] = [];
        var enc: u8[>..] = [];
        let rc = state_kv_get(g_storage, w[..], b[..], k[..], val, enc);
        if rc <= 0 { return v_null(), true; }
        var b64: u8[>..] = [];
        base64::encode(b64, val[..]);
        var out: u8[>..] = [];
        out.append("{\"val_b64\":");
        json::format_string(out, b64[..]);
        out.append(",\"enc\":");
        json::format_string(out, enc[..]);
        out.push('}');
        return v_str(str_new(es, out[..])), true;
    }
    if op == 2 {
        // KV put(worker, binding, key, payload_json)
        var w: u8[>..] = []; js_val_to_utf8(es, a1, w);
        var b: u8[>..] = []; js_val_to_utf8(es, a2, b);
        var k: u8[>..] = []; js_val_to_utf8(es, a3, k);
        var pay: u8[>..] = []; js_val_to_utf8(es, a4, pay);
        var doc: json::Node[>..] = [];
        var dec: u8[>..] = [];
        let root, err = json::parse(pay[..], doc, dec);
        if err.len > 0 || !root { return v_bool(false), true; }
        var val_bytes: u8[>..] = [];
        var enc_s: u8[>..] = [];
        let vn = json::member(root, "val_b64");
        if vn {
            let vb, okv = json::as_string(vn);
            if okv { let _d = base64::decode(val_bytes, vb); }
        }
        let en = json::member(root, "enc");
        if en {
            let es_s, oke = json::as_string(en);
            if oke { enc_s.append(es_s); }
        }
        if enc_s.len == 0 { enc_s.append("text"); }
        let ok = state_kv_put(g_storage, w[..], b[..], k[..], val_bytes[..], enc_s[..]);
        return v_bool(ok), true;
    }
    if op == 3 {
        // KV delete(worker, binding, key)
        var w: u8[>..] = []; js_val_to_utf8(es, a1, w);
        var b: u8[>..] = []; js_val_to_utf8(es, a2, b);
        var k: u8[>..] = []; js_val_to_utf8(es, a3, k);
        return v_bool(state_kv_delete(g_storage, w[..], b[..], k[..])), true;
    }
    if op == 4 {
        // KV list(worker, binding, opts_json)
        var w: u8[>..] = []; js_val_to_utf8(es, a1, w);
        var b: u8[>..] = []; js_val_to_utf8(es, a2, b);
        var opts: u8[>..] = []; js_val_to_utf8(es, a3, opts);
        var prefix: u8[>..] = [];
        var cursor: u8[>..] = [];
        var limit: i64 = 1000;
        var doc: json::Node[>..] = [];
        var dec: u8[>..] = [];
        let root, err = json::parse(opts[..], doc, dec);
        if err.len == 0 && root {
            let pn = json::member(root, "prefix");
            if pn { let s, ok = json::as_string(pn); if ok { prefix.append(s); } }
            let cn = json::member(root, "cursor");
            if cn { let s, ok = json::as_string(cn); if ok { cursor.append(s); } }
            let ln = json::member(root, "limit");
            if ln { let n, ok = json::as_i64(ln); if ok { limit = n; } }
        }
        var out: u8[>..] = [];
        if !state_kv_list_json(g_storage, w[..], b[..], prefix[..], limit, cursor[..], out) {
            return v_null(), true;
        }
        return v_str(str_new(es, out[..])), true;
    }
    if op == 5 {
        // Memory load snapshot(worker, binding, entity)
        var w: u8[>..] = []; js_val_to_utf8(es, a1, w);
        var b: u8[>..] = []; js_val_to_utf8(es, a2, b);
        var e: u8[>..] = []; js_val_to_utf8(es, a3, e);
        var out: u8[>..] = [];
        if !state_mem_load_snapshot_json(g_storage, w[..], b[..], e[..], out) {
            return v_null(), true;
        }
        return v_str(str_new(es, out[..])), true;
    }
    if op == 6 {
        // Memory get idempotency command(worker, binding, entity, idem_key)
        var w: u8[>..] = []; js_val_to_utf8(es, a1, w);
        var b: u8[>..] = []; js_val_to_utf8(es, a2, b);
        var e: u8[>..] = []; js_val_to_utf8(es, a3, e);
        var k: u8[>..] = []; js_val_to_utf8(es, a4, k);
        var blob: u8[>..] = [];
        let rc = state_mem_get_command(g_storage, w[..], b[..], e[..], k[..], blob);
        if rc <= 0 { return v_null(), true; }
        return v_str(str_new(es, blob[..])), true;
    }
    if op == 7 {
        // Memory commit(worker, binding, entity, commit_json)
        var w: u8[>..] = []; js_val_to_utf8(es, a1, w);
        var b: u8[>..] = []; js_val_to_utf8(es, a2, b);
        var e: u8[>..] = []; js_val_to_utf8(es, a3, e);
        var pay: u8[>..] = []; js_val_to_utf8(es, a4, pay);
        var doc: json::Node[>..] = [];
        var dec: u8[>..] = [];
        let root, err = json::parse(pay[..], doc, dec);
        if err.len > 0 || !root { return v_str(str_new(es, "{\"status\":0}")), true; }
        let ops = json::member(root, "ops");
        let version = json::member(root, "version");
        if !ops || !json_is_arr(ops) || !version { return v_null(), true; }
        let raw, valid = json::as_string(version);
        if !valid { return v_null(), true; }
        let expected, ok = parse_i64_decimal(raw);
        if !ok || expected < 0 { return v_null(), true; }

        var idem_key: u8[>..] = [];
        var idem_res: u8[>..] = [];
        let ikn = json::member(root, "idem_key");
        if ikn { let s, ok = json::as_string(ikn); if ok { idem_key.append(s); } }
        let irn = json::member(root, "idem_result");
        if irn { let s, ok = json::as_string(irn); if ok { idem_res.append(s); } }

        var replay: u8[>..] = [];
        let st = state_mem_commit_nodes(g_storage, w[..], b[..], e[..], ops, idem_key.len > 0, idem_key[..], idem_res[..], "[]", replay, expected);
        var out: u8[>..] = [];
        out.append("{\"status\":");
        format_int(out, st);
        if st == 2 {
            out.append(",\"replay\":");
            json::format_string(out, replay[..]);
        }
        out.push('}');
        return v_str(str_new(es, out[..])), true;
    }
    if op == 8 {
        // Cache get(ns, key)
        var ns: u8[>..] = []; js_val_to_utf8(es, a1, ns);
        var k: u8[>..] = []; js_val_to_utf8(es, a2, k);
        var out: u8[>..] = [];
        let rc = cache_get_json(g_storage, ns[..], k[..], out);
        if rc <= 0 { return v_null(), true; }
        return v_str(str_new(es, out[..])), true;
    }
    if op == 9 {
        // Cache put(ns, key, payload_json)
        var ns: u8[>..] = []; js_val_to_utf8(es, a1, ns);
        var k: u8[>..] = []; js_val_to_utf8(es, a2, k);
        var pay: u8[>..] = []; js_val_to_utf8(es, a3, pay);
        var doc: json::Node[>..] = [];
        var dec: u8[>..] = [];
        let root, err = json::parse(pay[..], doc, dec);
        if err.len > 0 || !root { return v_bool(false), true; }
        var status: i64 = 200;
        let sn = json::member(root, "status");
        if sn { let n, ok = json::as_i64(sn); if ok { status = n; } }
        var vary: u8[>..] = [];
        let vn = json::member(root, "vary");
        if vn { let s, ok = json::as_string(vn); if ok { vary.append(s); } }
        var exp_ms: i64 = 0;
        let en = json::member(root, "expires_at_ms");
        if en { let n, ok = json::as_i64(en); if ok { exp_ms = n; } }
        var body: u8[>..] = [];
        let bn = json::member(root, "body_b64");
        if bn { let s, ok = json::as_string(bn); if ok { let _d = base64::decode(body, s); } }
        // Re-serialize headers object cleanly.
        var hdr_json: u8[>..] = [];
        let hn = json::member(root, "headers");
        if hn {
            hdr_json.append("{\"pairs\":[");
            let pairs_n = json::member(hn, "pairs");
            if pairs_n {
                var pc .= pairs_n.first;
                var first = true;
                while pc {
                    if !first { hdr_json.push(','); }
                    first = false;
                    hdr_json.push('[');
                    let f0 .= pc.first;
                    if f0 {
                        let s0, _ok0 = json::as_string(f0);
                        json::format_string(hdr_json, s0);
                        hdr_json.push(',');
                        let f1 .= f0.next;
                        if f1 { let s1, _ok1 = json::as_string(f1); json::format_string(hdr_json, s1); }
                        else { hdr_json.append("\"\""); }
                    }
                    hdr_json.push(']');
                    pc .= pc.next;
                }
            }
            hdr_json.append("],\"__req_vary\":{");
            let rv = json::member(hn, "__req_vary");
            if rv {
                var rc .= rv.first;
                var first = true;
                while rc {
                    if !first { hdr_json.push(','); }
                    first = false;
                    json::format_key(hdr_json, rc.key);
                    let vs, _okv = json::as_string(rc);
                    json::format_string(hdr_json, vs);
                    rc .= rc.next;
                }
            }
            hdr_json.append("}}");
        } else {
            hdr_json.append("{\"pairs\":[],\"__req_vary\":{}}");
        }
        return v_bool(cache_put(g_storage, ns[..], k[..], status, hdr_json[..], body[..], vary[..], exp_ms)), true;
    }
    if op == 10 {
        // Cache delete(ns, key)
        var ns: u8[>..] = []; js_val_to_utf8(es, a1, ns);
        var k: u8[>..] = []; js_val_to_utf8(es, a2, k);
        return v_bool(cache_delete(g_storage, ns[..], k[..])), true;
    }
    if op == 11 {
        let realm = realm_now(es);
        let r = es.realms[realm];
        var pay: u8[>..] = [];
        js_val_to_utf8(es, a1, pay);
        let ticket = submit_transfer(realm, g_rt.str_buf[r.rules_off..r.rules_off + r.rules_len], pay[..]);
        if ticket != 0 { es.realms[realm].transfers += 1; }
        return v_int(ticket), true;
    }
    if op == 12 {
        var target: u8[>..] = []; js_val_to_utf8(es, a1, target);
        var req: u8[>..] = []; js_val_to_utf8(es, a2, req);
        let idx = rt_find_worker(target[..]);
        if idx < 0 || !g_rt.workers[idx].is_wasm || req.len < 2 { return v_null(), true; }
        var out: u8[>..] = [];
        var err: u8[>..] = [];
        let ok = if g_rt.workers[idx].scriptw {
            scriptw_service(idx, req[..], out, err)
        } else { rt_run_wasm(idx, req[..], out, err) };
        if !ok {
            out.clear();
            out.append("{\"error\":");
            json::format_string(out, err[..]);
            out.push('}');
        }
        return v_str(str_new(es, out[..])), true;
    }
    if op == 13 {
        // Crypto op(sub_op, payload_b64)
        let sub = a1.n as! i64;
        var pb64: u8[>..] = []; js_val_to_utf8(es, a2, pb64);
        var payload: u8[>..] = [];
        if !base64::decode(payload, pb64[..]) { return v_null(), true; }
        var raw_out: u8[>..] = [];
        if !webcrypto::run(sub, payload[..], raw_out) { return v_null(), true; }
        var b64: u8[>..] = [];
        base64::encode(b64, raw_out[..]);
        return v_str(str_new(es, b64[..])), true;
    }
    if op == 14 {
        // Random bytes(count) -> b64
        let n = a1.n as! i64;
        if n <= 0 || n > 65536 { return v_str(str_new(es, "")), true; }
        var raw: u8[>..] = [];
        raw.resize(n, 0);
        let _ok = random_bytes(raw[..]);
        var b64: u8[>..] = [];
        base64::encode(b64, raw[..]);
        return v_str(str_new(es, b64[..])), true;
    }
    if op == 15 {
        // Console log(level, message)
        var lvl: u8[>..] = []; js_val_to_utf8(es, a1, lvl);
        var msg: u8[>..] = []; js_val_to_utf8(es, a2, msg);
        var worker: u8[>..] = []; js_val_to_utf8(es, a3, worker);
        record_worker_console(worker[..], lvl[..], msg[..]);
        return v_undef(), true;
    }
    if op == 16 {
        // WebSocket op(sub, a2, a3, a4)
        var sub: u8[>..] = []; js_val_to_utf8(es, a1, sub);
        if sub[..] == "accept" {
            var w: u8[>..] = []; js_val_to_utf8(es, a2, w);
            var b: u8[>..] = []; js_val_to_utf8(es, a3, b);
            var ent: u8[>..] = []; js_val_to_utf8(es, a4, ent);
            var sid: u8[>..] = [];
            let _session = ws_register(w[..], b[..], ent[..], true, sid);
            return v_str(str_new(es, sid[..])), true;
        }
        if sub[..] == "list" {
            var w: u8[>..] = []; js_val_to_utf8(es, a2, w);
            var b: u8[>..] = []; js_val_to_utf8(es, a3, b);
            var ent: u8[>..] = []; js_val_to_utf8(es, a4, ent);
            var out: u8[>..] = [];
            ws_list(w[..], b[..], ent[..], out);
            return v_str(str_new(es, out[..])), true;
        }
        if sub[..] == "send_text" || sub[..] == "send_bin" || sub[..] == "close" {
            var hid: u8[>..] = []; js_val_to_utf8(es, a2, hid);
            var d3: u8[>..] = []; js_val_to_utf8(es, a3, d3);
            var d4: u8[>..] = []; js_val_to_utf8(es, a4, d4);
            for i in g_rt.ws_sessions.len {
                let s = g_rt.ws_sessions[i];
                if !s.open { continue; }
                if g_rt.ws_buf[s.id_off..s.id_off + s.id_len] == hid[..] {
                    if sub[..] == "close" {
                        let code, ok_c = parse_i64_decimal(d3[..]);
                        let ccode = if ok_c { code } else { 1000 };
                        let off = g_rt.ws_out_buf.len;
                        g_rt.ws_out_buf.append(d4[..]);
                        g_rt.ws_out.push(WsOutAction { conn_handle: s.conn_handle, kind: 3, code: ccode, data_off: off, data_len: d4.len });
                        g_rt.ws_sessions[i].open = false;
                    } else if sub[..] == "send_bin" {
                        var raw: u8[>..] = [];
                        let _ok = base64::decode(raw, d3[..]);
                        let off = g_rt.ws_out_buf.len;
                        g_rt.ws_out_buf.append(raw[..]);
                        g_rt.ws_out.push(WsOutAction { conn_handle: s.conn_handle, kind: 2, code: 0, data_off: off, data_len: raw.len });
                    } else {
                        let off = g_rt.ws_out_buf.len;
                        g_rt.ws_out_buf.append(d3[..]);
                        g_rt.ws_out.push(WsOutAction { conn_handle: s.conn_handle, kind: 1, code: 0, data_off: off, data_len: d3.len });
                    }
                    break;
                }
            }
            return v_undef(), true;
        }
        return v_undef(), true;
    }
    if op == 17 {
        // Asset fetch(worker, path)
        var w: u8[>..] = []; js_val_to_utf8(es, a1, w);
        var path: u8[>..] = []; js_val_to_utf8(es, a2, path);
        let idx = rt_find_worker(w[..]);
        var st: i64 = 404;
        var hdrs: u8[>..] = [];
        var body: u8[>..] = [];
        if idx < 0 || !rt_lookup_asset(idx, path[..], st, hdrs, body) {
            return v_str(str_new(es, "{\"found\":false}")), true;
        }
        var b64: u8[>..] = [];
        base64::encode(b64, body[..]);
        var out: u8[>..] = [];
        out.append("{\"found\":true,\"status\":");
        format_int(out, st);
        out.append(",\"headers\":[");
        var pos: i64 = 0;
        var first = true;
        while pos < hdrs.len {
            var nl = find_byte(hdrs[..], '\n', pos);
            if nl < 0 { nl = hdrs.len; }
            let line = ascii_trim(hdrs[pos..nl]);
            let col = find_byte(line, ':', 0);
            if col > 0 {
                if !first { out.push(','); }
                first = false;
                out.push('[');
                json::format_string(out, ascii_trim(line[..col]));
                out.push(',');
                json::format_string(out, ascii_trim(line[col + 1..]));
                out.push(']');
            }
            pos = nl + 1;
        }
        out.append("],\"body_b64\":");
        json::format_string(out, b64[..]);
        out.push('}');
        return v_str(str_new(es, out[..])), true;
    }
    if op == 18 {
        var w: u8[>..] = []; js_val_to_utf8(es, a1, w);
        let idx = rt_find_worker(w[..]);
        if idx < 0 { return v_null(), true; }
        let entry = g_rt.workers[idx];
        if entry.is_wasm { return v_bool(true), true; }
        return realm_hook(es, entry.realm, "__dd_service");
    }
    if op == 19 {
        let realm = realm_now(es);
        if a1.k == VK_OBJ && es.realms[realm].hooks < 0 { es.realms[realm].hooks = a1.r; }
        return v_undef(), true;
    }
    if op == 25 {
        let realm = realm_now(es);
        es.realms[realm].users += a1.n as! i64;
        if es.realms[realm].retiring { retire_realm(realm); }
        return v_undef(), true;
    }
    if op == 20 || op == 21 {
        // Streaming response metadata ready: (streamId, meta_json)
        let sid = a1.n as! i64;
        var meta: u8[>..] = []; js_val_to_utf8(es, a2, meta);
        let off = g_rt.stream_out_buf.len;
        g_rt.stream_out_buf.append(meta[..]);
        g_rt.stream_out.push(StreamOutAction { stream_id: sid, kind: if op == 20 { 5 } else { 1 }, data_off: off, data_len: meta.len });
        return v_undef(), true;
    }
    if op == 22 {
        // Streaming response body chunk: (streamId, chunk_b64, done_str)
        let sid = a1.n as! i64;
        var b64: u8[>..] = []; js_val_to_utf8(es, a2, b64);
        var done_s: u8[>..] = []; js_val_to_utf8(es, a3, done_s);
        if done_s[..] == "1" {
            g_rt.stream_out.push(StreamOutAction { stream_id: sid, kind: 3, data_off: 0, data_len: 0 });
        } else if b64.len == 0 && !g_rt.dev_mode {
            g_rt.stream_out.push(StreamOutAction { stream_id: sid, kind: 2, data_off: 0, data_len: 0 });
        } else if b64.len > 0 {
            var raw: u8[>..] = [];
            let _ok = base64::decode(raw, b64[..]);
            if raw.len > 0 {
                let off = g_rt.stream_out_buf.len;
                g_rt.stream_out_buf.append(raw[..]);
                g_rt.stream_out.push(StreamOutAction { stream_id: sid, kind: 2, data_off: off, data_len: raw.len });
            }
        }
        return v_undef(), true;
    }
    if op == 23 {
        let sid = a1.n as! i64;
        if !g_rt.streams.contains(sid) { return v_undef(), true; }
        g_rt.streams.remove(sid);
        let realm = realm_now(es);
        es.realms[realm].users -= 1;
        if es.realms[realm].retiring { retire_realm(realm); }
        var wn: u8[>..] = []; js_val_to_utf8(es, a2, wn);
        let widx = rt_find_worker(wn[..]);
        if widx >= 0 && g_rt.workers[widx].realm == realm && g_rt.workers[widx].inflight_total > 0 {
            g_rt.workers[widx].inflight_total -= 1;
        }
        if g_rt.active_streams > 0 { g_rt.active_streams -= 1; }
        return v_undef(), true;
    }
    if op == 24 {
        // Streaming fetch error: (streamId, err_msg)
        let sid = a1.n as! i64;
        var em: u8[>..] = []; js_val_to_utf8(es, a2, em);
        let off = g_rt.stream_out_buf.len;
        g_rt.stream_out_buf.append(em[..]);
        g_rt.stream_out.push(StreamOutAction { stream_id: sid, kind: 4, data_off: off, data_len: em.len });
        return v_undef(), true;
    }
    return v_undef(), true;
}

// --- Runtime lifecycle & execution ---
fn rt_init(data_dir: const u8[:], in_memory: bool, dev_mode: bool) -> bool {
    g_rt.dev_mode = dev_mode;
    if !storage_init(g_storage, data_dir, in_memory) {
        return false;
    }
    let _events = tcp::completion_fd();
    es_init(g_es);
    g_es.gc_host = true;
    host_clock(g_es);
    // Compile the API once. Each deployment instantiates its own closures
    // and web constructors in a new global environment.
    if !compile_boot(URL_JS) || !compile_boot(READABLE_JS) || !compile_boot(STRUCTURED_JS) ||
        !compile_boot(WEB_RUNTIME_JS) { return false; }
    g_es.quiet_tmpls = g_es.tmpls.len;
    // The VM uses shared intrinsic prototype IDs. Keep this seed immutable.
    // The global bindings themselves are copied with their original flags.
    for i in g_es.objs.len {
        if i == g_es.global { continue; }
        g_es.objs[i].extensible = false;
        var prop: i64 = g_es.objs[i].first;
        while prop >= 0 {
            g_es.props[prop].flags = (g_es.props[prop].flags & (PF_ENUM | PF_ACCESSOR)) as i32;
            prop = g_es.props[prop].next;
        }
    }
    gc_init(g_es, g_es.objs.len);
    g_rt.initialized = true;
    return true;
}

fn compile_boot(src: const u8[:]) -> bool {
    let start = g_es.src.len;
    g_es.src.append(src);
    let t = compile_source(g_es, start, g_es.src.len, false);
    if t < 0 { return false; }
    g_rt.boot.push(t);
    return true;
}

fn realm_hook(es: Es&, realm: i64, name: const u8[:]) -> Val, bool {
    if realm < 0 || es.realms[realm].hooks < 0 { return v_undef(), false; }
    let p = own_prop(es, es.realms[realm].hooks, atom(es, name));
    if p < 0 { return v_undef(), false; }
    return es.props[p].v, true;
}

fn begin_turn(realm: i64) {
    g_es.realm = realm;
    g_es.fuel = 10000000;
    host_clock(g_es);
}

fn new_worker_realm(rules: const u8[:]) -> i64 {
    let global = obj_new(g_es, P_OBJECT, OC_PLAIN);
    let off, len = rt_push_str(rules);
    let r = Realm { global: global, rules_off: off, rules_len: len, .. };
    var realm = g_es.realms.len;
    if g_es.free_realms.len > 0 {
        realm = g_es.free_realms.pop();
        g_es.realms[realm] = r;
    } else { g_es.realms.push(r); }
    var prop: i64 = g_es.objs[g_es.global].first;
    while prop >= 0 {
        let p = g_es.props[prop];
        var value = p.v;
        if value.k == VK_OBJ && value.r == g_es.global { value = v_obj(global); }
        put_prop(g_es, global, p.key, value, p.flags);
        prop = p.next;
    }
    begin_turn(realm);
    for t in g_rt.boot {
        let f = closure_in_world(g_es, t, -1, realm * 2);
        let _v, ok = call0(g_es, v_obj(f), v_obj(global));
        if !ok {
            report_uncaught(g_es, g_es.exc);
            g_es.realms[realm].retired = true;
            return -1;
        }
    }
    return realm;
}

fn retire_realm(realm: i64) {
    if realm < 1 { return; }
    g_es.realms[realm].retiring = true;
    if g_es.realms[realm].users > 0 || g_es.realms[realm].transfers > 0 { return; }
    g_es.realms[realm].retired = true;
    for i in g_es.timers.len {
        if g_es.timers[i].realm == realm { g_es.timers[i].live = false; }
    }
}

fn retire_worker(w: WorkerEntry) {
    if w.scriptw { script_forget(w.scriptw_id); }
    retire_realm(w.realm);
}

fn check_turn(realm: i64, sid: i64) {
    if g_es.fuel != 0 || realm < 1 { return; }
    begin_turn(realm);
    let fn_v, found = realm_hook(g_es, realm, "__dd_limit");
    if found { let _v, _ok = call1(g_es, fn_v, v_undef(), v_int(sid)); }
    for i in g_es.timers.len {
        if g_es.timers[i].realm == realm { g_es.timers[i].live = false; }
    }
}

fn pump_transfers() {
    while transfer_count > 0 {
        let done, ready = qpoll<TransferResult>();
        if !ready { break; }
        transfer_count -= 1;
        g_es.realms[done.realm].transfers -= 1;
        begin_turn(done.realm);
        let callback, found = realm_hook(g_es, done.realm, "__dd_transfer");
        if !found { continue; }
        let base = g_es.sp;
        push(g_es, callback);
        push(g_es, v_undef());
        push(g_es, v_int(done.id));
        push(g_es, v_str(str_new(g_es, done.bytes[..])));
        let _v, _ok = call_at(g_es, base + 2, 2);
        g_es.sp = base;
        run_microtasks(g_es);
        check_turn(done.realm, 0);
        if g_es.realms[done.realm].retiring { retire_realm(done.realm); }
    }
}

// Initialization and WebSocket hooks have a synchronous caller. Ordinary
// production responses use the event loop and never wait here for I/O.
fn rt_pump_es_until_done(realm: i64) -> bool {
    var poll = tcp::PollSet {};
    let until = clock_ns() + 30000000000;
    while g_es.fuel > 0 && clock_ns() < until {
        host_clock(g_es);
        run_event_loop(g_es, 0);
        let done, ok = realm_hook(g_es, realm, "__dd_last_done");
        if ok && truthy(g_es, done) { return true; }
        var pending = transfer_count > 0;
        for t in g_es.timers { if t.live { pending = true; break; } }
        if !pending { return false; }
        tcp::reset(poll);
        tcp::watch(poll, tcp::completion_fd(), false);
        let _n = tcp::wait(poll, 5);
        pump_transfers();
    }
    return false;
}

fn rt_read_es_global_str(realm: i64, name: const u8[:], out: u8[>..]&) {
    let v, ok = realm_hook(g_es, realm, name);
    if ok && v.k == VK_STR { str_utf8(g_es, v.r, out); }
}

fn rt_prepare_worker(
    candidate: WorkerEntry&,
    name: const u8[:],
    dep_id: const u8[:],
    source: const u8[:],
    config_json: const u8[:],
    assets_json: const u8[:],
    server_modules_json: const u8[:],
    asset_headers: const u8[:],
    temporary: bool,
    expires_at_ms: i64,
    err_out: u8[>..]&,
) -> bool {
    // Detect pure Wasm worker: empty source + 1 CompiledWasm server module.
    var is_wasm = false;
    var wasm_bytes: u8[>..] = [];
    if ascii_trim(source).len == 0 && server_modules_json.len > 2 {
        var mdoc: json::Node[>..] = [];
        var mdec: u8[>..] = [];
        let mroot, merr = json::parse(server_modules_json, mdoc, mdec);
        if merr.len == 0 && mroot {
            let first .= mroot.first;
            if first && !first.next {
                let tn = json::member(first, "type");
                var kind_s: u8[>..] = [];
                if tn { let s, ok = json::as_string(tn); if ok { kind_s.append(s); } }
                if kind_s[..] == "CompiledWasm" || kind_s[..] == "wasm" || kind_s[..] == "compiledwasm" {
                    let cn = json::member(first, "content_base64");
                    if cn {
                        let b64, okb = json::as_string(cn);
                        if okb && base64::decode(wasm_bytes, b64) && wasm_bytes.len >= 8 && wasm_bytes[0] == 0 && wasm_bytes[1] == 'a' && wasm_bytes[2] == 's' && wasm_bytes[3] == 'm' {
                            is_wasm = true;
                        } else {
                            err_out.append("invalid pure-Wasm module binary");
                            return false;
                        }
                    }
                }
            }
        }
    }

    var scriptw = false;
    var realm: i64 = -1;
    var rules: u8[>..] = [];
    if g_rt.dev_mode { rules.append("*\n"); }
    var binding_names: u8[>..] = [];
    var is_public = false;
    var cache_enabled = false;
    if config_json.len > 0 {
        var cdoc: json::Node[>..] = [];
        var cdec: u8[>..] = [];
        let croot, cerr = json::parse(config_json, cdoc, cdec);
        if cerr.len == 0 && croot {
            let hosts = json::member(croot, "egress_allow_hosts");
            if hosts {
                var host .= hosts.first;
                while host {
                    let rule, valid = json::as_string(host);
                    if !valid || find_byte(rule, '\n', 0) >= 0 { err_out.append("invalid egress host"); return false; }
                    rules.append(ascii_trim(rule)); rules.push('\n');
                    host .= host.next;
                }
            }
            let runtime = json::member(croot, "runtime");
            if runtime {
                let v, ok = json::as_string(runtime);
                scriptw = ok && v == "scriptw";
            }
            if scriptw {
                let bindings = json::member(croot, "bindings");
                if bindings {
                    var b .= bindings.first;
                    while b {
                        let t = json::member(b, "type");
                        guard t else { err_out.append("missing binding type"); return false; }
                        let kind, ok = json::as_string(t);
                        if !ok || (kind != "kv" && kind != "memory") { err_out.append("Scriptw supports KV and Memory bindings only"); return false; }
                        let bn = json::member(b, "binding");
                        guard bn else { err_out.append("missing binding name"); return false; }
                        let key, valid = json::as_string(bn);
                        if !valid || key.len == 0 { err_out.append("invalid binding name"); return false; }
                        binding_names.push(if kind == "memory" { 1 } else { 0 });
                        put_bytes_u32(binding_names, key);
                        b .= b.next;
                    }
                }
            }
            let pn = json::member(croot, "public");
            if pn { let b, ok = json::as_bool(pn); if ok { is_public = b; } }
            let cn = json::member(croot, "cache");
            if cn {
                let en = json::member(cn, "enabled");
                if en { let b, ok = json::as_bool(en); if ok { cache_enabled = b; } }
            }
        }
    }

    var wasm_module: wrt::ModuleHandle = wrt::ModuleHandle {};
    var scriptw_id: i64 = 0;
    if scriptw {
        if server_modules_json.len > 2 || is_wasm {
            err_out.append("Scriptw expects a single bundled JavaScript worker");
            return false;
        }
        var unused: u8[>..] = [];
        // Never reuse an ID, even if initialization or persistence fails.
        scriptw_id = g_rt.next_scriptw_id;
        g_rt.next_scriptw_id += 1;
        if !scriptw_compile(scriptw_id, source, binding_names[..], err_out) { return false; }
        if !scriptw_run(scriptw_id, -1, "", unused, err_out) {
            script_forget(scriptw_id);
            return false;
        }
        is_wasm = true;
    } else if is_wasm {
        wasm_module = wasm_compile(wasm_bytes[..], err_out);
        if wasm_module.index < 0 || !wasm_check_worker(wasm_module, err_out) { return false; }
    } else {
        // Validate & load JS worker into Goose ES VM.
        realm = new_worker_realm(rules[..]);
        if realm < 0 { err_out.append("web API initialization failed"); return false; }
        let load_fn, ok_fn = realm_hook(g_es, realm, "__dd_load_worker");
        if !ok_fn || load_fn.k != VK_OBJ {
            retire_realm(realm);
            err_out.append("internal error: __dd_load_worker missing");
            return false;
        }
        let base = g_es.sp;
        push(g_es, load_fn);
        push(g_es, v_undef());
        push(g_es, v_str(str_new(g_es, name)));
        push(g_es, v_str(str_new(g_es, source)));
        push(g_es, v_str(str_new(g_es, config_json)));
        push(g_es, v_str(str_new(g_es, server_modules_json)));
        let _r, call_ok = call_at(g_es, base + 2, 4);
        g_es.sp = base;
        if !call_ok {
            retire_realm(realm);
            err_out.append("failed to invoke worker loader");
            return false;
        }
        let done = rt_pump_es_until_done(realm);
        var load_err: u8[>..] = [];
        rt_read_es_global_str(realm, "__dd_last_error", load_err);
        if !done || load_err.len > 0 {
            retire_realm(realm);
            if load_err.len > 0 { err_out.append(load_err[..]); }
            else { err_out.append("worker module failed to initialize"); }
            return false;
        }
    }

    let noff, nlen = rt_push_str(name);
    let doff, dlen = rt_push_str(dep_id);
    let coff, clen = rt_push_str(config_json);
    let aoff, alen = rt_push_str(assets_json);
    let hoff, hlen = rt_push_str(asset_headers);
    let woff, wlen = rt_push_str(if scriptw { source } else { wasm_bytes[..] });
    let boff, blen = rt_push_str(binding_names[..]);

    candidate = WorkerEntry {
        active: true, realm: realm,
        name_off: noff, name_len: nlen,
        dep_off: doff, dep_len: dlen,
        cfg_off: coff, cfg_len: clen,
        assets_off: aoff, assets_len: alen,
        hdrs_off: hoff, hdrs_len: hlen,
        wasm_module: wasm_module, scriptw: scriptw, scriptw_id: scriptw_id,
        bindings_off: boff, bindings_len: blen,
        code_off: woff, code_len: wlen,
        is_wasm: is_wasm,
        is_public: is_public,
        cache_enabled: cache_enabled,
        temporary: temporary,
        expires_at_ms: expires_at_ms,
        generation: 1,
        spawn_count: 1,
        ..
    };
    return true;
}

fn rt_record_restore_failure(name: const u8[:]) {
    let off, len = rt_push_str(name);
    g_rt.restore_failures.push(Span { off: off, len: len });
}

fn rt_clear_restore_failure(name: const u8[:]) {
    for i in g_rt.restore_failures.len {
        let span = g_rt.restore_failures[i];
        if g_rt.str_buf[span.off..span.off + span.len] == name {
            let last = g_rt.restore_failures.pop();
            if i < g_rt.restore_failures.len { g_rt.restore_failures[i] = last; }
            return;
        }
    }
}

fn rt_publish_worker(name: const u8[:], candidate: WorkerEntry) {
    rt_clear_restore_failure(name);
    let existing = rt_find_worker(name);
    if existing < 0 {
        g_rt.workers.push(candidate);
        return;
    }
    let prev = g_rt.workers[existing];
    retire_worker(prev);
    var next = candidate;
    next.generation = prev.generation + 1;
    next.listener_handle = prev.listener_handle;
    next.listener_port = prev.listener_port;
    next.reuse_count = prev.reuse_count;
    next.spawn_count = prev.spawn_count + 1;
    g_rt.workers[existing] = next;
}

fn rt_restore_from_storage() {
    var res = SqlResult {};
    if !ctrl_load_active_deployments(g_storage, res) {
        // No individual redeployment can establish what else was missing.
        rt_record_restore_failure("active deployment lookup failed");
        return;
    }
    for r in res.row_count {
        let wname = sql_cell_bytes(res, r, 0);
        if sql_cell_is_null(res, r, 1) {
            rt_record_restore_failure(wname);
            continue;
        }
        let dep_id = sql_cell_bytes(res, r, 1);
        let source = sql_cell_bytes(res, r, 2);
        let cfg = sql_cell_bytes(res, r, 3);
        let assets = sql_cell_bytes(res, r, 4);
        let smods = sql_cell_bytes(res, r, 5);
        var ahdrs: u8[>..] = [];
        if !sql_cell_is_null(res, r, 6) { ahdrs.append(sql_cell_bytes(res, r, 6)); }
        let temp = sql_cell_i64(res, r, 7) != 0;
        var exp: i64 = 0;
        if !sql_cell_is_null(res, r, 8) { exp = sql_cell_i64(res, r, 8); }
        var err: u8[>..] = [];
        var candidate = WorkerEntry {};
        if !rt_prepare_worker(candidate, wname, dep_id, source, cfg, assets, smods, ahdrs[..], temp, exp, err) {
            rt_record_restore_failure(wname);
        } else {
            rt_publish_worker(wname, candidate);
        }
    }
}

fn rt_deploy(
    name: const u8[:],
    source: const u8[:],
    config_json: const u8[:],
    assets_json: const u8[:],
    server_modules_json: const u8[:],
    has_asset_headers: bool,
    asset_headers: const u8[:],
    temporary: bool,
    out_dep_id: u8[>..]&,
    err_out: u8[>..]&,
) -> i64 {
    var dep_id: u8[>..] = [];
    let exp_ms = if temporary { now_unix_ms() + 3600000 } else { 0 };
    // Compile and initialize before changing either active deployment pointer.
    uuid_v4(dep_id);
    var candidate = WorkerEntry {};
    if !rt_prepare_worker(candidate, name, dep_id[..], source, config_json, assets_json, server_modules_json, asset_headers, temporary, exp_ms, err_out) {
        return ERR_BAD_REQUEST;
    }
    if !ctrl_save_deployment(g_storage, name, source, config_json, assets_json, server_modules_json, has_asset_headers, asset_headers, temporary, exp_ms, dep_id[..]) {
        retire_worker(candidate);
        err_out.append("failed to persist deployment");
        return ERR_STORAGE_UNAVAILABLE;
    }
    rt_publish_worker(name, candidate);
    out_dep_id.append(dep_id[..]);
    return ERR_OK;
}

fn rt_undeploy(name: const u8[:]) -> bool {
    if ctrl_undeploy(g_storage, name) < 0 { return false; }
    rt_clear_restore_failure(name);
    let idx = rt_find_worker(name);
    if idx >= 0 {
        retire_worker(g_rt.workers[idx]);
        g_rt.workers[idx].active = false;
    }
    return true;
}

fn rt_rollback(name: const u8[:], dep_id: const u8[:], err_out: u8[>..]&) -> i64 {
    // Reload this worker's deployment from control.db.
    var p = SqlParams {};
    var res = SqlResult {};
    sqlp_reset(p);
    sqlp_text(p, dep_id);
    if !sql_query(g_storage.control_db, "SELECT worker_name, deployment_id, source, config_json, assets_json, server_modules_json, asset_headers, temporary, expires_at_ms FROM deployments WHERE deployment_id = ?", p, res) {
        err_out.append("failed to load deployment");
        return ERR_INTERNAL;
    }
    if res.row_count == 0 || sql_cell_bytes(res, 0, 0) != name {
        err_out.append("deployment not found");
        return ERR_NOT_FOUND;
    }
    var ahdrs: u8[>..] = [];
    if !sql_cell_is_null(res, 0, 6) { ahdrs.append(sql_cell_bytes(res, 0, 6)); }
    let temp = sql_cell_i64(res, 0, 7) != 0;
    var exp: i64 = 0;
    if !sql_cell_is_null(res, 0, 8) { exp = sql_cell_i64(res, 0, 8); }
    var candidate = WorkerEntry {};
    if !rt_prepare_worker(
        candidate,
        sql_cell_bytes(res, 0, 0),
        sql_cell_bytes(res, 0, 1),
        sql_cell_bytes(res, 0, 2),
        sql_cell_bytes(res, 0, 3),
        sql_cell_bytes(res, 0, 4),
        sql_cell_bytes(res, 0, 5),
        ahdrs[..],
        temp,
        exp,
        err_out,
    ) {
        return ERR_RUNTIME;
    }
    let rc = ctrl_rollback(g_storage, name, dep_id);
    if rc <= 0 { retire_worker(candidate); }
    if rc < 0 { err_out.append("storage rollback failed"); return ERR_STORAGE_UNAVAILABLE; }
    if rc == 0 { err_out.append("deployment not found"); return ERR_NOT_FOUND; }
    rt_publish_worker(name, candidate);
    return ERR_OK;
}

// Scriptw uses the same binary frame for direct HTTP and service calls.
// Only the ES runtime side of the service boundary uses JSON and base64.
fn scriptw_service(idx: i64, data: const u8[:], out: u8[>..]&, err: u8[>..]&) -> bool {
    var doc: json::Node[>..] = [];
    var dec: u8[>..] = [];
    let root, parse_err = json::parse(data, doc, dec);
    if parse_err.len > 0 || !root { return false; }
    let method = json::member(root, "method");
    let url = json::member(root, "url");
    let body = json::member(root, "body_b64");
    let headers = json::member(root, "headers");
    if !method || !url || !body || !headers { return false; }
    let verb, ok1 = json::as_string(method);
    let target, ok2 = json::as_string(url);
    let encoded, ok3 = json::as_string(body);
    var raw: u8[>..] = [];
    if !ok1 || !ok2 || !ok3 || !base64::decode(raw, encoded) { return false; }
    var input: u8[>..] = [];
    input.push(0);
    put_bytes_u32(input, verb);
    put_bytes_u32(input, target);
    put_bytes_u32(input, raw[..]);
    var pair .= headers.first;
    while pair {
        let key .= pair.first;
        if !key { return false; }
        let val .= key.next;
        if !val { return false; }
        let name, ok4 = json::as_string(key);
        let value, ok5 = json::as_string(val);
        if !ok4 || !ok5 || !worker_header_valid(name, value) { return false; }
        put_bytes_u32(input, name);
        put_bytes_u32(input, value);
        pair .= pair.next;
    }
    var response: u8[>..] = [];
    if !rt_run_wasm(idx, input[..], response, err) { return false; }
    var status: i64 = 0;
    var pairs: u8[>..] = [];
    raw.clear();
    if !scriptw_response(response[..], status, pairs, raw, true) {
        err.append("invalid Scriptw service response");
        return false;
    }
    out.append("{\"status\":"); format_int(out, status);
    out.append(",\"headers\":["); out.append(pairs[..]);
    out.append("],\"body_b64\":\""); base64::encode(out, raw[..]); out.append("\"}");
    return true;
}

fn scriptw_request(req: const HttpRequest&, method: const u8[:], url: const u8[:], out: u8[>..]&) -> bool {
    out.push(0);
    put_bytes_u32(out, method);
    put_bytes_u32(out, url);
    put_bytes_u32(out, req.body[..]);
    var host: u8[>..] = [];
    let override_host = http_req_header(req, "x-dd-dev-request-host", host) && host.len > 0;
    for i in req.headers.len {
        let h = req.headers[i];
        let name = req.hdr_buf[h.name_off..h.name_off + h.name_len];
        let value = req.hdr_buf[h.val_off..h.val_off + h.val_len];
        if !worker_header_valid(name, value) { return false; }
        if name == "x-dd-dev-request-url" || name == "x-dd-dev-request-host" || (override_host && name == "host") { continue; }
        put_bytes_u32(out, name);
        put_bytes_u32(out, value);
    }
    if override_host {
        put_bytes_u32(out, "host");
        put_bytes_u32(out, host[..]);
    }
    return true;
}

fn worker_header_valid(name: const u8[:], value: const u8[:]) -> bool {
    if !client::token(name) { return false; }
    for c in value { if (c < 32 && c != '\t') || c == 127 { return false; } }
    return true;
}

fn scriptw_response(data: const u8[:], status: i64&, headers: u8[>..]&, body: u8[>..]&, service: bool) -> bool {
    let pos = scriptw_response_headers(data, status, headers, service);
    if pos < 0 { return false; }
    body.append(data[pos..]);
    return true;
}

fn scriptw_response_headers(data: const u8[:], status: i64&, headers: u8[>..]&, service: bool) -> i64 {
    if data.len < 8 { return -1; }
    status = get_u32_le(data, 0);
    if status < 100 || status > 599 { return -1; }
    let count: i64 = get_u32_le(data, 4);
    var pos: i64 = 8;
    for _ in count {
        if pos + 4 > data.len { return -1; }
        let n: i64 = get_u32_le(data, pos);
        pos += 4;
        if pos + n + 4 > data.len { return -1; }
        let name = data[pos..pos + n];
        pos += n;
        let m: i64 = get_u32_le(data, pos);
        pos += 4;
        if pos + m > data.len { return -1; }
        let value = data[pos..pos + m];
        if !worker_header_valid(name, value) { return -1; }
        if service {
            if headers.len > 0 { headers.push(','); }
            headers.push('['); json::format_string(headers, name); headers.push(',');
            json::format_string(headers, value); headers.push(']');
        } else {
            headers.append(name); headers.append(": "); headers.append(value); headers.push('\n');
        }
        pos += m;
    }
    return pos;
}

// --- Invoke a worker's fetch(request, env, ctx) ---
fn rt_invoke_fetch(
    worker_idx: i64,
    method: const u8[:],
    full_url: const u8[:],
    req: const HttpRequest&,
    conn_handle: i64,
    out_status: i64&,
    out_headers: u8[>..]&,
    out_body: u8[>..]&,
    out_ws_handle: u8[>..]&,
    err_out: u8[>..]&,
) -> bool {
    let w = g_rt.workers[worker_idx];
    let wname = g_rt.str_buf[w.name_off..w.name_off + w.name_len];
    g_rt.workers[worker_idx].reuse_count += 1;

    g_rt.active_worker_name.clear();
    g_rt.active_worker_name.append(wname);
    g_rt.ws_pending_conn = conn_handle;

    if w.scriptw {
        g_rt.ws_pending_conn = -1;
        g_rt.script_accept = -1;
        var input: u8[>..] = [];
        var output: u8[>..] = [];
        if !scriptw_request(req, method, full_url, input) { err_out.append("invalid request header"); return false; }
        if http_is_websocket_upgrade(req) { g_rt.ws_pending_conn = conn_handle; }
        let ok = rt_run_wasm(worker_idx, input[..], output, err_out);
        g_rt.ws_pending_conn = -1;
        if !ok { return false; }
        if !scriptw_response(output[..], out_status, out_headers, out_body, false) {
            err_out.append("invalid Scriptw response");
            return false;
        }
        if out_status == 101 && g_rt.script_accept >= 0 {
            let session = g_rt.ws_sessions[g_rt.script_accept];
            g_rt.ws_sessions[g_rt.script_accept].open = true;
            out_ws_handle.append(g_rt.ws_buf[session.id_off..session.id_off + session.id_len]);
        }
        return true;
    }

    // Build request JSON payload for JS runtime.
    var req_json: u8[>..] = [];
    req_json.append("{\"method\":");
    json::format_string(req_json, method);
    req_json.append(",\"url\":");
    json::format_string(req_json, full_url);
    req_json.append(",\"headers\":[");
    var dev_host: u8[>..] = [];
    let has_dev_host = g_rt.dev_mode && http_req_header(req, "x-dd-dev-request-host", dev_host) && dev_host.len > 0;
    var hfirst = true;
    for i in req.headers.len {
        let h = req.headers[i];
        let hn = req.hdr_buf[h.name_off..h.name_off + h.name_len];
        let hv = req.hdr_buf[h.val_off..h.val_off + h.val_len];
        // Strip internal dev transport headers (and loopback host when overridden) before passing to worker.
        if g_rt.dev_mode && (hn == "x-dd-dev-request-url" || hn == "x-dd-dev-request-host") { continue; }
        if has_dev_host && hn == "host" { continue; }
        if !hfirst { req_json.push(','); }
        hfirst = false;
        req_json.push('[');
        json::format_string(req_json, hn);
        req_json.push(',');
        json::format_string(req_json, hv);
        req_json.push(']');
    }
    if has_dev_host {
        if !hfirst { req_json.push(','); }
        req_json.append("[\"host\",");
        json::format_string(req_json, dev_host[..]);
        req_json.push(']');
    }
    req_json.push(']');
    var b64: u8[>..] = [];
    if req.body.len > 0 { base64::encode(b64, req.body[..]); }
    req_json.append(",\"body_b64\":");
    json::format_string(req_json, b64[..]);
    req_json.push('}');

    var res_json: u8[>..] = [];
    if w.is_wasm {
        g_rt.ws_pending_conn = -1;
        if !rt_run_wasm(worker_idx, req_json[..], res_json, err_out) { return false; }
    } else {
        begin_turn(w.realm);
        let inv_fn, ok_fn = realm_hook(g_es, w.realm, "__dd_invoke_fetch");
        if !ok_fn || inv_fn.k != VK_OBJ {
            err_out.append("internal error: __dd_invoke_fetch missing");
            g_rt.ws_pending_conn = -1;
            return false;
        }

        let base = g_es.sp;
        push(g_es, inv_fn);
        push(g_es, v_undef());
        push(g_es, v_str(str_new(g_es, g_rt.str_buf[w.name_off..w.name_off + w.name_len])));
        push(g_es, v_str(str_new(g_es, req_json[..])));
        let _r, call_ok = call_at(g_es, base + 2, 2);
        g_es.sp = base;
        if !call_ok {
            err_out.append("failed to invoke worker fetch");
            g_rt.ws_pending_conn = -1;
            return false;
        }

        let done = rt_pump_es_until_done(w.realm);
        g_rt.ws_pending_conn = -1;

        var inv_err: u8[>..] = [];
        rt_read_es_global_str(w.realm, "__dd_last_error", inv_err);
        if !done || inv_err.len > 0 {
            if inv_err.len > 0 { err_out.append(inv_err[..]); }
            else { err_out.append("worker fetch did not settle"); }
            return false;
        }

        rt_read_es_global_str(w.realm, "__dd_last_result", res_json);
    }
    return decode_response(res_json[..], out_status, out_headers, out_body, out_ws_handle, err_out);
}

fn decode_response(res_json: const u8[:], out_status: i64&, out_headers: u8[>..]&, out_body: u8[>..]&,
    out_ws_handle: u8[>..]&, err_out: u8[>..]&) -> bool {
    var rdoc: json::Node[>..] = [];
    var rdec: u8[>..] = [];
    let rroot, rerr = json::parse(res_json, rdoc, rdec);
    if rerr.len > 0 || !rroot {
        err_out.append("invalid worker response envelope");
        return false;
    }
    let stn = json::member(rroot, "status");
    out_status = 200;
    if stn { let n, ok = json::as_i64(stn); if ok { out_status = n; } }
    let hdn = json::member(rroot, "headers");
    if hdn {
        var cur .= hdn.first;
        while cur {
            let f0 .= cur.first;
            if f0 {
                let k, _ok0 = json::as_string(f0);
                let f1 .= f0.next;
                if f1 {
                    let v, _ok1 = json::as_string(f1);
                    if !worker_header_valid(k, v) { err_out.append("invalid worker header"); return false; }
                    out_headers.append(k);
                    out_headers.append(": ");
                    out_headers.append(v);
                    out_headers.push('\n');
                }
            }
            cur .= cur.next;
        }
    }
    let bn = json::member(rroot, "body_b64");
    if bn {
        let sb64, okb = json::as_string(bn);
        if okb && sb64.len > 0 { let _d = base64::decode(out_body, sb64); }
    }
    let wsn = json::member(rroot, "ws_handle");
    if wsn {
        let sh, okw = json::as_string(wsn);
        if okw && sh.len > 0 { out_ws_handle.append(sh); }
    }
    gc_idle(g_es);
    return true;
}

// --- Invoke a worker's wake(event) for WebSocket messages & close ---
fn rt_invoke_ws_wake(conn_handle: i64, ev_type: const u8[:], is_binary: bool, data: const u8[:], close_code: i64, close_reason: const u8[:]) {
    var sess_idx: i64 = -1;
    for i in g_rt.ws_sessions.len {
        let s = g_rt.ws_sessions[i];
        if s.open && s.conn_handle == conn_handle {
            sess_idx = i;
            break;
        }
    }
    if sess_idx < 0 { return; }
    let s = g_rt.ws_sessions[sess_idx];
    let wname = g_rt.ws_buf[s.worker_off..s.worker_off + s.worker_len];
    let bname = g_rt.ws_buf[s.binding_off..s.binding_off + s.binding_len];
    let ename = g_rt.ws_buf[s.entity_off..s.entity_off + s.entity_len];
    let hid = g_rt.ws_buf[s.id_off..s.id_off + s.id_len];

    let widx = rt_find_worker(wname);
    if widx < 0 { return; }
    let w = g_rt.workers[widx];
    if w.is_wasm && !w.scriptw { return; }

    var ev_json: u8[>..] = [];
    ev_json.append("{\"type\":");
    json::format_string(ev_json, ev_type);
    ev_json.append(",\"handle\":");
    json::format_string(ev_json, hid);
    ev_json.append(",\"binary\":");
    json::format_bool(ev_json, is_binary);
    if is_binary {
        var b64: u8[>..] = [];
        base64::encode(b64, data);
        ev_json.append(",\"data_b64\":");
        json::format_string(ev_json, b64[..]);
    } else {
        ev_json.append(",\"data\":");
        json::format_string(ev_json, data);
    }
    ev_json.append(",\"code\":");
    format_int(ev_json, close_code);
    ev_json.append(",\"reason\":");
    json::format_string(ev_json, close_reason);
    ev_json.push('}');

    g_rt.active_worker_name.clear();
    g_rt.active_worker_name.append(wname);

    if w.scriptw {
        var input: u8[>..] = [];
        input.push(1);
        put_bytes_u32(input, bname);
        put_bytes_u32(input, ename);
        put_bytes_u32(input, ev_json[..]);
        var output: u8[>..] = [];
        var err: u8[>..] = [];
        if !rt_run_wasm(widx, input[..], output, err) { rt_record_console("error", err[..]); }
        if ev_type == "socketclose" { g_rt.ws_sessions[sess_idx].open = false; }
        return;
    }
    begin_turn(w.realm);
    let wake_fn, ok_fn = realm_hook(g_es, w.realm, "__dd_invoke_wake");
    if !ok_fn || wake_fn.k != VK_OBJ { return; }
    let base = g_es.sp;
    push(g_es, wake_fn);
    push(g_es, v_undef());
    push(g_es, v_str(str_new(g_es, g_rt.ws_buf[s.worker_off..s.worker_off + s.worker_len])));
    push(g_es, v_str(str_new(g_es, g_rt.ws_buf[s.binding_off..s.binding_off + s.binding_len])));
    push(g_es, v_str(str_new(g_es, g_rt.ws_buf[s.entity_off..s.entity_off + s.entity_len])));
    push(g_es, v_str(str_new(g_es, ev_json[..])));
    let _r, _ok = call_at(g_es, base + 2, 4);
    g_es.sp = base;
    let _done = rt_pump_es_until_done(w.realm);
    if ev_type == "socketclose" {
        g_rt.ws_sessions[sess_idx].open = false;
    }
    gc_idle(g_es);
}

// --- Worker stats matching `DdRuntimeWorkerStats` contract ---
fn rt_write_worker_stats_json(worker_idx: i64, out: u8[>..]&) {
    let w = g_rt.workers[worker_idx];
    out.append("{\"generation\":"); format_int(out, w.generation);
    out.append(",\"public\":"); json::format_bool(out, w.is_public);
    out.append(",\"temporary\":"); json::format_bool(out, w.temporary);
    out.append(",\"expires_at_ms\":");
    if w.temporary && w.expires_at_ms > 0 { format_int(out, w.expires_at_ms); } else { out.append("null"); }
    out.append(",\"queued\":0,\"busy\":"); format_int(out, w.inflight_total);
    out.append(",\"inflight_total\":"); format_int(out, w.inflight_total);
    out.append(",\"wait_until_total\":0,\"isolates_total\":1");
    out.append(",\"hibernated_isolates\":0,\"hibernated_bytes\":0,\"hibernate_count\":0,\"wake_count\":0");
    out.append(",\"spawn_count\":"); format_int(out, w.spawn_count);
    out.append(",\"reuse_count\":"); format_int(out, w.reuse_count);
    out.append(",\"scale_down_count\":0,\"targeted_lane_queued\":0,\"memory_lane_queued\":0,\"general_lane_queued\":0");
    out.append(",\"memory_active_shards\":0,\"memory_max_shard_depth\":0,\"memory_median_shard_depth\":0");
    out.append(",\"memory_owner_queues\":0,\"memory_blocked_owner_queues\":0,\"active_memory_leases\":0");
    out.append(",\"oldest_queue_ms\":0,\"queued_bytes\":0,\"max_queued_requests_per_worker\":1024");
    out.append(",\"max_global_queued_bytes\":67108864,\"memory_affinity_entries\":0,\"stale_memory_affinity_entries\":0");
    out.append(",\"pending_memory_outbox_shards\":0,\"memory_affinity_hit_count\":0,\"memory_affinity_miss_no_mapping_count\":0");
    out.append(",\"memory_affinity_miss_stale_count\":0,\"memory_affinity_miss_saturated_count\":0");
    out.append(",\"memory_least_loaded_fallback_count\":0,\"memory_atomic_overflow_dispatch_count\":0");
    out.append(",\"memory_candidate_rejected_owner_lease_count\":0,\"memory_candidate_rejected_isolate_state_count\":0");
    out.append(",\"memory_candidate_heads_inspected_count\":0,\"memory_dispatch_no_ready_candidate_count\":0");
    out.append(",\"runtime_ready_work_budget_exhausted_count\":0,\"runtime_max_ready_work_batch_size\":64");
    out.append(",\"global_isolate_budget\":64,\"global_isolates_total\":"); format_int(out, rt_active_worker_count());
    out.append(",\"global_isolates_starting\":0,\"global_internal_rescue_isolates\":0,\"global_isolate_slots_available\":64");
    out.append(",\"scale_up_waiting_pools\":0,\"scale_up_budget_denied_count\":0");
    out.append(",\"memory_outbox_claim_batch_count\":0,\"memory_outbox_claim_row_count\":0,\"memory_outbox_saturated_batch_count\":0");
    out.append(",\"memory_outbox_delivery_success_count\":0,\"memory_outbox_delivery_retry_count\":0,\"memory_outbox_terminal_drop_count\":0");
    out.append(",\"memory_outbox_ack_failure_count\":0,\"memory_outbox_channel_full_count\":0,\"memory_outbox_reschedule_count\":0");
    out.append(",\"memory_outbox_worker_pending_shards\":0,\"memory_outbox_worker_in_flight_shards\":0");
    out.append(",\"memory_outbox_worker_parallelism_limit\":4,\"memory_outbox_worker_parallelism_peak\":0");
    out.append(",\"memory_outbox_duplicate_schedule_coalesced_count\":0,\"memory_outbox_task_failure_count\":0");
    out.append(",\"memory_outbox_shard_requeue_count\":0}");
}

// --- Full-duplex streaming fetch driver (used by dd_dev_runtime) ---
fn rt_start_stream_fetch(
    worker_idx: i64,
    method: const u8[:],
    full_url: const u8[:],
    req: const HttpRequest&,
    has_req_stream: bool,
    conn_handle: i64,
) -> i64 {
    let w = g_rt.workers[worker_idx];
    let wname = g_rt.str_buf[w.name_off..w.name_off + w.name_len];
    g_rt.workers[worker_idx].reuse_count += 1;
    g_rt.workers[worker_idx].inflight_total += 1;
    g_rt.active_streams += 1;
    let sid = g_rt.next_stream_id;
    g_rt.next_stream_id += 1;

    g_rt.active_worker_name.clear();
    g_rt.active_worker_name.append(wname);
    g_rt.ws_pending_conn = conn_handle;

    var req_json: u8[>..] = [];
    req_json.append("{\"method\":");
    json::format_string(req_json, method);
    req_json.append(",\"url\":");
    json::format_string(req_json, full_url);
    req_json.append(",\"headers\":[");
    var dev_host: u8[>..] = [];
    let has_dev_host = g_rt.dev_mode && http_req_header(req, "x-dd-dev-request-host", dev_host) && dev_host.len > 0;
    var hfirst = true;
    for i in req.headers.len {
        let h = req.headers[i];
        let hn = req.hdr_buf[h.name_off..h.name_off + h.name_len];
        let hv = req.hdr_buf[h.val_off..h.val_off + h.val_len];
        if g_rt.dev_mode && (hn == "x-dd-dev-request-url" || hn == "x-dd-dev-request-host") { continue; }
        if has_dev_host && hn == "host" { continue; }
        if !hfirst { req_json.push(','); }
        hfirst = false;
        req_json.push('[');
        json::format_string(req_json, hn);
        req_json.push(',');
        json::format_string(req_json, hv);
        req_json.push(']');
    }
    if has_dev_host {
        if !hfirst { req_json.push(','); }
        req_json.append("[\"host\",");
        json::format_string(req_json, dev_host[..]);
        req_json.push(']');
    }
    var b64: u8[>..] = [];
    if !has_req_stream && req.body.len > 0 { base64::encode(b64, req.body[..]); }
    req_json.append("],\"body_b64\":");
    json::format_string(req_json, b64[..]);
    req_json.push('}');

    begin_turn(w.realm);
    g_rt.streams.insert(sid, w.realm);
    g_es.realms[w.realm].users += 1;
    let start_fn, ok_fn = realm_hook(g_es, w.realm, "__dd_start_stream_fetch");
    if ok_fn && start_fn.k == VK_OBJ {
        let base = g_es.sp;
        push(g_es, start_fn);
        push(g_es, v_undef());
        push(g_es, v_int(sid));
        push(g_es, v_str(str_new(g_es, g_rt.str_buf[w.name_off..w.name_off + w.name_len])));
        push(g_es, v_str(str_new(g_es, req_json[..])));
        push(g_es, v_bool(has_req_stream));
        push(g_es, v_bool(g_rt.dev_mode));
        let _r, _ok = call_at(g_es, base + 2, 5);
        g_es.sp = base;
        run_microtasks(g_es);
        check_turn(w.realm, sid);
        if !_ok && g_rt.streams.contains(sid) {
            g_rt.streams.remove(sid);
            g_rt.active_streams -= 1;
            g_es.realms[w.realm].users -= 1;
            g_rt.workers[worker_idx].inflight_total -= 1;
            let off = g_rt.stream_out_buf.len;
            g_rt.stream_out_buf.append("invalid worker request");
            g_rt.stream_out.push(StreamOutAction { stream_id: sid, kind: 4, data_off: off, data_len: g_rt.stream_out_buf.len - off });
        }
    }
    g_rt.ws_pending_conn = -1;
    return sid;
}

fn rt_stream_req_chunk(stream_id: i64, chunk: const u8[:]) {
    if chunk.len == 0 { return; }
    var b64: u8[>..] = [];
    base64::encode(b64, chunk);
    let realm = g_rt.streams.get(stream_id);
    guard realm else { return; }
    begin_turn(realm);
    let fn_v, ok_fn = realm_hook(g_es, realm, "__dd_stream_req_chunk");
    if ok_fn && fn_v.k == VK_OBJ {
        let base = g_es.sp;
        push(g_es, fn_v);
        push(g_es, v_undef());
        push(g_es, v_int(stream_id));
        push(g_es, v_str(str_new(g_es, b64[..])));
        let _r, _ok = call_at(g_es, base + 2, 2);
        g_es.sp = base;
        run_microtasks(g_es);
        check_turn(realm, stream_id);
    }
}

fn rt_stream_req_eof(stream_id: i64) {
    let realm = g_rt.streams.get(stream_id);
    guard realm else { return; }
    begin_turn(realm);
    let fn_v, ok_fn = realm_hook(g_es, realm, "__dd_stream_req_eof");
    if ok_fn && fn_v.k == VK_OBJ {
        let base = g_es.sp;
        push(g_es, fn_v);
        push(g_es, v_undef());
        push(g_es, v_int(stream_id));
        let _r, _ok = call_at(g_es, base + 2, 1);
        g_es.sp = base;
        run_microtasks(g_es);
        check_turn(realm, stream_id);
    }
}

fn rt_stream_cancel(stream_id: i64) { stream_signal(stream_id, "__dd_stream_cancel"); }

fn stream_signal(stream_id: i64, name: const u8[:]) {
    if stream_id <= 0 { return; }
    let realm = g_rt.streams.get(stream_id);
    guard realm else { return; }
    begin_turn(realm);
    let fn_v, ok_fn = realm_hook(g_es, realm, name);
    if ok_fn && fn_v.k == VK_OBJ {
        let base = g_es.sp;
        push(g_es, fn_v);
        push(g_es, v_undef());
        push(g_es, v_int(stream_id));
        let _r, _ok = call_at(g_es, base + 2, 1);
        g_es.sp = base;
        run_microtasks(g_es);
        check_turn(realm, stream_id);
    }
}

fn rt_tick_streams() {
    // Socket cleanup can run during storage or encoding completion.
    // Enter the VM only on the next scheduled JS turn.
    while g_rt.cancelled_streams.len > 0 {
        let sid = g_rt.cancelled_streams.pop();
        rt_stream_cancel(sid);
    }
    pump_transfers();
    begin_turn(0);
    run_event_loop(g_es, 0);
    check_turn(g_es.realm, 0);
    // A long-lived stream must not postpone collection for other workers.
    gc_idle(g_es);
}
