// Scriptw compiles worker source into Wasm before publication. Direct
// Wasm uploads use the separate, untrusted dd_fetch ABI.
import std;
import os;
import json;
import base64;
import dd_common;
import dd_wasm;
import wtime.decode.reader;
import wtime.runtime.engine;
import wtime.runtime.store;
import wtime.runtime.exec;
import wtime.types.types;
import wtime.types.error;
import dd_crypto;
import dd_http;
import dd_sessions;
import dd_storage;
import platform.http;
import dd_outbound;
import dd_wakes;
import platform.tcp;
import platform.crypto;

struct WorkerEntry {
    modules_off: i64 = 0,
    modules_len: i64 = 0,
    rules_off: i64 = 0,
    rules_len: i64 = 0,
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
    dev_socket: i64 = -1,
    dev_upload: bool = false,
    dev_streaming: bool = false,
    dev_keep: bool = false,
    dev_input: u8[>..] = [],
    dev_received: i64 = 0,
    str_buf: u8[>..] = [],
    workers: WorkerEntry[>..] = [],
    next_expiry_ms: i64 = 0,
    next_scriptw_id: i64 = 1,
    // WebSocket state
    ws_buf: u8[>..] = [],
    ws_sessions: WsSessionRec[>..] = [],
    ws_reclaim: bool = false,
    ws_pending_conn: i64 = -1,
    script_accept: i64 = -1,
    // Scriptw upgrades run synchronously. These frames belong only to the
    // pending handle and are sent with the validated handshake.
    script_frames: u8[>..] = [],
    script_close: bool = false,
    ws_out_buf: u8[>..] = [],
    ws_out: WsOutAction[>..] = [],
    // Console capture
    active_worker_name: u8[>..] = [],
    console_buf: u8[>..] = [],
    console_recs: ConsoleRec[>..] = [],
    // Stats
    restore_failures: Span[>..] = [],
    ws_seq: i64 = 1,
}

var g_storage = DdStorage {};
var g_rt = DdRuntime {};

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

fn rt_schedule_expiry(deadline: i64) {
    if g_rt.next_expiry_ms == 0 || deadline < g_rt.next_expiry_ms {
        g_rt.next_expiry_ms = deadline;
    }
}

// The event loop also runs this when idle. Lookups check deadlines directly
// so a long turn or a busy control database cannot extend a deployment.
fn rt_expire_temporary_workers() {
    if g_rt.next_expiry_ms == 0 { return; }
    let now = now_unix_ms();
    if now < g_rt.next_expiry_ms { return; }
    g_rt.next_expiry_ms = 0;
    for w, i in g_rt.workers {
        if !w.active || !w.temporary { continue; }
        if w.expires_at_ms > now {
            rt_schedule_expiry(w.expires_at_ms);
            continue;
        }
        g_rt.workers[i].active = false;
        retire_worker(w);
    }
    if !ctrl_expire_deployments(g_storage, now) {
        write_stderr("dd_server: failed to clear expired deployments, retrying\n");
        rt_schedule_expiry(now + 1000);
    }
}

fn rt_worker_active(w: const WorkerEntry&) -> bool {
    return w.active && (!w.temporary || w.expires_at_ms > now_unix_ms());
}

fn rt_find_worker(name: const u8[:]) -> i64 {
    for i in g_rt.workers.len {
        let w = g_rt.workers[i];
        if g_rt.str_buf[w.name_off..w.name_off + w.name_len] == name && rt_worker_active(w) {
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
        let kind = bindings[pos];
        pos += 1;
        let n: i64 = get_u32_le(bindings, pos);
        pos += 4;
        if bindings[pos..pos + n] == binding { return kind == (if memory { 1 } else { 0 }); }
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
        var raw: u8[>..] = [];
        if state_kv_get(g_storage, name, binding, key, raw, enc) <= 0 { return -2; }
        kv_reply(raw[..], enc[..], out);
        return 0;
    }
    if op == 2 {
        var raw: u8[>..] = [];
        let enc = kv_decode(value, raw);
        return if state_kv_put(g_storage, name, binding, key, raw[..], enc) { -4 } else { -3 };
    }
    if op == 3 { return if state_kv_delete(g_storage, name, binding, key) { -4 } else { -3 }; }
    return -2;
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

fn kv_decode(val: const u8[:], out: u8[>..]&) -> const u8[:] {
    if val.len >= 2 && val[0] == 0 {
        if val[1] == 'b' || val[1] == 'a' {
            if base64::decode(out, val[2..]) { return if val[1] == 'b' { "bytes" } else { "arrayBuffer" }; }
            out.clear();
        } else if val[1] == 'j' || val[1] == 't' {
            out.append(val[2..]);
            return if val[1] == 'j' { "json" } else { "text" };
        }
    }
    out.append(val);
    return "text";
}

fn rt_service_call(idx: i64, binding: const u8[:], input: const u8[:], out: u8[>..]&) -> bool {
    let w = g_rt.workers[idx];
    var doc: json::Node[>..] = [];
    var dec: u8[>..] = [];
    let root, err = json::parse(g_rt.str_buf[w.cfg_off..w.cfg_off+w.cfg_len],doc,dec);
    if err.len > 0 || !root { return false; }
    let bindings = json::member(root, "bindings");
    guard bindings else { return false; }
    var item .= bindings.first;
    while item {
        let key = json::member(item, "binding");
        let target = json::member(item, "service");
        let kind = json::member(item, "type");
        if key && target && kind {
            let binding_type, typed = json::as_string(kind);
            let name, ok = json::as_string(key);
            let worker, valid = json::as_string(target);
            if typed && binding_type == "service" && ok && valid && name == binding {
                let other = rt_find_worker(worker);
                if other < 0 || other == idx { return false; }
                var error_msg: u8[>..] = [];
                return if g_rt.workers[other].scriptw { scriptw_service(other, input, out, error_msg) }
                    else { rt_direct_wasm(other, input, out, error_msg) };
            }
        }
        item .= item.next;
    }
    return false;
}

// Calls originate in generated Wasm. Always use the invoking worker's
// identity, egress rules and cache namespace, including on the dev lane.
fn rt_web_call(idx: i64, op: i64, a: const u8[:], b: const u8[:], c: const u8[:], out: u8[>..]&) -> bool {
    let w = g_rt.workers[idx];
    if op == 17 {
        if !rt_scriptw_bound(idx, a, false) { return false; }
        var doc: json::Node[>..] = [];
        var dec: u8[>..] = [];
        let root, err = json::parse(b, doc, dec);
        if err.len > 0 || !root { return false; }
        let pn = json::member(root, "prefix");
        let ln = json::member(root, "limit");
        let cn = json::member(root, "cursor");
        if !pn || !ln { return false; }
        let prefix, ok1 = json::as_string(pn);
        let limit, ok2 = json::as_i64(ln);
        var cursor: u8[>..] = [];
        if cn { let v, ok = json::as_string(cn); if !ok { return false; } cursor.append(v); }
        return ok1 && ok2 && state_kv_list_json(g_storage, g_rt.str_buf[w.name_off..w.name_off+w.name_len],
            a, prefix, limit, cn != null, cursor[..], out);
    }
    if op == 12 {
        transfer_one(-1, a, g_rt.str_buf[w.rules_off..w.rules_off + w.rules_len], out);
        return true;
    }
    if op == 13 || op == 14 {
        let n, valid = parse_i64_decimal(a);
        if !valid { return false; }
        var bytes: u8[>..] = [];
        if op == 13 {
            var input: u8[>..] = [];
            if !base64::decode(input, b) || !webcrypto::run(n, input[..], bytes) { return false; }
        } else {
            if n < 0 || n > 65536 { return false; }
            bytes.resize(n, 0);
            if !random_bytes(bytes[..]) { return false; }
        }
        base64::encode(out, bytes[..]);
        return true;
    }
    if op < 9 || op > 11 { return false; }
    var ns: u8[>..] = [];
    ns.append(g_rt.str_buf[w.name_off..w.name_off + w.name_len]);
    ns.push(':'); ns.append(a);
    if op == 9 { return cache_get_json(g_storage, ns[..], b, out) > 0; }
    if op == 11 {
        if cache_delete(g_storage, ns[..], b) { out.push('1'); }
        return true;
    }
    var doc: json::Node[>..] = [];
    var dec: u8[>..] = [];
    let root, err = json::parse(c, doc, dec);
    if err.len > 0 || !root { return false; }
    let sn = json::member(root, "status");
    let vn = json::member(root, "vary");
    let en = json::member(root, "expires_at_ms");
    let bn = json::member(root, "body_b64");
    let hn = json::member(root, "headers");
    if !sn || !vn || !en || !bn || !hn { return false; }
    let status, ok1 = json::as_i64(sn);
    let vary, ok2 = json::as_string(vn);
    let expires, ok3 = json::as_i64(en);
    let encoded, ok4 = json::as_string(bn);
    var body: u8[>..] = [];
    if !ok1 || !ok2 || !ok3 || !ok4 || !base64::decode(body, encoded) { return false; }
    var headers: u8[>..] = [];
    json_serialize_node(hn, headers);
    return cache_put(g_storage, ns[..], b, status, headers[..], body[..], vary, expires);
}

fn rt_run_wasm(idx: i64, request: const u8[:], out: u8[>..]&, err: u8[>..]&) -> bool {
    let w = g_rt.workers[idx];
    if !w.scriptw { return rt_direct_wasm(idx, request, out, err); }
    // The development runtime owns lane zero. The server already has its
    // own async scheduler and uses this path for sync requests only.
    if g_rt.dev_mode { return scriptw_run(0, w.scriptw_id, idx, request, out, err, rt_service_call); }
    return scriptw_run(SYNC_LANE, w.scriptw_id, idx, request, out, err, no_service);
}

fn rt_direct_wasm(idx: i64, request: const u8[:], out: u8[>..]&, err: u8[>..]&) -> bool {
    var w = g_rt.workers[idx];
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
        let headers = json::member(root, "headers");
        if !headers { err.append("missing Wasm request headers"); return false; }
        match headers.val {
            json::Arr list => { put_u32_le(payload, list.count as! u32); },
            _ => { err.append("invalid Wasm request headers"); return false; },
        }
        put_u32_le(payload, body.len as! u32);
        payload.append(method);
        payload.append(url);
        var pair .= headers.first;
        while pair {
            let name .= pair.first;
            if !json_is_arr(pair) || !name { err.append("invalid Wasm header pair"); return false; }
            let value .= name.next;
            if !value || value.next { err.append("invalid Wasm header pair"); return false; }
            let k, key_ok = json::as_string(name);
            let v, value_ok = json::as_string(value);
            if !key_ok || !value_ok || !worker_header_valid(k, v) {
                err.append("invalid Wasm request header");
                return false;
            }
            put_u32_le(payload, k.len as! u32);
            put_u32_le(payload, v.len as! u32);
            payload.append(k);
            payload.append(v);
            pair .= pair.next;
        }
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

fn ws_register(conn: i64, w: const u8[:], b: const u8[:], ent: const u8[:], opened: bool, sid: u8[>..]&) -> i64 {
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
        conn_handle: conn,
        worker_off: woff, worker_len: w.len,
        binding_off: boff, binding_len: b.len,
        entity_off: eoff, entity_len: ent.len,
    });
    return g_rt.ws_sessions.len - 1;
}

// A close action can precede the HTTP upgrade response. Keep its handle
// until the transport actually closes or abandons the handshake.
fn ws_detach(conn: i64) {
    for s, i in g_rt.ws_sessions {
        if s.conn_handle != conn { continue; }
        g_rt.ws_sessions[i].open = false;
        g_rt.ws_sessions[i].conn_handle = -1;
        g_rt.ws_reclaim = true;
    }
}

fn ws_list(worker: const u8[:], binding: const u8[:], entity: const u8[:], out: u8[>..]&) {
    out.push('[');
    var first = true;
    for s in g_rt.ws_sessions {
        if !s.open || !ws_owned_by(s, g_rt.ws_buf[..], worker, binding, entity) { continue; }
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
    ws_apply_actions(worker, binding, entity, root, upgrade);
    reply.clear();
    reply.append("{}");
}

fn ws_encode_action(act: WsOutAction, data: const u8[:], frame: u8[>..]&) {
    if act.kind == 1 { ws_encode_frame(WS_OP_TEXT, data, frame); }
    else if act.kind == 2 { ws_encode_frame(WS_OP_BINARY, data, frame); }
    else if act.kind == 3 { ws_encode_close(act.code, data, frame); }
}

// Both runtimes publish socket actions only after a fresh Memory commit.
// The scope comes from the transaction, never from an individual action.
fn ws_apply_actions(worker: const u8[:], binding: const u8[:], entity: const u8[:],
    actions: const json::Node&, upgrade: bool) {
    var act .= actions.first;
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
                g_rt.script_accept = ws_register(g_rt.ws_pending_conn, worker, binding, entity, false, sid);
            } else if kind == "text" || kind == "binary" || kind == "close" {
                let pending = if upgrade && !g_rt.script_close { g_rt.script_accept } else { -1 };
                let i = ws_target(g_rt.ws_sessions[..], g_rt.ws_buf[..], worker, binding, entity, handle, pending);
                if i >= 0 {
                    let s = g_rt.ws_sessions[i];
                    var code: i64 = 1000;
                    let cn = json::member(act, "code");
                    if cn { let c, ok = json::as_i64(cn); if ok && c >= 1000 && c < 5000 { code = c; } }
                    let off = g_rt.ws_out_buf.len;
                    if kind == "binary" { let _ = base64::decode(g_rt.ws_out_buf, data); }
                    else { g_rt.ws_out_buf.append(data); }
                    let action = WsOutAction { conn_handle: s.conn_handle,
                        kind: if kind == "close" { 3 } else if kind == "binary" { 2 } else { 1 },
                        code: code, data_off: off, data_len: g_rt.ws_out_buf.len - off };
                    if i == pending {
                        ws_encode_action(action, g_rt.ws_out_buf[off..], g_rt.script_frames);
                        g_rt.ws_out_buf.resize(off, 0);
                        if kind == "close" { g_rt.script_close = true; }
                    } else {
                        if kind == "close" { g_rt.ws_sessions[i].open = false; }
                        g_rt.ws_out.push(action);
                    }
                }
            }
        }
        act .= act.next;
    }
}

// --- Runtime lifecycle & execution ---
fn rt_init(data_dir: const u8[:], in_memory: bool, dev_mode: bool) -> bool {
    g_rt.dev_mode = dev_mode;
    if !storage_init(g_storage, data_dir, in_memory) {
        return false;
    }
    if !in_memory { scriptw_artifact_dir(data_dir); }
    dd_guest_preload();
    if !in_memory { scriptw_prepare_bodies(); }
    let _events = tcp::completion_fd();
    g_rt.initialized = true;
    return true;
}

fn retire_worker(w: WorkerEntry) {
    if w.scriptw { script_forget(w.scriptw_id); }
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

    let scriptw = !is_wasm;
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
            if is_wasm && json::member(croot, "runtime") {
                err_out.append("Scriptw expects a JavaScript entrypoint");
                return false;
            }
            if scriptw {
                let bindings = json::member(croot, "bindings");
                if bindings {
                    var b .= bindings.first;
                    while b {
                        let t = json::member(b, "type");
                        guard t else { err_out.append("missing binding type"); return false; }
                        let kind, ok = json::as_string(t);
                        if !ok || (kind != "kv" && kind != "memory" && kind != "service") { err_out.append("unsupported binding"); return false; }
                        let bn = json::member(b, "binding");
                        guard bn else { err_out.append("missing binding name"); return false; }
                        let key, valid = json::as_string(bn);
                        if !valid || key.len == 0 { err_out.append("invalid binding name"); return false; }
                        binding_names.push(if kind == "memory" { 1 } else if kind == "service" { 2 } else { 0 });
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
        var unused: u8[>..] = [];
        // Never reuse an ID, even if initialization or persistence fails.
        scriptw_id = g_rt.next_scriptw_id;
        g_rt.next_scriptw_id += 1;
        if !scriptw_prepare(scriptw_id, source, binding_names[..], server_modules_json, err_out) { return false; }
        if !script_is_parked(scriptw_id) && !scriptw_run(SYNC_LANE, scriptw_id, -1, "", unused, err_out, no_service) {
            script_forget(scriptw_id);
            return false;
        }
    } else {
        wasm_module = wasm_compile(wasm_bytes[..], err_out);
        if wasm_module.index < 0 || !wasm_check_worker(wasm_module, err_out) { return false; }
    }

    let moff, mlen = rt_push_str(server_modules_json);
    let roff, rlen = rt_push_str(rules[..]);
    let noff, nlen = rt_push_str(name);
    let doff, dlen = rt_push_str(dep_id);
    let coff, clen = rt_push_str(config_json);
    let aoff, alen = rt_push_str(assets_json);
    let hoff, hlen = rt_push_str(asset_headers);
    let woff, wlen = rt_push_str(if scriptw { source } else { wasm_bytes[..] });
    let boff, blen = rt_push_str(binding_names[..]);

    candidate = WorkerEntry {
        active: true,
        modules_off: moff, modules_len: mlen, rules_off: roff, rules_len: rlen,
        name_off: noff, name_len: nlen,
        dep_off: doff, dep_len: dlen,
        cfg_off: coff, cfg_len: clen,
        assets_off: aoff, assets_len: alen,
        hdrs_off: hoff, hdrs_len: hlen,
        wasm_module: wasm_module, scriptw: scriptw, scriptw_id: scriptw_id,
        bindings_off: boff, bindings_len: blen,
        code_off: woff, code_len: wlen,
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
    if candidate.temporary { rt_schedule_expiry(candidate.expires_at_ms); }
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
        let temp = sql_cell_i64(res, r, 7) != 0;
        let exp = sql_cell_i64(res, r, 8);
        let now = now_unix_ms();
        if temp && exp <= now {
            rt_schedule_expiry(now);
            continue;
        }
        let source = sql_cell_bytes(res, r, 2);
        let cfg = sql_cell_bytes(res, r, 3);
        let assets = sql_cell_bytes(res, r, 4);
        let smods = sql_cell_bytes(res, r, 5);
        var ahdrs: u8[>..] = [];
        if !sql_cell_is_null(res, r, 6) { ahdrs.append(sql_cell_bytes(res, r, 6)); }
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
    if temporary {
        let idx = rt_find_worker(name);
        if idx >= 0 && !g_rt.workers[idx].temporary {
            err_out.append("cannot replace a permanent worker with a temporary deployment");
            return ERR_CONFLICT;
        }
    }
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
    if temp && exp <= now_unix_ms() {
        err_out.append("expired temporary deployment cannot be rolled back");
        return ERR_CONFLICT;
    }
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
// Serialize only the binding call that crosses between independent workers.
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
    if !scriptw_run(SYNC_LANE, g_rt.workers[idx].scriptw_id, idx, input[..], response, err, no_service) { return false; }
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
    out.push(if g_rt.dev_upload { 2 } else { 0 });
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
        g_rt.script_frames.clear();
        g_rt.script_close = false;
        var input: u8[>..] = [];
        var output: u8[>..] = [];
        if !scriptw_request(req, method, full_url, input) { err_out.append("invalid request header"); return false; }
        if http_is_websocket_upgrade(req) { g_rt.ws_pending_conn = conn_handle; }
        let ok = rt_run_wasm(worker_idx, input[..], output, err_out);
        g_rt.ws_pending_conn = -1;
        let accepted = g_rt.script_accept;
        g_rt.script_accept = -1;
        let valid = ok && scriptw_response(output[..], out_status, out_headers, out_body, false);
        if accepted >= 0 {
            if valid && out_status == 101 {
                let session = g_rt.ws_sessions[accepted];
                g_rt.ws_sessions[accepted].open = !g_rt.script_close;
                out_ws_handle.append(g_rt.ws_buf[session.id_off..session.id_off + session.id_len]);
            } else {
                ws_detach(conn_handle);
                g_rt.script_frames.clear();
            }
        }
        if ok && !valid { err_out.append("invalid Scriptw response"); }
        return valid;
    }

    // Direct Wasm workers receive the dd_fetch JSON envelope.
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
    g_rt.ws_pending_conn = -1;
    if !rt_run_wasm(worker_idx, req_json[..], res_json, err_out) { return false; }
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
    let hid = g_rt.ws_buf[s.id_off..s.id_off + s.id_len];

    let widx = rt_find_worker(wname);
    if widx < 0 { return; }
    let w = g_rt.workers[widx];
    if !w.scriptw { return; }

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

    enqueue_wake(sess_idx, ev_json[..], ev_type == "socketclose");
}

// --- Worker stats matching `DdRuntimeWorkerStats` contract ---
fn rt_write_worker_stats_json(worker_idx: i64, out: u8[>..]&) {
    let w = g_rt.workers[worker_idx];
    out.append("{\"generation\":"); format_int(out, w.generation);
    out.append(",\"public\":"); json::format_bool(out, w.is_public);
    out.append(",\"temporary\":"); json::format_bool(out, w.temporary);
    out.append(",\"expires_at_ms\":");
    if w.temporary && w.expires_at_ms > 0 { format_int(out, w.expires_at_ms); } else { out.append("null"); }
    var warm: i64 = 0;
    var active: i64 = 0;
    for key in script_keys {
        if key > 0 {
            warm += 1;
            if key == w.scriptw_id { active += 1; }
        }
    }
    out.append(",\"queued\":0");
    out.append(",\"busy\":"); format_int(out, w.inflight_total);
    out.append(",\"inflight_total\":"); format_int(out, w.inflight_total);
    out.append(",\"wait_until_total\":0,\"isolates_total\":");
    format_int(out, active);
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
    out.append(",\"global_isolate_budget\":"); format_int(out, fetch_slots + 1);
    out.append(",\"global_isolates_total\":"); format_int(out, warm);
    out.append(",\"global_isolates_starting\":0,\"global_internal_rescue_isolates\":0,\"global_isolate_slots_available\":");
    format_int(out, fetch_slots + 1 - warm);
    out.append(",\"scale_up_waiting_pools\":0,\"scale_up_budget_denied_count\":0");
    out.append(",\"memory_outbox_claim_batch_count\":0,\"memory_outbox_claim_row_count\":0,\"memory_outbox_saturated_batch_count\":0");
    out.append(",\"memory_outbox_delivery_success_count\":0,\"memory_outbox_delivery_retry_count\":0,\"memory_outbox_terminal_drop_count\":0");
    out.append(",\"memory_outbox_ack_failure_count\":0,\"memory_outbox_channel_full_count\":0,\"memory_outbox_reschedule_count\":0");
    out.append(",\"memory_outbox_worker_pending_shards\":0,\"memory_outbox_worker_in_flight_shards\":0");
    out.append(",\"memory_outbox_worker_parallelism_limit\":4,\"memory_outbox_worker_parallelism_peak\":0");
    out.append(",\"memory_outbox_duplicate_schedule_coalesced_count\":0,\"memory_outbox_task_failure_count\":0");
    out.append(",\"memory_outbox_shard_requeue_count\":0}");
}
