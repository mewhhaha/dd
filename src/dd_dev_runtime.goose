// `dd_dev_runtime` — NDJSON stdio + loopback HTTP/WebSocket development runtime
// rewritten in Goose for `dd-vite` and Vitest.

import std;
import os;
import json;
import base64;
import dd_common;
import dd_crypto;
import dd_http;
import dd_storage;
import dd_worker;
import dd_isolates;
import dd_outbound;
import dd_conn;
import platform.process;
import platform.tcp;

var g_dev_pool = ConnPool {};
var g_stdin_buf: u8[>..] = [];
var g_dev_should_exit: bool = false;

fn dev_write_line(line: const u8[:]) {
    write_stdout(line);
    write_stdout("\n");
    flush_stdout();
}

fn dev_flush_console_events() {
    for i in g_rt.console_recs.len {
        let c = g_rt.console_recs[i];
        var out: u8[>..] = [];
        out.append("{\"event\":\"console\",\"worker\":");
        json::format_string(out, g_rt.console_buf[c.worker_off..c.worker_off + c.worker_len]);
        out.append(",\"level\":");
        json::format_string(out, g_rt.console_buf[c.level_off..c.level_off + c.level_len]);
        out.append(",\"message\":");
        json::format_string(out, g_rt.console_buf[c.msg_off..c.msg_off + c.msg_len]);
        out.push('}');
        dev_write_line(out[..]);
    }
    rt_clear_console();
}

fn dev_reply_err(id: const u8[:], kind: i64, msg: const u8[:]) {
    var out: u8[>..] = [];
    out.append("{\"id\":");
    json::format_string(out, id);
    out.append(",\"ok\":false,\"error\":");
    json::format_string(out, msg);
    out.append(",\"code\":");
    json::format_string(out, error_code_str(kind));
    out.append(",\"trace_id\":null,\"retryable\":");
    json::format_bool(out, error_is_retryable(kind));
    out.push('}');
    dev_write_line(out[..]);
}

fn dev_handle_command(line: const u8[:]) {
    let trimmed = ascii_trim(line);
    if trimmed.len == 0 { return; }
    var doc: json::Node[>..] = [];
    var dec: u8[>..] = [];
    let root, err = json::parse(trimmed, doc, dec);
    if err.len > 0 || !root || !json_is_obj(root) {
        dev_reply_err("", ERR_BAD_REQUEST, "invalid JSON command");
        return;
    }
    var id_buf: u8[>..] = [];
    let id_n = json::member(root, "id");
    if id_n { let s, ok = json::as_string(id_n); if ok { id_buf.append(s); } }
    let id_s = id_buf[..];

    let op_n = json::member(root, "op");
    guard op_n else { dev_reply_err(id_s, ERR_BAD_REQUEST, "missing op"); return; }
    let op_s, ok_op = json::as_string(op_n);
    if !ok_op { dev_reply_err(id_s, ERR_BAD_REQUEST, "op must be string"); return; }

    if op_s == "shutdown" {
        var out: u8[>..] = [];
        out.append("{\"id\":");
        json::format_string(out, id_s);
        out.append(",\"ok\":true,\"result\":{\"type\":\"shutdown\"}}");
        dev_write_line(out[..]);
        g_dev_should_exit = true;
        return;
    }

    if op_s == "stats" {
        let name_n = json::member(root, "name");
        guard name_n else { dev_reply_err(id_s, ERR_BAD_REQUEST, "missing worker name"); return; }
        let raw_name, ok_n = json::as_string(name_n);
        if !ok_n || ascii_trim(raw_name).len == 0 {
            dev_reply_err(id_s, ERR_BAD_REQUEST, "invalid worker name");
            return;
        }
        var norm: u8[>..] = [];
        let _v = validate_worker_name(raw_name, norm);
        let idx = if norm.len > 0 { rt_find_worker(norm[..]) } else { -1 };
        var out: u8[>..] = [];
        out.append("{\"id\":");
        json::format_string(out, id_s);
        out.append(",\"ok\":true,\"result\":{\"type\":\"stats\",\"stats\":");
        if idx >= 0 {
            rt_write_worker_stats_json(idx, out);
        } else {
            out.append("null");
        }
        out.append("}}");
        dev_write_line(out[..]);
        return;
    }

    if op_s == "deploy" {
        let name_n = json::member(root, "name");
        let src_n = json::member(root, "source");
        guard name_n else { dev_reply_err(id_s, ERR_BAD_REQUEST, "missing worker name"); return; }
        guard src_n else { dev_reply_err(id_s, ERR_BAD_REQUEST, "missing worker source"); return; }
        let raw_name, ok_n = json::as_string(name_n);
        let source, ok_s = json::as_string(src_n);
        if !ok_n || !ok_s { dev_reply_err(id_s, ERR_BAD_REQUEST, "name and source must be strings"); return; }
        var norm: u8[>..] = [];
        if !validate_worker_name(raw_name, norm) {
            dev_reply_err(id_s, ERR_BAD_REQUEST, "invalid worker name");
            return;
        }
        let cfg_n = json::member(root, "config");
        var cfg_err: u8[>..] = [];
        if !validate_deploy_config_json(cfg_n, cfg_err) {
            dev_reply_err(id_s, ERR_BAD_REQUEST, cfg_err[..]);
            return;
        }
        if js_stack_depth > 0 && json::member(cfg_n, "runtime") {
            dev_reply_err(id_s, ERR_BAD_REQUEST, "--max-call-stack-depth requires the default JS runtime. Omit the option for Scriptw.");
            return;
        }
        var cfg_json: u8[>..] = [];
        if cfg_n { json_serialize_node(cfg_n, cfg_json); } else { cfg_json.append("{}"); }

        var dep_id: u8[>..] = [];
        var derr: u8[>..] = [];
        var modules: u8[>..] = [];
        let files = json::member(root, "server_modules");
        if files {
            if !json_is_arr(files) { dev_reply_err(id_s, ERR_BAD_REQUEST, "server_modules must be array"); return; }
            json_serialize_node(files, modules);
        } else { modules.append("[]"); }
        let rc = rt_deploy(norm[..], source, cfg_json[..], "[]", modules[..], false, "", false, dep_id, derr);
        dev_flush_console_events();
        if rc != ERR_OK {
            dev_reply_err(id_s, rc, derr[..]);
            return;
        }

        let widx = rt_find_worker(norm[..]);
        if widx < 0 {
            dev_reply_err(id_s, ERR_INTERNAL, "deployed worker missing");
            return;
        }
        if g_rt.workers[widx].listener_handle < 0 {
            let lh = tcp::listen("127.0.0.1:0");
            if lh < 0 {
                dev_reply_err(id_s, ERR_INTERNAL, "failed to bind loopback worker listener");
                return;
            }
            let port = tcp::local_port(lh);
            g_rt.workers[widx].listener_handle = lh;
            g_rt.workers[widx].listener_port = port;
        }

        var url: u8[>..] = [];
        url.append("http://127.0.0.1:");
        format_int(url, g_rt.workers[widx].listener_port);

        var out: u8[>..] = [];
        out.append("{\"id\":");
        json::format_string(out, id_s);
        out.append(",\"ok\":true,\"result\":{\"type\":\"deploy\",\"worker\":");
        json::format_string(out, norm[..]);
        out.append(",\"deployment_id\":");
        json::format_string(out, dep_id[..]);
        out.append(",\"url\":");
        json::format_string(out, url[..]);
        out.append("}}");
        dev_write_line(out[..]);
        return;
    }

    dev_reply_err(id_s, ERR_BAD_REQUEST, "unknown dev runtime operation");
}

fn dev_handle_worker_http(cidx: i64, worker_idx: i64, req: const HttpRequest&) {
    let is_head = req.method[..] == "HEAD";
    let is_ws = http_is_websocket_upgrade(req);
    var full_url: u8[>..] = [];
    if !http_req_header(req, "x-dd-dev-request-url", full_url) || ascii_trim(full_url[..]).len == 0 {
        full_url.clear();
        full_url.append("http://127.0.0.1:");
        format_int(full_url, g_rt.workers[worker_idx].listener_port);
        full_url.append(req.target[..]);
    }
    var st: i64 = 200;
    var hdrs: u8[>..] = [];
    var body: u8[>..] = [];
    var ws_handle: u8[>..] = [];
    var err_msg: u8[>..] = [];
    let conn_h = g_dev_pool.conns[cidx].handle;
    let ok = rt_invoke_fetch(worker_idx, req.method[..], full_url[..], req, conn_h, st, hdrs, body, ws_handle, err_msg);
    dev_flush_console_events();
    if !ok {
        var ebody: u8[>..] = [];
        write_error_json(ERR_RUNTIME, err_msg[..], "", ebody);
        var eresp: u8[>..] = [];
        http_write_response(500, "application/json", "", ebody[..], is_head, req.keep_alive, eresp);
        pool_queue_write(g_dev_pool, cidx, eresp[..]);
        if !req.keep_alive { g_dev_pool.conns[cidx].close_after_write = true; }
        pool_flush_write(g_dev_pool, cidx);
        return;
    }
    if st == 101 && is_ws && ws_handle.len > 0 {
        if !pool_finish_script_upgrade(g_dev_pool, cidx, req) { pool_close_conn(g_dev_pool, cidx); }
        return;
    }
    var resp: u8[>..] = [];
    http_write_response(st, "", hdrs[..], body[..], is_head, req.keep_alive, resp);
    pool_queue_write(g_dev_pool, cidx, resp[..]);
    if !req.keep_alive { g_dev_pool.conns[cidx].close_after_write = true; }
    pool_flush_write(g_dev_pool, cidx);
    pool_flush_ws_actions(g_dev_pool);
}

fn dev_pump_stream_req(cidx: i64) {
    if !g_dev_pool.conns[cidx].active || g_dev_pool.conns[cidx].mode != CONN_STREAM { return; }
    if g_dev_pool.conns[cidx].stream_req_done { return; }
    let sid = g_dev_pool.conns[cidx].stream_id;
    let ins = g_dev_pool.conns[cidx].in_slot;
    if g_dev_pool.conns[cidx].stream_req_chunked {
        loop {
            if !g_dev_pool.conns[cidx].active || g_dev_pool.conns[cidx].mode != CONN_STREAM { break; }
            let raw_len = g_dev_pool.slots[ins].len;
            if raw_len == 0 { break; }
            let st = g_dev_pool.conns[cidx].stream_chunk_state;
            if st == 0 {
                let raw = pool_slot_slice(g_dev_pool, ins);
                let crlf = find_sub(raw, "\r\n", 0);
                if crlf < 0 {
                    if raw.len > 1024 { pool_close_conn(g_dev_pool, cidx); }
                    break;
                }
                var size_slice = raw[..crlf];
                let semi = find_byte(size_slice, ';', 0);
                if semi >= 0 { size_slice = size_slice[..semi]; }
                let chunk_size_u, ok_hex = parse_hex_u64(size_slice);
                if !ok_hex { pool_close_conn(g_dev_pool, cidx); break; }
                let chunk_size: i64 = chunk_size_u as! i64;
                if chunk_size < 0 || chunk_size > 67108864 { pool_close_conn(g_dev_pool, cidx); break; }
                pool_slot_consume(g_dev_pool, ins, crlf + 2);
                if chunk_size == 0 {
                    g_dev_pool.conns[cidx].stream_chunk_state = 3;
                } else {
                    g_dev_pool.conns[cidx].stream_chunk_rem = chunk_size;
                    g_dev_pool.conns[cidx].stream_chunk_state = 1;
                }
            } else if st == 1 {
                let rem = g_dev_pool.conns[cidx].stream_chunk_rem;
                let take = if raw_len < rem { raw_len } else { rem };
                var piece: u8[>..] = [];
                let raw = pool_slot_slice(g_dev_pool, ins);
                piece.append(raw[..take]);
                pool_slot_consume(g_dev_pool, ins, take);
                g_dev_pool.conns[cidx].stream_chunk_rem = rem - take;
                if g_dev_pool.conns[cidx].stream_chunk_rem == 0 {
                    g_dev_pool.conns[cidx].stream_chunk_state = 2;
                }
                rt_stream_req_chunk(sid, piece[..]);
                pool_flush_stream_actions(g_dev_pool);
            pool_flush_ws_actions(g_dev_pool);
                dev_flush_console_events();
            } else if st == 2 {
                if raw_len < 2 { break; }
                let raw = pool_slot_slice(g_dev_pool, ins);
                if raw[0] != '\r' || raw[1] != '\n' { pool_close_conn(g_dev_pool, cidx); break; }
                pool_slot_consume(g_dev_pool, ins, 2);
                g_dev_pool.conns[cidx].stream_chunk_state = 0;
            } else if st == 3 {
                if raw_len < 2 { break; }
                let raw = pool_slot_slice(g_dev_pool, ins);
                if raw[0] == '\r' && raw[1] == '\n' {
                    pool_slot_consume(g_dev_pool, ins, 2);
                } else {
                    let trail_end = find_sub(raw, "\r\n\r\n", 0);
                    if trail_end < 0 { break; }
                    pool_slot_consume(g_dev_pool, ins, trail_end + 4);
                }
                g_dev_pool.conns[cidx].stream_req_done = true;
                g_dev_pool.conns[cidx].stream_chunk_state = 0;
                rt_stream_req_eof(sid);
                pool_flush_stream_actions(g_dev_pool);
            pool_flush_ws_actions(g_dev_pool);
                dev_flush_console_events();
                break;
            }
        }
    }
}

fn dev_process_conn(cidx: i64) {
    if !g_dev_pool.conns[cidx].active { return; }
    if g_dev_pool.conns[cidx].mode == CONN_WS {
        pool_pump_ws_frames(g_dev_pool, cidx);
        dev_flush_console_events();
        return;
    }
    if g_dev_pool.conns[cidx].mode == CONN_STREAM {
        dev_pump_stream_req(cidx);
        return;
    }
    var req = HttpRequest {};
    loop {
        if !g_dev_pool.conns[cidx].active || g_dev_pool.conns[cidx].mode != CONN_HTTP { break; }
        let raw_len = g_dev_pool.slots[g_dev_pool.conns[cidx].in_slot].len;
        if raw_len == 0 { break; }
        let hrc = http_parse_headers(pool_slot_slice(g_dev_pool, g_dev_pool.conns[cidx].in_slot), req);
        if hrc == 0 { break; }
        if hrc < 0 {
            var eresp: u8[>..] = [];
            http_write_response(400, "text/plain", "", "malformed HTTP request", false, false, eresp);
            pool_queue_write(g_dev_pool, cidx, eresp[..]);
            g_dev_pool.conns[cidx].close_after_write = true;
            pool_flush_write(g_dev_pool, cidx);
            break;
        }
        let widx = g_dev_pool.conns[cidx].role - 100;
        let valid_w = widx >= 0 && widx < g_rt.workers.len && g_rt.workers[widx].active;
        let is_ws = http_is_websocket_upgrade(req);
        if valid_w && !g_rt.workers[widx].is_wasm {
            if is_ws && g_dev_pool.conns[cidx].upgrade < 0 && !pool_begin_upgrade(g_dev_pool, cidx, req) {
                pool_close_conn(g_dev_pool, cidx);
                return;
            }
            // Full-duplex streaming path for JS workers in dev mode!
            var full_url: u8[>..] = [];
            if !http_req_header(req, "x-dd-dev-request-url", full_url) || ascii_trim(full_url[..]).len == 0 {
                full_url.clear();
                full_url.append("http://127.0.0.1:");
                format_int(full_url, g_rt.workers[widx].listener_port);
                full_url.append(req.target[..]);
            }
            if req.is_chunked {
                // Consume headers only; stream chunks incrementally BEFORE EOF!
                pool_slot_consume(g_dev_pool, g_dev_pool.conns[cidx].in_slot, req.consumed);
                let conn_h = g_dev_pool.conns[cidx].handle;
                let sid = rt_start_stream_fetch(widx, req.method[..], full_url[..], req, true, conn_h);
                g_dev_pool.conns[cidx].mode = CONN_STREAM;
                g_dev_pool.conns[cidx].stream_id = sid;
                g_dev_pool.conns[cidx].stream_req_chunked = true;
                g_dev_pool.conns[cidx].stream_req_done = false;
                g_dev_pool.conns[cidx].stream_chunk_state = 0;
                g_dev_pool.conns[cidx].stream_chunk_rem = 0;
                g_dev_pool.conns[cidx].stream_resp_started = false;
                g_dev_pool.conns[cidx].stream_keep_alive = req.keep_alive;
                g_dev_pool.conns[cidx].stream_is_head = req.method[..] == "HEAD";
                pool_flush_stream_actions(g_dev_pool);
            pool_flush_ws_actions(g_dev_pool);
                dev_flush_console_events();
                dev_pump_stream_req(cidx);
                break;
            }
            // Non-chunked: wait for full Content-Length body if any, then start streaming-capable fetch
            if req.content_length > 0 {
                if req.content_length > 67108864 {
                    var eresp: u8[>..] = [];
                    http_write_response(413, "text/plain", "", "request body too large", false, false, eresp);
                    pool_queue_write(g_dev_pool, cidx, eresp[..]);
                    g_dev_pool.conns[cidx].close_after_write = true;
                    pool_flush_write(g_dev_pool, cidx);
                    break;
                }
                if req.consumed + req.content_length > raw_len { break; }
                let s_body = pool_slot_slice(g_dev_pool, g_dev_pool.conns[cidx].in_slot);
                req.body.append(s_body[req.consumed..req.consumed + req.content_length]);
                pool_slot_consume(g_dev_pool, g_dev_pool.conns[cidx].in_slot, req.consumed + req.content_length);
            } else {
                pool_slot_consume(g_dev_pool, g_dev_pool.conns[cidx].in_slot, req.consumed);
            }
            let conn_h = g_dev_pool.conns[cidx].handle;
            let sid = rt_start_stream_fetch(widx, req.method[..], full_url[..], req, false, conn_h);
            g_dev_pool.conns[cidx].mode = CONN_STREAM;
            g_dev_pool.conns[cidx].stream_id = sid;
            g_dev_pool.conns[cidx].stream_req_chunked = false;
            g_dev_pool.conns[cidx].stream_req_done = true;
            g_dev_pool.conns[cidx].stream_resp_started = false;
            g_dev_pool.conns[cidx].stream_keep_alive = req.keep_alive;
            g_dev_pool.conns[cidx].stream_is_head = req.method[..] == "HEAD";
            pool_flush_stream_actions(g_dev_pool);
            pool_flush_ws_actions(g_dev_pool);
            dev_flush_console_events();
            if g_dev_pool.conns[cidx].mode == CONN_STREAM { break; }
            continue;
        }
        // WebSocket upgrades, pure-Wasm workers, or missing workers use synchronous buffered path.
        let rc = http_parse_request(pool_slot_slice(g_dev_pool, g_dev_pool.conns[cidx].in_slot), 67108864, req);
        if rc == 0 { break; }
        if rc < 0 {
            var eresp: u8[>..] = [];
            http_write_response(400, "text/plain", "", "malformed HTTP request", false, false, eresp);
            pool_queue_write(g_dev_pool, cidx, eresp[..]);
            g_dev_pool.conns[cidx].close_after_write = true;
            pool_flush_write(g_dev_pool, cidx);
            break;
        }
        pool_slot_consume(g_dev_pool, g_dev_pool.conns[cidx].in_slot, req.consumed);
        if valid_w {
            dev_handle_worker_http(cidx, widx, req);
        } else {
            var eresp: u8[>..] = [];
            http_write_response(404, "text/plain", "", "worker not deployed", false, req.keep_alive, eresp);
            pool_queue_write(g_dev_pool, cidx, eresp[..]);
            if !req.keep_alive { g_dev_pool.conns[cidx].close_after_write = true; }
            pool_flush_write(g_dev_pool, cidx);
        }
        if g_dev_pool.conns[cidx].active && g_dev_pool.conns[cidx].mode == CONN_WS {
            pool_pump_ws_frames(g_dev_pool, cidx);
            dev_flush_console_events();
            break;
        }
    }
}

fn find_worker_by_listener(lh: i64) -> i64 {
    for i in g_rt.workers.len {
        if g_rt.workers[i].active && g_rt.workers[i].listener_handle == lh { return i; }
    }
    return -1;
}

fn drain_stdin_lines() {
    var start: i64 = 0;
    loop {
        let nl = find_byte(g_stdin_buf[..], '\n', start);
        if nl < 0 { break; }
        var line: u8[>..] = [];
        line.append(g_stdin_buf[start..nl]);
        start = nl + 1;
        dev_handle_command(line[..]);
        if g_dev_should_exit { break; }
    }
    if start > 0 {
        let rem = g_stdin_buf.len - start;
        if rem > 0 {
            var rest: u8[>..] = [];
            rest.append(g_stdin_buf[start..]);
            g_stdin_buf.clear();
            g_stdin_buf.append(rest[..]);
        } else {
            g_stdin_buf.clear();
        }
    }
}

fn main() {
    if scriptw_compiler_main() { return; }
    process::install_signals();
    let argc = arg_count();
    for i in 1..argc {
        var a: u8[>..] = [];
        arg(i, a);
        let usage = "Usage: dd_dev_runtime --stdio [--max-call-stack-depth=16..2000 (default JS only)]\n";
        if a[..] == "--help" || a[..] == "-h" { write_stderr(usage); return; }
        if a[..] == "--stdio" { continue; }
        let prefix = "--max-call-stack-depth=";
        if ascii_starts_with(a[..], prefix) && js_stack_depth == 0 {
            let digits = a[prefix.len..];
            var valid = digits.len > 0 && digits.len <= 4;
            for digit in digits { if digit < '0' || digit > '9' { valid = false; } }
            if valid {
                let depth, ok = parse_i64_decimal(digits);
                if ok && depth >= 16 && depth <= 2000 { js_stack_depth = depth; continue; }
            }
        }
        write_stderr("Invalid or unsupported dd_dev_runtime option: ");
        write_stderr(a[..]); write_stderr("\n"); write_stderr(usage);
        process::exit(2);
        return;
    }
    if !rt_init("", true, true) {
        write_stderr("dd_dev_runtime: failed to initialize runtime\n");
        process::exit(1);
        return;
    }

    var poll = tcp::PollSet {};
    var read_tmp: u8[>..] = [];
    read_tmp.resize(65536, 0);
    loop {
        if g_dev_should_exit || process::interrupted() { break; }
        tcp::reset(poll);
        let completion = tcp::completion_fd();
        tcp::watch(poll, completion, false);
        tcp::watch(poll, 0, false);
        for w in g_rt.workers {
            if w.active && w.listener_handle >= 0 { tcp::watch(poll, w.listener_handle, false); }
        }
        pool_watch(g_dev_pool, poll);
        let poll_ms: i64 = if g_rt.active_streams > 0 || js_pending() { 5 } else { 100 };
        let n = tcp::wait(poll, js_timer_wait(poll_ms));
        if process::interrupted() { break; }
        if n < 0 { write_stderr("poll failed\n"); break; }
        for i in poll.handles.len {
            let flags = tcp::ready(poll, i);
            if flags == 0 { continue; }
            let h = poll.handles[i];
            if h == completion { let _fd = tcp::completion_fd(); continue; }
            if h == 0 {
                // stdin readable or EOF
                var eof = false;
                loop {
                    let r = tcp::read(0, read_tmp[..]);
                    if r > 0 {
                        g_stdin_buf.append(read_tmp[..r]);
                    } else if r == 0 || r == -2 {
                        eof = true;
                        break;
                    } else {
                        break;
                    }
                }
                drain_stdin_lines();
                if eof {
                    if g_stdin_buf.len > 0 && !g_dev_should_exit {
                        var last_line: u8[>..] = [];
                        last_line.append(g_stdin_buf[..]);
                        g_stdin_buf.clear();
                        dev_handle_command(last_line[..]);
                    }
                    g_dev_should_exit = true;
                    break;
                }
                continue;
            }
            let widx = find_worker_by_listener(h);
            if widx >= 0 {
                loop {
                    let ch = tcp::accept(h);
                    if ch <= 0 { break; }
                    let _ci = pool_add_conn(g_dev_pool, ch, 100 + widx);
                }
                continue;
            }
            let cidx = pool_find_by_handle(g_dev_pool, h);
            if cidx < 0 { continue; }
            if (flags & tcp::WRITE) != 0 { pool_flush_write(g_dev_pool, cidx); }
            if !g_dev_pool.conns[cidx].active { continue; }
            if (flags & (tcp::READ | tcp::CLOSED)) != 0 {
                // Level-triggered polling gives each socket one bounded turn.
                let input = g_dev_pool.conns[cidx].in_slot;
                let remaining = 67108864 + 65536 - g_dev_pool.slots[input].len;
                if remaining <= 0 { pool_close_conn(g_dev_pool, cidx); continue; }
                let r = tcp::read(h, read_tmp[..min(remaining, read_tmp.len)]);
                if r > 0 { pool_slot_append(g_dev_pool, input, read_tmp[..r]); }
                let closed = r == 0 || r == -2;
                if g_dev_pool.conns[cidx].active && g_dev_pool.slots[g_dev_pool.conns[cidx].in_slot].len > 0 {
                    dev_process_conn(cidx);
                }
                if closed && g_dev_pool.conns[cidx].active {
                    pool_close_conn(g_dev_pool, cidx);
                }
            }
        }
        if g_rt.active_streams > 0 || js_pending() {
            rt_tick_streams();
            pool_flush_stream_actions(g_dev_pool);
            pool_flush_ws_actions(g_dev_pool);
            dev_flush_console_events();
        }
    }

    for i in g_rt.workers.len {
        if g_rt.workers[i].listener_handle >= 0 {
            tcp::close(g_rt.workers[i].listener_handle);
        }
    }
    js_shutdown();
    stop_transfers();
    script_shutdown();
    storage_close(g_storage);
}
