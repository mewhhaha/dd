// `dd_server` — Single-node worker platform server rewritten in Goose.

import std;
import os;
import json;
import base64;
import dd_common;
import dd_crypto;
import dd_http;
import dd_storage;
import dd_worker;
import dd_wakes;
import dd_conn;
import dd_scheduler;
import dd_encoding;
import dd_outbound;
import http_encoding;
import platform.process;
import platform.tcp;

const ROLE_PUBLIC: i64 = 0;
const ROLE_PRIVATE: i64 = 1;

root struct ServerState {
    bind_public: u8[>..] = [],
    bind_private: u8[>..] = [],
    public_base_domain: u8[>..] = [],
    private_token: u8[>..] = [],
    data_dir: u8[>..] = [],
    public_https: bool = false,
    allow_insecure_private_loopback: bool = false,
    max_body_bytes: i64 = 67108864,
    script_threads: i64 = 1,
    // Executors that take requests of every worker. The others only start
    // when these have a backlog. Zero means all.
    script_base: i64 = 0,
    script_timeout_ms: i64 = 0,
    script_idle_ms: i64 = 60000,
    draining: bool = false,
    drain_conn: i64 = -1,
    drain_keep: bool = false,
    drain_timeout_ms: i64 = 20000,
    drain_deadline: i64 = 0,
    shutting_down: bool = false,
    public_listener: i64 = -1,
    private_listener: i64 = -1,
}

var g_srv = ServerState {};
var g_pool = ConnPool {};

fn env_or(name: const u8[:], fallback: const u8[:], out: u8[>..]&) {
    var tmp: u8[>..] = [];
    if env(name, tmp) && ascii_trim(tmp[..]).len > 0 {
        out.append(ascii_trim(tmp[..]));
    } else {
        out.append(fallback);
    }
}

fn parse_server_args() -> bool {
    g_srv.bind_public.clear();
    g_srv.bind_private.clear();
    g_srv.public_base_domain.clear();
    g_srv.private_token.clear();
    g_srv.data_dir.clear();

    env_or("BIND_PUBLIC_ADDR", DEFAULT_PUBLIC_BIND_ADDR, g_srv.bind_public);
    env_or("BIND_PRIVATE_ADDR", DEFAULT_PRIVATE_BIND_ADDR, g_srv.bind_private);
    env_or("PUBLIC_BASE_DOMAIN", DEFAULT_PUBLIC_BASE_DOMAIN, g_srv.public_base_domain);
    env_or("DD_DATA_DIR", "data", g_srv.data_dir);

    var compression: u8[>..] = [];
    if env("DD_COMPRESSION", compression) && compression[..] == "0" { g_encoding.enabled = false; }
    var threads: u8[>..] = [];
    if env("DD_SCRIPTW_THREADS", threads) {
        let n, valid = parse_i64_decimal(threads[..]);
        if valid && n >= 1 && n <= SCRIPTW_SLOTS { g_srv.script_threads = n; }
    }
    var cores: u8[>..] = [];
    if env("DD_SCRIPTW_CORES", cores) {
        let n, valid = parse_i64_decimal(cores[..]);
        if valid && n >= 1 && n <= SCRIPTW_SLOTS {
            g_srv.script_threads = n;
            script_libraries = SCRIPTW_SLOTS;
            script_pin = 1;
        }
    } else if threads.len == 0 && dd_guest_enabled() && process::cpus() >= 4 {
        // The second library loads when requests first overlap, so a worker
        // with one request at a time costs no extra memory. Two executors
        // leave CPUs to the event loop and SQLite. The others only help
        // workers that compute for long. One CPU stays free of them: with
        // an executor on each, the event loop waits for a CPU while others
        // idle, and all requests wait for it. The OS places every thread.
        g_srv.script_threads = min(process::cpus() - 1, 4);
        g_srv.script_base = 2;
        script_libraries = 4;
    }
    script_core_count = g_srv.script_threads;
    var idle: u8[>..] = [];
    if env("DD_SCRIPTW_IDLE_MS", idle) {
        let n, valid = parse_i64_decimal(idle[..]);
        if valid && n >= 0 && n <= 86400000 { g_srv.script_idle_ms = n; }
    }
    var timeout: u8[>..] = [];
    if env("DD_SCRIPTW_TIMEOUT_MS", timeout) {
        let n, valid = parse_i64_decimal(timeout[..]);
        if valid && n > 0 && n <= 86400000 { g_srv.script_timeout_ms = n; }
    }

    timeout.clear();
    if env("DD_DRAIN_TIMEOUT_MS", timeout) {
        let n, valid = parse_i64_decimal(timeout[..]);
        if valid && n > 0 && n <= 86400000 { g_srv.drain_timeout_ms = n; }
    }

    var tok: u8[>..] = [];
    if env("DD_PRIVATE_TOKEN", tok) && ascii_trim(tok[..]).len > 0 {
        g_srv.private_token.append(ascii_trim(tok[..]));
    } else {
        tok.clear();
        if env("PRIVATE_BEARER_TOKEN", tok) && ascii_trim(tok[..]).len > 0 {
            g_srv.private_token.append(ascii_trim(tok[..]));
        }
    }

    var scheme: u8[>..] = [];
    env_or("DD_PUBLIC_SCHEME", "http", scheme);
    if scheme[..] != "http" && scheme[..] != "https" {
        write_stderr("DD_PUBLIC_SCHEME must be http or https\n");
        return false;
    }
    g_srv.public_https = scheme[..] == "https";

    var insec: u8[>..] = [];
    if env("DD_ALLOW_INSECURE_PRIVATE_LOOPBACK", insec) && (insec[..] == "1" || insec[..] == "true") {
        g_srv.allow_insecure_private_loopback = true;
    }
    insec.clear();
    if env("ALLOW_INSECURE_PRIVATE_LOOPBACK", insec) && (insec[..] == "1" || insec[..] == "true") {
        g_srv.allow_insecure_private_loopback = true;
    }

    let argc = arg_count();
    var i: i64 = 1;
    while i < argc {
        var a: u8[>..] = [];
        arg(i, a);
        let s = a[..];
        if s == "--help" || s == "-h" {
            write_stdout("Usage: dd_server [--bind-public-addr ADDR] [--bind-private-addr ADDR] [--public-base-domain DOMAIN] [--private-token TOKEN] [--data-dir DIR] [--allow-insecure-private-loopback]\n");
            return false;
        } else if s == "--bind-public-addr" && i + 1 < argc {
            i += 1; g_srv.bind_public.clear(); arg(i, g_srv.bind_public);
        } else if ascii_starts_with(s, "--bind-public-addr=") {
            g_srv.bind_public.clear(); g_srv.bind_public.append(s[19..]);
        } else if s == "--bind-private-addr" && i + 1 < argc {
            i += 1; g_srv.bind_private.clear(); arg(i, g_srv.bind_private);
        } else if ascii_starts_with(s, "--bind-private-addr=") {
            g_srv.bind_private.clear(); g_srv.bind_private.append(s[20..]);
        } else if s == "--public-base-domain" && i + 1 < argc {
            i += 1; g_srv.public_base_domain.clear(); arg(i, g_srv.public_base_domain);
        } else if ascii_starts_with(s, "--public-base-domain=") {
            g_srv.public_base_domain.clear(); g_srv.public_base_domain.append(s[21..]);
        } else if (s == "--private-token" || s == "--private-bearer-token") && i + 1 < argc {
            i += 1; g_srv.private_token.clear(); arg(i, g_srv.private_token);
        } else if ascii_starts_with(s, "--private-token=") {
            g_srv.private_token.clear(); g_srv.private_token.append(s[16..]);
        } else if s == "--data-dir" && i + 1 < argc {
            i += 1; g_srv.data_dir.clear(); arg(i, g_srv.data_dir);
        } else if ascii_starts_with(s, "--data-dir=") {
            g_srv.data_dir.clear(); g_srv.data_dir.append(s[11..]);
        } else if s == "--allow-insecure-private-loopback" || s == "--dd-allow-insecure-private-loopback" {
            g_srv.allow_insecure_private_loopback = true;
        } else if ascii_starts_with(s, "--") && find_byte(s, '=', 0) < 0 && i + 1 < argc {
            // Accept optional compatibility tuning flags gracefully (`--runtime-*`, `--memory-*`, `--wtime-*`, `--assets-dir`, `--control-*`).
            var nxt: u8[>..] = [];
            arg(i + 1, nxt);
            if nxt.len > 0 && nxt[0] != '-' { i += 1; }
        }
        i += 1;
    }
    return true;
}

fn extract_bearer_token(req: const HttpRequest&, out: u8[>..]&) -> bool {
    var auth: u8[>..] = [];
    if !http_req_header(req, "authorization", auth) { return false; }
    let t = ascii_trim(auth[..]);
    if !ascii_starts_with_ci(t, "bearer ") { return false; }
    let val = ascii_trim(t[7..]);
    if val.len == 0 { return false; }
    out.append(val);
    return true;
}

fn private_is_authorized(req: const HttpRequest&) -> bool {
    if g_srv.private_token.len == 0 {
        let addr = g_srv.bind_private[..];
        return g_srv.allow_insecure_private_loopback &&
            (ascii_starts_with(addr, "127.0.0.1:") || ascii_starts_with(addr, "[::1]:"));
    }
    var got: u8[>..] = [];
    if !extract_bearer_token(req, got) { return false; }
    return constant_time_eq(got[..], g_srv.private_token[..]);
}

fn send_json(cidx: i64, status: i64, body: const u8[:], is_head: bool, keep_alive: bool) {
    var resp: u8[>..] = [];
    http_write_response(status, "application/json", "", body, is_head, keep_alive, resp);
    pool_queue_write(g_pool, cidx, resp[..]);
    if !keep_alive { g_pool.conns[cidx].close_after_write = true; }
    pool_flush_write(g_pool, cidx);
}

fn send_error(cidx: i64, kind: i64, msg: const u8[:], is_head: bool, keep_alive: bool) {
    var body: u8[>..] = [];
    write_error_json(kind, msg, "", body);
    var hdrs: u8[>..] = [];
    if kind == ERR_UNAUTHORIZED {
        hdrs.append("www-authenticate: Bearer\n");
    }
    var resp: u8[>..] = [];
    http_write_response(error_http_status(kind), "application/json", hdrs[..], body[..], is_head, keep_alive, resp);
    pool_queue_write(g_pool, cidx, resp[..]);
    if !keep_alive { g_pool.conns[cidx].close_after_write = true; }
    pool_flush_write(g_pool, cidx);
}

fn server_ready() -> bool {
    return g_storage.ready && g_rt.initialized && g_rt.restore_failures.len == 0 &&
        !g_srv.draining && !g_srv.shutting_down;
}

fn write_readiness_json(out: u8[>..]&) -> bool {
    let ready = server_ready();
    out.append("{\"ok\":"); json::format_bool(out, ready);
    out.append(",\"ready\":"); json::format_bool(out, ready);
    out.append(",\"draining\":"); json::format_bool(out, g_srv.draining);
    out.append(",\"shutting_down\":"); json::format_bool(out, g_srv.shutting_down);
    out.append(",\"active_requests\":"); format_int(out, pool_active_count(g_pool));
    out.append(",\"runtime_ready\":"); json::format_bool(out, g_rt.initialized);
    out.append(",\"migrations_ready\":"); json::format_bool(out, g_storage.ready);
    out.append(",\"storage_ready\":"); json::format_bool(out, g_storage.ready);
    let restored = g_rt.restore_failures.len == 0;
    out.append(",\"worker_restoration_ready\":"); json::format_bool(out, restored);
    out.append(",\"restore_failure_count\":"); format_int(out, g_rt.restore_failures.len);
    out.append(",\"failed_components\":[");
    if !restored { out.append("\"worker_restoration\""); }
    out.append("]}");
    return ready;
}

fn write_metrics_text(out: u8[>..]&) {
    let ready = if server_ready() { 1 } else { 0 };
    let drain = if g_srv.draining { 1 } else { 0 };
    out.append("# HELP dd_ready Whether the server accepts worker requests.\n# TYPE dd_ready gauge\ndd_ready ");
    format_int(out, ready);
    out.append("\n# HELP dd_draining Whether the server is in maintenance drain mode.\n# TYPE dd_draining gauge\ndd_draining ");
    format_int(out, drain);
    out.append("\n# HELP dd_active_requests Active HTTP connections.\n# TYPE dd_active_requests gauge\ndd_active_requests ");
    format_int(out, pool_active_count(g_pool));
    out.append("\n# HELP dd_runtime_active_deployments Active worker deployments.\n# TYPE dd_runtime_active_deployments gauge\ndd_runtime_active_deployments ");
    format_int(out, rt_active_worker_count());
    out.append("\n# TYPE dd_ws_pending gauge\ndd_ws_pending ");
    format_int(out, wakes.len);
    out.append("\n# TYPE dd_ws_sessions gauge\ndd_ws_sessions ");
    format_int(out, g_rt.ws_sessions.len);
    out.append("\n# TYPE dd_ws_session_bytes gauge\ndd_ws_session_bytes ");
    format_int(out, g_rt.ws_buf.len);
    out.append("\n# HELP dd_runtime_restore_failures Persisted workers that failed restoration.\n# TYPE dd_runtime_restore_failures gauge\ndd_runtime_restore_failures ");
    format_int(out, g_rt.restore_failures.len);
    out.append("\n# HELP dd_state_committed_commands Committed SQLite state commands.\n# TYPE dd_state_committed_commands counter\ndd_state_committed_commands ");
    format_int(out, g_storage.committed_commands);
    var pending: i64 = 0;
    var memory_pending: i64 = 0;
    for job in g_fetch.jobs {
        if (job.state == FETCH_WAIT || job.state == FETCH_IO) && job.op == 4 {
            memory_pending += 1;
        }
        if (job.state == FETCH_WAIT || job.state == FETCH_IO) && (job.op == 2 || job.op == 3) {
            pending += 1;
        }
    }
    out.append("\n# HELP dd_kv_pending_writes Scriptw mutations queued or awaiting a commit.\n# TYPE dd_kv_pending_writes gauge\ndd_kv_pending_writes ");
    format_int(out, pending);
    out.append("\n# TYPE dd_memory_pending gauge\ndd_memory_pending ");
    format_int(out, memory_pending);
    out.append("\n# TYPE dd_kv_group_commits counter\ndd_kv_group_commits ");
    format_int(out, g_storage.group_commits);
    out.append("\n# TYPE dd_memory_group_commits counter\ndd_memory_group_commits ");
    format_int(out, g_storage.memory_group_commits);
    out.append("\ndd_memory_largest_commit "); format_int(out,g_fetch.max_group);
    out.append("\ndd_memory_parallel_reads "); format_int(out,g_fetch.parallel_reads);
    out.append("\ndd_storage_inline_reads "); format_int(out,g_fetch.inline_reads);
    out.append("\ndd_kv_cache_hits "); format_int(out,g_kv_cache.hits);
    out.append("\ndd_memory_snapshot_hits "); format_int(out,g_fetch.snapshot_hits);
    out.append("\ndd_memory_pipelined "); format_int(out,g_fetch.pipelined);
    out.append("\n# TYPE dd_scriptw_parallel_requests counter\ndd_scriptw_parallel_requests ");
    format_int(out, g_fetch.parallel_requests);
    out.append("\n# TYPE dd_scriptw_reused_results counter\ndd_scriptw_reused_results ");
    format_int(out, g_memo.hits);
    out.append("\n# TYPE dd_scriptw_kv_bridge_reads counter\ndd_scriptw_kv_bridge_reads ");
    format_int(out, g_fetch.kv_bridge_reads);
    out.append("\n# TYPE dd_scriptw_kv_selects counter\ndd_scriptw_kv_selects ");
    format_int(out, g_fetch.kv_selects);
    out.append("\n# TYPE dd_scriptw_kv_reply_bytes counter\ndd_scriptw_kv_reply_bytes ");
    format_int(out, g_fetch.kv_reply_bytes);
    out.append("\n# TYPE dd_scriptw_local_kv_reads counter\ndd_scriptw_local_kv_reads ");
    format_int(out, g_fetch.local_reads);
    out.append("\n# TYPE dd_scriptw_memory_point_hits counter\ndd_scriptw_memory_point_hits ");
    format_int(out, g_memo.point_hits + g_fetch.local_points);
    out.append("\n# TYPE dd_scriptw_local_memory_reads counter\ndd_scriptw_local_memory_reads ");
    format_int(out, g_fetch.local_points);
    out.append("\n# TYPE dd_scriptw_native_module_loads counter\ndd_scriptw_native_module_loads ");
    format_int(out, script_cache.native_loads);
    out.append("\n# TYPE dd_scriptw_mapped_artifacts counter\ndd_scriptw_mapped_artifacts ");
    format_int(out, script_cache.mapped);
    out.append("\n# TYPE dd_scriptw_parked_workers gauge\ndd_scriptw_parked_workers ");
    format_int(out, script_cache.parked);
    out.append("\n# TYPE dd_scriptw_resumes counter\ndd_scriptw_resumes ");
    format_int(out, dd_guest_resumes());
    out.append("\n# TYPE dd_scriptw_paused_workers gauge\ndd_scriptw_paused_workers ");
    format_int(out, script_pause_count(3));
    out.append("\n# TYPE dd_scriptw_paused_bytes gauge\ndd_scriptw_paused_bytes ");
    format_int(out, script_pause_count(2));
    out.append("\n# TYPE dd_scriptw_pauses counter\ndd_scriptw_pauses ");
    format_int(out, script_pause_count(0));
    out.append("\n# TYPE dd_scriptw_wakes counter\ndd_scriptw_wakes ");
    format_int(out, script_pause_count(1));
    out.append("\n# TYPE dd_scriptw_artifact_hits counter\ndd_scriptw_artifact_hits ");
    format_int(out, script_cache.artifact_hits);
    out.append("\n# TYPE dd_scriptw_compilations counter\ndd_scriptw_compilations ");
    format_int(out, script_cache.compilations);
    out.append("\n# TYPE dd_scriptw_cached_modules gauge\ndd_scriptw_cached_modules ");
    format_int(out, script_cache.modules.len);
    out.push('\n');
}

fn write_admin_status_json(out: u8[>..]&) {
    let ready = server_ready();
    out.append("{\"ok\":true,\"ready\":"); json::format_bool(out, ready);
    out.append(",\"draining\":"); json::format_bool(out, g_srv.draining);
    out.append(",\"shutting_down\":"); json::format_bool(out, g_srv.shutting_down);
    out.append(",\"active_requests\":"); format_int(out, pool_active_count(g_pool));
    out.append(",\"active_control_operations\":0,\"active_deployments\":");
    format_int(out, rt_active_worker_count());
    out.append(",\"restoration_failures\":[");
    for i in g_rt.restore_failures.len {
        if i > 0 { out.push(','); }
        let span = g_rt.restore_failures[i];
        json::format_string(out, g_rt.str_buf[span.off..span.off + span.len]);
    }
    out.append("],\"runtime\":{\"worker_schedulers\":");
    format_int(out, rt_active_worker_count());
    out.append(",\"active_deployments\":"); format_int(out, rt_active_worker_count());
    out.append(",\"workers\":[");
    var first = true;
    for i in g_rt.workers.len {
        if !g_rt.workers[i].active { continue; }
        if !first { out.push(','); }
        first = false;
        let w = g_rt.workers[i];
        out.append("{\"name\":");
        json::format_string(out, g_rt.str_buf[w.name_off..w.name_off + w.name_len]);
        out.append(",\"generation\":"); format_int(out, w.generation);
        out.append(",\"public\":"); json::format_bool(out, w.is_public);
        out.append(",\"reuse_count\":"); format_int(out, w.reuse_count);
        out.push('}');
    }
    out.append("],\"state_storage\":{\"committed_commands\":");
    format_int(out, g_storage.committed_commands);
    out.append("}}}");
}

// --- Deploy payload parsing & optional token capability enforcement ---
fn binding_field_matches(left: const json::Node&, right: const json::Node&, key: const u8[:]) -> bool {
    let a = json::member(left, key);
    let b = json::member(right, key);
    if !a || !b { return false; }
    let x, valid = json::as_string(a);
    let y, ok = json::as_string(b);
    return valid && ok && ascii_trim(x) == ascii_trim(y);
}

fn binding_permitted(caps: const json::Node&, binding: const json::Node&) -> bool {
    let allowed = json::member(caps, "bindings");
    if !allowed || !json_is_arr(allowed) { return false; }
    var item .= allowed.first;
    while item {
        if binding_field_matches(item, binding, "type") && binding_field_matches(item, binding, "binding") {
            if !json::member(binding, "service") || binding_field_matches(item, binding, "service") { return true; }
        }
        item .= item.next;
    }
    return false;
}

// The upload allowance is shared across public files and private modules.
// Count decoded content, excluding the JSON envelope and base64 padding.
fn account_upload(files: const json::Node?, remaining: i64&) -> bool {
    if !files { return true; }
    var raw: u8[>..] = [];
    var item .= files.first;
    while item {
        let content = json::member(item, "content_base64");
        guard content else { return false; }
        let text, ok = json::as_string(content);
        raw.clear();
        if !ok || !base64::decode(raw, text) || raw.len > remaining { return false; }
        remaining -= raw.len;
        item .= item.next;
    }
    return true;
}

fn check_deploy_token_caps(
    caps_json: const u8[:],
    worker: const u8[:],
    is_public: bool,
    source_len: i64,
    asset_count: i64,
    assets: const json::Node?,
    modules: const json::Node?,
    config: const json::Node?,
    err_out: u8[>..]&,
) -> bool {
    var doc: json::Node[>..] = [];
    var dec: u8[>..] = [];
    let root, err = json::parse(caps_json, doc, dec);
    if err.len > 0 || !root { err_out.append("invalid token capabilities"); return false; }

    var allow_any_w = false;
    let anw = json::member(root, "allow_any_worker");
    if anw { let b, ok = json::as_bool(anw); if ok { allow_any_w = b; } }
    if !allow_any_w {
        var found = false;
        let wn = json::member(root, "workers");
        if wn {
            var cur .= wn.first;
            while cur {
                let s, ok = json::as_string(cur);
                if ok && s == worker { found = true; break; }
                cur .= cur.next;
            }
        }
        if !found { err_out.append("token not authorized for this worker"); return false; }
    }

    var allow_pub = false;
    var allow_priv = false;
    let ap = json::member(root, "allow_public");
    if ap { let b, ok = json::as_bool(ap); if ok { allow_pub = b; } }
    let apr = json::member(root, "allow_private");
    if apr { let b, ok = json::as_bool(apr); if ok { allow_priv = b; } }
    if is_public && !allow_pub { err_out.append("token cannot deploy public workers"); return false; }
    if !is_public && !allow_priv { err_out.append("token cannot deploy private workers"); return false; }

    var any_binding = false;
    let ab = json::member(root, "allow_any_bindings");
    if ab { let b, ok = json::as_bool(ab); any_binding = ok && b; }
    if config && !any_binding {
        let bindings = json::member(config, "bindings");
        if bindings {
            var requested .= bindings.first;
            while requested {
                if !binding_permitted(root, requested) {
                    err_out.append("token does not allow this binding");
                    return false;
                }
                requested .= requested.next;
            }
        }
    }

    let ms = json::member(root, "max_source_bytes");
    if ms {
        let lim, ok = json::as_i64(ms);
        if ok && source_len > lim { err_out.append("source exceeds token max_source_bytes"); return false; }
    }
    let ma = json::member(root, "max_assets");
    if ma {
        let lim, ok = json::as_i64(ma);
        if ok && asset_count > lim { err_out.append("assets exceed token max_assets"); return false; }
    }
    let bytes = json::member(root, "max_asset_bytes");
    if bytes && !json_is_null(bytes) {
        let limit, ok = json::as_i64(bytes);
        var remaining = limit;
        if !ok || limit < 0 || !account_upload(assets, remaining) || !account_upload(modules, remaining) {
            err_out.append("invalid upload or assets exceed token max_asset_bytes");
            return false;
        }
    }
    return true;
}

fn handle_deploy_request(cidx: i64, req: const HttpRequest&, is_public_endpoint: bool, is_head: bool) {
    var tok_id: u8[>..] = [];
    var tok_caps: u8[>..] = [];
    if is_public_endpoint {
        var bearer: u8[>..] = [];
        if !extract_bearer_token(req, bearer) {
            send_error(cidx, ERR_UNAUTHORIZED, "public deploy requires a token", is_head, req.keep_alive);
            return;
        }
        var thash: u8[>..] = [];
        sha256_hex(bearer[..], thash);
        var tres = SqlResult {};
        if !ctrl_find_token_by_hash(g_storage, thash[..], tres) || tres.row_count == 0 {
            send_error(cidx, ERR_UNAUTHORIZED, "invalid token", is_head, req.keep_alive);
            return;
        }
        let now_s = now_unix_s();
        if !sql_cell_is_null(tres, 0, 1) && sql_cell_i64(tres, 0, 1) <= now_s {
            send_error(cidx, ERR_UNAUTHORIZED, "token expired", is_head, req.keep_alive);
            return;
        }
        if !sql_cell_is_null(tres, 0, 2) && sql_cell_i64(tres, 0, 3) >= sql_cell_i64(tres, 0, 2) {
            send_error(cidx, ERR_UNAUTHORIZED, "token exhausted", is_head, req.keep_alive);
            return;
        }
        tok_id.append(sql_cell_bytes(tres, 0, 0));
        tok_caps.append(sql_cell_bytes(tres, 0, 4));
    }

    var doc: json::Node[>..] = [];
    var dec: u8[>..] = [];
    let root, err = json::parse(req.body[..], doc, dec);
    if err.len > 0 || !root || !json_is_obj(root) {
        send_error(cidx, ERR_BAD_REQUEST, "invalid JSON deploy body", is_head, req.keep_alive);
        return;
    }

    // Strict field check matching `#[serde(deny_unknown_fields)]` on DeployRequest.
    var chk .= root.first;
    while chk {
        let k = chk.key;
        if k != "name" && k != "source" && k != "config" && k != "assets" && k != "server_modules" && k != "asset_headers" && k != "temporary" {
            send_error(cidx, ERR_BAD_REQUEST, "unknown field in deploy request", is_head, req.keep_alive);
            return;
        }
        chk .= chk.next;
    }

    let name_n = json::member(root, "name");
    let src_n = json::member(root, "source");
    guard name_n else { send_error(cidx, ERR_BAD_REQUEST, "missing worker name", is_head, req.keep_alive); return; }
    guard src_n else { send_error(cidx, ERR_BAD_REQUEST, "missing worker source", is_head, req.keep_alive); return; }
    let raw_name, ok_n = json::as_string(name_n);
    let source, ok_s = json::as_string(src_n);
    if !ok_n || !ok_s {
        send_error(cidx, ERR_BAD_REQUEST, "name and source must be strings", is_head, req.keep_alive);
        return;
    }
    var norm_name: u8[>..] = [];
    if !validate_worker_name(raw_name, norm_name) {
        send_error(cidx, ERR_BAD_REQUEST, "invalid worker name", is_head, req.keep_alive);
        return;
    }

    let cfg_n = json::member(root, "config");
    var cfg_err: u8[>..] = [];
    if !validate_deploy_config_json(cfg_n, cfg_err) {
        send_error(cidx, ERR_BAD_REQUEST, cfg_err[..], is_head, req.keep_alive);
        return;
    }

    var cfg_json: u8[>..] = [];
    var is_pub = false;
    if cfg_n {
        json_serialize_node(cfg_n, cfg_json);
        let pn = json::member(cfg_n, "public");
        if pn { let b, okp = json::as_bool(pn); if okp { is_pub = b; } }
    } else {
        cfg_json.append("{}");
    }

    var assets_json: u8[>..] = [];
    var asset_count: i64 = 0;
    let assets_n = json::member(root, "assets");
    if assets_n {
        if !json_is_arr(assets_n) { send_error(cidx, ERR_BAD_REQUEST, "assets must be array", is_head, req.keep_alive); return; }
        json_serialize_node(assets_n, assets_json);
        var ac .= assets_n.first;
        while ac { asset_count += 1; ac .= ac.next; }
    } else {
        assets_json.append("[]");
    }

    var smods_json: u8[>..] = [];
    let smods_n = json::member(root, "server_modules");
    if smods_n {
        if !json_is_arr(smods_n) { send_error(cidx, ERR_BAD_REQUEST, "server_modules must be array", is_head, req.keep_alive); return; }
        json_serialize_node(smods_n, smods_json);
    } else {
        smods_json.append("[]");
    }

    var has_ah = false;
    var ah_str: u8[>..] = [];
    let ah_n = json::member(root, "asset_headers");
    if ah_n && !json_is_null(ah_n) {
        let s, ok = json::as_string(ah_n);
        if ok { has_ah = true; ah_str.append(s); }
    }

    var temporary = false;
    let temp_n = json::member(root, "temporary");
    if temp_n { let b, ok = json::as_bool(temp_n); if ok { temporary = b; } }

    if is_public_endpoint {
        var cap_err: u8[>..] = [];
        if !check_deploy_token_caps(tok_caps[..], norm_name[..], is_pub, source.len, asset_count, assets_n, smods_n, cfg_n, cap_err) {
            send_error(cidx, ERR_FORBIDDEN, cap_err[..], is_head, req.keep_alive);
            return;
        }
        if !ctrl_consume_token(g_storage, tok_id[..], now_unix_s()) {
            send_error(cidx, ERR_UNAUTHORIZED, "token exhausted", is_head, req.keep_alive);
            return;
        }
    }

    var dep_id: u8[>..] = [];
    var deploy_err: u8[>..] = [];
    let rc = rt_deploy(norm_name[..], source, cfg_json[..], assets_json[..], smods_json[..], has_ah, ah_str[..], temporary, dep_id, deploy_err);
    if rc != ERR_OK {
        send_error(cidx, rc, deploy_err[..], is_head, req.keep_alive);
        return;
    }

    var resp_body: u8[>..] = [];
    resp_body.append("{\"ok\":true,\"worker\":");
    json::format_string(resp_body, norm_name[..]);
    resp_body.append(",\"deployment_id\":");
    json::format_string(resp_body, dep_id[..]);
    resp_body.push('}');
    send_json(cidx, 200, resp_body[..], is_head, req.keep_alive);
}

fn handle_mint_token(cidx: i64, req: const HttpRequest&, is_head: bool) {
    var doc: json::Node[>..] = [];
    var dec: u8[>..] = [];
    let root, err = json::parse(req.body[..], doc, dec);
    if err.len > 0 || !root || !json_is_obj(root) {
        send_error(cidx, ERR_BAD_REQUEST, "invalid token mint payload", is_head, req.keep_alive);
        return;
    }
    var id: u8[>..] = [];
    var has_name = false;
    var name: u8[>..] = [];
    let id_n = json::member(root, "id");
    let name_n = json::member(root, "name");
    if id_n && !json_is_null(id_n) {
        let s, ok = json::as_string(id_n);
        if ok && s.len > 0 { id.append(s); has_name = true; name.append(s); }
    } else if name_n && !json_is_null(name_n) {
        let s, ok = json::as_string(name_n);
        if ok && s.len > 0 { id.append(s); has_name = true; name.append(s); }
    }
    if id.len == 0 { uuid_v4(id); }

    let now_s = now_unix_s();
    var has_exp = false;
    var exp_s: i64 = 0;
    let ein = json::member(root, "expires_in_seconds");
    if ein && !json_is_null(ein) {
        let v, ok = json::as_i64(ein);
        if ok && v > 0 { has_exp = true; exp_s = now_s + v; }
    }
    let eat = json::member(root, "expires_at_unix");
    if eat && !json_is_null(eat) {
        let v, ok = json::as_i64(eat);
        if ok && v > 0 { has_exp = true; exp_s = v; }
    }
    var has_max = false;
    var max_uses: i64 = 0;
    let mun = json::member(root, "max_uses");
    if mun && !json_is_null(mun) {
        let v, ok = json::as_i64(mun);
        if ok && v > 0 { has_max = true; max_uses = v; }
    }

    var caps_json: u8[>..] = [];
    let cn = json::member(root, "capabilities");
    if cn && json_is_obj(cn) { json_serialize_node(cn, caps_json); }
    else { caps_json.append("{}"); }

    var plain_tok: u8[>..] = [];
    plain_tok.append("ddt_");
    random_token_b64url(plain_tok);
    var thash: u8[>..] = [];
    sha256_hex(plain_tok[..], thash);

    let rc = ctrl_insert_token(g_storage, id[..], has_name, name[..], thash[..], now_s, has_exp, exp_s, has_max, max_uses, caps_json[..]);
    if rc == -3 {
        send_error(cidx, ERR_CONFLICT, "token id already exists", is_head, req.keep_alive);
        return;
    }
    if rc < 0 {
        send_error(cidx, ERR_STORAGE_UNAVAILABLE, "failed to store deploy token", is_head, req.keep_alive);
        return;
    }

    var out: u8[>..] = [];
    out.append("{\"ok\":true,\"id\":");
    json::format_string(out, id[..]);
    out.append(",\"name\":");
    if has_name { json::format_string(out, name[..]); } else { out.append("null"); }
    out.append(",\"token\":");
    json::format_string(out, plain_tok[..]);
    out.append(",\"expires_at_unix\":");
    if has_exp { format_int(out, exp_s); } else { out.append("null"); }
    out.append(",\"max_uses\":");
    if has_max { format_int(out, max_uses); } else { out.append("null"); }
    out.append(",\"capabilities\":");
    out.append(caps_json[..]);
    out.push('}');
    send_json(cidx, 200, out[..], is_head, req.keep_alive);
}

// --- Execute worker invocation (shared by public hostname routing & /v1/invoke/:worker) ---
// Keep one representation per URL. Compare every Vary field before reuse,
// preserving repeated header order and distinguishing absent from empty.
fn front_variant(req: const HttpRequest&, vary: const u8[:], signature: u8[>..]&) -> bool {
    var pos: i64 = 0;
    while pos < vary.len {
        var end = find_byte(vary, ',', pos);
        if end < 0 { end = vary.len; }
        let name = ascii_trim(vary[pos..end]);
        if name == "*" || name.len == 0 { return false; }
        signature.push('[');
        for h in req.headers {
            if ascii_eq_ignore_case(req.hdr_buf[h.name_off..h.name_off+h.name_len], name) {
                json::format_string(signature, req.hdr_buf[h.val_off..h.val_off+h.val_len]);
                signature.push(',');
            }
        }
        signature.push(']');
        pos = end + 1;
    }
    return true;
}

fn front_matches(req: const HttpRequest&, root: const json::Node&) -> bool {
    let v = json::member(root, "vary");
    if !v { return false; }
    let stored, ok = json::as_string(v);
    if !ok { return false; }
    let split = find_byte(stored, '\n', 0);
    if split < 0 { return false; }
    var expected: u8[>..] = [];
    return front_variant(req, stored[..split], expected) && expected[..] == stored[split + 1..];
}

fn execute_worker_http(cidx: i64, worker_idx: i64, full_url: const u8[:], req: const HttpRequest&, req_path: const u8[:], repeated: bool) {
    let is_head = req.method[..] == "HEAD";
    let is_get = req.method[..] == "GET";
    let w = g_rt.workers[worker_idx];
    let is_ws = http_is_websocket_upgrade(req);

    // 1. Static assets fast path for GET/HEAD (when not a WebSocket upgrade).
    if !is_ws && (is_get || is_head) && w.assets_len > 2 {
        var ast: i64 = 200;
        var ahdrs: u8[>..] = [];
        var abody: u8[>..] = [];
        if rt_lookup_asset(worker_idx, req_path, ast, ahdrs, abody) {
            send_worker_response(cidx, req, ast, ahdrs[..], abody[..]);
            return;
        }
    }

    // 2. Opt-in deployment-scoped front cache lookup for GET/HEAD.
    var front_ns: u8[>..] = [];
    var credentials: u8[>..] = [];
    if !is_ws && w.cache_enabled && (is_get || is_head) &&
        !http_req_header(req, "cookie", credentials) && !http_req_header(req, "authorization", credentials) {
        // Entries stored before v3 may outlive their shared-cache TTL.
        front_ns.append("front:v3:");
        front_ns.append(g_rt.str_buf[w.dep_off..w.dep_off + w.dep_len]);
        var cached_json: u8[>..] = [];
        if cache_get_json(g_storage, front_ns[..], full_url, cached_json) > 0 {
            var cdoc: json::Node[>..] = [];
            var cdec: u8[>..] = [];
            let croot, cerr = json::parse(cached_json[..], cdoc, cdec);
            if cerr.len == 0 && croot && front_matches(req, croot) {
                var cst: i64 = 200;
                let sn = json::member(croot, "status");
                if sn { let n, ok = json::as_i64(sn); if ok { cst = n; } }
                var chdrs: u8[>..] = [];
                let hn = json::member(croot, "headers");
                if hn {
                    var cur .= hn.first;
                    while cur {
                        let f0 .= cur.first;
                        if f0 {
                            let k, _ok0 = json::as_string(f0);
                            let f1 .= f0.next;
                            if f1 {
                                let v, _ok1 = json::as_string(f1);
                                chdrs.append(k); chdrs.append(": "); chdrs.append(v); chdrs.push('\n');
                            }
                        }
                        cur .= cur.next;
                    }
                }
                chdrs.append("x-dd-cache: HIT\n");
                var cbody: u8[>..] = [];
                let bn = json::member(croot, "body_b64");
                if bn { let s, ok = json::as_string(bn); if ok && s.len > 0 { let _d = base64::decode(cbody, s); } }
                send_worker_response(cidx, req, cst, chdrs[..], cbody[..]);
                return;
            }
        }
    }

    // Direct Scriptw responses use the Wasm scheduler.
    if w.scriptw && !is_ws && !w.cache_enabled {
        queue_fetch(cidx, worker_idx, full_url, req, repeated);
        return;
    }
    if !w.scriptw || w.bindings_len > 0 { finish_storage_batches(); }
    // A WebSocket upgrade has to transfer the connection synchronously.
    var st: i64 = 200;
    var hdrs: u8[>..] = [];
    var body: u8[>..] = [];
    var ws_handle: u8[>..] = [];
    var err_msg: u8[>..] = [];
    let conn_h = g_pool.conns[cidx].handle;
    if !rt_invoke_fetch(worker_idx, req.method[..], full_url, req, conn_h, st, hdrs, body, ws_handle, err_msg) {
        send_error(cidx, ERR_RUNTIME, err_msg[..], is_head, req.keep_alive);
        return;
    }

    // 4. WebSocket 101 upgrade?
    if st == 101 && is_ws && ws_handle.len > 0 {
        if !pool_finish_script_upgrade(g_pool, cidx, req) {
            send_error(cidx, ERR_BAD_REQUEST, "invalid websocket upgrade request", is_head, false);
        }
        return;
    }

    if is_get { store_front(req, front_ns[..], full_url, st, hdrs[..], body[..]); }
    send_worker_response(cidx, req, st, hdrs[..], body[..]);
    pool_flush_ws_actions(g_pool);
}

// Keep the two lifetimes separate across Cache-Control fields. Zero is
// an explicit lifetime, so only -1 means the directive was absent.
fn front_cache_control(value: const u8[:], max_age: i64&, shared_age: i64&) -> bool {
    var pos: i64 = 0;
    while pos < value.len {
        var end = pos;
        var quoted = false;
        while end < value.len {
            let c = value[end];
            if c == ',' && !quoted { break; }
            if c == '"' { quoted = !quoted; }
            else if quoted && c == '\\' && end + 1 < value.len { end += 1; }
            end += 1;
        }
        if quoted { return false; }
        let directive = ascii_trim(value[pos..end]);
        pos = end + 1;
        let eq = find_byte(directive, '=', 0);
        let name = ascii_trim(directive[..if eq < 0 { directive.len } else { eq }]);
        if ascii_eq_ignore_case(name, "private") || ascii_eq_ignore_case(name, "no-cache") ||
            ascii_eq_ignore_case(name, "no-store") { return false; }
        let shared = ascii_eq_ignore_case(name, "s-maxage");
        if !shared && !ascii_eq_ignore_case(name, "max-age") { continue; }
        if eq < 0 { return false; }
        let raw = ascii_trim(directive[eq + 1..]);
        let digits = if raw.len >= 2 && raw[0] == '"' && raw[raw.len - 1] == '"' {
            raw[1..raw.len - 1]
        } else { raw };
        if digits.len == 0 { return false; }
        // Saturate large delta-seconds before converting to milliseconds.
        let limit: i64 = 2147483648;
        var seconds: i64 = 0;
        for c in digits {
            if c < '0' || c > '9' { return false; }
            if seconds < limit { seconds = seconds * 10 + (c - '0'); }
        }
        if seconds > limit { seconds = limit; }
        // Conflicting lifetimes are not safe to reuse.
        if shared && shared_age >= 0 && shared_age != seconds { return false; }
        if !shared && max_age >= 0 && max_age != seconds { return false; }
        if shared { shared_age = seconds; }
        else { max_age = seconds; }
    }
    return true;
}

fn store_front(req: const HttpRequest&, front_ns: const u8[:], full_url: const u8[:],
    st: i64, hdrs: const u8[:], body: const u8[:]) {
    // 5. Store in front cache if enabled and cacheable.
    if st == 200 && front_ns.len > 0 {
        var shareable = true;
        var vary: u8[>..] = [];
        var max_age: i64 = -1;
        var shared_age: i64 = -1;
        var pos: i64 = 0;
        var hjson: u8[>..] = [];
        hjson.push('[');
        var hfirst = true;
        while pos < hdrs.len {
            var nl = find_byte(hdrs, '\n', pos);
            if nl < 0 { nl = hdrs.len; }
            let line = ascii_trim(hdrs[pos..nl]);
            let col = find_byte(line, ':', 0);
            if col > 0 {
                let hn = ascii_trim(line[..col]);
                let hv = ascii_trim(line[col + 1..]);
                if !hfirst { hjson.push(','); }
                hfirst = false;
                hjson.push('[');
                json::format_string(hjson, hn);
                hjson.push(',');
                json::format_string(hjson, hv);
                hjson.push(']');
                if ascii_eq_ignore_case(hn, "set-cookie") { shareable = false; }
                if ascii_eq_ignore_case(hn, "vary") {
                    if vary.len > 0 { vary.push(','); }
                    vary.append(hv);
                }
                if ascii_eq_ignore_case(hn, "cache-control") && !front_cache_control(hv, max_age, shared_age) {
                    return;
                }
            }
            pos = nl + 1;
        }
        hjson.push(']');
        var signature: u8[>..] = [];
        let ttl = if shared_age >= 0 { shared_age } else { max_age };
        if shareable && ttl > 0 && front_variant(req, vary[..], signature) {
            vary.push('\n');
            vary.append(signature[..]);
            let exp_ms = now_unix_ms() + ttl * 1000;
            let _ok = cache_put(g_storage, front_ns, full_url, st, hjson[..], body, vary[..], exp_ms);
        }
    }
}

// No pending control mutation spans event-loop turns. Guest work does:
// response completion can precede waitUntil, service and timer callbacks.
fn runtime_idle() -> bool {
    return g_fetch.active + detached_count == 0 && g_encoding.pending == 0 && wakes.len == 0 && g_rt.ws_out.len == 0;
}

fn pump_drain() {
    let cidx = g_srv.drain_conn;
    if cidx < 0 { return; }
    let idle = runtime_idle();
    if !idle && clock_ns() < g_srv.drain_deadline { return; }
    // Count HTTP invocations, excluding the drain itself, idle keep-alives
    // and Scriptw wake jobs that use the same scheduler as requests.
    var active: i64 = 0;
    for conn, idx in g_pool.conns {
        if conn.active && idx != cidx && conn.fetch_pending { active += 1; }
    }
    var body: u8[>..] = [];
    body.append("{\"ok\":"); json::format_bool(body, idle);
    body.append(",\"draining\":true,\"drained\":"); json::format_bool(body, idle);
    body.append(",\"requests_drained\":"); json::format_bool(body, active == 0);
    body.append(",\"runtime_drained\":"); json::format_bool(body, idle);
    body.append(",\"active_requests\":"); format_int(body, active);
    body.append(",\"active_control_operations\":0}");
    g_srv.drain_conn = -1;
    g_pool.conns[cidx].fetch_pending = false;
    let conn = g_pool.conns[cidx];
    let more = g_pool.slots[conn.in_slot].len > 0;
    let keep = g_srv.drain_keep && (!conn.eof || more);
    // The snapshot client checks HTTP success before starting a checkpoint.
    send_json(cidx, if idle { 200 } else { 503 }, body[..], false, keep);
    if keep && more && g_pool.conns[cidx].active { defer_fetch(cidx); }
}

// --- Route private control-plane request ---
fn route_private(cidx: i64, req: const HttpRequest&) {
    let m = req.method[..];
    let path = req.path[..];
    let is_head = m == "HEAD";

    if (m == "GET" || is_head) && path == "/healthz" {
        send_json(cidx, 200, "{\"ok\":true}", is_head, req.keep_alive);
        return;
    }
    if (m == "GET" || is_head) && path == "/readyz" {
        var body: u8[>..] = [];
        let ready = write_readiness_json(body);
        send_json(cidx, if ready { 200 } else { 503 }, body[..], is_head, req.keep_alive);
        return;
    }

    if !private_is_authorized(req) {
        send_error(cidx, ERR_UNAUTHORIZED, "unauthorized", is_head, req.keep_alive);
        return;
    }

    if m == "GET" && path == "/metrics" {
        var body: u8[>..] = [];
        write_metrics_text(body);
        var resp: u8[>..] = [];
        http_write_response(200, "text/plain; version=0.0.4", "", body[..], is_head, req.keep_alive, resp);
        pool_queue_write(g_pool, cidx, resp[..]);
        if !req.keep_alive { g_pool.conns[cidx].close_after_write = true; }
        pool_flush_write(g_pool, cidx);
        return;
    }
    if m == "GET" && path == "/v1/admin/status" {
        var body: u8[>..] = [];
        write_admin_status_json(body);
        send_json(cidx, 200, body[..], is_head, req.keep_alive);
        return;
    }
    if m == "POST" && path == "/v1/admin/drain" {
        if g_srv.drain_conn >= 0 {
            send_error(cidx, ERR_CONFLICT, "drain already in progress", is_head, req.keep_alive);
            return;
        }
        // Stop admission before waiting. The main loop must keep pumping
        // stream writes, timers, storage completions and admitted wakes.
        g_srv.draining = true;
        g_pool.pause_ws = true;
        g_srv.drain_deadline = clock_ns() + g_srv.drain_timeout_ms * 1000000;
        g_srv.drain_conn = cidx;
        g_srv.drain_keep = req.keep_alive;
        g_pool.conns[cidx].fetch_pending = true;
        return;
    }
    if m == "POST" && path == "/v1/admin/resume" {
        if g_srv.shutting_down {
            send_error(cidx, ERR_CONFLICT, "service shutdown is in progress and cannot be resumed", is_head, req.keep_alive);
            return;
        }
        if g_srv.drain_conn >= 0 {
            send_error(cidx, ERR_CONFLICT, "drain still in progress", is_head, req.keep_alive);
            return;
        }
        g_srv.draining = false;
        g_pool.pause_ws = false;
        // An upgrade admitted just before drain may have buffered frames.
        for conn, idx in g_pool.conns {
            if conn.active && conn.mode == CONN_WS && g_pool.slots[conn.in_slot].len > 0 {
                pool_pump_ws_frames(g_pool, idx);
            }
        }
        send_json(cidx, 200, "{\"ok\":true,\"draining\":false}", is_head, req.keep_alive);
        return;
    }
    if m == "POST" && path == "/v1/admin/checkpoint" {
        if g_srv.draining && !runtime_idle() {
            send_error(cidx, ERR_CONFLICT, "drain incomplete", is_head, req.keep_alive);
            return;
        }
        drain_fetches();
        var body: u8[>..] = [];
        let ok = storage_checkpoint_json(g_storage, body);
        if !ok { send_error(cidx, ERR_STORAGE_UNAVAILABLE, "checkpoint failed", is_head, req.keep_alive); return; }
        send_json(cidx, 200, body[..], is_head, req.keep_alive);
        return;
    }
    if g_srv.draining {
        send_error(cidx, ERR_OVERLOADED, "service is draining", is_head, req.keep_alive);
        return;
    }
    if !ascii_starts_with(path, "/v1/invoke/") { drain_fetches(); }
    if m == "POST" && path == "/v1/deploy" {
        handle_deploy_request(cidx, req, false, is_head);
        return;
    }
    if m == "GET" && path == "/v1/admin/deployments" {
        var wf: u8[>..] = [];
        let _has = http_query_param(req.query[..], "worker", wf);
        var body: u8[>..] = [];
        if !ctrl_list_deployments_json(g_storage, wf[..], body) {
            send_error(cidx, ERR_STORAGE_UNAVAILABLE, "failed to list deployments", is_head, req.keep_alive);
            return;
        }
        send_json(cidx, 200, body[..], is_head, req.keep_alive);
        return;
    }
    if m == "GET" && path == "/v1/admin/deployment" {
        var did: u8[>..] = [];
        if !http_query_param(req.query[..], "id", did) || did.len == 0 {
            send_error(cidx, ERR_BAD_REQUEST, "missing deployment id", is_head, req.keep_alive);
            return;
        }
        var body: u8[>..] = [];
        let rc = ctrl_get_deployment_json(g_storage, did[..], body);
        if rc < 0 { send_error(cidx, ERR_STORAGE_UNAVAILABLE, "storage error", is_head, req.keep_alive); return; }
        if rc == 0 { send_error(cidx, ERR_NOT_FOUND, "deployment not found", is_head, req.keep_alive); return; }
        send_json(cidx, 200, body[..], is_head, req.keep_alive);
        return;
    }
    if m == "POST" && path == "/v1/admin/undeploy" {
        var doc: json::Node[>..] = [];
        var dec: u8[>..] = [];
        let root, err = json::parse(req.body[..], doc, dec);
        if err.len > 0 || !root { send_error(cidx, ERR_BAD_REQUEST, "invalid JSON", is_head, req.keep_alive); return; }
        let wn = json::member(root, "worker");
        guard wn else { send_error(cidx, ERR_BAD_REQUEST, "missing worker", is_head, req.keep_alive); return; }
        let raw, ok = json::as_string(wn);
        var norm: u8[>..] = [];
        if !ok || !validate_worker_name(raw, norm) {
            send_error(cidx, ERR_BAD_REQUEST, "invalid worker name", is_head, req.keep_alive);
            return;
        }
        if !rt_undeploy(norm[..]) {
            send_error(cidx, ERR_STORAGE_UNAVAILABLE, "failed to persist undeployment", is_head, req.keep_alive);
            return;
        }
        var out: u8[>..] = [];
        out.append("{\"ok\":true,\"worker\":");
        json::format_string(out, norm[..]);
        out.push('}');
        send_json(cidx, 200, out[..], is_head, req.keep_alive);
        return;
    }
    if m == "POST" && path == "/v1/admin/rollback" {
        var doc: json::Node[>..] = [];
        var dec: u8[>..] = [];
        let root, err = json::parse(req.body[..], doc, dec);
        if err.len > 0 || !root { send_error(cidx, ERR_BAD_REQUEST, "invalid JSON", is_head, req.keep_alive); return; }
        let wn = json::member(root, "worker");
        let dn = json::member(root, "deployment_id");
        guard wn else { send_error(cidx, ERR_BAD_REQUEST, "missing worker", is_head, req.keep_alive); return; }
        guard dn else { send_error(cidx, ERR_BAD_REQUEST, "missing deployment_id", is_head, req.keep_alive); return; }
        let rw, okw = json::as_string(wn);
        let did, okd = json::as_string(dn);
        var norm: u8[>..] = [];
        if !okw || !okd || !validate_worker_name(rw, norm) || ascii_trim(did).len == 0 {
            send_error(cidx, ERR_BAD_REQUEST, "invalid rollback request", is_head, req.keep_alive);
            return;
        }
        var rerr: u8[>..] = [];
        let rc = rt_rollback(norm[..], did, rerr);
        if rc != ERR_OK { send_error(cidx, rc, rerr[..], is_head, req.keep_alive); return; }
        var out: u8[>..] = [];
        out.append("{\"ok\":true,\"worker\":");
        json::format_string(out, norm[..]);
        out.append(",\"deployment_id\":");
        json::format_string(out, did);
        out.push('}');
        send_json(cidx, 200, out[..], is_head, req.keep_alive);
        return;
    }
    if m == "POST" && path == "/v1/admin/tokens" {
        handle_mint_token(cidx, req, is_head);
        return;
    }
    if m == "GET" && path == "/v1/admin/tokens" {
        var out: u8[>..] = [];
        if !ctrl_list_tokens_json(g_storage, out) {
            send_error(cidx, ERR_STORAGE_UNAVAILABLE, "failed to list tokens", is_head, req.keep_alive);
            return;
        }
        send_json(cidx, 200, out[..], is_head, req.keep_alive);
        return;
    }
    if ascii_starts_with(path, "/v1/admin/tokens/") {
        let tid = path[17..];
        if tid.len > 0 && find_byte(tid, '/', 0) < 0 {
            if m == "GET" {
                var out: u8[>..] = [];
                let rc = ctrl_get_token_json(g_storage, tid, out);
                if rc < 0 { send_error(cidx, ERR_STORAGE_UNAVAILABLE, "storage error", is_head, req.keep_alive); return; }
                if rc == 0 { send_error(cidx, ERR_NOT_FOUND, "token not found", is_head, req.keep_alive); return; }
                send_json(cidx, 200, out[..], is_head, req.keep_alive);
                return;
            }
            if m == "DELETE" {
                let n = ctrl_delete_token(g_storage, tid);
                if n <= 0 { send_error(cidx, ERR_NOT_FOUND, "token not found", is_head, req.keep_alive); return; }
                var out: u8[>..] = [];
                out.append("{\"ok\":true,\"id\":");
                json::format_string(out, tid);
                out.push('}');
                send_json(cidx, 200, out[..], is_head, req.keep_alive);
                return;
            }
        }
    }
    if ascii_starts_with(path, "/v1/invoke/") {
        let rest = path[11..];
        let slash = find_byte(rest, '/', 0);
        var raw_worker = rest;
        var wpath: u8[>..] = [];
        if slash >= 0 {
            raw_worker = rest[..slash];
            wpath.append(rest[slash..]);
        } else {
            wpath.push('/');
        }
        var norm_w: u8[>..] = [];
        if !validate_worker_name(raw_worker, norm_w) {
            send_error(cidx, ERR_BAD_REQUEST, "invalid worker name", is_head, req.keep_alive);
            return;
        }
        let widx = rt_find_worker(norm_w[..]);
        if widx < 0 {
            send_error(cidx, ERR_NOT_FOUND, "worker not found", is_head, req.keep_alive);
            return;
        }
        var full_url: u8[>..] = [];
        full_url.append("http://");
        full_url.append(norm_w[..]);
        full_url.push('.');
        full_url.append(g_srv.public_base_domain[..]);
        full_url.append(wpath[..]);
        if req.query.len > 0 { full_url.push('?'); full_url.append(req.query[..]); }
        execute_worker_http(cidx, widx, full_url[..], req, wpath[..], false);
        return;
    }

    send_error(cidx, ERR_NOT_FOUND, "not found", is_head, req.keep_alive);
}

// --- Route public hostname request ---
fn extract_public_worker_from_host(host_raw: const u8[:], out_worker: u8[>..]&) -> bool {
    var host = ascii_trim(host_raw);
    if host.len == 0 { return false; }
    // Strip optional :port
    if host[0] != '[' {
        let col = find_byte(host, ':', 0);
        if col >= 0 { host = host[..col]; }
    }
    var lower_host: u8[>..] = [];
    append_ascii_lower(lower_host, host);
    var suffix: u8[>..] = [];
    suffix.push('.');
    append_ascii_lower(suffix, g_srv.public_base_domain[..]);
    if !ascii_ends_with(lower_host[..], suffix[..]) { return false; }
    let sub = lower_host[..lower_host.len - suffix.len];
    if sub.len == 0 || find_byte(sub, '.', 0) >= 0 { return false; }
    return validate_worker_name(sub, out_worker);
}

fn route_public(cidx: i64, req: const HttpRequest&, repeated: bool) {
    let m = req.method[..];
    let path = req.path[..];
    let is_head = m == "HEAD";

    if (m == "GET" || is_head) && path == "/healthz" {
        send_json(cidx, 200, "{\"ok\":true}", is_head, req.keep_alive);
        return;
    }
    if (m == "GET" || is_head) && path == "/readyz" {
        var body: u8[>..] = [];
        let ready = write_readiness_json(body);
        send_json(cidx, if ready { 200 } else { 503 }, body[..], is_head, req.keep_alive);
        return;
    }
    if g_srv.draining {
        send_error(cidx, ERR_OVERLOADED, "service is draining", is_head, req.keep_alive);
        return;
    }
    if m == "POST" && path == "/v1/deploy" {
        drain_fetches();
        handle_deploy_request(cidx, req, true, is_head);
        return;
    }
    if path == "/v1" || ascii_starts_with(path, "/v1/") {
        send_error(cidx, ERR_NOT_FOUND, "not found", is_head, req.keep_alive);
        return;
    }

    var host: u8[>..] = [];
    if !http_req_header(req, "host", host) || ascii_trim(host[..]).len == 0 {
        send_error(cidx, ERR_BAD_REQUEST, "missing Host header", is_head, req.keep_alive);
        return;
    }
    var wname: u8[>..] = [];
    if !extract_public_worker_from_host(host[..], wname) {
        send_error(cidx, ERR_NOT_FOUND, "worker not found", is_head, req.keep_alive);
        return;
    }
    let widx = rt_find_worker(wname[..]);
    if widx < 0 || !g_rt.workers[widx].is_public {
        send_error(cidx, ERR_NOT_FOUND, "worker not found", is_head, req.keep_alive);
        return;
    }

    var full_url: u8[>..] = [];
    full_url.append(if g_srv.public_https { "https://" } else { "http://" });
    full_url.append(ascii_trim(host[..]));
    full_url.append(path);
    if req.query.len > 0 { full_url.push('?'); full_url.append(req.query[..]); }
    execute_worker_http(cidx, widx, full_url[..], req, path, repeated);
}

fn process_connection_input(cidx: i64, req: HttpRequest&) {
    if !g_pool.conns[cidx].active { return; }
    if g_pool.conns[cidx].mode == CONN_WS {
        pool_pump_ws_frames(g_pool, cidx);
        return;
    }
    loop {
        if !g_pool.conns[cidx].active || g_pool.conns[cidx].mode != CONN_HTTP
            || g_pool.conns[cidx].fetch_pending || g_pool.conns[cidx].close_after_write { break; }
        var repeated = false;
        if !g_srv.draining && g_pool.conns[cidx].role == ROLE_PUBLIC && memo_serve(cidx, repeated) { break; }
        let raw = pool_slot_slice(g_pool, g_pool.conns[cidx].in_slot);
        if raw.len == 0 { break; }
        let rc = http_parse_request(raw, g_srv.max_body_bytes, req, g_pool.conns[cidx].chunks);
        if rc == 0 { break; }
        if rc < 0 {
            send_error(cidx, ERR_BAD_REQUEST, "malformed HTTP request", false, false);
            g_pool.conns[cidx].close_after_write = true;
            pool_flush_write(g_pool, cidx);
            break;
        }
        if g_pool.conns[cidx].role == ROLE_PRIVATE {
            route_private(cidx, req);
        } else {
            route_public(cidx, req, repeated);
        }
        if !g_pool.conns[cidx].active || g_pool.conns[cidx].fetch_deferred { break; }
        pool_slot_consume(g_pool, g_pool.conns[cidx].in_slot, req.consumed);
        if g_pool.conns[cidx].mode == CONN_WS {
            pool_pump_ws_frames(g_pool, cidx);
            break;
        }
    }
    // A client may finish sending before we have answered its pipeline.
    // Only close once no complete request remains and the output drains.
    let conn = g_pool.conns[cidx];
    if conn.active && conn.mode == CONN_HTTP && conn.eof && !conn.fetch_deferred &&
        (!conn.fetch_pending || g_pool.slots[conn.in_slot].len == 0) {
        g_pool.conns[cidx].close_after_write = true;
        if !conn.fetch_pending { pool_flush_write(g_pool, cidx); }
    }
}

fn accept_all(listener: i64, role: i64) {
    loop {
        let ch = tcp::accept(listener);
        if ch <= 0 { break; }
        let _idx = pool_add_conn(g_pool, ch, role);
    }
}

// Keep idle workers on disk after their lane is needed or their idle time is
// over. Without a private directory they are closed instead.
fn script_pause_init() {
    var keep: i64 = 3600000;
    var text: u8[>..] = [];
    if env("DD_SCRIPTW_PAUSE_MS", text) {
        let n, valid = parse_i64_decimal(text[..]);
        if valid && n >= 0 && n <= 86400000 { keep = n; }
    }
    if g_srv.script_idle_ms > 0 && dd_guest_enabled() { script_pause_open(script_cache.artifact_dir[..],keep); }
}

fn main() {
    if scriptw_compiler_main() { return; }
    process::install_signals();
    if !parse_server_args() { return; }
    if !rt_init(g_srv.data_dir[..], false, false) {
        write_stderr("dd_server: failed to initialize storage/runtime\n");
        process::exit(1);
        return;
    }
    script_pause_init();
    rt_restore_from_storage();
    rt_expire_temporary_workers();
    init_fetches();

    g_srv.public_listener = tcp::listen(g_srv.bind_public[..]);
    if g_srv.public_listener < 0 {
        write_stderr("dd_server: failed to bind public listener on ");
        write_stderr(g_srv.bind_public[..]);
        write_stderr("\n");
        process::exit(1);
        return;
    }
    g_srv.private_listener = tcp::listen(g_srv.bind_private[..]);
    if g_srv.private_listener < 0 {
        write_stderr("dd_server: failed to bind private listener on ");
        write_stderr(g_srv.bind_private[..]);
        write_stderr("\n");
        process::exit(1);
        return;
    }

    var startup_msg: u8[>..] = [];
    startup_msg.append("dd_server (Goose): public=http://");
    startup_msg.append(g_srv.bind_public[..]);
    startup_msg.append(" private=http://");
    startup_msg.append(g_srv.bind_private[..]);
    startup_msg.push('\n');
    write_stderr(startup_msg[..]);

    var poll = tcp::PollSet {};
    // Parsing and dispatch are serial. A suspended fetch owns its input
    // before returning to this loop, so the parser can reuse its buffers.
    var req = HttpRequest {};
    var read_tmp: u8[>..] = [];
    read_tmp.resize(65536, 0);
    loop {
        if process::interrupted() { break; }
        // Retry buffered requests in order before admitting more socket input.
        if g_fetch.buffered.len > 0 && !fetch_full() {
            var n: i64 = 0;
            while n < g_fetch.buffered.len && !fetch_full() {
                let idx = g_fetch.buffered[n];
                n += 1;
                g_pool.conns[idx].fetch_deferred = false;
                process_connection_input(idx, req);
            }
            for i in n..g_fetch.buffered.len { g_fetch.buffered[i - n] = g_fetch.buffered[i]; }
            g_fetch.buffered.resize(g_fetch.buffered.len - n, 0);
            pump_fetches();
        }
        tcp::reset(poll);
        tcp::watch(poll, g_fetch.fd, false);
        tcp::watch(poll, g_srv.public_listener, false);
        tcp::watch(poll, g_srv.private_listener, false);
        pool_watch(g_pool, poll);
        watch_fetch_writes(poll);
        let poll_ms: i64 = if g_fetch.buffered.len > 0 && !fetch_full() { 0 } else { 250 };
        var wait_ms = fetch_wait_ms(poll_ms);
        if g_srv.drain_conn >= 0 {
            wait_ms = min(wait_ms, max(0, (g_srv.drain_deadline - clock_ns()) / 1000000));
        }
        let n = tcp::wait(poll, wait_ms);
        rt_expire_temporary_workers();
        if process::interrupted() { break; }
        if n < 0 { write_stderr("poll failed\n"); break; }
        for i in poll.handles.len {
            let flags = tcp::ready(poll, i);
            if flags == 0 { continue; }
            let h = poll.handles[i];
            if h == g_fetch.fd {
                let _fd = tcp::completion_fd();
                continue;
            }
            if h == g_srv.public_listener {
                accept_all(g_srv.public_listener, ROLE_PUBLIC);
                continue;
            }
            if h == g_srv.private_listener {
                accept_all(g_srv.private_listener, ROLE_PRIVATE);
                continue;
            }
            let cidx = pool_find_by_handle(g_pool, h);
            if cidx < 0 { continue; }
            // pump_fetches handles writable Scriptw streams on the next turn.
            if g_pool.conns[cidx].fetch_pending {
                if (flags & tcp::CLOSED) != 0 { cancel_disconnected_fetch(cidx); }
                continue;
            }
            if g_pool.pause_ws && g_pool.conns[cidx].mode == CONN_WS { continue; }
            if (flags & tcp::WRITE) != 0 {
                pool_flush_write(g_pool, cidx);
            }
            if !g_pool.conns[cidx].active { continue; }
            if (flags & (tcp::READ | tcp::CLOSED)) != 0 {
                // Level-triggered polling gives each socket one bounded turn.
                let input = g_pool.conns[cidx].in_slot;
                let remaining = g_srv.max_body_bytes + 65536 - g_pool.slots[input].len;
                if remaining <= 0 { pool_close_conn(g_pool, cidx); continue; }
                let r = tcp::read(h, read_tmp[..min(remaining, read_tmp.len)]);
                if r > 0 { pool_slot_append(g_pool, input, read_tmp[..r]); }
                let closed = r == 0 || r == -2;
                if closed { g_pool.conns[cidx].eof = true; }
                if closed || g_pool.slots[g_pool.conns[cidx].in_slot].len > 0 {
                    process_connection_input(cidx, req);
                }
                if closed && g_pool.conns[cidx].active && g_pool.conns[cidx].mode == CONN_WS {
                    pool_close_conn(g_pool, cidx);
                }
            }
        }
        pump_wakes();
        queue_script_wakes();
        if g_rt.ws_out.len > 0 { pool_flush_ws_actions(g_pool); }
        pump_fetches();
        pump_drain();
        if g_srv.shutting_down { break; }
    }

    // Graceful shutdown: checkpoint SQLite stores and close listeners.
    drain_fetches();
    stop_encodings();
    stop_transfers();
    var cp_out: u8[>..] = [];
    let _cp = storage_checkpoint_json(g_storage, cp_out);
    tcp::close(g_srv.public_listener);
    tcp::close(g_srv.private_listener);
    script_shutdown();
    storage_close(g_storage);
}
