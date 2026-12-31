// Validate both worker formats in Goose. Only the interpreter needs to keep
// decoded instructions across requests.
import std;
import dictionary;
import dd_common;
import platform.tcp;
import dd_http;
import os;
import wtime.types.error;
import wtime.types.features;
import wtime.types.types;
import wtime.decode.module;
import wtime.decode.decoder;
import wtime.validate.validator;
import wtime.runtime.engine;
import wtime.runtime.store;
import wtime.runtime.exec;
import scriptw.host;
import dd_artifact;

var g_pool_wasm = wdec::Module {};
var g_wtime = wrt::Engine { pool: g_pool_wasm, .. };

// Only called between invocations. Reuse storage, but give the next pool
// a fresh identity so stale worker handles can never alias a new module.
fn wasm_reset_pool(eng: wrt::Engine&) {
    eng.module_pool_id = 0;
    eng.modules.clear();
    eng.hint_offsets.clear();
    eng.lowered.clear();
    eng.controls.clear();
    eng.plans.clear();
    eng.function_plans.clear();
    eng.label_plans.clear();
    eng.engine_id = 0;
    eng.canonical_ids.clear();
    eng.canonical_parents.clear();
    eng.canonical_groups.clear();
    eng.canonical_keys.clear();
    eng.canonical_buckets.clear();
    eng.canonical_bytes = 0;
    eng.block_costs.clear();
    eng.fast_loops.clear();
    eng.fast_code.clear();
    eng.fast_consts.clear();
    eng.fast_body_order.clear();
    eng.fast_fns.clear();
    eng.pool.bytes.clear();
    eng.pool.customs.clear();
    eng.pool.subtypes.clear();
    eng.pool.type_groups.clear();
    eng.pool.val_types.clear();
    eng.pool.fields.clear();
    eng.pool.imports.clear();
    eng.pool.functions.clear();
    eng.pool.tables.clear();
    eng.pool.memories.clear();
    eng.pool.globals.clear();
    eng.pool.exports.clear();
    eng.pool.elements.clear();
    eng.pool.elem_exprs.clear();
    eng.pool.data.clear();
    eng.pool.bodies.clear();
    eng.pool.tags.clear();
    eng.pool.insns.clear();
    eng.pool.insn_offsets.clear();
    eng.pool.u32_pool.clear();
    eng.pool.catches.clear();
    eng.pool.resume_handlers.clear();
    eng.pool.local_types.clear();
    eng.pool.root_maps.clear();
    eng.pool.root_words.clear();
}

fn wasm_compile(bytes: const u8[:], err: u8[>..]&) -> wrt::ModuleHandle {
    // Bound the decoded pool across hot reloads. Published workers keep
    // their compact binaries and revalidate lazily after eviction.
    if g_wtime.modules.len >= 16 || g_wtime.pool.insns.len >= 500000 || g_wtime.pool.bytes.len >= 16777216 {
        wasm_reset_pool(g_wtime);
    }
    var cfg = wtype::config_untrusted_worker();
    cfg.features.stack_switching = false;
    let init = wrt::engine_init(g_wtime, cfg);
    if !wtype::err_is_ok(init) { wtype::format_error(err, init); return wrt::ModuleHandle {}; }
    let id, e = wrt::engine_compile_module(g_wtime, bytes);
    if !wtype::err_is_ok(e) { wtype::format_error(err, e); return wrt::ModuleHandle {}; }
    return id;
}

const DD_LOG: u32 = 1;
const DD_NOW: u32 = 2;

fn wasm_start(s: wrt::Store&, mod_id: wrt::ModuleHandle) -> i64, wtype::Error {
    wrt::store_init(s, g_wtime);
    let i = wtype::vt_i32();
    let none: wtype::ValType[>..] = [];
    let two: wtype::ValType[>..] = [i, i];
    let wide: wtype::ValType[>..] = [wtype::vt_i64()];
    for i in 2 {
        let ns = if i == 0 { "dd" } else { "env" };
        let log = wrt::store_add_host_func(g_wtime, s, ns, "log", wrt::HOST_GOOSE, DD_LOG, two, none);
        if !wtype::err_is_ok(log) { return -1, log; }
        let now = wrt::store_add_host_func(g_wtime, s, ns, "now_ms", wrt::HOST_GOOSE, DD_NOW, none, wide);
        if !wtype::err_is_ok(now) { return -1, now; }
    }
    return wrt::instantiate_module_with_host(g_wtime, s, mod_id) { k, id => wasm_dispatch(s, id) };
}

fn wasm_dispatch(s: wrt::Store&, id: u32) -> wtype::Error {
    if id == DD_NOW {
        s.stack.push(wtype::val_i64(time_ns() / 1000000));
    } else if id == DD_LOG {
        let _ = s.stack.pop();
        let _ = s.stack.pop();
    } else {
        return wtype::err_new(wtype::ErrorKind.Host, "unknown worker import");
    }
    return wtype::err_ok();
}

fn wasm_check_export(s: const wrt::Store&, inst: i64, name: const u8[:], params: i64, result: wtype::ValKind) -> bool {
    let ex, found = wrt::store_instance_export(s, inst, name);
    if !found || ex.kind != wtype::ExternalKind.Func { return false; }
    let f = s.funcs[ex.addr];
    if f.is_host { return false; }
    let sig = wrt::eng_subtype(g_wtime, f.mod_id, f.type_idx);
    if sig.len1 != params || sig.len2 != 1 { return false; }
    for i in params {
        if g_wtime.pool.val_types[sig.start1 + i].kind != wtype::ValKind.I32 { return false; }
    }
    return g_wtime.pool.val_types[sig.start2].kind == result;
}

fn wasm_check_worker(id: wrt::ModuleHandle, err: u8[>..]&) -> bool {
    var s = wrt::Store {};
    let inst, e = wasm_start(s, id);
    if !wtype::err_is_ok(e) { wtype::format_error(err, e); return false; }
    let mem, found = wrt::store_instance_export(s, inst, "memory");
    let _, alloc = wrt::store_instance_export(s, inst, "dd_alloc");
    let _, fetch = wrt::store_instance_export(s, inst, "dd_fetch");
    let handler: const u8[:] = if fetch { "dd_fetch" } else { "dd_handle" };
    if !found || mem.kind != wtype::ExternalKind.Memory
        || (alloc && !wasm_check_export(s, inst, "dd_alloc", 1, wtype::ValKind.I32))
        || !wasm_check_export(s, inst, handler, 2, wtype::ValKind.I64) {
        err.append("invalid Wasm worker ABI: expected memory and dd_fetch or dd_handle (i32, i32) -> i64");
        return false;
    }
    return true;
}

fn wasm_invoke(s: wrt::Store&, inst: i64, name: const u8[:], args: const wtype::Value[:], result: wtype::ValKind, err: u8[>..]&) -> u64 {
    let ex, found = wrt::store_instance_export(s, inst, name);
    if !found || ex.kind != wtype::ExternalKind.Func {
        format(err, "missing Wasm function ", name);
        return 0;
    }
    let r = wrt::invoke_func_with_host(g_wtime, s, ex.addr, args) { k, id => wasm_dispatch(s, id) };
    if r.kind != wrt::OutcomeKind.Returned {
        format(err, name, " failed: ");
        wtype::format_error(err, r.err);
        return 0;
    }
    if r.results_len != 1 || s.last_results[r.results_start].kind != result {
        format(err, "invalid return type for ", name);
        return 0;
    }
    return s.last_results[r.results_start].lo;
}

fn wasm_copy_in(s: wrt::Store&, inst: i64, mem: u32, data: const u8[:], err: u8[>..]&) -> u32 {
    if data.len == 0 { return 0; }
    let _, alloc = wrt::store_instance_export(s, inst, "dd_alloc");
    var ptr: u32 = 0;
    if alloc {
        let args: wtype::Value[>..] = [wtype::val_u32(data.len as! u32)];
        ptr = wasm_invoke(s, inst, "dd_alloc", args, wtype::ValKind.I32, err) as! u32;
        if err.len > 0 { return 0; }
    }
    let e = wrt::mem_write_slice(s, mem, ptr, data);
    if !wtype::err_is_ok(e) { wtype::format_error(err, e); }
    return ptr;
}

fn wasm_copy_out(s: const wrt::Store&, mem: u32, packed: u64, out: u8[>..]&, err: u8[>..]&) -> bool {
    if err.len > 0 { return false; }
    let e = wrt::mem_read_slice(s, mem, packed as! u32, packed >> 32, out);
    if !wtype::err_is_ok(e) { wtype::format_error(err, e); return false; }
    return true;
}

// A module evicted from the bounded host cache can be restored from disk.
fn scriptw_rebuild(worker: i64, err: u8[>..]&) -> bool {
    let w = g_rt.workers[worker];
    return scriptw_prepare(w.scriptw_id, g_rt.str_buf[w.code_off..w.code_off + w.code_len],
        g_rt.str_buf[w.bindings_off..w.bindings_off + w.bindings_len],
        g_rt.str_buf[w.modules_off..w.modules_off + w.modules_len], err);
}

// In development the synchronous driver owns the socket while a worker
// runs. Pull one upload chunk per suspension, retaining any pipelined bytes.
fn dev_read_chunk(out: u8[>..]&) -> bool {
    if !g_rt.dev_upload { return true; }
    var poll = tcp::PollSet {};
    tcp::watch(poll, g_rt.dev_socket, false);
    var buf: u8[16384] = [0; 16384];
    loop {
        var used: i64 = 0;
        let prefix: i64 = if g_rt.dev_received > 0 { 2 } else { 0 };
        var rc: i64 = 0;
        if g_rt.dev_input.len >= prefix {
            if prefix > 0 && g_rt.dev_input[..2] != "\r\n" { return false; }
            rc = http_decode_chunk_step(g_rt.dev_input[prefix..], out, used);
            used += prefix;
        }
        if rc < 0 { return false; }
        if rc > 0 {
            g_rt.dev_received += out.len;
            if g_rt.dev_received > 67108864 { return false; }
            let left = g_rt.dev_input.len - used;
            for i in left { g_rt.dev_input[i] = g_rt.dev_input[used + i]; }
            g_rt.dev_input.resize(left, 0);
            if rc == 2 { g_rt.dev_upload = false; }
            return true;
        }
        if g_rt.dev_input.len > 67109888 || tcp::wait(poll, 30000) <= 0 { return false; }
        let n = tcp::read(g_rt.dev_socket, buf[..]);
        if n <= 0 { return false; }
        g_rt.dev_input.append(buf[..n]);
    }
    return false;
}

fn dev_send_chunk(op: i64, data: const u8[:]) -> bool {
    var wire: u8[>..] = [];
    if op == SCRIPTW_STREAM_START {
        var status: i64 = 0;
        var headers: u8[>..] = [];
        if scriptw_response_headers(data, status, headers, false) != data.len { return false; }
        http_write_chunked_head(status, headers[..], g_rt.dev_keep, wire);
        g_rt.dev_streaming = true;
    } else if data.len > 0 { http_write_chunk(data, wire); }
    var sent: i64 = 0;
    while sent < wire.len {
        let n = tcp::write(g_rt.dev_socket, wire[sent..]);
        if n < 0 { return false; }
        if n == 0 {
            var poll = tcp::PollSet {};
            tcp::watch_write(poll, g_rt.dev_socket);
            if tcp::wait(poll, 30000) <= 0 { return false; }
        }
        sent += n;
    }
    return true;
}

// The guest suspends for host operations. Keep binding authorization and
// storage in Goose, and never retry a request after it may have written KV.
fn no_service(idx: i64, binding: const u8[:], input: const u8[:], out: u8[>..]&) -> bool {
    return false;
}

fn scriptw_run<Service>(lane: i64, module_key: i64, worker: i64, request: const u8[:], out: u8[>..]&, err: u8[>..]&) -> bool {
    var arg: u8[>..] = [];
    var key: u8[>..] = [];
    var value: u8[>..] = [];
    let idle: bool[STATE_SHARDS] = [false; STATE_SHARDS];
    var reply: u8[>..] = [];
    let warm = worker >= 0;
    var delay_ms: i64 = 0;
    var streamed: u8[>..] = [];
    var op = dd_scriptw_step(lane, module_key, request, 0, warm, arg, key, value);
    if op == SCRIPTW_COLD && worker >= 0 {
        if !scriptw_rebuild(worker, err) { return false; }
        op = dd_scriptw_step(lane, module_key, request, 0, warm, arg, key, value);
    }
    var expected: i64 = -1;
    var read_only = false;
    var lease: u8[>..] = [];
    while op >= 0 {
        reply.clear();
        var rc: i32 = -3;
        if op == 0 && worker >= 0 && arg.len == 4 {
            let delay: i64 = get_u32_le(arg[..], 0);
            delay_ms += delay;
            if delay_ms <= 30000 { sleep_ms(delay); rc = 0; }
        } else if op == 16 && lane != SYNC_LANE && g_rt.dev_socket >= 0 {
            if dev_read_chunk(reply) { rc = 0; }
        } else if (op == SCRIPTW_STREAM_START || op == SCRIPTW_STREAM_CHUNK) && lane != SYNC_LANE && g_rt.dev_socket >= 0 {
            if dev_send_chunk(op, arg[..]) { rc = 0; }
        } else if op == SCRIPTW_STREAM_START && worker >= 0 {
            rc = 0;
        } else if op == SCRIPTW_STREAM_CHUNK && worker >= 0 && streamed.len + arg.len <= 67108864 {
            streamed.append(arg[..]);
            rc = 0;
        } else if op >= 9 && worker >= 0 && expected < 0 {
            if op == 15 && Service(worker, arg[..], key[..], reply) { rc = 0; }
            else if rt_web_call(worker, op, arg[..], key[..], value[..], reply, idle) { rc = 0; }
        } else if op == 4 && rt_scriptw_bound(worker, arg[..], true) {
            let w = g_rt.workers[worker];
            var id: u8[>..] = [];
            put_bytes_u32(id, arg[..]);
            id.append(key[..]);
            if expected < 0 { read_only = value.len > 0 && (value[0] == 'r' || value[0] == 'p'); }
            // Nothing runs next to this driver, so a commit cannot go on alone.
            if value.len > 0 && value[0] == 'd' { value[0] = 'c'; }
            if value.len > 0 && !(read_only && value[0] == 'c') &&
                (expected < 0 || id[..] == lease[..]) && memory_step(g_storage,
                g_rt.str_buf[w.name_off..w.name_off + w.name_len], arg[..], key[..], value[..], expected, reply) {
                if value[0] == 'b' || value[0] == 'u' || value[0] == 'c' {
                    scriptw_memory_reply(g_rt.str_buf[w.name_off..w.name_off + w.name_len], arg[..], key[..],
                        expected, reply, g_rt.ws_pending_conn >= 0);
                }
                rc = 0;
                lease.clear();
                if expected >= 0 { lease.append(id[..]); }
            }
        } else if op >= 1 && op <= 3 {
            rc = rt_scriptw_kv(worker, op as! i32, arg[..], key[..], value[..], reply);
        }
        arg.clear();
        key.clear();
        value.clear();
        op = dd_scriptw_step(lane, 0, reply[..], rc, warm, arg, key, value);
    }
    if worker >= 0 {
        if key.len > 0 { rt_record_console("log", key[..]); }
        if value.len > 0 { rt_record_console("error", value[..]); }
    }
    if op != -2 { err.append(arg[..]); return false; }
    out.append(arg[..]);
    out.append(streamed[..]);
    return true;
}
