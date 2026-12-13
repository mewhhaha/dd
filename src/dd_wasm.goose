// Both native Wasm workers and the modules emitted by Scriptw use the same
// validated wtime module pool. Stores, fuel and host replies are per request.
import std;
import os;
import json;
import base64;
import dd_common;
import wtime.types.error;
import wtime.types.features;
import wtime.types.types;
import wtime.runtime.store;
import wtime.runtime.exec;
import wtime.wasi.preview1;
import scriptw.codegen;

const URL_JS: const u8[:] = embed_file("dd_url.js");
const SCRIPTW_JS: const u8[:] = embed_file("dd_scriptw.js");
var g_wtime = wrt::Engine {};

fn wasm_compile(bytes: const u8[:], scriptw: bool, err: u8[>..]&) -> i64 {
    // Bound the decoded pool across hot reloads. Published workers keep
    // their compact binaries and revalidate lazily after eviction.
    if g_wtime.modules.len >= 16 || g_wtime.insns.len >= 500000 || g_wtime.bytes.len >= 16777216 {
        wrt::engine_clear(g_wtime);
        g_realm.module_id = -1;
        for i in g_rt.workers.len { g_rt.workers[i].module_id = -1; }
    }
    var cfg = wtype::config_untrusted_worker();
    cfg.features.stack_switching = scriptw;
    let init = wrt::engine_init(g_wtime, cfg);
    if !wtype::err_is_ok(init) { wtype::format_error(err, init); return -1; }
    let id, e = wrt::engine_compile_module(g_wtime, bytes);
    if !wtype::err_is_ok(e) { wtype::format_error(err, e); return -1; }
    return id;
}

fn scriptw_compile(source: const u8[:], bytes: u8[>..]&, err: u8[>..]&) -> i64 {
    var js: u8[>..] = [];
    js.append(URL_JS);
    js.append(SCRIPTW_JS);
    js.push('\n');
    let source_start = js.len;
    js.append(source);
    js.append("\n;if (!globalThis.__dd_handler || typeof globalThis.__dd_handler.fetch !== 'function') throw new TypeError('missing fetch handler');");
    if !sw::compile_dd_worker_js(js[..], source_start, bytes, err) { return -1; }
    return wasm_compile(bytes[..], true, err);
}

root struct WorkerHost {
    reply: u8[>..] = [],
    worker: i64 = -1,
}

const DD_LOG: u32 = 1;
const DD_NOW: u32 = 2;
const DD_BRIDGE: u32 = 3;
const DD_READ: u32 = 4;

fn wasm_link(s: wrt::Store&, scriptw: bool) {
    wrt::store_init(s, g_wtime);
    let i = wtype::vt_i32();
    let j = wtype::vt_i64();
    let none: wtype::ValType[>..] = [];
    let one: wtype::ValType[>..] = [i];
    let two: wtype::ValType[>..] = [i, i];
    if !scriptw {
        let wide: wtype::ValType[>..] = [j];
        let _ = wrt::store_add_host_func(s, "dd", "log", wrt::HOST_GOOSE, DD_LOG, two, none);
        let _ = wrt::store_add_host_func(s, "dd", "now_ms", wrt::HOST_GOOSE, DD_NOW, none, wide);
        let _ = wrt::store_add_host_func(s, "env", "log", wrt::HOST_GOOSE, DD_LOG, two, none);
        let _ = wrt::store_add_host_func(s, "env", "now_ms", wrt::HOST_GOOSE, DD_NOW, none, wide);
        return;
    }
    let args: wtype::ValType[>..] = [i, i, i, i, i, i, i, i, i];
    let fd: wtype::ValType[>..] = [i, i, i, i];
    let clk: wtype::ValType[>..] = [i, j, i];
    let wasi: const u8[:] = "wasi_snapshot_preview1";
    let _ = wrt::store_add_host_func(s, wasi, "fd_write", wrt::HOST_WASI, wwasi::WASI_FD_WRITE, fd, one);
    let _ = wrt::store_add_host_func(s, wasi, "clock_time_get", wrt::HOST_WASI, wwasi::WASI_CLOCK_TIME_GET, clk, one);
    let _ = wrt::store_add_host_func(s, wasi, "proc_exit", wrt::HOST_WASI, wwasi::WASI_PROC_EXIT, one, none);
    let _ = wrt::store_add_host_func(s, "dd", "bridge", wrt::HOST_GOOSE, DD_BRIDGE, args, one);
    let _ = wrt::store_add_host_func(s, "dd", "bridge_read", wrt::HOST_GOOSE, DD_READ, two, none);
    s.host_capture_stdio = true;
}

fn wasm_pop_bytes(s: wrt::Store&, mem: u32, out: u8[>..]&) -> wtype::Error {
    let n = wtype::val_as_u32(s.stack.pop());
    let p = wtype::val_as_u32(s.stack.pop());
    return wrt::mem_read_slice(s, mem, p, n, out);
}

fn wasm_dispatch(s: wrt::Store&, host: WorkerHost&, kind: u32, id: u32) -> wtype::Error {
    if kind == wrt::HOST_WASI { return wwasi::wasi_dispatch(s, kind, id); }
    if id == DD_NOW {
        s.stack.push(wtype::val_i64(time_ns() / 1000000));
        return wtype::err_ok();
    }
    if id == DD_LOG {
        let _ = s.stack.pop();
        let _ = s.stack.pop();
        return wtype::err_ok();
    }
    let mem, ok = wwasi::wasi_mem_addr(s);
    if !ok { return wtype::err_new(wtype::ErrorKind.Host, "Scriptw did not export memory"); }
    if id == DD_READ {
        let n = wtype::val_as_u32(s.stack.pop());
        let p = wtype::val_as_u32(s.stack.pop());
        if n != host.reply.len { return wtype::err_new(wtype::ErrorKind.Host, "invalid bridge reply size"); }
        return wrt::mem_write_slice(s, mem, p, host.reply[..]);
    }
    var unused: u8[>..] = [];
    var value: u8[>..] = [];
    var key: u8[>..] = [];
    var arg: u8[>..] = [];
    let e4 = wasm_pop_bytes(s, mem, unused);
    let e3 = wasm_pop_bytes(s, mem, value);
    let e2 = wasm_pop_bytes(s, mem, key);
    let e1 = wasm_pop_bytes(s, mem, arg);
    let op = wtype::val_as_i32(s.stack.pop());
    if !wtype::err_is_ok(e4) { return e4; }
    if !wtype::err_is_ok(e3) { return e3; }
    if !wtype::err_is_ok(e2) { return e2; }
    if !wtype::err_is_ok(e1) { return e1; }
    host.reply.clear();
    var rc: i32 = 0;
    if op == 0 {
        base64::encode(host.reply, arg[..]);
    } else if op == 4 {
        if !base64::decode(host.reply, arg[..]) { rc = -2; }
    } else {
        rc = rt_scriptw_kv(host.worker, op, arg[..], key[..], value[..], host.reply);
    }
    if rc == 0 { rc = host.reply.len as! i32; }
    s.stack.push(wtype::val_i32(rc));
    return wtype::err_ok();
}

fn wasm_start(s: wrt::Store&, host: WorkerHost&, mod_id: i64, scriptw: bool) -> i64, wtype::Error {
    wasm_link(s, scriptw);
    return wrt::instantiate_module_with_host(g_wtime, s, mod_id) { k, id => wasm_dispatch(s, host, k, id) };
}

fn wasm_check_export(s: const wrt::Store&, inst: i64, name: const u8[:], params: i64, result: wtype::ValKind) -> bool {
    let ex, found = wrt::store_instance_export(s, inst, name);
    if !found || ex.kind != wtype::ExternalKind.Func { return false; }
    let f = s.funcs[ex.addr];
    if f.is_host { return false; }
    let sig = wrt::eng_subtype(g_wtime, f.mod_id, f.type_idx);
    if sig.len1 != params || sig.len2 != 1 { return false; }
    for i in params {
        if g_wtime.val_types[sig.start1 + i].kind != wtype::ValKind.I32 { return false; }
    }
    return g_wtime.val_types[sig.start2].kind == result;
}

fn wasm_check_worker(id: i64, err: u8[>..]&) -> bool {
    var s = wrt::Store {};
    var host = WorkerHost {};
    let inst, e = wasm_start(s, host, id, false);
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

fn wasm_invoke(s: wrt::Store&, host: WorkerHost&, inst: i64, name: const u8[:], args: const wtype::Value[:], result: wtype::ValKind, err: u8[>..]&) -> u64 {
    let ex, found = wrt::store_instance_export(s, inst, name);
    if !found || ex.kind != wtype::ExternalKind.Func {
        format(err, "missing Wasm function ", name);
        return 0;
    }
    let r = wrt::invoke_func_with_host(g_wtime, s, ex.addr, args) { k, id => wasm_dispatch(s, host, k, id) };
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

fn wasm_copy_in(s: wrt::Store&, host: WorkerHost&, inst: i64, mem: u32, data: const u8[:], err: u8[>..]&) -> u32 {
    if data.len == 0 { return 0; }
    let _, alloc = wrt::store_instance_export(s, inst, "dd_alloc");
    var ptr: u32 = 0;
    if alloc {
        let args: wtype::Value[>..] = [wtype::val_u32(data.len as! u32)];
        ptr = wasm_invoke(s, host, inst, "dd_alloc", args, wtype::ValKind.I32, err) as! u32;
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

fn scriptw_global(s: wrt::Store&, host: WorkerHost&, inst: i64, mem: u32, name: const u8[:], out: u8[>..]&, err: u8[>..]&) -> bool {
    let ptr = wasm_copy_in(s, host, inst, mem, name, err);
    if err.len > 0 { return false; }
    let args: wtype::Value[>..] = [wtype::val_u32(ptr), wtype::val_u32(name.len as! u32)];
    let packed = wasm_invoke(s, host, inst, "dd_get_global_str", args, wtype::ValKind.I64, err);
    return wasm_copy_out(s, mem, packed, out, err);
}

// Scriptw stores its JS heap in one linear memory and its allocator and
// realm pointers in Wasm globals. Reuse an immutable image for consecutive
// requests to the same module. Never cache request writes or continuations.
root struct ScriptwImage {
    module_id: i64 = -1,
    pages: u64 = 0,
    addresses: u64[>..] = [],
    bytes: u8[>..] = [],
    globals: wrt::GlobalInst[>..] = [],
}

var g_realm = ScriptwImage {};

fn scriptw_snapshot(s: const wrt::Store&, id: i64) {
    if s.conts.len > 0 || s.mem_chunks.len > 4194304 { return; }
    g_realm.addresses.clear();
    g_realm.bytes.clear();
    g_realm.globals.clear();
    g_realm.pages = s.mems[0].cur_pages;
    for i in s.mem_keys.len {
        if s.mem_used[i] == 0 { continue; }
        g_realm.addresses.push(s.mem_keys[i]);
        let start = s.mem_vals[i];
        g_realm.bytes.append(s.mem_chunks[start..start + wrt::MEM_CHUNK_SIZE]);
    }
    for g in s.globals { g_realm.globals.push(g); }
    g_realm.module_id = id;
}

fn scriptw_restore(s: wrt::Store&) -> bool {
    let _, ok = wrt::mem_grow(s, 0, g_realm.pages - s.mems[0].cur_pages);
    if !ok { return false; }
    for i in g_realm.addresses.len {
        let start = i * wrt::MEM_CHUNK_SIZE;
        let dst = wrt::mem_ensure_chunk(s, 0, g_realm.addresses[i]);
        for j in wrt::MEM_CHUNK_SIZE { s.mem_chunks[dst + j] = g_realm.bytes[start + j]; }
    }
    for i in s.globals.len { s.globals[i] = g_realm.globals[i]; }
    return true;
}

fn scriptw_run(mod_id: i64, worker: i64, request: const u8[:], out: u8[>..]&, err: u8[>..]&) -> bool {
    var s = wrt::Store {};
    var host = WorkerHost {};
    host.worker = worker;
    let inst, e = wasm_start(s, host, mod_id, true);
    if !wtype::err_is_ok(e) { wtype::format_error(err, e); return false; }
    let mem = wrt::store_inst_mem(s, inst, 0);
    let none: wtype::Value[>..] = [];
    var init: u64 = 0;
    if mod_id != g_realm.module_id || !scriptw_restore(s) {
        host.worker = -1;
        init = wasm_invoke(s, host, inst, "dd_init", none, wtype::ValKind.I32, err);
        if err.len > 0 { return false; }
        if init == 0 { scriptw_snapshot(s, mod_id); }
        host.worker = worker;
    }
    if init == 0 && worker >= 0 {
        let name: const u8[:] = "__dd_fetch";
        let p = wasm_copy_in(s, host, inst, mem, name, err);
        if err.len > 0 { return false; }
        let q = wasm_copy_in(s, host, inst, mem, request, err);
        if err.len > 0 { return false; }
        let args: wtype::Value[>..] = [wtype::val_u32(p), wtype::val_u32(name.len as! u32), wtype::val_u32(q), wtype::val_u32(request.len as! u32)];
        let _ = wasm_invoke(s, host, inst, "dd_call", args, wtype::ValKind.I32, err);
        if err.len > 0 { return false; }
    }
    if worker >= 0 {
        if s.host_stdout.len > 0 { rt_record_console("log", s.host_stdout[..]); }
        if s.host_stderr.len > 0 { rt_record_console("error", s.host_stderr[..]); }
    }
    var msg: u8[>..] = [];
    if !scriptw_global(s, host, inst, mem, "__dd_last_error", msg, err) { return false; }
    if msg.len > 0 { err.append(msg[..]); return false; }
    if init != 0 { err.append("Scriptw worker initialization failed"); return false; }
    if worker < 0 { return true; }
    if !scriptw_global(s, host, inst, mem, "__dd_last_result", out, err) { return false; }
    if out.len == 0 { err.append("Scriptw fetch did not settle"); return false; }
    return true;
}
