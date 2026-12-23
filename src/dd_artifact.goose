// Deploy, restart and eviction share one path. Only the disposable
// compiler process builds Scriptw IR and validates the generated Wasm.
import std;
import os;
import dd_common;
import dd_crypto;
import platform.crypto;
import guest.abi;
import scriptw.host;
import scriptw.compiler;
import scriptw.model;
import wtime.types.error;
import wtime.types.features;
import wtime.decode.module;
import wtime.runtime.engine;

const READABLE_JS: const u8[:] = embed_file("dd_readable.js");
const PLATFORM_JS: const u8[:] = embed_file("dd_platform.js");
const STRUCTURED_JS: const u8[:] = embed_file("dd_structured.js");
const MEMORY_JS: const u8[:] = embed_file("dd_scriptw_memory.js");
const URL_JS: const u8[:] = embed_file("dd_url.js");

const ARTIFACT_LIMIT: i64 = 128 << 20;
// Request layout: build ID (64 hex bytes), native flag, length-prefixed bindings and private modules, then source.
const COMPILER_HEADER: i64 = 64 + 1 + 4 + 4;
// Artifact layout: request SHA-256, Wasm length, bridge tag, Wasm, native
// image (optional) and a final SHA-256 over all preceding bytes.
const ARTIFACT_HEADER: i64 = 32 + 4 + 8;
// A worker whose startup is deterministic is stored parked instead: the
// page-aligned image from guest/park.goose with the request SHA-256 at this
// offset, followed by the same trailing digest.
const PARK_ID: i64 = 512;
const PARK_MAGIC: const u8[:] = "DDPARK01";
extern fn dd_artifact_id(dst: u8[:]) = "dd_artifact_id";
extern fn dd_artifact_private(path: const u8[:], directory: i64) -> bool = "dd_artifact_private";
extern fn dd_guest_resumes() -> i64 = "dd_guest_resumes";
extern fn dd_guest_cached(path: const u8[:], id: const u8[:], limit: i64, wasm_limit: i64, bridge: u8[:]) -> i64 = "dd_guest_cached";
extern fn dd_park_memory(file: const u8[:], id: const u8[:], bridge: u8[:]) -> i64 = "dd_park_memory";
extern fn dd_compile_worker(request: const u8[:]) -> i64 = "dd_compile_worker";
extern fn dd_compile_size(fd: i64) -> i64 = "dd_compile_size";
extern fn dd_compile_finish(fd: i64, dst: u8[:]) -> bool = "dd_compile_finish";

fn scriptw_artifact_dir(dir: const u8[:]) {
    var path: u8[>..] = [];
    if dir.len > 0 { path.append(dir); path.push('/'); }
    path.append("scriptw-artifacts");
    if dd_artifact_private(path[..],1) {
        script_cache.artifact_dir.append(path[..]);
        script_cache.artifact_dir.push('/');
    } else {
        write_stderr("dd: Scriptw artifact directory unavailable or not private, disabling disk cache\n");
    }
}

fn scriptw_emit(source: const u8[:], bindings: const u8[:], modules: const u8[:], use_native: bool,
                out: u8[>..]&, err: u8[>..]&) -> bool {
    var bytes: u8[>..] = [];
    var model = sw::Model {};
    sw::model_init(model);
    // Binding names are compiler data. They never enter the JS source.
    var pos: i64 = 0;
    var memory = false;
    while pos < bindings.len {
        if bindings.len - pos < 5 { return false; }
        model.dd_kind.push(bindings[pos]);
        if bindings[pos] == 1 { memory = true; }
        pos += 1;
        let n: i64 = get_u32_le(bindings, pos);
        pos += 4;
        if n > bindings.len - pos { return false; }
        let name = sw::model_intern(model, bindings[pos..pos + n]);
        model.dd_bindings.push(name);
        pos += n;
    }
    model.src.append(URL_JS);
    model.src.append(embed_file("dd_scriptw_timers.js"));
    model.src.append(READABLE_JS);
    model.src.append(PLATFORM_JS);
    model.src.append(embed_file("dd_scriptw_body.js"));
    model.src.append(STRUCTURED_JS);
    model.src.append(embed_file("dd_scriptw_platform.js"));
    if memory {
        model.src.append(MEMORY_JS);
    }
    model.src.push('\n');
    model.source_start = model.src.len;
    if !sw::compile_dd_worker_js(model, source, modules, bytes, err) { return false; }
    if bytes.len > SCRIPT_CODE_LIMIT { err.append("Scriptw module too large"); return false; }
    var pool = wdec::Module {};
    var eng = wrt::Engine { pool: pool, .. };
    let cfg = scriptw_config();
    let _init = wrt::engine_init(eng,cfg);
    let module, e = wrt::engine_compile_module(eng,bytes);
    if !wtype::err_is_ok(e) { wtype::format_error(err,e); return false; }

    var native: i64 = 0;
    var tag: u64 = 0;
    if use_native && !eng.modules[0].has_start &&
        eng.modules[0].memories_len == 1 && eng.modules[0].imported_tags == 0 {
        for ex in eng.pool.exports {
            if ex.kind == wtype::ExternalKind.Tag && wdec::mod_slice(eng.pool,ex.name) == "dd_bridge" {
                tag = ex.index;
                native = dd_guest_open(0,tag,bytes,0,0);
                break;
            }
        }
    }
    if native != 0 {
        let size = dd_guest_step(native,guest::PARK,cfg.limits.fuel,cfg.limits.max_memory_pages,[]);
        if size > 0 && size <= ARTIFACT_LIMIT - 32 {
            var id: u8[32] = [0;32];
            for i in 32 { id[i] = out[1+i]; }
            out.resize(1 + size,0);
            if dd_guest_read(native,guest::PARK_IMAGE,0,out[1..]) == 0 {
                for i in 32 { out[1+PARK_ID+i] = id[i]; }
                dd_guest_close(native);
                return true;
            }
            out.resize(1,0);
            out.append(id);
        }
    }
    put_u32_le(out,bytes.len as! u32);
    put_i64_le(out,tag as i64);
    out.append(bytes[..]);
    if native != 0 {
        let size = dd_guest_step(native,guest::COPY_IMAGE,0,0,[]);
        let start = out.len;
        if size > 0 && size <= ARTIFACT_LIMIT - start - 32 {
            out.resize(start + size,0);
            if dd_guest_read(native,guest::COPY_IMAGE,0,out[start..]) != 0 { out.resize(start,0); }
        }
        dd_guest_close(native);
    }
    return true;
}

// stdin carries the build fingerprint, execution mode, length-prefixed
// binding layout and JS. stdout carries a status byte and artifact or error.
fn scriptw_compiler_main() -> bool {
    if arg_count() != 2 { return false; }
    var command: u8[>..] = [];
    arg(1,command);
    if command[..] != "--compile-scriptw" { return false; }
    var request: u8[>..] = [];
    read_stdin(request);
    if request.len < COMPILER_HEADER { return true; }
    let n: i64 = get_u32_le(request[..],65);
    if n > request.len - COMPILER_HEADER { return true; }
    let start = COMPILER_HEADER + n;
    let size: i64 = get_u32_le(request[..],start-4);
    if size > request.len - start { return true; }
    var out: u8[>..] = [1];
    out.resize(33,0);
    if !webcrypto::digest(2,request[..],out[1..]) { return true; }
    var err: u8[>..] = [];
    if !scriptw_emit(request[start+size..],request[COMPILER_HEADER-4..start-4],request[start..start+size],request[64] != 0,out,err) {
        out.clear();
        out.push(0);
        out.append(err[..]);
    } else {
        var checksum: u8[32] = [0;32];
        if !webcrypto::digest(2,out[1..],checksum) { return true; }
        out.append(checksum);
    }
    write_stdout(out[..]);
    flush_stdout();
    return true;
}

// Only load locally generated code from the private data directory or
// our child. The digest detects corruption, not provenance.
fn scriptw_install(key: i64, id: const u8[:], data: const u8[:], required: bool, fresh: bool) -> bool {
    if data.len <= ARTIFACT_HEADER + 32 || data.len > ARTIFACT_LIMIT || data[..32] != id { return false; }
    let end = data.len - 32;
    var digest: u8[32] = [0;32];
    if !webcrypto::digest(2,data[..end],digest) || digest[..] != data[end..] { return false; }
    let n: i64 = get_u32_le(data,32);
    if n == 0 || n > SCRIPT_CODE_LIMIT || n > end - ARTIFACT_HEADER { return false; }
    let tag = get_i64_le(data,36) as! u64;
    var native: i64 = 0;
    if ARTIFACT_HEADER+n < end {
        native = dd_guest_open(0,tag,data[ARTIFACT_HEADER+n..end],0,1);
        // Retry an incompatible disk image through the compiler once.
        if native == 0 && !fresh { return false; }
    }
    if native == 0 && required { return false; }
    script_publish(key,data[ARTIFACT_HEADER..ARTIFACT_HEADER+n],native,tag);
    return true;
}

fn scriptw_prepare(key: i64, source: const u8[:], bindings: const u8[:], modules: const u8[:], err: u8[>..]&) -> bool {
    let ok = scriptw_load_artifact(key,source,bindings,modules,err);
    // Drop the input and serialized image pages after the loader returns.
    let _trimmed = trim_memory();
    return ok;
}

fn scriptw_load_artifact(key: i64, source: const u8[:], bindings: const u8[:], modules: const u8[:], err: u8[>..]&) -> bool {
    let required = dd_guest_enabled();
    var request: u8[>..] = [];
    request.resize(64,0);
    dd_artifact_id(request[..]);
    request.push(if required { 1 } else { 0 });
    put_bytes_u32(request,bindings);
    put_bytes_u32(request,modules);
    request.append(source);
    var id: u8[32] = [0;32];
    if !webcrypto::digest(2,request[..],id) { err.append("Scriptw digest failed"); return false; }
    var path: u8[>..] = [];
    var result: u8[>..] = [];
    if script_cache.artifact_dir.len > 0 {
        path.append(script_cache.artifact_dir[..]);
        hex_encode(id,path);
        if required {
            var bridge: u8[12] = [0;12];
            let h = dd_guest_cached(path[..],id,ARTIFACT_LIMIT,SCRIPT_CODE_LIMIT,bridge);
            if h != 0 {
                script_publish(key,"",h,get_i64_le(bridge,0) as! u64,get_u32_le(bridge,8));
                script_cache.artifact_hits += 1;
                script_cache.mapped += 1;
                return true;
            }
        }
        if dd_artifact_private(path[..],0) && read_file(path[..],0,ARTIFACT_LIMIT+1,result) > 0 &&
            scriptw_install(key,id,result[..],required,false) {
            script_cache.artifact_hits += 1;
            return true;
        }
    }
    script_cache.compilations += 1;
    let fd = dd_compile_worker(request[..]);
    if fd < 0 { err.append("Scriptw compiler process failed"); return false; }
    let n = dd_compile_size(fd);
    if n <= 1 || n > ARTIFACT_LIMIT+1 {
        let _closed = dd_compile_finish(fd,[]);
        err.append("Invalid Scriptw compiler output size");
        return false;
    }
    result.resize(n,0);
    if !dd_compile_finish(fd,result[..]) { err.append("Truncated Scriptw compiler output"); return false; }
    if result[0] == 0 { err.append(result[1..]); return false; }
    if result[0] == 1 && required && result.len > 1+ARTIFACT_HEADER && result[1..9] == PARK_MAGIC {
        // Map the saved file so its pages can leave memory while idle.
        var bridge: u8[12] = [0;12];
        var h: i64 = 0;
        if path.len > 0 {
            if write_file_atomic(path[..],result[1..]) {
                h = dd_guest_cached(path[..],id,ARTIFACT_LIMIT,SCRIPT_CODE_LIMIT,bridge);
            } else { write_stderr("dd: could not persist Scriptw artifact\n"); }
        }
        if h == 0 { h = dd_park_memory(result[1..],id,bridge); }
        if h == 0 { err.append("Cannot load parked Scriptw worker"); return false; }
        script_publish(key,"",h,get_i64_le(bridge,0) as! u64);
        return true;
    }
    if result[0] != 1 || !scriptw_install(key,id,result[1..],required,true) {
        if required { err.append("Scriptw native execution unavailable"); }
        else { err.append("Cannot load compiled Scriptw module"); }
        return false;
    }
    if path.len > 0 && !write_file_atomic(path[..],result[1..]) {
        write_stderr("dd: could not persist Scriptw artifact\n");
    }
    return true;
}
