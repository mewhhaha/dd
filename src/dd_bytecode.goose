// The compiler emits absolute indices into a particular VM's arrays.
// Cache only before executing worker code, with an exact match on the
// compiler build, source and initial string IDs. Never snapshot live objects.
import std;
import os;
import es_core;
import es_run;
import dd_common;
import dd_crypto;
import dd_artifact;
import platform.crypto;

// Goose threads inherit a private copy of the globals at spawn. Set the path before
// starting the isolates. In-memory servers skip disk caching.
var js_cache_dir: u8[>..] = [];
var js_entry_compiled = false;
const BYTECODE_LIMIT: i64 = 64 << 20;
// The atom table and text lookup cache alone cost ~140 KiB per image.
// Tiny handlers share the prelude and compile their own few instructions.
const ENTRY_MIN_BYTES: i64 = 16 << 10;

fn js_bytecode_dir(dir: const u8[:]) {
    var path: u8[>..] = [];
    if dir.len > 0 { path.append(dir); path.push('/'); }
    path.append("js-bytecode");
    if dd_artifact_private(path[..], 1) {
        js_cache_dir.append(path[..]);
        js_cache_dir.push('/');
    }
}

fn bytecode_key(es: const Es&, module: bool, path: u8[>..]&, key: u8[:]) -> bool {
    if js_cache_dir.len == 0 { return false; }
    var input: u8[>..] = [];
    input.resize(64, 0);
    dd_artifact_id(input[..]);
    input.push(if module { 1 } else { 0 });
    if module {
        // The prelude is embedded in the binary. The entry also sees
        // strings created when decoding the load packet and module graph.
        if es.src.len > 4194304 || es.units.len > 4194304 || es.strs.len > 131072 { return false; }
        put_i64_le(input, es.compile_world);
        put_bytes_u32(input, es.src[..]);
        put_bytes_u32(input, to_bytes(es.units[..]));
        put_bytes_u32(input, to_bytes(es.strs[..]));
        put_bytes_u32(input, to_bytes(es.recent_text[..]));
    }
    if !webcrypto::digest(2, input[..], key) { return false; }
    path.append(js_cache_dir[..]);
    hex_encode(key, path);
    return true;
}

struct ImageStart {
    units: i64, code: i64, base: i64, wide: i64, tmpls: i64, marks: i64,
    constants: i64, reductions: i64, files: i64, src: i64,
}

fn image_start(es: const Es&) -> ImageStart {
    return ImageStart { es.units.len, es.code.len, es.wide_base.len, es.wide_code.len,
        es.tmpls.len, es.mark_pc.len, es.consts.len, es.reductions.len, es.srcs.len, es.src.len };
}

fn save_bytecode(es: const Es&, start: ImageStart, entries: const i64[:], path: const u8[:], key: const u8[:]) {
    if js_heap_bytes(es) > BYTECODE_LIMIT { return; }
    var data: u8[>..] = [];
    data.append(key);
    put_bytes_u32(data, to_bytes(entries));
    put_bytes_u32(data, to_bytes(es.src[start.src..]));
    put_bytes_u32(data, to_bytes(es.srcs[start.files..]));
    put_bytes_u32(data, to_bytes(es.units[start.units..]));
    // Interning can promote an existing string, so include its metadata.
    put_bytes_u32(data, to_bytes(es.strs[..]));
    put_bytes_u32(data, to_bytes(es.recent_text[..]));
    put_bytes_u32(data, to_bytes(es.tmpls[start.tmpls..]));
    put_bytes_u32(data, to_bytes(es.code[start.code..]));
    put_bytes_u32(data, to_bytes(es.wide_base[start.base..]));
    put_bytes_u32(data, to_bytes(es.wide_code[start.wide..]));
    put_bytes_u32(data, to_bytes(es.mark_pc[start.marks..]));
    put_bytes_u32(data, to_bytes(es.mark_pos[start.marks..]));
    put_bytes_u32(data, to_bytes(es.consts[start.constants..]));
    put_bytes_u32(data, to_bytes(es.reductions[start.reductions..]));
    put_bytes_u32(data, to_bytes(es.mod_out[..]));
    var digest: u8[32] = [0;32];
    if data.len + 32 > BYTECODE_LIMIT || !webcrypto::digest(2, data[..], digest) { return; }
    data.append(digest);
    let _saved = write_file_atomic(path, data[..]);
}

fn image_part<T>(data: const u8[:], pos: i64&) -> T[], bool {
    if data.len - pos < 4 { return [], false; }
    let size: i64 = get_u32_le(data, pos);
    pos += 4;
    if size > data.len - pos { return [], false; }
    pos += size;
    return from_bytes<T[]>(data[pos-size..pos]);
}

fn load_bytecode(es: Es&, entries: i64[>..]&, path: const u8[:], key: const u8[:], count: i64) -> bool {
    var bytes: u8[>..] = [];
    if !dd_artifact_private(path, 0) || read_file(path, 0, BYTECODE_LIMIT + 1, bytes) <= 64 ||
        bytes.len > BYTECODE_LIMIT || bytes[..32] != key { return false; }
    let end = bytes.len - 32;
    let data = bytes[..end];
    var digest: u8[32] = [0;32];
    if !webcrypto::digest(2, data, digest) || digest[..] != bytes[end..] { return false; }

    // Verify every section before changing any VM state. A cache miss or
    // incomplete image always falls back to compiling the original source.
    var pos: i64 = 32;
    let roots, ok = image_part<i64>(data, pos);
    if !ok || roots.len != count { return false; }
    let src, src_ok = image_part<u8>(data, pos);
    if !src_ok { return false; }
    let srcs, srcs_ok = image_part<Src>(data, pos);
    if !srcs_ok { return false; }
    let units, units_ok = image_part<u16>(data, pos);
    if !units_ok { return false; }
    let strs, strs_ok = image_part<Str>(data, pos);
    if !strs_ok { return false; }
    let recent_text, recent_text_ok = image_part<i64>(data, pos);
    if !recent_text_ok { return false; }
    let tmpls, tmpls_ok = image_part<Tmpl>(data, pos);
    if !tmpls_ok { return false; }
    let code, code_ok = image_part<u16>(data, pos);
    if !code_ok { return false; }
    let wide_base, wide_base_ok = image_part<i32>(data, pos);
    if !wide_base_ok { return false; }
    let wide_code, wide_code_ok = image_part<i32>(data, pos);
    if !wide_code_ok { return false; }
    let mark_pc, mark_pc_ok = image_part<i64>(data, pos);
    if !mark_pc_ok { return false; }
    let mark_pos, mark_pos_ok = image_part<i64>(data, pos);
    if !mark_pos_ok { return false; }
    let consts, consts_ok = image_part<Val>(data, pos);
    if !consts_ok { return false; }
    let reductions, reductions_ok = image_part<Reduction>(data, pos);
    if !reductions_ok { return false; }
    let mod_out, mod_out_ok = image_part<i64>(data, pos);
    if !mod_out_ok { return false; }
    if pos != end || mark_pc.len != mark_pos.len || strs.len < es.strs.len { return false; }
    for t in roots { if t < es.tmpls.len || t >= es.tmpls.len + tmpls.len { return false; } }

    entries.append(roots[..]);
    es.strs.clear();
    es.recent_text.clear();
    es.mod_out.clear();
    es.scripts.clear();
    es.src.append(src[..]);
    es.srcs.append(srcs[..]);
    es.units.append(units[..]);
    es.strs.append(strs[..]);
    es.recent_text.append(recent_text[..]);
    es.tmpls.append(tmpls[..]);
    es.code.append(code[..]);
    es.wide_base.append(wide_base[..]);
    es.wide_code.append(wide_code[..]);
    es.mark_pc.append(mark_pc[..]);
    es.mark_pos.append(mark_pos[..]);
    es.consts.append(consts[..]);
    es.reductions.append(reductions[..]);
    es.mod_out.append(mod_out[..]);
    // Rebuild hash bucket heads from the restored atom IDs.
    es.atoms.clear();
    for str, i in es.strs {
        if str.atom == i {
            es.atoms.update(str.hash, i) { it = i; };
        }
    }
    return true;
}

fn compile_entry(es: Es&, start: i64, end: i64) -> i64 {
    // Dependencies may be compiled after user code has already run.
    if js_entry_compiled { return compile_module_source(es, start, end); }
    js_entry_compiled = true;
    var path: u8[>..] = [];
    var key: u8[32] = [0;32];
    if end - start < ENTRY_MIN_BYTES || !bytecode_key(es, true, path, key) { return compile_module_source(es, start, end); }
    var roots: i64[>..] = [];
    if load_bytecode(es, roots, path[..], key, 1) { return roots[0]; }
    let before = image_start(es);
    let t = compile_module_source(es, start, end);
    if t >= 0 {
        roots.push(t);
        save_bytecode(es, before, roots[..], path[..], key);
    }
    return t;
}
