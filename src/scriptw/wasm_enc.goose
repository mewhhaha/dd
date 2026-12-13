namespace sw;
// WebAssembly 3.0 binary encoder (Core Wasm + WASI Preview 1 + exception handling + tail calls).
import std;
import binary;

// Value & block types.
const WT_VOID: u8 = 0x40;
const WT_I32: u8 = 0x7F;
const WT_I64: u8 = 0x7E;
const WT_F32: u8 = 0x7D;
const WT_F64: u8 = 0x7C;
const WT_FUNCREF: u8 = 0x70;
const WT_EXNREF: u8 = 0x69;

// Section IDs.
const SEC_TYPE: u8 = 1;
const SEC_IMPORT: u8 = 2;
const SEC_FUNCTION: u8 = 3;
const SEC_TABLE: u8 = 4;
const SEC_MEMORY: u8 = 5;
const SEC_GLOBAL: u8 = 6;
const SEC_EXPORT: u8 = 7;
const SEC_START: u8 = 8;
const SEC_ELEMENT: u8 = 9;
const SEC_CODE: u8 = 10;
const SEC_DATA: u8 = 11;
const SEC_TAG: u8 = 13;

// Export / import descriptor kinds.
const DESC_FUNC: u8 = 0x00;
const INITIAL_CONT_SLOTS: i64 = 16;
const DESC_TABLE: u8 = 0x01;
const DESC_MEM: u8 = 0x02;
const DESC_GLOBAL: u8 = 0x03;
const DESC_TAG: u8 = 0x04;

fn wb_u32(out: u8[>..]&, val: i64) {
    var v: u64 = (val as! u32);
    while true {
        var b: u8 = (v & 0x7F) as! u8;
        v = v >> 7;
        if v != 0 { b |= 0x80; }
        out.push(b);
        if v == 0 { break; }
    }
}

fn wb_s32(out: u8[>..]&, val: i64) {
    var v: i64 = (val as! i32);
    while true {
        let b: u8 = (v & 0x7F) as! u8;
        v = v >> 7;
        let done = (v == 0 && (b & 0x40) == 0) || (v == -1 && (b & 0x40) != 0);
        if done {
            out.push(b);
            break;
        }
        out.push(b | 0x80);
    }
}

fn wb_s64(out: u8[>..]&, val: i64) {
    var v = val;
    while true {
        let b: u8 = (v & 0x7F) as! u8;
        v = v >> 7;
        let done = (v == 0 && (b & 0x40) == 0) || (v == -1 && (b & 0x40) != 0);
        if done {
            out.push(b);
            break;
        }
        out.push(b | 0x80);
    }
}

fn wb_f64(out: u8[>..]&, val: f64) {
    binary::write_f64le(out, val);
}

fn wb_name(out: u8[>..]&, s: const u8[:]) {
    wb_u32(out, s.len);
    out.append(s);
}

fn wb_sec(out: u8[>..]&, sid: u8, body: const u8[:]) {
    out.push(sid);
    wb_u32(out, body.len);
    out.append(body);
}

// Instruction emitters.
fn w_unreachable(b: u8[>..]&) { b.push(0x00); }
fn w_block_type(b: u8[>..]&, type_idx: i64) { b.push(0x02); wb_s32(b, type_idx); }
fn w_ref_null_idx(b: u8[>..]&, type_idx: i64) { b.push(0xD0); wb_s32(b, type_idx); }
fn w_ref_is_null(b: u8[>..]&) { b.push(0xD1); }
fn w_ref_func(b: u8[>..]&, fidx: i64) { b.push(0xD2); wb_u32(b, fidx); }
fn w_table_get(b: u8[>..]&, tidx: i64) { b.push(0x25); wb_u32(b, tidx); }
fn w_table_set(b: u8[>..]&, tidx: i64) { b.push(0x26); wb_u32(b, tidx); }
fn w_table_grow(b: u8[>..]&, tidx: i64) { b.push(0xFC); wb_u32(b, 15); wb_u32(b, tidx); }
fn w_table_size(b: u8[>..]&, tidx: i64) { b.push(0xFC); wb_u32(b, 16); wb_u32(b, tidx); }
fn w_cont_new(b: u8[>..]&, ct_idx: i64) { b.push(0xE0); wb_u32(b, ct_idx); }
fn w_suspend(b: u8[>..]&, tag_idx: i64) { b.push(0xE2); wb_u32(b, tag_idx); }
fn w_resume_on(b: u8[>..]&, ct_idx: i64, tag_idx: i64, label_idx: i64) {
    b.push(0xE3);
    wb_u32(b, ct_idx);
    wb_u32(b, 1);
    b.push(0x00);
    wb_u32(b, tag_idx);
    wb_u32(b, label_idx);
}
fn w_nop(b: u8[>..]&) { b.push(0x01); }
fn w_block(b: u8[>..]&, bt: u8) { b.push(0x02); b.push(bt); }
fn w_loop(b: u8[>..]&, bt: u8) { b.push(0x03); b.push(bt); }
fn w_if(b: u8[>..]&, bt: u8) { b.push(0x04); b.push(bt); }
fn w_else(b: u8[>..]&) { b.push(0x05); }
fn w_throw(b: u8[>..]&, tag_idx: i64) { b.push(0x08); wb_u32(b, tag_idx); }
fn w_end(b: u8[>..]&) { b.push(0x0B); }
fn w_br(b: u8[>..]&, depth: i64) { b.push(0x0C); wb_u32(b, depth); }
fn w_br_if(b: u8[>..]&, depth: i64) { b.push(0x0D); wb_u32(b, depth); }
fn w_return(b: u8[>..]&) { b.push(0x0F); }
fn w_call(b: u8[>..]&, func_idx: i64) { b.push(0x10); wb_u32(b, func_idx); }
fn w_call_indirect(b: u8[>..]&, type_idx: i64, table_idx: i64) {
    b.push(0x11); wb_u32(b, type_idx); wb_u32(b, table_idx);
}
fn w_try_table_catch(b: u8[>..]&, bt: u8, tag_idx: i64, label_depth: i64) {
    b.push(0x1F);
    b.push(bt);
    b.push(0x01); // 1 catch clause
    b.push(0x00); // catch (0x00)
    wb_u32(b, tag_idx);
    wb_u32(b, label_depth);
}
fn w_drop(b: u8[>..]&) { b.push(0x1A); }
fn w_select(b: u8[>..]&) { b.push(0x1B); }

fn w_local_get(b: u8[>..]&, idx: i64) { b.push(0x20); wb_u32(b, idx); }
fn w_local_set(b: u8[>..]&, idx: i64) { b.push(0x21); wb_u32(b, idx); }
fn w_local_tee(b: u8[>..]&, idx: i64) { b.push(0x22); wb_u32(b, idx); }
fn w_global_get(b: u8[>..]&, idx: i64) { b.push(0x23); wb_u32(b, idx); }
fn w_global_set(b: u8[>..]&, idx: i64) { b.push(0x24); wb_u32(b, idx); }

fn w_i32_load(b: u8[>..]&, offset: i64) { b.push(0x28); b.push(2); wb_u32(b, offset); }
fn w_i64_load(b: u8[>..]&, offset: i64) { b.push(0x29); b.push(3); wb_u32(b, offset); }
fn w_f32_load(b: u8[>..]&, offset: i64) { b.push(0x2A); b.push(2); wb_u32(b, offset); }
fn w_f64_load(b: u8[>..]&, offset: i64) { b.push(0x2B); b.push(3); wb_u32(b, offset); }
fn w_i32_load8_s(b: u8[>..]&, offset: i64) { b.push(0x2C); b.push(0); wb_u32(b, offset); }
fn w_i32_load8_u(b: u8[>..]&, offset: i64) { b.push(0x2D); b.push(0); wb_u32(b, offset); }
fn w_i32_load16_s(b: u8[>..]&, offset: i64) { b.push(0x2E); b.push(1); wb_u32(b, offset); }
fn w_i32_load16_u(b: u8[>..]&, offset: i64) { b.push(0x2F); b.push(1); wb_u32(b, offset); }
fn w_i32_store(b: u8[>..]&, offset: i64) { b.push(0x36); b.push(2); wb_u32(b, offset); }
fn w_i64_store(b: u8[>..]&, offset: i64) { b.push(0x37); b.push(3); wb_u32(b, offset); }
fn w_f32_store(b: u8[>..]&, offset: i64) { b.push(0x38); b.push(2); wb_u32(b, offset); }
fn w_f64_store(b: u8[>..]&, offset: i64) { b.push(0x39); b.push(3); wb_u32(b, offset); }
fn w_i32_store8(b: u8[>..]&, offset: i64) { b.push(0x3A); b.push(0); wb_u32(b, offset); }
fn w_i32_store16(b: u8[>..]&, offset: i64) { b.push(0x3B); b.push(1); wb_u32(b, offset); }
fn w_memory_size(b: u8[>..]&) { b.push(0x3F); b.push(0x00); }
fn w_memory_grow(b: u8[>..]&) { b.push(0x40); b.push(0x00); }
fn w_memory_copy(b: u8[>..]&) { b.push(0xFC); b.push(10); b.push(0x00); b.push(0x00); }
fn w_memory_fill(b: u8[>..]&) { b.push(0xFC); b.push(11); b.push(0x00); }

fn w_i32_const(b: u8[>..]&, v: i64) { b.push(0x41); wb_s32(b, v); }
fn w_i64_const(b: u8[>..]&, v: i64) { b.push(0x42); wb_s64(b, v); }
fn w_f64_const(b: u8[>..]&, v: f64) { b.push(0x44); wb_f64(b, v); }

// i32 comparisons & arithmetic.
fn w_i32_eqz(b: u8[>..]&) { b.push(0x45); }
fn w_i32_eq(b: u8[>..]&) { b.push(0x46); }
fn w_i32_ne(b: u8[>..]&) { b.push(0x47); }
fn w_i32_lt_s(b: u8[>..]&) { b.push(0x48); }
fn w_i32_lt_u(b: u8[>..]&) { b.push(0x49); }
fn w_i32_gt_s(b: u8[>..]&) { b.push(0x4A); }
fn w_i32_gt_u(b: u8[>..]&) { b.push(0x4B); }
fn w_i32_le_s(b: u8[>..]&) { b.push(0x4C); }
fn w_i32_le_u(b: u8[>..]&) { b.push(0x4D); }
fn w_i32_ge_s(b: u8[>..]&) { b.push(0x4E); }
fn w_i32_ge_u(b: u8[>..]&) { b.push(0x4F); }

fn w_i64_eqz(b: u8[>..]&) { b.push(0x50); }
fn w_i64_eq(b: u8[>..]&) { b.push(0x51); }
fn w_i64_ne(b: u8[>..]&) { b.push(0x52); }
fn w_i64_lt_s(b: u8[>..]&) { b.push(0x53); }
fn w_i64_lt_u(b: u8[>..]&) { b.push(0x54); }
fn w_i64_gt_s(b: u8[>..]&) { b.push(0x55); }
fn w_i64_gt_u(b: u8[>..]&) { b.push(0x56); }
fn w_i64_le_s(b: u8[>..]&) { b.push(0x57); }
fn w_i64_le_u(b: u8[>..]&) { b.push(0x58); }
fn w_i64_ge_s(b: u8[>..]&) { b.push(0x59); }
fn w_i64_ge_u(b: u8[>..]&) { b.push(0x5A); }

fn w_f64_eq(b: u8[>..]&) { b.push(0x61); }
fn w_f64_ne(b: u8[>..]&) { b.push(0x62); }
fn w_f64_lt(b: u8[>..]&) { b.push(0x63); }
fn w_f64_gt(b: u8[>..]&) { b.push(0x64); }
fn w_f64_le(b: u8[>..]&) { b.push(0x65); }
fn w_f64_ge(b: u8[>..]&) { b.push(0x66); }

fn w_i32_clz(b: u8[>..]&) { b.push(0x67); }
fn w_i32_add(b: u8[>..]&) { b.push(0x6A); }
fn w_i32_sub(b: u8[>..]&) { b.push(0x6B); }
fn w_i32_mul(b: u8[>..]&) { b.push(0x6C); }
fn w_i32_div_s(b: u8[>..]&) { b.push(0x6D); }
fn w_i32_div_u(b: u8[>..]&) { b.push(0x6E); }
fn w_i32_rem_s(b: u8[>..]&) { b.push(0x6F); }
fn w_i32_rem_u(b: u8[>..]&) { b.push(0x70); }
fn w_i32_and(b: u8[>..]&) { b.push(0x71); }
fn w_i32_or(b: u8[>..]&) { b.push(0x72); }
fn w_i32_xor(b: u8[>..]&) { b.push(0x73); }
fn w_i32_shl(b: u8[>..]&) { b.push(0x74); }
fn w_i32_shr_s(b: u8[>..]&) { b.push(0x75); }
fn w_i32_shr_u(b: u8[>..]&) { b.push(0x76); }

fn w_i64_add(b: u8[>..]&) { b.push(0x7C); }
fn w_i64_sub(b: u8[>..]&) { b.push(0x7D); }
fn w_i64_mul(b: u8[>..]&) { b.push(0x7E); }
fn w_i64_div_s(b: u8[>..]&) { b.push(0x7F); }
fn w_i64_div_u(b: u8[>..]&) { b.push(0x80); }
fn w_i64_rem_s(b: u8[>..]&) { b.push(0x81); }
fn w_i64_rem_u(b: u8[>..]&) { b.push(0x82); }
fn w_i64_and(b: u8[>..]&) { b.push(0x83); }
fn w_i64_or(b: u8[>..]&) { b.push(0x84); }
fn w_i64_xor(b: u8[>..]&) { b.push(0x85); }
fn w_i64_shl(b: u8[>..]&) { b.push(0x86); }
fn w_i64_shr_s(b: u8[>..]&) { b.push(0x87); }
fn w_i64_shr_u(b: u8[>..]&) { b.push(0x88); }

fn w_f64_abs(b: u8[>..]&) { b.push(0x99); }
fn w_f64_neg(b: u8[>..]&) { b.push(0x9A); }
fn w_f64_ceil(b: u8[>..]&) { b.push(0x9B); }
fn w_f64_floor(b: u8[>..]&) { b.push(0x9C); }
fn w_f64_trunc(b: u8[>..]&) { b.push(0x9D); }
fn w_f64_nearest(b: u8[>..]&) { b.push(0x9E); }
fn w_f64_sqrt(b: u8[>..]&) { b.push(0x9F); }
fn w_f64_add(b: u8[>..]&) { b.push(0xA0); }
fn w_f64_sub(b: u8[>..]&) { b.push(0xA1); }
fn w_f64_mul(b: u8[>..]&) { b.push(0xA2); }
fn w_f64_div(b: u8[>..]&) { b.push(0xA3); }
fn w_f64_min(b: u8[>..]&) { b.push(0xA4); }
fn w_f64_max(b: u8[>..]&) { b.push(0xA5); }
fn w_f64_copysign(b: u8[>..]&) { b.push(0xA6); }

fn w_i32_wrap_i64(b: u8[>..]&) { b.push(0xA7); }
fn w_i64_extend_i32_s(b: u8[>..]&) { b.push(0xAC); }
fn w_i64_extend_i32_u(b: u8[>..]&) { b.push(0xAD); }
fn w_f32_demote_f64(b: u8[>..]&) { b.push(0xB6); }
fn w_f64_convert_i32_s(b: u8[>..]&) { b.push(0xB7); }
fn w_f64_convert_i32_u(b: u8[>..]&) { b.push(0xB8); }
fn w_f64_convert_i64_s(b: u8[>..]&) { b.push(0xB9); }
fn w_f64_convert_i64_u(b: u8[>..]&) { b.push(0xBA); }
fn w_f64_promote_f32(b: u8[>..]&) { b.push(0xBB); }
fn w_i64_reinterpret_f64(b: u8[>..]&) { b.push(0xBD); }
fn w_f64_reinterpret_i64(b: u8[>..]&) { b.push(0xBF); }
fn w_i32_trunc_sat_f64_s(b: u8[>..]&) { b.push(0xFC); b.push(2); }
fn w_i32_trunc_sat_f64_u(b: u8[>..]&) { b.push(0xFC); b.push(3); }
fn w_i64_trunc_sat_f64_s(b: u8[>..]&) { b.push(0xFC); b.push(6); }
fn w_i64_trunc_sat_f64_u(b: u8[>..]&) { b.push(0xFC); b.push(7); }

// Structured module builder.
struct WasmSpan {
    start: i64 = 0,
    len: i64 = 0,
}

struct WasmDataSeg {
    offset: i64 = 0,
    start: i64 = 0,
    len: i64 = 0,
}

struct WasmGlobalDef {
    valtype: u8 = WT_I32,
    mutable: bool = true,
    init_i32: i64 = 0,
    init_i64: i64 = 0,
}

struct WasmExportDef {
    name_start: i64 = 0,
    name_len: i64 = 0,
    kind: u8 = DESC_FUNC,
    idx: i64 = 0,
}

root struct WasmModule {
    // Type section entries.
    type_bytes: u8[>..] = [],
    types: WasmSpan[>..] = [],
    // Import section entries (all function imports).
    import_bytes: u8[>..] = [],
    imports: WasmSpan[>..] = [],
    // Defined functions: type index & encoded body bytes.
    func_types: i64[>..] = [],
    code_bytes: u8[>..] = [],
    code_spans: WasmSpan[>..] = [],
    // Globals.
    globals: WasmGlobalDef[>..] = [],
    // Tags (tag type indices).
    tag_types: i64[>..] = [],
    // Indirect call table function indices (active elem at offset 0).
    table_funcs: i64[>..] = [],
    // Optional Table 1 element type index for nullable continuation refs `(ref null $ct)`.
    cont_table_type_idx: i64 = -1,
    // Functions declared for `ref.func` (emitted in a declarative elem segment).
    decl_funcs: i64[>..] = [],
    // Exports.
    export_names: u8[>..] = [],
    exports: WasmExportDef[>..] = [],
    // Data segments.
    data_bytes: u8[>..] = [],
    data_segs: WasmDataSeg[>..] = [],
    // Memory initial pages.
    min_pages: i64 = 1,
}

fn wm_add_type(wm: WasmModule&, params: const u8[:], results: const u8[:]) -> i64 {
    var tmp: u8[>..] = [];
    tmp.push(0x60);
    wb_u32(tmp, params.len);
    tmp.append(params);
    wb_u32(tmp, results.len);
    tmp.append(results);
    // Deduplicate identical function types!
    for i in wm.types.len {
        let sp = wm.types[i];
        if sp.len == tmp.len && wm.type_bytes[sp.start..sp.start + sp.len] == tmp[..] {
            return i;
        }
    }
    let idx = wm.types.len;
    let start = wm.type_bytes.len;
    wm.type_bytes.append(tmp[..]);
    wm.types.push(WasmSpan { start: start, len: tmp.len });
    return idx;
}

fn wm_add_type_raw(wm: WasmModule&, n_params: i64, param_bytes: const u8[:], n_results: i64, result_bytes: const u8[:]) -> i64 {
    var tmp: u8[>..] = [];
    tmp.push(0x60);
    wb_u32(tmp, n_params);
    tmp.append(param_bytes);
    wb_u32(tmp, n_results);
    tmp.append(result_bytes);
    for i in wm.types.len {
        let sp = wm.types[i];
        if sp.len == tmp.len && wm.type_bytes[sp.start..sp.start + sp.len] == tmp[..] {
            return i;
        }
    }
    let idx = wm.types.len;
    let start = wm.type_bytes.len;
    wm.type_bytes.append(tmp[..]);
    wm.types.push(WasmSpan { start: start, len: tmp.len });
    return idx;
}

fn wm_add_cont_type(wm: WasmModule&, func_type_idx: i64) -> i64 {
    var tmp: u8[>..] = [];
    tmp.push(0x5D);
    wb_s32(tmp, func_type_idx);
    let idx = wm.types.len;
    let start = wm.type_bytes.len;
    wm.type_bytes.append(tmp[..]);
    wm.types.push(WasmSpan { start: start, len: tmp.len });
    return idx;
}

fn wm_add_import_func(wm: WasmModule&, mod_name: const u8[:], field_name: const u8[:], type_idx: i64) -> i64 {
    let idx = wm.imports.len;
    let start = wm.import_bytes.len;
    wb_name(wm.import_bytes, mod_name);
    wb_name(wm.import_bytes, field_name);
    wm.import_bytes.push(DESC_FUNC);
    wb_u32(wm.import_bytes, type_idx);
    wm.imports.push(WasmSpan { start: start, len: wm.import_bytes.len - start });
    return idx;
}

fn wm_reserve_func(wm: WasmModule&, type_idx: i64) -> i64 {
    let fidx = wm.imports.len + wm.func_types.len;
    wm.func_types.push(type_idx);
    wm.code_spans.push(WasmSpan { start: 0, len: 0 });
    return fidx;
}

fn wm_set_func_body(wm: WasmModule&, fidx: i64, locals_i32: i64, locals_i64: i64, locals_f64: i64, body: const u8[:]) {
    let def_idx = fidx - wm.imports.len;
    let start = wm.code_bytes.len;
    var groups: i64 = 0;
    if locals_i32 > 0 { groups += 1; }
    if locals_i64 > 0 { groups += 1; }
    if locals_f64 > 0 { groups += 1; }
    wb_u32(wm.code_bytes, groups);
    if locals_i32 > 0 { wb_u32(wm.code_bytes, locals_i32); wm.code_bytes.push(WT_I32); }
    if locals_i64 > 0 { wb_u32(wm.code_bytes, locals_i64); wm.code_bytes.push(WT_I64); }
    if locals_f64 > 0 { wb_u32(wm.code_bytes, locals_f64); wm.code_bytes.push(WT_F64); }
    wm.code_bytes.append(body);
    wm.code_bytes.push(0x0B); // end function
    wm.code_spans[def_idx] = WasmSpan { start: start, len: wm.code_bytes.len - start };
}

fn wm_set_func_body_ext(
    wm: WasmModule&,
    fidx: i64,
    locals_i32: i64,
    locals_i64: i64,
    locals_f64: i64,
    ref_type_idx: i64,
    locals_ref: i64,
    body: const u8[:],
) {
    let def_idx = fidx - wm.imports.len;
    let start = wm.code_bytes.len;
    var groups: i64 = 0;
    if locals_i32 > 0 { groups += 1; }
    if locals_i64 > 0 { groups += 1; }
    if locals_f64 > 0 { groups += 1; }
    if locals_ref > 0 { groups += 1; }
    wb_u32(wm.code_bytes, groups);
    if locals_i32 > 0 { wb_u32(wm.code_bytes, locals_i32); wm.code_bytes.push(WT_I32); }
    if locals_i64 > 0 { wb_u32(wm.code_bytes, locals_i64); wm.code_bytes.push(WT_I64); }
    if locals_f64 > 0 { wb_u32(wm.code_bytes, locals_f64); wm.code_bytes.push(WT_F64); }
    if locals_ref > 0 {
        wb_u32(wm.code_bytes, locals_ref);
        wm.code_bytes.push(0x63);
        wb_s32(wm.code_bytes, ref_type_idx);
    }
    wm.code_bytes.append(body);
    wm.code_bytes.push(0x0B);
    wm.code_spans[def_idx] = WasmSpan { start: start, len: wm.code_bytes.len - start };
}

fn wm_add_global_i32(wm: WasmModule&, mutable: bool, init: i64) -> i64 {
    let idx = wm.globals.len;
    wm.globals.push(WasmGlobalDef { valtype: WT_I32, mutable: mutable, init_i32: init, init_i64: 0 });
    return idx;
}

fn wm_add_global_i64(wm: WasmModule&, mutable: bool, init: i64) -> i64 {
    let idx = wm.globals.len;
    wm.globals.push(WasmGlobalDef { valtype: WT_I64, mutable: mutable, init_i32: 0, init_i64: init });
    return idx;
}

fn wm_add_tag(wm: WasmModule&, type_idx: i64) -> i64 {
    let idx = wm.tag_types.len;
    wm.tag_types.push(type_idx);
    return idx;
}

fn wm_add_table_func(wm: WasmModule&, fidx: i64) -> i64 {
    let slot = wm.table_funcs.len;
    wm.table_funcs.push(fidx);
    return slot;
}

fn wm_add_export(wm: WasmModule&, name: const u8[:], kind: u8, idx: i64) {
    let start = wm.export_names.len;
    wm.export_names.append(name);
    wm.exports.push(WasmExportDef { name_start: start, name_len: name.len, kind: kind, idx: idx });
}

fn wm_add_data(wm: WasmModule&, offset: i64, bytes: const u8[:]) {
    if bytes.len == 0 { return; }
    let start = wm.data_bytes.len;
    wm.data_bytes.append(bytes);
    wm.data_segs.push(WasmDataSeg { offset: offset, start: start, len: bytes.len });
}

fn wm_emit(wm: const WasmModule&, out: u8[>..]&) {
    // Magic + version 1.
    out.append("\x00asm\x01\x00\x00\x00");
    var sec: u8[>..] = [];

    // 1. Type section.
    if wm.types.len > 0 {
        sec.clear();
        wb_u32(sec, wm.types.len);
        sec.append(wm.type_bytes[..]);
        wb_sec(out, SEC_TYPE, sec[..]);
    }
    // 2. Import section.
    if wm.imports.len > 0 {
        sec.clear();
        wb_u32(sec, wm.imports.len);
        sec.append(wm.import_bytes[..]);
        wb_sec(out, SEC_IMPORT, sec[..]);
    }
    // 3. Function section.
    if wm.func_types.len > 0 {
        sec.clear();
        wb_u32(sec, wm.func_types.len);
        for ti in wm.func_types { wb_u32(sec, ti); }
        wb_sec(out, SEC_FUNCTION, sec[..]);
    }
    // 4. Table section (table 0 = funcref indirect table; optional table 1 = nullable continuation refs).
    if wm.table_funcs.len > 0 || wm.cont_table_type_idx >= 0 {
        sec.clear();
        var n_tables: i64 = 0;
        if wm.table_funcs.len > 0 { n_tables += 1; }
        if wm.cont_table_type_idx >= 0 { n_tables += 1; }
        wb_u32(sec, n_tables);
        if wm.table_funcs.len > 0 {
            sec.push(WT_FUNCREF);
            sec.push(0x00); // min only
            wb_u32(sec, wm.table_funcs.len);
        }
        if wm.cont_table_type_idx >= 0 {
            sec.push(0x63); // (ref null $cont_table_type_idx)
            wb_s32(sec, wm.cont_table_type_idx);
            sec.push(0x00); // min only (growable)
            wb_u32(sec, INITIAL_CONT_SLOTS);
        }
        wb_sec(out, SEC_TABLE, sec[..]);
    }
    // 5. Memory section.
    sec.clear();
    wb_u32(sec, 1);
    sec.push(0x00); // min only (unbounded grow)
    wb_u32(sec, wm.min_pages);
    wb_sec(out, SEC_MEMORY, sec[..]);

    // 13. Tag section (must appear before Global/Export/Code in Wasm binary order: between Memory and Global!).
    if wm.tag_types.len > 0 {
        sec.clear();
        wb_u32(sec, wm.tag_types.len);
        for ti in wm.tag_types {
            sec.push(0x00); // exception attribute
            wb_u32(sec, ti);
        }
        wb_sec(out, SEC_TAG, sec[..]);
    }

    // 6. Global section.
    if wm.globals.len > 0 {
        sec.clear();
        wb_u32(sec, wm.globals.len);
        for g in wm.globals {
            sec.push(g.valtype);
            sec.push(if g.mutable { 1 } else { 0 });
            if g.valtype == WT_I32 {
                w_i32_const(sec, g.init_i32);
            } else {
                w_i64_const(sec, g.init_i64);
            }
            w_end(sec);
        }
        wb_sec(out, SEC_GLOBAL, sec[..]);
    }

    // 7. Export section.
    if wm.exports.len > 0 {
        sec.clear();
        wb_u32(sec, wm.exports.len);
        for e in wm.exports {
            wb_name(sec, wm.export_names[e.name_start..e.name_start + e.name_len]);
            sec.push(e.kind);
            wb_u32(sec, e.idx);
        }
        wb_sec(out, SEC_EXPORT, sec[..]);
    }

    // 9. Element section (active table 0 funcs + optional declarative ref.func list).
    if wm.table_funcs.len > 0 || wm.decl_funcs.len > 0 {
        sec.clear();
        var n_segs: i64 = 0;
        if wm.table_funcs.len > 0 { n_segs += 1; }
        if wm.decl_funcs.len > 0 { n_segs += 1; }
        wb_u32(sec, n_segs);
        if wm.table_funcs.len > 0 {
            sec.push(0x00); // active segment, table 0
            w_i32_const(sec, 0);
            w_end(sec);
            wb_u32(sec, wm.table_funcs.len);
            for fi in wm.table_funcs { wb_u32(sec, fi); }
        }
        if wm.decl_funcs.len > 0 {
            sec.push(0x03); // declarative segment
            sec.push(0x00); // elemkind funcref
            wb_u32(sec, wm.decl_funcs.len);
            for fi in wm.decl_funcs { wb_u32(sec, fi); }
        }
        wb_sec(out, SEC_ELEMENT, sec[..]);
    }

    // 10. Code section.
    if wm.code_spans.len > 0 {
        sec.clear();
        wb_u32(sec, wm.code_spans.len);
        for sp in wm.code_spans {
            wb_u32(sec, sp.len);
            sec.append(wm.code_bytes[sp.start..sp.start + sp.len]);
        }
        wb_sec(out, SEC_CODE, sec[..]);
    }

    // 11. Data section.
    if wm.data_segs.len > 0 {
        sec.clear();
        wb_u32(sec, wm.data_segs.len);
        for ds in wm.data_segs {
            sec.push(0x00); // active memory 0
            w_i32_const(sec, ds.offset);
            w_end(sec);
            wb_u32(sec, ds.len);
            sec.append(wm.data_bytes[ds.start..ds.start + ds.len]);
        }
        wb_sec(out, SEC_DATA, sec[..]);
    }
}
