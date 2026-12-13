namespace sw;
// WebAssembly 3.0 + WASI Preview 1 code generator for Scriptw.
// Compiles optimized Spec/Lowering IR directly into standalone WebAssembly binaries
// (no interpreter or VM embedded; minimal ~180B WASI fast path for pure constant programs).
import std;
import binary;
import scriptw.model;
import scriptw.ast;
import scriptw.parser;
import scriptw.early_errors;
import scriptw.resolve;
import scriptw.ir;
import scriptw.lower;
import scriptw.opt;
import scriptw.wasm_enc;
import scriptw.rt_layout;
import scriptw.rt_core;
import scriptw.http;
import scriptw.rt_obj;
import scriptw.rt_extra;
import scriptw.rt_builtins;

// Detect whether the module can use the zero-runtime minimal WASI fast path.
fn cg_is_minimal_wasi(ir: const IrModule&) -> bool {
    if ir.funcs.len != 1 { return false; }
    if (ir.needs & (~NEED_WASI_WRITE)) != 0 { return false; }
    let f = ir.funcs[0];
    for i in f.ops_len {
        let c = ir.ops[f.ops_start + i].code;
        if c != IR_NOP && c != IR_UNDEF && c != IR_POP && c != IR_PRINT_STR_LIT && c != IR_RETURN {
            return false;
        }
    }
    return true;
}

// Emit an ultra-small standalone WASI module containing only `fd_write`, linear memory, and `_start`.
fn cg_emit_minimal_wasi(m: const Model&, ir: const IrModule&, out: u8[>..]&) {
    var wm = WasmModule {};
    var rt = RtPlan {};
    var p_fd: u8[4] = [WT_I32, WT_I32, WT_I32, WT_I32];
    var r_i32: u8[1] = [WT_I32];
    var empty: u8[0] = [];
    let ty_fd_write = wm_add_type(wm, p_fd[..], r_i32[..]);
    let ty_void = wm_add_type(wm, empty[..], empty[..]);
    let imp_fd_write = wm_add_import_func(wm, "wasi_snapshot_preview1", "fd_write", ty_fd_write);
    let fn_start = wm_reserve_func(wm, ty_void);
    wm_add_export(wm, "memory", DESC_MEM, 0);
    wm_add_export(wm, "_start", DESC_FUNC, fn_start);

    var b: u8[>..] = [];
    let f = ir.funcs[0];
    for i in f.ops_len {
        let op = ir.ops[f.ops_start + i];
        if op.code == IR_PRINT_STR_LIT {
            let ptr, len = rt_static_print_line(wm, rt, m, op.a);
            w_i32_const(b, MEM_IOV_PTR); w_i32_const(b, ptr); w_i32_store(b, 0);
            w_i32_const(b, MEM_IOV_LEN); w_i32_const(b, len); w_i32_store(b, 0);
            w_i32_const(b, 1); w_i32_const(b, MEM_IOV_PTR); w_i32_const(b, 1); w_i32_const(b, MEM_NWRITTEN);
            w_call(b, imp_fd_write);
            w_drop(b);
        }
    }
    wm_set_func_body(wm, fn_start, 0, 0, 0, b[..]);
    wm.min_pages = (rt.data_end + 65535) >> 16;
    if wm.min_pages < 1 { wm.min_pages = 1; }
    wm_emit(wm, out);
}

// Helper: emit inline argument spill for calls with `argc` arguments on top of Wasm stack.
// Expects stack: [...callee, (this/new_target), arg0..argN-1]
// Pops argN-1..arg0 into [sp .. sp + argc*8 - 8] using scratch i32 local `loc_sp` and i64 `loc_tmp`.
fn cg_spill_args(b: u8[>..]&, rt: const RtPlan&, argc: i64, loc_sp: i64, loc_tmp: i64) {
    w_global_get(b, rt.g_arg_sp);
    w_local_set(b, loc_sp);
    var k: i64 = argc;
    while k > 0 {
        k -= 1;
        w_local_set(b, loc_tmp);
        w_local_get(b, loc_sp);
        w_local_get(b, loc_tmp);
        w_i64_store(b, k * 8);
    }
}

// Convert a key in `loc_key` to a string if it is neither TAG_STR nor TAG_SYM.
fn cg_normalize_prop_key(b: u8[>..]&, rt: const RtPlan&, loc_key: i64) {
    w_has_tag_local(b, loc_key, TAG_STR);
    w_has_tag_local(b, loc_key, TAG_SYM);
    w_i32_or(b);
    w_i32_eqz(b);
    w_if(b, WT_VOID);
        w_local_get(b, loc_key);
        w_call(b, rt.fn_to_str);
        w_local_set(b, loc_key);
    w_end(b);
}

// Compile one IrFunc into a Wasm function body of type `ty_js_fn`.
fn cg_emit_func(wm: WasmModule&, rt: RtPlan&, m: Model&, ir: const IrModule&, fid: i64) {
    let f = ir.funcs[fid];
    var b: u8[>..] = [];

    // Count IR_TRY_BEGIN ops so every nested try gets its own saved arg-stack pointer local!
    var try_count: i64 = 0;
    for i in f.ops_len {
        if ir.ops[f.ops_start + i].code == IR_TRY_BEGIN {
            try_count += 1;
        }
    }

    // Params (0..4): 0=env(i32), 1=this(i64), 2=argv(i32), 3=argc(i32), 4=new_target(i64).
    // i32 locals (5 .. 10 + try_count):
    //   5=S0 (sp / loop i), 6=S1 (ptr / len), 7=S2 (env / idx), 8=S3 (tmp), 9=S4, 10=S5
    //   11 .. 11+try_count-1 = per-try saved g_arg_sp
    let S0: i64 = 5;
    let S1: i64 = 6;
    let S2: i64 = 7;
    let S3: i64 = 8;
    let try_sp_base: i64 = 11;
    let num_i32_locals: i64 = 6 + try_count;

    // i64 locals start right after i32 locals:
    //   i64_base + 0..5 = scratch T0..T5
    //   i64_base + 6 .. i64_base + 6 + f.local_count - 1 = JS local slots 0..f.local_count-1
    let i64_base: i64 = 5 + num_i32_locals;
    let T0: i64 = i64_base + 0;
    let T1: i64 = i64_base + 1;
    let T2: i64 = i64_base + 2;
    let T3: i64 = i64_base + 3;
    let js_loc_base: i64 = i64_base + 6;
    let num_i64_locals: i64 = 6 + f.local_count;

    // Initialize JS local slots to `undefined` (Wasm zero-initializes i64 to 0.0!).
    for s in f.local_count {
        w_i64_const(b, JS_UNDEF);
        w_local_set(b, js_loc_base + s);
    }

    var try_alloc: i64 = 0;
    var try_sp_stack: i64[>..] = [];
    var try_catch_stack: i64[>..] = [];

    for i in f.ops_len {
        let op = ir.ops[f.ops_start + i];
        let c = op.code;

        if c == IR_NOP {
            // nothing
        } else if c == IR_UNDEF {
            w_i64_const(b, JS_UNDEF);
        } else if c == IR_NULL {
            w_i64_const(b, JS_NULL);
        } else if c == IR_BOOL {
            w_i64_const(b, if op.a != 0 { JS_TRUE } else { JS_FALSE });
        } else if c == IR_NUM {
            if op.num != op.num {
                w_i64_const(b, CANON_NAN);
            } else {
                let bits: u64 = binary::bits_of_f64(op.num);
                w_i64_const(b, bits as! i64);
            }
        } else if c == IR_STR {
            w_push_static_str_atom(b, wm, rt, m, op.a);
        } else if c == IR_BIGINT {
            let ptr = rt_static_str_atom(wm, rt, m, op.a);
            w_i32_const(b, ptr);
            w_call(b, rt.fn_bigint_from_str);
        } else if c == IR_REGEX {
            w_push_static_str_atom(b, wm, rt, m, op.a);
            w_push_static_str_atom(b, wm, rt, m, op.b);
            w_call(b, rt.fn_regex_new);
        } else if c == IR_TDZ_VAL {
            w_i64_const(b, JS_TDZ);
        } else if c == IR_POP {
            w_drop(b);
        } else if c == IR_DUP {
            w_local_tee(b, T0);
            w_local_get(b, T0);
        } else if c == IR_LOCAL_GET {
            w_local_get(b, js_loc_base + op.a);
        } else if c == IR_LOCAL_SET {
            w_local_set(b, js_loc_base + op.a);
        } else if c == IR_LOCAL_TEE {
            w_local_tee(b, js_loc_base + op.a);
        } else if c == IR_CELL_NEW {
            w_local_set(b, T0);
            w_i32_const(b, 8);
            w_call(b, rt.fn_alloc);
            w_local_tee(b, S1);
            w_local_get(b, T0);
            w_i64_store(b, 0);
            w_local_get(b, S1);
            w_i64_extend_i32_u(b);
        } else if c == IR_CELL_GET {
            w_local_get(b, js_loc_base + op.a);
            w_i32_wrap_i64(b);
            w_i64_load(b, 0);
        } else if c == IR_CELL_SET {
            w_local_set(b, T0);
            w_local_get(b, js_loc_base + op.a);
            w_i32_wrap_i64(b);
            w_local_get(b, T0);
            w_i64_store(b, 0);
        } else if c == IR_UPVAL_GET {
            w_local_get(b, 0);
            w_i32_load(b, op.a * 4);
            w_i64_load(b, 0);
        } else if c == IR_UPVAL_SET {
            w_local_set(b, T0);
            w_local_get(b, 0);
            w_i32_load(b, op.a * 4);
            w_local_get(b, T0);
            w_i64_store(b, 0);
        } else if c == IR_CHECK_TDZ {
            w_call(b, rt.fn_check_tdz);
        } else if c == IR_GLOBAL_GET {
            w_push_static_str_atom(b, wm, rt, m, op.a);
            w_call(b, rt.fn_global_get);
        } else if c == IR_GLOBAL_SET {
            w_local_set(b, T0);
            w_push_static_str_atom(b, wm, rt, m, op.a);
            w_local_get(b, T0);
            w_i32_const(b, op.b);
            w_call(b, rt.fn_global_set);
        } else if c == IR_GLOBAL_DECL {
            w_push_static_str_atom(b, wm, rt, m, op.a);
            w_call(b, rt.fn_global_decl);
        } else if c == IR_GLOBAL_TYPEOF {
            w_push_static_str_atom(b, wm, rt, m, op.a);
            w_call(b, rt.fn_global_typeof);
        } else if c == IR_GLOBAL_DEL {
            w_global_get(b, rt.g_global_obj);
            w_i64_extend_i32_u(b);
            w_i64_const(b, TAG_OBJ);
            w_i64_or(b);
            w_push_static_str_atom(b, wm, rt, m, op.a);
            w_call(b, rt.fn_prop_del);
        } else if c == IR_THIS {
            w_local_get(b, 1);
        } else if c == IR_NEW_TARGET {
            w_local_get(b, 4);
        } else if c == IR_ARG_GET {
            w_i32_const(b, op.a);
            w_local_get(b, 3);
            w_i32_lt_u(b);
            w_if(b, WT_I64);
                w_local_get(b, 2);
                w_i64_load(b, op.a * 8);
            w_else(b);
                w_i64_const(b, JS_UNDEF);
            w_end(b);
        } else if c == IR_ARG_COUNT {
            w_local_get(b, 3);
            w_f64_convert_i32_u(b);
            w_call(b, rt.fn_box_f64);
        } else if c == IR_REST_ARR {
            let start_idx: i64 = op.a;
            w_local_get(b, 3);
            w_i32_const(b, start_idx);
            w_i32_gt_u(b);
            w_if(b, WT_I32);
                w_local_get(b, 3); w_i32_const(b, start_idx); w_i32_sub(b);
            w_else(b);
                w_i32_const(b, 0);
            w_end(b);
            w_local_tee(b, S1);
            w_call(b, rt.fn_new_arr);
            w_local_set(b, T0);
            w_i32_const(b, 0);
            w_local_set(b, S0);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, S0); w_local_get(b, S1); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, T0);
                w_local_get(b, 2);
                w_local_get(b, S0); w_i32_const(b, start_idx); w_i32_add(b);
                w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
                w_i64_load(b, 0);
                w_call(b, rt.fn_arr_push);
                w_drop(b);
                w_local_get(b, S0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, S0);
                w_br(b, 0);
            w_end(b);
            w_end(b);
            w_local_get(b, T0);
        } else if c == IR_ARGUMENTS_OBJ {
            // Arguments exotic object: TAG_OBJ with kind=OK_ARGS (not an Array!) + indexed props + length.
            w_global_get(b, rt.g_obj_proto);
            w_call(b, rt.fn_new_obj);
            w_local_tee(b, T0);
            w_i32_wrap_i64(b);
            w_local_tee(b, S1);
            w_i32_const(b, OK_ARGS); w_i32_store(b, 0);
            w_local_get(b, S1); w_local_get(b, 3); w_i32_store(b, 24);
            w_local_get(b, S1); w_push_static_str_atom(b, wm, rt, m, ATOM_LENGTH);
            w_local_get(b, 3); w_f64_convert_i32_u(b); w_call(b, rt.fn_box_f64);
            w_i32_const(b, PDF_WRITABLE | PDF_CONFIG); w_call(b, rt.fn_prop_def_raw);
            w_i32_const(b, 0); w_local_set(b, S0);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, S0); w_local_get(b, 3); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, S1);
                w_local_get(b, S0); w_f64_convert_i32_u(b); w_call(b, rt.fn_num_to_str);
                w_local_get(b, 2); w_local_get(b, S0); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b); w_i64_load(b, 0);
                w_i32_const(b, PDF_DEFAULT); w_call(b, rt.fn_prop_def_raw);
                w_local_get(b, S0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, S0);
                w_br(b, 0);
            w_end(b);
            w_end(b);
            w_local_get(b, T0);
        } else if c == IR_ADD {
            w_call(b, rt.fn_add);
        } else if c == IR_SUB {
            w_call(b, rt.fn_sub);
        } else if c == IR_MUL {
            w_call(b, rt.fn_mul);
        } else if c == IR_DIV {
            w_call(b, rt.fn_div);
        } else if c == IR_MOD {
            w_call(b, rt.fn_mod);
        } else if c == IR_EXP {
            w_call(b, rt.fn_exp);
        } else if c == IR_SHL {
            w_call(b, rt.fn_shl);
        } else if c == IR_SAR {
            w_call(b, rt.fn_sar);
        } else if c == IR_SHR {
            w_call(b, rt.fn_shr);
        } else if c == IR_BAND {
            w_call(b, rt.fn_band);
        } else if c == IR_BOR {
            w_call(b, rt.fn_bor);
        } else if c == IR_BXOR {
            w_call(b, rt.fn_bxor);
        } else if c == IR_EQ {
            w_call(b, rt.fn_eq);
            w_if(b, WT_I64); w_i64_const(b, JS_TRUE); w_else(b); w_i64_const(b, JS_FALSE); w_end(b);
        } else if c == IR_NE {
            w_call(b, rt.fn_eq);
            w_if(b, WT_I64); w_i64_const(b, JS_FALSE); w_else(b); w_i64_const(b, JS_TRUE); w_end(b);
        } else if c == IR_SEQ {
            w_call(b, rt.fn_seq);
            w_if(b, WT_I64); w_i64_const(b, JS_TRUE); w_else(b); w_i64_const(b, JS_FALSE); w_end(b);
        } else if c == IR_SNE {
            w_call(b, rt.fn_seq);
            w_if(b, WT_I64); w_i64_const(b, JS_FALSE); w_else(b); w_i64_const(b, JS_TRUE); w_end(b);
        } else if c == IR_LT {
            w_call(b, rt.fn_lt);
        } else if c == IR_LE {
            w_call(b, rt.fn_le);
        } else if c == IR_GT {
            w_call(b, rt.fn_gt);
        } else if c == IR_GE {
            w_call(b, rt.fn_ge);
        } else if c == IR_IN {
            w_call(b, rt.fn_in);
        } else if c == IR_INSTANCEOF {
            w_call(b, rt.fn_instanceof);
        } else if c == IR_NEG {
            w_local_set(b, T0);
            w_has_tag_local(b, T0, TAG_BIG);
            w_if(b, WT_I64);
                w_i64_const(b, 0);
                w_local_get(b, T0); w_i32_wrap_i64(b); w_i64_load(b, 0);
                w_i64_sub(b);
                w_call(b, rt.fn_bigint_from_i64);
            w_else(b);
                w_local_get(b, T0);
                w_call(b, rt.fn_to_num);
                w_f64_neg(b);
                w_call(b, rt.fn_box_f64);
            w_end(b);
        } else if c == IR_POS || c == IR_TO_NUM {
            w_call(b, rt.fn_to_num);
            w_call(b, rt.fn_box_f64);
        } else if c == IR_NOT {
            w_call(b, rt.fn_to_bool);
            w_if(b, WT_I64); w_i64_const(b, JS_FALSE); w_else(b); w_i64_const(b, JS_TRUE); w_end(b);
        } else if c == IR_BITNOT {
            w_local_set(b, T0);
            w_has_tag_local(b, T0, TAG_BIG);
            w_if(b, WT_I64);
                w_local_get(b, T0); w_i32_wrap_i64(b); w_i64_load(b, 0);
                w_i64_const(b, -1); w_i64_xor(b);
                w_call(b, rt.fn_bigint_from_i64);
            w_else(b);
                w_local_get(b, T0);
                w_call(b, rt.fn_to_num);
                w_f64_to_i32_es(b);
                w_i32_const(b, -1); w_i32_xor(b);
                w_f64_convert_i32_s(b);
                w_call(b, rt.fn_box_f64);
            w_end(b);
        } else if c == IR_TYPEOF {
            w_call(b, rt.fn_typeof);
        } else if c == IR_TO_BOOL {
            w_call(b, rt.fn_to_bool);
        } else if c == IR_IS_NULLISH {
            w_local_tee(b, T0);
            w_i64_const(b, JS_UNDEF); w_i64_eq(b);
            w_local_get(b, T0);
            w_i64_const(b, JS_NULL); w_i64_eq(b);
            w_i32_or(b);
        } else if c == IR_IS_UNDEF {
            w_i64_const(b, JS_UNDEF);
            w_i64_eq(b);
        } else if c == IR_TO_STR {
            w_call(b, rt.fn_to_str);
        } else if c == IR_INC_VAL || c == IR_DEC_VAL {
            let delta: i64 = if c == IR_INC_VAL { 1 } else { -1 };
            w_local_set(b, T0);
            w_has_tag_local(b, T0, TAG_BIG);
            w_if(b, WT_I64);
                w_local_get(b, T0); w_i32_wrap_i64(b); w_i64_load(b, 0);
                w_i64_const(b, delta); w_i64_add(b);
                w_call(b, rt.fn_bigint_from_i64);
            w_else(b);
                w_local_get(b, T0);
                w_call(b, rt.fn_to_num);
                w_f64_const(b, if c == IR_INC_VAL { 1.0 } else { -1.0 });
                w_f64_add(b);
                w_call(b, rt.fn_box_f64);
            w_end(b);
        } else if c == IR_NEW_OBJ {
            w_global_get(b, rt.g_obj_proto);
            w_call(b, rt.fn_new_obj);
        } else if c == IR_NEW_ARR {
            w_i32_const(b, op.a);
            w_call(b, rt.fn_new_arr);
        } else if c == IR_ARR_PUSH {
            w_call(b, rt.fn_arr_push);
        } else if c == IR_ARR_HOLE {
            w_i64_const(b, JS_HOLE);
            w_call(b, rt.fn_arr_push);
        } else if c == IR_ARR_SPREAD {
            w_call(b, rt.fn_arr_spread);
        } else if c == IR_PROP_GET {
            w_push_static_str_atom(b, wm, rt, m, op.a);
            w_call(b, rt.fn_prop_get);
        } else if c == IR_PROP_SET {
            w_local_set(b, T1);
            w_local_set(b, T0);
            w_local_get(b, T0);
            w_push_static_str_atom(b, wm, rt, m, op.a);
            w_local_get(b, T1);
            w_i32_const(b, op.b);
            w_call(b, rt.fn_prop_set);
        } else if c == IR_PROP_DEL {
            w_push_static_str_atom(b, wm, rt, m, op.a);
            w_call(b, rt.fn_prop_del);
        } else if c == IR_ELEM_GET {
            w_call(b, rt.fn_prop_get);
        } else if c == IR_ELEM_SET {
            w_i32_const(b, op.b);
            w_call(b, rt.fn_prop_set);
        } else if c == IR_ELEM_DEL {
            w_call(b, rt.fn_prop_del);
        } else if c == IR_DEF_PROP {
            w_local_set(b, T1);
            w_local_tee(b, T0);
            w_i32_wrap_i64(b);
            w_push_static_str_atom(b, wm, rt, m, op.a);
            w_local_get(b, T1);
            w_i32_const(b, PDF_DEFAULT);
            w_call(b, rt.fn_prop_def_raw);
            w_local_get(b, T0);
        } else if c == IR_DEF_ELEM {
            w_local_set(b, T2); // val
            w_local_set(b, T1); // key
            w_local_set(b, T0); // obj
            cg_normalize_prop_key(b, rt, T1);
            w_local_get(b, T0); w_i32_wrap_i64(b);
            w_local_get(b, T1);
            w_local_get(b, T2);
            w_i32_const(b, PDF_DEFAULT);
            w_call(b, rt.fn_prop_def_raw);
            w_local_get(b, T0);
        } else if c == IR_DEF_ACCESSOR {
            // op.a: 0=getter, 1=setter; stack [obj, key, fn] -> [obj]
            w_local_set(b, T2); // fn
            w_local_set(b, T1); // key
            w_local_set(b, T0); // obj
            cg_normalize_prop_key(b, rt, T1);
            w_local_get(b, T0); w_i32_wrap_i64(b); w_local_tee(b, S1);
            w_local_get(b, T1);
            w_call(b, rt.fn_prop_find_own);
            w_local_tee(b, S2);
            w_i32_eqz(b);
            w_if(b, WT_VOID);
                w_local_get(b, S1); w_local_get(b, T1); w_i64_const(b, JS_UNDEF);
                w_i32_const(b, PDF_ACCESSOR | PDF_ENUM | PDF_CONFIG);
                w_call(b, rt.fn_prop_def_raw);
                w_local_get(b, S1); w_local_get(b, T1);
                w_call(b, rt.fn_prop_find_own);
                w_local_set(b, S2);
            w_end(b);
            // Ensure PDF_ACCESSOR bit is set on entry flags (offset 32).
            w_local_get(b, S2);
            w_local_get(b, S2); w_i32_load(b, 32);
            w_i32_const(b, PDF_ACCESSOR); w_i32_or(b);
            w_i32_store(b, 32);
            // Store getter (offset 16) or setter (offset 24).
            w_local_get(b, S2);
            w_local_get(b, T2);
            if op.a == 0 {
                w_i64_store(b, 16);
            } else {
                w_i64_store(b, 24);
            }
            w_local_get(b, T0);
        } else if c == IR_OBJ_SPREAD {
            w_call(b, rt.fn_obj_spread);
        } else if c == IR_SET_PROTO {
            w_local_set(b, T1); // proto
            w_local_set(b, T0); // obj
            w_is_objlike_local(b, T0);
            w_if(b, WT_VOID);
                w_local_get(b, T1); w_i64_const(b, JS_NULL); w_i64_eq(b);
                w_if(b, WT_VOID);
                    w_local_get(b, T0); w_i32_wrap_i64(b); w_i32_const(b, 0); w_i32_store(b, 4);
                w_else(b);
                    w_is_objlike_local(b, T1);
                    w_if(b, WT_VOID);
                        w_local_get(b, T0); w_i32_wrap_i64(b); w_local_get(b, T1); w_i32_wrap_i64(b); w_i32_store(b, 4);
                    w_end(b);
                w_end(b);
            w_end(b);
            w_local_get(b, T0);
        } else if c == IR_GET_PROTO {
            w_local_set(b, T0);
            w_is_objlike_local(b, T0);
            w_if(b, WT_I64);
                w_local_get(b, T0); w_i32_wrap_i64(b); w_i32_load(b, 4); w_local_tee(b, S1);
                w_i32_eqz(b);
                w_if(b, WT_I64);
                    w_i64_const(b, JS_NULL);
                w_else(b);
                    w_local_get(b, S1); w_i32_load(b, 0); w_local_tee(b, S2);
                    w_i32_const(b, OK_FN); w_i32_eq(b);
                    w_if(b, WT_I64);
                        w_local_get(b, S1); w_i64_extend_i32_u(b); w_i64_const(b, TAG_FN); w_i64_or(b);
                    w_else(b);
                        w_local_get(b, S2); w_i32_const(b, OK_ARR); w_i32_eq(b);
                        w_if(b, WT_I64);
                            w_local_get(b, S1); w_i64_extend_i32_u(b); w_i64_const(b, TAG_ARR); w_i64_or(b);
                        w_else(b);
                            w_local_get(b, S1); w_i64_extend_i32_u(b); w_i64_const(b, TAG_OBJ); w_i64_or(b);
                        w_end(b);
                    w_end(b);
                w_end(b);
            w_else(b);
                w_i64_const(b, JS_NULL);
            w_end(b);
        } else if c == IR_KEYS_ARR {
            w_call(b, rt.fn_keys_arr);
        } else if c == IR_ITER_TO_ARR {
            w_call(b, rt.fn_iter_to_arr);
        } else if c == IR_ARR_SLICE {
            w_i32_const(b, op.a);
            w_call(b, rt.fn_arr_slice);
        } else if c == IR_OBJ_REST {
            w_call(b, rt.fn_obj_rest);
        } else if c == IR_CLOSURE {
            let tf = ir.funcs[op.a];
            if tf.upval_len == 0 {
                w_i32_const(b, 0);
                w_local_set(b, S2);
            } else {
                w_i32_const(b, tf.upval_len * 4);
                w_call(b, rt.fn_alloc);
                w_local_set(b, S2);
                for u in tf.upval_len {
                    let uv = ir.upvals[tf.upval_start + u];
                    w_local_get(b, S2);
                    if uv.from_local {
                        w_local_get(b, js_loc_base + uv.parent_idx);
                        w_i32_wrap_i64(b);
                    } else {
                        w_local_get(b, 0);
                        w_i32_load(b, uv.parent_idx * 4);
                    }
                    w_i32_store(b, u * 4);
                }
            }
            w_i32_const(b, rt.js_table_slots[op.a]);
            w_local_get(b, S2);
            w_i32_const(b, tf.arity);
            w_i32_const(b, 0);
            w_call(b, rt.fn_new_fn);
            if (tf.flags & FN_ASYNC) != 0 {
                w_local_tee(b, T0);
                w_i32_wrap_i64(b);
                w_local_get(b, T0); w_i32_wrap_i64(b); w_i32_load(b, 20);
                // Only an await in this function can suspend its own stack.
                var flags = OF_ASYNC;
                for i in tf.ops_len {
                    if ir.ops[tf.ops_start + i].code == IR_AWAIT {
                        flags = flags | OF_AWAIT;
                        break;
                    }
                }
                w_i32_const(b, flags); w_i32_or(b);
                w_i32_store(b, 20);
                w_local_get(b, T0);
            }
            if tf.name_atom >= 0 {
                w_local_tee(b, T0);
                w_i32_wrap_i64(b);
                w_push_static_str_atom(b, wm, rt, m, ATOM_NAME);
                w_push_static_str_atom(b, wm, rt, m, tf.name_atom);
                w_i32_const(b, PDF_CONFIG);
                w_call(b, rt.fn_prop_def_raw);
                w_local_get(b, T0);
            }
        } else if c == IR_CALL {
            let argc = op.a;
            cg_spill_args(b, rt, argc, S0, T0);
            w_local_set(b, T1); // this_val
            w_local_set(b, T0); // callee
            if argc > 0 {
                w_local_get(b, S0); w_i32_const(b, argc * 8); w_i32_add(b); w_global_set(b, rt.g_arg_sp);
            }
            w_local_get(b, T0);
            w_local_get(b, T1);
            w_local_get(b, S0);
            w_i32_const(b, argc);
            w_i64_const(b, JS_UNDEF);
            w_call(b, rt.fn_call);
            if argc > 0 {
                w_local_set(b, T2);
                w_local_get(b, S0); w_global_set(b, rt.g_arg_sp);
                w_local_get(b, T2);
            }
        } else if c == IR_CALL_SPREAD {
            w_i64_const(b, JS_UNDEF);
            w_call(b, rt.fn_call_spread);
        } else if c == IR_NEW {
            let argc = op.a;
            cg_spill_args(b, rt, argc, S0, T0);
            w_local_set(b, T0); // callee
            if argc > 0 {
                w_local_get(b, S0); w_i32_const(b, argc * 8); w_i32_add(b); w_global_set(b, rt.g_arg_sp);
            }
            w_local_get(b, T0);
            w_i64_const(b, JS_UNDEF);
            w_local_get(b, S0);
            w_i32_const(b, argc);
            w_local_get(b, T0);
            w_call(b, rt.fn_new);
            if argc > 0 {
                w_local_set(b, T2);
                w_local_get(b, S0); w_global_set(b, rt.g_arg_sp);
                w_local_get(b, T2);
            }
        } else if c == IR_NEW_SPREAD {
            w_local_set(b, T1); // args_arr
            w_local_tee(b, T0); // callee
            w_i64_const(b, JS_UNDEF);
            w_local_get(b, T1);
            w_local_get(b, T0);
            w_call(b, rt.fn_new_spread);
        } else if c == IR_CLASS_INIT {
            w_call(b, rt.fn_class_init);
        } else if c == IR_SUPER_CALL {
            let argc = op.a;
            cg_spill_args(b, rt, argc, S0, T0);
            w_local_set(b, T1); // new_target
            w_local_set(b, T0); // super_ctor
            if argc > 0 {
                w_local_get(b, S0); w_i32_const(b, argc * 8); w_i32_add(b); w_global_set(b, rt.g_arg_sp);
            }
            w_local_get(b, T0);
            w_i64_const(b, JS_UNDEF);
            w_local_get(b, S0);
            w_i32_const(b, argc);
            w_local_get(b, T1);
            w_call(b, rt.fn_new);
            if argc > 0 {
                w_local_set(b, T2);
                w_local_get(b, S0); w_global_set(b, rt.g_arg_sp);
                w_local_get(b, T2);
            }
        } else if c == IR_SUPER_CALL_SPREAD {
            w_local_set(b, T2); // args_arr
            w_local_set(b, T1); // new_target
            w_local_set(b, T0); // super_ctor
            w_local_get(b, T0);
            w_i64_const(b, JS_UNDEF);
            w_local_get(b, T2);
            w_local_get(b, T1);
            w_call(b, rt.fn_new_spread);
        } else if c == IR_PRINT_STR_LIT {
            let ptr, len = rt_static_print_line(wm, rt, m, op.a);
            w_i32_const(b, ptr);
            w_i32_const(b, len);
            w_call(b, rt.fn_write_bytes);
        } else if c == IR_PRINT_ARGS {
            let argc = op.a;
            let sp_ptr = rt_static_str(wm, rt, m, " ");
            let nl_ptr = rt_static_str(wm, rt, m, "\n");
            if argc == 0 {
                w_i32_const(b, nl_ptr + 8); w_i32_const(b, 1); w_call(b, rt.fn_write_bytes);
            } else {
                cg_spill_args(b, rt, argc, S0, T0);
                w_local_get(b, S0); w_i32_const(b, argc * 8); w_i32_add(b); w_global_set(b, rt.g_arg_sp);
                for k in argc {
                    if k > 0 {
                        w_i32_const(b, sp_ptr + 8); w_i32_const(b, 1); w_call(b, rt.fn_write_bytes);
                    }
                    w_local_get(b, S0); w_i64_load(b, k * 8);
                    w_call(b, rt.fn_print_val);
                }
                w_i32_const(b, nl_ptr + 8); w_i32_const(b, 1); w_call(b, rt.fn_write_bytes);
                w_local_get(b, S0); w_global_set(b, rt.g_arg_sp);
            }
            w_i64_const(b, JS_UNDEF);
        } else if c == IR_UNSUPPORTED_EVAL {
            w_call(b, rt.fn_throw_unsupported_eval);
            w_i64_const(b, JS_UNDEF);
        } else if c == IR_BLOCK {
            w_block(b, WT_VOID);
        } else if c == IR_LOOP {
            w_loop(b, WT_VOID);
        } else if c == IR_IF {
            w_if(b, WT_VOID);
        } else if c == IR_IF_VAL {
            w_if(b, WT_I64);
        } else if c == IR_ELSE {
            w_else(b);
        } else if c == IR_END {
            w_end(b);
        } else if c == IR_BR {
            w_br(b, op.a);
        } else if c == IR_BR_IF {
            w_br_if(b, op.a);
        } else if c == IR_TRY_BEGIN {
            let sp_loc = try_sp_base + try_alloc;
            try_alloc += 1;
            try_sp_stack.push(sp_loc);
            try_catch_stack.push(op.a);
            w_global_get(b, rt.g_arg_sp);
            w_local_set(b, sp_loc);
            w_block(b, WT_VOID);
            w_block(b, WT_I64);
            w_try_table_catch(b, WT_VOID, rt.tag_js_exn, 0);
        } else if c == IR_TRY_CATCH {
            let sp_loc = try_sp_stack[try_sp_stack.len - 1];
            let catch_local = try_catch_stack[try_catch_stack.len - 1];
            try_sp_stack.pop();
            try_catch_stack.pop();
            w_end(b); // end try_table
            w_br(b, 1); // skip catch -> jump to end of outer block
            w_end(b); // end catch block (caught JSVal is on stack)
            w_local_set(b, js_loc_base + catch_local);
            w_local_get(b, sp_loc);
            w_global_set(b, rt.g_arg_sp);
        } else if c == IR_TRY_END {
            w_end(b); // end outer block
        } else if c == IR_THROW {
            w_throw(b, rt.tag_js_exn);
        } else if c == IR_THROW_TYPE_ERR {
            w_i32_const(b, 1);
            w_push_static_str_atom(b, wm, rt, m, op.a);
            w_call(b, rt.fn_throw_err);
        } else if c == IR_RETURN {
            w_return(b);
        } else if c == IR_AWAIT {
            w_call(b, rt.fn_await);
        } else if c == IR_PROMISE_RESOLVE {
            w_call(b, rt.fn_promise_resolve_val);
        } else if c == IR_PROMISE_REJECT {
            w_call(b, rt.fn_promise_reject_val);
        }
    }

    // Fallback return value in case control reaches function end.
    w_i64_const(b, JS_UNDEF);
    wm_set_func_body(wm, rt.js_wasm_funcs[fid], num_i32_locals, num_i64_locals, 1, b[..]);
}

// Emit `_start` entry point after all data segments have stabilized.
fn cg_emit_start(wm: WasmModule&, rt: RtPlan&, m: Model&, ir: const IrModule&) {
    // Allocate static error-reporting strings BEFORE locking down data_end / arg_stack_base / heap_start!
    let uncaught_ptr = rt_static_str(wm, rt, m, "Uncaught ");
    let nl_ptr = rt_static_str(wm, rt, m, "\n");
    let fallback_ptr = rt_static_str(wm, rt, m, "[object Object]");

    rt.arg_stack_base = rt_align16(rt.data_end + 1024);
    rt.heap_start = rt_align16(rt.arg_stack_base + 65536);

    var b: u8[>..] = [];
    // locals i32: 0=sptr; locals i64: 1=exn, 2=sval
    w_i32_const(b, rt.arg_stack_base); w_global_set(b, rt.g_arg_sp);
    w_i32_const(b, rt.heap_start); w_global_set(b, rt.g_heap_ptr);
    w_call(b, rt.fn_init_realm);

    // Run top-level script & drain promise microtasks inside top-level exception catcher!
    w_block(b, WT_VOID);
    w_block(b, WT_I64);
    w_try_table_catch(b, WT_VOID, rt.tag_js_exn, 0);
        w_i32_const(b, 0); // env
        if ir.funcs[0].is_strict {
            w_i64_const(b, JS_UNDEF);
        } else {
            w_global_get(b, rt.g_global_obj); w_i64_extend_i32_u(b); w_i64_const(b, TAG_OBJ); w_i64_or(b);
        }
        w_global_get(b, rt.g_arg_sp); // argv
        w_i32_const(b, 0);            // argc
        w_i64_const(b, JS_UNDEF);     // new_target
        w_call(b, rt.js_wasm_funcs[0]);
        w_drop(b);
        w_call(b, rt.fn_promise_drain);
    w_end(b);
    w_br(b, 1); // normal completion -> exit cleanly
    w_end(b);   // caught uncaught JS exception on stack!
    w_local_set(b, 1);
    // Reset arg_sp in case exception unwound mid-call.
    w_i32_const(b, rt.arg_stack_base); w_global_set(b, rt.g_arg_sp);
    w_i32_const(b, uncaught_ptr + 8); w_i32_const(b, 9); w_call(b, rt.fn_write_stderr);
    // Safely stringify caught exception (fallback if toString itself throws).
    w_block(b, WT_VOID);
    w_block(b, WT_I64);
    w_try_table_catch(b, WT_VOID, rt.tag_js_exn, 0);
        w_local_get(b, 1); w_call(b, rt.fn_to_str); w_local_set(b, 2);
    w_end(b);
    w_br(b, 1);
    w_end(b);
    w_drop(b);
    w_i64_const(b, TAG_STR | fallback_ptr); w_local_set(b, 2);
    w_end(b);
    w_local_get(b, 2); w_i32_wrap_i64(b); w_local_tee(b, 0);
    w_i32_const(b, 8); w_i32_add(b);
    w_local_get(b, 0); w_i32_load(b, 0);
    w_call(b, rt.fn_write_stderr);
    w_i32_const(b, nl_ptr + 8); w_i32_const(b, 1); w_call(b, rt.fn_write_stderr);
    w_i32_const(b, 1); w_call(b, rt.imp_proc_exit);
    w_end(b);

    wm_set_func_body(wm, rt.fn_start, 1, 2, 0, b[..]);
    if rt.dd_mode {
        // Emit dd_init() -> i32 (0 = ok, 1 = uncaught error stored in globalThis.__dd_last_error)
        {
            var bi: u8[>..] = [];
            // local i64: 0=exn, 1=sval
            w_i32_const(bi, rt.arg_stack_base); w_global_set(bi, rt.g_arg_sp);
            w_i32_const(bi, rt.heap_start); w_global_set(bi, rt.g_heap_ptr);
            w_call(bi, rt.fn_init_realm);
            w_block(bi, WT_VOID);
            w_block(bi, WT_I64);
            w_try_table_catch(bi, WT_VOID, rt.tag_js_exn, 0);
                w_i32_const(bi, 0);
                if ir.funcs[0].is_strict {
                    w_i64_const(bi, JS_UNDEF);
                } else {
                    w_global_get(bi, rt.g_global_obj); w_i64_extend_i32_u(bi); w_i64_const(bi, TAG_OBJ); w_i64_or(bi);
                }
                w_global_get(bi, rt.g_arg_sp);
                w_i32_const(bi, 0);
                w_i64_const(bi, JS_UNDEF);
                w_call(bi, rt.js_wasm_funcs[0]);
                w_drop(bi);
                w_call(bi, rt.fn_promise_drain);
            w_end(bi);
            w_i32_const(bi, 0); w_return(bi);
            w_end(bi);
            w_local_set(bi, 0);
            w_i32_const(bi, rt.arg_stack_base); w_global_set(bi, rt.g_arg_sp);
            w_block(bi, WT_VOID);
            w_block(bi, WT_I64);
            w_try_table_catch(bi, WT_VOID, rt.tag_js_exn, 0);
                w_local_get(bi, 0); w_call(bi, rt.fn_to_str); w_local_set(bi, 1);
            w_end(bi);
            w_br(bi, 1);
            w_end(bi);
            w_drop(bi);
            w_i64_const(bi, TAG_STR | fallback_ptr); w_local_set(bi, 1);
            w_end(bi);
            w_push_static_str(bi, wm, rt, m, "__dd_last_error");
            w_local_get(bi, 1);
            w_i32_const(bi, 0);
            w_call(bi, rt.fn_global_set);
            w_i32_const(bi, 1); w_return(bi);
            w_end(bi);
            w_i32_const(bi, 0);
            wm_set_func_body(wm, rt.fn_dd_init, 0, 2, 0, bi[..]);
        }
        // Emit dd_fetch(arg_ptr: i32, arg_len: i32) -> packed result (i64)
        {
            var bc: u8[>..] = [];
            // params: 0=arg_ptr, 1=arg_len
            // local i32: 2=sp; locals i64: 3=fn_val, 4=arg_val, 5=exn, 6=sval
            w_block(bc, WT_VOID);
            w_block(bc, WT_I64);
            w_try_table_catch(bc, WT_VOID, rt.tag_js_exn, 0);
                w_push_static_str(bc, wm, rt, m, "__dd_fetch");
                w_call(bc, rt.fn_global_get); w_local_set(bc, 3);
                w_local_get(bc, 0); w_local_get(bc, 1); w_call(bc, rt.fn_http_request); w_local_set(bc, 4);
                w_global_get(bc, rt.g_arg_sp); w_local_tee(bc, 2);
                w_local_get(bc, 4); w_i64_store(bc, 0);
                w_local_get(bc, 2); w_i32_const(bc, 8); w_i32_add(bc); w_global_set(bc, rt.g_arg_sp);
                w_local_get(bc, 3); w_i64_const(bc, JS_UNDEF); w_local_get(bc, 2); w_i32_const(bc, 1); w_i64_const(bc, JS_UNDEF);
                w_call(bc, rt.fn_call); w_drop(bc);
                w_local_get(bc, 2); w_global_set(bc, rt.g_arg_sp);
                w_call(bc, rt.fn_promise_drain);
            w_end(bc);
            // Preserve errors even when the worker also published a result.
            w_i32_const(bc, 1); w_call(bc, rt.fn_dd_result);
            w_i64_const(bc, 32); w_i64_shr_u(bc); w_i32_wrap_i64(bc);
            w_if(bc, WT_VOID); w_i64_const(bc, 0); w_return(bc); w_end(bc);
            w_i32_const(bc, 0); w_call(bc, rt.fn_dd_result); w_return(bc);
            w_end(bc);
            w_local_set(bc, 5);
            w_i32_const(bc, rt.arg_stack_base); w_global_set(bc, rt.g_arg_sp);
            w_block(bc, WT_VOID);
            w_block(bc, WT_I64);
            w_try_table_catch(bc, WT_VOID, rt.tag_js_exn, 0);
                w_local_get(bc, 5); w_call(bc, rt.fn_to_str); w_local_set(bc, 6);
            w_end(bc);
            w_br(bc, 1);
            w_end(bc);
            w_drop(bc);
            w_i64_const(bc, TAG_STR | fallback_ptr); w_local_set(bc, 6);
            w_end(bc);
            w_push_static_str(bc, wm, rt, m, "__dd_last_error");
            w_local_get(bc, 6);
            w_i32_const(bc, 0);
            w_call(bc, rt.fn_global_set);
            w_i64_const(bc, -1); w_return(bc);
            w_end(bc);
            w_i64_const(bc, 0);
            wm_set_func_body(wm, rt.fn_dd_fetch, 1, 4, 0, bc[..]);
        }
        // Emit dd_result(error: i32) -> i64 ((data_ptr) | (len << 32))
        {
            var bg: u8[>..] = [];
            // params: 0=error; local i32: 1=sptr; local i64: 2=val
            w_global_get(bg, rt.g_global_obj); w_i64_extend_i32_u(bg); w_i64_const(bg, TAG_OBJ); w_i64_or(bg);
            w_local_get(bg, 0);
            w_if(bg, WT_I64); w_push_static_str(bg, wm, rt, m, "__dd_last_error");
            w_else(bg); w_push_static_str(bg, wm, rt, m, "__dd_last_result"); w_end(bg);
            w_call(bg, rt.fn_prop_get); w_local_set(bg, 2);
            w_has_tag_local(bg, 2, TAG_ARR); w_local_get(bg, 0); w_i32_eqz(bg); w_i32_and(bg);
            w_if(bg, WT_VOID); w_local_get(bg, 2); w_call(bg, rt.fn_http_response); w_return(bg); w_end(bg);
            w_has_tag_local(bg, 2, TAG_STR);
            w_if(bg, WT_VOID);
                w_local_get(bg, 2); w_i32_wrap_i64(bg); w_local_tee(bg, 1);
                w_i32_const(bg, 8); w_i32_add(bg); w_i64_extend_i32_u(bg);
                w_local_get(bg, 1); w_i32_load(bg, 0); w_i64_extend_i32_u(bg);
                w_i64_const(bg, 32); w_i64_shl(bg); w_i64_or(bg);
                w_return(bg);
            w_end(bg);
            w_i64_const(bg, 0);
            wm_set_func_body(wm, rt.fn_dd_result, 1, 1, 0, bg[..]);
        }
    }
    wm.min_pages = ((rt.heap_start + 131072) + 65535) >> 16;
    if wm.min_pages < 4 { wm.min_pages = 4; }
}

// Main WebAssembly module codegen entrypoint (WASI standalone or dd worker host ABI).
const RNG_SEED: i64 = 88172645463325252;

// dd_state(save) captures or restores the numeric globals of an initialized
// realm. Only this helper can address the shadow globals. Table 0 contains
// immutable function references. A changed or occupied continuation table
// requires a fresh instance, since stacks are outside linear memory.
fn emit_dd_state(wm: WasmModule&, rt: const RtPlan&) {
    let f = wm_reserve_func(wm, rt.ty_i32_i32);
    wm_add_export(wm, "dd_state", DESC_FUNC, f);
    var b: u8[>..] = [];
    w_table_size(b, 1); w_i32_const(b, INITIAL_CONT_SLOTS); w_i32_eq(b);
    for i in INITIAL_CONT_SLOTS {
        w_i32_const(b, i); w_table_get(b, 1); w_ref_is_null(b); w_i32_and(b);
    }
    w_i32_eqz(b);
    w_if(b, WT_VOID); w_i32_const(b, 0); w_return(b); w_end(b);

    // Randomness must never be treated as replayable computation, even
    // during module initialization. Discard such realms after the call.
    w_global_get(b, rt.g_rng_state); w_i64_const(b, RNG_SEED); w_i64_ne(b);
    w_if(b, WT_VOID); w_i32_const(b, 0); w_return(b); w_end(b);
    let count = wm.globals.len;
    for i in count {
        if wm.globals[i].valtype == WT_I32 {
            let _ = wm_add_global_i32(wm, true, 0);
        } else {
            let _ = wm_add_global_i64(wm, true, 0);
        }
    }
    w_local_get(b, 0);
    w_if(b, WT_VOID);
        // Leave at least one page free for the request. Otherwise a small
        // allocation after a large initializer would grow memory on every
        // call, making the instance ineligible for reset.
        w_memory_size(b); w_i32_const(b, 16); w_i32_shl(b);
        w_global_get(b, rt.g_heap_ptr); w_i32_sub(b);
        w_i32_const(b, 65536); w_i32_lt_u(b);
        w_if(b, WT_VOID);
            w_i32_const(b, 1); w_memory_grow(b); w_drop(b);
        w_end(b);
        for i in count { w_global_get(b, i); w_global_set(b, count + i); }
    w_else(b);
        for i in count { w_global_get(b, count + i); w_global_set(b, i); }
    w_end(b);
    w_i32_const(b, 1);
    wm_set_func_body(wm, f, 0, 0, 0, b[..]);
}

fn codegen_module_ex(m: Model&, ir: const IrModule&, dd_mode: bool, out: u8[>..]&) {
    if !dd_mode && cg_is_minimal_wasi(ir) {
        cg_emit_minimal_wasi(m, ir, out);
        return;
    }

    var wm = WasmModule {};
    var rt = RtPlan {};
    rt.dd_mode = dd_mode;

    // 1. Register function types.
    var empty: u8[0] = [];
    var p_i32: u8[1] = [WT_I32];
    var p_i64: u8[1] = [WT_I64];
    var p_f64: u8[1] = [WT_F64];
    var p_i32_i32: u8[2] = [WT_I32, WT_I32];
    var p_i32_i64: u8[2] = [WT_I32, WT_I64];
    var p_i64_i32: u8[2] = [WT_I64, WT_I32];
    var p_i64_i64: u8[2] = [WT_I64, WT_I64];
    var p_f64_f64: u8[2] = [WT_F64, WT_F64];
    var p_i32_i32_i32: u8[3] = [WT_I32, WT_I32, WT_I32];
    var p_i32_i32_i64: u8[3] = [WT_I32, WT_I32, WT_I64];
    var p_i32_i64_i32: u8[3] = [WT_I32, WT_I64, WT_I32];
    var p_i64_i32_i64: u8[3] = [WT_I64, WT_I32, WT_I64];
    var p_i64_i64_i32: u8[3] = [WT_I64, WT_I64, WT_I32];
    var p_i64_i64_i64: u8[3] = [WT_I64, WT_I64, WT_I64];
    var p_i32x4: u8[4] = [WT_I32, WT_I32, WT_I32, WT_I32];
    var p_i32_i64_i64_i32: u8[4] = [WT_I32, WT_I64, WT_I64, WT_I32];
    var p_i64_i64_i64_i32: u8[4] = [WT_I64, WT_I64, WT_I64, WT_I32];
    var p_i64x4: u8[4] = [WT_I64, WT_I64, WT_I64, WT_I64];
    var p_js_fn: u8[5] = [WT_I32, WT_I64, WT_I32, WT_I32, WT_I64];
    var p_call: u8[5] = [WT_I64, WT_I64, WT_I32, WT_I32, WT_I64];
    var p_async_start: u8[5] = [WT_I32, WT_I32, WT_I64, WT_I32, WT_I32];
    var p_async_tramp: u8[6] = [WT_I32, WT_I32, WT_I64, WT_I32, WT_I32, WT_I64];
    var p_dd_bridge: u8[7] = [WT_I32, WT_I32, WT_I32, WT_I32, WT_I32, WT_I32, WT_I32];

    rt.ty_void_void = wm_add_type(wm, empty[..], empty[..]);
    let ty_void_i32 = wm_add_type(wm, empty[..], p_i32[..]);
    let ty_void_i64 = wm_add_type(wm, empty[..], p_i64[..]);
    let ty_i32_void = wm_add_type(wm, p_i32[..], empty[..]);
    let ty_i64_void = wm_add_type(wm, p_i64[..], empty[..]);
    rt.ty_exn_tag = ty_i64_void;
    rt.ty_i32_i32 = wm_add_type(wm, p_i32[..], p_i32[..]);
    let ty_i32_i64 = wm_add_type(wm, p_i32[..], p_i64[..]);
    let ty_i32_f64 = wm_add_type(wm, p_i32[..], p_f64[..]);
    rt.ty_i32_i32_void = wm_add_type(wm, p_i32_i32[..], empty[..]);
    let ty_i32_i64_void = wm_add_type(wm, p_i32_i64[..], empty[..]);
    rt.ty_i64_i64 = wm_add_type(wm, p_i64[..], p_i64[..]);
    rt.ty_i64_i32 = wm_add_type(wm, p_i64[..], p_i32[..]);
    rt.ty_i64_f64 = wm_add_type(wm, p_i64[..], p_f64[..]);
    rt.ty_f64_i64 = wm_add_type(wm, p_f64[..], p_i64[..]);
    rt.ty_f64_f64 = wm_add_type(wm, p_f64[..], p_f64[..]);
    rt.ty_f64_f64_f64 = wm_add_type(wm, p_f64_f64[..], p_f64[..]);
    rt.ty_i64_i64_i64 = wm_add_type(wm, p_i64_i64[..], p_i64[..]);
    rt.ty_i64_i64_i32 = wm_add_type(wm, p_i64_i64[..], p_i32[..]);
    let ty_i64_i32_i64 = wm_add_type(wm, p_i64_i32[..], p_i64[..]);
    let ty_i64_i32_i64_void = wm_add_type(wm, p_i64_i32_i64[..], empty[..]);
    let ty_i32_i64_i32_void = wm_add_type(wm, p_i32_i64_i32[..], empty[..]);
    rt.ty_i32_i32_i32 = wm_add_type(wm, p_i32_i32[..], p_i32[..]);
    let ty_i32_i32_i64 = wm_add_type(wm, p_i32_i32[..], p_i64[..]);
    rt.ty_i32_i64_i32 = wm_add_type(wm, p_i32_i64[..], p_i32[..]);
    let ty_i32_i32_i64_void = wm_add_type(wm, p_i32_i32_i64[..], empty[..]);
    let ty_i64_i64_i32_void = wm_add_type(wm, p_i64_i64_i32[..], empty[..]);
    let ty_i64_i64_i64_i64 = wm_add_type(wm, p_i64_i64_i64[..], p_i64[..]);
    let ty_i32_i32_i32_i32 = wm_add_type(wm, p_i32_i32_i32[..], p_i32[..]);
    rt.ty_str_slice = wm_add_type(wm, p_i32_i32_i32[..], p_i64[..]);
    let ty_fd_write = wm_add_type(wm, p_i32x4[..], p_i32[..]);
    let ty_clock = wm_add_type(wm, p_i32_i64_i32[..], p_i32[..]);
    rt.ty_new_fn = wm_add_type(wm, p_i32x4[..], p_i64[..]);
    rt.ty_i32_i64_i64_i32_i64 = wm_add_type(wm, p_i32_i64_i64_i32[..], empty[..]);
    rt.ty_i64_i64_i64_i32_i64 = wm_add_type(wm, p_i64_i64_i64_i32[..], p_i64[..]);
    let ty_call_spread = wm_add_type(wm, p_i64x4[..], p_i64[..]);
    rt.ty_js_fn = wm_add_type(wm, p_js_fn[..], p_i64[..]);
    rt.ty_builtin = rt.ty_js_fn;
    rt.ty_call = wm_add_type(wm, p_call[..], p_i64[..]);
    let ty_async_start = wm_add_type(wm, p_async_start[..], p_i64[..]);
    let ty_dd_bridge = wm_add_type(wm, p_dd_bridge[..], p_i32[..]);
    // Stack-switching types: async trampoline continuation, await tag, resume continuation!
    rt.ty_async_fn = wm_add_type(wm, p_async_tramp[..], empty[..]);
    rt.ct_async = wm_add_cont_type(wm, rt.ty_async_fn);
    let ty_await_tag = wm_add_type(wm, p_i64[..], p_i64_i32[..]);
    rt.ty_resume_fn = wm_add_type(wm, p_i64_i32[..], empty[..]);
    rt.ct_resume = wm_add_cont_type(wm, rt.ty_resume_fn);
    var res_on_suspend: u8[>..] = [];
    res_on_suspend.push(WT_I64);
    res_on_suspend.push(0x63);
    wb_s32(res_on_suspend, rt.ct_resume);
    rt.ty_on_suspend_blk = wm_add_type_raw(wm, 0, empty[..], 2, res_on_suspend[..]);
    let ty_async_attach = wm_add_type_raw(wm, 2, res_on_suspend[..], 0, empty[..]);
    wm.cont_table_type_idx = rt.ct_resume;

    // 2. Register WASI Preview 1 imports (+ dd::bridge_read when dd_mode).
    rt.imp_fd_write = wm_add_import_func(wm, "wasi_snapshot_preview1", "fd_write", ty_fd_write);
    rt.imp_proc_exit = wm_add_import_func(wm, "wasi_snapshot_preview1", "proc_exit", ty_i32_void);
    rt.imp_clock_time_get = wm_add_import_func(wm, "wasi_snapshot_preview1", "clock_time_get", ty_clock);
    if dd_mode {
        rt.imp_dd_bridge_read = wm_add_import_func(wm, "dd", "bridge_read", rt.ty_i32_i32_void);
    }

    // 3. Register JS exception tag & stack-switching await tag.
    rt.tag_js_exn = wm_add_tag(wm, rt.ty_exn_tag);
    rt.tag_await = wm_add_tag(wm, ty_await_tag);
    if dd_mode { rt.tag_dd_bridge = wm_add_tag(wm, ty_dd_bridge); }

    // 4. Register runtime globals.
    rt.g_heap_ptr = wm_add_global_i32(wm, true, 0);
    rt.g_arg_sp = wm_add_global_i32(wm, true, 0);
    rt.g_global_obj = wm_add_global_i32(wm, true, 0);
    rt.g_obj_proto = wm_add_global_i32(wm, true, 0);
    rt.g_arr_proto = wm_add_global_i32(wm, true, 0);
    rt.g_fn_proto = wm_add_global_i32(wm, true, 0);
    rt.g_str_proto = wm_add_global_i32(wm, true, 0);
    rt.g_num_proto = wm_add_global_i32(wm, true, 0);
    rt.g_bool_proto = wm_add_global_i32(wm, true, 0);
    rt.g_err_proto = wm_add_global_i32(wm, true, 0);
    rt.g_type_err_proto = wm_add_global_i32(wm, true, 0);
    rt.g_ref_err_proto = wm_add_global_i32(wm, true, 0);
    rt.g_range_err_proto = wm_add_global_i32(wm, true, 0);
    rt.g_syntax_err_proto = wm_add_global_i32(wm, true, 0);
    rt.g_uri_err_proto = wm_add_global_i32(wm, true, 0);
    rt.g_eval_err_proto = wm_add_global_i32(wm, true, 0);
    rt.g_map_proto = wm_add_global_i32(wm, true, 0);
    rt.g_set_proto = wm_add_global_i32(wm, true, 0);
    rt.g_regex_proto = wm_add_global_i32(wm, true, 0);
    rt.g_promise_proto = wm_add_global_i32(wm, true, 0);
    rt.g_date_proto = wm_add_global_i32(wm, true, 0);
    rt.g_abuf_proto = wm_add_global_i32(wm, true, 0);
    rt.g_tarr_proto = wm_add_global_i32(wm, true, 0);
    rt.g_next_sym_id = wm_add_global_i32(wm, true, 16);
    rt.g_rng_state = wm_add_global_i64(wm, true, RNG_SEED);
    rt.g_microtasks = wm_add_global_i32(wm, true, 0);

    // 5. Reserve all runtime & compiled JS functions.
    rt.fn_start = wm_reserve_func(wm, rt.ty_void_void);
    rt.fn_alloc = wm_reserve_func(wm, rt.ty_i32_i32);
    rt.fn_write_bytes = wm_reserve_func(wm, rt.ty_i32_i32_void);
    rt.fn_write_stderr = wm_reserve_func(wm, rt.ty_i32_i32_void);
    rt.fn_box_f64 = wm_reserve_func(wm, rt.ty_f64_i64);
    rt.fn_to_bool = wm_reserve_func(wm, rt.ty_i64_i32);
    rt.fn_to_prim = wm_reserve_func(wm, ty_i64_i32_i64);
    rt.fn_str_to_num = wm_reserve_func(wm, ty_i32_f64);
    rt.fn_to_num = wm_reserve_func(wm, rt.ty_i64_f64);
    rt.fn_num_to_str = wm_reserve_func(wm, rt.ty_f64_i64);
    rt.fn_to_str = wm_reserve_func(wm, rt.ty_i64_i64);
    rt.fn_print_val = wm_reserve_func(wm, ty_i64_void);
    rt.fn_typeof = wm_reserve_func(wm, rt.ty_i64_i64);
    rt.fn_fmod_f64 = wm_reserve_func(wm, rt.ty_f64_f64_f64);
    rt.fn_exp_f64 = wm_reserve_func(wm, rt.ty_f64_f64);
    rt.fn_log_f64 = wm_reserve_func(wm, rt.ty_f64_f64);
    rt.fn_pow_f64 = wm_reserve_func(wm, rt.ty_f64_f64_f64);
    rt.fn_sin_f64 = wm_reserve_func(wm, rt.ty_f64_f64);
    rt.fn_cos_f64 = wm_reserve_func(wm, rt.ty_f64_f64);
    rt.fn_atan_f64 = wm_reserve_func(wm, rt.ty_f64_f64);
    rt.fn_add = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_sub = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_mul = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_div = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_mod = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_exp = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_shl = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_sar = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_shr = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_band = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_bor = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_bxor = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_seq = wm_reserve_func(wm, rt.ty_i64_i64_i32);
    rt.fn_eq = wm_reserve_func(wm, rt.ty_i64_i64_i32);
    rt.fn_lt = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_le = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_gt = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_ge = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_throw_err = wm_reserve_func(wm, ty_i32_i64_void);
    rt.fn_throw_unsupported_eval = wm_reserve_func(wm, rt.ty_void_void);
    rt.fn_check_tdz = wm_reserve_func(wm, rt.ty_i64_i64);

    rt.fn_str_alloc = wm_reserve_func(wm, ty_i32_i32_i64);
    rt.fn_str_concat = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_str_eq = wm_reserve_func(wm, rt.ty_i32_i32_i32);
    rt.fn_str_cmp = wm_reserve_func(wm, rt.ty_i32_i32_i32);
    rt.fn_str_slice = wm_reserve_func(wm, rt.ty_str_slice);
    rt.fn_str_index_of = wm_reserve_func(wm, ty_i32_i32_i32_i32);

    rt.fn_new_obj = wm_reserve_func(wm, ty_i32_i64);
    rt.fn_prop_find_own = wm_reserve_func(wm, rt.ty_i32_i64_i32);
    rt.fn_prop_def_raw = wm_reserve_func(wm, rt.ty_i32_i64_i64_i32_i64);
    rt.fn_prop_get = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_prop_set = wm_reserve_func(wm, rt.ty_i64_i64_i64_i32_i64);
    rt.fn_prop_del = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_new_arr = wm_reserve_func(wm, ty_i32_i64);
    rt.fn_arr_set = wm_reserve_func(wm, ty_i32_i32_i64_void);
    rt.fn_arr_push = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_arr_slice = wm_reserve_func(wm, ty_i64_i32_i64);
    rt.fn_iter_to_arr = wm_reserve_func(wm, rt.ty_i64_i64);
    rt.fn_arr_spread = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_keys_arr = wm_reserve_func(wm, rt.ty_i64_i64);
    rt.fn_obj_spread = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_obj_rest = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_in = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_instanceof = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_new_fn = wm_reserve_func(wm, rt.ty_new_fn);
    rt.fn_call = wm_reserve_func(wm, rt.ty_call);
    rt.fn_call_spread = wm_reserve_func(wm, ty_call_spread);
    rt.fn_new = wm_reserve_func(wm, rt.ty_call);
    rt.fn_new_spread = wm_reserve_func(wm, ty_call_spread);
    rt.fn_class_init = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_global_get = wm_reserve_func(wm, rt.ty_i64_i64);
    rt.fn_global_set = wm_reserve_func(wm, ty_i64_i64_i32_void);
    rt.fn_global_decl = wm_reserve_func(wm, ty_i64_void);
    rt.fn_global_typeof = wm_reserve_func(wm, rt.ty_i64_i64);
    rt.fn_bigint_from_i64 = wm_reserve_func(wm, rt.ty_i64_i64);
    rt.fn_bigint_from_str = wm_reserve_func(wm, ty_i32_i64);
    rt.fn_bigint_to_str = wm_reserve_func(wm, rt.ty_i64_i64);

    rt.fn_json_stringify = wm_reserve_func(wm, rt.ty_i64_i64);
    rt.fn_json_parse = wm_reserve_func(wm, ty_i32_i32_i64);
    rt.fn_regex_new = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_regex_exec = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    rt.fn_promise_new = wm_reserve_func(wm, ty_void_i64);
    rt.fn_promise_resolve_val = wm_reserve_func(wm, rt.ty_i64_i64);
    rt.fn_promise_reject_val = wm_reserve_func(wm, rt.ty_i64_i64);
    rt.fn_promise_settle = wm_reserve_func(wm, ty_i64_i32_i64_void);
    rt.fn_promise_then = wm_reserve_func(wm, ty_i64_i64_i64_i64);
    rt.fn_promise_drain = wm_reserve_func(wm, rt.ty_void_void);
    rt.fn_async_trampoline = wm_reserve_func(wm, rt.ty_async_fn);
    wm.decl_funcs.push(rt.fn_async_trampoline);
    rt.fn_async_attach = wm_reserve_func(wm, ty_async_attach);
    rt.fn_async_start = wm_reserve_func(wm, ty_async_start);
    rt.fn_async_resume = wm_reserve_func(wm, ty_i32_i64_i32_void);
    rt.fn_await = wm_reserve_func(wm, rt.ty_i64_i64);
    if dd_mode {
        rt.fn_dd_init = wm_reserve_func(wm, ty_void_i32);
        rt.fn_http_request = emit_http_request(wm, rt, ty_i32_i32_i64);
        rt.fn_http_response = emit_http_response(wm, rt);
        rt.fn_dd_fetch = wm_reserve_func(wm, ty_i32_i32_i64);
        rt.fn_dd_result = wm_reserve_func(wm, ty_i32_i64);
    }
    rt.fn_init_realm = wm_reserve_func(wm, rt.ty_void_void);
    rt.fn_call_builtin = wm_reserve_func(wm, rt.ty_builtin);

    // Reserve compiled JS functions and register all in the funcref table (ensuring table 0 is non-empty!).
    for fid in ir.funcs.len {
        let fidx = wm_reserve_func(wm, rt.ty_js_fn);
        let slot = wm_add_table_func(wm, fidx);
        rt.js_wasm_funcs.push(fidx);
        rt.js_table_slots.push(slot);
    }

    // 6. Exports.
    wm_add_export(wm, "memory", DESC_MEM, 0);
    wm_add_export(wm, "_start", DESC_FUNC, rt.fn_start);
    if dd_mode {
        wm_add_export(wm, "dd_alloc", DESC_FUNC, rt.fn_alloc);
        wm_add_export(wm, "dd_bridge", DESC_TAG, rt.tag_dd_bridge);
        wm_add_export(wm, "dd_init", DESC_FUNC, rt.fn_dd_init);
        wm_add_export(wm, "dd_fetch", DESC_FUNC, rt.fn_dd_fetch);
        wm_add_export(wm, "dd_result", DESC_FUNC, rt.fn_dd_result);
        wm_add_export(wm, "dd_drain", DESC_FUNC, rt.fn_promise_drain);
    }

    // 7. Emit all runtime helper bodies.
    emit_rt_alloc(wm, rt);
    emit_rt_write(wm, rt, rt.fn_write_bytes, 1);
    emit_rt_write(wm, rt, rt.fn_write_stderr, 2);
    emit_rt_box_f64(wm, rt);
    emit_rt_to_bool(wm, rt);
    emit_rt_to_prim(wm, rt, m);
    emit_rt_str_to_num(wm, rt);
    emit_rt_to_num(wm, rt, m);
    emit_rt_num_to_str(wm, rt, m);
    emit_rt_to_str(wm, rt, m);
    emit_rt_print_val(wm, rt);
    emit_rt_typeof(wm, rt, m);
    emit_rt_fmod_f64(wm, rt);
    emit_rt_exp_f64(wm, rt);
    emit_rt_log_f64(wm, rt);
    emit_rt_pow_f64(wm, rt);
    emit_rt_sin_f64(wm, rt);
    emit_rt_cos_f64(wm, rt);
    emit_rt_atan_f64(wm, rt);
    emit_rt_add(wm, rt, m);
    emit_rt_num_binop(wm, rt, m, rt.fn_sub, 0);
    emit_rt_num_binop(wm, rt, m, rt.fn_mul, 1);
    emit_rt_num_binop(wm, rt, m, rt.fn_div, 2);
    emit_rt_num_binop(wm, rt, m, rt.fn_mod, 3);
    emit_rt_num_binop(wm, rt, m, rt.fn_exp, 4);
    emit_rt_bit_binop(wm, rt, rt.fn_shl, 0);
    emit_rt_bit_binop(wm, rt, rt.fn_sar, 1);
    emit_rt_bit_binop(wm, rt, rt.fn_shr, 2);
    emit_rt_bit_binop(wm, rt, rt.fn_band, 3);
    emit_rt_bit_binop(wm, rt, rt.fn_bor, 4);
    emit_rt_bit_binop(wm, rt, rt.fn_bxor, 5);
    emit_rt_seq(wm, rt);
    emit_rt_eq(wm, rt);
    emit_rt_relop(wm, rt, rt.fn_lt, 0);
    emit_rt_relop(wm, rt, rt.fn_le, 1);
    emit_rt_relop(wm, rt, rt.fn_gt, 2);
    emit_rt_relop(wm, rt, rt.fn_ge, 3);
    emit_rt_throw_err(wm, rt, m);
    emit_rt_throw_unsupported_eval(wm, rt, m);
    emit_rt_check_tdz(wm, rt, m);

    emit_rt_str_alloc(wm, rt);
    emit_rt_str_concat(wm, rt);
    emit_rt_str_eq(wm, rt);
    emit_rt_str_cmp(wm, rt);
    emit_rt_str_slice(wm, rt);
    emit_rt_str_index_of(wm, rt);
    emit_rt_new_obj(wm, rt);
    emit_rt_prop_find_own(wm, rt);
    emit_rt_prop_def_raw(wm, rt);
    emit_rt_prop_get(wm, rt, m);
    emit_rt_prop_set(wm, rt, m);
    emit_rt_prop_del(wm, rt);
    emit_rt_new_arr(wm, rt);
    emit_rt_arr_set(wm, rt);
    emit_rt_arr_push(wm, rt);
    emit_rt_arr_slice(wm, rt);
    emit_rt_iter_to_arr(wm, rt, m);
    emit_rt_arr_spread(wm, rt);
    emit_rt_keys_arr(wm, rt);
    emit_rt_obj_spread(wm, rt);
    emit_rt_obj_rest(wm, rt);
    emit_rt_in(wm, rt, m);
    emit_rt_instanceof(wm, rt, m);
    emit_rt_new_fn(wm, rt, m);
    emit_rt_call(wm, rt, m);
    emit_rt_call_spread(wm, rt);
    emit_rt_new(wm, rt, m);
    emit_rt_new_spread(wm, rt);
    emit_rt_class_init(wm, rt, m);
    emit_rt_globals(wm, rt, m);
    emit_rt_bigint(wm, rt, m);

    emit_rt_json_stringify(wm, rt, m);
    emit_rt_json_parse(wm, rt, m);
    emit_rt_regex_new(wm, rt, m);
    emit_rt_regex_exec(wm, rt, m);
    emit_rt_promises(wm, rt, m);
    emit_rt_init_realm(wm, rt, m);
    emit_rt_call_builtin(wm, rt, m);

    // 8. Emit all compiled JavaScript functions.
    for fid in ir.funcs.len {
        cg_emit_func(wm, rt, m, ir, fid);
    }

    // 9. Emit `_start` last (after all static string data segments are placed!).
    cg_emit_start(wm, rt, m, ir);
    if dd_mode { emit_dd_state(wm, rt); }

    // 10. Serialize final WebAssembly binary!
    wm_emit(wm, out);
}

fn codegen_module(m: Model&, ir: const IrModule&, out: u8[>..]&) {
    codegen_module_ex(m, ir, false, out);
}

fn codegen_dd_worker(m: Model&, ir: const IrModule&, out: u8[>..]&) {
    codegen_module_ex(m, ir, true, out);
}

// One-shot helper: compile JS source into a dd-ABI Wasm 3.0 binary!
fn compile_dd_worker_js(src: const u8[:], source_start: i64, out_wasm: u8[>..]&, out_err: u8[>..]&) -> bool {
    var m = Model {};
    model_init(m);
    m.src.append(src);
    var opts = CompileOptions {};
    m.source_start = source_start;
    opts.is_module = true;
    var a = Ast {};
    parse_program(m, a, opts);
    if m.has_error {
        model_format_diags(m, out_err);
        return false;
    }
    // Scriptw currently parses static imports without linking them. Do not
    // silently execute a partially linked worker.
    var has_default = false;
    for stmt in a.stmts {
        if stmt.kind == STMT_IMPORT || stmt.kind == STMT_EXPORT_NAMED {
            out_err.append("Scriptw requires a bundled worker without imports or re-exports");
            return false;
        }
        if stmt.kind == STMT_EXPORT_DEFAULT {
            if has_default || (stmt.flags & SF_EXPORT_STMT) != 0 {
                out_err.append("Scriptw expects one default export expression");
                return false;
            }
            has_default = true;
        }
    }
    if !has_default {
        out_err.append("Scriptw worker must export default { fetch() { ... } }");
        return false;
    }
    check_early_errors(m, a);
    if m.has_error {
        model_format_diags(m, out_err);
        return false;
    }
    var r = Res {};
    resolve_program(a, r);
    if m.has_error {
        model_format_diags(m, out_err);
        return false;
    }
    var ir = IrModule {};
    lower_program(m, a, r, ir);
    optimize_ir(m, ir);
    codegen_dd_worker(m, ir, out_wasm);
    return true;
}
