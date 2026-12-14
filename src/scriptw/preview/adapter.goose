namespace sw;
import std;
import scriptw.model;
import scriptw.ir;
import scriptw.wasm_enc;
import scriptw.rt_layout;
import scriptw.rt_core;
import scriptw.rt_embed;
import scriptw.http;

// dd uses Scriptw's WASI helpers and job queue. The binary HTTP
// entry points and host suspension tag replace the string-only call ABI.
const BI_DD_BRIDGE: i64 = 2048;

fn dd_imports(wm: WasmModule&, rt: RtPlan&) {
    var params: u8[7] = [WT_I32, WT_I32, WT_I32, WT_I32, WT_I32, WT_I32, WT_I32];
    var result: u8[1] = [WT_I32];
    let ty = wm_add_type(wm, params[..], result[..]);
    rt.imp_dd_bridge_read = wm_add_import_func(wm, "dd", "bridge_read", rt.ty_i32_i32_void);
    rt.tag_dd_bridge = wm_add_tag(wm, ty);
    wm_add_export(wm, "dd_bridge", DESC_TAG, rt.tag_dd_bridge);
}

fn dd_bridge(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&) {
    w_bi_case(b, BI_DD_BRIDGE);
        // Suspend to Goose with the operation and three (pointer, length) pairs.
        w_bi_arg(b, 0); w_call(b, rt.fn_to_num); w_i32_trunc_sat_f64_s(b);
        for k in 3 {
            w_bi_arg(b, k + 1); w_local_tee(b, 15);
            w_i64_const(b, JS_UNDEF); w_i64_eq(b);
            w_local_get(b, 15); w_i64_const(b, JS_NULL); w_i64_eq(b); w_i32_or(b);
            w_if(b, WT_VOID);
                w_i32_const(b, 0); w_local_set(b, 9);
                w_i32_const(b, 0); w_local_set(b, 10);
            w_else(b);
                w_local_get(b, 15); w_call(b, rt.fn_to_str); w_i32_wrap_i64(b); w_local_tee(b, 13);
                w_i32_const(b, 8); w_i32_add(b); w_local_set(b, 9);
                w_local_get(b, 13); w_i32_load(b, 0); w_local_set(b, 10);
            w_end(b);
            w_local_get(b, 9);
            w_local_get(b, 10);
        }
        w_suspend(b, rt.tag_dd_bridge); w_local_tee(b, 8);
        w_i32_const(b, -1); w_i32_eq(b); w_if(b, WT_VOID); w_i64_const(b, JS_UNDEF); w_return(b); w_end(b);
        w_local_get(b, 8); w_i32_const(b, -2); w_i32_eq(b); w_if(b, WT_VOID); w_i64_const(b, JS_NULL); w_return(b); w_end(b);
        w_local_get(b, 8); w_i32_const(b, -3); w_i32_eq(b); w_if(b, WT_VOID); w_i64_const(b, JS_FALSE); w_return(b); w_end(b);
        w_local_get(b, 8); w_i32_const(b, -4); w_i32_eq(b); w_if(b, WT_VOID); w_i64_const(b, JS_TRUE); w_return(b); w_end(b);
        w_local_get(b, 8); w_i32_const(b, 0); w_i32_le_s(b);
        w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, ""); w_return(b); w_end(b);
        w_local_get(b, 8); w_call(b, rt.fn_alloc); w_local_tee(b, 9);
        w_local_get(b, 8); w_call(b, rt.imp_dd_bridge_read);
        w_local_get(b, 9); w_local_get(b, 8); w_call(b, rt.fn_str_alloc);
        w_return(b);
    w_end(b);
}

fn dd_exports(wm: WasmModule&, rt: RtPlan&, m: Model&, ir: const IrModule&, ty_fetch: i64, ty_result: i64) {
    var empty: u8[0] = [];
    var result: u8[1] = [WT_I32];
    let ty_init = wm_add_type(wm, empty[..], result[..]);
    let init = wm_reserve_func(wm, ty_init);
    let fetch = wm_reserve_func(wm, ty_fetch);
    let get_result = wm_reserve_func(wm, ty_result);
    let request = emit_http_request(wm, rt, ty_fetch);
    let response = emit_http_response(wm, rt);
    wm_add_export(wm, "dd_alloc", DESC_FUNC, rt.fn_alloc);
    wm_add_export(wm, "dd_init", DESC_FUNC, init);
    wm_add_export(wm, "dd_fetch", DESC_FUNC, fetch);
    wm_add_export(wm, "dd_result", DESC_FUNC, get_result);
    let fallback_ptr = rt_static_str(wm, rt, m, "[object Object]");
    // Emit dd_init() -> i32 (0 = ok, 1 = uncaught error stored in globalThis.__dd_last_error)
    {
        var bi: u8[>..] = [];
        bi.append(rt.static_fills[..]);
        w_i32_const(bi, rt.heap_start); w_global_set(bi, rt.g_gc_end);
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
            drain_jobs(bi, rt);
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
        wm_set_func_body(wm, init, 0, 2, 0, bi[..]);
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
            w_local_get(bc, 0); w_local_get(bc, 1); w_call(bc, request); w_local_set(bc, 4);
            w_global_get(bc, rt.g_arg_sp); w_local_tee(bc, 2);
            w_local_get(bc, 4); w_i64_store(bc, 0);
            w_local_get(bc, 2); w_i32_const(bc, 8); w_i32_add(bc); w_global_set(bc, rt.g_arg_sp);
            w_local_get(bc, 3); w_i64_const(bc, JS_UNDEF); w_local_get(bc, 2); w_i32_const(bc, 1); w_i64_const(bc, JS_UNDEF);
            w_call(bc, rt.fn_call); w_drop(bc);
            w_local_get(bc, 2); w_global_set(bc, rt.g_arg_sp);
            drain_jobs(bc, rt);
        w_end(bc);
        // Preserve errors even when the worker also published a result.
        w_i32_const(bc, 1); w_call(bc, get_result);
        w_i64_const(bc, 32); w_i64_shr_u(bc); w_i32_wrap_i64(bc);
        w_if(bc, WT_VOID); w_i64_const(bc, 0); w_return(bc); w_end(bc);
        w_i32_const(bc, 0); w_call(bc, get_result); w_return(bc);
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
        wm_set_func_body(wm, fetch, 1, 4, 0, bc[..]);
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
        w_if(bg, WT_VOID); w_local_get(bg, 2); w_call(bg, response); w_return(bg); w_end(bg);
        w_has_tag_local(bg, 2, TAG_STR);
        w_if(bg, WT_VOID);
            w_local_get(bg, 2); w_i32_wrap_i64(bg); w_local_tee(bg, 1);
            w_i32_const(bg, 8); w_i32_add(bg); w_i64_extend_i32_u(bg);
            w_local_get(bg, 1); w_i32_load(bg, 0); w_i64_extend_i32_u(bg);
            w_i64_const(bg, 32); w_i64_shl(bg); w_i64_or(bg);
            w_return(bg);
        w_end(bg);
        w_i64_const(bg, 0);
        wm_set_func_body(wm, get_result, 1, 1, 0, bg[..]);
    }
    // Describe the immutable ranges once per fresh instance. A zero
    // terminates the list. Each other result packs the length and offset.
    var tables: u8[>..] = [];
    for i in wm.lookup_tables.len {
        let span = wm.lookup_tables[i];
        w_local_get(tables, 0); w_i32_const(tables, i); w_i32_eq(tables);
        w_if(tables, WT_VOID);
            w_i64_const(tables, (span.len << 32) | span.offset); w_return(tables);
        w_end(tables);
    }
    w_i64_const(tables, 0);
    embed_export(wm, "dd_lookup_table", ty_result, 0, 0, tables[..]);
    emit_dd_state(wm, rt);
}

fn emit_dd_state(wm: WasmModule&, rt: const RtPlan&) {
    let f = wm_reserve_func(wm, rt.ty_i32_i32);
    wm_add_export(wm, "dd_state", DESC_FUNC, f);
    var b: u8[>..] = [];
    w_global_get(b, rt.g_wait_head);
    w_global_get(b, rt.g_trace_depth); w_i32_or(b);
    w_global_get(b, rt.g_gc_running); w_i32_or(b);
    w_if(b, WT_VOID); w_i32_const(b, 0); w_return(b); w_end(b);
    // Randomness must never be treated as replayable computation, even
    // during module initialization. Discard such realms after the call.
    w_global_get(b, rt.g_rng_state); w_i64_const(b, 88172645463325252); w_i64_ne(b);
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
