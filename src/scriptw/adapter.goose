namespace sw;
import std;
import scriptw.model;
import scriptw.ir;
import scriptw.wasm_enc;
import scriptw.rt_layout;
import scriptw.rt_core;
import scriptw.rt_embed;
import scriptw.http;
import scriptw.web;

// dd uses Scriptw's WASI helpers and job queue. The binary HTTP
// entry points and host suspension tag replace the string-only call ABI.
fn dd_imports(wm: WasmModule&, rt: RtPlan&) {
    var params: u8[7] = [WT_I32, WT_I32, WT_I32, WT_I32, WT_I32, WT_I32, WT_I32];
    var result: u8[1] = [WT_I32];
    let ty = wm_add_type(wm, params[..], result[..]);
    rt.imp_dd_bridge_read = wm_add_import_func(wm, "dd", "bridge_read", rt.ty_i32_i32_void);
    rt.tag_dd_bridge = wm_add_tag(wm, ty);
    wm_add_export(wm, "dd_bridge", DESC_TAG, rt.tag_dd_bridge);
}

fn dd_exports(wm: WasmModule&, rt: RtPlan&, m: Model&, ir: const IrModule&, ty_fetch: i64, ty_result: i64) {
    var empty: u8[0] = [];
    var result: u8[1] = [WT_I32];
    let ty_init = wm_add_type(wm, empty[..], result[..]);
    let init = wm_reserve_func(wm, ty_init);
    let fetch = wm_reserve_func(wm, ty_fetch);
    let get_result = wm_reserve_func(wm, ty_result);
    // Collect between invocations before allocating the next input. The
    // normal 8 MiB job threshold still applies within a large fetch. At this
    // boundary the previous request's temporary buffers are no longer live.
    var alloc: u8[>..] = [];
    w_global_get(alloc, rt.g_heap_ptr); w_global_get(alloc, rt.g_gc_end); w_i32_sub(alloc);
    w_global_get(alloc, rt.g_gc_reused); w_i32_add(alloc);
    w_i32_const(alloc, 6 << 20); w_i32_ge_u(alloc);
    w_if(alloc, WT_VOID); w_call(alloc, rt.fn_gc_collect); drain_jobs(alloc, rt); w_end(alloc);
    w_local_get(alloc, 0); w_call(alloc, rt.fn_alloc);
    embed_export(wm, "dd_alloc", rt.ty_i32_i32, 0, 0, alloc[..]);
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
            web_check_handler(bi, wm, rt, m);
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
    emit_web_exports(wm, rt, m, fetch, get_result, fallback_ptr);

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
    // Warm instances keep their RNG and heap. Leave at least half the
    // 64 MiB limit available for the next invocation.
    w_local_get(b, 0); w_i32_const(b, 2); w_i32_eq(b);
    w_if(b, WT_VOID);
        w_memory_size(b); w_i32_const(b, 512); w_i32_le_u(b); w_return(b);
    w_end(b);
    // Randomness must never be treated as replayable computation, even
    // during module initialization. Discard such realms after the call.
    w_global_get(b, rt.g_rng_state); w_i64_const(b, 88172645463325252); w_i64_ne(b);
    w_if(b, WT_VOID); w_i32_const(b, 0); w_return(b); w_end(b);
    // Scriptw stores primitive constants in immutable Wasm globals.
    // Allocate shadow slots only for globals we can restore.
    let count = wm.globals.len;
    var mutable_globals: i64[>..] = [];
    for i in count {
        if !wm.globals[i].mutable { continue; }
        mutable_globals.push(i);
        if wm.globals[i].valtype == WT_I32 {
            let _ = wm_add_global_i32(wm, true, 0);
        } else {
            let _ = wm_add_global_i64(wm, true, 0);
        }
    }
    // Only the scalar globals of a deterministic Scriptw realm can be
    // transferred. Keep the instance's actual shadow cells private too.
    var scalars = wm.globals.len;
    for g in wm.globals {
        if g.valtype != WT_I32 && g.valtype != WT_I64 { scalars = 0; }
    }
    w_local_get(b, 0); w_i32_const(b, 3); w_i32_eq(b);
    w_if(b, WT_VOID); w_i32_const(b, scalars); w_return(b); w_end(b);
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
        for id, i in mutable_globals { w_global_get(b, id); w_global_set(b, count + i); }
    w_else(b);
        for id, i in mutable_globals { w_global_get(b, count + i); w_global_set(b, id); }
    w_end(b);
    w_i32_const(b, 1);
    wm_set_func_body(wm, f, 0, 0, 0, b[..]);
}
