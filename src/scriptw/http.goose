namespace sw;
// Scriptw's direct HTTP ABI. Only generated Wasm knows the JS heap layout.
// Service calls use the same frame as direct HTTP.
import std;
import scriptw.model;
import scriptw.web;
import scriptw.wasm_enc;
import scriptw.rt_layout;
import scriptw.rt_core;

fn http_require(b: u8[>..]&) {
    w_i32_eqz(b); w_if(b, WT_VOID); w_unreachable(b); w_end(b);
}

// Leave a u32-length-prefixed field on the Wasm stack as a JS string.
// Locals 0 and 1 are cursor and end. Local 2 holds the field length.
fn http_read_field(b: u8[>..]&, rt: const RtPlan&) {
    w_local_get(b, 1); w_local_get(b, 0); w_i32_sub(b);
    w_i32_const(b, 4); w_i32_ge_u(b); http_require(b);
    w_local_get(b, 0); w_i32_load(b, 0); w_local_set(b, 2);
    w_local_get(b, 0); w_i32_const(b, 4); w_i32_add(b); w_local_set(b, 0);
    w_local_get(b, 1); w_local_get(b, 0); w_i32_sub(b);
    w_local_get(b, 2); w_i32_ge_u(b); http_require(b);
    w_local_get(b, 0); w_local_get(b, 2); w_call(b, rt.fn_str_alloc);
    w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_local_set(b, 0);
}

// Decode directly into the Request passed to fetch. Locals belong to
// emit_worker_fetch, with 4 = request, 5 = headers, 8 = field, 9 = pairs.
fn emit_http_request(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&, web: const WebRealm&) {
    w_local_get(b, 1); w_i32_const(b, 13); w_i32_ge_u(b); http_require(b);
    w_local_get(b, 0); w_i32_load8_u(b, 0); w_local_tee(b, 3); w_i32_const(b, 2); w_i32_le_u(b); http_require(b);
    w_local_get(b, 0); w_local_get(b, 1); w_i32_add(b); w_local_set(b, 1);
    w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
    w_global_get(b, web.request); w_call(b, rt.fn_new_obj); w_local_set(b, 4);
    for i in 3 {
        http_read_field(b, rt); w_local_set(b, 8);
        let key = if i == 0 { "method" } else if i == 1 { "url" } else { "_body" };
        if i == 2 {
            w_local_get(b, 3); w_i32_eqz(b);
            w_local_get(b, 8); w_i32_wrap_i64(b); w_i32_load(b, 0); w_i32_eqz(b); w_i32_and(b);
            w_if(b, WT_VOID); w_i64_const(b, JS_NULL); w_local_set(b, 8); w_end(b);
        }
        web_field(b, wm, rt, m, 4, key, 8);
    }
    w_i32_const(b, 8); w_call(b, rt.fn_new_arr); w_local_set(b, 9);
    w_block(b, WT_VOID); w_loop(b, WT_VOID);
        w_local_get(b, 0); w_local_get(b, 1); w_i32_eq(b); w_br_if(b, 1);
        w_local_get(b, 9); w_i32_const(b, 2); w_call(b, rt.fn_new_arr);
        for _ in 2 { http_read_field(b, rt); w_call(b, rt.fn_arr_push); }
        w_call(b, rt.fn_arr_push); w_drop(b);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_global_get(b, web.headers); w_call(b, rt.fn_new_obj); w_local_set(b, 5);
    web_field(b, wm, rt, m, 5, "pairs", 9);
    web_field(b, wm, rt, m, 4, "headers", 5);
    w_local_get(b, 3); w_i32_const(b, 2); w_i32_eq(b);
    w_if(b, WT_VOID);
        web_helper(b, wm, rt, m, "__dd_upload", 2, 4, -1); w_drop(b);
        w_i32_const(b, 0); w_local_set(b, 3);
    w_end(b);
}

// Check array tags and backing lengths even if a handler mutates Headers.pairs.
fn http_array(b: u8[>..]&, loc: i64, len: i64) {
    w_has_tag_local(b, loc, TAG_ARR); http_require(b);
    w_local_get(b, loc); w_i32_wrap_i64(b); w_i32_load(b, 24);
    if len >= 0 { w_i32_const(b, len); w_i32_eq(b); http_require(b); }
    else { w_local_set(b, 2); }
    w_local_get(b, loc); w_i32_wrap_i64(b); w_i32_load(b, 32);
}

// (response, buffered body) -> (byte length << 32) | pointer. Read properties
// once, then measure and copy the headers and body into one allocation.
fn emit_http_response(wm: WasmModule&, rt: RtPlan&, m: Model&) -> i64 {
    let f = wm_reserve_func(wm, rt.ty_i64_i64_i64);
    var b: u8[>..] = [];
    // i32: 2=count, 3=headers, 4=i, 5=pair, 6=length, 7=frame,
    // 8=cursor, 9=string, 10=size. i64: 11=value, 12=status.
    web_get(b, wm, rt, m, 0, "status"); w_local_set(b, 12);
    w_is_num_local(b, 12); http_require(b);
    web_get(b, wm, rt, m, 0, "headers"); w_local_set(b, 11);
    web_get(b, wm, rt, m, 11, "pairs"); w_local_set(b, 11);
    http_array(b, 11, -1); w_local_set(b, 3);
    w_i32_const(b, 8); w_local_set(b, 6);
    for pass in 2 {
        if pass == 1 {
            w_local_get(b, 6); w_call(b, rt.fn_alloc); w_local_tee(b, 7);
            w_local_get(b, 12); w_f64_reinterpret_i64(b); w_i32_trunc_sat_f64_u(b); w_i32_store(b, 0);
            w_local_get(b, 7); w_local_get(b, 2); w_i32_store(b, 4);
            w_local_get(b, 7); w_i32_const(b, 8); w_i32_add(b); w_local_set(b, 8);
        }
        w_i32_const(b, 0); w_local_set(b, 4);
        w_block(b, WT_VOID); w_loop(b, WT_VOID);
            w_local_get(b, 4); w_local_get(b, 2); w_i32_eq(b); w_br_if(b, 1);
            w_local_get(b, 3); w_local_get(b, 4); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
            w_i64_load(b, 0); w_local_set(b, 11);
            http_array(b, 11, 2); w_local_set(b, 5);
            for j in 2 {
                w_local_get(b, 5); w_i64_load(b, j * 8);
                http_write_field(b, pass == 1, true);
            }
            w_local_get(b, 4); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 4);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 1);
        http_write_field(b, pass == 1, false);
    }
    w_local_get(b, 6); w_i64_extend_i32_u(b); w_i64_const(b, 32); w_i64_shl(b);
    w_local_get(b, 7); w_i64_extend_i32_u(b); w_i64_or(b);
    wm_set_func_body(wm, f, 9, 2, 0, b[..]);
    return f;
}

fn http_write_field(b: u8[>..]&, copy: bool, prefix: bool) {
    w_local_set(b, 11);
    w_has_tag_local(b, 11, TAG_STR); http_require(b);
    w_local_get(b, 11); w_i32_wrap_i64(b); w_local_tee(b, 9); w_i32_load(b, 0); w_local_set(b, 10);
    if !copy {
        w_local_get(b, 6); w_local_get(b, 10); w_i32_add(b);
        if prefix { w_i32_const(b, 4); w_i32_add(b); }
        w_local_tee(b, 6); w_i32_const(b, 1 << 26); w_i32_le_u(b); http_require(b);
    } else {
        if prefix {
            w_local_get(b, 8); w_local_get(b, 10); w_i32_store(b, 0);
            w_local_get(b, 8); w_i32_const(b, 4); w_i32_add(b); w_local_set(b, 8);
        }
        w_local_get(b, 8); w_local_get(b, 9); w_i32_const(b, 8); w_i32_add(b);
        w_local_get(b, 10); w_memory_copy(b);
        w_local_get(b, 8); w_local_get(b, 10); w_i32_add(b); w_local_set(b, 8);
    }
}

// Both compiler versions return the binary response directly. dd_result is
// used only for the diagnostic after a failed initialization or invocation.
fn emit_web_exports(wm: WasmModule&, rt: RtPlan&, m: Model&, fetch: i64, get_result: i64, fallback: i64) {
    var b: u8[>..] = [];
    w_block(b, WT_I64);
    w_try_table_catch(b, WT_VOID, rt.tag_js_exn, 0);
        w_local_get(b, 0); w_local_get(b, 1); w_call(b, rt.fn_worker_fetch); w_return(b);
    w_end(b);
    w_unreachable(b); w_end(b);
    w_local_set(b, 2);
    w_i32_const(b, rt.arg_stack_base); w_global_set(b, rt.g_arg_sp);
    w_block(b, WT_VOID);
    w_block(b, WT_I64);
    w_try_table_catch(b, WT_VOID, rt.tag_js_exn, 0);
        w_local_get(b, 2); w_call(b, rt.fn_to_str); w_local_set(b, 2);
    w_end(b);
    w_br(b, 1);
    w_end(b);
    w_drop(b); w_i64_const(b, TAG_STR | fallback); w_local_set(b, 2);
    w_end(b);
    w_push_static_str(b, wm, rt, m, "__dd_last_error");
    w_local_get(b, 2); w_i32_const(b, 0); w_call(b, rt.fn_global_set);
    w_i64_const(b, -1);
    wm_set_func_body(wm, fetch, 0, 1, 0, b[..]);

    b.clear();
    w_global_get(b, rt.g_global_obj); w_i64_extend_i32_u(b); w_i64_const(b, TAG_OBJ); w_i64_or(b);
    w_push_static_str(b, wm, rt, m, "__dd_last_error"); w_call(b, rt.fn_prop_get); w_local_set(b, 2);
    w_has_tag_local(b, 2, TAG_STR);
    w_if(b, WT_I64);
        w_local_get(b, 2); w_i32_wrap_i64(b); w_local_tee(b, 1);
        w_i32_const(b, 8); w_i32_add(b); w_i64_extend_i32_u(b);
        w_local_get(b, 1); w_i32_load(b, 0); w_i64_extend_i32_u(b);
        w_i64_const(b, 32); w_i64_shl(b); w_i64_or(b);
    w_else(b); w_i64_const(b, 0); w_end(b);
    wm_set_func_body(wm, get_result, 1, 1, 0, b[..]);
}
