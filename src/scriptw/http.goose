namespace sw;
// Scriptw's direct HTTP ABI. Only generated Wasm knows the JS heap layout.
// Service calls still enter as JSON strings.
import std;
import scriptw.wasm_enc;
import scriptw.rt_layout;
import scriptw.rt_core;

fn http_require(b: u8[>..]&) {
    w_i32_eqz(b); w_if(b, WT_VOID); w_unreachable(b); w_end(b);
}

// Read a u32-length-prefixed byte string into the target array.
// Locals 0 and 1 are cursor and end. Local 2 holds the field length.
fn http_read_field(b: u8[>..]&, rt: const RtPlan&, target: i64) {
    w_local_get(b, 1); w_local_get(b, 0); w_i32_sub(b);
    w_i32_const(b, 4); w_i32_ge_u(b); http_require(b);
    w_local_get(b, 0); w_i32_load(b, 0); w_local_set(b, 2);
    w_local_get(b, 0); w_i32_const(b, 4); w_i32_add(b); w_local_set(b, 0);
    w_local_get(b, 1); w_local_get(b, 0); w_i32_sub(b);
    w_local_get(b, 2); w_i32_ge_u(b); http_require(b);
    w_local_get(b, target); w_local_get(b, 0); w_local_get(b, 2);
    w_call(b, rt.fn_str_alloc); w_call(b, rt.fn_arr_push); w_drop(b);
    w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_local_set(b, 0);
}

// (ptr, len) -> [method, url, body, [[name, value], ...]] or service string.
fn emit_http_request(wm: WasmModule&, rt: const RtPlan&, ty: i64) -> i64 {
    let f = wm_reserve_func(wm, ty);
    var b: u8[>..] = [];
    w_local_get(b, 0); w_i32_load8_u(b, 0);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_local_get(b, 1); w_call(b, rt.fn_str_alloc); w_return(b);
    w_end(b);
    w_local_get(b, 0); w_local_get(b, 1); w_i32_add(b); w_local_set(b, 1);
    w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
    w_i32_const(b, 4); w_call(b, rt.fn_new_arr); w_local_set(b, 3);
    for _ in 3 { http_read_field(b, rt, 3); }
    w_i32_const(b, 8); w_call(b, rt.fn_new_arr); w_local_set(b, 4);
    w_block(b, WT_VOID); w_loop(b, WT_VOID);
        w_local_get(b, 0); w_local_get(b, 1); w_i32_eq(b); w_br_if(b, 1);
        w_i32_const(b, 2); w_call(b, rt.fn_new_arr); w_local_set(b, 5);
        for _ in 2 { http_read_field(b, rt, 5); }
        w_local_get(b, 4); w_local_get(b, 5); w_call(b, rt.fn_arr_push); w_drop(b);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_local_get(b, 3); w_local_get(b, 4); w_call(b, rt.fn_arr_push);
    wm_set_func_body(wm, f, 1, 3, 0, b[..]);
    return f;
}

// Check array tags and backing lengths even if a handler mutates Headers.pairs.
fn http_array(b: u8[>..]&, loc: i64, len: i64) {
    w_has_tag_local(b, loc, TAG_ARR); http_require(b);
    w_local_get(b, loc); w_i32_wrap_i64(b); w_i32_load(b, 24);
    if len >= 0 { w_i32_const(b, len); w_i32_eq(b); http_require(b); }
    else { w_local_set(b, 2); }
    w_local_get(b, loc); w_i32_wrap_i64(b); w_i32_load(b, 32);
}

// [status, pairs, body] -> (byte length << 32) | pointer. Measure and
// then copy to one allocation. The body occupies the remainder of the frame.
fn emit_http_response(wm: WasmModule&, rt: const RtPlan&) -> i64 {
    let f = wm_reserve_func(wm, rt.ty_i64_i64);
    var b: u8[>..] = [];
    // i32: 1=tuple, 2=count, 3=headers, 4=i, 5=pair, 6=length,
    // 7=frame, 8=cursor, 9=string, 10=size. i64: 11=value, 12=status.
    http_array(b, 0, 3); w_local_set(b, 1);
    w_local_get(b, 1); w_i64_load(b, 0); w_local_set(b, 12);
    w_is_num_local(b, 12); http_require(b);
    w_local_get(b, 1); w_i64_load(b, 8); w_local_set(b, 11);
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
        w_local_get(b, 1); w_i64_load(b, 16);
        http_write_field(b, pass == 1, false);
    }
    w_local_get(b, 6); w_i64_extend_i32_u(b); w_i64_const(b, 32); w_i64_shl(b);
    w_local_get(b, 7); w_i64_extend_i32_u(b); w_i64_or(b);
    wm_set_func_body(wm, f, 10, 2, 0, b[..]);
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
