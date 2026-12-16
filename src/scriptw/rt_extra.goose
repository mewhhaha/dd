namespace sw;
// Compiled Wasm runtime helpers for JSON, RegExp, and Promise + microtask queue.
import std;
import scriptw.model;
import scriptw.ir;
import scriptw.wasm_enc;
import scriptw.rt_layout;
import scriptw.rt_core;
import scriptw.rt_obj;

// ---------------------------------------------------------------------------
// JSON.stringify & JSON.parse
// ---------------------------------------------------------------------------

// Extra bytes needed to encode byte 4. Control characters have either
// a two-byte short escape or a six-byte Unicode escape.
fn json_escape_extra(b: u8[>..]&) {
    w_local_get(b, 4); w_i32_const(b, 32); w_i32_lt_u(b);
    w_if(b, WT_I32);
        w_i32_const(b, 1); w_i32_const(b, 5);
        w_i32_const(b, (1 << 8) | (1 << 9) | (1 << 10) | (1 << 12) | (1 << 13));
        w_i32_const(b, 1); w_local_get(b, 4); w_i32_shl(b); w_i32_and(b); w_select(b);
    w_else(b);
        w_local_get(b, 4); w_i32_const(b, 34); w_i32_eq(b);
        w_local_get(b, 4); w_i32_const(b, 92); w_i32_eq(b); w_i32_or(b);
    w_end(b);
}

// rt_json_stringify(val: i64) -> i64 (TAG_STR or JS_UNDEF)
fn emit_rt_json_stringify(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // param 0: v
    // locals i32: 1=ptr, 2=len, 3=i, 4=c, 5=first, 6=props, 7=entry
    // locals i64: 8=acc, 9=item, 10=sub, 11=key
    // locals f64: 12=x
    w_local_get(b, 0); w_i64_const(b, JS_UNDEF); w_i64_eq(b);
    w_has_tag_local(b, 0, TAG_FN); w_i32_or(b);
    w_has_tag_local(b, 0, TAG_SYM); w_i32_or(b);
    w_if(b, WT_VOID); w_i64_const(b, JS_UNDEF); w_return(b); w_end(b);
    w_local_get(b, 0); w_i64_const(b, JS_NULL); w_i64_eq(b);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "null"); w_return(b); w_end(b);
    w_local_get(b, 0); w_i64_const(b, JS_TRUE); w_i64_eq(b);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "true"); w_return(b); w_end(b);
    w_local_get(b, 0); w_i64_const(b, JS_FALSE); w_i64_eq(b);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "false"); w_return(b); w_end(b);
    // Number: NaN and +/-Infinity become "null".
    w_is_num_local(b, 0);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_f64_reinterpret_i64(b); w_local_tee(b, 12);
        w_local_get(b, 12); w_f64_sub(b); w_f64_const(b, 0.0); w_f64_ne(b); // NaN or Inf!
        w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "null"); w_return(b); w_end(b);
        w_local_get(b, 12); w_call(b, rt.fn_num_to_str); w_return(b);
    w_end(b);
    // Quote and escape JSON strings.
    w_has_tag_local(b, 0, TAG_STR);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 1); w_i32_load(b, 0); w_local_set(b, 2);
        // A plain UTF-8 string needs one allocation and one copy. Count the
        // additional bytes for escapes before reserving space.
        w_i32_const(b, 0); w_local_set(b, 3);
        w_i32_const(b, 0); w_local_set(b, 5);
        w_block(b, WT_VOID); w_loop(b, WT_VOID);
            w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 1); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_local_set(b, 4);
            w_local_get(b, 5); json_escape_extra(b); w_i32_add(b); w_local_set(b, 5);
            w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 2); w_local_get(b, 5); w_i32_add(b); w_i32_const(b, 2); w_i32_add(b); w_local_set(b, 6);
        w_local_get(b, 6); w_i32_const(b, 8); w_i32_add(b); w_call(b, rt.fn_alloc); w_local_tee(b, 7);
        w_local_get(b, 6); w_i32_store(b, 0);
        w_local_get(b, 7); w_i32_const(b, 34); w_i32_store8(b, 8);
        w_local_get(b, 7); w_local_get(b, 6); w_i32_add(b); w_i32_const(b, 34); w_i32_store8(b, 7);
        w_local_get(b, 7); w_i32_const(b, 9); w_i32_add(b); w_local_set(b, 6);
        w_local_get(b, 5); w_i32_eqz(b);
        w_if(b, WT_VOID);
            w_local_get(b, 6); w_local_get(b, 1); w_i32_const(b, 8); w_i32_add(b); w_local_get(b, 2); w_memory_copy(b);
        w_else(b);
            w_i32_const(b, 0); w_local_set(b, 3);
            w_block(b, WT_VOID); w_loop(b, WT_VOID);
                w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 1); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_local_set(b, 4);
                json_escape_extra(b); w_local_tee(b, 5);
                w_if(b, WT_VOID);
                    w_local_get(b, 5); w_i32_const(b, 5); w_i32_eq(b);
                    w_if(b, WT_VOID);
                        w_local_get(b, 6); w_i32_const(b, 0x3030755C); w_i32_store(b, 0); // "\u00"
                        w_local_get(b, 6); w_local_get(b, 4); w_i32_const(b, 4); w_i32_shr_u(b);
                        w_i32_const(b, 48); w_i32_add(b); w_i32_store8(b, 4);
                        w_i32_const(b, rt_static_str(wm, rt, m, "0123456789abcdef"));
                        w_local_get(b, 4); w_i32_const(b, 15); w_i32_and(b); w_i32_add(b);
                        w_i32_load8_u(b, 8); w_local_set(b, 4);
                    w_else(b);
                        w_local_get(b, 6); w_i32_const(b, 92); w_i32_store8(b, 0);
                        w_local_get(b, 4); w_i32_const(b, 32); w_i32_lt_u(b);
                        w_if(b, WT_VOID);
                            // The short escapes occupy code points 8 through 13 except 11.
                            w_i32_const(b, rt_static_str(wm, rt, m, "btn.fr"));
                            w_local_get(b, 4); w_i32_add(b); w_i32_load8_u(b, 0); w_local_set(b, 4);
                        w_end(b);
                    w_end(b);
                    w_local_get(b, 6); w_local_get(b, 5); w_i32_add(b); w_local_set(b, 6);
                w_end(b);
                w_local_get(b, 6); w_local_get(b, 4); w_i32_store8(b, 0);
                w_local_get(b, 6); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 6);
                w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
                w_br(b, 0);
            w_end(b); w_end(b);
        w_end(b);
        w_local_get(b, 7); w_i64_extend_i32_u(b); w_i64_const(b, TAG_STR); w_i64_or(b); w_return(b);
    w_end(b);
    // Array: [elem0,elem1,...]
    w_has_tag_local(b, 0, TAG_ARR);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 1); w_i32_load(b, 24); w_local_set(b, 2);
        // Save one string pointer per element. Repeated concatenation would
        // leave every prefix of the array in the initialized worker heap.
        // 4 = element pointer, 5 = total bytes, 6 = pointers, 7 = cursor.
        w_local_get(b, 2); w_i32_eqz(b);
        w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "[]"); w_return(b); w_end(b);
        w_local_get(b, 2); w_i32_const(b, 1 << 24); w_i32_ge_u(b);
        w_if(b, WT_VOID); w_unreachable(b); w_end(b);
        w_local_get(b, 2); w_i32_const(b, 2); w_i32_shl(b); w_call(b, rt.fn_alloc); w_local_set(b, 6);
        // Two brackets and len - 1 commas.
        w_local_get(b, 2); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 5);
        w_i32_const(b, 0); w_local_set(b, 3);
        w_loop(b, WT_VOID);
            w_local_get(b, 1); w_i32_load(b, 32); w_local_get(b, 3); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
            w_i64_load(b, 0); w_local_tee(b, 9);
            w_i64_const(b, JS_HOLE); w_i64_eq(b);
            w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "null");
            w_else(b);
                w_local_get(b, 9); w_call(b, rt.fn_json_stringify); w_local_tee(b, 10);
                w_i64_const(b, JS_UNDEF); w_i64_eq(b);
                w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "null");
                w_else(b); w_local_get(b, 10);
                w_end(b);
            w_end(b);
            w_i32_wrap_i64(b); w_local_set(b, 4);
            w_local_get(b, 6); w_local_get(b, 3); w_i32_const(b, 2); w_i32_shl(b); w_i32_add(b);
            w_local_get(b, 4); w_i32_store(b, 0);
            w_local_get(b, 5); w_local_get(b, 4); w_i32_load(b, 0); w_i32_add(b); w_local_tee(b, 5);
            w_i32_const(b, 1 << 26); w_i32_ge_u(b); // dd limits linear memory to 64 MiB
            w_if(b, WT_VOID); w_unreachable(b); w_end(b);
            w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_tee(b, 3);
            w_local_get(b, 2); w_i32_lt_u(b); w_br_if(b, 0);
        w_end(b);
        w_local_get(b, 5); w_i32_const(b, 8); w_i32_add(b); w_call(b, rt.fn_alloc); w_local_tee(b, 1);
        w_local_get(b, 5); w_i32_store(b, 0);
        w_local_get(b, 1); w_i32_const(b, '['); w_i32_store8(b, 8);
        w_local_get(b, 1); w_i32_const(b, 9); w_i32_add(b); w_local_set(b, 7);
        w_i32_const(b, 0); w_local_set(b, 3);
        w_loop(b, WT_VOID);
            w_local_get(b, 3); w_if(b, WT_VOID);
                w_local_get(b, 7); w_i32_const(b, ','); w_i32_store8(b, 0);
                w_local_get(b, 7); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 7);
            w_end(b);
            w_local_get(b, 6); w_local_get(b, 3); w_i32_const(b, 2); w_i32_shl(b); w_i32_add(b);
            w_i32_load(b, 0); w_local_set(b, 4);
            w_local_get(b, 7); w_local_get(b, 4); w_i32_const(b, 8); w_i32_add(b);
            w_local_get(b, 4); w_i32_load(b, 0); w_local_tee(b, 5); w_memory_copy(b);
            w_local_get(b, 7); w_local_get(b, 5); w_i32_add(b); w_local_set(b, 7);
            w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_tee(b, 3);
            w_local_get(b, 2); w_i32_lt_u(b); w_br_if(b, 0);
        w_end(b);
        w_local_get(b, 7); w_i32_const(b, ']'); w_i32_store8(b, 0);
        w_local_get(b, 1); w_i64_extend_i32_u(b); w_i64_const(b, TAG_STR); w_i64_or(b); w_return(b);
    w_end(b);
    // Object: {"k":v,...}
    w_is_objlike_local(b, 0);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 1);
        w_i32_load(b, 8); w_local_set(b, 6);
        w_local_get(b, 1); w_i32_load(b, 12); w_local_set(b, 2);
        w_local_get(b, 2); w_i32_eqz(b);
        w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "{}"); w_return(b); w_end(b);
        w_local_get(b, 2); w_i32_const(b, 1 << 23); w_i32_ge_u(b);
        w_if(b, WT_VOID); w_unreachable(b); w_end(b);
        // Two-pass linear serialization: store (key_str_ptr, val_str_ptr) pairs in one
        // temp buffer, measure total byte length, then allocate & copy once.
        w_local_get(b, 2); w_i32_const(b, 3); w_i32_shl(b); w_call(b, rt.fn_alloc);
        w_i64_extend_i32_u(b); w_local_set(b, 8); // local 8 (i64) holds pair buf ptr
        w_i32_const(b, 0); w_local_set(b, 4); // out_cnt = 0
        w_i32_const(b, 2); w_local_set(b, 5); // total_bytes = 2 ('{' and '}')
        w_i32_const(b, 0); w_local_set(b, 3); // i = 0
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 6); w_local_get(b, 3); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_mul(b); w_i32_add(b);
            w_local_tee(b, 7); w_i32_load(b, 32); w_i32_const(b, PDF_DELETED); w_i32_and(b); w_i32_eqz(b);
            w_local_get(b, 7); w_i32_load(b, 32); w_i32_const(b, PDF_ENUM); w_i32_and(b); w_i32_const(b, 0); w_i32_ne(b);
            w_i32_and(b);
            w_if(b, WT_VOID);
                w_local_get(b, 7); w_i64_load(b, 0); w_local_set(b, 11);
                w_has_tag_local(b, 11, TAG_STR);
                w_if(b, WT_VOID);
                    // Reading an ordinary data property from its current entry avoids
                    // a second scan per key. A getter can move the backing store.
                    w_local_get(b, 7); w_i32_load(b, 32); w_i32_const(b, PDF_ACCESSOR); w_i32_and(b);
                    w_local_get(b, 1); w_i32_load(b, 8); w_local_get(b, 6); w_i32_ne(b); w_i32_or(b);
                    w_local_get(b, 1); w_i32_load(b, 0); w_i32_const(b, OK_ORD); w_i32_ne(b); w_i32_or(b);
                    w_if(b, WT_I64);
                        w_local_get(b, 0); w_local_get(b, 11); w_call(b, rt.fn_prop_get);
                    w_else(b);
                        w_local_get(b, 7); w_i64_load(b, 8);
                    w_end(b);
                    w_call(b, rt.fn_json_stringify); w_local_tee(b, 9);
                    w_i64_const(b, JS_UNDEF); w_i64_ne(b);
                    w_if(b, WT_VOID);
                        w_local_get(b, 11); w_call(b, rt.fn_json_stringify); w_local_set(b, 10);
                        // Write pair [key_ptr, val_ptr] at buf + out_cnt * 8.
                        w_local_get(b, 8); w_i32_wrap_i64(b);
                        w_local_get(b, 4); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
                        w_local_tee(b, 7);
                        w_local_get(b, 10); w_i32_wrap_i64(b); w_i32_store(b, 0);
                        w_local_get(b, 7);
                        w_local_get(b, 9); w_i32_wrap_i64(b); w_i32_store(b, 4);
                        // total_bytes += key_len + val_len + 1 (':') + (out_cnt > 0 ? 1 : 0) (',')
                        w_local_get(b, 5);
                        w_local_get(b, 10); w_i32_wrap_i64(b); w_i32_load(b, 0); w_i32_add(b);
                        w_local_get(b, 9); w_i32_wrap_i64(b); w_i32_load(b, 0); w_i32_add(b);
                        w_i32_const(b, 1); w_i32_add(b);
                        w_local_get(b, 4); w_i32_const(b, 0); w_i32_gt_u(b); w_i32_add(b);
                        w_local_tee(b, 5);
                        w_i32_const(b, 1 << 26); w_i32_ge_u(b);
                        w_if(b, WT_VOID); w_unreachable(b); w_end(b);
                        w_local_get(b, 4); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 4);
                    w_end(b);
                w_end(b);
            w_end(b);
            w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 4); w_i32_eqz(b);
        w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "{}"); w_return(b); w_end(b);
        w_local_get(b, 5); w_i32_const(b, 8); w_i32_add(b); w_call(b, rt.fn_alloc); w_local_tee(b, 1);
        w_local_get(b, 5); w_i32_store(b, 0);
        w_local_get(b, 1); w_i32_const(b, 123); w_i32_store8(b, 8); // '{'
        w_local_get(b, 1); w_i32_const(b, 9); w_i32_add(b); w_local_set(b, 6); // cursor
        w_i32_const(b, 0); w_local_set(b, 3); // i = 0
        w_loop(b, WT_VOID);
            w_local_get(b, 3);
            w_if(b, WT_VOID);
                w_local_get(b, 6); w_i32_const(b, 44); w_i32_store8(b, 0); // ','
                w_local_get(b, 6); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 6);
            w_end(b);
            // Copy key_json
            w_local_get(b, 8); w_i32_wrap_i64(b);
            w_local_get(b, 3); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
            w_i32_load(b, 0); w_local_set(b, 7);
            w_local_get(b, 6); w_local_get(b, 7); w_i32_const(b, 8); w_i32_add(b);
            w_local_get(b, 7); w_i32_load(b, 0); w_local_tee(b, 5); w_memory_copy(b);
            w_local_get(b, 6); w_local_get(b, 5); w_i32_add(b); w_local_tee(b, 6);
            w_i32_const(b, 58); w_i32_store8(b, 0); // ':'
            w_local_get(b, 6); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 6);
            // Copy val_json
            w_local_get(b, 8); w_i32_wrap_i64(b);
            w_local_get(b, 3); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
            w_i32_load(b, 4); w_local_set(b, 7);
            w_local_get(b, 6); w_local_get(b, 7); w_i32_const(b, 8); w_i32_add(b);
            w_local_get(b, 7); w_i32_load(b, 0); w_local_tee(b, 5); w_memory_copy(b);
            w_local_get(b, 6); w_local_get(b, 5); w_i32_add(b); w_local_set(b, 6);
            w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_tee(b, 3);
            w_local_get(b, 4); w_i32_lt_u(b); w_br_if(b, 0);
        w_end(b);
        w_local_get(b, 6); w_i32_const(b, 125); w_i32_store8(b, 0); // '}'
        w_local_get(b, 1); w_i64_extend_i32_u(b); w_i64_const(b, TAG_STR); w_i64_or(b); w_return(b);
    w_end(b);
    w_i64_const(b, JS_UNDEF);
    wm_set_func_body(wm, rt.fn_json_stringify, 7, 4, 1, b[..]);
}

// Skip RFC 8259 whitespace (' ', '\t', '\n', '\r') with a single-branch fast path for minified JSON.
fn w_json_skip_ws(b: u8[>..]&, p_loc: i64, end_loc: i64, c_loc: i64) {
    w_local_get(b, p_loc); w_local_get(b, end_loc); w_i32_lt_u(b);
    w_if(b, WT_VOID);
        w_local_get(b, p_loc); w_i32_load8_u(b, 0); w_local_tee(b, c_loc);
        w_i32_const(b, 32); w_i32_le_u(b);
        w_if(b, WT_VOID);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, c_loc); w_i32_const(b, 32); w_i32_eq(b);
                w_local_get(b, c_loc); w_i32_const(b, 10); w_i32_eq(b); w_i32_or(b);
                w_local_get(b, c_loc); w_i32_const(b, 13); w_i32_eq(b); w_i32_or(b);
                w_local_get(b, c_loc); w_i32_const(b, 9); w_i32_eq(b); w_i32_or(b);
                w_i32_eqz(b); w_br_if(b, 1);
                w_local_get(b, p_loc); w_i32_const(b, 1); w_i32_add(b); w_local_tee(b, p_loc);
                w_local_get(b, end_loc); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, p_loc); w_i32_load8_u(b, 0); w_local_set(b, c_loc);
                w_br(b, 0);
            w_end(b); w_end(b);
        w_end(b);
    w_end(b);
}

fn w_json_throw_syntax(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&, msg: const u8[:]) {
    w_i32_const(b, 4);
    w_push_static_str(b, wm, rt, m, msg);
    w_call(b, rt.fn_throw_err);
    w_unreachable(b);
}

fn w_json_write_prop(b: u8[>..]&, entry_loc: i64, key_loc: i64, val_loc: i64) {
    w_local_get(b, entry_loc); w_local_get(b, key_loc); w_i64_store(b, 0);
    w_local_get(b, entry_loc); w_local_get(b, val_loc); w_i64_store(b, 8);
    w_local_get(b, entry_loc); w_i64_const(b, JS_UNDEF); w_i64_store(b, 16);
    w_local_get(b, entry_loc); w_i64_const(b, JS_UNDEF); w_i64_store(b, 24);
    w_local_get(b, entry_loc); w_i32_const(b, PDF_DEFAULT); w_i32_store(b, 32);
}

// Fresh bump-allocated Wasm linear memory is zero-initialized (matching emit_rt_alloc),
// so zero fields (+0 OK_ORD, +20 flags, +24..+47 aux) do not need redundant zero stores.
fn w_json_init_obj_hdr(b: u8[>..]&, rt: const RtPlan&, obj_loc: i64, props_loc: i64, len_const: i64, cap_const: i64) {
    w_local_get(b, obj_loc); w_global_get(b, rt.g_obj_proto); w_i32_store(b, 4);
    if props_loc >= 0 {
        w_local_get(b, obj_loc); w_local_get(b, props_loc); w_i32_store(b, 8);
    }
    if len_const != 0 {
        w_local_get(b, obj_loc); w_i32_const(b, len_const); w_i32_store(b, 12);
    }
    if cap_const != 0 {
        w_local_get(b, obj_loc); w_i32_const(b, cap_const); w_i32_store(b, 16);
    }
}

// Inline JSON value dispatcher: eliminates an extra Wasm call hop for every element/property value.
fn w_json_parse_val_inline(
    b: u8[>..]&,
    wm: WasmModule&,
    rt: RtPlan&,
    m: Model&,
    fn_str: i64,
    fn_num: i64,
    fn_arr: i64,
    fn_obj: i64,
    p_loc: i64,
    end_loc: i64,
    c_loc: i64,
    val_loc: i64,
) {
    w_json_skip_ws(b, p_loc, end_loc, c_loc);
    w_local_get(b, p_loc); w_local_get(b, end_loc); w_i32_ge_u(b);
    w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Unexpected end of JSON input"); w_end(b);
    w_local_get(b, p_loc); w_i32_load8_u(b, 0); w_local_tee(b, c_loc);
    // String "..."
    w_i32_const(b, 34); w_i32_eq(b);
    w_if(b, WT_VOID);
        w_local_get(b, p_loc); w_i32_const(b, 1); w_i32_add(b); w_local_get(b, end_loc); w_call(b, fn_str);
        w_local_set(b, p_loc); w_local_set(b, val_loc);
    w_else(b);
        // Object {...}
        w_local_get(b, c_loc); w_i32_const(b, 123); w_i32_eq(b);
        w_if(b, WT_VOID);
            w_local_get(b, p_loc); w_i32_const(b, 1); w_i32_add(b); w_local_get(b, end_loc); w_call(b, fn_obj);
            w_local_set(b, p_loc); w_local_set(b, val_loc);
        w_else(b);
            // Array [...]
            w_local_get(b, c_loc); w_i32_const(b, 91); w_i32_eq(b);
            w_if(b, WT_VOID);
                w_local_get(b, p_loc); w_i32_const(b, 1); w_i32_add(b); w_local_get(b, end_loc); w_call(b, fn_arr);
                w_local_set(b, p_loc); w_local_set(b, val_loc);
            w_else(b);
                // true
                w_local_get(b, c_loc); w_i32_const(b, 116); w_i32_eq(b);
                w_if(b, WT_VOID);
                    w_local_get(b, end_loc); w_local_get(b, p_loc); w_i32_sub(b); w_i32_const(b, 4); w_i32_ge_u(b);
                    w_if(b, WT_VOID);
                        w_local_get(b, p_loc); w_i32_load(b, 0); w_i32_const(b, 1702195828); w_i32_eq(b);
                        w_if(b, WT_VOID);
                            w_i64_const(b, JS_TRUE); w_local_set(b, val_loc);
                            w_local_get(b, p_loc); w_i32_const(b, 4); w_i32_add(b); w_local_set(b, p_loc);
                        w_else(b);
                            w_json_throw_syntax(b, wm, rt, m, "Unexpected token in JSON");
                        w_end(b);
                    w_else(b);
                        w_json_throw_syntax(b, wm, rt, m, "Unexpected token in JSON");
                    w_end(b);
                w_else(b);
                    // false
                    w_local_get(b, c_loc); w_i32_const(b, 102); w_i32_eq(b);
                    w_if(b, WT_VOID);
                        w_local_get(b, end_loc); w_local_get(b, p_loc); w_i32_sub(b); w_i32_const(b, 5); w_i32_ge_u(b);
                        w_if(b, WT_VOID);
                            w_local_get(b, p_loc); w_i32_load(b, 1); w_i32_const(b, 1702063201); w_i32_eq(b);
                            w_if(b, WT_VOID);
                                w_i64_const(b, JS_FALSE); w_local_set(b, val_loc);
                                w_local_get(b, p_loc); w_i32_const(b, 5); w_i32_add(b); w_local_set(b, p_loc);
                            w_else(b);
                                w_json_throw_syntax(b, wm, rt, m, "Unexpected token in JSON");
                            w_end(b);
                        w_else(b);
                            w_json_throw_syntax(b, wm, rt, m, "Unexpected token in JSON");
                        w_end(b);
                    w_else(b);
                        // null
                        w_local_get(b, c_loc); w_i32_const(b, 110); w_i32_eq(b);
                        w_if(b, WT_VOID);
                            w_local_get(b, end_loc); w_local_get(b, p_loc); w_i32_sub(b); w_i32_const(b, 4); w_i32_ge_u(b);
                            w_if(b, WT_VOID);
                                w_local_get(b, p_loc); w_i32_load(b, 0); w_i32_const(b, 1819047278); w_i32_eq(b);
                                w_if(b, WT_VOID);
                                    w_i64_const(b, JS_NULL); w_local_set(b, val_loc);
                                    w_local_get(b, p_loc); w_i32_const(b, 4); w_i32_add(b); w_local_set(b, p_loc);
                                w_else(b);
                                    w_json_throw_syntax(b, wm, rt, m, "Unexpected token in JSON");
                                w_end(b);
                            w_else(b);
                                w_json_throw_syntax(b, wm, rt, m, "Unexpected token in JSON");
                            w_end(b);
                        w_else(b);
                            // Number
                            w_local_get(b, p_loc); w_local_get(b, end_loc); w_call(b, fn_num);
                            w_local_set(b, p_loc); w_local_set(b, val_loc);
                        w_end(b);
                    w_end(b);
                w_end(b);
            w_end(b);
        w_end(b);
    w_end(b);
}

// Inline string equality with pointer & length pre-check before calling rt.fn_str_eq.
fn w_json_str_eq_ptr(b: u8[>..]&, rt: const RtPlan&, pa_loc: i64, pb_loc: i64) {
    w_local_get(b, pa_loc); w_local_get(b, pb_loc); w_i32_eq(b);
    w_if(b, WT_I32);
        w_i32_const(b, 1);
    w_else(b);
        w_local_get(b, pa_loc); w_i32_load(b, 0);
        w_local_get(b, pb_loc); w_i32_load(b, 0);
        w_i32_eq(b);
        w_if(b, WT_I32);
            w_local_get(b, pa_loc); w_local_get(b, pb_loc); w_call(b, rt.fn_str_eq);
        w_else(b);
            w_i32_const(b, 0);
        w_end(b);
    w_end(b);
}

// Private helper: lazily compute and cache the low 32 bits of the same FNV-1a hash as static strings.
fn emit_json_str_hash(wm: WasmModule&, rt: const RtPlan&) -> i64 {
    let f = wm_reserve_func(wm, rt.ty_i32_i32);
    var b: u8[>..] = [];
    // param 0: str_ptr; locals i32: 1=h, 2=p, 3=end
    w_local_get(b, 0); w_i32_load(b, 4); w_local_tee(b, 1);
    w_if(b, WT_VOID); w_local_get(b, 1); w_return(b); w_end(b);
    w_local_get(b, 0); w_i32_const(b, 8); w_i32_add(b); w_local_tee(b, 2);
    w_local_get(b, 0); w_i32_load(b, 0); w_i32_add(b); w_local_set(b, 3);
    w_i32_const(b, -2078137563); w_local_set(b, 1); // low word of the 64-bit FNV offset basis
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 2); w_local_get(b, 3); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 1); w_local_get(b, 2); w_i32_load8_u(b, 0); w_i32_xor(b);
        w_i32_const(b, 435); w_i32_mul(b); w_local_set(b, 1);
        w_local_get(b, 2); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 2);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_local_get(b, 1); w_i32_eqz(b);
    w_if(b, WT_VOID); w_i32_const(b, 1); w_local_set(b, 1); w_end(b);
    w_local_get(b, 0); w_local_get(b, 1); w_i32_store(b, 4);
    w_local_get(b, 1);
    wm_set_func_body(wm, f, 3, 0, 0, b[..]);
    return f;
}

// Read one escaped code unit from cursor 7 into local 10. Local 8
// points at the closing quote. Locals 3, 5 and 11 are scratch space.
fn w_json_hex_unit(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&) {
    w_local_get(b, 7); w_i32_const(b, 4); w_i32_add(b); w_local_get(b, 8); w_i32_gt_u(b);
    w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Invalid JSON unicode escape"); w_end(b);
    w_i32_const(b, 0); w_local_set(b, 10); // cp = 0
    w_i32_const(b, 0); w_local_set(b, 11); // k = 0..3
    w_block(b, WT_VOID); w_loop(b, WT_VOID);
        w_local_get(b, 11); w_i32_const(b, 4); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 7); w_local_get(b, 11); w_i32_add(b); w_i32_load8_u(b, 0); w_local_tee(b, 3);
        w_i32_const(b, 48); w_i32_sub(b); w_local_tee(b, 5);
        w_i32_const(b, 9); w_i32_le_u(b);
        w_if(b, WT_I32); w_local_get(b, 5);
        w_else(b);
            w_local_get(b, 3); w_i32_const(b, 32); w_i32_or(b); w_i32_const(b, 97); w_i32_sub(b); w_local_tee(b, 5);
            w_i32_const(b, 5); w_i32_le_u(b);
            w_if(b, WT_I32); w_local_get(b, 5); w_i32_const(b, 10); w_i32_add(b);
            w_else(b); w_json_throw_syntax(b, wm, rt, m, "Invalid hex digit in JSON unicode escape");
            w_end(b);
        w_end(b);
        w_local_get(b, 10); w_i32_const(b, 4); w_i32_shl(b); w_i32_or(b); w_local_set(b, 10);
        w_local_get(b, 11); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 11);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_local_get(b, 7); w_i32_const(b, 4); w_i32_add(b); w_local_set(b, 7);
}

// Emit the UTF-8 bytes for scalar 10 and advance output cursor 9.
fn w_json_utf8(b: u8[>..]&, width: i64, prefix: i64) {
    for i in width {
        w_local_get(b, 9); w_local_get(b, 10);
        if i + 1 < width { w_i32_const(b, 6 * (width - i - 1)); w_i32_shr_u(b); }
        if i > 0 { w_i32_const(b, 63); w_i32_and(b); }
        w_i32_const(b, if i == 0 { prefix } else { 128 }); w_i32_or(b);
        w_i32_store8(b, i);
    }
    w_local_get(b, 9); w_i32_const(b, width); w_i32_add(b); w_local_set(b, 9);
}

// Private helper: parse JSON string starting right after opening '"' -> (TAG_STR, new_p).
fn emit_json_parse_str(wm: WasmModule&, rt: RtPlan&, m: Model&, ty_parse: i64) -> i64 {
    let f = wm_reserve_func(wm, ty_parse);
    var b: u8[>..] = [];
    // params: 0=p, 1=end
    // locals i32: 2=start, 3=c, 4=dst, 5=tmp, 6=slen, 7=q, 8=raw_end, 9=out_p, 10=cp, 11=k
    // locals i64: 12=w, 13=x, 14=y
    // Fast empty string "".
    w_local_get(b, 0); w_local_get(b, 1); w_i32_lt_u(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_load8_u(b, 0); w_i32_const(b, 34); w_i32_eq(b);
        w_if(b, WT_VOID);
            w_push_static_str(b, wm, rt, m, "");
            w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b);
            w_return(b);
        w_end(b);
    w_end(b);

    w_local_get(b, 0); w_local_set(b, 2); // start = p
    // Scan first up to 8 bytes with tight branch-minimal byte loop (avoids SWAR setup on short JSON keys).
    w_local_get(b, 0); w_i32_const(b, 8); w_i32_add(b); w_local_set(b, 5); // limit8
    w_local_get(b, 5); w_local_get(b, 1); w_i32_gt_u(b);
    w_if(b, WT_VOID); w_local_get(b, 1); w_local_set(b, 5); w_end(b);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 0); w_local_get(b, 5); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 0); w_i32_load8_u(b, 0); w_local_set(b, 3);
        w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
        w_local_get(b, 3); w_i32_const(b, 34); w_i32_gt_u(b);
        w_local_get(b, 3); w_i32_const(b, 92); w_i32_ne(b); w_i32_and(b);
        w_br_if(b, 0);
        w_local_get(b, 3); w_i32_const(b, 32); w_i32_eq(b);
        w_local_get(b, 3); w_i32_const(b, 33); w_i32_eq(b); w_i32_or(b);
        w_br_if(b, 0);
        // Back up p by 1 so p points at the stop byte ('"', '\\', or < 32).
        w_local_get(b, 0); w_i32_const(b, 1); w_i32_sub(b); w_local_set(b, 0);
        w_br(b, 1);
    w_end(b); w_end(b);

    // If we reached limit8 (and still haven't hit end), scan 8 bytes at a time via SWAR!
    w_local_get(b, 0); w_local_get(b, 5); w_i32_eq(b);
    w_if(b, WT_VOID);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 1); w_local_get(b, 0); w_i32_sub(b); w_i32_const(b, 8); w_i32_lt_u(b); w_br_if(b, 1);
            w_local_get(b, 0); w_i64_load(b, 0); w_local_set(b, 12);
            // Any byte < 0x20: ((w - 0x20..) & ~w) & 0x80..
            w_local_get(b, 12); w_i64_const(b, 2314885530818453536); w_i64_sub(b);
            w_local_get(b, 12); w_i64_const(b, -1); w_i64_xor(b); w_i64_and(b);
            // Any byte == '"' (0x22): ((x - 0x01..) & ~x) & 0x80..
            w_local_get(b, 12); w_i64_const(b, 2459565876494606882); w_i64_xor(b); w_local_tee(b, 13);
            w_i64_const(b, 72340172838076673); w_i64_sub(b);
            w_local_get(b, 13); w_i64_const(b, -1); w_i64_xor(b); w_i64_and(b);
            w_i64_or(b);
            // Any byte == '\\' (0x5C): ((y - 0x01..) & ~y) & 0x80..
            w_local_get(b, 12); w_i64_const(b, 6655295901103053916); w_i64_xor(b); w_local_tee(b, 14);
            w_i64_const(b, 72340172838076673); w_i64_sub(b);
            w_local_get(b, 14); w_i64_const(b, -1); w_i64_xor(b); w_i64_and(b);
            w_i64_or(b);
            w_i64_const(b, -9187201950435737472); w_i64_and(b);
            w_i64_const(b, 0); w_i64_ne(b); w_br_if(b, 1);
            w_local_get(b, 0); w_i32_const(b, 8); w_i32_add(b); w_local_set(b, 0);
            w_br(b, 0);
        w_end(b); w_end(b);
        // Tail byte scan after SWAR stops.
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 0); w_local_get(b, 1); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 0); w_i32_load8_u(b, 0); w_local_set(b, 3);
            w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
            w_local_get(b, 3); w_i32_const(b, 34); w_i32_gt_u(b);
            w_local_get(b, 3); w_i32_const(b, 92); w_i32_ne(b); w_i32_and(b);
            w_br_if(b, 0);
            w_local_get(b, 3); w_i32_const(b, 32); w_i32_eq(b);
            w_local_get(b, 3); w_i32_const(b, 33); w_i32_eq(b); w_i32_or(b);
            w_br_if(b, 0);
            w_local_get(b, 0); w_i32_const(b, 1); w_i32_sub(b); w_local_set(b, 0);
            w_br(b, 1);
        w_end(b); w_end(b);
    w_end(b);

    w_local_get(b, 0); w_local_get(b, 1); w_i32_ge_u(b);
    w_if(b, WT_VOID);
        w_json_throw_syntax(b, wm, rt, m, "Unterminated JSON string");
    w_end(b);

    // Plain unescaped string fast path: stopped at '"'.
    w_local_get(b, 3); w_i32_const(b, 34); w_i32_eq(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_local_get(b, 2); w_i32_sub(b); w_local_tee(b, 6); // slen
        w_i32_const(b, 15); w_i32_add(b); w_i32_const(b, -8); w_i32_and(b); w_local_set(b, 5); // aligned
        w_local_get(b, 5); w_call(b, rt.fn_alloc); w_local_set(b, 4);
        w_local_get(b, 4); w_local_get(b, 6); w_i32_store(b, 0);
        w_local_get(b, 4); w_i32_const(b, 8); w_i32_add(b);
        w_local_get(b, 2); w_local_get(b, 6); w_memory_copy(b);
        w_local_get(b, 4); w_i64_extend_i32_u(b); w_i64_const(b, TAG_STR); w_i64_or(b);
        w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b);
        w_return(b);
    w_end(b);

    // Control char < 32?
    w_local_get(b, 3); w_i32_const(b, 32); w_i32_lt_u(b);
    w_if(b, WT_VOID);
        w_json_throw_syntax(b, wm, rt, m, "Unescaped control character in JSON string");
    w_end(b);

    // Escaped string slow path: c == '\\'. Find closing '"' to reserve one exact-bound buffer.
    w_local_get(b, 0); w_local_set(b, 7); // q = p (points at first '\\')
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 7); w_local_get(b, 1); w_i32_ge_u(b);
        w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Unterminated JSON string"); w_end(b);
        w_local_get(b, 7); w_i32_load8_u(b, 0); w_local_tee(b, 3);
        w_i32_const(b, 34); w_i32_eq(b);
        w_if(b, WT_VOID);
            w_local_get(b, 7); w_local_set(b, 8); // raw_end = q
            w_br(b, 2);
        w_end(b);
        w_local_get(b, 3); w_i32_const(b, 92); w_i32_eq(b);
        w_if(b, WT_VOID);
            w_local_get(b, 7); w_i32_const(b, 1); w_i32_add(b); w_local_get(b, 1); w_i32_ge_u(b);
            w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Unterminated JSON escape"); w_end(b);
            w_local_get(b, 7); w_i32_const(b, 2); w_i32_add(b); w_local_set(b, 7);
            w_br(b, 1);
        w_end(b);
        w_local_get(b, 3); w_i32_const(b, 32); w_i32_lt_u(b);
        w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Unescaped control character in JSON string"); w_end(b);
        w_local_get(b, 7); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 7);
        w_br(b, 0);
    w_end(b); w_end(b);

    // Every JSON escape decodes to <= its raw UTF-8 byte length, so (raw_end - start) suffices.
    w_local_get(b, 8); w_local_get(b, 2); w_i32_sub(b);
    w_i32_const(b, 15); w_i32_add(b); w_i32_const(b, -8); w_i32_and(b); w_local_set(b, 5);
    w_local_get(b, 5); w_call(b, rt.fn_alloc); w_local_set(b, 4);
    // Copy already-validated plain prefix [start..p).
    w_local_get(b, 0); w_local_get(b, 2); w_i32_sub(b); w_local_tee(b, 6);
    w_if(b, WT_VOID);
        w_local_get(b, 4); w_i32_const(b, 8); w_i32_add(b);
        w_local_get(b, 2); w_local_get(b, 6); w_memory_copy(b);
    w_end(b);
    w_local_get(b, 4); w_i32_const(b, 8); w_i32_add(b); w_local_get(b, 6); w_i32_add(b); w_local_set(b, 9); // out_p
    w_local_get(b, 0); w_local_set(b, 7); // r = p (first '\\')

    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 7); w_local_get(b, 8); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 7); w_i32_load8_u(b, 0); w_local_set(b, 3);
        w_local_get(b, 7); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 7);
        w_local_get(b, 3); w_i32_const(b, 92); w_i32_eq(b);
        w_if(b, WT_VOID);
            w_local_get(b, 7); w_local_get(b, 8); w_i32_ge_u(b);
            w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Unterminated JSON escape"); w_end(b);
            w_local_get(b, 7); w_i32_load8_u(b, 0); w_local_set(b, 3);
            w_local_get(b, 7); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 7);
            w_local_get(b, 3); w_i32_const(b, 117); w_i32_eq(b); // \uXXXX
            w_if(b, WT_VOID);
                w_json_hex_unit(b, wm, rt, m);
                // Combine a high and low surrogate before UTF-8 encoding.
                // Rewind the lookahead if the next escape is a separate unit.
                w_local_get(b, 10); w_i32_const(b, 0xD800); w_i32_sub(b); w_i32_const(b, 1024); w_i32_lt_u(b);
                w_local_get(b, 7); w_i32_const(b, 6); w_i32_add(b); w_local_get(b, 8); w_i32_le_u(b); w_i32_and(b);
                w_if(b, WT_VOID);
                    w_local_get(b, 7); w_i32_load16_u(b, 0); w_i32_const(b, 0x755C); w_i32_eq(b);
                    w_if(b, WT_VOID);
                        w_local_get(b, 10); w_local_set(b, 6);
                        w_local_get(b, 7); w_i32_const(b, 2); w_i32_add(b); w_local_set(b, 7);
                        w_json_hex_unit(b, wm, rt, m);
                        w_local_get(b, 10); w_i32_const(b, 0xDC00); w_i32_sub(b); w_local_tee(b, 10);
                        w_i32_const(b, 1024); w_i32_lt_u(b);
                        w_if(b, WT_VOID);
                            w_local_get(b, 6); w_i32_const(b, 0xD800); w_i32_sub(b);
                            w_i32_const(b, 10); w_i32_shl(b); w_local_get(b, 10); w_i32_add(b);
                            w_i32_const(b, 0x10000); w_i32_add(b); w_local_set(b, 10);
                        w_else(b);
                            w_local_get(b, 7); w_i32_const(b, 6); w_i32_sub(b); w_local_set(b, 7);
                            w_local_get(b, 6); w_local_set(b, 10);
                        w_end(b);
                    w_end(b);
                w_end(b);
                // Scriptw strings use UTF-8. Replace isolated surrogates.
                w_local_get(b, 10); w_i32_const(b, 0xD800); w_i32_sub(b); w_i32_const(b, 2048); w_i32_lt_u(b);
                w_if(b, WT_VOID); w_i32_const(b, 0xFFFD); w_local_set(b, 10); w_end(b);
                w_local_get(b, 10); w_i32_const(b, 0x80); w_i32_lt_u(b);
                w_if(b, WT_VOID); w_json_utf8(b, 1, 0);
                w_else(b);
                    w_local_get(b, 10); w_i32_const(b, 0x800); w_i32_lt_u(b);
                    w_if(b, WT_VOID); w_json_utf8(b, 2, 0xC0);
                    w_else(b);
                        w_local_get(b, 10); w_i32_const(b, 0x10000); w_i32_lt_u(b);
                        w_if(b, WT_VOID); w_json_utf8(b, 3, 0xE0);
                        w_else(b); w_json_utf8(b, 4, 0xF0);
                        w_end(b);
                    w_end(b);
                w_end(b);
            w_else(b);
                w_local_get(b, 9);
                w_local_get(b, 3); w_i32_const(b, 110); w_i32_eq(b); // \n
                w_if(b, WT_I32); w_i32_const(b, 10);
                w_else(b);
                    w_local_get(b, 3); w_i32_const(b, 114); w_i32_eq(b); // \r
                    w_if(b, WT_I32); w_i32_const(b, 13);
                    w_else(b);
                        w_local_get(b, 3); w_i32_const(b, 116); w_i32_eq(b); // \t
                        w_if(b, WT_I32); w_i32_const(b, 9);
                        w_else(b);
                            w_local_get(b, 3); w_i32_const(b, 98); w_i32_eq(b); // \b
                            w_if(b, WT_I32); w_i32_const(b, 8);
                            w_else(b);
                                w_local_get(b, 3); w_i32_const(b, 102); w_i32_eq(b); // \f
                                w_if(b, WT_I32); w_i32_const(b, 12);
                                w_else(b);
                                    w_local_get(b, 3); w_i32_const(b, 34); w_i32_eq(b);
                                    w_local_get(b, 3); w_i32_const(b, 92); w_i32_eq(b); w_i32_or(b);
                                    w_local_get(b, 3); w_i32_const(b, 47); w_i32_eq(b); w_i32_or(b);
                                    w_if(b, WT_I32); w_local_get(b, 3);
                                    w_else(b); w_json_throw_syntax(b, wm, rt, m, "Invalid JSON escape character");
                                    w_end(b);
                                w_end(b);
                            w_end(b);
                        w_end(b);
                    w_end(b);
                w_end(b);
                w_i32_store8(b, 0);
                w_local_get(b, 9); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 9);
            w_end(b);
        w_else(b);
            w_local_get(b, 9); w_local_get(b, 3); w_i32_store8(b, 0);
            w_local_get(b, 9); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 9);
        w_end(b);
        w_br(b, 0);
    w_end(b); w_end(b);

    w_local_get(b, 4);
    w_local_get(b, 9); w_local_get(b, 4); w_i32_const(b, 8); w_i32_add(b); w_i32_sub(b);
    w_i32_store(b, 0);
    w_local_get(b, 4); w_i32_const(b, 0); w_i32_store(b, 4);
    w_local_get(b, 4); w_i64_extend_i32_u(b); w_i64_const(b, TAG_STR); w_i64_or(b);
    w_local_get(b, 8); w_i32_const(b, 1); w_i32_add(b);
    wm_set_func_body(wm, f, 10, 3, 0, b[..]);
    return f;
}

// Private helper: zero-allocation in-place JSON number parser -> (f64 JSVal, new_p).
fn emit_json_parse_num(wm: WasmModule&, rt: RtPlan&, m: Model&, ty_parse: i64) -> i64 {
    let f = wm_reserve_func(wm, ty_parse);
    var b: u8[>..] = [];
    // params: 0=p, 1=end
    // locals i32: 2=neg, 3=c, 4=digits, 5=exp10, 6=exp_neg, 7=exp_val, 8=has_d
    // locals i64: 9=acc
    // locals f64: 10=val_f, 11=base, 12=pow
    w_local_get(b, 0); w_local_get(b, 1); w_i32_lt_u(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_load8_u(b, 0); w_i32_const(b, 45); w_i32_eq(b); // '-'
        w_if(b, WT_VOID);
            w_i32_const(b, 1); w_local_set(b, 2);
            w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
        w_end(b);
    w_end(b);
    w_local_get(b, 0); w_local_get(b, 1); w_i32_ge_u(b);
    w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Unexpected token in JSON"); w_end(b);
    w_local_get(b, 0); w_i32_load8_u(b, 0); w_i32_const(b, 48); w_i32_sub(b); w_local_tee(b, 3);
    w_i32_const(b, 9); w_i32_gt_u(b);
    w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Unexpected token in JSON"); w_end(b);

    w_local_get(b, 3); w_i64_extend_i32_u(b); w_local_set(b, 9); // acc = first digit
    w_local_get(b, 3); w_i32_const(b, 0); w_i32_ne(b); w_local_set(b, 4); // digits = (d != 0)
    w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);

    // A leading zero completes the integer part. Leave any further
    // digits to be rejected by the delimiter or end-of-input check.
    w_block(b, WT_VOID);
    w_local_get(b, 4); w_i32_eqz(b); w_br_if(b, 0);
    w_loop(b, WT_VOID);
        w_local_get(b, 0); w_local_get(b, 1); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 0); w_i32_load8_u(b, 0); w_i32_const(b, 48); w_i32_sub(b); w_local_tee(b, 3);
        w_i32_const(b, 9); w_i32_gt_u(b); w_br_if(b, 1);
        w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
        w_local_get(b, 4); w_i32_const(b, 18); w_i32_lt_u(b);
        w_if(b, WT_VOID);
            w_local_get(b, 9); w_i64_const(b, 10); w_i64_mul(b);
            w_local_get(b, 3); w_i64_extend_i32_u(b); w_i64_add(b); w_local_tee(b, 9);
            w_i64_const(b, 0); w_i64_ne(b);
            w_if(b, WT_VOID); w_local_get(b, 4); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 4); w_end(b);
        w_else(b);
            w_local_get(b, 5); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 5);
        w_end(b);
        w_br(b, 0);
    w_end(b); w_end(b);

    // Pure integer fast path (<= 18 significant digits, no '.' or 'e'/'E').
    w_local_get(b, 5); w_i32_eqz(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_local_get(b, 1); w_i32_ge_u(b);
        w_if(b, WT_I32); w_i32_const(b, 1);
        w_else(b);
            w_local_get(b, 0); w_i32_load8_u(b, 0); w_local_tee(b, 3);
            w_i32_const(b, 46); w_i32_ne(b);
            w_local_get(b, 3); w_i32_const(b, 101); w_i32_ne(b); w_i32_and(b);
            w_local_get(b, 3); w_i32_const(b, 69); w_i32_ne(b); w_i32_and(b);
        w_end(b);
        w_if(b, WT_VOID);
            w_local_get(b, 2);
            w_if(b, WT_I64);
                w_local_get(b, 9); w_i64_eqz(b);
                w_if(b, WT_I64);
                    w_f64_const(b, 0.0); w_f64_neg(b); w_i64_reinterpret_f64(b); // -0.0
                w_else(b);
                    w_i64_const(b, 0); w_local_get(b, 9); w_i64_sub(b);
                    w_f64_convert_i64_s(b); w_i64_reinterpret_f64(b);
                w_end(b);
            w_else(b);
                w_local_get(b, 9); w_f64_convert_i64_s(b); w_i64_reinterpret_f64(b);
            w_end(b);
            w_local_get(b, 0);
            w_return(b);
        w_end(b);
    w_end(b);

    // Optional fractional part.
    w_local_get(b, 0); w_local_get(b, 1); w_i32_lt_u(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_load8_u(b, 0); w_i32_const(b, 46); w_i32_eq(b); // '.'
        w_if(b, WT_VOID);
            w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
            w_i32_const(b, 0); w_local_set(b, 8);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 0); w_local_get(b, 1); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 0); w_i32_load8_u(b, 0); w_i32_const(b, 48); w_i32_sub(b); w_local_tee(b, 3);
                w_i32_const(b, 9); w_i32_gt_u(b); w_br_if(b, 1);
                w_i32_const(b, 1); w_local_set(b, 8);
                w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
                w_local_get(b, 4); w_i32_const(b, 18); w_i32_lt_u(b);
                w_if(b, WT_VOID);
                    w_local_get(b, 9); w_i64_const(b, 10); w_i64_mul(b);
                    w_local_get(b, 3); w_i64_extend_i32_u(b); w_i64_add(b); w_local_tee(b, 9);
                    w_i64_const(b, 0); w_i64_ne(b);
                    w_if(b, WT_VOID); w_local_get(b, 4); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 4); w_end(b);
                    w_local_get(b, 5); w_i32_const(b, 1); w_i32_sub(b); w_local_set(b, 5);
                w_end(b);
                w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 8); w_i32_eqz(b);
            w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Unexpected token in JSON"); w_end(b);
        w_end(b);
    w_end(b);

    // Optional exponent part.
    w_local_get(b, 0); w_local_get(b, 1); w_i32_lt_u(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_load8_u(b, 0); w_local_tee(b, 3);
        w_i32_const(b, 101); w_i32_eq(b); w_local_get(b, 3); w_i32_const(b, 69); w_i32_eq(b); w_i32_or(b);
        w_if(b, WT_VOID);
            w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
            w_local_get(b, 0); w_local_get(b, 1); w_i32_lt_u(b);
            w_if(b, WT_VOID);
                w_local_get(b, 0); w_i32_load8_u(b, 0); w_local_tee(b, 3);
                w_i32_const(b, 45); w_i32_eq(b);
                w_if(b, WT_VOID);
                    w_i32_const(b, 1); w_local_set(b, 6);
                    w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
                w_else(b);
                    w_local_get(b, 3); w_i32_const(b, 43); w_i32_eq(b);
                    w_if(b, WT_VOID);
                        w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
                    w_end(b);
                w_end(b);
            w_end(b);
            w_i32_const(b, 0); w_local_set(b, 8);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 0); w_local_get(b, 1); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 0); w_i32_load8_u(b, 0); w_i32_const(b, 48); w_i32_sub(b); w_local_tee(b, 3);
                w_i32_const(b, 9); w_i32_gt_u(b); w_br_if(b, 1);
                w_i32_const(b, 1); w_local_set(b, 8);
                w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
                w_local_get(b, 7); w_i32_const(b, 10000); w_i32_lt_s(b);
                w_if(b, WT_VOID);
                    w_local_get(b, 7); w_i32_const(b, 10); w_i32_mul(b); w_local_get(b, 3); w_i32_add(b); w_local_set(b, 7);
                w_end(b);
                w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 8); w_i32_eqz(b);
            w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Unexpected token in JSON"); w_end(b);
            w_local_get(b, 6);
            w_if(b, WT_VOID); w_local_get(b, 5); w_local_get(b, 7); w_i32_sub(b); w_local_set(b, 5);
            w_else(b); w_local_get(b, 5); w_local_get(b, 7); w_i32_add(b); w_local_set(b, 5);
            w_end(b);
        w_end(b);
    w_end(b);

    // Zero mantissa -> +/-0.0.
    w_local_get(b, 9); w_i64_eqz(b);
    w_if(b, WT_VOID);
        w_local_get(b, 2);
        w_if(b, WT_I64); w_f64_const(b, 0.0); w_f64_neg(b); w_i64_reinterpret_f64(b);
        w_else(b); w_i64_const(b, 0);
        w_end(b);
        w_local_get(b, 0);
        w_return(b);
    w_end(b);

    w_local_get(b, 9); w_f64_convert_i64_s(b); w_local_set(b, 10);
    w_local_get(b, 5); w_i32_const(b, 0); w_i32_gt_s(b);
    w_if(b, WT_VOID);
        w_local_get(b, 5); w_i32_const(b, 308); w_i32_gt_s(b);
        w_if(b, WT_VOID);
            w_f64_const(b, 1.0 / 0.0); w_local_set(b, 10);
        w_else(b);
            w_local_get(b, 5); w_local_set(b, 7);
            w_f64_const(b, 10.0); w_local_set(b, 11);
            w_f64_const(b, 1.0); w_local_set(b, 12);
            w_block(b, WT_VOID); w_loop(b, WT_VOID);
                w_local_get(b, 7); w_i32_eqz(b); w_br_if(b, 1);
                w_local_get(b, 7); w_i32_const(b, 1); w_i32_and(b);
                w_if(b, WT_VOID); w_local_get(b, 12); w_local_get(b, 11); w_f64_mul(b); w_local_set(b, 12); w_end(b);
                w_local_get(b, 11); w_local_get(b, 11); w_f64_mul(b); w_local_set(b, 11);
                w_local_get(b, 7); w_i32_const(b, 1); w_i32_shr_u(b); w_local_set(b, 7);
                w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 10); w_local_get(b, 12); w_f64_mul(b); w_local_set(b, 10);
        w_end(b);
    w_else(b);
        w_local_get(b, 5); w_i32_const(b, 0); w_i32_lt_s(b);
        w_if(b, WT_VOID);
            w_i32_const(b, 0); w_local_get(b, 5); w_i32_sub(b); w_local_tee(b, 7);
            w_i32_const(b, 340); w_i32_gt_s(b);
            w_if(b, WT_VOID);
                w_f64_const(b, 0.0); w_local_set(b, 10);
            w_else(b);
                w_local_get(b, 7); w_i32_const(b, 308); w_i32_gt_s(b);
                w_if(b, WT_VOID);
                    w_local_get(b, 10); w_f64_const(b, 1e200); w_f64_div(b); w_local_set(b, 10);
                    w_local_get(b, 7); w_i32_const(b, 200); w_i32_sub(b); w_local_set(b, 7);
                w_end(b);
                w_f64_const(b, 10.0); w_local_set(b, 11);
                w_f64_const(b, 1.0); w_local_set(b, 12);
                w_block(b, WT_VOID); w_loop(b, WT_VOID);
                    w_local_get(b, 7); w_i32_eqz(b); w_br_if(b, 1);
                    w_local_get(b, 7); w_i32_const(b, 1); w_i32_and(b);
                    w_if(b, WT_VOID); w_local_get(b, 12); w_local_get(b, 11); w_f64_mul(b); w_local_set(b, 12); w_end(b);
                    w_local_get(b, 11); w_local_get(b, 11); w_f64_mul(b); w_local_set(b, 11);
                    w_local_get(b, 7); w_i32_const(b, 1); w_i32_shr_u(b); w_local_set(b, 7);
                    w_br(b, 0);
                w_end(b); w_end(b);
                w_local_get(b, 10); w_local_get(b, 12); w_f64_div(b); w_local_set(b, 10);
            w_end(b);
        w_end(b);
    w_end(b);
    w_local_get(b, 2);
    w_if(b, WT_VOID); w_local_get(b, 10); w_f64_neg(b); w_local_set(b, 10); w_end(b);
    w_local_get(b, 10); w_i64_reinterpret_f64(b);
    w_local_get(b, 0);
    wm_set_func_body(wm, f, 7, 1, 3, b[..]);
    return f;
}

// Private helper: parse JSON array starting right after '[' -> (TAG_ARR, new_p).
fn emit_json_parse_arr(wm: WasmModule&, rt: RtPlan&, m: Model&, fn_arr: i64, fn_obj: i64, fn_str: i64, fn_num: i64) {
    var b: u8[>..] = [];
    // params: 0=p, 1=end
    // locals i32: 2=c, 3=arr, 4=data, 5=len, 6=cap, 7=tmp, 8=new_data
    // locals i64: 9=elem
    w_json_skip_ws(b, 0, 1, 2);
    // Empty array []: single 48-byte header allocation (rt_arr_set grows on demand).
    w_local_get(b, 0); w_local_get(b, 1); w_i32_lt_u(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_load8_u(b, 0); w_i32_const(b, 93); w_i32_eq(b);
        w_if(b, WT_VOID);
            w_i32_const(b, 48); w_call(b, rt.fn_alloc); w_local_set(b, 3);
            w_local_get(b, 3); w_i32_const(b, OK_ARR); w_i32_store(b, 0);
            w_local_get(b, 3); w_global_get(b, rt.g_arr_proto); w_i32_store(b, 4);
            w_local_get(b, 3); w_i64_extend_i32_u(b); w_i64_const(b, TAG_ARR); w_i64_or(b);
            w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b);
            w_return(b);
        w_end(b);
    w_end(b);

    // Non-empty array: single 80-byte allocation (48B header + 4*8B initial elements).
    w_i32_const(b, 80); w_call(b, rt.fn_alloc); w_local_set(b, 3);
    w_local_get(b, 3); w_i32_const(b, 48); w_i32_add(b); w_local_set(b, 4); // data
    w_i32_const(b, 4); w_local_set(b, 6); // cap = 4
    w_local_get(b, 3); w_i32_const(b, OK_ARR); w_i32_store(b, 0);
    w_local_get(b, 3); w_global_get(b, rt.g_arr_proto); w_i32_store(b, 4);
    w_local_get(b, 3); w_i32_const(b, 4); w_i32_store(b, 28);
    w_local_get(b, 3); w_local_get(b, 4); w_i32_store(b, 32);

    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_json_parse_val_inline(b, wm, rt, m, fn_str, fn_num, fn_arr, fn_obj, 0, 1, 2, 9);
        w_local_get(b, 5); w_local_get(b, 6); w_i32_eq(b);
        w_if(b, WT_VOID);
            w_local_get(b, 6); w_i32_const(b, 1); w_i32_shl(b); w_local_tee(b, 6);
            w_i32_const(b, 3); w_i32_shl(b); w_local_set(b, 7); // byte size = new_cap * 8
            w_local_get(b, 7); w_call(b, rt.fn_alloc); w_local_set(b, 8);
            w_local_get(b, 8); w_local_get(b, 4); w_local_get(b, 5); w_i32_const(b, 3); w_i32_shl(b); w_memory_copy(b);
            w_local_get(b, 8); w_local_set(b, 4);
            w_local_get(b, 3); w_local_get(b, 6); w_i32_store(b, 28);
            w_local_get(b, 3); w_local_get(b, 4); w_i32_store(b, 32);
        w_end(b);
        w_local_get(b, 4); w_local_get(b, 5); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
        w_local_get(b, 9); w_i64_store(b, 0);
        w_local_get(b, 5); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 5);
        w_json_skip_ws(b, 0, 1, 2);
        w_local_get(b, 0); w_local_get(b, 1); w_i32_lt_u(b);
        w_if(b, WT_VOID);
            w_local_get(b, 0); w_i32_load8_u(b, 0); w_local_tee(b, 2);
            w_i32_const(b, 44); w_i32_eq(b);
            w_if(b, WT_VOID); w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0); w_br(b, 2); w_end(b);
            w_local_get(b, 2); w_i32_const(b, 93); w_i32_eq(b);
            w_if(b, WT_VOID); w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0); w_br(b, 3); w_end(b);
        w_end(b);
        w_json_throw_syntax(b, wm, rt, m, "Expected ',' or ']' in JSON array");
    w_end(b); w_end(b);

    w_local_get(b, 3); w_local_get(b, 5); w_i32_store(b, 24);
    w_local_get(b, 3); w_i64_extend_i32_u(b); w_i64_const(b, TAG_ARR); w_i64_or(b);
    w_local_get(b, 0);
    wm_set_func_body(wm, fn_arr, 7, 1, 0, b[..]);
}

// Within one parse, repeated short property names can reuse an immutable
// JS string. Each of 16 slots holds the previous input pointer, span and
// string. Match raw bytes through the closing quote, including escapes.
fn emit_json_parse_key(wm: WasmModule&, ty_parse: i64, fn_str: i64, table: i64) -> i64 {
    let f = wm_reserve_func(wm, ty_parse);
    var b: u8[>..] = [];
    // 0=start after opening quote, 1=end, 2=slot, 3=span, 4=next, 5=key
    w_local_get(b, 1); w_local_get(b, 0); w_i32_sub(b); w_i32_const(b, 8); w_i32_lt_u(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_local_get(b, 1); w_call(b, fn_str); w_return(b);
    w_end(b);
    w_local_get(b, 0); w_i32_load8_u(b, 0); w_i32_const(b, 15); w_i32_and(b);
    w_i32_const(b, 4); w_i32_shl(b); w_i32_const(b, table); w_i32_add(b); w_local_tee(b, 2);
    w_i32_load(b, 4); w_local_tee(b, 3);
    w_if(b, WT_VOID);
        w_local_get(b, 2); w_i32_load(b, 0); w_i64_load(b, 0);
        w_local_get(b, 0); w_i64_load(b, 0); w_i64_xor(b);
        // Discard bytes beyond the quote on little-endian Wasm.
        w_i32_const(b, 8); w_local_get(b, 3); w_i32_sub(b); w_i32_const(b, 3); w_i32_shl(b);
        w_i64_extend_i32_u(b); w_i64_shl(b); w_i64_eqz(b);
        w_if(b, WT_VOID);
            w_local_get(b, 2); w_i64_load(b, 8);
            w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_return(b);
        w_end(b);
    w_end(b);
    w_local_get(b, 0); w_local_get(b, 1); w_call(b, fn_str);
    w_local_set(b, 4); w_local_set(b, 5);
    w_local_get(b, 4); w_local_get(b, 0); w_i32_sub(b); w_local_tee(b, 3);
    w_i32_const(b, 8); w_i32_le_u(b);
    w_if(b, WT_VOID);
        w_local_get(b, 2); w_local_get(b, 0); w_i32_store(b, 0);
        w_local_get(b, 2); w_local_get(b, 3); w_i32_store(b, 4);
        w_local_get(b, 2); w_local_get(b, 5); w_i64_store(b, 8);
    w_end(b);
    w_local_get(b, 5); w_local_get(b, 4);
    wm_set_func_body(wm, f, 3, 1, 0, b[..]);
    return f;
}

// Inline key-value pair parser used inside emit_json_parse_obj: parses `"key" : val` into (key_loc, val_loc).
fn w_json_parse_kv(
    b: u8[>..]&,
    wm: WasmModule&,
    rt: RtPlan&,
    m: Model&,
    fn_key: i64,
    fn_str: i64,
    fn_num: i64,
    fn_arr: i64,
    fn_obj: i64,
    key_loc: i64,
    val_loc: i64,
) {
    w_local_get(b, 0); w_local_get(b, 1); w_i32_ge_u(b);
    w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Expected string key in JSON object"); w_end(b);
    w_local_get(b, 0); w_i32_load8_u(b, 0); w_i32_const(b, 34); w_i32_ne(b);
    w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Expected string key in JSON object"); w_end(b);
    w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_get(b, 1); w_call(b, fn_key);
    w_local_set(b, 0); w_local_set(b, key_loc);
    w_json_skip_ws(b, 0, 1, 2);
    w_local_get(b, 0); w_local_get(b, 1); w_i32_ge_u(b);
    w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Expected ':' in JSON object"); w_end(b);
    w_local_get(b, 0); w_i32_load8_u(b, 0); w_i32_const(b, 58); w_i32_ne(b);
    w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Expected ':' in JSON object"); w_end(b);
    w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
    w_json_parse_val_inline(b, wm, rt, m, fn_str, fn_num, fn_arr, fn_obj, 0, 1, 2, val_loc);
}

// Private helper: parse JSON object starting right after '{' -> (TAG_OBJ, new_p).
// Uses exact-sized single allocations for 0/1/2-key objects, inline scan for 3..8 keys,
// and an O(1) open-addressed FNV-1a index for >8 keys to avoid O(N^2) duplicate checks.
fn emit_json_parse_obj(wm: WasmModule&, rt: RtPlan&, m: Model&, fn_obj: i64, fn_arr: i64, fn_str: i64, fn_num: i64, fn_hash: i64, fn_key: i64) {
    var b: u8[>..] = [];
    // params: 0=p, 1=end
    // locals i32 (16): 2=c, 3=obj, 4=props, 5=len, 6=cap, 7=htab, 8=htab_cap,
    //                  9=tmp, 10=entry, 11=ep, 12=kp, 13=slot, 14=mask, 15=found, 16=i, 17=count
    // locals i64 (7):  18=k0, 19=v0, 20=k1, 21=v1, 22=k, 23=v, 24=khdr
    w_json_skip_ws(b, 0, 1, 2);
    // 0-key empty object {}: single 48-byte allocation.
    w_local_get(b, 0); w_local_get(b, 1); w_i32_lt_u(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_load8_u(b, 0); w_i32_const(b, 125); w_i32_eq(b);
        w_if(b, WT_VOID);
            w_i32_const(b, 48); w_call(b, rt.fn_alloc); w_local_set(b, 3);
            w_json_init_obj_hdr(b, rt, 3, -1, 0, 0);
            w_local_get(b, 3); w_i64_extend_i32_u(b); w_i64_const(b, TAG_OBJ); w_i64_or(b);
            w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b);
            w_return(b);
        w_end(b);
    w_end(b);

    // Pair 0 buffered in Wasm locals (k0, v0).
    w_json_parse_kv(b, wm, rt, m, fn_key, fn_str, fn_num, fn_arr, fn_obj, 18, 19);
    w_i32_const(b, 1); w_local_set(b, 17); // count = 1

    // Small-object fast path (1-2 distinct keys buffered in locals before spilling to cap=8).
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_json_skip_ws(b, 0, 1, 2);
        w_local_get(b, 0); w_local_get(b, 1); w_i32_ge_u(b);
        w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Expected ',' or '}' in JSON object"); w_end(b);
        w_local_get(b, 0); w_i32_load8_u(b, 0); w_local_tee(b, 2);
        w_i32_const(b, 125); w_i32_eq(b); // '}' -> materialize exact-sized 1-key or 2-key object!
        w_if(b, WT_VOID);
            w_local_get(b, 17); w_i32_const(b, 1); w_i32_eq(b);
            w_if(b, WT_VOID);
                w_i32_const(b, 88); w_call(b, rt.fn_alloc); w_local_set(b, 3); // 48 + 1*40
                w_local_get(b, 3); w_i32_const(b, 48); w_i32_add(b); w_local_set(b, 4);
                w_json_init_obj_hdr(b, rt, 3, 4, 1, 1);
                w_json_write_prop(b, 4, 18, 19);
            w_else(b);
                w_i32_const(b, 128); w_call(b, rt.fn_alloc); w_local_set(b, 3); // 48 + 2*40
                w_local_get(b, 3); w_i32_const(b, 48); w_i32_add(b); w_local_set(b, 4);
                w_json_init_obj_hdr(b, rt, 3, 4, 2, 2);
                w_json_write_prop(b, 4, 18, 19);
                w_local_get(b, 4); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_add(b); w_local_set(b, 10);
                w_json_write_prop(b, 10, 20, 21);
            w_end(b);
            w_local_get(b, 3); w_i64_extend_i32_u(b); w_i64_const(b, TAG_OBJ); w_i64_or(b);
            w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b);
            w_return(b);
        w_end(b);
        w_local_get(b, 2); w_i32_const(b, 44); w_i32_ne(b);
        w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Expected ',' or '}' in JSON object"); w_end(b);
        w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
        w_json_skip_ws(b, 0, 1, 2);

        // Parse next pair into (k=22, v=23).
        w_json_parse_kv(b, wm, rt, m, fn_key, fn_str, fn_num, fn_arr, fn_obj, 22, 23);
        w_local_get(b, 22); w_i32_wrap_i64(b); w_local_set(b, 12); // kp
        // Duplicate of k0?
        w_local_get(b, 18); w_i32_wrap_i64(b); w_local_set(b, 11);
        w_json_str_eq_ptr(b, rt, 11, 12);
        w_if(b, WT_VOID);
            w_local_get(b, 23); w_local_set(b, 19);
            w_br(b, 1);
        w_end(b);
        // Only 1 key so far -> store as k1/v1.
        w_local_get(b, 17); w_i32_const(b, 1); w_i32_eq(b);
        w_if(b, WT_VOID);
            w_local_get(b, 22); w_local_set(b, 20);
            w_local_get(b, 23); w_local_set(b, 21);
            w_i32_const(b, 2); w_local_set(b, 17);
            w_br(b, 1);
        w_end(b);
        // Duplicate of k1?
        w_local_get(b, 20); w_i32_wrap_i64(b); w_local_set(b, 11);
        w_json_str_eq_ptr(b, rt, 11, 12);
        w_if(b, WT_VOID);
            w_local_get(b, 23); w_local_set(b, 21);
            w_br(b, 1);
        w_end(b);
        // 3rd distinct key -> spill once into a 48 + 8*40 = 368-byte object and enter general loop.
        w_i32_const(b, 368); w_call(b, rt.fn_alloc); w_local_set(b, 3);
        w_local_get(b, 3); w_i32_const(b, 48); w_i32_add(b); w_local_set(b, 4); // props
        w_json_init_obj_hdr(b, rt, 3, 4, 3, 8);
        w_json_write_prop(b, 4, 18, 19);
        w_local_get(b, 4); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_add(b); w_local_set(b, 10);
        w_json_write_prop(b, 10, 20, 21);
        w_local_get(b, 4); w_i32_const(b, PROP_ENTRY_SIZE * 2); w_i32_add(b); w_local_set(b, 10);
        w_json_write_prop(b, 10, 22, 23);
        w_i32_const(b, 3); w_local_set(b, 5); // len = 3
        w_i32_const(b, 8); w_local_set(b, 6); // cap = 8
        w_br(b, 1);
    w_end(b); w_end(b);

    // General object loop (len >= 3; starts at separator after the 3rd pair).
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_json_skip_ws(b, 0, 1, 2);
        w_local_get(b, 0); w_local_get(b, 1); w_i32_lt_u(b);
        w_if(b, WT_VOID);
            w_local_get(b, 0); w_i32_load8_u(b, 0); w_local_tee(b, 2);
            w_i32_const(b, 125); w_i32_eq(b); // '}'
            w_if(b, WT_VOID);
                w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
                w_br(b, 3);
            w_end(b);
            w_local_get(b, 2); w_i32_const(b, 44); w_i32_ne(b); // not ','
            w_if(b, WT_VOID); w_json_throw_syntax(b, wm, rt, m, "Expected ',' or '}' in JSON object"); w_end(b);
            w_local_get(b, 0); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 0);
        w_else(b);
            w_json_throw_syntax(b, wm, rt, m, "Expected ',' or '}' in JSON object");
        w_end(b);

        w_json_skip_ws(b, 0, 1, 2);
        w_json_parse_kv(b, wm, rt, m, fn_key, fn_str, fn_num, fn_arr, fn_obj, 22, 23);
        w_local_get(b, 22); w_i32_wrap_i64(b); w_local_set(b, 12); // kp
        w_i32_const(b, 0); w_local_set(b, 15); // found = 0

        w_local_get(b, 7); w_i32_eqz(b);
        w_if(b, WT_VOID);
            // len <= 8: tight inline scan comparing string lengths before fn_str_eq.
            w_local_get(b, 4); w_local_set(b, 10); // entry = props
            w_local_get(b, 4); w_local_get(b, 5); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_mul(b); w_i32_add(b); w_local_set(b, 9); // props_end
            w_local_get(b, 12); w_i32_load(b, 0); w_local_set(b, 16); // key_len
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 10); w_local_get(b, 9); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 10); w_i32_load(b, 0); w_local_tee(b, 11); // ep
                w_i32_load(b, 0); w_local_get(b, 16); w_i32_eq(b);
                w_if(b, WT_VOID);
                    w_local_get(b, 11); w_local_get(b, 12); w_i32_eq(b);
                    w_if(b, WT_I32); w_i32_const(b, 1);
                    w_else(b); w_local_get(b, 11); w_local_get(b, 12); w_call(b, rt.fn_str_eq);
                    w_end(b);
                    w_if(b, WT_VOID);
                        w_local_get(b, 10); w_local_get(b, 23); w_i64_store(b, 8);
                        w_i32_const(b, 1); w_local_set(b, 15);
                        w_br(b, 3);
                    w_end(b);
                w_end(b);
                w_local_get(b, 10); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_add(b); w_local_set(b, 10);
                w_br(b, 0);
            w_end(b); w_end(b);
        w_else(b);
            // len > 8: O(1) open-addressed FNV-1a probe.
            w_local_get(b, 12); w_call(b, fn_hash);
            w_local_get(b, 14); w_i32_and(b); w_local_set(b, 13); // slot = h & mask
            w_local_get(b, 12); w_i64_load(b, 0); w_local_set(b, 24); // khdr = (hash << 32) | len
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 7); w_local_get(b, 13); w_i32_const(b, 2); w_i32_shl(b); w_i32_add(b);
                w_i32_load(b, 0); w_local_tee(b, 9); // idx1
                w_i32_eqz(b); w_br_if(b, 1); // empty slot -> not found (slot preserved!)
                w_local_get(b, 4); w_local_get(b, 9); w_i32_const(b, 1); w_i32_sub(b);
                w_i32_const(b, PROP_ENTRY_SIZE); w_i32_mul(b); w_i32_add(b); w_local_tee(b, 10);
                w_i32_load(b, 0); w_local_tee(b, 11); // ep
                w_i64_load(b, 0); w_local_get(b, 24); w_i64_eq(b);
                w_if(b, WT_VOID);
                    w_local_get(b, 11); w_local_get(b, 12); w_i32_eq(b);
                    w_if(b, WT_I32); w_i32_const(b, 1);
                    w_else(b); w_local_get(b, 11); w_local_get(b, 12); w_call(b, rt.fn_str_eq);
                    w_end(b);
                    w_if(b, WT_VOID);
                        w_local_get(b, 10); w_local_get(b, 23); w_i64_store(b, 8);
                        w_i32_const(b, 1); w_local_set(b, 15);
                        w_br(b, 3);
                    w_end(b);
                w_end(b);
                w_local_get(b, 13); w_i32_const(b, 1); w_i32_add(b); w_local_get(b, 14); w_i32_and(b); w_local_set(b, 13);
                w_br(b, 0);
            w_end(b); w_end(b);
        w_end(b);

        w_local_get(b, 15); w_i32_eqz(b);
        w_if(b, WT_VOID);
            // Append new property; grow props & build/rebuild hash index when len == cap.
            w_local_get(b, 5); w_local_get(b, 6); w_i32_eq(b);
            w_if(b, WT_VOID);
                w_local_get(b, 6); w_i32_const(b, 1); w_i32_shl(b); w_local_tee(b, 6);
                w_i32_const(b, PROP_ENTRY_SIZE); w_i32_mul(b); w_local_set(b, 9); // new_props bytes
                w_local_get(b, 9); w_call(b, rt.fn_alloc); w_local_set(b, 10); // new_props -> local 10
                w_local_get(b, 10); w_local_get(b, 4); w_local_get(b, 5); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_mul(b); w_memory_copy(b);
                w_local_get(b, 10); w_local_set(b, 4);
                w_local_get(b, 3); w_local_get(b, 4); w_i32_store(b, 8);
                w_local_get(b, 3); w_local_get(b, 6); w_i32_store(b, 16);
                // Build zeroed hash table with htab_cap = cap * 2 (load factor <= 0.5).
                w_local_get(b, 6); w_i32_const(b, 1); w_i32_shl(b); w_local_tee(b, 8);
                w_i32_const(b, 1); w_i32_sub(b); w_local_set(b, 14); // mask = htab_cap - 1
                w_local_get(b, 8); w_i32_const(b, 2); w_i32_shl(b); w_call(b, rt.fn_alloc); w_local_set(b, 7);
                w_i32_const(b, 0); w_local_set(b, 16); // i = 0..len-1
                w_block(b, WT_VOID); w_loop(b, WT_VOID);
                    w_local_get(b, 16); w_local_get(b, 5); w_i32_ge_u(b); w_br_if(b, 1);
                    w_local_get(b, 4); w_local_get(b, 16); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_mul(b); w_i32_add(b);
                    w_i32_load(b, 0); w_call(b, fn_hash);
                    w_local_get(b, 14); w_i32_and(b); w_local_set(b, 13);
                    w_block(b, WT_VOID); w_loop(b, WT_VOID);
                        w_local_get(b, 7); w_local_get(b, 13); w_i32_const(b, 2); w_i32_shl(b); w_i32_add(b);
                        w_i32_load(b, 0); w_i32_eqz(b); w_br_if(b, 1);
                        w_local_get(b, 13); w_i32_const(b, 1); w_i32_add(b); w_local_get(b, 14); w_i32_and(b); w_local_set(b, 13);
                        w_br(b, 0);
                    w_end(b); w_end(b);
                    w_local_get(b, 7); w_local_get(b, 13); w_i32_const(b, 2); w_i32_shl(b); w_i32_add(b);
                    w_local_get(b, 16); w_i32_const(b, 1); w_i32_add(b); w_i32_store(b, 0);
                    w_local_get(b, 16); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 16);
                    w_br(b, 0);
                w_end(b); w_end(b);
                // Locate empty slot in rebuilt table for the new key kp.
                w_local_get(b, 12); w_call(b, fn_hash);
                w_local_get(b, 14); w_i32_and(b); w_local_set(b, 13);
                w_block(b, WT_VOID); w_loop(b, WT_VOID);
                    w_local_get(b, 7); w_local_get(b, 13); w_i32_const(b, 2); w_i32_shl(b); w_i32_add(b);
                    w_i32_load(b, 0); w_i32_eqz(b); w_br_if(b, 1);
                    w_local_get(b, 13); w_i32_const(b, 1); w_i32_add(b); w_local_get(b, 14); w_i32_and(b); w_local_set(b, 13);
                    w_br(b, 0);
                w_end(b); w_end(b);
            w_end(b);
            w_local_get(b, 4); w_local_get(b, 5); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_mul(b); w_i32_add(b); w_local_set(b, 10);
            w_json_write_prop(b, 10, 22, 23);
            w_local_get(b, 7);
            w_if(b, WT_VOID);
                w_local_get(b, 7); w_local_get(b, 13); w_i32_const(b, 2); w_i32_shl(b); w_i32_add(b);
                w_local_get(b, 5); w_i32_const(b, 1); w_i32_add(b); w_i32_store(b, 0);
            w_end(b);
            w_local_get(b, 5); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 5);
        w_end(b);
        w_br(b, 0);
    w_end(b); w_end(b);

    w_local_get(b, 3); w_local_get(b, 5); w_i32_store(b, 12);
    w_local_get(b, 3); w_i64_extend_i32_u(b); w_i64_const(b, TAG_OBJ); w_i64_or(b);
    w_local_get(b, 0);
    wm_set_func_body(wm, fn_obj, 16, 7, 0, b[..]);
}

// Recursive-descent JSON parser entry: rt_json_parse(str_ptr: i32, pos_ptr: i32) -> i64
fn emit_rt_json_parse(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    let p_i32_i32: u8[2] = [WT_I32, WT_I32];
    let r_i64_i32: u8[2] = [WT_I64, WT_I32];
    let ty_parse = wm_add_type(wm, p_i32_i32[..], r_i64_i32[..]);
    let fn_hash = emit_json_str_hash(wm, rt);
    let fn_str = emit_json_parse_str(wm, rt, m, ty_parse);
    let table = rt_align8(rt.data_end);
    rt.data_end = table + 256;
    let fn_key = emit_json_parse_key(wm, ty_parse, fn_str, table);
    let fn_num = emit_json_parse_num(wm, rt, m, ty_parse);
    let fn_arr = wm_reserve_func(wm, ty_parse);
    let fn_obj = wm_reserve_func(wm, ty_parse);
    emit_json_parse_arr(wm, rt, m, fn_arr, fn_obj, fn_str, fn_num);
    emit_json_parse_obj(wm, rt, m, fn_obj, fn_arr, fn_str, fn_num, fn_hash, fn_key);

    var b: u8[>..] = [];
    // Clear even after a previous parse threw or the guest heap moved.
    w_i32_const(b, table); w_i32_const(b, 0); w_i32_const(b, 256); w_memory_fill(b);
    // params: 0=str_ptr, 1=pos_ptr; locals i32: 2=base, 3=p, 4=end, 5=c; local i64: 6=val
    w_local_get(b, 0); w_i32_const(b, 8); w_i32_add(b); w_local_tee(b, 2);
    w_local_get(b, 1); w_i32_load(b, 0); w_i32_add(b); w_local_set(b, 3);
    w_local_get(b, 2); w_local_get(b, 0); w_i32_load(b, 0); w_i32_add(b); w_local_set(b, 4);
    w_json_parse_val_inline(b, wm, rt, m, fn_str, fn_num, fn_arr, fn_obj, 3, 4, 5, 6);
    w_local_get(b, 1); w_local_get(b, 3); w_local_get(b, 2); w_i32_sub(b); w_i32_store(b, 0);
    w_local_get(b, 6);
    wm_set_func_body(wm, rt.fn_json_parse, 4, 1, 0, b[..]);
}

// ---------------------------------------------------------------------------
// RegExp (compiled Wasm matcher: literals, ., ^, $, \d\w\s, [...], [^...], *, +, ?, |, flags g/i)
// ---------------------------------------------------------------------------

// rt_regex_new(pat_val: i64, flags_val: i64) -> i64 (TAG_OBJ kind=OK_REGEXP)
fn emit_rt_regex_new(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // params: 0=pat, 1=flags; locals i32: 2=ptr, 3=fp, 4=flen, 5=i, 6=c, 7=fmask; local i64: 8=obj, 9=ps, 10=fs
    w_local_get(b, 0); w_call(b, rt.fn_to_str); w_local_set(b, 9);
    w_local_get(b, 1); w_i64_const(b, JS_UNDEF); w_i64_eq(b);
    w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "");
    w_else(b); w_local_get(b, 1); w_call(b, rt.fn_to_str);
    w_end(b);
    w_local_set(b, 10);
    w_local_get(b, 10); w_i32_wrap_i64(b); w_local_tee(b, 3); w_i32_load(b, 0); w_local_set(b, 4);
    w_i32_const(b, 0); w_local_set(b, 5);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 5); w_local_get(b, 4); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 3); w_local_get(b, 5); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 6);
        w_i32_const(b, 103); w_i32_eq(b); w_if(b, WT_VOID); w_local_get(b, 7); w_i32_const(b, 1); w_i32_or(b); w_local_set(b, 7); w_end(b);
        w_local_get(b, 6); w_i32_const(b, 105); w_i32_eq(b); w_if(b, WT_VOID); w_local_get(b, 7); w_i32_const(b, 2); w_i32_or(b); w_local_set(b, 7); w_end(b);
        w_local_get(b, 6); w_i32_const(b, 109); w_i32_eq(b); w_if(b, WT_VOID); w_local_get(b, 7); w_i32_const(b, 4); w_i32_or(b); w_local_set(b, 7); w_end(b);
        w_local_get(b, 6); w_i32_const(b, 115); w_i32_eq(b); w_if(b, WT_VOID); w_local_get(b, 7); w_i32_const(b, 8); w_i32_or(b); w_local_set(b, 7); w_end(b);
        w_local_get(b, 5); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 5);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_global_get(b, rt.g_regex_proto); w_call(b, rt.fn_new_obj); w_local_tee(b, 8);
    w_i32_wrap_i64(b); w_local_set(b, 2);
    w_local_get(b, 2); w_i32_const(b, OK_REGEXP); w_i32_store(b, 0);
    w_local_get(b, 2); w_local_get(b, 9); w_i32_wrap_i64(b); w_i32_store(b, 24);
    w_local_get(b, 2); w_local_get(b, 7); w_i32_store(b, 28);
    w_local_get(b, 2); w_i32_const(b, 0); w_i32_store(b, 32);
    w_local_get(b, 2); w_local_get(b, 10); w_i32_wrap_i64(b); w_i32_store(b, 36);
    w_local_get(b, 2); w_push_static_str(b, wm, rt, m, "source"); w_local_get(b, 9); w_i32_const(b, PDF_CONFIG); w_call(b, rt.fn_prop_def_raw);
    w_local_get(b, 2); w_push_static_str(b, wm, rt, m, "flags"); w_local_get(b, 10); w_i32_const(b, PDF_CONFIG); w_call(b, rt.fn_prop_def_raw);
    w_local_get(b, 8);
    wm_set_func_body(wm, rt.fn_regex_new, 6, 3, 0, b[..]);
}

// rt_regex_exec(re_val: i64, str_val: i64) -> i64 (match array with .index or JS_NULL)
fn emit_rt_regex_exec(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // params: 0=re_val, 1=str_val
    // locals i32: 2=rp, 3=pat, 4=plen, 5=sp, 6=slen, 7=fmask, 8=start, 9=pi, 10=si, 11=pc, 12=sc, 13=ok, 14=q, 15=neg, 16=ci, 17=matched, 18=c_lo, 19=c_hi, 20=atom_end
    // locals i64: 21=sval, 22=arr
    w_local_get(b, 0); w_i32_wrap_i64(b); w_local_set(b, 2);
    w_local_get(b, 2); w_i32_load(b, 24); w_local_tee(b, 3); w_i32_load(b, 0); w_local_set(b, 4);
    w_local_get(b, 2); w_i32_load(b, 28); w_local_set(b, 7);
    w_local_get(b, 1); w_call(b, rt.fn_to_str); w_local_tee(b, 21);
    w_i32_wrap_i64(b); w_local_tee(b, 5); w_i32_load(b, 0); w_local_set(b, 6);

    // Starting position: lastIndex if global flag set, else 0.
    w_local_get(b, 7); w_i32_const(b, 1); w_i32_and(b);
    w_if(b, WT_I32); w_local_get(b, 2); w_i32_load(b, 32); w_else(b); w_i32_const(b, 0); w_end(b);
    w_local_set(b, 8);

    // Try matching at each start position 0..slen!
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 8); w_local_get(b, 6); w_i32_gt_s(b); w_br_if(b, 1);
        w_i32_const(b, 0); w_local_set(b, 9);
        w_local_get(b, 8); w_local_set(b, 10);
        w_i32_const(b, 1); w_local_set(b, 13); // ok = 1
        w_i32_const(b, MEM_TMP_BUF); w_i32_const(b, 0); w_i32_store(b, 0); // cap_count = 0
        w_i32_const(b, MEM_TMP_BUF + 4); w_i32_const(b, 8); w_i32_store(b, 0); // cap_open_idx = none
        // Match loop over pattern bytes.
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 9); w_local_get(b, 4); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 3); w_local_get(b, 9); w_i32_add(b); w_i32_load8_u(b, 8); w_local_set(b, 11);
            // '^' start anchor
            w_local_get(b, 11); w_i32_const(b, 94); w_i32_eq(b);
            w_if(b, WT_VOID);
                w_local_get(b, 10); w_i32_const(b, 0); w_i32_ne(b);
                w_if(b, WT_VOID); w_i32_const(b, 0); w_local_set(b, 13); w_br(b, 3); w_end(b);
                w_local_get(b, 9); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 9);
                w_br(b, 1);
            w_end(b);
            // '$' end anchor
            w_local_get(b, 11); w_i32_const(b, 36); w_i32_eq(b);
            w_if(b, WT_VOID);
                w_local_get(b, 10); w_local_get(b, 6); w_i32_ne(b);
                w_if(b, WT_VOID); w_i32_const(b, 0); w_local_set(b, 13); w_br(b, 3); w_end(b);
                w_local_get(b, 9); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 9);
                w_br(b, 1);
            w_end(b);
            // Determine atom end (handle '\x', '(...)', and '[...]') & optional quantifier (*, +, ?).
            // Capture group markers '(' (40) and ')' (41) stored in MEM_TMP_BUF:
            //   MEM_TMP_BUF+0 = cap_count (i32)
            //   MEM_TMP_BUF+4 = cap_open_idx (i32)
            //   MEM_TMP_BUF+8 + g*8 = cap_start, MEM_TMP_BUF+12 + g*8 = cap_end
            w_local_get(b, 11); w_i32_const(b, 40); w_i32_eq(b); // '('
            w_if(b, WT_VOID);
                w_i32_const(b, MEM_TMP_BUF); w_i32_load(b, 0); w_local_tee(b, 16);
                w_i32_const(b, 8); w_i32_lt_u(b);
                w_if(b, WT_VOID);
                    w_i32_const(b, MEM_TMP_BUF + 8); w_local_get(b, 16); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
                    w_local_get(b, 10); w_i32_store(b, 0);
                    w_i32_const(b, MEM_TMP_BUF + 12); w_local_get(b, 16); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
                    w_local_get(b, 10); w_i32_store(b, 0);
                    w_i32_const(b, MEM_TMP_BUF + 4); w_local_get(b, 16); w_i32_store(b, 0);
                    w_i32_const(b, MEM_TMP_BUF); w_local_get(b, 16); w_i32_const(b, 1); w_i32_add(b); w_i32_store(b, 0);
                w_end(b);
                w_local_get(b, 9); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 9);
                // Skip non-capturing prefix `(?:`
                w_local_get(b, 9); w_i32_const(b, 1); w_i32_add(b); w_local_get(b, 4); w_i32_lt_u(b);
                w_if(b, WT_VOID);
                    w_local_get(b, 3); w_local_get(b, 9); w_i32_add(b); w_i32_load8_u(b, 8); w_i32_const(b, 63); w_i32_eq(b);
                    w_local_get(b, 3); w_local_get(b, 9); w_i32_add(b); w_i32_load8_u(b, 9); w_i32_const(b, 58); w_i32_eq(b);
                    w_i32_and(b);
                    w_if(b, WT_VOID);
                        w_local_get(b, 9); w_i32_const(b, 2); w_i32_add(b); w_local_set(b, 9);
                        w_i32_const(b, MEM_TMP_BUF); w_i32_const(b, MEM_TMP_BUF); w_i32_load(b, 0); w_i32_const(b, 1); w_i32_sub(b); w_i32_store(b, 0);
                    w_end(b);
                w_end(b);
                w_br(b, 1);
            w_end(b);
            w_local_get(b, 11); w_i32_const(b, 41); w_i32_eq(b); // ')'
            w_if(b, WT_VOID);
                w_i32_const(b, MEM_TMP_BUF + 4); w_i32_load(b, 0); w_local_tee(b, 16);
                w_i32_const(b, 8); w_i32_lt_u(b);
                w_if(b, WT_VOID);
                    w_i32_const(b, MEM_TMP_BUF + 12); w_local_get(b, 16); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
                    w_local_get(b, 10); w_i32_store(b, 0);
                w_end(b);
                w_local_get(b, 9); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 9);
                w_br(b, 1);
            w_end(b);
            w_local_get(b, 9); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 20);
            w_local_get(b, 11); w_i32_const(b, 92); w_i32_eq(b);
            w_if(b, WT_VOID); w_local_get(b, 9); w_i32_const(b, 2); w_i32_add(b); w_local_set(b, 20); w_end(b);
            w_local_get(b, 11); w_i32_const(b, 91); w_i32_eq(b);
            w_if(b, WT_VOID);
                w_local_get(b, 9); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 20);
                w_block(b, WT_VOID); w_loop(b, WT_VOID);
                    w_local_get(b, 20); w_local_get(b, 4); w_i32_ge_u(b); w_br_if(b, 1);
                    w_local_get(b, 3); w_local_get(b, 20); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 12);
                    w_i32_const(b, 92); w_i32_eq(b);
                    w_if(b, WT_VOID); w_local_get(b, 20); w_i32_const(b, 2); w_i32_add(b); w_local_set(b, 20); w_br(b, 1); w_end(b);
                    w_local_get(b, 12); w_i32_const(b, 93); w_i32_eq(b);
                    w_if(b, WT_VOID); w_local_get(b, 20); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 20); w_br(b, 2); w_end(b);
                    w_local_get(b, 20); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 20); w_br(b, 0);
                w_end(b); w_end(b);
            w_end(b);
            w_i32_const(b, 0); w_local_set(b, 14); // quantifier: 0=once, 1=*, 2=+, 3=?
            w_local_get(b, 20); w_local_get(b, 4); w_i32_lt_u(b);
            w_if(b, WT_VOID);
                w_local_get(b, 3); w_local_get(b, 20); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 12);
                w_i32_const(b, 42); w_i32_eq(b); w_if(b, WT_VOID); w_i32_const(b, 1); w_local_set(b, 14); w_end(b);
                w_local_get(b, 12); w_i32_const(b, 43); w_i32_eq(b); w_if(b, WT_VOID); w_i32_const(b, 2); w_local_set(b, 14); w_end(b);
                w_local_get(b, 12); w_i32_const(b, 63); w_i32_eq(b); w_if(b, WT_VOID); w_i32_const(b, 3); w_local_set(b, 14); w_end(b);
            w_end(b);

            // Greedy repeat match loop for current atom at [9..20).
            w_i32_const(b, 0); w_local_set(b, 17); // match_count = 0
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 10); w_local_get(b, 6); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 5); w_local_get(b, 10); w_i32_add(b); w_i32_load8_u(b, 8); w_local_set(b, 12);
                // Check if byte `sc` (local 12) matches atom at `pi` (local 9). Result -> local 15.
                w_i32_const(b, 0); w_local_set(b, 15);
                w_local_get(b, 11); w_i32_const(b, 46); w_i32_eq(b); // '.'
                w_if(b, WT_VOID);
                    w_local_get(b, 12); w_i32_const(b, 10); w_i32_ne(b); w_local_set(b, 15);
                w_else(b);
                    w_local_get(b, 11); w_i32_const(b, 92); w_i32_eq(b); // '\d', '\w', '\s', or escaped char
                    w_if(b, WT_VOID);
                        w_local_get(b, 3); w_local_get(b, 9); w_i32_add(b); w_i32_load8_u(b, 9); w_local_tee(b, 16);
                        w_i32_const(b, 100); w_i32_eq(b); // \d
                        w_if(b, WT_VOID);
                            w_local_get(b, 12); w_i32_const(b, 48); w_i32_ge_u(b);
                            w_local_get(b, 12); w_i32_const(b, 57); w_i32_le_u(b); w_i32_and(b); w_local_set(b, 15);
                        w_else(b);
                            w_local_get(b, 16); w_i32_const(b, 119); w_i32_eq(b); // \w
                            w_if(b, WT_VOID);
                                w_local_get(b, 12); w_i32_const(b, 48); w_i32_ge_u(b); w_local_get(b, 12); w_i32_const(b, 57); w_i32_le_u(b); w_i32_and(b);
                                w_local_get(b, 12); w_i32_const(b, 65); w_i32_ge_u(b); w_local_get(b, 12); w_i32_const(b, 90); w_i32_le_u(b); w_i32_and(b); w_i32_or(b);
                                w_local_get(b, 12); w_i32_const(b, 97); w_i32_ge_u(b); w_local_get(b, 12); w_i32_const(b, 122); w_i32_le_u(b); w_i32_and(b); w_i32_or(b);
                                w_local_get(b, 12); w_i32_const(b, 95); w_i32_eq(b); w_i32_or(b); w_local_set(b, 15);
                            w_else(b);
                                w_local_get(b, 16); w_i32_const(b, 115); w_i32_eq(b); // \s
                                w_if(b, WT_VOID);
                                    w_local_get(b, 12); w_i32_const(b, 32); w_i32_le_u(b); w_local_set(b, 15);
                                w_else(b);
                                    w_local_get(b, 12); w_local_get(b, 16); w_i32_eq(b); w_local_set(b, 15);
                                w_end(b);
                            w_end(b);
                        w_end(b);
                    w_else(b);
                        w_local_get(b, 11); w_i32_const(b, 91); w_i32_eq(b); // [...]
                        w_if(b, WT_VOID);
                            w_local_get(b, 9); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 16);
                            w_i32_const(b, 0); w_local_set(b, 19); // negated flag
                            w_local_get(b, 3); w_local_get(b, 16); w_i32_add(b); w_i32_load8_u(b, 8); w_i32_const(b, 94); w_i32_eq(b);
                            w_if(b, WT_VOID); w_i32_const(b, 1); w_local_set(b, 19); w_local_get(b, 16); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 16); w_end(b);
                            w_block(b, WT_VOID); w_loop(b, WT_VOID);
                                w_local_get(b, 16); w_local_get(b, 20); w_i32_const(b, 1); w_i32_sub(b); w_i32_ge_u(b); w_br_if(b, 1);
                                w_local_get(b, 3); w_local_get(b, 16); w_i32_add(b); w_i32_load8_u(b, 8); w_local_set(b, 18);
                                // Handle escaped character inside [...] (e.g. \t, \n, \f, \r, \s, \d, \w, \\, \])
                                w_local_get(b, 18); w_i32_const(b, 92); w_i32_eq(b);
                                w_local_get(b, 16); w_i32_const(b, 1); w_i32_add(b); w_local_get(b, 20); w_i32_const(b, 1); w_i32_sub(b); w_i32_lt_u(b);
                                w_i32_and(b);
                                w_if(b, WT_VOID);
                                    w_local_get(b, 3); w_local_get(b, 16); w_i32_add(b); w_i32_load8_u(b, 9); w_local_set(b, 18);
                                    w_local_get(b, 18); w_i32_const(b, 116); w_i32_eq(b); w_if(b, WT_VOID); w_i32_const(b, 9); w_local_set(b, 18); w_end(b);  // \t
                                    w_local_get(b, 18); w_i32_const(b, 110); w_i32_eq(b); w_if(b, WT_VOID); w_i32_const(b, 10); w_local_set(b, 18); w_end(b); // \n
                                    w_local_get(b, 18); w_i32_const(b, 102); w_i32_eq(b); w_if(b, WT_VOID); w_i32_const(b, 12); w_local_set(b, 18); w_end(b); // \f
                                    w_local_get(b, 18); w_i32_const(b, 114); w_i32_eq(b); w_if(b, WT_VOID); w_i32_const(b, 13); w_local_set(b, 18); w_end(b); // \r
                                    w_local_get(b, 18); w_i32_const(b, 115); w_i32_eq(b); // \s
                                    w_if(b, WT_VOID);
                                        w_local_get(b, 12); w_i32_const(b, 32); w_i32_le_u(b); w_if(b, WT_VOID); w_i32_const(b, 1); w_local_set(b, 15); w_end(b);
                                        w_local_get(b, 16); w_i32_const(b, 2); w_i32_add(b); w_local_set(b, 16); w_br(b, 2);
                                    w_end(b);
                                    w_local_get(b, 18); w_i32_const(b, 100); w_i32_eq(b); // \d
                                    w_if(b, WT_VOID);
                                        w_local_get(b, 12); w_i32_const(b, 48); w_i32_ge_u(b); w_local_get(b, 12); w_i32_const(b, 57); w_i32_le_u(b); w_i32_and(b);
                                        w_if(b, WT_VOID); w_i32_const(b, 1); w_local_set(b, 15); w_end(b);
                                        w_local_get(b, 16); w_i32_const(b, 2); w_i32_add(b); w_local_set(b, 16); w_br(b, 2);
                                    w_end(b);
                                    w_local_get(b, 12); w_local_get(b, 18); w_i32_eq(b);
                                    w_if(b, WT_VOID); w_i32_const(b, 1); w_local_set(b, 15); w_end(b);
                                    w_local_get(b, 16); w_i32_const(b, 2); w_i32_add(b); w_local_set(b, 16); w_br(b, 1);
                                w_end(b);
                                w_local_get(b, 16); w_i32_const(b, 2); w_i32_add(b); w_local_get(b, 20); w_i32_const(b, 1); w_i32_sub(b); w_i32_lt_u(b);
                                w_if(b, WT_VOID);
                                    w_local_get(b, 3); w_local_get(b, 16); w_i32_add(b); w_i32_load8_u(b, 9); w_i32_const(b, 45); w_i32_eq(b);
                                    w_if(b, WT_VOID);
                                        w_local_get(b, 12); w_local_get(b, 18); w_i32_ge_u(b);
                                        w_local_get(b, 12); w_local_get(b, 3); w_local_get(b, 16); w_i32_add(b); w_i32_load8_u(b, 10); w_i32_le_u(b);
                                        w_i32_and(b);
                                        w_if(b, WT_VOID); w_i32_const(b, 1); w_local_set(b, 15); w_end(b);
                                        w_local_get(b, 16); w_i32_const(b, 3); w_i32_add(b); w_local_set(b, 16);
                                        w_br(b, 2);
                                    w_end(b);
                                w_end(b);
                                w_local_get(b, 12); w_local_get(b, 18); w_i32_eq(b);
                                w_if(b, WT_VOID); w_i32_const(b, 1); w_local_set(b, 15); w_end(b);
                                w_local_get(b, 16); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 16);
                                w_br(b, 0);
                            w_end(b); w_end(b);
                            w_local_get(b, 19);
                            w_if(b, WT_VOID); w_local_get(b, 15); w_i32_eqz(b); w_local_set(b, 15); w_end(b);
                        w_else(b);
                            // Literal byte match (case-insensitive if flag `i` = bit 1).
                            w_local_get(b, 12); w_local_get(b, 11); w_i32_eq(b); w_local_set(b, 15);
                            w_local_get(b, 15); w_i32_eqz(b); w_local_get(b, 7); w_i32_const(b, 2); w_i32_and(b); w_i32_const(b, 0); w_i32_ne(b); w_i32_and(b);
                            w_if(b, WT_VOID);
                                w_local_get(b, 12); w_i32_const(b, 32); w_i32_or(b);
                                w_local_get(b, 11); w_i32_const(b, 32); w_i32_or(b); w_i32_eq(b);
                                w_local_get(b, 11); w_i32_const(b, 32); w_i32_or(b); w_i32_const(b, 97); w_i32_ge_u(b); w_i32_and(b);
                                w_local_get(b, 11); w_i32_const(b, 32); w_i32_or(b); w_i32_const(b, 122); w_i32_le_u(b); w_i32_and(b);
                                w_local_set(b, 15);
                            w_end(b);
                        w_end(b);
                    w_end(b);
                w_end(b);

                w_local_get(b, 15); w_i32_eqz(b); w_br_if(b, 1);
                w_local_get(b, 10); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 10);
                w_local_get(b, 17); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 17);
                // If quantifier is 0 (once) or 3 (?), stop after 1 match!
                w_local_get(b, 14); w_i32_eqz(b); w_local_get(b, 14); w_i32_const(b, 3); w_i32_eq(b); w_i32_or(b);
                w_br_if(b, 1);
                w_br(b, 0);
            w_end(b); w_end(b);

            // Verify minimum matches required: 1 for once (0) and + (2), 0 for * (1) and ? (3).
            w_local_get(b, 17); w_i32_eqz(b);
            w_local_get(b, 14); w_i32_eqz(b); w_local_get(b, 14); w_i32_const(b, 2); w_i32_eq(b); w_i32_or(b);
            w_i32_and(b);
            w_if(b, WT_VOID); w_i32_const(b, 0); w_local_set(b, 13); w_br(b, 2); w_end(b);

            w_local_get(b, 20); w_local_get(b, 14); w_i32_const(b, 0); w_i32_ne(b); w_i32_add(b); w_local_set(b, 9);
            w_br(b, 0);
        w_end(b); w_end(b);

        w_local_get(b, 13);
        w_if(b, WT_VOID);
            // Match succeeded! Update lastIndex if global, return [matched_str, ...captures] with .index and .input!
            w_local_get(b, 7); w_i32_const(b, 1); w_i32_and(b);
            w_if(b, WT_VOID); w_local_get(b, 2); w_local_get(b, 10); w_i32_store(b, 32); w_end(b);
            w_i32_const(b, 4); w_call(b, rt.fn_new_arr); w_local_tee(b, 22);
            w_local_get(b, 5); w_local_get(b, 8); w_local_get(b, 10); w_call(b, rt.fn_str_slice);
            w_call(b, rt.fn_arr_push); w_drop(b);
            // Push any captured groups recorded in MEM_TMP_BUF!
            w_i32_const(b, 0); w_local_set(b, 16);
            w_i32_const(b, MEM_TMP_BUF); w_i32_load(b, 0); w_local_set(b, 17);
            w_block(b, WT_VOID); w_loop(b, WT_VOID);
                w_local_get(b, 16); w_local_get(b, 17); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 22);
                w_local_get(b, 5);
                w_i32_const(b, MEM_TMP_BUF + 8); w_local_get(b, 16); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b); w_i32_load(b, 0);
                w_i32_const(b, MEM_TMP_BUF + 12); w_local_get(b, 16); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b); w_i32_load(b, 0);
                w_call(b, rt.fn_str_slice);
                w_call(b, rt.fn_arr_push); w_drop(b);
                w_local_get(b, 16); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 16);
                w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 22); w_i32_wrap_i64(b); w_push_static_str(b, wm, rt, m, "index");
            w_local_get(b, 8); w_f64_convert_i32_u(b); w_call(b, rt.fn_box_f64);
            w_i32_const(b, PDF_DEFAULT); w_call(b, rt.fn_prop_def_raw);
            w_local_get(b, 22); w_i32_wrap_i64(b); w_push_static_str(b, wm, rt, m, "input");
            w_local_get(b, 21); w_i32_const(b, PDF_DEFAULT); w_call(b, rt.fn_prop_def_raw);
            w_local_get(b, 22); w_return(b);
        w_end(b);

        w_local_get(b, 8); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 8);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_local_get(b, 2); w_i32_const(b, 0); w_i32_store(b, 32);
    w_i64_const(b, JS_NULL);
    wm_set_func_body(wm, rt.fn_regex_exec, 19, 2, 0, b[..]);
}

// ---------------------------------------------------------------------------
// Promise & Microtask Queue
// ---------------------------------------------------------------------------

fn emit_rt_promises(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    // rt_promise_new() -> i64 (TAG_OBJ kind=OK_PROMISE, state=0 pending)
    {
        var b: u8[>..] = [];
        // local i32: 0=ptr; local i64: 1=obj, 2=arr
        w_global_get(b, rt.g_promise_proto); w_call(b, rt.fn_new_obj); w_local_tee(b, 1);
        w_i32_wrap_i64(b); w_local_set(b, 0);
        w_local_get(b, 0); w_i32_const(b, OK_PROMISE); w_i32_store(b, 0);
        w_local_get(b, 0); w_i32_const(b, 0); w_i32_store(b, 24);
        w_i32_const(b, 2); w_call(b, rt.fn_new_arr); w_local_set(b, 2);
        w_local_get(b, 0); w_local_get(b, 2); w_i32_wrap_i64(b); w_i32_store(b, 28);
        w_local_get(b, 0); w_i64_const(b, JS_UNDEF); w_i64_store(b, 32);
        w_local_get(b, 1);
        wm_set_func_body(wm, rt.fn_promise_new, 1, 2, 0, b[..]);
    }
    // rt_promise_resolve_val(val: i64) -> i64 (settled fulfilled promise, or pass-through if already Promise)
    {
        var b: u8[>..] = [];
        // param 0: val; local i32: 1=ptr; local i64: 2=p
        w_is_objlike_local(b, 0);
        w_if(b, WT_VOID);
            w_local_get(b, 0); w_i32_wrap_i64(b); w_i32_load(b, 0); w_i32_const(b, OK_PROMISE); w_i32_eq(b);
            w_if(b, WT_VOID); w_local_get(b, 0); w_return(b); w_end(b);
        w_end(b);
        w_call(b, rt.fn_promise_new); w_local_tee(b, 2);
        w_i32_wrap_i64(b); w_local_set(b, 1);
        w_local_get(b, 1); w_i32_const(b, 1); w_i32_store(b, 24);
        w_local_get(b, 1); w_local_get(b, 0); w_i64_store(b, 32);
        w_local_get(b, 2);
        wm_set_func_body(wm, rt.fn_promise_resolve_val, 1, 1, 0, b[..]);
    }
    // rt_promise_reject_val(err: i64) -> i64 (settled rejected promise)
    {
        var b: u8[>..] = [];
        // param 0: err; local i32: 1=ptr; local i64: 2=p
        w_call(b, rt.fn_promise_new); w_local_tee(b, 2);
        w_i32_wrap_i64(b); w_local_set(b, 1);
        w_local_get(b, 1); w_i32_const(b, 2); w_i32_store(b, 24);
        w_local_get(b, 1); w_local_get(b, 0); w_i64_store(b, 32);
        w_local_get(b, 2);
        wm_set_func_body(wm, rt.fn_promise_reject_val, 1, 1, 0, b[..]);
    }
    // rt_promise_settle(prom: i64, state: i32, val: i64) -> void
    // Settles a pending Promise; if state==1 and val is a pending Promise, chains val -> prom!
    {
        var b: u8[>..] = [];
        // params: 0=prom(i64), 1=state(i32), 2=val(i64)
        // locals i32: 3=pp, 4=vp, 5=hp, 6=hlen, 7=hi
        // locals i64: 8=rec
        w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 3); w_i32_load(b, 24);
        w_if(b, WT_VOID); w_return(b); w_end(b); // already settled
        w_local_get(b, 1); w_i32_const(b, 1); w_i32_eq(b);
        w_if(b, WT_VOID);
            w_is_objlike_local(b, 2);
            w_if(b, WT_VOID);
                w_local_get(b, 2); w_i32_wrap_i64(b); w_local_tee(b, 4); w_i32_load(b, 0); w_i32_const(b, OK_PROMISE); w_i32_eq(b);
                w_if(b, WT_VOID);
                    w_local_get(b, 4); w_i32_load(b, 24); w_i32_eqz(b);
                    w_if(b, WT_VOID);
                        // val is a PENDING Promise: forward its future settlement to prom!
                        w_i32_const(b, 4); w_call(b, rt.fn_new_arr); w_local_tee(b, 8);
                        w_local_get(b, 2); w_call(b, rt.fn_arr_push);
                        w_i64_const(b, JS_UNDEF); w_call(b, rt.fn_arr_push);
                        w_i64_const(b, JS_UNDEF); w_call(b, rt.fn_arr_push);
                        w_local_get(b, 0); w_call(b, rt.fn_arr_push); w_drop(b);
                        w_local_get(b, 4); w_i32_load(b, 28); w_i64_extend_i32_u(b); w_i64_const(b, TAG_ARR); w_i64_or(b);
                        w_local_get(b, 8); w_call(b, rt.fn_arr_push); w_drop(b);
                        w_return(b);
                    w_end(b);
                    // val is already settled: adopt its state & value!
                    w_local_get(b, 4); w_i32_load(b, 24); w_local_set(b, 1);
                    w_local_get(b, 4); w_i64_load(b, 32); w_local_set(b, 2);
                w_end(b);
            w_end(b);
        w_end(b);
        w_local_get(b, 3); w_local_get(b, 1); w_i32_store(b, 24);
        w_local_get(b, 3); w_local_get(b, 2); w_i64_store(b, 32);
        // Move pending handlers onto g_microtasks!
        w_local_get(b, 3); w_i32_load(b, 28); w_local_tee(b, 5); w_i32_load(b, 24); w_local_set(b, 6);
        w_i32_const(b, 0); w_local_set(b, 7);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 7); w_local_get(b, 6); w_i32_ge_u(b); w_br_if(b, 1);
            w_global_get(b, rt.g_microtasks); w_i64_extend_i32_u(b); w_i64_const(b, TAG_ARR); w_i64_or(b);
            w_local_get(b, 5); w_i32_load(b, 32); w_local_get(b, 7); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b); w_i64_load(b, 0);
            w_call(b, rt.fn_arr_push); w_drop(b);
            w_local_get(b, 7); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 7);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 5); w_i32_const(b, 0); w_i32_store(b, 24);
        wm_set_func_body(wm, rt.fn_promise_settle, 5, 1, 0, b[..]);
    }
    // rt_promise_then(prom: i64, on_ful: i64, on_rej: i64) -> i64 (chained Promise)
    {
        var b: u8[>..] = [];
        // params: 0=prom, 1=on_ful, 2=on_rej
        // locals i32: 3=pp, 4=st, 5=sp, 6=harr_ptr
        // locals i64: 7=next_p, 8=val, 9=cb, 10=res, 11=rec
        w_call(b, rt.fn_promise_new); w_local_set(b, 7);
        w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 3); w_i32_load(b, 24); w_local_set(b, 4);
        w_local_get(b, 4); w_i32_const(b, 0); w_i32_ne(b);
        w_if(b, WT_VOID);
            // Already settled: enqueue microtask record [prom, on_ful, on_rej, next_p] onto g_microtasks!
            w_i32_const(b, 4); w_call(b, rt.fn_new_arr); w_local_tee(b, 11);
            w_local_get(b, 0); w_call(b, rt.fn_arr_push);
            w_local_get(b, 1); w_call(b, rt.fn_arr_push);
            w_local_get(b, 2); w_call(b, rt.fn_arr_push);
            w_local_get(b, 7); w_call(b, rt.fn_arr_push); w_drop(b);
            w_global_get(b, rt.g_microtasks); w_i64_extend_i32_u(b); w_i64_const(b, TAG_ARR); w_i64_or(b);
            w_local_get(b, 11); w_call(b, rt.fn_arr_push); w_drop(b);
        w_else(b);
            // Pending: push handler record onto prom's handlers array.
            w_i32_const(b, 4); w_call(b, rt.fn_new_arr); w_local_tee(b, 11);
            w_local_get(b, 0); w_call(b, rt.fn_arr_push);
            w_local_get(b, 1); w_call(b, rt.fn_arr_push);
            w_local_get(b, 2); w_call(b, rt.fn_arr_push);
            w_local_get(b, 7); w_call(b, rt.fn_arr_push); w_drop(b);
            w_local_get(b, 3); w_i32_load(b, 28); w_i64_extend_i32_u(b); w_i64_const(b, TAG_ARR); w_i64_or(b);
            w_local_get(b, 11); w_call(b, rt.fn_arr_push); w_drop(b);
        w_end(b);
        w_local_get(b, 7);
        wm_set_func_body(wm, rt.fn_promise_then, 4, 5, 0, b[..]);
    }
    // rt_async_trampoline(fn_slot: i32, env: i32, this_val: i64, argv: i32, argc: i32, prom: i64) -> void
    {
        var b: u8[>..] = [];
        // params: 0=fn_slot(i32), 1=env(i32), 2=this_val(i64), 3=argv(i32), 4=argc(i32), 5=prom(i64)
        // locals i64: 6=res, 7=exn
        w_block(b, WT_VOID);
        w_block(b, WT_I64);
        w_try_table_catch(b, WT_VOID, rt.tag_js_exn, 0);
            w_local_get(b, 1); // env
            w_local_get(b, 2); // this_val
            w_local_get(b, 3); // argv
            w_local_get(b, 4); // argc
            w_i64_const(b, JS_UNDEF); // new_target
            w_local_get(b, 0); // fn_slot
            w_call_indirect(b, rt.ty_js_fn, 0);
            w_local_set(b, 6);
            w_local_get(b, 5); w_i32_const(b, 1); w_local_get(b, 6);
            w_call(b, rt.fn_promise_settle);
        w_end(b); // end try_table
        w_br(b, 1);
        w_end(b); // caught exn on stack
        w_local_set(b, 7);
        w_local_get(b, 5); w_i32_const(b, 2); w_local_get(b, 7);
        w_call(b, rt.fn_promise_settle);
        w_end(b);
        wm_set_func_body(wm, rt.fn_async_trampoline, 0, 2, 0, b[..]);
    }
    // rt_async_attach(awaited: i64, k: (ref null $ct_resume)) -> void
    {
        var b: u8[>..] = [];
        // params: 0=awaited(i64), 1=k((ref null ct_resume))
        // locals i32: 2=i, 3=len, 4=cid, 5=aptr
        // locals i64: 6=rec
        w_table_size(b, 1); w_local_set(b, 3);
        w_i32_const(b, -1); w_local_set(b, 4);
        w_i32_const(b, 0); w_local_set(b, 2);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 2); w_local_get(b, 3); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 2); w_table_get(b, 1); w_ref_is_null(b);
            w_if(b, WT_VOID);
                w_local_get(b, 2); w_local_set(b, 4);
                w_br(b, 2);
            w_end(b);
            w_local_get(b, 2); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 2);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 4); w_i32_const(b, 0); w_i32_lt_s(b);
        w_if(b, WT_VOID);
            w_ref_null_idx(b, rt.ct_resume); w_i32_const(b, 16); w_table_grow(b, 1);
            w_local_set(b, 4);
        w_end(b);
        w_local_get(b, 4); w_local_get(b, 1); w_table_set(b, 1);
        // Enqueue continuation record [awaited, cid_i64, JS_UNDEF, JS_HOLE] on awaited.handlers or g_microtasks!
        w_i32_const(b, 4); w_call(b, rt.fn_new_arr); w_local_tee(b, 6);
        w_local_get(b, 0); w_call(b, rt.fn_arr_push);
        w_local_get(b, 4); w_i64_extend_i32_u(b); w_call(b, rt.fn_arr_push);
        w_i64_const(b, JS_UNDEF); w_call(b, rt.fn_arr_push);
        w_i64_const(b, JS_HOLE); w_call(b, rt.fn_arr_push); w_drop(b);
        w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 5); w_i32_load(b, 24);
        w_if(b, WT_VOID);
            w_global_get(b, rt.g_microtasks); w_i64_extend_i32_u(b); w_i64_const(b, TAG_ARR); w_i64_or(b);
            w_local_get(b, 6); w_call(b, rt.fn_arr_push); w_drop(b);
        w_else(b);
            w_local_get(b, 5); w_i32_load(b, 28); w_i64_extend_i32_u(b); w_i64_const(b, TAG_ARR); w_i64_or(b);
            w_local_get(b, 6); w_call(b, rt.fn_arr_push); w_drop(b);
        w_end(b);
        wm_set_func_body(wm, rt.fn_async_attach, 4, 1, 0, b[..]);
    }
    // rt_async_start(fn_slot: i32, env: i32, this_val: i64, argv: i32, argc: i32) -> i64 (Promise)
    {
        var b: u8[>..] = [];
        // params: 0=fn_slot(i32), 1=env(i32), 2=this_val(i64), 3=argv(i32), 4=argc(i32)
        // locals i32: 5=argv_copy, 6=i
        // locals i64: 7=prom
        w_call(b, rt.fn_promise_new); w_local_set(b, 7);
        // Copy argv to heap so concurrent suspended async tasks never alias g_arg_sp!
        w_i32_const(b, 0); w_local_set(b, 5);
        w_local_get(b, 4); w_i32_const(b, 0); w_i32_gt_u(b);
        w_if(b, WT_VOID);
            w_local_get(b, 4); w_i32_const(b, 3); w_i32_shl(b); w_call(b, rt.fn_alloc); w_local_set(b, 5);
            w_i32_const(b, 0); w_local_set(b, 6);
            w_block(b, WT_VOID); w_loop(b, WT_VOID);
                w_local_get(b, 6); w_local_get(b, 4); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 5); w_local_get(b, 6); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
                w_local_get(b, 3); w_local_get(b, 6); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b); w_i64_load(b, 0);
                w_i64_store(b, 0);
                w_local_get(b, 6); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 6);
                w_br(b, 0);
            w_end(b); w_end(b);
        w_end(b);
        w_block_type(b, rt.ty_on_suspend_blk);
            w_local_get(b, 0); // fn_slot
            w_local_get(b, 1); // env
            w_local_get(b, 2); // this_val
            w_local_get(b, 5); // argv_copy
            w_local_get(b, 4); // argc
            w_local_get(b, 7); // prom
            w_ref_func(b, rt.fn_async_trampoline);
            w_cont_new(b, rt.ct_async);
            w_resume_on(b, rt.ct_async, rt.tag_await, 0);
            w_local_get(b, 7); w_return(b);
        w_end(b); // suspended! stack has [awaited: i64, k: (ref null ct_resume)]
        w_call(b, rt.fn_async_attach);
        w_local_get(b, 7);
        wm_set_func_body(wm, rt.fn_async_start, 2, 1, 0, b[..]);
    }
    // rt_async_resume(cid: i32, val: i64, is_throw: i32) -> void
    {
        var b: u8[>..] = [];
        // params: 0=cid(i32), 1=val(i64), 2=is_throw(i32)
        // local ref: 3=k((ref null ct_resume))
        w_local_get(b, 0); w_table_get(b, 1); w_local_set(b, 3);
        w_local_get(b, 0); w_ref_null_idx(b, rt.ct_resume); w_table_set(b, 1);
        w_local_get(b, 3); w_ref_is_null(b);
        w_if(b, WT_VOID); w_return(b); w_end(b);
        w_block_type(b, rt.ty_on_suspend_blk);
            w_local_get(b, 1); // val
            w_local_get(b, 2); // is_throw
            w_local_get(b, 3); // k
            w_resume_on(b, rt.ct_resume, rt.tag_await, 0);
            w_return(b);
        w_end(b); // suspended again! stack has [awaited: i64, k2: (ref null ct_resume)]
        w_call(b, rt.fn_async_attach);
        wm_set_func_body_ext(wm, rt.fn_async_resume, 0, 0, 0, rt.ct_resume, 1, b[..]);
    }
    // rt_promise_drain() -> void: drains all queued promise microtasks & resumed async continuations until empty!
    {
        var b: u8[>..] = [];
        // locals i32: 0=qptr, 1=idx, 2=rptr, 3=pp, 4=st, 5=sp
        // locals i64: 6=rec, 7=prom, 8=on_f, 9=on_r, 10=next_p, 11=val, 12=cb, 13=res, 14=caught
        w_global_get(b, rt.g_microtasks); w_local_tee(b, 0); w_i32_eqz(b);
        w_if(b, WT_VOID); w_return(b); w_end(b);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            // Read persistent queue head from qptr + 20 so re-entrant drains never re-run tasks!
            w_local_get(b, 0); w_i32_load(b, 20); w_local_tee(b, 1);
            w_local_get(b, 0); w_i32_load(b, 24); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 0); w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_i32_store(b, 20);
            w_local_get(b, 0); w_i32_load(b, 32); w_local_get(b, 1); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
            w_i64_load(b, 0); w_local_tee(b, 6); w_i32_wrap_i64(b); w_local_set(b, 2);

            w_local_get(b, 2); w_i32_load(b, 32); w_i64_load(b, 0); w_local_set(b, 7);  // prom
            w_local_get(b, 2); w_i32_load(b, 32); w_i64_load(b, 8); w_local_set(b, 8);  // on_f (or cid)
            w_local_get(b, 2); w_i32_load(b, 32); w_i64_load(b, 16); w_local_set(b, 9); // on_r
            w_local_get(b, 2); w_i32_load(b, 32); w_i64_load(b, 24); w_local_set(b, 10); // next_p (or JS_HOLE for cont)
            w_local_get(b, 7); w_i32_wrap_i64(b); w_local_tee(b, 3); w_i32_load(b, 24); w_local_set(b, 4);
            w_local_get(b, 3); w_i64_load(b, 32); w_local_set(b, 11);

            // Continuation resume record? (next_p == JS_HOLE)
            w_local_get(b, 10); w_i64_const(b, JS_HOLE); w_i64_eq(b);
            w_if(b, WT_VOID);
                w_local_get(b, 8); w_i32_wrap_i64(b); // cid
                w_local_get(b, 11); // settled val
                w_local_get(b, 4); w_i32_const(b, 2); w_i32_eq(b); // is_throw
                w_call(b, rt.fn_async_resume);
                w_br(b, 1);
            w_end(b);

            w_local_get(b, 4); w_i32_const(b, 1); w_i32_eq(b);
            w_if(b, WT_I64); w_local_get(b, 8); w_else(b); w_local_get(b, 9); w_end(b);
            w_local_set(b, 12);

            w_has_tag_local(b, 12, TAG_FN);
            w_if(b, WT_VOID);
                w_block(b, WT_VOID);
                w_block(b, WT_I64);
                w_try_table_catch(b, WT_VOID, rt.tag_js_exn, 0);
                    w_global_get(b, rt.g_arg_sp); w_local_tee(b, 5);
                    w_local_get(b, 11); w_i64_store(b, 0);
                    w_local_get(b, 5); w_i32_const(b, 8); w_i32_add(b); w_global_set(b, rt.g_arg_sp);
                    w_local_get(b, 12); w_i64_const(b, JS_UNDEF); w_local_get(b, 5); w_i32_const(b, 1); w_i64_const(b, JS_UNDEF);
                    w_call(b, rt.fn_call); w_local_set(b, 13);
                    w_local_get(b, 5); w_global_set(b, rt.g_arg_sp);
                    w_local_get(b, 10); w_i32_const(b, 1); w_local_get(b, 13);
                    w_call(b, rt.fn_promise_settle);
                w_end(b);
                w_br(b, 1);
                w_end(b);
                w_local_set(b, 14);
                w_local_get(b, 5); w_global_set(b, rt.g_arg_sp);
                w_local_get(b, 10); w_i32_const(b, 2); w_local_get(b, 14);
                w_call(b, rt.fn_promise_settle);
                w_end(b);
            w_else(b);
                w_local_get(b, 10); w_local_get(b, 4); w_local_get(b, 11);
                w_call(b, rt.fn_promise_settle);
            w_end(b);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 0); w_i32_const(b, 0); w_i32_store(b, 20);
        w_local_get(b, 0); w_i32_const(b, 0); w_i32_store(b, 24);
        wm_set_func_body(wm, rt.fn_promise_drain, 6, 9, 0, b[..]);
    }
    // rt_await(v: i64) -> i64: if pending Promise, suspends Wasm continuation via Stack Switching!
    {
        var b: u8[>..] = [];
        // param 0: v; locals i32: 1=ptr, 2=st, 3=is_throw; local i64: 4=res
        w_is_objlike_local(b, 0);
        w_if(b, WT_VOID);
            w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 1); w_i32_load(b, 0); w_i32_const(b, OK_PROMISE); w_i32_eq(b);
            w_if(b, WT_VOID);
                w_local_get(b, 1); w_i32_load(b, 24); w_local_tee(b, 2);
                w_i32_eqz(b);
                w_if(b, WT_VOID);
                    // Pending Promise -> suspend continuation via Wasm Stack Switching!
                    w_local_get(b, 0);
                    w_suspend(b, rt.tag_await); // -> [res: i64, is_throw: i32]
                    w_local_set(b, 3);
                    w_local_set(b, 4);
                    w_local_get(b, 3);
                    w_if(b, WT_VOID); w_local_get(b, 4); w_throw(b, rt.tag_js_exn); w_end(b);
                    w_local_get(b, 4); w_return(b);
                w_end(b);
                w_local_get(b, 2); w_i32_const(b, 2); w_i32_eq(b);
                w_if(b, WT_VOID); w_local_get(b, 1); w_i64_load(b, 32); w_throw(b, rt.tag_js_exn); w_end(b);
                w_local_get(b, 1); w_i64_load(b, 32); w_return(b);
            w_end(b);
        w_end(b);
        w_local_get(b, 0);
        wm_set_func_body(wm, rt.fn_await, 3, 1, 0, b[..]);
    }
}
