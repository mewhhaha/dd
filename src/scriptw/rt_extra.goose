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

fn json_escape_needed(b: u8[>..]&) {
    w_local_get(b, 4); w_i32_const(b, 34); w_i32_eq(b);
    for c in "\\\n\r\t" {
        w_local_get(b, 4); w_i32_const(b, c); w_i32_eq(b); w_i32_or(b);
    }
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
    // String: quote & escape '"', '\\', '\n', '\r', '\t'.
    w_has_tag_local(b, 0, TAG_STR);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 1); w_i32_load(b, 0); w_local_set(b, 2);
        // A plain UTF-8 string needs one allocation and one copy. Escaped
        // bytes add one character each. Count them before reserving space.
        w_i32_const(b, 0); w_local_set(b, 3);
        w_i32_const(b, 0); w_local_set(b, 5);
        w_block(b, WT_VOID); w_loop(b, WT_VOID);
            w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 1); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_local_set(b, 4);
            w_local_get(b, 5); json_escape_needed(b); w_i32_add(b); w_local_set(b, 5);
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
                json_escape_needed(b);
                w_if(b, WT_VOID);
                    w_local_get(b, 6); w_i32_const(b, 92); w_i32_store8(b, 0);
                    w_local_get(b, 6); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 6);
                    for i in 3 {
                        w_local_get(b, 4); w_i32_const(b, "\n\r\t"[i]); w_i32_eq(b);
                        w_if(b, WT_VOID); w_i32_const(b, "nrt"[i]); w_local_set(b, 4); w_end(b);
                    }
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
        w_push_static_str(b, wm, rt, m, "{"); w_local_set(b, 8);
        w_i32_const(b, 1); w_local_set(b, 5); // first=1
        w_i32_const(b, 0); w_local_set(b, 3);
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
                    w_local_get(b, 0); w_local_get(b, 11); w_call(b, rt.fn_prop_get);
                    w_call(b, rt.fn_json_stringify); w_local_tee(b, 10);
                    w_i64_const(b, JS_UNDEF); w_i64_ne(b);
                    w_if(b, WT_VOID);
                        w_local_get(b, 5); w_i32_eqz(b);
                        w_if(b, WT_VOID); w_local_get(b, 8); w_push_static_str(b, wm, rt, m, ","); w_call(b, rt.fn_str_concat); w_local_set(b, 8); w_end(b);
                        w_i32_const(b, 0); w_local_set(b, 5);
                        w_local_get(b, 8); w_local_get(b, 11); w_call(b, rt.fn_json_stringify); w_call(b, rt.fn_str_concat);
                        w_push_static_str(b, wm, rt, m, ":"); w_call(b, rt.fn_str_concat);
                        w_local_get(b, 10); w_call(b, rt.fn_str_concat); w_local_set(b, 8);
                    w_end(b);
                w_end(b);
            w_end(b);
            w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 8); w_push_static_str(b, wm, rt, m, "}"); w_call(b, rt.fn_str_concat); w_return(b);
    w_end(b);
    w_i64_const(b, JS_UNDEF);
    wm_set_func_body(wm, rt.fn_json_stringify, 7, 4, 1, b[..]);
}

// Recursive-descent JSON parser helper: rt_json_parse(str_ptr: i32, pos_ptr: i32) -> i64
// Uses linear-memory i32 cursor at pos_ptr!
fn emit_rt_json_parse(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // params: 0=str_ptr, 1=pos_ptr
    // locals i32: 2=len, 3=pos, 4=c, 5=start, 6=buf_len
    // locals i64: 7=res, 8=key, 9=val
    w_local_get(b, 0); w_i32_load(b, 0); w_local_set(b, 2);
    w_local_get(b, 1); w_i32_load(b, 0); w_local_set(b, 3);
    // Skip whitespace.
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 4);
        w_i32_const(b, 32); w_i32_eq(b);
        w_local_get(b, 4); w_i32_const(b, 9); w_i32_eq(b); w_i32_or(b);
        w_local_get(b, 4); w_i32_const(b, 10); w_i32_eq(b); w_i32_or(b);
        w_local_get(b, 4); w_i32_const(b, 13); w_i32_eq(b); w_i32_or(b);
        w_i32_eqz(b); w_br_if(b, 1);
        w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
        w_br(b, 0);
    w_end(b); w_end(b);

    w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b);
    w_if(b, WT_VOID);
        w_i32_const(b, 4); w_push_static_str(b, wm, rt, m, "Unexpected end of JSON input");
        w_call(b, rt.fn_throw_err);
    w_end(b);
    w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_local_set(b, 4);

    // String "..."
    w_local_get(b, 4); w_i32_const(b, 34); w_i32_eq(b);
    w_if(b, WT_VOID);
        w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
        w_push_static_str(b, wm, rt, m, ""); w_local_set(b, 7);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b);
            w_if(b, WT_VOID);
                w_i32_const(b, 4); w_push_static_str(b, wm, rt, m, "Unterminated JSON string");
                w_call(b, rt.fn_throw_err);
            w_end(b);
            w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 4);
            w_i32_const(b, 34); w_i32_eq(b);
            w_if(b, WT_VOID);
                w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
                w_br(b, 2);
            w_end(b);
            w_local_get(b, 4); w_i32_const(b, 92); w_i32_eq(b);
            w_if(b, WT_VOID);
                w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
                w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b);
                w_if(b, WT_VOID); w_i32_const(b, 4); w_push_static_str(b, wm, rt, m, "Unterminated JSON escape"); w_call(b, rt.fn_throw_err); w_end(b);
                w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_local_set(b, 4);
                // Handle \uXXXX (4 hex digits)
                w_local_get(b, 4); w_i32_const(b, 117); w_i32_eq(b);
                w_if(b, WT_VOID);
                    w_local_get(b, 3); w_i32_const(b, 4); w_i32_add(b); w_local_get(b, 2); w_i32_ge_u(b);
                    w_if(b, WT_VOID); w_i32_const(b, 4); w_push_static_str(b, wm, rt, m, "Invalid JSON unicode escape"); w_call(b, rt.fn_throw_err); w_end(b);
                    w_i32_const(b, 0); w_local_set(b, 6); // codepoint accumulator
                    w_i32_const(b, 1); w_local_set(b, 5); // k = 1..4
                    w_block(b, WT_VOID); w_loop(b, WT_VOID);
                        w_local_get(b, 5); w_i32_const(b, 4); w_i32_gt_u(b); w_br_if(b, 1);
                        w_local_get(b, 0); w_local_get(b, 3); w_local_get(b, 5); w_i32_add(b); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 4);
                        w_i32_const(b, 48); w_i32_ge_u(b); w_local_get(b, 4); w_i32_const(b, 57); w_i32_le_u(b); w_i32_and(b);
                        w_if(b, WT_I32); w_local_get(b, 4); w_i32_const(b, 48); w_i32_sub(b);
                        w_else(b);
                            w_local_get(b, 4); w_i32_const(b, 32); w_i32_or(b); w_local_tee(b, 4);
                            w_i32_const(b, 97); w_i32_ge_u(b); w_local_get(b, 4); w_i32_const(b, 102); w_i32_le_u(b); w_i32_and(b);
                            w_if(b, WT_I32); w_local_get(b, 4); w_i32_const(b, 87); w_i32_sub(b);
                            w_else(b);
                                w_i32_const(b, 4); w_push_static_str(b, wm, rt, m, "Invalid hex digit in JSON unicode escape");
                                w_call(b, rt.fn_throw_err); w_i32_const(b, 0);
                            w_end(b);
                        w_end(b);
                        w_local_get(b, 6); w_i32_const(b, 4); w_i32_shl(b); w_i32_or(b); w_local_set(b, 6);
                        w_local_get(b, 5); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 5);
                        w_br(b, 0);
                    w_end(b); w_end(b);
                    // Encode codepoint (local 6) as UTF-8 in MEM_TMP_BUF!
                    w_local_get(b, 6); w_i32_const(b, 0x80); w_i32_lt_u(b);
                    w_if(b, WT_I32);
                        w_i32_const(b, MEM_TMP_BUF); w_local_get(b, 6); w_i32_store8(b, 0);
                        w_i32_const(b, 1);
                    w_else(b);
                        w_local_get(b, 6); w_i32_const(b, 0x800); w_i32_lt_u(b);
                        w_if(b, WT_I32);
                            w_i32_const(b, MEM_TMP_BUF); w_i32_const(b, 0xC0); w_local_get(b, 6); w_i32_const(b, 6); w_i32_shr_u(b); w_i32_or(b); w_i32_store8(b, 0);
                            w_i32_const(b, MEM_TMP_BUF); w_i32_const(b, 0x80); w_local_get(b, 6); w_i32_const(b, 0x3F); w_i32_and(b); w_i32_or(b); w_i32_store8(b, 1);
                            w_i32_const(b, 2);
                        w_else(b);
                            w_i32_const(b, MEM_TMP_BUF); w_i32_const(b, 0xE0); w_local_get(b, 6); w_i32_const(b, 12); w_i32_shr_u(b); w_i32_or(b); w_i32_store8(b, 0);
                            w_i32_const(b, MEM_TMP_BUF); w_i32_const(b, 0x80); w_local_get(b, 6); w_i32_const(b, 6); w_i32_shr_u(b); w_i32_const(b, 0x3F); w_i32_and(b); w_i32_or(b); w_i32_store8(b, 1);
                            w_i32_const(b, MEM_TMP_BUF); w_i32_const(b, 0x80); w_local_get(b, 6); w_i32_const(b, 0x3F); w_i32_and(b); w_i32_or(b); w_i32_store8(b, 2);
                            w_i32_const(b, 3);
                        w_end(b);
                    w_end(b);
                    w_local_set(b, 5);
                    w_local_get(b, 7); w_i32_const(b, MEM_TMP_BUF); w_local_get(b, 5); w_call(b, rt.fn_str_alloc);
                    w_call(b, rt.fn_str_concat); w_local_set(b, 7);
                    w_local_get(b, 3); w_i32_const(b, 5); w_i32_add(b); w_local_set(b, 3);
                w_else(b);
                    w_local_get(b, 7);
                    w_local_get(b, 4); w_i32_const(b, 110); w_i32_eq(b); // \n
                    w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "\n");
                    w_else(b);
                        w_local_get(b, 4); w_i32_const(b, 114); w_i32_eq(b); // \r
                        w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "\r");
                        w_else(b);
                            w_local_get(b, 4); w_i32_const(b, 116); w_i32_eq(b); // \t
                            w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "\t");
                            w_else(b);
                                w_local_get(b, 4); w_i32_const(b, 98); w_i32_eq(b); // \b
                                w_if(b, WT_I64); w_i32_const(b, MEM_TMP_BUF); w_i32_const(b, 8); w_i32_store8(b, 0); w_i32_const(b, MEM_TMP_BUF); w_i32_const(b, 1); w_call(b, rt.fn_str_alloc);
                                w_else(b);
                                    w_local_get(b, 4); w_i32_const(b, 102); w_i32_eq(b); // \f
                                    w_if(b, WT_I64); w_i32_const(b, MEM_TMP_BUF); w_i32_const(b, 12); w_i32_store8(b, 0); w_i32_const(b, MEM_TMP_BUF); w_i32_const(b, 1); w_call(b, rt.fn_str_alloc);
                                    w_else(b);
                                        w_local_get(b, 4); w_i32_const(b, 34); w_i32_eq(b);
                                        w_local_get(b, 4); w_i32_const(b, 92); w_i32_eq(b); w_i32_or(b);
                                        w_local_get(b, 4); w_i32_const(b, 47); w_i32_eq(b); w_i32_or(b);
                                        w_if(b, WT_I64);
                                            w_local_get(b, 0); w_i32_const(b, 8); w_i32_add(b); w_local_get(b, 3); w_i32_add(b);
                                            w_i32_const(b, 1); w_call(b, rt.fn_str_alloc);
                                        w_else(b);
                                            w_i32_const(b, 4); w_push_static_str(b, wm, rt, m, "Invalid JSON escape character");
                                            w_call(b, rt.fn_throw_err); w_push_static_str(b, wm, rt, m, "");
                                        w_end(b);
                                    w_end(b);
                                w_end(b);
                            w_end(b);
                        w_end(b);
                    w_end(b);
                    w_call(b, rt.fn_str_concat); w_local_set(b, 7);
                    w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
                w_end(b);
            w_else(b);
                // Unescaped control characters < 0x20 are illegal in JSON strings!
                w_local_get(b, 4); w_i32_const(b, 32); w_i32_lt_u(b);
                w_if(b, WT_VOID);
                    w_i32_const(b, 4); w_push_static_str(b, wm, rt, m, "Unescaped control character in JSON string");
                    w_call(b, rt.fn_throw_err);
                w_end(b);
                w_local_get(b, 3); w_local_set(b, 5);
                w_block(b, WT_VOID);
                w_loop(b, WT_VOID);
                    w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
                    w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 4);
                    w_i32_const(b, 34); w_i32_eq(b); w_local_get(b, 4); w_i32_const(b, 92); w_i32_eq(b); w_i32_or(b);
                    w_local_get(b, 4); w_i32_const(b, 32); w_i32_lt_u(b); w_i32_or(b);
                    w_br_if(b, 1);
                    w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
                    w_br(b, 0);
                w_end(b); w_end(b);
                w_local_get(b, 7);
                w_local_get(b, 0); w_i32_const(b, 8); w_i32_add(b); w_local_get(b, 5); w_i32_add(b);
                w_local_get(b, 3); w_local_get(b, 5); w_i32_sub(b);
                w_call(b, rt.fn_str_alloc);
                w_call(b, rt.fn_str_concat); w_local_set(b, 7);
            w_end(b);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 1); w_local_get(b, 3); w_i32_store(b, 0);
        w_local_get(b, 7); w_return(b);
    w_end(b);

    // Array [...]
    w_local_get(b, 4); w_i32_const(b, 91); w_i32_eq(b);
    w_if(b, WT_VOID);
        w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
        w_i32_const(b, 4); w_call(b, rt.fn_new_arr); w_local_set(b, 7);
        // Skip ws
        w_block(b, WT_VOID); w_loop(b, WT_VOID);
            w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_i32_const(b, 32); w_i32_gt_u(b); w_br_if(b, 1);
            w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3); w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 3); w_local_get(b, 2); w_i32_lt_u(b);
        w_if(b, WT_VOID);
            w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_i32_const(b, 93); w_i32_eq(b);
            w_if(b, WT_VOID);
                w_local_get(b, 1); w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_i32_store(b, 0);
                w_local_get(b, 7); w_return(b);
            w_end(b);
        w_end(b);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 1); w_local_get(b, 3); w_i32_store(b, 0);
            w_local_get(b, 7); w_local_get(b, 0); w_local_get(b, 1); w_call(b, rt.fn_json_parse);
            w_call(b, rt.fn_arr_push); w_drop(b);
            w_local_get(b, 1); w_i32_load(b, 0); w_local_set(b, 3);
            w_block(b, WT_VOID); w_loop(b, WT_VOID);
                w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_i32_const(b, 32); w_i32_gt_u(b); w_br_if(b, 1);
                w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3); w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 3); w_local_get(b, 2); w_i32_lt_u(b);
            w_if(b, WT_VOID);
                w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 4);
                w_i32_const(b, 44); w_i32_eq(b);
                w_if(b, WT_VOID); w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3); w_br(b, 2); w_end(b);
                w_local_get(b, 4); w_i32_const(b, 93); w_i32_eq(b);
                w_if(b, WT_VOID); w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3); w_br(b, 3); w_end(b);
            w_end(b);
            w_i32_const(b, 4); w_push_static_str(b, wm, rt, m, "Expected ',' or ']' in JSON array");
            w_call(b, rt.fn_throw_err);
        w_end(b); w_end(b);
        w_local_get(b, 1); w_local_get(b, 3); w_i32_store(b, 0);
        w_local_get(b, 7); w_return(b);
    w_end(b);

    // Object {...}
    w_local_get(b, 4); w_i32_const(b, 123); w_i32_eq(b);
    w_if(b, WT_VOID);
        w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
        w_global_get(b, rt.g_obj_proto); w_call(b, rt.fn_new_obj); w_local_set(b, 7);
        w_block(b, WT_VOID); w_loop(b, WT_VOID);
            w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_i32_const(b, 32); w_i32_gt_u(b); w_br_if(b, 1);
            w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3); w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 3); w_local_get(b, 2); w_i32_lt_u(b);
        w_if(b, WT_VOID);
            w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_i32_const(b, 125); w_i32_eq(b);
            w_if(b, WT_VOID);
                w_local_get(b, 1); w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_i32_store(b, 0);
                w_local_get(b, 7); w_return(b);
            w_end(b);
        w_end(b);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 1); w_local_get(b, 3); w_i32_store(b, 0);
            w_local_get(b, 0); w_local_get(b, 1); w_call(b, rt.fn_json_parse); w_local_set(b, 8);
            w_local_get(b, 1); w_i32_load(b, 0); w_local_set(b, 3);
            w_block(b, WT_VOID); w_loop(b, WT_VOID);
                w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_i32_const(b, 32); w_i32_gt_u(b); w_br_if(b, 1);
                w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3); w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b);
            w_if(b, WT_VOID); w_i32_const(b, 4); w_push_static_str(b, wm, rt, m, "Expected ':' in JSON object"); w_call(b, rt.fn_throw_err); w_end(b);
            w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_i32_const(b, 58); w_i32_ne(b);
            w_if(b, WT_VOID); w_i32_const(b, 4); w_push_static_str(b, wm, rt, m, "Expected ':' in JSON object"); w_call(b, rt.fn_throw_err); w_end(b);
            w_local_get(b, 1); w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_i32_store(b, 0);
            w_local_get(b, 0); w_local_get(b, 1); w_call(b, rt.fn_json_parse); w_local_set(b, 9);
            w_local_get(b, 7); w_i32_wrap_i64(b); w_local_get(b, 8); w_local_get(b, 9); w_i32_const(b, PDF_DEFAULT);
            w_call(b, rt.fn_prop_def_raw);
            w_local_get(b, 1); w_i32_load(b, 0); w_local_set(b, 3);
            w_block(b, WT_VOID); w_loop(b, WT_VOID);
                w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_i32_const(b, 32); w_i32_gt_u(b); w_br_if(b, 1);
                w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3); w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 3); w_local_get(b, 2); w_i32_lt_u(b);
            w_if(b, WT_VOID);
                w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 4);
                w_i32_const(b, 44); w_i32_eq(b);
                w_if(b, WT_VOID); w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3); w_br(b, 2); w_end(b);
                w_local_get(b, 4); w_i32_const(b, 125); w_i32_eq(b);
                w_if(b, WT_VOID); w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3); w_br(b, 3); w_end(b);
            w_end(b);
            w_i32_const(b, 4); w_push_static_str(b, wm, rt, m, "Expected ',' or '}' in JSON object");
            w_call(b, rt.fn_throw_err);
        w_end(b); w_end(b);
        w_local_get(b, 1); w_local_get(b, 3); w_i32_store(b, 0);
        w_local_get(b, 7); w_return(b);
    w_end(b);

    // true / false / null
    w_local_get(b, 4); w_i32_const(b, 116); w_i32_eq(b); // 't'
    w_if(b, WT_VOID);
        w_local_get(b, 1); w_local_get(b, 3); w_i32_const(b, 4); w_i32_add(b); w_i32_store(b, 0);
        w_i64_const(b, JS_TRUE); w_return(b);
    w_end(b);
    w_local_get(b, 4); w_i32_const(b, 102); w_i32_eq(b); // 'f'
    w_if(b, WT_VOID);
        w_local_get(b, 1); w_local_get(b, 3); w_i32_const(b, 5); w_i32_add(b); w_i32_store(b, 0);
        w_i64_const(b, JS_FALSE); w_return(b);
    w_end(b);
    w_local_get(b, 4); w_i32_const(b, 110); w_i32_eq(b); // 'n'
    w_if(b, WT_VOID);
        w_local_get(b, 1); w_local_get(b, 3); w_i32_const(b, 4); w_i32_add(b); w_i32_store(b, 0);
        w_i64_const(b, JS_NULL); w_return(b);
    w_end(b);

    // Number: scan [-0-9.eE+] then parse via rt_str_to_num!
    w_local_get(b, 3); w_local_set(b, 5);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 4);
        w_i32_const(b, 48); w_i32_ge_u(b); w_local_get(b, 4); w_i32_const(b, 57); w_i32_le_u(b); w_i32_and(b);
        w_local_get(b, 4); w_i32_const(b, 45); w_i32_eq(b); w_i32_or(b);
        w_local_get(b, 4); w_i32_const(b, 43); w_i32_eq(b); w_i32_or(b);
        w_local_get(b, 4); w_i32_const(b, 46); w_i32_eq(b); w_i32_or(b);
        w_local_get(b, 4); w_i32_const(b, 101); w_i32_eq(b); w_i32_or(b);
        w_local_get(b, 4); w_i32_const(b, 69); w_i32_eq(b); w_i32_or(b);
        w_i32_eqz(b); w_br_if(b, 1);
        w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_local_get(b, 3); w_local_get(b, 5); w_i32_eq(b);
    w_if(b, WT_VOID);
        w_i32_const(b, 4); w_push_static_str(b, wm, rt, m, "Unexpected token in JSON");
        w_call(b, rt.fn_throw_err);
    w_end(b);
    w_local_get(b, 1); w_local_get(b, 3); w_i32_store(b, 0);
    w_local_get(b, 0); w_i32_const(b, 8); w_i32_add(b); w_local_get(b, 5); w_i32_add(b);
    w_local_get(b, 3); w_local_get(b, 5); w_i32_sub(b);
    w_call(b, rt.fn_str_alloc);
    w_i32_wrap_i64(b); w_call(b, rt.fn_str_to_num); w_call(b, rt.fn_box_f64);
    wm_set_func_body(wm, rt.fn_json_parse, 5, 3, 0, b[..]);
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
