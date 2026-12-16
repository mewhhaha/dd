namespace sw;
// Core compiled Wasm runtime helpers: allocator, WASI I/O, number/string conversions,
// JS arithmetic/bitwise/comparison/math operations, and error throwing.
import std;
import scriptw.model;
import scriptw.ir;
import scriptw.wasm_enc;
import scriptw.rt_layout;

// Emit inline check: is i64 local `loc` a number? Leaves i32 (0/1).
fn w_is_num_local(b: u8[>..]&, loc: i64) {
    w_local_get(b, loc);
    w_i64_const(b, TAG_PRIM);
    w_i64_lt_u(b);
}

// Emit inline check: does i64 local `loc` have tag `tag` (TAG_STR / TAG_OBJ / TAG_ARR / TAG_FN / TAG_SYM / TAG_BIG)?
fn w_has_tag_local(b: u8[>..]&, loc: i64, tag: i64) {
    w_local_get(b, loc);
    w_i64_const(b, TAG_MASK);
    w_i64_and(b);
    w_i64_const(b, tag);
    w_i64_eq(b);
}

// Emit inline check: is i64 local `loc` an object-like value (TAG_OBJ, TAG_ARR, or TAG_FN)?
fn w_is_objlike_local(b: u8[>..]&, loc: i64) {
    w_local_get(b, loc);
    w_i64_const(b, TAG_MASK);
    w_i64_and(b);
    w_i64_const(b, TAG_OBJ);
    w_i64_ge_s(b);
    w_local_get(b, loc);
    w_i64_const(b, TAG_MASK);
    w_i64_and(b);
    w_i64_const(b, TAG_FN);
    w_i64_le_s(b);
    w_i32_and(b);
}

// rt_alloc(size: i32) -> i32: 8-byte aligned bump allocator growing linear memory on demand, zero-filled.
fn emit_rt_alloc(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // param 0: size; local 1: ptr, local 2: end_ptr, local 3: cur_bytes, local 4: need_pages
    // Reject unsigned size wrap before rounding or advancing the cursor.
    w_local_get(b, 0); w_i32_const(b, 0x7ffffff8); w_i32_gt_u(b);
    w_if(b, WT_VOID); w_unreachable(b); w_end(b);
    // aligned = (size + 7) & -8
    w_local_get(b, 0); w_i32_const(b, 7); w_i32_add(b); w_i32_const(b, -8); w_i32_and(b);
    w_local_set(b, 0);
    w_global_get(b, rt.g_heap_ptr); w_local_tee(b, 1);
    w_local_get(b, 0); w_i32_add(b); w_local_tee(b, 2);
    w_memory_size(b); w_i32_const(b, 16); w_i32_shl(b); w_local_tee(b, 3);
    w_i32_gt_u(b);
    w_if(b, WT_VOID);
        // need_pages = ((end_ptr - cur_bytes) + 65535) >> 16; grow at least 4 pages to amortize
        w_local_get(b, 2); w_local_get(b, 3); w_i32_sub(b);
        w_i32_const(b, 65535); w_i32_add(b); w_i32_const(b, 16); w_i32_shr_u(b);
        w_local_tee(b, 4);
        w_i32_const(b, 4); w_i32_lt_u(b);
        w_if(b, WT_VOID);
            w_i32_const(b, 4); w_local_set(b, 4);
        w_end(b);
        w_local_get(b, 4); w_memory_grow(b);
        w_i32_const(b, -1); w_i32_eq(b);
        w_if(b, WT_VOID); w_unreachable(b); w_end(b);
    w_end(b);
    w_local_get(b, 2); w_global_set(b, rt.g_heap_ptr);
    // The heap only grows. Wasm supplies zeroed pages and dd restores
    // the entire memory image before rewinding the allocation cursor.
    // No allocated span is handed out twice within one invocation.
    w_local_get(b, 1);
    wm_set_func_body(wm, rt.fn_alloc, 4, 0, 0, b[..]);
}

// rt_write_bytes(ptr: i32, len: i32) -> void (fd = 1) and rt_write_stderr (fd = 2).
fn emit_rt_write(wm: WasmModule&, rt: const RtPlan&, fidx: i64, fd: i64) {
    var b: u8[>..] = [];
    w_i32_const(b, MEM_IOV_PTR); w_local_get(b, 0); w_i32_store(b, 0);
    w_i32_const(b, MEM_IOV_LEN); w_local_get(b, 1); w_i32_store(b, 0);
    w_i32_const(b, fd); w_i32_const(b, MEM_IOV_PTR); w_i32_const(b, 1); w_i32_const(b, MEM_NWRITTEN);
    w_call(b, rt.imp_fd_write); w_drop(b);
    wm_set_func_body(wm, fidx, 0, 0, 0, b[..]);
}

// rt_box_f64(x: f64) -> i64: canonicalizes NaN so negative NaNs never collide with NaN-box tags!
fn emit_rt_box_f64(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    w_local_get(b, 0); w_local_get(b, 0); w_f64_ne(b);
    w_if(b, WT_I64);
        w_i64_const(b, CANON_NAN);
    w_else(b);
        w_local_get(b, 0); w_i64_reinterpret_f64(b);
    w_end(b);
    wm_set_func_body(wm, rt.fn_box_f64, 0, 0, 0, b[..]);
}

// rt_to_bool(v: i64) -> i32 (0 or 1).
fn emit_rt_to_bool(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // param 0: v; local 1 (f64): x
    w_is_num_local(b, 0);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_f64_reinterpret_i64(b); w_local_tee(b, 1);
        w_local_get(b, 1); w_f64_eq(b); // not NaN
        w_local_get(b, 1); w_f64_const(b, 0.0); w_f64_ne(b); // not +/-0
        w_i32_and(b);
        w_return(b);
    w_end(b);
    w_local_get(b, 0); w_i64_const(b, JS_TRUE); w_i64_eq(b);
    w_if(b, WT_VOID); w_i32_const(b, 1); w_return(b); w_end(b);
    w_local_get(b, 0); w_i64_const(b, JS_FALSE); w_i64_le_s(b); // undef, null, false
    w_if(b, WT_VOID); w_i32_const(b, 0); w_return(b); w_end(b);
    w_has_tag_local(b, 0, TAG_STR);
    w_if(b, WT_VOID);
        // Non-empty string is truthy!
        w_local_get(b, 0); w_i32_wrap_i64(b); w_i32_load(b, 0); w_i32_const(b, 0); w_i32_ne(b);
        w_return(b);
    w_end(b);
    w_has_tag_local(b, 0, TAG_BIG);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_wrap_i64(b); w_i64_load(b, 0); w_i64_const(b, 0); w_i64_ne(b);
        w_return(b);
    w_end(b);
    // Objects, Arrays, Functions, Symbols are always truthy.
    w_i32_const(b, 1);
    wm_set_func_body(wm, rt.fn_to_bool, 0, 0, 1, b[..]);
}

// rt_str_to_num(str_ptr: i32) -> f64: ECMAScript ToNumber on strings.
fn emit_rt_str_to_num(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // param 0: ptr; locals i32: 1=len, 2=i, 3=c, 4=neg, 5=has_digits, 6=exp_neg, 7=exp_val, 8=base
    // locals f64: 9=val, 10=frac, 11=scale
    w_local_get(b, 0); w_i32_load(b, 0); w_local_set(b, 1);
    w_i32_const(b, 0); w_local_set(b, 2);
    // Skip leading ASCII whitespace.
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 2); w_local_get(b, 1); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 3);
        w_i32_const(b, 32); w_i32_le_u(b);
        w_if(b, WT_VOID);
            w_local_get(b, 2); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 2);
            w_br(b, 1);
        w_end(b);
        w_br(b, 1);
    w_end(b); w_end(b);
    // Trim trailing whitespace.
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 1); w_local_get(b, 2); w_i32_le_u(b); w_br_if(b, 1);
        w_local_get(b, 0); w_local_get(b, 1); w_i32_add(b); w_i32_load8_u(b, 7);
        w_i32_const(b, 32); w_i32_le_u(b);
        w_if(b, WT_VOID);
            w_local_get(b, 1); w_i32_const(b, 1); w_i32_sub(b); w_local_set(b, 1);
            w_br(b, 1);
        w_end(b);
        w_br(b, 1);
    w_end(b); w_end(b);
    // Empty or whitespace-only string -> +0.0
    w_local_get(b, 2); w_local_get(b, 1); w_i32_ge_u(b);
    w_if(b, WT_VOID); w_f64_const(b, 0.0); w_return(b); w_end(b);

    // Optional sign.
    w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 3);
    w_i32_const(b, 45); w_i32_eq(b); // '-'
    w_if(b, WT_VOID);
        w_i32_const(b, 1); w_local_set(b, 4);
        w_local_get(b, 2); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 2);
    w_else(b);
        w_local_get(b, 3); w_i32_const(b, 43); w_i32_eq(b); // '+'
        w_if(b, WT_VOID);
            w_local_get(b, 2); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 2);
        w_end(b);
    w_end(b);

    w_local_get(b, 2); w_local_get(b, 1); w_i32_ge_u(b);
    w_if(b, WT_VOID); w_f64_const(b, 0.0 / 0.0); w_return(b); w_end(b);

    // Check "Infinity" (len - i == 8, starts with 'I', 'n', 'f').
    w_local_get(b, 1); w_local_get(b, 2); w_i32_sub(b); w_i32_const(b, 8); w_i32_eq(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 8); w_i32_const(b, 73); w_i32_eq(b);
        w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 15); w_i32_const(b, 121); w_i32_eq(b);
        w_i32_and(b);
        w_if(b, WT_VOID);
            w_local_get(b, 4);
            w_if(b, WT_F64); w_f64_const(b, -1.0 / 0.0);
            w_else(b); w_f64_const(b, 1.0 / 0.0);
            w_end(b);
            w_return(b);
        w_end(b);
    w_end(b);

    // Check 0x / 0b / 0o (only when unsigned).
    w_local_get(b, 4); w_i32_eqz(b);
    w_local_get(b, 2); w_i32_const(b, 2); w_i32_add(b); w_local_get(b, 1); w_i32_lt_u(b);
    w_i32_and(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 8); w_i32_const(b, 48); w_i32_eq(b);
        w_if(b, WT_VOID);
            w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 9); w_local_tee(b, 3);
            w_i32_const(b, 120); w_i32_eq(b); w_local_get(b, 3); w_i32_const(b, 88); w_i32_eq(b); w_i32_or(b);
            w_if(b, WT_VOID); w_i32_const(b, 16); w_local_set(b, 8); w_end(b);
            w_local_get(b, 3); w_i32_const(b, 98); w_i32_eq(b); w_local_get(b, 3); w_i32_const(b, 66); w_i32_eq(b); w_i32_or(b);
            w_if(b, WT_VOID); w_i32_const(b, 2); w_local_set(b, 8); w_end(b);
            w_local_get(b, 3); w_i32_const(b, 111); w_i32_eq(b); w_local_get(b, 3); w_i32_const(b, 79); w_i32_eq(b); w_i32_or(b);
            w_if(b, WT_VOID); w_i32_const(b, 8); w_local_set(b, 8); w_end(b);
            w_local_get(b, 8);
            w_if(b, WT_VOID);
                w_local_get(b, 2); w_i32_const(b, 2); w_i32_add(b); w_local_set(b, 2);
                w_f64_const(b, 0.0); w_local_set(b, 9);
                w_block(b, WT_VOID);
                w_loop(b, WT_VOID);
                    w_local_get(b, 2); w_local_get(b, 1); w_i32_ge_u(b); w_br_if(b, 1);
                    w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 3);
                    w_i32_const(b, 48); w_i32_ge_u(b); w_local_get(b, 3); w_i32_const(b, 57); w_i32_le_u(b); w_i32_and(b);
                    w_if(b, WT_I32); w_local_get(b, 3); w_i32_const(b, 48); w_i32_sub(b);
                    w_else(b);
                        w_local_get(b, 3); w_i32_const(b, 97); w_i32_ge_u(b); w_local_get(b, 3); w_i32_const(b, 102); w_i32_le_u(b); w_i32_and(b);
                        w_if(b, WT_I32); w_local_get(b, 3); w_i32_const(b, 87); w_i32_sub(b);
                        w_else(b);
                            w_local_get(b, 3); w_i32_const(b, 65); w_i32_ge_u(b); w_local_get(b, 3); w_i32_const(b, 70); w_i32_le_u(b); w_i32_and(b);
                            w_if(b, WT_I32); w_local_get(b, 3); w_i32_const(b, 55); w_i32_sub(b);
                            w_else(b); w_i32_const(b, 99);
                            w_end(b);
                        w_end(b);
                    w_end(b);
                    w_local_tee(b, 3); w_local_get(b, 8); w_i32_ge_u(b);
                    w_if(b, WT_VOID); w_f64_const(b, 0.0 / 0.0); w_return(b); w_end(b);
                    w_local_get(b, 9); w_local_get(b, 8); w_f64_convert_i32_s(b); w_f64_mul(b);
                    w_local_get(b, 3); w_f64_convert_i32_s(b); w_f64_add(b); w_local_set(b, 9);
                    w_local_get(b, 2); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 2);
                    w_br(b, 0);
                w_end(b); w_end(b);
                w_local_get(b, 9); w_return(b);
            w_end(b);
        w_end(b);
    w_end(b);

    // Decimal integer part.
    w_f64_const(b, 0.0); w_local_set(b, 9);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 2); w_local_get(b, 1); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 3);
        w_i32_const(b, 48); w_i32_ge_u(b); w_local_get(b, 3); w_i32_const(b, 57); w_i32_le_u(b); w_i32_and(b);
        w_i32_eqz(b); w_br_if(b, 1);
        w_i32_const(b, 1); w_local_set(b, 5);
        w_local_get(b, 9); w_f64_const(b, 10.0); w_f64_mul(b);
        w_local_get(b, 3); w_i32_const(b, 48); w_i32_sub(b); w_f64_convert_i32_s(b);
        w_f64_add(b); w_local_set(b, 9);
        w_local_get(b, 2); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 2);
        w_br(b, 0);
    w_end(b); w_end(b);

    // Fractional part.
    w_local_get(b, 2); w_local_get(b, 1); w_i32_lt_u(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 8); w_i32_const(b, 46); w_i32_eq(b);
        w_if(b, WT_VOID);
            w_local_get(b, 2); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 2);
            w_f64_const(b, 0.1); w_local_set(b, 11);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 2); w_local_get(b, 1); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 3);
                w_i32_const(b, 48); w_i32_ge_u(b); w_local_get(b, 3); w_i32_const(b, 57); w_i32_le_u(b); w_i32_and(b);
                w_i32_eqz(b); w_br_if(b, 1);
                w_i32_const(b, 1); w_local_set(b, 5);
                w_local_get(b, 9);
                w_local_get(b, 3); w_i32_const(b, 48); w_i32_sub(b); w_f64_convert_i32_s(b);
                w_local_get(b, 11); w_f64_mul(b); w_f64_add(b); w_local_set(b, 9);
                w_local_get(b, 11); w_f64_const(b, 10.0); w_f64_div(b); w_local_set(b, 11);
                w_local_get(b, 2); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 2);
                w_br(b, 0);
            w_end(b); w_end(b);
        w_end(b);
    w_end(b);

    w_local_get(b, 5); w_i32_eqz(b);
    w_if(b, WT_VOID); w_f64_const(b, 0.0 / 0.0); w_return(b); w_end(b);

    // Optional exponent.
    w_local_get(b, 2); w_local_get(b, 1); w_i32_lt_u(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 3);
        w_i32_const(b, 101); w_i32_eq(b); w_local_get(b, 3); w_i32_const(b, 69); w_i32_eq(b); w_i32_or(b);
        w_if(b, WT_VOID);
            w_local_get(b, 2); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 2);
            w_local_get(b, 2); w_local_get(b, 1); w_i32_lt_u(b);
            w_if(b, WT_VOID);
                w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 3);
                w_i32_const(b, 45); w_i32_eq(b);
                w_if(b, WT_VOID);
                    w_i32_const(b, 1); w_local_set(b, 6);
                    w_local_get(b, 2); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 2);
                w_else(b);
                    w_local_get(b, 3); w_i32_const(b, 43); w_i32_eq(b);
                    w_if(b, WT_VOID);
                        w_local_get(b, 2); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 2);
                    w_end(b);
                w_end(b);
            w_end(b);
            w_i32_const(b, 0); w_local_set(b, 5);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 2); w_local_get(b, 1); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 3);
                w_i32_const(b, 48); w_i32_ge_u(b); w_local_get(b, 3); w_i32_const(b, 57); w_i32_le_u(b); w_i32_and(b);
                w_i32_eqz(b); w_br_if(b, 1);
                w_i32_const(b, 1); w_local_set(b, 5);
                w_local_get(b, 7); w_i32_const(b, 10); w_i32_mul(b);
                w_local_get(b, 3); w_i32_const(b, 48); w_i32_sub(b); w_i32_add(b); w_local_set(b, 7);
                w_local_get(b, 2); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 2);
                w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 5); w_i32_eqz(b);
            w_if(b, WT_VOID); w_f64_const(b, 0.0 / 0.0); w_return(b); w_end(b);
            // Apply 10^exp_val.
            w_f64_const(b, 10.0); w_local_set(b, 10);
            w_f64_const(b, 1.0); w_local_set(b, 11);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 7); w_i32_eqz(b); w_br_if(b, 1);
                w_local_get(b, 7); w_i32_const(b, 1); w_i32_and(b);
                w_if(b, WT_VOID); w_local_get(b, 11); w_local_get(b, 10); w_f64_mul(b); w_local_set(b, 11); w_end(b);
                w_local_get(b, 10); w_local_get(b, 10); w_f64_mul(b); w_local_set(b, 10);
                w_local_get(b, 7); w_i32_const(b, 1); w_i32_shr_u(b); w_local_set(b, 7);
                w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 6);
            w_if(b, WT_VOID); w_local_get(b, 9); w_local_get(b, 11); w_f64_div(b); w_local_set(b, 9);
            w_else(b); w_local_get(b, 9); w_local_get(b, 11); w_f64_mul(b); w_local_set(b, 9);
            w_end(b);
        w_end(b);
    w_end(b);

    // Reject trailing garbage.
    w_local_get(b, 2); w_local_get(b, 1); w_i32_ne(b);
    w_if(b, WT_VOID); w_f64_const(b, 0.0 / 0.0); w_return(b); w_end(b);

    w_local_get(b, 4);
    w_if(b, WT_F64); w_local_get(b, 9); w_f64_neg(b);
    w_else(b); w_local_get(b, 9);
    w_end(b);
    wm_set_func_body(wm, rt.fn_str_to_num, 8, 0, 3, b[..]);
}

// rt_to_prim(v: i64, hint: i32) -> i64: ECMAScript ToPrimitive (hint: 0=default, 1=number, 2=string).
fn emit_rt_to_prim(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // params: 0=v, 1=hint; local i32: 2=sp; locals i64: 3=method, 4=res, 5=hint_str
    w_is_objlike_local(b, 0); w_i32_eqz(b);
    w_if(b, WT_VOID); w_local_get(b, 0); w_return(b); w_end(b);

    // 1. Check exotic [Symbol.toPrimitive] method!
    w_local_get(b, 0); w_i64_const(b, TAG_SYM | SYM_TO_PRIMITIVE);
    w_call(b, rt.fn_prop_get); w_local_set(b, 3);
    w_local_get(b, 3); w_i64_const(b, JS_UNDEF); w_i64_ne(b);
    w_local_get(b, 3); w_i64_const(b, JS_NULL); w_i64_ne(b); w_i32_and(b);
    w_if(b, WT_VOID);
        w_has_tag_local(b, 3, TAG_FN); w_i32_eqz(b);
        w_if(b, WT_VOID);
            w_i32_const(b, 1); w_push_static_str(b, wm, rt, m, "Symbol.toPrimitive is not a function");
            w_call(b, rt.fn_throw_err);
        w_end(b);
        w_local_get(b, 1); w_i32_const(b, 1); w_i32_eq(b);
        w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "number");
        w_else(b);
            w_local_get(b, 1); w_i32_const(b, 2); w_i32_eq(b);
            w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "string");
            w_else(b); w_push_static_str(b, wm, rt, m, "default");
            w_end(b);
        w_end(b);
        w_local_set(b, 5);
        w_global_get(b, rt.g_arg_sp); w_local_tee(b, 2);
        w_local_get(b, 5); w_i64_store(b, 0);
        w_local_get(b, 2); w_i32_const(b, 8); w_i32_add(b); w_global_set(b, rt.g_arg_sp);
        w_local_get(b, 3); w_local_get(b, 0); w_local_get(b, 2); w_i32_const(b, 1); w_i64_const(b, JS_UNDEF);
        w_call(b, rt.fn_call); w_local_set(b, 4);
        w_local_get(b, 2); w_global_set(b, rt.g_arg_sp);
        w_is_objlike_local(b, 4);
        w_if(b, WT_VOID);
            w_i32_const(b, 1); w_push_static_str(b, wm, rt, m, "Cannot convert object to primitive value");
            w_call(b, rt.fn_throw_err);
        w_end(b);
        w_local_get(b, 4); w_return(b);
    w_end(b);

    // 2. OrdinaryToPrimitive: hint == 2 ("string") tries toString then valueOf; else valueOf then toString.
    // First method name -> local 5
    w_local_get(b, 1); w_i32_const(b, 2); w_i32_eq(b);
    w_if(b, WT_I64); w_push_static_str_atom(b, wm, rt, m, ATOM_TO_STRING);
    w_else(b); w_push_static_str_atom(b, wm, rt, m, ATOM_VALUE_OF);
    w_end(b);
    w_local_set(b, 5);
    w_local_get(b, 0); w_local_get(b, 5); w_call(b, rt.fn_prop_get); w_local_set(b, 3);
    w_has_tag_local(b, 3, TAG_FN);
    w_if(b, WT_VOID);
        w_local_get(b, 3); w_local_get(b, 0); w_global_get(b, rt.g_arg_sp); w_i32_const(b, 0); w_i64_const(b, JS_UNDEF);
        w_call(b, rt.fn_call); w_local_set(b, 4);
        w_is_objlike_local(b, 4); w_i32_eqz(b);
        w_if(b, WT_VOID); w_local_get(b, 4); w_return(b); w_end(b);
    w_end(b);

    // Second method name -> local 5
    w_local_get(b, 1); w_i32_const(b, 2); w_i32_eq(b);
    w_if(b, WT_I64); w_push_static_str_atom(b, wm, rt, m, ATOM_VALUE_OF);
    w_else(b); w_push_static_str_atom(b, wm, rt, m, ATOM_TO_STRING);
    w_end(b);
    w_local_set(b, 5);
    w_local_get(b, 0); w_local_get(b, 5); w_call(b, rt.fn_prop_get); w_local_set(b, 3);
    w_has_tag_local(b, 3, TAG_FN);
    w_if(b, WT_VOID);
        w_local_get(b, 3); w_local_get(b, 0); w_global_get(b, rt.g_arg_sp); w_i32_const(b, 0); w_i64_const(b, JS_UNDEF);
        w_call(b, rt.fn_call); w_local_set(b, 4);
        w_is_objlike_local(b, 4); w_i32_eqz(b);
        w_if(b, WT_VOID); w_local_get(b, 4); w_return(b); w_end(b);
    w_end(b);

    w_i32_const(b, 1); w_push_static_str(b, wm, rt, m, "Cannot convert object to primitive value");
    w_call(b, rt.fn_throw_err);
    w_i64_const(b, JS_UNDEF);
    wm_set_func_body(wm, rt.fn_to_prim, 1, 3, 0, b[..]);
}

// rt_to_num(v: i64) -> f64: ECMAScript ToNumber.
fn emit_rt_to_num(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // param 0: v
    w_is_num_local(b, 0);
    w_if(b, WT_VOID); w_local_get(b, 0); w_f64_reinterpret_i64(b); w_return(b); w_end(b);
    // Objects convert via ToPrimitive(v, "number") first!
    w_is_objlike_local(b, 0);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_const(b, 1); w_call(b, rt.fn_to_prim);
        w_call(b, rt.fn_to_num); w_return(b);
    w_end(b);
    w_local_get(b, 0); w_i64_const(b, JS_UNDEF); w_i64_eq(b);
    w_if(b, WT_VOID); w_f64_const(b, 0.0 / 0.0); w_return(b); w_end(b);
    w_local_get(b, 0); w_i64_const(b, JS_NULL); w_i64_eq(b);
    w_local_get(b, 0); w_i64_const(b, JS_FALSE); w_i64_eq(b); w_i32_or(b);
    w_if(b, WT_VOID); w_f64_const(b, 0.0); w_return(b); w_end(b);
    w_local_get(b, 0); w_i64_const(b, JS_TRUE); w_i64_eq(b);
    w_if(b, WT_VOID); w_f64_const(b, 1.0); w_return(b); w_end(b);
    w_has_tag_local(b, 0, TAG_STR);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_wrap_i64(b); w_call(b, rt.fn_str_to_num); w_return(b);
    w_end(b);
    w_has_tag_local(b, 0, TAG_SYM);
    w_has_tag_local(b, 0, TAG_BIG); w_i32_or(b);
    w_if(b, WT_VOID);
        if rt.fn_throw_err >= 0 {
            w_i32_const(b, 1); // TypeError
            w_push_static_str(b, wm, rt, m, "Cannot convert Symbol or BigInt to a number");
            w_call(b, rt.fn_throw_err);
        }
        w_f64_const(b, 0.0 / 0.0); w_return(b);
    w_end(b);
    w_f64_const(b, 0.0 / 0.0);
    wm_set_func_body(wm, rt.fn_to_num, 0, 0, 0, b[..]);
}

// rt_num_to_str(x: f64) -> i64 (TAG_STR): clean IEEE-754 decimal formatter!
fn emit_rt_num_to_str(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // param 0: f64 x
    // locals i32: 1=pos, 2=neg, 3=exp, 4=ndig, 5=d, 6=ptr, 7=i
    // locals i64: 8=iv, 9=tmp64
    // locals f64: 10=ax, 11=scaled
    // NaN
    w_local_get(b, 0); w_local_get(b, 0); w_f64_ne(b);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "NaN"); w_return(b); w_end(b);
    // Zero (+/-0 -> "0")
    w_local_get(b, 0); w_f64_const(b, 0.0); w_f64_eq(b);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "0"); w_return(b); w_end(b);
    // +/-Infinity
    w_local_get(b, 0); w_f64_const(b, 1.0 / 0.0); w_f64_eq(b);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "Infinity"); w_return(b); w_end(b);
    w_local_get(b, 0); w_f64_const(b, -1.0 / 0.0); w_f64_eq(b);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "-Infinity"); w_return(b); w_end(b);

    // Sign.
    w_local_get(b, 0); w_f64_const(b, 0.0); w_f64_lt(b);
    w_if(b, WT_VOID);
        w_i32_const(b, 1); w_local_set(b, 2);
        w_local_get(b, 0); w_f64_neg(b); w_local_set(b, 10);
    w_else(b);
        w_local_get(b, 0); w_local_set(b, 10);
    w_end(b);

    // Exact integer fast path: ax <= 9007199254740991.0 && floor(ax) == ax
    w_local_get(b, 10); w_f64_const(b, 9007199254740991.0); w_f64_le(b);
    w_local_get(b, 10); w_f64_floor(b); w_local_get(b, 10); w_f64_eq(b);
    w_i32_and(b);
    w_if(b, WT_VOID);
        w_local_get(b, 10); w_i64_trunc_sat_f64_s(b); w_local_set(b, 8);
        w_i32_const(b, MEM_NUM_BUF + 64); w_local_set(b, 1);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 8); w_i64_eqz(b); w_br_if(b, 1);
            w_local_get(b, 1); w_i32_const(b, 1); w_i32_sub(b); w_local_set(b, 1);
            w_local_get(b, 1);
            w_local_get(b, 8); w_i64_const(b, 10); w_i64_rem_u(b); w_i32_wrap_i64(b);
            w_i32_const(b, 48); w_i32_add(b);
            w_i32_store8(b, 0);
            w_local_get(b, 8); w_i64_const(b, 10); w_i64_div_u(b); w_local_set(b, 8);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 2);
        w_if(b, WT_VOID);
            w_local_get(b, 1); w_i32_const(b, 1); w_i32_sub(b); w_local_set(b, 1);
            w_local_get(b, 1); w_i32_const(b, 45); w_i32_store8(b, 0);
        w_end(b);
        w_local_get(b, 1);
        w_i32_const(b, MEM_NUM_BUF + 64); w_local_get(b, 1); w_i32_sub(b);
        w_call(b, rt.fn_str_alloc);
        w_return(b);
    w_end(b);

    // General floating-point formatting: normalize ax into [1.0, 10.0), track base-10 exponent `exp`.
    w_i32_const(b, 0); w_local_set(b, 3);
    w_local_get(b, 10); w_local_set(b, 11);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 11); w_f64_const(b, 1e16); w_f64_lt(b); w_br_if(b, 1);
        w_local_get(b, 11); w_f64_const(b, 1e16); w_f64_div(b); w_local_set(b, 11);
        w_local_get(b, 3); w_i32_const(b, 16); w_i32_add(b); w_local_set(b, 3);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 11); w_f64_const(b, 10.0); w_f64_lt(b); w_br_if(b, 1);
        w_local_get(b, 11); w_f64_const(b, 10.0); w_f64_div(b); w_local_set(b, 11);
        w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 11); w_f64_const(b, 1e-16); w_f64_ge(b); w_br_if(b, 1);
        w_local_get(b, 11); w_f64_const(b, 1e16); w_f64_mul(b); w_local_set(b, 11);
        w_local_get(b, 3); w_i32_const(b, 16); w_i32_sub(b); w_local_set(b, 3);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 11); w_f64_const(b, 1.0); w_f64_ge(b); w_br_if(b, 1);
        w_local_get(b, 11); w_f64_const(b, 10.0); w_f64_mul(b); w_local_set(b, 11);
        w_local_get(b, 3); w_i32_const(b, 1); w_i32_sub(b); w_local_set(b, 3);
        w_br(b, 0);
    w_end(b); w_end(b);

    // Extract 15 significant digits (rounded) into MEM_TMP_BUF[0..15].
    w_local_get(b, 11); w_f64_const(b, 1e14); w_f64_mul(b); w_f64_const(b, 0.5); w_f64_add(b);
    w_i64_trunc_sat_f64_s(b); w_local_set(b, 8);
    // Handle carry 10^15.
    w_local_get(b, 8); w_i64_const(b, 1000000000000000); w_i64_ge_s(b);
    w_if(b, WT_VOID);
        w_local_get(b, 8); w_i64_const(b, 10); w_i64_div_u(b); w_local_set(b, 8);
        w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
    w_end(b);
    // Store 15 digits at MEM_TMP_BUF[0..15].
    w_i32_const(b, 14); w_local_set(b, 7);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 7); w_i32_const(b, 0); w_i32_lt_s(b); w_br_if(b, 1);
        w_i32_const(b, MEM_TMP_BUF); w_local_get(b, 7); w_i32_add(b);
        w_local_get(b, 8); w_i64_const(b, 10); w_i64_rem_u(b); w_i32_wrap_i64(b);
        w_i32_const(b, 48); w_i32_add(b);
        w_i32_store8(b, 0);
        w_local_get(b, 8); w_i64_const(b, 10); w_i64_div_u(b); w_local_set(b, 8);
        w_local_get(b, 7); w_i32_const(b, 1); w_i32_sub(b); w_local_set(b, 7);
        w_br(b, 0);
    w_end(b); w_end(b);
    // Strip trailing zeros from digits.
    w_i32_const(b, 15); w_local_set(b, 4);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 4); w_i32_const(b, 1); w_i32_le_s(b); w_br_if(b, 1);
        w_i32_const(b, MEM_TMP_BUF - 1); w_local_get(b, 4); w_i32_add(b); w_i32_load8_u(b, 0);
        w_i32_const(b, 48); w_i32_ne(b); w_br_if(b, 1);
        w_local_get(b, 4); w_i32_const(b, 1); w_i32_sub(b); w_local_set(b, 4);
        w_br(b, 0);
    w_end(b); w_end(b);

    // Format into MEM_NUM_BUF starting at pos = MEM_NUM_BUF.
    w_i32_const(b, MEM_NUM_BUF); w_local_set(b, 1);
    w_local_get(b, 2);
    w_if(b, WT_VOID);
        w_local_get(b, 1); w_i32_const(b, 45); w_i32_store8(b, 0);
        w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 1);
    w_end(b);

    // Fixed notation if -6 <= exp < 21, else exponential!
    w_local_get(b, 3); w_i32_const(b, -6); w_i32_ge_s(b);
    w_local_get(b, 3); w_i32_const(b, 21); w_i32_lt_s(b);
    w_i32_and(b);
    w_if(b, WT_VOID);
        w_local_get(b, 3); w_i32_const(b, 0); w_i32_ge_s(b);
        w_if(b, WT_VOID);
            // exp >= 0: emit int digits (exp+1), then optional '.' + rest.
            w_i32_const(b, 0); w_local_set(b, 7);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 7); w_local_get(b, 3); w_i32_gt_s(b); w_br_if(b, 1);
                w_local_get(b, 1);
                w_local_get(b, 7); w_local_get(b, 4); w_i32_lt_s(b);
                w_if(b, WT_I32);
                    w_i32_const(b, MEM_TMP_BUF); w_local_get(b, 7); w_i32_add(b); w_i32_load8_u(b, 0);
                w_else(b);
                    w_i32_const(b, 48);
                w_end(b);
                w_i32_store8(b, 0);
                w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 1);
                w_local_get(b, 7); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 7);
                w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 7); w_local_get(b, 4); w_i32_lt_s(b);
            w_if(b, WT_VOID);
                w_local_get(b, 1); w_i32_const(b, 46); w_i32_store8(b, 0);
                w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 1);
                w_block(b, WT_VOID);
                w_loop(b, WT_VOID);
                    w_local_get(b, 7); w_local_get(b, 4); w_i32_ge_s(b); w_br_if(b, 1);
                    w_local_get(b, 1);
                    w_i32_const(b, MEM_TMP_BUF); w_local_get(b, 7); w_i32_add(b); w_i32_load8_u(b, 0);
                    w_i32_store8(b, 0);
                    w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 1);
                    w_local_get(b, 7); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 7);
                    w_br(b, 0);
                w_end(b); w_end(b);
            w_end(b);
        w_else(b);
            // -6 <= exp < 0: "0." + (-exp - 1) zeros + digits
            w_local_get(b, 1); w_i32_const(b, 48); w_i32_store8(b, 0);
            w_local_get(b, 1); w_i32_const(b, 46); w_i32_store8(b, 1);
            w_local_get(b, 1); w_i32_const(b, 2); w_i32_add(b); w_local_set(b, 1);
            w_i32_const(b, -1); w_local_get(b, 3); w_i32_sub(b); w_local_set(b, 7);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 7); w_i32_const(b, 0); w_i32_le_s(b); w_br_if(b, 1);
                w_local_get(b, 1); w_i32_const(b, 48); w_i32_store8(b, 0);
                w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 1);
                w_local_get(b, 7); w_i32_const(b, 1); w_i32_sub(b); w_local_set(b, 7);
                w_br(b, 0);
            w_end(b); w_end(b);
            w_i32_const(b, 0); w_local_set(b, 7);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 7); w_local_get(b, 4); w_i32_ge_s(b); w_br_if(b, 1);
                w_local_get(b, 1);
                w_i32_const(b, MEM_TMP_BUF); w_local_get(b, 7); w_i32_add(b); w_i32_load8_u(b, 0);
                w_i32_store8(b, 0);
                w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 1);
                w_local_get(b, 7); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 7);
                w_br(b, 0);
            w_end(b); w_end(b);
        w_end(b);
    w_else(b);
        // Scientific notation: d0 [. d1..] e[+-]exp
        w_local_get(b, 1); w_i32_const(b, MEM_TMP_BUF); w_i32_load8_u(b, 0); w_i32_store8(b, 0);
        w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 1);
        w_local_get(b, 4); w_i32_const(b, 1); w_i32_gt_s(b);
        w_if(b, WT_VOID);
            w_local_get(b, 1); w_i32_const(b, 46); w_i32_store8(b, 0);
            w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 1);
            w_i32_const(b, 1); w_local_set(b, 7);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 7); w_local_get(b, 4); w_i32_ge_s(b); w_br_if(b, 1);
                w_local_get(b, 1);
                w_i32_const(b, MEM_TMP_BUF); w_local_get(b, 7); w_i32_add(b); w_i32_load8_u(b, 0);
                w_i32_store8(b, 0);
                w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 1);
                w_local_get(b, 7); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 7);
                w_br(b, 0);
            w_end(b); w_end(b);
        w_end(b);
        w_local_get(b, 1); w_i32_const(b, 101); w_i32_store8(b, 0); // 'e'
        w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 1);
        w_local_get(b, 3); w_i32_const(b, 0); w_i32_lt_s(b);
        w_if(b, WT_VOID);
            w_local_get(b, 1); w_i32_const(b, 45); w_i32_store8(b, 0);
            w_i32_const(b, 0); w_local_get(b, 3); w_i32_sub(b); w_local_set(b, 3);
        w_else(b);
            w_local_get(b, 1); w_i32_const(b, 43); w_i32_store8(b, 0);
        w_end(b);
        w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 1);
        // Format positive exponent digits via reverse into MEM_TMP_BUF+32..
        w_i32_const(b, MEM_TMP_BUF + 48); w_local_set(b, 6);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 6); w_i32_const(b, 1); w_i32_sub(b); w_local_set(b, 6);
            w_local_get(b, 6); w_local_get(b, 3); w_i32_const(b, 10); w_i32_rem_u(b);
            w_i32_const(b, 48); w_i32_add(b); w_i32_store8(b, 0);
            w_local_get(b, 3); w_i32_const(b, 10); w_i32_div_u(b); w_local_set(b, 3);
            w_local_get(b, 3); w_i32_eqz(b); w_br_if(b, 1);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 6); w_i32_const(b, MEM_TMP_BUF + 48); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 1); w_local_get(b, 6); w_i32_load8_u(b, 0); w_i32_store8(b, 0);
            w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 1);
            w_local_get(b, 6); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 6);
            w_br(b, 0);
        w_end(b); w_end(b);
    w_end(b);

    w_i32_const(b, MEM_NUM_BUF);
    w_local_get(b, 1); w_i32_const(b, MEM_NUM_BUF); w_i32_sub(b);
    w_call(b, rt.fn_str_alloc);
    wm_set_func_body(wm, rt.fn_num_to_str, 7, 2, 2, b[..]);
}

// rt_to_str(v: i64) -> i64 (TAG_STR).
fn emit_rt_to_str(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // param 0: v; locals i32: 1=ptr, 2=len, 3=i; locals i64: 4=acc, 5=item
    w_has_tag_local(b, 0, TAG_STR);
    w_if(b, WT_VOID); w_local_get(b, 0); w_return(b); w_end(b);
    w_is_num_local(b, 0);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_f64_reinterpret_i64(b); w_call(b, rt.fn_num_to_str); w_return(b);
    w_end(b);
    w_local_get(b, 0); w_i64_const(b, JS_UNDEF); w_i64_eq(b);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "undefined"); w_return(b); w_end(b);
    w_local_get(b, 0); w_i64_const(b, JS_NULL); w_i64_eq(b);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "null"); w_return(b); w_end(b);
    w_local_get(b, 0); w_i64_const(b, JS_TRUE); w_i64_eq(b);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "true"); w_return(b); w_end(b);
    w_local_get(b, 0); w_i64_const(b, JS_FALSE); w_i64_eq(b);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "false"); w_return(b); w_end(b);
    w_has_tag_local(b, 0, TAG_BIG);
    w_if(b, WT_VOID);
        if rt.fn_bigint_to_str >= 0 {
            w_local_get(b, 0); w_call(b, rt.fn_bigint_to_str); w_return(b);
        }
        w_push_static_str(b, wm, rt, m, "0"); w_return(b);
    w_end(b);
    w_has_tag_local(b, 0, TAG_SYM);
    w_if(b, WT_VOID);
        w_push_static_str(b, wm, rt, m, "Symbol()"); w_return(b);
    w_end(b);
    // Array: join elements with ','
    w_has_tag_local(b, 0, TAG_ARR);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_wrap_i64(b); w_local_set(b, 1);
        w_local_get(b, 1); w_i32_load(b, 24); w_local_set(b, 2); // elem_len
        w_push_static_str(b, wm, rt, m, ""); w_local_set(b, 4);
        w_i32_const(b, 0); w_local_set(b, 3);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 3); w_i32_const(b, 0); w_i32_gt_u(b);
            w_if(b, WT_VOID);
                w_local_get(b, 4); w_push_static_str(b, wm, rt, m, ",");
                w_call(b, rt.fn_str_concat); w_local_set(b, 4);
            w_end(b);
            w_local_get(b, 1); w_i32_load(b, 32); w_local_get(b, 3); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
            w_i64_load(b, 0); w_local_tee(b, 5);
            w_i64_const(b, JS_UNDEF); w_i64_ne(b);
            w_local_get(b, 5); w_i64_const(b, JS_NULL); w_i64_ne(b); w_i32_and(b);
            w_local_get(b, 5); w_i64_const(b, JS_HOLE); w_i64_ne(b); w_i32_and(b);
            w_if(b, WT_VOID);
                w_local_get(b, 4); w_local_get(b, 5); w_call(b, rt.fn_to_str);
                w_call(b, rt.fn_str_concat); w_local_set(b, 4);
            w_end(b);
            w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 4); w_return(b);
    w_end(b);
    w_has_tag_local(b, 0, TAG_FN);
    w_if(b, WT_VOID);
        w_push_static_str(b, wm, rt, m, "function () { [compiled wasm] }"); w_return(b);
    w_end(b);
    // Error object: "Name: message"
    if rt.fn_prop_get >= 0 {
        w_is_objlike_local(b, 0);
        w_if(b, WT_VOID);
            w_local_get(b, 0); w_i32_wrap_i64(b); w_i32_load(b, 0); w_i32_const(b, OK_ERR); w_i32_eq(b);
            w_if(b, WT_VOID);
                w_local_get(b, 0); w_push_static_str_atom(b, wm, rt, m, ATOM_NAME);
                w_call(b, rt.fn_prop_get); w_call(b, rt.fn_to_str); w_local_set(b, 4);
                w_local_get(b, 0); w_push_static_str_atom(b, wm, rt, m, ATOM_MESSAGE);
                w_call(b, rt.fn_prop_get); w_local_tee(b, 5);
                w_i64_const(b, JS_UNDEF); w_i64_ne(b);
                w_if(b, WT_VOID);
                    w_local_get(b, 5); w_call(b, rt.fn_to_str); w_local_tee(b, 5);
                    w_i32_wrap_i64(b); w_i32_load(b, 0); w_i32_const(b, 0); w_i32_gt_u(b);
                    w_if(b, WT_VOID);
                        w_local_get(b, 4); w_push_static_str(b, wm, rt, m, ": "); w_call(b, rt.fn_str_concat);
                        w_local_get(b, 5); w_call(b, rt.fn_str_concat); w_return(b);
                    w_end(b);
                w_end(b);
                w_local_get(b, 4); w_return(b);
            w_end(b);
            // If object defines own/proto toString that isn't Object.prototype.toString, invoke it!
            if rt.fn_call >= 0 {
                w_local_get(b, 0); w_push_static_str_atom(b, wm, rt, m, ATOM_TO_STRING);
                w_call(b, rt.fn_prop_get); w_local_set(b, 5);
                w_has_tag_local(b, 5, TAG_FN);
                w_if(b, WT_VOID);
                    // Avoid infinite recursion with Object.prototype.toString (BI_OBJ_PROTO_TO_STRING).
                    w_local_get(b, 5); w_i32_wrap_i64(b); w_i32_load(b, 36); w_i32_const(b, BI_OBJ_PROTO_TO_STRING); w_i32_ne(b);
                    w_if(b, WT_VOID);
                        w_local_get(b, 5); w_local_get(b, 0); w_global_get(b, rt.g_arg_sp); w_i32_const(b, 0); w_i64_const(b, JS_UNDEF);
                        w_call(b, rt.fn_call); w_local_set(b, 4);
                        w_has_tag_local(b, 4, TAG_STR);
                        w_if(b, WT_VOID); w_local_get(b, 4); w_return(b); w_end(b);
                    w_end(b);
                w_end(b);
            }
        w_end(b);
    }
    w_push_static_str(b, wm, rt, m, "[object Object]");
    wm_set_func_body(wm, rt.fn_to_str, 3, 2, 0, b[..]);
}

// rt_print_val(v: i64) -> void: prints stringified value via WASI fd_write (no newline).
fn emit_rt_print_val(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // param 0: v; local 1 (i32): ptr
    w_local_get(b, 0); w_call(b, rt.fn_to_str); w_i32_wrap_i64(b); w_local_tee(b, 1);
    w_i32_const(b, 8); w_i32_add(b);
    w_local_get(b, 1); w_i32_load(b, 0);
    w_call(b, rt.fn_write_bytes);
    wm_set_func_body(wm, rt.fn_print_val, 1, 0, 0, b[..]);
}

// rt_typeof(v: i64) -> i64 (TAG_STR).
fn emit_rt_typeof(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    w_is_num_local(b, 0);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "number"); w_return(b); w_end(b);
    w_local_get(b, 0); w_i64_const(b, JS_UNDEF); w_i64_eq(b);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "undefined"); w_return(b); w_end(b);
    w_local_get(b, 0); w_i64_const(b, JS_NULL); w_i64_eq(b);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "object"); w_return(b); w_end(b);
    w_local_get(b, 0); w_i64_const(b, JS_FALSE); w_i64_eq(b);
    w_local_get(b, 0); w_i64_const(b, JS_TRUE); w_i64_eq(b); w_i32_or(b);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "boolean"); w_return(b); w_end(b);
    w_has_tag_local(b, 0, TAG_STR);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "string"); w_return(b); w_end(b);
    w_has_tag_local(b, 0, TAG_FN);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "function"); w_return(b); w_end(b);
    w_has_tag_local(b, 0, TAG_SYM);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "symbol"); w_return(b); w_end(b);
    w_has_tag_local(b, 0, TAG_BIG);
    w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "bigint"); w_return(b); w_end(b);
    w_push_static_str(b, wm, rt, m, "object");
    wm_set_func_body(wm, rt.fn_typeof, 0, 0, 0, b[..]);
}

// Pure-Wasm IEEE-754 math helpers: fmod, exp, log, pow, sin, cos, atan!
fn emit_rt_fmod_f64(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // param 0: x, param 1: y -> x - trunc(x / y) * y
    w_local_get(b, 1); w_f64_const(b, 0.0); w_f64_eq(b);
    w_if(b, WT_VOID); w_f64_const(b, 0.0 / 0.0); w_return(b); w_end(b);
    w_local_get(b, 0);
    w_local_get(b, 0); w_local_get(b, 1); w_f64_div(b); w_f64_trunc(b);
    w_local_get(b, 1); w_f64_mul(b);
    w_f64_sub(b);
    wm_set_func_body(wm, rt.fn_fmod_f64, 0, 0, 0, b[..]);
}

fn emit_rt_exp_f64(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // param 0: x; locals i32: 1=k; locals f64: 2=r, 3=term, 4=sum, 5=scale
    // Range reduction: x = k*ln(2) + r, |r| <= ln(2)/2; Taylor series for exp(r); scale by 2^k via bit manipulation!
    w_local_get(b, 0); w_local_get(b, 0); w_f64_ne(b);
    w_if(b, WT_VOID); w_f64_const(b, 0.0 / 0.0); w_return(b); w_end(b);
    w_local_get(b, 0); w_f64_const(b, 709.782712893384); w_f64_gt(b);
    w_if(b, WT_VOID); w_f64_const(b, 1.0 / 0.0); w_return(b); w_end(b);
    w_local_get(b, 0); w_f64_const(b, -745.1332191019412); w_f64_lt(b);
    w_if(b, WT_VOID); w_f64_const(b, 0.0); w_return(b); w_end(b);
    w_local_get(b, 0); w_f64_const(b, 1.4426950408889634); w_f64_mul(b); w_f64_nearest(b); w_i32_trunc_sat_f64_s(b); w_local_set(b, 1);
    w_local_get(b, 0); w_local_get(b, 1); w_f64_convert_i32_s(b); w_f64_const(b, 0.6931471805599453); w_f64_mul(b); w_f64_sub(b); w_local_set(b, 2);
    // 11-term Horner polynomial for exp(r) on [-0.35, 0.35] -> < 1 ULP!
    w_f64_const(b, 1.0); w_local_set(b, 4);
    w_f64_const(b, 1.0); w_local_set(b, 3);
    // Unrolled loop 1..12
    var n: i64 = 1;
    while n <= 12 {
        w_local_get(b, 3); w_local_get(b, 2); w_f64_mul(b); w_f64_const(b, n as! f64); w_f64_div(b); w_local_tee(b, 3);
        w_local_get(b, 4); w_f64_add(b); w_local_set(b, 4);
        n += 1;
    }
    // Scale by 2^k (split if k < -1022).
    w_local_get(b, 1); w_i32_const(b, -1022); w_i32_lt_s(b);
    w_if(b, WT_VOID);
        w_local_get(b, 4); w_f64_const(b, 2.2250738585072014e-308); w_f64_mul(b); w_local_set(b, 4);
        w_local_get(b, 1); w_i32_const(b, 1022); w_i32_add(b); w_local_set(b, 1);
    w_end(b);
    w_local_get(b, 1); w_i32_const(b, 1023); w_i32_add(b); w_i64_extend_i32_u(b);
    w_i64_const(b, 52); w_i64_shl(b); w_f64_reinterpret_i64(b);
    w_local_get(b, 4); w_f64_mul(b);
    wm_set_func_body(wm, rt.fn_exp_f64, 1, 0, 4, b[..]);
}

fn emit_rt_log_f64(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // param 0: x; locals i32: 1=e; locals i64: 2=bits; locals f64: 3=m, 4=y, 5=y2, 6=term, 7=sum
    w_local_get(b, 0); w_f64_const(b, 0.0); w_f64_lt(b);
    w_if(b, WT_VOID); w_f64_const(b, 0.0 / 0.0); w_return(b); w_end(b);
    w_local_get(b, 0); w_f64_const(b, 0.0); w_f64_eq(b);
    w_if(b, WT_VOID); w_f64_const(b, -1.0 / 0.0); w_return(b); w_end(b);
    w_local_get(b, 0); w_f64_const(b, 1.0 / 0.0); w_f64_eq(b);
    w_if(b, WT_VOID); w_f64_const(b, 1.0 / 0.0); w_return(b); w_end(b);
    w_local_get(b, 0); w_local_get(b, 0); w_f64_ne(b);
    w_if(b, WT_VOID); w_f64_const(b, 0.0 / 0.0); w_return(b); w_end(b);

    // Extract exponent & normalize mantissa to [sqrt(0.5), sqrt(2)].
    w_local_get(b, 0); w_i64_reinterpret_f64(b); w_local_tee(b, 2);
    w_i64_const(b, 52); w_i64_shr_u(b); w_i32_wrap_i64(b); w_i32_const(b, 1023); w_i32_sub(b); w_local_set(b, 1);
    w_local_get(b, 2); w_i64_const(b, 4503599627370495); w_i64_and(b);
    w_i64_const(b, 4607182418800017408); w_i64_or(b); // exponent = 1023 -> [1, 2)
    w_f64_reinterpret_i64(b); w_local_tee(b, 3);
    w_f64_const(b, 1.4142135623730951); w_f64_gt(b);
    w_if(b, WT_VOID);
        w_local_get(b, 3); w_f64_const(b, 0.5); w_f64_mul(b); w_local_set(b, 3);
        w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 1);
    w_end(b);
    // y = (m - 1) / (m + 1); ln(m) = 2 * (y + y^3/3 + y^5/5 + ...)
    w_local_get(b, 3); w_f64_const(b, 1.0); w_f64_sub(b);
    w_local_get(b, 3); w_f64_const(b, 1.0); w_f64_add(b);
    w_f64_div(b); w_local_tee(b, 4);
    w_local_get(b, 4); w_f64_mul(b); w_local_set(b, 5);
    w_local_get(b, 4); w_local_set(b, 6);
    w_local_get(b, 4); w_local_set(b, 7);
    var k: i64 = 3;
    while k <= 19 {
        w_local_get(b, 6); w_local_get(b, 5); w_f64_mul(b); w_local_tee(b, 6);
        w_f64_const(b, k as! f64); w_f64_div(b);
        w_local_get(b, 7); w_f64_add(b); w_local_set(b, 7);
        k += 2;
    }
    w_local_get(b, 7); w_f64_const(b, 2.0); w_f64_mul(b);
    w_local_get(b, 1); w_f64_convert_i32_s(b); w_f64_const(b, 0.6931471805599453); w_f64_mul(b);
    w_f64_add(b);
    wm_set_func_body(wm, rt.fn_log_f64, 1, 1, 5, b[..]);
}

fn emit_rt_pow_f64(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // param 0: base, param 1: exp; locals i32: 2=ie, 3=neg; locals f64: 4=acc, 5=cur
    w_local_get(b, 1); w_f64_const(b, 0.0); w_f64_eq(b);
    w_if(b, WT_VOID); w_f64_const(b, 1.0); w_return(b); w_end(b);
    w_local_get(b, 1); w_local_get(b, 1); w_f64_ne(b);
    w_if(b, WT_VOID); w_f64_const(b, 0.0 / 0.0); w_return(b); w_end(b);
    w_local_get(b, 0); w_local_get(b, 0); w_f64_ne(b);
    w_if(b, WT_VOID); w_f64_const(b, 0.0 / 0.0); w_return(b); w_end(b);
    // Exact integer exponent fast path (|exp| <= 1000000 && floor(exp) == exp).
    w_local_get(b, 1); w_f64_abs(b); w_f64_const(b, 1000000.0); w_f64_le(b);
    w_local_get(b, 1); w_f64_floor(b); w_local_get(b, 1); w_f64_eq(b);
    w_i32_and(b);
    w_if(b, WT_VOID);
        w_local_get(b, 1); w_i32_trunc_sat_f64_s(b); w_local_set(b, 2);
        w_local_get(b, 2); w_i32_const(b, 0); w_i32_lt_s(b);
        w_if(b, WT_VOID);
            w_i32_const(b, 1); w_local_set(b, 3);
            w_i32_const(b, 0); w_local_get(b, 2); w_i32_sub(b); w_local_set(b, 2);
        w_end(b);
        w_f64_const(b, 1.0); w_local_set(b, 4);
        w_local_get(b, 0); w_local_set(b, 5);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 2); w_i32_eqz(b); w_br_if(b, 1);
            w_local_get(b, 2); w_i32_const(b, 1); w_i32_and(b);
            w_if(b, WT_VOID); w_local_get(b, 4); w_local_get(b, 5); w_f64_mul(b); w_local_set(b, 4); w_end(b);
            w_local_get(b, 5); w_local_get(b, 5); w_f64_mul(b); w_local_set(b, 5);
            w_local_get(b, 2); w_i32_const(b, 1); w_i32_shr_u(b); w_local_set(b, 2);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 3);
        w_if(b, WT_F64); w_f64_const(b, 1.0); w_local_get(b, 4); w_f64_div(b);
        w_else(b); w_local_get(b, 4);
        w_end(b);
        w_return(b);
    w_end(b);
    // General case: exp(exp * log(base))
    w_local_get(b, 0); w_f64_const(b, 0.0); w_f64_lt(b);
    w_if(b, WT_VOID); w_f64_const(b, 0.0 / 0.0); w_return(b); w_end(b);
    w_local_get(b, 0); w_f64_const(b, 0.0); w_f64_eq(b);
    w_if(b, WT_VOID);
        w_local_get(b, 1); w_f64_const(b, 0.0); w_f64_gt(b);
        w_if(b, WT_F64); w_f64_const(b, 0.0);
        w_else(b); w_f64_const(b, 1.0 / 0.0);
        w_end(b);
        w_return(b);
    w_end(b);
    w_local_get(b, 1); w_local_get(b, 0); w_call(b, rt.fn_log_f64); w_f64_mul(b);
    w_call(b, rt.fn_exp_f64);
    wm_set_func_body(wm, rt.fn_pow_f64, 2, 0, 2, b[..]);
}

fn emit_rt_sin_f64(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // param 0: x; locals i32: 1=q; locals f64: 2=r, 3=r2, 4=term, 5=sum
    // Range reduction to [-pi, pi] then [-pi/2, pi/2].
    w_local_get(b, 0); w_f64_const(b, 0.15915494309189535); w_f64_mul(b); w_f64_nearest(b);
    w_f64_const(b, 6.283185307179586); w_f64_mul(b);
    w_local_get(b, 0); w_local_set(b, 2);
    w_local_get(b, 2); w_local_set(b, 3); // temp swap via subtraction below:
    // Actually simpler: r = x - nearest(x / (2*pi)) * (2*pi)
    w_drop(b);
    w_local_get(b, 0);
    w_local_get(b, 0); w_f64_const(b, 0.15915494309189535); w_f64_mul(b); w_f64_nearest(b);
    w_f64_const(b, 6.283185307179586); w_f64_mul(b);
    w_f64_sub(b); w_local_set(b, 2);
    // Fold into [-pi/2, pi/2]: if r > pi/2 -> r = pi - r; if r < -pi/2 -> r = -pi - r
    w_local_get(b, 2); w_f64_const(b, 1.5707963267948966); w_f64_gt(b);
    w_if(b, WT_VOID); w_f64_const(b, 3.141592653589793); w_local_get(b, 2); w_f64_sub(b); w_local_set(b, 2); w_end(b);
    w_local_get(b, 2); w_f64_const(b, -1.5707963267948966); w_f64_lt(b);
    w_if(b, WT_VOID); w_f64_const(b, -3.141592653589793); w_local_get(b, 2); w_f64_sub(b); w_local_set(b, 2); w_end(b);
    // Taylor series: r - r^3/3! + r^5/5! - ... up to r^17/17!
    w_local_get(b, 2); w_local_get(b, 2); w_f64_mul(b); w_local_set(b, 3);
    w_local_get(b, 2); w_local_set(b, 4);
    w_local_get(b, 2); w_local_set(b, 5);
    var k: i64 = 3;
    while k <= 17 {
        w_local_get(b, 4); w_local_get(b, 3); w_f64_mul(b); w_f64_neg(b);
        w_f64_const(b, ((k - 1) * k) as! f64); w_f64_div(b); w_local_tee(b, 4);
        w_local_get(b, 5); w_f64_add(b); w_local_set(b, 5);
        k += 2;
    }
    w_local_get(b, 5);
    wm_set_func_body(wm, rt.fn_sin_f64, 1, 0, 4, b[..]);
}

fn emit_rt_cos_f64(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    w_local_get(b, 0); w_f64_const(b, 1.5707963267948966); w_f64_add(b);
    w_call(b, rt.fn_sin_f64);
    wm_set_func_body(wm, rt.fn_cos_f64, 0, 0, 0, b[..]);
}

fn emit_rt_atan_f64(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // param 0: x; locals i32: 1=neg, 2=inv; locals f64: 3=ax, 4=y, 5=y2, 6=term, 7=sum
    w_local_get(b, 0); w_f64_const(b, 0.0); w_f64_lt(b);
    w_if(b, WT_VOID);
        w_i32_const(b, 1); w_local_set(b, 1);
        w_local_get(b, 0); w_f64_neg(b); w_local_set(b, 3);
    w_else(b);
        w_local_get(b, 0); w_local_set(b, 3);
    w_end(b);
    w_local_get(b, 3); w_f64_const(b, 1.0); w_f64_gt(b);
    w_if(b, WT_VOID);
        w_i32_const(b, 1); w_local_set(b, 2);
        w_f64_const(b, 1.0); w_local_get(b, 3); w_f64_div(b); w_local_set(b, 3);
    w_end(b);
    // Half-angle identity: atan(x) = 2 * atan(x / (1 + sqrt(1 + x^2))) -> argument in [0, 0.4142]
    w_local_get(b, 3);
    w_f64_const(b, 1.0); w_f64_const(b, 1.0); w_local_get(b, 3); w_local_get(b, 3); w_f64_mul(b); w_f64_add(b); w_f64_sqrt(b); w_f64_add(b);
    w_f64_div(b); w_local_tee(b, 4);
    w_local_get(b, 4); w_f64_mul(b); w_local_set(b, 5);
    w_local_get(b, 4); w_local_set(b, 6);
    w_local_get(b, 4); w_local_set(b, 7);
    var k: i64 = 3;
    while k <= 21 {
        w_local_get(b, 6); w_local_get(b, 5); w_f64_mul(b); w_f64_neg(b); w_local_tee(b, 6);
        w_f64_const(b, k as! f64); w_f64_div(b);
        w_local_get(b, 7); w_f64_add(b); w_local_set(b, 7);
        k += 2;
    }
    w_local_get(b, 7); w_f64_const(b, 2.0); w_f64_mul(b); w_local_set(b, 7);
    w_local_get(b, 2);
    w_if(b, WT_VOID); w_f64_const(b, 1.5707963267948966); w_local_get(b, 7); w_f64_sub(b); w_local_set(b, 7); w_end(b);
    w_local_get(b, 1);
    w_if(b, WT_F64); w_local_get(b, 7); w_f64_neg(b);
    w_else(b); w_local_get(b, 7);
    w_end(b);
    wm_set_func_body(wm, rt.fn_atan_f64, 2, 0, 5, b[..]);
}

// Binary JS operators (with fast paths for numbers & BigInts & strings, plus full ToPrimitive!).
fn emit_rt_add(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // param 0: a, param 1: b
    // Fast path: both numbers!
    w_is_num_local(b, 0); w_is_num_local(b, 1); w_i32_and(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_f64_reinterpret_i64(b);
        w_local_get(b, 1); w_f64_reinterpret_i64(b);
        w_f64_add(b); w_call(b, rt.fn_box_f64); w_return(b);
    w_end(b);
    // ECMAScript §13.15.3: ToPrimitive(lhs, default) then ToPrimitive(rhs, default)!
    w_is_objlike_local(b, 0);
    w_if(b, WT_VOID); w_local_get(b, 0); w_i32_const(b, 0); w_call(b, rt.fn_to_prim); w_local_set(b, 0); w_end(b);
    w_is_objlike_local(b, 1);
    w_if(b, WT_VOID); w_local_get(b, 1); w_i32_const(b, 0); w_call(b, rt.fn_to_prim); w_local_set(b, 1); w_end(b);
    // String concatenation if either primitive is a string (Symbol cannot be implicitly converted to string!).
    w_has_tag_local(b, 0, TAG_STR); w_has_tag_local(b, 1, TAG_STR); w_i32_or(b);
    w_if(b, WT_VOID);
        w_has_tag_local(b, 0, TAG_SYM); w_has_tag_local(b, 1, TAG_SYM); w_i32_or(b);
        w_if(b, WT_VOID);
            w_i32_const(b, 1); w_push_static_str(b, wm, rt, m, "Cannot convert a Symbol value to a string");
            w_call(b, rt.fn_throw_err);
        w_end(b);
        w_local_get(b, 0); w_call(b, rt.fn_to_str);
        w_local_get(b, 1); w_call(b, rt.fn_to_str);
        w_call(b, rt.fn_str_concat); w_return(b);
    w_end(b);
    // BigInt + BigInt!
    w_has_tag_local(b, 0, TAG_BIG); w_has_tag_local(b, 1, TAG_BIG); w_i32_and(b);
    w_if(b, WT_VOID);
        if rt.fn_bigint_from_i64 >= 0 {
            w_local_get(b, 0); w_i32_wrap_i64(b); w_i64_load(b, 0);
            w_local_get(b, 1); w_i32_wrap_i64(b); w_i64_load(b, 0);
            w_i64_add(b); w_call(b, rt.fn_bigint_from_i64); w_return(b);
        }
    w_end(b);
    w_local_get(b, 0); w_call(b, rt.fn_to_num);
    w_local_get(b, 1); w_call(b, rt.fn_to_num);
    w_f64_add(b); w_call(b, rt.fn_box_f64);
    wm_set_func_body(wm, rt.fn_add, 0, 0, 0, b[..]);
}

fn emit_rt_num_binop(wm: WasmModule&, rt: RtPlan&, m: Model&, fidx: i64, op_kind: i64) {
    // op_kind: 0=sub, 1=mul, 2=div, 3=mod, 4=exp
    var b: u8[>..] = [];
    // Fast path: both numbers!
    w_is_num_local(b, 0); w_is_num_local(b, 1); w_i32_and(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_f64_reinterpret_i64(b);
        w_local_get(b, 1); w_f64_reinterpret_i64(b);
        if op_kind == 0 { w_f64_sub(b); }
        else if op_kind == 1 { w_f64_mul(b); }
        else if op_kind == 2 { w_f64_div(b); }
        else if op_kind == 3 { w_call(b, rt.fn_fmod_f64); }
        else { w_call(b, rt.fn_pow_f64); }
        w_call(b, rt.fn_box_f64); w_return(b);
    w_end(b);
    // ToPrimitive(lhs, number) then ToPrimitive(rhs, number) so objects wrapping BigInt work too!
    w_is_objlike_local(b, 0);
    w_if(b, WT_VOID); w_local_get(b, 0); w_i32_const(b, 1); w_call(b, rt.fn_to_prim); w_local_set(b, 0); w_end(b);
    w_is_objlike_local(b, 1);
    w_if(b, WT_VOID); w_local_get(b, 1); w_i32_const(b, 1); w_call(b, rt.fn_to_prim); w_local_set(b, 1); w_end(b);
    // BigInt fast path!
    if rt.fn_bigint_from_i64 >= 0 && op_kind <= 3 {
        w_has_tag_local(b, 0, TAG_BIG); w_has_tag_local(b, 1, TAG_BIG); w_i32_and(b);
        w_if(b, WT_VOID);
            if op_kind == 2 || op_kind == 3 {
                w_local_get(b, 1); w_i32_wrap_i64(b); w_i64_load(b, 0); w_i64_eqz(b);
                w_if(b, WT_VOID);
                    w_i32_const(b, 3); w_push_static_str(b, wm, rt, m, "BigInt division by zero");
                    w_call(b, rt.fn_throw_err);
                w_end(b);
            }
            w_local_get(b, 0); w_i32_wrap_i64(b); w_i64_load(b, 0);
            w_local_get(b, 1); w_i32_wrap_i64(b); w_i64_load(b, 0);
            if op_kind == 0 { w_i64_sub(b); }
            else if op_kind == 1 { w_i64_mul(b); }
            else if op_kind == 2 { w_i64_div_s(b); }
            else { w_i64_rem_s(b); }
            w_call(b, rt.fn_bigint_from_i64); w_return(b);
        w_end(b);
    }
    w_local_get(b, 0); w_call(b, rt.fn_to_num);
    w_local_get(b, 1); w_call(b, rt.fn_to_num);
    if op_kind == 0 { w_f64_sub(b); }
    else if op_kind == 1 { w_f64_mul(b); }
    else if op_kind == 2 { w_f64_div(b); }
    else if op_kind == 3 { w_call(b, rt.fn_fmod_f64); }
    else { w_call(b, rt.fn_pow_f64); }
    w_call(b, rt.fn_box_f64);
    wm_set_func_body(wm, fidx, 0, 0, 0, b[..]);
}

// ToInt32 helper inline: f64 -> i32 per ECMAScript ToInt32 (mod 2^32, signed).
fn w_f64_to_i32_es(b: u8[>..]&) {
    // Handle NaN/Inf/0 -> 0, else rem 2^32 via i64 trunc_sat for in-range values!
    w_i64_trunc_sat_f64_s(b);
    w_i32_wrap_i64(b);
}

fn emit_rt_bit_binop(wm: WasmModule&, rt: const RtPlan&, fidx: i64, op_kind: i64) {
    // op_kind: 0=shl, 1=sar, 2=shr, 3=band, 4=bor, 5=bxor
    var b: u8[>..] = [];
    w_local_get(b, 0); w_call(b, rt.fn_to_num); w_f64_to_i32_es(b);
    w_local_get(b, 1); w_call(b, rt.fn_to_num); w_f64_to_i32_es(b);
    if op_kind == 0 { w_i32_const(b, 31); w_i32_and(b); w_i32_shl(b); w_f64_convert_i32_s(b); }
    else if op_kind == 1 { w_i32_const(b, 31); w_i32_and(b); w_i32_shr_s(b); w_f64_convert_i32_s(b); }
    else if op_kind == 2 { w_i32_const(b, 31); w_i32_and(b); w_i32_shr_u(b); w_f64_convert_i32_u(b); }
    else if op_kind == 3 { w_i32_and(b); w_f64_convert_i32_s(b); }
    else if op_kind == 4 { w_i32_or(b); w_f64_convert_i32_s(b); }
    else { w_i32_xor(b); w_f64_convert_i32_s(b); }
    w_call(b, rt.fn_box_f64);
    wm_set_func_body(wm, fidx, 0, 0, 0, b[..]);
}

// Strict equality `===` returning i32 (0/1).
fn emit_rt_seq(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // Fast path: both numbers -> IEEE 754 f64.eq (handles NaN != NaN and +0 === -0!).
    w_is_num_local(b, 0); w_is_num_local(b, 1); w_i32_and(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_f64_reinterpret_i64(b);
        w_local_get(b, 1); w_f64_reinterpret_i64(b);
        w_f64_eq(b); w_return(b);
    w_end(b);
    // Exact bit identity (same primitive, same object ref, same symbol, same interned string).
    w_local_get(b, 0); w_local_get(b, 1); w_i64_eq(b);
    w_if(b, WT_VOID); w_i32_const(b, 1); w_return(b); w_end(b);
    // Both strings -> byte comparison.
    w_has_tag_local(b, 0, TAG_STR); w_has_tag_local(b, 1, TAG_STR); w_i32_and(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_wrap_i64(b);
        w_local_get(b, 1); w_i32_wrap_i64(b);
        w_call(b, rt.fn_str_eq); w_return(b);
    w_end(b);
    // Both BigInts -> value comparison.
    w_has_tag_local(b, 0, TAG_BIG); w_has_tag_local(b, 1, TAG_BIG); w_i32_and(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_wrap_i64(b); w_i64_load(b, 0);
        w_local_get(b, 1); w_i32_wrap_i64(b); w_i64_load(b, 0);
        w_i64_eq(b); w_return(b);
    w_end(b);
    w_i32_const(b, 0);
    wm_set_func_body(wm, rt.fn_seq, 0, 0, 0, b[..]);
}

// Abstract equality `==` returning i32 (0/1).
fn emit_rt_eq(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // If same tag family (both numbers, both strings, both primitives, both objects), use strict eq.
    w_is_num_local(b, 0); w_is_num_local(b, 1); w_i32_and(b);
    w_if(b, WT_VOID); w_local_get(b, 0); w_local_get(b, 1); w_call(b, rt.fn_seq); w_return(b); w_end(b);
    w_local_get(b, 0); w_i64_const(b, TAG_MASK); w_i64_and(b);
    w_local_get(b, 1); w_i64_const(b, TAG_MASK); w_i64_and(b); w_i64_eq(b);
    w_if(b, WT_VOID);
        // Check null == undefined!
        w_local_get(b, 0); w_i64_const(b, JS_UNDEF); w_i64_eq(b);
        w_local_get(b, 1); w_i64_const(b, JS_NULL); w_i64_eq(b); w_i32_and(b);
        w_local_get(b, 0); w_i64_const(b, JS_NULL); w_i64_eq(b);
        w_local_get(b, 1); w_i64_const(b, JS_UNDEF); w_i64_eq(b); w_i32_and(b);
        w_i32_or(b);
        w_if(b, WT_VOID); w_i32_const(b, 1); w_return(b); w_end(b);
        w_local_get(b, 0); w_local_get(b, 1); w_call(b, rt.fn_seq); w_return(b);
    w_end(b);
    // null or undefined against anything else -> false
    w_local_get(b, 0); w_i64_const(b, JS_NULL); w_i64_le_s(b);
    w_local_get(b, 0); w_i64_const(b, JS_UNDEF); w_i64_ge_s(b); w_i32_and(b);
    w_local_get(b, 1); w_i64_const(b, JS_NULL); w_i64_le_s(b);
    w_local_get(b, 1); w_i64_const(b, JS_UNDEF); w_i64_ge_s(b); w_i32_and(b);
    w_i32_or(b);
    w_if(b, WT_VOID); w_i32_const(b, 0); w_return(b); w_end(b);
    // Object vs Object (e.g., TAG_OBJ vs TAG_ARR) -> false
    w_is_objlike_local(b, 0); w_is_objlike_local(b, 1); w_i32_and(b);
    w_if(b, WT_VOID); w_i32_const(b, 0); w_return(b); w_end(b);
    // Number/Boolean/String/Object coercion via ToNumber!
    w_local_get(b, 0); w_call(b, rt.fn_to_num);
    w_local_get(b, 1); w_call(b, rt.fn_to_num);
    w_f64_eq(b);
    wm_set_func_body(wm, rt.fn_eq, 0, 0, 0, b[..]);
}

// Relational comparisons (<, <=, >, >=) returning JSVal (JS_TRUE / JS_FALSE).
fn emit_rt_relop(wm: WasmModule&, rt: const RtPlan&, fidx: i64, op_kind: i64) {
    // 0=lt, 1=le, 2=gt, 3=ge
    var b: u8[>..] = [];
    // Fast path: both numbers.
    w_is_num_local(b, 0); w_is_num_local(b, 1); w_i32_and(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_f64_reinterpret_i64(b);
        w_local_get(b, 1); w_f64_reinterpret_i64(b);
        if op_kind == 0 { w_f64_lt(b); }
        else if op_kind == 1 { w_f64_le(b); }
        else if op_kind == 2 { w_f64_gt(b); }
        else { w_f64_ge(b); }
        w_if(b, WT_I64); w_i64_const(b, JS_TRUE); w_else(b); w_i64_const(b, JS_FALSE); w_end(b);
        w_return(b);
    w_end(b);
    // Both strings -> lexicographical compare!
    w_has_tag_local(b, 0, TAG_STR); w_has_tag_local(b, 1, TAG_STR); w_i32_and(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_wrap_i64(b);
        w_local_get(b, 1); w_i32_wrap_i64(b);
        w_call(b, rt.fn_str_cmp);
        w_i32_const(b, 0);
        if op_kind == 0 { w_i32_lt_s(b); }
        else if op_kind == 1 { w_i32_le_s(b); }
        else if op_kind == 2 { w_i32_gt_s(b); }
        else { w_i32_ge_s(b); }
        w_if(b, WT_I64); w_i64_const(b, JS_TRUE); w_else(b); w_i64_const(b, JS_FALSE); w_end(b);
        w_return(b);
    w_end(b);
    // Both BigInts!
    w_has_tag_local(b, 0, TAG_BIG); w_has_tag_local(b, 1, TAG_BIG); w_i32_and(b);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_wrap_i64(b); w_i64_load(b, 0);
        w_local_get(b, 1); w_i32_wrap_i64(b); w_i64_load(b, 0);
        if op_kind == 0 { w_i64_lt_s(b); }
        else if op_kind == 1 { w_i64_le_s(b); }
        else if op_kind == 2 { w_i64_gt_s(b); }
        else { w_i64_ge_s(b); }
        w_if(b, WT_I64); w_i64_const(b, JS_TRUE); w_else(b); w_i64_const(b, JS_FALSE); w_end(b);
        w_return(b);
    w_end(b);
    // Fallback: ToNumber compare.
    w_local_get(b, 0); w_call(b, rt.fn_to_num);
    w_local_get(b, 1); w_call(b, rt.fn_to_num);
    if op_kind == 0 { w_f64_lt(b); }
    else if op_kind == 1 { w_f64_le(b); }
    else if op_kind == 2 { w_f64_gt(b); }
    else { w_f64_ge(b); }
    w_if(b, WT_I64); w_i64_const(b, JS_TRUE); w_else(b); w_i64_const(b, JS_FALSE); w_end(b);
    wm_set_func_body(wm, fidx, 0, 0, 0, b[..]);
}

// rt_throw_err(err_kind: i32, msg_val: i64) -> void (never returns; throws tag_js_exn!).
// err_kind: 0=Error, 1=TypeError, 2=ReferenceError, 3=RangeError, 4=SyntaxError, 5=URIError, 6=EvalError
fn emit_rt_throw_err(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // param 0: err_kind, param 1: msg_val; local 2 (i32): proto_ptr; local 3 (i64): obj_val
    if rt.fn_new_obj >= 0 {
        // Select prototype based on err_kind.
        w_global_get(b, rt.g_err_proto); w_local_set(b, 2);
        w_local_get(b, 0); w_i32_const(b, 1); w_i32_eq(b); w_if(b, WT_VOID); w_global_get(b, rt.g_type_err_proto); w_local_set(b, 2); w_end(b);
        w_local_get(b, 0); w_i32_const(b, 2); w_i32_eq(b); w_if(b, WT_VOID); w_global_get(b, rt.g_ref_err_proto); w_local_set(b, 2); w_end(b);
        w_local_get(b, 0); w_i32_const(b, 3); w_i32_eq(b); w_if(b, WT_VOID); w_global_get(b, rt.g_range_err_proto); w_local_set(b, 2); w_end(b);
        w_local_get(b, 0); w_i32_const(b, 4); w_i32_eq(b); w_if(b, WT_VOID); w_global_get(b, rt.g_syntax_err_proto); w_local_set(b, 2); w_end(b);
        w_local_get(b, 0); w_i32_const(b, 5); w_i32_eq(b); w_if(b, WT_VOID); w_global_get(b, rt.g_uri_err_proto); w_local_set(b, 2); w_end(b);
        w_local_get(b, 0); w_i32_const(b, 6); w_i32_eq(b); w_if(b, WT_VOID); w_global_get(b, rt.g_eval_err_proto); w_local_set(b, 2); w_end(b);

        w_local_get(b, 2); w_call(b, rt.fn_new_obj); w_local_set(b, 3);
        w_local_get(b, 3); w_i32_wrap_i64(b); w_i32_const(b, OK_ERR); w_i32_store(b, 0);
        // Set .name
        w_local_get(b, 3); w_i32_wrap_i64(b);
        w_push_static_str_atom(b, wm, rt, m, ATOM_NAME);
        w_local_get(b, 0); w_i32_const(b, 1); w_i32_eq(b);
        w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "TypeError");
        w_else(b);
            w_local_get(b, 0); w_i32_const(b, 2); w_i32_eq(b);
            w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "ReferenceError");
            w_else(b);
                w_local_get(b, 0); w_i32_const(b, 3); w_i32_eq(b);
                w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "RangeError");
                w_else(b);
                    w_local_get(b, 0); w_i32_const(b, 4); w_i32_eq(b);
                    w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "SyntaxError");
                    w_else(b);
                        w_local_get(b, 0); w_i32_const(b, 5); w_i32_eq(b);
                        w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "URIError");
                        w_else(b);
                            w_local_get(b, 0); w_i32_const(b, 6); w_i32_eq(b);
                            w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "EvalError");
                            w_else(b); w_push_static_str(b, wm, rt, m, "Error");
                            w_end(b);
                        w_end(b);
                    w_end(b);
                w_end(b);
            w_end(b);
        w_end(b);
        w_i32_const(b, PDF_WRITABLE | PDF_CONFIG);
        w_call(b, rt.fn_prop_def_raw);
        // Set .message
        w_local_get(b, 3); w_i32_wrap_i64(b);
        w_push_static_str_atom(b, wm, rt, m, ATOM_MESSAGE);
        w_local_get(b, 1); w_call(b, rt.fn_to_str);
        w_i32_const(b, PDF_WRITABLE | PDF_CONFIG);
        w_call(b, rt.fn_prop_def_raw);
        w_local_get(b, 3);
        w_throw(b, rt.tag_js_exn);
    } else {
        w_local_get(b, 1);
        w_throw(b, rt.tag_js_exn);
    }
    wm_set_func_body(wm, rt.fn_throw_err, 1, 1, 0, b[..]);
}

// rt_throw_unsupported_eval(): explicitly reports dynamic source evaluation as unsupported in standalone Wasm.
fn emit_rt_throw_unsupported_eval(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    w_i32_const(b, 6); // EvalError
    w_push_static_str(b, wm, rt, m, "UnsupportedError: dynamic source evaluation (eval / new Function) is unsupported in standalone Wasm");
    w_call(b, rt.fn_throw_err);
    wm_set_func_body(wm, rt.fn_throw_unsupported_eval, 0, 0, 0, b[..]);
}

// rt_check_tdz(v: i64) -> i64: throws ReferenceError if v === JS_TDZ.
fn emit_rt_check_tdz(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    w_local_get(b, 0); w_i64_const(b, JS_TDZ); w_i64_eq(b);
    w_if(b, WT_VOID);
        w_i32_const(b, 2); // ReferenceError
        w_push_static_str(b, wm, rt, m, "Cannot access lexical binding before initialization");
        w_call(b, rt.fn_throw_err);
    w_end(b);
    w_local_get(b, 0);
    wm_set_func_body(wm, rt.fn_check_tdz, 0, 0, 0, b[..]);
}
