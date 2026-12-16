namespace sw;
// Compiled Wasm runtime helpers for Strings, Objects, Properties, Arrays, Closures, Classes, and Globals.
import std;
import scriptw.model;
import scriptw.ir;
import scriptw.wasm_enc;
import scriptw.rt_layout;
import scriptw.rt_core;

// ---------------------------------------------------------------------------
// Strings
// ---------------------------------------------------------------------------

// rt_str_alloc(src_ptr: i32, len: i32) -> i64 (TAG_STR)
fn emit_rt_str_alloc(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=src, 1=len; local i32: 2=ptr
    w_local_get(b, 1); w_i32_const(b, 8); w_i32_add(b);
    w_call(b, rt.fn_alloc); w_local_tee(b, 2);
    w_local_get(b, 1); w_i32_store(b, 0);
    w_local_get(b, 2); w_i32_const(b, 8); w_i32_add(b);
    w_local_get(b, 0); w_local_get(b, 1); w_memory_copy(b);
    w_local_get(b, 2); w_i64_extend_i32_u(b); w_i64_const(b, TAG_STR); w_i64_or(b);
    wm_set_func_body(wm, rt.fn_str_alloc, 1, 0, 0, b[..]);
}

// rt_str_concat(a_val: i64, b_val: i64) -> i64 (TAG_STR)
fn emit_rt_str_concat(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=a, 1=b; locals i32: 2=pa, 3=pb, 4=la, 5=lb, 6=dst
    w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 2); w_i32_load(b, 0); w_local_tee(b, 4);
    w_i32_eqz(b); w_if(b, WT_VOID); w_local_get(b, 1); w_return(b); w_end(b);
    w_local_get(b, 1); w_i32_wrap_i64(b); w_local_tee(b, 3); w_i32_load(b, 0); w_local_tee(b, 5);
    w_i32_eqz(b); w_if(b, WT_VOID); w_local_get(b, 0); w_return(b); w_end(b);
    w_local_get(b, 4); w_local_get(b, 5); w_i32_add(b); w_i32_const(b, 8); w_i32_add(b);
    w_call(b, rt.fn_alloc); w_local_tee(b, 6);
    w_local_get(b, 4); w_local_get(b, 5); w_i32_add(b); w_i32_store(b, 0);
    w_local_get(b, 6); w_i32_const(b, 8); w_i32_add(b);
    w_local_get(b, 2); w_i32_const(b, 8); w_i32_add(b);
    w_local_get(b, 4); w_memory_copy(b);
    w_local_get(b, 6); w_i32_const(b, 8); w_i32_add(b); w_local_get(b, 4); w_i32_add(b);
    w_local_get(b, 3); w_i32_const(b, 8); w_i32_add(b);
    w_local_get(b, 5); w_memory_copy(b);
    w_local_get(b, 6); w_i64_extend_i32_u(b); w_i64_const(b, TAG_STR); w_i64_or(b);
    wm_set_func_body(wm, rt.fn_str_concat, 5, 0, 0, b[..]);
}

// rt_str_eq(pa: i32, pb: i32) -> i32 (0/1)
fn emit_rt_str_eq(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=pa, 1=pb; locals i32: 2=len, 3=i
    w_local_get(b, 0); w_local_get(b, 1); w_i32_eq(b);
    w_if(b, WT_VOID); w_i32_const(b, 1); w_return(b); w_end(b);
    w_local_get(b, 0); w_i32_load(b, 0); w_local_tee(b, 2);
    w_local_get(b, 1); w_i32_load(b, 0); w_i32_ne(b);
    w_if(b, WT_VOID); w_i32_const(b, 0); w_return(b); w_end(b);
    w_local_get(b, 2); w_i32_eqz(b);
    w_if(b, WT_VOID); w_i32_const(b, 1); w_return(b); w_end(b);
    // Compare full words. Align the last load to the end of the string
    // and mask off header bytes for names shorter than eight bytes.
    w_block(b, WT_VOID); w_loop(b, WT_VOID);
        w_local_get(b, 2); w_local_get(b, 3); w_i32_sub(b); w_i32_const(b, 8); w_i32_le_u(b); w_br_if(b, 1);
        w_local_get(b, 0); w_local_get(b, 3); w_i32_add(b); w_i64_load(b, 8);
        w_local_get(b, 1); w_local_get(b, 3); w_i32_add(b); w_i64_load(b, 8);
        w_i64_ne(b);
        w_if(b, WT_VOID); w_i32_const(b, 0); w_return(b); w_end(b);
        w_local_get(b, 3); w_i32_const(b, 8); w_i32_add(b); w_local_set(b, 3);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i64_load(b, 0);
    w_local_get(b, 1); w_local_get(b, 2); w_i32_add(b); w_i64_load(b, 0);
    w_i64_xor(b);
    w_local_get(b, 2); w_i32_const(b, 8); w_i32_lt_u(b);
    w_if(b, WT_I64);
        w_i32_const(b, 8); w_local_get(b, 2); w_i32_sub(b); w_i32_const(b, 3); w_i32_shl(b); w_i64_extend_i32_u(b);
    w_else(b); w_i64_const(b, 0); w_end(b);
    w_i64_shr_u(b); w_i64_eqz(b);
    wm_set_func_body(wm, rt.fn_str_eq, 2, 0, 0, b[..]);
}

// rt_str_cmp(pa: i32, pb: i32) -> i32 (<0, 0, >0)
fn emit_rt_str_cmp(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=pa, 1=pb; locals i32: 2=la, 3=lb, 4=mlen, 5=i, 6=ca, 7=cb
    w_local_get(b, 0); w_i32_load(b, 0); w_local_set(b, 2);
    w_local_get(b, 1); w_i32_load(b, 0); w_local_set(b, 3);
    w_local_get(b, 2); w_local_get(b, 3); w_local_get(b, 2); w_local_get(b, 3); w_i32_lt_u(b); w_select(b); w_local_set(b, 4);
    w_i32_const(b, 0); w_local_set(b, 5);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 5); w_local_get(b, 4); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 0); w_local_get(b, 5); w_i32_add(b); w_i32_load8_u(b, 8); w_local_set(b, 6);
        w_local_get(b, 1); w_local_get(b, 5); w_i32_add(b); w_i32_load8_u(b, 8); w_local_set(b, 7);
        w_local_get(b, 6); w_local_get(b, 7); w_i32_ne(b);
        w_if(b, WT_VOID); w_local_get(b, 6); w_local_get(b, 7); w_i32_sub(b); w_return(b); w_end(b);
        w_local_get(b, 5); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 5);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_local_get(b, 2); w_local_get(b, 3); w_i32_sub(b);
    wm_set_func_body(wm, rt.fn_str_cmp, 6, 0, 0, b[..]);
}

// rt_str_slice(str_ptr: i32, start: i32, end: i32) -> i64 (TAG_STR)
fn emit_rt_str_slice(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=ptr, 1=start, 2=end; local i32: 3=len
    w_local_get(b, 0); w_i32_load(b, 0); w_local_set(b, 3);
    w_local_get(b, 1); w_i32_const(b, 0); w_i32_lt_s(b);
    w_if(b, WT_VOID); w_local_get(b, 3); w_local_get(b, 1); w_i32_add(b); w_local_set(b, 1); w_end(b);
    w_local_get(b, 1); w_i32_const(b, 0); w_i32_lt_s(b);
    w_if(b, WT_VOID); w_i32_const(b, 0); w_local_set(b, 1); w_end(b);
    w_local_get(b, 1); w_local_get(b, 3); w_i32_gt_s(b);
    w_if(b, WT_VOID); w_local_get(b, 3); w_local_set(b, 1); w_end(b);
    w_local_get(b, 2); w_i32_const(b, 0); w_i32_lt_s(b);
    w_if(b, WT_VOID); w_local_get(b, 3); w_local_get(b, 2); w_i32_add(b); w_local_set(b, 2); w_end(b);
    w_local_get(b, 2); w_i32_const(b, 0); w_i32_lt_s(b);
    w_if(b, WT_VOID); w_i32_const(b, 0); w_local_set(b, 2); w_end(b);
    w_local_get(b, 2); w_local_get(b, 3); w_i32_gt_s(b);
    w_if(b, WT_VOID); w_local_get(b, 3); w_local_set(b, 2); w_end(b);
    w_local_get(b, 2); w_local_get(b, 1); w_i32_le_s(b);
    w_if(b, WT_VOID); w_local_get(b, 0); w_i32_const(b, 8); w_i32_add(b); w_i32_const(b, 0); w_call(b, rt.fn_str_alloc); w_return(b); w_end(b);
    w_local_get(b, 0); w_i32_const(b, 8); w_i32_add(b); w_local_get(b, 1); w_i32_add(b);
    w_local_get(b, 2); w_local_get(b, 1); w_i32_sub(b);
    w_call(b, rt.fn_str_alloc);
    wm_set_func_body(wm, rt.fn_str_slice, 1, 0, 0, b[..]);
}

// rt_str_index_of(hay_ptr: i32, needle_ptr: i32, from: i32) -> i32 (-1 if not found)
fn emit_rt_str_index_of(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=hay, 1=needle, 2=from; locals i32: 3=hlen, 4=nlen, 5=i, 6=j, 7=ok
    w_local_get(b, 0); w_i32_load(b, 0); w_local_set(b, 3);
    w_local_get(b, 1); w_i32_load(b, 0); w_local_set(b, 4);
    w_local_get(b, 2); w_i32_const(b, 0); w_i32_lt_s(b);
    w_if(b, WT_VOID); w_i32_const(b, 0); w_local_set(b, 2); w_end(b);
    w_local_get(b, 4); w_i32_eqz(b);
    w_if(b, WT_VOID);
        w_local_get(b, 2); w_local_get(b, 3); w_local_get(b, 2); w_local_get(b, 3); w_i32_lt_s(b); w_select(b);
        w_return(b);
    w_end(b);
    w_local_get(b, 2); w_local_set(b, 5);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 5); w_local_get(b, 4); w_i32_add(b); w_local_get(b, 3); w_i32_gt_s(b); w_br_if(b, 1);
        w_i32_const(b, 1); w_local_set(b, 7);
        w_i32_const(b, 0); w_local_set(b, 6);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 6); w_local_get(b, 4); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 0); w_local_get(b, 5); w_i32_add(b); w_local_get(b, 6); w_i32_add(b); w_i32_load8_u(b, 8);
            w_local_get(b, 1); w_local_get(b, 6); w_i32_add(b); w_i32_load8_u(b, 8);
            w_i32_ne(b);
            w_if(b, WT_VOID); w_i32_const(b, 0); w_local_set(b, 7); w_br(b, 2); w_end(b);
            w_local_get(b, 6); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 6);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 7);
        w_if(b, WT_VOID); w_local_get(b, 5); w_return(b); w_end(b);
        w_local_get(b, 5); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 5);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_i32_const(b, -1);
    wm_set_func_body(wm, rt.fn_str_index_of, 5, 0, 0, b[..]);
}

// ---------------------------------------------------------------------------
// Objects & Properties
// ---------------------------------------------------------------------------

// rt_new_obj(proto_ptr: i32) -> i64 (TAG_OBJ)
fn emit_rt_new_obj(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // param 0: proto_ptr; local i32: 1=ptr
    w_i32_const(b, 48); w_call(b, rt.fn_alloc); w_local_tee(b, 1);
    w_local_get(b, 0); w_i32_store(b, 4);
    w_local_get(b, 1); w_i64_extend_i32_u(b); w_i64_const(b, TAG_OBJ); w_i64_or(b);
    wm_set_func_body(wm, rt.fn_new_obj, 1, 0, 0, b[..]);
}

// rt_prop_find_own(obj_ptr: i32, key_val: i64) -> i32 (entry ptr, or 0 if not found)
fn emit_rt_prop_find_own(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=obj_ptr, 1=key_val; locals i32: 2=entry, 3=remaining, 4=key length; i64 5=stored key
    w_local_get(b, 0); w_i32_eqz(b); w_if(b, WT_VOID); w_i32_const(b, 0); w_return(b); w_end(b);
    // Property names have already been normalized to strings or symbols.
    // Test identity first. Only distinct strings of equal length need a
    // byte comparison, including when a name was built at runtime.
    w_local_get(b, 0); w_i32_load(b, 8); w_local_set(b, 2);
    w_local_get(b, 0); w_i32_load(b, 12); w_local_set(b, 3);
    w_has_tag_local(b, 1, TAG_STR);
    w_if(b, WT_VOID);
        w_local_get(b, 1); w_i32_wrap_i64(b); w_i32_load(b, 0); w_local_set(b, 4);
    w_end(b);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 3); w_i32_eqz(b); w_br_if(b, 1);
        w_local_get(b, 2); w_i32_load(b, 32); w_i32_const(b, PDF_DELETED); w_i32_and(b); w_i32_eqz(b);
        w_if(b, WT_VOID);
            w_local_get(b, 2); w_i64_load(b, 0); w_local_tee(b, 5);
            w_local_get(b, 1); w_i64_eq(b);
            w_if(b, WT_VOID); w_local_get(b, 2); w_return(b); w_end(b);
            w_has_tag_local(b, 1, TAG_STR); w_has_tag_local(b, 5, TAG_STR); w_i32_and(b);
            w_if(b, WT_VOID);
                w_local_get(b, 5); w_i32_wrap_i64(b); w_i32_load(b, 0); w_local_get(b, 4); w_i32_eq(b);
                w_if(b, WT_VOID);
                    w_local_get(b, 5); w_i32_wrap_i64(b); w_local_get(b, 1); w_i32_wrap_i64(b); w_call(b, rt.fn_str_eq);
                    w_if(b, WT_VOID); w_local_get(b, 2); w_return(b); w_end(b);
                w_end(b);
            w_end(b);
        w_end(b);
        w_local_get(b, 2); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_add(b); w_local_set(b, 2);
        w_local_get(b, 3); w_i32_const(b, 1); w_i32_sub(b); w_local_set(b, 3);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_i32_const(b, 0);
    wm_set_func_body(wm, rt.fn_prop_find_own, 3, 1, 0, b[..]);
}

// rt_prop_def_raw(obj_ptr: i32, key_val: i64, val: i64, pflags: i32) -> void
// Sets or appends own property entry cleanly (growing table if needed).
fn emit_rt_prop_def_raw(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=obj_ptr, 1=key_val, 2=val, 3=pflags
    // locals i32: 4=entry, 5=len, 6=cap, 7=new_cap, 8=new_props, 9=old_props
    // Normalize non-symbol key to string!
    w_has_tag_local(b, 1, TAG_STR); w_has_tag_local(b, 1, TAG_SYM); w_i32_or(b); w_i32_eqz(b);
    w_if(b, WT_VOID); w_local_get(b, 1); w_call(b, rt.fn_to_str); w_local_set(b, 1); w_end(b);

    w_local_get(b, 0); w_local_get(b, 1); w_call(b, rt.fn_prop_find_own); w_local_tee(b, 4);
    w_if(b, WT_VOID);
        // Update existing entry.
        w_local_get(b, 3); w_i32_const(b, PDF_ACCESSOR); w_i32_and(b);
        w_if(b, WT_VOID);
            // If pflags has bit 31 set (0x80000000 -> setter), store setter at +24, else getter at +16!
            w_local_get(b, 3); w_i32_const(b, 0); w_i32_lt_s(b);
            w_if(b, WT_VOID);
                w_local_get(b, 4); w_local_get(b, 2); w_i64_store(b, 24);
            w_else(b);
                w_local_get(b, 4); w_local_get(b, 2); w_i64_store(b, 16);
            w_end(b);
            w_local_get(b, 4); w_local_get(b, 3); w_i32_const(b, 0x7FFFFFFF); w_i32_and(b); w_i32_store(b, 32);
        w_else(b);
            w_local_get(b, 4); w_local_get(b, 2); w_i64_store(b, 8);
            w_local_get(b, 4); w_local_get(b, 3); w_i32_store(b, 32);
        w_end(b);
        w_return(b);
    w_end(b);

    // Append new entry, growing property array if len >= cap.
    w_local_get(b, 0); w_i32_load(b, 12); w_local_set(b, 5);
    w_local_get(b, 0); w_i32_load(b, 16); w_local_set(b, 6);
    w_local_get(b, 5); w_local_get(b, 6); w_i32_ge_u(b);
    w_if(b, WT_VOID);
        w_local_get(b, 6); w_i32_eqz(b);
        w_if(b, WT_I32); w_i32_const(b, 4); w_else(b); w_local_get(b, 6); w_i32_const(b, 2); w_i32_mul(b); w_end(b);
        w_local_set(b, 7);
        w_local_get(b, 7); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_mul(b); w_call(b, rt.fn_alloc); w_local_set(b, 8);
        w_local_get(b, 0); w_i32_load(b, 8); w_local_tee(b, 9);
        w_if(b, WT_VOID);
            w_local_get(b, 8); w_local_get(b, 9);
            w_local_get(b, 5); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_mul(b);
            w_memory_copy(b);
        w_end(b);
        w_local_get(b, 0); w_local_get(b, 8); w_i32_store(b, 8);
        w_local_get(b, 0); w_local_get(b, 7); w_i32_store(b, 16);
    w_end(b);
    w_local_get(b, 0); w_i32_load(b, 8);
    w_local_get(b, 5); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_mul(b); w_i32_add(b);
    w_local_tee(b, 4);
    w_local_get(b, 1); w_i64_store(b, 0);
    w_local_get(b, 4); w_i64_const(b, JS_UNDEF); w_i64_store(b, 8);
    w_local_get(b, 4); w_i64_const(b, JS_UNDEF); w_i64_store(b, 16);
    w_local_get(b, 4); w_i64_const(b, JS_UNDEF); w_i64_store(b, 24);
    w_local_get(b, 3); w_i32_const(b, PDF_ACCESSOR); w_i32_and(b);
    w_if(b, WT_VOID);
        w_local_get(b, 3); w_i32_const(b, 0); w_i32_lt_s(b);
        w_if(b, WT_VOID); w_local_get(b, 4); w_local_get(b, 2); w_i64_store(b, 24);
        w_else(b); w_local_get(b, 4); w_local_get(b, 2); w_i64_store(b, 16);
        w_end(b);
        w_local_get(b, 4); w_local_get(b, 3); w_i32_const(b, 0x7FFFFFFF); w_i32_and(b); w_i32_store(b, 32);
    w_else(b);
        w_local_get(b, 4); w_local_get(b, 2); w_i64_store(b, 8);
        w_local_get(b, 4); w_local_get(b, 3); w_i32_store(b, 32);
    w_end(b);
    w_local_get(b, 0); w_local_get(b, 5); w_i32_const(b, 1); w_i32_add(b); w_i32_store(b, 12);
    wm_set_func_body(wm, rt.fn_prop_def_raw, 6, 0, 0, b[..]);
}

// Helper: try parsing a numeric array index (>= 0) from key_val (number or string); leaves i32 (-1 if not index).
fn emit_try_index(b: u8[>..]&, rt: const RtPlan&, key_loc: i64, tmp_f: i64, tmp_i: i64) {
    // Returns i32 on stack (-1 if not a valid non-negative integer index).
    w_is_num_local(b, key_loc);
    w_if(b, WT_I32);
        w_local_get(b, key_loc); w_f64_reinterpret_i64(b); w_local_tee(b, tmp_f);
        w_f64_const(b, 0.0); w_f64_ge(b);
        w_local_get(b, tmp_f); w_f64_const(b, 2147483647.0); w_f64_lt(b); w_i32_and(b);
        w_local_get(b, tmp_f); w_f64_floor(b); w_local_get(b, tmp_f); w_f64_eq(b); w_i32_and(b);
        w_if(b, WT_I32); w_local_get(b, tmp_f); w_i32_trunc_sat_f64_s(b);
        w_else(b); w_i32_const(b, -1);
        w_end(b);
    w_else(b);
        w_has_tag_local(b, key_loc, TAG_STR);
        w_if(b, WT_I32);
            // Check non-empty string starting with '0'..'9'.
            w_local_get(b, key_loc); w_i32_wrap_i64(b); w_i32_load(b, 0); w_i32_const(b, 0); w_i32_gt_u(b);
            w_if(b, WT_I32);
                w_local_get(b, key_loc); w_i32_wrap_i64(b); w_i32_load8_u(b, 8); w_local_tee(b, tmp_i);
                w_i32_const(b, 48); w_i32_ge_u(b); w_local_get(b, tmp_i); w_i32_const(b, 57); w_i32_le_u(b); w_i32_and(b);
                w_if(b, WT_I32);
                    w_local_get(b, key_loc); w_i32_wrap_i64(b); w_call(b, rt.fn_str_to_num); w_local_tee(b, tmp_f);
                    w_f64_const(b, 0.0); w_f64_ge(b);
                    w_local_get(b, tmp_f); w_f64_const(b, 2147483647.0); w_f64_lt(b); w_i32_and(b);
                    w_local_get(b, tmp_f); w_f64_floor(b); w_local_get(b, tmp_f); w_f64_eq(b); w_i32_and(b);
                    w_if(b, WT_I32); w_local_get(b, tmp_f); w_i32_trunc_sat_f64_s(b);
                    w_else(b); w_i32_const(b, -1);
                    w_end(b);
                w_else(b); w_i32_const(b, -1);
                w_end(b);
            w_else(b); w_i32_const(b, -1);
            w_end(b);
        w_else(b); w_i32_const(b, -1);
        w_end(b);
    w_end(b);
}

// rt_prop_get(obj_val: i64, key_val: i64) -> i64
fn emit_rt_prop_get(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // params: 0=obj_val, 1=key_val
    // locals i32: 2=cur_ptr, 3=entry, 4=idx, 5=tmp, 6=kind, 7=elem_ptr
    // locals i64: 8=norm_key, 9=getter
    // locals f64: 10=tmp_f

    // Throw TypeError on null / undefined property access!
    w_local_get(b, 0); w_i64_const(b, JS_UNDEF); w_i64_eq(b);
    w_local_get(b, 0); w_i64_const(b, JS_NULL); w_i64_eq(b); w_i32_or(b);
    w_if(b, WT_VOID);
        w_i32_const(b, 1);
        w_push_static_str(b, wm, rt, m, "Cannot read properties of null or undefined");
        w_call(b, rt.fn_throw_err);
    w_end(b);

    // String indexing & .length & String.prototype!
    w_has_tag_local(b, 0, TAG_STR);
    w_if(b, WT_VOID);
        emit_try_index(b, rt, 1, 10, 5);
        w_local_tee(b, 4); w_i32_const(b, 0); w_i32_ge_s(b);
        w_if(b, WT_VOID);
            w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 2);
            w_local_get(b, 4); w_local_get(b, 2); w_i32_load(b, 0); w_i32_lt_u(b);
            w_if(b, WT_VOID);
                w_local_get(b, 2); w_i32_const(b, 8); w_i32_add(b); w_local_get(b, 4); w_i32_add(b);
                w_i32_const(b, 1); w_call(b, rt.fn_str_alloc); w_return(b);
            w_end(b);
            w_i64_const(b, JS_UNDEF); w_return(b);
        w_end(b);
        w_has_tag_local(b, 1, TAG_STR);
        w_if(b, WT_VOID);
            w_local_get(b, 1); w_i32_wrap_i64(b);
            w_i32_const(b, rt_static_str_atom(wm, rt, m, ATOM_LENGTH));
            w_call(b, rt.fn_str_eq);
            w_if(b, WT_VOID);
                w_local_get(b, 0); w_i32_wrap_i64(b); w_i32_load(b, 0);
                w_f64_convert_i32_u(b); w_call(b, rt.fn_box_f64); w_return(b);
            w_end(b);
        w_end(b);
        // Lookup on String.prototype.
        w_global_get(b, rt.g_str_proto); w_local_set(b, 2);
    w_else(b);
        w_is_num_local(b, 0);
        w_if(b, WT_VOID);
            w_global_get(b, rt.g_num_proto); w_local_set(b, 2);
        w_else(b);
            w_local_get(b, 0); w_i64_const(b, JS_TRUE); w_i64_eq(b);
            w_local_get(b, 0); w_i64_const(b, JS_FALSE); w_i64_eq(b); w_i32_or(b);
            w_if(b, WT_VOID);
                w_global_get(b, rt.g_bool_proto); w_local_set(b, 2);
            w_else(b);
                w_is_objlike_local(b, 0);
                w_if(b, WT_VOID);
                    w_local_get(b, 0); w_i32_wrap_i64(b); w_local_set(b, 2);
                    // Array fast path: numeric index & `.length`!
                    w_has_tag_local(b, 0, TAG_ARR);
                    w_if(b, WT_VOID);
                        emit_try_index(b, rt, 1, 10, 5);
                        w_local_tee(b, 4); w_i32_const(b, 0); w_i32_ge_s(b);
                        w_if(b, WT_VOID);
                            w_local_get(b, 4); w_local_get(b, 2); w_i32_load(b, 24); w_i32_lt_u(b);
                            w_if(b, WT_VOID);
                                w_local_get(b, 2); w_i32_load(b, 32);
                                w_local_get(b, 4); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
                                w_i64_load(b, 0); w_local_tee(b, 9);
                                w_i64_const(b, JS_HOLE); w_i64_ne(b);
                                w_if(b, WT_VOID); w_local_get(b, 9); w_return(b); w_end(b);
                            w_end(b);
                            w_i64_const(b, JS_UNDEF); w_return(b);
                        w_end(b);
                        w_has_tag_local(b, 1, TAG_STR);
                        w_if(b, WT_VOID);
                            w_local_get(b, 1); w_i32_wrap_i64(b);
                            w_i32_const(b, rt_static_str_atom(wm, rt, m, ATOM_LENGTH));
                            w_call(b, rt.fn_str_eq);
                            w_if(b, WT_VOID);
                                w_local_get(b, 2); w_i32_load(b, 24);
                                w_f64_convert_i32_u(b); w_call(b, rt.fn_box_f64); w_return(b);
                            w_end(b);
                        w_end(b);
                    w_end(b);

                    // TypedArray / ArrayBuffer / Map / Set / RegExp special properties!
                    w_local_get(b, 2); w_i32_load(b, 0); w_local_set(b, 6);
                    w_local_get(b, 6); w_i32_const(b, OK_TARR); w_i32_eq(b);
                    w_if(b, WT_VOID);
                        emit_try_index(b, rt, 1, 10, 5);
                        w_local_tee(b, 4); w_i32_const(b, 0); w_i32_ge_s(b);
                        w_if(b, WT_VOID);
                            w_local_get(b, 4); w_local_get(b, 2); w_i32_load(b, 24); w_i32_ge_u(b);
                            w_if(b, WT_VOID); w_i64_const(b, JS_UNDEF); w_return(b); w_end(b);
                            w_local_get(b, 2); w_i32_load(b, 32); w_local_set(b, 7); // data_ptr
                            w_local_get(b, 2); w_i32_load(b, 28); w_local_set(b, 5); // elem_kind
                            w_local_get(b, 5); w_i32_const(b, TAK_I8); w_i32_eq(b);
                            w_if(b, WT_VOID); w_local_get(b, 7); w_local_get(b, 4); w_i32_add(b); w_i32_load8_s(b, 0); w_f64_convert_i32_s(b); w_call(b, rt.fn_box_f64); w_return(b); w_end(b);
                            w_local_get(b, 5); w_i32_const(b, TAK_U8); w_i32_eq(b);
                            w_local_get(b, 5); w_i32_const(b, TAK_U8C); w_i32_eq(b); w_i32_or(b);
                            w_if(b, WT_VOID); w_local_get(b, 7); w_local_get(b, 4); w_i32_add(b); w_i32_load8_u(b, 0); w_f64_convert_i32_u(b); w_call(b, rt.fn_box_f64); w_return(b); w_end(b);
                            w_local_get(b, 5); w_i32_const(b, TAK_I16); w_i32_eq(b);
                            w_if(b, WT_VOID); w_local_get(b, 7); w_local_get(b, 4); w_i32_const(b, 1); w_i32_shl(b); w_i32_add(b); w_i32_load16_s(b, 0); w_f64_convert_i32_s(b); w_call(b, rt.fn_box_f64); w_return(b); w_end(b);
                            w_local_get(b, 5); w_i32_const(b, TAK_U16); w_i32_eq(b);
                            w_if(b, WT_VOID); w_local_get(b, 7); w_local_get(b, 4); w_i32_const(b, 1); w_i32_shl(b); w_i32_add(b); w_i32_load16_u(b, 0); w_f64_convert_i32_u(b); w_call(b, rt.fn_box_f64); w_return(b); w_end(b);
                            w_local_get(b, 5); w_i32_const(b, TAK_I32); w_i32_eq(b);
                            w_if(b, WT_VOID); w_local_get(b, 7); w_local_get(b, 4); w_i32_const(b, 2); w_i32_shl(b); w_i32_add(b); w_i32_load(b, 0); w_f64_convert_i32_s(b); w_call(b, rt.fn_box_f64); w_return(b); w_end(b);
                            w_local_get(b, 5); w_i32_const(b, TAK_U32); w_i32_eq(b);
                            w_if(b, WT_VOID); w_local_get(b, 7); w_local_get(b, 4); w_i32_const(b, 2); w_i32_shl(b); w_i32_add(b); w_i32_load(b, 0); w_f64_convert_i32_u(b); w_call(b, rt.fn_box_f64); w_return(b); w_end(b);
                            w_local_get(b, 5); w_i32_const(b, TAK_F32); w_i32_eq(b);
                            w_if(b, WT_VOID); w_local_get(b, 7); w_local_get(b, 4); w_i32_const(b, 2); w_i32_shl(b); w_i32_add(b); w_f32_load(b, 0); w_f64_promote_f32(b); w_call(b, rt.fn_box_f64); w_return(b); w_end(b);
                            w_local_get(b, 7); w_local_get(b, 4); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b); w_f64_load(b, 0); w_call(b, rt.fn_box_f64); w_return(b);
                        w_end(b);
                    w_end(b);

                    // Map/Set `.size` getter!
                    w_local_get(b, 6); w_i32_const(b, OK_MAP); w_i32_eq(b);
                    w_local_get(b, 6); w_i32_const(b, OK_SET); w_i32_eq(b); w_i32_or(b);
                    w_if(b, WT_VOID);
                        w_has_tag_local(b, 1, TAG_STR);
                        w_if(b, WT_VOID);
                            w_local_get(b, 1); w_i32_wrap_i64(b);
                            w_i32_const(b, rt_static_str(wm, rt, m, "size"));
                            w_call(b, rt.fn_str_eq);
                            w_if(b, WT_VOID);
                                w_local_get(b, 2); w_i32_load(b, 36);
                                w_f64_convert_i32_u(b); w_call(b, rt.fn_box_f64); w_return(b);
                            w_end(b);
                        w_end(b);
                    w_end(b);

                    // Function `.length` fallback when not overridden as own prop.
                    w_has_tag_local(b, 0, TAG_FN);
                    w_if(b, WT_VOID);
                        w_has_tag_local(b, 1, TAG_STR);
                        w_if(b, WT_VOID);
                            w_local_get(b, 1); w_i32_wrap_i64(b);
                            w_i32_const(b, rt_static_str_atom(wm, rt, m, ATOM_LENGTH));
                            w_call(b, rt.fn_str_eq);
                            w_if(b, WT_VOID);
                                w_local_get(b, 2); w_local_get(b, 1); w_call(b, rt.fn_prop_find_own); w_i32_eqz(b);
                                w_if(b, WT_VOID);
                                    w_local_get(b, 2); w_i32_load(b, 32);
                                    w_f64_convert_i32_u(b); w_call(b, rt.fn_box_f64); w_return(b);
                                w_end(b);
                            w_end(b);
                        w_end(b);
                    w_end(b);
                w_else(b);
                    w_i64_const(b, JS_UNDEF); w_return(b);
                w_end(b);
            w_end(b);
        w_end(b);
    w_end(b);

    // Normalize key to string (unless Symbol).
    w_has_tag_local(b, 1, TAG_STR); w_has_tag_local(b, 1, TAG_SYM); w_i32_or(b);
    w_if(b, WT_I64); w_local_get(b, 1);
    w_else(b); w_local_get(b, 1); w_call(b, rt.fn_to_str);
    w_end(b);
    w_local_set(b, 8);

    // Walk prototype chain!
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 2); w_i32_eqz(b); w_br_if(b, 1);
        w_local_get(b, 2); w_local_get(b, 8); w_call(b, rt.fn_prop_find_own); w_local_tee(b, 3);
        w_if(b, WT_VOID);
            // Accessor getter?
            w_local_get(b, 3); w_i32_load(b, 32); w_i32_const(b, PDF_ACCESSOR); w_i32_and(b);
            w_if(b, WT_VOID);
                w_local_get(b, 3); w_i64_load(b, 16); w_local_set(b, 9);
                w_has_tag_local(b, 9, TAG_FN);
                w_if(b, WT_VOID);
                    w_local_get(b, 9); w_local_get(b, 0); w_global_get(b, rt.g_arg_sp); w_i32_const(b, 0); w_i64_const(b, JS_UNDEF);
                    w_call(b, rt.fn_call); w_return(b);
                w_end(b);
                w_i64_const(b, JS_UNDEF); w_return(b);
            w_end(b);
            w_local_get(b, 3); w_i64_load(b, 8); w_return(b);
        w_end(b);
        w_local_get(b, 2); w_i32_load(b, 4); w_local_set(b, 2);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_i64_const(b, JS_UNDEF);
    wm_set_func_body(wm, rt.fn_prop_get, 6, 2, 1, b[..]);
}

// rt_prop_set(obj_val: i64, key_val: i64, val: i64, strict: i32) -> i64 (returns val)
fn emit_rt_prop_set(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // params: 0=obj_val, 1=key_val, 2=val, 3=strict
    // locals i32: 4=ptr, 5=idx, 6=entry, 7=cur, 8=tmp, 9=data_ptr, 10=sp
    // locals i64: 11=norm_key, 12=setter
    // locals f64: 13=tmp_f
    w_local_get(b, 0); w_i64_const(b, JS_UNDEF); w_i64_eq(b);
    w_local_get(b, 0); w_i64_const(b, JS_NULL); w_i64_eq(b); w_i32_or(b);
    w_if(b, WT_VOID);
        w_i32_const(b, 1);
        w_push_static_str(b, wm, rt, m, "Cannot set properties of null or undefined");
        w_call(b, rt.fn_throw_err);
    w_end(b);
    w_is_objlike_local(b, 0); w_i32_eqz(b);
    w_if(b, WT_VOID); w_local_get(b, 2); w_return(b); w_end(b);
    w_local_get(b, 0); w_i32_wrap_i64(b); w_local_set(b, 4);

    // Frozen object check.
    w_local_get(b, 4); w_i32_load(b, 20); w_i32_const(b, OF_FROZEN); w_i32_and(b);
    w_if(b, WT_VOID);
        w_local_get(b, 3);
        w_if(b, WT_VOID);
            w_i32_const(b, 1); w_push_static_str(b, wm, rt, m, "Cannot assign to read only property of frozen object");
            w_call(b, rt.fn_throw_err);
        w_end(b);
        w_local_get(b, 2); w_return(b);
    w_end(b);

    // Array fast path: numeric index & `.length` truncation!
    w_has_tag_local(b, 0, TAG_ARR);
    w_if(b, WT_VOID);
        emit_try_index(b, rt, 1, 13, 8);
        w_local_tee(b, 5); w_i32_const(b, 0); w_i32_ge_s(b);
        w_if(b, WT_VOID);
            w_local_get(b, 4); w_local_get(b, 5); w_local_get(b, 2);
            w_call(b, rt.fn_arr_set);
            w_local_get(b, 2); w_return(b);
        w_end(b);
        w_has_tag_local(b, 1, TAG_STR);
        w_if(b, WT_VOID);
            w_local_get(b, 1); w_i32_wrap_i64(b);
            w_i32_const(b, rt_static_str_atom(wm, rt, m, ATOM_LENGTH));
            w_call(b, rt.fn_str_eq);
            w_if(b, WT_VOID);
                w_local_get(b, 2); w_call(b, rt.fn_to_num); w_i32_trunc_sat_f64_u(b); w_local_set(b, 5);
                w_local_get(b, 4); w_local_get(b, 5); w_i32_store(b, 24);
                w_local_get(b, 2); w_return(b);
            w_end(b);
        w_end(b);
    w_end(b);

    // TypedArray indexed write!
    w_local_get(b, 4); w_i32_load(b, 0); w_i32_const(b, OK_TARR); w_i32_eq(b);
    w_if(b, WT_VOID);
        emit_try_index(b, rt, 1, 13, 8);
        w_local_tee(b, 5); w_i32_const(b, 0); w_i32_ge_s(b);
        w_if(b, WT_VOID);
            w_local_get(b, 5); w_local_get(b, 4); w_i32_load(b, 24); w_i32_lt_u(b);
            w_if(b, WT_VOID);
                w_local_get(b, 2); w_call(b, rt.fn_to_num); w_local_set(b, 13);
                w_local_get(b, 4); w_i32_load(b, 32); w_local_set(b, 9);
                w_local_get(b, 4); w_i32_load(b, 28); w_local_set(b, 8);
                w_local_get(b, 8); w_i32_const(b, TAK_I8); w_i32_eq(b);
                w_local_get(b, 8); w_i32_const(b, TAK_U8); w_i32_eq(b); w_i32_or(b);
                w_if(b, WT_VOID); w_local_get(b, 9); w_local_get(b, 5); w_i32_add(b); w_local_get(b, 13); w_f64_to_i32_es(b); w_i32_store8(b, 0); w_local_get(b, 2); w_return(b); w_end(b);
                w_local_get(b, 8); w_i32_const(b, TAK_U8C); w_i32_eq(b);
                w_if(b, WT_VOID);
                    w_local_get(b, 13); w_f64_const(b, 0.0); w_f64_max(b); w_f64_const(b, 255.0); w_f64_min(b); w_f64_nearest(b); w_i32_trunc_sat_f64_u(b); w_local_set(b, 7);
                    w_local_get(b, 9); w_local_get(b, 5); w_i32_add(b); w_local_get(b, 7); w_i32_store8(b, 0); w_local_get(b, 2); w_return(b);
                w_end(b);
                w_local_get(b, 8); w_i32_const(b, TAK_I16); w_i32_eq(b);
                w_local_get(b, 8); w_i32_const(b, TAK_U16); w_i32_eq(b); w_i32_or(b);
                w_if(b, WT_VOID); w_local_get(b, 9); w_local_get(b, 5); w_i32_const(b, 1); w_i32_shl(b); w_i32_add(b); w_local_get(b, 13); w_f64_to_i32_es(b); w_i32_store16(b, 0); w_local_get(b, 2); w_return(b); w_end(b);
                w_local_get(b, 8); w_i32_const(b, TAK_I32); w_i32_eq(b);
                w_local_get(b, 8); w_i32_const(b, TAK_U32); w_i32_eq(b); w_i32_or(b);
                w_if(b, WT_VOID); w_local_get(b, 9); w_local_get(b, 5); w_i32_const(b, 2); w_i32_shl(b); w_i32_add(b); w_local_get(b, 13); w_f64_to_i32_es(b); w_i32_store(b, 0); w_local_get(b, 2); w_return(b); w_end(b);
                w_local_get(b, 8); w_i32_const(b, TAK_F32); w_i32_eq(b);
                w_if(b, WT_VOID); w_local_get(b, 9); w_local_get(b, 5); w_i32_const(b, 2); w_i32_shl(b); w_i32_add(b); w_local_get(b, 13); w_f32_demote_f64(b); w_f32_store(b, 0); w_local_get(b, 2); w_return(b); w_end(b);
                w_local_get(b, 9); w_local_get(b, 5); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b); w_local_get(b, 13); w_f64_store(b, 0);
            w_end(b);
            w_local_get(b, 2); w_return(b);
        w_end(b);
    w_end(b);

    // Normalize key.
    w_has_tag_local(b, 1, TAG_STR); w_has_tag_local(b, 1, TAG_SYM); w_i32_or(b);
    w_if(b, WT_I64); w_local_get(b, 1);
    w_else(b); w_local_get(b, 1); w_call(b, rt.fn_to_str);
    w_end(b);
    w_local_set(b, 11);

    // Walk chain for accessor setter or non-writable own property!
    w_local_get(b, 4); w_local_set(b, 7);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 7); w_i32_eqz(b); w_br_if(b, 1);
        w_local_get(b, 7); w_local_get(b, 11); w_call(b, rt.fn_prop_find_own); w_local_tee(b, 6);
        w_if(b, WT_VOID);
            w_local_get(b, 6); w_i32_load(b, 32); w_i32_const(b, PDF_ACCESSOR); w_i32_and(b);
            w_if(b, WT_VOID);
                w_local_get(b, 6); w_i64_load(b, 24); w_local_set(b, 12);
                w_has_tag_local(b, 12, TAG_FN);
                w_if(b, WT_VOID);
                    w_global_get(b, rt.g_arg_sp); w_local_tee(b, 10);
                    w_local_get(b, 2); w_i64_store(b, 0);
                    w_local_get(b, 10); w_i32_const(b, 8); w_i32_add(b); w_global_set(b, rt.g_arg_sp);
                    w_local_get(b, 12); w_local_get(b, 0); w_local_get(b, 10); w_i32_const(b, 1); w_i64_const(b, JS_UNDEF);
                    w_call(b, rt.fn_call); w_drop(b);
                    w_local_get(b, 10); w_global_set(b, rt.g_arg_sp);
                    w_local_get(b, 2); w_return(b);
                w_end(b);
                w_local_get(b, 3);
                w_if(b, WT_VOID);
                    w_i32_const(b, 1); w_push_static_str(b, wm, rt, m, "Cannot set property which has only a getter");
                    w_call(b, rt.fn_throw_err);
                w_end(b);
                w_local_get(b, 2); w_return(b);
            w_end(b);
            // Non-writable property check!
            w_local_get(b, 6); w_i32_load(b, 32); w_i32_const(b, PDF_WRITABLE); w_i32_and(b); w_i32_eqz(b);
            w_if(b, WT_VOID);
                w_local_get(b, 3);
                w_if(b, WT_VOID);
                    w_i32_const(b, 1); w_push_static_str(b, wm, rt, m, "Cannot assign to read only property");
                    w_call(b, rt.fn_throw_err);
                w_end(b);
                w_local_get(b, 2); w_return(b);
            w_end(b);
            // Own data property: update in place!
            w_local_get(b, 7); w_local_get(b, 4); w_i32_eq(b);
            w_if(b, WT_VOID);
                w_local_get(b, 6); w_local_get(b, 2); w_i64_store(b, 8);
                w_local_get(b, 2); w_return(b);
            w_end(b);
            w_br(b, 2);
        w_end(b);
        w_local_get(b, 7); w_i32_load(b, 4); w_local_set(b, 7);
        w_br(b, 0);
    w_end(b); w_end(b);

    // Define new own data property.
    w_local_get(b, 4); w_local_get(b, 11); w_local_get(b, 2); w_i32_const(b, PDF_DEFAULT);
    w_call(b, rt.fn_prop_def_raw);
    w_local_get(b, 2);
    wm_set_func_body(wm, rt.fn_prop_set, 7, 2, 1, b[..]);
}

// rt_prop_del(obj_val: i64, key_val: i64) -> i64 (JS_TRUE / JS_FALSE)
fn emit_rt_prop_del(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=obj_val, 1=key_val; locals i32: 2=ptr, 3=entry, 4=idx, 5=tmp; local f64: 6=tmp_f
    w_is_objlike_local(b, 0); w_i32_eqz(b);
    w_if(b, WT_VOID); w_i64_const(b, JS_TRUE); w_return(b); w_end(b);
    w_local_get(b, 0); w_i32_wrap_i64(b); w_local_set(b, 2);
    w_has_tag_local(b, 0, TAG_ARR);
    w_if(b, WT_VOID);
        emit_try_index(b, rt, 1, 6, 5);
        w_local_tee(b, 4); w_i32_const(b, 0); w_i32_ge_s(b);
        w_if(b, WT_VOID);
            w_local_get(b, 4); w_local_get(b, 2); w_i32_load(b, 24); w_i32_lt_u(b);
            w_if(b, WT_VOID);
                w_local_get(b, 2); w_i32_load(b, 32);
                w_local_get(b, 4); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
                w_i64_const(b, JS_HOLE); w_i64_store(b, 0);
            w_end(b);
            w_i64_const(b, JS_TRUE); w_return(b);
        w_end(b);
    w_end(b);
    w_has_tag_local(b, 1, TAG_STR); w_has_tag_local(b, 1, TAG_SYM); w_i32_or(b); w_i32_eqz(b);
    w_if(b, WT_VOID); w_local_get(b, 1); w_call(b, rt.fn_to_str); w_local_set(b, 1); w_end(b);
    w_local_get(b, 2); w_local_get(b, 1); w_call(b, rt.fn_prop_find_own); w_local_tee(b, 3);
    w_if(b, WT_VOID);
        w_local_get(b, 3); w_i32_load(b, 32); w_i32_const(b, PDF_CONFIG); w_i32_and(b); w_i32_eqz(b);
        w_if(b, WT_VOID); w_i64_const(b, JS_FALSE); w_return(b); w_end(b);
        w_local_get(b, 3); w_local_get(b, 3); w_i32_load(b, 32); w_i32_const(b, PDF_DELETED); w_i32_or(b); w_i32_store(b, 32);
    w_end(b);
    w_i64_const(b, JS_TRUE);
    wm_set_func_body(wm, rt.fn_prop_del, 4, 0, 1, b[..]);
}

// ---------------------------------------------------------------------------
// Arrays & Iteration
// ---------------------------------------------------------------------------

// rt_new_arr(cap: i32) -> i64 (TAG_ARR)
fn emit_rt_new_arr(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // param 0: cap; locals i32: 1=ptr, 2=data
    w_local_get(b, 0); w_i32_const(b, 4); w_i32_lt_u(b);
    w_if(b, WT_VOID); w_i32_const(b, 4); w_local_set(b, 0); w_end(b);
    w_i32_const(b, 48); w_call(b, rt.fn_alloc); w_local_set(b, 1);
    w_local_get(b, 0); w_i32_const(b, 3); w_i32_shl(b); w_call(b, rt.fn_alloc); w_local_set(b, 2);
    w_local_get(b, 1); w_i32_const(b, OK_ARR); w_i32_store(b, 0);
    w_local_get(b, 1); w_global_get(b, rt.g_arr_proto); w_i32_store(b, 4);
    w_local_get(b, 1); w_i32_const(b, 0); w_i32_store(b, 24);
    w_local_get(b, 1); w_local_get(b, 0); w_i32_store(b, 28);
    w_local_get(b, 1); w_local_get(b, 2); w_i32_store(b, 32);
    w_local_get(b, 1); w_i64_extend_i32_u(b); w_i64_const(b, TAG_ARR); w_i64_or(b);
    wm_set_func_body(wm, rt.fn_new_arr, 2, 0, 0, b[..]);
}

// rt_arr_set(arr_ptr: i32, idx: i32, val: i64) -> void (grows backing buffer & updates len if needed)
fn emit_rt_arr_set(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=ptr, 1=idx, 2=val; locals i32: 3=len, 4=cap, 5=new_cap, 6=new_data, 7=old_data, 8=i
    w_local_get(b, 0); w_i32_load(b, 24); w_local_set(b, 3);
    w_local_get(b, 0); w_i32_load(b, 28); w_local_set(b, 4);
    w_local_get(b, 1); w_local_get(b, 4); w_i32_ge_u(b);
    w_if(b, WT_VOID);
        w_local_get(b, 4); w_i32_const(b, 2); w_i32_mul(b); w_local_set(b, 5);
        w_local_get(b, 5); w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_i32_lt_u(b);
        w_if(b, WT_VOID); w_local_get(b, 1); w_i32_const(b, 4); w_i32_add(b); w_local_set(b, 5); w_end(b);
        w_local_get(b, 5); w_i32_const(b, 3); w_i32_shl(b); w_call(b, rt.fn_alloc); w_local_set(b, 6);
        w_local_get(b, 0); w_i32_load(b, 32); w_local_tee(b, 7);
        w_if(b, WT_VOID);
            w_local_get(b, 6); w_local_get(b, 7);
            w_local_get(b, 3); w_i32_const(b, 3); w_i32_shl(b);
            w_memory_copy(b);
        w_end(b);
        w_local_get(b, 0); w_local_get(b, 6); w_i32_store(b, 32);
        w_local_get(b, 0); w_local_get(b, 5); w_i32_store(b, 28);
    w_end(b);
    // Fill any sparse gap [len..idx) with JS_HOLE.
    w_local_get(b, 0); w_i32_load(b, 32); w_local_set(b, 7);
    w_local_get(b, 3); w_local_set(b, 8);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 8); w_local_get(b, 1); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 7); w_local_get(b, 8); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
        w_i64_const(b, JS_HOLE); w_i64_store(b, 0);
        w_local_get(b, 8); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 8);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_local_get(b, 7); w_local_get(b, 1); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
    w_local_get(b, 2); w_i64_store(b, 0);
    w_local_get(b, 1); w_local_get(b, 3); w_i32_ge_u(b);
    w_if(b, WT_VOID); w_local_get(b, 0); w_local_get(b, 1); w_i32_const(b, 1); w_i32_add(b); w_i32_store(b, 24); w_end(b);
    wm_set_func_body(wm, rt.fn_arr_set, 6, 0, 0, b[..]);
}

// rt_arr_push(arr_val: i64, val: i64) -> i64 (returns arr_val)
fn emit_rt_arr_push(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=arr_val, 1=val; local i32: 2=ptr
    w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 2);
    w_local_get(b, 2); w_i32_load(b, 24);
    w_local_get(b, 1);
    w_call(b, rt.fn_arr_set);
    w_local_get(b, 0);
    wm_set_func_body(wm, rt.fn_arr_push, 1, 0, 0, b[..]);
}

// rt_arr_slice(arr_val: i64, start: i32) -> i64 (new TAG_ARR from start..len)
fn emit_rt_arr_slice(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=arr_val, 1=start; locals i32: 2=ptr, 3=len, 4=i; local i64: 5=out
    w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 2); w_i32_load(b, 24); w_local_set(b, 3);
    w_i32_const(b, 4); w_call(b, rt.fn_new_arr); w_local_set(b, 5);
    w_local_get(b, 1); w_local_set(b, 4);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 4); w_local_get(b, 3); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 5);
        w_local_get(b, 2); w_i32_load(b, 32); w_local_get(b, 4); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
        w_i64_load(b, 0);
        w_call(b, rt.fn_arr_push); w_drop(b);
        w_local_get(b, 4); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 4);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_local_get(b, 5);
    wm_set_func_body(wm, rt.fn_arr_slice, 3, 1, 0, b[..]);
}

// rt_iter_to_arr(iterable: i64) -> i64 (TAG_ARR): handles Array, String, Set, Map, TypedArray, and custom [Symbol.iterator]!
fn emit_rt_iter_to_arr(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // param 0: iter; locals i32: 1=ptr, 2=len, 3=i, 4=kind, 5=entries
    // locals i64: 6=out, 7=pair, 8=iter_fn, 9=iter_obj, 10=next_fn, 11=step
    w_has_tag_local(b, 0, TAG_ARR);
    w_if(b, WT_VOID); w_local_get(b, 0); w_return(b); w_end(b);
    w_i32_const(b, 4); w_call(b, rt.fn_new_arr); w_local_set(b, 6);
    // String -> array of 1-char strings
    w_has_tag_local(b, 0, TAG_STR);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 1); w_i32_load(b, 0); w_local_set(b, 2);
        w_i32_const(b, 0); w_local_set(b, 3);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 6);
            w_local_get(b, 1); w_i32_const(b, 8); w_i32_add(b); w_local_get(b, 3); w_i32_add(b);
            w_i32_const(b, 1); w_call(b, rt.fn_str_alloc);
            w_call(b, rt.fn_arr_push); w_drop(b);
            w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 6); w_return(b);
    w_end(b);
    // Object-like: Set, Map, TypedArray, or custom [Symbol.iterator]!
    w_is_objlike_local(b, 0);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 1); w_i32_load(b, 0); w_local_set(b, 4);
        w_local_get(b, 4); w_i32_const(b, OK_SET); w_i32_eq(b);
        w_if(b, WT_VOID);
            w_local_get(b, 1); w_i32_load(b, 24); w_local_set(b, 2);
            w_local_get(b, 1); w_i32_load(b, 32); w_local_set(b, 5);
            w_i32_const(b, 0); w_local_set(b, 3);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 5); w_local_get(b, 3); w_i32_const(b, 24); w_i32_mul(b); w_i32_add(b); w_i32_load(b, 16);
                w_if(b, WT_VOID);
                    w_local_get(b, 6);
                    w_local_get(b, 5); w_local_get(b, 3); w_i32_const(b, 24); w_i32_mul(b); w_i32_add(b); w_i64_load(b, 0);
                    w_call(b, rt.fn_arr_push); w_drop(b);
                w_end(b);
                w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
                w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 6); w_return(b);
        w_end(b);
        w_local_get(b, 4); w_i32_const(b, OK_MAP); w_i32_eq(b);
        w_if(b, WT_VOID);
            w_local_get(b, 1); w_i32_load(b, 24); w_local_set(b, 2);
            w_local_get(b, 1); w_i32_load(b, 32); w_local_set(b, 5);
            w_i32_const(b, 0); w_local_set(b, 3);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 5); w_local_get(b, 3); w_i32_const(b, 24); w_i32_mul(b); w_i32_add(b); w_i32_load(b, 16);
                w_if(b, WT_VOID);
                    w_i32_const(b, 2); w_call(b, rt.fn_new_arr); w_local_tee(b, 7);
                    w_local_get(b, 5); w_local_get(b, 3); w_i32_const(b, 24); w_i32_mul(b); w_i32_add(b); w_i64_load(b, 0);
                    w_call(b, rt.fn_arr_push);
                    w_local_get(b, 5); w_local_get(b, 3); w_i32_const(b, 24); w_i32_mul(b); w_i32_add(b); w_i64_load(b, 8);
                    w_call(b, rt.fn_arr_push); w_drop(b);
                    w_local_get(b, 6); w_local_get(b, 7); w_call(b, rt.fn_arr_push); w_drop(b);
                w_end(b);
                w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
                w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 6); w_return(b);
        w_end(b);
        w_local_get(b, 4); w_i32_const(b, OK_TARR); w_i32_eq(b);
        w_local_get(b, 4); w_i32_const(b, OK_ARGS); w_i32_eq(b); w_i32_or(b);
        w_if(b, WT_VOID);
            w_local_get(b, 1); w_i32_load(b, 24); w_local_set(b, 2);
            w_i32_const(b, 0); w_local_set(b, 3);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 3); w_local_get(b, 2); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 6);
                w_local_get(b, 0); w_local_get(b, 3); w_f64_convert_i32_u(b); w_call(b, rt.fn_box_f64);
                w_call(b, rt.fn_prop_get);
                w_call(b, rt.fn_arr_push); w_drop(b);
                w_local_get(b, 3); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 3);
                w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 6); w_return(b);
        w_end(b);
        // Custom [Symbol.iterator] protocol!
        w_local_get(b, 0); w_i64_const(b, TAG_SYM | SYM_ITERATOR);
        w_call(b, rt.fn_prop_get); w_local_set(b, 8);
        w_has_tag_local(b, 8, TAG_FN);
        w_if(b, WT_VOID);
            w_local_get(b, 8); w_local_get(b, 0); w_global_get(b, rt.g_arg_sp); w_i32_const(b, 0); w_i64_const(b, JS_UNDEF);
            w_call(b, rt.fn_call); w_local_set(b, 9);
            w_local_get(b, 9); w_push_static_str_atom(b, wm, rt, m, ATOM_NEXT);
            w_call(b, rt.fn_prop_get); w_local_set(b, 10);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 10); w_local_get(b, 9); w_global_get(b, rt.g_arg_sp); w_i32_const(b, 0); w_i64_const(b, JS_UNDEF);
                w_call(b, rt.fn_call); w_local_tee(b, 11);
                w_push_static_str_atom(b, wm, rt, m, ATOM_DONE); w_call(b, rt.fn_prop_get);
                w_call(b, rt.fn_to_bool); w_br_if(b, 1);
                w_local_get(b, 6);
                w_local_get(b, 11); w_push_static_str_atom(b, wm, rt, m, ATOM_VALUE); w_call(b, rt.fn_prop_get);
                w_call(b, rt.fn_arr_push); w_drop(b);
                w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 6); w_return(b);
        w_end(b);
    w_end(b);
    w_i32_const(b, 1); w_push_static_str(b, wm, rt, m, "Value is not iterable");
    w_call(b, rt.fn_throw_err);
    w_local_get(b, 6);
    wm_set_func_body(wm, rt.fn_iter_to_arr, 5, 6, 0, b[..]);
}

// rt_arr_spread(dst_arr: i64, iterable: i64) -> i64 (dst_arr)
fn emit_rt_arr_spread(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=dst, 1=iter; locals i32: 2=src_ptr, 3=len, 4=i; local i64: 5=src_arr
    w_local_get(b, 1); w_call(b, rt.fn_iter_to_arr); w_local_tee(b, 5);
    w_i32_wrap_i64(b); w_local_tee(b, 2); w_i32_load(b, 24); w_local_set(b, 3);
    w_i32_const(b, 0); w_local_set(b, 4);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 4); w_local_get(b, 3); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 0);
        w_local_get(b, 2); w_i32_load(b, 32); w_local_get(b, 4); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
        w_i64_load(b, 0);
        w_call(b, rt.fn_arr_push); w_drop(b);
        w_local_get(b, 4); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 4);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_local_get(b, 0);
    wm_set_func_body(wm, rt.fn_arr_spread, 3, 1, 0, b[..]);
}

// rt_keys_arr(obj_val: i64) -> i64 (TAG_ARR of enumerable string keys, including prototype chain for for-in)
fn emit_rt_keys_arr(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // param 0: obj_val; locals i32: 1=cur, 2=props, 3=len, 4=i, 5=entry; local i64: 6=out, 7=key
    w_i32_const(b, 4); w_call(b, rt.fn_new_arr); w_local_set(b, 6);
    w_has_tag_local(b, 0, TAG_ARR);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 1); w_i32_load(b, 24); w_local_set(b, 3);
        w_i32_const(b, 0); w_local_set(b, 4);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 4); w_local_get(b, 3); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 1); w_i32_load(b, 32); w_local_get(b, 4); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
            w_i64_load(b, 0); w_i64_const(b, JS_HOLE); w_i64_ne(b);
            w_if(b, WT_VOID);
                w_local_get(b, 6); w_local_get(b, 4); w_f64_convert_i32_u(b); w_call(b, rt.fn_num_to_str);
                w_call(b, rt.fn_arr_push); w_drop(b);
            w_end(b);
            w_local_get(b, 4); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 4);
            w_br(b, 0);
        w_end(b); w_end(b);
    w_end(b);
    w_is_objlike_local(b, 0); w_i32_eqz(b);
    w_if(b, WT_VOID); w_local_get(b, 6); w_return(b); w_end(b);
    w_local_get(b, 0); w_i32_wrap_i64(b); w_local_set(b, 1);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 1); w_i32_eqz(b); w_br_if(b, 1);
        w_local_get(b, 1); w_i32_load(b, 8); w_local_set(b, 2);
        w_local_get(b, 1); w_i32_load(b, 12); w_local_set(b, 3);
        w_i32_const(b, 0); w_local_set(b, 4);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 4); w_local_get(b, 3); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 2); w_local_get(b, 4); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_mul(b); w_i32_add(b);
            w_local_tee(b, 5); w_i32_load(b, 32); w_i32_const(b, PDF_DELETED); w_i32_and(b); w_i32_eqz(b);
            w_local_get(b, 5); w_i32_load(b, 32); w_i32_const(b, PDF_ENUM); w_i32_and(b); w_i32_const(b, 0); w_i32_ne(b);
            w_i32_and(b);
            w_if(b, WT_VOID);
                w_local_get(b, 5); w_i64_load(b, 0); w_local_set(b, 7);
                w_has_tag_local(b, 7, TAG_STR);
                w_if(b, WT_VOID);
                    w_local_get(b, 6); w_local_get(b, 7); w_call(b, rt.fn_arr_push); w_drop(b);
                w_end(b);
            w_end(b);
            w_local_get(b, 4); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 4);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 1); w_i32_load(b, 4); w_local_set(b, 1);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_local_get(b, 6);
    wm_set_func_body(wm, rt.fn_keys_arr, 5, 2, 0, b[..]);
}

// rt_obj_spread(dst: i64, src: i64) -> i64 (dst)
fn emit_rt_obj_spread(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=dst, 1=src; locals i32: 2=sp, 3=props, 4=len, 5=i, 6=entry, 7=dp
    w_is_objlike_local(b, 1); w_i32_eqz(b);
    w_if(b, WT_VOID); w_local_get(b, 0); w_return(b); w_end(b);
    w_local_get(b, 0); w_i32_wrap_i64(b); w_local_set(b, 7);
    w_local_get(b, 1); w_i32_wrap_i64(b); w_local_tee(b, 2);
    w_i32_load(b, 8); w_local_set(b, 3);
    w_local_get(b, 2); w_i32_load(b, 12); w_local_set(b, 4);
    w_i32_const(b, 0); w_local_set(b, 5);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 5); w_local_get(b, 4); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 3); w_local_get(b, 5); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_mul(b); w_i32_add(b);
        w_local_tee(b, 6); w_i32_load(b, 32); w_i32_const(b, PDF_DELETED); w_i32_and(b); w_i32_eqz(b);
        w_local_get(b, 6); w_i32_load(b, 32); w_i32_const(b, PDF_ENUM); w_i32_and(b); w_i32_const(b, 0); w_i32_ne(b);
        w_i32_and(b);
        w_if(b, WT_VOID);
            w_local_get(b, 7); w_local_get(b, 6); w_i64_load(b, 0);
            w_local_get(b, 1); w_local_get(b, 6); w_i64_load(b, 0); w_call(b, rt.fn_prop_get);
            w_i32_const(b, PDF_DEFAULT);
            w_call(b, rt.fn_prop_def_raw);
        w_end(b);
        w_local_get(b, 5); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 5);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_local_get(b, 0);
    wm_set_func_body(wm, rt.fn_obj_spread, 6, 0, 0, b[..]);
}

// rt_obj_rest(src: i64, excl_arr: i64) -> i64 (new object without excluded keys)
fn emit_rt_obj_rest(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=src, 1=excl; locals i32: 2=sp, 3=props, 4=len, 5=i, 6=entry, 7=ep, 8=elen, 9=j, 10=skip; local i64: 11=out, 12=key
    w_global_get(b, rt.g_obj_proto); w_call(b, rt.fn_new_obj); w_local_set(b, 11);
    w_is_objlike_local(b, 0); w_i32_eqz(b);
    w_if(b, WT_VOID); w_local_get(b, 11); w_return(b); w_end(b);
    w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 2);
    w_i32_load(b, 8); w_local_set(b, 3);
    w_local_get(b, 2); w_i32_load(b, 12); w_local_set(b, 4);
    w_local_get(b, 1); w_i32_wrap_i64(b); w_local_tee(b, 7); w_i32_load(b, 24); w_local_set(b, 8);
    w_i32_const(b, 0); w_local_set(b, 5);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 5); w_local_get(b, 4); w_i32_ge_u(b); w_br_if(b, 1);
        w_local_get(b, 3); w_local_get(b, 5); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_mul(b); w_i32_add(b);
        w_local_tee(b, 6); w_i32_load(b, 32); w_i32_const(b, PDF_DELETED); w_i32_and(b); w_i32_eqz(b);
        w_local_get(b, 6); w_i32_load(b, 32); w_i32_const(b, PDF_ENUM); w_i32_and(b); w_i32_const(b, 0); w_i32_ne(b);
        w_i32_and(b);
        w_if(b, WT_VOID);
            w_local_get(b, 6); w_i64_load(b, 0); w_local_set(b, 12);
            w_i32_const(b, 0); w_local_set(b, 10);
            w_i32_const(b, 0); w_local_set(b, 9);
            w_block(b, WT_VOID);
            w_loop(b, WT_VOID);
                w_local_get(b, 9); w_local_get(b, 8); w_i32_ge_u(b); w_br_if(b, 1);
                w_local_get(b, 12);
                w_local_get(b, 7); w_i32_load(b, 32); w_local_get(b, 9); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b); w_i64_load(b, 0);
                w_call(b, rt.fn_to_str);
                w_call(b, rt.fn_seq);
                w_if(b, WT_VOID); w_i32_const(b, 1); w_local_set(b, 10); w_br(b, 2); w_end(b);
                w_local_get(b, 9); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 9);
                w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 10); w_i32_eqz(b);
            w_if(b, WT_VOID);
                w_local_get(b, 11); w_i32_wrap_i64(b); w_local_get(b, 12);
                w_local_get(b, 0); w_local_get(b, 12); w_call(b, rt.fn_prop_get);
                w_i32_const(b, PDF_DEFAULT);
                w_call(b, rt.fn_prop_def_raw);
            w_end(b);
        w_end(b);
        w_local_get(b, 5); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 5);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_local_get(b, 11);
    wm_set_func_body(wm, rt.fn_obj_rest, 9, 2, 0, b[..]);
}

// rt_in(key: i64, obj: i64) -> i64 (JS_TRUE / JS_FALSE)
fn emit_rt_in(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // params: 0=key, 1=obj; locals i32: 2=cur, 3=idx, 4=tmp; local i64: 5=norm_key; local f64: 6=tmp_f
    w_is_objlike_local(b, 1); w_i32_eqz(b);
    w_if(b, WT_VOID);
        w_i32_const(b, 1); w_push_static_str(b, wm, rt, m, "Cannot use 'in' operator to search in non-object");
        w_call(b, rt.fn_throw_err);
    w_end(b);
    w_has_tag_local(b, 1, TAG_ARR);
    w_if(b, WT_VOID);
        emit_try_index(b, rt, 0, 6, 4);
        w_local_tee(b, 3); w_i32_const(b, 0); w_i32_ge_s(b);
        w_if(b, WT_VOID);
            w_local_get(b, 1); w_i32_wrap_i64(b); w_local_tee(b, 2);
            w_local_get(b, 3); w_local_get(b, 2); w_i32_load(b, 24); w_i32_lt_u(b);
            w_if(b, WT_VOID);
                w_local_get(b, 2); w_i32_load(b, 32); w_local_get(b, 3); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
                w_i64_load(b, 0); w_i64_const(b, JS_HOLE); w_i64_ne(b);
                w_if(b, WT_VOID); w_i64_const(b, JS_TRUE); w_return(b); w_end(b);
            w_end(b);
            w_i64_const(b, JS_FALSE); w_return(b);
        w_end(b);
    w_end(b);
    w_has_tag_local(b, 0, TAG_STR); w_has_tag_local(b, 0, TAG_SYM); w_i32_or(b);
    w_if(b, WT_I64); w_local_get(b, 0);
    w_else(b); w_local_get(b, 0); w_call(b, rt.fn_to_str);
    w_end(b);
    w_local_set(b, 5);
    w_local_get(b, 1); w_i32_wrap_i64(b); w_local_set(b, 2);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 2); w_i32_eqz(b); w_br_if(b, 1);
        w_local_get(b, 2); w_local_get(b, 5); w_call(b, rt.fn_prop_find_own);
        w_if(b, WT_VOID); w_i64_const(b, JS_TRUE); w_return(b); w_end(b);
        w_local_get(b, 2); w_i32_load(b, 4); w_local_set(b, 2);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_i64_const(b, JS_FALSE);
    wm_set_func_body(wm, rt.fn_in, 3, 1, 1, b[..]);
}

// rt_instanceof(obj: i64, ctor: i64) -> i64 (JS_TRUE / JS_FALSE)
fn emit_rt_instanceof(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // params: 0=obj, 1=ctor; locals i32: 2=proto_ptr, 3=cur; local i64: 4=proto_val
    w_has_tag_local(b, 1, TAG_FN); w_i32_eqz(b);
    w_if(b, WT_VOID);
        w_i32_const(b, 1); w_push_static_str(b, wm, rt, m, "Right-hand side of 'instanceof' is not callable");
        w_call(b, rt.fn_throw_err);
    w_end(b);
    w_is_objlike_local(b, 0); w_i32_eqz(b);
    w_if(b, WT_VOID); w_i64_const(b, JS_FALSE); w_return(b); w_end(b);
    w_local_get(b, 1); w_push_static_str_atom(b, wm, rt, m, ATOM_PROTOTYPE);
    w_call(b, rt.fn_prop_get); w_local_set(b, 4);
    w_is_objlike_local(b, 4); w_i32_eqz(b);
    w_if(b, WT_VOID); w_i64_const(b, JS_FALSE); w_return(b); w_end(b);
    w_local_get(b, 4); w_i32_wrap_i64(b); w_local_set(b, 2);
    w_local_get(b, 0); w_i32_wrap_i64(b); w_i32_load(b, 4); w_local_set(b, 3);
    w_block(b, WT_VOID);
    w_loop(b, WT_VOID);
        w_local_get(b, 3); w_i32_eqz(b); w_br_if(b, 1);
        w_local_get(b, 3); w_local_get(b, 2); w_i32_eq(b);
        w_if(b, WT_VOID); w_i64_const(b, JS_TRUE); w_return(b); w_end(b);
        w_local_get(b, 3); w_i32_load(b, 4); w_local_set(b, 3);
        w_br(b, 0);
    w_end(b); w_end(b);
    w_i64_const(b, JS_FALSE);
    wm_set_func_body(wm, rt.fn_instanceof, 2, 1, 0, b[..]);
}

// ---------------------------------------------------------------------------
// Functions, Closures, Calls, `new`, Classes, Globals
// ---------------------------------------------------------------------------

// rt_new_fn(table_idx: i32, env_ptr: i32, arity: i32, builtin_id: i32) -> i64 (TAG_FN)
fn emit_rt_new_fn(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // params: 0=table_idx, 1=env_ptr, 2=arity, 3=builtin_id; local i32: 4=ptr; local i64: 5=fn_val, 6=proto_obj
    w_i32_const(b, 56); w_call(b, rt.fn_alloc); w_local_set(b, 4);
    w_local_get(b, 4); w_i32_const(b, OK_FN); w_i32_store(b, 0);
    w_local_get(b, 4); w_global_get(b, rt.g_fn_proto); w_i32_store(b, 4);
    w_local_get(b, 4); w_local_get(b, 0); w_i32_store(b, 24);
    w_local_get(b, 4); w_local_get(b, 1); w_i32_store(b, 28);
    w_local_get(b, 4); w_local_get(b, 2); w_i32_store(b, 32);
    w_local_get(b, 4); w_local_get(b, 3); w_i32_store(b, 36);
    w_local_get(b, 4); w_i64_extend_i32_u(b); w_i64_const(b, TAG_FN); w_i64_or(b); w_local_set(b, 5);
    // Define own configurable non-writable non-enumerable `.length` property per ECMAScript!
    w_local_get(b, 4); w_push_static_str_atom(b, wm, rt, m, ATOM_LENGTH);
    w_local_get(b, 2); w_f64_convert_i32_u(b); w_call(b, rt.fn_box_f64);
    w_i32_const(b, PDF_CONFIG); w_call(b, rt.fn_prop_def_raw);
    // Non-builtin JS functions get an automatic `.prototype` object with `.constructor = fn`.
    w_local_get(b, 3); w_i32_eqz(b);
    w_if(b, WT_VOID);
        w_global_get(b, rt.g_obj_proto); w_call(b, rt.fn_new_obj); w_local_set(b, 6);
        w_local_get(b, 6); w_i32_wrap_i64(b); w_push_static_str_atom(b, wm, rt, m, ATOM_CONSTRUCTOR);
        w_local_get(b, 5); w_i32_const(b, PDF_WRITABLE | PDF_CONFIG); w_call(b, rt.fn_prop_def_raw);
        w_local_get(b, 4); w_push_static_str_atom(b, wm, rt, m, ATOM_PROTOTYPE);
        w_local_get(b, 6); w_i32_const(b, PDF_WRITABLE); w_call(b, rt.fn_prop_def_raw);
    w_end(b);
    w_local_get(b, 5);
    wm_set_func_body(wm, rt.fn_new_fn, 1, 2, 0, b[..]);
}

fn emit_async_args(b: u8[>..]&) {
    w_local_get(b, 5); w_i32_load(b, 24); // table_idx
    w_local_get(b, 5); w_i32_load(b, 28); // env_ptr
    w_local_get(b, 1); // this_val
    w_local_get(b, 2); // argv
    w_local_get(b, 3); // argc
}

// rt_call(callee: i64, this_val: i64, argv: i32, argc: i32, new_target: i64) -> i64
fn emit_rt_call(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // params: 0=callee, 1=this_val, 2=argv, 3=argc, 4=new_target
    // locals i32: 5=ptr, 6=bi, 7=bargs, 8=blen, 9=new_argv, 10=i, 11=saved_sp
    // locals i64: 12=target_fn, 13=res
    w_has_tag_local(b, 0, TAG_FN); w_i32_eqz(b);
    w_if(b, WT_VOID);
        w_i32_const(b, 1); w_push_static_str(b, wm, rt, m, "Value is not a function");
        w_call(b, rt.fn_throw_err);
    w_end(b);
    w_local_get(b, 0); w_i32_wrap_i64(b); w_local_set(b, 5);
    // Bound function handling (flags & OF_BOUND):
    w_local_get(b, 5); w_i32_load(b, 20); w_i32_const(b, OF_BOUND); w_i32_and(b);
    w_if(b, WT_VOID);
        // target_fn stored at offset 40? We store: env_ptr (28)=target_fn_ptr, bound_this (40)=i64, bound_args_arr (48)=arr_ptr
        w_local_get(b, 5); w_i32_load(b, 28); w_i64_extend_i32_u(b); w_i64_const(b, TAG_FN); w_i64_or(b); w_local_set(b, 12);
        w_local_get(b, 5); w_i32_load(b, 48); w_local_tee(b, 7);
        w_if(b, WT_I32); w_local_get(b, 7); w_i32_load(b, 24); w_else(b); w_i32_const(b, 0); w_end(b);
        w_local_set(b, 8);
        w_global_get(b, rt.g_arg_sp); w_local_tee(b, 11); w_local_set(b, 9);
        // Copy bound args then call args onto arg stack.
        w_i32_const(b, 0); w_local_set(b, 10);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 10); w_local_get(b, 8); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 9); w_local_get(b, 10); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
            w_local_get(b, 7); w_i32_load(b, 32); w_local_get(b, 10); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b); w_i64_load(b, 0);
            w_i64_store(b, 0);
            w_local_get(b, 10); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 10);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_i32_const(b, 0); w_local_set(b, 10);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 10); w_local_get(b, 3); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 9); w_local_get(b, 8); w_local_get(b, 10); w_i32_add(b); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
            w_local_get(b, 2); w_local_get(b, 10); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b); w_i64_load(b, 0);
            w_i64_store(b, 0);
            w_local_get(b, 10); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 10);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 9); w_local_get(b, 8); w_local_get(b, 3); w_i32_add(b); w_i32_const(b, 3); w_i32_shl(b); w_i32_add(b);
        w_global_set(b, rt.g_arg_sp);
        w_local_get(b, 12);
        w_local_get(b, 5); w_i64_load(b, 40);
        w_local_get(b, 9); w_local_get(b, 8); w_local_get(b, 3); w_i32_add(b); w_local_get(b, 4);
        w_call(b, rt.fn_call); w_local_set(b, 13);
        w_local_get(b, 11); w_global_set(b, rt.g_arg_sp);
        w_local_get(b, 13); w_return(b);
    w_end(b);

    // Builtin dispatch?
    w_local_get(b, 5); w_i32_load(b, 36); w_local_tee(b, 6);
    w_if(b, WT_VOID);
        if rt.fn_call_builtin >= 0 {
            w_local_get(b, 6); w_local_get(b, 1); w_local_get(b, 2); w_local_get(b, 3); w_local_get(b, 4);
            w_call(b, rt.fn_call_builtin); w_return(b);
        }
        w_i64_const(b, JS_UNDEF); w_return(b);
    w_end(b);

    // The trampoline settles the promise and catches throws in both paths.
    w_local_get(b, 5); w_i32_load(b, 20); w_i32_const(b, OF_ASYNC); w_i32_and(b);
    w_if(b, WT_VOID);
        w_local_get(b, 5); w_i32_load(b, 20); w_i32_const(b, OF_AWAIT); w_i32_and(b);
        w_if(b, WT_VOID);
            emit_async_args(b);
            w_call(b, rt.fn_async_start); w_return(b);
        w_end(b);
        emit_async_args(b);
        w_call(b, rt.fn_promise_new); w_local_tee(b, 13);
        w_call(b, rt.fn_async_trampoline);
        w_local_get(b, 13); w_return(b);
    w_end(b);

    // Compiled JS function direct table dispatch (`call_indirect`)!
    w_local_get(b, 5); w_i32_load(b, 28); // env_ptr
    w_local_get(b, 1); // this_val
    w_local_get(b, 2); // argv
    w_local_get(b, 3); // argc
    w_local_get(b, 4); // new_target
    w_local_get(b, 5); w_i32_load(b, 24); // table_idx
    w_call_indirect(b, rt.ty_js_fn, 0);
    wm_set_func_body(wm, rt.fn_call, 7, 2, 0, b[..]);
}

// rt_call_spread(callee: i64, this_val: i64, args_arr: i64, new_target: i64) -> i64
fn emit_rt_call_spread(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=callee, 1=this_val, 2=args_arr, 3=new_target
    // locals i32: 4=arr_ptr, 5=argc, 6=sp, 7=bytes; local i64: 8=res
    w_local_get(b, 2); w_i32_wrap_i64(b); w_local_tee(b, 4); w_i32_load(b, 24); w_local_set(b, 5);
    w_global_get(b, rt.g_arg_sp); w_local_set(b, 6);
    w_local_get(b, 5); w_i32_const(b, 3); w_i32_shl(b); w_local_set(b, 7);
    w_local_get(b, 6); w_local_get(b, 4); w_i32_load(b, 32); w_local_get(b, 7); w_memory_copy(b);
    w_local_get(b, 6); w_local_get(b, 7); w_i32_add(b); w_global_set(b, rt.g_arg_sp);
    w_local_get(b, 0); w_local_get(b, 1); w_local_get(b, 6); w_local_get(b, 5); w_local_get(b, 3);
    w_call(b, rt.fn_call); w_local_set(b, 8);
    w_local_get(b, 6); w_global_set(b, rt.g_arg_sp);
    w_local_get(b, 8);
    wm_set_func_body(wm, rt.fn_call_spread, 4, 1, 0, b[..]);
}

// rt_new(ctor: i64, unused_this: i64, argv: i32, argc: i32, new_target: i64) -> i64
fn emit_rt_new(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // params: 0=ctor, 1=unused, 2=argv, 3=argc, 4=new_target
    // locals i32: 5=proto_ptr, 6=bi; locals i64: 7=proto_val, 8=inst, 9=res
    w_has_tag_local(b, 0, TAG_FN); w_i32_eqz(b);
    w_if(b, WT_VOID);
        w_i32_const(b, 1); w_push_static_str(b, wm, rt, m, "Value is not a constructor");
        w_call(b, rt.fn_throw_err);
    w_end(b);
    // Non-constructible builtins (methods, Math.*, Array.isArray, etc.) throw TypeError on `new`!
    w_local_get(b, 0); w_i32_wrap_i64(b); w_i32_load(b, 20); w_i32_const(b, OF_NO_CTOR); w_i32_and(b);
    w_if(b, WT_VOID);
        w_i32_const(b, 1); w_push_static_str(b, wm, rt, m, "Value is not a constructor");
        w_call(b, rt.fn_throw_err);
    w_end(b);
    // Builtin constructors construct and return their specialized object directly.
    w_local_get(b, 0); w_i32_wrap_i64(b); w_i32_load(b, 36); w_local_tee(b, 6);
    w_if(b, WT_VOID);
        w_local_get(b, 0); w_i64_const(b, JS_UNDEF); w_local_get(b, 2); w_local_get(b, 3); w_local_get(b, 4);
        w_call(b, rt.fn_call); w_return(b);
    w_end(b);
    // Determine prototype from new_target.prototype (falling back to ctor.prototype or Object.prototype).
    w_local_get(b, 4); w_push_static_str_atom(b, wm, rt, m, ATOM_PROTOTYPE);
    w_call(b, rt.fn_prop_get); w_local_set(b, 7);
    w_is_objlike_local(b, 7);
    w_if(b, WT_I32); w_local_get(b, 7); w_i32_wrap_i64(b);
    w_else(b); w_global_get(b, rt.g_obj_proto);
    w_end(b);
    w_local_set(b, 5);
    w_local_get(b, 5); w_call(b, rt.fn_new_obj); w_local_set(b, 8);
    w_local_get(b, 0); w_local_get(b, 8); w_local_get(b, 2); w_local_get(b, 3); w_local_get(b, 4);
    w_call(b, rt.fn_call); w_local_set(b, 9);
    w_is_objlike_local(b, 9);
    w_if(b, WT_I64); w_local_get(b, 9);
    w_else(b); w_local_get(b, 8);
    w_end(b);
    wm_set_func_body(wm, rt.fn_new, 2, 3, 0, b[..]);
}

// rt_new_spread(ctor: i64, unused: i64, args_arr: i64, new_target: i64) -> i64
fn emit_rt_new_spread(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // params: 0=ctor, 1=unused, 2=args_arr, 3=new_target
    // locals i32: 4=arr_ptr, 5=argc, 6=sp, 7=bytes; local i64: 8=res
    w_local_get(b, 2); w_i32_wrap_i64(b); w_local_tee(b, 4); w_i32_load(b, 24); w_local_set(b, 5);
    w_global_get(b, rt.g_arg_sp); w_local_set(b, 6);
    w_local_get(b, 5); w_i32_const(b, 3); w_i32_shl(b); w_local_set(b, 7);
    w_local_get(b, 6); w_local_get(b, 4); w_i32_load(b, 32); w_local_get(b, 7); w_memory_copy(b);
    w_local_get(b, 6); w_local_get(b, 7); w_i32_add(b); w_global_set(b, rt.g_arg_sp);
    w_local_get(b, 0); w_local_get(b, 1); w_local_get(b, 6); w_local_get(b, 5); w_local_get(b, 3);
    w_call(b, rt.fn_new); w_local_set(b, 8);
    w_local_get(b, 6); w_global_set(b, rt.g_arg_sp);
    w_local_get(b, 8);
    wm_set_func_body(wm, rt.fn_new_spread, 4, 1, 0, b[..]);
}

// rt_class_init(ctor_val: i64, super_val: i64) -> i64 (ctor_val)
fn emit_rt_class_init(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    var b: u8[>..] = [];
    // params: 0=ctor, 1=super; locals i64: 2=cproto, 3=sproto
    w_is_objlike_local(b, 1);
    w_if(b, WT_VOID);
        // Set ctor.__proto__ = super
        w_local_get(b, 0); w_i32_wrap_i64(b); w_local_get(b, 1); w_i32_wrap_i64(b); w_i32_store(b, 4);
        // Set ctor.prototype.__proto__ = super.prototype
        w_local_get(b, 0); w_push_static_str_atom(b, wm, rt, m, ATOM_PROTOTYPE); w_call(b, rt.fn_prop_get); w_local_set(b, 2);
        w_local_get(b, 1); w_push_static_str_atom(b, wm, rt, m, ATOM_PROTOTYPE); w_call(b, rt.fn_prop_get); w_local_set(b, 3);
        w_is_objlike_local(b, 2); w_is_objlike_local(b, 3); w_i32_and(b);
        w_if(b, WT_VOID);
            w_local_get(b, 2); w_i32_wrap_i64(b); w_local_get(b, 3); w_i32_wrap_i64(b); w_i32_store(b, 4);
        w_end(b);
    w_end(b);
    w_local_get(b, 0);
    wm_set_func_body(wm, rt.fn_class_init, 0, 2, 0, b[..]);
}

// Globals: rt_global_get / rt_global_set / rt_global_decl / rt_global_typeof
fn emit_rt_globals(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    // rt_global_get(key_val: i64) -> i64
    {
        var b: u8[>..] = [];
        // param 0: key; local i32: 1=entry
        w_global_get(b, rt.g_global_obj); w_local_get(b, 0); w_call(b, rt.fn_prop_find_own); w_local_tee(b, 1);
        w_if(b, WT_VOID);
            w_local_get(b, 1); w_i64_load(b, 8); w_return(b);
        w_end(b);
        w_i32_const(b, 2); // ReferenceError
        w_push_static_str(b, wm, rt, m, "ReferenceError: identifier is not defined");
        w_call(b, rt.fn_throw_err);
        w_i64_const(b, JS_UNDEF);
        wm_set_func_body(wm, rt.fn_global_get, 1, 0, 0, b[..]);
    }
    // rt_global_set(key_val: i64, val: i64, strict: i32) -> void
    {
        var b: u8[>..] = [];
        // params: 0=key, 1=val, 2=strict; local i32: 3=entry
        w_global_get(b, rt.g_global_obj); w_local_get(b, 0); w_call(b, rt.fn_prop_find_own); w_local_tee(b, 3);
        w_if(b, WT_VOID);
            w_local_get(b, 3); w_local_get(b, 1); w_i64_store(b, 8);
            w_return(b);
        w_end(b);
        w_local_get(b, 2);
        w_if(b, WT_VOID);
            w_i32_const(b, 2);
            w_push_static_str(b, wm, rt, m, "Assignment to undeclared variable in strict mode");
            w_call(b, rt.fn_throw_err);
        w_end(b);
        w_global_get(b, rt.g_global_obj); w_local_get(b, 0); w_local_get(b, 1); w_i32_const(b, PDF_DEFAULT);
        w_call(b, rt.fn_prop_def_raw);
        wm_set_func_body(wm, rt.fn_global_set, 1, 0, 0, b[..]);
    }
    // rt_global_decl(key_val: i64) -> void (declares undefined if absent)
    {
        var b: u8[>..] = [];
        w_global_get(b, rt.g_global_obj); w_local_get(b, 0); w_call(b, rt.fn_prop_find_own); w_i32_eqz(b);
        w_if(b, WT_VOID);
            w_global_get(b, rt.g_global_obj); w_local_get(b, 0); w_i64_const(b, JS_UNDEF); w_i32_const(b, PDF_WRITABLE | PDF_ENUM);
            w_call(b, rt.fn_prop_def_raw);
        w_end(b);
        wm_set_func_body(wm, rt.fn_global_decl, 0, 0, 0, b[..]);
    }
    // rt_global_typeof(key_val: i64) -> i64
    {
        var b: u8[>..] = [];
        // param 0: key; local i32: 1=entry
        w_global_get(b, rt.g_global_obj); w_local_get(b, 0); w_call(b, rt.fn_prop_find_own); w_local_tee(b, 1);
        w_if(b, WT_I64);
            w_local_get(b, 1); w_i64_load(b, 8); w_call(b, rt.fn_typeof);
        w_else(b);
            w_push_static_str(b, wm, rt, m, "undefined");
        w_end(b);
        wm_set_func_body(wm, rt.fn_global_typeof, 1, 0, 0, b[..]);
    }
}

// ---------------------------------------------------------------------------
// BigInt helpers (signed 64-bit boxed BigInt)
// ---------------------------------------------------------------------------

fn emit_rt_bigint(wm: WasmModule&, rt: RtPlan&, m: Model&) {
    // rt_bigint_from_i64(n: i64) -> i64 (TAG_BIG)
    {
        var b: u8[>..] = [];
        // param 0: n; local i32: 1=ptr
        w_i32_const(b, 8); w_call(b, rt.fn_alloc); w_local_tee(b, 1);
        w_local_get(b, 0); w_i64_store(b, 0);
        w_local_get(b, 1); w_i64_extend_i32_u(b); w_i64_const(b, TAG_BIG); w_i64_or(b);
        wm_set_func_body(wm, rt.fn_bigint_from_i64, 1, 0, 0, b[..]);
    }
    // rt_bigint_from_str(str_ptr: i32) -> i64 (TAG_BIG)
    {
        var b: u8[>..] = [];
        // param 0: ptr; locals i32: 1=len, 2=i, 3=c, 4=neg, 5=base; local i64: 6=acc
        w_local_get(b, 0); w_i32_load(b, 0); w_local_set(b, 1);
        w_i32_const(b, 10); w_local_set(b, 5);
        w_local_get(b, 1); w_i32_const(b, 0); w_i32_gt_u(b);
        w_if(b, WT_VOID);
            w_local_get(b, 0); w_i32_load8_u(b, 8); w_i32_const(b, 45); w_i32_eq(b);
            w_if(b, WT_VOID); w_i32_const(b, 1); w_local_set(b, 4); w_i32_const(b, 1); w_local_set(b, 2); w_end(b);
        w_end(b);
        w_local_get(b, 2); w_i32_const(b, 2); w_i32_add(b); w_local_get(b, 1); w_i32_le_u(b);
        w_if(b, WT_VOID);
            w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 8); w_i32_const(b, 48); w_i32_eq(b);
            w_if(b, WT_VOID);
                w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 9); w_local_tee(b, 3);
                w_i32_const(b, 120); w_i32_eq(b); w_local_get(b, 3); w_i32_const(b, 88); w_i32_eq(b); w_i32_or(b);
                w_if(b, WT_VOID); w_i32_const(b, 16); w_local_set(b, 5); w_local_get(b, 2); w_i32_const(b, 2); w_i32_add(b); w_local_set(b, 2); w_end(b);
                w_local_get(b, 3); w_i32_const(b, 98); w_i32_eq(b); w_local_get(b, 3); w_i32_const(b, 66); w_i32_eq(b); w_i32_or(b);
                w_if(b, WT_VOID); w_i32_const(b, 2); w_local_set(b, 5); w_local_get(b, 2); w_i32_const(b, 2); w_i32_add(b); w_local_set(b, 2); w_end(b);
                w_local_get(b, 3); w_i32_const(b, 111); w_i32_eq(b); w_local_get(b, 3); w_i32_const(b, 79); w_i32_eq(b); w_i32_or(b);
                w_if(b, WT_VOID); w_i32_const(b, 8); w_local_set(b, 5); w_local_get(b, 2); w_i32_const(b, 2); w_i32_add(b); w_local_set(b, 2); w_end(b);
            w_end(b);
        w_end(b);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 2); w_local_get(b, 1); w_i32_ge_u(b); w_br_if(b, 1);
            w_local_get(b, 0); w_local_get(b, 2); w_i32_add(b); w_i32_load8_u(b, 8); w_local_tee(b, 3);
            w_i32_const(b, 48); w_i32_ge_u(b); w_local_get(b, 3); w_i32_const(b, 57); w_i32_le_u(b); w_i32_and(b);
            w_if(b, WT_I32); w_local_get(b, 3); w_i32_const(b, 48); w_i32_sub(b);
            w_else(b);
                w_local_get(b, 3); w_i32_const(b, 97); w_i32_ge_u(b);
                w_if(b, WT_I32); w_local_get(b, 3); w_i32_const(b, 87); w_i32_sub(b);
                w_else(b); w_local_get(b, 3); w_i32_const(b, 55); w_i32_sub(b);
                w_end(b);
            w_end(b);
            w_local_set(b, 3);
            w_local_get(b, 6); w_local_get(b, 5); w_i64_extend_i32_u(b); w_i64_mul(b);
            w_local_get(b, 3); w_i64_extend_i32_u(b); w_i64_add(b); w_local_set(b, 6);
            w_local_get(b, 2); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 2);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 4);
        w_if(b, WT_VOID); w_i64_const(b, 0); w_local_get(b, 6); w_i64_sub(b); w_local_set(b, 6); w_end(b);
        w_local_get(b, 6); w_call(b, rt.fn_bigint_from_i64);
        wm_set_func_body(wm, rt.fn_bigint_from_str, 5, 1, 0, b[..]);
    }
    // rt_bigint_to_str(big_val: i64) -> i64 (TAG_STR)
    {
        var b: u8[>..] = [];
        // param 0: big; locals i32: 1=pos, 2=neg; local i64: 3=v
        w_local_get(b, 0); w_i32_wrap_i64(b); w_i64_load(b, 0); w_local_tee(b, 3);
        w_i64_eqz(b);
        w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, "0"); w_return(b); w_end(b);
        w_local_get(b, 3); w_i64_const(b, 0); w_i64_lt_s(b);
        w_if(b, WT_VOID);
            w_i32_const(b, 1); w_local_set(b, 2);
            w_i64_const(b, 0); w_local_get(b, 3); w_i64_sub(b); w_local_set(b, 3);
        w_end(b);
        w_i32_const(b, MEM_NUM_BUF + 64); w_local_set(b, 1);
        w_block(b, WT_VOID);
        w_loop(b, WT_VOID);
            w_local_get(b, 3); w_i64_eqz(b); w_br_if(b, 1);
            w_local_get(b, 1); w_i32_const(b, 1); w_i32_sub(b); w_local_set(b, 1);
            w_local_get(b, 1);
            w_local_get(b, 3); w_i64_const(b, 10); w_i64_rem_u(b); w_i32_wrap_i64(b);
            w_i32_const(b, 48); w_i32_add(b); w_i32_store8(b, 0);
            w_local_get(b, 3); w_i64_const(b, 10); w_i64_div_u(b); w_local_set(b, 3);
            w_br(b, 0);
        w_end(b); w_end(b);
        w_local_get(b, 2);
        w_if(b, WT_VOID);
            w_local_get(b, 1); w_i32_const(b, 1); w_i32_sub(b); w_local_set(b, 1);
            w_local_get(b, 1); w_i32_const(b, 45); w_i32_store8(b, 0);
        w_end(b);
        w_local_get(b, 1); w_i32_const(b, MEM_NUM_BUF + 64); w_local_get(b, 1); w_i32_sub(b);
        w_call(b, rt.fn_str_alloc);
        wm_set_func_body(wm, rt.fn_bigint_to_str, 2, 1, 0, b[..]);
    }
}
