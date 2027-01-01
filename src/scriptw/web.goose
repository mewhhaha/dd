namespace sw;
import std;
import scriptw.model;
import scriptw.http;
import scriptw.wasm_enc;
import scriptw.rt_layout;
import scriptw.rt_core;
import scriptw.rt_utf8;
import scriptw.rt_builtins;

// Both Scriptw versions use the same builtin ABI. The compiler emits these
// methods into the worker, so JS objects never cross into the native host.
const WEB_HEADERS: i64 = 4096;
const WEB_APPEND: i64 = 4097;
const WEB_SET: i64 = 4098;
const WEB_GET: i64 = 4099;
const WEB_HAS: i64 = 4100;
const WEB_DELETE: i64 = 4101;
const WEB_REQUEST: i64 = 4102;
const WEB_RESPONSE: i64 = 4103;
const WEB_JSON_RESPONSE: i64 = 4104;
const WEB_WAIT: i64 = 4105;
const WEB_BYTES: i64 = 4106;
const WEB_RAW: i64 = 4107;
const WEB_DELAY: i64 = 4108;
const WEB_UUID: i64 = 4109;
const WEB_WRITE: i64 = 4110;
const WEB_CONTEXT: i64 = 4111;
const WEB_UTF8: i64 = 4112;
const WEB_HOST: i64 = 4113;
const WEB_ORIGIN: i64 = 4114;
const WEB_TREE: i64 = 4115;
const WEB_READY: i64 = 4116;
const WEB_STORAGE: i64 = 4117; // three method slots per binding

struct WebRealm {
    headers: i64 = -1,
    request: i64 = -1,
    response: i64 = -1,
    response_ctor: i64 = -1,
    headers_ctor: i64 = -1,
    env: i64 = -1,
    context: i64 = -1,
    pending: i64 = -1,
}

fn web_class(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&, name: const u8[:], id: i64) -> i64 {
    let proto = wm_add_global_i32(wm, true, 0);
    w_global_get(b, rt.g_obj_proto); w_call(b, rt.fn_new_obj);
    w_i32_wrap_i64(b); w_local_tee(b, 1); w_global_set(b, proto);
    w_def_ctor(b, wm, rt, m, 0, 2, name, id, 1, proto);
    return proto;
}

// Keep the realm's constructors even when the worker replaces a global.
fn web_ctor_ref(b: u8[>..]&, wm: WasmModule&) -> i64 {
    let ctor = wm_add_global_i64(wm, true, JS_UNDEF);
    w_local_get(b, 2); w_i64_extend_i32_u(b); w_i64_const(b, TAG_FN); w_i64_or(b); w_global_set(b, ctor);
    return ctor;
}

fn web_install(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&) {
    // The exported initializer is emitted after the static data layout closes.
    let _ = rt_static_str(wm, rt, m, "__dd_last_error");
    let _ = rt_static_str(wm, rt, m, "missing fetch handler");
    var web = WebRealm {};
    web.headers = web_class(b, wm, rt, m, "Headers", WEB_HEADERS);
    web.headers_ctor = web_ctor_ref(b, wm);
    w_def_builtin(b, wm, rt, m, 1, "append", WEB_APPEND, 2);
    w_def_builtin(b, wm, rt, m, 1, "set", WEB_SET, 2);
    w_def_builtin(b, wm, rt, m, 1, "get", WEB_GET, 1);
    w_def_builtin(b, wm, rt, m, 1, "has", WEB_HAS, 1);
    w_def_builtin(b, wm, rt, m, 1, "delete", WEB_DELETE, 1);
    for i in 2 {
        if i == 0 { web.request = web_class(b, wm, rt, m, "Request", WEB_REQUEST); }
        else {
            web.response = web_class(b, wm, rt, m, "Response", WEB_RESPONSE);
            web.response_ctor = web_ctor_ref(b, wm);
            w_def_builtin(b, wm, rt, m, 2, "json", WEB_JSON_RESPONSE, 1);
        }
    }
    w_def_builtin(b, wm, rt, m, 0, "__dd_bytes", WEB_BYTES, 2);
    w_def_builtin(b, wm, rt, m, 0, "__dd_utf8", WEB_UTF8, 3);
    w_def_builtin(b, wm, rt, m, 0, "__dd_raw", WEB_RAW, 3);
    w_def_builtin(b, wm, rt, m, 0, "__dd_write", WEB_WRITE, 3);

    w_def_builtin(b, wm, rt, m, 0, "__dd_origin", WEB_ORIGIN, 0);
    w_def_builtin(b, wm, rt, m, 0, "__dd_context", WEB_CONTEXT, 1);
    w_def_builtin(b, wm, rt, m, 0, "__dd_delay", WEB_DELAY, 1);
    w_def_builtin(b, wm, rt, m, 0, "__dd_host", WEB_HOST, 4);
    w_def_builtin(b, wm, rt, m, 0, "__dd_tree", WEB_TREE, 1);
    w_def_builtin(b, wm, rt, m, 0, "__dd_ready", WEB_READY, 0);
    let status: u8[1] = [WT_I32];
    let args: u8[2] = [WT_I64, WT_I32];
    rt.fn_dd_tree = wm_reserve_func(wm, wm_add_type(wm, args[..], status[..]));
    rt.g_dd_tree = wm_add_global_i32(wm, true, 0);
    w_global_get(b, rt.g_obj_proto); w_call(b, rt.fn_new_obj); w_i32_wrap_i64(b); w_local_set(b, 1);
    w_def_builtin(b, wm, rt, m, 1, "randomUUID", WEB_UUID, 0);
    w_local_get(b, 0); w_push_static_str(b, wm, rt, m, "crypto");
    w_local_get(b, 1); w_i64_extend_i32_u(b); w_i64_const(b, TAG_OBJ); w_i64_or(b);
    w_i32_const(b, PDF_DEFAULT); w_call(b, rt.fn_prop_def_raw);

    web.pending = wm_add_global_i64(wm, true, JS_UNDEF);
    web.context = wm_add_global_i64(wm, true, JS_UNDEF);
    web.env = wm_add_global_i64(wm, true, JS_UNDEF);
    rt.fn_web = wm_reserve_func(wm, rt.ty_builtin);
    emit_web_methods(wm, rt, m, web);
    emit_worker_fetch(wm, rt, m, web);
}

const TREE_DEPTH: i64 = 100;

// Push whether local v is a value that JSON keeps as it is.
fn tree_scalar(b: u8[>..]&, v: i64) {
    w_has_tag_local(b, v, TAG_STR);
    for value in [JS_NULL, JS_FALSE, JS_TRUE] { w_local_get(b, v); w_i64_const(b, value); w_i64_eq(b); w_i32_or(b); }
    // JSON has no infinities, NaN or negative zero.
    w_local_get(b, v); w_i64_const(b, 52); w_i64_shr_u(b); w_i64_const(b, 2047); w_i64_and(b); w_i64_const(b, 2047); w_i64_ne(b);
    w_local_get(b, v); w_i64_const(b, 1 << 63); w_i64_ne(b); w_i32_and(b); w_i32_or(b);
}

// fn_dd_tree(value, depth): whether JSON text can stand for a structured
// clone of the value. This is so for ordinary objects and dense arrays with
// plain data in them, if no object occurs twice. Objects seen so far have
// their mark word set and form a list. Nothing allocates here, so the
// collector does not see these marks.
fn emit_tree(wm: WasmModule&, rt: const RtPlan&) {
    var b: u8[>..] = [];
    // i32: 1 depth, 2 object, 3 values, 4 count, 5 bytes per value, 6 property flags. i64: 7 value
    tree_scalar(b, 0); w_if(b, WT_VOID); w_i32_const(b, 1); w_return(b); w_end(b);
    w_block(b, WT_VOID);
        w_local_get(b, 1); w_i32_eqz(b); w_br_if(b, 0);
        w_has_tag_local(b, 0, TAG_ARR); w_local_tee(b, 5);
        w_has_tag_local(b, 0, TAG_OBJ); w_i32_or(b); w_i32_eqz(b); w_br_if(b, 0);
        w_local_get(b, 0); w_i32_wrap_i64(b); w_local_tee(b, 2); w_i32_const(b, rt.heap_start); w_i32_lt_u(b); w_br_if(b, 0);
        w_local_get(b, 2); w_i32_const(b, 4); w_i32_sub(b); w_i32_load(b, 0); w_br_if(b, 0);
        w_local_get(b, 2); w_i32_const(b, 4); w_i32_sub(b); w_global_get(b, rt.g_dd_tree); w_i32_const(b, 1); w_i32_or(b); w_i32_store(b, 0);
        w_local_get(b, 2); w_global_set(b, rt.g_dd_tree);
        w_local_get(b, 5);
        w_if(b, WT_VOID);
            w_local_get(b, 2); w_i32_load(b, 0); w_i32_const(b, OK_ARR); w_i32_ne(b); w_br_if(b, 1);
            w_local_get(b, 2); w_i32_load(b, 4); w_global_get(b, rt.g_arr_proto); w_i32_ne(b); w_br_if(b, 1);
            w_local_get(b, 2); w_i32_load(b, 12); w_br_if(b, 1);
            w_local_get(b, 2); w_i32_load(b, 24); w_local_tee(b, 4); w_local_get(b, 2); w_i32_load(b, 36); w_i32_lt_u(b); w_br_if(b, 1);
            w_local_get(b, 2); w_i32_load(b, 32); w_local_set(b, 3);
            w_i32_const(b, 8); w_local_set(b, 5);
        w_else(b);
            w_local_get(b, 2); w_i32_load(b, 0); w_br_if(b, 1);
            w_local_get(b, 2); w_i32_load(b, 4); w_global_get(b, rt.g_obj_proto); w_i32_ne(b); w_br_if(b, 1);
            w_local_get(b, 2); w_i32_load(b, 12); w_local_set(b, 4);
            w_local_get(b, 2); w_i32_load(b, 20); w_i32_const(b, OF_RECORD); w_i32_and(b);
            w_if(b, WT_VOID);
                w_local_get(b, 2); w_i32_load(b, 24); w_local_set(b, 6);
                // Records have default properties. Their keys can be symbols.
                w_block(b, WT_VOID); w_loop(b, WT_VOID);
                    w_local_get(b, 5); w_local_get(b, 4); w_i32_ge_u(b); w_br_if(b, 1);
                    w_local_get(b, 6); w_i64_load(b, 8); w_local_set(b, 7);
                    w_has_tag_local(b, 7, TAG_STR); w_i32_eqz(b); w_br_if(b, 4);
                    big_step(b, 6, 8); big_step(b, 5, 1); w_br(b, 0);
                w_end(b); w_end(b);
                w_local_get(b, 2); w_i32_const(b, RECORD_VALUE_OFFSET); w_i32_add(b); w_local_set(b, 3);
                w_i32_const(b, 8); w_local_set(b, 5);
            w_else(b);
                w_local_get(b, 2); w_i32_load(b, 8); w_i32_const(b, 8); w_i32_add(b); w_local_set(b, 3);
                w_i32_const(b, PROP_ENTRY_SIZE); w_local_set(b, 5);
            w_end(b);
        w_end(b);
        w_loop(b, WT_VOID);
            w_local_get(b, 4); w_i32_eqz(b); w_if(b, WT_VOID); w_i32_const(b, 1); w_return(b); w_end(b);
            w_block(b, WT_VOID);
                w_local_get(b, 5); w_i32_const(b, PROP_ENTRY_SIZE); w_i32_eq(b);
                w_if(b, WT_VOID);
                    w_local_get(b, 3); w_i32_load(b, PROP_FLAGS - 8); w_local_tee(b, 6);
                    w_i32_const(b, PDF_DELETED); w_i32_and(b); w_br_if(b, 1);
                    w_local_get(b, 6); w_i32_const(b, ~(PDF_WRITABLE | PDF_CONFIG)); w_i32_and(b); w_i32_const(b, PDF_ENUM); w_i32_ne(b); w_br_if(b, 3);
                    w_local_get(b, 3); w_i32_const(b, 8); w_i32_sub(b); w_i64_load(b, 0); w_local_set(b, 7);
                    w_has_tag_local(b, 7, TAG_STR); w_i32_eqz(b); w_br_if(b, 3);
                w_end(b);
                w_local_get(b, 3); w_i64_load(b, 0); w_local_set(b, 7);
                tree_scalar(b, 7); w_br_if(b, 0);
                w_local_get(b, 7); w_local_get(b, 1); w_i32_const(b, 1); w_i32_sub(b); w_call(b, rt.fn_dd_tree);
                w_i32_eqz(b); w_br_if(b, 2);
            w_end(b);
            w_local_get(b, 3); w_local_get(b, 5); w_i32_add(b); w_local_set(b, 3);
            big_step(b, 4, -1); w_br(b, 0);
        w_end(b);
    w_end(b);
    w_i32_const(b, 0);
    wm_set_func_body(wm, rt.fn_dd_tree, 5, 1, 0, b[..]);
}

// Called inside dd_init's exception handler before publishing the worker.
fn web_check_handler(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&) {
    w_push_static_str(b, wm, rt, m, "__dd_handler"); w_call(b, rt.fn_global_get); w_local_set(b, 0);
    w_is_objlike_local(b, 0);
    w_if(b, WT_I32);
        web_get(b, wm, rt, m, 0, "fetch"); w_local_set(b, 0); w_has_tag_local(b, 0, TAG_FN);
    w_else(b); w_i32_const(b, 0); w_end(b);
    w_i32_eqz(b);
    w_if(b, WT_VOID); web_error(b, wm, rt, m, "missing fetch handler"); w_end(b);
}

fn web_dispatch(b: u8[>..]&, rt: const RtPlan&) {
    w_local_get(b, 0); w_i32_const(b, WEB_HEADERS); w_i32_ge_u(b);
    w_if(b, WT_VOID);
        for i in 5 { w_local_get(b, i); }
        w_call(b, rt.fn_web); w_return(b);
    w_end(b);
}

fn web_get(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&, obj: i64, key: const u8[:]) {
    w_local_get(b, obj); w_push_static_str(b, wm, rt, m, key); w_call(b, rt.fn_prop_get);
}

// Define an own data property on a freshly allocated object.
fn web_field(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&, obj: i64, key: const u8[:], val: i64) {
    w_local_get(b, obj); w_i32_wrap_i64(b); w_push_static_str(b, wm, rt, m, key);
    w_local_get(b, val); w_i32_const(b, PDF_DEFAULT); w_call(b, rt.fn_prop_def_raw);
}

fn web_error(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&, msg: const u8[:]) {
    w_i32_const(b, 1); w_push_static_str(b, wm, rt, m, msg); w_call(b, rt.fn_throw_err);
}

fn web_nullish(b: u8[>..]&, loc: i64) {
    w_local_get(b, loc); w_i64_const(b, JS_UNDEF); w_i64_eq(b);
    w_local_get(b, loc); w_i64_const(b, JS_NULL); w_i64_eq(b); w_i32_or(b);
}

// Call a builtin with zero to two arguments from JS value locals. Local 5
// holds the argument stack pointer until the nested call returns.
fn web_builtin(b: u8[>..]&, rt: const RtPlan&, id: i64, receiver: i64, a: i64, c: i64) {
    let argc = if a < 0 { 0 } else if c < 0 { 1 } else { 2 };
    w_global_get(b, rt.g_arg_sp); w_local_set(b, 5);
    if argc > 0 {
        w_local_get(b, 5); w_local_get(b, a); w_i64_store(b, 0);
        if argc > 1 { w_local_get(b, 5); w_local_get(b, c); w_i64_store(b, 8); }
        w_local_get(b, 5); w_i32_const(b, argc * 8); w_i32_add(b); w_global_set(b, rt.g_arg_sp);
    }
    w_i32_const(b, id);
    if receiver < 0 { w_i64_const(b, JS_UNDEF); } else { w_local_get(b, receiver); }
    w_local_get(b, 5); w_i32_const(b, argc); w_i64_const(b, JS_UNDEF);
    w_call(b, if id >= WEB_HEADERS { rt.fn_web } else { rt.fn_call_builtin });
    w_local_get(b, 5); w_global_set(b, rt.g_arg_sp);
}

fn web_pair(b: u8[>..]&, rt: const RtPlan&, pairs: i64, name: i64, value: i64) {
    w_local_get(b, pairs);
    w_i32_const(b, 2); w_call(b, rt.fn_new_arr);
    w_local_get(b, name); w_call(b, rt.fn_arr_push);
    w_local_get(b, value); w_call(b, rt.fn_arr_push);
    w_call(b, rt.fn_arr_push); w_drop(b);
}

fn web_array_len(b: u8[>..]&, loc: i64) {
    w_has_tag_local(b, loc, TAG_ARR); w_i32_eqz(b); w_if(b, WT_VOID); w_unreachable(b); w_end(b);
    w_local_get(b, loc); w_i32_wrap_i64(b); w_i32_load(b, 24);
}

fn web_index(b: u8[>..]&, rt: const RtPlan&, array: i64, index: i64) {
    w_local_get(b, array); w_local_get(b, index); w_f64_convert_i32_u(b); w_i64_reinterpret_f64(b);
    w_call(b, rt.fn_prop_get);
}

fn web_next(b: u8[>..]&, index: i64) {
    w_local_get(b, index); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, index);
    w_br(b, 0); w_end(b); w_end(b);
}

// Both Headers and the binary response writer use an ordered list of pairs.
// Use property access for caller-supplied entries, including getters.
fn emit_headers(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&, web: const WebRealm&) {
    // 12 = input, 13 = headers, 14 = pairs, 15 = keys, 16 = entry,
    // 17 = normalized name, 18 = value, 19 = retained pairs.
    w_bi_case(b, WEB_HEADERS);
        w_global_get(b, web.headers); w_call(b, rt.fn_new_obj); w_local_set(b, 13);
        w_i32_const(b, 4); w_call(b, rt.fn_new_arr); w_local_set(b, 14);
        web_field(b, wm, rt, m, 13, "pairs", 14);
        w_bi_arg(b, 0); w_local_tee(b, 12); w_call(b, rt.fn_to_bool);
        w_if(b, WT_VOID);
            w_local_get(b, 12); w_global_get(b, web.headers_ctor);
            w_call(b, rt.fn_instanceof); w_i64_const(b, JS_TRUE); w_i64_eq(b);
            w_if(b, WT_VOID);
                web_get(b, wm, rt, m, 12, "pairs"); w_local_set(b, 12);
            w_end(b);
            w_has_tag_local(b, 12, TAG_ARR); w_local_tee(b, 7);
            w_if(b, WT_I64); w_local_get(b, 12);
            w_else(b); web_builtin(b, rt, BI_OBJ_KEYS, -1, 12, -1); w_end(b);
            w_local_set(b, 15);
            w_block(b, WT_VOID); w_loop(b, WT_VOID);
                w_local_get(b, 6); web_array_len(b, 15); w_i32_ge_u(b); w_br_if(b, 1);
                web_index(b, rt, 15, 6); w_local_set(b, 16);
                w_local_get(b, 7); w_if(b, WT_VOID);
                    web_get(b, wm, rt, m, 16, "0"); w_local_set(b, 17);
                    web_get(b, wm, rt, m, 16, "1"); w_local_set(b, 18);
                w_else(b);
                    w_local_get(b, 16); w_local_set(b, 17);
                    w_local_get(b, 12); w_local_get(b, 16); w_call(b, rt.fn_prop_get); w_local_set(b, 18);
                w_end(b);
                web_builtin(b, rt, WEB_APPEND, 13, 17, 18); w_drop(b);
            web_next(b, 6);
        w_end(b);
        w_local_get(b, 13); w_return(b);
    w_end(b);

    // All remaining header methods share case folding and one lookup loop.
    w_local_get(b, 0); w_i32_const(b, WEB_DELETE); w_i32_le_u(b);
    w_if(b, WT_VOID);
        w_bi_arg(b, 0); w_call(b, rt.fn_to_str); w_local_set(b, 17);
        web_builtin(b, rt, BI_STR_TO_LOWER, 17, -1, -1); w_local_set(b, 17);
        web_get(b, wm, rt, m, 1, "pairs"); w_local_set(b, 14);
        w_has_tag_local(b, 14, TAG_ARR); w_i32_eqz(b);
        w_if(b, WT_VOID); web_error(b, wm, rt, m, "Invalid Headers receiver"); w_end(b);
        w_local_get(b, 0); w_i32_const(b, WEB_SET); w_i32_le_u(b);
        w_if(b, WT_VOID);
            w_bi_arg(b, 1); w_call(b, rt.fn_to_str); w_local_set(b, 18);
            // Validate before set removes the previous value.
            for field in 2 {
                w_local_get(b, 17 + field); w_i32_wrap_i64(b); w_local_tee(b, 8);
                w_i32_load(b, 0); w_local_set(b, 9);
                if field == 0 {
                    w_local_get(b, 9); w_i32_eqz(b);
                    w_if(b, WT_VOID); web_error(b, wm, rt, m, "Invalid header"); w_end(b);
                }
                w_local_get(b, 9); w_local_get(b, 8); w_i32_add(b); w_local_set(b, 9);
                w_block(b, WT_VOID); w_loop(b, WT_VOID);
                    w_local_get(b, 8); w_local_get(b, 9); w_i32_eq(b); w_br_if(b, 1);
                    w_local_get(b, 8); w_i32_load8_u(b, 8); w_local_tee(b, 10);
                    if field == 0 {
                        // RFC 9110 token characters, split into two 64-bit masks.
                        w_i32_const(b, 128); w_i32_ge_u(b);
                        w_local_get(b, 10); w_i32_const(b, 64); w_i32_lt_u(b);
                        w_if(b, WT_I64); w_i64_const(b, 0x3ff6cfa00000000);
                        w_else(b); w_i64_const(b, 0x57ffffffc7fffffe); w_end(b);
                        w_local_get(b, 10); w_i64_extend_i32_u(b); w_i64_shr_u(b);
                        w_i32_wrap_i64(b); w_i32_const(b, 1); w_i32_and(b); w_i32_eqz(b); w_i32_or(b);
                    } else {
                        w_i32_const(b, 32); w_i32_lt_u(b);
                        w_local_get(b, 10); w_i32_const(b, 9); w_i32_ne(b); w_i32_and(b);
                        w_local_get(b, 10); w_i32_const(b, 127); w_i32_eq(b); w_i32_or(b);
                    }
                    w_if(b, WT_VOID); web_error(b, wm, rt, m, "Invalid header"); w_end(b);
                web_next(b, 8);
            }
        w_end(b);
        w_local_get(b, 0); w_i32_const(b, WEB_APPEND); w_i32_ne(b);
        w_if(b, WT_VOID);
            w_local_get(b, 0); w_i32_const(b, WEB_SET); w_i32_eq(b);
            w_local_get(b, 0); w_i32_const(b, WEB_DELETE); w_i32_eq(b); w_i32_or(b); w_local_tee(b, 7);
            w_if(b, WT_VOID); w_i32_const(b, 4); w_call(b, rt.fn_new_arr); w_local_set(b, 19); w_end(b);
            w_block(b, WT_VOID); w_loop(b, WT_VOID);
                w_local_get(b, 6); web_array_len(b, 14); w_i32_ge_u(b); w_br_if(b, 1);
                web_index(b, rt, 14, 6); w_local_set(b, 16);
                web_get(b, wm, rt, m, 16, "0"); w_local_get(b, 17); w_call(b, rt.fn_seq);
                w_if(b, WT_VOID);
                    w_bi_case(b, WEB_HAS); w_i64_const(b, JS_TRUE); w_return(b); w_end(b);
                    w_bi_case(b, WEB_GET); web_get(b, wm, rt, m, 16, "1"); w_return(b); w_end(b);
                w_else(b);
                    w_local_get(b, 7); w_if(b, WT_VOID);
                        w_local_get(b, 19); w_local_get(b, 16); w_call(b, rt.fn_arr_push); w_drop(b);
                    w_end(b);
                w_end(b);
            web_next(b, 6);
            w_bi_case(b, WEB_GET); w_i64_const(b, JS_NULL); w_return(b); w_end(b);
            w_bi_case(b, WEB_HAS); w_i64_const(b, JS_FALSE); w_return(b); w_end(b);
            w_local_get(b, 1); w_push_static_str(b, wm, rt, m, "pairs");
            w_local_get(b, 19); w_local_tee(b, 14); w_i32_const(b, 1); w_call(b, rt.fn_prop_set); w_drop(b);
            w_bi_case(b, WEB_DELETE); w_i64_const(b, JS_UNDEF); w_return(b); w_end(b);
        w_end(b);
        web_pair(b, rt, 14, 17, 18);
        w_i64_const(b, JS_UNDEF); w_return(b);
    w_end(b);
}

// Invoke a prelude helper with one or two JS values.
fn web_helper(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&, name: const u8[:], sp: i64, arg: i64, extra: i64) {
    let count = if extra < 0 { 1 } else { 2 };
    w_global_get(b, rt.g_arg_sp); w_local_tee(b, sp); w_local_get(b, arg); w_i64_store(b, 0);
    if extra >= 0 { w_local_get(b, sp); w_local_get(b, extra); w_i64_store(b, 8); }
    w_local_get(b, sp); w_i32_const(b, count * 8); w_i32_add(b); w_global_set(b, rt.g_arg_sp);
    w_push_static_str(b, wm, rt, m, name); w_call(b, rt.fn_global_get);
    w_i64_const(b, JS_UNDEF); w_local_get(b, sp); w_i32_const(b, count); w_i64_const(b, JS_UNDEF);
    w_call(b, rt.fn_call);
    w_local_get(b, sp); w_global_set(b, rt.g_arg_sp);
}

fn emit_messages(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&, web: const WebRealm&) {
    // 12 = body or URL, 13 = init, 14 = headers, 15 = result, 16 = status.
    w_local_get(b, 0); w_i32_const(b, WEB_JSON_RESPONSE); w_i32_le_u(b);
    w_if(b, WT_VOID);
        w_bi_arg(b, 0); w_local_set(b, 12);
        w_bi_arg(b, 1); w_local_set(b, 13);
        web_nullish(b, 13); w_if(b, WT_I64); w_i64_const(b, JS_UNDEF);
        w_else(b); web_get(b, wm, rt, m, 13, "headers"); w_end(b); w_local_set(b, 14);
        web_builtin(b, rt, WEB_HEADERS, -1, 14, -1); w_local_set(b, 14);
        w_bi_case(b, WEB_REQUEST);
            w_global_get(b, web.request); w_call(b, rt.fn_new_obj); w_local_set(b, 15);
            w_local_get(b, 12); w_call(b, rt.fn_to_str); w_local_set(b, 12);
            web_field(b, wm, rt, m, 15, "url", 12);
            web_field(b, wm, rt, m, 15, "headers", 14);
            for i in 2 {
                let key = if i == 0 { "method" } else { "body" };
                w_i64_const(b, JS_UNDEF); w_local_set(b, 16);
                web_nullish(b, 13); w_i32_eqz(b); w_if(b, WT_VOID);
                    web_get(b, wm, rt, m, 13, key); w_local_set(b, 16);
                w_end(b);
                w_local_get(b, 16); w_call(b, rt.fn_to_bool); w_i32_eqz(b);
                w_if(b, WT_VOID);
                    w_push_static_str(b, wm, rt, m, if i == 0 { "GET" } else { "" }); w_local_set(b, 16);
                w_end(b);
                if i == 1 {
                    w_is_objlike_local(b, 16); w_if(b, WT_VOID);
                        web_helper(b, wm, rt, m, "__dd_body", 5, 16, 14); w_local_set(b, 16);
                    w_end(b);
                }
                web_field(b, wm, rt, m, 15, if i == 0 { key } else { "_body" }, 16);
            }
            w_local_get(b, 15); w_return(b);
        w_end(b);

        w_global_get(b, web.response); w_call(b, rt.fn_new_obj); w_local_set(b, 15);
        web_nullish(b, 13); w_i32_eqz(b);
        w_if(b, WT_VOID); web_get(b, wm, rt, m, 13, "status"); w_local_set(b, 16); w_end(b);
        w_local_get(b, 16); w_call(b, rt.fn_to_bool); w_i32_eqz(b);
        w_if(b, WT_VOID); w_f64_const(b, 200.0); w_i64_reinterpret_f64(b); w_local_set(b, 16); w_end(b);
        web_field(b, wm, rt, m, 15, "status", 16);
        web_field(b, wm, rt, m, 15, "headers", 14);
        w_i64_const(b, JS_TRUE); w_i64_const(b, JS_FALSE);
        w_local_get(b, 16); w_call(b, rt.fn_to_num); w_f64_const(b, 200.0); w_f64_ge(b);
        w_local_get(b, 16); w_call(b, rt.fn_to_num); w_f64_const(b, 300.0); w_f64_lt(b);
        w_i32_and(b); w_select(b); w_local_set(b, 17);
        web_field(b, wm, rt, m, 15, "ok", 17);
        w_i64_const(b, JS_UNDEF); w_local_set(b, 17);
        web_nullish(b, 13); w_i32_eqz(b);
        w_if(b, WT_VOID); web_get(b, wm, rt, m, 13, "statusText"); w_local_set(b, 17); w_end(b);
        web_nullish(b, 17); w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "");
        w_else(b); w_local_get(b, 17); w_call(b, rt.fn_to_str); w_end(b); w_local_set(b, 17);
        web_field(b, wm, rt, m, 15, "statusText", 17);

        w_bi_case(b, WEB_JSON_RESPONSE);
            web_builtin(b, rt, BI_JSON_STRINGIFY, -1, 12, -1); w_local_set(b, 12);
        w_end(b);
        w_is_objlike_local(b, 12);
        w_if(b, WT_VOID);
            web_helper(b, wm, rt, m, "__dd_body", 5, 12, 14); w_local_set(b, 12);
        w_else(b);
            web_nullish(b, 12); w_i32_eqz(b);
            w_local_get(b, 0); w_i32_const(b, WEB_JSON_RESPONSE); w_i32_eq(b); w_i32_or(b);
            w_if(b, WT_VOID);
                w_push_static_str(b, wm, rt, m, "content-type"); w_local_set(b, 17);
                web_get(b, wm, rt, m, 14, "pairs"); w_local_set(b, 18);
                web_array_len(b, 18); w_if(b, WT_I32);
                    web_builtin(b, rt, WEB_HAS, 14, 17, -1); w_i64_const(b, JS_FALSE); w_i64_eq(b);
                w_else(b); w_i32_const(b, 1); w_end(b);
                w_if(b, WT_VOID);
                    w_bi_case(b, WEB_JSON_RESPONSE); w_push_static_str(b, wm, rt, m, "application/json"); w_local_set(b, 19);
                    w_else(b); w_push_static_str(b, wm, rt, m, "text/plain;charset=UTF-8"); w_local_set(b, 19); w_end(b);
                    web_pair(b, rt, 18, 17, 19);
                w_end(b);
            w_end(b);
            web_nullish(b, 12); w_if(b, WT_I64); w_i64_const(b, JS_NULL);
            w_else(b); w_local_get(b, 12); w_call(b, rt.fn_to_str); w_end(b); w_local_set(b, 12);
        w_end(b);
        web_field(b, wm, rt, m, 15, "_body", 12);
        w_local_get(b, 15); w_return(b);
    w_end(b);
}

// Binding bytes live in the static data segment. Emit their address and
// size directly and unpack only the two dynamic JS arguments.
fn web_binding(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&, i: i64) {
    let atom = m.dd_bindings[i];
    w_i32_const(b, rt_static_str_atom(wm, rt, m, atom) + 8); w_local_set(b, 8);
    w_i32_const(b, model_atom_bytes(m, atom).len); w_local_set(b, 9);
}

fn web_suspend(b: u8[>..]&, rt: const RtPlan&) {
    w_local_get(b, 7);
    w_local_get(b, 8); w_local_get(b, 9);
    for i in 1..3 {
        w_local_get(b, 12 + i); w_i32_wrap_i64(b); w_local_tee(b, 8);
        w_i32_const(b, 8); w_i32_add(b);
        w_local_get(b, 8); w_i32_load(b, 0);
    }
    w_suspend(b, rt.tag_dd_bridge); w_local_set(b, 9);
}

fn web_reply(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&) {
    w_local_get(b, 9); w_if(b, WT_I64);
        // Fill the final Scriptw string directly, including its length.
        w_local_get(b, 9); w_i32_const(b, 8); w_i32_add(b);
        w_call(b, rt.fn_alloc); w_local_tee(b, 8);
        w_local_get(b, 9); w_i32_store(b, 0);
        w_local_get(b, 8); w_i32_const(b, 8); w_i32_add(b);
        w_local_get(b, 9); w_call(b, rt.imp_dd_bridge_read);
        w_local_get(b, 8); w_i64_extend_i32_u(b); w_i64_const(b, TAG_STR); w_i64_or(b);
    w_else(b); w_push_static_str(b, wm, rt, m, ""); w_end(b);
}

// Memory's public async method owns the promise. Keep its private calls
// synchronous inside the guest so no other JS job can enter the same
// invocation between snapshot and commit. SQLite still runs asynchronously.
fn emit_web_memory(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&) {
    for i in m.dd_bindings.len {
        if m.dd_kind[i] != 1 { continue; }
        w_bi_case(b, WEB_STORAGE + i * 3);
            web_binding(b, wm, rt, m, i);
            w_bi_arg(b, 0); w_call(b, rt.fn_to_str); w_local_set(b, 13);
            w_bi_arg(b, 1); w_call(b, rt.fn_to_str); w_local_set(b, 14);
            w_i32_const(b, 4); w_local_set(b, 7);
            web_suspend(b, rt);
            w_local_get(b, 9); w_i32_const(b, 0); w_i32_lt_s(b);
            w_if(b, WT_VOID); web_error(b, wm, rt, m, "Memory operation failed"); w_end(b);
            web_reply(b, wm, rt, m); w_return(b);
        w_end(b);
    }
}

fn emit_web_kv(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&) {
    w_local_get(b, 0); w_i32_const(b, WEB_STORAGE); w_i32_sub(b); w_local_tee(b, 6);
    w_i32_const(b, 3); w_i32_rem_u(b); w_i32_const(b, 1); w_i32_add(b); w_local_set(b, 7);
    w_local_get(b, 6); w_i32_const(b, 3); w_i32_div_u(b); w_local_set(b, 6);
    for i in m.dd_bindings.len {
        if m.dd_kind[i] != 0 { continue; }
        w_local_get(b, 6); w_i32_const(b, i); w_i32_eq(b);
        w_if(b, WT_VOID);
            web_binding(b, wm, rt, m, i);
        w_end(b);
    }
    w_bi_arg(b, 0); w_call(b, rt.fn_to_str); w_local_set(b, 13);
    w_local_get(b, 7); w_i32_const(b, 2); w_i32_eq(b);
    w_if(b, WT_I64); w_bi_arg(b, 1); w_call(b, rt.fn_to_str);
    w_else(b); w_push_static_str(b, wm, rt, m, ""); w_end(b); w_local_set(b, 14);
    web_suspend(b, rt);
    w_local_get(b, 7); w_i32_const(b, 1); w_i32_eq(b);
    w_if(b, WT_I64);
        w_local_get(b, 9); w_i32_const(b, 0); w_i32_lt_s(b);
        w_if(b, WT_I64); w_i64_const(b, JS_NULL);
        w_else(b);
            web_reply(b, wm, rt, m);
        w_end(b);
    w_else(b);
        w_local_get(b, 9); w_i32_const(b, -4); w_i32_ne(b);
        w_if(b, WT_VOID);
            w_i32_const(b, 0);
            w_local_get(b, 7); w_i32_const(b, 2); w_i32_eq(b);
            w_if(b, WT_I64); w_push_static_str(b, wm, rt, m, "KV put failed");
            w_else(b); w_push_static_str(b, wm, rt, m, "KV delete failed"); w_end(b);
            w_call(b, rt.fn_throw_err);
        w_end(b);
        w_i64_const(b, JS_UNDEF);
    w_end(b);
}

// Scriptw stores both HTTP fields and JS strings as length-prefixed UTF-8.
// Always check the internal ArrayBuffer brand and size before copying. The
// backing store and length share the same offsets in both compiler versions.
fn web_buffer(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&, loc: i64) {
    w_is_objlike_local(b, loc);
    w_if(b, WT_I32);
        w_local_get(b, loc); w_i32_wrap_i64(b); w_local_tee(b, 6);
        w_i32_load(b, 0); w_i32_const(b, OK_ABUF); w_i32_eq(b);
    w_else(b); w_i32_const(b, 0); w_end(b);
    w_i32_eqz(b); w_if(b, WT_VOID); web_error(b, wm, rt, m, "Expected ArrayBuffer"); w_end(b);
}

fn emit_web_bytes(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&) {
    w_bi_case(b, WEB_BYTES);
        w_bi_arg(b, 0); w_call(b, rt.fn_to_str); w_i32_wrap_i64(b); w_local_tee(b, 7);
        w_i32_load(b, 0); w_local_set(b, 8);
        w_local_get(b, 3); w_i32_const(b, 2); w_i32_ge_u(b);
        w_if(b, WT_VOID);
            w_bi_arg(b, 1); w_local_set(b, 12); web_buffer(b, wm, rt, m, 12);
            w_local_get(b, 6); w_i32_load(b, 24); w_local_get(b, 8); w_i32_ne(b);
            w_if(b, WT_VOID); web_error(b, wm, rt, m, "Invalid destination length"); w_end(b);
            w_local_get(b, 6); w_i32_load(b, 28);
            w_local_get(b, 7); w_i32_const(b, 8); w_i32_add(b);
            w_local_get(b, 8); w_memory_copy(b);
        w_end(b);
        w_local_get(b, 8); w_f64_convert_i32_u(b); w_call(b, rt.fn_box_f64); w_return(b);
    w_end(b);
    w_local_get(b, 0); w_i32_const(b, WEB_RAW); w_i32_eq(b);
    w_local_get(b, 0); w_i32_const(b, WEB_UTF8); w_i32_eq(b); w_i32_or(b);
    w_local_get(b, 0); w_i32_const(b, WEB_WRITE); w_i32_eq(b); w_i32_or(b);
    w_if(b, WT_VOID);
        w_bi_arg(b, 0); w_local_set(b, 12);
        w_bi_arg(b, 1); w_call(b, rt.fn_to_num); w_i32_trunc_sat_f64_u(b); w_local_set(b, 7);
        w_bi_arg(b, 2); w_call(b, rt.fn_to_num); w_i32_trunc_sat_f64_u(b); w_local_set(b, 8);
        web_buffer(b, wm, rt, m, 12);
        w_local_get(b, 6); w_i32_load(b, 24); w_local_tee(b, 9); w_local_get(b, 7); w_i32_lt_u(b);
        w_local_get(b, 9); w_local_get(b, 7); w_i32_sub(b); w_local_get(b, 8); w_i32_lt_u(b); w_i32_or(b);
        w_if(b, WT_VOID); web_error(b, wm, rt, m, "Invalid byte range"); w_end(b);
        w_local_get(b, 6); w_i32_load(b, 28); w_local_get(b, 7); w_i32_add(b);
        w_local_set(b, 6);
        // TextDecoder passes complete chunks. Validate UTF-8 in Wasm and
        // leave malformed sequences to the shared replacement/fatal policy.
        let step = emit_utf8_step(wm, rt);
        w_bi_case(b, WEB_UTF8);
            w_local_get(b, 6); w_local_set(b, 7);
            w_local_get(b, 8); w_local_set(b, 9);
            w_block(b, WT_VOID); w_loop(b, WT_VOID);
                w_local_get(b, 9); w_i32_eqz(b); w_br_if(b, 1);
                // Pass complete ASCII words without a call per byte.
                w_local_get(b, 9); w_i32_const(b, 8); w_i32_ge_u(b);
                w_if(b, WT_VOID);
                    w_local_get(b, 7); w_i64_load(b, 0); w_i64_const(b, -9187201950435737472); w_i64_and(b); w_i64_eqz(b);
                    w_if(b, WT_VOID); big_step(b, 7, 8); big_step(b, 9, -8); w_br(b, 2); w_end(b);
                w_end(b);
                w_local_get(b, 7); w_local_get(b, 9); w_call(b, step); w_local_tee(b, 10);
                w_i32_const(b, 0); w_i32_lt_s(b);
                w_if(b, WT_VOID); w_i64_const(b, JS_NULL); w_return(b); w_end(b);
                w_local_get(b, 7); w_local_get(b, 10); w_i32_add(b); w_local_set(b, 7);
                w_local_get(b, 9); w_local_get(b, 10); w_i32_sub(b); w_local_set(b, 9);
                w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, 6); w_local_get(b, 8); w_call(b, rt.fn_str_alloc); w_return(b);
        w_end(b);
        w_bi_case(b, WEB_RAW);
            w_local_get(b, 6); w_local_get(b, 8); w_call(b, rt.fn_str_alloc); w_return(b);
        w_end(b);
        // Suspend on the view itself. A temporary string per chunk would
        // consume guest memory and copy fuel proportional to the stream.
        w_i32_const(b, 7); w_local_get(b, 6); w_local_get(b, 8);
        for _ in 4 { w_i32_const(b, 0); }
        w_suspend(b, rt.tag_dd_bridge);
        w_if(b, WT_VOID); w_i64_const(b, JS_FALSE); w_return(b); w_end(b);
        w_i64_const(b, JS_TRUE); w_return(b);
    w_end(b);
}

fn emit_web_methods(wm: WasmModule&, rt: RtPlan&, m: Model&, web: const WebRealm&) {
    var b: u8[>..] = [];
    // 0..4 = builtin ID, receiver, argv, argc, newTarget.
    // 5..11 = i32 scratch, 12..19 = JS values.
    emit_headers(b, wm, rt, m, web);
    emit_messages(b, wm, rt, m, web);
    emit_web_bytes(b, wm, rt, m);
    w_bi_case(b, WEB_WAIT);
        w_local_get(b, 1); w_global_get(b, web.context); w_i64_ne(b);
        w_if(b, WT_VOID); web_error(b, wm, rt, m, "Invalid waitUntil context"); w_end(b);
        w_global_get(b, web.pending); w_bi_arg(b, 0); w_call(b, rt.fn_promise_resolve_val);
        w_call(b, rt.fn_arr_push); w_drop(b);
        w_i64_const(b, JS_UNDEF); w_return(b);
    w_end(b);

    w_bi_case(b, WEB_ORIGIN);
        // Private clock ID 2 returns this lane's wall-clock origin.
        w_i32_const(b, 2); w_i64_const(b, 1000000); w_i32_const(b, MEM_CLOCK_OUT);
        w_call(b, rt.imp_clock_time_get); w_drop(b);
        w_i32_const(b, MEM_CLOCK_OUT); w_i64_load(b, 0); w_i64_const(b, 1000000); w_i64_div_u(b);
        w_f64_convert_i64_u(b); w_call(b, rt.fn_box_f64); w_return(b);
    w_end(b);
    // The platform code removes and replaces some of the globals above. That
    // leaves the ECMAScript builtins alone, so shortcuts that depend on them
    // stay valid until the worker itself changes one.
    w_bi_case(b, WEB_READY);
        w_i32_const(b, 0); w_global_set(b, rt.g_intrinsic_dirty); w_i64_const(b, JS_UNDEF); w_return(b);
    w_end(b);
    w_bi_case(b, WEB_TREE);
        w_bi_arg(b, 0); w_i32_const(b, TREE_DEPTH); w_call(b, rt.fn_dd_tree); w_local_set(b, 7);
        // Take the marks off again.
        w_block(b, WT_VOID); w_loop(b, WT_VOID);
            w_global_get(b, rt.g_dd_tree); w_local_tee(b, 8); w_i32_eqz(b); w_br_if(b, 1);
            w_local_get(b, 8); w_i32_const(b, 4); w_i32_sub(b); w_local_tee(b, 8);
            w_i32_load(b, 0); w_i32_const(b, -2); w_i32_and(b); w_global_set(b, rt.g_dd_tree);
            w_local_get(b, 8); w_i32_const(b, 0); w_i32_store(b, 0); w_br(b, 0);
        w_end(b); w_end(b);
        w_i64_const(b, JS_TRUE); w_i64_const(b, JS_FALSE); w_local_get(b, 7); w_select(b); w_return(b);
    w_end(b);
    w_bi_case(b, WEB_CONTEXT);
        w_local_get(b, 3); w_if(b, WT_VOID);
            w_bi_arg(b, 0); w_global_set(b, rt.g_dd_context);
        w_end(b);
        w_global_get(b, rt.g_dd_context); w_return(b);
    w_end(b);
    // Only the web operations are exposed through this builtin. Keep the
    // scheduler's internal messages and the storage ABI out of its range.
    w_bi_case(b, WEB_HOST);
        w_bi_arg(b, 0); w_call(b, rt.fn_to_num); w_i32_trunc_sat_f64_u(b); w_local_set(b, 7);
        w_local_get(b, 7); w_i32_const(b, 9); w_i32_sub(b); w_i32_const(b, 9); w_i32_gt_u(b);
        w_if(b, WT_VOID); w_unreachable(b); w_end(b);
        for i in 3 {
            w_bi_arg(b, i+1); w_call(b, rt.fn_to_str); w_local_set(b, 12+i);
        }
        w_local_get(b, 12); w_i32_wrap_i64(b); w_local_tee(b, 8); w_i32_load(b, 0); w_local_set(b, 9);
        w_local_get(b, 8); w_i32_const(b, 8); w_i32_add(b); w_local_set(b, 8);
        web_suspend(b, rt);
        w_local_get(b, 9); w_i32_const(b, 0); w_i32_lt_s(b);
        w_if(b, WT_VOID); w_i64_const(b, JS_NULL); w_return(b); w_end(b);
        web_reply(b, wm, rt, m); w_return(b);
    w_end(b);
    w_bi_case(b, WEB_DELAY);
        w_i32_const(b, 0);
        w_bi_arg(b, 0); w_call(b, rt.fn_to_num); w_i32_trunc_sat_f64_u(b);
        for _ in 5 { w_i32_const(b, 0); }
        w_suspend(b, rt.tag_dd_bridge);
        w_if(b, WT_VOID); web_error(b, wm, rt, m, "Timer unavailable on this lane"); w_end(b);
        w_i64_const(b, JS_UNDEF); w_return(b);
    w_end(b);
    w_bi_case(b, WEB_UUID);
        w_i32_const(b, 5);
        for _ in 6 { w_i32_const(b, 0); }
        w_suspend(b, rt.tag_dd_bridge); w_local_set(b, 9);
        web_reply(b, wm, rt, m); w_return(b);
    w_end(b);
    emit_web_memory(b, wm, rt, m);

    // Async methods must reject on errors, including conversion and parse
    // errors thrown before a KV suspension or the caller's first await.
    w_global_get(b, rt.g_arg_sp); w_local_set(b, 11);
    w_block(b, WT_I64);
    w_try_table_catch(b, WT_VOID, rt.tag_js_exn, 0);
        if m.dd_bindings.len > 0 { emit_web_kv(b, wm, rt, m); } else { w_unreachable(b); }
        w_call(b, rt.fn_promise_resolve_val); w_return(b);
    w_end(b);
    w_unreachable(b); w_end(b);
    w_local_get(b, 11); w_global_set(b, rt.g_arg_sp);
    w_call(b, rt.fn_promise_reject_val);
    wm_set_func_body(wm, rt.fn_web, 7, 8, 0, b[..]);
}

// The host resumes storage operations. Once the job queue is empty, a
// promise with no producer left cannot settle in this request.
fn web_await(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&, loc: i64) {
    w_is_objlike_local(b, loc);
    w_if(b, WT_VOID);
        w_local_get(b, loc); w_i32_wrap_i64(b); w_i32_load(b, 0); w_i32_const(b, OK_PROMISE); w_i32_eq(b);
        w_if(b, WT_VOID);
            w_block(b, WT_VOID); w_loop(b, WT_VOID);
                w_local_get(b, loc); w_i32_wrap_i64(b); w_i32_load(b, 24); w_br_if(b, 1);
                w_push_static_str(b, wm, rt, m, "__dd_runTimer"); w_call(b, rt.fn_global_get);
                w_i64_const(b, JS_UNDEF); w_global_get(b, rt.g_arg_sp); w_i32_const(b, 0); w_i64_const(b, JS_UNDEF);
                w_call(b, rt.fn_call); w_i64_const(b, JS_TRUE); w_i64_ne(b);
                w_if(b, WT_VOID); web_error(b, wm, rt, m, "Scriptw fetch did not settle"); w_end(b);
                drain_jobs(b, rt);
                w_br(b, 0);
            w_end(b); w_end(b);
            w_local_get(b, loc); w_call(b, rt.fn_await); w_local_set(b, loc);
        w_end(b);
    w_end(b);
}

// Request methods are allocated at fetch time, outside the compiler's
// realm initializer. Local 9 holds the receiver and 8 the new method.
fn web_request_method(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&, name: const u8[:], id: i64, arity: i64) {
    w_i32_const(b, 0); w_i32_const(b, 0); w_i32_const(b, arity); w_i32_const(b, id);
    w_call(b, rt.fn_new_fn); w_local_tee(b, 8); w_i32_wrap_i64(b);
    w_i32_const(b, OF_NO_CTOR); w_i32_store(b, 20);
    w_local_get(b, 8); w_i32_wrap_i64(b); w_push_static_str_atom(b, wm, rt, m, ATOM_NAME);
    w_push_static_str(b, wm, rt, m, name); w_i32_const(b, PDF_CONFIG); w_call(b, rt.fn_prop_def_raw);
    w_local_get(b, 9); w_i32_wrap_i64(b); w_push_static_str(b, wm, rt, m, name);
    w_local_get(b, 8); w_i32_const(b, PDF_WRITABLE | PDF_CONFIG); w_call(b, rt.fn_prop_def_raw);
}

fn emit_worker_fetch(wm: WasmModule&, rt: RtPlan&, m: Model&, web: const WebRealm&) {
    var b: u8[>..] = [];
    var params: u8[2] = [WT_I32, WT_I32];
    var result: u8[1] = [WT_I64];
    let ty = wm_add_type(wm, params[..], result[..]);
    rt.fn_worker_fetch = wm_reserve_func(wm, ty);
    let response = emit_http_response(wm, rt, m);
    // Scriptw traces Wasm globals, not this frame's locals, between promise
    // jobs. Keep both live values reachable across every drain and timer.
    let request_root = wm_add_global_i64(wm, true, JS_UNDEF);
    let response_root = wm_add_global_i64(wm, true, JS_UNDEF);
    // 0..1 = input frame, 2 = length then sp, 3 = task index,
    // 4 = request, 5 = headers, 6 = handler, 7 = response, 8..9 = scratch.
    w_i64_const(b, JS_UNDEF); w_global_set(b, rt.g_dd_context);
    emit_http_request(b, wm, rt, m, web);
    w_local_get(b, 4); w_global_set(b, request_root);
    // Each invocation owns its context, task list and binding objects.
    w_i32_const(b, 2); w_call(b, rt.fn_new_arr); w_global_set(b, web.pending);
    w_global_get(b, rt.g_obj_proto); w_call(b, rt.fn_new_obj); w_local_tee(b, 9); w_global_set(b, web.context);
    web_request_method(b, wm, rt, m, "waitUntil", WEB_WAIT, 1);
    w_global_get(b, rt.g_obj_proto); w_call(b, rt.fn_new_obj); w_global_set(b, web.env);
    for i in m.dd_bindings.len {
        w_global_get(b, rt.g_obj_proto); w_call(b, rt.fn_new_obj); w_local_set(b, 9);
        let id = WEB_STORAGE + i * 3;
        if m.dd_kind[i] == 1 {
            web_request_method(b, wm, rt, m, "call", id, 2);
            web_helper(b, wm, rt, m, "__dd_makeMemory", 2, 9, -1); w_local_set(b, 9);
        } else if m.dd_kind[i] == 2 {
            w_push_static_str_atom(b, wm, rt, m, m.dd_bindings[i]); w_local_set(b, 8);
            web_helper(b, wm, rt, m, "__dd_service", 2, 8, -1); w_local_set(b, 9);
        } else {
            web_request_method(b, wm, rt, m, "get", id, 1);
            web_request_method(b, wm, rt, m, "put", id + 1, 2);
            web_request_method(b, wm, rt, m, "delete", id + 2, 1);
            w_push_static_str_atom(b, wm, rt, m, m.dd_bindings[i]); w_local_set(b, 8);
            web_helper(b, wm, rt, m, "__dd_kv", 2, 9, 8); w_local_set(b, 9);
        }
        w_global_get(b, web.env); w_i32_wrap_i64(b); w_push_static_str_atom(b, wm, rt, m, m.dd_bindings[i]);
        w_local_get(b, 9); w_i32_const(b, PDF_DEFAULT); w_call(b, rt.fn_prop_def_raw);
    }
    w_push_static_str(b, wm, rt, m, "__dd_handler"); w_call(b, rt.fn_global_get); w_local_set(b, 6);
    w_local_get(b, 3); w_if(b, WT_I64);
        w_push_static_str(b, wm, rt, m, "__dd_wake"); w_call(b, rt.fn_global_get);
    w_else(b); web_get(b, wm, rt, m, 6, "fetch"); w_end(b);
    w_global_get(b, rt.g_arg_sp); w_local_tee(b, 2); w_local_get(b, 4); w_i64_store(b, 0);
    w_local_get(b, 2); w_global_get(b, web.env); w_i64_store(b, 8);
    w_local_get(b, 2); w_global_get(b, web.context); w_i64_store(b, 16);
    w_local_get(b, 2); w_i32_const(b, 24); w_i32_add(b); w_global_set(b, rt.g_arg_sp);
    w_local_get(b, 6); w_local_get(b, 2); w_i32_const(b, 3); w_i64_const(b, JS_UNDEF);
    w_call(b, rt.fn_call); w_local_set(b, 7);
    // A plain Response needs no promise conversion. Otherwise let Scriptw
    // adopt the returned value and run any reactions queued by the handler.
    w_local_get(b, 7); w_global_get(b, web.response_ctor); w_call(b, rt.fn_instanceof);
    w_i64_const(b, JS_TRUE); w_i64_ne(b); w_local_tee(b, 3);
    w_if(b, WT_VOID);
        w_local_get(b, 7); w_call(b, rt.fn_promise_resolve_val); w_local_set(b, 7);
    w_end(b);
    w_local_get(b, 7); w_global_set(b, response_root);
    drain_jobs(b, rt);
    w_local_get(b, 3); w_if(b, WT_VOID);
        web_await(b, wm, rt, m, 7);
        w_local_get(b, 7); w_global_set(b, response_root);
        w_local_get(b, 7); w_global_get(b, web.response_ctor); w_call(b, rt.fn_instanceof);
        w_i64_const(b, JS_TRUE); w_i64_ne(b);
        w_if(b, WT_VOID); web_error(b, wm, rt, m, "fetch must return a Response"); w_end(b);
    w_end(b);
    w_i32_const(b, 0); w_local_set(b, 3);
    w_global_get(b, web.pending); w_local_set(b, 9);
    w_block(b, WT_VOID); w_loop(b, WT_VOID);
        w_local_get(b, 3); web_array_len(b, 9); w_i32_ge_u(b); w_br_if(b, 1);
        web_index(b, rt, 9, 3); w_local_set(b, 8);
        web_await(b, wm, rt, m, 8);
    web_next(b, 3);
    w_local_get(b, 2); w_global_set(b, rt.g_arg_sp);
    // HEAD needs the same representation length as GET for buffered
    // responses. It must never pull from a response stream.
    web_get(b, wm, rt, m, 7, "_body"); w_local_set(b, 8);
    web_nullish(b, 8); w_if(b, WT_VOID);
        w_push_static_str(b, wm, rt, m, ""); w_local_set(b, 8);
    w_end(b);
    w_has_tag_local(b, 8, TAG_STR);
    w_if(b, WT_VOID);
        w_local_get(b, 8); w_i32_wrap_i64(b); w_i32_load(b, 0); w_i32_eqz(b);
        w_if(b, WT_VOID);
            web_get(b, wm, rt, m, 4, "method"); w_push_static_str(b, wm, rt, m, "HEAD"); w_call(b, rt.fn_seq);
            w_if(b, WT_VOID);
                web_helper(b, wm, rt, m, "__dd_emptyHead", 2, 7, -1); w_drop(b);
            w_end(b);
        w_end(b);
    w_end(b);
    w_has_tag_local(b, 8, TAG_OBJ);
    w_if(b, WT_VOID);
        web_get(b, wm, rt, m, 4, "method"); w_push_static_str(b, wm, rt, m, "HEAD"); w_call(b, rt.fn_seq);
        w_if(b, WT_VOID); w_push_static_str(b, wm, rt, m, ""); w_local_set(b, 8); w_end(b);
    w_end(b);
    w_has_tag_local(b, 8, TAG_OBJ);
    w_if(b, WT_I64);
        w_local_get(b, 7); w_push_static_str(b, wm, rt, m, ""); w_call(b, response); w_local_set(b, 9);
        w_i32_const(b, 6); w_local_get(b, 9); w_i32_wrap_i64(b);
        w_local_get(b, 9); w_i64_const(b, 32); w_i64_shr_u(b); w_i32_wrap_i64(b);
        for _ in 4 { w_i32_const(b, 0); }
        w_suspend(b, rt.tag_dd_bridge);
        w_if(b, WT_VOID); web_error(b, wm, rt, m, "Streaming response unavailable"); w_end(b);
        // The stream now needs only the packed headers and its promise.
        w_local_get(b, 9); w_global_set(b, request_root);
        web_helper(b, wm, rt, m, "__dd_stream", 2, 8, 4); w_local_tee(b, 8); w_global_set(b, response_root);
        drain_jobs(b, rt);
        web_await(b, wm, rt, m, 8);
        w_local_get(b, 9);
    w_else(b);
        w_local_get(b, 7); w_local_get(b, 8); w_call(b, response);
    w_end(b);
    // Leave the packed response on the stack while dropping request roots.
    w_push_static_str(b, wm, rt, m, "__dd_clearTimers"); w_call(b, rt.fn_global_get);
    w_i64_const(b, JS_UNDEF); w_global_get(b, rt.g_arg_sp); w_i32_const(b, 0); w_i64_const(b, JS_UNDEF);
    w_call(b, rt.fn_call); w_drop(b);
    w_i64_const(b, JS_UNDEF); w_global_set(b, request_root);
    w_i64_const(b, JS_UNDEF); w_global_set(b, response_root);
    w_i64_const(b, JS_UNDEF); w_global_set(b, web.context);
    w_i64_const(b, JS_UNDEF); w_global_set(b, web.pending);
    w_i64_const(b, JS_UNDEF); w_global_set(b, web.env);
    wm_set_func_body(wm, rt.fn_worker_fetch, 2, 6, 0, b[..]);
}
