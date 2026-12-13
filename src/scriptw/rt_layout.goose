namespace sw;
// Shared NaN-boxed JSVal ABI, heap object layout, builtin IDs, and Wasm runtime index plan.
import std;
import scriptw.model;
import scriptw.ir;
import scriptw.wasm_enc;

// NaN-boxed 64-bit JSVal constants (IEEE 754 f64 when unsigned < TAG_PRIM).
const CANON_NAN: i64 = 9221120237041090560;     // 0x7FF8_0000_0000_0000
const TAG_MASK: i64 = -281474976710656;         // 0xFFFF_0000_0000_0000
const TAG_PRIM: i64 = -2251799813685248;        // 0xFFF8_0000_0000_0000
const JS_UNDEF: i64 = -2251799813685248;        // TAG_PRIM | 0
const JS_NULL: i64 = -2251799813685247;         // TAG_PRIM | 1
const JS_FALSE: i64 = -2251799813685246;        // TAG_PRIM | 2
const JS_TRUE: i64 = -2251799813685245;         // TAG_PRIM | 3
const JS_TDZ: i64 = -2251799813685244;          // TAG_PRIM | 4
const JS_HOLE: i64 = -2251799813685243;         // TAG_PRIM | 5
const TAG_STR: i64 = -1970324836974592;         // 0xFFF9_0000_0000_0000
const TAG_OBJ: i64 = -1688849860263936;         // 0xFFFA_0000_0000_0000
const TAG_ARR: i64 = -1407374883553280;         // 0xFFFB_0000_0000_0000
const TAG_FN: i64 = -1125899906842624;          // 0xFFFC_0000_0000_0000
const TAG_SYM: i64 = -844424930131968;          // 0xFFFD_0000_0000_0000
const TAG_BIG: i64 = -562949953421312;          // 0xFFFE_0000_0000_0000

// Object kinds stored at header offset 0.
const OK_ORD: i64 = 0;
const OK_ARR: i64 = 1;
const OK_FN: i64 = 2;
const OK_ERR: i64 = 3;
const OK_MAP: i64 = 4;
const OK_SET: i64 = 5;
const OK_REGEXP: i64 = 6;
const OK_DATE: i64 = 7;
const OK_PROMISE: i64 = 8;
const OK_ABUF: i64 = 9;
const OK_TARR: i64 = 10;
const OK_PRIM_WRAP: i64 = 11;
const OK_ARGS: i64 = 12;

// Object flags stored at header offset 20.
const OF_FROZEN: i64 = 1;
const OF_SEALED: i64 = 2;
const OF_NO_EXT: i64 = 4;
const OF_BOUND: i64 = 16;
const OF_NO_CTOR: i64 = 32;
const OF_ASYNC: i64 = 64;
const OF_AWAIT: i64 = 128;

// Property descriptor flags at entry offset 32 (40-byte entries).
const PROP_ENTRY_SIZE: i64 = 40;
const PDF_WRITABLE: i64 = 1;
const PDF_ENUM: i64 = 2;
const PDF_CONFIG: i64 = 4;
const PDF_ACCESSOR: i64 = 8;
const PDF_DELETED: i64 = 16;
const PDF_DEFAULT: i64 = 7; // writable | enumerable | configurable

// TypedArray element kinds (aux1).
const TAK_I8: i64 = 1;
const TAK_U8: i64 = 2;
const TAK_U8C: i64 = 3;
const TAK_I16: i64 = 4;
const TAK_U16: i64 = 5;
const TAK_I32: i64 = 6;
const TAK_U32: i64 = 7;
const TAK_F32: i64 = 8;
const TAK_F64: i64 = 9;

// Fixed linear memory scratch layout (0..1024).
const MEM_IOV_PTR: i64 = 0;         // iovec { ptr: i32, len: i32 }
const MEM_IOV_LEN: i64 = 4;
const MEM_NWRITTEN: i64 = 8;
const MEM_CLOCK_OUT: i64 = 16;      // u64 nanoseconds
const MEM_NUM_BUF: i64 = 64;        // 128-byte dtoa/formatting scratch
const MEM_TMP_BUF: i64 = 256;       // 256-byte general scratch
const MEM_DATA_START: i64 = 1024;   // start of static string data

// Well-known symbol IDs.
const SYM_ITERATOR: i64 = 1;
const SYM_TO_PRIMITIVE: i64 = 2;
const SYM_TO_STRING_TAG: i64 = 3;

// Builtin function IDs dispatched by rt_call_builtin.
const BI_PRINT: i64 = 1;
const BI_PARSE_INT: i64 = 2;
const BI_PARSE_FLOAT: i64 = 3;
const BI_IS_NAN: i64 = 4;
const BI_IS_FINITE: i64 = 5;
const BI_ENCODE_URI_COMP: i64 = 6;
const BI_DECODE_URI_COMP: i64 = 7;
const BI_UNSUPPORTED_EVAL: i64 = 8;
// Object
const BI_OBJ_CTOR: i64 = 10;
const BI_OBJ_KEYS: i64 = 11;
const BI_OBJ_VALUES: i64 = 12;
const BI_OBJ_ENTRIES: i64 = 13;
const BI_OBJ_ASSIGN: i64 = 14;
const BI_OBJ_CREATE: i64 = 15;
const BI_OBJ_DEFINE_PROP: i64 = 16;
const BI_OBJ_GET_OWN_DESC: i64 = 17;
const BI_OBJ_GET_OWN_NAMES: i64 = 18;
const BI_OBJ_GET_PROTO: i64 = 19;
const BI_OBJ_SET_PROTO: i64 = 20;
const BI_OBJ_HAS_OWN: i64 = 21;
const BI_OBJ_FREEZE: i64 = 22;
const BI_OBJ_IS: i64 = 23;
const BI_OBJ_FROM_ENTRIES: i64 = 24;
const BI_OBJ_PROTO_HAS_OWN: i64 = 25;
const BI_OBJ_PROTO_TO_STRING: i64 = 26;
const BI_OBJ_PROTO_VALUE_OF: i64 = 27;
// Array
const BI_ARR_CTOR: i64 = 30;
const BI_ARR_IS_ARRAY: i64 = 31;
const BI_ARR_FROM: i64 = 32;
const BI_ARR_OF: i64 = 33;
const BI_ARR_PUSH: i64 = 34;
const BI_ARR_POP: i64 = 35;
const BI_ARR_SHIFT: i64 = 36;
const BI_ARR_UNSHIFT: i64 = 37;
const BI_ARR_SLICE: i64 = 38;
const BI_ARR_SPLICE: i64 = 39;
const BI_ARR_CONCAT: i64 = 40;
const BI_ARR_JOIN: i64 = 41;
const BI_ARR_INDEX_OF: i64 = 42;
const BI_ARR_LAST_INDEX_OF: i64 = 43;
const BI_ARR_INCLUDES: i64 = 44;
const BI_ARR_REVERSE: i64 = 45;
const BI_ARR_SORT: i64 = 46;
const BI_ARR_FILL: i64 = 47;
const BI_ARR_MAP: i64 = 48;
const BI_ARR_FILTER: i64 = 49;
const BI_ARR_REDUCE: i64 = 50;
const BI_ARR_REDUCE_RIGHT: i64 = 51;
const BI_ARR_FOR_EACH: i64 = 52;
const BI_ARR_FIND: i64 = 53;
const BI_ARR_FIND_INDEX: i64 = 54;
const BI_ARR_SOME: i64 = 55;
const BI_ARR_EVERY: i64 = 56;
const BI_ARR_FLAT: i64 = 57;
const BI_ARR_FLAT_MAP: i64 = 58;
const BI_ARR_AT: i64 = 59;
const BI_ARR_TO_STRING: i64 = 60;
// String
const BI_STR_CTOR: i64 = 70;
const BI_STR_FROM_CHAR_CODE: i64 = 71;
const BI_STR_FROM_CODE_POINT: i64 = 72;
const BI_STR_CHAR_AT: i64 = 73;
const BI_STR_CHAR_CODE_AT: i64 = 74;
const BI_STR_SLICE: i64 = 75;
const BI_STR_SUBSTRING: i64 = 76;
const BI_STR_INDEX_OF: i64 = 77;
const BI_STR_LAST_INDEX_OF: i64 = 78;
const BI_STR_INCLUDES: i64 = 79;
const BI_STR_STARTS_WITH: i64 = 80;
const BI_STR_ENDS_WITH: i64 = 81;
const BI_STR_SPLIT: i64 = 82;
const BI_STR_TRIM: i64 = 83;
const BI_STR_TRIM_START: i64 = 84;
const BI_STR_TRIM_END: i64 = 85;
const BI_STR_TO_LOWER: i64 = 86;
const BI_STR_TO_UPPER: i64 = 87;
const BI_STR_REPEAT: i64 = 88;
const BI_STR_PAD_START: i64 = 89;
const BI_STR_PAD_END: i64 = 90;
const BI_STR_REPLACE: i64 = 91;
const BI_STR_REPLACE_ALL: i64 = 92;
const BI_STR_MATCH: i64 = 93;
const BI_STR_SEARCH: i64 = 94;
const BI_STR_AT: i64 = 95;
const BI_STR_CONCAT: i64 = 96;
// Number & Boolean & Function & Error
const BI_NUM_CTOR: i64 = 100;
const BI_NUM_IS_NAN: i64 = 101;
const BI_NUM_IS_FINITE: i64 = 102;
const BI_NUM_IS_INTEGER: i64 = 103;
const BI_NUM_IS_SAFE_INT: i64 = 104;
const BI_NUM_TO_STRING: i64 = 105;
const BI_NUM_TO_FIXED: i64 = 106;
const BI_BOOL_CTOR: i64 = 108;
const BI_FN_CALL: i64 = 110;
const BI_FN_APPLY: i64 = 111;
const BI_FN_BIND: i64 = 112;
const BI_FN_TO_STRING: i64 = 113;
const BI_ERR_CTOR: i64 = 115;
const BI_TYPE_ERR_CTOR: i64 = 116;
const BI_REF_ERR_CTOR: i64 = 117;
const BI_RANGE_ERR_CTOR: i64 = 118;
const BI_SYNTAX_ERR_CTOR: i64 = 119;
const BI_URI_ERR_CTOR: i64 = 120;
const BI_EVAL_ERR_CTOR: i64 = 121;
const BI_ERR_TO_STRING: i64 = 122;
// Math
const BI_MATH_ABS: i64 = 130;
const BI_MATH_FLOOR: i64 = 131;
const BI_MATH_CEIL: i64 = 132;
const BI_MATH_ROUND: i64 = 133;
const BI_MATH_TRUNC: i64 = 134;
const BI_MATH_SQRT: i64 = 135;
const BI_MATH_POW: i64 = 136;
const BI_MATH_MIN: i64 = 137;
const BI_MATH_MAX: i64 = 138;
const BI_MATH_SIGN: i64 = 139;
const BI_MATH_CLZ32: i64 = 140;
const BI_MATH_IMUL: i64 = 141;
const BI_MATH_FROUND: i64 = 142;
const BI_MATH_SIN: i64 = 143;
const BI_MATH_COS: i64 = 144;
const BI_MATH_TAN: i64 = 145;
const BI_MATH_EXP: i64 = 146;
const BI_MATH_LOG: i64 = 147;
const BI_MATH_LOG2: i64 = 148;
const BI_MATH_LOG10: i64 = 149;
const BI_MATH_ATAN: i64 = 150;
const BI_MATH_ATAN2: i64 = 151;
const BI_MATH_ASIN: i64 = 152;
const BI_MATH_ACOS: i64 = 153;
const BI_MATH_CBRT: i64 = 154;
const BI_MATH_HYPOT: i64 = 155;
const BI_MATH_RANDOM: i64 = 156;
// JSON, Map, Set, Symbol, BigInt, RegExp, Promise, Date, TypedArray
const BI_JSON_STRINGIFY: i64 = 160;
const BI_JSON_PARSE: i64 = 161;
const BI_MAP_CTOR: i64 = 165;
const BI_MAP_GET: i64 = 166;
const BI_MAP_SET: i64 = 167;
const BI_MAP_HAS: i64 = 168;
const BI_MAP_DELETE: i64 = 169;
const BI_MAP_CLEAR: i64 = 170;
const BI_MAP_FOR_EACH: i64 = 171;
const BI_MAP_ENTRIES: i64 = 172;
const BI_MAP_KEYS: i64 = 173;
const BI_MAP_VALUES: i64 = 174;
const BI_SET_CTOR: i64 = 175;
const BI_SET_ADD: i64 = 176;
const BI_SET_HAS: i64 = 177;
const BI_SET_DELETE: i64 = 178;
const BI_SET_CLEAR: i64 = 179;
const BI_SET_FOR_EACH: i64 = 180;
const BI_SET_VALUES: i64 = 181;
const BI_SYM_CTOR: i64 = 185;
const BI_SYM_FOR: i64 = 186;
const BI_BIGINT_CTOR: i64 = 188;
const BI_REGEX_CTOR: i64 = 190;
const BI_REGEX_TEST: i64 = 191;
const BI_REGEX_EXEC: i64 = 192;
const BI_PROMISE_CTOR: i64 = 195;
const BI_PROMISE_RESOLVE: i64 = 196;
const BI_PROMISE_REJECT: i64 = 197;
const BI_PROMISE_THEN: i64 = 198;
const BI_PROMISE_CATCH: i64 = 199;
const BI_PROMISE_FINALLY: i64 = 200;
const BI_PROMISE_ALL: i64 = 201;
const BI_PROMISE_RACE: i64 = 202;
const BI_PROMISE_ALL_SETTLED: i64 = 203;
const BI_DATE_CTOR: i64 = 205;
const BI_DATE_NOW: i64 = 206;
const BI_DATE_GET_TIME: i64 = 207;
const BI_PERF_NOW: i64 = 208;
const BI_ABUF_CTOR: i64 = 210;
const BI_TARR_CTOR_BASE: i64 = 211; // 211..219 = I8..F64
const BI_TARR_SLICE: i64 = 221;
const BI_TARR_FILL: i64 = 222;
const BI_TARR_SET: i64 = 223;
const BI_PROMISE_RESOLVE_CB: i64 = 225;
const BI_PROMISE_REJECT_CB: i64 = 226;
const BI_TARR_SUBARRAY: i64 = 227;
const BI_ABUF_IS_VIEW: i64 = 228;
const BI_ABUF_SLICE: i64 = 229;
const BI_DD_BRIDGE: i64 = 230;
const BI_PROMISE_DRAIN: i64 = 231;

root struct RtPlan {
    // Imports.
    imp_fd_write: i64 = -1,
    imp_proc_exit: i64 = -1,
    imp_clock_time_get: i64 = -1,
    imp_dd_bridge_read: i64 = -1,
    dd_mode: bool = false,

    // Types.
    ty_void_void: i64 = -1,
    ty_js_fn: i64 = -1,       // (i32, i64, i32, i32, i64) -> i64
    ty_exn_tag: i64 = -1,     // (i64) -> ()
    ty_i32_i32: i64 = -1,
    ty_i32_i32_void: i64 = -1,
    ty_i64_i64: i64 = -1,
    ty_i64_i32: i64 = -1,
    ty_i64_f64: i64 = -1,
    ty_f64_i64: i64 = -1,
    ty_f64_f64: i64 = -1,
    ty_f64_f64_f64: i64 = -1,
    ty_i64_i64_i64: i64 = -1,
    ty_i64_i64_i32: i64 = -1,
    ty_i32_i32_i32: i64 = -1,
    ty_i32_i64_i32: i64 = -1,
    ty_i32_i64_i64: i64 = -1,
    ty_i32_i64_i64_i32_i64: i64 = -1,
    ty_i64_i64_i64_i32_i64: i64 = -1,
    ty_call: i64 = -1,        // (i64, i64, i32, i32, i64) -> i64
    ty_builtin: i64 = -1,     // (i32, i64, i32, i32, i64) -> i64
    ty_new_fn: i64 = -1,      // (i32, i32, i32, i32) -> i64
    ty_str_slice: i64 = -1,   // (i32, i32, i32) -> i64
    ty_i32_i32_i32_i32: i64 = -1,
    ty_i32_i64_i64_i64_i32_void: i64 = -1,

    // Tag & Stack-Switching types.
    tag_js_exn: i64 = -1,
    tag_await: i64 = -1,
    tag_dd_bridge: i64 = -1,
    ty_async_fn: i64 = -1,
    ct_async: i64 = -1,
    ty_resume_fn: i64 = -1,
    ct_resume: i64 = -1,
    ty_on_suspend_blk: i64 = -1,

    // Globals.
    g_heap_ptr: i64 = -1,
    g_arg_sp: i64 = -1,
    g_global_obj: i64 = -1,
    g_obj_proto: i64 = -1,
    g_arr_proto: i64 = -1,
    g_fn_proto: i64 = -1,
    g_str_proto: i64 = -1,
    g_num_proto: i64 = -1,
    g_bool_proto: i64 = -1,
    g_err_proto: i64 = -1,
    g_type_err_proto: i64 = -1,
    g_ref_err_proto: i64 = -1,
    g_range_err_proto: i64 = -1,
    g_syntax_err_proto: i64 = -1,
    g_uri_err_proto: i64 = -1,
    g_eval_err_proto: i64 = -1,
    g_map_proto: i64 = -1,
    g_set_proto: i64 = -1,
    g_regex_proto: i64 = -1,
    g_promise_proto: i64 = -1,
    g_date_proto: i64 = -1,
    g_abuf_proto: i64 = -1,
    g_tarr_proto: i64 = -1,
    g_next_sym_id: i64 = -1,
    g_rng_state: i64 = -1,
    g_microtasks: i64 = -1,   // pointer to Array of pending promise microtask closures

    // Core runtime function indices.
    fn_start: i64 = -1,
    fn_alloc: i64 = -1,
    fn_write_bytes: i64 = -1,
    fn_write_stderr: i64 = -1,
    fn_box_f64: i64 = -1,
    fn_to_bool: i64 = -1,
    fn_to_prim: i64 = -1,
    fn_to_num: i64 = -1,
    fn_to_str: i64 = -1,
    fn_num_to_str: i64 = -1,
    fn_str_to_num: i64 = -1,
    fn_print_val: i64 = -1,
    fn_typeof: i64 = -1,
    fn_add: i64 = -1,
    fn_sub: i64 = -1,
    fn_mul: i64 = -1,
    fn_div: i64 = -1,
    fn_mod: i64 = -1,
    fn_exp: i64 = -1,
    fn_pow_f64: i64 = -1,
    fn_fmod_f64: i64 = -1,
    fn_sin_f64: i64 = -1,
    fn_cos_f64: i64 = -1,
    fn_exp_f64: i64 = -1,
    fn_log_f64: i64 = -1,
    fn_atan_f64: i64 = -1,
    fn_shl: i64 = -1,
    fn_sar: i64 = -1,
    fn_shr: i64 = -1,
    fn_band: i64 = -1,
    fn_bor: i64 = -1,
    fn_bxor: i64 = -1,
    fn_eq: i64 = -1,
    fn_seq: i64 = -1,
    fn_lt: i64 = -1,
    fn_le: i64 = -1,
    fn_gt: i64 = -1,
    fn_ge: i64 = -1,
    fn_in: i64 = -1,
    fn_instanceof: i64 = -1,
    fn_throw_err: i64 = -1,
    fn_throw_unsupported_eval: i64 = -1,
    fn_check_tdz: i64 = -1,

    // String helpers.
    fn_str_alloc: i64 = -1,
    fn_str_concat: i64 = -1,
    fn_str_eq: i64 = -1,
    fn_str_cmp: i64 = -1,
    fn_str_slice: i64 = -1,
    fn_str_index_of: i64 = -1,

    // Object, Array, Function, Class, Iteration helpers.
    fn_new_obj: i64 = -1,
    fn_new_arr: i64 = -1,
    fn_arr_push: i64 = -1,
    fn_arr_get: i64 = -1,
    fn_arr_set: i64 = -1,
    fn_arr_spread: i64 = -1,
    fn_arr_slice: i64 = -1,
    fn_prop_find_own: i64 = -1,
    fn_prop_def_raw: i64 = -1,
    fn_prop_get: i64 = -1,
    fn_prop_set: i64 = -1,
    fn_prop_del: i64 = -1,
    fn_obj_spread: i64 = -1,
    fn_obj_rest: i64 = -1,
    fn_keys_arr: i64 = -1,
    fn_iter_to_arr: i64 = -1,
    fn_new_fn: i64 = -1,
    fn_call: i64 = -1,
    fn_call_spread: i64 = -1,
    fn_new: i64 = -1,
    fn_new_spread: i64 = -1,
    fn_class_init: i64 = -1,
    fn_super_call: i64 = -1,
    fn_global_get: i64 = -1,
    fn_global_set: i64 = -1,
    fn_global_decl: i64 = -1,
    fn_global_typeof: i64 = -1,

    // BigInt, JSON, RegExp, Promise, Realm, Builtins.
    fn_bigint_from_str: i64 = -1,
    fn_bigint_from_i64: i64 = -1,
    fn_bigint_to_str: i64 = -1,
    fn_json_stringify: i64 = -1,
    fn_json_parse: i64 = -1,
    fn_regex_new: i64 = -1,
    fn_regex_exec: i64 = -1,
    fn_promise_new: i64 = -1,
    fn_promise_resolve_val: i64 = -1,
    fn_promise_reject_val: i64 = -1,
    fn_promise_settle: i64 = -1,
    fn_promise_then: i64 = -1,
    fn_promise_drain: i64 = -1,
    fn_async_trampoline: i64 = -1,
    fn_async_attach: i64 = -1,
    fn_async_start: i64 = -1,
    fn_async_resume: i64 = -1,
    fn_await: i64 = -1,
    fn_dd_init: i64 = -1,
    fn_http_request: i64 = -1,
    fn_http_response: i64 = -1,
    fn_dd_fetch: i64 = -1,
    fn_dd_result: i64 = -1,
    fn_init_realm: i64 = -1,
    fn_call_builtin: i64 = -1,

    // Compiled JS function Wasm indices & table slots (indexed by IrFunc ID).
    js_wasm_funcs: i64[>..] = [],
    js_table_slots: i64[>..] = [],

    // Static string memory layout (pointer to string header in linear memory, by atom ID).
    atom_ptr: i64[>..] = [],
    // Static raw print-line memory layout: offset & byte length (for direct WASI print fast path).
    print_lit_ptr: i64[>..] = [],
    print_lit_len: i64[>..] = [],
    data_end: i64 = MEM_DATA_START,
    arg_stack_base: i64 = 0,
    heap_start: i64 = 0,
}

fn rt_align8(n: i64) -> i64 { return (n + 7) & (-8); }
fn rt_align16(n: i64) -> i64 { return (n + 15) & (-16); }

// Allocate a static JS string object `[len: i32, hash: i32, bytes...]` in linear memory data section.
fn rt_static_str(wm: WasmModule&, rt: RtPlan&, m: Model&, s: const u8[:]) -> i64 {
    let atom = model_intern(m, s);
    return rt_static_str_atom(wm, rt, m, atom);
}

fn rt_static_str_atom(wm: WasmModule&, rt: RtPlan&, m: const Model&, atom: i64) -> i64 {
    if rt.atom_ptr.len < m.atoms.len {
        rt.atom_ptr.resize(m.atoms.len, 0);
    }
    if atom < 0 || atom >= m.atoms.len { return 0; }
    if rt.atom_ptr[atom] != 0 { return rt.atom_ptr[atom]; }
    let bytes = model_atom_bytes(m, atom);
    let ptr = rt_align8(rt.data_end);
    var seg: u8[>..] = [];
    let len32: u32 = bytes.len as! u32;
    let h32: u32 = (fnv1a_bytes(bytes) as! u32);
    seg.push((len32 & 255) as! u8);
    seg.push(((len32 >> 8) & 255) as! u8);
    seg.push(((len32 >> 16) & 255) as! u8);
    seg.push(((len32 >> 24) & 255) as! u8);
    seg.push((h32 & 255) as! u8);
    seg.push(((h32 >> 8) & 255) as! u8);
    seg.push(((h32 >> 16) & 255) as! u8);
    seg.push(((h32 >> 24) & 255) as! u8);
    seg.append(bytes);
    wm_add_data(wm, ptr, seg[..]);
    rt.atom_ptr[atom] = ptr;
    rt.data_end = rt_align8(ptr + seg.len);
    return ptr;
}

// Allocate raw `text + "\n"` in linear memory for zero-overhead WASI print fast path!
fn rt_static_print_line(wm: WasmModule&, rt: RtPlan&, m: const Model&, atom: i64) -> i64, i64 {
    if rt.print_lit_ptr.len < m.atoms.len {
        rt.print_lit_ptr.resize(m.atoms.len, 0);
        rt.print_lit_len.resize(m.atoms.len, 0);
    }
    if rt.print_lit_ptr[atom] != 0 {
        return rt.print_lit_ptr[atom], rt.print_lit_len[atom];
    }
    let bytes = model_atom_bytes(m, atom);
    let ptr = rt_align8(rt.data_end);
    var seg: u8[>..] = [];
    seg.append(bytes);
    seg.push('\n');
    wm_add_data(wm, ptr, seg[..]);
    rt.print_lit_ptr[atom] = ptr;
    rt.print_lit_len[atom] = seg.len;
    rt.data_end = rt_align8(ptr + seg.len);
    return ptr, seg.len;
}

// Emit inline Wasm code to push a tagged static string JSVal for `s`.
fn w_push_static_str(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: Model&, s: const u8[:]) {
    let ptr = rt_static_str(wm, rt, m, s);
    w_i64_const(b, TAG_STR | ptr);
}

fn w_push_static_str_atom(b: u8[>..]&, wm: WasmModule&, rt: RtPlan&, m: const Model&, atom: i64) {
    let ptr = rt_static_str_atom(wm, rt, m, atom);
    w_i64_const(b, TAG_STR | ptr);
}
