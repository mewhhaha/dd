namespace sw;
// Shared compiler model: interned strings (atoms), source diagnostics, and options.
import std;

const SCRIPTW_VERSION: const u8[:] = "0.2.0-goose";

const DIAG_SYNTAX: i64 = 1;
const DIAG_EARLY: i64 = 2;
const DIAG_UNSUPPORTED: i64 = 3;
const DIAG_INTERNAL: i64 = 4;

struct AtomInfo {
    start: i64 = 0,
    len: i64 = 0,
    hash: u64 = 0,
}

struct Diagnostic {
    kind: i64 = 0,
    pos: i64 = 0,
    line: i64 = 1,
    col: i64 = 1,
    msg_start: i64 = 0,
    msg_len: i64 = 0,
}

struct CompileOptions {
    is_module: bool = false,
    check_only: bool = false,
    dump_ir: bool = false,
    compact: bool = false,
}

// Well-known pre-interned atom IDs (initialized in model_init in exact order).
const ATOM_EMPTY: i64 = 0;
const ATOM_EVAL: i64 = 1;
const ATOM_ARGUMENTS: i64 = 2;
const ATOM_UNDEFINED: i64 = 3;
const ATOM_NAN: i64 = 4;
const ATOM_INFINITY: i64 = 5;
const ATOM_LENGTH: i64 = 6;
const ATOM_PROTOTYPE: i64 = 7;
const ATOM_CONSTRUCTOR: i64 = 8;
const ATOM_PROTO: i64 = 9;
const ATOM_TO_STRING: i64 = 10;
const ATOM_VALUE_OF: i64 = 11;
const ATOM_PRINT: i64 = 12;
const ATOM_CONSOLE: i64 = 13;
const ATOM_LOG: i64 = 14;
const ATOM_ERROR: i64 = 15;
const ATOM_WARN: i64 = 16;
const ATOM_MATH: i64 = 17;
const ATOM_OBJECT: i64 = 18;
const ATOM_ARRAY: i64 = 19;
const ATOM_STRING: i64 = 20;
const ATOM_NUMBER: i64 = 21;
const ATOM_BOOLEAN: i64 = 22;
const ATOM_FUNCTION: i64 = 23;
const ATOM_TYPE_ERROR: i64 = 24;
const ATOM_REF_ERROR: i64 = 25;
const ATOM_RANGE_ERROR: i64 = 26;
const ATOM_SYNTAX_ERROR: i64 = 27;
const ATOM_URI_ERROR: i64 = 28;
const ATOM_EVAL_ERROR: i64 = 29;
const ATOM_JSON: i64 = 30;
const ATOM_MAP: i64 = 31;
const ATOM_SET: i64 = 32;
const ATOM_REGEXP: i64 = 33;
const ATOM_SYMBOL: i64 = 34;
const ATOM_BIGINT: i64 = 35;
const ATOM_PROMISE: i64 = 36;
const ATOM_DATE: i64 = 37;
const ATOM_GLOBAL_THIS: i64 = 38;
const ATOM_PARSE_INT: i64 = 39;
const ATOM_PARSE_FLOAT: i64 = 40;
const ATOM_IS_NAN: i64 = 41;
const ATOM_IS_FINITE: i64 = 42;
const ATOM_MESSAGE: i64 = 43;
const ATOM_NAME: i64 = 44;
const ATOM_DEFAULT: i64 = 45;
const ATOM_GET: i64 = 46;
const ATOM_SET_KW: i64 = 47;
const ATOM_STATIC: i64 = 48;
const ATOM_OF: i64 = 49;
const ATOM_ASYNC: i64 = 50;
const ATOM_FROM: i64 = 51;
const ATOM_AS: i64 = 52;
const ATOM_TARGET: i64 = 53;
const ATOM_NEXT: i64 = 54;
const ATOM_DONE: i64 = 55;
const ATOM_VALUE: i64 = 56;
const ATOM_ITERATOR: i64 = 57;
const ATOM_USE_STRICT: i64 = 58;
const ATOM_ARRAY_BUFFER: i64 = 59;
const ATOM_INT8_ARRAY: i64 = 60;
const ATOM_UINT8_ARRAY: i64 = 61;
const ATOM_INT16_ARRAY: i64 = 62;
const ATOM_UINT16_ARRAY: i64 = 63;
const ATOM_INT32_ARRAY: i64 = 64;
const ATOM_UINT32_ARRAY: i64 = 65;
const ATOM_FLOAT32_ARRAY: i64 = 66;
const ATOM_FLOAT64_ARRAY: i64 = 67;
const ATOM_UINT8_CLAMPED: i64 = 68;
const ATOM_ENCODE_URI: i64 = 69;
const ATOM_DECODE_URI: i64 = 70;
const ATOM_ENCODE_URI_COMP: i64 = 71;
const ATOM_DECODE_URI_COMP: i64 = 72;
const ATOM_PERFORMANCE: i64 = 73;
const ATOM_AGGREGATE_ERROR: i64 = 74;

root struct Model {
    source_start: i64 = 0,
    dd_bindings: i64[>..] = [],
    dd_memory: bool[>..] = [],
    src: u8[>..] = [],
    str_bytes: u8[>..] = [],
    atoms: AtomInfo[>..] = [],
    atom_buckets: i64[>..] = [],
    diags: Diagnostic[>..] = [],
    diag_bytes: u8[>..] = [],
    has_error: bool = false,
}

fn fnv1a_bytes(s: const u8[:]) -> u64 {
    var h: u64 = 14695981039346656037;
    for b in s {
        h ^= b;
        h = (h * 1099511628211) as! u64;
    }
    if h == 0 { h = 1; }
    return h;
}

fn model_rehash(m: Model&, new_cap: i64) {
    m.atom_buckets.clear();
    m.atom_buckets.resize(new_cap, -1);
    let mask = new_cap - 1;
    for i in m.atoms.len {
        var slot = (m.atoms[i].hash as! i64) & mask;
        while m.atom_buckets[slot] >= 0 {
            slot = (slot + 1) & mask;
        }
        m.atom_buckets[slot] = i;
    }
}

fn model_intern(m: Model&, s: const u8[:]) -> i64 {
    if m.atom_buckets.len == 0 {
        m.atom_buckets.resize(256, -1);
    }
    if (m.atoms.len + 1) * 2 >= m.atom_buckets.len {
        model_rehash(m, m.atom_buckets.len * 2);
    }
    let h = fnv1a_bytes(s);
    let mask = m.atom_buckets.len - 1;
    var slot = (h as! i64) & mask;
    while m.atom_buckets[slot] >= 0 {
        let id = m.atom_buckets[slot];
        let info = m.atoms[id];
        if info.hash == h && info.len == s.len {
            let existing = m.str_bytes[info.start..info.start + info.len];
            if existing == s { return id; }
        }
        slot = (slot + 1) & mask;
    }
    let id = m.atoms.len;
    let start = m.str_bytes.len;
    m.str_bytes.append(s);
    m.atoms.push(AtomInfo { start: start, len: s.len, hash: h });
    m.atom_buckets[slot] = id;
    return id;
}

fn model_atom_bytes(m: const Model&, id: i64) -> const u8[:] {
    if id < 0 || id >= m.atoms.len { return ""; }
    let info = m.atoms[id];
    return m.str_bytes[info.start..info.start + info.len];
}

fn model_init(m: Model&) {
    m.atom_buckets.resize(512, -1);
    let _0 = model_intern(m, "");
    let _1 = model_intern(m, "eval");
    let _2 = model_intern(m, "arguments");
    let _3 = model_intern(m, "undefined");
    let _4 = model_intern(m, "NaN");
    let _5 = model_intern(m, "Infinity");
    let _6 = model_intern(m, "length");
    let _7 = model_intern(m, "prototype");
    let _8 = model_intern(m, "constructor");
    let _9 = model_intern(m, "__proto__");
    let _10 = model_intern(m, "toString");
    let _11 = model_intern(m, "valueOf");
    let _12 = model_intern(m, "print");
    let _13 = model_intern(m, "console");
    let _14 = model_intern(m, "log");
    let _15 = model_intern(m, "error");
    let _16 = model_intern(m, "warn");
    let _17 = model_intern(m, "Math");
    let _18 = model_intern(m, "Object");
    let _19 = model_intern(m, "Array");
    let _20 = model_intern(m, "String");
    let _21 = model_intern(m, "Number");
    let _22 = model_intern(m, "Boolean");
    let _23 = model_intern(m, "Function");
    let _24 = model_intern(m, "TypeError");
    let _25 = model_intern(m, "ReferenceError");
    let _26 = model_intern(m, "RangeError");
    let _27 = model_intern(m, "SyntaxError");
    let _28 = model_intern(m, "URIError");
    let _29 = model_intern(m, "EvalError");
    let _30 = model_intern(m, "JSON");
    let _31 = model_intern(m, "Map");
    let _32 = model_intern(m, "Set");
    let _33 = model_intern(m, "RegExp");
    let _34 = model_intern(m, "Symbol");
    let _35 = model_intern(m, "BigInt");
    let _36 = model_intern(m, "Promise");
    let _37 = model_intern(m, "Date");
    let _38 = model_intern(m, "globalThis");
    let _39 = model_intern(m, "parseInt");
    let _40 = model_intern(m, "parseFloat");
    let _41 = model_intern(m, "isNaN");
    let _42 = model_intern(m, "isFinite");
    let _43 = model_intern(m, "message");
    let _44 = model_intern(m, "name");
    let _45 = model_intern(m, "default");
    let _46 = model_intern(m, "get");
    let _47 = model_intern(m, "set");
    let _48 = model_intern(m, "static");
    let _49 = model_intern(m, "of");
    let _50 = model_intern(m, "async");
    let _51 = model_intern(m, "from");
    let _52 = model_intern(m, "as");
    let _53 = model_intern(m, "target");
    let _54 = model_intern(m, "next");
    let _55 = model_intern(m, "done");
    let _56 = model_intern(m, "value");
    let _57 = model_intern(m, "iterator");
    let _58 = model_intern(m, "use strict");
    let _59 = model_intern(m, "ArrayBuffer");
    let _60 = model_intern(m, "Int8Array");
    let _61 = model_intern(m, "Uint8Array");
    let _62 = model_intern(m, "Int16Array");
    let _63 = model_intern(m, "Uint16Array");
    let _64 = model_intern(m, "Int32Array");
    let _65 = model_intern(m, "Uint32Array");
    let _66 = model_intern(m, "Float32Array");
    let _67 = model_intern(m, "Float64Array");
    let _68 = model_intern(m, "Uint8ClampedArray");
    let _69 = model_intern(m, "encodeURI");
    let _70 = model_intern(m, "decodeURI");
    let _71 = model_intern(m, "encodeURIComponent");
    let _72 = model_intern(m, "decodeURIComponent");
    let _73 = model_intern(m, "performance");
    let _74 = model_intern(m, "AggregateError");
    // Suppress unused warnings via a trivial check.
    if _0 + _1 + _2 + _3 + _4 + _5 + _6 + _7 + _8 + _9 + _10 + _11 + _12 + _13 + _14 + _15 + _16 + _17 + _18 + _19 + _20 + _21 + _22 + _23 + _24 + _25 + _26 + _27 + _28 + _29 + _30 + _31 + _32 + _33 + _34 + _35 + _36 + _37 + _38 + _39 + _40 + _41 + _42 + _43 + _44 + _45 + _46 + _47 + _48 + _49 + _50 + _51 + _52 + _53 + _54 + _55 + _56 + _57 + _58 + _59 + _60 + _61 + _62 + _63 + _64 + _65 + _66 + _67 + _68 + _69 + _70 + _71 + _72 + _73 + _74 < 0 {
        return;
    }
}

fn model_line_col(m: const Model&, pos: i64) -> i64, i64 {
    var line: i64 = 1;
    var col: i64 = 1;
    let limit = min(pos, m.src.len);
    var i: i64 = if pos >= m.source_start { m.source_start } else { 0 };
    while i < limit {
        let c = m.src[i];
        if c == '\n' {
            line += 1;
            col = 1;
        } else if c == '\r' {
            line += 1;
            col = 1;
            if i + 1 < limit && m.src[i + 1] == '\n' { i += 1; }
        } else {
            col += 1;
        }
        i += 1;
    }
    return line, col;
}

fn model_error(m: Model&, kind: i64, pos: i64, msg: const u8[:]) {
    if m.diags.len >= 32 { return; }
    let line, col = model_line_col(m, pos);
    let start = m.diag_bytes.len;
    m.diag_bytes.append(msg);
    m.diags.push(Diagnostic {
        kind: kind,
        pos: pos,
        line: line,
        col: col,
        msg_start: start,
        msg_len: msg.len,
    });
    m.has_error = true;
}

fn model_format_diags(m: const Model&, out: u8[>..]&) {
    for d in m.diags {
        if d.kind == DIAG_SYNTAX { out.append("SyntaxError"); }
        else if d.kind == DIAG_EARLY { out.append("SyntaxError"); }
        else if d.kind == DIAG_UNSUPPORTED { out.append("UnsupportedError"); }
        else { out.append("CompilerError"); }
        format(out, " (", d.line, ":", d.col, "): ");
        out.append(m.diag_bytes[d.msg_start..d.msg_start + d.msg_len]);
        out.push('\n');
    }
}
