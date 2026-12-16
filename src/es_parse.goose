// ECMAScript lexer and parser producing a flat AST.
import es_core;

// Token kinds.
const T_EOF: i64 = 0;
const T_IDENT: i64 = 1;
const T_NUM: i64 = 2;
const T_STR: i64 = 3;
const T_PUNCT: i64 = 4;
const T_TEMPLATE: i64 = 5;   // complete template chunk; flags: tail
const T_REGEX: i64 = 6;
const T_PRIVATE: i64 = 7;

struct Tok {
    t: i64 = 0,
    start: i64 = 0,
    end: i64 = 0,
    nl: bool = false,       // newline before token
    n: f64 = 0.0,
    big: bool = false,      // a BigInt literal, its text in sv
    sv: i64 = -1,           // atom (ident name, string cooked value)
    raw: i64 = -1,          // template raw atom
    tail: bool = false,     // template chunk ends with backtick
    escaped: bool = false,  // identifier contained escapes
    p: i64 = 0,             // punctuator code
    bad: bool = false,      // template with invalid escape (cooked undefined)
}

// Punctuator codes.
const P_LBRACE: i64 = 1;
const P_RBRACE: i64 = 2;
const P_LPAREN: i64 = 3;
const P_RPAREN: i64 = 4;
const P_LBRACK: i64 = 5;
const P_RBRACK: i64 = 6;
const P_DOT: i64 = 7;
const P_ELLIPSIS: i64 = 8;
const P_SEMI: i64 = 9;
const P_COMMA: i64 = 10;
const P_LT: i64 = 11;
const P_GT: i64 = 12;
const P_LE: i64 = 13;
const P_GE: i64 = 14;
const P_EQ: i64 = 15;
const P_NE: i64 = 16;
const P_SEQ: i64 = 17;
const P_SNE: i64 = 18;
const P_PLUS: i64 = 19;
const P_MINUS: i64 = 20;
const P_STAR: i64 = 21;
const P_SLASH: i64 = 22;
const P_PERCENT: i64 = 23;
const P_STARSTAR: i64 = 24;
const P_INC: i64 = 25;
const P_DEC: i64 = 26;
const P_SHL: i64 = 27;
const P_SAR: i64 = 28;
const P_SHR: i64 = 29;
const P_AMP: i64 = 30;
const P_PIPE: i64 = 31;
const P_CARET: i64 = 32;
const P_BANG: i64 = 33;
const P_TILDE: i64 = 34;
const P_ANDAND: i64 = 35;
const P_OROR: i64 = 36;
const P_QQ: i64 = 37;
const P_QUESTION: i64 = 38;
const P_QDOT: i64 = 39;
const P_COLON: i64 = 40;
const P_ASSIGN: i64 = 41;
const P_PLUS_ASSIGN: i64 = 42;
const P_MINUS_ASSIGN: i64 = 43;
const P_STAR_ASSIGN: i64 = 44;
const P_SLASH_ASSIGN: i64 = 45;
const P_PERCENT_ASSIGN: i64 = 46;
const P_STARSTAR_ASSIGN: i64 = 47;
const P_SHL_ASSIGN: i64 = 48;
const P_SAR_ASSIGN: i64 = 49;
const P_SHR_ASSIGN: i64 = 50;
const P_AMP_ASSIGN: i64 = 51;
const P_PIPE_ASSIGN: i64 = 52;
const P_CARET_ASSIGN: i64 = 53;
const P_AND_ASSIGN: i64 = 54;
const P_OR_ASSIGN: i64 = 55;
const P_QQ_ASSIGN: i64 = 56;
const P_ARROW: i64 = 57;
const P_AT: i64 = 58;
const P_HASH: i64 = 59;

// AST node kinds.
const N_NUM: i64 = 1;
const N_STR: i64 = 2;
const N_TEMPLATE: i64 = 3;
const N_TAGGED: i64 = 4;
const N_REGEX: i64 = 5;
const N_IDENT: i64 = 6;
const N_THIS: i64 = 7;
const N_SUPER: i64 = 8;
const N_NEW_TARGET: i64 = 9;
const N_ARRAY: i64 = 10;
const N_OBJECT: i64 = 11;
const N_PROP: i64 = 12;
const N_FUNC: i64 = 13;
const N_CLASS: i64 = 14;
const N_CMEMBER: i64 = 15;
const N_UNARY: i64 = 16;
const N_UPDATE: i64 = 17;
const N_BINARY: i64 = 18;
const N_LOGICAL: i64 = 19;
const N_ASSIGN: i64 = 20;
const N_COND: i64 = 21;
const N_CALL: i64 = 22;
const N_NEW: i64 = 23;
const N_DOT: i64 = 24;
const N_INDEX: i64 = 25;
const N_CHAIN: i64 = 26;
const N_SEQ: i64 = 27;
const N_SPREAD: i64 = 28;
const N_AWAIT: i64 = 29;
const N_YIELD: i64 = 30;
const N_ARRAY_PAT: i64 = 31;
const N_OBJ_PAT: i64 = 32;
const N_ASSIGN_PAT: i64 = 33;
const N_REST: i64 = 34;
const N_NULL: i64 = 35;
const N_TRUE: i64 = 36;
const N_FALSE: i64 = 37;
const N_UNDEF_LIT: i64 = 38;
const N_IMPORT_META: i64 = 39;
const N_PAREN: i64 = 40;

const N_VAR: i64 = 50;
const N_DECL: i64 = 51;
const N_FUNC_DECL: i64 = 52;
const N_CLASS_DECL: i64 = 53;
const N_RETURN: i64 = 54;
const N_IF: i64 = 55;
const N_FOR: i64 = 56;
const N_FOR_IN: i64 = 57;
const N_FOR_OF: i64 = 58;
const N_WHILE: i64 = 59;
const N_DO: i64 = 60;
const N_BREAK: i64 = 61;
const N_CONTINUE: i64 = 62;
const N_THROW: i64 = 63;
const N_TRY: i64 = 64;
const N_SWITCH: i64 = 65;
const N_CASE: i64 = 66;
const N_BLOCK: i64 = 67;
const N_EXPR: i64 = 68;
const N_EMPTY: i64 = 69;
const N_LABELED: i64 = 70;
const N_DEBUGGER: i64 = 71;
const N_STATIC_BLOCK: i64 = 72;
const N_WITH: i64 = 73;

struct AN {
    k: i64,
    a: i64 = -1,
    b: i64 = -1,
    c: i64 = -1,
    d: i64 = -1,
    f: i64 = 0,
    pos: i64 = 0,
    end: i64 = 0,
    n: f64 = 0.0,
}

// Function record flags.
const FN_ARROW: i64 = 1;
const FN_ASYNC: i64 = 2;
const FN_GEN: i64 = 4;
const FN_METHOD: i64 = 8;
const FN_GETTER: i64 = 16;
const FN_SETTER: i64 = 32;
const FN_CTOR: i64 = 64;
const FN_DERIVED: i64 = 128;
const FN_SCRIPT: i64 = 256;
const FN_EXPR_BODY: i64 = 512;
const FN_DECL: i64 = 1024;
const FN_STRICT: i64 = 2048;
const FN_FIELD_INIT: i64 = 4096; // synthetic class-field initializer
const FN_EXPR: i64 = 8192;       // named function expression
const FN_MODULE: i64 = 16384;    // in_func_flags: the top level of a module
const FN_MODULE_BODY: i64 = 32768; // runs a module's statements in the scope around it

struct FnRec {
    params: i64 = 0,
    nparams: i64 = 0,
    body: i64 = 0,
    nbody: i64 = 0,
    expr: i64 = -1,
    flags: i64 = 0,
    name: i64 = -1,
    src_start: i64 = 0,
    src_end: i64 = 0,
    fields: i64 = -1,   // class node for constructors needing field init
    length: i64 = 0,
}

// Member kinds within classes.
const CM_METHOD: i64 = 0;
const CM_GET: i64 = 1;
const CM_SET: i64 = 2;
const CM_FIELD: i64 = 3;
const CM_STATIC_BLOCK: i64 = 4;

// Property kinds within object literals.
const PK_INIT: i64 = 0;
const PK_GET: i64 = 1;
const PK_SET: i64 = 2;
const PK_SPREAD: i64 = 3;
const PK_SHORTHAND_INIT: i64 = 4; // {a = 1} cover grammar
const PK_METHOD: i64 = 5;
const PF_COMPUTED: i64 = 1;
const PF_SHORTHAND: i64 = 2;

// import {name as local} from request `dep`; name -1 is the namespace.
struct ImportRec { dep: i64, name: i64, local: i64 }
// What a module exports as `name`: a function reading a local binding
// (dep -1), or `imported` of request `dep` (-1: its namespace). name -1 is
// `export *`.
struct ExportRec { name: i64, get: i64 = -1, dep: i64 = -1, imported: i64 = -1 }

root struct Ps {
    collect_literals: bool = false,
    module: bool = false,
    tla: bool = false,       // top-level await seen
    reqs: i64[>..] = [],     // requested specifier and type (string ids, type -1)
    imps: ImportRec[>..] = [],
    exps: ExportRec[>..] = [],
    s: u8[>..] = [],
    base: i64 = 0,          // offset of this source within es.src
    pos: i64 = 0,
    tok: Tok = Tok {},
    prev_end: i64 = 0,
    nodes: AN[>..] = [],
    lists: i64[>..] = [],
    stk: i64[>..] = [],
    funcs: FnRec[>..] = [],
    err: bool = false,
    err_msg: u8[>..] = [],
    err_pos: i64 = 0,
    in_func_flags: i64 = 0,
    ub: u16[>..] = [],
    raw: u16[>..] = [],
    no_in: bool = false,
}

fn ps_error(p: Ps&, msg: const u8[:]) {
    if !p.err {
        p.err = true;
        p.err_msg.clear();
        p.err_msg.append(msg);
        p.err_pos = p.tok.start;
    }
    p.tok.t = T_EOF;
    p.pos = p.s.len;
}

fn id_start(c: i64) -> bool {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '$' || c == '_' || c >= 0x80 || c == '\\';
}
fn id_part(c: i64) -> bool { return id_start(c) || (c >= '0' && c <= '9'); }

fn lex_skip(p: Ps&) -> bool {
    var nl = false;
    loop {
        if p.pos >= p.s.len { return nl; }
        let c = p.s[p.pos];
        if c == ' ' || c == '\t' || c == 11 || c == 12 || c == '\r' { p.pos += 1; continue; }
        if c == '\n' { nl = true; p.pos += 1; continue; }
        if c == 0xC2 && p.pos + 1 < p.s.len && p.s[p.pos + 1] == 0xA0 { p.pos += 2; continue; }
        if c == 0xEF && p.pos + 2 < p.s.len && p.s[p.pos + 1] == 0xBB && p.s[p.pos + 2] == 0xBF { p.pos += 3; continue; }
        if c == 0xE2 && p.pos + 2 < p.s.len && p.s[p.pos + 1] == 0x80 && (p.s[p.pos + 2] == 0xA8 || p.s[p.pos + 2] == 0xA9) { nl = true; p.pos += 3; continue; }
        if c == 0xE2 && p.pos + 2 < p.s.len && p.s[p.pos + 1] == 0x80 && (p.s[p.pos + 2] >= 0x80 && p.s[p.pos + 2] <= 0x8A) { p.pos += 3; continue; }
        if c == 0xE3 && p.pos + 2 < p.s.len && p.s[p.pos + 1] == 0x80 && p.s[p.pos + 2] == 0x80 { p.pos += 3; continue; }
        if c == '/' && p.pos + 1 < p.s.len {
            let d = p.s[p.pos + 1];
            if d == '/' {
                p.pos += 2;
                while p.pos < p.s.len && p.s[p.pos] != '\n' { p.pos += 1; }
                continue;
            }
            if d == '*' {
                p.pos += 2;
                while p.pos + 1 < p.s.len && !(p.s[p.pos] == '*' && p.s[p.pos + 1] == '/') {
                    if p.s[p.pos] == '\n' { nl = true; }
                    p.pos += 1;
                }
                p.pos += 2;
                if p.pos > p.s.len { p.pos = p.s.len; }
                continue;
            }
        }
        // HTML-like comment at line start: <!-- and -->
        if c == '<' && p.pos + 3 < p.s.len && p.s[p.pos + 1] == '!' && p.s[p.pos + 2] == '-' && p.s[p.pos + 3] == '-' {
            while p.pos < p.s.len && p.s[p.pos] != '\n' { p.pos += 1; }
            continue;
        }
        return nl;
    }
}

fn hexv(c: i64) -> i64 {
    if c >= '0' && c <= '9' { return c - '0'; }
    if c >= 'a' && c <= 'f' { return c - 'a' + 10; }
    if c >= 'A' && c <= 'F' { return c - 'A' + 10; }
    return -1;
}

// Read an escape after backslash at p.pos (pointing at char after '\').
// Appends to p.ub. Returns false for invalid escapes.
fn lex_escape(p: Ps&, out: u16[>..]&, template: bool) -> bool {
    if p.pos >= p.s.len { return false; }
    let c = p.s[p.pos];
    p.pos += 1;
    if c == 'n' { out.push(10); return true; }
    if c == 't' { out.push(9); return true; }
    if c == 'r' { out.push(13); return true; }
    if c == 'b' { out.push(8); return true; }
    if c == 'f' { out.push(12); return true; }
    if c == 'v' { out.push(11); return true; }
    if c == '0' && !(p.pos < p.s.len && p.s[p.pos] >= '0' && p.s[p.pos] <= '9') { out.push(0); return true; }
    if c >= '0' && c <= '7' {
        if template { return false; }
        var v: i64 = c - '0';
        var n = 1;
        while n < 3 && p.pos < p.s.len && p.s[p.pos] >= '0' && p.s[p.pos] <= '7' && v * 8 + (p.s[p.pos] - '0') < 256 {
            v = v * 8 + (p.s[p.pos] - '0'); p.pos += 1; n += 1;
        }
        out.push(v as u16);
        return true;
    }
    if c == '8' || c == '9' { if template { return false; } out.push(c as u16); return true; }
    if c == 'x' {
        if p.pos + 1 < p.s.len {
            let a = hexv(p.s[p.pos]);
            let b = hexv(p.s[p.pos + 1]);
            if a >= 0 && b >= 0 { p.pos += 2; out.push((a * 16 + b) as u16); return true; }
        }
        return false;
    }
    if c == 'u' {
        let cp = lex_unicode_escape(p);
        if cp < 0 { return false; }
        push_cp(out, cp);
        return true;
    }
    if c == '\r' { if p.pos < p.s.len && p.s[p.pos] == '\n' { p.pos += 1; } return true; }
    if c == '\n' { return true; }
    if c == 0xE2 && p.pos + 1 < p.s.len && p.s[p.pos] == 0x80 && (p.s[p.pos + 1] == 0xA8 || p.s[p.pos + 1] == 0xA9) { p.pos += 2; return true; }
    // Any other char (possibly multibyte UTF-8).
    p.pos -= 1;
    lex_utf8_char(p, out);
    return true;
}
// After '\u': returns code point or -1.
fn lex_unicode_escape(p: Ps&) -> i64 {
    if p.pos < p.s.len && p.s[p.pos] == '{' {
        p.pos += 1;
        var v: i64 = 0;
        var n = 0;
        while p.pos < p.s.len && p.s[p.pos] != '}' {
            let h = hexv(p.s[p.pos]);
            if h < 0 { return -1; }
            v = v * 16 + h;
            if v > 0x10FFFF { return -1; }
            p.pos += 1; n += 1;
        }
        if p.pos >= p.s.len || n == 0 { return -1; }
        p.pos += 1;
        return v;
    }
    if p.pos + 3 < p.s.len {
        var v: i64 = 0;
        for i in 4 {
            let h = hexv(p.s[p.pos + i]);
            if h < 0 { return -1; }
            v = v * 16 + h;
        }
        p.pos += 4;
        return v;
    }
    return -1;
}
fn lex_utf8_char(p: Ps&, out: u16[>..]&) {
    let c: i64 = p.s[p.pos];
    var n = 1;
    if c >= 0xF0 { n = 4; } else if c >= 0xE0 { n = 3; } else if c >= 0xC0 { n = 2; }
    if p.pos + n > p.s.len { n = p.s.len - p.pos; }
    utf8_to_units(out, p.s[p.pos..p.pos + n]);
    p.pos += n;
}

// Both names and cooked string literals become bytecode operands.
fn script_atom(es: Es&, text: const u16[:]) -> i64 {
    let id = traced_atom(es, text);
    if es.strs[id].managed { es.script_literals.push(id); }
    return id;
}
fn lex_ident(p: Ps&, es: Es&) {
    let start = p.pos;
    var escaped = false;
    p.ub.clear();
    while p.pos < p.s.len {
        let c = p.s[p.pos];
        if c == '\\' {
            if p.pos + 1 < p.s.len && p.s[p.pos + 1] == 'u' {
                p.pos += 2;
                let cp = lex_unicode_escape(p);
                if cp < 0 { ps_error(p, "Invalid Unicode escape sequence"); return; }
                push_cp(p.ub, cp);
                escaped = true;
                continue;
            }
            break;
        }
        if c >= 0x80 {
            // Accept non-ASCII letters; stop at known whitespace/line separators.
            if c == 0xE2 && p.pos + 2 < p.s.len && p.s[p.pos + 1] == 0x80 && (p.s[p.pos + 2] >= 0x80 && p.s[p.pos + 2] <= 0xAF) { break; }
            if c == 0xC2 && p.pos + 1 < p.s.len && p.s[p.pos + 1] == 0xA0 { break; }
            if c == 0xE3 && p.pos + 2 < p.s.len && p.s[p.pos + 1] == 0x80 && p.s[p.pos + 2] == 0x80 { break; }
            if c == 0xEF && p.pos + 2 < p.s.len && p.s[p.pos + 1] == 0xBB && p.s[p.pos + 2] == 0xBF { break; }
            lex_utf8_char(p, p.ub);
            continue;
        }
        if !id_part(c) { break; }
        p.ub.push(c as u16);
        p.pos += 1;
    }
    p.tok.t = T_IDENT;
    p.tok.escaped = escaped;
    if p.collect_literals { p.tok.sv = script_atom(es, p.ub[..]); }
    else if escaped || p.ub.len != p.pos - start { p.tok.sv = atom_units(es, p.ub[..]); }
    else { p.tok.sv = atom(es, p.s[start..p.pos]); }
}

fn lex_big(p: Ps&, es: Es&, start: i64) {
    var t: u8[>..] = [];
    for k in start..p.pos { if p.s[k] != '_' { t.push(p.s[k]); } }
    p.tok.big = true;
    p.tok.sv = atom(es, t[..]);
}
fn lex_number(p: Ps&, es: Es&) {
    let start = p.pos;
    p.tok.big = false;
    var v: f64 = 0.0;
    let c = p.s[p.pos];
    if c == '0' && p.pos + 1 < p.s.len {
        let d = p.s[p.pos + 1] | 32;
        var radix: i64 = 0;
        if d == 'x' { radix = 16; } else if d == 'o' { radix = 8; } else if d == 'b' { radix = 2; }
        if radix > 0 {
            p.pos += 2;
            while p.pos < p.s.len {
                let ch = p.s[p.pos];
                if ch == '_' { p.pos += 1; continue; }
                let h = digit_val(ch);
                if h < 0 || h >= radix { break; }
                v = v * (radix as f64) + (h as f64);
                p.pos += 1;
            }
            if p.pos < p.s.len && p.s[p.pos] == 'n' { lex_big(p, es, start); p.pos += 1; }
            p.tok.t = T_NUM;
            p.tok.n = v;
            return;
        }
        // legacy octal 0777
        if p.s[p.pos + 1] >= '0' && p.s[p.pos + 1] <= '9' {
            var octal = true;
            var q = p.pos + 1;
            while q < p.s.len && p.s[q] >= '0' && p.s[q] <= '9' { if p.s[q] >= '8' { octal = false; } q += 1; }
            if octal {
                q = p.pos + 1;
                while q < p.s.len && p.s[q] >= '0' && p.s[q] <= '7' { v = v * 8.0 + ((p.s[q] - '0') as f64); q += 1; }
                p.pos = q;
                p.tok.t = T_NUM;
                p.tok.n = v;
                return;
            }
        }
    }
    var t: u8[>..] = [];
    while p.pos < p.s.len && ((p.s[p.pos] >= '0' && p.s[p.pos] <= '9') || p.s[p.pos] == '_') {
        if p.s[p.pos] != '_' { t.push(p.s[p.pos]); }
        p.pos += 1;
    }
    if p.pos < p.s.len && p.s[p.pos] == 'n' {
        lex_big(p, es, start);
        p.pos += 1;
        p.tok.t = T_NUM;
        p.tok.n = parse_decimal(t[..], false);
        return;
    }
    if p.pos < p.s.len && p.s[p.pos] == '.' {
        t.push('.');
        p.pos += 1;
        while p.pos < p.s.len && ((p.s[p.pos] >= '0' && p.s[p.pos] <= '9') || p.s[p.pos] == '_') {
            if p.s[p.pos] != '_' { t.push(p.s[p.pos]); }
            p.pos += 1;
        }
    }
    if p.pos < p.s.len && (p.s[p.pos] == 'e' || p.s[p.pos] == 'E') {
        var q = p.pos + 1;
        if q < p.s.len && (p.s[q] == '+' || p.s[q] == '-') { q += 1; }
        if q < p.s.len && p.s[q] >= '0' && p.s[q] <= '9' {
            t.push('e');
            if p.s[p.pos + 1] == '-' { t.push('-'); }
            p.pos = q;
            while p.pos < p.s.len && ((p.s[p.pos] >= '0' && p.s[p.pos] <= '9') || p.s[p.pos] == '_') {
                if p.s[p.pos] != '_' { t.push(p.s[p.pos]); }
                p.pos += 1;
            }
        }
    }
    if p.pos < p.s.len && id_start(p.s[p.pos]) { ps_error(p, "Invalid or unexpected token"); return; }
    p.tok.t = T_NUM;
    p.tok.n = parse_decimal(t[..], false);
    if start == p.pos { ps_error(p, "Invalid number"); }
}

fn lex_string(p: Ps&, es: Es&, q: u8) {
    p.pos += 1;
    p.ub.clear();
    let start = p.pos;
    var simple = true;
    while true {
        if p.pos >= p.s.len { ps_error(p, "Invalid or unexpected token"); return; }
        let c = p.s[p.pos];
        if c == q { break; }
        if c == '\n' || c == '\r' { ps_error(p, "Invalid or unexpected token"); return; }
        if c == '\\' {
            simple = false;
            p.pos += 1;
            if !lex_escape(p, p.ub, false) { ps_error(p, "Invalid escape sequence"); return; }
            continue;
        }
        if c >= 0x80 { simple = false; lex_utf8_char(p, p.ub); continue; }
        p.ub.push(c as u16);
        p.pos += 1;
    }
    p.tok.t = T_STR;
    if p.collect_literals { p.tok.sv = script_atom(es, p.ub[..]); }
    else if simple { p.tok.sv = atom(es, p.s[start..p.pos]); }
    else { p.tok.sv = atom_units(es, p.ub[..]); }
    p.pos += 1;
}

// Lex template characters starting at p.pos (after ` or }).
fn lex_template(p: Ps&, es: Es&) {
    p.ub.clear();
    p.raw.clear();
    var bad = false;
    loop {
        if p.pos >= p.s.len { ps_error(p, "Unterminated template literal"); return; }
        let c = p.s[p.pos];
        if c == '`' { p.pos += 1; p.tok.tail = true; break; }
        if c == '$' && p.pos + 1 < p.s.len && p.s[p.pos + 1] == '{' { p.pos += 2; p.tok.tail = false; break; }
        if c == '\\' {
            let esc_start = p.pos;
            p.pos += 1;
            if !lex_escape(p, p.ub, true) {
                bad = true;
                // skip one char
                if p.pos < p.s.len && p.pos == esc_start + 1 { p.pos += 1; }
            }
            // raw: copy source chars, normalizing CRLF
            var i = esc_start;
            while i < p.pos {
                if p.s[i] == '\r' { p.raw.push(10); if i + 1 < p.pos && p.s[i + 1] == '\n' { i += 1; } i += 1; continue; }
                if p.s[i] >= 0x80 {
                    var n = 1;
                    let b = p.s[i];
                    if b >= 0xF0 { n = 4; } else if b >= 0xE0 { n = 3; } else if b >= 0xC0 { n = 2; }
                    utf8_to_units(p.raw, p.s[i..min(i + n, p.pos)]);
                    i += n;
                    continue;
                }
                p.raw.push(p.s[i] as u16);
                i += 1;
            }
            continue;
        }
        if c == '\r' {
            p.pos += 1;
            if p.pos < p.s.len && p.s[p.pos] == '\n' { p.pos += 1; }
            p.ub.push(10); p.raw.push(10);
            continue;
        }
        if c >= 0x80 {
            let m = p.ub.len;
            lex_utf8_char(p, p.ub);
            for i in m..p.ub.len { p.raw.push(p.ub[i]); }
            continue;
        }
        p.ub.push(c as u16);
        p.raw.push(c as u16);
        p.pos += 1;
    }
    p.tok.t = T_TEMPLATE;
    p.tok.bad = bad;
    p.tok.sv = atom_units(es, p.ub[..]);
    p.tok.raw = atom_units(es, p.raw[..]);
}

fn punct(p: Ps&, code: i64, n: i64) { p.tok.t = T_PUNCT; p.tok.p = code; p.pos += n; }

fn lex_punct(p: Ps&) {
    let c = p.s[p.pos];
    var c1: u8 = 0;
    var c2: u8 = 0;
    var c3: u8 = 0;
    if p.pos + 1 < p.s.len { c1 = p.s[p.pos + 1]; }
    if p.pos + 2 < p.s.len { c2 = p.s[p.pos + 2]; }
    if p.pos + 3 < p.s.len { c3 = p.s[p.pos + 3]; }
    match c {
        '{' => punct(p, P_LBRACE, 1),
        '}' => punct(p, P_RBRACE, 1),
        '(' => punct(p, P_LPAREN, 1),
        ')' => punct(p, P_RPAREN, 1),
        '[' => punct(p, P_LBRACK, 1),
        ']' => punct(p, P_RBRACK, 1),
        ';' => punct(p, P_SEMI, 1),
        ',' => punct(p, P_COMMA, 1),
        ':' => punct(p, P_COLON, 1),
        '~' => punct(p, P_TILDE, 1),
        '@' => punct(p, P_AT, 1),
        '.' => {
            if c1 == '.' && c2 == '.' { punct(p, P_ELLIPSIS, 3); } else { punct(p, P_DOT, 1); }
        },
        '<' => {
            if c1 == '<' { if c2 == '=' { punct(p, P_SHL_ASSIGN, 3); } else { punct(p, P_SHL, 2); } }
            else if c1 == '=' { punct(p, P_LE, 2); }
            else { punct(p, P_LT, 1); }
        },
        '>' => {
            if c1 == '>' {
                if c2 == '>' { if c3 == '=' { punct(p, P_SHR_ASSIGN, 4); } else { punct(p, P_SHR, 3); } }
                else if c2 == '=' { punct(p, P_SAR_ASSIGN, 3); }
                else { punct(p, P_SAR, 2); }
            } else if c1 == '=' { punct(p, P_GE, 2); }
            else { punct(p, P_GT, 1); }
        },
        '=' => {
            if c1 == '=' { if c2 == '=' { punct(p, P_SEQ, 3); } else { punct(p, P_EQ, 2); } }
            else if c1 == '>' { punct(p, P_ARROW, 2); }
            else { punct(p, P_ASSIGN, 1); }
        },
        '!' => {
            if c1 == '=' { if c2 == '=' { punct(p, P_SNE, 3); } else { punct(p, P_NE, 2); } }
            else { punct(p, P_BANG, 1); }
        },
        '+' => {
            if c1 == '+' { punct(p, P_INC, 2); } else if c1 == '=' { punct(p, P_PLUS_ASSIGN, 2); } else { punct(p, P_PLUS, 1); }
        },
        '-' => {
            if c1 == '-' { punct(p, P_DEC, 2); } else if c1 == '=' { punct(p, P_MINUS_ASSIGN, 2); } else { punct(p, P_MINUS, 1); }
        },
        '*' => {
            if c1 == '*' { if c2 == '=' { punct(p, P_STARSTAR_ASSIGN, 3); } else { punct(p, P_STARSTAR, 2); } }
            else if c1 == '=' { punct(p, P_STAR_ASSIGN, 2); }
            else { punct(p, P_STAR, 1); }
        },
        '/' => {
            if c1 == '=' { punct(p, P_SLASH_ASSIGN, 2); } else { punct(p, P_SLASH, 1); }
        },
        '%' => {
            if c1 == '=' { punct(p, P_PERCENT_ASSIGN, 2); } else { punct(p, P_PERCENT, 1); }
        },
        '&' => {
            if c1 == '&' { if c2 == '=' { punct(p, P_AND_ASSIGN, 3); } else { punct(p, P_ANDAND, 2); } }
            else if c1 == '=' { punct(p, P_AMP_ASSIGN, 2); }
            else { punct(p, P_AMP, 1); }
        },
        '|' => {
            if c1 == '|' { if c2 == '=' { punct(p, P_OR_ASSIGN, 3); } else { punct(p, P_OROR, 2); } }
            else if c1 == '=' { punct(p, P_PIPE_ASSIGN, 2); }
            else { punct(p, P_PIPE, 1); }
        },
        '^' => {
            if c1 == '=' { punct(p, P_CARET_ASSIGN, 2); } else { punct(p, P_CARET, 1); }
        },
        '?' => {
            if c1 == '?' { if c2 == '=' { punct(p, P_QQ_ASSIGN, 3); } else { punct(p, P_QQ, 2); } }
            else if c1 == '.' && !(c2 >= '0' && c2 <= '9') { punct(p, P_QDOT, 2); }
            else { punct(p, P_QUESTION, 1); }
        },
        _ => { ps_error(p, "Invalid or unexpected token"); },
    }
}

recursive fn next(p: Ps&, es: Es&) {
    p.prev_end = p.tok.end;
    let nl = lex_skip(p);
    p.tok = Tok { t: T_EOF, start: p.pos, end: p.pos, nl: nl };
    if p.pos >= p.s.len { return; }
    let c = p.s[p.pos];
    if id_start(c) && c != '\\' || (c == '\\' && p.pos + 1 < p.s.len && p.s[p.pos + 1] == 'u') {
        lex_ident(p, es);
    } else if c >= '0' && c <= '9' || (c == '.' && p.pos + 1 < p.s.len && p.s[p.pos + 1] >= '0' && p.s[p.pos + 1] <= '9') {
        lex_number(p, es);
    } else if c == '"' || c == '\'' {
        lex_string(p, es, c);
    } else if c == '`' {
        p.pos += 1;
        lex_template(p, es);
    } else if c == '#' {
        p.pos += 1;
        if p.pos < p.s.len && id_start(p.s[p.pos]) {
            lex_ident(p, es);
            // Private names are keyed as "#name".
            p.ub.clear();
            p.ub.push('#' as u16);
            for u in str_units(es, p.tok.sv) { p.ub.push(u); }
            p.tok.sv = atom_units(es, p.ub[..]);
            p.tok.t = T_PRIVATE;
        } else if p.pos < p.s.len && p.s[p.pos] == '!' && p.tok.start == 0 {
            while p.pos < p.s.len && p.s[p.pos] != '\n' { p.pos += 1; }
            next(p, es);
            return;
        } else {
            ps_error(p, "Invalid or unexpected token");
        }
    } else {
        lex_punct(p);
    }
    p.tok.end = p.pos;
}

// Re-lex current '/' or '/=' token as a regex literal.
fn lex_regex(p: Ps&, es: Es&) {
    p.pos = p.tok.start + 1;
    var in_class = false;
    let start = p.pos;
    loop {
        if p.pos >= p.s.len || p.s[p.pos] == '\n' { ps_error(p, "Invalid regular expression: missing /"); return; }
        let c = p.s[p.pos];
        if c == '\\' { p.pos += 2; continue; }
        if c == '[' { in_class = true; }
        else if c == ']' { in_class = false; }
        else if c == '/' && !in_class { break; }
        p.pos += 1;
    }
    let body_end = p.pos;
    p.pos += 1;
    let fstart = p.pos;
    while p.pos < p.s.len && id_part(p.s[p.pos]) { p.pos += 1; }
    p.tok.t = T_REGEX;
    p.ub.clear();
    utf8_to_units(p.ub, p.s[start..body_end]);
    p.tok.sv = atom_units(es, p.ub[..]);
    p.tok.raw = atom(es, p.s[fstart..p.pos]);
    p.tok.end = p.pos;
}

// Continue a template after the closing '}' of a substitution.
fn lex_template_cont(p: Ps&, es: Es&) {
    // current token must be '}'
    p.pos = p.tok.start + 1;
    p.tok.tail = false;
    lex_template(p, es);
    p.tok.end = p.pos;
}

// ---------------------------------------------------------------------------
// Parser helpers

fn is_p(p: const Ps&, code: i64) -> bool { return p.tok.t == T_PUNCT && p.tok.p == code; }
fn is_kw(p: const Ps&, es: const Es&, w: const u8[:]) -> bool {
    return p.tok.t == T_IDENT && !p.tok.escaped && str_eq_ascii(es, p.tok.sv, w);
}
fn eat(p: Ps&, es: Es&, code: i64) -> bool {
    if is_p(p, code) { next(p, es); return true; }
    return false;
}
fn expect(p: Ps&, es: Es&, code: i64) {
    if !eat(p, es, code) {
        if p.tok.t == T_EOF && !p.err { ps_error(p, "Unexpected end of input"); }
        else { ps_error(p, "Unexpected token"); }
    }
}
fn eat_kw(p: Ps&, es: Es&, w: const u8[:]) -> bool {
    if is_kw(p, es, w) { next(p, es); return true; }
    return false;
}
fn expect_kw(p: Ps&, es: Es&, w: const u8[:]) {
    if !eat_kw(p, es, w) { ps_error(p, "Unexpected token"); }
}
fn semicolon(p: Ps&, es: Es&) {
    if eat(p, es, P_SEMI) { return; }
    if is_p(p, P_RBRACE) || p.tok.t == T_EOF || p.tok.nl { return; }
    ps_error(p, "Unexpected token");
}

fn node(p: Ps&, k: i64, pos: i64) -> i64 {
    let id = p.nodes.len;
    p.nodes.push(AN { k: k, pos: pos, end: p.prev_end });
    return id;
}
fn node2(p: Ps&, k: i64, pos: i64, a: i64, b: i64) -> i64 {
    let id = node(p, k, pos);
    p.nodes[id].a = a;
    p.nodes[id].b = b;
    return id;
}
fn node3(p: Ps&, k: i64, pos: i64, a: i64, b: i64, c: i64) -> i64 {
    let id = node2(p, k, pos, a, b);
    p.nodes[id].c = c;
    return id;
}
fn finish(p: Ps&, id: i64) { p.nodes[id].end = p.prev_end; }

// Move scratch entries from mark into the lists arena; returns start.
fn take_list(p: Ps&, mark: i64) -> i64, i64 {
    let start = p.lists.len;
    let n = p.stk.len - mark;
    for i in n { p.lists.push(p.stk[mark + i]); }
    p.stk.resize(mark, 0);
    return start, n;
}

fn reserved_word(es: const Es&, a: i64) -> bool {
    let s = es.strs[a];
    if s.len < 2 || s.len > 10 { return false; }
    return str_eq_ascii(es, a, "break") || str_eq_ascii(es, a, "case") || str_eq_ascii(es, a, "catch")
        || str_eq_ascii(es, a, "class") || str_eq_ascii(es, a, "const") || str_eq_ascii(es, a, "continue")
        || str_eq_ascii(es, a, "debugger") || str_eq_ascii(es, a, "default") || str_eq_ascii(es, a, "delete")
        || str_eq_ascii(es, a, "do") || str_eq_ascii(es, a, "else") || str_eq_ascii(es, a, "export")
        || str_eq_ascii(es, a, "extends") || str_eq_ascii(es, a, "finally") || str_eq_ascii(es, a, "for")
        || str_eq_ascii(es, a, "function") || str_eq_ascii(es, a, "if") || str_eq_ascii(es, a, "import")
        || str_eq_ascii(es, a, "in") || str_eq_ascii(es, a, "instanceof") || str_eq_ascii(es, a, "new")
        || str_eq_ascii(es, a, "return") || str_eq_ascii(es, a, "super") || str_eq_ascii(es, a, "switch")
        || str_eq_ascii(es, a, "this") || str_eq_ascii(es, a, "throw") || str_eq_ascii(es, a, "try")
        || str_eq_ascii(es, a, "typeof") || str_eq_ascii(es, a, "var") || str_eq_ascii(es, a, "void")
        || str_eq_ascii(es, a, "while") || str_eq_ascii(es, a, "with") || str_eq_ascii(es, a, "null")
        || str_eq_ascii(es, a, "true") || str_eq_ascii(es, a, "false") || str_eq_ascii(es, a, "enum");
}

fn binding_ident(p: Ps&, es: Es&) -> i64 {
    if p.tok.t != T_IDENT || (reserved_word(es, p.tok.sv) && !p.tok.escaped) {
        ps_error(p, "Unexpected token");
        return node(p, N_IDENT, p.tok.start);
    }
    let pos = p.tok.start;
    let a = p.tok.sv;
    next(p, es);
    let id = node(p, N_IDENT, pos);
    p.nodes[id].a = a;
    return id;
}

// Snapshot of lexer state for lookahead.
struct LexState { pos: i64, tok: Tok, prev_end: i64 }
fn save(p: const Ps&) -> LexState { return LexState { pos: p.pos, tok: p.tok, prev_end: p.prev_end }; }
fn restore(p: Ps&, s: LexState) { p.pos = s.pos; p.tok = s.tok; p.prev_end = s.prev_end; }

// With current token '(', decide whether this is an arrow parameter list.
fn arrow_ahead(p: Ps&, es: Es&) -> bool {
    let st = save(p);
    let err = p.err;
    var depth = 0;
    var result = false;
    var tdepths: i64[>..] = [];
    loop {
        if p.tok.t == T_EOF { break; }
        if p.tok.t == T_PUNCT {
            let c = p.tok.p;
            if c == P_LPAREN || c == P_LBRACK || c == P_LBRACE { depth += 1; }
            else if c == P_RPAREN || c == P_RBRACK || c == P_RBRACE {
                if c == P_RBRACE && tdepths.len > 0 && tdepths[tdepths.len - 1] == depth {
                    // end of a template substitution
                    tdepths.pop();
                    lex_template_cont(p, es);
                    continue;
                }
                depth -= 1;
                if depth == 0 {
                    next(p, es);
                    result = is_p(p, P_ARROW) && !p.tok.nl;
                    break;
                }
            }
        }
        if p.tok.t == T_TEMPLATE && !p.tok.tail {
            tdepths.push(depth);
        }
        let prev_t = p.tok.t;
        let prev_p = p.tok.p;
        let prev_head = p.tok.t == T_TEMPLATE && !p.tok.tail;
        let prev_ident = p.tok.t == T_IDENT && (is_kw(p, es, "return") || is_kw(p, es, "typeof") || is_kw(p, es, "case") || is_kw(p, es, "in") || is_kw(p, es, "of") || is_kw(p, es, "void") || is_kw(p, es, "delete") || is_kw(p, es, "throw") || is_kw(p, es, "new") || is_kw(p, es, "else") || is_kw(p, es, "do"));
        next(p, es);
        // regex detection after operators/openers
        if is_p(p, P_SLASH) || is_p(p, P_SLASH_ASSIGN) {
            if (prev_t == T_PUNCT && prev_p != P_RPAREN && prev_p != P_RBRACK && prev_p != P_RBRACE) || prev_ident || prev_head { lex_regex(p, es); }
        }
    }
    restore(p, st);
    p.err = err;
    return result;
}

// ---------------------------------------------------------------------------
// Expressions

recursive fn parse_expression(p: Ps&, es: Es&) -> i64 {
    let pos = p.tok.start;
    let first = parse_assign(p, es);
    if !is_p(p, P_COMMA) { return first; }
    let mark = p.stk.len;
    p.stk.push(first);
    while eat(p, es, P_COMMA) {
        p.stk.push(parse_assign(p, es));
    }
    let s, n = take_list(p, mark);
    return node2(p, N_SEQ, pos, s, n);
}

fn assign_op(code: i64) -> i64 {
    match code {
        P_ASSIGN => 0,
        P_PLUS_ASSIGN => P_PLUS,
        P_MINUS_ASSIGN => P_MINUS,
        P_STAR_ASSIGN => P_STAR,
        P_SLASH_ASSIGN => P_SLASH,
        P_PERCENT_ASSIGN => P_PERCENT,
        P_STARSTAR_ASSIGN => P_STARSTAR,
        P_SHL_ASSIGN => P_SHL,
        P_SAR_ASSIGN => P_SAR,
        P_SHR_ASSIGN => P_SHR,
        P_AMP_ASSIGN => P_AMP,
        P_PIPE_ASSIGN => P_PIPE,
        P_CARET_ASSIGN => P_CARET,
        P_AND_ASSIGN => P_ANDAND,
        P_OR_ASSIGN => P_OROR,
        P_QQ_ASSIGN => P_QQ,
        _ => -1,
    }
}

fn in_async(p: const Ps&) -> bool { return (p.in_func_flags & FN_ASYNC) != 0; }
fn in_gen(p: const Ps&) -> bool { return (p.in_func_flags & FN_GEN) != 0; }

recursive fn parse_assign(p: Ps&, es: Es&) -> i64 {
    let pos = p.tok.start;
    // yield
    if in_gen(p) && is_kw(p, es, "yield") {
        next(p, es);
        let id = node(p, N_YIELD, pos);
        if eat(p, es, P_STAR) {
            p.nodes[id].f = 1;
            let tmp_1 = parse_assign(p, es);
            p.nodes[id].a = tmp_1;
        } else if !p.tok.nl && !is_p(p, P_RPAREN) && !is_p(p, P_RBRACK) && !is_p(p, P_RBRACE) && !is_p(p, P_COMMA)
            && !is_p(p, P_SEMI) && !is_p(p, P_COLON) && p.tok.t != T_EOF && !is_kw(p, es, "in") && !(p.tok.t == T_TEMPLATE) {
            let tmp_2 = parse_assign(p, es);
            p.nodes[id].a = tmp_2;
        }
        finish(p, id);
        return id;
    }
    // async arrow: async x => ..., async (x) => ...
    if is_kw(p, es, "async") {
        let st = save(p);
        next(p, es);
        if !p.tok.nl {
            if p.tok.t == T_IDENT && !is_kw(p, es, "function") {
                let st2 = save(p);
                next(p, es);
                if is_p(p, P_ARROW) {
                    restore(p, st2);
                    return parse_arrow(p, es, pos, FN_ASYNC);
                }
                restore(p, st2);
            } else if is_p(p, P_LPAREN) && arrow_ahead(p, es) {
                return parse_arrow(p, es, pos, FN_ASYNC);
            }
        }
        restore(p, st);
    }
    if p.tok.t == T_IDENT && !reserved_word(es, p.tok.sv) {
        let st = save(p);
        next(p, es);
        if is_p(p, P_ARROW) && !p.tok.nl {
            restore(p, st);
            return parse_arrow(p, es, pos, 0);
        }
        restore(p, st);
    }
    if is_p(p, P_LPAREN) && arrow_ahead(p, es) {
        return parse_arrow(p, es, pos, 0);
    }
    let left = parse_conditional(p, es);
    if p.tok.t == T_PUNCT {
        let op = assign_op(p.tok.p);
        if op >= 0 {
            next(p, es);
            var target = left;
            if op == 0 { target = to_pattern(p, left, false); }
            let right = parse_assign(p, es);
            let id = node3(p, N_ASSIGN, pos, op, target, right);
            return id;
        }
    }
    return left;
}

// Convert an expression node to an assignment/binding pattern in place.
recursive fn to_pattern(p: Ps&, id: i64, binding: bool) -> i64 {
    if id < 0 { return id; }
    let k = p.nodes[id].k;
    if k == N_ARRAY {
        p.nodes[id].k = N_ARRAY_PAT;
        let s = p.nodes[id].a;
        let n = p.nodes[id].b;
        for i in n {
            let e = p.lists[s + i];
            if e < 0 { continue; }
            if p.nodes[e].k == N_SPREAD {
                p.nodes[e].k = N_REST;
                let tmp_3 = to_pattern(p, p.nodes[e].a, binding);
                p.nodes[e].a = tmp_3;
            } else {
                let tmp_4 = to_pattern(p, e, binding);
                p.lists[s + i] = tmp_4;
            }
        }
        return id;
    }
    if k == N_OBJECT {
        p.nodes[id].k = N_OBJ_PAT;
        let s = p.nodes[id].a;
        let n = p.nodes[id].b;
        for i in n {
            let pr = p.lists[s + i];
            let kind = p.nodes[pr].c;
            if kind == PK_SPREAD {
                p.nodes[pr].c = PK_SPREAD;
                let tmp_5 = to_pattern(p, p.nodes[pr].b, binding);
                p.nodes[pr].b = tmp_5;
            } else if kind == PK_SHORTHAND_INIT {
                // value b is ident target, d is default
                let t = p.nodes[pr].b;
                let dflt = p.nodes[pr].d;
                let ap = node2(p, N_ASSIGN_PAT, p.nodes[t].pos, t, dflt);
                p.nodes[pr].b = ap;
                p.nodes[pr].c = PK_INIT;
            } else if kind == PK_INIT {
                let tmp_6 = to_pattern(p, p.nodes[pr].b, binding);
                p.nodes[pr].b = tmp_6;
            } else {
                ps_error(p, "Invalid destructuring assignment target");
            }
        }
        return id;
    }
    if k == N_ASSIGN && p.nodes[id].a == 0 {
        p.nodes[id].k = N_ASSIGN_PAT;
        let tmp_7 = to_pattern(p, p.nodes[id].b, binding);
        p.nodes[id].a = tmp_7;
        p.nodes[id].b = p.nodes[id].c;
        p.nodes[id].c = -1;
        return id;
    }
    if k == N_PAREN {
        return to_pattern(p, p.nodes[id].a, binding);
    }
    if k == N_IDENT || k == N_ASSIGN_PAT || k == N_ARRAY_PAT || k == N_OBJ_PAT { return id; }
    if !binding && (k == N_DOT || k == N_INDEX) { return id; }
    ps_error(p, "Invalid left-hand side in assignment");
    return id;
}

recursive fn parse_arrow(p: Ps&, es: Es&, pos: i64, flags: i64) -> i64 {

    let fi = p.funcs.len;
    p.funcs.push(FnRec { flags: flags | FN_ARROW, src_start: pos + p.base });
    let saved = p.in_func_flags;
    // Parameters are parsed in the enclosing context except await/yield rules.
    p.in_func_flags = (saved & ~(FN_ASYNC | FN_GEN | FN_MODULE)) | (flags & FN_ASYNC);
    let mark = p.stk.len;
    if p.tok.t == T_IDENT {
        p.stk.push(binding_ident(p, es));
    } else {
        expect(p, es, P_LPAREN);
        parse_params_until(p, es, P_RPAREN);
    }
    let ps, pn = take_list(p, mark);
    p.funcs[fi].params = ps;
    p.funcs[fi].nparams = pn;
    let tmp_8 = param_length(p, ps, pn);
    p.funcs[fi].length = tmp_8;
    if !is_p(p, P_ARROW) || p.tok.nl { ps_error(p, "Unexpected token"); }
    next(p, es);
    if is_p(p, P_LBRACE) {
        parse_function_body(p, es, fi);
    } else {
        let no_in = p.no_in;
        let e = parse_assign(p, es);
        p.no_in = no_in;
        p.funcs[fi].expr = e;
        p.funcs[fi].flags = p.funcs[fi].flags | FN_EXPR_BODY;
    }
    p.in_func_flags = saved;
    p.funcs[fi].src_end = p.prev_end + p.base;
    let id = node(p, N_FUNC, pos);
    p.nodes[id].a = fi;
    return id;
}

fn param_length(p: const Ps&, ps: i64, pn: i64) -> i64 {
    var n = 0;
    for i in pn {
        let k = p.nodes[p.lists[ps + i]].k;
        if k == N_ASSIGN_PAT || k == N_REST { break; }
        n += 1;
    }
    return n;
}

// Parses formal parameters into p.stk until closing code (consumed).
recursive fn parse_params_until(p: Ps&, es: Es&, close: i64) {
    while !is_p(p, close) && p.tok.t != T_EOF {
        let pos = p.tok.start;
        if eat(p, es, P_ELLIPSIS) {
            let t = parse_binding_target(p, es);
            p.stk.push(node2(p, N_REST, pos, t, -1));
        } else {
            let t = parse_binding_target(p, es);
            if eat(p, es, P_ASSIGN) {
                let d = parse_assign(p, es);
                p.stk.push(node2(p, N_ASSIGN_PAT, pos, t, d));
            } else {
                p.stk.push(t);
            }
        }
        if !eat(p, es, P_COMMA) { break; }
    }
    expect(p, es, close);
}

recursive fn parse_binding_target(p: Ps&, es: Es&) -> i64 {
    if is_p(p, P_LBRACK) || is_p(p, P_LBRACE) {
        let e = parse_primary(p, es);
        return to_pattern(p, e, true);
    }
    return binding_ident(p, es);
}

recursive fn parse_conditional(p: Ps&, es: Es&) -> i64 {
    let pos = p.tok.start;
    let test = parse_binary(p, es, 0);
    if !is_p(p, P_QUESTION) { return test; }
    next(p, es);
    let no_in = p.no_in;
    p.no_in = false;
    let cons = parse_assign(p, es);
    p.no_in = no_in;
    expect(p, es, P_COLON);
    let alt = parse_assign(p, es);
    return node3(p, N_COND, pos, test, cons, alt);
}

// Binary precedence (higher binds tighter); 0 = not a binary op.
fn bin_prec(p: const Ps&, es: const Es&) -> i64 {
    if p.tok.t == T_IDENT {
        if p.tok.escaped { return 0; }
        if str_eq_ascii(es, p.tok.sv, "instanceof") { return 10; }
        if str_eq_ascii(es, p.tok.sv, "in") && !p.no_in { return 10; }
        return 0;
    }
    if p.tok.t != T_PUNCT { return 0; }
    match p.tok.p {
        P_QQ => 1,
        P_OROR => 2,
        P_ANDAND => 3,
        P_PIPE => 4,
        P_CARET => 5,
        P_AMP => 6,
        P_EQ, P_NE, P_SEQ, P_SNE => 7,
        P_LT, P_GT, P_LE, P_GE => 10,
        P_SHL, P_SAR, P_SHR => 11,
        P_PLUS, P_MINUS => 12,
        P_STAR, P_SLASH, P_PERCENT => 13,
        P_STARSTAR => 14,
        _ => 0,
    }
}
// Operator code for binary: punct code, or 100 instanceof, 101 in.
const BOP_INSTANCEOF: i64 = 100;
const BOP_IN: i64 = 101;

recursive fn parse_binary(p: Ps&, es: Es&, min_prec: i64) -> i64 {
    let pos = p.tok.start;
    var left = parse_unary(p, es);
    loop {
        let prec = bin_prec(p, es);
        if prec == 0 || prec <= min_prec { break; }
        var op: i64 = 0;
        if p.tok.t == T_IDENT {
            if str_eq_ascii(es, p.tok.sv, "instanceof") { op = BOP_INSTANCEOF; } else { op = BOP_IN; }
        } else { op = p.tok.p; }
        next(p, es);
        var right: i64 = -1;
        if op == P_STARSTAR { right = parse_binary(p, es, prec - 1); } // right assoc
        else { right = parse_binary(p, es, prec); }
        if op == P_OROR || op == P_ANDAND || op == P_QQ {
            left = node3(p, N_LOGICAL, pos, op, left, right);
        } else {
            left = node3(p, N_BINARY, pos, op, left, right);
        }
    }
    return left;
}

recursive fn parse_unary(p: Ps&, es: Es&) -> i64 {
    let pos = p.tok.start;
    if p.tok.t == T_PUNCT {
        let c = p.tok.p;
        if c == P_BANG || c == P_TILDE || c == P_PLUS || c == P_MINUS {
            next(p, es);
            let x = parse_unary(p, es);
            return node2(p, N_UNARY, pos, c, x);
        }
        if c == P_INC || c == P_DEC {
            next(p, es);
            let x = parse_unary(p, es);
            let id = node2(p, N_UPDATE, pos, c, x);
            p.nodes[id].f = 1;
            return id;
        }
    }
    if p.tok.t == T_IDENT && !p.tok.escaped {
        var op: i64 = 0;
        if str_eq_ascii(es, p.tok.sv, "typeof") { op = 200; }
        else if str_eq_ascii(es, p.tok.sv, "void") { op = 201; }
        else if str_eq_ascii(es, p.tok.sv, "delete") { op = 202; }
        else if str_eq_ascii(es, p.tok.sv, "await") && in_async(p) { op = 203; }
        if op != 0 {
            next(p, es);
            let x = parse_unary(p, es);
            if op == 203 && (p.in_func_flags & FN_MODULE) != 0 { p.tla = true; }
            if op == 203 { return node2(p, N_AWAIT, pos, x, -1); }
            return node2(p, N_UNARY, pos, op, x);
        }
    }
    let e = parse_postfix(p, es);
    if is_p(p, P_STARSTAR) {
        // handled in binary
    }
    return e;
}

recursive fn parse_postfix(p: Ps&, es: Es&) -> i64 {
    let pos = p.tok.start;
    let e = parse_lhs(p, es);
    if p.tok.t == T_PUNCT && (p.tok.p == P_INC || p.tok.p == P_DEC) && !p.tok.nl {
        let c = p.tok.p;
        next(p, es);
        return node2(p, N_UPDATE, pos, c, e);
    }
    return e;
}

recursive fn parse_args(p: Ps&, es: Es&) -> i64, i64 {
    // current token is '(' already consumed by caller
    let mark = p.stk.len;
    let no_in = p.no_in;
    p.no_in = false;
    while !is_p(p, P_RPAREN) && p.tok.t != T_EOF {
        let pos = p.tok.start;
        if eat(p, es, P_ELLIPSIS) {
            let x = parse_assign(p, es);
            p.stk.push(node2(p, N_SPREAD, pos, x, -1));
        } else {
            p.stk.push(parse_assign(p, es));
        }
        if !eat(p, es, P_COMMA) { break; }
    }
    p.no_in = no_in;
    expect(p, es, P_RPAREN);
    return take_list(p, mark);
}

recursive fn parse_template(p: Ps&, es: Es&, pos: i64) -> i64 {
    // current token is a T_TEMPLATE chunk
    let qmark = p.stk.len;
    var count = 0;
    loop {
        let q = node(p, N_STR, p.tok.start);
        p.nodes[q].a = p.tok.sv;
        p.nodes[q].b = p.tok.raw;
        if p.tok.bad { p.nodes[q].f = 1; }
        p.stk.push(q);
        count += 1;
        if p.tok.tail { next(p, es); break; }
        next(p, es);
        let no_in = p.no_in;
        p.no_in = false;
        let e = parse_expression(p, es);
        p.no_in = no_in;
        p.stk.push(e);
        if !is_p(p, P_RBRACE) { ps_error(p, "Unterminated template literal"); break; }
        lex_template_cont(p, es);
        if p.err { break; }
    }
    // stk holds q0 e0 q1 e1 ... qn ; split into two lists
    let total = p.stk.len - qmark;
    let qs = p.lists.len;
    var i = 0;
    while i < total { p.lists.push(p.stk[qmark + i]); i += 2; }
    let es_start = p.lists.len;
    i = 1;
    while i < total { p.lists.push(p.stk[qmark + i]); i += 2; }
    p.stk.resize(qmark, 0);
    let id = node(p, N_TEMPLATE, pos);
    p.nodes[id].a = qs;
    p.nodes[id].b = count;
    p.nodes[id].c = es_start;
    p.nodes[id].d = count - 1;
    return id;
}

recursive fn parse_lhs(p: Ps&, es: Es&) -> i64 {
    let pos = p.tok.start;
    var e: i64 = -1;
    if is_kw(p, es, "new") {
        next(p, es);
        if is_p(p, P_DOT) {
            next(p, es);
            if !is_kw(p, es, "target") { ps_error(p, "Unexpected token"); }
            next(p, es);
            e = node(p, N_NEW_TARGET, pos);
        } else {
            // new callee: member expression without call
            let callee = parse_new_callee(p, es);
            var as_: i64 = 0;
            var an: i64 = 0;
            if eat(p, es, P_LPAREN) {
                let s, n = parse_args(p, es);
                as_ = s; an = n;
            } else {
                as_ = p.lists.len;
            }
            e = node3(p, N_NEW, pos, callee, as_, an);
        }
    } else {
        e = parse_primary(p, es);
    }
    return parse_call_tail(p, es, e, pos, false);
}

recursive fn parse_new_callee(p: Ps&, es: Es&) -> i64 {
    let pos = p.tok.start;
    var e: i64 = -1;
    if is_kw(p, es, "new") {
        next(p, es);
        if is_p(p, P_DOT) {
            next(p, es); next(p, es);
            e = node(p, N_NEW_TARGET, pos);
        } else {
            let callee = parse_new_callee(p, es);
            var as_: i64 = p.lists.len;
            var an: i64 = 0;
            if eat(p, es, P_LPAREN) {
                let s, n = parse_args(p, es);
                as_ = s; an = n;
            }
            e = node3(p, N_NEW, pos, callee, as_, an);
        }
    } else {
        e = parse_primary(p, es);
    }
    loop {
        if eat(p, es, P_DOT) {
            e = parse_dot_name(p, es, e, pos, 0);
        } else if is_p(p, P_LBRACK) {
            next(p, es);
            let no_in = p.no_in;
            p.no_in = false;
            let x = parse_expression(p, es);
            p.no_in = no_in;
            expect(p, es, P_RBRACK);
            e = node2(p, N_INDEX, pos, e, x);
        } else if p.tok.t == T_TEMPLATE {
            let t = parse_template(p, es, p.tok.start);
            e = node2(p, N_TAGGED, pos, e, t);
        } else { break; }
    }
    return e;
}

fn parse_dot_name(p: Ps&, es: Es&, obj: i64, pos: i64, f: i64) -> i64 {
    if p.tok.t != T_IDENT && p.tok.t != T_PRIVATE { ps_error(p, "Unexpected token"); return obj; }
    let name = p.tok.sv;
    next(p, es);
    let id = node2(p, N_DOT, pos, obj, name);
    p.nodes[id].f = f;
    return id;
}

recursive fn parse_call_tail(p: Ps&, es: Es&, start: i64, pos: i64, no_call: bool) -> i64 {
    var e = start;
    var chain = false;
    loop {
        if eat(p, es, P_DOT) {
            e = parse_dot_name(p, es, e, pos, 0);
        } else if is_p(p, P_QDOT) {
            next(p, es);
            chain = true;
            if eat(p, es, P_LPAREN) {
                let s, n = parse_args(p, es);
                e = node3(p, N_CALL, pos, e, s, n);
                p.nodes[e].f = 1;
            } else if eat(p, es, P_LBRACK) {
                let no_in = p.no_in;
                p.no_in = false;
                let x = parse_expression(p, es);
                p.no_in = no_in;
                expect(p, es, P_RBRACK);
                e = node2(p, N_INDEX, pos, e, x);
                p.nodes[e].f = 1;
            } else {
                e = parse_dot_name(p, es, e, pos, 1);
            }
        } else if is_p(p, P_LBRACK) {
            next(p, es);
            let no_in = p.no_in;
            p.no_in = false;
            let x = parse_expression(p, es);
            p.no_in = no_in;
            expect(p, es, P_RBRACK);
            e = node2(p, N_INDEX, pos, e, x);
        } else if !no_call && is_p(p, P_LPAREN) {
            next(p, es);
            let s, n = parse_args(p, es);
            e = node3(p, N_CALL, pos, e, s, n);
        } else if p.tok.t == T_TEMPLATE {
            let t = parse_template(p, es, p.tok.start);
            e = node2(p, N_TAGGED, pos, e, t);
        } else {
            break;
        }
    }
    if chain { e = node2(p, N_CHAIN, pos, e, -1); }
    return e;
}

recursive fn parse_property_name(p: Ps&, es: Es&) -> i64, bool {
    let pos = p.tok.start;
    if is_p(p, P_LBRACK) {
        next(p, es);
        let e = parse_assign(p, es);
        expect(p, es, P_RBRACK);
        return e, true;
    }
    if p.tok.t == T_IDENT || p.tok.t == T_STR || p.tok.t == T_PRIVATE {
        let a = p.tok.sv;
        next(p, es);
        let id = node(p, N_STR, pos);
        p.nodes[id].a = a;
        return id, false;
    }
    if p.tok.t == T_NUM {
        let n = p.tok.n;
        var big: i64 = -1;
        if p.tok.big { big = p.tok.sv; }
        next(p, es);
        let id = node(p, N_NUM, pos);
        p.nodes[id].n = n;
        p.nodes[id].a = big;
        return id, false;
    }
    ps_error(p, "Unexpected token");
    return node(p, N_STR, pos), false;
}

recursive fn parse_method(p: Ps&, es: Es&, pos: i64, flags: i64, name: i64) -> i64 {
    let fi = p.funcs.len;
    p.funcs.push(FnRec { flags: flags | FN_METHOD, name: name, src_start: pos + p.base });
    let saved = p.in_func_flags;
    p.in_func_flags = flags;
    expect(p, es, P_LPAREN);
    let mark = p.stk.len;
    parse_params_until(p, es, P_RPAREN);
    let ps, pn = take_list(p, mark);
    p.funcs[fi].params = ps;
    p.funcs[fi].nparams = pn;
    let tmp_9 = param_length(p, ps, pn);
    p.funcs[fi].length = tmp_9;
    parse_function_body(p, es, fi);
    p.in_func_flags = saved;
    p.funcs[fi].src_end = p.prev_end + p.base;
    let id = node(p, N_FUNC, pos);
    p.nodes[id].a = fi;
    return id;
}

fn key_name_atom(p: const Ps&, key: i64, computed: bool) -> i64 {
    if computed { return -1; }
    if p.nodes[key].k == N_STR { return p.nodes[key].a; }
    return -1;
}

recursive fn parse_object(p: Ps&, es: Es&) -> i64 {
    let pos = p.tok.start;
    next(p, es); // {
    let mark = p.stk.len;
    let no_in = p.no_in;
    p.no_in = false;
    while !is_p(p, P_RBRACE) && p.tok.t != T_EOF {
        let ppos = p.tok.start;
        let pr = node(p, N_PROP, ppos);
        p.nodes[pr].c = PK_INIT;
        if eat(p, es, P_ELLIPSIS) {
            p.nodes[pr].c = PK_SPREAD;
            let tmp_10 = parse_assign(p, es);
            p.nodes[pr].b = tmp_10;
            p.stk.push(pr);
            if !eat(p, es, P_COMMA) { break; }
            continue;
        }
        var flags: i64 = 0;
        var kind = PK_INIT;
        // modifiers: get/set/async/*
        if eat(p, es, P_STAR) { flags = FN_GEN; kind = PK_METHOD; }
        else if (is_kw(p, es, "get") || is_kw(p, es, "set") || is_kw(p, es, "async")) {
            let st = save(p);
            let which = p.tok.sv;
            next(p, es);
            if is_p(p, P_COLON) || is_p(p, P_LPAREN) || is_p(p, P_COMMA) || is_p(p, P_RBRACE) || is_p(p, P_ASSIGN) || (p.tok.nl && str_eq_ascii(es, which, "async")) {
                restore(p, st);
            } else {
                if str_eq_ascii(es, which, "get") { kind = PK_GET; }
                else if str_eq_ascii(es, which, "set") { kind = PK_SET; }
                else {
                    flags = FN_ASYNC; kind = PK_METHOD;
                    if eat(p, es, P_STAR) { flags = flags | FN_GEN; }
                }
            }
        }
        let key_tok_t = p.tok.t;
        let key_atom = p.tok.sv;
        let key_pos = p.tok.start;
        let key, computed = parse_property_name(p, es);
        p.nodes[pr].a = key;
        if computed { p.nodes[pr].f = PF_COMPUTED; }
        if kind == PK_GET || kind == PK_SET {
            var fl = FN_GETTER;
            if kind == PK_SET { fl = FN_SETTER; }
            let tmp_11 = parse_method(p, es, ppos, fl, key_name_atom(p, key, computed));
            p.nodes[pr].b = tmp_11;
            p.nodes[pr].c = kind;
        } else if kind == PK_METHOD || is_p(p, P_LPAREN) {
            let tmp_12 = parse_method(p, es, ppos, flags, key_name_atom(p, key, computed));
            p.nodes[pr].b = tmp_12;
            p.nodes[pr].c = PK_INIT;
            p.nodes[pr].d = 1; // method
        } else if eat(p, es, P_COLON) {
            let tmp_13 = parse_assign(p, es);
            p.nodes[pr].b = tmp_13;
        } else if key_tok_t == T_IDENT && !computed {
            // shorthand
            let ident = node(p, N_IDENT, key_pos);
            p.nodes[ident].a = key_atom;
            p.nodes[pr].b = ident;
            p.nodes[pr].f = PF_SHORTHAND;
            if is_p(p, P_ASSIGN) {
                next(p, es);
                p.nodes[pr].c = PK_SHORTHAND_INIT;
                let tmp_14 = parse_assign(p, es);
                p.nodes[pr].d = tmp_14;
            }
        } else {
            ps_error(p, "Unexpected token");
        }
        finish(p, pr);
        p.stk.push(pr);
        if !eat(p, es, P_COMMA) { break; }
    }
    p.no_in = no_in;
    expect(p, es, P_RBRACE);
    let s, n = take_list(p, mark);
    return node2(p, N_OBJECT, pos, s, n);
}

recursive fn parse_function_expr(p: Ps&, es: Es&, pos: i64, flags: i64, decl: bool) -> i64 {
    // current token after 'function'
    var fl = flags;
    if eat(p, es, P_STAR) { fl = fl | FN_GEN; }
    var name: i64 = -1;
    if p.tok.t == T_IDENT && !is_p(p, P_LPAREN) {
        name = p.tok.sv;
        next(p, es);
    }
    let fi = p.funcs.len;
    if !decl && name >= 0 { fl = fl | FN_EXPR; }
    if decl { fl = fl | FN_DECL; }
    p.funcs.push(FnRec { flags: fl, name: name, src_start: pos + p.base });
    let saved = p.in_func_flags;
    p.in_func_flags = fl;
    expect(p, es, P_LPAREN);
    let mark = p.stk.len;
    parse_params_until(p, es, P_RPAREN);
    let ps, pn = take_list(p, mark);
    p.funcs[fi].params = ps;
    p.funcs[fi].nparams = pn;
    let tmp_15 = param_length(p, ps, pn);
    p.funcs[fi].length = tmp_15;
    parse_function_body(p, es, fi);
    p.in_func_flags = saved;
    p.funcs[fi].src_end = p.prev_end + p.base;
    let id = node(p, N_FUNC, pos);
    p.nodes[id].a = fi;
    return id;
}

recursive fn parse_function_body(p: Ps&, es: Es&, fi: i64) {
    expect(p, es, P_LBRACE);
    let mark = p.stk.len;
    let no_in = p.no_in;
    p.no_in = false;
    var directive = true;
    while !is_p(p, P_RBRACE) && p.tok.t != T_EOF {
        if directive && p.tok.t == T_STR {
            if str_eq_ascii(es, p.tok.sv, "use strict") { p.funcs[fi].flags = p.funcs[fi].flags | FN_STRICT; }
        } else { directive = false; }
        p.stk.push(parse_statement(p, es));
    }
    p.no_in = no_in;
    expect(p, es, P_RBRACE);
    let s, n = take_list(p, mark);
    p.funcs[fi].body = s;
    p.funcs[fi].nbody = n;
}

recursive fn parse_class(p: Ps&, es: Es&, decl: bool) -> i64 {
    let pos = p.tok.start;
    next(p, es); // class
    var name: i64 = -1;
    if p.tok.t == T_IDENT && !is_kw(p, es, "extends") {
        name = p.tok.sv;
        next(p, es);
    }
    var sup: i64 = -1;
    if eat_kw(p, es, "extends") {
        sup = parse_lhs(p, es);
    }
    expect(p, es, P_LBRACE);
    let mark = p.stk.len;
    let saved = p.in_func_flags;
    while !is_p(p, P_RBRACE) && p.tok.t != T_EOF {
        if eat(p, es, P_SEMI) { continue; }
        let mpos = p.tok.start;
        let m = node(p, N_CMEMBER, mpos);
        var is_static = false;
        var kind = CM_METHOD;
        var flags: i64 = 0;
        if is_kw(p, es, "static") {
            let st = save(p);
            next(p, es);
            if is_p(p, P_LPAREN) || is_p(p, P_ASSIGN) || is_p(p, P_SEMI) || is_p(p, P_RBRACE) { restore(p, st); }
            else if is_p(p, P_LBRACE) {
                // static block
                let fi = p.funcs.len;
                p.funcs.push(FnRec { flags: FN_METHOD, src_start: mpos + p.base });
                p.in_func_flags = FN_METHOD;
                parse_function_body(p, es, fi);
                p.in_func_flags = saved;
                p.funcs[fi].src_end = p.prev_end + p.base;
                let fnode = node(p, N_FUNC, mpos);
                p.nodes[fnode].a = fi;
                p.nodes[m].b = fnode;
                p.nodes[m].c = CM_STATIC_BLOCK;
                p.nodes[m].f = 1;
                p.stk.push(m);
                continue;
            } else { is_static = true; }
        }
        if eat(p, es, P_STAR) { flags = FN_GEN; }
        else if is_kw(p, es, "get") || is_kw(p, es, "set") || is_kw(p, es, "async") {
            let st = save(p);
            let which = p.tok.sv;
            next(p, es);
            if is_p(p, P_LPAREN) || is_p(p, P_ASSIGN) || is_p(p, P_SEMI) || is_p(p, P_RBRACE) || p.tok.nl {
                restore(p, st);
            } else if str_eq_ascii(es, which, "get") { kind = CM_GET; }
            else if str_eq_ascii(es, which, "set") { kind = CM_SET; }
            else {
                flags = FN_ASYNC;
                if eat(p, es, P_STAR) { flags = flags | FN_GEN; }
            }
        }
        let key_is_private = p.tok.t == T_PRIVATE;
        let key, computed = parse_property_name(p, es);
        p.nodes[m].a = key;
        var mf: i64 = 0;
        if is_static { mf = mf | 1; }
        if computed { mf = mf | 2; }
        if key_is_private { mf = mf | 4; }
        p.nodes[m].f = mf;
        let kname = key_name_atom(p, key, computed);
        if is_p(p, P_LPAREN) {
            var fl = flags;
            if kind == CM_GET { fl = fl | FN_GETTER; }
            if kind == CM_SET { fl = fl | FN_SETTER; }
            let is_ctor = !is_static && !computed && kind == CM_METHOD && kname >= 0 && str_eq_ascii(es, kname, "constructor");
            if is_ctor {
                fl = fl | FN_CTOR;
                if sup >= 0 { fl = fl | FN_DERIVED; }
            }
            let tmp_16 = parse_method(p, es, mpos, fl, kname);
            p.nodes[m].b = tmp_16;
            p.nodes[m].c = kind;
            if is_ctor { p.nodes[m].d = 1; }
        } else {
            // field
            p.nodes[m].c = CM_FIELD;
            if eat(p, es, P_ASSIGN) {
                let fi = p.funcs.len;
                p.funcs.push(FnRec { flags: FN_METHOD | FN_FIELD_INIT | FN_EXPR_BODY, src_start: p.tok.start + p.base });
                p.in_func_flags = FN_METHOD;
                let e = parse_assign(p, es);
                p.in_func_flags = saved;
                p.funcs[fi].expr = e;
                p.funcs[fi].src_end = p.prev_end + p.base;
                let fnode = node(p, N_FUNC, mpos);
                p.nodes[fnode].a = fi;
                p.nodes[m].b = fnode;
            }
            semicolon(p, es);
        }
        finish(p, m);
        p.stk.push(m);
    }
    expect(p, es, P_RBRACE);
    let s, n = take_list(p, mark);
    let id = node(p, N_CLASS, pos);
    p.nodes[id].a = name;
    p.nodes[id].b = sup;
    p.nodes[id].c = s;
    p.nodes[id].d = n;
    p.nodes[id].n = (pos + p.base) as f64;
    return id;
}

recursive fn parse_primary(p: Ps&, es: Es&) -> i64 {
    let pos = p.tok.start;
    let t = p.tok.t;
    if t == T_NUM {
        let id = node(p, N_NUM, pos);
        p.nodes[id].n = p.tok.n;
        if p.tok.big { p.nodes[id].a = p.tok.sv; }
        next(p, es);
        finish(p, id);
        return id;
    }
    if t == T_STR {
        let id = node(p, N_STR, pos);
        p.nodes[id].a = p.tok.sv;
        next(p, es);
        finish(p, id);
        return id;
    }
    if t == T_TEMPLATE {
        return parse_template(p, es, pos);
    }
    if t == T_PUNCT {
        let c = p.tok.p;
        if c == P_LPAREN {
            next(p, es);
            let no_in = p.no_in;
            p.no_in = false;
            let e = parse_expression(p, es);
            p.no_in = no_in;
            expect(p, es, P_RPAREN);
            return node2(p, N_PAREN, pos, e, -1);
        }
        if c == P_LBRACK {
            next(p, es);
            let mark = p.stk.len;
            let no_in = p.no_in;
            p.no_in = false;
            while !is_p(p, P_RBRACK) && p.tok.t != T_EOF {
                if is_p(p, P_COMMA) { next(p, es); p.stk.push(-1); continue; }
                let epos = p.tok.start;
                if eat(p, es, P_ELLIPSIS) {
                    let x = parse_assign(p, es);
                    p.stk.push(node2(p, N_SPREAD, epos, x, -1));
                } else {
                    p.stk.push(parse_assign(p, es));
                }
                if !is_p(p, P_RBRACK) { expect(p, es, P_COMMA); }
            }
            p.no_in = no_in;
            expect(p, es, P_RBRACK);
            let s, n = take_list(p, mark);
            return node2(p, N_ARRAY, pos, s, n);
        }
        if c == P_LBRACE { return parse_object(p, es); }
        if c == P_SLASH || c == P_SLASH_ASSIGN {
            lex_regex(p, es);
            let id = node(p, N_REGEX, pos);
            p.nodes[id].a = p.tok.sv;
            p.nodes[id].b = p.tok.raw;
            next(p, es);
            finish(p, id);
            return id;
        }
        ps_error(p, "Unexpected token");
        return node(p, N_UNDEF_LIT, pos);
    }
    if t == T_IDENT {
        let a = p.tok.sv;
        if !p.tok.escaped {
            if str_eq_ascii(es, a, "function") {
                next(p, es);
                return parse_function_expr(p, es, pos, 0, false);
            }
            if str_eq_ascii(es, a, "async") {
                let st = save(p);
                next(p, es);
                if is_kw(p, es, "function") && !p.tok.nl {
                    next(p, es);
                    return parse_function_expr(p, es, pos, FN_ASYNC, false);
                }
                restore(p, st);
            }
            if str_eq_ascii(es, a, "class") { return parse_class(p, es, false); }
            if str_eq_ascii(es, a, "this") { next(p, es); return node(p, N_THIS, pos); }
            if str_eq_ascii(es, a, "null") { next(p, es); return node(p, N_NULL, pos); }
            if str_eq_ascii(es, a, "true") { next(p, es); return node(p, N_TRUE, pos); }
            if str_eq_ascii(es, a, "false") { next(p, es); return node(p, N_FALSE, pos); }
            if str_eq_ascii(es, a, "super") { next(p, es); return node(p, N_SUPER, pos); }
            if str_eq_ascii(es, a, "new") { return parse_lhs(p, es); }
            if str_eq_ascii(es, a, "import") {
                next(p, es);
                var hidden: const u8[:] = "%import";
                if eat(p, es, P_DOT) {
                    if !p.module { ps_error(p, "Cannot use 'import.meta' outside a module"); }
                    if !is_kw(p, es, "meta") { ps_error(p, "Unexpected token"); }
                    next(p, es);
                    hidden = "%meta";
                } else if !is_p(p, P_LPAREN) { ps_error(p, "Unexpected token"); }
                let id = node(p, N_IDENT, pos);
                let h = atom(es, hidden);
                p.nodes[id].a = h;
                return id;
            }
            if reserved_word(es, a) {
                ps_error(p, "Unexpected token");
                return node(p, N_UNDEF_LIT, pos);
            }
        }
        next(p, es);
        let id = node(p, N_IDENT, pos);
        p.nodes[id].a = a;
        return id;
    }
    if t == T_PRIVATE {
        // `#x in obj`
        let id = node(p, N_STR, pos);
        p.nodes[id].a = p.tok.sv;
        next(p, es);
        return id;
    }
    if t == T_EOF { ps_error(p, "Unexpected end of input"); }
    else { ps_error(p, "Unexpected token"); }
    return node(p, N_UNDEF_LIT, pos);
}

// ---------------------------------------------------------------------------
// Statements

recursive fn parse_var(p: Ps&, es: Es&, kind: i64, pos: i64) -> i64 {
    // current token after var/let/const
    let mark = p.stk.len;
    loop {
        let dpos = p.tok.start;
        let target = parse_binding_target(p, es);
        var init: i64 = -1;
        if eat(p, es, P_ASSIGN) { init = parse_assign(p, es); }
        p.stk.push(node2(p, N_DECL, dpos, target, init));
        if !eat(p, es, P_COMMA) { break; }
    }
    let s, n = take_list(p, mark);
    return node3(p, N_VAR, pos, kind, s, n);
}

fn let_starts_decl(p: Ps&, es: Es&) -> bool {
    // current token is 'let'
    let st = save(p);
    next(p, es);
    let r = (p.tok.t == T_IDENT && !is_kw(p, es, "in") && !is_kw(p, es, "instanceof")) || is_p(p, P_LBRACK) || is_p(p, P_LBRACE);
    restore(p, st);
    return r;
}

recursive fn parse_block_body(p: Ps&, es: Es&) -> i64, i64 {
    expect(p, es, P_LBRACE);
    let mark = p.stk.len;
    while !is_p(p, P_RBRACE) && p.tok.t != T_EOF {
        p.stk.push(parse_statement(p, es));
    }
    expect(p, es, P_RBRACE);
    return take_list(p, mark);
}

recursive fn parse_statement(p: Ps&, es: Es&) -> i64 {
    let pos = p.tok.start;
    if p.tok.t == T_PUNCT {
        if p.tok.p == P_LBRACE {
            let s, n = parse_block_body(p, es);
            return node2(p, N_BLOCK, pos, s, n);
        }
        if p.tok.p == P_SEMI { next(p, es); return node(p, N_EMPTY, pos); }
    }
    if p.tok.t == T_IDENT && !p.tok.escaped {
        let a = p.tok.sv;
        if str_eq_ascii(es, a, "var") { next(p, es); let v = parse_var(p, es, 0, pos); semicolon(p, es); finish(p, v); return v; }
        if str_eq_ascii(es, a, "const") { next(p, es); let v = parse_var(p, es, 2, pos); semicolon(p, es); finish(p, v); return v; }
        if str_eq_ascii(es, a, "let") && let_starts_decl(p, es) { next(p, es); let v = parse_var(p, es, 1, pos); semicolon(p, es); finish(p, v); return v; }
        if str_eq_ascii(es, a, "function") {
            next(p, es);
            let f = parse_function_expr(p, es, pos, 0, true);
            p.nodes[f].k = N_FUNC_DECL;
            return f;
        }
        if str_eq_ascii(es, a, "async") {
            let st = save(p);
            next(p, es);
            if is_kw(p, es, "function") && !p.tok.nl {
                next(p, es);
                let f = parse_function_expr(p, es, pos, FN_ASYNC, true);
                p.nodes[f].k = N_FUNC_DECL;
                return f;
            }
            restore(p, st);
        }
        if str_eq_ascii(es, a, "class") {
            let c = parse_class(p, es, true);
            return node2(p, N_CLASS_DECL, pos, c, -1);
        }
        if str_eq_ascii(es, a, "if") {
            next(p, es);
            expect(p, es, P_LPAREN);
            let test = parse_expression(p, es);
            expect(p, es, P_RPAREN);
            let cons = parse_statement(p, es);
            var alt: i64 = -1;
            if eat_kw(p, es, "else") { alt = parse_statement(p, es); }
            return node3(p, N_IF, pos, test, cons, alt);
        }
        if str_eq_ascii(es, a, "return") {
            next(p, es);
            var x: i64 = -1;
            if !is_p(p, P_SEMI) && !is_p(p, P_RBRACE) && p.tok.t != T_EOF && !p.tok.nl { x = parse_expression(p, es); }
            semicolon(p, es);
            return node2(p, N_RETURN, pos, x, -1);
        }
        if str_eq_ascii(es, a, "while") {
            next(p, es);
            expect(p, es, P_LPAREN);
            let test = parse_expression(p, es);
            expect(p, es, P_RPAREN);
            let body = parse_statement(p, es);
            return node2(p, N_WHILE, pos, test, body);
        }
        if str_eq_ascii(es, a, "do") {
            next(p, es);
            let body = parse_statement(p, es);
            expect_kw(p, es, "while");
            expect(p, es, P_LPAREN);
            let test = parse_expression(p, es);
            expect(p, es, P_RPAREN);
            eat(p, es, P_SEMI);
            return node2(p, N_DO, pos, body, test);
        }
        if str_eq_ascii(es, a, "for") { return parse_for(p, es, pos); }
        if str_eq_ascii(es, a, "break") || str_eq_ascii(es, a, "continue") {
            let is_break = str_eq_ascii(es, a, "break");
            next(p, es);
            var label: i64 = -1;
            if p.tok.t == T_IDENT && !p.tok.nl && !reserved_word(es, p.tok.sv) { label = p.tok.sv; next(p, es); }
            semicolon(p, es);
            if is_break { return node2(p, N_BREAK, pos, label, -1); }
            return node2(p, N_CONTINUE, pos, label, -1);
        }
        if str_eq_ascii(es, a, "throw") {
            next(p, es);
            if p.tok.nl { ps_error(p, "Illegal newline after throw"); }
            let x = parse_expression(p, es);
            semicolon(p, es);
            return node2(p, N_THROW, pos, x, -1);
        }
        if str_eq_ascii(es, a, "try") {
            next(p, es);
            let bs, bn = parse_block_body(p, es);
            let blk = node2(p, N_BLOCK, pos, bs, bn);
            var param: i64 = -1;
            var handler: i64 = -1;
            var fin: i64 = -1;
            if eat_kw(p, es, "catch") {
                if eat(p, es, P_LPAREN) {
                    param = parse_binding_target(p, es);
                    expect(p, es, P_RPAREN);
                }
                let hpos = p.tok.start;
                let hs, hn = parse_block_body(p, es);
                handler = node2(p, N_BLOCK, hpos, hs, hn);
            }
            if eat_kw(p, es, "finally") {
                let fpos = p.tok.start;
                let fs, fnn = parse_block_body(p, es);
                fin = node2(p, N_BLOCK, fpos, fs, fnn);
            }
            if handler < 0 && fin < 0 { ps_error(p, "Missing catch or finally after try"); }
            let id = node3(p, N_TRY, pos, blk, param, handler);
            p.nodes[id].d = fin;
            return id;
        }
        if str_eq_ascii(es, a, "switch") {
            next(p, es);
            expect(p, es, P_LPAREN);
            let disc = parse_expression(p, es);
            expect(p, es, P_RPAREN);
            expect(p, es, P_LBRACE);
            let mark = p.stk.len;
            while !is_p(p, P_RBRACE) && p.tok.t != T_EOF {
                let cpos = p.tok.start;
                var test: i64 = -1;
                if eat_kw(p, es, "case") { test = parse_expression(p, es); }
                else { expect_kw(p, es, "default"); }
                expect(p, es, P_COLON);
                let smark = p.stk.len;
                while !is_p(p, P_RBRACE) && !is_kw(p, es, "case") && !is_kw(p, es, "default") && p.tok.t != T_EOF {
                    p.stk.push(parse_statement(p, es));
                }
                let ss, sn = take_list(p, smark);
                p.stk.push(node3(p, N_CASE, cpos, test, ss, sn));
            }
            expect(p, es, P_RBRACE);
            let s, n = take_list(p, mark);
            return node3(p, N_SWITCH, pos, disc, s, n);
        }
        if str_eq_ascii(es, a, "debugger") { next(p, es); semicolon(p, es); return node(p, N_DEBUGGER, pos); }
        if str_eq_ascii(es, a, "with") { 
            next(p, es);
            expect(p, es, P_LPAREN);
            let obj = parse_expression(p, es);
            expect(p, es, P_RPAREN);
            let body = parse_statement(p, es);
            return node2(p, N_WITH, pos, obj, body);
        }
        if str_eq_ascii(es, a, "import") || str_eq_ascii(es, a, "export") {
            let st = save(p);
            next(p, es);
            if !(is_p(p, P_LPAREN) || is_p(p, P_DOT)) {
                if !p.module {
                    if str_eq_ascii(es, a, "import") { ps_error(p, "Cannot use import statement outside a module"); }
                    else { ps_error(p, "Unexpected token 'export'"); }
                    return node(p, N_EMPTY, pos);
                }
                if str_eq_ascii(es, a, "import") { parse_import(p, es); return node(p, N_EMPTY, pos); }
                return parse_export(p, es, pos);
            }
            restore(p, st);
        }
        // labeled statement
        if !reserved_word(es, a) {
            let st = save(p);
            next(p, es);
            if is_p(p, P_COLON) {
                next(p, es);
                let body = parse_statement(p, es);
                return node2(p, N_LABELED, pos, a, body);
            }
            restore(p, st);
        }
    }
    let e = parse_expression(p, es);
    semicolon(p, es);
    let id = node2(p, N_EXPR, pos, e, -1);
    return id;
}

recursive fn parse_for(p: Ps&, es: Es&, pos: i64) -> i64 {
    next(p, es); // for
    var is_await = false;
    if is_kw(p, es, "await") { next(p, es); is_await = true; if (p.in_func_flags & FN_MODULE) != 0 { p.tla = true; } }
    expect(p, es, P_LPAREN);
    var init: i64 = -1;
    let ipos = p.tok.start;
    p.no_in = true;
    if is_p(p, P_SEMI) {
    } else if is_kw(p, es, "var") {
        next(p, es); init = parse_var(p, es, 0, ipos);
    } else if is_kw(p, es, "const") {
        next(p, es); init = parse_var(p, es, 2, ipos);
    } else if is_kw(p, es, "let") && let_starts_decl(p, es) {
        next(p, es); init = parse_var(p, es, 1, ipos);
    } else {
        init = parse_expression(p, es);
    }
    p.no_in = false;
    if is_kw(p, es, "of") || is_kw(p, es, "in") {
        let is_of = is_kw(p, es, "of");
        next(p, es);
        var left = init;
        if p.nodes[init].k != N_VAR { left = to_pattern(p, init, false); }
        var right: i64 = -1;
        if is_of { right = parse_assign(p, es); } else { right = parse_expression(p, es); }
        expect(p, es, P_RPAREN);
        let body = parse_statement(p, es);
        var k = N_FOR_IN;
        if is_of { k = N_FOR_OF; }
        let id = node3(p, k, pos, left, right, body);
        if is_await { p.nodes[id].f = 1; }
        return id;
    }
    expect(p, es, P_SEMI);
    var test: i64 = -1;
    if !is_p(p, P_SEMI) { test = parse_expression(p, es); }
    expect(p, es, P_SEMI);
    var update: i64 = -1;
    if !is_p(p, P_RPAREN) { update = parse_expression(p, es); }
    expect(p, es, P_RPAREN);
    let body = parse_statement(p, es);
    let id = node3(p, N_FOR, pos, init, test, update);
    p.nodes[id].d = body;
    return id;
}

// ---------------------------------------------------------------------------
// Modules

// The specifier string and perhaps `with {type: '...'}`. Returns its index in reqs / 2.
fn module_request(p: Ps&, es: Es&) -> i64 {
    if p.tok.t != T_STR { ps_error(p, "Unexpected token"); return 0; }
    let spec = p.tok.sv;
    next(p, es);
    var ty: i64 = -1;
    if is_kw(p, es, "with") || (is_kw(p, es, "assert") && !p.tok.nl) {
        next(p, es);
        expect(p, es, P_LBRACE);
        while !is_p(p, P_RBRACE) && p.tok.t != T_EOF && !p.err {
            next(p, es);
            expect(p, es, P_COLON);
            ty = p.tok.sv;
            next(p, es);
            if !eat(p, es, P_COMMA) { break; }
        }
        expect(p, es, P_RBRACE);
    }
    var i: i64 = 0;
    while i < p.reqs.len {
        if p.reqs[i] == spec && p.reqs[i + 1] == ty { return i / 2; }
        i += 2;
    }
    p.reqs.push(spec);
    p.reqs.push(ty);
    return i / 2;
}
// An identifier or string naming an export.
fn module_export_name(p: Ps&, es: Es&) -> i64 {
    if p.tok.t != T_IDENT && p.tok.t != T_STR { ps_error(p, "Unexpected token"); }
    let a = p.tok.sv;
    next(p, es);
    return intern(es, a);
}
fn module_local_name(p: Ps&, es: Es&) -> i64 { let b = binding_ident(p, es); return p.nodes[b].a; }
// The rest of a declaration after `import`.
fn parse_import(p: Ps&, es: Es&) {
    let mark = p.imps.len;
    if p.tok.t != T_STR {
        var more = true;
        if p.tok.t == T_IDENT {
            let local = module_local_name(p, es);
            p.imps.push(ImportRec { dep: -1, name: A_DEFAULT_NAME(es), local: local });
            more = eat(p, es, P_COMMA);
        }
        if more && eat(p, es, P_STAR) {
            expect_kw(p, es, "as");
            let local = module_local_name(p, es);
            p.imps.push(ImportRec { dep: -1, name: -1, local: local });
        } else if more {
            expect(p, es, P_LBRACE);
            while !is_p(p, P_RBRACE) && p.tok.t != T_EOF && !p.err {
                let st = save(p);
                let name = module_export_name(p, es);
                var local = name;
                if eat_kw(p, es, "as") { local = module_local_name(p, es); }
                else { restore(p, st); local = module_local_name(p, es); }
                p.imps.push(ImportRec { dep: -1, name: name, local: local });
                if !eat(p, es, P_COMMA) { break; }
            }
            expect(p, es, P_RBRACE);
        }
        expect_kw(p, es, "from");
    }
    let dep = module_request(p, es);
    for i in mark..p.imps.len { p.imps[i].dep = dep; }
    semicolon(p, es);
}
fn A_DEFAULT_NAME(es: Es&) -> i64 { return atom(es, "default"); }
// Export the local binding `local` as `name`.
fn export_local(p: Ps&, name: i64, local: i64, pos: i64) {
    let x = node(p, N_IDENT, pos);
    p.nodes[x].a = local;
    p.exps.push(ExportRec { name: name, get: p.funcs.len });
    p.funcs.push(FnRec { flags: FN_ARROW | FN_EXPR_BODY, expr: x, src_start: pos + p.base, src_end: pos + p.base });
}
fn export_pattern(p: Ps&, id: i64) {
    let n = p.nodes[id];
    match n.k {
        N_IDENT => { export_local(p, n.a, n.a, n.pos); },
        _ => { export_pattern_parts(p, id); },
    }
}
fn export_pattern_parts(p: Ps&, id: i64) {
    // every identifier bound by the pattern, through a worklist
    let mark = p.stk.len;
    p.stk.push(id);
    while p.stk.len > mark {
        let x = p.stk[p.stk.len - 1];
        p.stk.resize(p.stk.len - 1);
        if x < 0 { continue; }
        let n = p.nodes[x];
        match n.k {
            N_IDENT => { export_local(p, n.a, n.a, n.pos); },
            N_ASSIGN_PAT, N_REST => { p.stk.push(n.a); },
            N_ARRAY_PAT => { for i in n.b { p.stk.push(p.lists[n.a + n.b - 1 - i]); } },
            N_OBJ_PAT => { for i in n.b { let q = p.lists[n.a + n.b - 1 - i]; p.stk.push(p.nodes[q].b); } },
            _ => {},
        }
    }
}
// The rest of a declaration after `export`; returns the statement left to run.
recursive fn parse_export(p: Ps&, es: Es&, pos: i64) -> i64 {
    if eat(p, es, P_STAR) {
        var name: i64 = -1;
        if eat_kw(p, es, "as") { name = module_export_name(p, es); }
        expect_kw(p, es, "from");
        let dep = module_request(p, es);
        p.exps.push(ExportRec { name: name, dep: dep });
        semicolon(p, es);
        return node(p, N_EMPTY, pos);
    }
    if eat(p, es, P_LBRACE) {
        let mark = p.exps.len;
        while !is_p(p, P_RBRACE) && p.tok.t != T_EOF && !p.err {
            let local = module_export_name(p, es);
            var name = local;
            if eat_kw(p, es, "as") { name = module_export_name(p, es); }
            p.exps.push(ExportRec { name: name, imported: local });
            if !eat(p, es, P_COMMA) { break; }
        }
        expect(p, es, P_RBRACE);
        if eat_kw(p, es, "from") {
            let dep = module_request(p, es);
            for i in mark..p.exps.len { p.exps[i].dep = dep; }
        } else {
            let end = p.exps.len;
            for i in mark..end { let e = p.exps[i]; export_local(p, e.name, e.imported, pos); }
            // the records just added replace the provisional ones
            let n = end - mark;
            for i in n { p.exps[mark + i] = p.exps[end + i]; }
            p.exps.resize(end);
        }
        semicolon(p, es);
        return node(p, N_EMPTY, pos);
    }
    if eat_kw(p, es, "default") {
        let dflt = A_DEFAULT_NAME(es);
        let start = p.tok.start;
        var async_fn = false;
        if is_kw(p, es, "async") {
            let st = save(p);
            next(p, es);
            async_fn = is_kw(p, es, "function") && !p.tok.nl;
            restore(p, st);
        }
        if is_kw(p, es, "function") || async_fn {
            var fl: i64 = 0;
            if async_fn { next(p, es); fl = FN_ASYNC; }
            next(p, es);
            let f = parse_function_expr(p, es, start, fl, true);
            p.nodes[f].k = N_FUNC_DECL;
            let fi = p.nodes[f].a;
            if p.funcs[fi].name < 0 { p.funcs[fi].name = dflt; }
            export_local(p, dflt, p.funcs[fi].name, start);
            return f;
        }
        if is_kw(p, es, "class") {
            let c = parse_class(p, es, true);
            if p.nodes[c].a < 0 { p.nodes[c].a = dflt; }
            export_local(p, dflt, p.nodes[c].a, start);
            return node2(p, N_CLASS_DECL, start, c, -1);
        }
        let e = parse_assign(p, es);
        semicolon(p, es);
        let target = node(p, N_IDENT, start);
        p.nodes[target].a = dflt;
        let mark = p.stk.len;
        p.stk.push(node2(p, N_DECL, start, target, e));
        let s, n = take_list(p, mark);
        export_local(p, dflt, dflt, start);
        return node3(p, N_VAR, start, 2, s, n);
    }
    let st = parse_statement(p, es);
    let n = p.nodes[st];
    if n.k == N_VAR { for i in n.c { export_pattern(p, p.nodes[p.lists[n.b + i]].a); } }
    else if n.k == N_FUNC_DECL { let nm = p.funcs[n.a].name; export_local(p, nm, nm, pos); }
    else if n.k == N_CLASS_DECL { let nm = p.nodes[n.a].a; export_local(p, nm, nm, pos); }
    else { ps_error(p, "Unexpected token 'export'"); }
    return st;
}

// Parse a whole script. Returns the function record index of the script.
fn parse_script(p: Ps&, es: Es&, flags: i64) -> i64 {
    let fi = p.funcs.len;
    p.funcs.push(FnRec { flags: FN_SCRIPT | flags, src_start: p.base, src_end: p.base + p.s.len });
    p.in_func_flags = flags & (FN_ASYNC | FN_MODULE);
    p.module = (flags & FN_MODULE) != 0;
    next(p, es);
    let mark = p.stk.len;
    var directive = true;
    while p.tok.t != T_EOF {
        if directive && p.tok.t == T_STR {
            if str_eq_ascii(es, p.tok.sv, "use strict") { p.funcs[fi].flags = p.funcs[fi].flags | FN_STRICT; }
        } else { directive = false; }
        p.stk.push(parse_statement(p, es));
    }
    let s, n = take_list(p, mark);
    p.funcs[fi].body = s;
    p.funcs[fi].nbody = n;
    return fi;
}
