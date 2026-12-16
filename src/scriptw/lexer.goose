namespace sw;
// Full ECMAScript lexer with template literal brace tracking and parser-driven RegExp rescanning.
import std;
import scriptw.model;

const TK_EOF: i64 = 0;
const TK_IDENT: i64 = 1;
const TK_PRIVATE: i64 = 2;
const TK_NUM: i64 = 3;
const TK_BIGINT: i64 = 4;
const TK_STR: i64 = 5;
const TK_TPL_NO_SUB: i64 = 6;   // `hello`
const TK_TPL_HEAD: i64 = 7;     // `hello ${
const TK_TPL_MID: i64 = 8;      // } mid ${
const TK_TPL_TAIL: i64 = 9;     // } tail`
const TK_REGEX: i64 = 10;

// Keywords.
const TK_KW_BREAK: i64 = 20;
const TK_KW_CASE: i64 = 21;
const TK_KW_CATCH: i64 = 22;
const TK_KW_CLASS: i64 = 23;
const TK_KW_CONST: i64 = 24;
const TK_KW_CONTINUE: i64 = 25;
const TK_KW_DEBUGGER: i64 = 26;
const TK_KW_DEFAULT: i64 = 27;
const TK_KW_DELETE: i64 = 28;
const TK_KW_DO: i64 = 29;
const TK_KW_ELSE: i64 = 30;
const TK_KW_EXPORT: i64 = 31;
const TK_KW_EXTENDS: i64 = 32;
const TK_KW_FALSE: i64 = 33;
const TK_KW_FINALLY: i64 = 34;
const TK_KW_FOR: i64 = 35;
const TK_KW_FUNCTION: i64 = 36;
const TK_KW_IF: i64 = 37;
const TK_KW_IMPORT: i64 = 38;
const TK_KW_IN: i64 = 39;
const TK_KW_INSTANCEOF: i64 = 40;
const TK_KW_LET: i64 = 41;
const TK_KW_NEW: i64 = 42;
const TK_KW_NULL: i64 = 43;
const TK_KW_RETURN: i64 = 44;
const TK_KW_SUPER: i64 = 45;
const TK_KW_SWITCH: i64 = 46;
const TK_KW_THIS: i64 = 47;
const TK_KW_THROW: i64 = 48;
const TK_KW_TRUE: i64 = 49;
const TK_KW_TRY: i64 = 50;
const TK_KW_TYPEOF: i64 = 51;
const TK_KW_VAR: i64 = 52;
const TK_KW_VOID: i64 = 53;
const TK_KW_WHILE: i64 = 54;
const TK_KW_WITH: i64 = 55;
const TK_KW_YIELD: i64 = 56;
const TK_KW_AWAIT: i64 = 57;

// Punctuators.
const TK_LPAREN: i64 = 70;
const TK_RPAREN: i64 = 71;
const TK_LBRACE: i64 = 72;
const TK_RBRACE: i64 = 73;
const TK_LBRACK: i64 = 74;
const TK_RBRACK: i64 = 75;
const TK_DOT: i64 = 76;
const TK_ELLIPSIS: i64 = 77;
const TK_SEMI: i64 = 78;
const TK_COMMA: i64 = 79;
const TK_COLON: i64 = 80;
const TK_QUEST: i64 = 81;
const TK_QDOT: i64 = 82;
const TK_ARROW: i64 = 83;
const TK_PLUS: i64 = 84;
const TK_MINUS: i64 = 85;
const TK_STAR: i64 = 86;
const TK_SLASH: i64 = 87;
const TK_PERCENT: i64 = 88;
const TK_STARSTAR: i64 = 89;
const TK_INC: i64 = 90;
const TK_DEC: i64 = 91;
const TK_SHL: i64 = 92;
const TK_SAR: i64 = 93;
const TK_SHR: i64 = 94;
const TK_LT: i64 = 95;
const TK_LE: i64 = 96;
const TK_GT: i64 = 97;
const TK_GE: i64 = 98;
const TK_EQ: i64 = 99;
const TK_NE: i64 = 100;
const TK_SEQ: i64 = 101;
const TK_SNE: i64 = 102;
const TK_AMP: i64 = 103;
const TK_PIPE: i64 = 104;
const TK_CARET: i64 = 105;
const TK_BANG: i64 = 106;
const TK_TILDE: i64 = 107;
const TK_AND: i64 = 108;
const TK_OR: i64 = 109;
const TK_NULLISH: i64 = 110;
const TK_ASSIGN: i64 = 111;
const TK_ADD_ASSIGN: i64 = 112;
const TK_SUB_ASSIGN: i64 = 113;
const TK_MUL_ASSIGN: i64 = 114;
const TK_DIV_ASSIGN: i64 = 115;
const TK_MOD_ASSIGN: i64 = 116;
const TK_EXP_ASSIGN: i64 = 117;
const TK_SHL_ASSIGN: i64 = 118;
const TK_SAR_ASSIGN: i64 = 119;
const TK_SHR_ASSIGN: i64 = 120;
const TK_BAND_ASSIGN: i64 = 121;
const TK_BOR_ASSIGN: i64 = 122;
const TK_BXOR_ASSIGN: i64 = 123;
const TK_AND_ASSIGN: i64 = 124;
const TK_OR_ASSIGN: i64 = 125;
const TK_NULLISH_ASSIGN: i64 = 126;

const TF_LEGACY_OCTAL: i64 = 1;
const TF_ESCAPED: i64 = 2;

struct Token {
    kind: i64 = 0,
    start: i64 = 0,
    end: i64 = 0,
    nl_before: bool = false,
    atom: i64 = -1,
    aux_atom: i64 = -1,
    num: f64 = 0.0,
    flags: i64 = 0,
}

root struct Lexer {
    pos: i64 = 0,
    nl_before: bool = false,
    cur: Token = Token {},
    has_peek: bool = false,
    peek_tok: Token = Token {},
    buf: u8[>..] = [],
    raw_buf: u8[>..] = [],
}

fn lex_is_hex(c: u8) -> bool {
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
}

fn lex_hex_val(c: u8) -> i64 {
    if c >= '0' && c <= '9' { return (c - '0'); }
    if c >= 'a' && c <= 'f' { return (c - 'a') + 10; }
    if c >= 'A' && c <= 'F' { return (c - 'A') + 10; }
    return -1;
}

fn lex_is_id_start(c: u8) -> bool {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '$' || c >= 0x80;
}

fn lex_is_id_part(c: u8) -> bool {
    return lex_is_id_start(c) || (c >= '0' && c <= '9');
}

fn lex_push_utf8(out: u8[>..]&, cp: i64) {
    if cp < 0x80 {
        out.push(cp as! u8);
    } else if cp < 0x800 {
        out.push((0xC0 | (cp >> 6)) as! u8);
        out.push((0x80 | (cp & 0x3F)) as! u8);
    } else if cp < 0x10000 {
        out.push((0xE0 | (cp >> 12)) as! u8);
        out.push((0x80 | ((cp >> 6) & 0x3F)) as! u8);
        out.push((0x80 | (cp & 0x3F)) as! u8);
    } else {
        out.push((0xF0 | (cp >> 18)) as! u8);
        out.push((0x80 | ((cp >> 12) & 0x3F)) as! u8);
        out.push((0x80 | ((cp >> 6) & 0x3F)) as! u8);
        out.push((0x80 | (cp & 0x3F)) as! u8);
    }
}

fn lex_keyword_kind(s: const u8[:]) -> i64 {
    if s.len < 2 || s.len > 10 { return TK_IDENT; }
    let c0 = s[0];
    if c0 == 'a' {
        if s == "await" { return TK_KW_AWAIT; }
    } else if c0 == 'b' {
        if s == "break" { return TK_KW_BREAK; }
    } else if c0 == 'c' {
        if s == "case" { return TK_KW_CASE; }
        if s == "catch" { return TK_KW_CATCH; }
        if s == "class" { return TK_KW_CLASS; }
        if s == "const" { return TK_KW_CONST; }
        if s == "continue" { return TK_KW_CONTINUE; }
    } else if c0 == 'd' {
        if s == "debugger" { return TK_KW_DEBUGGER; }
        if s == "default" { return TK_KW_DEFAULT; }
        if s == "delete" { return TK_KW_DELETE; }
        if s == "do" { return TK_KW_DO; }
    } else if c0 == 'e' {
        if s == "else" { return TK_KW_ELSE; }
        if s == "export" { return TK_KW_EXPORT; }
        if s == "extends" { return TK_KW_EXTENDS; }
    } else if c0 == 'f' {
        if s == "false" { return TK_KW_FALSE; }
        if s == "finally" { return TK_KW_FINALLY; }
        if s == "for" { return TK_KW_FOR; }
        if s == "function" { return TK_KW_FUNCTION; }
    } else if c0 == 'i' {
        if s == "if" { return TK_KW_IF; }
        if s == "import" { return TK_KW_IMPORT; }
        if s == "in" { return TK_KW_IN; }
        if s == "instanceof" { return TK_KW_INSTANCEOF; }
    } else if c0 == 'l' {
        if s == "let" { return TK_KW_LET; }
    } else if c0 == 'n' {
        if s == "new" { return TK_KW_NEW; }
        if s == "null" { return TK_KW_NULL; }
    } else if c0 == 'r' {
        if s == "return" { return TK_KW_RETURN; }
    } else if c0 == 's' {
        if s == "super" { return TK_KW_SUPER; }
        if s == "switch" { return TK_KW_SWITCH; }
    } else if c0 == 't' {
        if s == "this" { return TK_KW_THIS; }
        if s == "throw" { return TK_KW_THROW; }
        if s == "true" { return TK_KW_TRUE; }
        if s == "try" { return TK_KW_TRY; }
        if s == "typeof" { return TK_KW_TYPEOF; }
    } else if c0 == 'v' {
        if s == "var" { return TK_KW_VAR; }
        if s == "void" { return TK_KW_VOID; }
    } else if c0 == 'w' {
        if s == "while" { return TK_KW_WHILE; }
        if s == "with" { return TK_KW_WITH; }
    } else if c0 == 'y' {
        if s == "yield" { return TK_KW_YIELD; }
    }
    return TK_IDENT;
}

fn lex_skip_ws(l: Lexer&, m: Model&) {
    let n = m.src.len;
    l.nl_before = false;
    // Skip hashbang at start of file.
    if l.pos == 0 && n >= 2 && m.src[0] == '#' && m.src[1] == '!' {
        l.pos = 2;
        while l.pos < n && m.src[l.pos] != '\n' && m.src[l.pos] != '\r' {
            l.pos += 1;
        }
    }
    while l.pos < n {
        let c = m.src[l.pos];
        if c == ' ' || c == '\t' || c == 11 || c == 12 {
            l.pos += 1;
        } else if c == '\n' || c == '\r' {
            l.nl_before = true;
            l.pos += 1;
            if c == '\r' && l.pos < n && m.src[l.pos] == '\n' { l.pos += 1; }
        } else if c == 0xC2 && l.pos + 1 < n && m.src[l.pos + 1] == 0xA0 {
            // NBSP
            l.pos += 2;
        } else if c == 0xEF && l.pos + 2 < n && m.src[l.pos + 1] == 0xBB && m.src[l.pos + 2] == 0xBF {
            // UTF-8 BOM
            l.pos += 3;
        } else if c == 0xE2 && l.pos + 2 < n && m.src[l.pos + 1] == 0x80 && (m.src[l.pos + 2] == 0xA8 || m.src[l.pos + 2] == 0xA9) {
            // LS / PS
            l.nl_before = true;
            l.pos += 3;
        } else if c == '/' && l.pos + 1 < n && m.src[l.pos + 1] == '/' {
            l.pos += 2;
            while l.pos < n && m.src[l.pos] != '\n' && m.src[l.pos] != '\r' {
                l.pos += 1;
            }
        } else if c == '/' && l.pos + 1 < n && m.src[l.pos + 1] == '*' {
            let start = l.pos;
            l.pos += 2;
            var closed = false;
            while l.pos + 1 < n {
                let ch = m.src[l.pos];
                if ch == '\n' || ch == '\r' { l.nl_before = true; }
                if ch == '*' && m.src[l.pos + 1] == '/' {
                    l.pos += 2;
                    closed = true;
                    break;
                }
                l.pos += 1;
            }
            if !closed {
                model_error(m, DIAG_SYNTAX, start, "unterminated block comment");
                l.pos = n;
                return;
            }
        } else if c == '<' && l.pos + 3 < n && m.src[l.pos + 1] == '!' && m.src[l.pos + 2] == '-' && m.src[l.pos + 3] == '-' {
            l.pos += 4;
            while l.pos < n && m.src[l.pos] != '\n' && m.src[l.pos] != '\r' {
                l.pos += 1;
            }
        } else if l.nl_before && c == '-' && l.pos + 2 < n && m.src[l.pos + 1] == '-' && m.src[l.pos + 2] == '>' {
            l.pos += 3;
            while l.pos < n && m.src[l.pos] != '\n' && m.src[l.pos] != '\r' {
                l.pos += 1;
            }
        } else {
            break;
        }
    }
}

fn lex_read_unicode_escape(l: Lexer&, m: Model&) -> i64, bool {
    let n = m.src.len;
    if l.pos < n && m.src[l.pos] == '{' {
        l.pos += 1;
        var cp: i64 = 0;
        var digits: i64 = 0;
        while l.pos < n && m.src[l.pos] != '}' {
            let v = lex_hex_val(m.src[l.pos]);
            if v < 0 {
                model_error(m, DIAG_SYNTAX, l.pos, "invalid unicode escape");
                return 0, false;
            }
            cp = (cp << 4) | v;
            if cp > 0x10FFFF {
                model_error(m, DIAG_SYNTAX, l.pos, "unicode code point out of range");
                return 0, false;
            }
            digits += 1;
            l.pos += 1;
        }
        if l.pos >= n || m.src[l.pos] != '}' || digits == 0 {
            model_error(m, DIAG_SYNTAX, l.pos, "unterminated unicode escape");
            return 0, false;
        }
        l.pos += 1;
        return cp, true;
    }
    if l.pos + 4 > n {
        model_error(m, DIAG_SYNTAX, l.pos, "incomplete \\uXXXX escape");
        return 0, false;
    }
    var cp: i64 = 0;
    for _ in 4 {
        let v = lex_hex_val(m.src[l.pos]);
        if v < 0 {
            model_error(m, DIAG_SYNTAX, l.pos, "invalid hex digit in \\uXXXX");
            return 0, false;
        }
        cp = (cp << 4) | v;
        l.pos += 1;
    }
    return cp, true;
}

fn lex_scan_escape(l: Lexer&, m: Model&, out: u8[>..]&, legacy_octal: bool&) -> bool {
    let n = m.src.len;
    if l.pos >= n { return false; }
    let c = m.src[l.pos];
    l.pos += 1;
    if c == 'n' { out.push('\n'); return true; }
    if c == 'r' { out.push('\r'); return true; }
    if c == 't' { out.push('\t'); return true; }
    if c == 'b' { out.push(8); return true; }
    if c == 'f' { out.push(12); return true; }
    if c == 'v' { out.push(11); return true; }
    if c == '\\' || c == '\'' || c == '"' || c == '`' { out.push(c); return true; }
    if c == '\n' { return true; }
    if c == '\r' {
        if l.pos < n && m.src[l.pos] == '\n' { l.pos += 1; }
        return true;
    }
    if c == '0' {
        if l.pos < n && m.src[l.pos] >= '0' && m.src[l.pos] <= '7' {
            legacy_octal = true;
            var val: i64 = 0;
            var cnt: i64 = 0;
            while l.pos < n && cnt < 2 && m.src[l.pos] >= '0' && m.src[l.pos] <= '7' {
                val = val * 8 + (m.src[l.pos] - '0');
                l.pos += 1;
                cnt += 1;
            }
            lex_push_utf8(out, val);
            return true;
        }
        out.push(0);
        return true;
    }
    if c >= '1' && c <= '7' {
        legacy_octal = true;
        var val: i64 = c - '0';
        var cnt: i64 = 1;
        while l.pos < n && cnt < 3 && m.src[l.pos] >= '0' && m.src[l.pos] <= '7' {
            let next_v = val * 8 + (m.src[l.pos] - '0');
            if next_v > 255 { break; }
            val = next_v;
            l.pos += 1;
            cnt += 1;
        }
        lex_push_utf8(out, val);
        return true;
    }
    if c == 'x' {
        if l.pos + 2 > n {
            model_error(m, DIAG_SYNTAX, l.pos, "invalid \\x escape");
            return false;
        }
        let h1 = lex_hex_val(m.src[l.pos]);
        let h2 = lex_hex_val(m.src[l.pos + 1]);
        if h1 < 0 || h2 < 0 {
            model_error(m, DIAG_SYNTAX, l.pos, "invalid hex escape");
            return false;
        }
        l.pos += 2;
        lex_push_utf8(out, (h1 << 4) | h2);
        return true;
    }
    if c == 'u' {
        let cp, ok = lex_read_unicode_escape(l, m);
        if !ok { return false; }
        // Handle surrogate pairs \uD800..\uDBFF followed by \uDC00..\uDFFF.
        if cp >= 0xD800 && cp <= 0xDBFF && l.pos + 6 <= n && m.src[l.pos] == '\\' && m.src[l.pos + 1] == 'u' && m.src[l.pos + 2] != '{' {
            let saved = l.pos;
            l.pos += 2;
            let lo, ok2 = lex_read_unicode_escape(l, m);
            if ok2 && lo >= 0xDC00 && lo <= 0xDFFF {
                let full = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                lex_push_utf8(out, full);
                return true;
            }
            l.pos = saved;
        }
        lex_push_utf8(out, cp);
        return true;
    }
    out.push(c);
    return true;
}

fn lex_scan_string(l: Lexer&, m: Model&, quote: u8, start: i64, nl: bool) -> Token {
    let n = m.src.len;
    l.buf.clear();
    var legacy_octal = false;
    while l.pos < n {
        let c = m.src[l.pos];
        if c == quote {
            l.pos += 1;
            let atom = model_intern(m, l.buf[..]);
            var flags: i64 = 0;
            if legacy_octal { flags |= TF_LEGACY_OCTAL; }
            return Token { kind: TK_STR, start: start, end: l.pos, nl_before: nl, atom: atom, flags: flags };
        }
        if c == '\n' || c == '\r' {
            model_error(m, DIAG_SYNTAX, start, "unterminated string literal");
            return Token { kind: TK_EOF, start: start, end: l.pos, nl_before: nl };
        }
        if c == '\\' {
            l.pos += 1;
            if !lex_scan_escape(l, m, l.buf, legacy_octal) {
                return Token { kind: TK_EOF, start: start, end: l.pos, nl_before: nl };
            }
        } else {
            l.buf.push(c);
            l.pos += 1;
        }
    }
    model_error(m, DIAG_SYNTAX, start, "unterminated string literal");
    return Token { kind: TK_EOF, start: start, end: l.pos, nl_before: nl };
}

fn lex_scan_template_chunk(l: Lexer&, m: Model&, is_head: bool, start: i64, nl: bool) -> Token {
    let n = m.src.len;
    l.buf.clear();
    l.raw_buf.clear();
    var dummy_octal = false;
    while l.pos < n {
        let c = m.src[l.pos];
        if c == '`' {
            l.pos += 1;
            let cooked = model_intern(m, l.buf[..]);
            let raw = model_intern(m, l.raw_buf[..]);
            let kind = if is_head { TK_TPL_NO_SUB } else { TK_TPL_TAIL };
            return Token { kind: kind, start: start, end: l.pos, nl_before: nl, atom: cooked, aux_atom: raw };
        }
        if c == '$' && l.pos + 1 < n && m.src[l.pos + 1] == '{' {
            l.pos += 2;
            let cooked = model_intern(m, l.buf[..]);
            let raw = model_intern(m, l.raw_buf[..]);
            let kind = if is_head { TK_TPL_HEAD } else { TK_TPL_MID };
            return Token { kind: kind, start: start, end: l.pos, nl_before: nl, atom: cooked, aux_atom: raw };
        }
        if c == '\r' {
            l.pos += 1;
            if l.pos < n && m.src[l.pos] == '\n' { l.pos += 1; }
            l.buf.push('\n');
            l.raw_buf.push('\n');
        } else if c == '\\' {
            l.raw_buf.push('\\');
            l.pos += 1;
            if l.pos < n {
                let esc_pos = l.pos;
                let ec = m.src[l.pos];
                if !lex_scan_escape(l, m, l.buf, dummy_octal) {
                    return Token { kind: TK_EOF, start: start, end: l.pos, nl_before: nl };
                }
                // Record raw escape characters (normalizing \r\n -> \n).
                var ri = esc_pos;
                while ri < l.pos {
                    let rc = m.src[ri];
                    if rc == '\r' {
                        l.raw_buf.push('\n');
                        if ri + 1 < l.pos && m.src[ri + 1] == '\n' { ri += 1; }
                    } else {
                        l.raw_buf.push(rc);
                    }
                    ri += 1;
                }
                if ec == 0 { l.raw_buf.push(0); }
            }
        } else {
            l.buf.push(c);
            l.raw_buf.push(c);
            l.pos += 1;
        }
    }
    model_error(m, DIAG_SYNTAX, start, "unterminated template literal");
    return Token { kind: TK_EOF, start: start, end: l.pos, nl_before: nl };
}

fn lex_scan_number(l: Lexer&, m: Model&, start: i64, nl: bool) -> Token {
    let n = m.src.len;
    l.buf.clear();
    var flags: i64 = 0;

    if m.src[l.pos] == '0' && l.pos + 1 < n {
        let nxt = m.src[l.pos + 1];
        if nxt == 'x' || nxt == 'X' || nxt == 'b' || nxt == 'B' || nxt == 'o' || nxt == 'O' {
            let base: i64 = if nxt == 'x' || nxt == 'X' { 16 } else if nxt == 'b' || nxt == 'B' { 2 } else { 8 };
            l.pos += 2;
            var val: f64 = 0.0;
            var digits: i64 = 0;
            l.buf.push('0');
            l.buf.push(nxt);
            while l.pos < n {
                let c = m.src[l.pos];
                if c == '_' { l.pos += 1; continue; }
                let d = lex_hex_val(c);
                if d < 0 || d >= base { break; }
                val = val * (base as! f64) + (d as! f64);
                l.buf.push(c);
                digits += 1;
                l.pos += 1;
            }
            if digits == 0 {
                model_error(m, DIAG_SYNTAX, start, "missing digits in radix numeric literal");
            }
            if l.pos < n && m.src[l.pos] == 'n' {
                l.pos += 1;
                let atom = model_intern(m, l.buf[..]);
                return Token { kind: TK_BIGINT, start: start, end: l.pos, nl_before: nl, atom: atom };
            }
            return Token { kind: TK_NUM, start: start, end: l.pos, nl_before: nl, num: val };
        }
        if nxt >= '0' && nxt <= '9' {
            // Legacy octal or non-octal decimal with leading zero.
            var is_oct = true;
            var k = l.pos + 1;
            while k < n && m.src[k] >= '0' && m.src[k] <= '9' {
                if m.src[k] >= '8' { is_oct = false; }
                k += 1;
            }
            if is_oct && (k >= n || (m.src[k] != '.' && m.src[k] != 'e' && m.src[k] != 'E')) {
                flags |= TF_LEGACY_OCTAL;
                var val: f64 = 0.0;
                l.pos += 1;
                while l.pos < k {
                    val = val * 8.0 + ((m.src[l.pos] - '0') as! f64);
                    l.pos += 1;
                }
                return Token { kind: TK_NUM, start: start, end: l.pos, nl_before: nl, num: val, flags: flags };
            }
        }
    }

    var is_float = false;
    while l.pos < n {
        let c = m.src[l.pos];
        if c >= '0' && c <= '9' {
            l.buf.push(c);
            l.pos += 1;
        } else if c == '_' {
            l.pos += 1;
        } else {
            break;
        }
    }
    if l.pos < n && m.src[l.pos] == '.' {
        is_float = true;
        l.buf.push('.');
        l.pos += 1;
        while l.pos < n {
            let c = m.src[l.pos];
            if c >= '0' && c <= '9' {
                l.buf.push(c);
                l.pos += 1;
            } else if c == '_' {
                l.pos += 1;
            } else {
                break;
            }
        }
    }
    if l.pos < n && (m.src[l.pos] == 'e' || m.src[l.pos] == 'E') {
        is_float = true;
        l.buf.push('e');
        l.pos += 1;
        if l.pos < n && (m.src[l.pos] == '+' || m.src[l.pos] == '-') {
            l.buf.push(m.src[l.pos]);
            l.pos += 1;
        }
        var exp_digits: i64 = 0;
        while l.pos < n {
            let c = m.src[l.pos];
            if c >= '0' && c <= '9' {
                l.buf.push(c);
                exp_digits += 1;
                l.pos += 1;
            } else if c == '_' {
                l.pos += 1;
            } else {
                break;
            }
        }
        if exp_digits == 0 {
            model_error(m, DIAG_SYNTAX, start, "missing exponent digits");
        }
    }
    if !is_float && l.pos < n && m.src[l.pos] == 'n' {
        l.pos += 1;
        let atom = model_intern(m, l.buf[..]);
        return Token { kind: TK_BIGINT, start: start, end: l.pos, nl_before: nl, atom: atom };
    }
    let val, ok = parse_flt(l.buf[..]);
    if !ok {
        model_error(m, DIAG_SYNTAX, start, "invalid numeric literal");
        return Token { kind: TK_NUM, start: start, end: l.pos, nl_before: nl, num: 0.0 };
    }
    return Token { kind: TK_NUM, start: start, end: l.pos, nl_before: nl, num: val, flags: flags };
}

fn lex_scan_ident(l: Lexer&, m: Model&, is_private: bool, start: i64, nl: bool) -> Token {
    let n = m.src.len;
    l.buf.clear();
    var escaped = false;
    while l.pos < n {
        let c = m.src[l.pos];
        if c == '\\' && l.pos + 1 < n && m.src[l.pos + 1] == 'u' {
            escaped = true;
            l.pos += 2;
            let cp, ok = lex_read_unicode_escape(l, m);
            if !ok { break; }
            lex_push_utf8(l.buf, cp);
        } else if lex_is_id_part(c) {
            l.buf.push(c);
            l.pos += 1;
        } else {
            break;
        }
    }
    let atom = model_intern(m, l.buf[..]);
    if is_private {
        return Token { kind: TK_PRIVATE, start: start, end: l.pos, nl_before: nl, atom: atom };
    }
    var kind = TK_IDENT;
    if !escaped {
        kind = lex_keyword_kind(l.buf[..]);
    }
    var flags: i64 = 0;
    if escaped { flags |= TF_ESCAPED; }
    return Token { kind: kind, start: start, end: l.pos, nl_before: nl, atom: atom, flags: flags };
}

fn lex_scan_one(l: Lexer&, m: Model&) -> Token {
    lex_skip_ws(l, m);
    let nl = l.nl_before;
    let start = l.pos;
    let n = m.src.len;
    if start >= n {
        return Token { kind: TK_EOF, start: start, end: start, nl_before: nl };
    }
    let c = m.src[start];
    if c == '\'' || c == '"' {
        l.pos += 1;
        return lex_scan_string(l, m, c, start, nl);
    }
    if c == '`' {
        l.pos += 1;
        return lex_scan_template_chunk(l, m, true, start, nl);
    }
    if (c >= '0' && c <= '9') || (c == '.' && start + 1 < n && m.src[start + 1] >= '0' && m.src[start + 1] <= '9') {
        return lex_scan_number(l, m, start, nl);
    }
    if c == '#' {
        l.pos += 1;
        return lex_scan_ident(l, m, true, start, nl);
    }
    if lex_is_id_start(c) || (c == '\\' && start + 1 < n && m.src[start + 1] == 'u') {
        return lex_scan_ident(l, m, false, start, nl);
    }

    let c1: u8 = if start + 1 < n { m.src[start + 1] } else { 0 };
    let c2: u8 = if start + 2 < n { m.src[start + 2] } else { 0 };
    let c3: u8 = if start + 3 < n { m.src[start + 3] } else { 0 };

    if c == '(' { l.pos += 1; return Token { kind: TK_LPAREN, start: start, end: l.pos, nl_before: nl }; }
    if c == ')' { l.pos += 1; return Token { kind: TK_RPAREN, start: start, end: l.pos, nl_before: nl }; }
    if c == '{' { l.pos += 1; return Token { kind: TK_LBRACE, start: start, end: l.pos, nl_before: nl }; }
    if c == '}' { l.pos += 1; return Token { kind: TK_RBRACE, start: start, end: l.pos, nl_before: nl }; }
    if c == '[' { l.pos += 1; return Token { kind: TK_LBRACK, start: start, end: l.pos, nl_before: nl }; }
    if c == ']' { l.pos += 1; return Token { kind: TK_RBRACK, start: start, end: l.pos, nl_before: nl }; }
    if c == ';' { l.pos += 1; return Token { kind: TK_SEMI, start: start, end: l.pos, nl_before: nl }; }
    if c == ',' { l.pos += 1; return Token { kind: TK_COMMA, start: start, end: l.pos, nl_before: nl }; }
    if c == ':' { l.pos += 1; return Token { kind: TK_COLON, start: start, end: l.pos, nl_before: nl }; }
    if c == '~' { l.pos += 1; return Token { kind: TK_TILDE, start: start, end: l.pos, nl_before: nl }; }
    if c == '.' {
        if c1 == '.' && c2 == '.' { l.pos += 3; return Token { kind: TK_ELLIPSIS, start: start, end: l.pos, nl_before: nl }; }
        l.pos += 1;
        return Token { kind: TK_DOT, start: start, end: l.pos, nl_before: nl };
    }
    if c == '?' {
        if c1 == '?' {
            if c2 == '=' { l.pos += 3; return Token { kind: TK_NULLISH_ASSIGN, start: start, end: l.pos, nl_before: nl }; }
            l.pos += 2;
            return Token { kind: TK_NULLISH, start: start, end: l.pos, nl_before: nl };
        }
        if c1 == '.' && !(c2 >= '0' && c2 <= '9') {
            l.pos += 2;
            return Token { kind: TK_QDOT, start: start, end: l.pos, nl_before: nl };
        }
        l.pos += 1;
        return Token { kind: TK_QUEST, start: start, end: l.pos, nl_before: nl };
    }
    if c == '+' {
        if c1 == '+' { l.pos += 2; return Token { kind: TK_INC, start: start, end: l.pos, nl_before: nl }; }
        if c1 == '=' { l.pos += 2; return Token { kind: TK_ADD_ASSIGN, start: start, end: l.pos, nl_before: nl }; }
        l.pos += 1;
        return Token { kind: TK_PLUS, start: start, end: l.pos, nl_before: nl };
    }
    if c == '-' {
        if c1 == '-' { l.pos += 2; return Token { kind: TK_DEC, start: start, end: l.pos, nl_before: nl }; }
        if c1 == '=' { l.pos += 2; return Token { kind: TK_SUB_ASSIGN, start: start, end: l.pos, nl_before: nl }; }
        l.pos += 1;
        return Token { kind: TK_MINUS, start: start, end: l.pos, nl_before: nl };
    }
    if c == '*' {
        if c1 == '*' {
            if c2 == '=' { l.pos += 3; return Token { kind: TK_EXP_ASSIGN, start: start, end: l.pos, nl_before: nl }; }
            l.pos += 2;
            return Token { kind: TK_STARSTAR, start: start, end: l.pos, nl_before: nl };
        }
        if c1 == '=' { l.pos += 2; return Token { kind: TK_MUL_ASSIGN, start: start, end: l.pos, nl_before: nl }; }
        l.pos += 1;
        return Token { kind: TK_STAR, start: start, end: l.pos, nl_before: nl };
    }
    if c == '/' {
        if c1 == '=' { l.pos += 2; return Token { kind: TK_DIV_ASSIGN, start: start, end: l.pos, nl_before: nl }; }
        l.pos += 1;
        return Token { kind: TK_SLASH, start: start, end: l.pos, nl_before: nl };
    }
    if c == '%' {
        if c1 == '=' { l.pos += 2; return Token { kind: TK_MOD_ASSIGN, start: start, end: l.pos, nl_before: nl }; }
        l.pos += 1;
        return Token { kind: TK_PERCENT, start: start, end: l.pos, nl_before: nl };
    }
    if c == '=' {
        if c1 == '>' { l.pos += 2; return Token { kind: TK_ARROW, start: start, end: l.pos, nl_before: nl }; }
        if c1 == '=' {
            if c2 == '=' { l.pos += 3; return Token { kind: TK_SEQ, start: start, end: l.pos, nl_before: nl }; }
            l.pos += 2;
            return Token { kind: TK_EQ, start: start, end: l.pos, nl_before: nl };
        }
        l.pos += 1;
        return Token { kind: TK_ASSIGN, start: start, end: l.pos, nl_before: nl };
    }
    if c == '!' {
        if c1 == '=' {
            if c2 == '=' { l.pos += 3; return Token { kind: TK_SNE, start: start, end: l.pos, nl_before: nl }; }
            l.pos += 2;
            return Token { kind: TK_NE, start: start, end: l.pos, nl_before: nl };
        }
        l.pos += 1;
        return Token { kind: TK_BANG, start: start, end: l.pos, nl_before: nl };
    }
    if c == '<' {
        if c1 == '<' {
            if c2 == '=' { l.pos += 3; return Token { kind: TK_SHL_ASSIGN, start: start, end: l.pos, nl_before: nl }; }
            l.pos += 2;
            return Token { kind: TK_SHL, start: start, end: l.pos, nl_before: nl };
        }
        if c1 == '=' { l.pos += 2; return Token { kind: TK_LE, start: start, end: l.pos, nl_before: nl }; }
        l.pos += 1;
        return Token { kind: TK_LT, start: start, end: l.pos, nl_before: nl };
    }
    if c == '>' {
        if c1 == '>' {
            if c2 == '>' {
                if c3 == '=' { l.pos += 4; return Token { kind: TK_SHR_ASSIGN, start: start, end: l.pos, nl_before: nl }; }
                l.pos += 3;
                return Token { kind: TK_SHR, start: start, end: l.pos, nl_before: nl };
            }
            if c2 == '=' { l.pos += 3; return Token { kind: TK_SAR_ASSIGN, start: start, end: l.pos, nl_before: nl }; }
            l.pos += 2;
            return Token { kind: TK_SAR, start: start, end: l.pos, nl_before: nl };
        }
        if c1 == '=' { l.pos += 2; return Token { kind: TK_GE, start: start, end: l.pos, nl_before: nl }; }
        l.pos += 1;
        return Token { kind: TK_GT, start: start, end: l.pos, nl_before: nl };
    }
    if c == '&' {
        if c1 == '&' {
            if c2 == '=' { l.pos += 3; return Token { kind: TK_AND_ASSIGN, start: start, end: l.pos, nl_before: nl }; }
            l.pos += 2;
            return Token { kind: TK_AND, start: start, end: l.pos, nl_before: nl };
        }
        if c1 == '=' { l.pos += 2; return Token { kind: TK_BAND_ASSIGN, start: start, end: l.pos, nl_before: nl }; }
        l.pos += 1;
        return Token { kind: TK_AMP, start: start, end: l.pos, nl_before: nl };
    }
    if c == '|' {
        if c1 == '|' {
            if c2 == '=' { l.pos += 3; return Token { kind: TK_OR_ASSIGN, start: start, end: l.pos, nl_before: nl }; }
            l.pos += 2;
            return Token { kind: TK_OR, start: start, end: l.pos, nl_before: nl };
        }
        if c1 == '=' { l.pos += 2; return Token { kind: TK_BOR_ASSIGN, start: start, end: l.pos, nl_before: nl }; }
        l.pos += 1;
        return Token { kind: TK_PIPE, start: start, end: l.pos, nl_before: nl };
    }
    if c == '^' {
        if c1 == '=' { l.pos += 2; return Token { kind: TK_BXOR_ASSIGN, start: start, end: l.pos, nl_before: nl }; }
        l.pos += 1;
        return Token { kind: TK_CARET, start: start, end: l.pos, nl_before: nl };
    }

    l.pos += 1;
    model_error(m, DIAG_SYNTAX, start, "unexpected character");
    return Token { kind: TK_EOF, start: start, end: l.pos, nl_before: nl };
}

fn lex_init(l: Lexer&, m: Model&) {
    l.pos = 0;
    l.has_peek = false;
    l.cur = lex_scan_one(l, m);
}

fn lex_next(l: Lexer&, m: Model&) {
    if l.has_peek {
        l.cur = l.peek_tok;
        l.has_peek = false;
    } else {
        l.cur = lex_scan_one(l, m);
    }
}

fn lex_peek(l: Lexer&, m: Model&) -> Token {
    if !l.has_peek {
        l.peek_tok = lex_scan_one(l, m);
        l.has_peek = true;
    }
    return l.peek_tok;
}

// Re-lex current `/` or `/=` token as a RegExp literal `/pattern/flags`.
fn lex_rescan_regex(l: Lexer&, m: Model&) {
    let start = l.cur.start;
    let nl = l.cur.nl_before;
    l.has_peek = false;
    l.pos = start + 1;
    let n = m.src.len;
    l.buf.clear();
    var in_class = false;
    var closed = false;
    while l.pos < n {
        let c = m.src[l.pos];
        if c == '\n' || c == '\r' { break; }
        if c == '\\' {
            l.buf.push(c);
            l.pos += 1;
            if l.pos < n && m.src[l.pos] != '\n' && m.src[l.pos] != '\r' {
                l.buf.push(m.src[l.pos]);
                l.pos += 1;
            }
            continue;
        }
        if c == '[' { in_class = true; }
        else if c == ']' { in_class = false; }
        else if c == '/' && !in_class {
            l.pos += 1;
            closed = true;
            break;
        }
        l.buf.push(c);
        l.pos += 1;
    }
    if !closed {
        model_error(m, DIAG_SYNTAX, start, "unterminated regular expression literal");
        l.cur = Token { kind: TK_EOF, start: start, end: l.pos, nl_before: nl };
        return;
    }
    let pat_atom = model_intern(m, l.buf[..]);
    l.raw_buf.clear();
    while l.pos < n && lex_is_id_part(m.src[l.pos]) {
        l.raw_buf.push(m.src[l.pos]);
        l.pos += 1;
    }
    let flags_atom = model_intern(m, l.raw_buf[..]);
    l.cur = Token { kind: TK_REGEX, start: start, end: l.pos, nl_before: nl, atom: pat_atom, aux_atom: flags_atom };
}

// Re-lex current `}` as template continuation (`} mid ${` or `} tail\``).
fn lex_rescan_template_tail(l: Lexer&, m: Model&) {
    let start = l.cur.start;
    let nl = l.cur.nl_before;
    l.has_peek = false;
    l.pos = start + 1;
    l.cur = lex_scan_template_chunk(l, m, false, start, nl);
}
