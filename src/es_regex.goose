// Regular expressions: parser, backtracking matcher over UTF-16 units, and RegExp built-ins.
import es_vm;
import es_unicode_props;

const RE_GLOBAL: i64 = 1;
const RE_ICASE: i64 = 2;
const RE_MULTI: i64 = 4;
const RE_DOTALL: i64 = 8;
const RE_UNICODE: i64 = 16;
const RE_STICKY: i64 = 32;
const RE_INDICES: i64 = 64;
const RE_VSETS: i64 = 128;

const RN_CHAR: i64 = 1;
const RN_ANY: i64 = 2;
const RN_CLASS: i64 = 3;
const RN_SEQ: i64 = 4;
const RN_ALT: i64 = 5;
const RN_GROUP: i64 = 6;
const RN_REPEAT: i64 = 7;
const RN_BOL: i64 = 8;
const RN_EOL: i64 = 9;
const RN_WORDB: i64 = 10;
const RN_NWORDB: i64 = 11;
const RN_BACKREF: i64 = 12;
const RN_LOOK: i64 = 13;
const RN_EMPTY: i64 = 14;
const RN_NAMED_BACKREF: i64 = 15;

const RK_SEQ: i64 = 1;
const RK_GROUP_END: i64 = 2;
const RK_REPEAT: i64 = 3;
const RK_TRUE: i64 = 4;
const RK_LB_END: i64 = 5;

const RE_STEP_LIMIT: i64 = 30000000;
const RE_DEPTH_LIMIT: i64 = 12000;

// Program record layout in es.re_progs (stride 6): root, ncap, flags, names_start, first_char, has_names
const RP_STRIDE: i64 = 6;

root struct RParse {
    lst: i64[>..] = [],
    vs: i64[>..] = [],   // the ranges of classes being read
    pat: u16[>..] = [],
    pos: i64 = 0,
    ncap: i64 = 1,
    total_caps: i64 = 0,
    flags: i64 = 0,
    err: bool = false,
    msg: u8[>..] = [],
    names: i64[>..] = [],
    has_names: bool = false,
}

fn rp_err(rp: RParse&, msg: const u8[:]) {
    if !rp.err { rp.err = true; rp.msg.clear(); rp.msg.append(msg); }
}
fn rp_peek(rp: const RParse&) -> i64 { if rp.pos < rp.pat.len { return rp.pat[rp.pos] as i64; } return -1; }
fn rp_at(rp: const RParse&, i: i64) -> i64 { if i < rp.pat.len { return rp.pat[i] as i64; } return -1; }
fn rp_unicode(rp: const RParse&) -> bool { return (rp.flags & (RE_UNICODE | RE_VSETS)) != 0; }

fn re_node(es: Es&, kind: i64, a: i64, b: i64, c: i64, d: i64) -> i64 {
    let id = es.re_code.len;
    es.re_code.push(kind);
    es.re_code.push(a);
    es.re_code.push(b);
    es.re_code.push(c);
    // What matches one place keeps the i, m and s flags it was read under.
    let leaf = kind == RN_CHAR || kind == RN_ANY || kind == RN_CLASS || kind == RN_BOL || kind == RN_EOL || kind == RN_BACKREF || kind == RN_NAMED_BACKREF;
    if leaf { es.re_code.push(es.re_mods); } else { es.re_code.push(d); }
    es.re_code.push(-1);
    es.re_code.push(-1);
    return id;
}
fn re_list(es: Es&, items: const i64[:]) -> i64 {
    let st = es.re_code.len;
    for x in items { es.re_code.push(x); }
    return st;
}

// Count capturing groups up-front (for backreference disambiguation).
fn rp_count_groups(rp: RParse&) {
    var i: i64 = 0;
    var in_class = false;
    var n: i64 = 0;
    while i < rp.pat.len {
        let c = rp.pat[i] as i64;
        if c == 92 { i += 2; continue; }
        if in_class { if c == 93 { in_class = false; } i += 1; continue; }
        if c == 91 { in_class = true; i += 1; continue; }
        if c == 40 {
            if rp_at(rp, i + 1) != 63 { n += 1; }
            else if rp_at(rp, i + 2) == 60 && rp_at(rp, i + 3) != 61 && rp_at(rp, i + 3) != 33 { n += 1; rp.has_names = true; }
        }
        i += 1;
    }
    rp.total_caps = n;
}

recursive fn rp_disjunction(es: Es&, rp: RParse&) -> i64 {
    let mark = rp.lst.len;
    let first = rp_alternative(es, rp);
    rp.lst.push(first);
    while rp_peek(rp) == 124 {
        rp.pos += 1;
        let a = rp_alternative(es, rp);
        rp.lst.push(a);
    }
    let n = rp.lst.len - mark;
    if n == 1 { rp.lst.resize(mark); return first; }
    let l = es.re_code.len;
    for i in n { es.re_code.push(rp.lst[mark + i]); }
    rp.lst.resize(mark);
    return re_node(es, RN_ALT, l, n, 0, 0);
}

recursive fn rp_alternative(es: Es&, rp: RParse&) -> i64 {
    let mark = rp.lst.len;
    loop {
        let c = rp_peek(rp);
        if c < 0 || c == 124 || c == 41 || rp.err { break; }
        let t = rp_term(es, rp);
        if t >= 0 { rp.lst.push(t); }
    }
    let n = rp.lst.len - mark;
    if n == 0 { return re_node(es, RN_EMPTY, 0, 0, 0, 0); }
    if n == 1 { let x = rp.lst[mark]; rp.lst.resize(mark); return x; }
    let l = es.re_code.len;
    for i in n { es.re_code.push(rp.lst[mark + i]); }
    rp.lst.resize(mark);
    return re_node(es, RN_SEQ, l, n, 0, 0);
}

fn rp_digits(rp: RParse&) -> i64 {
    var v: i64 = -1;
    while rp.pos < rp.pat.len {
        let c = rp.pat[rp.pos] as i64;
        if c < 48 || c > 57 { break; }
        if v < 0 { v = 0; }
        if v < 100000000 { v = v * 10 + (c - 48); }
        rp.pos += 1;
    }
    return v;
}

recursive fn rp_term(es: Es&, rp: RParse&) -> i64 {
    let c = rp_peek(rp);
    let cap_before = rp.ncap;
    var atom: i64 = -1;
    var quantifiable = true;
    if c == 94 { rp.pos += 1; return re_node(es, RN_BOL, 0, 0, 0, 0); }
    if c == 36 { rp.pos += 1; return re_node(es, RN_EOL, 0, 0, 0, 0); }
    if c == 92 && (rp_at(rp, rp.pos + 1) == 98 || rp_at(rp, rp.pos + 1) == 66) {
        let b = rp_at(rp, rp.pos + 1) == 98;
        rp.pos += 2;
        if b { return re_node(es, RN_WORDB, 0, 0, 0, 0); }
        return re_node(es, RN_NWORDB, 0, 0, 0, 0);
    }
    if c == 40 {
        rp.pos += 1;
        if rp_peek(rp) == 63 {
            let d = rp_at(rp, rp.pos + 1);
            if d == 58 {
                rp.pos += 2;
                let inner = rp_disjunction(es, rp);
                if rp_peek(rp) != 41 { rp_err(rp, "Unterminated group"); return -1; }
                rp.pos += 1;
                atom = re_node(es, RN_GROUP, -1, inner, 0, 0);
            } else if d == 61 || d == 33 || (d == 60 && (rp_at(rp, rp.pos + 2) == 61 || rp_at(rp, rp.pos + 2) == 33)) {
                var behind: i64 = 0;
                var neg: i64 = 0;
                if d == 60 { behind = 1; if rp_at(rp, rp.pos + 2) == 33 { neg = 1; } rp.pos += 3; }
                else { if d == 33 { neg = 1; } rp.pos += 2; }
                let inner = rp_disjunction(es, rp);
                if rp_peek(rp) != 41 { rp_err(rp, "Unterminated group"); return -1; }
                rp.pos += 1;
                atom = re_node(es, RN_LOOK, behind, neg, inner, 0);
                quantifiable = behind == 0 && !rp_unicode(rp);
            } else if d == 60 {
                rp.pos += 2;
                let nm = rp_group_name(es, rp);
                if nm < 0 { rp_err(rp, "Invalid capture group name"); return -1; }
                let idx = rp.ncap;
                rp.ncap += 1;
                while rp.names.len <= idx { rp.names.push(-1); }
                rp.names[idx] = nm;
                let inner = rp_disjunction(es, rp);
                if rp_peek(rp) != 41 { rp_err(rp, "Unterminated group"); return -1; }
                rp.pos += 1;
                atom = re_node(es, RN_GROUP, idx, inner, 0, 0);
            } else {
                rp.pos += 1;
                var on: i64 = 0;
                var off: i64 = 0;
                var dash = false;
                loop {
                    let f = rp_peek(rp);
                    if f == 58 { break; }
                    var bit: i64 = 0;
                    if f == 105 { bit = RE_ICASE; }
                    if f == 109 { bit = RE_MULTI; }
                    if f == 115 { bit = RE_DOTALL; }
                    let again = ((on | off) & bit) != 0;
                    if (f == 45 && dash) || (f != 45 && bit == 0) || again { rp_err(rp, "Invalid group"); return -1; }
                    if f == 45 { dash = true; } else if dash { off = off | bit; } else { on = on | bit; }
                    rp.pos += 1;
                }
                if dash && on == 0 && off == 0 { rp_err(rp, "Invalid group"); return -1; }
                rp.pos += 1;
                let mods = es.re_mods;
                es.re_mods = (mods | on) - ((mods | on) & off);
                let inner = rp_disjunction(es, rp);
                es.re_mods = mods;
                if rp_peek(rp) != 41 { rp_err(rp, "Invalid group"); return -1; }
                rp.pos += 1;
                atom = re_node(es, RN_GROUP, -1, inner, 0, 0);
            }
        } else {
            let idx = rp.ncap;
            rp.ncap += 1;
            while rp.names.len <= idx { rp.names.push(-1); }
            let inner = rp_disjunction(es, rp);
            if rp_peek(rp) != 41 { rp_err(rp, "Unterminated group"); return -1; }
            rp.pos += 1;
            atom = re_node(es, RN_GROUP, idx, inner, 0, 0);
        }
    } else if c == 46 {
        rp.pos += 1;
        atom = re_node(es, RN_ANY, 0, 0, 0, 0);
    } else if c == 91 {
        atom = rp_class(es, rp);
    } else if c == 92 {
        atom = rp_atom_escape(es, rp);
    } else if c == 42 || c == 43 || c == 63 {
        rp_err(rp, "Nothing to repeat");
        return -1;
    } else if c == 123 && rp_unicode(rp) {
        rp_err(rp, "Lone quantifier brackets");
        return -1;
    } else if c == 41 {
        rp_err(rp, "Unmatched ')'");
        return -1;
    } else {
        var cp = c;
        rp.pos += 1;
        if rp_unicode(rp) && cp >= 0xD800 && cp < 0xDC00 && rp_peek(rp) >= 0xDC00 && rp_peek(rp) < 0xE000 {
            cp = ((cp - 0xD800) << 10) + (rp_peek(rp) - 0xDC00) + 0x10000;
            rp.pos += 1;
        }
        atom = re_node(es, RN_CHAR, cp, 0, 0, 0);
    }
    if atom < 0 { return -1; }
    // quantifier
    let q = rp_peek(rp);
    var min: i64 = -1;
    var max: i64 = -1;
    if q == 42 { min = 0; max = -1; rp.pos += 1; }
    else if q == 43 { min = 1; max = -1; rp.pos += 1; }
    else if q == 63 { min = 0; max = 1; rp.pos += 1; }
    else if q == 123 {
        let save = rp.pos;
        rp.pos += 1;
        let lo = rp_digits(rp);
        var ok = lo >= 0;
        var hi = lo;
        if ok && rp_peek(rp) == 44 {
            rp.pos += 1;
            hi = rp_digits(rp);
            if hi < 0 { hi = -1; }
        }
        if ok && rp_peek(rp) == 125 {
            rp.pos += 1;
            min = lo;
            max = hi;
            if max >= 0 && max < min { rp_err(rp, "numbers out of order in {} quantifier"); return -1; }
        } else {
            rp.pos = save;
            if rp_unicode(rp) { rp_err(rp, "Incomplete quantifier"); return -1; }
        }
    }
    if min < 0 { return atom; }
    if !quantifiable { rp_err(rp, "Invalid quantifier"); return -1; }
    var greedy: i64 = 1;
    if rp_peek(rp) == 63 { greedy = 0; rp.pos += 1; }
    let r = re_node(es, RN_REPEAT, min, max, greedy, atom);
    es.re_code[r + 5] = cap_before;
    es.re_code[r + 6] = rp.ncap;
    return r;
}

fn rp_group_name(es: Es&, rp: RParse&) -> i64 {
    var name: u16[>..] = [];
    while rp.pos < rp.pat.len && rp.pat[rp.pos] != 62 { name.push(rp.pat[rp.pos]); rp.pos += 1; }
    if rp.pos >= rp.pat.len || name.len == 0 { return -1; }
    rp.pos += 1;
    return atom_units(es, name[..]);
}

fn rp_hex(rp: RParse&, n: i64) -> i64 {
    var v: i64 = 0;
    for i in n {
        let c = rp_at(rp, rp.pos + i);
        let d = digit_val(c);
        if c < 0 || d < 0 || d > 15 { return -1; }
        v = v * 16 + d;
    }
    rp.pos += n;
    return v;
}

// Parse the escape after a backslash that denotes a single character; returns code point or -1.
fn rp_char_escape(rp: RParse&, in_class: bool) -> i64 {
    let c = rp_peek(rp);
    rp.pos += 1;
    if c == 110 { return 10; }
    if c == 114 { return 13; }
    if c == 116 { return 9; }
    if c == 118 { return 11; }
    if c == 102 { return 12; }
    if c == 48 && !(rp_peek(rp) >= 48 && rp_peek(rp) <= 57) { return 0; }
    if c == 98 && in_class { return 8; }
    if c == 99 {
        let d = rp_peek(rp);
        if (d >= 65 && d <= 90) || (d >= 97 && d <= 122) { rp.pos += 1; return d % 32; }
        if in_class && ((d >= 48 && d <= 57) || d == 95) && !rp_unicode(rp) { rp.pos += 1; return d % 32; }
        rp.pos -= 1;
        return 92;
    }
    if c == 120 {
        let v = rp_hex(rp, 2);
        if v >= 0 { return v; }
        if rp_unicode(rp) { rp_err(rp, "Invalid escape"); }
        return 120;
    }
    if c == 117 {
        if rp_peek(rp) == 123 && rp_unicode(rp) {
            rp.pos += 1;
            var v: i64 = 0;
            var n: i64 = 0;
            while rp_peek(rp) >= 0 && rp_peek(rp) != 125 {
                let d = digit_val(rp_peek(rp));
                if d < 0 || d > 15 { rp_err(rp, "Invalid Unicode escape"); return 0; }
                v = v * 16 + d;
                n += 1;
                rp.pos += 1;
            }
            if rp_peek(rp) != 125 || n == 0 || v > 0x10FFFF { rp_err(rp, "Invalid Unicode escape"); return 0; }
            rp.pos += 1;
            return v;
        }
        let v = rp_hex(rp, 4);
        if v >= 0 {
            if rp_unicode(rp) && v >= 0xD800 && v < 0xDC00 && rp_peek(rp) == 92 && rp_at(rp, rp.pos + 1) == 117 {
                let save = rp.pos;
                rp.pos += 2;
                let w = rp_hex(rp, 4);
                if w >= 0xDC00 && w < 0xE000 { return ((v - 0xD800) << 10) + (w - 0xDC00) + 0x10000; }
                rp.pos = save;
            }
            return v;
        }
        if rp_unicode(rp) { rp_err(rp, "Invalid Unicode escape"); }
        return 117;
    }
    if c >= 48 && c <= 55 && !rp_unicode(rp) {
        // legacy octal
        var v = c - 48;
        if rp_peek(rp) >= 48 && rp_peek(rp) <= 55 { v = v * 8 + rp_peek(rp) - 48; rp.pos += 1;
            if v < 32 && rp_peek(rp) >= 48 && rp_peek(rp) <= 55 { v = v * 8 + rp_peek(rp) - 48; rp.pos += 1; } }
        return v;
    }
    if rp_unicode(rp) {
        let syntax = c == 94 || c == 36 || c == 92 || c == 46 || c == 42 || c == 43 || c == 63 || c == 40 || c == 41 || c == 91 || c == 93 || c == 123 || c == 125 || c == 124 || c == 47 || (in_class && c == 45);
        if !syntax { rp_err(rp, "Invalid escape"); }
    }
    if c < 0 { rp_err(rp, "\\ at end of pattern"); return 92; }
    if c >= 0xD800 && c < 0xDC00 && rp_unicode(rp) && rp_peek(rp) >= 0xDC00 && rp_peek(rp) < 0xE000 {
        let d = rp_peek(rp);
        rp.pos += 1;
        return ((c - 0xD800) << 10) + (d - 0xDC00) + 0x10000;
    }
    return c;
}

// Append predefined class ranges.
fn add_ranges_d(r: i64[>..]&) { r.push(48); r.push(57); }
fn add_ranges_w(r: i64[>..]&) { r.push(48); r.push(57); r.push(65); r.push(90); r.push(95); r.push(95); r.push(97); r.push(122); }
fn add_ranges_s(r: i64[>..]&) {
    r.push(9); r.push(13); r.push(32); r.push(32); r.push(0xA0); r.push(0xA0); r.push(0x1680); r.push(0x1680);
    r.push(0x2000); r.push(0x200A); r.push(0x2028); r.push(0x2029); r.push(0x202F); r.push(0x202F);
    r.push(0x205F); r.push(0x205F); r.push(0x3000); r.push(0x3000); r.push(0xFEFF); r.push(0xFEFF);
}
fn sort_ranges(r: i64[>..]&) {
    // insertion sort on pairs
    let n = r.len / 2;
    var i: i64 = 1;
    while i < n {
        let lo = r[i * 2];
        let hi = r[i * 2 + 1];
        var j = i - 1;
        while j >= 0 && r[j * 2] > lo { r[j * 2 + 2] = r[j * 2]; r[j * 2 + 3] = r[j * 2 + 1]; j -= 1; }
        r[j * 2 + 2] = lo;
        r[j * 2 + 3] = hi;
        i += 1;
    }
}
fn negate_ranges(src: const i64[:], out: i64[>..]&) {
    var tmp: i64[>..] = [];
    for x in src { tmp.push(x); }
    sort_ranges(tmp);
    var next: i64 = 0;
    var i: i64 = 0;
    while i < tmp.len {
        let lo = tmp[i];
        let hi = tmp[i + 1];
        if lo > next { out.push(next); out.push(lo - 1); }
        if hi + 1 > next { next = hi + 1; }
        i += 2;
    }
    if next <= 0x10FFFF { out.push(next); out.push(0x10FFFF); }
}
fn prop_digit(c: u8) -> i64 {
    if c >= 'A' && c <= 'Z' { return (c - 'A') as i64; }
    if c >= 'a' && c <= 'z' { return (c - 'a') as i64 + 26; }
    if c >= '0' && c <= '9' { return (c - '0') as i64 + 52; }
    if c == '-' { return 62; }
    return 63;
}
// Adds the code points of a Unicode property; `name` is as in es_unicode_props.
fn add_property_ranges(name: const u8[:], r: i64[>..]&) -> bool {
    let t = UNICODE_PROPS[..];
    var i: i64 = 0;
    while i < t.len {
        var found = false;
        loop {
            let st = i;
            while t[i] != ',' && t[i] != ':' { i += 1; }
            if t[st..i] == name { found = true; }
            i += 1;
            if t[i - 1] == ':' { break; }
        }
        if !found { while t[i] != ';' { i += 1; } i += 1; continue; }
        var at: i64 = 0;
        var first = true;
        while t[i] != ';' {
            var n: i64 = 0;
            var sh: i64 = 1;
            loop {
                let d = prop_digit(t[i]);
                i += 1;
                n += (d & 31) * sh;
                sh = sh * 32;
                if d < 32 { break; }
            }
            at += n;
            r.push(at);
            if !first { at += 1; }
            first = !first;
        }
        return true;
    }
    return false;
}

// \p{Name} or \P{Name}; pos is after 'p'/'P'. Appends ranges (possibly negated).
fn rp_property(rp: RParse&, neg: bool, r: i64[>..]&) {
    if rp_peek(rp) != 123 { rp_err(rp, "Invalid property name"); return; }
    rp.pos += 1;
    var name: u8[>..] = [];
    while rp_peek(rp) >= 0 && rp_peek(rp) != 125 { name.push(rp_peek(rp) as! u8); rp.pos += 1; }
    if rp_peek(rp) != 125 { rp_err(rp, "Invalid property name"); return; }
    rp.pos += 1;
    var st: i64 = 0;
    for c, i in name { if c == '=' { st = i; } }
    var tmp: i64[>..] = [];
    var key: u8[>..] = [];
    if st == 0 { key.append(name[..]); }
    else if name[..st] == "General_Category" || name[..st] == "gc" { key.append(name[st + 1..]); }
    else if name[..st] == "Script" || name[..st] == "sc" { key.append("sc"); key.append(name[st..]); }
    else if name[..st] == "Script_Extensions" || name[..st] == "scx" { key.append("scx"); key.append(name[st..]); }
    if (st == 0 && name.contains('=')) || !add_property_ranges(key[..], tmp) { rp_err(rp, "Invalid property name"); return; }
    if neg { negate_ranges(tmp[..], r); } else { for x in tmp { r.push(x); } }
}

// Class escape inside or outside []: \d \D \w \W \s \S \p \P. Returns true if handled.
fn rp_class_escape(rp: RParse&, c: i64, r: i64[>..]&) -> bool {
    if c == 100 || c == 68 || c == 119 || c == 87 || c == 115 || c == 83 {
        var tmp: i64[>..] = [];
        if c == 100 || c == 68 { add_ranges_d(tmp); }
        if c == 119 || c == 87 { add_ranges_w(tmp); }
        if c == 115 || c == 83 { add_ranges_s(tmp); }
        if c == 68 || c == 87 || c == 83 { negate_ranges(tmp[..], r); } else { for x in tmp { r.push(x); } }
        rp.pos += 1;
        return true;
    }
    if (c == 112 || c == 80) && rp_unicode(rp) {
        rp.pos += 1;
        rp_property(rp, c == 80, r);
        return true;
    }
    return false;
}

// Sets of characters, for classes with the v flag: ranges in order, apart.
fn vs_tidy(r: i64[>..]&) {
    var i: i64 = 2;
    while i < r.len {
        let lo = r[i];
        let hi = r[i + 1];
        var j = i - 2;
        while j >= 0 && r[j] > lo { r[j + 2] = r[j]; r[j + 3] = r[j + 1]; j -= 2; }
        r[j + 2] = lo; r[j + 3] = hi;
        i += 2;
    }
    var n: i64 = 0;
    i = 0;
    while i < r.len {
        if n > 0 && r[i] <= r[n - 1] + 1 { if r[i + 1] > r[n - 1] { r[n - 1] = r[i + 1]; } }
        else { r[n] = r[i]; r[n + 1] = r[i + 1]; n += 2; }
        i += 2;
    }
    r.resize(n, 0);
}
fn vs_not(a: i64[>..]&, r: i64[>..]&) {
    vs_tidy(a);
    var at: i64 = 0;
    var i: i64 = 0;
    while i < a.len {
        if a[i] > at { r.push(at); r.push(a[i] - 1); }
        at = a[i + 1] + 1;
        i += 2;
    }
    if at <= 0x10FFFF { r.push(at); r.push(0x10FFFF); }
}
fn vs_and(a: i64[>..]&, b: i64[>..]&) {
    vs_tidy(a); vs_tidy(b);
    var r: i64[>..] = [];
    var i: i64 = 0;
    var j: i64 = 0;
    while i < a.len && j < b.len {
        let lo = max(a[i], b[j]);
        let hi = min(a[i + 1], b[j + 1]);
        if lo <= hi { r.push(lo); r.push(hi); }
        if a[i + 1] < b[j + 1] { i += 2; } else { j += 2; }
    }
    a.clear();
    for x in r { a.push(x); }
}
// Is c one that stands for nothing by itself in such a class?
fn vs_syntax(c: i64) -> bool { return c == '(' || c == ')' || c == '[' || c == ']' || c == '{' || c == '}' || c == '/' || c == '-' || c == '|'; }
fn vs_double(c: i64) -> bool { return c == '&' || c == '!' || c == '#' || c == '$' || c == '%' || c == '*' || c == '+' || c == ',' || c == '.' || c == ':' || c == ';' || c == '<' || c == '=' || c == '>' || c == '?' || c == '@' || c == '^' || c == '`' || c == '~'; }
fn vs_char(rp: RParse&) -> i64 {
    let c = rp_peek(rp);
    if c == 92 {
        rp.pos += 1;
        let d = rp_peek(rp);
        if d == 45 || (vs_double(d) && d != '$' && d != '^') { rp.pos += 1; return d; }
        return rp_char_escape(rp, true);
    }
    if vs_syntax(c) || (vs_double(c) && rp_at(rp, rp.pos + 1) == c) { rp_err(rp, "Invalid character in character class"); return -1; }
    rp.pos += 1;
    if c >= 0xD800 && c < 0xDC00 && rp_peek(rp) >= 0xDC00 && rp_peek(rp) < 0xE000 {
        let lo = rp_peek(rp);
        rp.pos += 1;
        return ((c - 0xD800) << 10) + (lo - 0xDC00) + 0x10000;
    }
    return c;
}
// The set from mark on, without or only with what is in the one from m2 on.
fn vs_combine(rp: RParse&, mark: i64, m2: i64, without: bool) {
    var a: i64[>..] = [];
    var b: i64[>..] = [];
    for i in mark..m2 { a.push(rp.vs[i]); }
    for i in m2..rp.vs.len { b.push(rp.vs[i]); }
    if without { var nb: i64[>..] = []; vs_not(b, nb); vs_and(a, nb); } else { vs_and(a, b); }
    rp.vs.resize(mark, 0);
    for x in a { rp.vs.push(x); }
}
fn vs_flip(rp: RParse&, mark: i64) {
    var a: i64[>..] = [];
    var r: i64[>..] = [];
    for i in mark..rp.vs.len { a.push(rp.vs[i]); }
    vs_not(a, r);
    rp.vs.resize(mark, 0);
    for x in r { rp.vs.push(x); }
}
fn vs_escape(rp: RParse&, d: i64) -> bool {
    var r: i64[>..] = [];
    if !rp_class_escape(rp, d, r) { return false; }
    for x in r { rp.vs.push(x); }
    return true;
}
// One thing in a class: whether it was a single character.
recursive fn vs_operand(rp: RParse&) -> bool {
    let c = rp_peek(rp);
    if c == '[' { rp.pos += 1; vs_set(rp); return false; }
    if c == 92 {
        let d = rp_at(rp, rp.pos + 1);
        if d == 'q' && rp_at(rp, rp.pos + 2) == '{' {
            rp.pos += 3;
            while !rp.err && rp_peek(rp) != '}' {
                if rp_peek(rp) < 0 { rp_err(rp, "Invalid escape"); return false; }
                if rp_peek(rp) == '|' { rp.pos += 1; continue; }
                let x = vs_char(rp);
                if rp_peek(rp) == '}' || rp_peek(rp) == '|' { rp.vs.push(x); rp.vs.push(x); }
                else { while rp_peek(rp) >= 0 && rp_peek(rp) != '}' && rp_peek(rp) != '|' { let _y = vs_char(rp); if rp.err { return false; } } }
            }
            rp.pos += 1;
            return false;
        }
        rp.pos += 1;
        if vs_escape(rp, d) { return false; }
        rp.pos -= 1;
    }
    let x = vs_char(rp);
    rp.vs.push(x); rp.vs.push(x);
    return true;
}
// A class, after its opening bracket: its ranges go on rp.vs.
recursive fn vs_set(rp: RParse&) {
    var neg = false;
    if rp_peek(rp) == 94 { neg = true; rp.pos += 1; }
    let mark = rp.vs.len;
    var first = true;
    var op: i64 = 0;   // '&' or '-' once one was seen; 1 for a union
    while !rp.err {
        let c = rp_peek(rp);
        if c < 0 { rp_err(rp, "Unterminated character class"); return; }
        if c == 93 { rp.pos += 1; break; }
        if !first && (c == '&' || c == '-') && rp_at(rp, rp.pos + 1) == c {
            if op != 0 && op != c { rp_err(rp, "Invalid set operation in character class"); return; }
            op = c;
            rp.pos += 2;
            if rp_peek(rp) == '&' { rp_err(rp, "Invalid character in character class"); return; }
            let m2 = rp.vs.len;
            let _one = vs_operand(rp);
            vs_combine(rp, mark, m2, c == '-');
            continue;
        }
        if op == '&' || op == '-' { rp_err(rp, "Invalid set operation in character class"); return; }
        if !first { op = 1; }
        let one = vs_operand(rp);
        if one && rp_peek(rp) == '-' && rp_at(rp, rp.pos + 1) != '-' {
            rp.pos += 1;
            let hi = vs_char(rp);
            let at = rp.vs.len - 1;
            if hi < rp.vs[at] { rp_err(rp, "Range out of order in character class"); return; }
            rp.vs[at] = hi;
            op = 1;
        }
        first = false;
    }
    if neg { vs_flip(rp, mark); }
}

fn rp_class(es: Es&, rp: RParse&) -> i64 {
    rp.pos += 1;
    if (rp.flags & RE_VSETS) != 0 {
        rp.vs.clear();
        vs_set(rp);
        let at = re_list(es, rp.vs[..]);
        return re_node(es, RN_CLASS, at, rp.vs.len / 2, 0, 0);
    }
    var neg: i64 = 0;
    if rp_peek(rp) == 94 { neg = 1; rp.pos += 1; }
    var r: i64[>..] = [];
    loop {
        let c = rp_peek(rp);
        if c < 0 { rp_err(rp, "Unterminated character class"); return -1; }
        if c == 93 { rp.pos += 1; break; }
        // nested class (v flag) — treat [ literally otherwise
        var lo: i64 = -1;
        if c == 92 {
            rp.pos += 1;
            let d = rp_peek(rp);
            if rp_class_escape(rp, d, r) { continue; }
            if d == 45 { rp.pos += 1; lo = 45; }
            else { lo = rp_char_escape(rp, true); }
        } else {
            rp.pos += 1;
            lo = c;
            if rp_unicode(rp) && c >= 0xD800 && c < 0xDC00 && rp_peek(rp) >= 0xDC00 && rp_peek(rp) < 0xE000 {
                lo = ((c - 0xD800) << 10) + (rp_peek(rp) - 0xDC00) + 0x10000;
                rp.pos += 1;
            }
        }
        if rp_peek(rp) == 45 && rp_at(rp, rp.pos + 1) != 93 && rp_at(rp, rp.pos + 1) >= 0 {
            let save = rp.pos;
            rp.pos += 1;
            var hi: i64 = -1;
            let e = rp_peek(rp);
            if e == 92 {
                rp.pos += 1;
                let d = rp_peek(rp);
                var tmp: i64[>..] = [];
                if rp_class_escape(rp, d, tmp) {
                    // [a-\d]: literal '-' in annex B
                    r.push(lo); r.push(lo); r.push(45); r.push(45);
                    for x in tmp { r.push(x); }
                    continue;
                }
                hi = rp_char_escape(rp, true);
            } else {
                rp.pos += 1;
                hi = e;
                if rp_unicode(rp) && e >= 0xD800 && e < 0xDC00 && rp_peek(rp) >= 0xDC00 && rp_peek(rp) < 0xE000 {
                    hi = ((e - 0xD800) << 10) + (rp_peek(rp) - 0xDC00) + 0x10000;
                    rp.pos += 1;
                }
            }
            if hi < lo { rp_err(rp, "Range out of order in character class"); return -1; }
            let _s = save;
            r.push(lo); r.push(hi);
            continue;
        }
        r.push(lo); r.push(lo);
    }
    vs_tidy(r);
    let st = re_list(es, r[..]);
    return re_node(es, RN_CLASS, st, r.len / 2, neg, 0);
}

fn rp_atom_escape(es: Es&, rp: RParse&) -> i64 {
    rp.pos += 1;
    let c = rp_peek(rp);
    var r: i64[>..] = [];
    if rp_class_escape(rp, c, r) {
        vs_tidy(r);
        let st = re_list(es, r[..]);
        return re_node(es, RN_CLASS, st, r.len / 2, 0, 0);
    }
    if c >= 49 && c <= 57 {
        let save = rp.pos;
        let n = rp_digits(rp);
        if n <= rp.total_caps || rp_unicode(rp) {
            if n > rp.total_caps { rp_err(rp, "Invalid escape"); return -1; }
            return re_node(es, RN_BACKREF, n, 0, 0, 0);
        }
        rp.pos = save;
        if c >= 56 { rp.pos += 1; return re_node(es, RN_CHAR, c, 0, 0, 0); }
    }
    if c == 107 && (rp.has_names || rp_unicode(rp)) {
        rp.pos += 1;
        if rp_peek(rp) != 60 { rp_err(rp, "Invalid named reference"); return -1; }
        rp.pos += 1;
        var name: u16[>..] = [];
        while rp.pos < rp.pat.len && rp.pat[rp.pos] != 62 { name.push(rp.pat[rp.pos]); rp.pos += 1; }
        if rp.pos >= rp.pat.len { rp_err(rp, "Invalid named reference"); return -1; }
        rp.pos += 1;
        return re_node(es, RN_NAMED_BACKREF, atom_units(es, name[..]), 0, 0, 0);
    }
    let cp = rp_char_escape(rp, false);
    return re_node(es, RN_CHAR, cp, 0, 0, 0);
}

// Compile pattern; returns program index (into re_progs / RP_STRIDE) or -1 with error message in es.buf.
fn re_compile(es: Es&, src: i64, flags: i64) -> i64 {
    let key = (src as u64) * 1024 + (flags as u64);
    let cached = es.re_prog_cache.get(key);
    if cached { return cached; }
    var rp = RParse {};
    for u in str_units(es, src) { rp.pat.push(u); }
    rp.flags = flags;
    rp.names.push(-1);
    rp_count_groups(rp);
    let code_mark = es.re_code.len;
    es.re_mods = flags & (RE_ICASE | RE_MULTI | RE_DOTALL);
    let root = rp_disjunction(es, rp);
    if !rp.err && rp.pos < rp.pat.len { rp_err(rp, "Unmatched ')'"); }
    if rp.err {
        let flag_text = re_flags_string(es, flags);
        es.buf.clear();
        es.buf.append("Invalid regular expression: /");
        str_utf8(es, src, es.buf);
        es.buf.push('/');
        str_utf8(es, flag_text, es.buf);
        es.buf.append(": ");
        es.buf.append(rp.msg[..]);
        es.re_code.resize(code_mark);
        return -1;
    }
    while rp.names.len < rp.ncap { rp.names.push(-1); }
    // resolve named backrefs: walk nodes created in this compile
    re_fix_named(es, root, rp.names[..]);
    let names_start = re_list(es, rp.names[..]);
    let first = re_first_char(es, root);
    let id = es.re_progs.len / RP_STRIDE;
    es.re_progs.push(root);
    es.re_progs.push(rp.ncap);
    es.re_progs.push(flags);
    es.re_progs.push(names_start);
    es.re_progs.push(first);
    var hn: i64 = 0;
    if rp.has_names { hn = 1; }
    es.re_progs.push(hn);
    es.re_prog_cache.insert(key, id);
    return id;
}
recursive fn re_fix_named(es: Es&, n: i64, names: const i64[:]) {
    let k = es.re_code[n];
    if k == RN_NAMED_BACKREF {
        let nm = es.re_code[n + 1];
        var idx: i64 = 0;
        for x, i in names { if x == nm { idx = i; } }
        es.re_code[n] = RN_BACKREF;
        es.re_code[n + 1] = idx;
        return;
    }
    if k == RN_SEQ || k == RN_ALT {
        let l = es.re_code[n + 1];
        for i in es.re_code[n + 2] { re_fix_named(es, es.re_code[l + i], names); }
        return;
    }
    if k == RN_GROUP { re_fix_named(es, es.re_code[n + 2], names); return; }
    if k == RN_REPEAT { re_fix_named(es, es.re_code[n + 4], names); return; }
    if k == RN_LOOK { re_fix_named(es, es.re_code[n + 3], names); return; }
}
recursive fn re_first_char(es: Es&, n: i64) -> i64 {
    let k = es.re_code[n];
    if k == RN_CHAR && (es.re_code[n + 4] & RE_ICASE) != 0 { return -1; }
    if k == RN_CHAR { let c = es.re_code[n + 1]; if c < 0x10000 { return c; } return -1; }
    if k == RN_SEQ { return re_first_char(es, es.re_code[es.re_code[n + 1]]); }
    if k == RN_GROUP { return re_first_char(es, es.re_code[n + 2]); }
    if k == RN_REPEAT && es.re_code[n + 1] > 0 { return re_first_char(es, es.re_code[n + 4]); }
    return -1;
}

// ---------------------------------------------------------------------------
// Matcher

fn re_unit(es: const Es&, pos: i64) -> i64 { return es.units[es.re_s_start + pos] as i64; }
fn re_read(es: const Es&, pos: i64) -> i64, i64 {
    let c = re_unit(es, pos);
    if (es.re_flags & (RE_UNICODE | RE_VSETS)) != 0 && c >= 0xD800 && c < 0xDC00 && pos + 1 < es.re_s_len {
        let d = re_unit(es, pos + 1);
        if d >= 0xDC00 && d < 0xE000 { return ((c - 0xD800) << 10) + (d - 0xDC00) + 0x10000, 2; }
    }
    return c, 1;
}
fn re_fold(c: i64) -> i64 { return lower_unit(c); }
fn re_is_word(c: i64) -> bool { return (c >= 48 && c <= 57) || (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || c == 95; }
fn re_is_lt(c: i64) -> bool { return c == 10 || c == 13 || c == 0x2028 || c == 0x2029; }

fn re_in_ranges(es: const Es&, st: i64, n: i64, c: i64) -> bool {
    var lo: i64 = 0;
    var hi = n;
    while lo < hi {
        let mid = (lo + hi) / 2;
        if c > es.re_code[st + mid * 2 + 1] { lo = mid + 1; }
        else if c < es.re_code[st + mid * 2] { hi = mid; }
        else { return true; }
    }
    return false;
}
fn re_class_match(es: const Es&, nd: i64, c: i64) -> bool {
    let st = es.re_code[nd + 1];
    let n = es.re_code[nd + 2];
    var hit = re_in_ranges(es, st, n, c);
    if !hit && (es.re_code[nd + 4] & RE_ICASE) != 0 {
        let l = lower_unit(c);
        let u = upper_unit(c);
        hit = (l != c && re_in_ranges(es, st, n, l)) || (u != c && re_in_ranges(es, st, n, u));
    }
    if es.re_code[nd + 3] != 0 { return !hit; }
    return hit;
}
// Single-character node test at pos. Returns width or -1.
// Is this atom always exactly one character, with no captures?
recursive fn re_is_single(es: const Es&, nd: i64) -> bool {
    let k = es.re_code[nd];
    if k == RN_CHAR || k == RN_ANY || k == RN_CLASS { return true; }
    if k == RN_GROUP { return es.re_code[nd + 1] < 0 && re_is_single(es, es.re_code[nd + 2]); }
    if k == RN_SEQ { return es.re_code[nd + 2] == 1 && re_is_single(es, es.re_code[es.re_code[nd + 1]]); }
    if k == RN_ALT {
        for i in es.re_code[nd + 2] { if !re_is_single(es, es.re_code[es.re_code[nd + 1] + i]) { return false; } }
        return true;
    }
    return false;
}
recursive fn re_single(es: const Es&, nd: i64, pos: i64) -> i64 {
    let kd = es.re_code[nd];
    if kd == RN_GROUP { return re_single(es, es.re_code[nd + 2], pos); }
    if kd == RN_SEQ { return re_single(es, es.re_code[es.re_code[nd + 1]], pos); }
    if kd == RN_ALT {
        for i in es.re_code[nd + 2] {
            let w = re_single(es, es.re_code[es.re_code[nd + 1] + i], pos);
            if w >= 0 { return w; }
        }
        return -1;
    }
    if pos >= es.re_s_len { return -1; }
    let c, w = re_read(es, pos);
    let k = es.re_code[nd];
    if k == RN_CHAR {
        let want = es.re_code[nd + 1];
        if c == want { return w; }
        if (es.re_code[nd + 4] & RE_ICASE) != 0 && re_fold(c) == re_fold(want) { return w; }
        return -1;
    }
    if k == RN_ANY {
        if (es.re_code[nd + 4] & RE_DOTALL) == 0 && re_is_lt(c) { return -1; }
        return w;
    }
    if re_class_match(es, nd, c) { return w; }
    return -1;
}

fn re_push_k(es: Es&, kind: i64, a: i64, b: i64, c: i64, next: i64) -> i64 {
    let k = es.re_stack.len;
    es.re_stack.push(kind);
    es.re_stack.push(a);
    es.re_stack.push(b);
    es.re_stack.push(c);
    es.re_stack.push(next);
    return k;
}

// Match node `nd` at `pos`, then continuation `k`. Nesting is bounded so a
// pathological pattern fails to match instead of exhausting the call stack.
recursive fn re_m(es: Es&, nd: i64, pos: i64, k: i64) -> bool {
    if es.re_depth > RE_DEPTH_LIMIT { es.re_steps = RE_STEP_LIMIT + 1; return false; }
    es.re_depth += 1;
    let r = re_m_node(es, nd, pos, k);
    es.re_depth -= 1;
    return r;
}
recursive fn re_m_node(es: Es&, nd: i64, pos: i64, k: i64) -> bool {
    es.re_steps += 1;
    if es.re_steps > RE_STEP_LIMIT { return false; }
    let kind = es.re_code[nd];
    if kind == RN_CHAR || kind == RN_ANY || kind == RN_CLASS {
        let w = re_single(es, nd, pos);
        if w < 0 { return false; }
        return re_k(es, k, pos + w);
    }
    if kind == RN_SEQ {
        let l = es.re_code[nd + 1];
        let n = es.re_code[nd + 2];
        let mark = es.re_stack.len;
        let nk = re_push_k(es, RK_SEQ, nd, 1, 0, k);
        let r = re_m(es, es.re_code[l], pos, nk);
        es.re_stack.resize(mark);
        let _n = n;
        return r;
    }
    if kind == RN_ALT {
        let l = es.re_code[nd + 1];
        let n = es.re_code[nd + 2];
        for i in n {
            if re_m(es, es.re_code[l + i], pos, k) { return true; }
            if es.re_steps > RE_STEP_LIMIT { return false; }
        }
        return false;
    }
    if kind == RN_GROUP {
        let cap = es.re_code[nd + 1];
        if cap < 0 { return re_m(es, es.re_code[nd + 2], pos, k); }
        let mark = es.re_stack.len;
        let nk = re_push_k(es, RK_GROUP_END, cap, pos, 0, k);
        let r = re_m(es, es.re_code[nd + 2], pos, nk);
        es.re_stack.resize(mark);
        return r;
    }
    if kind == RN_REPEAT { return re_rep(es, nd, 0, pos, k); }
    if kind == RN_BOL {
        if pos == 0 { return re_k(es, k, pos); }
        if (es.re_code[nd + 4] & RE_MULTI) != 0 && re_is_lt(re_unit(es, pos - 1)) { return re_k(es, k, pos); }
        return false;
    }
    if kind == RN_EOL {
        if pos == es.re_s_len { return re_k(es, k, pos); }
        if (es.re_code[nd + 4] & RE_MULTI) != 0 && re_is_lt(re_unit(es, pos)) { return re_k(es, k, pos); }
        return false;
    }
    if kind == RN_WORDB || kind == RN_NWORDB {
        let a = pos > 0 && re_is_word(re_unit(es, pos - 1));
        let b = pos < es.re_s_len && re_is_word(re_unit(es, pos));
        let at = a != b;
        if (kind == RN_WORDB) == at { return re_k(es, k, pos); }
        return false;
    }
    if kind == RN_BACKREF {
        let n = es.re_code[nd + 1];
        let s = es.re_caps[n * 2];
        let e = es.re_caps[n * 2 + 1];
        if s < 0 || e < 0 { return re_k(es, k, pos); }
        let len = e - s;
        if pos + len > es.re_s_len { return false; }
        for i in len {
            let a = re_unit(es, s + i);
            let b = re_unit(es, pos + i);
            if a != b {
                if (es.re_code[nd + 4] & RE_ICASE) == 0 || re_fold(a) != re_fold(b) { return false; }
            }
        }
        return re_k(es, k, pos + len);
    }
    if kind == RN_LOOK {
        let behind = es.re_code[nd + 1] != 0;
        let neg = es.re_code[nd + 2] != 0;
        let child = es.re_code[nd + 3];
        let mark = es.re_stack.len;
        let sv = es.re_saved.len;
        let nc = es.re_caps.len;
        for i in nc { es.re_saved.push(es.re_caps[i]); }
        var hit = false;
        if !behind {
            let nk = re_push_k(es, RK_TRUE, 0, 0, 0, -1);
            hit = re_m(es, child, pos, nk);
        } else {
            let nk = re_push_k(es, RK_LB_END, pos, 0, 0, -1);
            var st = pos;
            while st >= 0 {
                if re_m(es, child, st, nk) { hit = true; break; }
                st -= 1;
            }
        }
        es.re_stack.resize(mark);
        if neg {
            for i in nc { es.re_caps[i] = es.re_saved[sv + i]; }
            es.re_saved.resize(sv);
            if hit { return false; }
            return re_k(es, k, pos);
        }
        if !hit { for i in nc { es.re_caps[i] = es.re_saved[sv + i]; } es.re_saved.resize(sv); return false; }
        if re_k(es, k, pos) { es.re_saved.resize(sv); return true; }
        for i in nc { es.re_caps[i] = es.re_saved[sv + i]; }
        es.re_saved.resize(sv);
        return false;
    }
    return re_k(es, k, pos);
}

recursive fn re_k(es: Es&, k: i64, pos: i64) -> bool {
    if k < 0 { es.re_end = pos; return true; }
    let kind = es.re_stack[k];
    let a = es.re_stack[k + 1];
    let b = es.re_stack[k + 2];
    let c = es.re_stack[k + 3];
    let next = es.re_stack[k + 4];
    if kind == RK_SEQ {
        let l = es.re_code[a + 1];
        let n = es.re_code[a + 2];
        let child = es.re_code[l + b];
        if b == n - 1 { return re_m(es, child, pos, next); }
        let mark = es.re_stack.len;
        let nk = re_push_k(es, RK_SEQ, a, b + 1, 0, next);
        let r = re_m(es, child, pos, nk);
        es.re_stack.resize(mark);
        return r;
    }
    if kind == RK_GROUP_END {
        let os = es.re_caps[a * 2];
        let oe = es.re_caps[a * 2 + 1];
        es.re_caps[a * 2] = b;
        es.re_caps[a * 2 + 1] = pos;
        if re_k(es, next, pos) { return true; }
        es.re_caps[a * 2] = os;
        es.re_caps[a * 2 + 1] = oe;
        return false;
    }
    if kind == RK_REPEAT {
        let min = es.re_code[a + 1];
        if pos == c && b > min { return false; }
        return re_rep(es, a, b, pos, next);
    }
    if kind == RK_TRUE { return true; }
    if kind == RK_LB_END { return pos == a; }
    return false;
}

recursive fn re_rep(es: Es&, nd: i64, count: i64, pos: i64, k: i64) -> bool {
    let min = es.re_code[nd + 1];
    let max = es.re_code[nd + 2];
    let greedy = es.re_code[nd + 3] != 0;
    let child = es.re_code[nd + 4];
    if count == 0 && re_is_single(es, child) {
        // iterative fast path: record end positions on es.re_ends
        let eb = es.re_ends.len;
        es.re_ends.push(pos);
        var p = pos;
        while max < 0 || es.re_ends.len - eb - 1 < max {
            let w = re_single(es, child, p);
            if w < 0 { break; }
            p += w;
            es.re_ends.push(p);
        }
        let n = es.re_ends.len - eb - 1;
        if n < min { es.re_ends.resize(eb); return false; }
        if greedy {
            var i = n;
            while i >= min {
                if re_k(es, k, es.re_ends[eb + i]) { es.re_ends.resize(eb); return true; }
                if es.re_steps > RE_STEP_LIMIT { es.re_ends.resize(eb); return false; }
                es.re_steps += 1;
                i -= 1;
            }
            es.re_ends.resize(eb);
            return false;
        }
        var i = min;
        while i <= n {
            if re_k(es, k, es.re_ends[eb + i]) { es.re_ends.resize(eb); return true; }
            if es.re_steps > RE_STEP_LIMIT { es.re_ends.resize(eb); return false; }
            es.re_steps += 1;
            i += 1;
        }
        es.re_ends.resize(eb);
        return false;
    }
    // captures inside the quantified atom reset for each iteration
    let cs = es.re_code[nd + 5];
    let ce = es.re_code[nd + 6];
    let sv = es.re_saved.len;
    if ce > cs {
        for i in cs..ce { es.re_saved.push(es.re_caps[i * 2]); es.re_saved.push(es.re_caps[i * 2 + 1]); }
    }
    let nsv = es.re_saved.len - sv;
    let can_more = max < 0 || count < max;
    if count < min {
        let mark = es.re_stack.len;
        let nk = re_push_k(es, RK_REPEAT, nd, count + 1, pos, k);
        for i in cs..ce { es.re_caps[i * 2] = -1; es.re_caps[i * 2 + 1] = -1; }
        let r = re_m(es, child, pos, nk);
        es.re_stack.resize(mark);
        if !r { for i in nsv { es.re_caps[cs * 2 + i] = es.re_saved[sv + i]; } }
        es.re_saved.resize(sv);
        return r;
    }
    if greedy {
        if can_more {
            let mark = es.re_stack.len;
            let nk = re_push_k(es, RK_REPEAT, nd, count + 1, pos, k);
            for i in cs..ce { es.re_caps[i * 2] = -1; es.re_caps[i * 2 + 1] = -1; }
            let r = re_m(es, child, pos, nk);
            es.re_stack.resize(mark);
            if r { es.re_saved.resize(sv); return true; }
            for i in nsv { es.re_caps[cs * 2 + i] = es.re_saved[sv + i]; }
        }
        es.re_saved.resize(sv);
        return re_k(es, k, pos);
    }
    es.re_saved.resize(sv);
    if re_k(es, k, pos) { return true; }
    if !can_more { return false; }
    let sv2 = es.re_saved.len;
    for i in cs..ce { es.re_saved.push(es.re_caps[i * 2]); es.re_saved.push(es.re_caps[i * 2 + 1]); }
    let mark = es.re_stack.len;
    let nk = re_push_k(es, RK_REPEAT, nd, count + 1, pos, k);
    for i in cs..ce { es.re_caps[i * 2] = -1; es.re_caps[i * 2 + 1] = -1; }
    let r = re_m(es, child, pos, nk);
    es.re_stack.resize(mark);
    if !r { for i in nsv { es.re_caps[cs * 2 + i] = es.re_saved[sv2 + i]; } }
    es.re_saved.resize(sv2);
    return r;
}

// Run program on string s from index `from`. Returns match start or -1; captures in es.re_caps.
fn re_exec_at(es: Es&, prog: i64, s: i64, from: i64, sticky: bool) -> i64 {
    let base = prog * RP_STRIDE;
    let root = es.re_progs[base];
    let ncap = es.re_progs[base + 1];
    let first = es.re_progs[base + 4];
    es.re_flags = es.re_progs[base + 2];
    es.re_s_start = es.strs[s].start;
    es.re_s_len = es.strs[s].len;
    es.re_ncap = ncap;
    es.re_steps = 0;
    es.re_depth = 0;
    es.re_stack.clear();
    var st = from;
    while st <= es.re_s_len {
        if first >= 0 && !sticky {
            while st < es.re_s_len && re_unit(es, st) != first { st += 1; }
            if st >= es.re_s_len { return -1; }
        }
        es.re_caps.clear();
        for i in ncap * 2 { es.re_caps.push(-1); }
        es.re_end = -1;
        if re_m(es, root, st, -1) {
            es.re_caps[0] = st;
            es.re_caps[1] = es.re_end;
            return st;
        }
        if sticky || es.re_steps > RE_STEP_LIMIT { return -1; }
        // advance (by code point in unicode mode)
        if (es.re_flags & (RE_UNICODE | RE_VSETS)) != 0 && st < es.re_s_len {
            let c, w = re_read(es, st);
            st += w;
        } else {
            st += 1;
        }
    }
    return -1;
}

// ---------------------------------------------------------------------------
// RegExp objects

fn re_flag_bits(es: const Es&, f: i64) -> i64 {
    var bits: i64 = 0;
    for i in es.strs[f].len {
        let c = unit_at(es, f, i);
        var b: i64 = 0;
        if c == 103 { b = RE_GLOBAL; }
        else if c == 105 { b = RE_ICASE; }
        else if c == 109 { b = RE_MULTI; }
        else if c == 115 { b = RE_DOTALL; }
        else if c == 117 { b = RE_UNICODE; }
        else if c == 121 { b = RE_STICKY; }
        else if c == 100 { b = RE_INDICES; }
        else if c == 118 { b = RE_VSETS; }
        if b == 0 || (bits & b) != 0 { return -1; }
        bits = bits | b;
    }
    if (bits & RE_UNICODE) != 0 && (bits & RE_VSETS) != 0 { return -1; }
    return bits;
}
fn re_flags_string(es: Es&, bits: i64) -> i64 {
    var b: u8[>..] = [];
    if (bits & RE_INDICES) != 0 { b.push('d'); }
    if (bits & RE_GLOBAL) != 0 { b.push('g'); }
    if (bits & RE_ICASE) != 0 { b.push('i'); }
    if (bits & RE_MULTI) != 0 { b.push('m'); }
    if (bits & RE_DOTALL) != 0 { b.push('s'); }
    if (bits & RE_UNICODE) != 0 { b.push('u'); }
    if (bits & RE_VSETS) != 0 { b.push('v'); }
    if (bits & RE_STICKY) != 0 { b.push('y'); }
    return atom(es, b[..]);
}

// Create a RegExp object. src and flags are string ids.
fn regexp_create(es: Es&, src: i64, flags: i64) -> i64, bool {
    let bits = re_flag_bits(es, flags);
    if bits < 0 {
        es.buf.clear();
        es.buf.append("Invalid flags supplied to RegExp constructor '");
        str_utf8(es, flags, es.buf);
        es.buf.append("'");
        es.exc = make_error(es, P_SYNTAX_ERROR, es.buf[..]);
        return -1, false;
    }
    let sa = intern(es, src);
    let prog = re_compile(es, sa, bits);
    if prog < 0 {
        es.exc = make_error(es, P_SYNTAX_ERROR, es.buf[..]);
        return -1, false;
    }
    let o = obj_new(es, P_REGEXP, OC_REGEXP);
    es.objs[o].a = sa;
    es.objs[o].b = bits;
    es.objs[o].c = prog;
    add_prop(es, o, A_LAST_INDEX, v_int(0), PF_WRITE);
    return o, true;
}

fn init_regexp(es: Es&) {
    let c = def_ctor(es, "RegExp", 950, 2, P_REGEXP);
    def_fn(es, P_REGEXP, "exec", 951, 1);
    def_fn(es, P_REGEXP, "test", 952, 1);
    def_fn(es, P_REGEXP, "toString", 953, 0);
    def_getter(es, P_REGEXP, "source", 954);
    def_getter(es, P_REGEXP, "flags", 955);
    def_getter(es, P_REGEXP, "global", 956);
    def_getter(es, P_REGEXP, "ignoreCase", 957);
    def_getter(es, P_REGEXP, "multiline", 958);
    def_getter(es, P_REGEXP, "sticky", 959);
    def_getter(es, P_REGEXP, "unicode", 960);
    def_getter(es, P_REGEXP, "dotAll", 961);
    def_getter(es, P_REGEXP, "hasIndices", 962);
    def_getter(es, P_REGEXP, "unicodeSets", 970);
    def_sym_fn(es, P_REGEXP, SYM_MATCH, "[Symbol.match]", 963, 1);
    def_sym_fn(es, P_REGEXP, SYM_REPLACE, "[Symbol.replace]", 964, 2);
    def_sym_fn(es, P_REGEXP, SYM_SEARCH, "[Symbol.search]", 965, 1);
    def_sym_fn(es, P_REGEXP, SYM_SPLIT, "[Symbol.split]", 966, 2);
    def_sym_fn(es, P_REGEXP, SYM_MATCH_ALL, "[Symbol.matchAll]", 967, 1);
    def_fn(es, P_REGEXP, "compile", 968, 2);
    def_fn(es, c, "escape", 969, 1);
    let sg = make_native(es, 870, "get [Symbol.species]", 0);
    put_accessor(es, c, key_sym(SYM_SPECIES), sg, -1, PF_CONF);
    put_prop(es, P_REGEXP_ITER, key_sym(SYM_TO_STRING_TAG), v_str(atom(es, "RegExp String Iterator")), PF_CONF);
}

recursive fn re_get_last_index(es: Es&, re: i64) -> i64, bool {
    let p = own_prop(es, re, A_LAST_INDEX);
    var v = v_int(0);
    if p >= 0 { v = es.props[p].v; }
    if v.k == VK_NUM { let x = to_integer_f(v.n); if x < 0.0 { return 0, true; } return x as! i64, true; }
    let n, ok = to_number(es, v);
    if !ok { return 0, false; }
    let x = to_integer_f(n);
    if x < 0.0 { return 0, true; }
    if x > 9007199254740991.0 { return 9007199254740991, true; }
    return x as! i64, true;
}
fn re_set_last_index(es: Es&, re: i64, v: i64) {
    let p = own_prop(es, re, A_LAST_INDEX);
    if p >= 0 { es.props[p].v = v_int(v); } else { add_prop(es, re, A_LAST_INDEX, v_int(v), PF_WRITE); }
}

// Build the match result array from es.re_caps.
fn re_build_result(es: Es&, re: i64, s: i64, caps: const i64[:]) -> Val {
    let prog = es.objs[re].c;
    let base = prog * RP_STRIDE;
    let ncap = es.re_progs[base + 1];
    let names_start = es.re_progs[base + 3];
    let has_names = es.re_progs[base + 5] != 0;
    let arr = array_new(es);
    for i in ncap {
        let cs = caps[i * 2];
        let ce = caps[i * 2 + 1];
        if cs < 0 || ce < 0 { el_push(es, arr, v_undef()); }
        else { el_push(es, arr, v_str(str_slice(es, s, cs, ce))); }
    }
    add_prop(es, arr, A_INDEX, v_int(caps[0]), PF_DEFAULT);
    add_prop(es, arr, A_INPUT, v_str(s), PF_DEFAULT);
    var groups = v_undef();
    if has_names {
        let g = obj_new(es, -1, OC_PLAIN);
        for i in 1..ncap {
            let nm = es.re_code[names_start + i];
            if nm >= 0 { add_prop(es, g, nm, el_get(es, arr, i), PF_DEFAULT); }
        }
        groups = v_obj(g);
    }
    add_prop(es, arr, A_GROUPS, groups, PF_DEFAULT);
    if (es.objs[re].b & RE_INDICES) != 0 {
        let ind = array_new(es);
        for i in ncap {
            let cs = caps[i * 2];
            let ce = caps[i * 2 + 1];
            if cs < 0 { el_push(es, ind, v_undef()); continue; }
            let pair = array_new(es);
            el_push(es, pair, v_int(cs));
            el_push(es, pair, v_int(ce));
            el_push(es, ind, v_obj(pair));
        }
        add_prop(es, arr, atom(es, "indices"), v_obj(ind), PF_DEFAULT);
    }
    return v_obj(arr);
}

// RegExpBuiltinExec: returns match array or null.
recursive fn regexp_builtin_exec(es: Es&, re: i64, s: i64) -> Val, bool {
    let bits = es.objs[re].b;
    let gy = (bits & (RE_GLOBAL | RE_STICKY)) != 0;
    var li: i64 = 0;
    if gy {
        let x, ok = re_get_last_index(es, re);
        if !ok { return v_undef(), false; }
        li = x;
    }
    let len = es.strs[s].len;
    if li > len {
        if gy { re_set_last_index(es, re, 0); }
        return v_null(), true;
    }
    let m = re_exec_at(es, es.objs[re].c, s, li, (bits & RE_STICKY) != 0);
    if m < 0 {
        if gy { re_set_last_index(es, re, 0); }
        return v_null(), true;
    }
    var caps: i64[>..] = [];
    for x in es.re_caps { caps.push(x); }
    if gy { re_set_last_index(es, re, caps[1]); }
    return re_build_result(es, re, s, caps[..]), true;
}

// RegExpExec honoring a user-defined exec method.
recursive fn regexp_exec(es: Es&, re: i64, s: i64) -> Val, bool {
    let ex, ok = get_from(es, re, atom(es, "exec"), v_obj(re));
    if !ok { return v_undef(), false; }
    if ex.k == VK_OBJ && es.objs[ex.r].cls == OC_NATIVE && es.objs[ex.r].a == 951 && es.objs[re].cls == OC_REGEXP {
        return regexp_builtin_exec(es, re, s);
    }
    if is_callable(es, ex) {
        let r, ok2 = call1(es, ex, v_obj(re), v_str(s));
        if !ok2 { return v_undef(), false; }
        if r.k != VK_OBJ && r.k != VK_NULL { throw_type(es, "exec result must be an object or null"); return v_undef(), false; }
        return r, true;
    }
    if es.objs[re].cls != OC_REGEXP { throw_type(es, "RegExp exec method called on incompatible receiver"); return v_undef(), false; }
    return regexp_builtin_exec(es, re, s);
}

fn advance_index(es: const Es&, s: i64, i: i64, unicode: bool) -> i64 {
    if !unicode || i + 1 >= es.strs[s].len { return i + 1; }
    let c = unit_at(es, s, i);
    if c >= 0xD800 && c < 0xDC00 {
        let d = unit_at(es, s, i + 1);
        if d >= 0xDC00 && d < 0xE000 { return i + 2; }
    }
    return i + 1;
}

recursive fn regexp_match(es: Es&, re: i64, s: i64) -> Val, bool {
    let bits = es.objs[re].b;
    if (bits & RE_GLOBAL) == 0 { return regexp_exec(es, re, s); }
    re_set_last_index(es, re, 0);
    let out = array_new(es);
    let uni = (bits & (RE_UNICODE | RE_VSETS)) != 0;
    loop {
        let r, ok = regexp_exec(es, re, s);
        if !ok { return v_undef(), false; }
        if r.k == VK_NULL { break; }
        let m, ok2 = get_index(es, r, 0.0);
        if !ok2 { return v_undef(), false; }
        let ms, ok3 = to_string(es, m);
        if !ok3 { return v_undef(), false; }
        el_push(es, out, v_str(ms));
        if es.strs[ms].len == 0 {
            let li, ok4 = re_get_last_index(es, re);
            re_set_last_index(es, re, advance_index(es, s, li, uni));
        }
    }
    if es.objs[out].el_len == 0 { return v_null(), true; }
    return v_obj(out), true;
}

recursive fn regexp_search(es: Es&, re: i64, s: i64) -> Val, bool {
    let prev, okp = get_from(es, re, A_LAST_INDEX, v_obj(re));
    re_set_last_index(es, re, 0);
    let r, ok = regexp_exec(es, re, s);
    if !ok { return v_undef(), false; }
    let p = own_prop(es, re, A_LAST_INDEX);
    if p >= 0 { es.props[p].v = prev; }
    if r.k == VK_NULL { return v_int(-1), true; }
    return get(es, r, A_INDEX);
}

recursive fn regexp_match_all(es: Es&, re: i64, s: i64) -> Val, bool {
    let flags = re_flags_string(es, es.objs[re].b);
    let clone, ok = regexp_create(es, es.objs[re].a, flags);
    if !ok { return v_undef(), false; }
    let li, ok2 = re_get_last_index(es, re);
    re_set_last_index(es, clone, li);
    let it = obj_new(es, P_REGEXP_ITER, OC_ITER);
    es.objs[it].a = ITK_REGEXP;
    es.objs[it].b = clone;
    es.objs[it].c = s;
    es.objs[it].d = 0;
    return v_obj(it), true;
}

recursive fn regexp_iter_step(es: Es&, it: i64) -> Val, bool, bool {
    if es.objs[it].d != 0 { return v_undef(), true, true; }
    let re = es.objs[it].b;
    let s = es.objs[it].c;
    let r, ok = regexp_exec(es, re, s);
    if !ok { return v_undef(), true, false; }
    if r.k == VK_NULL { es.objs[it].d = 1; return v_undef(), true, true; }
    let bits = es.objs[re].b;
    if (bits & RE_GLOBAL) == 0 { es.objs[it].d = 1; return r, false, true; }
    let m, ok2 = get_index(es, r, 0.0);
    let ms, ok3 = to_string(es, m);
    if ok3 && es.strs[ms].len == 0 {
        let li, ok4 = re_get_last_index(es, re);
        re_set_last_index(es, re, advance_index(es, s, li, (bits & (RE_UNICODE | RE_VSETS)) != 0));
    }
    return r, false, true;
}

recursive fn regexp_replace(es: Es&, re: i64, s: i64, rep: Val) -> Val, bool {
    let bits = es.objs[re].b;
    let global = (bits & RE_GLOBAL) != 0;
    let uni = (bits & (RE_UNICODE | RE_VSETS)) != 0;
    let fnrep = is_callable(es, rep);
    var rs = A_EMPTY;
    if !fnrep { let x, ok = to_string(es, rep); if !ok { return v_undef(), false; } rs = x; }
    if global { re_set_last_index(es, re, 0); }
    // collect match results on the value stack
    let rb = es.sp;
    loop {
        let r, ok = regexp_exec(es, re, s);
        if !ok { es.sp = rb; return v_undef(), false; }
        if r.k == VK_NULL { break; }
        push(es, r);
        if !global { break; }
        let m, ok2 = get_index(es, r, 0.0);
        let ms, ok3 = to_string(es, m);
        if !ok3 { es.sp = rb; return v_undef(), false; }
        if es.strs[ms].len == 0 {
            let li, ok4 = re_get_last_index(es, re);
            re_set_last_index(es, re, advance_index(es, s, li, uni));
        }
    }
    let nres = es.sp - rb;
    let slen = es.strs[s].len;
    let mark = es.ktmp.len;
    var next_pos: i64 = 0;
    for ri in nres {
        let r = es.stack[rb + ri];
        let nc, okn = len_of(es, r);
        let mv, ok1 = get_index(es, r, 0.0);
        let matched, ok2 = to_string(es, mv);
        if !ok2 { es.sp = rb; es.ktmp.resize(mark); return v_undef(), false; }
        let mlen = es.strs[matched].len;
        let pv, ok3 = get(es, r, A_INDEX);
        let pn, ok4 = to_number(es, pv);
        var pos = to_integer_f(pn) as! i64;
        if pos < 0 { pos = 0; }
        if pos > slen { pos = slen; }
        // captures on the stack: [rep, undefined, matched, caps..., pos, s, groups?]
        let cb0 = es.sp;
        push(es, rep);
        push(es, v_undef());
        push(es, v_str(matched));
        let cb = es.sp;
        for i in 1..max(nc, 1) {
            let cv, ok5 = get_index(es, r, i as f64);
            if !ok5 { es.sp = rb; es.ktmp.resize(mark); return v_undef(), false; }
            if cv.k != VK_UNDEF { let x, ok6 = to_string(es, cv); push(es, v_str(x)); } else { push(es, v_undef()); }
        }
        let ncaps = es.sp - cb;
        let gv, ok7 = get(es, r, A_GROUPS);
        var replacement = A_EMPTY;
        if fnrep {
            push(es, v_int(pos));
            push(es, v_str(s));
            var n = 3 + ncaps;
            if gv.k != VK_UNDEF { push(es, gv); n += 1; }
            let x, ok8 = call_at(es, cb0 + 2, n);
            if !ok8 { es.sp = rb; es.ktmp.resize(mark); return v_undef(), false; }
            let xs, ok9 = to_string(es, x);
            if !ok9 { es.sp = rb; es.ktmp.resize(mark); return v_undef(), false; }
            replacement = xs;
        } else {
            let st = es.units.len;
            if !expand_replacement_vals(es, rs, s, pos, mlen, cb, ncaps, gv) { es.sp = rb; es.ktmp.resize(mark); return v_undef(), false; }
            replacement = str_from_tail(es, st);
        }
        es.sp = cb0;
        if pos >= next_pos {
            es.ktmp.push(str_slice(es, s, next_pos, pos));
            es.ktmp.push(replacement);
            next_pos = pos + mlen;
        }
    }
    es.sp = rb;
    if next_pos < slen { es.ktmp.push(str_slice(es, s, next_pos, slen)); }
    return v_str(concat_ktmp(es, mark)), true;
}

// Replacement template expansion with capture values (strings or undefined).
// Captures are es.stack[cb..cb+m] (strings or undefined).
recursive fn expand_replacement_vals(es: Es&, repl: i64, s: i64, pos: i64, mlen: i64, cb: i64, m: i64, groups: Val) -> bool {
    let rl = es.strs[repl].len;
    let slen = es.strs[s].len;
    var i: i64 = 0;
    while i < rl {
        let c = unit_at(es, repl, i);
        if c == 36 && i + 1 < rl {
            let d = unit_at(es, repl, i + 1);
            if d == 36 { es.units.push(36); i += 2; continue; }
            if d == 38 { for k in mlen { es.units.push(es.units[es.strs[s].start + pos + k]); } i += 2; continue; }
            if d == 96 { for k in pos { es.units.push(es.units[es.strs[s].start + k]); } i += 2; continue; }
            if d == 39 { var k = pos + mlen; while k < slen { es.units.push(es.units[es.strs[s].start + k]); k += 1; } i += 2; continue; }
            if d >= 48 && d <= 57 {
                var num = d - 48;
                var used: i64 = 2;
                if i + 2 < rl {
                    let e = unit_at(es, repl, i + 2);
                    if e >= 48 && e <= 57 && num * 10 + (e - 48) <= m && num * 10 + (e - 48) >= 1 { num = num * 10 + (e - 48); used = 3; }
                }
                if num >= 1 && num <= m {
                    let cv = es.stack[cb + num - 1];
                    if cv.k == VK_STR { let g = es.strs[cv.r]; for k in g.len { es.units.push(es.units[g.start + k]); } }
                    i += used;
                    continue;
                }
            }
            if d == 60 && groups.k != VK_UNDEF {
                var j = i + 2;
                while j < rl && unit_at(es, repl, j) != 62 { j += 1; }
                if j < rl {
                    let name = str_slice(es, repl, i + 2, j);
                    let key = intern(es, name);
                    let gv, ok = get(es, groups, key);
                    if !ok { return false; }
                    if gv.k != VK_UNDEF {
                        let gs, ok2 = to_string(es, gv);
                        if !ok2 { return false; }
                        let g = es.strs[gs];
                        for k in g.len { es.units.push(es.units[g.start + k]); }
                    }
                    i = j + 1;
                    continue;
                }
            }
        }
        es.units.push(c as! u16);
        i += 1;
    }
    return true;
}

recursive fn regexp_split(es: Es&, re: i64, s: i64, limv: Val) -> Val, bool {
    var lim: i64 = 4294967295;
    if limv.k != VK_UNDEF { let n, ok = to_number(es, limv); if !ok { return v_undef(), false; } lim = to_uint32(n); }
    let out = array_new(es);
    if lim == 0 { return v_obj(out), true; }
    let prog = es.objs[re].c;
    let size = es.strs[s].len;
    let uni = (es.objs[re].b & (RE_UNICODE | RE_VSETS)) != 0;
    if size == 0 {
        let m = re_exec_at(es, prog, s, 0, true);
        if m < 0 { el_push(es, out, v_str(s)); }
        return v_obj(out), true;
    }
    var p: i64 = 0;
    var q: i64 = 0;
    while q < size {
        let ms = re_exec_at(es, prog, s, q, false);
        if ms < 0 || ms >= size { break; }
        var e = es.re_caps[1];
        if e > size { e = size; }
        if e == p { q = advance_index(es, s, ms, uni); continue; }
        var caps: i64[>..] = [];
        for x in es.re_caps { caps.push(x); }
        el_push(es, out, v_str(str_slice(es, s, p, ms)));
        if es.objs[out].el_len >= lim { return v_obj(out), true; }
        let ncap = caps.len / 2;
        for i in 1..ncap {
            if caps[i * 2] < 0 { el_push(es, out, v_undef()); }
            else { el_push(es, out, v_str(str_slice(es, s, caps[i * 2], caps[i * 2 + 1]))); }
            if es.objs[out].el_len >= lim { return v_obj(out), true; }
        }
        p = e;
        q = p;
        if e == ms { q = advance_index(es, s, ms, uni); }
    }
    el_push(es, out, v_str(str_slice(es, s, p, size)));
    return v_obj(out), true;
}

fn regexp_source_escaped(es: Es&, src: i64) -> i64 {
    let n = es.strs[src].len;
    if n == 0 { return atom(es, "(?:)"); }
    var need = false;
    for i in n { let c = unit_at(es, src, i); if c == 47 || c == 10 || c == 13 { need = true; } }
    if !need { return src; }
    var out: u16[>..] = [];
    var in_class = false;
    var i: i64 = 0;
    while i < n {
        let c = unit_at(es, src, i);
        if c == 92 && i + 1 < n { out.push(92); out.push(es.units[es.strs[src].start + i + 1]); i += 2; continue; }
        if c == 91 { in_class = true; }
        if c == 93 { in_class = false; }
        if c == 47 && !in_class { out.push(92); out.push(47); }
        else if c == 10 { push_ascii(out, "\\n"); }
        else if c == 13 { push_ascii(out, "\\r"); }
        else { out.push(c as! u16); }
        i += 1;
    }
    return str_new_units(es, out[..]);
}

recursive fn this_regexp(es: Es&, this: Val, name: const u8[:]) -> i64, bool {
    if this.k == VK_OBJ && es.objs[this.r].cls == OC_REGEXP { return this.r, true; }
    var b: u8[>..] = [];
    b.append("RegExp.prototype.");
    b.append(name);
    b.append(" requires that 'this' be a RegExp object");
    throw_type(es, b[..]);
    return -1, false;
}

recursive fn native_regexp(es: Es&, id: i64, f: i64, this: Val, ab: i64, argc: i64, construct: bool, nt: Val) -> Val, bool {
    let a0 = arg(es, ab, argc, 0);
    let a1 = arg(es, ab, argc, 1);
    if id == 950 {
        let is_re = a0.k == VK_OBJ && es.objs[a0.r].cls == OC_REGEXP;
        if !construct && is_re && a1.k == VK_UNDEF {
            let cv, ok = get(es, a0, A_CONSTRUCTOR);
            if ok && cv.k == VK_OBJ && cv.r == f { return a0, true; }
        }
        var src = A_EMPTY;
        var flags = A_EMPTY;
        if is_re {
            src = es.objs[a0.r].a;
            if a1.k == VK_UNDEF { flags = re_flags_string(es, es.objs[a0.r].b); }
        } else if a0.k != VK_UNDEF {
            let s, ok = to_string(es, a0);
            if !ok { return v_undef(), false; }
            src = s;
        }
        if a1.k != VK_UNDEF { let s, ok = to_string(es, a1); if !ok { return v_undef(), false; } flags = s; }
        let r, ok = regexp_create(es, src, flags);
        if !ok { return v_undef(), false; }
        if construct && nt.k == VK_OBJ && nt.r != f {
            let pv, ok2 = get(es, nt, A_PROTOTYPE);
            if ok2 && pv.k == VK_OBJ { es.objs[r].proto = pv.r; }
        }
        return v_obj(r), true;
    }
    if id == 969 {
        let s, ok = to_string(es, a0);
        if !ok { return v_undef(), false; }
        var out: u16[>..] = [];
        for i in es.strs[s].len {
            let c = unit_at(es, s, i);
            let special = c == 94 || c == 36 || c == 92 || c == 46 || c == 42 || c == 43 || c == 63 || c == 40 || c == 41 || c == 91 || c == 93 || c == 123 || c == 125 || c == 124 || c == 47;
            if special { out.push(92); }
            out.push(c as! u16);
        }
        return v_str(str_new_units(es, out[..])), true;
    }
    if id == 955 {
        if this.k != VK_OBJ { throw_type(es, "RegExp.prototype.flags getter called on non-object"); return v_undef(), false; }
        if es.objs[this.r].cls == OC_REGEXP { return v_str(re_flags_string(es, es.objs[this.r].b)), true; }
        return v_str(A_EMPTY), true;
    }
    if id >= 954 && id <= 962 || id == 970 {
        if this.k == VK_OBJ && this.r == P_REGEXP {
            if id == 954 { return v_str(atom(es, "(?:)")), true; }
            return v_undef(), true;
        }
        let re, ok = this_regexp(es, this, "getter");
        if !ok { return v_undef(), false; }
        let bits = es.objs[re].b;
        match id {
            954 => { return v_str(regexp_source_escaped(es, es.objs[re].a)), true; },
            956 => { return v_bool((bits & RE_GLOBAL) != 0), true; },
            957 => { return v_bool((bits & RE_ICASE) != 0), true; },
            958 => { return v_bool((bits & RE_MULTI) != 0), true; },
            959 => { return v_bool((bits & RE_STICKY) != 0), true; },
            960 => { return v_bool((bits & RE_UNICODE) != 0), true; },
            961 => { return v_bool((bits & RE_DOTALL) != 0), true; },
            962 => { return v_bool((bits & RE_INDICES) != 0), true; },
            970 => { return v_bool((bits & RE_VSETS) != 0), true; },
            _ => { return v_undef(), true; },
        }
    }
    if id == 953 {
        if this.k != VK_OBJ { throw_type(es, "RegExp.prototype.toString called on non-object"); return v_undef(), false; }
        let sv, ok = get(es, this, A_SOURCE);
        if !ok { return v_undef(), false; }
        let ss, ok2 = to_string(es, sv);
        if !ok2 { return v_undef(), false; }
        let fv, ok3 = get(es, this, A_FLAGS);
        if !ok3 { return v_undef(), false; }
        let fs, ok4 = to_string(es, fv);
        if !ok4 { return v_undef(), false; }
        var parts: i64[>..] = [];
        parts.push(atom(es, "/")); parts.push(ss); parts.push(atom(es, "/")); parts.push(fs);
        let mark = es.ktmp.len;
        for x in parts { es.ktmp.push(x); }
        return v_str(concat_ktmp(es, mark)), true;
    }
    if this.k != VK_OBJ { throw_type(es, "RegExp method called on non-object"); return v_undef(), false; }
    let s, ok = to_string(es, a0);
    if !ok { return v_undef(), false; }
    match id {
        951 => {
            let re, ok2 = this_regexp(es, this, "exec");
            if !ok2 { return v_undef(), false; }
            return regexp_builtin_exec(es, re, s);
        },
        952 => {
            let r, ok2 = regexp_exec(es, this.r, s);
            if !ok2 { return v_undef(), false; }
            return v_bool(r.k != VK_NULL), true;
        },
        963 => { return regexp_match(es, this.r, s); },
        964 => { return regexp_replace(es, this.r, s, a1); },
        965 => { return regexp_search(es, this.r, s); },
        966 => {
            let re, ok2 = this_regexp(es, this, "[Symbol.split]");
            if !ok2 { return v_undef(), false; }
            return regexp_split(es, re, s, a1);
        },
        967 => {
            let re, ok2 = this_regexp(es, this, "[Symbol.matchAll]");
            if !ok2 { return v_undef(), false; }
            return regexp_match_all(es, re, s);
        },
        968 => {
            let re, ok2 = this_regexp(es, this, "compile");
            if !ok2 { return v_undef(), false; }
            var fl = A_EMPTY;
            if a1.k != VK_UNDEF { let x, ok3 = to_string(es, a1); fl = x; }
            let r2, ok4 = regexp_create(es, s, fl);
            if !ok4 { return v_undef(), false; }
            es.objs[re].a = es.objs[r2].a;
            es.objs[re].b = es.objs[r2].b;
            es.objs[re].c = es.objs[r2].c;
            re_set_last_index(es, re, 0);
            return this, true;
        },
        _ => { return v_undef(), true; },
    }
}
