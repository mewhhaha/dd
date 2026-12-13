// WebAssembly modules: reading, checking and translating them to code for the
// machine in es_wasm_run. The interfaces are in web/5-wasm.js.
//
// The machine's stack is of 64-bit slots; a v128 takes two. A function's
// locals start at its base and its operands come after them. Code is numbers:
// an operation and what goes with it. Operations of one byte keep the number
// they have in modules, those after 0xFC, 0xFB and 0xFD get 256, 512 and 1024
// more. A branch target is three numbers: where to, how many slots go along,
// and at which height from the base they land.
import es_typed;

const T_I32: i64 = 1;
const T_I64: i64 = 2;
const T_F32: i64 = 3;
const T_F64: i64 = 4;
const T_V128: i64 = 5;
const T_I8: i64 = 6;
const T_I16: i64 = 7;
const T_FUNCREF: i64 = 17;
const T_EXTERNREF: i64 = 21;
const T_ANYREF: i64 = 25;
const T_EQREF: i64 = 27;
const T_I31: i64 = 28;       // (ref i31)
const T_EXNREF: i64 = 37;
const HT_FUNC: i64 = 0;
const HT_NOFUNC: i64 = 1;
const HT_EXTERN: i64 = 2;
const HT_NOEXTERN: i64 = 3;
const HT_ANY: i64 = 4;
const HT_EQ: i64 = 5;
const HT_I31: i64 = 6;
const HT_STRUCT: i64 = 7;
const HT_ARRAY: i64 = 8;
const HT_NONE: i64 = 9;
const HT_EXN: i64 = 10;
const HT_NOEXN: i64 = 11;
const HT_BOT: i64 = 12;

const WO_UNLESS: i64 = 0xE0;  // jump when zero
const WO_JUMP: i64 = 0xE1;
const WO_LGET2: i64 = 0xE3;
const WO_LSET2: i64 = 0xE4;
const WO_LTEE2: i64 = 0xE5;
const WO_DROP2: i64 = 0xE6;
const WO_SELECT2: i64 = 0xE7;
const WO_GGET2: i64 = 0xE8;
const WO_GSET2: i64 = 0xE9;
const WO_CONST2: i64 = 0xEA;

fn w_wide(t: i64) -> i64 { if t == T_V128 { return 2; } return 1; }
fn w_slots(es: const Es&, s: i64, n: i64) -> i64 {
    var r = n;
    for i in n { if es.w_pool[s + i] == T_V128 { r += 1; } }
    return r;
}

// ------------------------------------------------------------------ reading
fn w_fail(es: Es&, msg: const u8[:]) {
    if !es.w_bad { es.w_bad = true; es.w_msg.clear(); es.w_msg.append(msg); }
    es.w_pos = es.w_end;
}
fn w_u8(es: Es&) -> i64 {
    if es.w_pos >= es.w_end { w_fail(es, "unexpected end"); return 0; }
    es.w_pos += 1;
    return es.w_src[es.w_pos - 1] as i64;
}
fn w_uleb(es: Es&, bits: i64) -> u64 {
    var r: u64 = 0;
    var sh: i64 = 0;
    loop {
        if es.w_pos >= es.w_end { w_fail(es, "unexpected end"); return 0; }
        let b = es.w_src[es.w_pos] as u64;
        es.w_pos += 1;
        if sh + 7 > bits {
            if (b & 128) != 0 { w_fail(es, "integer representation too long"); return 0; }
            if (b >> ((bits - sh) as! u64)) != 0 { w_fail(es, "integer too large"); return 0; }
        }
        r = r | ((b & 127) << (sh as! u64));
        if b < 128 { return r; }
        sh += 7;
    }
    return r;
}
fn w_sleb(es: Es&, bits: i64) -> i64 {
    var r: u64 = 0;
    var sh: i64 = 0;
    loop {
        if es.w_pos >= es.w_end { w_fail(es, "unexpected end"); return 0; }
        let b = es.w_src[es.w_pos] as u64;
        es.w_pos += 1;
        if sh + 7 >= bits {
            if (b & 128) != 0 { w_fail(es, "integer representation too long"); return 0; }
            let rest = (b & 127) >> ((bits - sh - 1) as! u64);
            if rest != 0 && rest != (127 as u64) >> ((bits - sh - 1) as! u64) { w_fail(es, "integer too large"); return 0; }
        }
        r = r | ((b & 127) << (sh as! u64));
        sh += 7;
        if b < 128 {
            if (b & 64) != 0 && sh < 64 { r = r | ((18446744073709551615 as u64) << (sh as! u64)); }
            return r as! i64;
        }
    }
    return 0;
}
fn w_u32(es: Es&) -> i64 { return w_uleb(es, 32) as! i64; }
// A count of things that take a byte or more each.
fn w_count(es: Es&) -> i64 {
    let n = w_u32(es);
    if n > es.w_end - es.w_pos { w_fail(es, "unexpected end"); return 0; }
    return n;
}
fn w_utf8_ok(es: const Es&, at: i64, n: i64) -> bool {
    var i = at;
    let e = at + n;
    while i < e {
        let c = es.w_src[i] as i64;
        var more = 0;
        var least = 0;
        var cp = c;
        if c >= 0xF0 { more = 3; least = 0x10000; cp = c & 7; if c > 0xF4 { return false; } }
        else if c >= 0xE0 { more = 2; least = 0x800; cp = c & 15; }
        else if c >= 0xC0 { more = 1; least = 0x80; cp = c & 31; }
        else if c >= 0x80 { return false; }
        if i + more >= e { return false; }
        for k in more {
            let d = es.w_src[i + 1 + k] as i64;
            if (d & 0xC0) != 0x80 { return false; }
            cp = (cp << 6) | (d & 63);
        }
        if cp < least || cp > 0x10FFFF || (cp >= 0xD800 && cp < 0xE000) { return false; }
        i += more + 1;
    }
    return true;
}
fn w_name(es: Es&) -> i64 {
    let n = w_count(es);
    if es.w_bad { return A_EMPTY; }
    if !w_utf8_ok(es, es.w_pos, n) { w_fail(es, "malformed UTF-8 encoding"); return A_EMPTY; }
    es.w_key.clear();
    for i in n { es.w_key.push(es.w_src[es.w_pos + i]); }
    es.w_pos += n;
    let start = es.units.len;
    utf8_to_units(es.units, es.w_key[..]);
    return str_from_tail(es, start);
}

// -------------------------------------------------------------------- types
fn w_mod(es: const Es&) -> WMod { return es.w_mods[es.w_mods.len - 1]; }
fn w_ntypes(es: const Es&) -> i64 { return es.w_tix.len - w_mod(es).types; }
// A module can use legacy try/catch or exception references. The throw
// instruction and tag declarations are common to both encodings.
fn w_exception_mode(es: Es&, mode: i64) {
    if es.v_eh != 0 && es.v_eh != mode { w_fail(es, "mixed exception handling encodings"); }
    es.v_eh = mode;
}
fn w_heap_code(es: Es&, b: i64) -> i64 {
    match b {
        0x70 => { return HT_FUNC; },
        0x73 => { return HT_NOFUNC; },
        0x6F => { return HT_EXTERN; },
        0x72 => { return HT_NOEXTERN; },
        0x6E => { return HT_ANY; },
        0x6D => { return HT_EQ; },
        0x6C => { return HT_I31; },
        0x6B => { return HT_STRUCT; },
        0x6A => { return HT_ARRAY; },
        0x71 => { return HT_NONE; },
        0x69 => { w_exception_mode(es, 2); return HT_EXN; },
        0x74 => { w_exception_mode(es, 2); return HT_NOEXN; },
        _ => { return -1; },
    }
    return -1;
}
fn w_heap(es: Es&) -> i64 {
    let v = w_sleb(es, 33);
    if es.w_bad { return HT_FUNC; }
    if v >= 0 {
        if v >= w_ntypes(es) { w_fail(es, "unknown type"); return HT_FUNC; }
        return 16 + es.w_tix[w_mod(es).types + v];
    }
    let h = w_heap_code(es, v + 128);
    if h < 0 { w_fail(es, "malformed heap type"); return HT_FUNC; }
    return h;
}
fn w_valtype(es: Es&) -> i64 {
    let b = w_u8(es);
    match b {
        0x7F => { return T_I32; },
        0x7E => { return T_I64; },
        0x7D => { return T_F32; },
        0x7C => { return T_F64; },
        0x7B => { return T_V128; },
        0x63 => { let h = w_heap(es); return 17 + 2 * h; },
        0x64 => { let h = w_heap(es); return 16 + 2 * h; },
        _ => {},
    }
    let h = w_heap_code(es, b);
    if h < 0 { w_fail(es, "malformed value type"); return T_I32; }
    return 17 + 2 * h;
}
fn w_reftype(es: Es&) -> i64 {
    let t = w_valtype(es);
    if t < 16 { w_fail(es, "malformed reference type"); return T_FUNCREF; }
    return t;
}
fn w_heap_of(t: i64) -> i64 { return (t - 16) >> 1; }
fn w_null_ok(t: i64) -> bool { return t >= 16 && (t & 1) == 1; }
// A value there is before any is given.
fn w_has_default(t: i64) -> bool { return t < 16 || (t & 1) == 1; }
fn w_type_under(es: const Es&, a: i64, b: i64) -> bool {
    var t = a;
    while t >= 0 { if t == b { return true; } t = es.w_types[t].sup; }
    return false;
}
fn w_heap_under(es: const Es&, a: i64, b: i64) -> bool {
    if a == b || a == HT_BOT { return true; }
    if a >= 16 {
        if b >= 16 { return w_type_under(es, a - 16, b - 16); }
        let k = es.w_types[a - 16].kind;
        if k == 0 { return b == HT_FUNC; }
        if b == HT_ANY || b == HT_EQ { return true; }
        return (k == 1 && b == HT_STRUCT) || (k == 2 && b == HT_ARRAY);
    }
    match a {
        HT_NOFUNC => { return b == HT_FUNC || (b >= 16 && es.w_types[b - 16].kind == 0); },
        HT_NOEXTERN => { return b == HT_EXTERN; },
        HT_NOEXN => { return b == HT_EXN; },
        HT_NONE => { return (b >= HT_ANY && b <= HT_ARRAY) || (b >= 16 && es.w_types[b - 16].kind != 0); },
        HT_I31, HT_STRUCT, HT_ARRAY => { return b == HT_EQ || b == HT_ANY; },
        HT_EQ => { return b == HT_ANY; },
        _ => { return false; },
    }
    return false;
}
fn w_under(es: const Es&, a: i64, b: i64) -> bool {
    if a == b || a == 0 { return true; }
    if a < 16 || b < 16 { return false; }
    if (a & 1) == 1 && (b & 1) == 0 { return false; }
    return w_heap_under(es, w_heap_of(a), w_heap_of(b));
}
fn w_field_type(es: Es&) -> i64 {
    var t: i64 = 0;
    if es.w_pos < es.w_end && es.w_src[es.w_pos] as i64 == 0x78 { es.w_pos += 1; t = T_I8; }
    else if es.w_pos < es.w_end && es.w_src[es.w_pos] as i64 == 0x77 { es.w_pos += 1; t = T_I16; }
    else { t = w_valtype(es); }
    return t;
}
fn w_field(es: Es&, slot: i64) -> i64 {
    let t = w_field_type(es);
    let m = w_u8(es);
    if m > 1 { w_fail(es, "malformed mutability"); }
    es.v_lt.push(t); es.v_lt.push(m); es.v_lt.push(slot);
    return w_wide(t);
}
// Reads a type; its lists go through v_lt, as reading may add to w_pool.
fn w_comp(es: Es&, form: i64, fin: bool, sup: i64) {
    let start = es.w_pool.len;
    es.v_lt.clear();
    if form == 0x60 {
        let np = w_count(es);
        for i in np { if es.w_bad { break; } let t = w_valtype(es); es.v_lt.push(t); }
        let nr = w_count(es);
        for i in nr { if es.w_bad { break; } let t = w_valtype(es); es.v_lt.push(t); }
        es.w_pool.append(es.v_lt[..]);
        es.w_types.push(WType { kind: 0, fin: fin, sup: sup, start: start, np: np, nr: nr });
    } else if form == 0x5F {
        let n = w_count(es);
        var at: i64 = 0;
        for i in n { if es.w_bad { break; } let k = w_field(es, at); at += k; }
        es.w_pool.append(es.v_lt[..]);
        es.w_types.push(WType { kind: 1, fin: fin, sup: sup, start: start, np: n, nr: at });
    } else if form == 0x5E {
        let k = w_field(es, 0);
        es.w_pool.append(es.v_lt[..]);
        es.w_types.push(WType { kind: 2, fin: fin, sup: sup, start: start, np: 1, nr: k });
    } else { w_fail(es, "malformed type form"); }
}
fn w_subtype(es: Es&) {
    var form = w_u8(es);
    var fin = true;
    var sup: i64 = -1;
    if form == 0x50 || form == 0x4F {
        fin = form == 0x4F;
        let n = w_count(es);
        if n > 1 { w_fail(es, "multiple supertypes"); }
        if n == 1 && !es.w_bad {
            let x = w_u32(es);
            if x >= w_ntypes(es) { w_fail(es, "unknown type"); }
            else { sup = es.w_tix[w_mod(es).types + x]; if sup >= es.w_types.len { w_fail(es, "forward use of a supertype"); } }
        }
        form = w_u8(es);
    }
    if es.w_bad { return; }
    w_comp(es, form, fin, sup);
}
fn w_fields_under(es: const Es&, a: i64, b: i64) -> bool {
    if es.w_pool[a + 1] != es.w_pool[b + 1] { return false; }
    if es.w_pool[a + 1] == 1 { return es.w_pool[a] == es.w_pool[b]; }
    return w_under(es, es.w_pool[a], es.w_pool[b]);
}
// May type t say that it is a subtype of its supertype?
fn w_super_ok(es: const Es&, t: i64) -> bool {
    let a = es.w_types[t];
    if a.sup < 0 { return true; }
    let b = es.w_types[a.sup];
    if b.fin || a.kind != b.kind { return false; }
    if a.kind == 0 {
        if a.np != b.np || a.nr != b.nr { return false; }
        for i in a.np { if !w_under(es, es.w_pool[b.start + i], es.w_pool[a.start + i]) { return false; } }
        for i in a.nr { if !w_under(es, es.w_pool[a.start + a.np + i], es.w_pool[b.start + b.np + i]) { return false; } }
        return true;
    }
    if a.np < b.np { return false; }
    for i in b.np { if !w_fields_under(es, a.start + i * 3, b.start + i * 3) { return false; } }
    return true;
}
fn w_key_num(es: Es&, n: i64) { var b: u8[..24] = ""; format_int(b, n); es.w_key.append(b[..]); es.w_key.push(','); }
fn w_key_type(es: Es&, t: i64, base: i64) {
    if t >= 48 && w_heap_of(t) - 16 >= base { es.w_key.push('r'); w_key_num(es, t - 48 - base * 2); }
    else { w_key_num(es, t); }
}
// A group of types that may name each other. Groups that read the same are the
// same types.
fn w_group(es: Es&) {
    var n: i64 = 1;
    if es.w_pos < es.w_end && es.w_src[es.w_pos] as i64 == 0x4E { es.w_pos += 1; n = w_count(es); }
    let base = es.w_types.len;
    let first = es.w_tix.len;
    for i in n { es.w_tix.push(base + i); }
    for i in n { if es.w_bad { return; } w_subtype(es); }
    if es.w_bad { return; }
    for i in n { if !w_super_ok(es, base + i) { w_fail(es, "sub type does not match its super type"); return; } }
    es.w_key.clear();
    es.w_key.append("wasm types ");
    for i in n {
        let x = es.w_types[base + i];
        w_key_num(es, x.kind);
        if x.fin { es.w_key.push('f'); }
        if x.sup >= base { es.w_key.push('r'); w_key_num(es, x.sup - base); } else { w_key_num(es, x.sup); }
        w_key_num(es, x.np);
        w_key_num(es, x.nr);
        var m = x.np + x.nr;
        if x.kind != 0 { m = x.np * 3; }
        for k in m {
            let p = es.w_pool[x.start + k];
            if x.kind == 0 || k % 3 == 0 { w_key_type(es, p, base); } else { w_key_num(es, p); }
        }
    }
    let key = atom(es, es.w_key[..]);
    let hit = es.w_groups.get(key);
    if hit {
        let b0: i64 = hit;
        es.w_types.resize(base);
        for i in n { es.w_tix[first + i] = b0 + i; }
        return;
    }
    es.w_groups.insert(key, base);
}
// A function type by its lists, for what is made by scripts: v_lt holds the
// parameters and then the results.
fn w_make_type(es: Es&, np: i64) -> i64 {
    let base = es.w_types.len;
    let start = es.w_pool.len;
    es.w_pool.append(es.v_lt[..]);
    es.w_key.clear();
    es.w_key.append("wasm types ");
    w_key_num(es, 0);
    es.w_key.push('f');
    w_key_num(es, -1);
    w_key_num(es, np);
    w_key_num(es, es.v_lt.len - np);
    for i in es.v_lt.len { let t = es.v_lt[i]; w_key_type(es, t, base); }
    let key = atom(es, es.w_key[..]);
    let hit = es.w_groups.get(key);
    if hit { return hit; }
    es.w_types.push(WType { kind: 0, start: start, np: np, nr: es.v_lt.len - np });
    es.w_groups.insert(key, base);
    return base;
}
fn w_typeidx(es: Es&) -> i64 {
    let x = w_u32(es);
    if es.w_bad { return -1; }
    if x >= w_ntypes(es) { w_fail(es, "unknown type"); return -1; }
    return es.w_tix[w_mod(es).types + x];
}
fn w_kindidx(es: Es&, kind: i64) -> i64 {
    let t = w_typeidx(es);
    if es.w_bad { return -1; }
    if es.w_types[t].kind != kind { w_fail(es, "type mismatch"); return -1; }
    return t;
}
// The limits of a table (mem false) or memory.
fn w_limits(es: Es&, mem: bool, t: i64) -> WLim {
    let f = w_u8(es);
    if f > 7 || (!mem && (f & 2) != 0) { w_fail(es, "malformed limits flags"); }
    let big = (f & 4) != 0;
    var bits: i64 = 32;
    if big { bits = 64; }
    let lo = w_uleb(es, bits);
    var hi: u64 = 0;
    if (f & 1) != 0 { hi = w_uleb(es, bits); if hi < lo { w_fail(es, "size minimum must not be greater than maximum"); } }
    if mem {
        var most: u64 = 65536;
        if big { most = 281474976710656; }
        if lo > most || hi > most { w_fail(es, "memory size must be at most 65536 pages (4GiB)"); }
        if (f & 2) != 0 && (f & 1) == 0 { w_fail(es, "shared memory must have maximum"); }
    }
    return WLim { t: t, lo: lo, hi: hi, has: (f & 1) != 0, big: big, shared: (f & 2) != 0, init: -1 };
}
fn w_globaltype(es: Es&) -> WGlob {
    let t = w_valtype(es);
    let m = w_u8(es);
    if m > 1 { w_fail(es, "malformed mutability"); }
    return WGlob { t: t, mutable: m == 1 };
}
fn w_tagtype(es: Es&) -> i64 {
    if w_u8(es) != 0 { w_fail(es, "malformed tag attribute"); }
    let t = w_kindidx(es, 0);
    if !es.w_bad && es.w_types[t].nr != 0 { w_fail(es, "non-empty tag result type"); }
    return t;
}

// ----------------------------------------------------------------- sections
fn w_rank(id: i64) -> i64 {
    match id {
        1..6 => { return id; },
        13 => { return 6; },
        6..10 => { return id + 1; },
        12 => { return 11; },
        10 => { return 12; },
        11 => { return 13; },
        _ => { return 0; },
    }
    return 0;
}
// The module of the bytes w_src[from..]; -1 when they are none, and w_msg says why.
fn w_module(es: Es&, from: i64) -> i64 {
    let id = es.w_mods.len;
    let n = es.w_src.len - from;
    es.w_mods.push(WMod { types: es.w_tix.len, imps: es.w_imps.len, funcs: es.w_ftypes.len, tabs: es.w_mtabs.len, mems: es.w_mmems.len, globs: es.w_mglobs.len, tags: es.w_mtags.len, exps: es.w_exps.len, elems: es.w_melems.len, datas: es.w_mdatas.len, codes: es.w_codes.len, customs: es.w_customs.len, refs: es.w_refs.len, src: from, len: n });
    let fin = from + n;
    es.w_pos = from;
    es.w_end = fin;
    es.w_bad = false;
    es.v_eh = 0;
    let magic: u8[8] = [0, 'a', 's', 'm', 1, 0, 0, 0];
    for i in 8 { let b = w_u8(es); if b != magic[i] as i64 { w_fail(es, "expected magic word 00 61 73 6d and version 1"); } }
    var last: i64 = 0;
    while es.w_pos < fin && !es.w_bad {
        let sec = w_u8(es);
        let size = w_count(es);
        if es.w_bad { break; }
        let stop = es.w_pos + size;
        es.w_end = stop;
        if sec == 0 {
            let nm = w_name(es);
            if !es.w_bad { es.w_customs.push(WName { m: es.w_pos, n: nm, idx: stop - es.w_pos }); es.w_pos = stop; }
        } else {
            let rank = w_rank(sec);
            if rank == 0 { w_fail(es, "malformed section id"); }
            else if rank <= last { w_fail(es, "unexpected content after last section"); }
            last = rank;
            if !es.w_bad { w_section(es, id, sec, stop); }
            if !es.w_bad && es.w_pos != stop { w_fail(es, "section size mismatch"); }
        }
        if es.w_bad { break; }
        es.w_end = fin;
    }
    if !es.w_bad {
        let m = es.w_mods[id];
        if es.w_codes.len - m.codes != es.w_ftypes.len - m.funcs - m.ifuncs { w_fail(es, "function and code section have inconsistent lengths"); }
        if m.count >= 0 && m.count != es.w_mdatas.len - m.datas { w_fail(es, "data count and data section have inconsistent lengths"); }
    }
    if es.w_bad { return -1; }
    let m = &es.w_mods[id];
    m.ntypes = es.w_tix.len - m.types;
    m.nimps = es.w_imps.len - m.imps;
    m.nfuncs = es.w_ftypes.len - m.funcs;
    m.ntabs = es.w_mtabs.len - m.tabs;
    m.nmems = es.w_mmems.len - m.mems;
    m.nglobs = es.w_mglobs.len - m.globs;
    m.ntags = es.w_mtags.len - m.tags;
    m.nexps = es.w_exps.len - m.exps;
    m.nelems = es.w_melems.len - m.elems;
    m.ndatas = es.w_mdatas.len - m.datas;
    m.ncodes = es.w_codes.len - m.codes;
    m.ncustoms = es.w_customs.len - m.customs;
    return id;
}
fn w_section(es: Es&, id: i64, sec: i64, stop: i64) {
    if sec == 8 {
        let x = w_u32(es);
        let m = es.w_mods[id];
        if x >= es.w_ftypes.len - m.funcs { w_fail(es, "unknown function"); return; }
        let t = es.w_types[es.w_ftypes[m.funcs + x]];
        if t.np != 0 || t.nr != 0 { w_fail(es, "start function"); }
        es.w_mods[id].start = x;
        return;
    }
    if sec == 12 { let c = w_u32(es); es.w_mods[id].count = c; return; }
    let n = w_count(es);
    if sec == 10 && n != es.w_ftypes.len - es.w_mods[id].funcs - es.w_mods[id].ifuncs { w_fail(es, "function and code section have inconsistent lengths"); }
    for i in n {
        if es.w_bad { return; }
        match sec {
            1 => { w_group(es); },
            2 => { w_import(es, id); },
            3 => { let t = w_kindidx(es, 0); es.w_ftypes.push(t); es.w_refs.push(0); },
            4 => { w_table(es); },
            5 => { let l = w_limits(es, true, 0); es.w_mmems.push(l); },
            6 => { var g = w_globaltype(es); let at = w_const(es, g.t); g.init = at; es.w_mglobs.push(g); },
            7 => { w_export(es, id); },
            9 => { w_elem(es, id); },
            10 => { w_body(es, id, i); },
            11 => { w_data(es, id); },
            13 => { let t = w_tagtype(es); es.w_mtags.push(t); },
            _ => {},
        }
    }
}
fn w_import(es: Es&, id: i64) {
    let m = w_name(es);
    let nm = w_name(es);
    let kind = w_u8(es);
    if es.w_bad { return; }
    var idx: i64 = 0;
    match kind {
        0 => { let t = w_kindidx(es, 0); idx = es.w_ftypes.len; es.w_ftypes.push(t); es.w_refs.push(0); es.w_mods[id].ifuncs += 1; },
        1 => { let t = w_reftype(es); let l = w_limits(es, false, t); idx = es.w_mtabs.len; es.w_mtabs.push(l); es.w_mods[id].itabs += 1; },
        2 => { let l = w_limits(es, true, 0); idx = es.w_mmems.len; es.w_mmems.push(l); es.w_mods[id].imems += 1; },
        3 => { let g = w_globaltype(es); idx = es.w_mglobs.len; es.w_mglobs.push(g); es.w_mods[id].iglobs += 1; },
        4 => { let t = w_tagtype(es); idx = es.w_mtags.len; es.w_mtags.push(t); es.w_mods[id].itags += 1; },
        _ => { w_fail(es, "malformed import kind"); },
    }
    es.w_imps.push(WName { m: m, n: nm, kind: kind, idx: idx });
}
fn w_table(es: Es&) {
    var init = false;
    if es.w_pos < es.w_end && es.w_src[es.w_pos] as i64 == 0x40 {
        es.w_pos += 1;
        if w_u8(es) != 0 { w_fail(es, "malformed table"); }
        init = true;
    }
    let t = w_reftype(es);
    var l = w_limits(es, false, t);
    if init { let at = w_const(es, t); l.init = at; }
    else if !w_has_default(t) { w_fail(es, "type mismatch"); }
    es.w_mtabs.push(l);
}
fn w_export(es: Es&, id: i64) {
    let nm = intern(es, w_name(es));
    let kind = w_u8(es);
    let x = w_u32(es);
    if es.w_bad { return; }
    let m = es.w_mods[id];
    var most: i64 = 0;
    match kind {
        0 => { most = es.w_ftypes.len - m.funcs; },
        1 => { most = es.w_mtabs.len - m.tabs; },
        2 => { most = es.w_mmems.len - m.mems; },
        3 => { most = es.w_mglobs.len - m.globs; },
        4 => { most = es.w_mtags.len - m.tags; },
        _ => { w_fail(es, "malformed export kind"); },
    }
    if x >= most { w_fail(es, "unknown index in an export"); return; }
    for i in m.exps..es.w_exps.len { if es.w_exps[i].n == nm { w_fail(es, "duplicate export name"); return; } }
    if kind == 0 { es.w_refs[m.refs + x] = 1; }
    es.w_exps.push(WName { n: nm, kind: kind, idx: x });
}
// An expression that says where in a table or memory something goes.
fn w_tab_type(es: const Es&, x: i64) -> i64 { if es.w_mtabs[w_mod(es).tabs + x].big { return T_I64; } return T_I32; }
fn w_mem_type(es: const Es&, x: i64) -> i64 { if es.w_mmems[w_mod(es).mems + x].big { return T_I64; } return T_I32; }
fn w_elem(es: Es&, id: i64) {
    let f = w_u32(es);
    if f > 7 { w_fail(es, "malformed elements segment kind"); return; }
    let m = es.w_mods[id];
    var mode: i64 = 1;
    if (f & 1) == 1 { mode = 0; if (f & 2) != 0 { mode = 2; } }
    var tab: i64 = 0;
    var at: i64 = -1;
    if mode == 1 {
        if (f & 2) != 0 { tab = w_u32(es); }
        if es.w_bad { return; }
        if tab >= es.w_mtabs.len - m.tabs { w_fail(es, "unknown table"); return; }
        at = w_const(es, w_tab_type(es, tab));
    }
    var t: i64 = T_FUNCREF;
    let exprs = (f & 4) != 0;
    if (f & 3) != 0 {
        if exprs { t = w_reftype(es); }
        else if w_u8(es) != 0 { w_fail(es, "malformed element kind"); }
    }
    if !exprs { t = 16; }   // (ref func)
    let n = w_count(es);
    let start = es.w_inits.len;
    for i in n {
        if es.w_bad { return; }
        if exprs { let c = w_const(es, t); es.w_inits.push(c); }
        else {
            let x = w_u32(es);
            if es.w_bad { return; }
            if x >= es.w_ftypes.len - m.funcs { w_fail(es, "unknown function"); return; }
            es.w_refs[m.refs + x] = 1;
            es.w_inits.push(es.w_code.len);
            es.w_code.push(0xD2); es.w_code.push(x);
            es.w_code.push(0x0F); es.w_code.push(1);
        }
    }
    if es.w_bad { return; }
    if mode == 1 && !w_under(es, t, es.w_mtabs[m.tabs + tab].t) { w_fail(es, "type mismatch"); return; }
    es.w_melems.push(WElem { t: t, mode: mode, tab: tab, at: at, start: start, n: n });
}
fn w_data(es: Es&, id: i64) {
    let f = w_u32(es);
    if f > 2 { w_fail(es, "malformed data segment kind"); return; }
    var mem: i64 = 0;
    var at: i64 = -1;
    if f == 2 { mem = w_u32(es); }
    if f != 1 {
        if es.w_bad { return; }
        if mem >= es.w_mmems.len - es.w_mods[id].mems { w_fail(es, "unknown memory"); return; }
        at = w_const(es, w_mem_type(es, mem));
    }
    let n = w_count(es);
    if es.w_bad { return; }
    var mode: i64 = 1;
    if f == 1 { mode = 0; }
    es.w_mdatas.push(WData { mode: mode, mem: mem, at: at, start: es.w_pos, n: n });
    es.w_pos += n;
}

// ------------------------------------------------------ checking, translating
fn w_emit(es: Es&, x: i64) { es.w_code.push(x); }
fn w_emit2(es: Es&, x: i64, y: i64) { es.w_code.push(x); es.w_code.push(y); }
fn w_emit3(es: Es&, x: i64, y: i64, z: i64) { es.w_code.push(x); es.w_code.push(y); es.w_code.push(z); }
fn v_ctl(es: const Es&) -> WCtl { return es.v_c[es.v_c.len - 1]; }
fn v_push(es: Es&, t: i64) {
    es.v_t.push(t);
    es.v_h += w_wide(t);
    if es.v_h > es.v_max { es.v_max = es.v_h; }
}
// What is on top, taken; 0 where code cannot be reached and anything may be.
fn v_pop_any(es: Es&) -> i64 {
    let c = v_ctl(es);
    if es.v_t.len == c.h {
        if !c.dead { w_fail(es, "type mismatch: not enough arguments on the stack"); }
        return 0;
    }
    let t = es.v_t[es.v_t.len - 1];
    es.v_t.resize(es.v_t.len - 1);
    es.v_h -= w_wide(t);
    return t;
}
fn v_need(es: Es&, t: i64) -> i64 {
    let a = v_pop_any(es);
    if !w_under(es, a, t) { w_fail(es, "type mismatch"); }
    return a;
}
fn v_need_all(es: Es&, s: i64, n: i64) { for i in n { let t = es.w_pool[s + n - 1 - i]; v_need(es, t); } }
fn v_push_all(es: Es&, s: i64, n: i64) { for i in n { let t = es.w_pool[s + i]; v_push(es, t); } }
// Any reference, taken.
fn v_pop_ref(es: Es&) -> i64 {
    let t = v_pop_any(es);
    if t != 0 && t < 16 { w_fail(es, "type mismatch"); return 0; }
    return t;
}
fn v_dead(es: Es&) {
    let i = es.v_c.len - 1;
    let c = es.v_c[i];
    es.v_t.resize(c.h);
    es.v_h = c.sh;
    es.v_c[i].dead = true;
}
fn v_open(es: Es&, op: i64, ps: i64, pn: i64, rs: i64, rn: i64) {
    es.v_c.push(WCtl { op: op, ps: ps, pn: pn, rs: rs, rn: rn, h: es.v_t.len, sh: es.v_h, trail: es.v_lt.len, pc: es.w_code.len });
    v_push_all(es, ps, pn);
}
// The end of a block: its results are there and nothing else is.
fn v_close(es: Es&) -> WCtl {
    let c = v_ctl(es);
    v_need_all(es, c.rs, c.rn);
    if es.v_t.len != c.h { w_fail(es, "type mismatch: values remaining on stack at end of block"); }
    es.v_h = c.sh;
    while es.v_lt.len > c.trail { let x = es.v_lt[es.v_lt.len - 1]; es.v_li[x] = 0; es.v_lt.resize(es.v_lt.len - 1); }
    es.v_c.resize(es.v_c.len - 1);
    return c;
}
fn w_patch(es: Es&, chain: i64) {
    var p = chain;
    while p >= 0 { let next = es.w_code[p]; es.w_code[p] = es.w_code.len; p = next; }
}
// The types a branch to the label takes along.
fn v_label(es: Es&, d: i64) -> i64, i64 {
    if d >= es.v_c.len { w_fail(es, "unknown label"); return 0, 0; }
    let c = es.v_c[es.v_c.len - 1 - d];
    if c.op == 3 { return c.ps, c.pn; }
    return c.rs, c.rn;
}
fn w_target(es: Es&, d: i64) {
    if es.w_bad { return; }
    let i = es.v_c.len - 1 - d;
    let c = es.v_c[i];
    if c.op == 3 { w_emit(es, c.pc); w_emit2(es, w_slots(es, c.ps, c.pn), c.sh); return; }
    let at = es.w_code.len;
    w_emit(es, c.patch);
    es.v_c[i].patch = at;
    w_emit2(es, w_slots(es, c.rs, c.rn), c.sh);
}
// Are the types on top, leaving them?
fn v_top_is(es: Es&, s: i64, n: i64) {
    let c = v_ctl(es);
    for i in n {
        let at = es.v_t.len - 1 - i;
        if at < c.h { if !c.dead { w_fail(es, "type mismatch"); } return; }
        if !w_under(es, es.v_t[at], es.w_pool[s + n - 1 - i]) { w_fail(es, "type mismatch"); return; }
    }
}
fn w_blocktype(es: Es&) -> i64, i64, i64, i64 {
    if es.w_pos >= es.w_end { w_fail(es, "unexpected end"); return 0, 0, 0, 0; }
    let b = es.w_src[es.w_pos] as i64;
    if b == 0x40 { es.w_pos += 1; return 0, 0, 0, 0; }
    if (b & 0xC0) == 0x40 {
        let t = w_valtype(es);
        let at = es.w_pool.len;
        es.w_pool.push(t);
        return 0, 0, at, 1;
    }
    let v = w_sleb(es, 33);
    if es.w_bad { return 0, 0, 0, 0; }
    if v < 0 || v >= w_ntypes(es) { w_fail(es, "unknown type"); return 0, 0, 0, 0; }
    let t = es.w_types[es.w_tix[w_mod(es).types + v]];
    if t.kind != 0 { w_fail(es, "type mismatch"); return 0, 0, 0, 0; }
    return t.start, t.np, t.start + t.np, t.nr;
}
fn v_begin(es: Es&, rs: i64, rn: i64) {
    es.v_c.clear();
    es.v_t.clear();
    es.v_lt.clear();
    es.v_max = es.v_h;
    es.v_rs = rs;
    es.v_rn = rn;
    es.v_c.push(WCtl { op: 2, rs: rs, rn: rn, h: 0, sh: es.v_h, pc: es.w_code.len });
}
// A constant expression of a type; where its code is.
fn w_const(es: Es&, t: i64) -> i64 {
    let at = es.w_code.len;
    let rs = es.w_pool.len;
    es.w_pool.push(t);
    es.v_l.clear(); es.v_ls.clear(); es.v_li.clear();
    es.v_h = 0;
    v_begin(es, rs, 1);
    es.v_const = true;
    while es.v_c.len > 0 && !es.w_bad { w_op(es); }
    es.v_const = false;
    if es.v_max > es.w_cmax { es.w_cmax = es.v_max; }
    return at;
}
fn v_local(es: Es&, t: i64, set: i64) { es.v_l.push(t); es.v_ls.push(es.v_h); es.v_li.push(set); es.v_h += w_wide(t); }
// Function i of those the module has itself.
fn w_body(es: Es&, id: i64, i: i64) {
    let size = w_count(es);
    if es.w_bad { return; }
    let outer = es.w_end;
    let stop = es.w_pos + size;
    es.w_end = stop;
    let m = es.w_mods[id];
    let ty = es.w_ftypes[m.funcs + m.ifuncs + i];
    let t = es.w_types[ty];
    es.v_l.clear(); es.v_ls.clear(); es.v_li.clear();
    es.v_h = 0;
    for k in t.np { let p = es.w_pool[t.start + k]; v_local(es, p, 1); }
    let ps = es.v_h;
    let groups = w_count(es);
    for k in groups {
        if es.w_bad { return; }
        let many = w_u32(es);
        let lt = w_valtype(es);
        if es.v_l.len + many > 50000 { w_fail(es, "too many locals"); return; }
        var set: i64 = 0;
        if w_has_default(lt) { set = 1; }
        for j in many { v_local(es, lt, set); }
    }
    if es.w_bad { return; }
    let ls = es.v_h;
    let pc = es.w_code.len;
    let t0 = es.w_tries.len;
    v_begin(es, t.start + t.np, t.nr);
    while es.v_c.len > 0 && !es.w_bad { w_op(es); }
    if es.w_bad { return; }
    if es.w_pos != stop { w_fail(es, "END opcode expected"); return; }
    es.w_end = outer;
    es.w_codes.push(WCode { pc: pc, ty: ty, ps: ps, rs: w_slots(es, t.start + t.np, t.nr), ls: ls, max: es.v_max + 8, t0: t0, t1: es.w_tries.len });
}
fn v_res_slots(es: const Es&) -> i64 { return w_slots(es, es.v_rs, es.v_rn); }
fn w_local_idx(es: Es&) -> i64 {
    let x = w_u32(es);
    if x >= es.v_l.len { w_fail(es, "unknown local"); return -1; }
    return x;
}
fn w_global_idx(es: Es&) -> i64 {
    let x = w_u32(es);
    if x >= es.w_mglobs.len - w_mod(es).globs { w_fail(es, "unknown global"); return -1; }
    return x;
}
fn w_tab_idx(es: Es&) -> i64 {
    let x = w_u32(es);
    if x >= es.w_mtabs.len - w_mod(es).tabs { w_fail(es, "unknown table"); return -1; }
    return x;
}
fn w_mem_idx(es: Es&) -> i64 {
    let x = w_u32(es);
    if x >= es.w_mmems.len - w_mod(es).mems { w_fail(es, "unknown memory"); return -1; }
    return x;
}
fn w_func_idx(es: Es&) -> i64 {
    let x = w_u32(es);
    if x >= es.w_ftypes.len - w_mod(es).funcs { w_fail(es, "unknown function"); return -1; }
    return x;
}
// What says where in memory: the memory and the offset. The address's type is
// that of the memory.
fn w_memarg(es: Es&, most: i64) -> i64, i64 {
    var a = w_u32(es);
    var x: i64 = 0;
    if a >= 128 { w_fail(es, "malformed memop flags"); return -1, 0; }
    if a >= 64 { a -= 64; x = w_u32(es); }
    if es.w_bad { return -1, 0; }
    if x >= es.w_mmems.len - w_mod(es).mems { w_fail(es, "unknown memory"); return -1, 0; }
    var bits: i64 = 32;
    if es.w_mmems[w_mod(es).mems + x].big { bits = 64; }
    let off = w_uleb(es, bits) as! i64;
    if a > 31 || (1 << a) > most { w_fail(es, "alignment must not be larger than natural"); return -1, 0; }
    return x, off;
}
fn v_call(es: Es&, ty: i64) {
    let t = es.w_types[ty];
    v_need_all(es, t.start, t.np);
    v_push_all(es, t.start + t.np, t.nr);
}
fn v_tail(es: Es&, ty: i64) {
    let t = es.w_types[ty];
    v_need_all(es, t.start, t.np);
    if t.nr != es.v_rn { w_fail(es, "type mismatch"); return; }
    for i in t.nr { if !w_under(es, es.w_pool[t.start + t.np + i], es.w_pool[es.v_rs + i]) { w_fail(es, "type mismatch"); return; } }
    v_dead(es);
}
// Operations that only take and give numbers: what they take (twice?) and give.
fn w_plain(op: i64) -> i64, i64, i64 {
    if op == 0x45 { return T_I32, 0, T_I32; }
    if op < 0x50 { return T_I32, T_I32, T_I32; }
    if op == 0x50 { return T_I64, 0, T_I32; }
    if op < 0x5B { return T_I64, T_I64, T_I32; }
    if op < 0x61 { return T_F32, T_F32, T_I32; }
    if op < 0x67 { return T_F64, T_F64, T_I32; }
    if op < 0x6A { return T_I32, 0, T_I32; }
    if op < 0x79 { return T_I32, T_I32, T_I32; }
    if op < 0x7C { return T_I64, 0, T_I64; }
    if op < 0x8B { return T_I64, T_I64, T_I64; }
    if op < 0x92 { return T_F32, 0, T_F32; }
    if op < 0x99 { return T_F32, T_F32, T_F32; }
    if op < 0xA0 { return T_F64, 0, T_F64; }
    if op < 0xA7 { return T_F64, T_F64, T_F64; }
    match op {
        0xA7 => { return T_I64, 0, T_I32; },
        0xA8, 0xA9, 0xBC => { return T_F32, 0, T_I32; },
        0xAA, 0xAB => { return T_F64, 0, T_I32; },
        0xAC, 0xAD => { return T_I32, 0, T_I64; },
        0xAE, 0xAF => { return T_F32, 0, T_I64; },
        0xB0, 0xB1, 0xBD => { return T_F64, 0, T_I64; },
        0xB2, 0xB3, 0xBE => { return T_I32, 0, T_F32; },
        0xB4, 0xB5 => { return T_I64, 0, T_F32; },
        0xB6 => { return T_F64, 0, T_F32; },
        0xB7, 0xB8 => { return T_I32, 0, T_F64; },
        0xB9, 0xBA, 0xBF => { return T_I64, 0, T_F64; },
        0xBB => { return T_F32, 0, T_F64; },
        0xC0, 0xC1 => { return T_I32, 0, T_I32; },
        _ => { return T_I64, 0, T_I64; },
    }
    return T_I64, 0, T_I64;
}
// How many bytes a load or store moves, and the type of its value.
fn w_access(op: i64) -> i64, i64 {
    match op {
        0x28, 0x36 => { return 4, T_I32; },
        0x29, 0x37 => { return 8, T_I64; },
        0x2A, 0x38 => { return 4, T_F32; },
        0x2B, 0x39 => { return 8, T_F64; },
        0x2C, 0x2D, 0x3A => { return 1, T_I32; },
        0x2E, 0x2F, 0x3B => { return 2, T_I32; },
        0x30, 0x31, 0x3C => { return 1, T_I64; },
        0x32, 0x33, 0x3D => { return 2, T_I64; },
        _ => { return 4, T_I64; },
    }
    return 4, T_I64;
}
fn w_const_ok(es: Es&, op: i64) -> bool {
    match op {
        0x0B, 0x41, 0x42, 0x43, 0x44, 0x23, 0xD0, 0xD2, 0x6A, 0x6B, 0x6C, 0x7C, 0x7D, 0x7E, 0xFB, 0xFD => { return true; },
        _ => { return false; },
    }
    return false;
}
// One operation of the function being read.
fn w_op(es: Es&) {
    let op = w_u8(es);
    if es.w_bad { return; }
    if es.v_const && !w_const_ok(es, op) { w_fail(es, "constant expression required"); return; }
    if op >= 0x45 && op <= 0xC4 {
        let a, b, r = w_plain(op);
        if b != 0 { v_need(es, b); }
        v_need(es, a);
        v_push(es, r);
        w_emit(es, op);
        return;
    }
    if op >= 0x28 && op <= 0x3E {
        let size, t = w_access(op);
        let x, off = w_memarg(es, size);
        if es.w_bad { return; }
        if op >= 0x36 { v_need(es, t); v_need(es, w_mem_type(es, x)); }
        else { v_need(es, w_mem_type(es, x)); v_push(es, t); }
        w_emit3(es, op, x, off);
        return;
    }
    if op == 0xFC { w_op_fc(es); return; }
    if op == 0xFB { w_op_gc(es); return; }
    if op == 0xFD { w_op_simd(es); return; }
    if op >= 0xD0 { w_op_ref(es, op); return; }
    if op < 0x1A { w_op_control(es, op); return; }
    match op {
        0x1A => { let t = v_pop_any(es); if t == T_V128 { w_emit(es, WO_DROP2); } else { w_emit(es, op); } },
        0x1B => {
            v_need(es, T_I32);
            let a = v_pop_any(es);
            let b = v_pop_any(es);
            if a >= 16 || b >= 16 || (a != 0 && b != 0 && a != b) { w_fail(es, "type mismatch"); return; }
            let t = max(a, b);
            v_push(es, t);
            if t == T_V128 { w_emit(es, WO_SELECT2); } else { w_emit(es, 0x1B); }
        },
        0x1C => {
            let n = w_count(es);
            if n != 1 { w_fail(es, "invalid result arity"); return; }
            let t = w_valtype(es);
            v_need(es, T_I32); v_need(es, t); v_need(es, t);
            v_push(es, t);
            if t == T_V128 { w_emit(es, WO_SELECT2); } else { w_emit(es, 0x1B); }
        },
        0x20 => {
            let x = w_local_idx(es);
            if es.w_bad { return; }
            if es.v_li[x] == 0 { w_fail(es, "uninitialized local"); return; }
            let t = es.v_l[x];
            v_push(es, t);
            if t == T_V128 { w_emit2(es, WO_LGET2, es.v_ls[x]); } else { w_emit2(es, op, es.v_ls[x]); }
        },
        0x21, 0x22 => {
            let x = w_local_idx(es);
            if es.w_bad { return; }
            let t = es.v_l[x];
            v_need(es, t);
            if es.v_li[x] == 0 { es.v_li[x] = 1; es.v_lt.push(x); }
            if op == 0x22 { v_push(es, t); }
            var o = op;
            if t == T_V128 { o = WO_LSET2; if op == 0x22 { o = WO_LTEE2; } }
            w_emit2(es, o, es.v_ls[x]);
        },
        0x23 => {
            let x = w_global_idx(es);
            if es.w_bad { return; }
            let g = es.w_mglobs[w_mod(es).globs + x];
            if es.v_const && g.mutable { w_fail(es, "constant expression required"); return; }
            v_push(es, g.t);
            if g.t == T_V128 { w_emit2(es, WO_GGET2, x); } else { w_emit2(es, op, x); }
        },
        0x24 => {
            let x = w_global_idx(es);
            if es.w_bad { return; }
            let g = es.w_mglobs[w_mod(es).globs + x];
            if !g.mutable { w_fail(es, "immutable global"); return; }
            v_need(es, g.t);
            if g.t == T_V128 { w_emit2(es, WO_GSET2, x); } else { w_emit2(es, op, x); }
        },
        0x25 => {
            let x = w_tab_idx(es);
            if es.w_bad { return; }
            v_need(es, w_tab_type(es, x));
            v_push(es, es.w_mtabs[w_mod(es).tabs + x].t);
            w_emit2(es, op, x);
        },
        0x26 => {
            let x = w_tab_idx(es);
            if es.w_bad { return; }
            v_need(es, es.w_mtabs[w_mod(es).tabs + x].t);
            v_need(es, w_tab_type(es, x));
            w_emit2(es, op, x);
        },
        0x3F, 0x40 => {
            let x = w_mem_idx(es);
            if es.w_bad { return; }
            let t = w_mem_type(es, x);
            if op == 0x40 { v_need(es, t); }
            v_push(es, t);
            w_emit2(es, op, x);
        },
        0x1F => { w_exception_mode(es, 2); if !es.w_bad { w_try(es); } },
        0x41 => { let v = w_sleb(es, 32); v_push(es, T_I32); w_emit2(es, 0x41, ((v as! u64) & 4294967295) as! i64); },
        0x42 => { let v = w_sleb(es, 64); v_push(es, T_I64); w_emit2(es, 0x41, v); },
        0x43, 0x44 => {
            var n: i64 = 4;
            if op == 0x44 { n = 8; }
            var v: u64 = 0;
            for i in n { let b = w_u8(es); v = v | ((b as! u64) << ((i * 8) as! u64)); }
            if op == 0x44 { v_push(es, T_F64); } else { v_push(es, T_F32); }
            w_emit2(es, 0x41, v as! i64);
        },
        _ => { w_fail(es, "illegal opcode"); },
    }
}
fn w_op_control(es: Es&, op: i64) {
    match op {
        0x00 => { v_dead(es); w_emit(es, op); },
        0x01 => {},
        0x02, 0x03, 0x04, 0x06 => {
            if op == 6 { w_exception_mode(es, 1); if es.w_bad { return; } }
            let ps, pn, rs, rn = w_blocktype(es);
            if es.w_bad { return; }
            if op == 4 { v_need(es, T_I32); }
            v_need_all(es, ps, pn);
            if es.w_bad { return; }
            v_open(es, op, ps, pn, rs, rn);
            // Give adjacent nested tries distinct start PCs for delegate.
            if op == 6 { w_emit(es, 0x01); }
            if op == 4 { w_emit(es, WO_UNLESS); es.v_c[es.v_c.len - 1].alt = es.w_code.len; w_emit(es, 0); }
        },
        0x05 => {
            if v_ctl(es).op != 4 { w_fail(es, "else must match an if"); return; }
            let c = v_close(es);
            if es.w_bad { return; }
            w_emit(es, WO_JUMP);
            let at = es.w_code.len;
            w_emit(es, c.patch);
            es.w_code[c.alt] = es.w_code.len;
            v_open(es, 5, c.ps, c.pn, c.rs, c.rn);
            es.v_c[es.v_c.len - 1].patch = at;
        },
        0x07, 0x19 => { w_legacy_catch(es, op); },
        0x08 => {
            let x = w_u32(es);
            if x >= es.w_mtags.len - w_mod(es).tags { w_fail(es, "unknown tag"); return; }
            let t = es.w_types[es.w_mtags[w_mod(es).tags + x]];
            v_need_all(es, t.start, t.np);
            v_dead(es);
            w_emit2(es, op, x);
        },
        0x09 => {
            let d = w_u32(es);
            if d >= es.v_c.len { w_fail(es, "unknown label"); return; }
            let c = es.v_c[es.v_c.len - 1 - d];
            if c.op != 7 && c.op != 0x19 { w_fail(es, "rethrow must target a catch"); return; }
            // Load the hidden reference, then use the regular throw_ref.
            w_emit2(es, 0x20, c.sh);
            w_emit(es, 0x0A);
            v_dead(es);
        },
        0x18 => { w_delegate(es); },
        0x0A => { w_exception_mode(es, 2); v_need(es, T_EXNREF); v_dead(es); w_emit(es, op); },
        0x0B => {
            let c = v_close(es);
            if es.w_bad { return; }
            if c.op == 4 {
                // without an else, what goes in comes out
                if c.pn != c.rn { w_fail(es, "type mismatch"); return; }
                for i in c.pn { if !w_under(es, es.w_pool[c.ps + i], es.w_pool[c.rs + i]) { w_fail(es, "type mismatch"); return; } }
                es.w_code[c.alt] = es.w_code.len;
            }
            if c.op == 0x1F { es.w_tries.push(WTry { from: c.pc, to: es.w_code.len + 1, at: c.clauses, n: c.nclauses }); w_emit(es, 0x01); }
            if c.op == 7 || c.op == 0x19 {
                // Fallthrough, like a branch to this label, drops the
                // exception reference below the visible result values.
                w_emit(es, 0x0C);
                w_emit3(es, es.w_code.len + 3, w_slots(es, c.rs, c.rn), c.sh);
            }
            if c.op != 3 { w_patch(es, c.patch); }
            if es.v_c.len == 0 { w_emit2(es, 0x0F, w_slots(es, c.rs, c.rn)); return; }
            v_push_all(es, c.rs, c.rn);
        },
        0x0C => {
            let d = w_u32(es);
            let s, n = v_label(es, d);
            if es.w_bad { return; }
            v_need_all(es, s, n);
            w_emit(es, op);
            w_target(es, d);
            v_dead(es);
        },
        0x0D => {
            let d = w_u32(es);
            v_need(es, T_I32);
            let s, n = v_label(es, d);
            if es.w_bad { return; }
            v_need_all(es, s, n);
            v_push_all(es, s, n);
            w_emit(es, op);
            w_target(es, d);
        },
        0x0E => {
            let many = w_count(es);
            v_need(es, T_I32);
            w_emit2(es, op, many);
            var arity: i64 = -1;
            for i in many + 1 {
                if es.w_bad { return; }
                let d = w_u32(es);
                let s, n = v_label(es, d);
                if es.w_bad { return; }
                if arity >= 0 && n != arity { w_fail(es, "type mismatch"); return; }
                arity = n;
                v_top_is(es, s, n);
                w_target(es, d);
            }
            v_dead(es);
        },
        0x0F => { v_need_all(es, es.v_rs, es.v_rn); w_emit2(es, op, v_res_slots(es)); v_dead(es); },
        0x10, 0x12 => {
            let x = w_func_idx(es);
            if es.w_bad { return; }
            let ty = es.w_ftypes[w_mod(es).funcs + x];
            w_emit2(es, op, x);
            if op == 0x12 { w_emit2(es, 0x0F, v_res_slots(es)); v_tail(es, ty); } else { v_call(es, ty); }
        },
        0x11, 0x13 => {
            let ty = w_kindidx(es, 0);
            let x = w_tab_idx(es);
            if es.w_bad { return; }
            if !w_under(es, es.w_mtabs[w_mod(es).tabs + x].t, T_FUNCREF) { w_fail(es, "type mismatch"); return; }
            v_need(es, w_tab_type(es, x));
            w_emit3(es, op, ty, x);
            if op == 0x13 { w_emit2(es, 0x0F, v_res_slots(es)); v_tail(es, ty); } else { v_call(es, ty); }
        },
        0x14, 0x15 => {
            let ty = w_kindidx(es, 0);
            if es.w_bad { return; }
            v_need(es, 17 + 2 * (16 + ty));
            w_emit(es, op);
            if op == 0x15 { w_emit2(es, 0x0F, v_res_slots(es)); v_tail(es, ty); } else { v_call(es, ty); }
        },
        _ => { w_fail(es, "illegal opcode"); },
    }
}
// In the older encoding, handlers follow the body they guard. Store each
// clause next to its handler in try_table's format. Only the original try
// body is protected, so a handler cannot catch its own exceptions.
fn w_legacy_catch(es: Es&, op: i64) {
    let prev = v_ctl(es).op;
    if prev != 6 && prev != 7 { w_fail(es, "catch must follow try or catch"); return; }
    let c = v_close(es);
    if es.w_bad { return; }
    var stop = c.alt;
    if prev == 6 { stop = es.w_code.len; }
    var tag: i64 = -1;
    if op == 7 {
        tag = w_u32(es);
        if tag >= es.w_mtags.len - w_mod(es).tags { w_fail(es, "unknown tag"); return; }
    }
    // Both the normal result and earlier handlers skip the next clause.
    w_emit(es, 0x0C);
    let patch = es.w_code.len;
    w_emit3(es, c.patch, w_slots(es, c.rs, c.rn), c.sh);
    let at = es.w_code.len;
    es.w_tries.push(WTry { from: c.pc, to: stop, at: at, n: 1 });
    // Kinds 4 and 6 put the caught reference below the payload. This
    // leaves it available to rethrow even after the payload is consumed.
    if op == 7 { w_emit2(es, 4, tag); } else { w_emit2(es, 6, -1); }
    w_emit3(es, at + 5, 0, c.sh);
    v_open(es, op, 0, 0, c.rs, c.rn);
    let i = es.v_c.len - 1;
    es.v_c[i].pc = c.pc;
    es.v_c[i].alt = stop;
    es.v_c[i].patch = patch;
    es.v_h += 1;
    es.v_max = max(es.v_max, es.v_h);
    if op == 7 {
        let t = es.w_types[es.w_mtags[w_mod(es).tags + tag]];
        v_push_all(es, t.start, t.np);
    }
}
// delegate closes the try. Its depth counts enclosing labels, including
// ordinary blocks. Find the first eligible enclosing try at that depth.
fn w_delegate(es: Es&) {
    let d = w_u32(es);
    if v_ctl(es).op != 6 || d >= es.v_c.len - 1 { w_fail(es, "invalid delegate target"); return; }
    let c = v_close(es);
    if es.w_bad { return; }
    var target: i64 = -1;
    var i = es.v_c.len - d;
    while i > 0 {
        i -= 1;
        let outer = es.v_c[i];
        if outer.op == 6 || outer.op == 0x1F { target = outer.pc; break; }
    }
    es.w_tries.push(WTry { from: c.pc, to: es.w_code.len, at: target, n: -1 });
    w_patch(es, c.patch);
    v_push_all(es, c.rs, c.rn);
}
// try_table: its clauses go before the code it guards, jumped over.
fn w_try(es: Es&) {
    let ps, pn, rs, rn = w_blocktype(es);
    if es.w_bad { return; }
    v_need_all(es, ps, pn);
    let n = w_count(es);
    w_emit(es, WO_JUMP);
    let over = es.w_code.len;
    w_emit(es, 0);
    let at = es.w_code.len;
    for i in n {
        if es.w_bad { return; }
        let kind = w_u8(es);
        var tag: i64 = -1;
        if kind > 3 { w_fail(es, "malformed catch clause"); return; }
        es.v_t.push(0);
        let mark = es.v_t.len;
        if kind < 2 {
            tag = w_u32(es);
            if tag >= es.w_mtags.len - w_mod(es).tags { w_fail(es, "unknown tag"); return; }
            let t = es.w_types[es.w_mtags[w_mod(es).tags + tag]];
            for k in t.np { let p = es.w_pool[t.start + k]; es.v_t.push(p); }
        }
        if kind == 1 || kind == 3 { es.v_t.push(T_EXNREF - 1); }
        let d = w_u32(es);
        let s, m = v_label(es, d);
        if es.w_bad { return; }
        if es.v_t.len - mark != m { w_fail(es, "type mismatch"); return; }
        for k in m { if !w_under(es, es.v_t[mark + k], es.w_pool[s + k]) { w_fail(es, "type mismatch"); return; } }
        es.v_t.resize(mark - 1);
        w_emit2(es, kind, tag);
        w_target(es, d);
    }
    if es.w_bad { return; }
    es.w_code[over] = es.w_code.len;
    v_open(es, 0x1F, ps, pn, rs, rn);
    let c = &es.v_c[es.v_c.len - 1];
    c.clauses = at;
    c.nclauses = n;
}
fn w_op_ref(es: Es&, op: i64) {
    match op {
        0xD0 => { let h = w_heap(es); if es.w_bad { return; } v_push(es, 17 + 2 * h); w_emit2(es, 0x41, 0); },
        0xD1 => { v_pop_ref(es); v_push(es, T_I32); w_emit(es, op); },
        0xD2 => {
            let x = w_func_idx(es);
            if es.w_bad { return; }
            let m = w_mod(es);
            if es.v_const { es.w_refs[m.refs + x] = 1; }
            else if es.w_refs[m.refs + x] == 0 { w_fail(es, "undeclared function reference"); return; }
            v_push(es, 16 + 2 * (16 + es.w_ftypes[m.funcs + x]));
            w_emit2(es, op, x);
        },
        0xD3 => { v_need(es, T_EQREF); v_need(es, T_EQREF); v_push(es, T_I32); w_emit(es, op); },
        0xD4 => { let t = v_pop_ref(es); if t == 0 { v_push(es, 16 + 2 * HT_BOT); } else { v_push(es, t & (-2)); } w_emit(es, op); },
        0xD5 => {
            let d = w_u32(es);
            let t = v_pop_ref(es);
            let s, n = v_label(es, d);
            if es.w_bad { return; }
            v_need_all(es, s, n);
            v_push_all(es, s, n);
            w_emit(es, op);
            w_target(es, d);
            if t == 0 { v_push(es, 16 + 2 * HT_BOT); } else { v_push(es, t & (-2)); }
        },
        0xD6 => {
            let d = w_u32(es);
            let s, n = v_label(es, d);
            if es.w_bad { return; }
            if n == 0 || es.w_pool[s + n - 1] < 16 { w_fail(es, "type mismatch"); return; }
            let t = v_pop_ref(es);
            if t != 0 && !w_under(es, t & (-2), es.w_pool[s + n - 1]) { w_fail(es, "type mismatch"); return; }
            v_need_all(es, s, n - 1);
            v_push_all(es, s, n - 1);
            w_emit(es, op);
            w_target(es, d);
        },
        _ => { w_fail(es, "illegal opcode"); },
    }
}
fn w_elem_idx(es: Es&) -> i64 {
    let x = w_u32(es);
    if x >= es.w_melems.len - w_mod(es).elems { w_fail(es, "unknown elem segment"); return -1; }
    return x;
}
fn w_data_idx(es: Es&) -> i64 {
    let x = w_u32(es);
    if w_mod(es).count < 0 { w_fail(es, "data count section required"); return -1; }
    if x >= w_mod(es).count { w_fail(es, "unknown data segment"); return -1; }
    return x;
}
fn w_least(a: i64, b: i64) -> i64 { if a == T_I32 || b == T_I32 { return T_I32; } return T_I64; }
fn w_op_fc(es: Es&) {
    let op = w_u32(es);
    if es.w_bad { return; }
    match op {
        0..8 => {
            if (op & 2) == 0 { v_need(es, T_F32); } else { v_need(es, T_F64); }
            if op < 4 { v_push(es, T_I32); } else { v_push(es, T_I64); }
            w_emit(es, 256 + op);
        },
        8 => {
            let x = w_data_idx(es);
            let m = w_mem_idx(es);
            if es.w_bad { return; }
            v_need(es, T_I32); v_need(es, T_I32); v_need(es, w_mem_type(es, m));
            w_emit3(es, 264, x, m);
        },
        9 => { let x = w_data_idx(es); w_emit2(es, 265, x); },
        10 => {
            let d = w_mem_idx(es);
            let s = w_mem_idx(es);
            if es.w_bad { return; }
            let td = w_mem_type(es, d);
            let ts = w_mem_type(es, s);
            v_need(es, w_least(td, ts)); v_need(es, ts); v_need(es, td);
            w_emit3(es, 266, d, s);
        },
        11 => {
            let m = w_mem_idx(es);
            if es.w_bad { return; }
            let t = w_mem_type(es, m);
            v_need(es, t); v_need(es, T_I32); v_need(es, t);
            w_emit2(es, 267, m);
        },
        12 => {
            let x = w_elem_idx(es);
            let b = w_tab_idx(es);
            if es.w_bad { return; }
            let m = w_mod(es);
            if !w_under(es, es.w_melems[m.elems + x].t, es.w_mtabs[m.tabs + b].t) { w_fail(es, "type mismatch"); return; }
            v_need(es, T_I32); v_need(es, T_I32); v_need(es, w_tab_type(es, b));
            w_emit3(es, 268, x, b);
        },
        13 => { let x = w_elem_idx(es); w_emit2(es, 269, x); },
        14 => {
            let d = w_tab_idx(es);
            let s = w_tab_idx(es);
            if es.w_bad { return; }
            let m = w_mod(es);
            if !w_under(es, es.w_mtabs[m.tabs + s].t, es.w_mtabs[m.tabs + d].t) { w_fail(es, "type mismatch"); return; }
            let td = w_tab_type(es, d);
            let ts = w_tab_type(es, s);
            v_need(es, w_least(td, ts)); v_need(es, ts); v_need(es, td);
            w_emit3(es, 270, d, s);
        },
        15, 16, 17 => {
            let b = w_tab_idx(es);
            if es.w_bad { return; }
            let t = w_tab_type(es, b);
            let et = es.w_mtabs[w_mod(es).tabs + b].t;
            if op == 15 { v_need(es, t); v_need(es, et); v_push(es, t); }
            if op == 16 { v_push(es, t); }
            if op == 17 { v_need(es, t); v_need(es, et); v_need(es, t); }
            w_emit2(es, 256 + op, b);
        },
        _ => { w_fail(es, "illegal opcode"); },
    }
}

// ----------------------------------------------------------- structs, arrays
fn w_unpacked(t: i64) -> i64 { if t == T_I8 || t == T_I16 { return T_I32; } return t; }
// How an element is read: 0 as it is, 1 to 4 packed, 5 two slots.
fn w_mode(t: i64, signed: bool) -> i64 {
    if t == T_V128 { return 5; }
    if t == T_I8 { if signed { return 1; } return 2; }
    if t == T_I16 { if signed { return 3; } return 4; }
    return 0;
}
fn w_packed(t: i64) -> bool { return t == T_I8 || t == T_I16; }
fn w_bytes(t: i64) -> i64 {
    match t {
        T_I8 => { return 1; },
        T_I16 => { return 2; },
        T_I32, T_F32 => { return 4; },
        T_V128 => { return 16; },
        _ => { return 8; },
    }
    return 8;
}
fn w_ref(ty: i64, nil: bool) -> i64 { if nil { return 17 + 2 * (16 + ty); } return 16 + 2 * (16 + ty); }
fn w_op_gc(es: Es&) {
    let op = w_u32(es);
    if es.w_bad { return; }
    if es.v_const && !(op <= 1 || (op >= 6 && op <= 8) || (op >= 26 && op <= 28)) { w_fail(es, "constant expression required"); return; }
    match op {
        0, 1 => {
            let ty = w_kindidx(es, 1);
            if es.w_bad { return; }
            let t = es.w_types[ty];
            if op == 0 { for i in t.np { let f = es.w_pool[t.start + 3 * (t.np - 1 - i)]; v_need(es, w_unpacked(f)); } }
            else { for i in t.np { if !w_has_default(es.w_pool[t.start + 3 * i]) { w_fail(es, "field type is not defaultable"); return; } } }
            v_push(es, w_ref(ty, false));
            w_emit3(es, 512 + op, ty, t.nr);
        },
        2..6 => {
            let ty = w_kindidx(es, 1);
            let x = w_u32(es);
            if es.w_bad { return; }
            let t = es.w_types[ty];
            if x >= t.np { w_fail(es, "unknown field"); return; }
            let f = es.w_pool[t.start + 3 * x];
            if op == 5 {
                if es.w_pool[t.start + 3 * x + 1] == 0 { w_fail(es, "immutable field"); return; }
                v_need(es, w_unpacked(f));
                v_need(es, w_ref(ty, true));
            } else {
                if w_packed(f) != (op != 2) { w_fail(es, "type mismatch"); return; }
                v_need(es, w_ref(ty, true));
                v_push(es, w_unpacked(f));
            }
            var o: i64 = 514;
            if op == 5 { o = 517; }
            w_emit3(es, o, es.w_pool[t.start + 3 * x + 2], w_mode(f, op == 3));
        },
        6, 7, 8 => {
            let ty = w_kindidx(es, 2);
            if es.w_bad { return; }
            let f = es.w_pool[es.w_types[ty].start];
            var n: i64 = 0;
            if op == 8 {
                n = w_u32(es);
                if n > 10000 { w_fail(es, "too many array elements"); return; }
                for i in n { if es.w_bad { return; } v_need(es, w_unpacked(f)); }
            } else {
                v_need(es, T_I32);
                if op == 6 { v_need(es, w_unpacked(f)); }
                else if !w_has_default(f) { w_fail(es, "element type is not defaultable"); return; }
            }
            v_push(es, w_ref(ty, false));
            w_emit3(es, 512 + op, ty, w_wide(f));
            if op == 8 { w_emit(es, n); }
        },
        9, 10 => {
            let ty = w_kindidx(es, 2);
            var x: i64 = 0;
            if op == 9 { x = w_data_idx(es); } else { x = w_elem_idx(es); }
            if es.w_bad { return; }
            let f = es.w_pool[es.w_types[ty].start];
            if op == 9 { if f >= 16 { w_fail(es, "array type is not numeric or vector"); return; } }
            else if !w_under(es, es.w_melems[w_mod(es).elems + x].t, f) { w_fail(es, "type mismatch"); return; }
            v_need(es, T_I32); v_need(es, T_I32);
            v_push(es, w_ref(ty, false));
            w_emit3(es, 512 + op, ty, x);
            w_emit(es, w_bytes(f));
        },
        11..15 => {
            let ty = w_kindidx(es, 2);
            if es.w_bad { return; }
            let at = es.w_types[ty].start;
            let f = es.w_pool[at];
            if op == 14 {
                if es.w_pool[at + 1] == 0 { w_fail(es, "immutable array"); return; }
                v_need(es, w_unpacked(f)); v_need(es, T_I32); v_need(es, w_ref(ty, true));
            } else {
                if w_packed(f) != (op != 11) { w_fail(es, "type mismatch"); return; }
                v_need(es, T_I32); v_need(es, w_ref(ty, true));
                v_push(es, w_unpacked(f));
            }
            var o: i64 = 523;
            if op == 14 { o = 526; }
            w_emit2(es, o, w_mode(f, op == 12));
        },
        15 => { v_need(es, 17 + 2 * HT_ARRAY); v_push(es, T_I32); w_emit(es, 527); },
        16 => {
            let ty = w_kindidx(es, 2);
            if es.w_bad { return; }
            let at = es.w_types[ty].start;
            if es.w_pool[at + 1] == 0 { w_fail(es, "immutable array"); return; }
            let f = es.w_pool[at];
            v_need(es, T_I32); v_need(es, w_unpacked(f)); v_need(es, T_I32); v_need(es, w_ref(ty, true));
            w_emit2(es, 528, w_mode(f, false));
        },
        17 => {
            let d = w_kindidx(es, 2);
            let s = w_kindidx(es, 2);
            if es.w_bad { return; }
            let at = es.w_types[d].start;
            let from = es.w_types[s].start;
            if es.w_pool[at + 1] == 0 { w_fail(es, "immutable array"); return; }
            let fd = es.w_pool[at];
            let fs = es.w_pool[from];
            if !w_under(es, fs, fd) { w_fail(es, "array types do not match"); return; }
            v_need(es, T_I32); v_need(es, T_I32); v_need(es, w_ref(s, true)); v_need(es, T_I32); v_need(es, w_ref(d, true));
            w_emit2(es, 529, w_wide(fd));
        },
        18, 19 => {
            let ty = w_kindidx(es, 2);
            var x: i64 = 0;
            if op == 18 { x = w_data_idx(es); } else { x = w_elem_idx(es); }
            if es.w_bad { return; }
            let at = es.w_types[ty].start;
            if es.w_pool[at + 1] == 0 { w_fail(es, "immutable array"); return; }
            let f = es.w_pool[at];
            if op == 18 { if f >= 16 { w_fail(es, "array type is not numeric or vector"); return; } }
            else if !w_under(es, es.w_melems[w_mod(es).elems + x].t, f) { w_fail(es, "type mismatch"); return; }
            v_need(es, T_I32); v_need(es, T_I32); v_need(es, T_I32); v_need(es, w_ref(ty, true));
            w_emit3(es, 512 + op, x, w_bytes(f));
        },
        20..24 => {
            let h = w_heap(es);
            if es.w_bad { return; }
            let t = v_pop_ref(es);
            if t != 0 && !w_heap_under(es, w_heap_of(t), w_top(es, h)) { w_fail(es, "type mismatch"); return; }
            if op < 22 { v_push(es, T_I32); } else { v_push(es, 16 + 2 * h + (op & 1)); }
            w_emit3(es, 512 + (op & (-2)), h, op & 1);
        },
        24, 25 => {
            let f = w_u8(es);
            if f > 3 { w_fail(es, "malformed br_on_cast flags"); return; }
            let d = w_u32(es);
            let h1 = w_heap(es);
            let h2 = w_heap(es);
            if es.w_bad { return; }
            let t1 = 16 + 2 * h1 + (f & 1);
            let t2 = 16 + 2 * h2 + (f >> 1);
            if !w_under(es, t2, t1) { w_fail(es, "type mismatch"); return; }
            var rest = t1;      // what is there when it is not t2
            if (t2 & 1) == 1 { rest = t1 & (-2); }
            let s, n = v_label(es, d);
            if es.w_bad { return; }
            if n == 0 { w_fail(es, "type mismatch"); return; }
            v_need(es, t1);
            let end = es.w_pool[s + n - 1];
            if op == 24 { if !w_under(es, t2, end) { w_fail(es, "type mismatch"); return; } }
            else if !w_under(es, rest, end) { w_fail(es, "type mismatch"); return; }
            v_need_all(es, s, n - 1);
            v_push_all(es, s, n - 1);
            w_emit3(es, 512 + op, h2, t2 & 1);
            w_target(es, d);
            if op == 24 { v_push(es, rest); } else { v_push(es, t2); }
        },
        26, 27 => {
            let t = v_pop_ref(es);
            var from = HT_EXTERN;
            var to = HT_ANY;
            if op == 27 { from = HT_ANY; to = HT_EXTERN; }
            if t != 0 && !w_heap_under(es, w_heap_of(t), from) { w_fail(es, "type mismatch"); return; }
            if t == 0 { v_push(es, 16 + 2 * HT_BOT); } else { v_push(es, 16 + 2 * to + (t & 1)); }
            w_emit(es, 512 + op);
        },
        28 => { v_need(es, T_I32); v_push(es, T_I31); w_emit(es, 540); },
        29, 30 => { v_need(es, T_I31 + 1); v_push(es, T_I32); w_emit(es, 512 + op); },
        _ => { w_fail(es, "illegal opcode"); },
    }
}
// The type everything that can be turned into h is under.
fn w_top(es: const Es&, h: i64) -> i64 {
    if h >= 16 { if es.w_types[h - 16].kind == 0 { return HT_FUNC; } return HT_ANY; }
    if h == HT_FUNC || h == HT_NOFUNC { return HT_FUNC; }
    if h == HT_EXTERN || h == HT_NOEXTERN { return HT_EXTERN; }
    if h == HT_EXN || h == HT_NOEXN { return HT_EXN; }
    return HT_ANY;
}

// ------------------------------------------------------------------ vectors
// How the operations after 0xFD are: 0 none, 1 one vector in, one out, 2 two,
// 3 three, 4 a vector and a count, 5 a vector to an i32.
fn w_simd_shape(op: i64) -> i64 {
    match op {
        14, 35..77, 78..82, 101, 102, 110..116, 118..122, 123, 130, 133, 134, 142..148, 149..154, 155..160, 174, 177, 181..187, 188..192, 206, 209, 213..224, 228..236, 240..248, 256, 269..275 => { return 2; },
        77, 94..99, 103..107, 116, 117, 122, 124..130, 135..139, 148, 160, 161, 167..171, 192, 193, 199..203, 224, 225, 227, 236, 237, 239, 248..256, 257..261 => { return 1; },
        82, 261..269, 275 => { return 3; },
        107..110, 139..142, 171..174, 203..206 => { return 4; },
        83, 99, 100, 131, 132, 163, 164, 195, 196 => { return 5; },
        _ => { return 0; },
    }
    return 0;
}
fn w_lane_type(op: i64) -> i64 {
    match op {
        21..29 => { return T_I32; },
        29, 30 => { return T_I64; },
        31, 32 => { return T_F32; },
        _ => { return T_F64; },
    }
    return T_F64;
}
fn w_lanes(op: i64) -> i64 {
    match op {
        21..24 => { return 16; },
        24..27 => { return 8; },
        27, 28, 31, 32 => { return 4; },
        _ => { return 2; },
    }
    return 2;
}
fn w_op_simd(es: Es&) {
    let op = w_u32(es);
    if es.w_bad { return; }
    if es.v_const && op != 12 { w_fail(es, "constant expression required"); return; }
    let o = 1024 + op;
    if op <= 11 || op == 92 || op == 93 {
        var most: i64 = 8;
        match op {
            0, 11 => { most = 16; },
            7 => { most = 1; },
            8 => { most = 2; },
            9, 92 => { most = 4; },
            _ => {},
        }
        let x, off = w_memarg(es, most);
        if es.w_bad { return; }
        if op == 11 { v_need(es, T_V128); }
        v_need(es, w_mem_type(es, x));
        if op != 11 { v_push(es, T_V128); }
        w_emit3(es, o, x, off);
        return;
    }
    if op >= 84 && op <= 91 {
        let size = (1 as i64) << ((op - 84) & 3);
        let x, off = w_memarg(es, size);
        let lane = w_u8(es);
        if es.w_bad { return; }
        if lane >= 16 / size { w_fail(es, "invalid lane index"); return; }
        v_need(es, T_V128);
        v_need(es, w_mem_type(es, x));
        if op < 88 { v_push(es, T_V128); }
        w_emit3(es, o, x, off);
        w_emit(es, lane);
        return;
    }
    if op == 12 || op == 13 {
        var lo: u64 = 0;
        var hi: u64 = 0;
        for i in 16 {
            let b = w_u8(es);
            if op == 13 && b >= 32 { w_fail(es, "invalid lane index"); return; }
            if i < 8 { lo = lo | ((b as! u64) << ((i * 8) as! u64)); } else { hi = hi | ((b as! u64) << (((i - 8) * 8) as! u64)); }
        }
        if op == 12 { v_push(es, T_V128); w_emit3(es, WO_CONST2, lo as! i64, hi as! i64); return; }
        v_need(es, T_V128); v_need(es, T_V128); v_push(es, T_V128);
        w_emit3(es, o, lo as! i64, hi as! i64);
        return;
    }
    if op >= 15 && op <= 20 {
        var t: i64 = T_I32;
        if op == 18 { t = T_I64; }
        if op == 19 { t = T_F32; }
        if op == 20 { t = T_F64; }
        v_need(es, t);
        v_push(es, T_V128);
        w_emit(es, o);
        return;
    }
    if op >= 21 && op <= 34 {
        let lane = w_u8(es);
        if lane >= w_lanes(op) { w_fail(es, "invalid lane index"); return; }
        let replace = op == 23 || op == 26 || op == 28 || op == 30 || op == 32 || op == 34;
        if replace { v_need(es, w_lane_type(op)); }
        v_need(es, T_V128);
        if replace { v_push(es, T_V128); } else { v_push(es, w_lane_type(op)); }
        w_emit2(es, o, lane);
        return;
    }
    let shape = w_simd_shape(op);
    match shape {
        1 => { v_need(es, T_V128); v_push(es, T_V128); },
        2 => { v_need(es, T_V128); v_need(es, T_V128); v_push(es, T_V128); },
        3 => { v_need(es, T_V128); v_need(es, T_V128); v_need(es, T_V128); v_push(es, T_V128); },
        4 => { v_need(es, T_I32); v_need(es, T_V128); v_push(es, T_V128); },
        5 => { v_need(es, T_V128); v_push(es, T_I32); },
        _ => { w_fail(es, "illegal opcode"); },
    }
    w_emit(es, o);
}
