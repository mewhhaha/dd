// The machine that runs what es_wasm translates, and what its code works on:
// functions, tables, memories, globals, objects and exceptions.
//
// References are 64-bit numbers with the kind of thing in the top four bits: 1
// a function, 2 an i31, 3 a struct or array, 4 a value of scripts, 5 an
// exception. Null is 0. A memory's bytes are a region of es.bytes, as those of
// any array buffer.
import es_wasm;
import es_lib;
import binary;

const WR_FUNC: u64 = 1152921504606846976;
const WR_I31: u64 = 2305843009213693952;
const WR_OBJ: u64 = 3458764513820540928;
const WR_HOST: u64 = 4611686018427387904;
const WR_EXN: u64 = 5764607523034234880;
const W_LOW32: u64 = 4294967295;
const W_FRAMES: i64 = 12000;
const W_STACK: i64 = 2000000;
fn wr_kind(r: u64) -> i64 { return (r >> 60) as! i64; }
fn wr_at(r: u64) -> i64 { return (r & 1152921504606846975) as! i64; }

fn w32(x: u64) -> u64 { return x & W_LOW32; }
fn ws32(x: u64) -> i64 { return ((x as! u32) as! i32) as i64; }
fn wf32(x: u64) -> f64 { return binary::f32_of_bits(x as! u32) as f64; }
fn wb32(x: f64) -> u64 { return binary::bits_of_f32(x as! f32) as u64; }
fn w_bit(b: bool) -> u64 { if b { return 1; } return 0; }
fn wsx(x: u64, bits: i64) -> i64 { let k = (64 - bits) as! u64; return ((x << k) as! i64) >> (k as! i64); }

// ------------------------------------------------------------------- traps
const WT_UNREACHABLE: i64 = 1;
const WT_MEMORY: i64 = 2;
const WT_DIVIDE: i64 = 3;
const WT_OVERFLOW: i64 = 4;
const WT_CONVERT: i64 = 5;
const WT_TABLE: i64 = 6;
const WT_NULL_FUNC: i64 = 7;
const WT_SIGNATURE: i64 = 8;
const WT_NULL: i64 = 9;
const WT_CAST: i64 = 10;
const WT_ARRAY: i64 = 11;
const WT_STACK: i64 = 12;
const WT_LARGE: i64 = 13;
fn w_trap_text(k: i64) -> const u8[:] {
    match k {
        WT_UNREACHABLE => { return "unreachable"; },
        WT_MEMORY => { return "memory access out of bounds"; },
        WT_DIVIDE => { return "divide by zero"; },
        WT_OVERFLOW => { return "divide result unrepresentable"; },
        WT_CONVERT => { return "float unrepresentable in integer range"; },
        WT_TABLE => { return "table index is out of bounds"; },
        WT_NULL_FUNC => { return "null function or function signature mismatch"; },
        WT_SIGNATURE => { return "null function or function signature mismatch"; },
        WT_NULL => { return "dereferencing a null pointer"; },
        WT_CAST => { return "illegal cast"; },
        WT_ARRAY => { return "array element access out of bounds"; },
        _ => { return "requested new array is too large"; },
    }
    return "";
}
// The trap as es.exc.
recursive fn w_trap(es: Es&, k: i64) {
    if k == WT_STACK { throw_range(es, "Maximum call stack size exceeded"); return; }
    let f = es.w_hooks[0];
    let m = v_str(str_new(es, w_trap_text(k)));
    let e, ok = call1(es, f, v_undef(), m);
    if ok { es.exc = e; }
}

// ------------------------------------------------------------------- bytes
fn w_ld(es: const Es&, at: i64, n: i64) -> u64 {
    if n == 4 { let s = es.bytes[at..at + 4]; return (s[0] as u64) | ((s[1] as u64) << 8) | ((s[2] as u64) << 16) | ((s[3] as u64) << 24); }
    if n == 1 { return es.bytes[at] as u64; }
    if n == 2 { return (es.bytes[at] as u64) | ((es.bytes[at + 1] as u64) << 8); }
    let s = es.bytes[at..at + 8];
    return (s[0] as u64) | ((s[1] as u64) << 8) | ((s[2] as u64) << 16) | ((s[3] as u64) << 24) | ((s[4] as u64) << 32) | ((s[5] as u64) << 40) | ((s[6] as u64) << 48) | ((s[7] as u64) << 56);
}
fn w_sv(es: Es&, at: i64, n: i64, v: u64) {
    var x = v;
    for i in n { es.bytes[at + i] = (x & 255) as! u8; x = x >> 8; }
}
// The byte an address means, -1 outside of the memory.
fn w_ea(es: const Es&, mem: i64, a: u64, off: i64, n: i64) -> i64 {
    let ea = a + (off as! u64);
    let len = es.w_mems[mem].len as! u64;
    if ea < a || ea > len || len - ea < (n as! u64) { return -1; }
    return es.w_mems[mem].start + (ea as! i64);
}
fn w_over(a: u64, n: u64, len: i64) -> bool { let l = len as! u64; return n > l || a > l - n; }

// --------------------------------------------------------- tables, memories
fn w_table_new(es: Es&, l: WLim, v: u64) -> i64 {
    let n = l.lo as! i64;
    es.w_tabs.push(WTab { t: l.t, start: es.w_te.len, len: n, cap: n, hi: l.hi, has: l.has, big: l.big });
    es.w_te.resize(es.w_te.len + n, v);
    return es.w_tabs.len - 1;
}
// How long it was, -1 when it cannot.
fn w_table_grow(es: Es&, x: i64, n: u64, v: u64) -> i64 {
    let t = es.w_tabs[x];
    var most: u64 = 10000000;
    if t.has && t.hi < most { most = t.hi; }
    if n > most || (t.len as! u64) > most - n { return -1; }
    let now = t.len + (n as! i64);
    if now > t.cap {
        let cap = max(now, t.cap * 2);
        let at = es.w_te.len;
        es.w_te.resize(at + cap, 0);
        for i in t.len { es.w_te[at + i] = es.w_te[t.start + i]; }
        es.w_tabs[x].start = at;
        es.w_tabs[x].cap = cap;
    }
    let s = es.w_tabs[x].start;
    for i in t.len..now { es.w_te[s + i] = v; }
    es.w_tabs[x].len = now;
    return t.len;
}
fn w_mem_new(es: Es&, l: WLim) -> i64 {
    let n = (l.lo as! i64) * 65536;
    es.w_mems.push(WMem { start: es.bytes.len, len: n, cap: n, hi: l.hi, has: l.has, big: l.big, shared: l.shared });
    es.bytes.resize(es.bytes.len + n, 0);
    return es.w_mems.len - 1;
}
fn w_mem_grow(es: Es&, x: i64, n: u64) -> i64 {
    let m = es.w_mems[x];
    var most: u64 = 65536;
    if m.has && m.hi < most { most = m.hi; }
    let was = m.len / 65536;
    if n > most || (was as! u64) > most - n { return -1; }
    let now = m.len + (n as! i64) * 65536;
    if now > 2147483648 { return -1; }
    if now > m.cap {
        if m.start + m.cap == es.bytes.len { es.bytes.resize(m.start + now, 0); es.w_mems[x].cap = now; }
        else {
            let cap = min(max(now, m.cap + m.cap / 2), (most as! i64) * 65536);
            let at = es.bytes.len;
            es.bytes.resize(at + cap, 0);
            for i in m.len { es.bytes[at + i] = es.bytes[m.start + i]; }
            es.w_mems[x].start = at;
            es.w_mems[x].cap = cap;
        }
    }
    es.w_mems[x].len = now;
    w_mem_buffers(es, x);
    return was;
}
// A memory has grown: the buffer scripts saw it through has lost it, unless it
// was one that follows.
fn w_mem_buffers(es: Es&, x: i64) {
    let m = es.w_mems[x];
    // Shared fixed-length views retain their size across growth, but
    // must continue to alias the first bytes even after relocation.
    if m.shared {
        for v in es.w_shared_views {
            if v.memory == x { es.objs[v.buffer].a = m.start; }
        }
    }
    if m.buf < 0 { return; }
    if es.objs[m.buf].c >= 0 {
        es.objs[m.buf].a = m.start;
        es.objs[m.buf].b = m.len;
        return;
    }
    if !m.shared {
        es.objs[m.buf].d = BF_DETACHED;
        es.objs[m.buf].b = 0;
    }
    es.w_mems[x].buf = -1;
}

// ------------------------------------------------------------------ values
fn w_host_ref(es: Es&, v: Val) -> u64 {
    if v.k == VK_NULL { return 0; }
    if v.k == VK_OBJ {
        let hit = es.w_obj_of.get(v.r);
        if hit { return WR_OBJ | (hit as! u64); }
    }
    var key: u64 = 0;
    if v.k == VK_NUM { key = f64_bits(v.n) ^ 11400714819323198485; }
    else { key = ((v.r as! u64) << 4) | (v.k as! u64); }
    let hit = es.w_host_of.get(key);
    if hit {
        let at: i64 = hit;
        let h = es.w_hosts[at];
        if h.k == v.k && h.r == v.r && f64_bits(h.n) == f64_bits(v.n) { return WR_HOST | (at as! u64); }
    }
    es.w_hosts.push(v);
    es.w_host_of.insert(key, es.w_hosts.len - 1);
    return WR_HOST | ((es.w_hosts.len - 1) as! u64);
}
// Is a reference of the heap type?
fn w_is(es: const Es&, r: u64, h: i64, nil: bool) -> bool {
    match wr_kind(r) {
        0 => { return nil; },
        1 => {
            if h >= 16 { return w_type_under(es, es.w_fns[wr_at(r)].ty, h - 16); }
            return h == HT_FUNC;
        },
        2 => { return h == HT_ANY || h == HT_EQ || h == HT_I31 || h == HT_EXTERN; },
        3 => {
            if h == HT_EXTERN { return true; }
            return w_heap_under(es, 16 + es.w_objs[wr_at(r)].t, h);
        },
        4 => { return h == HT_ANY || h == HT_EXTERN; },
        5 => { return h == HT_EXN; },
        _ => { return false; },
    }
    return false;
}
fn w_obj_new(es: Es&, t: i64, n: i64, slots: i64) -> i64 {
    es.w_objs.push(WObj { t: t, start: es.w_od.len, n: n });
    es.w_od.resize(es.w_od.len + slots, 0);
    return es.w_objs.len - 1;
}
// The object scripts see for a function, struct or array.
recursive fn w_fn_js(es: Es&, f: i64) -> Val, bool {
    if es.w_fns[f].js >= 0 { return v_obj(es.w_fns[f].js), true; }
    let np = es.w_types[es.w_fns[f].ty].np;
    let idx = es.w_fns[f].idx;
    let v, ok = call3(es, es.w_hooks[1], v_undef(), v_int(f), v_int(idx), v_int(np));
    if !ok { return v, false; }
    es.w_fns[f].js = v.r;
    es.w_fn_of.insert(v.r, f);
    return v, true;
}
fn w_obj_js(es: Es&, o: i64) -> Val {
    if es.w_objs[o].js >= 0 { return v_obj(es.w_objs[o].js); }
    let j = obj_new(es, -1, OC_PLAIN);
    es.objs[j].extensible = false;
    es.w_objs[o].js = j;
    es.w_obj_of.insert(j, o);
    return v_obj(j);
}
recursive fn w_to_js(es: Es&, t: i64, x: u64) -> Val, bool {
    match t {
        T_I32 => { return v_int(ws32(x)), true; },
        T_I64 => { return big_of_u64(es, x, true), true; },
        T_F32 => { return v_num(wf32(x)), true; },
        T_F64 => { return v_num(f64_from(x)), true; },
        T_V128 => { throw_type(es, "type incompatibility when transforming to JS"); return v_undef(), false; },
        _ => {},
    }
    match wr_kind(x) {
        0 => { return v_null(), true; },
        1 => { return w_fn_js(es, wr_at(x)); },
        2 => { return v_int(wsx(x, 31)), true; },
        3 => { return w_obj_js(es, wr_at(x)), true; },
        4 => { return es.w_hosts[wr_at(x)], true; },
        _ => {},
    }
    throw_type(es, "type incompatibility when transforming to JS");
    return v_undef(), false;
}
fn w_no(es: Es&) -> u64, bool { throw_type(es, "type incompatibility when transforming from JS"); return 0, false; }
recursive fn w_from_js(es: Es&, t: i64, v: Val) -> u64, bool {
    if t == T_I64 {
        let b, ok = to_bigint(es, v);
        if !ok { return 0, false; }
        return big_to_u64(es, b), true;
    }
    if t < T_V128 {
        let n, ok = to_number(es, v);
        if !ok { return 0, false; }
        if t == T_I32 { return to_uint32(n) as! u64, true; }
        if t == T_F32 { return wb32(n), true; }
        return f64_bits(n), true;
    }
    if t < 16 { return w_no(es); }
    if v.k == VK_NULL { if w_null_ok(t) { return 0, true; } return w_no(es); }
    let h = w_heap_of(t);
    if h == HT_EXTERN { return w_host_ref(es, v), true; }
    let top = w_top(es, h);
    if top == HT_FUNC {
        if v.k != VK_OBJ { return w_no(es); }
        let hit = es.w_fn_of.get(v.r);
        if hit {
            let r = WR_FUNC | (hit as! u64);
            if w_is(es, r, h, false) { es.w_fns[hit].escaped = true; return r, true; }
        }
        return w_no(es);
    }
    if top == HT_ANY {
        var r: u64 = 0;
        if v.k == VK_NUM && v.n == floor(v.n) && v.n >= -1073741824.0 && v.n < 1073741824.0 && !(v.n == 0.0 && f64_bits(v.n) != 0) { r = WR_I31 | (((v.n as! i64) as! u64) & 2147483647); }
        else { r = w_host_ref(es, v); }
        if w_is(es, r, h, false) { return r, true; }
    }
    return w_no(es);
}
fn w_type_slots(es: const Es&, t: i64) -> i64, i64 {
    let x = es.w_types[t];
    return w_slots(es, x.start, x.np), w_slots(es, x.start + x.np, x.nr);
}

// --------------------------------------------------------------- exceptions
// What scripts threw, as an exception of this machine.
fn w_exn_of_js(es: Es&, v: Val) -> i64 {
    if v.k == VK_OBJ {
        let hit = es.w_exn_of.get(v.r);
        if hit { return hit; }
    }
    let r = w_host_ref(es, v);
    es.w_exns.push(WExn { tag: 0, start: es.w_od.len, n: 1, js: v, has: true });
    es.w_od.push(r);
    return es.w_exns.len - 1;
}
// What scripts see of an exception.
recursive fn w_exn_js(es: Es&, x: i64) -> Val, bool {
    if es.w_exns[x].has { return es.w_exns[x].js, true; }
    let v, ok = call1(es, es.w_hooks[2], v_undef(), v_int(x));
    if !ok { return v, false; }
    es.w_exns[x].js = v;
    es.w_exns[x].has = true;
    es.w_exn_of.insert(v.r, x);
    return v, true;
}

// ------------------------------------------------------------------- calls
// Make room for what is called and a frame for it; its arguments are on top.
fn w_enter(es: Es&, fid: i64, sp: i64) -> bool {
    let f = es.w_fns[fid];
    let c = es.w_codes[f.code];
    if es.w_fp >= W_FRAMES || sp + c.max + c.ls > W_STACK { return false; }
    let need = sp + c.max + c.ls + 16;
    if es.w_st.len < need { es.w_st.resize(need + 4096, 0); }
    let base = sp - c.ps;
    for i in c.ps..c.ls { es.w_st[base + i] = 0; }
    w_frame(es, WFrame { pc: c.pc, base: base, inst: f.inst, code: f.code });
    return true;
}
fn w_frame(es: Es&, f: WFrame) {
    if es.w_fr.len <= es.w_fp { es.w_fr.push(f); } else { es.w_fr[es.w_fp] = f; }
    es.w_fp += 1;
}
// Call a function of scripts; its arguments are the top of the stack up to
// w_sp, and the results come in their place.
recursive fn w_host(es: Es&, fid: i64) -> bool {
    let f = es.w_fns[fid];
    let t = es.w_types[f.ty];
    let at = es.w_sp - f.ps;
    let mark = es.sp;
    push(es, f.host);
    push(es, v_undef());
    var slot = at;
    for i in t.np {
        let p = es.w_pool[t.start + i];
        let v, ok = w_to_js(es, p, es.w_st[slot]);
        if !ok { es.sp = mark; return false; }
        push(es, v);
        slot += w_wide(p);
    }
    let r, ok = call_at(es, mark + 2, t.np);
    if !ok { return false; }
    if t.nr == 0 { return true; }
    if es.w_st.len < at + f.rs + 16 { es.w_st.resize(at + f.rs + 4096, 0); }
    if t.nr == 1 {
        let x, ok2 = w_from_js(es, es.w_pool[t.start + t.np], r);
        if !ok2 { return false; }
        es.w_st[at] = x;
        return true;
    }
    // several results come as an iterable
    let l, ok3 = call2(es, es.w_hooks[3], v_undef(), r, v_int(t.nr));
    if !ok3 { return false; }
    push(es, l);
    slot = at;
    for i in t.nr {
        let p = es.w_pool[t.start + t.np + i];
        let x, ok4 = w_from_js(es, p, el_get(es, l.r, i));
        if !ok4 { es.sp = mark; return false; }
        es.w_st[slot] = x;
        slot += w_wide(p);
    }
    es.sp = mark;
    return true;
}
// Call any function; its arguments are in w_st up to w_sp, and w_sp comes back
// after the results. False with es.exc set when it throws.
recursive fn w_call(es: Es&, fid: i64) -> bool {
    let f = es.w_fns[fid];
    let at = es.w_sp - f.ps;
    var ok = false;
    if f.code < 0 { ok = w_host(es, fid); }
    else if !w_enter(es, fid, es.w_sp) { w_trap(es, WT_STACK); }
    else { ok = w_run(es, es.w_fp - 1); }
    es.w_sp = at;
    if ok { es.w_sp = at + f.rs; }
    return ok;
}
// The value of a constant expression of an instance, left on top of the stack.
recursive fn w_eval(es: Es&, inst: i64, pc: i64) -> bool {
    let need = es.w_sp + es.w_cmax + 64;
    if es.w_st.len < need { es.w_st.resize(need + 4096, 0); }
    w_frame(es, WFrame { pc: pc, base: es.w_sp, inst: inst, code: -1 });
    return w_run(es, es.w_fp - 1);
}

// --------------------------------------------------------------- arithmetic
fn w_nearest(x: f64) -> f64 {
    if x != x { return x + x; }
    if x >= 4503599627370496.0 || x <= -4503599627370496.0 || x == 0.0 { return x; }
    var r = floor(x);
    let d = x - r;
    if d > 0.5 || (d == 0.5 && floor(r / 2.0) * 2.0 != r) { r = r + 1.0; }
    if x < 0.0 && r == 0.0 { return -0.0; }
    return r;
}
fn w_up(x: f64) -> f64 { let r = ceil(x); if r == 0.0 && x < 0.0 { return -0.0; } return r; }
fn w_min(a: f64, b: f64) -> f64 {
    if a != a || b != b { return 0.0 / 0.0; }
    if a == b { return f64_from(f64_bits(a) | f64_bits(b)); }
    if a < b { return a; }
    return b;
}
fn w_max(a: f64, b: f64) -> f64 {
    if a != a || b != b { return 0.0 / 0.0; }
    if a == b { return f64_from(f64_bits(a) & f64_bits(b)); }
    if a > b { return a; }
    return b;
}
fn w_cmp(op: i64, a: f64, b: f64) -> bool {
    match op {
        0 => { return a == b; },
        1 => { return a != b; },
        2 => { return a < b; },
        3 => { return a > b; },
        4 => { return a <= b; },
        _ => { return a >= b; },
    }
    return false;
}
fn w_icmp(op: i64, a: i64, b: i64, x: u64, y: u64) -> bool {
    match op {
        0 => { return x == y; },
        1 => { return x != y; },
        2 => { return a < b; },
        3 => { return x < y; },
        4 => { return a > b; },
        5 => { return x > y; },
        6 => { return a <= b; },
        7 => { return x <= y; },
        8 => { return a >= b; },
        _ => { return x >= y; },
    }
    return false;
}
// abs neg ceil floor trunc nearest sqrt, of either size
fn w_fun(op: i64, x: f64) -> f64 {
    match op {
        2 => { return w_up(x); },
        3 => { return floor(x); },
        4 => { if x < 0.0 { return w_up(x); } return floor(x); },
        5 => { return w_nearest(x); },
        _ => { return sqrt(x); },
    }
    return x;
}
fn w_far(op: i64, a: f64, b: f64) -> f64 {
    match op {
        0 => { return a + b; },
        1 => { return a - b; },
        2 => { return a * b; },
        3 => { return a / b; },
        4 => { return w_min(a, b); },
        5 => { return w_max(a, b); },
        6 => { if b < a { return b; } return a; },
        _ => { if a < b { return b; } return a; },
    }
    return a;
}
const W_2_31: f64 = 2147483648.0;
const W_2_32: f64 = 4294967296.0;
const W_2_63: f64 = 9223372036854775808.0;
const W_2_64: f64 = 18446744073709551616.0;
// A float as an integer, at most and at least what the integer can be.
fn w_sat(x: f64, wide: bool, signed: bool) -> u64 {
    if x != x { return 0; }
    if signed {
        if !wide {
            if x <= -W_2_31 { return 2147483648; }
            if x >= W_2_31 - 1.0 { return 2147483647; }
            return w32((x as! i64) as! u64);
        }
        if x <= -W_2_63 { return 9223372036854775808; }
        if x >= W_2_63 { return 9223372036854775807; }
        return (x as! i64) as! u64;
    }
    if x <= 0.0 { return 0; }
    if !wide { if x >= W_2_32 - 1.0 { return W_LOW32; } return x as! u64; }
    if x >= W_2_64 { return 18446744073709551615; }
    return x as! u64;
}
fn w_fits(x: f64, wide: bool, signed: bool) -> bool {
    if x != x { return false; }
    if signed {
        if !wide { return x > -W_2_31 - 1.0 && x < W_2_31; }
        return x >= -W_2_63 && x < W_2_63;
    }
    if !wide { return x > -1.0 && x < W_2_32; }
    return x > -1.0 && x < W_2_64;
}
fn w_trunc(x: f64, wide: bool, signed: bool) -> u64 {
    if wide && !signed && x >= W_2_63 { return x as! u64; }
    let v = (x as! i64) as! u64;
    if wide { return v; }
    return w32(v);
}
// Operations on one number that cannot fail.
fn w_un(op: i64, x: u64) -> u64 {
    match op {
        0x45 => { return w_bit(w32(x) == 0); },
        0x50 => { return w_bit(x == 0); },
        0x67 => { return (clz(x) - 32) as! u64; },
        0x68 => { if x == 0 { return 32; } return ctz(x) as! u64; },
        0x69, 0x7B => { return popcount(x) as! u64; },
        0x79 => { if x == 0 { return 64; } return clz(x) as! u64; },
        0x7A => { if x == 0 { return 64; } return ctz(x) as! u64; },
        0x8B => { return x & 2147483647; },
        0x8C => { return x ^ 2147483648; },
        0x8D, 0x8E, 0x8F, 0x90, 0x91 => { return wb32(w_fun(op - 0x8B, wf32(x))); },
        0x99 => { return x & 9223372036854775807; },
        0x9A => { return x ^ 9223372036854775808; },
        0x9B, 0x9C, 0x9D, 0x9E, 0x9F => { return f64_bits(w_fun(op - 0x99, f64_from(x))); },
        0xA7 => { return w32(x); },
        0xAC => { return ws32(x) as! u64; },
        0xAD => { return x; },
        0xB2 => { return wb32(ws32(x) as f64); },
        0xB3 => { return wb32(x as f64); },
        0xB4 => { return binary::bits_of_f32((x as! i64) as! f32) as u64; },
        0xB5 => { return binary::bits_of_f32(x as! f32) as u64; },
        0xB6 => { return wb32(f64_from(x)); },
        0xB7 => { return f64_bits(ws32(x) as f64); },
        0xB8 => { return f64_bits(x as f64); },
        0xB9 => { return f64_bits((x as! i64) as f64); },
        0xBA => { return f64_bits(x as f64); },
        0xBB => { return f64_bits(wf32(x)); },
        0xC0 => { return w32(wsx(x, 8) as! u64); },
        0xC1 => { return w32(wsx(x, 16) as! u64); },
        0xC2 => { return wsx(x, 8) as! u64; },
        0xC3 => { return wsx(x, 16) as! u64; },
        0xC4 => { return wsx(x, 32) as! u64; },
        _ => { return x; },
    }
    return x;
}
// Operations on two that cannot fail.
fn w_bin(op: i64, a: u64, b: u64) -> u64 {
    match op {
        0x6A => { return w32(a + b); },
        0x6B => { return w32(a - b); },
        0x6C => { return w32(a * b); },
        0x71, 0x83 => { return a & b; },
        0x72, 0x84 => { return a | b; },
        0x73, 0x85 => { return a ^ b; },
        0x74 => { return w32(a << (b & 31)); },
        0x75 => { return w32((ws32(a) >> ((b & 31) as! i64)) as! u64); },
        0x76 => { return a >> (b & 31); },
        0x77 => { let k = b & 31; if k == 0 { return a; } return w32((a << k) | (a >> (32 - k))); },
        0x78 => { let k = b & 31; if k == 0 { return a; } return w32((a >> k) | (a << (32 - k))); },
        0x7C => { return a + b; },
        0x7D => { return a - b; },
        0x7E => { return a * b; },
        0x86 => { return a << (b & 63); },
        0x87 => { return ((a as! i64) >> ((b & 63) as! i64)) as! u64; },
        0x88 => { return a >> (b & 63); },
        0x89 => { let k = b & 63; if k == 0 { return a; } return (a << k) | (a >> (64 - k)); },
        0x8A => { let k = b & 63; if k == 0 { return a; } return (a >> k) | (a << (64 - k)); },
        0x46..0x50 => { return w_bit(w_icmp(op - 0x46, ws32(a), ws32(b), a, b)); },
        0x51..0x5B => { return w_bit(w_icmp(op - 0x51, a as! i64, b as! i64, a, b)); },
        0x5B..0x61 => { return w_bit(w_cmp(op - 0x5B, wf32(a), wf32(b))); },
        0x61..0x67 => { return w_bit(w_cmp(op - 0x61, f64_from(a), f64_from(b))); },
        0x92..0x98 => { return wb32(w_far(op - 0x92, wf32(a), wf32(b))); },
        0x98 => { return (a & 2147483647) | (b & 2147483648); },
        0xA0..0xA6 => { return f64_bits(w_far(op - 0xA0, f64_from(a), f64_from(b))); },
        0xA6 => { return (a & 9223372036854775807) | (b & 9223372036854775808); },
        _ => { return 0; },
    }
    return 0;
}

// ----------------------------------------------------------------- vectors
fn vl_get(lo: u64, hi: u64, i: i64, bits: i64) -> u64 {
    var k = i * bits;
    var x = lo;
    if k >= 64 { x = hi; k -= 64; }
    if bits == 64 { return x; }
    return (x >> (k as! u64)) & (((1 as u64) << (bits as! u64)) - 1);
}
fn vl_put(w: u64, i: i64, bits: i64, v: u64) -> u64 {
    if bits == 64 { return v; }
    return w | ((v & (((1 as u64) << (bits as! u64)) - 1)) << ((i * bits) as! u64));
}
fn vl_clamp(x: i64, lo: i64, hi: i64) -> u64 { if x < lo { return lo as! u64; } if x > hi { return hi as! u64; } return x as! u64; }
fn vl_f(x: u64, bits: i64) -> f64 { if bits == 32 { return wf32(x); } return f64_from(x); }
fn vl_b(x: f64, bits: i64) -> u64 { if bits == 32 { return wb32(x); } return f64_bits(x); }
// One lane from two: comparisons 0.., integer arithmetic 20.., floats 40.. and 50..
fn vl_two(kind: i64, bits: i64, x: u64, y: u64) -> u64 {
    let ones: u64 = 18446744073709551615;
    if kind < 10 { if w_icmp(kind, wsx(x, bits), wsx(y, bits), x, y) { return ones; } return 0; }
    let a = wsx(x, bits);
    let b = wsx(y, bits);
    let top = (1 as i64) << (bits - 1);
    match kind {
        20 => { return x + y; },
        21 => { return vl_clamp(a + b, -top, top - 1); },
        22 => { return vl_clamp((x + y) as! i64, 0, 2 * top - 1); },
        23 => { return x - y; },
        24 => { return vl_clamp(a - b, -top, top - 1); },
        25 => { if y > x { return 0; } return x - y; },
        26 => { if a < b { return x; } return y; },
        27 => { if x < y { return x; } return y; },
        28 => { if a > b { return x; } return y; },
        29 => { if x > y { return x; } return y; },
        30 => { return (x + y + 1) >> 1; },
        31 => { return x * y; },
        32 => { return vl_clamp((a * b + 16384) >> 15, -32768, 32767); },
        40..46 => { if w_cmp(kind - 40, vl_f(x, bits), vl_f(y, bits)) { return ones; } return 0; },
        50..54 => { return vl_b(w_far(kind - 50, vl_f(x, bits), vl_f(y, bits)), bits); },
        54, 55 => { return vl_b(w_far(kind - 50, vl_f(x, bits), vl_f(y, bits)), bits); },
        56 => { if vl_f(y, bits) < vl_f(x, bits) { return y; } return x; },
        57 => { if vl_f(x, bits) < vl_f(y, bits) { return y; } return x; },
        _ => { return 0; },
    }
    return 0;
}
fn vl_madd(bits: i64, sign: f64, x: u64, y: u64, z: u64) -> u64 {
    if bits == 64 { return f64_bits(mul_add(sign * f64_from(x), f64_from(y), f64_from(z))); }
    let a = (sign * wf32(x)) as! f32;
    let b = wf32(y) as! f32;
    let c = wf32(z) as! f32;
    return binary::bits_of_f32(mul_add(a, b, c)) as u64;
}
// One lane from one.
fn vl_one(kind: i64, bits: i64, x: u64) -> u64 {
    match kind {
        60 => { if wsx(x, bits) < 0 { return 0 - x; } return x; },
        61 => { return 0 - x; },
        62 => { return popcount(x) as! u64; },
        70..74 => { return vl_b(w_fun(kind - 68, vl_f(x, bits)), bits); },
        74 => { return x & (((1 as u64) << ((bits - 1) as! u64)) - 1); },
        75 => { return x ^ ((1 as u64) << ((bits - 1) as! u64)); },
        76 => { return vl_b(sqrt(vl_f(x, bits)), bits); },
        _ => { return x; },
    }
    return x;
}
fn vl_kind(op: i64) -> i64, i64 {
    match op {
        35..45 => { return op - 35, 8; },
        45..55 => { return op - 45, 16; },
        55..65 => { return op - 55, 32; },
        65..71 => { return op - 25, 32; },
        71..77 => { return op - 31, 64; },
        96..99 => { return op - 36, 8; },
        103..107 => { return op - 33, 32; },
        110..116 => { return op - 90, 8; },
        116, 117 => { return op - 46, 64; },
        118..122 => { return op - 92, 8; },
        122 => { return 72, 64; },
        123 => { return 30, 8; },
        128, 129 => { return op - 68, 16; },
        130, 273 => { return 32, 16; },
        142..148 => { return op - 122, 16; },
        148 => { return 73, 64; },
        149 => { return 31, 16; },
        150..154 => { return op - 124, 16; },
        155 => { return 30, 16; },
        160, 161 => { return op - 100, 32; },
        174 => { return 20, 32; },
        177 => { return 23, 32; },
        181 => { return 31, 32; },
        182..186 => { return op - 156, 32; },
        192, 193 => { return op - 132, 64; },
        206 => { return 20, 64; },
        209 => { return 23, 64; },
        213 => { return 31, 64; },
        214, 215 => { return op - 214, 64; },
        216..220 => { return (op - 215) * 2, 64; },
        224, 225 => { return op - 150, 32; },
        227 => { return 76, 32; },
        228..236 => { return op - 178, 32; },
        236, 237 => { return op - 162, 64; },
        239 => { return 76, 64; },
        240..248 => { return op - 190, 64; },
        269, 270 => { return op - 215, 32; },
        271, 272 => { return op - 217, 64; },
        _ => { return -1, 0; },
    }
    return -1, 0;
}
// Vector operations that do not touch memory; the stack's new height.
fn w_simd(es: Es&, op: i64, sp0: i64, pc: i64) -> i64 {
    var sp = sp0;
    let kind, bits = vl_kind(op);
    if kind >= 0 {
        let n = 128 / bits;
        let half = n / 2;
        if kind >= 60 {
            let lo = es.w_st[sp - 2]; let hi = es.w_st[sp - 1];
            var r0: u64 = 0;
            var r1: u64 = 0;
            for i in half { r0 = vl_put(r0, i, bits, vl_one(kind, bits, vl_get(lo, hi, i, bits))); r1 = vl_put(r1, i, bits, vl_one(kind, bits, vl_get(lo, hi, i + half, bits))); }
            es.w_st[sp - 2] = r0; es.w_st[sp - 1] = r1;
            return sp;
        }
        let alo = es.w_st[sp - 4]; let ahi = es.w_st[sp - 3];
        let blo = es.w_st[sp - 2]; let bhi = es.w_st[sp - 1];
        var r0: u64 = 0;
        var r1: u64 = 0;
        for i in half {
            r0 = vl_put(r0, i, bits, vl_two(kind, bits, vl_get(alo, ahi, i, bits), vl_get(blo, bhi, i, bits)));
            r1 = vl_put(r1, i, bits, vl_two(kind, bits, vl_get(alo, ahi, i + half, bits), vl_get(blo, bhi, i + half, bits)));
        }
        es.w_st[sp - 4] = r0; es.w_st[sp - 3] = r1;
        return sp - 2;
    }
    if op >= 15 && op <= 20 {
        let x = es.w_st[sp - 1];
        var r: u64 = x;
        if op == 15 { r = (x & 255) * 72340172838076673; }
        if op == 16 { r = (x & 65535) * 281479271743489; }
        if op == 17 || op == 19 { r = w32(x) * 4294967297; }
        es.w_st[sp - 1] = r; es.w_st[sp] = r;
        return sp + 1;
    }
    if op >= 21 && op <= 34 {
        let lane = es.w_code[pc + 1];
        var b: i64 = 64;
        if op <= 23 { b = 8; } else if op <= 26 { b = 16; } else if op == 27 || op == 28 || op == 31 || op == 32 { b = 32; }
        if op == 23 || op == 26 || op == 28 || op == 30 || op == 32 || op == 34 {
            let v = es.w_st[sp - 1];
            var at = sp - 3;
            var k = lane;
            if lane >= 64 / b { at = sp - 2; k = lane - 64 / b; }
            if b == 64 { es.w_st[at] = v; }
            else {
                let mask = (((1 as u64) << (b as! u64)) - 1) << ((k * b) as! u64);
                es.w_st[at] = (es.w_st[at] & ~mask) | ((v << ((k * b) as! u64)) & mask);
            }
            return sp - 1;
        }
        var x = vl_get(es.w_st[sp - 2], es.w_st[sp - 1], lane, b);
        if op == 21 { x = w32(wsx(x, 8) as! u64); }
        if op == 24 { x = w32(wsx(x, 16) as! u64); }
        es.w_st[sp - 2] = x;
        return sp - 1;
    }
    let lo = es.w_st[sp - 2];
    let hi = es.w_st[sp - 1];
    match op {
        77 => { es.w_st[sp - 2] = ~lo; es.w_st[sp - 1] = ~hi; return sp; },
        78 => { es.w_st[sp - 4] = es.w_st[sp - 4] & lo; es.w_st[sp - 3] = es.w_st[sp - 3] & hi; return sp - 2; },
        79 => { es.w_st[sp - 4] = es.w_st[sp - 4] & ~lo; es.w_st[sp - 3] = es.w_st[sp - 3] & ~hi; return sp - 2; },
        80 => { es.w_st[sp - 4] = es.w_st[sp - 4] | lo; es.w_st[sp - 3] = es.w_st[sp - 3] | hi; return sp - 2; },
        81 => { es.w_st[sp - 4] = es.w_st[sp - 4] ^ lo; es.w_st[sp - 3] = es.w_st[sp - 3] ^ hi; return sp - 2; },
        82, 265..269 => {
            es.w_st[sp - 6] = (es.w_st[sp - 6] & lo) | (es.w_st[sp - 4] & ~lo);
            es.w_st[sp - 5] = (es.w_st[sp - 5] & hi) | (es.w_st[sp - 3] & ~hi);
            return sp - 4;
        },
        83 => { es.w_st[sp - 2] = w_bit((lo | hi) != 0); return sp - 1; },
        13 => {
            let l0 = es.w_code[pc + 1] as! u64; let l1 = es.w_code[pc + 2] as! u64;
            let alo = es.w_st[sp - 4]; let ahi = es.w_st[sp - 3];
            var r0: u64 = 0;
            var r1: u64 = 0;
            for i in 16 {
                let k = vl_get(l0, l1, i, 8) as! i64;
                var x: u64 = 0;
                if k < 16 { x = vl_get(alo, ahi, k, 8); } else { x = vl_get(lo, hi, k - 16, 8); }
                if i < 8 { r0 = vl_put(r0, i, 8, x); } else { r1 = vl_put(r1, i - 8, 8, x); }
            }
            es.w_st[sp - 4] = r0; es.w_st[sp - 3] = r1;
            return sp - 2;
        },
        14, 256 => {
            let alo = es.w_st[sp - 4]; let ahi = es.w_st[sp - 3];
            var r0: u64 = 0;
            var r1: u64 = 0;
            for i in 16 {
                let k = vl_get(lo, hi, i, 8) as! i64;
                var x: u64 = 0;
                if k < 16 { x = vl_get(alo, ahi, k, 8); }
                if i < 8 { r0 = vl_put(r0, i, 8, x); } else { r1 = vl_put(r1, i - 8, 8, x); }
            }
            es.w_st[sp - 4] = r0; es.w_st[sp - 3] = r1;
            return sp - 2;
        },
        94 => {
            es.w_st[sp - 2] = wb32(f64_from(lo)) | (wb32(f64_from(hi)) << 32);
            es.w_st[sp - 1] = 0;
            return sp;
        },
        95 => { es.w_st[sp - 2] = f64_bits(wf32(lo)); es.w_st[sp - 1] = f64_bits(wf32(lo >> 32)); return sp; },
        99, 131, 163, 195 => {
            let b = vl_size(op);
            var all = true;
            for i in 128 / b { if vl_get(lo, hi, i, b) == 0 { all = false; } }
            es.w_st[sp - 2] = w_bit(all);
            return sp - 1;
        },
        100, 132, 164, 196 => {
            let b = vl_size(op);
            var r: u64 = 0;
            for i in 128 / b { r = r | ((vl_get(lo, hi, i, b) >> ((b - 1) as! u64)) << (i as! u64)); }
            es.w_st[sp - 2] = r;
            return sp - 1;
        },
        101, 102, 133, 134 => {
            var b: i64 = 16;
            if op > 130 { b = 32; }
            let h = b / 2;
            let n = 128 / b;
            let alo = es.w_st[sp - 4]; let ahi = es.w_st[sp - 3];
            let top = (1 as i64) << (h - 1);
            var r0: u64 = 0;
            var r1: u64 = 0;
            for i in n {
                var x = wsx(vl_get(alo, ahi, i, b), b);
                var y = wsx(vl_get(lo, hi, i, b), b);
                if op == 101 || op == 133 { r0 = vl_put(r0, i, h, vl_clamp(x, -top, top - 1)); r1 = vl_put(r1, i, h, vl_clamp(y, -top, top - 1)); }
                else { r0 = vl_put(r0, i, h, vl_clamp(x, 0, 2 * top - 1)); r1 = vl_put(r1, i, h, vl_clamp(y, 0, 2 * top - 1)); }
            }
            es.w_st[sp - 4] = r0; es.w_st[sp - 3] = r1;
            return sp - 2;
        },
        107..110, 139..142, 171..174, 203..206 => {
            let b = vl_size(op);
            let k = es.w_st[sp - 1] & ((b - 1) as! u64);
            let x0 = es.w_st[sp - 3]; let x1 = es.w_st[sp - 2];
            let how = (op - 107) % 32;
            var r0: u64 = 0;
            var r1: u64 = 0;
            let half = 64 / b;
            for i in 128 / b {
                let x = vl_get(x0, x1, i, b);
                var y = x << k;
                if how == 1 { y = (wsx(x, b) >> (k as! i64)) as! u64; }
                if how == 2 { y = x >> k; }
                if i < half { r0 = vl_put(r0, i, b, y); } else { r1 = vl_put(r1, i - half, b, y); }
            }
            es.w_st[sp - 3] = r0; es.w_st[sp - 2] = r1;
            return sp - 1;
        },
        124..128 => {
            // neighbours added, twice as wide
            var b: i64 = 8;
            if op >= 126 { b = 16; }
            let signed = (op & 1) == 0;
            let n = 64 / b;
            var r0: u64 = 0;
            var r1: u64 = 0;
            for i in n {
                let x = vl_ext(vl_get(lo, hi, i * 2, b), b, signed) + vl_ext(vl_get(lo, hi, i * 2 + 1, b), b, signed);
                if i < n / 2 { r0 = vl_put(r0, i, b * 2, x); } else { r1 = vl_put(r1, i - n / 2, b * 2, x); }
            }
            es.w_st[sp - 2] = r0; es.w_st[sp - 1] = r1;
            return sp;
        },
        135..139, 167..171, 199..203 => {
            let b = vl_size(op) / 2;
            let how = (op - 135) % 32;      // low or high, signed or not
            var src = lo;
            if (how & 1) == 1 { src = hi; }
            let r0, r1 = vl_widen(src, b, how < 2);
            es.w_st[sp - 2] = r0; es.w_st[sp - 1] = r1;
            return sp;
        },
        156..160, 188..192, 220..224 => {
            let b = vl_size(op) / 2;
            let how = (op - 156) % 32;
            var x = es.w_st[sp - 4];
            var y = lo;
            if (how & 1) == 1 { x = es.w_st[sp - 3]; y = hi; }
            let x0, x1 = vl_widen(x, b, how < 2);
            let y0, y1 = vl_widen(y, b, how < 2);
            var r0: u64 = 0;
            var r1: u64 = 0;
            for i in 32 / b { r0 = vl_put(r0, i, b * 2, vl_get(x0, 0, i, b * 2) * vl_get(y0, 0, i, b * 2)); r1 = vl_put(r1, i, b * 2, vl_get(x1, 0, i, b * 2) * vl_get(y1, 0, i, b * 2)); }
            es.w_st[sp - 4] = r0; es.w_st[sp - 3] = r1;
            return sp - 2;
        },
        186 => {
            let alo = es.w_st[sp - 4]; let ahi = es.w_st[sp - 3];
            var r0: u64 = 0;
            var r1: u64 = 0;
            for i in 4 {
                let x = wsx(vl_get(alo, ahi, i * 2, 16), 16) * wsx(vl_get(lo, hi, i * 2, 16), 16) + wsx(vl_get(alo, ahi, i * 2 + 1, 16), 16) * wsx(vl_get(lo, hi, i * 2 + 1, 16), 16);
                if i < 2 { r0 = vl_put(r0, i, 32, x as! u64); } else { r1 = vl_put(r1, i - 2, 32, x as! u64); }
            }
            es.w_st[sp - 4] = r0; es.w_st[sp - 3] = r1;
            return sp - 2;
        },
        274, 275 => {
            var at = sp - 4;
            var ylo = lo;
            var yhi = hi;
            if op == 275 { at = sp - 6; ylo = es.w_st[sp - 4]; yhi = es.w_st[sp - 3]; }
            let alo = es.w_st[at]; let ahi = es.w_st[at + 1];
            var r0: u64 = 0;
            var r1: u64 = 0;
            if op == 274 {
                for i in 8 {
                    let x = wsx(vl_get(alo, ahi, i * 2, 8), 8) * wsx(vl_get(ylo, yhi, i * 2, 8), 8) + wsx(vl_get(alo, ahi, i * 2 + 1, 8), 8) * wsx(vl_get(ylo, yhi, i * 2 + 1, 8), 8);
                    if i < 4 { r0 = vl_put(r0, i, 16, x as! u64); } else { r1 = vl_put(r1, i - 4, 16, x as! u64); }
                }
            } else {
                for i in 4 {
                    var x = wsx(vl_get(lo, hi, i, 32), 32);
                    for j in 4 { x += wsx(vl_get(alo, ahi, i * 4 + j, 8), 8) * wsx(vl_get(ylo, yhi, i * 4 + j, 8), 8); }
                    if i < 2 { r0 = vl_put(r0, i, 32, x as! u64); } else { r1 = vl_put(r1, i - 2, 32, x as! u64); }
                }
            }
            es.w_st[at] = r0; es.w_st[at + 1] = r1;
            return at + 2;
        },
        248..252, 257, 258 => {
            var r0: u64 = 0;
            var r1: u64 = 0;
            for i in 4 {
                let x = vl_get(lo, hi, i, 32);
                var y: u64 = 0;
                if op == 248 || op == 257 { y = w_sat(wf32(x), false, true); }
                else if op == 249 || op == 258 { y = w_sat(wf32(x), false, false); }
                else if op == 250 { y = wb32(ws32(x) as f64); }
                else { y = wb32(x as f64); }
                if i < 2 { r0 = vl_put(r0, i, 32, y); } else { r1 = vl_put(r1, i - 2, 32, y); }
            }
            es.w_st[sp - 2] = r0; es.w_st[sp - 1] = r1;
            return sp;
        },
        252, 253, 259, 260 => {
            let signed = op == 252 || op == 259;
            es.w_st[sp - 2] = w_sat(f64_from(lo), false, signed) | (w_sat(f64_from(hi), false, signed) << 32);
            es.w_st[sp - 1] = 0;
            return sp;
        },
        254, 255 => {
            var x = w32(lo) as f64;
            var y = (lo >> 32) as f64;
            if op == 254 { x = ws32(lo) as f64; y = ws32(lo >> 32) as f64; }
            es.w_st[sp - 2] = f64_bits(x); es.w_st[sp - 1] = f64_bits(y);
            return sp;
        },
        261..265 => {
            var b: i64 = 32;
            if op >= 263 { b = 64; }
            var sign = 1.0;
            if op == 262 || op == 264 { sign = -1.0; }
            let half = 64 / b;
            for w in 2 {
                let x = es.w_st[sp - 6 + w]; let y = es.w_st[sp - 4 + w]; let z = es.w_st[sp - 2 + w];
                var r: u64 = 0;
                for i in half { r = vl_put(r, i, b, vl_madd(b, sign, vl_get(x, 0, i, b), vl_get(y, 0, i, b), vl_get(z, 0, i, b))); }
                es.w_st[sp - 6 + w] = r;
            }
            return sp - 4;
        },
        _ => {},
    }
    return sp;
}
fn vl_size(op: i64) -> i64 { if op < 128 { return 8; } if op < 160 { return 16; } if op < 192 { return 32; } return 64; }
fn vl_ext(x: u64, bits: i64, signed: bool) -> u64 { if signed { return wsx(x, bits) as! u64; } return x; }
fn vl_widen(x: u64, bits: i64, signed: bool) -> u64, u64 {
    var r0: u64 = 0;
    var r1: u64 = 0;
    let n = 32 / bits;
    for i in n {
        r0 = vl_put(r0, i, bits * 2, vl_ext(vl_get(x, 0, i, bits), bits, signed));
        r1 = vl_put(r1, i, bits * 2, vl_ext(vl_get(x, 0, i + n, bits), bits, signed));
    }
    return r0, r1;
}
// Vector loads and stores: the stack's new height, -1 out of bounds.
fn w_simd_mem(es: Es&, op: i64, sp0: i64, pc: i64, mem: i64) -> i64 {
    var sp = sp0;
    let off = es.w_code[pc + 2];
    if op == 11 {
        let at = w_ea(es, mem, es.w_st[sp - 3], off, 16);
        if at < 0 { return -1; }
        let lo = es.w_st[sp - 2]; let hi = es.w_st[sp - 1];
        w_sv(es, at, 8, lo); w_sv(es, at + 8, 8, hi);
        return sp - 3;
    }
    if op >= 84 && op <= 91 {
        let size = (1 as i64) << ((op - 84) & 3);
        let lane = es.w_code[pc + 3];
        let at = w_ea(es, mem, es.w_st[sp - 3], off, size);
        if at < 0 { return -1; }
        let lo = es.w_st[sp - 2]; let hi = es.w_st[sp - 1];
        if op >= 88 { w_sv(es, at, size, vl_get(lo, hi, lane, size * 8)); return sp - 3; }
        let v = w_ld(es, at, size);
        es.w_st[sp - 3] = lo; es.w_st[sp - 2] = hi;
        var k = lane;
        var to = sp - 3;
        if lane >= 8 / size { k = lane - 8 / size; to = sp - 2; }
        if size == 8 { es.w_st[to] = v; }
        else {
            let mask = (((1 as u64) << ((size * 8) as! u64)) - 1) << ((k * size * 8) as! u64);
            es.w_st[to] = (es.w_st[to] & ~mask) | (v << ((k * size * 8) as! u64));
        }
        return sp - 1;
    }
    var n: i64 = 8;
    if op == 0 { n = 16; }
    if op == 7 { n = 1; }
    if op == 8 { n = 2; }
    if op == 9 || op == 92 { n = 4; }
    let at = w_ea(es, mem, es.w_st[sp - 1], off, n);
    if at < 0 { return -1; }
    var lo: u64 = 0;
    var hi: u64 = 0;
    if op == 0 { lo = w_ld(es, at, 8); hi = w_ld(es, at + 8, 8); }
    else {
        lo = w_ld(es, at, n);
        match op {
            1, 2 => { let a, b = vl_widen(lo, 8, op == 1); lo = a; hi = b; },
            3, 4 => { let a, b = vl_widen(lo, 16, op == 3); lo = a; hi = b; },
            5, 6 => { let a, b = vl_widen(lo, 32, op == 5); lo = a; hi = b; },
            7 => { lo = lo * 72340172838076673; hi = lo; },
            8 => { lo = lo * 281479271743489; hi = lo; },
            9 => { lo = lo * 4294967297; hi = lo; },
            10 => { hi = lo; },
            _ => {},
        }
    }
    es.w_st[sp - 1] = lo; es.w_st[sp] = hi;
    return sp + 1;
}

// ------------------------------------------------------- bulk, structs, arrays
// Operations from 256 to 543 that may fail: the stack's new height, or minus a trap.
fn w_bulk(es: Es&, op: i64, sp0: i64, pc: i64, ins: WInst) -> i64 {
    var sp = sp0;
    let i1 = es.w_code[pc + 1];
    match op {
        264 => {
            let d = ins.datas + i1 * 2;
            let m = es.w_links[ins.mems + es.w_code[pc + 2]];
            let n = es.w_st[sp - 1]; let s = es.w_st[sp - 2]; let to = es.w_st[sp - 3];
            if w_over(s, n, es.w_links[d + 1]) || w_over(to, n, es.w_mems[m].len) { return -WT_MEMORY; }
            let from = es.w_links[d] + (s as! i64);
            let at = es.w_mems[m].start + (to as! i64);
            for i in n as! i64 { es.bytes[at + i] = es.w_src[from + i]; }
            return sp - 3;
        },
        265 => { es.w_links[ins.datas + i1 * 2 + 1] = 0; return sp; },
        266 => {
            let d = es.w_links[ins.mems + i1];
            let f = es.w_links[ins.mems + es.w_code[pc + 2]];
            let n = es.w_st[sp - 1]; let s = es.w_st[sp - 2]; let to = es.w_st[sp - 3];
            if w_over(s, n, es.w_mems[f].len) || w_over(to, n, es.w_mems[d].len) { return -WT_MEMORY; }
            buffer_copy(es, es.w_mems[f].start + (s as! i64), es.w_mems[d].start + (to as! i64), n as! i64);
            return sp - 3;
        },
        267 => {
            let m = es.w_links[ins.mems + i1];
            let n = es.w_st[sp - 1]; let v = es.w_st[sp - 2]; let to = es.w_st[sp - 3];
            if w_over(to, n, es.w_mems[m].len) { return -WT_MEMORY; }
            let at = es.w_mems[m].start + (to as! i64);
            let b = (v & 255) as! u8;
            for i in n as! i64 { es.bytes[at + i] = b; }
            return sp - 3;
        },
        268 => {
            let e = ins.elems + i1 * 2;
            let t = es.w_links[ins.tabs + es.w_code[pc + 2]];
            let n = es.w_st[sp - 1]; let s = es.w_st[sp - 2]; let to = es.w_st[sp - 3];
            if w_over(s, n, es.w_links[e + 1]) || w_over(to, n, es.w_tabs[t].len) { return -WT_TABLE; }
            let from = es.w_links[e] + (s as! i64);
            let at = es.w_tabs[t].start + (to as! i64);
            for i in n as! i64 { es.w_te[at + i] = es.w_od[from + i]; }
            return sp - 3;
        },
        269 => { es.w_links[ins.elems + i1 * 2 + 1] = 0; return sp; },
        270 => {
            let d = es.w_tabs[es.w_links[ins.tabs + i1]];
            let f = es.w_tabs[es.w_links[ins.tabs + es.w_code[pc + 2]]];
            let n = es.w_st[sp - 1]; let s = es.w_st[sp - 2]; let to = es.w_st[sp - 3];
            if w_over(s, n, f.len) || w_over(to, n, d.len) { return -WT_TABLE; }
            let a = f.start + (s as! i64);
            let b = d.start + (to as! i64);
            let c = n as! i64;
            if a < b { for i in c { es.w_te[b + c - 1 - i] = es.w_te[a + c - 1 - i]; } }
            else { for i in c { es.w_te[b + i] = es.w_te[a + i]; } }
            return sp - 3;
        },
        271 => {
            let t = es.w_links[ins.tabs + i1];
            let was = w_table_grow(es, t, es.w_st[sp - 1], es.w_st[sp - 2]);
            var r = was as! u64;
            if !es.w_tabs[t].big { r = w32(r); }
            es.w_st[sp - 2] = r;
            return sp - 1;
        },
        272 => { es.w_st[sp] = es.w_tabs[es.w_links[ins.tabs + i1]].len as! u64; return sp + 1; },
        273 => {
            let t = es.w_tabs[es.w_links[ins.tabs + i1]];
            let n = es.w_st[sp - 1]; let v = es.w_st[sp - 2]; let to = es.w_st[sp - 3];
            if w_over(to, n, t.len) { return -WT_TABLE; }
            for i in n as! i64 { es.w_te[t.start + (to as! i64) + i] = v; }
            return sp - 3;
        },
        512, 513 => {
            let n = es.w_code[pc + 2];
            let o = w_obj_new(es, i1, n, n);
            let at = es.w_objs[o].start;
            if op == 512 { sp -= n; for i in n { es.w_od[at + i] = es.w_st[sp + i]; } }
            es.w_st[sp] = WR_OBJ | (o as! u64);
            return sp + 1;
        },
        514 => {
            let r = es.w_st[sp - 1];
            if r == 0 { return -WT_NULL; }
            let at = es.w_objs[wr_at(r)].start + i1;
            return w_take(es, sp - 1, at, es.w_code[pc + 2]);
        },
        517 => {
            let wide = es.w_code[pc + 2] == 5;
            var k: i64 = 1;
            if wide { k = 2; }
            let r = es.w_st[sp - 1 - k];
            if r == 0 { return -WT_NULL; }
            let at = es.w_objs[wr_at(r)].start + i1;
            es.w_od[at] = es.w_st[sp - k];
            if wide { es.w_od[at + 1] = es.w_st[sp - 1]; }
            return sp - 1 - k;
        },
        518, 519 => {
            let k = es.w_code[pc + 2];
            let n = es.w_st[sp - 1] as! i64;
            if n > 50000000 { return -WT_LARGE; }
            let o = w_obj_new(es, i1, n, n * k);
            let at = es.w_objs[o].start;
            sp -= 1;
            if op == 518 { sp -= k; for i in n * k { es.w_od[at + i] = es.w_st[sp + i % k]; } }
            es.w_st[sp] = WR_OBJ | (o as! u64);
            return sp + 1;
        },
        520 => {
            let k = es.w_code[pc + 2];
            let n = es.w_code[pc + 3];
            let o = w_obj_new(es, i1, n, n * k);
            let at = es.w_objs[o].start;
            sp -= n * k;
            for i in n * k { es.w_od[at + i] = es.w_st[sp + i]; }
            es.w_st[sp] = WR_OBJ | (o as! u64);
            return sp + 1;
        },
        521 => {
            let d = ins.datas + es.w_code[pc + 2] * 2;
            let k = es.w_code[pc + 3];
            let n = es.w_st[sp - 1]; let s = es.w_st[sp - 2];
            if w_over(s, n * (k as! u64), es.w_links[d + 1]) { return -WT_MEMORY; }
            let c = n as! i64;
            let o = w_obj_new(es, i1, c, c * max(1, k / 8));
            w_fill_bytes(es, es.w_objs[o].start, es.w_links[d] + (s as! i64), c, k);
            es.w_st[sp - 2] = WR_OBJ | (o as! u64);
            return sp - 1;
        },
        522 => {
            let e = ins.elems + es.w_code[pc + 2] * 2;
            let n = es.w_st[sp - 1]; let s = es.w_st[sp - 2];
            if w_over(s, n, es.w_links[e + 1]) { return -WT_TABLE; }
            let c = n as! i64;
            let o = w_obj_new(es, i1, c, c);
            let from = es.w_links[e] + (s as! i64);
            let at = es.w_objs[o].start;
            for i in c { es.w_od[at + i] = es.w_od[from + i]; }
            es.w_st[sp - 2] = WR_OBJ | (o as! u64);
            return sp - 1;
        },
        523 => {
            let r = es.w_st[sp - 2];
            if r == 0 { return -WT_NULL; }
            let o = es.w_objs[wr_at(r)];
            let i = es.w_st[sp - 1] as! i64;
            if i >= o.n { return -WT_ARRAY; }
            var k: i64 = 1;
            if i1 == 5 { k = 2; }
            return w_take(es, sp - 2, o.start + i * k, i1);
        },
        526 => {
            var k: i64 = 1;
            if i1 == 5 { k = 2; }
            let r = es.w_st[sp - k - 2];
            if r == 0 { return -WT_NULL; }
            let o = es.w_objs[wr_at(r)];
            let i = es.w_st[sp - k - 1] as! i64;
            if i >= o.n { return -WT_ARRAY; }
            for j in k { es.w_od[o.start + i * k + j] = es.w_st[sp - k + j]; }
            return sp - k - 2;
        },
        527 => {
            let r = es.w_st[sp - 1];
            if r == 0 { return -WT_NULL; }
            es.w_st[sp - 1] = es.w_objs[wr_at(r)].n as! u64;
            return sp;
        },
        528 => {
            var k: i64 = 1;
            if i1 == 5 { k = 2; }
            let r = es.w_st[sp - k - 3];
            if r == 0 { return -WT_NULL; }
            let o = es.w_objs[wr_at(r)];
            let n = es.w_st[sp - 1];
            let i = es.w_st[sp - k - 2];
            if w_over(i, n, o.n) { return -WT_ARRAY; }
            for j in (n as! i64) * k { es.w_od[o.start + (i as! i64) * k + j] = es.w_st[sp - 1 - k + j % k]; }
            return sp - k - 3;
        },
        529 => {
            let n = es.w_st[sp - 1]; let s = es.w_st[sp - 2]; let rs = es.w_st[sp - 3]; let d = es.w_st[sp - 4]; let rd = es.w_st[sp - 5];
            if rs == 0 || rd == 0 { return -WT_NULL; }
            let os = es.w_objs[wr_at(rs)];
            let od = es.w_objs[wr_at(rd)];
            if w_over(s, n, os.n) || w_over(d, n, od.n) { return -WT_ARRAY; }
            let a = os.start + (s as! i64) * i1;
            let b = od.start + (d as! i64) * i1;
            let c = (n as! i64) * i1;
            if a < b { for i in c { es.w_od[b + c - 1 - i] = es.w_od[a + c - 1 - i]; } }
            else { for i in c { es.w_od[b + i] = es.w_od[a + i]; } }
            return sp - 5;
        },
        530, 531 => {
            let n = es.w_st[sp - 1]; let s = es.w_st[sp - 2]; let d = es.w_st[sp - 3]; let r = es.w_st[sp - 4];
            if r == 0 { return -WT_NULL; }
            let o = es.w_objs[wr_at(r)];
            if w_over(d, n, o.n) { return -WT_ARRAY; }
            if op == 530 {
                let k = es.w_code[pc + 2];
                let x = ins.datas + i1 * 2;
                if w_over(s, n * (k as! u64), es.w_links[x + 1]) { return -WT_MEMORY; }
                w_fill_bytes(es, o.start + (d as! i64) * max(1, k / 8 * (k / 16)), es.w_links[x] + (s as! i64), n as! i64, k);
            } else {
                let x = ins.elems + i1 * 2;
                if w_over(s, n, es.w_links[x + 1]) { return -WT_TABLE; }
                let from = es.w_links[x] + (s as! i64);
                for i in n as! i64 { es.w_od[o.start + (d as! i64) + i] = es.w_od[from + i]; }
            }
            return sp - 4;
        },
        532 => { es.w_st[sp - 1] = w_bit(w_is(es, es.w_st[sp - 1], i1, es.w_code[pc + 2] == 1)); return sp; },
        534 => { if !w_is(es, es.w_st[sp - 1], i1, es.w_code[pc + 2] == 1) { return -WT_CAST; } return sp; },
        538 => {
            // a number of scripts that can be an i31 is one
            let r = es.w_st[sp - 1];
            if wr_kind(r) == 4 {
                let v = es.w_hosts[wr_at(r)];
                if v.k == VK_NUM && v.n == floor(v.n) && v.n >= -1073741824.0 && v.n < 1073741824.0 && !(v.n == 0.0 && f64_bits(v.n) != 0) { es.w_st[sp - 1] = WR_I31 | (((v.n as! i64) as! u64) & 2147483647); }
            }
            return sp;
        },
        539 => { return sp; },
        540 => { es.w_st[sp - 1] = WR_I31 | (es.w_st[sp - 1] & 2147483647); return sp; },
        541, 542 => {
            let r = es.w_st[sp - 1];
            if r == 0 { return -WT_NULL; }
            if op == 541 { es.w_st[sp - 1] = w32(wsx(r, 31) as! u64); } else { es.w_st[sp - 1] = r & 2147483647; }
            return sp;
        },
        _ => {},
    }
    return sp;
}
// Put an element of w_od at a place of the stack.
fn w_take(es: Es&, sp: i64, at: i64, mode: i64) -> i64 {
    let x = es.w_od[at];
    match mode {
        0 => { es.w_st[sp] = x; },
        1 => { es.w_st[sp] = w32(wsx(x, 8) as! u64); },
        2 => { es.w_st[sp] = x & 255; },
        3 => { es.w_st[sp] = w32(wsx(x, 16) as! u64); },
        4 => { es.w_st[sp] = x & 65535; },
        _ => { es.w_st[sp] = x; es.w_st[sp + 1] = es.w_od[at + 1]; return sp + 2; },
    }
    return sp + 1;
}
fn w_fill_bytes(es: Es&, to: i64, from: i64, n: i64, size: i64) {
    var step = size;
    if size == 16 { step = 8; }
    for i in n * (size / step) {
        var v: u64 = 0;
        for j in step { v = v | ((es.w_src[from + i * step + j] as u64) << ((j * 8) as! u64)); }
        es.w_od[to + i] = v;
    }
}
// How long an operation is, for those that w_bulk does.
fn w_bulk_len(op: i64) -> i64 {
    match op {
        264, 266, 268, 270, 512, 513, 514, 517, 518, 519, 530, 531, 532, 534 => { return 3; },
        265, 267, 269, 271, 272, 273, 523, 526, 528, 529 => { return 2; },
        520, 521, 522 => { return 4; },
        _ => { return 1; },
    }
    return 1;
}

// ------------------------------------------------------------- the machine
// Run until there are no more than `floor` frames.
recursive fn w_run(es: Es&, floor: i64) -> bool {
    var pc = es.w_fr[es.w_fp - 1].pc;
    var base = es.w_fr[es.w_fp - 1].base;
    var ins = es.w_insts[es.w_fr[es.w_fp - 1].inst];
    var sp = base;
    if es.w_fr[es.w_fp - 1].code >= 0 { sp = base + es.w_codes[es.w_fr[es.w_fp - 1].code].ls; }
    loop {
        // err: a trap, or -1 when w_thrown is thrown, or -2 when es.exc is
        var err: i64 = 0;
        var fid: i64 = -1;      // a function to call
        var tail = false;
        var next: i64 = 0;
        loop {
            let op = es.w_code[pc];
            match op {
                0x01 => { pc += 1; },
                0x20 => { es.w_st[sp] = es.w_st[base + es.w_code[pc + 1]]; sp += 1; pc += 2; },
                0x41 => { es.w_st[sp] = es.w_code[pc + 1] as! u64; sp += 1; pc += 2; },
                0x21 => { sp -= 1; es.w_st[base + es.w_code[pc + 1]] = es.w_st[sp]; pc += 2; },
                0x22 => { es.w_st[base + es.w_code[pc + 1]] = es.w_st[sp - 1]; pc += 2; },
                0x6A => { sp -= 1; es.w_st[sp - 1] = w32(es.w_st[sp - 1] + es.w_st[sp]); pc += 1; },
                0x6B => { sp -= 1; es.w_st[sp - 1] = w32(es.w_st[sp - 1] - es.w_st[sp]); pc += 1; },
                0x7C => { sp -= 1; es.w_st[sp - 1] = es.w_st[sp - 1] + es.w_st[sp]; pc += 1; },
                0x71, 0x83 => { sp -= 1; es.w_st[sp - 1] = es.w_st[sp - 1] & es.w_st[sp]; pc += 1; },
                0x45 => { es.w_st[sp - 1] = w_bit(es.w_st[sp - 1] == 0); pc += 1; },
                0x50 => { es.w_st[sp - 1] = w_bit(es.w_st[sp - 1] == 0); pc += 1; },
                0x46..0x50, 0x51..0x67, 0x6C, 0x72..0x79, 0x7D, 0x7E, 0x84..0x8B, 0x92..0x99, 0xA0..0xA7 => {
                    sp -= 1;
                    es.w_st[sp - 1] = w_bin(op, es.w_st[sp - 1], es.w_st[sp]);
                    pc += 1;
                },
                0x67, 0x68, 0x69, 0x79, 0x7A, 0x7B, 0x8B..0x92, 0x99..0xA0, 0xA7, 0xAC, 0xAD, 0xB2..0xC5 => { es.w_st[sp - 1] = w_un(op, es.w_st[sp - 1]); pc += 1; },
                WO_UNLESS => { sp -= 1; if w32(es.w_st[sp]) == 0 { pc = es.w_code[pc + 1]; } else { pc += 2; } },
                WO_JUMP => { pc = es.w_code[pc + 1]; },
                0x0C => { sp = w_branch(es, pc + 1, sp, base); pc = es.w_code[pc + 1]; },
                0x0D => { sp -= 1; if w32(es.w_st[sp]) != 0 { sp = w_branch(es, pc + 1, sp, base); pc = es.w_code[pc + 1]; } else { pc += 4; } },
                0x0E => {
                    sp -= 1;
                    let i = min(es.w_st[sp], es.w_code[pc + 1] as! u64) as! i64;
                    let at = pc + 2 + i * 3;
                    sp = w_branch(es, at, sp, base);
                    pc = es.w_code[at];
                },
                0xD5 => { if es.w_st[sp - 1] == 0 { sp = w_branch(es, pc + 1, sp - 1, base); pc = es.w_code[pc + 1]; } else { pc += 4; } },
                0xD6 => { if es.w_st[sp - 1] != 0 { sp = w_branch(es, pc + 1, sp, base); pc = es.w_code[pc + 1]; } else { sp -= 1; pc += 4; } },
                536, 537 => {
                    let is = w_is(es, es.w_st[sp - 1], es.w_code[pc + 1], es.w_code[pc + 2] == 1);
                    if is == (op == 536) { sp = w_branch(es, pc + 3, sp, base); pc = es.w_code[pc + 3]; } else { pc += 6; }
                },
                0x0F => {
                    let n = es.w_code[pc + 1];
                    if sp - n != base { for i in n { es.w_st[base + i] = es.w_st[sp - n + i]; } }
                    sp = base + n;
                    es.w_fp -= 1;
                    if es.w_fp == floor { es.w_sp = sp; return true; }
                    let fr = es.w_fr[es.w_fp - 1];
                    pc = fr.pc;
                    base = fr.base;
                    ins = es.w_insts[fr.inst];
                },
                0x10 => { fid = es.w_links[ins.funcs + es.w_code[pc + 1]]; next = pc + 2; break; },
                0x12 => { fid = es.w_links[ins.funcs + es.w_code[pc + 1]]; next = pc + 2; tail = true; break; },
                0x11, 0x13 => {
                    sp -= 1;
                    let t = es.w_tabs[es.w_links[ins.tabs + es.w_code[pc + 2]]];
                    let i = es.w_st[sp];
                    if i >= (t.len as! u64) { err = WT_TABLE; break; }
                    let r = es.w_te[t.start + (i as! i64)];
                    if r == 0 { err = WT_NULL_FUNC; break; }
                    let f = wr_at(r);
                    if es.w_fns[f].ty != es.w_code[pc + 1] && !w_type_under(es, es.w_fns[f].ty, es.w_code[pc + 1]) { err = WT_SIGNATURE; break; }
                    fid = f;
                    next = pc + 3;
                    tail = op == 0x13;
                    break;
                },
                0x14, 0x15 => {
                    sp -= 1;
                    if es.w_st[sp] == 0 { err = WT_NULL; break; }
                    fid = wr_at(es.w_st[sp]);
                    next = pc + 1;
                    tail = op == 0x15;
                    break;
                },
                0x1A => { sp -= 1; pc += 1; },
                0x1B => { sp -= 2; if w32(es.w_st[sp + 1]) == 0 { es.w_st[sp - 1] = es.w_st[sp]; } pc += 1; },
                0x23 => {
                    es.w_st[sp] = es.w_globs[es.w_links[ins.globs + es.w_code[pc + 1]]].lo;
                    sp += 1;
                    pc += 2;
                },
                0x24 => {
                    sp -= 1;
                    let g = es.w_links[ins.globs + es.w_code[pc + 1]];
                    es.w_globs[g].lo = es.w_st[sp];
                    pc += 2;
                },
                0x28, 0x2A => {
                    let at = w_ea(es, es.w_links[ins.mems + es.w_code[pc + 1]], es.w_st[sp - 1], es.w_code[pc + 2], 4);
                    if at < 0 { err = WT_MEMORY; break; }
                    es.w_st[sp - 1] = w_ld(es, at, 4);
                    pc += 3;
                },
                0x29, 0x2B => {
                    let at = w_ea(es, es.w_links[ins.mems + es.w_code[pc + 1]], es.w_st[sp - 1], es.w_code[pc + 2], 8);
                    if at < 0 { err = WT_MEMORY; break; }
                    es.w_st[sp - 1] = w_ld(es, at, 8);
                    pc += 3;
                },
                0x2C..0x36 => {
                    let n, t = w_access(op);
                    let at = w_ea(es, es.w_links[ins.mems + es.w_code[pc + 1]], es.w_st[sp - 1], es.w_code[pc + 2], n);
                    if at < 0 { err = WT_MEMORY; break; }
                    var x = w_ld(es, at, n);
                    if (op & 1) == 0 { x = wsx(x, n * 8) as! u64; if t == T_I32 { x = w32(x); } }
                    es.w_st[sp - 1] = x;
                    pc += 3;
                },
                0x36..0x3F => {
                    let n, t = w_access(op);
                    let at = w_ea(es, es.w_links[ins.mems + es.w_code[pc + 1]], es.w_st[sp - 2], es.w_code[pc + 2], n);
                    if at < 0 { err = WT_MEMORY; break; }
                    let x = es.w_st[sp - 1];
                    w_sv(es, at, n, x);
                    sp -= 2;
                    pc += 3;
                },
                0x3F => { es.w_st[sp] = (es.w_mems[es.w_links[ins.mems + es.w_code[pc + 1]]].len / 65536) as! u64; sp += 1; pc += 2; },
                0x40 => {
                    let m = es.w_links[ins.mems + es.w_code[pc + 1]];
                    let was = w_mem_grow(es, m, es.w_st[sp - 1]);
                    var r = was as! u64;
                    if !es.w_mems[m].big { r = w32(r); }
                    es.w_st[sp - 1] = r;
                    pc += 2;
                },
                0x6D, 0x6E, 0x6F, 0x70, 0x7F, 0x80, 0x81, 0x82 => {
                    sp -= 1;
                    let a = es.w_st[sp - 1];
                    let b = es.w_st[sp];
                    if b == 0 { err = WT_DIVIDE; break; }
                    var r: u64 = 0;
                    match op {
                        0x6D => { if a == 2147483648 && b == W_LOW32 { err = WT_OVERFLOW; } else { r = w32((ws32(a) / ws32(b)) as! u64); } },
                        0x6E, 0x80 => { r = a / b; },
                        0x6F => { if b == W_LOW32 { r = 0; } else { let x = ws32(a); let y = ws32(b); r = w32((x - (x / y) * y) as! u64); } },
                        0x70, 0x82 => { r = a % b; },
                        0x7F => {
                            if b == 18446744073709551615 { if a == 9223372036854775808 { err = WT_OVERFLOW; } else { r = 0 - a; } }
                            else { r = ((a as! i64) / (b as! i64)) as! u64; }
                        },
                        _ => { if b == 18446744073709551615 { r = 0; } else { let x = a as! i64; let y = b as! i64; r = (x - (x / y) * y) as! u64; } },
                    }
                    if err != 0 { break; }
                    es.w_st[sp - 1] = r;
                    pc += 1;
                },
                0xA8..0xAC, 0xAE..0xB2 => {
                    let k = op - 0xA8;
                    var x = 0.0;
                    if (k & 2) == 0 { x = wf32(es.w_st[sp - 1]); } else { x = f64_from(es.w_st[sp - 1]); }
                    var q = k;
                    if op >= 0xAE { q = op - 0xAE; if q < 2 { x = wf32(es.w_st[sp - 1]); } else { x = f64_from(es.w_st[sp - 1]); } }
                    let wide = op >= 0xAE;
                    let signed = (q & 1) == 0;
                    if !w_fits(x, wide, signed) { err = WT_CONVERT; break; }
                    es.w_st[sp - 1] = w_trunc(x, wide, signed);
                    pc += 1;
                },
                256..264 => {
                    var x = 0.0;
                    if (op & 2) == 0 { x = wf32(es.w_st[sp - 1]); } else { x = f64_from(es.w_st[sp - 1]); }
                    es.w_st[sp - 1] = w_sat(x, op >= 260, (op & 1) == 0);
                    pc += 1;
                },
                0x25 => {
                    let t = es.w_tabs[es.w_links[ins.tabs + es.w_code[pc + 1]]];
                    let i = es.w_st[sp - 1];
                    if i >= (t.len as! u64) { err = WT_TABLE; break; }
                    es.w_st[sp - 1] = es.w_te[t.start + (i as! i64)];
                    pc += 2;
                },
                0x26 => {
                    let t = es.w_tabs[es.w_links[ins.tabs + es.w_code[pc + 1]]];
                    let i = es.w_st[sp - 2];
                    if i >= (t.len as! u64) { err = WT_TABLE; break; }
                    es.w_te[t.start + (i as! i64)] = es.w_st[sp - 1];
                    sp -= 2;
                    pc += 2;
                },
                0xD1 => { es.w_st[sp - 1] = w_bit(es.w_st[sp - 1] == 0); pc += 1; },
                0xD2 => { es.w_st[sp] = WR_FUNC | (es.w_links[ins.funcs + es.w_code[pc + 1]] as! u64); sp += 1; pc += 2; },
                0xD3 => { sp -= 1; es.w_st[sp - 1] = w_bit(es.w_st[sp - 1] == es.w_st[sp]); pc += 1; },
                0xD4 => { if es.w_st[sp - 1] == 0 { err = WT_NULL; break; } pc += 1; },
                WO_LGET2 => { let x = base + es.w_code[pc + 1]; es.w_st[sp] = es.w_st[x]; es.w_st[sp + 1] = es.w_st[x + 1]; sp += 2; pc += 2; },
                WO_LSET2, WO_LTEE2 => {
                    let x = base + es.w_code[pc + 1];
                    es.w_st[x] = es.w_st[sp - 2];
                    es.w_st[x + 1] = es.w_st[sp - 1];
                    if op == WO_LSET2 { sp -= 2; }
                    pc += 2;
                },
                WO_DROP2 => { sp -= 2; pc += 1; },
                WO_SELECT2 => {
                    sp -= 3;
                    if w32(es.w_st[sp + 2]) == 0 { es.w_st[sp - 2] = es.w_st[sp]; es.w_st[sp - 1] = es.w_st[sp + 1]; }
                    pc += 1;
                },
                WO_GGET2 => {
                    let g = es.w_globs[es.w_links[ins.globs + es.w_code[pc + 1]]];
                    es.w_st[sp] = g.lo;
                    es.w_st[sp + 1] = g.hi;
                    sp += 2;
                    pc += 2;
                },
                WO_GSET2 => {
                    let g = es.w_links[ins.globs + es.w_code[pc + 1]];
                    sp -= 2;
                    es.w_globs[g].lo = es.w_st[sp];
                    es.w_globs[g].hi = es.w_st[sp + 1];
                    pc += 2;
                },
                WO_CONST2 => { es.w_st[sp] = es.w_code[pc + 1] as! u64; es.w_st[sp + 1] = es.w_code[pc + 2] as! u64; sp += 2; pc += 3; },
                0x00 => { err = WT_UNREACHABLE; break; },
                0x08 => {
                    let tag = es.w_links[ins.tags + es.w_code[pc + 1]];
                    let t = es.w_types[es.w_tags[tag]];
                    let n = w_slots(es, t.start, t.np);
                    es.w_exns.push(WExn { tag: tag, start: es.w_od.len, n: n });
                    for i in n { let x = es.w_st[sp - n + i]; es.w_od.push(x); }
                    es.w_thrown = es.w_exns.len - 1;
                    err = -1;
                    break;
                },
                0x0A => {
                    let r = es.w_st[sp - 1];
                    if r == 0 { err = WT_NULL; break; }
                    es.w_thrown = wr_at(r);
                    err = -1;
                    break;
                },
                264..544 => {
                    let h = w_bulk(es, op, sp, pc, ins);
                    if h < 0 { err = -h; break; }
                    sp = h;
                    pc += w_bulk_len(op);
                },
                1024..1400 => {
                    let k = op - 1024;
                    if k < 12 || (k >= 84 && k < 94) {
                        let h = w_simd_mem(es, k, sp, pc, es.w_links[ins.mems + es.w_code[pc + 1]]);
                        if h < 0 { err = WT_MEMORY; break; }
                        sp = h;
                        pc += 3;
                        if k >= 84 && k < 92 { pc += 1; }
                    } else {
                        let h = w_simd(es, k, sp, pc);
                        sp = h;
                        pc += 1;
                        if k >= 21 && k <= 34 { pc += 1; }
                        if k == 13 { pc += 2; }
                    }
                },
                _ => { err = WT_UNREACHABLE; break; },
            }
        }
        if fid >= 0 {
            let f = es.w_fns[fid];
            es.w_fr[es.w_fp - 1].pc = next;
            if f.code < 0 {
                es.w_sp = sp;
                if w_host(es, fid) { sp = sp - f.ps + f.rs; pc = next; }
                else {
                    // A tail call has already left the caller's handlers.
                    if tail { es.w_fp -= 1; }
                    let e = es.exc;
                    es.w_thrown = w_exn_of_js(es, e);
                    err = -1;
                }
            } else {
                if tail {
                    for i in f.ps { es.w_st[base + i] = es.w_st[sp - f.ps + i]; }
                    sp = base + f.ps;
                    es.w_fp -= 1;
                }
                if w_enter(es, fid, sp) {
                    let fr = es.w_fr[es.w_fp - 1];
                    pc = fr.pc;
                    base = fr.base;
                    sp = base + es.w_codes[fr.code].ls;
                    ins = es.w_insts[fr.inst];
                } else { if tail { es.w_fp += 1; } err = WT_STACK; }
            }
            if err == 0 { continue; }
        } else { es.w_fr[es.w_fp - 1].pc = pc + 1; }
        if err > 0 {
            es.w_fp = floor;
            w_trap(es, err);
            return false;
        }
        // an exception: the innermost clause for it, here or in what called this
        let x = es.w_exns[es.w_thrown];
        var found: i64 = -1;
        while es.w_fp > floor && found < 0 {
            let fr = es.w_fr[es.w_fp - 1];
            found = w_catcher(es, fr);
            if found < 0 { es.w_fp -= 1; }
        }
        if found < 0 {
            let xid = es.w_thrown;
            let v, ok = w_exn_js(es, xid);
            if ok { es.exc = v; }
            return false;
        }
        let fr = es.w_fr[es.w_fp - 1];
        base = fr.base;
        ins = es.w_insts[fr.inst];
        pc = es.w_code[found + 2];
        sp = base + es.w_code[found + 4];
        let kind = es.w_code[found];
        // Legacy catch saves the reference below the visible operands.
        // try_table catch_ref passes it on top of them.
        if (kind & 4) != 0 { es.w_st[sp] = WR_EXN | (es.w_thrown as! u64); sp += 1; }
        if (kind & 2) == 0 { for i in x.n { es.w_st[sp] = es.w_od[x.start + i]; sp += 1; } }
        if (kind & 1) != 0 { es.w_st[sp] = WR_EXN | (es.w_thrown as! u64); sp += 1; }
    }
    return false;
}
// The catch clause of a frame that takes what is thrown.
fn w_catcher(es: const Es&, fr: WFrame) -> i64 {
    if fr.code < 0 { return -1; }
    let c = es.w_codes[fr.code];
    let at = fr.pc - 1;
    let tag = es.w_exns[es.w_thrown].tag;
    var limit = at;
    for i in c.t0..c.t1 {
        let t = es.w_tries[i];
        if limit >= t.from && at < t.to {
            if t.n < 0 { limit = t.at; continue; } // delegate
            for k in t.n {
                let cl = t.at + k * 5;
                if (es.w_code[cl] & 2) != 0 { return cl; }
                if es.w_links[es.w_insts[fr.inst].tags + es.w_code[cl + 1]] == tag { return cl; }
            }
        }
    }
    return -1;
}
// Take what goes along to where a branch lands; the stack's new height.
fn w_branch(es: Es&, at: i64, sp: i64, base: i64) -> i64 {
    let n = es.w_code[at + 1];
    let to = base + es.w_code[at + 2];
    if to != sp - n { for i in n { es.w_st[to + i] = es.w_st[sp - n + i]; } }
    return to + n;
}

// --------------------------------------------------------------- instances
// What a module gives and needs, for scripts: see web/5-wasm.js.
fn w_inst_new(es: Es&, m: i64) -> i64 {
    let x = es.w_mods[m];
    var at = es.w_links.len;
    let i = WInst { mod: m, funcs: at, tabs: at + x.nfuncs, mems: at + x.nfuncs + x.ntabs, globs: at + x.nfuncs + x.ntabs + x.nmems, tags: at + x.nfuncs + x.ntabs + x.nmems + x.nglobs, elems: at + x.nfuncs + x.ntabs + x.nmems + x.nglobs + x.ntags, datas: at + x.nfuncs + x.ntabs + x.nmems + x.nglobs + x.ntags + x.nelems * 2 };
    es.w_links.resize(at + x.nfuncs + x.ntabs + x.nmems + x.nglobs + x.ntags + x.nelems * 2 + x.ndatas * 2, -1);
    es.w_insts.push(i);
    return es.w_insts.len - 1;
}
// Import k of an instance is the thing with the number; false when its type is another.
fn w_link(es: Es&, inst: i64, k: i64, id: i64) -> bool {
    let i = es.w_insts[inst];
    let m = es.w_mods[i.mod];
    let p = es.w_imps[m.imps + k];
    match p.kind {
        0 => {
            if !w_type_under(es, es.w_fns[id].ty, es.w_ftypes[p.idx]) { return false; }
            if i.owner < 0 { es.w_fns[id].escaped = true; }
            es.w_links[i.funcs + p.idx - m.funcs] = id;
        },
        1 => {
            let t = es.w_tabs[id];
            let w = es.w_mtabs[p.idx];
            if t.t != w.t || t.big != w.big || (t.len as! u64) < w.lo || (w.has && (!t.has || t.hi > w.hi)) { return false; }
            es.w_links[i.tabs + p.idx - m.tabs] = id;
        },
        2 => {
            let t = es.w_mems[id];
            let w = es.w_mmems[p.idx];
            if t.big != w.big || t.shared != w.shared || ((t.len / 65536) as! u64) < w.lo || (w.has && (!t.has || t.hi > w.hi)) { return false; }
            if i.owner < 0 { es.w_mems[id].pinned = true; }
            es.w_links[i.mems + p.idx - m.mems] = id;
        },
        3 => {
            let g = es.w_globs[id];
            let w = es.w_mglobs[p.idx];
            if g.mutable != w.mutable { return false; }
            if g.mutable { if g.t != w.t { return false; } } else if !w_under(es, g.t, w.t) { return false; }
            es.w_links[i.globs + p.idx - m.globs] = id;
        },
        _ => {
            if es.w_tags[id] != es.w_mtags[p.idx] { return false; }
            es.w_links[i.tags + p.idx - m.tags] = id;
        },
    }
    return true;
}
// Make what the module has of its own and start it.
recursive fn w_start(es: Es&, inst: i64) -> bool {
    let i = es.w_insts[inst];
    let m = es.w_mods[i.mod];
    let sp = es.w_sp;
    for k in m.nfuncs - m.ifuncs {
        let c = es.w_codes[m.codes + k];
        es.w_fns.push(WFn { ty: c.ty, inst: inst, code: m.codes + k, idx: m.ifuncs + k, ps: c.ps, rs: c.rs });
        es.w_links[i.funcs + m.ifuncs + k] = es.w_fns.len - 1;
    }
    for k in m.ntags - m.itags {
        es.w_tags.push(es.w_mtags[m.tags + m.itags + k]);
        es.w_links[i.tags + m.itags + k] = es.w_tags.len - 1;
    }
    for k in m.nmems - m.imems {
        let l = es.w_mmems[m.mems + m.imems + k];
        if l.lo > 32768 { throw_range(es, "WebAssembly.Instance(): Out of memory: Cannot allocate Wasm memory for new instance"); return false; }
        let id = w_mem_new(es, l);
        es.w_mems[id].instance = i.owner;
        es.w_links[i.mems + m.imems + k] = id;
    }
    for k in m.nglobs - m.iglobs {
        let g = es.w_mglobs[m.globs + m.iglobs + k];
        if !w_eval(es, inst, g.init) { es.w_sp = sp; return false; }
        es.w_sp = sp;
        var hi: u64 = 0;
        if g.t == T_V128 { hi = es.w_st[sp + 1]; }
        es.w_globs.push(WGlo { t: g.t, mutable: g.mutable, lo: es.w_st[sp], hi: hi });
        es.w_links[i.globs + m.iglobs + k] = es.w_globs.len - 1;
    }
    for k in m.ntabs - m.itabs {
        let l = es.w_mtabs[m.tabs + m.itabs + k];
        if l.lo > 10000000 { throw_range(es, "WebAssembly.Instance(): table initial size is too large"); return false; }
        var v: u64 = 0;
        if l.init >= 0 {
            if !w_eval(es, inst, l.init) { es.w_sp = sp; return false; }
            es.w_sp = sp;
            v = es.w_st[sp];
        }
        let id = w_table_new(es, l, v);
        es.w_links[i.tabs + m.itabs + k] = id;
    }
    for k in m.nelems {
        let e = es.w_melems[m.elems + k];
        for j in e.n {
            let pc = es.w_inits[e.start + j];
            if !w_eval(es, inst, pc) { es.w_sp = sp; return false; }
        }
        // the values are on the stack, one slot each
        es.w_links[i.elems + k * 2] = es.w_od.len;
        es.w_links[i.elems + k * 2 + 1] = e.n;
        for j in e.n { let x = es.w_st[sp + j]; es.w_od.push(x); }
        es.w_sp = sp;
    }
    for k in m.ndatas {
        let d = es.w_mdatas[m.datas + k];
        es.w_links[i.datas + k * 2] = d.start;
        es.w_links[i.datas + k * 2 + 1] = d.n;
    }
    for k in m.nelems {
        let e = es.w_melems[m.elems + k];
        if e.mode == 1 {
            if !w_eval(es, inst, e.at) { es.w_sp = sp; return false; }
            es.w_sp = sp;
            let at = es.w_st[sp];
            let t = es.w_tabs[es.w_links[i.tabs + e.tab]];
            if w_over(at, e.n as! u64, t.len) { w_trap(es, WT_TABLE); return false; }
            let from = es.w_links[i.elems + k * 2];
            for j in e.n { es.w_te[t.start + (at as! i64) + j] = es.w_od[from + j]; }
        }
        if e.mode != 0 { es.w_links[i.elems + k * 2 + 1] = 0; }
    }
    for k in m.ndatas {
        let d = es.w_mdatas[m.datas + k];
        if d.mode == 1 {
            if !w_eval(es, inst, d.at) { es.w_sp = sp; return false; }
            es.w_sp = sp;
            let at = es.w_st[sp];
            let mm = es.w_mems[es.w_links[i.mems + d.mem]];
            if w_over(at, d.n as! u64, mm.len) { w_trap(es, WT_MEMORY); return false; }
            for j in d.n { es.bytes[mm.start + (at as! i64) + j] = es.w_src[d.start + j]; }
            es.w_links[i.datas + k * 2 + 1] = 0;
        }
    }
    if m.start >= 0 {
        let f = es.w_links[i.funcs + m.start];
        let ok = w_call(es, f);
        es.w_sp = sp;
        if !ok { return false; }
    }
    return true;
}

// ---------------------------------------------------------- for web/5-wasm.js
fn w_list(es: Es&, o: i64, n: i64) { el_push(es, o, v_int(n)); }
recursive fn native_wasm(es: Es&, id: i64, ab: i64, argc: i64) -> Val, bool {
    let a0 = arg(es, ab, argc, 0);
    let a1 = arg(es, ab, argc, 1);
    let a2 = arg(es, ab, argc, 2);
    let a3 = arg(es, ab, argc, 3);
    match id {
        1540 => { // wasmModule(buffer, from, n): its number, or what is wrong with it
            let from = es.w_src.len;
            let at = es.objs[a0.r].a + (a1.n as! i64);
            for i in a2.n as! i64 { let b = es.bytes[at + i]; es.w_src.push(b); }
            if es.w_tags.len == 0 {
                es.v_lt.clear();
                es.v_lt.push(T_EXTERNREF);
                let t = w_make_type(es, 1);
                es.w_tags.push(t);
            }
            let m = w_module(es, from);
            if m < 0 {
                es.w_msg.append(" @+");
                format_int(es.w_msg, es.w_pos - from);
                return v_str(str_new(es, es.w_msg[..])), true;
            }
            return v_int(m), true;
        },
        1541 => { // wasmNames(module, 0 imports | 1 exports | 2 custom sections): [module, name, kind, index, ...]
            let m = es.w_mods[a0.n as! i64];
            let o = array_new(es);
            let what = a1.n as! i64;
            if what == 0 { for i in m.nimps { let x = es.w_imps[m.imps + i]; el_push(es, o, v_str(x.m)); el_push(es, o, v_str(x.n)); w_list(es, o, x.kind); w_list(es, o, x.idx); } }
            if what == 1 { for i in m.nexps { let x = es.w_exps[m.exps + i]; el_push(es, o, v_str(x.n)); w_list(es, o, x.kind); w_list(es, o, x.idx); } }
            if what == 2 { for i in m.ncustoms { let x = es.w_customs[m.customs + i]; el_push(es, o, v_str(x.n)); w_list(es, o, x.m); w_list(es, o, x.idx); } }
            return v_obj(o), true;
        },
        1542 => { // wasmBytes(from, n, prototype): bytes of a module as a buffer
            let n = a1.n as! i64;
            let b = buffer_new(es, n, a2.r);
            let at = es.objs[b].a;
            for i in n { es.bytes[at + i] = es.w_src[(a0.n as! i64) + i]; }
            return v_obj(b), true;
        },
        1543 => { // wasmInstance(module, wrapper)
            let i = w_inst_new(es, a0.n as! i64);
            let m = es.w_mods[es.w_insts[i].mod];
            // Numeric calls cannot transfer internal function references.
            // Tables, reference globals and tags still need native roots.
            if a1.k == VK_OBJ && m.ntabs + m.ntags + m.nelems == 0 {
                var isolated = true;
                for k in m.nfuncs {
                    let t = es.w_types[es.w_ftypes[m.funcs + k]];
                    for j in t.np + t.nr { if es.w_pool[t.start + j] >= 16 { isolated = false; } }
                }
                for k in m.nglobs { if es.w_mglobs[m.globs + k].t >= 16 { isolated = false; } }
                if isolated { es.w_insts[i].owner = a1.r; }
            }
            return v_int(i), true;
        },
        1544 => { return v_bool(w_link(es, a0.n as! i64, a1.n as! i64, a2.n as! i64)), true; }, // wasmLink(instance, import, thing)
        1545 => { // wasmStart(instance)
            let ok = w_start(es, a0.n as! i64);
            return v_undef(), ok;
        },
        1546 => { // wasmThing(instance, kind, index): the number of what it has
            let i = es.w_insts[a0.n as! i64];
            var at = i.funcs;
            match a1.n as! i64 {
                1 => { at = i.tabs; },
                2 => { at = i.mems; },
                3 => { at = i.globs; },
                4 => { at = i.tags; },
                _ => {},
            }
            return v_int(es.w_links[at + (a2.n as! i64)]), true;
        },
        1547 => { // wasmFunc(function, type): a function of scripts as one of the machine's
            let ty = a1.n as! i64;
            let ps, rs = w_type_slots(es, ty);
            es.w_fns.push(WFn { ty: ty, host: a0, ps: ps, rs: rs });
            return v_int(es.w_fns.len - 1), true;
        },
        1548 => { // wasmFuncOf(value): the number of an exported function, or -1
            if a0.k == VK_OBJ { let hit = es.w_fn_of.get(a0.r); if hit { return v_int(hit), true; } }
            return v_int(-1), true;
        },
        1549 => { return w_fn_js(es, a0.n as! i64); }, // wasmFuncObject(function)
        1550 => { return w_call_js(es, a0.n as! i64, a1.r); }, // wasmCall(function, arguments)
        1551 => { // wasmGlobal(type, mutable, value)
            let t = a0.n as! i64;
            var x: u64 = 0;
            if t != T_V128 {
                let v, ok = w_from_js(es, t, a2);
                if !ok { return v_undef(), false; }
                x = v;
            }
            es.w_globs.push(WGlo { t: t, mutable: truthy(es, a1), lo: x });
            return v_int(es.w_globs.len - 1), true;
        },
        1552 => { let g = es.w_globs[a0.n as! i64]; return w_to_js(es, g.t, g.lo); }, // wasmGlobalGet(global)
        1553 => { // wasmGlobalSet(global, value)
            let g = a0.n as! i64;
            let t = es.w_globs[g].t;
            if t == T_V128 { throw_type(es, "WebAssembly.Global.value: can't set the value of a v128"); return v_undef(), false; }
            let x, ok = w_from_js(es, t, a1);
            if !ok { return v_undef(), false; }
            es.w_globs[g].lo = x;
            return v_undef(), true;
        },
        1554 => { // wasmTable(type, least, most or -1, big, value)
            let t = a0.n as! i64;
            let v, ok = w_from_js(es, t, arg(es, ab, argc, 4));
            if !ok { return v_undef(), false; }
            let tid = w_table_new(es, WLim { t: t, lo: a1.n as! u64, hi: max(0.0, a2.n) as! u64, has: a2.n >= 0.0, big: truthy(es, a3) }, v);
            return v_int(tid), true;
        },
        1555 => { // wasmTableDo(table, 0 get | 1 set | 2 grow, index, value)
            let t = a0.n as! i64;
            let i = a2.n as! i64;
            if a1.n == 0.0 { return w_to_js(es, es.w_tabs[t].t, es.w_te[es.w_tabs[t].start + i]); }
            let x, ok = w_from_js(es, es.w_tabs[t].t, a3);
            if !ok { return v_undef(), false; }
            if a1.n == 1.0 { let s = es.w_tabs[t].start; es.w_te[s + i] = x; return v_undef(), true; }
            let was = w_table_grow(es, t, i as! u64, x);
            return v_int(was), true;
        },
        1556 => { // wasmInfo(kind, thing, what)
            let k = a1.n as! i64;
            let w = a2.n as! i64;
            match a0.n as! i64 {
                1 => {
                    let t = es.w_tabs[k];
                    if w == 0 { return v_int(t.len), true; }
                    if w == 1 { if t.has { return v_num(t.hi as f64), true; } return v_int(-1), true; }
                    if w == 2 { return v_bool(t.big), true; }
                    return v_int(t.t), true;
                },
                2 => {
                    let m = es.w_mems[k];
                    if w == 4 && m.owner >= 0 { return v_obj(m.owner), true; }
                    if w == 4 {
                        if a3.k == VK_OBJ {
                            es.w_mems[k].owner = a3.r;
                            if m.instance < 0 { es.w_mems[k].pinned = true; }
                            return a3, true;
                        }
                        return v_undef(), true;
                    }
                    if w == 0 { return v_int(m.len), true; }
                    if w == 1 { if m.has { return v_num(m.hi as f64), true; } return v_int(-1), true; }
                    if w == 2 { return v_bool(m.big), true; }
                    return v_bool(m.shared), true;
                },
                3 => {
                    if w == 0 { return v_bool(es.w_globs[k].mutable), true; }
                    return v_int(es.w_globs[k].t), true;
                },
                5 => { // the type of an import of a function or tag, or of a global
                    if w == 0 { return v_int(es.w_ftypes[k]), true; }
                    if w == 1 { return v_int(es.w_mglobs[k].t), true; }
                    return v_bool(es.w_mglobs[k].mutable), true;
                },
                6 => { if w == 0 { return v_int(es.w_mods[k].src), true; } return v_int(es.w_mods[k].len), true; },
                _ => { return v_undef(), true; },
            }
            return v_undef(), true;
        },
        1557 => { // wasmMemory(least, most or -1, big, shared)
            let m = w_mem_new(es, WLim { lo: a0.n as! u64, hi: max(0.0, a1.n) as! u64, has: a1.n >= 0.0, big: truthy(es, a2), shared: truthy(es, a3) });
            let owner = arg(es, ab, argc, 4);
            if owner.k == VK_OBJ && m >= 0 { es.w_mems[m].owner = owner.r; }
            return v_int(m), true;
        },
        1558 => { // wasmBuffer(memory, prototype, resizable: the most bytes or -1, undefined for what there is): a buffer of it
            let m = a0.n as! i64;
            let x = es.w_mems[m];
            if x.buf >= 0 {
                if a2.k == VK_UNDEF { return v_obj(x.buf), true; }
                if (es.objs[x.buf].c >= 0) == (a2.n >= 0.0) { return v_obj(x.buf), true; }
                if !x.shared { es.objs[x.buf].d = BF_DETACHED; es.objs[x.buf].b = 0; }
            }
            let o = obj_new(es, a1.r, OC_BUFFER);
            es.objs[o].a = x.start;
            es.objs[o].b = x.len;
            es.objs[o].c = -1;
            if a2.k != VK_UNDEF { es.objs[o].c = a2.n as! i64; }
            es.objs[o].d = BF_KEEP;
            if x.shared {
                es.objs[o].d = BF_KEEP | BF_SHARED;
                es.w_shared_views.push(WSharedView { memory: m, buffer: o });
            }
            es.w_mems[m].buf = o;
            return v_obj(o), true;
        },
        1559 => { let was = w_mem_grow(es, a0.n as! i64, a1.n as! u64); return v_int(was), true; }, // wasmMemoryGrow(memory, pages)
        1560 => { // wasmTag(types)
            es.v_lt.clear();
            for i in es.objs[a0.r].el_len { let t = el_get(es, a0.r, i); es.v_lt.push(t.n as! i64); }
            let t = w_make_type(es, es.v_lt.len);
            if es.w_tags.len == 0 { es.w_tags.push(t); }
            es.w_tags.push(t);
            return v_int(es.w_tags.len - 1), true;
        },
        1561 => { // wasmException(tag, values, object)
            let tag = a0.n as! i64;
            let t = es.w_types[es.w_tags[tag]];
            let n = es.objs[a1.r].el_len;
            if n != t.np { throw_type(es, "WebAssembly.Exception: number of exception values does not match signature length"); return v_undef(), false; }
            let mark = es.w_sp;
            if es.w_st.len < mark + n * 2 + 16 { es.w_st.resize(mark + n * 2 + 4096, 0); }
            var at = mark;
            for i in n {
                let p = es.w_pool[t.start + i];
                let x, ok = w_from_js(es, p, el_get(es, a1.r, i));
                if !ok { es.w_sp = mark; return v_undef(), false; }
                es.w_st[at] = x;
                at += w_wide(p);
                es.w_sp = at;
            }
            es.w_sp = mark;
            es.w_exns.push(WExn { tag: tag, start: es.w_od.len, n: at - mark, js: a2, has: true });
            for i in at - mark { let x = es.w_st[mark + i]; es.w_od.push(x); }
            es.w_exn_of.insert(a2.r, es.w_exns.len - 1);
            return v_int(es.w_exns.len - 1), true;
        },
        1562 => { // wasmExceptionOf(value): its number, or -1
            if a0.k == VK_OBJ { let hit = es.w_exn_of.get(a0.r); if hit { return v_int(hit), true; } }
            return v_int(-1), true;
        },
        1563 => { // wasmExceptionGet(exception, -1 its tag | which value)
            let x = es.w_exns[a0.n as! i64];
            let k = a1.n as! i64;
            if k < 0 { return v_int(x.tag), true; }
            let t = es.w_types[es.w_tags[x.tag]];
            if k >= t.np { throw_range(es, "WebAssembly.Exception.getArg(): Index must be convertible to a valid number"); return v_undef(), false; }
            let at = x.start + w_slots(es, t.start, k);
            return w_to_js(es, es.w_pool[t.start + k], es.w_od[at]);
        },
        1564 => { // wasmHooks(trap, function, exception, list): functions to make what scripts see
            es.w_hooks.clear();
            es.w_hooks.push(a0);
            es.w_hooks.push(a1);
            es.w_hooks.push(a2);
            es.w_hooks.push(a3);
            return v_undef(), true;
        },
        _ => {},
    }
    return v_undef(), true;
}
// Call a function for scripts with a list of arguments.
recursive fn w_call_js(es: Es&, fid: i64, args: i64) -> Val, bool {
    let f = es.w_fns[fid];
    let t = es.w_types[f.ty];
    let mark = es.w_sp;
    let need = mark + f.ps + f.rs + 16;
    if es.w_st.len < need { es.w_st.resize(need + 4096, 0); }
    for i in t.np + t.nr { if es.w_pool[t.start + i] == T_V128 { throw_type(es, "type incompatibility when transforming from/to JS"); return v_undef(), false; } }
    for i in t.np {
        var v = v_undef();
        if i < es.objs[args].el_len { v = el_get(es, args, i); }
        if v.k == VK_HOLE { v = v_undef(); }
        let x, ok = w_from_js(es, es.w_pool[t.start + i], v);
        if !ok { es.w_sp = mark; return v_undef(), false; }
        es.w_st[mark + i] = x;
        es.w_sp = mark + i + 1;
    }
    let ok = w_call(es, fid);
    es.w_sp = mark;
    if !ok { return v_undef(), false; }
    if t.nr == 0 { return v_undef(), true; }
    if t.nr == 1 { return w_to_js(es, es.w_pool[t.start + t.np], es.w_st[mark]); }
    let o = array_new(es);
    es.w_sp = mark + t.nr;
    for i in t.nr {
        let v, ok2 = w_to_js(es, es.w_pool[t.start + t.np + i], es.w_st[mark + i]);
        if !ok2 { es.w_sp = mark; return v_undef(), false; }
        el_push(es, o, v);
    }
    es.w_sp = mark;
    return v_obj(o), true;
}
