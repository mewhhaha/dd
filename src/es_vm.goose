// Interpreter: conversions, property access, calls and the bytecode loop.
import es_tier;

// ---------------------------------------------------------------------------
// Errors

fn make_error(es: Es&, proto: i64, msg: const u8[:]) -> Val {
    let o = obj_new(es, proto, OC_ERROR);
    let m = str_new(es, msg);
    put_prop(es, o, A_MESSAGE, v_str(m), PF_HIDDEN);
    put_prop(es, o, A_STACK, v_str(error_stack_text(es, proto, m)), PF_HIDDEN);
    return v_obj(o);
}
fn error_stack_text(es: Es&, proto: i64, m: i64) -> i64 {
    let st = es.units.len;
    if proto == P_TYPE_ERROR { push_ascii(es.units, "TypeError"); }
    else if proto == P_RANGE_ERROR { push_ascii(es.units, "RangeError"); }
    else if proto == P_SYNTAX_ERROR { push_ascii(es.units, "SyntaxError"); }
    else if proto == P_REFERENCE_ERROR { push_ascii(es.units, "ReferenceError"); }
    else if proto == P_URI_ERROR { push_ascii(es.units, "URIError"); }
    else { push_ascii(es.units, "Error"); }
    let ms = es.strs[m];
    if ms.len > 0 {
        push_ascii(es.units, ": ");
        for i in ms.len { es.units.push(es.units[ms.start + i]); }
    }
    es.ubuf.clear();
    push_stack(es, es.ubuf, es.fp - 1);
    es.units.append(es.ubuf[..]);
    return str_from_tail(es, st);
}
// "\n    at f (<anonymous>)" for the functions running, innermost first. The
// platform's own functions are left out.
recursive fn push_int(out: u16[>..]&, n: i64) {
    if n >= 10 { push_int(out, n / 10); }
    out.push((48 + n % 10) as! u16);
}
// Where in es.src the code at pc, or right before it, is from; or -1.
fn code_pos(es: const Es&, t: i64, pc: i64) -> i64 {
    var lo: i64 = 0;
    var hi = es.mark_pc.len;
    while lo < hi { let m = (lo + hi) / 2; if es.mark_pc[m] < pc { lo = m + 1; } else { hi = m; } }
    if lo == 0 || es.mark_pc[lo - 1] < es.tmpls[t].code_start { return -1; }
    return es.mark_pos[lo - 1];
}
// The script that a place in es.src is in (or -1), and the line and column there.
fn source_place(es: Es&, pos: i64) -> i64, i64, i64 {
    if pos < 0 { return -1, 0, 0; }
    var lo: i64 = 0;
    var hi = es.srcs.len;
    while lo < hi { let m = (lo + hi) / 2; if es.srcs[m].start <= pos { lo = m + 1; } else { hi = m; } }
    let k = lo - 1;
    if k < 0 || pos > es.srcs[k].end { return -1, 0, 0; }
    if es.srcs[k].l0 < 0 {
        let l0 = es.src_nl.len;
        es.srcs[k].l0 = l0;
        for i in es.srcs[k].start..es.srcs[k].end { if es.src[i] == 10 { es.src_nl.push(i); } }
        es.srcs[k].ln = es.src_nl.len - l0;
    }
    let s = es.srcs[k];
    var a: i64 = 0;
    var z = s.ln;
    while a < z { let m = (a + z) / 2; if es.src_nl[s.l0 + m] < pos { a = m + 1; } else { z = m; } }
    var from = s.start;
    if a > 0 { from = es.src_nl[s.l0 + a - 1] + 1; }
    var col = pos - from;
    if col < 4096 { col = 0; for i in from..pos { let b = es.src[i] as i64; if (b & 0xC0) != 0x80 { col += 1; if b >= 0xF0 { col += 1; } } } }
    return k, s.line + a, col + 1;
}
// "url:line:column" of a place in es.src.
fn push_place(es: Es&, out: u16[>..]&, pos: i64) {
    let k, line, col = source_place(es, pos);
    var url: i64 = -1;
    if k >= 0 { url = es.srcs[k].url; }
    if url >= 0 { let s = es.strs[url]; for i in s.len { out.push(es.units[s.start + i]); } } else { push_ascii(out, "<anonymous>"); }
    if k < 0 { return; }
    out.push(58 as u16); push_int(out, line); out.push(58 as u16); push_int(out, col);
}
fn push_stack(es: Es&, out: u16[>..]&, from: i64) {
    var fi = from;
    var n: i64 = 0;
    while fi >= 0 && n < 10 {
        let t = es.frames[fi].tmpl;
        let fr_new = es.frames[fi].construct;
        let pos = code_pos(es, t, es.frames[fi].pc);
        fi -= 1;
        if is_prelude(es, t) { continue; }
        n += 1;
        push_ascii(out, "\n    at ");
        let nm = es.tmpls[t].name;
        if nm >= 0 && es.strs[nm].len > 0 {
            if fr_new { push_ascii(out, "new "); }
            let s = es.strs[nm];
            for i in s.len { out.push(es.units[s.start + i]); }
            push_ascii(out, " ("); push_place(es, out, pos); push_ascii(out, ")");
        } else { push_place(es, out, pos); }
    }
    if n == 0 { push_ascii(out, "\n    at <anonymous>"); }
}
fn throw_val(es: Es&, v: Val) -> bool { es.exc = v; return false; }
fn throw_type(es: Es&, msg: const u8[:]) -> bool { es.exc = make_error(es, P_TYPE_ERROR, msg); return false; }
fn throw_range(es: Es&, msg: const u8[:]) -> bool { es.exc = make_error(es, P_RANGE_ERROR, msg); return false; }
fn throw_syntax(es: Es&, msg: const u8[:]) -> bool { es.exc = make_error(es, P_SYNTAX_ERROR, msg); return false; }
fn throw_ref(es: Es&, msg: const u8[:]) -> bool { es.exc = make_error(es, P_REFERENCE_ERROR, msg); return false; }
fn throw_not_defined(es: Es&, name: i64) -> bool {
    var b: u8[>..] = [];
    str_utf8(es, name, b);
    b.append(" is not defined");
    return throw_ref(es, b[..]);
}
fn describe_for_error(es: Es&, v: Val, out: u8[>..]&) {
    if v.k == VK_STR { out.push('"'); str_utf8(es, v.r, out); out.push('"'); return; }
    if v.k == VK_UNDEF { out.append("undefined"); return; }
    if v.k == VK_NULL { out.append("null"); return; }
    if v.k == VK_NUM { var u: u16[>..] = []; var sc: u8[>..] = []; num_to_units(u, v.n, sc); units_to_utf8(out, u[..]); return; }
    if v.k == VK_BOOL { if v.r != 0 { out.append("true"); } else { out.append("false"); } return; }
    if v.k == VK_OBJ { if es.objs[v.r].callable { out.append("function"); } else { out.append("object"); } return; }
    out.append("value");
}

// ---------------------------------------------------------------------------
// Stack

inline fn push(es: Es&, v: Val) {
    if es.sp < es.stack.len { es.stack[es.sp] = v; }
    else { es.stack.push(v); }
    es.sp += 1;
}
inline fn pop(es: Es&) -> Val { es.sp -= 1; return es.stack[es.sp]; }
fn top(es: const Es&) -> Val { return es.stack[es.sp - 1]; }
fn peek(es: const Es&, n: i64) -> Val { return es.stack[es.sp - 1 - n]; }
inline fn arg(es: const Es&, base: i64, argc: i64, i: i64) -> Val {
    if i < argc { return es.stack[base + i]; }
    return v_undef();
}

// ---------------------------------------------------------------------------
// Conversions

fn truthy(es: const Es&, v: Val) -> bool {
    match v.k {
        VK_UNDEF, VK_NULL, VK_HOLE, VK_TDZ => false,
        VK_BOOL => v.r != 0,
        VK_NUM => !(v.n == 0.0 || v.n != v.n),
        VK_STR => es.strs[v.r].len > 0,
        VK_BIG => !big_zero(es, v.r),
        _ => true,
    }
}

fn typeof_atom(es: Es&, v: Val) -> i64 {
    match v.k {
        VK_UNDEF => A_UNDEFINED,
        VK_NULL => A_OBJECT,
        VK_BOOL => A_BOOLEAN,
        VK_NUM => A_NUMBER,
        VK_STR => A_STRING,
        VK_SYM => A_SYMBOL,
        VK_BIG => A_BIGINT,
        VK_OBJ => { if es.objs[v.r].callable { A_FUNCTION } else { A_OBJECT } },
        _ => A_UNDEFINED,
    }
}

recursive fn to_primitive(es: Es&, v: Val, hint: i64) -> Val, bool {
    // hint: 0 default, 1 number, 2 string
    if v.k != VK_OBJ { return v, true; }
    let ex, ok0 = get(es, v, key_sym(SYM_TO_PRIMITIVE));
    if !ok0 { return v_undef(), false; }
    if !is_nullish(ex) {
        var h = A_DEFAULT;
        if hint == 1 { h = A_NUMBER; }
        if hint == 2 { h = A_STRING; }
        let r, ok = call1(es, ex, v, v_str(h));
        if !ok { return v_undef(), false; }
        if r.k == VK_OBJ { throw_type(es, "Cannot convert object to primitive value"); return v_undef(), false; }
        return r, true;
    }
    var first = A_VALUE_OF;
    var second = A_TO_STRING;
    if hint == 2 || (hint == 0 && es.objs[v.r].cls == OC_DATE) { first = A_TO_STRING; second = A_VALUE_OF; }
    for i in 2 {
        var name = first;
        if i == 1 { name = second; }
        let f, ok = get(es, v, name);
        if !ok { return v_undef(), false; }
        if is_callable(es, f) {
            let r, ok2 = call0(es, f, v);
            if !ok2 { return v_undef(), false; }
            if r.k != VK_OBJ { return r, true; }
        }
    }
    throw_type(es, "Cannot convert object to primitive value");
    return v_undef(), false;
}

recursive fn to_number(es: Es&, v: Val) -> f64, bool {
    match v.k {
        VK_NUM => { return v.n, true; },
        VK_UNDEF => { return 0.0 / 0.0, true; },
        VK_NULL => { return 0.0, true; },
        VK_BOOL => { if v.r != 0 { return 1.0, true; } return 0.0, true; },
        VK_STR => { return units_to_num(str_units(es, v.r)), true; },
        VK_SYM => { throw_type(es, "Cannot convert a Symbol value to a number"); return 0.0, false; },
        VK_BIG => { throw_type(es, "Cannot convert a BigInt value to a number"); return 0.0, false; },
        VK_OBJ => {
            let p, ok = to_primitive(es, v, 1);
            if !ok { return 0.0, false; }
            return to_number(es, p);
        },
        _ => { return 0.0 / 0.0, true; },
    }
}

recursive fn to_string(es: Es&, v: Val) -> i64, bool {
    match v.k {
        VK_STR => { return v.r, true; },
        VK_NUM => { return num_to_str(es, v.n), true; },
        VK_UNDEF => { return A_UNDEFINED, true; },
        VK_NULL => { return A_NULL, true; },
        VK_BOOL => { if v.r != 0 { return A_TRUE, true; } return A_FALSE, true; },
        VK_SYM => { throw_type(es, "Cannot convert a Symbol value to a string"); return A_EMPTY, false; },
        VK_BIG => { return big_text(es, v.r, 10), true; },
        VK_OBJ => {
            let p, ok = to_primitive(es, v, 2);
            if !ok { return A_EMPTY, false; }
            return to_string(es, p);
        },
        _ => { return A_UNDEFINED, true; },
    }
}

recursive fn to_key(es: Es&, v: Val) -> i64, bool {
    if v.k == VK_STR { return intern(es, v.r), true; }
    if v.k == VK_SYM { return key_sym(v.r), true; }
    if v.k == VK_NUM {
        let n = v.n;
        if n >= 0.0 && n < 1000000.0 && n == floor(n) && !(n == 0.0 && 1.0 / n < 0.0) {
            return intern(es, num_to_str(es, n)), true;
        }
        return intern(es, num_to_str(es, n)), true;
    }
    if v.k == VK_OBJ {
        let p, ok = to_primitive(es, v, 2);
        if !ok { return A_EMPTY, false; }
        return to_key(es, p);
    }
    let s, ok = to_string(es, v);
    if !ok { return A_EMPTY, false; }
    return intern(es, s), true;
}
fn key_to_val(es: const Es&, key: i64) -> Val {
    if key_is_sym(key) { return v_sym(key_sym_id(key)); }
    return v_str(key);
}

recursive fn to_object(es: Es&, v: Val) -> i64, bool {
    match v.k {
        VK_OBJ => { return v.r, true; },
        VK_UNDEF, VK_NULL => { throw_type(es, "Cannot convert undefined or null to object"); return -1, false; },
        VK_BOOL => { let o = obj_new(es, P_BOOLEAN, OC_BOOLEAN); es.objs[o].pv = v; return o, true; },
        VK_NUM => { let o = obj_new(es, P_NUMBER, OC_NUMBER); es.objs[o].pv = v; return o, true; },
        VK_STR => { let o = obj_new(es, P_STRING, OC_STRING); es.objs[o].pv = v; return o, true; },
        VK_BIG => { let o = obj_new(es, P_BIGINT, OC_NUMBER); es.objs[o].pv = v; return o, true; },
        VK_SYM => { let o = obj_new(es, P_SYMBOL, OC_SYMBOL); es.objs[o].pv = v; return o, true; },
        _ => { throw_type(es, "Cannot convert to object"); return -1, false; },
    }
}

fn is_callable(es: const Es&, v: Val) -> bool { return v.k == VK_OBJ && es.objs[v.r].callable; }
fn is_ctor(es: const Es&, v: Val) -> bool { return v.k == VK_OBJ && es.objs[v.r].ctor; }
fn is_array(es: const Es&, v: Val) -> bool { return v.k == VK_OBJ && es.objs[v.r].cls == OC_ARRAY; }
fn has_elements(es: const Es&, o: i64) -> bool { let c = es.objs[o].cls; return c == OC_ARRAY || c == OC_ARGUMENTS; }

fn same_value_zero(es: Es&, a: Val, b: Val) -> bool {
    if a.k == VK_NUM && b.k == VK_NUM {
        if a.n != a.n && b.n != b.n { return true; }
        return a.n == b.n;
    }
    return strict_eq(es, a, b);
}
fn same_value(es: Es&, a: Val, b: Val) -> bool {
    if a.k == VK_NUM && b.k == VK_NUM {
        if a.n != a.n && b.n != b.n { return true; }
        if a.n == 0.0 && b.n == 0.0 { return (1.0 / a.n) == (1.0 / b.n); }
        return a.n == b.n;
    }
    return strict_eq(es, a, b);
}
fn strict_eq(es: Es&, a: Val, b: Val) -> bool {
    if a.k != b.k {
        return (a.k == VK_UNDEF && b.k == VK_HOLE) || (a.k == VK_HOLE && b.k == VK_UNDEF);
    }
    match a.k {
        VK_UNDEF, VK_NULL, VK_HOLE => true,
        VK_NUM => a.n == b.n,
        VK_STR => str_eq(es, a.r, b.r),
        _ => a.r == b.r,
    }
}
// A live collection only keeps its dense snapshot until the DOM
// version changes. Ordinary proxies do not have a snapshot.
fn live_snapshot(es: const Es&, o: i64) -> i64 {
    let v = es.objs[o].pv;
    if v.k == VK_OBJ && es.objs[o].d == es.dom_ver && es.objs[o].b >= 0 { return v.r; }
    return -1;
}
// The length is stable only while the original getter is visible
// directly on the prototype. Guard both it and the proxy's target.
fn scan_items(es: Es&, o: i64) -> i64 {
    let cls = es.objs[o].cls;
    if cls == OC_ARRAY { return o; }
    var items = o;
    var target = o;
    if cls == OC_PROXY {
        items = live_snapshot(es, o);
        if items < 0 { return -1; }
        target = es.objs[o].a;
    } else if cls != OC_ARGUMENTS || es.objs[o].d != 1 { return -1; }
    if own_prop(es, target, A_LENGTH) >= 0 { return -1; }
    let proto = es.objs[target].proto;
    if proto < 0 || es.objs[proto].cls != OC_PLAIN { return -1; }
    let p = own_prop(es, proto, A_LENGTH);
    if p < 0 || (es.props[p].flags & (PF_DELETED | PF_ACCESSOR)) != PF_ACCESSOR { return -1; }
    let getter = es.accessors[es.props[p].access].getter;
    if getter < 0 || es.objs[getter].cls != OC_FUNC { return -1; }
    let tier = es.tmpls[es.objs[getter].a].tier;
    if tier == -6 || (tier == -7 && cls == OC_PROXY) { return items; }
    return -1;
}
// Skip only dense, unequal entries. Resume at the ordinary test before
// any hole, match, or potential user code, with the index up to date.
fn scan_loop(es: Es&, env: i64, top: i64, operand: i64) {
    let array = es.env_vals[local_slot(es, env, top + 4)];
    if array.k != VK_OBJ { return; }
    let items = scan_items(es, array.r);
    if items < 0 { return; }
    let at = local_slot(es, env, top + 1);
    let start = es.env_vals[at];
    let len = es.objs[items].el_len;
    if start.k != VK_NUM || !(start.n >= 0.0 && start.n < len as f64) || floor(start.n) != start.n { return; }
    let needle = if es.code[operand] == OP_CONST { es.consts[code_operand(es, operand + 1)] } else { es.env_vals[local_slot(es, env, operand + 1)] };
    var i = start.n as! i64;
    var limit = min(len, i + 4096);
    if es.fuel >= 0 { limit = min(limit, i + es.fuel); }
    if needle.k == VK_OBJ && len <= es.objs[items].el_cap {
        // Object equality only needs the reference. Never skip a hole,
        // which may resolve to an inherited value or call a getter.
        let base = es.objs[items].el_start;
        while i < limit {
            let item = es.els[base + i];
            if item.k == VK_HOLE || (item.k == VK_OBJ && item.r == needle.r) { break; }
            i += 1;
        }
    } else {
        while i < limit {
            let v = el_get(es, items, i);
            if v.k == VK_HOLE || strict_eq(es, v, needle) { break; }
            i += 1;
        }
    }
    if es.fuel >= 0 { es.fuel -= i - (start.n as! i64); }
    if i != start.n as! i64 { es.env_vals[at] = v_int(i); }
}
recursive fn loose_eq(es: Es&, a: Val, b: Val) -> bool, bool {
    if a.k == b.k { return strict_eq(es, a, b), true; }
    if is_nullish(a) && is_nullish(b) { return true, true; }
    if (a.k == VK_NUM && b.k == VK_STR) {
        return a.n == units_to_num(str_units(es, b.r)), true;
    }
    if (a.k == VK_STR && b.k == VK_NUM) {
        return units_to_num(str_units(es, a.r)) == b.n, true;
    }
    if a.k == VK_BIG && b.k == VK_NUM { return big_vs_num(es, a.r, b.n) == 0, true; }
    if a.k == VK_NUM && b.k == VK_BIG { return big_vs_num(es, b.r, a.n) == 0, true; }
    if a.k == VK_BIG && b.k == VK_STR { return big_parse(es, b.r) == a.r, true; }
    if a.k == VK_STR && b.k == VK_BIG { return big_parse(es, a.r) == b.r, true; }
    if a.k == VK_BOOL {
        var n = 0.0;
        if a.r != 0 { n = 1.0; }
        return loose_eq(es, v_num(n), b);
    }
    if b.k == VK_BOOL {
        var n = 0.0;
        if b.r != 0 { n = 1.0; }
        return loose_eq(es, a, v_num(n));
    }
    if (a.k == VK_NUM || a.k == VK_STR || a.k == VK_SYM || a.k == VK_BIG) && b.k == VK_OBJ {
        let p, ok = to_primitive(es, b, 0);
        if !ok { return false, false; }
        return loose_eq(es, a, p);
    }
    if a.k == VK_OBJ && (b.k == VK_NUM || b.k == VK_STR || b.k == VK_SYM || b.k == VK_BIG) {
        let p, ok = to_primitive(es, a, 0);
        if !ok { return false, false; }
        return loose_eq(es, p, b);
    }
    return false, true;
}

// ---------------------------------------------------------------------------
// Properties

// Lazily create own properties of function objects.
recursive fn materialize(es: Es&, o: i64) {
    if es.objs[o].pv.k == 1 { return; }
    let cls = es.objs[o].cls;
    if cls != OC_FUNC && cls != OC_NATIVE && cls != OC_BOUND { return; }
    es.objs[o].pv.k = 1; // retain the closure world in pv.r
    if cls == OC_FUNC {
        let t = es.objs[o].a;
        let tm = es.tmpls[t];
        if own_prop(es, o, A_LENGTH) < 0 { add_prop(es, o, A_LENGTH, v_int(tm.nparams), PF_CONF); }
        if own_prop(es, o, A_NAME) < 0 {
            var nm: i64 = tm.name;
            let pending = es.objs[o].pv.n as! i64;
            if pending > 0 { nm = accessor_name(es, pending - 1, 1); }
            else if pending < 0 { nm = accessor_name(es, -pending - 1, 2); }
            es.objs[o].pv.n = 0.0;
            if nm < 0 { nm = A_EMPTY; }
            add_prop(es, o, A_NAME, v_str(nm), PF_CONF);
        }
        if own_prop(es, o, A_PROTOTYPE) < 0 {
            if (tm.flags & TF_GEN) != 0 {
                var gp = P_GENERATOR;
                if (tm.flags & TF_ASYNC) != 0 { gp = P_ASYNC_GENERATOR; }
                let proto = obj_new(es, gp, OC_PLAIN);
                add_prop(es, o, A_PROTOTYPE, v_obj(proto), PF_WRITE);
            } else if es.objs[o].ctor {
                let proto = obj_new(es, P_OBJECT, OC_PLAIN);
                add_prop(es, proto, A_CONSTRUCTOR, v_obj(o), PF_HIDDEN);
                add_prop(es, o, A_PROTOTYPE, v_obj(proto), PF_WRITE);
            }
        }
    }
}

fn own(es: Es&, o: i64, key: i64) -> i64 {
    if es.objs[o].pv.k == 0 && es.objs[o].callable { materialize(es, o); }
    return own_prop(es, o, key);
}

// A world's key in Es.global_lex.
fn lex_key(world: i64, name: i64) -> i64 { return ((world >> 1) << 40) + name; }
// The property holding global `name` for code of a world, or -1.
fn world_prop(es: const Es&, w: i64, name: i64) -> i64 {
    if (w & 1) == 0 { return -1; }
    return own_prop(es, es.realms[w >> 1].alone, name);
}
// Get with receiver; obj is an object id.
recursive fn get_from(es: Es&, obj: i64, key: i64, receiver: Val) -> Val, bool {
    var o = obj;
    var depth = 0;
    while o >= 0 {
        let cls = es.objs[o].cls;
        if cls == OC_ARRAY || cls == OC_ARGUMENTS {
            if !key_is_sym(key) {
                let idx = str_index(es, key);
                if idx >= 0 {
                    let v = el_get(es, o, idx);
                    if v.k != VK_HOLE { return v, true; }
                } else if key == A_LENGTH && cls == OC_ARRAY {
                    return v_int(es.objs[o].el_len), true;
                }
            }
        } else if cls == OC_STRING {
            if !key_is_sym(key) {
                let s = es.objs[o].pv.r;
                if key == A_LENGTH { return v_int(es.strs[s].len), true; }
                let idx = str_index(es, key);
                if idx >= 0 && idx < es.strs[s].len { return v_str(str_slice(es, s, idx, idx + 1)), true; }
            }
        } else if cls == OC_PROXY {
            if key == A_LENGTH && receiver.k == VK_OBJ && receiver.r == o {
                let items = scan_items(es, o);
                if items >= 0 { return v_int(es.objs[items].el_len), true; }
            }
            return proxy_get(es, o, key, receiver);
        } else if cls == OC_HOST {
            let hv, handled, ok = host_get(es, o, key, receiver);
            if handled { return hv, ok; }
        } else if cls == OC_NODE && es.objs[o].b > 0 {
            let hv, handled, ok = node_named(es, o, key);
            if handled { return hv, ok; }
        }
        let p = own(es, o, key);
        if p >= 0 {
            let pr = es.props[p];
            if (pr.flags & PF_ACCESSOR) != 0 {
                if es.accessors[pr.access].getter < 0 { return v_undef(), true; }
                return call0(es, v_obj(es.accessors[pr.access].getter), receiver);
            }
            return pr.v, true;
        }
        o = es.objs[o].proto;
        depth += 1;
        if depth > 10000 { break; }
    }
    return v_undef(), true;
}

recursive fn get(es: Es&, base: Val, key: i64) -> Val, bool {
    if base.k == VK_OBJ { return get_from(es, base.r, key, base); }
    if base.k == VK_STR {
        if key == A_LENGTH { return v_int(es.strs[base.r].len), true; }
        if !key_is_sym(key) {
            let idx = str_index(es, key);
            if idx >= 0 {
                if idx < es.strs[base.r].len { return v_str(str_slice(es, base.r, idx, idx + 1)), true; }
                return v_undef(), true;
            }
        }
        return get_from(es, P_STRING, key, base);
    }
    if base.k == VK_NUM { return get_from(es, P_NUMBER, key, base); }
    if base.k == VK_BOOL { return get_from(es, P_BOOLEAN, key, base); }
    if base.k == VK_SYM { return get_from(es, P_SYMBOL, key, base); }
    if base.k == VK_BIG { return get_from(es, P_BIGINT, key, base); }
    var b: u8[>..] = [];
    b.append("Cannot read properties of ");
    if base.k == VK_NULL { b.append("null"); } else { b.append("undefined"); }
    b.append(" (reading '");
    if key_is_sym(key) { b.append("Symbol()"); } else { str_utf8(es, key, b); }
    b.append("')");
    throw_type(es, b[..]);
    return v_undef(), false;
}
recursive fn get_named(es: Es&, base: Val, name: const u8[:]) -> Val, bool {
    return get(es, base, atom(es, name));
}

// Fast element get by number.
recursive fn get_index(es: Es&, base: Val, n: f64) -> Val, bool {
    if base.k == VK_OBJ && n >= 0.0 && n < 4294967295.0 && n == floor(n) {
        let o = base.r;
        if has_elements(es, o) {
            let v = el_get(es, o, n as! i64);
            if v.k != VK_HOLE { return v, true; }
        } else if es.objs[o].cls == OC_PROXY {
            let items = live_snapshot(es, o);
            if items >= 0 {
                let v = el_get(es, items, n as! i64);
                if v.k != VK_HOLE { return v, true; }
            }
        } else if es.objs[o].cls == OC_HOST { return typed_get(es, o, n as! i64), true; }
    }
    if base.k == VK_STR && n >= 0.0 && n == floor(n) {
        let i = n as! i64;
        if i < es.strs[base.r].len { return v_str(str_slice(es, base.r, i, i + 1)), true; }
        return v_undef(), true;
    }
    let k, ok = to_key(es, v_num(n));
    if !ok { return v_undef(), false; }
    return get(es, base, k);
}

recursive fn set_length(es: Es&, o: i64, v: Val) -> bool {
    let n, ok = to_number(es, v);
    if !ok { return false; }
    if n < 0.0 || n != floor(n) || n > 4294967295.0 { return throw_range(es, "Invalid array length"); }
    let len = n as! i64;
    if len < es.objs[o].el_len { el_truncate(es, o, len); }
    else if len > es.objs[o].el_len {
        if len - es.objs[o].el_len > 10000000 { return throw_range(es, "Invalid array length"); }
        if es.objs[o].cls == OC_ARRAY && len >= EL_REPEAT_MIN &&
            (es.objs[o].el_len == 0 || (el_uniform(es, o) && el_get(es, o, 0).k == VK_HOLE)) {
            el_repeat(es, o, len, v_hole());
            return true;
        }
        el_reserve(es, o, len);
        let s = es.objs[o].el_start;
        for i in es.objs[o].el_len..len { es.els[s + i] = v_hole(); }
        es.objs[o].el_len = len;
    }
    return true;
}

// What is set through a proxy becomes a property of what it stands for, by way
// of the traps for properties.
recursive fn proxy_receive(es: Es&, p: i64, obj: i64, key: i64, v: Val) -> bool {
    if es.objs[p].a == obj && es.objs[p].b >= 0 {
        let t, ok = proxy_trap(es, p, atom(es, "defineProperty"));
        if !ok { return false; }
        let u, ok2 = proxy_trap(es, p, atom(es, "getOwnPropertyDescriptor"));
        if !ok2 { return false; }
        if t.k == VK_UNDEF && u.k == VK_UNDEF { return set_on(es, obj, key, v, v_obj(obj)); }
    }
    let was, ok3 = proxy_get_own_descriptor(es, p, key);
    if !ok3 { return false; }
    var d: Val[6] = [v_hole(); 6];
    d[2] = v;
    if was.k == VK_OBJ {
        let w, ok4 = get(es, was, A_WRITABLE);
        if !ok4 { return false; }
        if !truthy(es, w) { es.set_failed = true; return true; }
    } else {
        d[3] = v_bool(true);
        d[0] = v_bool(true);
        d[1] = v_bool(true);
    }
    let accepted, done = apply_descriptor(es, p, key, d);
    if done && !accepted { es.set_failed = true; }
    return done;
}
// [[Set]]; returns false on exception.
recursive fn set_on(es: Es&, obj: i64, key: i64, v: Val, receiver: Val) -> bool {
    let cls = es.objs[obj].cls;
    if (cls == OC_ARRAY || cls == OC_ARGUMENTS) && !key_is_sym(key) && receiver.k == VK_OBJ && receiver.r == obj {
        let idx = str_index(es, key);
        if idx >= 0 {
            if !es.objs[obj].extensible && el_get(es, obj, idx).k == VK_HOLE { es.set_failed = true; return true; }
            if es.objs[obj].pv.k == 2 { es.set_failed = true; return true; } // frozen
            if idx > es.objs[obj].el_len + 50000000 { return throw_range(es, "Array index too large"); }
            el_set(es, obj, idx, v);
            return true;
        }
        if key == A_LENGTH && cls == OC_ARRAY { if es.objs[obj].pv.k == 2 { es.set_failed = true; return true; } return set_length(es, obj, v); }
    }
    if cls == OC_PROXY { return proxy_set(es, obj, key, v, receiver); }
    if cls == OC_HOST {
        let handled, ok = host_set(es, obj, key, v, receiver);
        if handled { return ok; }
    }
    if cls == OC_NODE && es.objs[obj].b > 0 {
        let handled, ok = node_named_set(es, obj, key, v);
        if handled { return ok; }
    }
    // find property along the chain
    var o = obj;
    var depth = 0;
    while o >= 0 {
        let p = own(es, o, key);
        if p >= 0 {
            let pr = es.props[p];
            if (pr.flags & PF_ACCESSOR) != 0 {
                if es.accessors[pr.access].setter < 0 { es.set_failed = true; return true; }
                let r, ok = call1(es, v_obj(es.accessors[pr.access].setter), receiver, v);
                es.set_failed = false;
                return ok;
            }
            if (pr.flags & PF_WRITE) == 0 { es.set_failed = true; return true; }
            if o == obj && receiver.k == VK_OBJ && receiver.r == obj {
                es.props[p].v = v;
                return true;
            }
            break;
        }
        if es.objs[o].cls == OC_HOST && o != obj {
            // host prototypes expose accessors through host_get/set
        }
        o = es.objs[o].proto;
        depth += 1;
        if depth > 10000 { break; }
    }
    if receiver.k != VK_OBJ { es.set_failed = true; return true; }
    let r = receiver.r;
    if es.objs[r].cls == OC_PROXY { return proxy_receive(es, r, obj, key, v); }
    let p = own(es, r, key);
    if p >= 0 {
        if (es.props[p].flags & (PF_ACCESSOR | PF_WRITE)) == PF_WRITE { es.props[p].v = v; }
        else { es.set_failed = true; }
        return true;
    }
    if !es.objs[r].extensible { es.set_failed = true; return true; }
    if has_elements(es, r) && !key_is_sym(key) {
        let idx = str_index(es, key);
        if idx >= 0 && idx <= es.objs[r].el_len + 50000000 { el_set(es, r, idx, v); return true; }
    }
    add_prop(es, r, key, v, PF_DEFAULT);
    return true;
}

recursive fn set(es: Es&, base: Val, key: i64, v: Val) -> bool {
    if base.k == VK_OBJ { return set_on(es, base.r, key, v, base); }
    if is_nullish(base) {
        var b: u8[>..] = [];
        b.append("Cannot set properties of ");
        if base.k == VK_NULL { b.append("null"); } else { b.append("undefined"); }
        b.append(" (setting '");
        if key_is_sym(key) { b.append("Symbol()"); } else { str_utf8(es, key, b); }
        b.append("')");
        return throw_type(es, b[..]);
    }
    // primitives: look for setters on the prototype; otherwise ignore
    var proto = P_OBJECT;
    if base.k == VK_STR { proto = P_STRING; }
    if base.k == VK_NUM { proto = P_NUMBER; }
    if base.k == VK_BOOL { proto = P_BOOLEAN; }
    if base.k == VK_SYM { proto = P_SYMBOL; }
    if base.k == VK_BIG { proto = P_BIGINT; }
    var o = proto;
    while o >= 0 {
        let p = own(es, o, key);
        if p >= 0 {
            let pr = es.props[p];
            if (pr.flags & PF_ACCESSOR) != 0 && es.accessors[pr.access].setter >= 0 {
                let r, ok = call1(es, v_obj(es.accessors[pr.access].setter), base, v);
                es.set_failed = false;
                return ok;
            }
            es.set_failed = true; return true;
        }
        o = es.objs[o].proto;
    }
    es.set_failed = true; return true;
}

// A silent [[Set]] failure throws in strict code.
recursive fn set_failure(es: Es&, fi: i64) -> bool {
    es.set_failed = false;
    if (es.tmpls[es.frames[fi].tmpl].flags & TF_STRICT) == 0 { return true; }
    return throw_type(es, "Cannot assign to read only property");
}

recursive fn set_index(es: Es&, base: Val, n: f64, v: Val) -> bool {
    if base.k == VK_OBJ && n >= 0.0 && n < 4294967295.0 && n == floor(n) {
        let o = base.r;
        if es.objs[o].cls == OC_ARRAY && es.objs[o].extensible && es.objs[o].pv.k != 2 {
            let i = n as! i64;
            if i <= es.objs[o].el_len + 1000000 { el_set(es, o, i, v); return true; }
        } else if es.objs[o].cls == OC_HOST && es.objs[o].a < TK_I64 {
            let x, ok = to_number(es, v);
            if ok { typed_put(es, o, n as! i64, x); }
            return ok;
        }
    }
    let k, ok = to_key(es, v_num(n));
    if !ok { return false; }
    return set(es, base, k, v);
}

recursive fn has_property(es: Es&, obj: i64, key: i64) -> bool, bool {
    var o = obj;
    while o >= 0 {
        if has_own(es, o, key) { return true, true; }
        if es.objs[o].cls == OC_PROXY { return proxy_has(es, o, key); }
        o = es.objs[o].proto;
    }
    return false, true;
}
recursive fn has_own(es: Es&, o: i64, key: i64) -> bool {
    let cls = es.objs[o].cls;
    if (cls == OC_ARRAY || cls == OC_ARGUMENTS) && !key_is_sym(key) {
        let idx = str_index(es, key);
        if idx >= 0 { return el_get(es, o, idx).k != VK_HOLE; }
        if key == A_LENGTH && cls == OC_ARRAY { return true; }
    }
    if cls == OC_STRING && !key_is_sym(key) {
        let s = es.objs[o].pv.r;
        if key == A_LENGTH { return true; }
        let idx = str_index(es, key);
        if idx >= 0 && idx < es.strs[s].len { return true; }
    }
    if cls == OC_HOST {
        let h = host_has_own(es, o, key);
        if h { return true; }
    }
    if cls == OC_NODE && es.objs[o].b > 0 {
        let _v, h, _ok = node_named(es, o, key);
        if h { return true; }
    }
    return own(es, o, key) >= 0;
}

recursive fn delete_prop(es: Es&, obj: i64, key: i64) -> bool {
    let cls = es.objs[obj].cls;
    if (cls == OC_ARRAY || cls == OC_ARGUMENTS) && !key_is_sym(key) {
        let idx = str_index(es, key);
        if idx >= 0 {
            if idx < es.objs[obj].el_len {
                if es.objs[obj].pv.k == 2 { return false; }
                if idx == es.objs[obj].el_len - 1 && false { }
                el_set(es, obj, idx, v_hole());
            }
            return true;
        }
        if key == A_LENGTH && cls == OC_ARRAY { return false; }
    }
    if cls == OC_PROXY { return proxy_delete(es, obj, key); }
    if cls == OC_NODE && es.objs[obj].b > 0 {
        let _v, h, _ok = node_named(es, obj, key);
        if h { return false; }
    }
    let p = own(es, obj, key);
    if p < 0 { return true; }
    if (es.props[p].flags & PF_CONF) == 0 { return false; }
    remove_prop(es, obj, p);
    return true;
}

// Define an own data property (CreateDataProperty).
recursive fn define_own(es: Es&, obj: i64, key: i64, v: Val, flags: i64) {
    if has_elements(es, obj) && !key_is_sym(key) {
        let idx = str_index(es, key);
        if idx >= 0 && flags == PF_DEFAULT && idx <= es.objs[obj].el_len + 50000000 { el_set(es, obj, idx, v); return; }
        if key == A_LENGTH && es.objs[obj].cls == OC_ARRAY { set_length(es, obj, v); return; }
    }
    if es.objs[obj].callable { materialize(es, obj); }
    put_prop(es, obj, key, v, flags);
}

// Own enumerable/all keys in spec order. include: 1 strings, 2 symbols; enum_only.
// Appends keys to es.ktmp. Callers take a mark before and resize back after use.
recursive fn own_keys(es: Es&, obj: i64, strings: bool, symbols: bool, enum_only: bool) {
    own_keys_prefix(es, obj, strings, symbols, enum_only, -1);
}
// Dense elements already come first in index order. Inspector previews
// only need a prefix and one more key to report overflow.
recursive fn own_keys_prefix(es: Es&, obj: i64, strings: bool, symbols: bool, enum_only: bool, limit: i64) {
    let cls = es.objs[obj].cls;
    if es.objs[obj].callable { materialize(es, obj); }
    if cls == OC_PROXY { proxy_own_keys(es, obj, strings, symbols, enum_only); return; }
    if strings {
        if cls == OC_ARRAY || cls == OC_ARGUMENTS {
            let n = if el_uniform(es, obj) && el_get(es, obj, 0).k == VK_HOLE { 0 } else { es.objs[obj].el_len };
            let start = es.ktmp.len;
            for i in n {
                if el_get(es, obj, i).k == VK_HOLE { continue; }
                let k = index_atom(es, i);
                es.ktmp.push(k);
                if limit >= 0 && es.ktmp.len - start >= limit { return; }
            }
        } else if cls == OC_STRING {
            let s = es.objs[obj].pv.r;
            for i in es.strs[s].len { let k = index_atom(es, i); es.ktmp.push(k); }
        } else if cls == OC_HOST {
            host_own_keys(es, obj);
        } else if cls == OC_NODE && es.objs[obj].b > 0 {
            node_names(es, obj, enum_only);
        }
        // integer-like named keys first (ascending), then others
        let ist = es.ktmp.len;
        var p = es.objs[obj].first;
        while p >= 0 {
            let pr = es.props[p];
            if !key_is_sym(pr.key) && (!enum_only || (pr.flags & PF_ENUM) != 0) {
                if str_index(es, pr.key) >= 0 { es.ktmp.push(pr.key); }
            }
            p = pr.next;
        }
        var i = ist + 1;
        while i < es.ktmp.len {
            let x = es.ktmp[i];
            let xi = str_index(es, x);
            var j = i - 1;
            while j >= ist && str_index(es, es.ktmp[j]) > xi { es.ktmp[j + 1] = es.ktmp[j]; j -= 1; }
            es.ktmp[j + 1] = x;
            i += 1;
        }
        if !enum_only && (cls == OC_ARRAY || cls == OC_STRING) { es.ktmp.push(A_LENGTH); }
        p = es.objs[obj].first;
        while p >= 0 {
            let pr = es.props[p];
            if !key_is_sym(pr.key) && (!enum_only || (pr.flags & PF_ENUM) != 0) && str_index(es, pr.key) < 0 {
                es.ktmp.push(pr.key);
            }
            p = pr.next;
        }
    }
    if symbols {
        var p = es.objs[obj].first;
        while p >= 0 {
            let pr = es.props[p];
            if key_is_sym(pr.key) && (!enum_only || (pr.flags & PF_ENUM) != 0) { es.ktmp.push(pr.key); }
            p = pr.next;
        }
    }
}
fn index_atom(es: Es&, i: i64) -> i64 {
    if i < 10 {
        let u: u16[1] = [('0' + i) as u16];
        return atom_units(es, u[..]);
    }
    es.buf.clear();
    format(es.buf, i);
    return atom(es, es.buf[..]);
}
// Is own property enumerable (for keys already known to exist)?
recursive fn own_enumerable(es: Es&, obj: i64, key: i64) -> bool {
    let cls = es.objs[obj].cls;
    if (cls == OC_ARRAY || cls == OC_ARGUMENTS || cls == OC_STRING) && !key_is_sym(key) && str_index(es, key) >= 0 { return true; }
    if cls == OC_HOST && host_has_own(es, obj, key) { return true; }
    if cls == OC_NODE && es.objs[obj].b > 0 && !key_is_sym(key) && str_index(es, key) >= 0 { return true; }
    if cls == OC_PROXY {
        let d, ok = proxy_get_own_descriptor(es, obj, key);
        if !ok || d.k != VK_OBJ { return false; }
        let e, ok2 = get(es, d, A_ENUMERABLE);
        return ok2 && truthy(es, e);
    }
    let p = own(es, obj, key);
    if p < 0 { return false; }
    return (es.props[p].flags & PF_ENUM) != 0;
}

// ---------------------------------------------------------------------------
// Function objects

fn make_closure(es: Es&, t: i64, env: i64) -> i64 {
    return closure_in_world(es, t, env, es.tmpls[t].world);
}
// OC_FUNC uses pv.k for lazy properties and pv.r for the lexical world.
// Templates, including their bytecode and tier plans, can be shared even
// when callbacks outlive the realm in which they were created.
fn closure_in_world(es: Es&, t: i64, env: i64, world: i64) -> i64 {
    let f = es.tmpls[t].flags;
    var proto = P_FUNCTION;
    if (f & TF_GEN) != 0 { proto = P_GENERATOR_FUNCTION; }
    else if (f & TF_ASYNC) != 0 { proto = P_ASYNC_FUNCTION; }
    let o = obj_new(es, proto, OC_FUNC);
    es.objs[o].a = t;
    es.objs[o].pv.r = world as i32;
    es.objs[o].b = env;
    es.objs[o].callable = true;
    es.objs[o].ctor = (f & (TF_ARROW | TF_METHOD | TF_ASYNC | TF_GEN)) == 0;
    return o;
}
fn make_native(es: Es&, id: i64, name: const u8[:], length: i64) -> i64 {
    let o = obj_new(es, P_FUNCTION, OC_NATIVE);
    es.objs[o].a = id;
    es.objs[o].callable = true;
    es.objs[o].pv = Val { k: 1, r: 0, n: 0.0 };
    add_prop(es, o, A_LENGTH, v_int(length), PF_CONF);
    add_prop(es, o, A_NAME, v_str(atom(es, name)), PF_CONF);
    return o;
}
fn make_native_anon(es: Es&, id: i64, length: i64) -> i64 {
    let o = obj_new(es, P_FUNCTION, OC_NATIVE);
    es.objs[o].a = id;
    es.objs[o].callable = true;
    es.objs[o].pv = Val { k: 1, r: 0, n: 0.0 };
    add_prop(es, o, A_LENGTH, v_int(length), PF_CONF);
    add_prop(es, o, A_NAME, v_str(A_EMPTY), PF_CONF);
    return o;
}

// ---------------------------------------------------------------------------
// Calls

// Call helpers for native code.
recursive fn call0(es: Es&, f: Val, this: Val) -> Val, bool {
    let base = es.sp;
    push(es, f); push(es, this);
    return call_at(es, base + 2, 0);
}
recursive fn call1(es: Es&, f: Val, this: Val, a: Val) -> Val, bool {
    let base = es.sp;
    push(es, f); push(es, this); push(es, a);
    return call_at(es, base + 2, 1);
}
recursive fn call2(es: Es&, f: Val, this: Val, a: Val, b: Val) -> Val, bool {
    let base = es.sp;
    push(es, f); push(es, this); push(es, a); push(es, b);
    return call_at(es, base + 2, 2);
}
recursive fn call3(es: Es&, f: Val, this: Val, a: Val, b: Val, c: Val) -> Val, bool {
    let base = es.sp;
    push(es, f); push(es, this); push(es, a); push(es, b); push(es, c);
    return call_at(es, base + 2, 3);
}
// Call with args from an array-like object's elements.
recursive fn call_with_array(es: Es&, f: Val, this: Val, arr: i64) -> Val, bool {
    let base = es.sp;
    push(es, f); push(es, this);
    let n = es.objs[arr].el_len;
    for i in n {
        var v = el_get(es, arr, i);
        if v.k == VK_HOLE { v = v_undef(); }
        push(es, v);
    }
    return call_at(es, base + 2, n);
}
// Invoke callee at stack[argbase-2] with this at [argbase-1]; pops all.
recursive fn call_at(es: Es&, argbase: i64, argc: i64) -> Val, bool {
    let ok = invoke(es, argbase, argc, false, v_undef());
    if !ok { es.sp = argbase - 2; return v_undef(), false; }
    let r = pop(es);
    return r, true;
}
recursive fn construct_at(es: Es&, argbase: i64, argc: i64, newtarget: Val) -> Val, bool {
    let ok = invoke(es, argbase, argc, true, newtarget);
    if !ok { es.sp = argbase - 2; return v_undef(), false; }
    return pop(es), true;
}

// Ordinary object creation from constructor's prototype.
recursive fn ordinary_create_from(es: Es&, newtarget: Val, fallback: i64, cls: i64) -> i64, bool {
    var proto = fallback;
    if newtarget.k == VK_OBJ {
        let pv, ok = get(es, newtarget, A_PROTOTYPE);
        if !ok { return -1, false; }
        if pv.k == VK_OBJ { proto = pv.r; }
    }
    return obj_new(es, proto, cls), true;
}

// Set up a bytecode frame for function object f (stack layout ready).
recursive fn enter_frame(es: Es&, f: i64, argbase: i64, argc: i64, construct: bool, newtarget: Val, stop: bool) -> bool {
    let t = es.objs[f].a;
    let tm = es.tmpls[t];
    // A user callback during the first frame's setup makes that result
    // unsuitable as a template for subsequent frames.
    if es.loading_prelude && !is_prelude(es, t) { es.seed_custom = true; }
    let env = env_new(es, es.objs[f].b, tm.nslots);
    let ev = es.envs[env].start;
    var thisv = es.stack[argbase - 1];
    if (tm.flags & TF_ARROW) == 0 {
        if construct {
            if (tm.flags & TF_DERIVED) != 0 { thisv = v_tdz(); }
            else {
                let o, ok = ordinary_create_from(es, newtarget, P_OBJECT, OC_PLAIN);
                if !ok { return false; }
                thisv = v_obj(o);
            }
        } else if (tm.flags & TF_STRICT) == 0 && is_nullish(thisv) {
            thisv = v_obj(realm_this(es, es.objs[f].pv.r));
        }
        if tm.this_slot >= 0 { es.env_vals[ev + tm.this_slot] = thisv; }
        if tm.newtarget_slot >= 0 {
            if construct { es.env_vals[ev + tm.newtarget_slot] = newtarget; }
        }
        if tm.home_slot >= 0 && es.objs[f].c >= 0 { es.env_vals[ev + tm.home_slot] = v_obj(es.objs[f].c); }
        if tm.func_slot >= 0 { es.env_vals[ev + tm.func_slot] = v_obj(f); }
        if tm.args_slot >= 0 {
            let a = obj_new(es, P_OBJECT, OC_ARGUMENTS);
            el_reserve(es, a, argc);
            let s = es.objs[a].el_start;
            for i in argc { es.els[s + i] = es.stack[argbase + i]; }
            es.objs[a].el_len = argc;
            add_prop(es, a, A_LENGTH, v_int(argc), PF_HIDDEN);
            add_prop(es, a, key_sym(SYM_ITERATOR), get_from(es, P_ARRAY, key_sym(SYM_ITERATOR), v_undef()), PF_HIDDEN);
            es.env_vals[ev + tm.args_slot] = v_obj(a);
        }
    }
    if tm.self_slot >= 0 { es.env_vals[ev + tm.self_slot] = v_obj(f); }
    // env_new has already filled missing arguments with undefined.
    if tm.param_start >= 0 {
        for i in min(argc, tm.nparams) { es.env_vals[ev + tm.param_start + i] = es.stack[argbase + i]; }
    }
    if es.fp >= es.frames.len {
        es.frames.push(Frame { world: es.objs[f].pv.r, fobj: f, tmpl: t, pc: tm.code_start, base: es.sp, env: env, entry_env: env, argc: argc, args: argbase, hbase: es.hp, construct: construct, newtarget: newtarget, thisv: thisv, stop: stop });
    } else {
        es.frames[es.fp] = Frame { world: es.objs[f].pv.r, fobj: f, tmpl: t, pc: tm.code_start, base: es.sp, env: env, entry_env: env, argc: argc, args: argbase, hbase: es.hp, construct: construct, newtarget: newtarget, thisv: thisv, stop: stop };
    }
    es.fp += 1;
    if es.fp > es.max_call_stack_depth {
        es.fp -= 1;
        return throw_range(es, "Maximum call stack size exceeded");
    }
    return true;
}

// A native function returns into the callee slot that the VM already
// reserved. It may have grown the stack or invoked JavaScript in between.
recursive fn invoke_native(es: Es&, f: i64, base: i64, argc: i64, construct: bool, target: Val) -> bool {
    let v, ok = native_call(es, es.objs[f].a, f, es.stack[base - 1], base, argc, construct, target);
    es.sp = base - 2;
    if !ok { return false; }
    es.stack[es.sp] = v;
    es.sp += 1;
    return true;
}

// Generic invocation. On success leaves result at stack (sp = argbase-2 + 1).
recursive fn invoke(es: Es&, argbase: i64, argc: i64, construct: bool, newtarget: Val) -> bool {
    let fv = es.stack[argbase - 2];
    if fv.k != VK_OBJ || !es.objs[fv.r].callable {
        var b: u8[>..] = [];
        describe_for_error(es, fv, b);
        b.append(" is not a function");
        if construct { b.clear(); describe_for_error(es, fv, b); b.append(" is not a constructor"); }
        return throw_type(es, b[..]);
    }
    let f = fv.r;
    if construct && !es.objs[f].ctor {
        var b: u8[>..] = [];
        b.append("value is not a constructor");
        return throw_type(es, b[..]);
    }
    let cls = es.objs[f].cls;
    if cls == OC_FUNC {
        let tf = es.tmpls[es.objs[f].a].flags;
        if (tf & TF_CTOR) != 0 && !construct {
            return throw_type(es, "Class constructor cannot be invoked without 'new'");
        }
        if (tf & (TF_GEN | TF_ASYNC)) != 0 {
            return invoke_special(es, f, argbase, argc, tf);
        }
        if !construct && es.depth < 400 && try_leaf(es, es.objs[f].a, argbase, argc) { return true; }
        if !enter_frame(es, f, argbase, argc, construct, newtarget, true) { es.sp = argbase - 2; return false; }
        es.depth += 1;
        if es.depth > 400 {
            es.depth -= 1;
            es.fp -= 1;
            es.sp = argbase - 2;
            return throw_range(es, "Maximum call stack size exceeded");
        }
        let st = run(es, es.fp - 1);
        es.depth -= 1;
        return st == 0;
    }
    if cls == OC_NATIVE {
        return invoke_native(es, f, argbase, argc, construct, newtarget);
    }
    if cls == OC_BOUND {
        // rebuild args: target, boundThis, boundArgs..., args...
        let target = es.objs[f].a;
        let bs = es.objs[f].el_start;
        let bn = es.objs[f].el_len;
        // shift call args right by bn-1 slots, then lay out target, boundThis, boundArgs
        let shift = bn - 1;
        for i in shift { push(es, v_undef()); }
        var i = argc - 1;
        while i >= 0 { es.stack[argbase + shift + i] = es.stack[argbase + i]; i -= 1; }
        let nb = argbase - 2;
        es.stack[nb] = v_obj(target);
        es.stack[nb + 1] = es.els[bs];
        for j in 1..bn { es.stack[argbase + j - 1] = es.els[bs + j]; }
        es.sp = argbase + shift + argc;
        var nt = newtarget;
        if construct && nt.k == VK_OBJ && nt.r == f { nt = v_obj(target); }
        return invoke(es, nb + 2, bn - 1 + argc, construct, nt);
    }
    if cls == OC_PROXY {
        return proxy_call(es, f, argbase, argc, construct, newtarget);
    }
    return throw_type(es, "not a function");
}

// ---------------------------------------------------------------------------
// Generators and async functions

const GEN_START: i64 = 0;
const GEN_YIELD: i64 = 1;
const GEN_RUNNING: i64 = 2;
const GEN_DONE: i64 = 3;

// Save the top frame (index fi) as a suspended record.
fn suspend_frame(es: Es&, susp: i64) {
    let fi = es.fp - 1;
    let fr = es.frames[fi];
    let lo = fr.args - 2;
    let start = es.saved_stack.len;
    for i in lo..es.sp { es.saved_stack.push(es.stack[i]); }
    let hstart = es.saved_handlers.len;
    var hn = 0;
    var hp = fr.hbase;
    while hp < es.hp {
        let h = es.handlers[hp];
        es.saved_handlers.push(Handler { frame: 0, pc: h.pc, sp: h.sp - lo, env: h.env, is_catch: h.is_catch });
        hn += 1;
        hp += 1;
    }
    es.hp = fr.hbase;
    var f2 = fr;
    f2.base = fr.base - lo;
    f2.args = fr.args - lo;
    f2.stop = false;
    es.susp[susp].frame = f2;
    es.susp[susp].stack_start = start;
    es.susp[susp].stack_len = es.sp - lo;
    es.susp[susp].h_start = hstart;
    es.susp[susp].h_len = hn;
    es.sp = lo;
    es.fp -= 1;
}
// Restore a suspended frame on top of the stack with stop=true.
fn resume_frame(es: Es&, susp: i64) {
    let s = es.susp[susp];
    let lo = es.sp;
    for i in s.stack_len { push(es, es.saved_stack[s.stack_start + i]); }
    var f2 = s.frame;
    f2.base = f2.base + lo;
    f2.args = f2.args + lo;
    f2.stop = true;
    f2.hbase = es.hp;
    if es.fp >= es.frames.len { es.frames.push(f2); } else { es.frames[es.fp] = f2; }
    es.fp += 1;
    for i in s.h_len {
        let h = es.saved_handlers[s.h_start + i];
        let hh = Handler { frame: es.fp - 1, pc: h.pc, sp: h.sp + lo, env: h.env, is_catch: h.is_catch };
        if es.hp < es.handlers.len { es.handlers[es.hp] = hh; } else { es.handlers.push(hh); }
        es.hp += 1;
    }
    if s.stack_start + s.stack_len == es.saved_stack.len { es.saved_stack.resize(s.stack_start); }
    if s.h_start + s.h_len == es.saved_handlers.len { es.saved_handlers.resize(s.h_start); }
}

recursive fn invoke_special(es: Es&, f: i64, argbase: i64, argc: i64, tf: i64) -> bool {
    let sid = es.susp.len;
    es.susp.push(Suspended { frame: Frame { fobj: f, tmpl: 0, pc: 0, base: 0, env: 0, entry_env: 0, argc: 0, args: 0, hbase: 0 }, stack_start: 0, stack_len: 0, h_start: 0, h_len: 0 });
    if (tf & TF_GEN) != 0 {
        // generator: run prologue until GEN_START, then return generator object
        var proto = P_GENERATOR;
        if (tf & TF_ASYNC) != 0 { proto = P_ASYNC_GENERATOR; }
        let pv, ok0 = get_from(es, f, A_PROTOTYPE, v_obj(f));
        if !ok0 { es.sp = argbase - 2; return false; }
        if pv.k == VK_OBJ { proto = pv.r; }
        let g = obj_new(es, proto, OC_GENERATOR);
        es.objs[g].a = sid;
        if (tf & TF_ASYNC) != 0 { es.susp[sid].async_gen = true; }
        if !enter_frame(es, f, argbase, argc, false, v_undef(), true) { es.sp = argbase - 2; return false; }
        es.frames[es.fp - 1].gen = sid;
        let st = run(es, es.fp - 1);
        if st == 1 { return false; }
        // suspended at GEN_START
        es.susp[sid].state = GEN_START;
        es.sp = argbase - 2;
        push(es, v_obj(g));
        return true;
    }
    // async function
    let pr = promise_new(es);
    es.susp[sid].promise = pr;
    if !enter_frame(es, f, argbase, argc, false, v_undef(), true) {
        let e = es.exc;
        promise_reject(es, pr, e);
        es.sp = argbase - 2;
        push(es, v_obj(pr));
        return true;
    }
    es.frames[es.fp - 1].gen = sid;
    es.susp[sid].state = GEN_RUNNING;
    let st = run(es, es.fp - 1);
    if st == 0 {
        let v = pop(es);
        es.susp[sid].state = GEN_DONE;
        promise_resolve_val(es, pr, v);
    } else if st == 1 {
        es.susp[sid].state = GEN_DONE;
        let e = es.exc;
        promise_reject(es, pr, e);
    }
    es.sp = argbase - 2;
    push(es, v_obj(pr));
    return true;
}

// A return() completion that reached the generator's edge is a normal return.
fn finish_return(es: Es&, sid: i64, st: i64) -> i64 {
    if st != 1 || es.exc.k != VK_RETSIG { return st; }
    push(es, es.susp[sid].ret);
    es.exc = v_undef();
    return 0;
}
// Resume a generator: mode 0 next, 1 throw, 2 return. Returns status
// (0 completed with value pushed, 1 threw, 2 yielded with value pushed).
recursive fn gen_resume(es: Es&, sid: i64, mode: i64, v: Val) -> i64 {
    let state = es.susp[sid].state;
    if state == GEN_RUNNING { throw_type(es, "Generator is already running"); return 1; }
    if state == GEN_DONE {
        if mode == 1 { es.exc = v; return 1; }
        if mode == 2 { push(es, v); return 0; }
        push(es, v_undef());
        return 0;
    }
    if state == GEN_START && mode != 0 {
        es.susp[sid].state = GEN_DONE;
        if mode == 1 { es.exc = v; return 1; }
        push(es, v);
        return 0;
    }
    resume_frame(es, sid);
    es.susp[sid].state = GEN_RUNNING;
    let fi = es.fp - 1;
    es.frames[fi].gen = sid;
    if state == GEN_YIELD || mode != 0 {
        if mode == 0 { push(es, v); }
        else if mode == 1 {
            es.exc = v;
            es.frames[fi].pc = -1 - es.frames[fi].pc; // signal throw at resume
        } else {
            // return: unwind through finally blocks only
            es.susp[sid].ret = v;
            es.exc = Val { k: VK_RETSIG, r: sid as i32, n: 0.0 };
            es.frames[fi].pc = -1 - es.frames[fi].pc;
        }
    }
    var st = run(es, fi);
    st = finish_return(es, sid, st);
    if st != 2 && st != 3 { es.susp[sid].state = GEN_DONE; }
    return st;
}

// ---------------------------------------------------------------------------
// Promises

const PS_PENDING: i64 = 0;
const PS_FULFILLED: i64 = 1;
const PS_REJECTED: i64 = 2;
// reaction kinds
const RK_FULFILL: i64 = 0;
const RK_REJECT: i64 = 1;
const RK_AWAIT: i64 = 2;      // cap = susp id
// job kinds
const JOB_REACTION: i64 = 0;  // a handler, b argument, c derived promise (obj) or undefined, d kind
const JOB_THENABLE: i64 = 1;  // a promise, b thenable, c then
const JOB_AWAIT: i64 = 2;     // d susp id, a value, b ok flag (bool)
const JOB_CALLBACK: i64 = 3;  // a fn, b arg

fn promise_new(es: Es&) -> i64 {
    let o = obj_new(es, P_PROMISE, OC_PROMISE);
    var r = es.free_promise;
    if r >= 0 {
        es.free_promise = es.promises[r].first;
        es.promises[r] = PromiseRec {};
    } else {
        r = es.promises.len;
        es.promises.push(PromiseRec {});
    }
    es.objs[o].a = r;
    return o;
}
fn promise_state(es: const Es&, p: i64) -> i64 { return es.promises[es.objs[p].a].state; }

fn enqueue(es: Es&, j: Job) {
    var job = j;
    job.async_context = es.async_context;
    es.jobs.push(job);
}

// Enqueued jobs own their arguments. The old reaction list is no
// longer reachable once the jobs have been copied to the queue.
fn release_reactions(es: Es&, rec: i64) {
    var r = es.promises[rec].first;
    while r >= 0 {
        let next = es.reactions[r].next;
        es.reactions[r] = Reaction { kind: -1, cap: -1, handler: v_undef(), next: es.free_reaction };
        es.free_reaction = r;
        r = next;
    }
    es.promises[rec].first = -1;
    es.promises[rec].last = -1;
}
fn trigger_reactions(es: Es&, p: i64) {
    let rec = es.objs[p].a;
    let st = es.promises[rec].state;
    let v = es.promises[rec].value;
    var r = es.promises[rec].first;
    while r >= 0 {
        let re = es.reactions[r];
        if re.kind == RK_AWAIT {
            var okv = v_bool(st == PS_FULFILLED);
            es.jobs.push(Job { async_context: re.async_context, kind: JOB_AWAIT, a: v, b: okv, c: v_undef(), d: re.cap });
        } else if (re.kind == RK_FULFILL && st == PS_FULFILLED) || (re.kind == RK_REJECT && st == PS_REJECTED) {
            var kind: i64 = 0;
            if st == PS_REJECTED { kind = 1; }
            es.jobs.push(Job { async_context: re.async_context, kind: JOB_REACTION, a: re.handler, b: v, c: v_obj(re.cap), d: kind });
        }
        r = re.next;
    }
    release_reactions(es, rec);
}
fn promise_settle(es: Es&, p: i64, st: i64, v: Val) {
    let rec = es.objs[p].a;
    if es.promises[rec].state != PS_PENDING { return; }
    es.promises[rec].state = st;
    es.promises[rec].value = v;
    if st == PS_REJECTED && !es.promises[rec].handled { es.rejects.push(p); }
    trigger_reactions(es, p);
}
fn promise_reject(es: Es&, p: i64, v: Val) { promise_settle(es, p, PS_REJECTED, v); }
fn promise_fulfill(es: Es&, p: i64, v: Val) { promise_settle(es, p, PS_FULFILLED, v); }

// Resolve a promise with a value (handles thenables).
recursive fn promise_resolve_val(es: Es&, p: i64, v: Val) {
    if v.k == VK_OBJ && v.r == p {
        let e = make_error(es, P_TYPE_ERROR, "Chaining cycle detected for promise");
        promise_reject(es, p, e);
        return;
    }
    if v.k != VK_OBJ { promise_fulfill(es, p, v); return; }
    let then, ok = get(es, v, A_THEN);
    if !ok { let e = es.exc; promise_reject(es, p, e); return; }
    if !is_callable(es, then) { promise_fulfill(es, p, v); return; }
    enqueue(es, Job { kind: JOB_THENABLE, a: v_obj(p), b: v, c: then });
}

fn add_reaction(es: Es&, p: i64, kind: i64, cap: i64, handler: Val) {
    let rec = es.objs[p].a;
    let reaction = Reaction { async_context: es.async_context, kind: kind, cap: cap, handler: handler };
    var id = es.free_reaction;
    if id >= 0 {
        es.free_reaction = es.reactions[id].next;
        es.reactions[id] = reaction;
    } else {
        id = es.reactions.len;
        es.reactions.push(reaction);
    }
    let last = es.promises[rec].last;
    if last >= 0 { es.reactions[last].next = id; } else { es.promises[rec].first = id; }
    es.promises[rec].last = id;
}

// promise.then(onF, onR) -> derived promise
recursive fn promise_then(es: Es&, p: i64, onf: Val, onr: Val, derived: i64) {
    let rec = es.objs[p].a;
    es.promises[rec].handled = true;
    let st = es.promises[rec].state;
    if st == PS_PENDING {
        add_reaction(es, p, RK_FULFILL, derived, onf);
        add_reaction(es, p, RK_REJECT, derived, onr);
        return;
    }
    let v = es.promises[rec].value;
    if st == PS_FULFILLED {
        enqueue(es, Job { kind: JOB_REACTION, a: onf, b: v, c: v_obj(derived), d: 0 });
    } else {
        enqueue(es, Job { kind: JOB_REACTION, a: onr, b: v, c: v_obj(derived), d: 1 });
    }
}

// Coerce a value to a promise (PromiseResolve with %Promise%).
recursive fn to_promise(es: Es&, v: Val) -> i64 {
    if v.k == VK_OBJ && es.objs[v.r].cls == OC_PROMISE && es.objs[v.r].proto == P_PROMISE { return v.r; }
    let p = promise_new(es);
    promise_resolve_val(es, p, v);
    return p;
}

// Resolving functions for a promise: native ids with shared "already" record.
recursive fn resolving_functions(es: Es&, p: i64) -> i64, i64 {
    let rec = obj_new(es, -1, OC_PLAIN);
    es.objs[rec].a = 0;
    let res = make_native_anon(es, NATIVE_RESOLVE_FN, 1);
    es.objs[res].b = p;
    es.objs[res].d = rec;
    let rej = make_native_anon(es, NATIVE_REJECT_FN, 1);
    es.objs[rej].b = p;
    es.objs[rej].d = rec;
    return res, rej;
}

// Run one job.
recursive fn run_job(es: Es&, j: Job) {
    if j.kind == JOB_REACTION {
        var derived: i64 = -1;
        if j.c.k == VK_OBJ { derived = j.c.r; }
        if !is_callable(es, j.a) {
            if derived >= 0 {
                if j.d == 0 { promise_resolve_val(es, derived, j.b); } else { promise_reject(es, derived, j.b); }
            }
            return;
        }
        let r, ok = call1(es, j.a, v_undef(), j.b);
        if derived < 0 { return; }
        if ok {
            if es.objs[derived].cls == OC_PROMISE { promise_resolve_val(es, derived, r); }
            else { capability_settle(es, derived, true, r); }
        } else {
            let e = es.exc;
            if es.objs[derived].cls == OC_PROMISE { promise_reject(es, derived, e); }
            else { capability_settle(es, derived, false, e); }
        }
        return;
    }
    if j.kind == JOB_THENABLE {
        let p = j.a.r;
        let res, rej = resolving_functions(es, p);
        let r, ok = call2(es, j.c, j.b, v_obj(res), v_obj(rej));
        if !ok {
            let e = es.exc;
            if es.objs[es.objs[res].d].a == 0 {
                es.objs[es.objs[res].d].a = 1;
                promise_reject(es, p, e);
            }
        }
        return;
    }
    if j.kind == JOB_AWAIT {
        async_resume(es, j.d, j.a, j.b.r != 0);
        return;
    }
    if j.kind == JOB_CALLBACK {
        let r, ok = call1(es, j.a, v_undef(), j.b);
        if !ok { let e = es.exc; host_report(es, e); }
        return;
    }
}
// Non-promise capability objects: {promise, resolve, reject} plain objects.
recursive fn capability_settle(es: Es&, cap: i64, fulfilled: bool, v: Val) {
    var name = A_REJECT_KEY;
    if fulfilled { name = A_RESOLVE_KEY; }
    let f, ok = get_from(es, cap, name, v_obj(cap));
    if ok && is_callable(es, f) { call1(es, f, v_undef(), v); }
}
var A_RESOLVE_KEY: i64 = -1;
var A_REJECT_KEY: i64 = -1;

recursive fn run_microtasks(es: Es&) {
    if es.in_jobs { return; }
    es.in_jobs = true;
    while es.job_head < es.jobs.len {
        if es.fuel == 0 { es.jobs.clear(); es.job_head = 0; break; }
        if es.fuel > 0 { es.fuel -= 1; }
        let j = es.jobs[es.job_head];
        es.job_head += 1;
        let previous = es.async_context;
        es.async_context = j.async_context;
        run_job(es, j);
        es.async_context = previous;
        if es.job_head == es.jobs.len { es.jobs.clear(); es.job_head = 0; }
    }
    es.in_jobs = false;
}

// Await: suspend the current async frame (top) on value v.
recursive fn async_await(es: Es&, v: Val) {
    let fi = es.fp - 1;
    let sid = es.frames[fi].gen;
    let p = to_promise(es, v);
    es.promises[es.objs[p].a].handled = true;
    suspend_frame(es, sid);
    es.susp[sid].state = GEN_YIELD;
    add_reaction_await(es, p, sid);
}
fn add_reaction_await(es: Es&, p: i64, sid: i64) {
    let rec = es.objs[p].a;
    let st = es.promises[rec].state;
    if st == PS_PENDING { add_reaction(es, p, RK_AWAIT, sid, v_undef()); return; }
    enqueue(es, Job { kind: JOB_AWAIT, a: es.promises[rec].value, b: v_bool(st == PS_FULFILLED), c: v_undef(), d: sid });
}

recursive fn async_resume(es: Es&, sid: i64, v: Val, ok: bool) {
    if es.susp[sid].async_gen {
        async_gen_resume_await(es, sid, v, ok);
        return;
    }
    let base_sp = es.sp;
    resume_frame(es, sid);
    es.susp[sid].state = GEN_RUNNING;
    let fi = es.fp - 1;
    es.frames[fi].gen = sid;
    if ok { push(es, v); } else { es.exc = v; es.frames[fi].pc = -1 - es.frames[fi].pc; }
    let st = run(es, fi);
    let pr = es.susp[sid].promise;
    if st == 0 {
        let r = pop(es);
        es.susp[sid].state = GEN_DONE;
        promise_resolve_val(es, pr, r);
    } else if st == 1 {
        es.susp[sid].state = GEN_DONE;
        let e = es.exc;
        promise_reject(es, pr, e);
    }
    es.sp = base_sp;
}

// ---------------------------------------------------------------------------
// Async generators (simplified: requests queue in order)


recursive fn async_gen_enqueue(es: Es&, g: i64, mode: i64, v: Val) -> i64 {
    let sid = es.objs[g].a;
    let pr = promise_new(es);
    // store request as a small array object [mode, value, promise]
    let req = array_new(es);
    el_push(es, req, v_int(mode));
    el_push(es, req, v);
    el_push(es, req, v_obj(pr));
    if es.susp[sid].queue_first < 0 {
        let q = array_new(es);
        es.susp[sid].queue_first = q;
    }
    el_push(es, es.susp[sid].queue_first, v_obj(req));
    if es.susp[sid].state != GEN_RUNNING && es.susp[sid].promise < 0 {
        async_gen_drain(es, sid);
    }
    return pr;
}
recursive fn async_gen_drain(es: Es&, sid: i64) {
    loop {
        let q = es.susp[sid].queue_first;
        if q < 0 { return; }
        var head = es.objs[q].d;
        if head < 0 { head = 0; }
        if head >= es.objs[q].el_len { return; }
        if es.susp[sid].state == GEN_RUNNING || es.susp[sid].promise >= 0 { return; }
        let req = es.els[es.objs[q].el_start + head].r;
        let mode = es.els[es.objs[req].el_start].n as! i64;
        let v = es.els[es.objs[req].el_start + 1];
        let pr = es.els[es.objs[req].el_start + 2].r;
        es.objs[q].d = head + 1;
        es.susp[sid].promise = pr;
        let base_sp = es.sp;
        let st = gen_resume(es, sid, mode, v);
        async_gen_after(es, sid, st, base_sp);
    }
}
recursive fn async_gen_after(es: Es&, sid: i64, st: i64, base_sp: i64) {
    let pr = es.susp[sid].promise;
    if st == 3 { es.sp = base_sp; return; } // awaiting
    if st == 2 {
        let v = pop(es);
        if pr >= 0 { promise_resolve_val(es, pr, iter_result(es, v, false)); }
    } else if st == 0 {
        let v = pop(es);
        if pr >= 0 { promise_resolve_val(es, pr, iter_result(es, v, true)); }
    } else {
        let e = es.exc;
        if pr >= 0 { promise_reject(es, pr, e); }
    }
    es.susp[sid].promise = -1;
    es.sp = base_sp;
}
recursive fn async_gen_resume_await(es: Es&, sid: i64, v: Val, ok: bool) {
    let base_sp = es.sp;
    resume_frame(es, sid);
    es.susp[sid].state = GEN_RUNNING;
    let fi = es.fp - 1;
    es.frames[fi].gen = sid;
    if ok { push(es, v); } else { es.exc = v; es.frames[fi].pc = -1 - es.frames[fi].pc; }
    var st = run(es, fi);
    st = finish_return(es, sid, st);
    if st != 2 && st != 3 { es.susp[sid].state = GEN_DONE; }
    if st == 2 { es.susp[sid].state = GEN_YIELD; }
    async_gen_after(es, sid, st, base_sp);
    async_gen_drain(es, sid);
}

fn iter_result(es: Es&, v: Val, done: bool) -> Val {
    let o = plain_obj(es);
    add_prop(es, o, A_VALUE, v, PF_DEFAULT);
    add_prop(es, o, A_DONE, v_bool(done), PF_DEFAULT);
    return v_obj(o);
}

// ---------------------------------------------------------------------------
// Iteration helpers

// GetIterator: returns iterator object and next method.
recursive fn get_iterator(es: Es&, v: Val) -> Val, Val, bool {
    if v.k == VK_OBJ && es.objs[v.r].cls == OC_ARRAY && array_iter_pristine(es, v.r) {
        let it = obj_new(es, P_ARRAY_ITER, OC_ITER);
        es.objs[it].a = ITK_ARRAY_VALUES;
        es.objs[it].b = v.r;
        es.objs[it].c = 0;
        return v_obj(it), v_obj(NATIVE_ITER_NEXT_OBJ), true;
    }
    let m, ok = get(es, v, key_sym(SYM_ITERATOR));
    if !ok { return v_undef(), v_undef(), false; }
    return iterator_from_method(es, v, m);
}
recursive fn iterator_from_method(es: Es&, v: Val, m: Val) -> Val, Val, bool {
    if !is_callable(es, m) {
        var b: u8[>..] = [];
        describe_for_error(es, v, b);
        b.append(" is not iterable");
        throw_type(es, b[..]);
        return v_undef(), v_undef(), false;
    }
    let it, ok2 = call0(es, m, v);
    if !ok2 { return v_undef(), v_undef(), false; }
    if it.k != VK_OBJ { throw_type(es, "Result of the Symbol.iterator method is not an object"); return v_undef(), v_undef(), false; }
    let nx, ok3 = get(es, it, A_NEXT);
    if !ok3 { return v_undef(), v_undef(), false; }
    return it, nx, true;
}
var NATIVE_ITER_NEXT_OBJ: i64 = -1;
var ARRAY_VALUES_FN: i64 = -1;
fn array_iter_pristine(es: Es&, a: i64) -> bool {
    if es.objs[a].proto != P_ARRAY { return false; }
    if es.objs[a].count > 0 && own_prop(es, a, key_sym(SYM_ITERATOR)) >= 0 { return false; }
    let p = own_prop(es, P_ARRAY, key_sym(SYM_ITERATOR));
    return p >= 0 && es.props[p].v.k == VK_OBJ && es.props[p].v.r == ARRAY_VALUES_FN;
}

recursive fn get_async_iterator(es: Es&, v: Val) -> Val, Val, bool {
    let m, ok = get(es, v, key_sym(SYM_ASYNC_ITERATOR));
    if !ok { return v_undef(), v_undef(), false; }
    if is_nullish(m) { return get_iterator(es, v); }
    let it, ok2 = call0(es, m, v);
    if !ok2 { return v_undef(), v_undef(), false; }
    let nx, ok3 = get(es, it, A_NEXT);
    if !ok3 { return v_undef(), v_undef(), false; }
    return it, nx, true;
}

const ITK_ARRAY_VALUES: i64 = 0;
const ITK_ARRAY_KEYS: i64 = 1;
const ITK_ARRAY_ENTRIES: i64 = 2;
const ITK_MAP_ENTRIES: i64 = 3;
const ITK_MAP_KEYS: i64 = 4;
const ITK_MAP_VALUES: i64 = 5;
const ITK_SET_VALUES: i64 = 6;
const ITK_SET_ENTRIES: i64 = 7;
const ITK_STRING: i64 = 8;
const ITK_REGEXP: i64 = 9;
const ITK_DONE: i64 = 99;

// Step a built-in iterator: returns value, done, ok.
recursive fn builtin_iter_step(es: Es&, it: i64) -> Val, bool, bool {
    let kind = es.objs[it].a;
    if kind == ITK_DONE { return v_undef(), true, true; }
    if kind <= ITK_ARRAY_ENTRIES {
        let target = es.objs[it].b;
        let i = es.objs[it].c;
        var len: i64 = 0;
        if has_elements(es, target) && es.objs[target].cls == OC_ARRAY { len = es.objs[target].el_len; }
        else {
            let lv, ok = get_from(es, target, A_LENGTH, v_obj(target));
            if !ok { return v_undef(), true, false; }
            let ln, ok2 = to_number(es, lv);
            if !ok2 { return v_undef(), true, false; }
            len = ln as! i64;
        }
        if i >= len { es.objs[it].a = ITK_DONE; return v_undef(), true, true; }
        es.objs[it].c = i + 1;
        if kind == ITK_ARRAY_KEYS { return v_int(i), false, true; }
        let v, ok = get_index(es, v_obj(target), i as f64);
        if !ok { return v_undef(), true, false; }
        if kind == ITK_ARRAY_VALUES { return v, false, true; }
        let pair = array_new(es);
        el_push(es, pair, v_int(i));
        el_push(es, pair, v);
        return v_obj(pair), false, true;
    }
    if kind >= ITK_MAP_ENTRIES && kind <= ITK_SET_ENTRIES {
        let tab = es.objs[it].b;
        var e = es.objs[it].c;
        if e == -2 { e = es.maptabs[tab].first; }
        else if e >= 0 { e = es.mapents[e].next; }
        else { es.objs[it].a = ITK_DONE; return v_undef(), true, true; }
        while e >= 0 && !es.mapents[e].live { e = es.mapents[e].next; }
        if e < 0 { es.objs[it].a = ITK_DONE; es.objs[it].c = -1; return v_undef(), true, true; }
        es.objs[it].c = e;
        let ent = es.mapents[e];
        if kind == ITK_MAP_KEYS || kind == ITK_SET_VALUES { return ent.key, false, true; }
        if kind == ITK_MAP_VALUES { return ent.v, false, true; }
        let pair = array_new(es);
        el_push(es, pair, ent.key);
        if kind == ITK_SET_ENTRIES { el_push(es, pair, ent.key); } else { el_push(es, pair, ent.v); }
        return v_obj(pair), false, true;
    }
    if kind == ITK_STRING {
        let s = es.objs[it].b;
        let i = es.objs[it].c;
        let len = es.strs[s].len;
        if i >= len { es.objs[it].a = ITK_DONE; return v_undef(), true, true; }
        var n = 1;
        let u = es.units[es.strs[s].start + i];
        if u >= 0xD800 && u < 0xDC00 && i + 1 < len {
            let u2 = es.units[es.strs[s].start + i + 1];
            if u2 >= 0xDC00 && u2 < 0xE000 { n = 2; }
        }
        es.objs[it].c = i + n;
        return v_str(str_slice(es, s, i, i + n)), false, true;
    }
    if kind == ITK_REGEXP {
        return regexp_iter_step(es, it);
    }
    return v_undef(), true, true;
}

// Step an iterator record: value, done, ok.
recursive fn iter_step(es: Es&, it: Val, nx: Val) -> Val, bool, bool {
    if nx.k == VK_OBJ && nx.r == NATIVE_ITER_NEXT_OBJ && it.k == VK_OBJ && es.objs[it.r].cls == OC_ITER {
        return builtin_iter_step(es, it.r);
    }
    if it.k == VK_OBJ && es.objs[it.r].cls == OC_GENERATOR && nx.k == VK_OBJ && nx.r == NATIVE_GEN_NEXT_OBJ && !es.susp[es.objs[it.r].a].async_gen {
        let base = es.sp;
        let st = gen_resume(es, es.objs[it.r].a, 0, v_undef());
        if st == 1 { es.sp = base; return v_undef(), true, false; }
        let v = pop(es);
        es.sp = base;
        if st == 2 { return v, false, true; }
        return v_undef(), true, true;
    }
    let r, ok = call0(es, nx, it);
    if !ok { return v_undef(), true, false; }
    if r.k != VK_OBJ { throw_type(es, "Iterator result is not an object"); return v_undef(), true, false; }
    let d, ok2 = get(es, r, A_DONE);
    if !ok2 { return v_undef(), true, false; }
    if truthy(es, d) { return v_undef(), true, true; }
    let v, ok3 = get(es, r, A_VALUE);
    if !ok3 { return v_undef(), true, false; }
    return v, false, true;
}
var NATIVE_GEN_NEXT_OBJ: i64 = -1;

recursive fn iter_close(es: Es&, it: Val) -> bool {
    if it.k != VK_OBJ { return true; }
    let cls = es.objs[it.r].cls;
    if cls == OC_ITER { es.objs[it.r].a = ITK_DONE; return true; }
    let m, ok = get(es, it, A_RETURN);
    if !ok { return false; }
    if !is_callable(es, m) { return true; }
    let r, ok2 = call0(es, m, it);
    return ok2;
}

// Collect an iterable into a new array.
recursive fn iterable_to_array(es: Es&, v: Val) -> i64, bool {
    if v.k == VK_OBJ && es.objs[v.r].cls == OC_ARRAY && array_iter_pristine(es, v.r) {
        let src = v.r;
        let a = array_new(es);
        let n = es.objs[src].el_len;
        // Copy the physical span, including relative page offsets. Array
        // iteration converts missing elements to explicit undefined.
        let count = min(n, es.objs[src].el_cap);
        el_reserve(es, a, count);
        if count < n { es.objs[a].el_cap = count; }
        let ds = es.objs[a].el_start;
        let ss = es.objs[src].el_start;
        for i in count {
            var x = es.els[ss + i];
            if x.k == VK_HOLE { x = v_undef(); }
            es.els[ds + i] = x;
        }
        es.objs[a].el_len = n;
        return a, true;
    }
    let it, nx, ok = get_iterator(es, v);
    if !ok { return -1, false; }
    return collect_iterator(es, it, nx);
}
recursive fn collect_iterator(es: Es&, it: Val, nx: Val) -> i64, bool {
    let a = array_new(es);
    loop {
        if !charge_step(es) { return -1, false; }
        let x, done, ok2 = iter_step(es, it, nx);
        if !ok2 { return -1, false; }
        if done { break; }
        el_push(es, a, x);
    }
    return a, true;
}

// ---------------------------------------------------------------------------
// Operators

// A decimal string created by JS addition, interpolation or String() is
// temporary unless retained, interned as a key or reused from the cache.
recursive fn js_conversion_text(es: Es&, v: Val) -> i64, bool {
    if v.k != VK_NUM || es.gc_floor == 0 { return to_string(es, v); }
    return number_text(es, v.n, true), true;
}
recursive fn op_add(es: Es&, a: Val, b: Val) -> Val, bool {
    if a.k == VK_NUM && b.k == VK_NUM { return v_num(a.n + b.n), true; }
    if a.k == VK_STR && b.k == VK_STR { return v_str(str_concat(es, a.r, b.r)), true; }
    let pa, ok1 = to_primitive(es, a, 0);
    if !ok1 { return v_undef(), false; }
    let pb, ok2 = to_primitive(es, b, 0);
    if !ok2 { return v_undef(), false; }
    if pa.k == VK_STR || pb.k == VK_STR {
        let sa, ok3 = js_conversion_text(es, pa);
        if !ok3 { return v_undef(), false; }
        let sb, ok4 = js_conversion_text(es, pb);
        if !ok4 { return v_undef(), false; }
        return v_str(str_concat(es, sa, sb)), true;
    }
    if pa.k == VK_BIG && pb.k == VK_BIG { return big_add(es, pa.r, pb.r, false), true; }
    if pa.k == VK_BIG || pb.k == VK_BIG { throw_type(es, MIX_ERROR); return v_undef(), false; }
    let na, ok5 = to_number(es, pa);
    if !ok5 { return v_undef(), false; }
    let nb, ok6 = to_number(es, pb);
    if !ok6 { return v_undef(), false; }
    return v_num(na + nb), true;
}

fn fmod(a: f64, b: f64) -> f64 {
    if b == 0.0 || a != a || b != b || a - a != 0.0 { return 0.0 / 0.0; }
    if b - b != 0.0 { return a; }
    if a == 0.0 { return a; }
    var x = abs_f(a);
    let y = abs_f(b);
    if x < 9007199254740992.0 && y < 9007199254740992.0 && trunc_f(x) == x && trunc_f(y) == y {
        let r = (x as! i64) % (y as! i64);
        x = r as f64;
    } else {
        // long division: each difference is exact
        let half = x * 0.5;
        var t = y;
        while t <= half { t *= 2.0; }
        while t >= y {
            if x >= t { x -= t; }
            t *= 0.5;
        }
    }
    if a < 0.0 { return -x; }
    return x;
}
fn abs_f(x: f64) -> f64 { if x < 0.0 { return -x; } return x; }

// A number or a BigInt.
recursive fn to_numeric(es: Es&, v: Val) -> Val, bool {
    if v.k == VK_NUM || v.k == VK_BIG { return v, true; }
    let p, ok = to_primitive(es, v, 1);
    if !ok { return v_undef(), false; }
    if p.k == VK_BIG { return p, true; }
    let n, ok2 = to_number(es, p);
    return v_num(n), ok2;
}
fn big_arith(es: Es&, op: i64, a: i64, b: i64) -> Val, bool {
    match op {
        OP_SUB => { return big_add(es, a, b, true), true; },
        OP_MUL => { return big_mul(es, a, b), true; },
        OP_DIV, OP_MOD => {
            if big_zero(es, b) { throw_range(es, "Division by zero"); return v_undef(), false; }
            return big_div(es, a, b, op == OP_MOD), true;
        },
        OP_EXP => {
            if big_neg(es, b) { throw_range(es, "Exponent must be positive"); return v_undef(), false; }
            var n = big_to_num(es, b);
            if n > 1000000.0 { throw_range(es, "Maximum BigInt size exceeded"); return v_undef(), false; }
            var e = n as! i64;
            var base = a;
            var r = big_one(es);
            while e > 0 {
                if (e & 1) == 1 { let t = big_mul(es, r, base); r = t.r; }
                e = e >> 1;
                if e > 0 { let t = big_mul(es, base, base); base = t.r; }
            }
            return v_big(r), true;
        },
        OP_SHL, OP_SAR => {
            let n = big_to_num(es, b);
            if abs_f(n) > 1073741824.0 {
                if (op == OP_SHL) == (n > 0.0) && !big_zero(es, a) { throw_range(es, "Maximum BigInt size exceeded"); return v_undef(), false; }
                if big_neg(es, a) { return v_big(atom(es, "-1")), true; }
                return v_big(atom(es, "0")), true;
            }
            if op == OP_SHL { return big_shift(es, a, n as! i64), true; }
            return big_shift(es, a, -(n as! i64)), true;
        },
        OP_SHR => { throw_type(es, "BigInts have no unsigned right shift, use >> instead"); return v_undef(), false; },
        OP_BAND => { return big_bits(es, 0, a, b), true; },
        OP_BOR => { return big_bits(es, 1, a, b), true; },
        OP_BXOR => { return big_bits(es, 2, a, b), true; },
        _ => { return v_undef(), true; },
    }
}
recursive fn op_arith(es: Es&, op: i64, a: Val, b: Val) -> Val, bool {
    var x: f64 = 0.0;
    var y: f64 = 0.0;
    if a.k == VK_NUM && b.k == VK_NUM { x = a.n; y = b.n; }
    else {
        let pa, ok1 = to_numeric(es, a);
        if !ok1 { return v_undef(), false; }
        let pb, ok2 = to_numeric(es, b);
        if !ok2 { return v_undef(), false; }
        if pa.k == VK_BIG && pb.k == VK_BIG { let r, ok3 = big_arith(es, op, pa.r, pb.r); return r, ok3; }
        if pa.k == VK_BIG || pb.k == VK_BIG { throw_type(es, MIX_ERROR); return v_undef(), false; }
        x = pa.n; y = pb.n;
    }
    match op {
        OP_SUB => { return v_num(x - y), true; },
        OP_MUL => { return v_num(x * y), true; },
        OP_DIV => { return v_num(x / y), true; },
        OP_MOD => { return v_num(fmod(x, y)), true; },
        OP_EXP => { return v_num(js_pow(x, y)), true; },
        OP_SHL => { return v_int(to_int32((to_int32(x) << (to_uint32(y) & 31)) as f64)), true; },
        OP_SAR => { return v_int(to_int32(x) >> (to_uint32(y) & 31)), true; },
        OP_SHR => { return v_num((to_uint32(x) >> (to_uint32(y) & 31)) as f64), true; },
        OP_BAND => { return v_int(to_int32(x) & to_int32(y)), true; },
        OP_BOR => { return v_int(to_int32(x) | to_int32(y)), true; },
        OP_BXOR => { return v_int(to_int32(x) ^ to_int32(y)), true; },
        _ => { return v_undef(), true; },
    }
}
fn js_pow(x: f64, y: f64) -> f64 {
    if y != y { return 0.0 / 0.0; }
    if y == 0.0 { return 1.0; }
    return m_pow(x, y);
}

// Relational comparison a < b: returns 1 true, 0 false, -1 undefined (NaN).
recursive fn op_less(es: Es&, a: Val, b: Val, left_first: bool) -> i64, bool {
    var pa = a;
    var pb = b;
    if left_first {
        let x, ok = to_primitive(es, a, 1);
        if !ok { return 0, false; }
        let y, ok2 = to_primitive(es, b, 1);
        if !ok2 { return 0, false; }
        pa = x; pb = y;
    } else {
        let y, ok2 = to_primitive(es, b, 1);
        if !ok2 { return 0, false; }
        let x, ok = to_primitive(es, a, 1);
        if !ok { return 0, false; }
        pa = x; pb = y;
    }
    if pa.k == VK_STR && pb.k == VK_STR {
        if str_cmp(es, pa.r, pb.r) < 0 { return 1, true; }
        return 0, true;
    }
    if pa.k == VK_BIG || pb.k == VK_BIG {
        // strings beside a BigInt are read as one
        if pa.k == VK_STR { let s = big_parse(es, pa.r); if s < 0 { return -1, true; } pa = v_big(s); }
        if pb.k == VK_STR { let s = big_parse(es, pb.r); if s < 0 { return -1, true; } pb = v_big(s); }
        var c: i64 = 0;
        if pa.k == VK_BIG && pb.k == VK_BIG { c = big_compare(es, pa.r, pb.r); }
        else if pa.k == VK_BIG {
            let y, ok4 = to_number(es, pb);
            if !ok4 { return 0, false; }
            c = big_vs_num(es, pa.r, y);
        } else {
            let x, ok4 = to_number(es, pa);
            if !ok4 { return 0, false; }
            c = big_vs_num(es, pb.r, x);
            if c != 2 { c = -c; }
        }
        if c == 2 { return -1, true; }
        if c < 0 { return 1, true; }
        return 0, true;
    }
    let x, ok3 = to_number(es, pa);
    if !ok3 { return 0, false; }
    let y, ok4 = to_number(es, pb);
    if !ok4 { return 0, false; }
    if x != x || y != y { return -1, true; }
    if x < y { return 1, true; }
    return 0, true;
}

recursive fn op_compare(es: Es&, op: i64, a: Val, b: Val) -> Val, bool {
    if a.k == VK_NUM && b.k == VK_NUM {
        return v_bool(number_compare(op, a.n, b.n)), true;
    }
    if op == OP_LT {
        let r, ok = op_less(es, a, b, true);
        return v_bool(r == 1), ok;
    }
    if op == OP_GT {
        let r, ok = op_less(es, b, a, false);
        return v_bool(r == 1), ok;
    }
    if op == OP_LE {
        let r, ok = op_less(es, b, a, false);
        return v_bool(r == 0), ok;
    }
    let r, ok = op_less(es, a, b, true);
    return v_bool(r == 0), ok;
}

recursive fn ordinary_has_instance(es: Es&, c: Val, o: Val) -> bool, bool {
    if !is_callable(es, c) { return false, true; }
    if es.objs[c.r].cls == OC_BOUND {
        return instance_of(es, o, v_obj(es.objs[c.r].a));
    }
    if o.k != VK_OBJ { return false, true; }
    let pv, ok = get(es, c, A_PROTOTYPE);
    if !ok { return false, false; }
    if pv.k != VK_OBJ { throw_type(es, "Function has non-object prototype in instanceof check"); return false, false; }
    var x = es.objs[o.r].proto;
    var depth = 0;
    while x >= 0 && depth < 100000 {
        if x == pv.r { return true, true; }
        x = es.objs[x].proto;
        depth += 1;
    }
    return false, true;
}
recursive fn instance_of(es: Es&, o: Val, c: Val) -> bool, bool {
    if c.k != VK_OBJ { throw_type(es, "Right-hand side of 'instanceof' is not an object"); return false, false; }
    let h, ok = get(es, c, key_sym(SYM_HAS_INSTANCE));
    if !ok { return false, false; }
    if !is_nullish(h) && !(h.k == VK_OBJ && h.r == FN_HAS_INSTANCE_OBJ) {
        let r, ok2 = call1(es, h, c, o);
        if !ok2 { return false, false; }
        return truthy(es, r), true;
    }
    if !is_callable(es, c) { throw_type(es, "Right-hand side of 'instanceof' is not callable"); return false, false; }
    return ordinary_has_instance(es, c, o);
}
var FN_HAS_INSTANCE_OBJ: i64 = -1;

// ---------------------------------------------------------------------------
// for-in enumeration

recursive fn for_in_keys(es: Es&, v: Val) -> i64 {
    let a = array_new(es);
    if is_nullish(v) { return a; }
    let o0, ok = to_object(es, v);
    if !ok { return a; }
    // keys seen so far are tracked in es.ktmp above the mark
    let mark = es.ktmp.len;
    var o = o0;
    while o >= 0 {
        let st = es.ktmp.len;
        own_keys(es, o, true, false, false);
        let en = es.ktmp.len;
        for ki in st..en {
            let k = es.ktmp[ki];
            var dup = false;
            for j in mark..st { if es.ktmp[j] == k { dup = true; break; } }
            if !dup {
                for j in st..ki { if es.ktmp[j] == k { dup = true; break; } }
            }
            if dup { continue; }
            if own_enumerable(es, o, k) { el_push(es, a, v_str(k)); }
        }
        if es.objs[o].cls == OC_PROXY {
            let pv, ok2 = proxy_get_proto(es, o);
            o = -1;
            if ok2 && pv.k == VK_OBJ { o = pv.r; }
        } else { o = es.objs[o].proto; }
    }
    es.ktmp.resize(mark);
    return a;
}

// ---------------------------------------------------------------------------
// The interpreter loop. Returns 0 on return (value pushed), 1 on throw,
// 2 on yield/await suspension (value pushed for yield), 3 on await.

// Native loops can grow the heap without re-entering the interpreter.
inline fn charge_step(es: Es&) -> bool {
    if es.fuel < 0 { return true; }
    if es.fuel == 0 { return false; }
    if es.heap_limit > 0 && (es.fuel & 1023) == 0 && js_heap_bytes(es) > es.heap_limit {
        es.heap_exceeded = true;
        es.fuel = 0;
        return false;
    }
    es.fuel -= 1;
    return true;
}

// A combined instruction must leave the next budget or heap checkpoint
// to the main loop, including when a turn runs out of fuel mid-expression.
inline fn take_ops(es: Es&, count: i64) -> bool {
    if es.fuel < 0 { return true; }
    if (es.fuel & 1023) < count { return false; }
    es.fuel -= count;
    return true;
}

// A comparison often feeds a conditional jump. The short-circuit forms
// retain the boolean only on the taken path.
inline fn compare_result(es: Es&, pc: i64, base: i64, result: bool) -> i64 {
    let branch = es.code[pc];
    if branch < OP_JF || branch > OP_JT_KEEP || !take_ops(es, 1) {
        es.stack[es.sp - 1] = v_bool(result);
        return pc;
    }
    let taken = result == (branch == OP_JT || branch == OP_JT_KEEP);
    if taken && branch >= OP_JF_KEEP { es.stack[es.sp - 1] = v_bool(result); }
    else { es.sp -= 1; }
    if taken { return base + code_operand(es, pc + 1); }
    return pc + 2;
}

recursive fn run(es: Es&, floor: i64) -> i64 {
    var fi = es.fp - 1;
    var pc = es.frames[fi].pc;
    var env = es.frames[fi].env;
    var code_base = es.tmpls[es.frames[fi].tmpl].code_start;
    if pc < 0 {
        // resumed with throw
        pc = -1 - pc;
        es.frames[fi].pc = pc;
        if !unwind(es, floor) { return 1; }
        fi = es.fp - 1; pc = es.frames[fi].pc; env = es.frames[fi].env; code_base = es.tmpls[es.frames[fi].tmpl].code_start;
    }
    loop {
        // A depleted turn must leave the interpreter even when the
        // program catches ordinary exceptions. Restore the caller's frame.
        if !charge_step(es) {
            es.exc = v_str(atom(es, "worker execution budget exhausted"));
            let fr = es.frames[floor];
            es.sp = fr.args - 2;
            es.hp = fr.hbase;
            es.fp = floor;
            return 1;
        }
        var op = es.code[pc];
        pc += 1;
        // Run consecutive specialized loads and the following consumer in
        // one dispatch. Stop before budget/heap checkpoints. The consumer
        // still takes the ordinary accessor, proxy and exception paths.
        while op >= HOT_LOAD {
            var e = env;
            var hops = (op >> 12) & 7;
            while hops > 0 { e = es.envs[e].parent; hops -= 1; }
            push(es, es.env_vals[es.envs[e].start + (op & HOT_SLOT_MASK)]);
            pc += 2;
            if !take_ops(es, 1) { break; }
            op = es.code[pc];
            pc += 1;
        }
        if op >= HOT_LOAD { continue; }
        var ok = true;
        match op {
            OP_NOP => {},
            OP_UNDEF => { push(es, v_undef()); },
            OP_NULL => { push(es, v_null()); },
            OP_TRUE => { push(es, v_bool(true)); },
            OP_FALSE => { push(es, v_bool(false)); },
            OP_CONST => { push(es, es.consts[code_operand(es, pc)]); pc += 1; },
            OP_STR => { push(es, v_str(code_operand(es, pc))); pc += 1; },
            OP_POP => { es.sp -= 1; },
            OP_DUP => { push(es, es.stack[es.sp - 1]); },
            OP_DUP2 => { let a = es.stack[es.sp - 2]; let b = es.stack[es.sp - 1]; push(es, a); push(es, b); },
            OP_DUP3 => { let a = es.stack[es.sp - 3]; let b = es.stack[es.sp - 2]; let c = es.stack[es.sp - 1]; push(es, a); push(es, b); push(es, c); },
            OP_PICK => { let n = code_operand(es, pc); pc += 1; push(es, es.stack[es.sp - 1 - n]); },
            OP_SWAP => { let a = es.stack[es.sp - 1]; es.stack[es.sp - 1] = es.stack[es.sp - 2]; es.stack[es.sp - 2] = a; },
            OP_ROT3 => {
                let c = es.stack[es.sp - 1];
                es.stack[es.sp - 1] = es.stack[es.sp - 2];
                es.stack[es.sp - 2] = es.stack[es.sp - 3];
                es.stack[es.sp - 3] = c;
            },
            OP_ROT4 => {
                let d = es.stack[es.sp - 1];
                es.stack[es.sp - 1] = es.stack[es.sp - 2];
                es.stack[es.sp - 2] = es.stack[es.sp - 3];
                es.stack[es.sp - 3] = es.stack[es.sp - 4];
                es.stack[es.sp - 4] = d;
            },
            OP_ROT5 => {
                let e = es.stack[es.sp - 1];
                es.stack[es.sp - 1] = es.stack[es.sp - 2];
                es.stack[es.sp - 2] = es.stack[es.sp - 3];
                es.stack[es.sp - 3] = es.stack[es.sp - 4];
                es.stack[es.sp - 4] = es.stack[es.sp - 5];
                es.stack[es.sp - 5] = e;
            },
            OP_GET_VAR => {
                var e = env;
                let hops = code_operand(es, pc);
                let slot = code_operand(es, pc + 1);
                if es.tmpls[es.frames[fi].tmpl].tier == -1 { specialize_load(es, pc - 1, hops, slot); }
                var h = hops;
                while h > 0 { e = es.envs[e].parent; h -= 1; }
                push(es, es.env_vals[es.envs[e].start + slot]);
                pc += 2;
            },
            OP_GET_VAR_CHK => {
                var e = env;
                var h = code_operand(es, pc);
                while h > 0 { e = es.envs[e].parent; h -= 1; }
                let v = es.env_vals[es.envs[e].start + code_operand(es, pc + 1)];
                if v.k == VK_TDZ {
                    if code_operand(es, pc + 2) == A_THIS_PSEUDO { ok = throw_ref(es, "Must call super constructor in derived class before accessing 'this' or returning from derived constructor"); }
                    else { ok = throw_ref(es, "Cannot access variable before initialization"); }
                } else { push(es, v); }
                pc += 3;
            },
            OP_SET_VAR => {
                var e = env;
                var h = code_operand(es, pc);
                while h > 0 { e = es.envs[e].parent; h -= 1; }
                es.env_vals[es.envs[e].start + code_operand(es, pc + 1)] = es.stack[es.sp - 1];
                pc += 2;
                if es.code[pc] == OP_POP && take_ops(es, 1) { es.sp -= 1; pc += 1; }
            },
            OP_INIT_THIS => {
                var e = env;
                var h = code_operand(es, pc);
                while h > 0 { e = es.envs[e].parent; h -= 1; }
                let slot = es.envs[e].start + code_operand(es, pc + 1);
                if es.env_vals[slot].k != VK_TDZ { ok = throw_ref(es, "Super constructor may only be called once"); }
                else { es.env_vals[slot] = es.stack[es.sp - 1]; }
                pc += 2;
            },
            OP_GET_GLOBAL => {
                let name = code_operand(es, pc);
                pc += 1;
                let world = es.frames[fi].world;
                let global = realm_global(es, world);
                let wp = world_prop(es, world, name);
                let gl = es.global_lex.get(lex_key(world, name));
                if wp >= 0 { push(es, es.props[wp].v); }
                else if gl {
                    let v = es.env_vals[gl];
                    push(es, v);
                } else {
                    let p = own_prop(es, global, name);
                    if p >= 0 && (es.props[p].flags & PF_ACCESSOR) == 0 { push(es, es.props[p].v); }
                    else {
                        let found, ok2 = has_property(es, global, name);
                        if !ok2 { ok = false; }
                        else if !found { ok = throw_not_defined(es, name); }
                        else {
                            es.frames[fi].pc = pc;
                            let v, ok3 = get_from(es, global, name, v_obj(global));
                            if ok3 { push(es, v); } else { ok = false; }
                        }
                    }
                }
            },
            OP_TYPEOF_GLOBAL => {
                let name = code_operand(es, pc);
                pc += 1;
                let world = es.frames[fi].world;
                let global = realm_global(es, world);
                let gl = es.global_lex.get(lex_key(world, name));
                let wp = world_prop(es, world, name);
                if wp >= 0 { let v = es.props[wp].v; push(es, v_str(typeof_atom(es, v))); }
                else if gl {
                    let v = es.env_vals[gl];
                    push(es, v_str(typeof_atom(es, v)));
                } else {
                    es.frames[fi].pc = pc;
                    let v, ok2 = get_from(es, global, name, v_obj(global));
                    if ok2 { push(es, v_str(typeof_atom(es, v))); } else { ok = false; }
                }
            },
            OP_SET_GLOBAL => {
                let name = code_operand(es, pc);
                let mode = code_operand(es, pc + 1);
                pc += 2;
                let v = es.stack[es.sp - 1];
                let world = es.frames[fi].world;
                let global = realm_global(es, world);
                let lk = lex_key(world, name);
                let gl = es.global_lex.get(lk);
                let alone = es.realms[world >> 1].alone;
                if (world & 1) == 1 && (mode == 2 || own_prop(es, alone, name) >= 0 || (!es.global_lex.contains(lk) && own_prop(es, global, name) < 0)) {
                    put_prop(es, alone, name, v, PF_DEFAULT);
                } else if gl {
                    let slot: i64 = gl;
                    es.env_vals[slot] = v;
                } else if mode == 2 {
                    put_prop(es, global, name, v, PF_ENUM | PF_WRITE);
                } else {
                    let strict = (es.tmpls[es.frames[fi].tmpl].flags & TF_STRICT) != 0;
                    if strict && own(es, global, name) < 0 {
                        let found, ok2 = has_property(es, global, name);
                        if !found { ok = throw_not_defined(es, name); }
                    }
                    if ok {
                        es.frames[fi].pc = pc;
                        ok = set_on(es, global, name, v, v_obj(global));
                    }
                }
            },
            OP_DECL_GVAR => {
                let name = code_operand(es, pc);
                pc += 1;
                let world = es.frames[fi].world;
                let global = realm_global(es, world);
                if (world & 1) == 1 {
                    let alone = es.realms[world >> 1].alone;
                    if own_prop(es, alone, name) < 0 { add_prop(es, alone, name, v_undef(), PF_DEFAULT); }
                } else if own(es, global, name) < 0 && !es.global_lex.contains(lex_key(world, name)) {
                    add_prop(es, global, name, v_undef(), PF_ENUM | PF_WRITE);
                }
            },
            OP_DECL_GLEX => {
                let name = code_operand(es, pc);
                pc += 1;
                let v = pop(es);
                let world = es.frames[fi].world;
                let lk = lex_key(world, name);
                if (world & 1) == 1 { put_prop(es, es.realms[world >> 1].alone, name, v, PF_DEFAULT); }
                else if !es.global_lex.contains(lk) {
                    let slot = es.env_vals.len;
                    es.env_vals.push(v);
                    // Global slots share the lexical arena. Give them a root
                    // record so compaction can update the global index.
                    es.envs.push(Env { parent: -1, start: slot, len: 1, global_key: lk });
                    es.global_lex.insert(lk, slot);
                }
            },
            OP_DEL_VAR => {
                let name = code_operand(es, pc);
                pc += 1;
                let r = delete_prop(es, realm_global(es, es.frames[fi].world), name);
                push(es, v_bool(r));
            },
            OP_PUSH_ENV => {
                env = env_new(es, env, code_operand(es, pc));
                pc += 1;
            },
            OP_POP_ENV => { env = es.envs[env].parent; },
            OP_DROP_ENV => {
                let e = es.envs[env];
                if env == es.envs.len - 1 { es.env_vals.resize(e.start); es.envs.resize(env); }
                env = e.parent;
            },
            OP_COPY_ENV => { env = env_copy(es, env); },
            OP_THIS_GLOBAL => { push(es, v_obj(realm_this(es, es.frames[fi].world))); },
            OP_GET_PROP, OP_GET_METHOD, OP_GET_PROP_KEEP => {
                let key = code_operand(es, pc);
                pc += 1;
                let b = es.stack[es.sp - 1];
                var v = v_undef();
                var hit = false;
                if b.k == VK_OBJ && es.objs[b.r].cls == OC_PLAIN {
                    let p = cached_field(es, pc, b.r, key);
                    if p >= 0 && (es.props[p].flags & PF_ACCESSOR) == 0 { v = es.props[p].v; hit = true; }
                } else if key == A_LENGTH && b.k == VK_STR {
                    v = v_int(es.strs[b.r].len);
                    hit = true;
                } else if key == A_LENGTH && b.k == VK_OBJ && es.objs[b.r].cls == OC_ARRAY {
                    v = v_int(es.objs[b.r].el_len);
                    hit = true;
                }
                if !hit {
                    es.frames[fi].pc = pc;
                    let value, ok2 = get(es, b, key);
                    ok = ok2;
                    v = value;
                }
                if ok {
                    if op == OP_GET_PROP_KEEP { push(es, v); }
                    else {
                        es.stack[es.sp - 1] = v;
                        if op == OP_GET_METHOD { push(es, b); }
                    }
                }
            },
            OP_SET_PROP => {
                let key = code_operand(es, pc);
                pc += 1;
                let v = pop(es);
                let b = es.stack[es.sp - 1];
                es.frames[fi].pc = pc;
                es.set_failed = false;
                var p: i64 = -1;
                if b.k == VK_OBJ && es.objs[b.r].cls == OC_PLAIN { p = cached_field(es, pc, b.r, key); }
                if p >= 0 && (es.props[p].flags & (PF_WRITE | PF_ACCESSOR)) == PF_WRITE { es.props[p].v = v; }
                else {
                    ok = set(es, b, key, v);
                    if ok && es.set_failed { ok = set_failure(es, fi); }
                }
                es.stack[es.sp - 1] = v;
            },
            OP_GET_ELEM => {
                let k = pop(es);
                let b = es.stack[es.sp - 1];
                es.frames[fi].pc = pc;
                if k.k == VK_NUM {
                    let v, ok2 = get_index(es, b, k.n);
                    if ok2 { es.stack[es.sp - 1] = v; } else { ok = false; }
                } else {
                    let key, ok2 = to_key(es, k);
                    if !ok2 { ok = false; }
                    else {
                        let v, ok3 = get(es, b, key);
                        if ok3 { es.stack[es.sp - 1] = v; } else { ok = false; }
                    }
                }
            },
            OP_GET_ELEM_KEEP => {
                let k = pop(es);
                let b = es.stack[es.sp - 1];
                es.frames[fi].pc = pc;
                let key, ok2 = to_key(es, k);
                if !ok2 { ok = false; }
                else {
                    let v, ok3 = get(es, b, key);
                    if ok3 { push(es, v); } else { ok = false; }
                }
            },
            OP_SET_ELEM => {
                let v = pop(es);
                let k = pop(es);
                let b = es.stack[es.sp - 1];
                es.frames[fi].pc = pc;
                es.set_failed = false;
                if k.k == VK_NUM { ok = set_index(es, b, k.n, v); }
                else {
                    let key, ok2 = to_key(es, k);
                    if !ok2 { ok = false; } else { ok = set(es, b, key, v); }
                }
                if ok && es.set_failed { ok = set_failure(es, fi); }
                es.stack[es.sp - 1] = v;
            },
            OP_DEL_PROP => {
                let key = code_operand(es, pc);
                pc += 1;
                let b = pop(es);
                if b.k == VK_OBJ {
                    let r = delete_prop(es, b.r, key);
                    if !r && (es.tmpls[es.frames[fi].tmpl].flags & TF_STRICT) != 0 { ok = throw_type(es, "Cannot delete property"); }
                    else { push(es, v_bool(r)); }
                } else if is_nullish(b) { ok = throw_type(es, "Cannot convert undefined or null to object"); }
                else { push(es, v_bool(true)); }
            },
            OP_DEL_ELEM => {
                let k = pop(es);
                let b = pop(es);
                let key, ok2 = to_key(es, k);
                if !ok2 { ok = false; }
                else if b.k == VK_OBJ {
                    let r = delete_prop(es, b.r, key);
                    if !r && (es.tmpls[es.frames[fi].tmpl].flags & TF_STRICT) != 0 { ok = throw_type(es, "Cannot delete property"); }
                    else { push(es, v_bool(r)); }
                } else if is_nullish(b) { ok = throw_type(es, "Cannot convert undefined or null to object"); }
                else { push(es, v_bool(true)); }
            },
            OP_NEW_OBJECT => { push(es, v_obj(plain_obj(es))); },
            OP_NEW_ARRAY => { push(es, v_obj(array_new(es))); },
            OP_ARRAY_PUSH => { let v = pop(es); el_push(es, es.stack[es.sp - 1].r, v); },
            OP_ARRAY_HOLE => {
                let a = es.stack[es.sp - 1].r;
                el_set(es, a, es.objs[a].el_len, v_hole());
            },
            OP_ARRAY_SPREAD => {
                let v = pop(es);
                es.frames[fi].pc = pc;
                let a = es.stack[es.sp - 1].r;
                if v.k == VK_OBJ && es.objs[v.r].cls == OC_ARRAY && array_iter_pristine(es, v.r) {
                    let n = es.objs[v.r].el_len;
                    for i in n {
                        var x = el_get(es, v.r, i);
                        if x.k == VK_HOLE { x = v_undef(); }
                        el_push(es, a, x);
                    }
                } else {
                    let it, nx, ok2 = get_iterator(es, v);
                    if !ok2 { ok = false; }
                    else {
                        loop {
                            let x, done, ok3 = iter_step(es, it, nx);
                            if !ok3 { ok = false; break; }
                            if done { break; }
                            el_push(es, a, x);
                        }
                    }
                }
            },
            OP_DEFINE_FIELD => {
                let key = code_operand(es, pc);
                pc += 1;
                let v = pop(es);
                define_own(es, es.stack[es.sp - 1].r, key, v, PF_DEFAULT);
            },
            OP_DEFINE_ELEM => {
                let v = pop(es);
                let k = pop(es);
                let key, ok2 = to_key(es, k);
                if !ok2 { ok = false; } else { define_own(es, es.stack[es.sp - 1].r, key, v, PF_DEFAULT); }
            },
            OP_DEFINE_ACCESSOR => {
                let kind = code_operand(es, pc);
                let en = code_operand(es, pc + 1);
                pc += 2;
                let f = pop(es);
                let k = pop(es);
                let key, ok2 = to_key(es, k);
                if !ok2 { ok = false; }
                else {
                    var fl = PF_CONF;
                    if en != 0 { fl = fl | PF_ENUM; }
                    set_accessor_name(es, f.r, key, kind);
                    if kind == 1 { put_accessor(es, es.stack[es.sp - 1].r, key, f.r, -1, fl); }
                    else { put_accessor(es, es.stack[es.sp - 1].r, key, -1, f.r, fl); }
                }
            },
            OP_SET_HOME_OBJ => {
                let f = es.stack[es.sp - 1];
                let o = es.stack[es.sp - 2];
                es.objs[f.r].c = o.r;
            },
            OP_SET_HOME_OBJ_K => {
                let f = es.stack[es.sp - 1];
                let k = es.stack[es.sp - 2];
                let o = es.stack[es.sp - 3];
                es.objs[f.r].c = o.r;
                if es.objs[f.r].cls == OC_FUNC && es.tmpls[es.objs[f.r].a].name < 0 {
                    set_fn_name_from_key(es, f.r, k, A_EMPTY);
                }
            },
            OP_SET_FN_NAME => {
                let f = es.stack[es.sp - 1];
                let k = es.stack[es.sp - 2];
                if f.k == VK_OBJ { set_fn_name_from_key(es, f.r, k, A_EMPTY); }
            },
            OP_SET_PROTO_LIT => {
                let pv = pop(es);
                let o = es.stack[es.sp - 1].r;
                if pv.k == VK_OBJ { es.objs[o].proto = pv.r; }
                else if pv.k == VK_NULL { es.objs[o].proto = -1; }
            },
            OP_SPREAD_OBJ => {
                let src = pop(es);
                let o = es.stack[es.sp - 1].r;
                es.frames[fi].pc = pc;
                ok = copy_data_properties(es, o, src, -1, 0);
            },
            OP_CLOSURE => {
                let t = code_operand(es, pc);
                pc += 1;
                push(es, v_obj(closure_in_world(es, t, env, es.frames[fi].world)));
            },
            OP_REGEX => {
                let src = code_operand(es, pc);
                let flags = code_operand(es, pc + 1);
                pc += 2;
                es.frames[fi].pc = pc;
                let r, ok2 = regexp_create(es, src, flags);
                if ok2 { push(es, v_obj(r)); } else { ok = false; }
            },
            OP_TEMPLATE_OBJ => {
                // The instruction itself is unique across compiled scripts.
                let site = pc - 1;
                let raw = pop(es);
                let cooked = es.stack[es.sp - 1];
                let cached = es.host_obj_cache.get(site + 7000000000000);
                if cached {
                    es.stack[es.sp - 1] = v_obj(cached);
                } else {
                    put_prop(es, cooked.r, A_RAW, raw, 0);
                    es.objs[raw.r].extensible = false;
                    es.objs[raw.r].pv = Val { k: 2, r: 0, n: 0.0 };
                    es.objs[cooked.r].extensible = false;
                    es.objs[cooked.r].pv = Val { k: 2, r: 0, n: 0.0 };
                    es.gc_templates.push(TemplateSite { pc: site, obj: cooked.r });
                    es.host_obj_cache.insert(site + 7000000000000, cooked.r);
                }
            },
            OP_ADD => {
                let b = pop(es);
                let a = es.stack[es.sp - 1];
                if a.k == VK_NUM && b.k == VK_NUM { es.stack[es.sp - 1] = v_num(a.n + b.n); }
                else {
                    es.frames[fi].pc = pc;
                    let r, ok2 = op_add(es, a, b);
                    if ok2 { es.stack[es.sp - 1] = r; } else { ok = false; }
                }
            },
            OP_TO_STRING => {
                let a = es.stack[es.sp - 1];
                if a.k != VK_STR {
                    es.frames[fi].pc = pc;
                    let s, ok2 = js_conversion_text(es, a);
                    if ok2 { es.stack[es.sp - 1] = v_str(s); } else { ok = false; }
                }
            },
            OP_SUB, OP_MUL, OP_DIV, OP_MOD, OP_EXP, OP_SHL, OP_SAR, OP_SHR, OP_BAND, OP_BOR, OP_BXOR => {
                let b = pop(es);
                let a = es.stack[es.sp - 1];
                if a.k == VK_NUM && b.k == VK_NUM && op == OP_SUB { es.stack[es.sp - 1] = v_num(a.n - b.n); }
                else if a.k == VK_NUM && b.k == VK_NUM && op == OP_MUL { es.stack[es.sp - 1] = v_num(a.n * b.n); }
                else {
                    es.frames[fi].pc = pc;
                    let r, ok2 = op_arith(es, op, a, b);
                    if ok2 { es.stack[es.sp - 1] = r; } else { ok = false; }
                }
            },
            OP_EQ, OP_NE => {
                let b = pop(es);
                let a = es.stack[es.sp - 1];
                es.frames[fi].pc = pc;
                let r, ok2 = loose_eq(es, a, b);
                if ok2 {
                    if op == OP_EQ { es.stack[es.sp - 1] = v_bool(r); } else { es.stack[es.sp - 1] = v_bool(!r); }
                } else { ok = false; }
            },
            OP_SEQ, OP_SNE => {
                let b = pop(es);
                let result = strict_eq(es, es.stack[es.sp - 1], b) == (op == OP_SEQ);
                pc = compare_result(es, pc, code_base, result);
            },
            OP_LT, OP_GT, OP_LE, OP_GE => {
                let b = pop(es);
                let a = es.stack[es.sp - 1];
                if a.k == VK_NUM && b.k == VK_NUM {
                    pc = compare_result(es, pc, code_base, number_compare(op, a.n, b.n));
                } else {
                    es.frames[fi].pc = pc;
                    let r, ok2 = op_compare(es, op, a, b);
                    if ok2 { es.stack[es.sp - 1] = r; } else { ok = false; }
                }
            },
            OP_INSTANCEOF => {
                let b = pop(es);
                let a = es.stack[es.sp - 1];
                es.frames[fi].pc = pc;
                let r, ok2 = instance_of(es, a, b);
                if ok2 { es.stack[es.sp - 1] = v_bool(r); } else { ok = false; }
            },
            OP_IN => {
                let b = pop(es);
                let a = es.stack[es.sp - 1];
                es.frames[fi].pc = pc;
                if b.k != VK_OBJ { ok = throw_type(es, "Cannot use 'in' operator to search for a key in a non-object"); }
                else {
                    let key, ok2 = to_key(es, a);
                    if !ok2 { ok = false; }
                    else {
                        let r, ok3 = has_property(es, b.r, key);
                        if ok3 { es.stack[es.sp - 1] = v_bool(r); } else { ok = false; }
                    }
                }
            },
            OP_TO_OBJECT => {
                es.frames[fi].pc = pc;
                let a = es.stack[es.sp - 1];
                let o, ok2 = to_object(es, a);
                if ok2 { es.stack[es.sp - 1] = v_obj(o); } else { ok = false; }
            },
            OP_WITH_HAS => {
                let key = code_operand(es, pc);
                pc += 1;
                es.frames[fi].pc = pc;
                let a = es.stack[es.sp - 1];
                let r, ok2 = has_property(es, a.r, key);
                if !ok2 { ok = false; }
                else {
                    var found = r;
                    if r {
                        let u, ok3 = get(es, a, key_sym(SYM_UNSCOPABLES));
                        if !ok3 { ok = false; }
                        else if u.k == VK_OBJ {
                            let hidden, ok4 = get(es, u, key);
                            if !ok4 { ok = false; } else if truthy(es, hidden) { found = false; }
                        }
                    }
                    es.stack[es.sp - 1] = v_bool(found);
                }
            },
            OP_HAS_PRIVATE => {
                let key = code_operand(es, pc);
                pc += 1;
                let b = es.stack[es.sp - 1];
                if b.k != VK_OBJ { ok = throw_type(es, "Cannot use 'in' operator to search for a private field in a non-object"); }
                else { es.stack[es.sp - 1] = v_bool(own(es, b.r, key) >= 0); }
            },
            OP_NEG => {
                let a = es.stack[es.sp - 1];
                es.frames[fi].pc = pc;
                let n, ok2 = to_numeric(es, a);
                if !ok2 { ok = false; }
                else if n.k == VK_BIG { let z = atom(es, "0"); let r = big_add(es, z, n.r, true); es.stack[es.sp - 1] = r; }
                else { es.stack[es.sp - 1] = v_num(-n.n); }
            },
            OP_TO_NUMERIC => {
                let a = es.stack[es.sp - 1];
                if a.k != VK_NUM && a.k != VK_BIG {
                    es.frames[fi].pc = pc;
                    let n, ok2 = to_numeric(es, a);
                    if ok2 { es.stack[es.sp - 1] = n; } else { ok = false; }
                }
            },
            OP_PLUS => {
                let a = es.stack[es.sp - 1];
                if a.k != VK_NUM {
                    es.frames[fi].pc = pc;
                    let n, ok2 = to_number(es, a);
                    if ok2 { es.stack[es.sp - 1] = v_num(n); } else { ok = false; }
                }
            },
            OP_NOT => { let a = es.stack[es.sp - 1]; es.stack[es.sp - 1] = v_bool(!truthy(es, a)); },
            OP_BNOT => {
                let a = es.stack[es.sp - 1];
                es.frames[fi].pc = pc;
                let n, ok2 = to_numeric(es, a);
                if !ok2 { ok = false; }
                else if n.k == VK_BIG { let one = atom(es, "-1"); let r = big_add(es, one, n.r, true); es.stack[es.sp - 1] = r; }
                else { es.stack[es.sp - 1] = v_int(~to_int32(n.n)); }
            },
            OP_TYPEOF => {
                let kind = typeof_atom(es, es.stack[es.sp - 1]);
                // Both operands are strings. Compare their interned names
                // directly, without pushing the literal or coercing values.
                if es.code[pc] == OP_STR && es.code[pc + 2] >= OP_EQ && es.code[pc + 2] <= OP_SNE && take_ops(es, 2) {
                    let cmp = es.code[pc + 2];
                    let result = (kind == code_operand(es, pc + 1)) == (cmp == OP_EQ || cmp == OP_SEQ);
                    pc = compare_result(es, pc + 3, code_base, result);
                } else { es.stack[es.sp - 1] = v_str(kind); }
            },
            OP_INC, OP_DEC => {
                let a = es.stack[es.sp - 1];
                if a.k == VK_BIG { let one = big_one(es); let r = big_add(es, a.r, one, op == OP_DEC); es.stack[es.sp - 1] = r; }
                else if op == OP_INC { es.stack[es.sp - 1] = v_num(a.n + 1.0); }
                else { es.stack[es.sp - 1] = v_num(a.n - 1.0); }
            },
            OP_TO_KEY => {
                let a = es.stack[es.sp - 1];
                if a.k != VK_STR && a.k != VK_SYM && a.k != VK_NUM {
                    es.frames[fi].pc = pc;
                    let k, ok2 = to_key(es, a);
                    if ok2 { es.stack[es.sp - 1] = key_to_val(es, k); } else { ok = false; }
                }
            },
            OP_STEP => {
                let slot = local_slot(es, env, pc);
                let skip = code_operand(es, pc + 2);
                pc += 3;
                if es.env_vals[slot].k == VK_NUM {
                    if skip > 0 { es.env_vals[slot].n += 1.0; pc += skip; }
                    else { es.env_vals[slot].n -= 1.0; pc -= skip; }
                }
            },
            OP_REDUCE => { pc = reduce_loop(es, code_operand(es, pc), code_base, env); },
            OP_SCAN => {
                let top = code_base + code_operand(es, pc);
                scan_loop(es, env, top, code_base + code_operand(es, pc + 1));
                pc = top;
            },
            OP_JMP => { pc = code_base + code_operand(es, pc); },
            OP_JF => {
                let v = pop(es);
                if !truthy(es, v) { pc = code_base + code_operand(es, pc); } else { pc += 1; }
            },
            OP_JT => {
                let v = pop(es);
                if truthy(es, v) { pc = code_base + code_operand(es, pc); } else { pc += 1; }
            },
            OP_JF_KEEP => {
                if !truthy(es, es.stack[es.sp - 1]) { pc = code_base + code_operand(es, pc); } else { es.sp -= 1; pc += 1; }
            },
            OP_JT_KEEP => {
                if truthy(es, es.stack[es.sp - 1]) { pc = code_base + code_operand(es, pc); } else { es.sp -= 1; pc += 1; }
            },
            OP_JNN_KEEP => {
                if !is_nullish(es.stack[es.sp - 1]) { pc = code_base + code_operand(es, pc); } else { es.sp -= 1; pc += 1; }
            },
            OP_JNULLISH => {
                let extra = code_operand(es, pc);
                if is_nullish(es.stack[es.sp - 1]) {
                    es.sp -= extra + 1;
                    push(es, v_undef());
                    pc = code_base + code_operand(es, pc + 1);
                } else { pc += 2; }
            },
            OP_CALL, OP_NEW => {
                let argc = code_operand(es, pc);
                pc += 1;
                es.frames[fi].pc = pc;
                es.frames[fi].env = env;
                if op == OP_NEW {
                    // insert this placeholder below args
                    push(es, v_undef());
                    var i = es.sp - 1;
                    while i > es.sp - 1 - argc { es.stack[i] = es.stack[i - 1]; i -= 1; }
                    es.stack[es.sp - 1 - argc] = v_undef();
                }
                let argbase = es.sp - argc;
                let fv = es.stack[argbase - 2];
                let construct = op == OP_NEW;
                if !construct && fv.k == VK_OBJ && es.objs[fv.r].cls == OC_NATIVE && es.objs[fv.r].callable {
                    ok = invoke_native(es, fv.r, argbase, argc, false, v_undef());
                } else if fv.k == VK_OBJ && es.objs[fv.r].cls == OC_FUNC && (es.tmpls[es.objs[fv.r].a].flags & (TF_GEN | TF_ASYNC | TF_CTOR)) == 0 && (!construct || es.objs[fv.r].ctor) {
                    // inline call
                    if !construct && es.tmpls[es.objs[fv.r].a].tier != -1 && try_leaf(es, es.objs[fv.r].a, argbase, argc) { continue; }
                    if !enter_frame(es, fv.r, argbase, argc, construct, fv, false) { ok = false; }
                    else {
                        fi = es.fp - 1;
                        pc = es.frames[fi].pc;
                        env = es.frames[fi].env;
                        code_base = es.tmpls[es.frames[fi].tmpl].code_start;
                    }
                } else if fv.k == VK_OBJ && es.objs[fv.r].cls == OC_FUNC && construct && (es.tmpls[es.objs[fv.r].a].flags & TF_CTOR) != 0 {
                    if !enter_frame(es, fv.r, argbase, argc, true, fv, false) { ok = false; }
                    else {
                        fi = es.fp - 1;
                        pc = es.frames[fi].pc;
                        env = es.frames[fi].env;
                        code_base = es.tmpls[es.frames[fi].tmpl].code_start;
                    }
                } else {
                    var nt = v_undef();
                    if construct { nt = fv; }
                    ok = invoke(es, argbase, argc, construct, nt);
                }
            },
            OP_CALL_SPREAD, OP_NEW_SPREAD => {
                let arr = pop(es);
                es.frames[fi].pc = pc;
                if op == OP_NEW_SPREAD { push(es, v_undef()); }
                let argbase = es.sp;
                let n = es.objs[arr.r].el_len;
                for i in n { push(es, el_get(es, arr.r, i)); }
                let fv = es.stack[argbase - 2];
                var nt = v_undef();
                if op == OP_NEW_SPREAD { nt = fv; }
                ok = invoke(es, argbase, n, op == OP_NEW_SPREAD, nt);
            },
            OP_SUPER_CALL, OP_SUPER_CALL_SPREAD => {
                var argc: i64 = 0;
                if op == OP_SUPER_CALL { argc = code_operand(es, pc); pc += 1; }
                es.frames[fi].pc = pc;
                if op == OP_SUPER_CALL_SPREAD {
                    let arr = pop(es);
                    argc = es.objs[arr.r].el_len;
                    for i in argc { push(es, el_get(es, arr.r, i)); }
                }
                // stack: fnself newtarget args...
                let argbase = es.sp - argc;
                let self_ = es.stack[argbase - 2];
                let nt = es.stack[argbase - 1];
                let parent = es.objs[self_.r].proto;
                if parent < 0 || !es.objs[parent].ctor { ok = throw_type(es, "Super constructor is not a constructor"); }
                else {
                    es.stack[argbase - 2] = v_obj(parent);
                    es.stack[argbase - 1] = v_undef();
                    ok = invoke(es, argbase, argc, true, nt);
                }
            },
            OP_DEFAULT_SUPER => {
                es.frames[fi].pc = pc;
                let fr = es.frames[fi];
                let parent = es.objs[fr.fobj].proto;
                if parent < 0 || !es.objs[parent].ctor { ok = throw_type(es, "Super constructor is not a constructor"); }
                else {
                    let base = es.sp;
                    push(es, v_obj(parent));
                    push(es, v_undef());
                    for i in fr.argc { push(es, es.stack[fr.args + i]); }
                    ok = invoke(es, base + 2, fr.argc, true, fr.newtarget);
                    if ok {
                        let thisv = pop(es);
                        let tm = es.tmpls[fr.tmpl];
                        es.env_vals[es.envs[env].start + tm.this_slot] = thisv;
                        ok = init_fields(es, fr.fobj, thisv);
                    }
                }
            },
            OP_INIT_FIELDS => {
                let thisv = pop(es);
                let f = pop(es);
                es.frames[fi].pc = pc;
                ok = init_fields(es, f.r, thisv);
            },
            OP_RETURN, OP_RET_UNDEF, OP_RETURN_RET => {
                var v = v_undef();
                if op == OP_RETURN { v = pop(es); }
                if op == OP_RETURN_RET { v = es.frames[fi].thisv; }
                let fr = es.frames[fi];
                if fr.construct {
                    if v.k != VK_OBJ {
                        let tm = es.tmpls[fr.tmpl];
                        if (tm.flags & TF_DERIVED) != 0 && v.k != VK_UNDEF {
                            ok = throw_type(es, "Derived constructors may only return object or undefined");
                        } else {
                            v = es.env_vals[es.envs[fr.entry_env].start + tm.this_slot];
                            if v.k == VK_TDZ { ok = throw_ref(es, "Must call super constructor in derived class before accessing 'this' or returning from derived constructor"); }
                        }
                    }
                }
                if ok {
                    if (es.tmpls[fr.tmpl].flags & TF_CLOSED) != 0 && fr.gen < 0 {
                        // its variables die with it, when nothing came after
                        var e = env;
                        while e == es.envs.len - 1 {
                            let x = es.envs[e];
                            es.env_vals.resize(x.start);
                            es.envs.resize(e);
                            if e == fr.entry_env { break; }
                            e = x.parent;
                        }
                    }
                    es.hp = fr.hbase;
                    es.sp = fr.args - 2;
                    es.fp -= 1;
                    push(es, v);
                    if fr.stop || es.fp <= floor { return 0; }
                    fi = es.fp - 1;
                    pc = es.frames[fi].pc;
                    env = es.frames[fi].env;
                    code_base = es.tmpls[es.frames[fi].tmpl].code_start;
                }
            },
            OP_SET_RET => { es.frames[fi].thisv = pop(es); },
            OP_THROW => {
                es.exc = pop(es);
                es.thrown_pos = code_pos(es, es.frames[fi].tmpl, pc);
                ok = false;
            },
            OP_THROW_CONST => {
                pc += 1;
                ok = throw_type(es, "Assignment to constant variable.");
            },
            OP_THROW_REF => {
                let name = code_operand(es, pc);
                pc += 1;
                ok = throw_not_defined(es, name);
            },
            OP_TRY_PUSH, OP_CATCH_PUSH => {
                let target = code_base + code_operand(es, pc);
                pc += 1;
                let h = Handler { frame: fi, pc: target, sp: es.sp, env: env, is_catch: op == OP_CATCH_PUSH };
                if es.hp < es.handlers.len { es.handlers[es.hp] = h; } else { es.handlers.push(h); }
                es.hp += 1;
            },
            OP_TRY_POP => { es.hp -= 1; },
            OP_GET_ITER, OP_GET_ASYNC_ITER => {
                let v = pop(es);
                es.frames[fi].pc = pc;
                if op == OP_GET_ITER {
                    let it, nx, ok2 = get_iterator(es, v);
                    if ok2 { push(es, it); push(es, nx); } else { ok = false; }
                } else {
                    let it, nx, ok2 = get_async_iterator(es, v);
                    if ok2 { push(es, it); push(es, nx); } else { ok = false; }
                }
            },
            OP_ITER_STEP => {
                let target = code_operand(es, pc);
                pc += 1;
                es.frames[fi].pc = pc;
                let it = es.stack[es.sp - 2];
                let nx = es.stack[es.sp - 1];
                let v, done, ok2 = iter_step(es, it, nx);
                if !ok2 { ok = false; }
                else if done { pc = code_base + target; }
                else { push(es, v); }
            },
            OP_ASYNC_ITER_STEP => {
                es.frames[fi].pc = pc;
                let it = es.stack[es.sp - 2];
                let nx = es.stack[es.sp - 1];
                let r, ok2 = call0(es, nx, it);
                if ok2 { push(es, r); } else { ok = false; }
            },
            OP_DELEGATE_YIELD => {
                es.frames[fi].pc = pc;
                let received = pop(es);
                let it = es.stack[es.sp - 2];
                let nx = es.stack[es.sp - 1];
                let r, ok2 = call1(es, nx, it, received);
                if ok2 { push(es, r); } else { ok = false; }
            },
            OP_ITER_VALUE => {
                es.frames[fi].pc = pc;
                let it = es.stack[es.sp - 2];
                let nx = es.stack[es.sp - 1];
                if it.k == VK_UNDEF { push(es, v_undef()); }
                else {
                    let v, done, ok2 = iter_step(es, it, nx);
                    if !ok2 { ok = false; }
                    else if done { es.stack[es.sp - 2] = v_undef(); push(es, v_undef()); }
                    else { push(es, v); }
                }
            },
            OP_ITER_REST => {
                es.frames[fi].pc = pc;
                let it = es.stack[es.sp - 2];
                let nx = es.stack[es.sp - 1];
                let a = array_new(es);
                if it.k != VK_UNDEF {
                    loop {
                        let v, done, ok2 = iter_step(es, it, nx);
                        if !ok2 { ok = false; break; }
                        if done { break; }
                        el_push(es, a, v);
                    }
                    es.stack[es.sp - 2] = v_undef();
                }
                if ok { push(es, v_obj(a)); }
            },
            OP_ITER_CLOSE => {
                let nx = pop(es);
                let it = pop(es);
                es.frames[fi].pc = pc;
                if it.k != VK_UNDEF { ok = iter_close(es, it); }
            },
            OP_LOOP_CATCH => { pc += 1; },
            OP_CLOSE_THROW => {
                let e = pop(es);
                let nx = pop(es);
                let it = pop(es);
                es.frames[fi].pc = pc;
                let closed = it.k == VK_UNDEF || iter_close(es, it);
                if closed || e.k != VK_RETSIG { es.exc = e; }
                ok = false;
            },
            OP_ASYNC_CLOSE => {
                let nx = pop(es);
                let it = pop(es);
                es.frames[fi].pc = pc;
                let m, ok1 = get(es, it, A_RETURN);
                if !ok1 { ok = false; }
                else if is_callable(es, m) {
                    let r, ok2 = call0(es, m, it);
                    if ok2 { push(es, r); } else { ok = false; }
                } else { push(es, v_undef()); }
            },
            OP_FOR_IN => {
                let v = pop(es);
                es.frames[fi].pc = pc;
                let keys = for_in_keys(es, v);
                let en = obj_new(es, -1, OC_ITER);
                es.objs[en].a = ITK_ARRAY_VALUES;
                es.objs[en].b = keys;
                es.objs[en].c = 0;
                es.objs[en].d = if v.k == VK_OBJ { v.r } else { -1 };
                push(es, v_obj(en));
            },
            OP_FOR_IN_NEXT => {
                let target = code_operand(es, pc);
                pc += 1;
                let en = es.stack[es.sp - 1].r;
                let keys = es.objs[en].b;
                let src = es.objs[en].d;
                loop {
                    let i = es.objs[en].c;
                    if i >= es.objs[keys].el_len { pc = code_base + target; break; }
                    es.objs[en].c = i + 1;
                    let k = es.els[es.objs[keys].el_start + i];
                    // skip keys deleted during enumeration
                    if src >= 0 {
                        let present, okp = has_property(es, src, intern(es, k.r));
                        if !present { continue; }
                    }
                    push(es, k);
                    break;
                }
            },
            OP_COPY_REST => {
                let n = code_operand(es, pc);
                pc += 1;
                es.frames[fi].pc = pc;
                let src = es.stack[es.sp - 1 - n];
                let o = plain_obj(es);
                ok = copy_data_properties(es, o, src, es.sp - n, n);
                es.sp -= n + 1;
                push(es, v_obj(o));
            },
            OP_ARG => {
                let i = code_operand(es, pc);
                pc += 1;
                let fr = es.frames[fi];
                if i < fr.argc { push(es, es.stack[fr.args + i]); } else { push(es, v_undef()); }
            },
            OP_REST_ARGS => {
                let i = code_operand(es, pc);
                pc += 1;
                let fr = es.frames[fi];
                let a = array_new(es);
                var j = i;
                while j < fr.argc { el_push(es, a, es.stack[fr.args + j]); j += 1; }
                push(es, v_obj(a));
            },
            OP_CHECK_OBJ => {
                let v = es.stack[es.sp - 1];
                if is_nullish(v) {
                    ok = throw_type(es, "Cannot destructure value as it is undefined or null.");
                }
            },
            OP_GEN_START => {
                es.frames[fi].pc = pc;
                es.frames[fi].env = env;
                let sid = es.frames[fi].gen;
                suspend_frame(es, sid);
                return 2;
            },
            OP_YIELD => {
                let v = pop(es);
                es.frames[fi].pc = pc;
                es.frames[fi].env = env;
                let sid = es.frames[fi].gen;
                suspend_frame(es, sid);
                es.susp[sid].state = GEN_YIELD;
                push(es, v);
                return 2;
            },
            OP_AWAIT, OP_AWAIT_PROMISE => {
                let v = es.stack[es.sp - 1];
                // Values from sync iterators need a suspension only when they are promises.
                if op == OP_AWAIT || (v.k == VK_OBJ && es.objs[v.r].cls == OC_PROMISE) {
                    es.sp -= 1;
                    es.frames[fi].pc = pc;
                    es.frames[fi].env = env;
                    let sid = es.frames[fi].gen;
                    if sid < 0 {
                        ok = throw_syntax(es, "await is only valid in async functions");
                    } else {
                        async_await(es, v);
                        return 3;
                    }
                }
            },
            OP_CLASS => {
                let t = code_operand(es, pc);
                let has_super = code_operand(es, pc + 1);
                let name = code_operand(es, pc + 2);
                pc += 3;
                es.frames[fi].pc = pc;
                var proto_parent = P_OBJECT;
                var ctor_parent = P_FUNCTION;
                if has_super != 0 {
                    let sv = pop(es);
                    if sv.k == VK_NULL { proto_parent = -1; }
                    else if !is_ctor(es, sv) { ok = throw_type(es, "Class extends value is not a constructor or null"); }
                    else {
                        let pp, ok2 = get(es, sv, A_PROTOTYPE);
                        if !ok2 { ok = false; }
                        else if pp.k == VK_OBJ { proto_parent = pp.r; }
                        else if pp.k == VK_NULL { proto_parent = -1; }
                        else { ok = throw_type(es, "Class extends value does not have valid prototype property"); }
                        ctor_parent = sv.r;
                    }
                }
                if ok {
                    let proto = obj_new(es, proto_parent, OC_PLAIN);
                    let ctor = closure_in_world(es, t, env, es.frames[fi].world);
                    es.objs[ctor].proto = ctor_parent as i32;
                    es.objs[ctor].ctor = true;
                    es.objs[ctor].c = proto;
                    add_prop(es, ctor, A_LENGTH, v_int(es.tmpls[t].nparams), PF_CONF);
                    add_prop(es, ctor, A_NAME, v_str(if name >= 0 { name } else { A_EMPTY }), PF_CONF);
                    add_prop(es, ctor, A_PROTOTYPE, v_obj(proto), 0);
                    add_prop(es, proto, A_CONSTRUCTOR, v_obj(ctor), PF_HIDDEN);
                    es.tmpls[t].name = name as i32;
                    push(es, v_obj(ctor));
                    push(es, v_obj(proto));
                }
            },
            OP_CLASS_METHOD => {
                let kind = code_operand(es, pc);
                let st = code_operand(es, pc + 1);
                pc += 2;
                let f = pop(es);
                let k = pop(es);
                var target = es.stack[es.sp - 1].r;
                if st != 0 { target = es.stack[es.sp - 2].r; }
                let key, ok2 = to_key(es, k);
                if !ok2 { ok = false; }
                else {
                    es.objs[f.r].c = target;
                    if kind == CM_METHOD {
                        set_fn_name_from_key(es, f.r, key_to_val(es, key), A_EMPTY);
                        put_prop(es, target, key, f, PF_HIDDEN);
                    } else if kind == CM_GET {
                        set_accessor_name(es, f.r, key, 1);
                        put_accessor(es, target, key, f.r, -1, PF_CONF);
                    } else {
                        set_accessor_name(es, f.r, key, 2);
                        put_accessor(es, target, key, -1, f.r, PF_CONF);
                    }
                }
            },
            OP_CLASS_FIELD => {
                let st = code_operand(es, pc);
                pc += 1;
                es.frames[fi].pc = pc;
                let f = pop(es);
                let k = pop(es);
                let ctor = es.stack[es.sp - 2].r;
                let proto = es.stack[es.sp - 1].r;
                let key, ok2 = to_key(es, k);
                if !ok2 { ok = false; }
                else if st != 0 {
                    var v = v_undef();
                    if f.k == VK_OBJ {
                        es.objs[f.r].c = ctor;
                        let r, ok3 = call0(es, f, v_obj(ctor));
                        if !ok3 { ok = false; }
                        v = r;
                        if ok && v.k == VK_OBJ && es.objs[v.r].cls == OC_FUNC { set_fn_name_from_key(es, v.r, key_to_val(es, key), A_EMPTY); }
                    }
                    if ok { define_own(es, ctor, key, v, PF_DEFAULT); }
                } else {
                    if f.k == VK_OBJ { es.objs[f.r].c = proto; }
                    var list = es.objs[ctor].d;
                    if list < 0 { list = array_new(es); es.objs[ctor].d = list; }
                    el_push(es, list, key_to_val(es, key));
                    el_push(es, list, f);
                }
            },
            OP_CLASS_STATIC_BLOCK => {
                let f = pop(es);
                es.frames[fi].pc = pc;
                let ctor = es.stack[es.sp - 2].r;
                es.objs[f.r].c = ctor;
                let r, ok2 = call0(es, f, v_obj(ctor));
                ok = ok2;
            },
            OP_GET_SUPER => {
                let k = pop(es);
                let thisv = pop(es);
                let home = pop(es);
                es.frames[fi].pc = pc;
                let key, ok2 = to_key(es, k);
                if !ok2 { ok = false; }
                else if home.k != VK_OBJ { ok = throw_syntax(es, "'super' keyword unexpected here"); }
                else {
                    let proto = es.objs[home.r].proto;
                    if proto < 0 { push(es, v_undef()); }
                    else {
                        let v, ok3 = get_from(es, proto, key, thisv);
                        if ok3 { push(es, v); } else { ok = false; }
                    }
                }
            },
            OP_SET_SUPER => {
                let v = pop(es);
                let k = pop(es);
                let thisv = pop(es);
                let home = pop(es);
                es.frames[fi].pc = pc;
                let key, ok2 = to_key(es, k);
                if !ok2 { ok = false; }
                else {
                    let proto = es.objs[home.r].proto;
                    if proto >= 0 { ok = set_on(es, proto, key, v, thisv); }
                    push(es, v);
                }
            },
            OP_DEBUGGER => {},
            _ => {
                ok = throw_syntax(es, "internal: bad opcode");
            },
        }
        if !ok {
            es.frames[fi].pc = pc;
            if !unwind(es, floor) { return 1; }
            fi = es.fp - 1;
            pc = es.frames[fi].pc;
            env = es.frames[fi].env;
            code_base = es.tmpls[es.frames[fi].tmpl].code_start;
        }
    }
    return 0;
}

// Find a handler for es.exc within frames >= floor. On success the target
// frame's pc/env are set; returns true. Otherwise unwinds to below floor.
fn unwind(es: Es&, floor: i64) -> bool {
    while es.hp > 0 {
        let h = es.handlers[es.hp - 1];
        if h.frame < floor { break; }
        es.hp -= 1;
        if h.is_catch && es.exc.k == VK_RETSIG { continue; }
        // a loop's handler is for its body, not for its iterator
        if es.code[h.pc] == OP_LOOP_CATCH && es.frames[h.frame].pc <= es.tmpls[es.frames[h.frame].tmpl].code_start + code_operand(es, h.pc + 1) { continue; }
        es.fp = h.frame + 1;
        es.sp = h.sp;
        es.frames[h.frame].pc = h.pc;
        es.frames[h.frame].env = h.env;
        push(es, es.exc);
        return true;
    }
    // no handler: drop frames down to floor
    let fr = es.frames[floor];
    es.sp = fr.args - 2;
    es.hp = fr.hbase;
    es.fp = floor;
    return false;
}

recursive fn init_fields(es: Es&, f: i64, thisv: Val) -> bool {
    let list = es.objs[f].d;
    if list < 0 || thisv.k != VK_OBJ { return true; }
    let n = es.objs[list].el_len;
    var i = 0;
    while i < n {
        let k = es.els[es.objs[list].el_start + i];
        let init = es.els[es.objs[list].el_start + i + 1];
        var v = v_undef();
        if init.k == VK_OBJ {
            let r, ok = call0(es, init, thisv);
            if !ok { return false; }
            v = r;
            if v.k == VK_OBJ && es.objs[v.r].cls == OC_FUNC { set_fn_name_from_key(es, v.r, k, A_EMPTY); }
        }
        let key, ok2 = to_key(es, k);
        if !ok2 { return false; }
        define_own(es, thisv.r, key, v, PF_DEFAULT);
        i += 2;
    }
    return true;
}

fn set_fn_name_from_key(es: Es&, f: i64, k: Val, prefix: i64) {
    if es.objs[f].cls != OC_FUNC { return; }
    let t = es.objs[f].a;
    if es.tmpls[t].name >= 0 && own_prop(es, f, A_NAME) < 0 && es.objs[f].pv.k == 0 {
        // template already named; but anonymous class/fn shares template: set own name
    }
    if es.objs[f].pv.k == 1 {
        let p = own_prop(es, f, A_NAME);
        if p >= 0 && es.props[p].v.k == VK_STR && es.strs[es.props[p].v.r].len > 0 { return; }
    }
    var name = A_EMPTY;
    if k.k == VK_STR { name = k.r; }
    else if k.k == VK_NUM { name = num_to_str(es, k.n); }
    else if k.k == VK_SYM {
        let d = es.syms[k.r].desc;
        if d >= 0 {
            es.ubuf.clear();
            es.ubuf.push('[' as u16);
            for u in str_units(es, d) { es.ubuf.push(u); }
            es.ubuf.push(']' as u16);
            name = atom_units(es, es.ubuf[..]);
        }
    }
    if es.tmpls[t].name >= 0 && es.strs[es.tmpls[t].name].len > 0 { return; }
    materialize(es, f);
    put_prop(es, f, A_NAME, v_str(name), PF_CONF);
}
fn accessor_name(es: Es&, key: i64, kind: i64) -> i64 {
    es.ubuf.clear();
    if kind == 1 { push_ascii(es.ubuf, "get "); } else { push_ascii(es.ubuf, "set "); }
    if key_is_sym(key) {
        let d = es.syms[key_sym_id(key)].desc;
        es.ubuf.push('[' as u16);
        if d >= 0 { for u in str_units(es, d) { es.ubuf.push(u); } }
        es.ubuf.push(']' as u16);
    } else {
        for u in str_units(es, key) { es.ubuf.push(u); }
    }
    return atom_units(es, es.ubuf[..]);
}
fn set_accessor_name(es: Es&, f: i64, key: i64, kind: i64) {
    if es.objs[f].cls != OC_FUNC { return; }
    if !key_is_sym(key) && es.objs[f].pv.k == 0 {
        // A closure uses pv.r for its world and pv.k for materialization.
        // Store key + 1 in the spare numeric field until .name is read.
        // Negative means setter. Key IDs fit exactly in a double.
        es.objs[f].pv.n = (if kind == 1 { key + 1 } else { -key - 1 }) as f64;
        return;
    }
    let name = accessor_name(es, key, kind);
    materialize(es, f);
    put_prop(es, f, A_NAME, v_str(name), PF_CONF);
}

// CopyDataProperties(target, source, excluded keys on stack[ex_base..+n]).
recursive fn copy_data_properties(es: Es&, target: i64, src: Val, ex_base: i64, n: i64) -> bool {
    if is_nullish(src) { return true; }
    let o, ok = to_object(es, src);
    if !ok { return false; }
    let mark = es.ktmp.len;
    for i in n {
        let k, ok2 = to_key(es, es.stack[ex_base + i]);
        es.ktmp.push(k);
    }
    let kst = es.ktmp.len;
    own_keys(es, o, true, true, false);
    let ken = es.ktmp.len;
    for ki in kst..ken {
        let k = es.ktmp[ki];
        var skip = false;
        for j in mark..kst { if es.ktmp[j] == k { skip = true; } }
        if skip { continue; }
        if !own_enumerable(es, o, k) { continue; }
        let v, ok3 = get_from(es, o, k, v_obj(o));
        if !ok3 { es.ktmp.resize(mark); return false; }
        define_own(es, target, k, v, PF_DEFAULT);
    }
    es.ktmp.resize(mark);
    return true;
}
