// Built-ins part 2: String, Number, Boolean, Symbol, Math, JSON, globals, Error, iterators, console.
import es_vm;

fn unit_at(es: const Es&, s: i64, i: i64) -> i64 { return es.units[es.strs[s].start + i] as i64; }

fn is_space_unit(c: i64) -> bool {
    return c == 9 || c == 10 || c == 11 || c == 12 || c == 13 || c == 32 || c == 0xA0 || c == 0x1680
        || (c >= 0x2000 && c <= 0x200A) || c == 0x2028 || c == 0x2029 || c == 0x202F || c == 0x205F
        || c == 0x3000 || c == 0xFEFF;
}

// Find needle in hay starting at from; -1 when absent.
fn str_find(es: const Es&, hay: i64, needle: i64, from: i64) -> i64 {
    let h = es.strs[hay];
    let n = es.strs[needle];
    if n.len == 0 { if from <= h.len { return from; } return h.len; }
    var i = from;
    if i < 0 { i = 0; }
    while i + n.len <= h.len {
        var j: i64 = 0;
        while j < n.len && es.units[h.start + i + j] == es.units[n.start + j] { j += 1; }
        if j == n.len { return i; }
        i += 1;
    }
    return -1;
}
fn str_rfind(es: const Es&, hay: i64, needle: i64, from: i64) -> i64 {
    let h = es.strs[hay];
    let n = es.strs[needle];
    var i = from;
    if i + n.len > h.len { i = h.len - n.len; }
    while i >= 0 {
        var j: i64 = 0;
        while j < n.len && es.units[h.start + i + j] == es.units[n.start + j] { j += 1; }
        if j == n.len { return i; }
        i -= 1;
    }
    return -1;
}

fn lower_unit(c: i64) -> i64 {
    if c >= 65 && c <= 90 { return c + 32; }
    if c < 128 { return c; }
    if (c >= 0xC0 && c <= 0xDE && c != 0xD7) { return c + 32; }
    if c >= 0x391 && c <= 0x3A9 && c != 0x3A2 { return c + 32; }
    if c >= 0x410 && c <= 0x42F { return c + 32; }
    if c >= 0x400 && c <= 0x40F { return c + 80; }
    if c >= 0x100 && c <= 0x17F && c != 0x130 && c != 0x131 && c != 0x138 && c != 0x149 && c != 0x17F {
        if (c >= 0x139 && c <= 0x148) || (c >= 0x179 && c <= 0x17E) { if (c & 1) == 1 { return c + 1; } return c; }
        if (c & 1) == 0 { return c + 1; }
    }
    return c;
}
fn upper_unit(c: i64) -> i64 {
    if c >= 97 && c <= 122 { return c - 32; }
    if c < 128 { return c; }
    if (c >= 0xE0 && c <= 0xFE && c != 0xF7) { return c - 32; }
    if c == 0xFF { return 0x178; }
    if c >= 0x3B1 && c <= 0x3C9 && c != 0x3C2 { return c - 32; }
    if c == 0x3C2 { return 0x3A3; }
    if c >= 0x430 && c <= 0x44F { return c - 32; }
    if c >= 0x450 && c <= 0x45F { return c - 80; }
    if c >= 0x100 && c <= 0x17F && c != 0x130 && c != 0x131 && c != 0x138 && c != 0x149 {
        if (c >= 0x139 && c <= 0x148) || (c >= 0x179 && c <= 0x17E) { if (c & 1) == 0 { return c - 1; } return c; }
        if (c & 1) == 1 { return c - 1; }
    }
    return c;
}

fn str_trim(es: Es&, s: i64, start: bool, end: bool) -> i64 {
    let len = es.strs[s].len;
    var lo: i64 = 0;
    var hi = len;
    if start { while lo < hi && is_space_unit(unit_at(es, s, lo)) { lo += 1; } }
    if end { while hi > lo && is_space_unit(unit_at(es, s, hi - 1)) { hi -= 1; } }
    return str_slice(es, s, lo, hi);
}

recursive fn string_replace(es: Es&, this: Val, pat: Val, rep: Val, all: bool) -> Val, bool {
    if pat.k == VK_OBJ && es.objs[pat.r].cls == OC_REGEXP {
        if all {
            let fl = es.objs[pat.r].b;
            if (fl & RE_GLOBAL) == 0 { throw_type(es, "replaceAll must be called with a global RegExp"); return v_undef(), false; }
        }
        let s, ok = to_string(es, this);
        if !ok { return v_undef(), false; }
        return regexp_replace(es, pat.r, s, rep);
    }
    if pat.k == VK_OBJ {
        let m, ok = get(es, pat, key_sym(SYM_REPLACE));
        if !ok { return v_undef(), false; }
        if is_callable(es, m) { return call2(es, m, pat, this, rep); }
    }
    let s, ok1 = this_string(es, this, "replace");
    if !ok1 { return v_undef(), false; }
    let ps, ok2 = to_string(es, pat);
    if !ok2 { return v_undef(), false; }
    let fnrep = is_callable(es, rep);
    var rs = A_EMPTY;
    if !fnrep { let x, ok3 = to_string(es, rep); if !ok3 { return v_undef(), false; } rs = x; }
    let plen = es.strs[ps].len;
    let mark = es.ktmp.len;
    var from: i64 = 0;
    loop {
        let p = str_find(es, s, ps, from);
        if p < 0 { break; }
        es.ktmp.push(p);
        if !all { break; }
        from = p + max(plen, 1);
        if from > es.strs[s].len { break; }
    }
    let npos = es.ktmp.len - mark;
    if npos == 0 { return v_str(s), true; }
    // parts are appended after the positions
    var last: i64 = 0;
    for pi in npos {
        let p = es.ktmp[mark + pi];
        es.ktmp.push(str_slice(es, s, last, p));
        if fnrep {
            let r, ok4 = call3(es, rep, v_undef(), v_str(ps), v_int(p), v_str(s));
            if !ok4 { es.ktmp.resize(mark); return v_undef(), false; }
            let x, ok5 = to_string(es, r);
            if !ok5 { es.ktmp.resize(mark); return v_undef(), false; }
            es.ktmp.push(x);
        } else {
            let st = es.units.len;
            if !expand_replacement_vals(es, rs, s, p, plen, es.sp, 0, v_undef()) { es.ktmp.resize(mark); return v_undef(), false; }
            es.ktmp.push(str_from_tail(es, st));
        }
        last = p + plen;
    }
    es.ktmp.push(str_slice(es, s, last, es.strs[s].len));
    let r = concat_ktmp(es, mark + npos);
    es.ktmp.resize(mark);
    return v_str(r), true;
}

// Concatenate strings es.ktmp[mark..] and pop them.
fn concat_ktmp(es: Es&, mark: i64) -> i64 {
    let st = es.units.len;
    for i in mark..es.ktmp.len {
        let ps = es.strs[es.ktmp[i]];
        for j in ps.len { es.units.push(es.units[ps.start + j]); }
    }
    es.ktmp.resize(mark);
    return js_tail(es, st);
}
fn concat_parts(es: Es&, parts: const i64[:]) -> i64 {
    let st = es.units.len;
    for p in parts {
        let ps = es.strs[p];
        for j in ps.len { es.units.push(es.units[ps.start + j]); }
    }
    return str_from_tail(es, st);
}

recursive fn string_split(es: Es&, this: Val, sepv: Val, limv: Val) -> Val, bool {
    if sepv.k == VK_OBJ && es.objs[sepv.r].cls == OC_REGEXP {
        let s, ok = to_string(es, this);
        if !ok { return v_undef(), false; }
        return regexp_split(es, sepv.r, s, limv);
    }
    if sepv.k == VK_OBJ {
        let m, ok = get(es, sepv, key_sym(SYM_SPLIT));
        if !ok { return v_undef(), false; }
        if is_callable(es, m) { return call2(es, m, sepv, this, limv); }
    }
    let s, ok1 = this_string(es, this, "split");
    if !ok1 { return v_undef(), false; }
    var lim: i64 = 4294967295;
    if limv.k != VK_UNDEF { let n, ok = to_number(es, limv); lim = to_uint32(n); }
    let out = array_new(es);
    if lim == 0 { return v_obj(out), true; }
    if sepv.k == VK_UNDEF { el_push(es, out, v_str(s)); return v_obj(out), true; }
    let sep, ok2 = to_string(es, sepv);
    if !ok2 { return v_undef(), false; }
    let len = es.strs[s].len;
    let sl = es.strs[sep].len;
    if sl == 0 {
        for i in len {
            if es.objs[out].el_len >= lim { break; }
            el_push(es, out, v_str(str_slice(es, s, i, i + 1)));
        }
        return v_obj(out), true;
    }
    var last: i64 = 0;
    loop {
        let p = str_find(es, s, sep, last);
        if p < 0 { break; }
        el_push(es, out, v_str(str_slice(es, s, last, p)));
        if es.objs[out].el_len >= lim { return v_obj(out), true; }
        last = p + sl;
    }
    el_push(es, out, v_str(str_slice(es, s, last, len)));
    return v_obj(out), true;
}

recursive fn native_string(es: Es&, id: i64, f: i64, this: Val, ab: i64, argc: i64, construct: bool, nt: Val) -> Val, bool {
    let a0 = arg(es, ab, argc, 0);
    let a1 = arg(es, ab, argc, 1);
    if id == 400 {
        var s = A_EMPTY;
        if argc > 0 {
            if a0.k == VK_SYM && !construct {
                let d = es.syms[a0.r].desc;
                es.buf.clear();
                es.buf.append("Symbol(");
                if d >= 0 { str_utf8(es, d, es.buf); }
                es.buf.append(")");
                return v_str(str_new(es, es.buf[..])), true;
            }
            let x, ok = js_conversion_text(es, a0);
            if !ok { return v_undef(), false; }
            s = x;
        }
        if construct {
            let o, ok = ordinary_create_from(es, nt, P_STRING, OC_STRING);
            if !ok { return v_undef(), false; }
            es.objs[o].pv = v_str(s);
            return v_obj(o), true;
        }
        return v_str(s), true;
    }
    if id == 401 {
        let mark = es.ktmp.len;
        for i in argc {
            let n, ok = to_number(es, es.stack[ab + i]);
            if !ok { es.ktmp.resize(mark); return v_undef(), false; }
            es.ktmp.push(to_uint32(n) & 0xFFFF);
        }
        let st = es.units.len;
        for i in mark..es.ktmp.len { es.units.push(es.ktmp[i] as! u16); }
        es.ktmp.resize(mark);
        return v_str(str_from_tail(es, st)), true;
    }
    if id == 402 {
        let mark = es.ktmp.len;
        for i in argc {
            let n, ok = to_number(es, es.stack[ab + i]);
            if !ok { es.ktmp.resize(mark); return v_undef(), false; }
            if n != floor(n) || n < 0.0 || n > 1114111.0 { es.ktmp.resize(mark); throw_range(es, "Invalid code point"); return v_undef(), false; }
            es.ktmp.push(n as! i64);
        }
        let st = es.units.len;
        for i in mark..es.ktmp.len { push_cp(es.units, es.ktmp[i]); }
        es.ktmp.resize(mark);
        return v_str(str_from_tail(es, st)), true;
    }
    if id == 403 {
        let raw, ok = get(es, a0, A_RAW);
        if !ok { return v_undef(), false; }
        let len, ok2 = len_of(es, raw);
        if !ok2 { return v_undef(), false; }
        let mark = es.ktmp.len;
        for i in len {
            let v, ok3 = get_index(es, raw, i as f64);
            if !ok3 { es.ktmp.resize(mark); return v_undef(), false; }
            let s, ok4 = to_string(es, v);
            if !ok4 { es.ktmp.resize(mark); return v_undef(), false; }
            es.ktmp.push(s);
            if i + 1 < len && i + 1 < argc {
                let s2, ok5 = to_string(es, es.stack[ab + i + 1]);
                if !ok5 { es.ktmp.resize(mark); return v_undef(), false; }
                es.ktmp.push(s2);
            }
        }
        return v_str(concat_ktmp(es, mark)), true;
    }
    if id == 440 || id == 441 {
        if this.k == VK_STR { return this, true; }
        if this.k == VK_OBJ && es.objs[this.r].cls == OC_STRING { return es.objs[this.r].pv, true; }
        throw_type(es, "String.prototype.toString requires that 'this' be a String");
        return v_undef(), false;
    }
    if id == 427 || id == 428 {
        if is_nullish(this) { throw_type(es, "String.prototype.replace called on null or undefined"); return v_undef(), false; }
        return string_replace(es, this, a0, a1, id == 428);
    }
    if id == 426 {
        if is_nullish(this) { throw_type(es, "String.prototype.split called on null or undefined"); return v_undef(), false; }
        return string_split(es, this, a0, a1);
    }
    if id == 429 || id == 430 || id == 431 {
        if is_nullish(this) { throw_type(es, "String.prototype.match called on null or undefined"); return v_undef(), false; }
        var sym = SYM_MATCH;
        if id == 430 { sym = SYM_MATCH_ALL; }
        if id == 431 { sym = SYM_SEARCH; }
        if a0.k == VK_OBJ && es.objs[a0.r].cls != OC_REGEXP {
            let m, ok = get(es, a0, key_sym(sym));
            if !ok { return v_undef(), false; }
            if is_callable(es, m) { return call1(es, m, a0, this); }
        }
        let s, ok = to_string(es, this);
        if !ok { return v_undef(), false; }
        var re: i64 = -1;
        if a0.k == VK_OBJ && es.objs[a0.r].cls == OC_REGEXP {
            re = a0.r;
            if id == 430 && (es.objs[re].b & RE_GLOBAL) == 0 { throw_type(es, "String.prototype.matchAll called with a non-global RegExp argument"); return v_undef(), false; }
        } else {
            var src = A_EMPTY;
            if a0.k != VK_UNDEF { let x, ok2 = to_string(es, a0); if !ok2 { return v_undef(), false; } src = x; }
            var flags = A_EMPTY;
            if id == 430 { flags = atom(es, "g"); }
            let r, ok3 = regexp_create(es, intern(es, src), flags);
            if !ok3 { return v_undef(), false; }
            re = r;
        }
        if id == 429 { return regexp_match(es, re, s); }
        if id == 431 { return regexp_search(es, re, s); }
        return regexp_match_all(es, re, s);
    }
    if id == 439 {
        let s, ok = this_string(es, this, "[Symbol.iterator]");
        if !ok { return v_undef(), false; }
        let it = obj_new(es, P_STRING_ITER, OC_ITER);
        es.objs[it].a = ITK_STRING;
        es.objs[it].b = s;
        es.objs[it].c = 0;
        return v_obj(it), true;
    }
    let s, ok = this_string(es, this, "method");
    if !ok { return v_undef(), false; }
    let len = es.strs[s].len;
    match id {
        410, 411, 412, 436 => {
            let n, ok2 = to_number(es, a0);
            if !ok2 { return v_undef(), false; }
            var i = to_integer_f(n);
            if id == 436 && i < 0.0 { i = i + (len as f64); }
            if i < 0.0 || i >= (len as f64) {
                if id == 410 { return v_str(A_EMPTY), true; }
                if id == 411 { return v_num(0.0 / 0.0), true; }
                return v_undef(), true;
            }
            let ii = i as! i64;
            if id == 410 || id == 436 { return v_str(str_slice(es, s, ii, ii + 1)), true; }
            let c = unit_at(es, s, ii);
            if id == 412 && c >= 0xD800 && c < 0xDC00 && ii + 1 < len {
                let d = unit_at(es, s, ii + 1);
                if d >= 0xDC00 && d < 0xE000 { return v_int(((c - 0xD800) << 10) + (d - 0xDC00) + 0x10000), true; }
            }
            return v_int(c), true;
        },
        413, 415 => {
            if id == 415 && a0.k == VK_OBJ && es.objs[a0.r].cls == OC_REGEXP { throw_type(es, "First argument to String.prototype.includes must not be a regular expression"); return v_undef(), false; }
            let needle, ok2 = to_string(es, a0);
            if !ok2 { return v_undef(), false; }
            let n, ok3 = to_number(es, a1);
            let from = rel_index_pos(n, len);
            let p = str_find(es, s, needle, from);
            if id == 415 { return v_bool(p >= 0), true; }
            return v_int(p), true;
        },
        414 => {
            let needle, ok2 = to_string(es, a0);
            if !ok2 { return v_undef(), false; }
            var from = len;
            if a1.k != VK_UNDEF { let n, ok3 = to_number(es, a1); if n == n { from = rel_index_pos(n, len); } }
            return v_int(str_rfind(es, s, needle, from)), true;
        },
        416, 417 => {
            if a0.k == VK_OBJ && es.objs[a0.r].cls == OC_REGEXP { throw_type(es, "First argument must not be a regular expression"); return v_undef(), false; }
            let needle, ok2 = to_string(es, a0);
            if !ok2 { return v_undef(), false; }
            let nl = es.strs[needle].len;
            var pos: i64 = 0;
            if id == 416 {
                if a1.k != VK_UNDEF { let n, ok3 = to_number(es, a1); pos = rel_index_pos(n, len); }
            } else {
                pos = len;
                if a1.k != VK_UNDEF { let n, ok3 = to_number(es, a1); pos = rel_index_pos(n, len); }
                pos = pos - nl;
            }
            if pos < 0 || pos + nl > len { return v_bool(false), true; }
            for j in nl { if unit_at(es, s, pos + j) != unit_at(es, needle, j) { return v_bool(false), true; } }
            return v_bool(true), true;
        },
        418 => {
            var start: i64 = 0;
            var end = len;
            if a0.k != VK_UNDEF { let n, ok2 = to_number(es, a0); start = rel_index(n, len); }
            if a1.k != VK_UNDEF { let n, ok2 = to_number(es, a1); end = rel_index(n, len); }
            if start >= end { return v_str(A_EMPTY), true; }
            return v_str(str_slice(es, s, start, end)), true;
        },
        419 => {
            var start: i64 = 0;
            var end = len;
            if a0.k != VK_UNDEF { let n, ok2 = to_number(es, a0); start = rel_index_pos(n, len); }
            if a1.k != VK_UNDEF { let n, ok2 = to_number(es, a1); end = rel_index_pos(n, len); }
            if start > end { let t = start; start = end; end = t; }
            return v_str(str_slice(es, s, start, end)), true;
        },
        420 => {
            let n, ok2 = to_number(es, a0);
            let start = rel_index(n, len);
            var cnt = len - start;
            if a1.k != VK_UNDEF { let m, ok3 = to_number(es, a1); let mi = to_integer_f(m); if mi < (cnt as f64) { if mi < 0.0 { cnt = 0; } else { cnt = mi as! i64; } } }
            return v_str(str_slice(es, s, start, start + cnt)), true;
        },
        421, 422 => {
            let st = es.units.len;
            for i in len {
                let c = unit_at(es, s, i);
                if id == 421 { es.units.push(lower_unit(c) as! u16); }
                else {
                    if c == 0xDF { es.units.push(83); es.units.push(83); }
                    else { es.units.push(upper_unit(c) as! u16); }
                }
            }
            return v_str(js_tail(es, st)), true;
        },
        423 => { return v_str(str_trim(es, s, true, true)), true; },
        424 => { return v_str(str_trim(es, s, true, false)), true; },
        425 => { return v_str(str_trim(es, s, false, true)), true; },
        432, 433 => {
            let n, ok2 = to_number(es, a0);
            let target = to_integer_f(n);
            if target <= (len as f64) { return v_str(s), true; }
            var fill = atom(es, " ");
            if a1.k != VK_UNDEF { let x, ok3 = to_string(es, a1); if !ok3 { return v_undef(), false; } fill = x; }
            let fl = es.strs[fill].len;
            if fl == 0 { return v_str(s), true; }
            let need = (target as! i64) - len;
            if need > 100000000 { throw_range(es, "Invalid string length"); return v_undef(), false; }
            let st = es.units.len;
            if id == 433 { for i in len { es.units.push(es.units[es.strs[s].start + i]); } }
            for k in need { es.units.push(es.units[es.strs[fill].start + (k % fl)]); }
            if id == 432 { for i in len { es.units.push(es.units[es.strs[s].start + i]); } }
            return v_str(js_tail(es, st)), true;
        },
        434 => {
            let n, ok2 = to_number(es, a0);
            let c = to_integer_f(n);
            if c < 0.0 || c == 1.0 / 0.0 { throw_range(es, "Invalid count value"); return v_undef(), false; }
            let cnt = c as! i64;
            if cnt * len > 200000000 { throw_range(es, "Invalid string length"); return v_undef(), false; }
            let st = es.units.len;
            for k in cnt { for i in len { es.units.push(es.units[es.strs[s].start + i]); } }
            return v_str(js_tail(es, st)), true;
        },
        435 => {
            let mark = es.ktmp.len;
            es.ktmp.push(s);
            for i in argc {
                let x, ok2 = to_string(es, es.stack[ab + i]);
                if !ok2 { es.ktmp.resize(mark); return v_undef(), false; }
                es.ktmp.push(x);
            }
            return v_str(concat_ktmp(es, mark)), true;
        },
        437 => {
            let t, ok2 = to_string(es, a0);
            if !ok2 { return v_undef(), false; }
            return v_int(locale_compare(es, s, t)), true;
        },
        438 => { return v_str(s), true; },
        445 => {
            var lone = false;
            let u0 = es.units.len;
            var i: i64 = 0;
            while i < len {
                let c = unit_at(es, s, i);
                var u = c;
                if c >= 0xD800 && c < 0xE000 {
                    if c < 0xDC00 && i + 1 < len && unit_at(es, s, i + 1) >= 0xDC00 && unit_at(es, s, i + 1) < 0xE000 {
                        es.units.push(c as! u16);
                        i += 1;
                        u = unit_at(es, s, i);
                    } else { u = 0xFFFD; lone = true; }
                }
                es.units.push(u as! u16);
                i += 1;
            }
            if !lone { es.units.resize(u0); return v_str(s), true; }
            return v_str(str_from_tail(es, u0)), true;
        },
        444 => {
            var i: i64 = 0;
            while i < len {
                let c = unit_at(es, s, i);
                if c >= 0xD800 && c < 0xDC00 {
                    if i + 1 < len && unit_at(es, s, i + 1) >= 0xDC00 && unit_at(es, s, i + 1) < 0xE000 { i += 2; continue; }
                    return v_bool(false), true;
                }
                if c >= 0xDC00 && c < 0xE000 { return v_bool(false), true; }
                i += 1;
            }
            return v_bool(true), true;
        },
        _ => { return v_undef(), true; },
    }
}
fn rel_index_pos(n: f64, len: i64) -> i64 {
    let x = to_integer_f(n);
    if x < 0.0 { return 0; }
    if x > (len as f64) { return len; }
    return x as! i64;
}
// Simplified localeCompare: case-insensitive first, then lowercase-before-uppercase.
fn locale_compare(es: const Es&, a: i64, b: i64) -> i64 {
    let la = es.strs[a].len;
    let lb = es.strs[b].len;
    var i: i64 = 0;
    while i < la && i < lb {
        let ca = lower_unit(unit_at(es, a, i));
        let cb = lower_unit(unit_at(es, b, i));
        if ca != cb { if ca < cb { return -1; } return 1; }
        i += 1;
    }
    if la != lb { if la < lb { return -1; } return 1; }
    i = 0;
    while i < la {
        let ca = unit_at(es, a, i);
        let cb = unit_at(es, b, i);
        if ca != cb { if ca > cb { return -1; } return 1; }
        i += 1;
    }
    return 0;
}

// ---------------------------------------------------------------------------
// Number

recursive fn this_number(es: Es&, this: Val) -> f64, bool {
    if this.k == VK_NUM { return this.n, true; }
    if this.k == VK_OBJ && es.objs[this.r].cls == OC_NUMBER { return es.objs[this.r].pv.n, true; }
    throw_type(es, "Number.prototype.valueOf requires that 'this' be a Number");
    return 0.0, false;
}

fn radix_string(es: Es&, n: f64, radix: i64) -> i64 {
    if n != n { return atom(es, "NaN"); }
    if n == 1.0 / 0.0 { return atom(es, "Infinity"); }
    if n == -1.0 / 0.0 { return atom(es, "-Infinity"); }
    var x = n;
    var neg = false;
    if x < 0.0 { neg = true; x = -x; }
    var ip = floor(x);
    var fp = x - ip;
    var digits: u16[>..] = [];
    if ip == 0.0 { digits.push(48); }
    while ip >= 1.0 {
        let d = (ip - floor(ip / (radix as f64)) * (radix as f64)) as! i64;
        digits.push(digit_char(d));
        ip = floor(ip / (radix as f64));
    }
    var out: u16[>..] = [];
    if neg { out.push(45); }
    var k = digits.len - 1;
    while k >= 0 { out.push(digits[k]); k -= 1; }
    if fp > 0.0 {
        out.push(46);
        var cnt = 0;
        while fp > 0.0 && cnt < 52 {
            fp = fp * (radix as f64);
            let d = floor(fp);
            out.push(digit_char(d as! i64));
            fp = fp - d;
            cnt += 1;
        }
    }
    return str_new_units(es, out[..]);
}
fn digit_char(d: i64) -> u16 {
    if d < 10 { return (48 + d) as! u16; }
    return (87 + d) as! u16;
}

// Format with fixed fraction digits (correctly rounded using integer arithmetic where feasible).
fn to_fixed_units(out: u16[>..]&, x: f64, digits: i64) {
    var v = x;
    if v < 0.0 { out.push(45); v = -v; }
    if v >= 1e21 {
        var sc: u8[>..] = [];
        num_to_units(out, v, sc);
        return;
    }
    // Exact decimal expansion of the double, then round half up on the digit string.
    var dec: u8[>..] = [];
    exact_decimal(v, dec);
    // dec holds "int.frac" digits exactly
    var dot = dec.len;
    for c, i in dec { if c == 46 { dot = i; break; } }
    var intpart: u8[>..] = [];
    for i in dot { intpart.push(dec[i]); }
    var frac: u8[>..] = [];
    var i = dot + 1;
    while i < dec.len { frac.push(dec[i]); i += 1; }
    while frac.len < digits + 1 { frac.push(48); }
    // round at position digits
    var all: u8[>..] = [];
    for c in intpart { all.push(c); }
    for j in digits { all.push(frac[j]); }
    var round_up = frac[digits] >= 53;
    if round_up {
        var j = all.len - 1;
        loop {
            if j < 0 { insert_at(all, 0, 49 as u8); break; }
            if all[j] == 57 { all[j] = 48; j -= 1; continue; }
            all[j] = all[j] + 1;
            break;
        }
    }
    let ilen = all.len - digits;
    for j in ilen { out.push(all[j] as u16); }
    if digits > 0 {
        out.push(46);
        for j in digits { out.push(all[ilen + j] as u16); }
    }
}
// Exact decimal representation of a non-negative finite double.
fn exact_decimal(v: f64, out: u8[>..]&) {
    let bits = f64_bits(v);
    let e = ((bits >> 52) & 0x7FF) as! i64;
    var m = bits & 0xFFFFFFFFFFFFF;
    var exp: i64 = 0;
    if e == 0 { exp = -1074; } else { m = m | 0x10000000000000; exp = e - 1075; }
    // value = m * 2^exp. Use big decimal digits array (little-endian base 10).
    var d: i64[>..] = [];
    var mm = m;
    if mm == 0 { d.push(0); }
    while mm > 0 { d.push((mm % 10) as! i64); mm = mm / 10; }
    var frac_digits: i64 = 0;
    if exp > 0 {
        for k in exp {
            var carry: i64 = 0;
            for j in d.len { let t = d[j] * 2 + carry; d[j] = t % 10; carry = t / 10; }
            if carry > 0 { d.push(carry); }
        }
    } else if exp < 0 {
        // multiply by 5^-exp and shift decimal point by -exp
        for k in -exp {
            var carry: i64 = 0;
            for j in d.len { let t = d[j] * 5 + carry; d[j] = t % 10; carry = t / 10; }
            while carry > 0 { d.push(carry % 10); carry = carry / 10; }
        }
        frac_digits = -exp;
    }
    while d.len <= frac_digits { d.push(0); }
    var k = d.len - 1;
    while k >= frac_digits { out.push((48 + d[k]) as! u8); k -= 1; }
    if frac_digits > 0 {
        out.push(46);
        k = frac_digits - 1;
        while k >= 0 { out.push((48 + d[k]) as! u8); k -= 1; }
    }
}

// toPrecision / toExponential via exact decimal digits.
fn sig_digits(v: f64, p: i64, digs: u8[>..]&) -> i64 {
    // returns decimal exponent e such that value ≈ 0.d1d2... * 10^(e+1) i.e. d1.d2... * 10^e
    var dec: u8[>..] = [];
    exact_decimal(v, dec);
    var all: u8[>..] = [];
    var dot = dec.len;
    for c, i in dec { if c == 46 { dot = i; } else { all.push(c); } }
    // first nonzero
    var first: i64 = 0;
    while first < all.len && all[first] == 48 { first += 1; }
    if first == all.len { for i in p { digs.push(48); } return 0; }
    let e = dot - 1 - first;
    for i in p {
        if first + i < all.len { digs.push(all[first + i]); } else { digs.push(48); }
    }
    var round_up = first + p < all.len && all[first + p] >= 53;
    var exp = e;
    if round_up {
        var j = p - 1;
        loop {
            if j < 0 { insert_at(digs, 0, 49 as u8); digs.pop(); exp += 1; break; }
            if digs[j] == 57 { digs[j] = 48; j -= 1; continue; }
            digs[j] = digs[j] + 1;
            break;
        }
    }
    return exp;
}

recursive fn native_number(es: Es&, id: i64, f: i64, this: Val, ab: i64, argc: i64, construct: bool, nt: Val) -> Val, bool {
    let a0 = arg(es, ab, argc, 0);
    match id {
        500 => {
            var n = 0.0;
            if argc > 0 {
                let x, ok = to_numeric(es, a0);
                if !ok { return v_undef(), false; }
                n = x.n;
                if x.k == VK_BIG { n = big_to_num(es, x.r); }
            }
            if construct {
                let o, ok = ordinary_create_from(es, nt, P_NUMBER, OC_NUMBER);
                if !ok { return v_undef(), false; }
                es.objs[o].pv = v_num(n);
                return v_obj(o), true;
            }
            return v_num(n), true;
        },
        501 => { return v_bool(a0.k == VK_NUM && a0.n != a0.n), true; },
        502 => { return v_bool(a0.k == VK_NUM && num_is_finite(a0.n)), true; },
        503 => { return v_bool(a0.k == VK_NUM && num_is_finite(a0.n) && floor(a0.n) == a0.n), true; },
        504 => { return v_bool(a0.k == VK_NUM && num_is_finite(a0.n) && floor(a0.n) == a0.n && abs(a0.n) <= 9007199254740991.0), true; },
        510, 514 => {
            let n, ok = this_number(es, this);
            if !ok { return v_undef(), false; }
            var radix: i64 = 10;
            if id == 510 && a0.k != VK_UNDEF {
                let r, ok2 = to_number(es, a0);
                radix = to_integer_f(r) as! i64;
                if radix < 2 || radix > 36 { throw_range(es, "toString() radix must be between 2 and 36"); return v_undef(), false; }
            }
            if radix == 10 { return v_str(number_text(es, n, true)), true; }
            return v_str(radix_string(es, n, radix)), true;
        },
        511 => {
            let n, ok = this_number(es, this);
            if !ok { return v_undef(), false; }
            let dn, ok2 = to_number(es, a0);
            let d = to_integer_f(dn);
            if d < 0.0 || d > 100.0 { throw_range(es, "toFixed() digits argument must be between 0 and 100"); return v_undef(), false; }
            if n != n { return v_str(atom(es, "NaN")), true; }
            if !num_is_finite(n) { return v_str(num_to_str(es, n)), true; }
            var out: u16[>..] = [];
            var x = n;
            if x == 0.0 { x = 0.0; }
            to_fixed_units(out, x, d as! i64);
            if out.len > 1 && out[0] == 45 {
                // "-0.00" -> keep sign only when nonzero digits? JS keeps "-0.00" for -0.001; but (-0).toFixed -> "0"
            }
            return v_str(str_new_units(es, out[..])), true;
        },
        512 => { let n, ok = this_number(es, this); return v_num(n), ok; },
        513, 515 => {
            let n, ok = this_number(es, this);
            if !ok { return v_undef(), false; }
            if a0.k == VK_UNDEF && id == 513 { return v_str(num_to_str(es, n)), true; }
            if !num_is_finite(n) { return v_str(num_to_str(es, n)), true; }
            let pn, ok2 = to_number(es, a0);
            var p = to_integer_f(pn) as! i64;
            var out: u16[>..] = [];
            var x = n;
            if x < 0.0 { out.push(45); x = -x; }
            if id == 515 {
                if a0.k == VK_UNDEF {
                    // as many digits as necessary
                    var sc: u8[>..] = [];
                    var tmp: u16[>..] = [];
                    num_to_units(tmp, x, sc);
                    // count significant digits from shortest repr
                    var sig: i64 = 0;
                    var seen = false;
                    for c in tmp {
                        if c == 101 { break; }
                        if c >= 49 && c <= 57 { seen = true; }
                        if c >= 48 && c <= 57 && seen { sig += 1; }
                    }
                    // trailing zeros of integer part counted; strip them
                    p = max(sig - 1, 0);
                    var digs2: u8[>..] = [];
                    let e2 = sig_digits(x, p + 1, digs2);
                    while p > 0 && digs2[p] == 48 { p -= 1; }
                    emit_exp(out, digs2[..p + 1], e2);
                    return v_str(str_new_units(es, out[..])), true;
                }
                if p < 0 || p > 100 { throw_range(es, "toExponential() argument must be between 0 and 100"); return v_undef(), false; }
                var digs: u8[>..] = [];
                var e = 0;
                if x == 0.0 { for i in p + 1 { digs.push(48); } } else { e = sig_digits(x, p + 1, digs); }
                emit_exp(out, digs[..], e);
                return v_str(str_new_units(es, out[..])), true;
            }
            if p < 1 || p > 100 { throw_range(es, "toPrecision() argument must be between 1 and 100"); return v_undef(), false; }
            var digs: u8[>..] = [];
            var e: i64 = 0;
            if x == 0.0 { for i in p { digs.push(48); } } else { e = sig_digits(x, p, digs); }
            if e < -6 || e >= p {
                emit_exp(out, digs[..], e);
            } else if e >= 0 {
                for i in e + 1 { out.push(digs[i] as u16); }
                if p > e + 1 { out.push(46); for i in e + 1..p { out.push(digs[i] as u16); } }
            } else {
                out.push(48); out.push(46);
                for i in -e - 1 { out.push(48); }
                for c in digs { out.push(c as u16); }
            }
            return v_str(str_new_units(es, out[..])), true;
        },
        520 => {
            let b = truthy(es, a0);
            if construct {
                let o, ok = ordinary_create_from(es, nt, P_BOOLEAN, OC_BOOLEAN);
                if !ok { return v_undef(), false; }
                es.objs[o].pv = v_bool(b);
                return v_obj(o), true;
            }
            return v_bool(b), true;
        },
        521, 522 => {
            var b = false;
            if this.k == VK_BOOL { b = this.r != 0; }
            else if this.k == VK_OBJ && es.objs[this.r].cls == OC_BOOLEAN { b = es.objs[this.r].pv.r != 0; }
            else { throw_type(es, "Boolean.prototype method requires that 'this' be a Boolean"); return v_undef(), false; }
            if id == 522 { return v_bool(b), true; }
            if b { return v_str(A_TRUE), true; }
            return v_str(A_FALSE), true;
        },
        530 => {
            if construct { throw_type(es, "Symbol is not a constructor"); return v_undef(), false; }
            var d: i64 = -1;
            if a0.k != VK_UNDEF { let s, ok = to_string(es, a0); if !ok { return v_undef(), false; } d = s; }
            return v_sym(sym_new(es, d)), true;
        },
        531 => {
            let s, ok = to_string(es, a0);
            if !ok { return v_undef(), false; }
            let k = intern(es, s);
            let found = es.host_obj_cache.get(k + 8000000000000);
            if found { return v_sym(found), true; }
            let sy = sym_new(es, k);
            es.syms[sy].registered = true;
            es.host_obj_cache.insert(k + 8000000000000, sy);
            return v_sym(sy), true;
        },
        532 => {
            if a0.k != VK_SYM { throw_type(es, "Symbol.keyFor argument is not a symbol"); return v_undef(), false; }
            if es.syms[a0.r].registered { return v_str(es.syms[a0.r].desc), true; }
            return v_undef(), true;
        },
        533, 534, 535 => {
            var sy: i64 = -1;
            if this.k == VK_SYM { sy = this.r; }
            else if this.k == VK_OBJ && es.objs[this.r].cls == OC_SYMBOL { sy = es.objs[this.r].pv.r; }
            else { throw_type(es, "Symbol.prototype method requires a Symbol"); return v_undef(), false; }
            if id == 534 { return v_sym(sy), true; }
            let d = es.syms[sy].desc;
            if id == 535 { if d < 0 { return v_undef(), true; } return v_str(d), true; }
            es.ubuf.clear();
            push_ascii(es.ubuf, "Symbol(");
            if d >= 0 { for i in es.strs[d].len { es.ubuf.push(es.units[es.strs[d].start + i]); } }
            push_ascii(es.ubuf, ")");
            return v_str(str_new_units(es, es.ubuf[..])), true;
        },
        _ => { return v_undef(), true; },
    }
}
fn emit_exp(out: u16[>..]&, digs: const u8[:], e: i64) {
    out.push(digs[0] as u16);
    if digs.len > 1 { out.push(46); for i in 1..digs.len { out.push(digs[i] as u16); } }
    out.push(101);
    if e < 0 { out.push(45); } else { out.push(43); }
    var sc: u8[>..] = [];
    format(sc, abs(e));
    for c in sc { out.push(c as u16); }
}

// ---------------------------------------------------------------------------
// Math

fn xorshift(es: Es&) -> f64 {
    var x = es.random_state;
    x = x ^ (x << 13);
    x = x ^ (x >> 7);
    x = x ^ (x << 17);
    es.random_state = x;
    return ((x >> 11) as f64) / 9007199254740992.0;
}

fn js_round(x: f64) -> f64 {
    if x != x || !num_is_finite(x) { return x; }
    if x == 0.0 { return x; }
    if x > 0.0 && x < 0.5 { return 0.0; }
    if x < 0.0 && x >= -0.5 { return -0.0; }
    return floor(x + 0.5);
}

recursive fn native_math(es: Es&, id: i64, this: Val, ab: i64, argc: i64) -> Val, bool {
    if id == 628 || id == 629 || id == 631 {
        var r = 1.0 / 0.0;
        if id == 629 { r = -1.0 / 0.0; }
        if id == 631 { r = 0.0; }
        var nan = false;
        var inf = false;
        for i in argc {
            let n, ok = to_number(es, es.stack[ab + i]);
            if !ok { return v_undef(), false; }
            if n != n { nan = true; continue; }
            if id == 631 { if !num_is_finite(n) { inf = true; } r = r + n * n; continue; }
            if id == 628 { if n < r || (n == 0.0 && r == 0.0 && is_neg_zero(n)) { r = n; } }
            else { if n > r || (n == 0.0 && r == 0.0 && is_neg_zero(r)) { r = n; } }
        }
        if id == 631 { if inf { return v_num(1.0 / 0.0), true; } if nan { return v_num(0.0 / 0.0), true; } return v_num(sqrt(r)), true; }
        if nan { return v_num(0.0 / 0.0), true; }
        return v_num(r), true;
    }
    if id == 630 { return v_num(xorshift(es)), true; }
    let x, ok = to_number(es, arg(es, ab, argc, 0));
    if !ok { return v_undef(), false; }
    if id == 608 || id == 621 || id == 633 {
        let y, ok2 = to_number(es, arg(es, ab, argc, 1));
        if !ok2 { return v_undef(), false; }
        if id == 608 { return v_num(js_pow(x, y)), true; }
        if id == 621 { return v_num(m_atan2(x, y)), true; }
        let a = to_int32(x);
        let b = to_int32(y);
        return v_int(to_int32(((a * b) & 0xFFFFFFFF) as f64)), true;
    }
    var r = 0.0;
    match id {
        600 => { r = abs(x); },
        601 => { r = floor(x); },
        602 => { r = ceil(x); },
        603 => { r = js_round(x); },
        604 => { r = trunc_f(x); if x != x { r = x; } },
        605 => { if x > 0.0 { r = 1.0; } else if x < 0.0 { r = -1.0; } else { r = x; } },
        606 => { r = sqrt(x); },
        607 => { if x < 0.0 { r = -m_pow(-x, 1.0 / 3.0); } else { r = m_pow(x, 1.0 / 3.0); } let rr = js_round(r); if rr * rr * rr == x { r = rr; } },
        609 => { r = m_exp(x); },
        610 => { if abs(x) < 1e-5 { r = x + x * x / 2.0 + x * x * x / 6.0; } else { r = m_exp(x) - 1.0; } },
        611 => { r = m_log(x); },
        612 => { r = m_log(x) / 0.6931471805599453; let rr = js_round(r); if m_pow(2.0, rr) == x { r = rr; } },
        613 => { r = m_log(x) / 2.302585092994046; let rr = js_round(r); if m_pow(10.0, rr) == x { r = rr; } },
        614 => { if abs(x) < 1e-5 { r = x - x * x / 2.0 + x * x * x / 3.0; } else { r = m_log(1.0 + x); } },
        615 => { r = m_sin(x); },
        616 => { r = m_cos(x); },
        617 => { r = m_tan(x); },
        618 => { r = m_asin(x); },
        619 => { r = m_acos(x); },
        620 => { r = m_atan(x); },
        622 => { r = (m_exp(x) - m_exp(-x)) / 2.0; },
        623 => { r = (m_exp(x) + m_exp(-x)) / 2.0; },
        624 => { if x > 20.0 { r = 1.0; } else if x < -20.0 { r = -1.0; } else { let a = m_exp(2.0 * x); r = (a - 1.0) / (a + 1.0); } },
        625 => { if x == 0.0 { r = x; } else { r = m_log(x + sqrt(x * x + 1.0)); } },
        626 => { r = m_log(x + sqrt(x * x - 1.0)); },
        627 => { r = 0.5 * m_log((1.0 + x) / (1.0 - x)); },
        632 => { r = (x as f32) as f64; },
        634 => {
            var u = to_uint32(x);
            var c: i64 = 0;
            if u == 0 { r = 32.0; } else {
                while (u & 0x80000000) == 0 { u = u << 1; c += 1; }
                r = c as f64;
            }
        },
        _ => {},
    }
    return v_num(r), true;
}
fn is_neg_zero(x: f64) -> bool { return x == 0.0 && 1.0 / x < 0.0; }

// ---------------------------------------------------------------------------
// JSON

struct JsonP { s: i64, pos: i64, len: i64 }

// A command line is transient. JSON strings decoded from it have their
// own storage, so keep the input outside the VM's persistent text arena.
fn json_unit(es: const Es&, s: i64, pos: i64) -> i64 {
    if s < 0 { return es.wire_text[pos] as i64; }
    return unit_at(es, s, pos);
}
fn json_ws(es: const Es&, p: JsonP&) {
    while p.pos < p.len {
        let c = json_unit(es, p.s, p.pos);
        if c == 32 || c == 9 || c == 10 || c == 13 { p.pos += 1; } else { break; }
    }
}
fn json_err(es: Es&, p: const JsonP&) -> bool {
    es.buf.clear();
    if p.pos >= p.len { es.buf.append("Unexpected end of JSON input"); }
    else {
        es.buf.append("Unexpected token '");
        push_utf8_cp(es.buf, json_unit(es, p.s, p.pos));
        es.buf.append("', ... is not valid JSON");
    }
    es.exc = make_error(es, P_SYNTAX_ERROR, es.buf[..]);
    return false;
}
recursive fn json_value(es: Es&, p: JsonP&, depth: i64) -> Val, bool {
    json_ws(es, p);
    if p.pos >= p.len { json_err(es, p); return v_undef(), false; }
    if depth > 5000 { throw_range(es, "Maximum call stack size exceeded"); return v_undef(), false; }
    let c = json_unit(es, p.s, p.pos);
    if c == 123 {
        p.pos += 1;
        let o = plain_obj(es);
        json_ws(es, p);
        if p.pos < p.len && json_unit(es, p.s, p.pos) == 125 { p.pos += 1; return v_obj(o), true; }
        loop {
            json_ws(es, p);
            if p.pos >= p.len || json_unit(es, p.s, p.pos) != 34 { json_err(es, p); return v_undef(), false; }
            let k, ok = json_string(es, p);
            if !ok { return v_undef(), false; }
            json_ws(es, p);
            if p.pos >= p.len || json_unit(es, p.s, p.pos) != 58 { json_err(es, p); return v_undef(), false; }
            p.pos += 1;
            let v, ok2 = json_value(es, p, depth + 1);
            if !ok2 { return v_undef(), false; }
            let key = intern(es, k);
            if (key == atom(es, "__proto__")) { add_prop(es, o, key, v, PF_DEFAULT); }
            else { define_own(es, o, key, v, PF_DEFAULT); }
            json_ws(es, p);
            if p.pos >= p.len { json_err(es, p); return v_undef(), false; }
            let d = json_unit(es, p.s, p.pos);
            p.pos += 1;
            if d == 44 { continue; }
            if d == 125 { break; }
            p.pos -= 1;
            json_err(es, p);
            return v_undef(), false;
        }
        return v_obj(o), true;
    }
    if c == 91 {
        p.pos += 1;
        let a = array_new(es);
        json_ws(es, p);
        if p.pos < p.len && json_unit(es, p.s, p.pos) == 93 { p.pos += 1; return v_obj(a), true; }
        loop {
            let v, ok = json_value(es, p, depth + 1);
            if !ok { return v_undef(), false; }
            el_push(es, a, v);
            json_ws(es, p);
            if p.pos >= p.len { json_err(es, p); return v_undef(), false; }
            let d = json_unit(es, p.s, p.pos);
            p.pos += 1;
            if d == 44 { continue; }
            if d == 93 { break; }
            p.pos -= 1;
            json_err(es, p);
            return v_undef(), false;
        }
        return v_obj(a), true;
    }
    if c == 34 {
        let s, ok = json_string(es, p);
        return v_str(s), ok;
    }
    if c == 116 && json_lit(es, p, "true") { return v_bool(true), true; }
    if c == 102 && json_lit(es, p, "false") { return v_bool(false), true; }
    if c == 110 && json_lit(es, p, "null") { return v_null(), true; }
    if c == 45 || (c >= 48 && c <= 57) {
        let st = p.pos;
        if c == 45 { p.pos += 1; }
        if p.pos >= p.len { json_err(es, p); return v_undef(), false; }
        let first = json_unit(es, p.s, p.pos);
        if first == 48 { p.pos += 1; }
        else if first >= 49 && first <= 57 { while p.pos < p.len && is_digit_u(json_unit(es, p.s, p.pos)) { p.pos += 1; } }
        else { json_err(es, p); return v_undef(), false; }
        if p.pos < p.len && json_unit(es, p.s, p.pos) == 46 {
            p.pos += 1;
            if p.pos >= p.len || !is_digit_u(json_unit(es, p.s, p.pos)) { json_err(es, p); return v_undef(), false; }
            while p.pos < p.len && is_digit_u(json_unit(es, p.s, p.pos)) { p.pos += 1; }
        }
        if p.pos < p.len && (json_unit(es, p.s, p.pos) == 101 || json_unit(es, p.s, p.pos) == 69) {
            p.pos += 1;
            if p.pos < p.len && (json_unit(es, p.s, p.pos) == 43 || json_unit(es, p.s, p.pos) == 45) { p.pos += 1; }
            if p.pos >= p.len || !is_digit_u(json_unit(es, p.s, p.pos)) { json_err(es, p); return v_undef(), false; }
            while p.pos < p.len && is_digit_u(json_unit(es, p.s, p.pos)) { p.pos += 1; }
        }
        es.buf.clear();
        for i in st..p.pos { es.buf.push(json_unit(es, p.s, i) as! u8); }
        var neg = false;
        var b0: i64 = 0;
        if es.buf[0] == 45 { neg = true; b0 = 1; }
        var tmp: u8[>..] = [];
        for i in b0..es.buf.len { tmp.push(es.buf[i]); }
        return v_num(parse_decimal(tmp[..], neg)), true;
    }
    json_err(es, p);
    return v_undef(), false;
}
fn is_digit_u(c: i64) -> bool { return c >= 48 && c <= 57; }
fn json_lit(es: const Es&, p: JsonP&, lit: const u8[:]) -> bool {
    if p.pos + lit.len > p.len { return false; }
    for c, i in lit { if json_unit(es, p.s, p.pos + i) != (c as i64) { return false; } }
    p.pos += lit.len;
    return true;
}
// Automation clients repeatedly send the same helpers. Native command
// strings already outlive the call. Reuse an exact match before appending
// another copy. This table never holds a collectible JS string.
fn wire_string(es: Es&, text: const u16[:]) -> i64 {
    if es.wire_ids.len == 0 { es.wire_ids.resize(256, -1); }
    let slot = (text.len ^ (str_hash_units(text[..32]) as! i64)) & 255;
    let old = es.wire_ids[slot];
    if old >= 0 && str_units(es, old) == text { return old; }
    // This branch only handles strings longer than the short text cache,
    // so the new entry can take a free slot before any consumer sees it.
    let id = manage_result(es, str_new_units(es, text));
    es.wire_ids[slot] = id;
    return id;
}
fn json_string(es: Es&, p: JsonP&) -> i64, bool {
    p.pos += 1;
    var out: u16[>..] = [];
    while p.pos < p.len {
        let c = json_unit(es, p.s, p.pos);
        if c == 34 {
            p.pos += 1;
            if p.s < 0 && out.len > 128 && !es.gc_host { return wire_string(es, out[..]), true; }
            // Short protocol values and decoded JS strings live in the
            // object graph. Native consumers that keep a value trace it
            // or intern it before the end of the command.
            if es.gc_host || es.gc_floor > 0 {
                let start = es.units.len;
                es.units.append(out[..]);
                return js_tail(es, start), true;
            }
            return str_new_units(es, out[..]), true;
        }
        if c < 32 { json_err(es, p); return A_EMPTY, false; }
        if c == 92 {
            p.pos += 1;
            if p.pos >= p.len { break; }
            let e = json_unit(es, p.s, p.pos);
            p.pos += 1;
            if e == 34 { out.push(34); }
            else if e == 92 { out.push(92); }
            else if e == 47 { out.push(47); }
            else if e == 98 { out.push(8); }
            else if e == 102 { out.push(12); }
            else if e == 110 { out.push(10); }
            else if e == 114 { out.push(13); }
            else if e == 116 { out.push(9); }
            else if e == 117 {
                var v: i64 = 0;
                for k in 4 {
                    if p.pos >= p.len { json_err(es, p); return A_EMPTY, false; }
                    let d = digit_val(json_unit(es, p.s, p.pos));
                    if d < 0 || d > 15 { json_err(es, p); return A_EMPTY, false; }
                    v = v * 16 + d;
                    p.pos += 1;
                }
                out.push(v as! u16);
            } else { p.pos -= 1; json_err(es, p); return A_EMPTY, false; }
            continue;
        }
        out.push(c as! u16);
        p.pos += 1;
    }
    json_err(es, p);
    return A_EMPTY, false;
}

recursive fn json_revive(es: Es&, holder: Val, key: i64, reviver: Val) -> Val, bool {
    let v, ok = get(es, holder, key);
    if !ok { return v_undef(), false; }
    if v.k == VK_OBJ {
        if is_array(es, v) {
            let len, ok2 = len_of(es, v);
            for i in len {
                let k = index_atom(es, i);
                let nv, ok3 = json_revive(es, v, k, reviver);
                if !ok3 { return v_undef(), false; }
                if nv.k == VK_UNDEF { delete_prop(es, v.r, k); } else { define_own(es, v.r, k, nv, PF_DEFAULT); }
            }
        } else {
            let kmark = es.ktmp.len;
            own_keys(es, v.r, true, false, true);
            let kend = es.ktmp.len;
            for kix in kmark..kend {
                let k = es.ktmp[kix];
                let nv, ok3 = json_revive(es, v, k, reviver);
                if !ok3 { return v_undef(), false; }
                if nv.k == VK_UNDEF { delete_prop(es, v.r, k); } else { define_own(es, v.r, k, nv, PF_DEFAULT); }
            }
            es.ktmp.resize(kmark);
        }
    }
    return call2(es, reviver, holder, v_str(key), v);
}

fn json_quote(es: Es&, s: i64) {
    let st = es.strs[s];
    es.jout.push(34);
    for i in st.len {
        let c = es.units[st.start + i] as i64;
        if c == 34 { es.jout.push(92); es.jout.push(34); }
        else if c == 92 { es.jout.push(92); es.jout.push(92); }
        else if c == 8 { es.jout.push(92); es.jout.push(98); }
        else if c == 12 { es.jout.push(92); es.jout.push(102); }
        else if c == 10 { es.jout.push(92); es.jout.push(110); }
        else if c == 13 { es.jout.push(92); es.jout.push(114); }
        else if c == 9 { es.jout.push(92); es.jout.push(116); }
        else if c < 32 || (c >= 0xD800 && c < 0xE000 && !paired_surrogate(es, s, i)) {
            push_ascii(es.jout, "\\u");
            let hex = "0123456789abcdef";
            es.jout.push(hex[(c >> 12) & 15] as u16);
            es.jout.push(hex[(c >> 8) & 15] as u16);
            es.jout.push(hex[(c >> 4) & 15] as u16);
            es.jout.push(hex[c & 15] as u16);
        }
        else { es.jout.push(c as! u16); }
    }
    es.jout.push(34);
}
fn paired_surrogate(es: const Es&, s: i64, i: i64) -> bool {
    let c = unit_at(es, s, i);
    let len = es.strs[s].len;
    if c < 0xDC00 { return i + 1 < len && unit_at(es, s, i + 1) >= 0xDC00 && unit_at(es, s, i + 1) < 0xE000; }
    return i > 0 && unit_at(es, s, i - 1) >= 0xD800 && unit_at(es, s, i - 1) < 0xDC00;
}
fn json_newline(es: Es&) {
    es.jout.push(10);
    for i in es.jind.len { es.jout.push(es.jind[i]); }
}

// Serialize one property value into es.jout. Returns (wrote, ok).
// replacer: function or undefined; allow: array of allowed keys or -1; gap: gap string id.
recursive fn json_ser(es: Es&, replacer: Val, allow: i64, gap: i64, holder: Val, key: i64, value: Val) -> bool, bool {
    var v = value;
    if v.k == VK_OBJ {
        let tj, ok = get(es, v, A_TO_JSON);
        if !ok { return false, false; }
        if is_callable(es, tj) {
            let r, ok2 = call1(es, tj, v, key_to_val(es, key));
            if !ok2 { return false, false; }
            v = r;
        }
    }
    if replacer.k == VK_OBJ {
        let r, ok = call2(es, replacer, holder, key_to_val(es, key), v);
        if !ok { return false, false; }
        v = r;
    }
    if v.k == VK_OBJ {
        let cls = es.objs[v.r].cls;
        if cls == OC_NUMBER && es.objs[v.r].pv.k == VK_BIG { v = es.objs[v.r].pv; }
        else if cls == OC_NUMBER { let n, ok = to_number(es, v); if !ok { return false, false; } v = v_num(n); }
        else if cls == OC_STRING { let s, ok = to_string(es, v); if !ok { return false, false; } v = v_str(s); }
        else if cls == OC_BOOLEAN { v = es.objs[v.r].pv; }
    }
    if v.k == VK_NULL { push_ascii(es.jout, "null"); return true, true; }
    if v.k == VK_BOOL { if v.r != 0 { push_ascii(es.jout, "true"); } else { push_ascii(es.jout, "false"); } return true, true; }
    if v.k == VK_STR { json_quote(es, v.r); return true, true; }
    if v.k == VK_BIG { throw_type(es, "Do not know how to serialize a BigInt"); return false, false; }
    if v.k == VK_NUM {
        if num_is_finite(v.n) { var sc: u8[>..] = []; num_to_units(es.jout, v.n, sc); }
        else { push_ascii(es.jout, "null"); }
        return true, true;
    }
    if v.k != VK_OBJ || is_callable(es, v) { return false, true; }
    for x in es.jstk { if x == v.r { throw_type(es, "Converting circular structure to JSON"); return false, false; } }
    if es.jstk.len > 3000 { throw_range(es, "Maximum call stack size exceeded"); return false, false; }
    es.jstk.push(v.r);
    let gl = es.strs[gap].len;
    let ind_len = es.jind.len;
    for i in gl { es.jind.push(es.units[es.strs[gap].start + i]); }
    if is_array(es, v) || (es.objs[v.r].cls == OC_PROXY && is_array(es, v_obj(es.objs[v.r].a))) {
        es.jout.push(91);
        let len, ok = len_of(es, v);
        if !ok { return false, false; }
        for i in len {
            if i > 0 { es.jout.push(44); }
            if gl > 0 { json_newline(es); }
            let ev, ok2 = get_index(es, v, i as f64);
            if !ok2 { return false, false; }
            let wrote, ok3 = json_ser(es, replacer, allow, gap, v, index_atom(es, i), ev);
            if !ok3 { return false, false; }
            if !wrote { push_ascii(es.jout, "null"); }
        }
        es.jind.resize(ind_len);
        if gl > 0 && len > 0 { json_newline(es); }
        es.jout.push(93);
    } else {
        es.jout.push(123);
        let kmark = es.ktmp.len;
        if allow >= 0 {
            for i in es.objs[allow].el_len { es.ktmp.push(es.els[es.objs[allow].el_start + i].r); }
        } else {
            own_keys(es, v.r, true, false, true);
        }
        let kend = es.ktmp.len;
        var any = false;
        for kix in kmark..kend {
            let k = es.ktmp[kix];
            let ev, ok2 = get(es, v, k);
            if !ok2 { return false, false; }
            let mark = es.jout.len;
            if any { es.jout.push(44); }
            if gl > 0 { json_newline(es); }
            json_quote(es, k);
            es.jout.push(58);
            if gl > 0 { es.jout.push(32); }
            let wrote, ok3 = json_ser(es, replacer, allow, gap, v, k, ev);
            if !ok3 { return false, false; }
            if !wrote { es.jout.resize(mark); } else { any = true; }
        }
        es.ktmp.resize(kmark);
        es.jind.resize(ind_len);
        if gl > 0 && any { json_newline(es); }
        es.jout.push(125);
    }
    es.jstk.pop();
    return true, true;
}

recursive fn json_stringify(es: Es&, v: Val, replacer_in: Val, space: Val) -> Val, bool {
    var replacer = v_undef();
    var allow: i64 = -1;
    var gap = A_EMPTY;
    if replacer_in.k == VK_OBJ {
        if is_callable(es, replacer_in) { replacer = replacer_in; }
        else if is_array(es, replacer_in) {
            let al = array_new(es);
            let len, ok = len_of(es, replacer_in);
            for i in len {
                let e, ok2 = get_index(es, replacer_in, i as f64);
                var item: i64 = -1;
                if e.k == VK_STR { item = intern(es, e.r); }
                else if e.k == VK_NUM || (e.k == VK_OBJ && (es.objs[e.r].cls == OC_NUMBER || es.objs[e.r].cls == OC_STRING)) {
                    let s, ok3 = to_string(es, e);
                    item = intern(es, s);
                }
                if item >= 0 {
                    var dup = false;
                    for j in es.objs[al].el_len { if es.els[es.objs[al].el_start + j].r == item { dup = true; } }
                    if !dup { el_push(es, al, v_str(item)); }
                }
            }
            allow = al;
        }
    }
    var sp = space;
    if sp.k == VK_OBJ {
        if es.objs[sp.r].cls == OC_NUMBER { let n, ok = to_number(es, sp); sp = v_num(n); }
        else if es.objs[sp.r].cls == OC_STRING { let s, ok = to_string(es, sp); sp = v_str(s); }
    }
    if sp.k == VK_NUM {
        var n = to_integer_f(sp.n);
        if n > 10.0 { n = 10.0; }
        let st = es.units.len;
        var k = 0.0;
        while k < n { es.units.push(32); k += 1.0; }
        gap = str_from_tail(es, st);
    } else if sp.k == VK_STR {
        var l = es.strs[sp.r].len;
        if l > 10 { l = 10; }
        gap = str_slice(es, sp.r, 0, l);
    }
    let wrapper = plain_obj(es);
    add_prop(es, wrapper, A_EMPTY, v, PF_DEFAULT);
    let jo = es.jout.len;
    let ji = es.jind.len;
    let jsk = es.jstk.len;
    let wrote, ok = json_ser(es, replacer, allow, gap, v_obj(wrapper), A_EMPTY, v);
    var res = v_undef();
    if ok && wrote {
        let st = es.units.len;
        for i in jo..es.jout.len { es.units.push(es.jout[i]); }
        res = v_str(js_tail(es, st));
    }
    es.jout.resize(jo);
    es.jind.resize(ji);
    es.jstk.resize(jsk);
    return res, ok;
}

recursive fn native_json(es: Es&, id: i64, this: Val, ab: i64, argc: i64) -> Val, bool {
    if id == 650 {
        let s, ok = to_string(es, arg(es, ab, argc, 0));
        if !ok { return v_undef(), false; }
        var p = JsonP { s: s, pos: 0, len: es.strs[s].len };
        let v, ok2 = json_value(es, p, 0);
        if !ok2 { return v_undef(), false; }
        json_ws(es, p);
        if p.pos < p.len { json_err(es, p); return v_undef(), false; }
        let rev = arg(es, ab, argc, 1);
        if is_callable(es, rev) {
            let root = plain_obj(es);
            add_prop(es, root, A_EMPTY, v, PF_DEFAULT);
            return json_revive(es, v_obj(root), A_EMPTY, rev);
        }
        return v, true;
    }
    return json_stringify(es, arg(es, ab, argc, 0), arg(es, ab, argc, 1), arg(es, ab, argc, 2));
}

// ---------------------------------------------------------------------------
// Global functions

fn uri_unreserved(c: i64, component: bool) -> bool {
    if (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || (c >= 48 && c <= 57) { return true; }
    if c == 45 || c == 95 || c == 46 || c == 33 || c == 126 || c == 42 || c == 39 || c == 40 || c == 41 { return true; }
    if !component && (c == 59 || c == 47 || c == 63 || c == 58 || c == 64 || c == 38 || c == 61 || c == 43 || c == 36 || c == 44 || c == 35) { return true; }
    return false;
}

recursive fn native_global(es: Es&, id: i64, f: i64, this: Val, ab: i64, argc: i64) -> Val, bool {
    let a0 = arg(es, ab, argc, 0);
    match id {
        700 => {
            let s0, ok = to_string(es, a0);
            if !ok { return v_undef(), false; }
            let s = str_trim(es, s0, true, false);
            let rn, ok2 = to_number(es, arg(es, ab, argc, 1));
            var radix = to_int32(rn);
            let len = es.strs[s].len;
            var i: i64 = 0;
            var neg = false;
            if i < len && (unit_at(es, s, i) == 45 || unit_at(es, s, i) == 43) { neg = unit_at(es, s, i) == 45; i += 1; }
            if radix == 0 { radix = 10; if i + 1 < len && unit_at(es, s, i) == 48 && (unit_at(es, s, i + 1) | 32) == 120 { radix = 16; i += 2; } }
            else if radix == 16 { if i + 1 < len && unit_at(es, s, i) == 48 && (unit_at(es, s, i + 1) | 32) == 120 { i += 2; } }
            if radix < 2 || radix > 36 { return v_num(0.0 / 0.0), true; }
            var r = 0.0;
            var any = false;
            while i < len {
                let d = digit_val(unit_at(es, s, i));
                if d < 0 || d >= radix { break; }
                r = r * (radix as f64) + (d as f64);
                any = true;
                i += 1;
            }
            if !any { return v_num(0.0 / 0.0), true; }
            if neg { r = -r; }
            return v_num(r), true;
        },
        701 => {
            let s0, ok = to_string(es, a0);
            if !ok { return v_undef(), false; }
            let s = str_trim(es, s0, true, false);
            let len = es.strs[s].len;
            var i: i64 = 0;
            var buf: u8[>..] = [];
            var neg = false;
            if i < len && (unit_at(es, s, i) == 45 || unit_at(es, s, i) == 43) { neg = unit_at(es, s, i) == 45; i += 1; }
            // Infinity
            var inf = true;
            let word = "Infinity";
            if i + 8 <= len { for k in 8 { if unit_at(es, s, i + k) != (word[k] as i64) { inf = false; } } } else { inf = false; }
            if inf { if neg { return v_num(-1.0 / 0.0), true; } return v_num(1.0 / 0.0), true; }
            var digits = false;
            while i < len && is_digit_u(unit_at(es, s, i)) { buf.push(unit_at(es, s, i) as! u8); i += 1; digits = true; }
            if i < len && unit_at(es, s, i) == 46 {
                buf.push(46); i += 1;
                while i < len && is_digit_u(unit_at(es, s, i)) { buf.push(unit_at(es, s, i) as! u8); i += 1; digits = true; }
            }
            if !digits { return v_num(0.0 / 0.0), true; }
            if i < len && (unit_at(es, s, i) | 32) == 101 {
                let mark = buf.len;
                buf.push(101); i += 1;
                if i < len && (unit_at(es, s, i) == 45 || unit_at(es, s, i) == 43) { buf.push(unit_at(es, s, i) as! u8); i += 1; }
                var ed = false;
                while i < len && is_digit_u(unit_at(es, s, i)) { buf.push(unit_at(es, s, i) as! u8); i += 1; ed = true; }
                if !ed { buf.resize(mark); }
            }
            return v_num(parse_decimal(buf[..], neg)), true;
        },
        702 => { let n, ok = to_number(es, a0); return v_bool(n != n), ok; },
        703 => { let n, ok = to_number(es, a0); return v_bool(num_is_finite(n)), ok; },
        704, 706 => {
            let s, ok = to_string(es, a0);
            if !ok { return v_undef(), false; }
            let len = es.strs[s].len;
            var out: u16[>..] = [];
            var i: i64 = 0;
            let hex = "0123456789ABCDEF";
            while i < len {
                let c = unit_at(es, s, i);
                if c < 128 && uri_unreserved(c, id == 704) { out.push(c as! u16); i += 1; continue; }
                var cp = c;
                if c >= 0xDC00 && c < 0xE000 { throw_uri(es); return v_undef(), false; }
                if c >= 0xD800 && c < 0xDC00 {
                    if i + 1 >= len { throw_uri(es); return v_undef(), false; }
                    let d = unit_at(es, s, i + 1);
                    if d < 0xDC00 || d >= 0xE000 { throw_uri(es); return v_undef(), false; }
                    cp = ((c - 0xD800) << 10) + (d - 0xDC00) + 0x10000;
                    i += 1;
                }
                var b: u8[>..] = [];
                push_utf8_cp(b, cp);
                for x in b { out.push(37); out.push(hex[(x >> 4) & 15] as u16); out.push(hex[x & 15] as u16); }
                i += 1;
            }
            return fresh_text_result(es, str_new_units(es, out[..])), true;
        },
        705, 707 => {
            let s, ok = to_string(es, a0);
            if !ok { return v_undef(), false; }
            let len = es.strs[s].len;
            var bytes: u8[>..] = [];
            var out: u16[>..] = [];
            var i: i64 = 0;
            while i < len {
                let c = unit_at(es, s, i);
                if c != 37 { out.push(c as! u16); i += 1; continue; }
                // decode a run of %XX bytes
                bytes.clear();
                let run_start = i;
                while i < len && unit_at(es, s, i) == 37 {
                    if i + 2 >= len { throw_uri(es); return v_undef(), false; }
                    let h = digit_val(unit_at(es, s, i + 1));
                    let l = digit_val(unit_at(es, s, i + 2));
                    if h < 0 || h > 15 || l < 0 || l > 15 { throw_uri(es); return v_undef(), false; }
                    bytes.push((h * 16 + l) as! u8);
                    i += 3;
                    if (bytes[0] & 0x80) == 0 { break; }
                    if utf8_complete(bytes[..]) { break; }
                }
                if bytes.len == 0 { throw_uri(es); return v_undef(), false; }
                if bytes.len == 1 && bytes[0] < 128 {
                    let ch = bytes[0] as i64;
                    if id == 707 && uri_unreserved(ch, false) && !uri_unreserved(ch, true) {
                        for k in run_start..i { out.push(unit_at(es, s, k) as! u16); }
                    } else { out.push(ch as! u16); }
                    continue;
                }
                if !utf8_complete(bytes[..]) { throw_uri(es); return v_undef(), false; }
                utf8_to_units(out, bytes[..]);
            }
            return fresh_text_result(es, str_new_units(es, out[..])), true;
        },
        708 => {
            let s, ok = to_string(es, a0);
            if !ok { return v_undef(), false; }
            var out: u16[>..] = [];
            let hex = "0123456789ABCDEF";
            for i in es.strs[s].len {
                let c = unit_at(es, s, i);
                if (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || (c >= 48 && c <= 57) || c == 64 || c == 42 || c == 95 || c == 43 || c == 45 || c == 46 || c == 47 { out.push(c as! u16); }
                else if c < 256 { out.push(37); out.push(hex[(c >> 4) & 15] as u16); out.push(hex[c & 15] as u16); }
                else { out.push(37); out.push(117); for k in 4 { out.push(hex[(c >> (12 - k * 4)) & 15] as u16); } }
            }
            return fresh_text_result(es, str_new_units(es, out[..])), true;
        },
        709 => {
            let s, ok = to_string(es, a0);
            if !ok { return v_undef(), false; }
            var out: u16[>..] = [];
            let len = es.strs[s].len;
            var i: i64 = 0;
            while i < len {
                let c = unit_at(es, s, i);
                if c == 37 && i + 5 < len && unit_at(es, s, i + 1) == 117 {
                    var v: i64 = 0;
                    var good = true;
                    for k in 4 { let d = digit_val(unit_at(es, s, i + 2 + k)); if d < 0 || d > 15 { good = false; } v = v * 16 + d; }
                    if good { out.push(v as! u16); i += 6; continue; }
                }
                if c == 37 && i + 2 < len {
                    let h = digit_val(unit_at(es, s, i + 1));
                    let l = digit_val(unit_at(es, s, i + 2));
                    if h >= 0 && h < 16 && l >= 0 && l < 16 { out.push((h * 16 + l) as! u16); i += 3; continue; }
                }
                out.push(c as! u16);
                i += 1;
            }
            return fresh_text_result(es, str_new_units(es, out[..])), true;
        },
        710 => {
            if !is_callable(es, a0) { throw_type(es, "The callback provided as parameter 1 is not a function."); return v_undef(), false; }
            enqueue(es, Job { kind: JOB_CALLBACK, a: a0, b: v_undef(), c: v_undef() });
            return v_undef(), true;
        },
        711, 713, 719, 720 => {
            let dv = arg(es, ab, argc, 1);
            var delay: i64 = 0;
            if id == 719 { delay = 16; }
            if (id == 711 || id == 713) && dv.k != VK_UNDEF { let n, ok = to_number(es, dv); if n == n && n > 0.0 { delay = n as! i64; } }
            host_clock(es);
            es.timer_seq += 1;
            let tid = es.timer_seq;
            var interval: i64 = -1;
            if id == 713 { interval = max(delay, 1); }
            var fv = a0;
            if !is_callable(es, fv) { fv = v_undef(); }
            if es.no_timers { return v_int(tid), true; }
            var extra: i64 = -1;
            if argc > 2 && id != 719 {
                extra = array_new(es);
                for i in 2..argc { el_push(es, extra, es.stack[ab + i]); }
            }
            schedule_timer(es, HostTimer { async_context: es.async_context, id: tid, due: es.now_ms + delay, fn_v: fv,
                interval: interval, realm: realm_now(es), args: extra });
            return v_int(tid), true;
        },
        712, 714 => {
            let n, ok = to_number(es, a0);
            if n == n {
                let tid = n as! i64;
                let index = es.timer_positions.get(tid);
                if index { remove_timer(es, index); }
            }
            return v_undef(), true;
        },
        716 => {
            let s, ok = to_string(es, a0);
            if !ok { return v_undef(), false; }
            var out: u16[>..] = [];
            var acc: i64 = 0;
            var bits: i64 = 0;
            for i in es.strs[s].len {
                let c = unit_at(es, s, i);
                var d: i64 = -1;
                if c >= 65 && c <= 90 { d = c - 65; }
                else if c >= 97 && c <= 122 { d = c - 71; }
                else if c >= 48 && c <= 57 { d = c + 4; }
                else if c == 43 { d = 62; }
                else if c == 47 { d = 63; }
                else if c == 61 || is_space_unit(c) { continue; }
                else { es.exc = make_error(es, P_ERROR, "The string to be decoded is not correctly encoded."); return v_undef(), false; }
                acc = (acc << 6) | d;
                bits += 6;
                if bits >= 8 { bits -= 8; out.push(((acc >> bits) & 255) as! u16); }
            }
            return fresh_text_result(es, str_new_units(es, out[..])), true;
        },
        717 => {
            let s, ok = to_string(es, a0);
            if !ok { return v_undef(), false; }
            let tbl = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
            var out: u16[>..] = [];
            let len = es.strs[s].len;
            var i: i64 = 0;
            while i < len {
                var b: i64[>..] = [];
                for k in 3 {
                    if i + k < len {
                        let c = unit_at(es, s, i + k);
                        if c > 255 { es.exc = make_error(es, P_ERROR, "Invalid character"); return v_undef(), false; }
                        b.push(c);
                    }
                }
                let n = b.len;
                var x: i64 = 0;
                for k in 3 { x = x << 8; if k < n { x = x | b[k]; } }
                out.push(tbl[(x >> 18) & 63] as u16);
                out.push(tbl[(x >> 12) & 63] as u16);
                if n > 1 { out.push(tbl[(x >> 6) & 63] as u16); } else { out.push(61); }
                if n > 2 { out.push(tbl[x & 63] as u16); } else { out.push(61); }
                i += 3;
            }
            return fresh_text_result(es, str_new_units(es, out[..])), true;
        },
        718 => {
            if a0.k != VK_STR { return a0, true; }
            let start = es.src.len;
            append_str_utf8_src(es, a0.r);
            // Indirect eval runs in the world that supplied the builtin,
            // even if the caller borrowed it from another window.
            let script, world = compile_global_in(es, start, es.src.len, es.objs[f].pv.r);
            if script < 0 { return v_undef(), false; }
            return call0(es, v_obj(script), v_obj(realm_this(es, world)));
        },
        _ => { return v_undef(), true; },
    }
}
fn throw_uri(es: Es&) -> bool { es.exc = make_error(es, P_URI_ERROR, "URI malformed"); return false; }
fn utf8_complete(b: const u8[:]) -> bool {
    if b.len == 0 { return false; }
    let c = b[0];
    var need: i64 = 1;
    if c >= 0xF0 { need = 4; } else if c >= 0xE0 { need = 3; } else if c >= 0xC0 { need = 2; }
    return b.len >= need;
}

// ---------------------------------------------------------------------------
// Errors

recursive fn native_error(es: Es&, id: i64, f: i64, this: Val, ab: i64, argc: i64, construct: bool, nt: Val) -> Val, bool {
    if id >= 750 && id <= 757 {
        var proto = P_ERROR;
        if id == 751 { proto = P_TYPE_ERROR; }
        if id == 752 { proto = P_RANGE_ERROR; }
        if id == 753 { proto = P_SYNTAX_ERROR; }
        if id == 754 { proto = P_REFERENCE_ERROR; }
        if id == 755 { proto = P_EVAL_ERROR; }
        if id == 756 { proto = P_URI_ERROR; }
        if id == 757 {
            let pv, ok = get_from(es, f, A_PROTOTYPE, v_obj(f));
            if ok && pv.k == VK_OBJ { proto = pv.r; }
        }
        var ntv = nt;
        if !construct || nt.k != VK_OBJ { ntv = v_obj(f); }
        let o, ok = ordinary_create_from(es, ntv, proto, OC_ERROR);
        if !ok { return v_undef(), false; }
        var mi: i64 = 0;
        if id == 757 {
            mi = 1;
            let errs = arg(es, ab, argc, 0);
            let arr, ok2 = iterable_to_array(es, errs);
            if !ok2 { return v_undef(), false; }
            put_prop(es, o, A_ERRORS, v_obj(arr), PF_HIDDEN);
        }
        let msg = arg(es, ab, argc, mi);
        if msg.k != VK_UNDEF {
            let s, ok3 = to_string(es, msg);
            if !ok3 { return v_undef(), false; }
            put_prop(es, o, A_MESSAGE, v_str(s), PF_HIDDEN);
        }
        let opts = arg(es, ab, argc, mi + 1);
        if opts.k == VK_OBJ {
            let has, ok4 = has_property(es, opts.r, A_CAUSE);
            if has {
                let c, ok5 = get(es, opts, A_CAUSE);
                put_prop(es, o, A_CAUSE, c, PF_HIDDEN);
            }
        }
        // stack: "Name: message\n    at ..."
        let nm, okn = get(es, v_obj(o), A_NAME);
        let ms, okm = get(es, v_obj(o), A_MESSAGE);
        es.ubuf.clear();
        if nm.k == VK_STR { for u in str_units(es, nm.r) { es.ubuf.push(u); } }
        if ms.k == VK_STR && es.strs[ms.r].len > 0 { push_ascii(es.ubuf, ": "); for u in str_units(es, ms.r) { es.ubuf.push(u); } }
        push_stack(es, es.ubuf, es.fp - 1);
        put_prop(es, o, A_STACK, v_str(str_new_units(es, es.ubuf[..])), PF_HIDDEN);
        return v_obj(o), true;
    }
    if id == 760 {
        if this.k != VK_OBJ { throw_type(es, "Error.prototype.toString called on non-object"); return v_undef(), false; }
        let nv, ok = get(es, this, A_NAME);
        if !ok { return v_undef(), false; }
        var name = atom(es, "Error");
        if nv.k != VK_UNDEF { let s, ok2 = to_string(es, nv); if !ok2 { return v_undef(), false; } name = s; }
        let mv, ok3 = get(es, this, A_MESSAGE);
        if !ok3 { return v_undef(), false; }
        var msg = A_EMPTY;
        if mv.k != VK_UNDEF { let s, ok4 = to_string(es, mv); if !ok4 { return v_undef(), false; } msg = s; }
        if es.strs[name].len == 0 { return v_str(msg), true; }
        if es.strs[msg].len == 0 { return v_str(name), true; }
        let mark = es.ktmp.len;
        es.ktmp.push(name); es.ktmp.push(atom(es, ": ")); es.ktmp.push(msg);
        return v_str(concat_ktmp(es, mark)), true;
    }
    if id == 761 {
        let a0 = arg(es, ab, argc, 0);
        if a0.k == VK_OBJ {
            let s, ok = native_error(es, 760, f, a0, ab, 0, false, v_undef());
            if ok && s.k == VK_STR {
                let st = es.units.len;
                for u in str_units(es, s.r) { es.units.push(u); }
                es.ubuf.clear();
                push_stack(es, es.ubuf, es.fp - 1);
                es.units.append(es.ubuf[..]);
                put_prop(es, a0.r, A_STACK, v_str(str_from_tail(es, st)), PF_HIDDEN);
            }
        }
        return v_undef(), true;
    }
    return v_undef(), true;
}

// ---------------------------------------------------------------------------
// Iterator / generator natives (870-899)

recursive fn native_iter(es: Es&, id: i64, f: i64, this: Val, ab: i64, argc: i64, construct: bool, nt: Val) -> Val, bool {
    let a0 = arg(es, ab, argc, 0);
    match id {
        870, 871 => { return this, true; },
        872 => {
            if this.k != VK_OBJ || es.objs[this.r].cls != OC_ITER { throw_type(es, "next method called on incompatible receiver"); return v_undef(), false; }
            let v, done, ok = builtin_iter_step(es, this.r);
            if !ok { return v_undef(), false; }
            return iter_result(es, v, done), true;
        },
        873, 874, 875 => {
            if this.k != VK_OBJ || es.objs[this.r].cls != OC_GENERATOR { throw_type(es, "next method called on incompatible receiver"); return v_undef(), false; }
            let sid = es.objs[this.r].a;
            let base = es.sp;
            let st = gen_resume(es, sid, gen_mode(id - 873), a0);
            if st == 1 { es.sp = base; return v_undef(), false; }
            let v = pop(es);
            es.sp = base;
            return iter_result(es, v, st != 2), true;
        },
        876, 877, 878 => {
            if this.k != VK_OBJ || es.objs[this.r].cls != OC_GENERATOR {
                let p = promise_new(es);
                let e = make_error(es, P_TYPE_ERROR, "not an async generator");
                promise_reject(es, p, e);
                return v_obj(p), true;
            }
            let p = async_gen_enqueue(es, this.r, gen_mode(id - 876), a0);
            return v_obj(p), true;
        },
        879 => {
            if !construct || (nt.k == VK_OBJ && nt.r == f) { throw_type(es, "Abstract class Iterator not directly constructable"); return v_undef(), false; }
            let o, ok = ordinary_create_from(es, nt, P_ITERATOR, OC_PLAIN);
            return v_obj(o), ok;
        },
        _ => { return v_undef(), true; },
    }
}

// next/return/throw method order -> resume mode (0 next, 1 throw, 2 return).
fn gen_mode(method: i64) -> i64 {
    if method == 1 { return 2; }
    if method == 2 { return 1; }
    return 0;
}

// ---------------------------------------------------------------------------
// console

fn init_console(es: Es&) {
    let c = plain_obj(es);
    put_prop(es, es.global, atom(es, "console"), v_obj(c), PF_HIDDEN);
    def_fn(es, c, "log", 1200, 0);
    def_fn(es, c, "info", 1205, 0);
    def_fn(es, c, "debug", 1206, 0);
    def_fn(es, c, "warn", 1201, 0);
    def_fn(es, c, "error", 1204, 0);
    def_fn(es, c, "trace", 1207, 0);
    def_fn(es, c, "dir", 1208, 0);
    def_fn(es, c, "assert", 1202, 0);
    def_fn(es, c, "timeEnd", 1215, 0);
    def_fn(es, c, "group", 1212, 0);
    def_fn(es, c, "groupCollapsed", 1213, 0);
    def_fn(es, c, "groupEnd", 1214, 0);
    def_fn(es, c, "table", 1209, 0);
    def_fn(es, c, "count", 1211, 0);
    def_fn(es, c, "clear", 1210, 0);
    def_fn(es, c, "dirxml", 1216, 0);
}

fn ib_str(es: Es&, s: i64) {
    let st = es.strs[s];
    var i: i64 = 0;
    while i < st.len {
        var c = es.units[st.start + i] as i64;
        if c >= 0xD800 && c < 0xDC00 && i + 1 < st.len {
            let d = es.units[st.start + i + 1] as i64;
            if d >= 0xDC00 && d < 0xE000 { c = ((c - 0xD800) << 10) + (d - 0xDC00) + 0x10000; i += 1; }
        }
        push_utf8_cp(es.ibuf, c);
        i += 1;
    }
}

// Inspect-ish formatting for console output.
recursive fn inspect(es: Es&, v: Val, depth: i64, top: bool) {
    if v.k == VK_STR {
        if top { ib_str(es, v.r); return; }
        es.ibuf.push('\'');
        ib_str(es, v.r);
        es.ibuf.push('\'');
        return;
    }
    if v.k == VK_NUM { if is_neg_zero(v.n) { es.ibuf.append("-0"); return; } let s = num_to_str(es, v.n); ib_str(es, s); return; }
    if v.k == VK_BIG { let s = big_text(es, v.r, 10); ib_str(es, s); es.ibuf.push('n'); return; }
    if v.k == VK_UNDEF { es.ibuf.append("undefined"); return; }
    if v.k == VK_NULL { es.ibuf.append("null"); return; }
    if v.k == VK_BOOL { if v.r != 0 { es.ibuf.append("true"); } else { es.ibuf.append("false"); } return; }
    if v.k == VK_SYM {
        es.ibuf.append("Symbol(");
        let d = es.syms[v.r].desc;
        if d >= 0 { ib_str(es, d); }
        es.ibuf.append(")");
        return;
    }
    if v.k != VK_OBJ { return; }
    let o = v.r;
    let cls = es.objs[o].cls;
    if es.objs[o].callable {
        let nv, ok = get(es, v, A_NAME);
        if es.objs[o].cls == OC_FUNC && (es.tmpls[es.objs[o].a].flags & TF_CTOR) != 0 { es.ibuf.append("[class "); } else { es.ibuf.append("[Function: "); }
        if ok && nv.k == VK_STR && es.strs[nv.r].len > 0 { ib_str(es, nv.r); } else { es.ibuf.append("(anonymous)"); }
        es.ibuf.append("]");
        return;
    }
    if cls == OC_ERROR {
        let sv, ok = get(es, v, A_STACK);
        if ok && sv.k == VK_STR { ib_str(es, sv.r); return; }
        let s, ok2 = to_string(es, v);
        if ok2 { ib_str(es, s); }
        return;
    }
    if cls == OC_STRING { es.ibuf.append("[String: "); inspect(es, es.objs[o].pv, depth, false); es.ibuf.append("]"); return; }
    if cls == OC_NUMBER { es.ibuf.append("[Number: "); inspect(es, es.objs[o].pv, depth, false); es.ibuf.append("]"); return; }
    if cls == OC_BOOLEAN { es.ibuf.append("[Boolean: "); inspect(es, es.objs[o].pv, depth, false); es.ibuf.append("]"); return; }
    if cls == OC_REGEXP { let s, ok = to_string(es, v); if ok { ib_str(es, s); } return; }
    if cls == OC_DATE { let s, ok = date_iso(es, es.objs[o].pv.n); ib_str(es, s); return; }
    if cls == OC_PROMISE {
        es.ibuf.append("Promise { ");
        let st = es.promises[es.objs[o].a].state;
        if st == PS_PENDING { es.ibuf.append("<pending>"); }
        else { if st == PS_REJECTED { es.ibuf.append("<rejected> "); } inspect(es, es.promises[es.objs[o].a].value, depth + 1, false); }
        es.ibuf.append(" }");
        return;
    }
    if depth > 2 { if cls == OC_ARRAY { es.ibuf.append("[Array]"); } else { es.ibuf.append("[Object]"); } return; }
    if cls == OC_MAP || cls == OC_SET {
        let tab = es.objs[o].a;
        if cls == OC_MAP { es.ibuf.append("Map("); } else { es.ibuf.append("Set("); }
        let sz = es.maptabs[tab].size;
        format(es.ibuf, sz);
        es.ibuf.append(") {");
        var e = es.maptabs[tab].first;
        var first = true;
        while e >= 0 {
            if es.mapents[e].live {
                if !first { es.ibuf.append(","); }
                es.ibuf.append(" ");
                first = false;
                inspect(es, es.mapents[e].key, depth + 1, false);
                if cls == OC_MAP { es.ibuf.append(" => "); inspect(es, es.mapents[e].v, depth + 1, false); }
            }
            e = es.mapents[e].next;
        }
        if !first { es.ibuf.append(" "); }
        es.ibuf.append("}");
        return;
    }
    if cls == OC_ARRAY {
        let n = es.objs[o].el_len;
        es.ibuf.append("[");
        if n == 0 && es.objs[o].count == 0 { es.ibuf.append("]"); return; }
        es.ibuf.append(" ");
        var holes: i64 = 0;
        var first = true;
        for i in n {
            let e = el_get(es, o, i);
            if e.k == VK_HOLE { holes += 1; continue; }
            if holes > 0 {
                if !first { es.ibuf.append(", "); }
                es.ibuf.append("<");
                format(es.ibuf, holes);
                es.ibuf.append(" empty item");
                if holes > 1 { es.ibuf.append("s"); }
                es.ibuf.append(">");
                holes = 0;
                first = false;
            }
            if !first { es.ibuf.append(", "); }
            first = false;
            inspect(es, e, depth + 1, false);
        }
        if holes > 0 {
            if !first { es.ibuf.append(", "); }
            es.ibuf.append("<");
            format(es.ibuf, holes);
            es.ibuf.append(" empty item");
            if holes > 1 { es.ibuf.append("s"); }
            es.ibuf.append(">");
            first = false;
        }
        var p = es.objs[o].first;
        while p >= 0 {
            if (es.props[p].flags & PF_ENUM) != 0 && !key_is_sym(es.props[p].key) {
                if !first { es.ibuf.append(", "); }
                first = false;
                ib_str(es, es.props[p].key);
                es.ibuf.append(": ");
                inspect(es, es.props[p].v, depth + 1, false);
            }
            p = es.props[p].next;
        }
        es.ibuf.append(" ]");
        return;
    }
    let kmark = es.ktmp.len;
    own_keys(es, o, true, true, true);
    let kend = es.ktmp.len;
    // class name prefix
    let proto = es.objs[o].proto;
    if proto < 0 { es.ibuf.append("[Object: null prototype] "); }
    else if proto != P_OBJECT {
        let cv, ok = get_from(es, proto, A_CONSTRUCTOR, v_obj(proto));
        if ok && cv.k == VK_OBJ {
            let nv, ok2 = get(es, cv, A_NAME);
            if ok2 && nv.k == VK_STR && es.strs[nv.r].len > 0 && !str_eq_ascii(es, nv.r, "Object") { ib_str(es, nv.r); es.ibuf.append(" "); }
        }
    }
    if (kend - kmark) == 0 { es.ibuf.append("{}"); return; }
    es.ibuf.append("{ ");
    for kix in kmark..kend {
        let k = es.ktmp[kix];
        let i = kix - kmark;
        if i > 0 { es.ibuf.append(", "); }
        if key_is_sym(k) { es.ibuf.append("["); inspect(es, v_sym(key_sym_id(k)), depth, false); es.ibuf.append("]"); }
        else if is_ident_key(es, k) { ib_str(es, k); }
        else { es.ibuf.append("'"); ib_str(es, k); es.ibuf.append("'"); }
        es.ibuf.append(": ");
        let p = own(es, o, k);
        if p >= 0 && (es.props[p].flags & PF_ACCESSOR) != 0 {
            if es.accessors[es.props[p].access].getter >= 0 && es.accessors[es.props[p].access].setter >= 0 { es.ibuf.append("[Getter/Setter]"); }
            else if es.accessors[es.props[p].access].getter >= 0 { es.ibuf.append("[Getter]"); }
            else { es.ibuf.append("[Setter]"); }
            continue;
        }
        let e, ok = get(es, v, k);
        if ok { inspect(es, e, depth + 1, false); }
    }
    es.ktmp.resize(kmark);
    es.ibuf.append(" }");
}
fn is_ident_key(es: const Es&, k: i64) -> bool {
    let s = es.strs[k];
    if s.len == 0 { return false; }
    for i in s.len {
        let c = es.units[s.start + i] as i64;
        let ok = (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || c == 95 || c == 36 || (i > 0 && c >= 48 && c <= 57);
        if !ok { return false; }
    }
    return true;
}

// printf-style console formatting appended to es.ibuf.
recursive fn console_format(es: Es&, ab: i64, argc: i64) {
    if argc > 0 && es.stack[ab].k == VK_STR {
        let fmt = es.stack[ab].r;
        let len = es.strs[fmt].len;
        var has_fmt = false;
        for k in len { if unit_at(es, fmt, k) == 37 { has_fmt = true; } }
        if has_fmt {
            var ai: i64 = 1;
            var i: i64 = 0;
            var lit: i64 = 0;
            while i < len {
                let c = unit_at(es, fmt, i);
                if c == 37 && i + 1 < len {
                    let d = unit_at(es, fmt, i + 1);
                    if d == 37 { ib_units(es, fmt, lit, i + 1); i += 2; lit = i; continue; }
                    if d == 99 { ib_units(es, fmt, lit, i); ai += 1; i += 2; lit = i; continue; }
                    if (d == 115 || d == 100 || d == 105 || d == 102 || d == 111 || d == 79 || d == 106) && ai < argc {
                        ib_units(es, fmt, lit, i);
                        let v = es.stack[ab + ai];
                        ai += 1;
                        if d == 100 || d == 105 {
                            let n, ok = to_number(es, v);
                            var x = n;
                            if d == 105 { x = trunc_f(n); }
                            inspect(es, v_num(x), 0, true);
                        } else if d == 102 { let n, ok = to_number(es, v); inspect(es, v_num(n), 0, true); }
                        else if d == 115 && v.k != VK_OBJ { inspect(es, v, 0, true); }
                        else { inspect(es, v, 0, d == 115 && v.k == VK_STR); }
                        i += 2;
                        lit = i;
                        continue;
                    }
                }
                i += 1;
            }
            ib_units(es, fmt, lit, len);
            for j in ai..argc { es.ibuf.push(' '); inspect(es, es.stack[ab + j], 0, true); }
            return;
        }
    }
    for j in argc {
        if j > 0 { es.ibuf.push(' '); }
        inspect(es, es.stack[ab + j], 0, true);
    }
}
fn ib_units(es: Es&, s: i64, lo: i64, hi: i64) {
    if hi <= lo { return; }
    let sub = str_slice(es, s, lo, hi);
    ib_str(es, sub);
}

recursive fn native_console(es: Es&, id: i64, this: Val, ab: i64, argc: i64) -> Val, bool {
    // A browser page sends structured arguments over CDP. Only the
    // standalone VM and the host have a second, plain-text console sink.
    if es.hosted {
        console_call(es, id, ab, argc);
        return v_undef(), true;
    }
    let mark = es.ibuf.len;
    if id == 1202 {
        if argc > 0 && truthy(es, es.stack[ab]) { return v_undef(), true; }
        es.ibuf.append("Assertion failed");
        if argc > 1 { es.ibuf.append(": "); console_format(es, ab + 1, argc - 1); }
    } else {
        console_format(es, ab, argc);
    }
    es.ibuf.push('\n');
    console_call(es, id, ab, argc);
    emit_console(es, mark);
    return v_undef(), true;
}
// Move es.ibuf[mark..] to the console sink and pop it.
fn emit_console(es: Es&, mark: i64) {
    for i in mark..es.ibuf.len { es.console.push(es.ibuf[i]); }
    es.ibuf.resize(mark);
}
