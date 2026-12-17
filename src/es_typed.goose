// Array buffers and their views. An OC_BUFFER's bytes are a region of
// es.bytes (a = start, b = length, c = the most it may grow to or -1, d = BF_
// flags). An OC_HOST object is an integer-indexed view: a = element kind, b =
// buffer object, c = byte offset, d = length, or -1 when it follows its buffer.
// The shared prototype is installed by dd_web_runtime.js.
import es_vm;
import binary;

const TK_U8: i64 = 0;
const TK_I8: i64 = 1;
const TK_U16: i64 = 2;
const TK_I16: i64 = 3;
const TK_U32: i64 = 4;
const TK_I32: i64 = 5;
const TK_F32: i64 = 6;
const TK_F64: i64 = 7;
const TK_U8C: i64 = 8;
const TK_I64: i64 = 9;
const TK_U64: i64 = 10;
const TK_F16: i64 = 11;

const BF_DETACHED: i64 = 1;
const BF_SHARED: i64 = 2;
const BF_KEEP: i64 = 4;      // may not be detached

fn buffer_flags(es: const Es&, o: i64) -> i64 { return max(0, es.objs[o].d); }
// Elements a view has now.
fn typed_len(es: const Es&, o: i64) -> i64 {
    let x = es.objs[o];
    let n = es.objs[x.b].b;
    if (buffer_flags(es, x.b) & BF_DETACHED) != 0 { return 0; }
    if x.d < 0 { if x.c > n { return 0; } return (n - x.c) / typed_size(x.a); }
    if x.c + x.d * typed_size(x.a) > n { return 0; }
    return x.d;
}
// Is all of it outside of its buffer?
fn typed_lost(es: const Es&, o: i64) -> bool {
    let x = es.objs[o];
    if (buffer_flags(es, x.b) & BF_DETACHED) != 0 { return true; }
    if x.d < 0 { return x.c > es.objs[x.b].b; }
    return x.c + x.d * typed_size(x.a) > es.objs[x.b].b;
}
fn typed_size(k: i64) -> i64 {
    if k == TK_U16 || k == TK_I16 || k == TK_F16 { return 2; }
    if k == TK_U32 || k == TK_I32 || k == TK_F32 { return 4; }
    if k == TK_F64 || k == TK_I64 || k == TK_U64 { return 8; }
    return 1;
}
// Little-endian unsigned number at `at`.
fn bytes_load(data: const u8[:], at: i64, n: i64, little: bool) -> u64 {
    var v: u64 = 0;
    for i in n {
        var j = n - 1 - i;
        if !little { j = i; }
        v = (v << 8) | (data[at + j] as u64);
    }
    return v;
}
// IEEE half precision, to the nearest and to even.
fn half_of(x: f64) -> u64 {
    let bits = f64_bits(x);
    let sign = (bits >> 48) & 32768;
    if x != x { return 32256; }
    var a = x;
    if a < 0.0 { a = -a; }
    if a >= 65520.0 { return sign | 31744; }
    // units in the last place of the result
    var ulp = 0.000000059604644775390625;
    var e: u64 = 0;
    while a >= ulp * 2048.0 { ulp = ulp * 2.0; e += 1; }
    let q = a / ulp;
    let f = floor(q);
    var n = f as! u64;
    if q - f > 0.5 || (q - f == 0.5 && (n & 1) == 1) { n += 1; }
    // a significand from 1024 on adds the first exponent bit by itself
    return sign | ((e << 10) + n);
}
fn half_to(u: u64) -> f64 {
    let e = (u >> 10) & 31;
    var m = (u & 1023) as f64;
    if e == 31 { if (u & 1023) != 0 { return 0.0 / 0.0; } m = 1.0 / 0.0; }
    else {
        if e != 0 { m += 1024.0; }
        m = m * 0.000000059604644775390625;
        var i = e;
        while i > 1 { m = m * 2.0; i -= 1; }
    }
    if (u & 32768) != 0 { return -m; }
    return m;
}
fn bytes_read(data: const u8[:], at: i64, k: i64, little: bool) -> f64 {
    let n = typed_size(k);
    let u = bytes_load(data, at, n, little);
    if k == TK_F64 { return f64_from(u); }
    if k == TK_F32 { return binary::f32_of_bits(u as! u32) as f64; }
    if k == TK_F16 { return half_to(u); }
    if k == TK_U64 { return u as f64; }
    if k == TK_I64 {
        if (u >> 63) != 0 { return -((18446744073709551615 - u + 1) as f64); }
        return u as f64;
    }
    let i = u as! i64;
    if (k == TK_I8 || k == TK_I16 || k == TK_I32) && (i >> (n * 8 - 1)) != 0 { return (i - (1 << (n * 8))) as f64; }
    return i as f64;
}
fn bytes_write(es: Es&, at: i64, k: i64, x: f64, little: bool) {
    let n = typed_size(k);
    var u: u64 = 0;
    if k == TK_F64 { u = f64_bits(x); }
    else if k == TK_F32 { u = binary::bits_of_f32(x as! f32) as u64; }
    else if k == TK_F16 { u = half_of(x); }
    else if k == TK_U8C {
        var c = x;
        if !(c > 0.0) { c = 0.0; }
        if c > 255.0 { c = 255.0; }
        let f = floor(c);
        var i = f as! i64;
        if c - f > 0.5 || (c - f == 0.5 && (i & 1) == 1) { i += 1; }
        u = i as! u64;
    }
    else if n == 8 {
        // modulo 2^64, as far as a double tells
        let t = trunc_f(x);
        let hi = to_uint32(floor(t / 4294967296.0));
        let lo = to_uint32(t);
        u = ((hi as! u64) << 32) | (lo as! u64);
    }
    else { u = to_uint32(x) as! u64; }
    for i in n {
        var j = i;
        if !little { j = n - 1 - i; }
        es.bytes[at + j] = ((u >> ((i * 8) as! u64)) & 255) as! u8;
    }
}

fn bytes_store(es: Es&, at: i64, u: u64, little: bool) {
    for i in 8 {
        var j = i;
        if !little { j = 7 - i; }
        es.bytes[at + j] = ((u >> ((i * 8) as! u64)) & 255) as! u8;
    }
}
fn typed_at(es: const Es&, o: i64, i: i64) -> i64 {
    let x = es.objs[o];
    return es.objs[x.b].a + x.c + i * typed_size(x.a);
}
// Element i of a view, undefined when out of range.
fn typed_get(es: Es&, o: i64, i: i64) -> Val {
    if i < 0 || i >= typed_len(es, o) { return v_undef(); }
    let kd = es.objs[o].a;
    let at = typed_at(es, o, i);
    if kd == TK_I64 || kd == TK_U64 { return big_of_u64(es, bytes_load(es.bytes[..], at, 8, true), kd == TK_I64); }
    return v_num(bytes_read(es.bytes[..], at, kd, true));
}
fn typed_put(es: Es&, o: i64, i: i64, x: f64) {
    if i < 0 || i >= typed_len(es, o) { return; }
    let at = typed_at(es, o, i);
    let k = es.objs[o].a;
    bytes_write(es, at, k, x, true);
}

// ToBigInt: the atom.
recursive fn to_bigint(es: Es&, v: Val) -> i64, bool {
    let p, ok = to_primitive(es, v, 1);
    if !ok { return 0, false; }
    if p.k == VK_BIG { return p.r, true; }
    if p.k == VK_BOOL { if p.r != 0 { return big_one(es), true; } return atom(es, "0"), true; }
    if p.k == VK_STR {
        let b = big_parse(es, p.r);
        if b >= 0 { return b, true; }
    }
    if p.k == VK_SYM { throw_type(es, "Cannot convert Symbol() to a BigInt"); return 0, false; }
    let s, ok2 = to_string(es, p);
    if !ok2 { return 0, false; }
    var m: u8[>..] = [];
    m.append("Cannot convert ");
    units_to_utf8(m, str_units(es, s));
    m.append(" to a BigInt");
    if p.k == VK_STR { throw_syntax(es, m[..]); } else { throw_type(es, m[..]); }
    return 0, false;
}
// The element a key names: -1 for other names; a number that cannot be an
// index names an element that is never there.
fn view_index(es: Es&, key: i64) -> i64 {
    let i = str_index(es, key);
    if i >= 0 { return i; }
    let s = es.strs[key];
    if s.len == 0 { return -1; }
    let c = es.units[s.start] as i64;
    if !((c >= '0' && c <= '9') || c == '-' || c == 'I' || c == 'N') { return -1; }
    if s.len == 2 && c == '-' && es.units[s.start + 1] as i64 == '0' { return 9007199254740991; }
    let x = units_to_num(str_units(es, key)); let n = num_to_str(es, x);
    if intern(es, n) == key { return 9007199254740991; }
    return -1;
}
// Forms, selects and documents have their parts as properties: what a node's
// property is when it is one of those, and whether it is.
const NODE_FORM: i64 = 1;
const NODE_SELECT: i64 = 2;
const NODE_DOC: i64 = 3;
fn node_hook(es: Es&, o: i64, name: const u8[:]) -> Val {
    let r = node_realm(es, es.objs[o].a);
    let h = es.realms[r].hooks;
    if h < 0 { return v_undef(); }
    let p = own_prop(es, h, atom(es, name));
    if p < 0 { return v_undef(); }
    return es.props[p].v;
}
fn node_could(es: Es&, o: i64, key: i64) -> bool {
    if key_is_sym(key) { return false; }
    if str_index(es, key) >= 0 { return es.objs[o].b != NODE_DOC; }
    return es.objs[o].b != NODE_SELECT && es.names_used.contains(key);
}
recursive fn node_named(es: Es&, o: i64, key: i64) -> Val, bool, bool {
    if !node_could(es, o, key) { return v_undef(), false, true; }
    let f = node_hook(es, o, "named");
    if f.k != VK_OBJ { return v_undef(), false, true; }
    let v, ok = call2(es, f, v_undef(), v_obj(o), v_str(key));
    return v, !ok || v.k != VK_UNDEF, ok;
}
recursive fn node_named_set(es: Es&, o: i64, key: i64, v: Val) -> bool, bool {
    if !node_could(es, o, key) { return false, true; }
    if es.objs[o].b == NODE_SELECT {
        let f = node_hook(es, o, "namedSet");
        if f.k != VK_OBJ { return false, true; }
        let _r, ok = call3(es, f, v_undef(), v_obj(o), v_str(key), v);
        return true, ok;
    }
    let _v, has, ok = node_named(es, o, key);
    if has { es.set_failed = true; }
    return has, ok;
}
recursive fn node_names(es: Es&, o: i64, enum_only: bool) {
    let f = node_hook(es, o, "namedKeys");
    if f.k != VK_OBJ { return; }
    let l, ok = call2(es, f, v_undef(), v_obj(o), v_bool(enum_only));
    if !ok || l.k != VK_OBJ { return; }
    for i in es.objs[l.r].el_len { let k = el_get(es, l.r, i); let a = intern(es, k.r); es.ktmp.push(a); }
}
// Property hooks of views: value, handled?, no exception?
fn host_get(es: Es&, o: i64, key: i64, receiver: Val) -> Val, bool, bool {
    if key_is_sym(key) { return v_undef(), false, true; }
    let i = view_index(es, key);
    if i < 0 { return v_undef(), false, true; }
    return typed_get(es, o, i), true, true;
}
recursive fn host_set(es: Es&, o: i64, key: i64, v: Val, receiver: Val) -> bool, bool {
    if key_is_sym(key) { return false, true; }
    let i = view_index(es, key);
    if i < 0 { return false, true; }
    if es.objs[o].a == TK_I64 || es.objs[o].a == TK_U64 {
        let b, ok = to_bigint(es, v);
        if !ok { return true, false; }
        if i < typed_len(es, o) { let u = big_to_u64(es, b); bytes_store(es, typed_at(es, o, i), u, true); }
        return true, true;
    }
    let n, ok = to_number(es, v);
    if !ok { return true, false; }
    typed_put(es, o, i, n);
    return true, true;
}
fn host_has_own(es: Es&, o: i64, key: i64) -> bool {
    if key_is_sym(key) { return false; }
    let i = str_index(es, key);
    return i >= 0 && i < typed_len(es, o);
}
fn host_own_keys(es: Es&, o: i64) {
    for i in typed_len(es, o) { let k = index_atom(es, i); es.ktmp.push(k); }
}

fn buffer_new(es: Es&, n: i64, proto: i64) -> i64 {
    let o = obj_new(es, proto, OC_BUFFER);
    es.objs[o].a = es.bytes.len;
    es.objs[o].b = n;
    es.bytes.resize(es.bytes.len + n, 0);
    return o;
}
fn buffer_copy(es: Es&, from: i64, to: i64, n: i64) {
    if from < to { for i in n { es.bytes[to + n - 1 - i] = es.bytes[from + n - 1 - i]; } }
    else { for i in n { es.bytes[to + i] = es.bytes[from + i]; } }
}
const VIEW_BUFFER: i64 = 2015;
const VIEW_OFFSET: i64 = 2016;
const VIEW_BYTES: i64 = 2017;
const VIEW_LENGTH: i64 = 2018;
const VIEW_SET: i64 = 2019;

fn view_big(kind: i64) -> bool { return kind == TK_I64 || kind == TK_U64; }

// Both views have been validated. Matching layouts can copy raw bytes,
// including NaN payloads. Snapshot overlapping conversions before writing.
fn copy_view(es: Es&, dst: i64, at: i64, src: i64, n: i64) -> bool {
    let a = es.objs[src].a;
    let b = es.objs[dst].a;
    if view_big(a) != view_big(b) { return throw_type(es, "Cannot mix BigInt and other types"); }
    let from = typed_at(es, src, 0);
    let to = typed_at(es, dst, at);
    let width = typed_size(a);
    if a == b || view_big(a) {
        buffer_copy(es, from, to, n * width);
        return true;
    }
    let step = typed_size(b);
    var snapshot: u8[>..] = [];
    if from < to + n * step && to < from + n * width {
        snapshot.append(es.bytes[from..from + n * width]);
    }
    for i in n {
        let x = if snapshot.len > 0 { bytes_read(snapshot[..], i * width, a, true) }
                else { bytes_read(es.bytes[..], from + i * width, a, true) };
        bytes_write(es, to + i * step, b, x, true);
    }
    return true;
}

recursive fn copy_array_like(es: Es&, dst: i64, at: i64, src: Val, n: i64) -> bool {
    for i in n {
        if !charge_step(es) { return false; }
        let v, ok = get_index(es, src, i as f64);
        if !ok { return false; }
        // Conversion can resize or detach the target. Recheck each store.
        if view_big(es.objs[dst].a) {
            let b, valid = to_bigint(es, v);
            if !valid { return false; }
            if at + i < typed_len(es, dst) {
                bytes_store(es, typed_at(es, dst, at + i), big_to_u64(es, b), true);
            }
        } else {
            let x, valid = to_number(es, v);
            if !valid { return false; }
            typed_put(es, dst, at + i, x);
        }
    }
    return true;
}

recursive fn native_view(es: Es&, id: i64, this: Val, ab: i64, argc: i64) -> Val, bool {
    if this.k != VK_OBJ || es.objs[this.r].cls != OC_HOST {
        return v_undef(), throw_type(es, "this is not a typed array.");
    }
    let o = this.r;
    if id == VIEW_BUFFER { return v_obj(es.objs[o].b), true; }
    if id == VIEW_OFFSET { return v_int(if typed_lost(es, o) { 0 } else { es.objs[o].c }), true; }
    if id == VIEW_BYTES { return v_int(typed_len(es, o) * typed_size(es.objs[o].a)), true; }
    if id == VIEW_LENGTH { return v_int(typed_len(es, o)), true; }

    let src = arg(es, ab, argc, 0);
    let offset, ok = to_number(es, arg(es, ab, argc, 1));
    if !ok { return v_undef(), false; }
    let at = to_integer_f(offset);
    if at < 0.0 { return v_undef(), throw_range(es, "offset is out of bounds"); }
    if typed_lost(es, o) { return v_undef(), throw_type(es, "Invalid target buffer"); }
    let capacity = typed_len(es, o);
    let view = src.k == VK_OBJ && es.objs[src.r].cls == OC_HOST;
    if view && typed_lost(es, src.r) { return v_undef(), throw_type(es, "Invalid source buffer"); }
    let n, valid = len_of(es, src);
    if !valid { return v_undef(), false; }
    if at > (capacity - n) as f64 { return v_undef(), throw_range(es, "offset is out of bounds"); }
    if view { return v_undef(), copy_view(es, o, at as! i64, src.r, n); }
    return v_undef(), copy_array_like(es, o, at as! i64, src, n);
}

// Each native constructor stores its intrinsic view and buffer prototypes
// in b and c. Both are ordinary GC references, even after global rebinding.
const VIEW_CTOR: i64 = 2021;

recursive fn view_index_arg(es: Es&, v: Val) -> i64, bool {
    let x, ok = to_number(es, v);
    if !ok { return 0, false; }
    let n = to_integer_f(x);
    if n < 0.0 || n > 2147483647.0 { return 0, throw_range(es, "Invalid typed array index"); }
    return n as! i64, true;
}

fn init_view(es: Es&, o: i64, kind: i64, buffer: i64, offset: i64, length: i64) -> Val {
    es.objs[o].a = kind;
    es.objs[o].b = buffer;
    es.objs[o].c = offset;
    es.objs[o].d = length;
    return v_obj(o);
}

recursive fn construct_view(es: Es&, f: i64, nt: Val, ab: i64, argc: i64) -> Val, bool {
    let kind = es.objs[f].a - VIEW_CTOR;
    let size = typed_size(kind);
    let o, made = ordinary_create_from(es, nt, es.objs[f].b, OC_HOST);
    if !made { return v_undef(), false; }
    var src = arg(es, ab, argc, 0);
    var n: i64 = 0;
    if src.k != VK_OBJ {
        let count, ok = view_index_arg(es, src);
        if !ok { return v_undef(), false; }
        n = count;
    } else if es.objs[src.r].cls == OC_BUFFER {
        let offset, ok = view_index_arg(es, arg(es, ab, argc, 1));
        if !ok { return v_undef(), false; }
        if offset % size != 0 { return v_undef(), throw_range(es, "Misaligned typed array offset"); }
        let length = arg(es, ab, argc, 2);
        let count, valid = view_index_arg(es, length);
        if !valid { return v_undef(), false; }
        // Both argument conversions may have executed arbitrary JS.
        if (buffer_flags(es, src.r) & BF_DETACHED) != 0 {
            return v_undef(), throw_type(es, "Cannot construct a view on a detached ArrayBuffer");
        }
        let total = es.objs[src.r].b;
        if offset + count * size > total { return v_undef(), throw_range(es, "Invalid typed array length"); }
        n = count;
        if length.k == VK_UNDEF {
            if es.objs[src.r].c >= 0 { n = -1; }
            else {
                if total % size != 0 { return v_undef(), throw_range(es, "Misaligned buffer length"); }
                n = (total - offset) / size;
            }
        }
        return init_view(es, o, kind, src.r, offset, n), true;
    } else if es.objs[src.r].cls == OC_HOST {
        if typed_lost(es, src.r) { return v_undef(), throw_type(es, "Invalid source buffer"); }
        n = typed_len(es, src.r);
    } else {
        // Resolve Symbol.iterator once. Iterable contents are collected
        // before element conversion, unlike array-like indexed properties.
        let method, ok = get(es, src, key_sym(SYM_ITERATOR));
        if !ok { return v_undef(), false; }
        if !is_nullish(method) {
            let it, nx, started = iterator_from_method(es, src, method);
            if !started { return v_undef(), false; }
            let items, complete = collect_iterator(es, it, nx);
            if !complete { return v_undef(), false; }
            src = v_obj(items);
        }
        let count, valid = len_of(es, src);
        if !valid { return v_undef(), false; }
        n = count;
    }
    if n > 2147483647 { return v_undef(), throw_range(es, "Invalid typed array length"); }
    let buffer, allocated = alloc_buffer(es, n * size, es.objs[f].c);
    if !allocated { return v_undef(), false; }
    let result = init_view(es, o, kind, buffer, 0, n);
    if src.k != VK_OBJ { return result, true; }
    if es.objs[src.r].cls == OC_HOST { return result, copy_view(es, o, 0, src.r, n); }
    return result, copy_array_like(es, o, 0, src, n);
}

fn alloc_buffer(es: Es&, n: i64, proto: i64) -> i64, bool {
    if es.heap_limit > 0 && n > es.heap_limit - js_heap_bytes(es) {
        es.heap_exceeded = true;
        es.fuel = 0;
        return -1, false;
    }
    return buffer_new(es, n, proto), true;
}

// Internal ArrayBuffer and DataView primitives used by dd_web_runtime.js.
recursive fn native_bytes(es: Es&, id: i64, ab: i64, argc: i64) -> Val, bool {
    let a0 = arg(es, ab, argc, 0);
    let a1 = arg(es, ab, argc, 1);
    let a2 = arg(es, ab, argc, 2);
    let a3 = arg(es, ab, argc, 3);
    let a4 = arg(es, ab, argc, 4);
    if id == 1464 { // buffer(n, proto)
        let o, ok = alloc_buffer(es, a0.n as! i64, a1.r);
        if !ok { return v_undef(), false; }
        return v_obj(o), true;
    }
    if id == 1465 { // bufferLength(x), -1 when not a buffer
        if a0.k != VK_OBJ || es.objs[a0.r].cls != OC_BUFFER { return v_int(-1), true; }
        return v_int(es.objs[a0.r].b), true;
    }
    if id == 1466 { // typed(kind, buffer, offset, length, proto)
        let o = obj_new(es, a4.r, OC_HOST);
        return init_view(es, o, a0.n as! i64, a1.r, a2.n as! i64, a3.n as! i64), true;
    }
    if id == 1467 { // typedInfo(x, 0 kind | 1 buffer | 2 offset | 3 length); kind -1 when not a view
        if a0.k != VK_OBJ || es.objs[a0.r].cls != OC_HOST { return v_int(-1), true; }
        let x = es.objs[a0.r];
        if a1.n == 0.0 { return v_int(x.a), true; }
        if a1.n == 1.0 { return v_obj(x.b), true; }
        if a1.n == 2.0 { if typed_lost(es, a0.r) { return v_int(0), true; } return v_int(x.c), true; }
        if a1.n == 4.0 { return v_bool(x.d < 0), true; }
        if a1.n == 6.0 { return v_bool(x.d < 0), true; }
        if a1.n == 5.0 { return v_bool(typed_lost(es, a0.r)), true; }
        return v_int(typed_len(es, a0.r)), true;
    }
    if id == 1468 { // bytesCopy(from, at, to, at, n)
        buffer_copy(es, es.objs[a0.r].a + (a1.n as! i64), es.objs[a2.r].a + (a3.n as! i64), a4.n as! i64);
        return v_undef(), true;
    }
    if id == 1469 { // bytesGet(buffer, at, kind, little)
        let at = es.objs[a0.r].a + (a1.n as! i64);
        let little = truthy(es, a3);
        if a2.n == 9.0 || a2.n == 10.0 { return big_of_u64(es, bytes_load(es.bytes[..], at, 8, little), a2.n == 9.0), true; }
        return v_num(bytes_read(es.bytes[..], at, a2.n as! i64, little)), true;
    }
    if id == 1470 { // bytesSet(buffer, at, kind, value, little)
        let lit = truthy(es, a4);
        if a2.n == 9.0 || a2.n == 10.0 {
            let b, ok = to_bigint(es, a3);
            if !ok { return v_undef(), false; }
            let u = big_to_u64(es, b);
            bytes_store(es, es.objs[a0.r].a + (a1.n as! i64), u, lit);
            return v_undef(), true;
        }
        let n, ok = to_number(es, a3);
        if !ok { return v_undef(), false; }
        bytes_write(es, es.objs[a0.r].a + (a1.n as! i64), a2.n as! i64, n, lit);
        return v_undef(), true;
    }
    if id == 1471 { // latin1(buffer, at, n): the bytes as a string
        let st = es.objs[a0.r].a + (a1.n as! i64);
        let u0 = es.units.len;
        for i in (a2.n as! i64) { es.units.push(es.bytes[st + i] as u16); }
        return v_str(str_from_tail(es, u0)), true;
    }
    if id == 1500 { // bufferInfo(buffer, 0 detached | 1 shared | 2 the most it may hold, or -1 | 3 kept)
        let fl = buffer_flags(es, a0.r);
        if a1.n == 0.0 { return v_bool((fl & BF_DETACHED) != 0), true; }
        if a1.n == 1.0 { return v_bool((fl & BF_SHARED) != 0), true; }
        if a1.n == 3.0 { return v_bool((fl & BF_KEEP) != 0), true; }
        return v_int(es.objs[a0.r].c), true;
    }
    if id == 1505 { // classOf(object): what kind of object the engine takes it for
        if a0.k != VK_OBJ { return v_int(-1), true; }
        return v_int(es.objs[a0.r].cls), true;
    }
    if id == 1501 { // bufferMark(buffer, the most it may hold, flags): the buffer is made that long first
        es.objs[a0.r].c = a1.n as! i64;
        es.objs[a0.r].d = a2.n as! i64;
        return a0, true;
    }
    if id == 1502 { // bufferResize(buffer, n)
        let was = es.objs[a0.r].b;
        let now = a1.n as! i64;
        let at = es.objs[a0.r].a;
        for i in now..was { es.bytes[at + i] = 0; }
        es.objs[a0.r].b = now;
        return v_undef(), true;
    }
    if id == 1503 { // detach(buffer)
        let fl = buffer_flags(es, a0.r);
        es.objs[a0.r].d = fl | BF_DETACHED;
        es.objs[a0.r].b = 0;
        return v_undef(), true;
    }
    if id == 1504 { // move(buffer, proto): another buffer with its bytes; it loses them
        let x = es.objs[a0.r];
        let o = obj_new(es, a1.r, OC_BUFFER);
        es.objs[o].a = x.a;
        es.objs[o].b = x.b;
        es.objs[o].c = x.c;
        es.objs[o].d = x.d;
        es.objs[a0.r].d = max(0, x.d) | BF_DETACHED;
        es.objs[a0.r].b = 0;
        return v_obj(o), true;
    }
    if id == 1472 { // unlatin1(string, buffer): the string's units into the buffer
        let s = es.strs[a0.r];
        let to = es.objs[a1.r].a;
        for i in s.len { es.bytes[to + i] = (es.units[s.start + i] & 255) as! u8; }
        return v_undef(), true;
    }
    return v_undef(), true;
}
