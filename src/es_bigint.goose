// BigInt. A value is the atom of its hexadecimal text ("-" for negatives, no
// leading zeros), so equal values are the same atom. Arithmetic unpacks the
// text into 16-bit limbs, least first: operands in es.ba and es.bb, results
// in es.bc (and remainders in es.bd).
import es_core;

const VK_BIG: i32 = 9;
const MIX_ERROR = "Cannot mix BigInt and other types, use explicit conversions";

fn v_big(a: i64) -> Val { return Val { k: VK_BIG, r: a as i32, n: 0.0 }; }
fn big_hex(c: i64) -> i64 { if c <= '9' { return c - '0'; } return (c | 32) - 'a' + 10; }
fn big_neg(es: const Es&, a: i64) -> bool { return es.units[es.strs[a].start] as i64 == '-'; }
fn big_zero(es: const Es&, a: i64) -> bool { let s = es.strs[a]; return s.len == 1 && es.units[s.start] as i64 == '0'; }
// The magnitude of atom a into es.ba or es.bb.
fn big_load(es: Es&, a: i64, second: bool) {
    let s = es.strs[a];
    var lo = s.start;
    if es.units[lo] as i64 == '-' { lo += 1; }
    var i = s.start + s.len;
    if second { es.bb.clear(); } else { es.ba.clear(); }
    while i > lo {
        let j = max(lo, i - 4);
        var v: i64 = 0;
        for k in j..i { v = v * 16 + big_hex(es.units[k] as i64); }
        if second { es.bb.push(v); } else { es.ba.push(v); }
        i = j;
    }
    if second { big_trim(es.bb); } else { big_trim(es.ba); }
}
fn big_trim(v: i64[>..]&) { while v.len > 0 && v[v.len - 1] == 0 { v.resize(v.len - 1); } }
// The value with magnitude es.bc.
fn big_store(es: Es&, neg: bool) -> Val {
    big_trim(es.bc);
    if es.bc.len == 0 { return v_big(atom(es, "0")); }
    let u0 = es.units.len;
    if neg { es.units.push('-'); }
    var i = es.bc.len - 1;
    var started = false;
    while i >= 0 {
        for k in 4 {
            let d = (es.bc[i] >> (12 - k * 4)) & 15;
            if d != 0 { started = true; }
            if !started { continue; }
            if d < 10 { es.units.push((48 + d) as! u16); } else { es.units.push((87 + d) as! u16); }
        }
        i -= 1;
    }
    // This temporary entry can be popped. Keep it out of the text cache.
    let s = es.strs.len;
    es.strs.push(Str { start: u0, len: es.units.len - u0 });
    let at = intern(es, s);
    if at != s { es.strs.resize(s); es.units.resize(u0); }
    return v_big(at);
}
fn big_cmp_mag(es: const Es&) -> i64 {
    if es.ba.len != es.bb.len { if es.ba.len < es.bb.len { return -1; } return 1; }
    var i = es.ba.len - 1;
    while i >= 0 {
        if es.ba[i] != es.bb[i] { if es.ba[i] < es.bb[i] { return -1; } return 1; }
        i -= 1;
    }
    return 0;
}
fn big_add_mag(es: Es&) {
    es.bc.clear();
    var carry: i64 = 0;
    for i in max(es.ba.len, es.bb.len) {
        if i < es.ba.len { carry += es.ba[i]; }
        if i < es.bb.len { carry += es.bb[i]; }
        es.bc.push(carry & 65535);
        carry = carry >> 16;
    }
    if carry > 0 { es.bc.push(carry); }
}
// es.ba - es.bb, or the other way round; the first must not be smaller.
fn big_sub_mag(es: Es&, swap: bool) {
    es.bc.clear();
    var borrow: i64 = 0;
    for i in max(es.ba.len, es.bb.len) {
        var x: i64 = 0;
        var y: i64 = 0;
        if i < es.ba.len { x = es.ba[i]; }
        if i < es.bb.len { y = es.bb[i]; }
        if swap { let t = x; x = y; y = t; }
        var d = x - y - borrow;
        borrow = 0;
        if d < 0 { d += 65536; borrow = 1; }
        es.bc.push(d);
    }
}
fn big_compare(es: Es&, a: i64, b: i64) -> i64 {
    if a == b { return 0; }
    let na = big_neg(es, a);
    let nb = big_neg(es, b);
    if na != nb { if na { return -1; } return 1; }
    big_load(es, a, false);
    big_load(es, b, true);
    let c = big_cmp_mag(es);
    if na { return -c; }
    return c;
}
fn big_add(es: Es&, a: i64, b: i64, minus: bool) -> Val {
    let na = big_neg(es, a);
    var nb = big_neg(es, b);
    if minus { nb = !nb; }
    big_load(es, a, false);
    big_load(es, b, true);
    if na == nb { big_add_mag(es); return big_store(es, na); }
    let swap = big_cmp_mag(es) < 0;
    big_sub_mag(es, swap);
    if swap { return big_store(es, nb); }
    return big_store(es, na);
}
fn big_mul(es: Es&, a: i64, b: i64) -> Val {
    big_load(es, a, false);
    big_load(es, b, true);
    es.bc.clear();
    es.bc.resize(es.ba.len + es.bb.len + 1, 0);
    for i in es.ba.len {
        var carry: i64 = 0;
        let x = es.ba[i];
        for j in es.bb.len {
            let t = es.bc[i + j] + x * es.bb[j] + carry;
            es.bc[i + j] = t & 65535;
            carry = t >> 16;
        }
        var k = i + es.bb.len;
        while carry > 0 { let t = es.bc[k] + carry; es.bc[k] = t & 65535; carry = t >> 16; k += 1; }
    }
    return big_store(es, big_neg(es, a) != big_neg(es, b));
}
// es.ba / es.bb: the quotient to es.bc, the remainder to es.bd.
fn big_div_mag(es: Es&) {
    es.bc.clear();
    es.bd.clear();
    let n = es.bb.len;
    if n == 1 {
        es.bc.resize(es.ba.len, 0);
        var r: i64 = 0;
        var i = es.ba.len - 1;
        while i >= 0 { let t = r * 65536 + es.ba[i]; es.bc[i] = t / es.bb[0]; r = t % es.bb[0]; i -= 1; }
        if r > 0 { es.bd.push(r); }
        return;
    }
    for v in es.ba { es.bd.push(v); }
    if es.ba.len < n { return; }
    // Knuth's algorithm D: shift so the divisor's top limb is large
    var shift: i64 = 0;
    while (es.bb[n - 1] << shift) < 32768 { shift += 1; }
    es.bd.push(0);
    var c: i64 = 0;
    for i in es.bd.len { let t = (es.bd[i] << shift) | c; es.bd[i] = t & 65535; c = t >> 16; }
    c = 0;
    for i in n { let t = (es.bb[i] << shift) | c; es.bb[i] = t & 65535; c = t >> 16; }
    let m = es.ba.len - n;
    es.bc.resize(m + 1, 0);
    var j = m;
    while j >= 0 {
        let top = es.bd[j + n] * 65536 + es.bd[j + n - 1];
        var q = top / es.bb[n - 1];
        var r = top % es.bb[n - 1];
        while q >= 65536 || q * es.bb[n - 2] > r * 65536 + es.bd[j + n - 2] {
            q -= 1;
            r += es.bb[n - 1];
            if r >= 65536 { break; }
        }
        var borrow: i64 = 0;
        for i in n {
            var t = es.bd[i + j] - q * es.bb[i] - borrow;
            borrow = 0;
            if t < 0 { borrow = (65535 - t) / 65536; t += borrow * 65536; }
            es.bd[i + j] = t;
        }
        var t = es.bd[j + n] - borrow;
        if t < 0 {
            // one too many: give a divisor back
            q -= 1;
            var carry: i64 = 0;
            for i in n { let s = es.bd[i + j] + es.bb[i] + carry; es.bd[i + j] = s & 65535; carry = s >> 16; }
            t += carry;
        }
        es.bd[j + n] = t & 65535;
        es.bc[j] = q;
        j -= 1;
    }
    // shift the remainder back
    es.bd.resize(n);
    var i = n - 1;
    var hi: i64 = 0;
    while i >= 0 { let t = (hi << 16) | es.bd[i]; hi = es.bd[i] & ((1 << shift) - 1); es.bd[i] = t >> shift; i -= 1; }
}
// Truncating division; the divisor must not be zero.
fn big_div(es: Es&, a: i64, b: i64, rest: bool) -> Val {
    big_load(es, a, false);
    big_load(es, b, true);
    big_div_mag(es);
    let na = big_neg(es, a);
    if rest {
        es.bc.clear();
        for v in es.bd { es.bc.push(v); }
        return big_store(es, na);
    }
    return big_store(es, na != big_neg(es, b));
}
fn big_pow2(es: Es&, n: i64) -> i64 {
    es.bc.clear();
    es.bc.resize(n / 16 + 1, 0);
    es.bc[n / 16] = 1 << (n % 16);
    let v = big_store(es, false);
    return v.r;
}
fn big_one(es: Es&) -> i64 { return atom(es, "1"); }
// a * 2^n, rounding down when n is negative.
fn big_shift(es: Es&, a: i64, n: i64) -> Val {
    if n == 0 { return v_big(a); }
    if n > 0 { let p = big_pow2(es, n); return big_mul(es, a, p); }
    if !big_neg(es, a) {
        if -n > es.strs[a].len * 4 { return v_big(atom(es, "0")); }
        let p = big_pow2(es, -n);
        return big_div(es, a, p, false);
    }
    let one = big_one(es);
    if -n > es.strs[a].len * 4 { return v_big(atom(es, "-1")); }
    let p = big_pow2(es, -n);
    let up = big_add(es, a, one, false);
    let q = big_div(es, up.r, p, false);
    return big_add(es, q.r, one, true);
}
// Two's complement of es.ba or es.bb, in n limbs.
fn big_twos(v: i64[>..]&, n: i64, neg: bool) {
    while v.len < n { v.push(0); }
    if !neg { return; }
    var carry: i64 = 1;
    for i in n { let t = (65535 - v[i]) + carry; v[i] = t & 65535; carry = t >> 16; }
}
// op: 0 and, 1 or, 2 xor.
fn big_bits(es: Es&, op: i64, a: i64, b: i64) -> Val {
    let na = big_neg(es, a);
    let nb = big_neg(es, b);
    big_load(es, a, false);
    big_load(es, b, true);
    let n = max(es.ba.len, es.bb.len) + 1;
    big_twos(es.ba, n, na);
    big_twos(es.bb, n, nb);
    es.bc.clear();
    for i in n {
        let x = es.ba[i];
        let y = es.bb[i];
        if op == 0 { es.bc.push(x & y); } else if op == 1 { es.bc.push(x | y); } else { es.bc.push(x ^ y); }
    }
    let neg = es.bc[n - 1] >= 32768;
    big_twos(es.bc, n, neg);
    return big_store(es, neg);
}
// a modulo 2^bits, as unsigned or signed.
fn big_wrap(es: Es&, a: i64, bits: i64, signed: bool) -> Val {
    if bits == 0 { return v_big(atom(es, "0")); }
    // already in range when it has fewer digits than that
    if es.strs[a].len * 4 < bits - 4 && (signed || !big_neg(es, a)) { return v_big(a); }
    let p = big_pow2(es, bits);
    let m = big_div(es, a, p, true);
    var r = m.r;
    if big_neg(es, r) { let t = big_add(es, r, p, false); r = t.r; }
    if signed {
        let half = big_pow2(es, bits - 1);
        if big_compare(es, r, half) >= 0 { return big_add(es, r, p, true); }
    }
    return v_big(r);
}
fn big_of_num(es: Es&, x: f64) -> Val {
    var v = abs(x);
    es.bc.clear();
    while v >= 1.0 {
        let q = floor(v / 65536.0);
        es.bc.push((v - q * 65536.0) as! i64);
        v = q;
    }
    return big_store(es, x < 0.0);
}
fn big_of_u64(es: Es&, u: u64, signed: bool) -> Val {
    var v = u;
    let neg = signed && (u >> 63) != 0;
    if neg { v = 18446744073709551615 - u + 1; if u == 9223372036854775808 { v = u; } }
    es.bc.clear();
    for i in 4 { es.bc.push(((v >> ((i * 16) as! u64)) & 65535) as! i64); }
    return big_store(es, neg);
}
// The low 64 bits.
fn big_to_u64(es: Es&, a: i64) -> u64 {
    big_load(es, a, false);
    big_twos(es.ba, max(4, es.ba.len + 1), big_neg(es, a));
    var v: u64 = 0;
    for i in 4 { v = v | ((es.ba[i] as! u64) << ((i * 16) as! u64)); }
    return v;
}
fn big_to_num(es: Es&, a: i64) -> f64 {
    big_load(es, a, false);
    let n = es.ba.len;
    if n > 64 { if big_neg(es, a) { return -1.0 / 0.0; } return 1.0 / 0.0; }
    // 53 significant bits, rounded to even by hand
    var top: i64 = 0;
    var used: i64 = 0;
    var sticky = false;
    var i = n - 1;
    var bit: i64 = 15;
    while i >= 0 {
        let b = (es.ba[i] >> bit) & 1;
        if used < 54 { if used > 0 || b == 1 { top = top * 2 + b; used += 1; } }
        else if b == 1 { sticky = true; }
        bit -= 1;
        if bit < 0 { bit = 15; i -= 1; }
    }
    var total: i64 = 0;
    if n > 0 { var h = es.ba[n - 1]; while h > 0 { total += 1; h = h >> 1; } total += (n - 1) * 16; }
    var v = 0.0;
    if used < 54 { v = top as f64; }
    else {
        var m = top >> 1;
        if (top & 1) == 1 && (sticky || (m & 1) == 1) { m += 1; }
        v = m as f64;
        for k in total - 53 { v = v * 2.0; }
    }
    if big_neg(es, a) { return -v; }
    return v;
}
fn big_text(es: Es&, a: i64, radix: i64) -> i64 {
    if radix == 16 { return a; }
    big_load(es, a, false);
    if es.ba.len == 0 { return atom(es, "0"); }
    // digits, least first, several at a time
    var chunk = radix;
    var per: i64 = 1;
    while chunk * radix <= 65535 { chunk = chunk * radix; per += 1; }
    es.bd.clear();
    while es.ba.len > 0 {
        var r: i64 = 0;
        var i = es.ba.len - 1;
        while i >= 0 { let t = r * 65536 + es.ba[i]; es.ba[i] = t / chunk; r = t % chunk; i -= 1; }
        big_trim(es.ba);
        for k in per {
            if es.ba.len == 0 && r == 0 { break; }
            es.bd.push(r % radix);
            r = r / radix;
        }
    }
    let u0 = es.units.len;
    if big_neg(es, a) { es.units.push('-'); }
    var i = es.bd.len - 1;
    while i >= 0 {
        let d = es.bd[i];
        if d < 10 { es.units.push((48 + d) as! u16); } else { es.units.push((87 + d) as! u16); }
        i -= 1;
    }
    return str_from_tail(es, u0);
}
// StringToBigInt; the atom, or -1 when the text is not one.
fn big_parse(es: Es&, s: i64) -> i64 {
    let st = es.strs[s];
    var i = st.start;
    var e = st.start + st.len;
    while i < e && big_space(es.units[i] as i64) { i += 1; }
    while e > i && big_space(es.units[e - 1] as i64) { e -= 1; }
    var neg = false;
    var radix: i64 = 10;
    if i < e && (es.units[i] as i64 == '-' || es.units[i] as i64 == '+') {
        neg = es.units[i] as i64 == '-';
        i += 1;
        if i >= e { return -1; }
    } else if e - i > 2 && es.units[i] as i64 == '0' {
        let c = (es.units[i + 1] as i64) | 32;
        if c == 'x' { radix = 16; } else if c == 'o' { radix = 8; } else if c == 'b' { radix = 2; }
        if radix != 10 { i += 2; }
    }
    es.bc.clear();
    while i < e {
        let c = es.units[i] as i64;
        i += 1;
        var d: i64 = 99;
        if c >= '0' && c <= '9' { d = c - '0'; }
        else if (c | 32) >= 'a' && (c | 32) <= 'f' { d = (c | 32) - 'a' + 10; }
        if d >= radix { return -1; }
        var carry = d;
        for k in es.bc.len { let t = es.bc[k] * radix + carry; es.bc[k] = t & 65535; carry = t >> 16; }
        if carry > 0 { es.bc.push(carry); }
    }
    let v = big_store(es, neg);
    return v.r;
}
fn big_space(c: i64) -> bool { return c == 32 || (c >= 9 && c <= 13) || c == 160 || c == 0xFEFF || c == 0x2000 + 0x28 || c == 0x2000 + 0x29; }
// a against a number: -1, 0, 1, or 2 when they do not compare.
fn big_vs_num(es: Es&, a: i64, x: f64) -> i64 {
    if x != x { return 2; }
    if x - x != 0.0 { if x > 0.0 { return -1; } return 1; }
    let f = floor(x);
    let b = big_of_num(es, f);
    let c = big_compare(es, a, b.r);
    if c == 0 && x > f { return -1; }
    return c;
}
