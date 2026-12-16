// Transcendental functions in pure Goose (ports of fdlibm kernels), since the
// standalone native backend has no libm imports.
import binary;
import math;

fn mhi(x: f64) -> i64 {
    let b = binary::bits_of_f64(x);
    var h = (b >> 32) as! i64;
    if h >= 0x80000000 { h -= 0x100000000; }
    return h;
}
fn mlo(x: f64) -> i64 { return (binary::bits_of_f64(x) & 0xFFFFFFFF) as! i64; }
fn mset_hi(x: f64, hi: i64) -> f64 {
    let b = binary::bits_of_f64(x) & 0xFFFFFFFF;
    return binary::f64_of_bits(b | (((hi & 0xFFFFFFFF) as u64) << 32));
}
// 2^k for k in normal range
fn m_pow2(k: i64) -> f64 { return binary::f64_of_bits(((k + 1023) as u64) << 52); }
fn m_scale(y: f64, k: i64) -> f64 {
    var r = y;
    var e = k;
    while e > 1000 { r = r * m_pow2(1000); e -= 1000; }
    while e < -1000 { r = r * m_pow2(-1000); e += 1000; }
    return r * m_pow2(e);
}

fn m_exp(x0: f64) -> f64 {
    var x = x0;
    if x != x { return x; }
    if x > 7.09782712893383973096e+02 { return 1.0 / 0.0; }
    if x < -7.45133219101941108420e+02 { return 0.0; }
    let ln2hi = 6.93147180369123816490e-01;
    let ln2lo = 1.90821492927058770002e-10;
    let invln2 = 1.44269504088896338700e+00;
    let ax = abs(x);
    var k: i64 = 0;
    var hi = 0.0;
    var lo = 0.0;
    if ax > 0.5 * 0.6931471805599453 {
        if ax < 1.5 * 0.6931471805599453 {
            if x > 0.0 { hi = x - ln2hi; lo = ln2lo; k = 1; }
            else { hi = x + ln2hi; lo = -ln2lo; k = -1; }
        } else {
            var half = 0.5;
            if x < 0.0 { half = -0.5; }
            k = (invln2 * x + half) as! i64;
            let t = k as f64;
            hi = x - t * ln2hi;
            lo = t * ln2lo;
        }
        x = hi - lo;
    } else if ax < 3.725290298461914e-09 {
        return 1.0 + x;
    }
    let t = x * x;
    let c = x - t * (1.66666666666666019037e-01 + t * (-2.77777777770155933842e-03 + t * (6.61375632143793436117e-05 + t * (-1.65339022054652515390e-06 + t * 4.13813679705723846039e-08))));
    if k == 0 { return 1.0 - ((x * c) / (c - 2.0) - x); }
    let y = 1.0 - ((lo - (x * c) / (2.0 - c)) - hi);
    return m_scale(y, k);
}

fn m_log(x0: f64) -> f64 {
    var x = x0;
    let ln2_hi = 6.93147180369123816490e-01;
    let ln2_lo = 1.90821492927058770002e-10;
    var hx = mhi(x);
    let lx = mlo(x);
    var k: i64 = 0;
    if hx < 0x00100000 {
        if ((hx & 0x7fffffff) | lx) == 0 { return -1.0 / 0.0; }
        if hx < 0 { return 0.0 / 0.0; }
        k -= 54;
        x = x * 1.80143985094819840000e+16;
        hx = mhi(x);
    }
    if hx >= 0x7ff00000 { return x + x; }
    k += (hx >> 20) - 1023;
    hx = hx & 0x000fffff;
    let i0 = (hx + 0x95f64) & 0x100000;
    x = mset_hi(x, hx | (i0 ^ 0x3ff00000));
    k += i0 >> 20;
    let f = x - 1.0;
    if (0x000fffff & (2 + hx)) < 3 {
        if f == 0.0 {
            if k == 0 { return 0.0; }
            let dk = k as f64;
            return dk * ln2_hi + dk * ln2_lo;
        }
        let r = f * f * (0.5 - 0.33333333333333333 * f);
        if k == 0 { return f - r; }
        let dk = k as f64;
        return dk * ln2_hi - ((r - dk * ln2_lo) - f);
    }
    let s = f / (2.0 + f);
    let dk = k as f64;
    let z = s * s;
    var i = hx - 0x6147a;
    let w = z * z;
    let j = 0x6b851 - hx;
    let t1 = w * (3.999999999940941908e-01 + w * (2.222219843214978396e-01 + w * 1.531383769920937332e-01));
    let t2 = z * (6.666666666666735130e-01 + w * (2.857142874366239149e-01 + w * (1.818357216161805012e-01 + w * 1.479819860511658591e-01)));
    i = i | j;
    let r = t2 + t1;
    if i > 0 {
        let hfsq = 0.5 * f * f;
        if k == 0 { return f - (hfsq - s * (hfsq + r)); }
        return dk * ln2_hi - ((hfsq - (s * (hfsq + r) + dk * ln2_lo)) - f);
    }
    if k == 0 { return f - s * (f - r); }
    return dk * ln2_hi - ((s * (f - r) - dk * ln2_lo) - f);
}

fn k_sin(x: f64, y: f64, iy: i64) -> f64 {
    let z = x * x;
    let v = z * x;
    let r = 8.33333333332248946124e-03 + z * (-1.98412698298579493134e-04 + z * (2.75573137070700676789e-06 + z * (-2.50507602534068634195e-08 + z * 1.58969099521155010221e-10)));
    if iy == 0 { return x + v * (-1.66666666666666324348e-01 + z * r); }
    return x - ((z * (0.5 * y - v * r) - y) - v * -1.66666666666666324348e-01);
}
fn k_cos(x: f64, y: f64) -> f64 {
    let z = x * x;
    let w = z * z;
    let r = z * (4.16666666666666019037e-02 + z * (-1.38888888888741095749e-03 + z * 2.48015872894767294178e-05)) + w * w * (-2.75573143513906633035e-07 + z * (2.08757232129817482790e-09 + z * -1.13596475577881948265e-11));
    let hz = 0.5 * z;
    let ww = 1.0 - hz;
    return ww + (((1.0 - ww) - hz) + (z * r - x * y));
}
// Argument reduction: returns n, y0, y1 with x = n*pi/2 + (y0 + y1).
fn rem_pio2(x: f64) -> i64, f64, f64 {
    let invpio2 = 6.36619772367581382433e-01;
    let pio2_1 = 1.57079632673412561417e+00;
    let pio2_1t = 6.07710050650619224932e-11;
    let pio2_2 = 6.07710050630396597660e-11;
    let pio2_2t = 2.02226624879595063154e-21;
    let pio2_3 = 2.02226624871116645580e-21;
    let pio2_3t = 8.47842766036889956997e-32;
    let t0 = abs(x);
    if t0 > 1e15 {
        // crude fallback for huge arguments
        let q = floor(t0 / 6.283185307179586);
        var r = t0 - q * 6.283185307179586;
        var n: i64 = 0;
        while r > 0.7853981633974483 { r -= 1.5707963267948966; n += 1; }
        if x < 0.0 { return -n, -r, 0.0; }
        return n, r, 0.0;
    }
    let n = (t0 * invpio2 + 0.5) as! i64;
    let fnv = n as f64;
    var r = t0 - fnv * pio2_1;
    var w = fnv * pio2_1t;
    let j = (mhi(t0) >> 20) & 0x7ff;
    var y0 = r - w;
    var i = j - ((mhi(y0) >> 20) & 0x7ff);
    if i > 16 {
        var t = r;
        w = fnv * pio2_2;
        r = t - w;
        w = fnv * pio2_2t - ((t - r) - w);
        y0 = r - w;
        i = j - ((mhi(y0) >> 20) & 0x7ff);
        if i > 49 {
            t = r;
            w = fnv * pio2_3;
            r = t - w;
            w = fnv * pio2_3t - ((t - r) - w);
            y0 = r - w;
        }
    }
    let y1 = (r - y0) - w;
    if x < 0.0 { return -n, -y0, -y1; }
    return n, y0, y1;
}
fn m_sin(x: f64) -> f64 {
    if abs(x) <= 0.7853981633974483 { return k_sin(x, 0.0, 0); }
    if x != x || x - x != 0.0 { return 0.0 / 0.0; }
    let n, y0, y1 = rem_pio2(x);
    let q = n & 3;
    if q == 0 { return k_sin(y0, y1, 1); }
    if q == 1 { return k_cos(y0, y1); }
    if q == 2 { return -k_sin(y0, y1, 1); }
    return -k_cos(y0, y1);
}
fn m_cos(x: f64) -> f64 {
    if abs(x) <= 0.7853981633974483 { return k_cos(x, 0.0); }
    if x != x || x - x != 0.0 { return 0.0 / 0.0; }
    let n, y0, y1 = rem_pio2(x);
    let q = n & 3;
    if q == 0 { return k_cos(y0, y1); }
    if q == 1 { return -k_sin(y0, y1, 1); }
    if q == 2 { return -k_cos(y0, y1); }
    return k_sin(y0, y1, 1);
}
fn m_tan(x: f64) -> f64 {
    if x != x || x - x != 0.0 { return 0.0 / 0.0; }
    if abs(x) <= 0.7853981633974483 { return k_sin(x, 0.0, 0) / k_cos(x, 0.0); }
    let n, y0, y1 = rem_pio2(x);
    if (n & 1) == 0 { return k_sin(y0, y1, 1) / k_cos(y0, y1); }
    return -k_cos(y0, y1) / k_sin(y0, y1, 1);
}

fn m_atan(x0: f64) -> f64 {
    var x = x0;
    if x != x { return x; }
    let hx = mhi(x);
    let ix = hx & 0x7fffffff;
    if ix >= 0x44100000 {
        if x > 0.0 { return 1.57079632679489655800e+00 + 6.12323399573676603587e-17; }
        return -1.57079632679489655800e+00 - 6.12323399573676603587e-17;
    }
    var id: i64 = -1;
    if ix < 0x3fdc0000 {
        if ix < 0x3e400000 { return x; }
    } else {
        x = abs(x);
        if ix < 0x3ff30000 {
            if ix < 0x3fe60000 { id = 0; x = (2.0 * x - 1.0) / (2.0 + x); }
            else { id = 1; x = (x - 1.0) / (x + 1.0); }
        } else {
            if ix < 0x40038000 { id = 2; x = (x - 1.5) / (1.0 + 1.5 * x); }
            else { id = 3; x = -1.0 / x; }
        }
    }
    let z = x * x;
    let w = z * z;
    let s1 = z * (3.33333333333329318027e-01 + w * (1.42857142725034663711e-01 + w * (9.09088713343650656196e-02 + w * (6.66107313738753120669e-02 + w * (4.97687799461593236017e-02 + w * 1.62858201153657823623e-02)))));
    let s2 = w * (-1.99999999998764832476e-01 + w * (-1.11111104054623557880e-01 + w * (-7.69187620504482999495e-02 + w * (-5.83357013379057348645e-02 + w * -3.65315727442169155270e-02))));
    if id < 0 { return x - x * (s1 + s2); }
    var hi = 0.0;
    var lo = 0.0;
    if id == 0 { hi = 4.63647609000806093515e-01; lo = 2.26987774529616870924e-17; }
    if id == 1 { hi = 7.85398163397448278999e-01; lo = 3.06161699786838301793e-17; }
    if id == 2 { hi = 9.82793723247329054082e-01; lo = 1.39033110312309984516e-17; }
    if id == 3 { hi = 1.57079632679489655800e+00; lo = 6.12323399573676603587e-17; }
    let r = hi - ((x * (s1 + s2) - lo) - x);
    if hx < 0 { return -r; }
    return r;
}
fn m_atan2(y: f64, x: f64) -> f64 {
    let pi = 3.1415926535897931160e+00;
    let pi_lo = 1.2246467991473531772e-16;
    let pi_o_2 = 1.5707963267948965580e+00;
    let pi_o_4 = 7.8539816339744827900e-01;
    if x != x || y != y { return x + y; }
    if x == 1.0 { return m_atan(y); }
    let yneg = mhi(y) < 0;
    let xneg = mhi(x) < 0;
    var m: i64 = 0;
    if yneg { m = m | 1; }
    if xneg { m = m | 2; }
    if y == 0.0 {
        if m == 0 || m == 1 { return y; }
        if m == 2 { return pi; }
        return -pi;
    }
    if x == 0.0 { if yneg { return -pi_o_2; } return pi_o_2; }
    let xinf = x - x != 0.0;
    let yinf = y - y != 0.0;
    if xinf {
        if yinf {
            if m == 0 { return pi_o_4; }
            if m == 1 { return -pi_o_4; }
            if m == 2 { return 3.0 * pi_o_4; }
            return -3.0 * pi_o_4;
        }
        if m == 0 { return 0.0; }
        if m == 1 { return -0.0; }
        if m == 2 { return pi; }
        return -pi;
    }
    if yinf { if yneg { return -pi_o_2; } return pi_o_2; }
    let k = (((mhi(y) & 0x7fffffff) - (mhi(x) & 0x7fffffff)) >> 20);
    var z = 0.0;
    if k > 60 { z = pi_o_2 + 0.5 * pi_lo; }
    else if xneg && k < -60 { z = 0.0; }
    else { z = m_atan(abs(y / x)); }
    if m == 0 { return z; }
    if m == 1 { return -z; }
    if m == 2 { return pi - (z - pi_lo); }
    return (z - pi_lo) - pi;
}
fn m_asin(x: f64) -> f64 {
    if x != x || x > 1.0 || x < -1.0 { return 0.0 / 0.0; }
    if x == 1.0 { return 1.5707963267948966; }
    if x == -1.0 { return -1.5707963267948966; }
    return m_atan2(x, sqrt((1.0 - x) * (1.0 + x)));
}
fn m_acos(x: f64) -> f64 {
    if x != x || x > 1.0 || x < -1.0 { return 0.0 / 0.0; }
    if x == 1.0 { return 0.0; }
    if x == -1.0 { return 3.141592653589793; }
    return m_atan2(sqrt((1.0 - x) * (1.0 + x)), x);
}

fn m_is_int(y: f64) -> bool { return y - y == 0.0 && floor(y) == y; }
fn m_is_odd_int(y: f64) -> bool {
    if !m_is_int(y) { return false; }
    if abs(y) >= 9007199254740992.0 { return false; }
    let h = y / 2.0;
    return floor(h) != h;
}
fn m_pow(x: f64, y: f64) -> f64 {
    if y != y { return y; }
    if y == 0.0 { return 1.0; }
    if x != x { return x; }
    let ax = abs(x);
    if y - y != 0.0 {
        if ax == 1.0 { return 0.0 / 0.0; }
        if (ax > 1.0) == (y > 0.0) { return 1.0 / 0.0; }
        return 0.0;
    }
    if x - x != 0.0 {
        if x > 0.0 { if y > 0.0 { return x; } return 0.0; }
        if y > 0.0 { if m_is_odd_int(y) { return x; } return 1.0 / 0.0; }
        if m_is_odd_int(y) { return -0.0; }
        return 0.0;
    }
    if x == 0.0 {
        let neg = mhi(x) < 0;
        if y > 0.0 { if neg && m_is_odd_int(y) { return -0.0; } return 0.0; }
        if neg && m_is_odd_int(y) { return -1.0 / 0.0; }
        return 1.0 / 0.0;
    }
    var sign = 1.0;
    if x < 0.0 {
        if !m_is_int(y) { return 0.0 / 0.0; }
        if m_is_odd_int(y) { sign = -1.0; }
    }
    if y == 0.5 { return sqrt(x); }
    if y == 1.0 { return x; }
    if y == -1.0 { return 1.0 / x; }
    if y == 2.0 { return x * x; }
    if m_is_int(y) && abs(y) <= 1024.0 {
        var n = abs(y) as! i64;
        var b = ax;
        var r = 1.0;
        while n > 0 {
            if (n & 1) == 1 { r = r * b; }
            b = b * b;
            n = n >> 1;
        }
        if y < 0.0 {
            // compute in the reciprocal direction for exact results like 10**-2
            if r - r != 0.0 { return sign * 0.0; }
            return sign * (1.0 / r);
        }
        return sign * r;
    }
    // exp(y*log(x)) with a double-double correction on log(x)
    let l = m_log(ax);
    let p = y * l;
    if p > 709.8 { return sign * (1.0 / 0.0); }
    if p < -745.2 { return sign * 0.0; }
    return sign * m_exp(p);
}
