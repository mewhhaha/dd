// Pure-Goose cryptographic primitives: SHA-256, HMAC-SHA256, SHA-1 (RFC 6455),
// hex encoding, Base64URL encoding, UUIDv4, and constant-time equality.

import std;
import os;
import base64;

fn rotr32_u(x: u32, n: u32) -> u32 {
    return (x >> n) | (x << (32 - n));
}

fn rotl32_u(x: u32, n: u32) -> u32 {
    return (x << n) | (x >> (32 - n));
}

fn read_be32(b: const u8[:], off: i64) -> u32 {
    let b0: u32 = b[off];
    let b1: u32 = b[off + 1];
    let b2: u32 = b[off + 2];
    let b3: u32 = b[off + 3];
    return (b0 << 24) | (b1 << 16) | (b2 << 8) | b3;
}

fn write_be32(out: u8[>..]&, v: u32) {
    out.push(((v >> 24) & 0xff) as! u8);
    out.push(((v >> 16) & 0xff) as! u8);
    out.push(((v >> 8) & 0xff) as! u8);
    out.push((v & 0xff) as! u8);
}

fn write_be64(out: u8[>..]&, v: u64) {
    write_be32(out, ((v >> 32) & 0xffffffff) as! u32);
    write_be32(out, (v & 0xffffffff) as! u32);
}

const SHA256_K: u32[64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

fn sha256_bytes(msg: const u8[:], out: u8[>..]&) {
    var h0: u32 = 0x6a09e667;
    var h1: u32 = 0xbb67ae85;
    var h2: u32 = 0x3c6ef372;
    var h3: u32 = 0xa54ff53a;
    var h4: u32 = 0x510e527f;
    var h5: u32 = 0x9b05688c;
    var h6: u32 = 0x1f83d9ab;
    var h7: u32 = 0x5be0cd19;

    var padded: u8[>..] = [];
    padded.append(msg);
    padded.push(0x80);
    while (padded.len % 64) != 56 {
        padded.push(0);
    }
    let bit_len: u64 = (msg.len as! u64) * 8;
    write_be64(padded, bit_len);

    var w: u32[64] = [0; 64];
    var off: i64 = 0;
    while off < padded.len {
        for i in 16 {
            w[i] = read_be32(padded[..], off + i * 4);
        }
        for i in 16..64 {
            let s0 = rotr32_u(w[i - 15], 7) ^ rotr32_u(w[i - 15], 18) ^ (w[i - 15] >> 3);
            let s1 = rotr32_u(w[i - 2], 17) ^ rotr32_u(w[i - 2], 19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16] + s0 + w[i - 7] + s1;
        }
        var a = h0;
        var b = h1;
        var c = h2;
        var d = h3;
        var e = h4;
        var f = h5;
        var g = h6;
        var h = h7;
        for i in 64 {
            let s1 = rotr32_u(e, 6) ^ rotr32_u(e, 11) ^ rotr32_u(e, 25);
            let ch = (e & f) ^ ((~e) & g);
            let temp1 = h + s1 + ch + SHA256_K[i] + w[i];
            let s0 = rotr32_u(a, 2) ^ rotr32_u(a, 13) ^ rotr32_u(a, 22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0 + maj;
            h = g;
            g = f;
            f = e;
            e = d + temp1;
            d = c;
            c = b;
            b = a;
            a = temp1 + temp2;
        }
        h0 = h0 + a;
        h1 = h1 + b;
        h2 = h2 + c;
        h3 = h3 + d;
        h4 = h4 + e;
        h5 = h5 + f;
        h6 = h6 + g;
        h7 = h7 + h;
        off += 64;
    }

    write_be32(out, h0);
    write_be32(out, h1);
    write_be32(out, h2);
    write_be32(out, h3);
    write_be32(out, h4);
    write_be32(out, h5);
    write_be32(out, h6);
    write_be32(out, h7);
}

fn sha1_bytes(msg: const u8[:], out: u8[>..]&) {
    var h0: u32 = 0x67452301;
    var h1: u32 = 0xefcdab89;
    var h2: u32 = 0x98badcfe;
    var h3: u32 = 0x10325476;
    var h4: u32 = 0xc3d2e1f0;

    var padded: u8[>..] = [];
    padded.append(msg);
    padded.push(0x80);
    while (padded.len % 64) != 56 {
        padded.push(0);
    }
    let bit_len: u64 = (msg.len as! u64) * 8;
    write_be64(padded, bit_len);

    var w: u32[80] = [0; 80];
    var off: i64 = 0;
    while off < padded.len {
        for i in 16 {
            w[i] = read_be32(padded[..], off + i * 4);
        }
        for i in 16..80 {
            w[i] = rotl32_u(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
        }
        var a = h0;
        var b = h1;
        var c = h2;
        var d = h3;
        var e = h4;
        for i in 80 {
            var f: u32 = 0;
            var k: u32 = 0;
            if i < 20 {
                f = (b & c) | ((~b) & d);
                k = 0x5a827999;
            } else if i < 40 {
                f = b ^ c ^ d;
                k = 0x6ed9eba1;
            } else if i < 60 {
                f = (b & c) | (b & d) | (c & d);
                k = 0x8f1bbcdc;
            } else {
                f = b ^ c ^ d;
                k = 0xca62c1d6;
            }
            let temp = rotl32_u(a, 5) + f + e + k + w[i];
            e = d;
            d = c;
            c = rotl32_u(b, 30);
            b = a;
            a = temp;
        }
        h0 = h0 + a;
        h1 = h1 + b;
        h2 = h2 + c;
        h3 = h3 + d;
        h4 = h4 + e;
        off += 64;
    }

    write_be32(out, h0);
    write_be32(out, h1);
    write_be32(out, h2);
    write_be32(out, h3);
    write_be32(out, h4);
}

fn hmac_sha256(key: const u8[:], msg: const u8[:], out: u8[>..]&) {
    var k: u8[>..] = [];
    if key.len > 64 {
        sha256_bytes(key, k);
    } else {
        k.append(key);
    }
    while k.len < 64 {
        k.push(0);
    }
    var inner: u8[>..] = [];
    for i in 64 { inner.push(k[i] ^ 0x36); }
    inner.append(msg);
    var inner_hash: u8[>..] = [];
    sha256_bytes(inner[..], inner_hash);

    var outer: u8[>..] = [];
    for i in 64 { outer.push(k[i] ^ 0x5c); }
    outer.append(inner_hash[..]);
    sha256_bytes(outer[..], out);
}

const HEX_LOWER: const u8[:] = "0123456789abcdef";

fn hex_encode(data: const u8[:], out: u8[>..]&) {
    for b in data {
        out.push(HEX_LOWER[(b >> 4) & 0x0f]);
        out.push(HEX_LOWER[b & 0x0f]);
    }
}

fn sha256_hex(msg: const u8[:], out: u8[>..]&) {
    var digest: u8[>..] = [];
    sha256_bytes(msg, digest);
    hex_encode(digest[..], out);
}

fn constant_time_eq(a: const u8[:], b: const u8[:]) -> bool {
    if a.len != b.len { return false; }
    var diff: u8 = 0;
    for i in a.len {
        diff = diff | (a[i] ^ b[i]);
    }
    return diff == 0;
}

fn uuid_v4(out: u8[>..]&) {
    assert(try_uuid_v4(out));
}

fn try_uuid_v4(out: u8[>..]&) -> bool {
    var raw: u8[16] = [0; 16];
    if !random_bytes(raw[..]) { return false; }
    raw[6] = (raw[6] & 0x0f) | 0x40;
    raw[8] = (raw[8] & 0x3f) | 0x80;
    for i in 16 {
        if i == 4 || i == 6 || i == 8 || i == 10 {
            out.push('-');
        }
        out.push(HEX_LOWER[(raw[i] >> 4) & 0x0f]);
        out.push(HEX_LOWER[raw[i] & 0x0f]);
    }
    return true;
}

fn random_token_b64url(out: u8[>..]&) {
    var raw: u8[32] = [0; 32];
    let _ok = random_bytes(raw[..]);
    var enc: u8[>..] = [];
    base64::encode(enc, raw[..]);
    for c in enc {
        if c == '+' { out.push('-'); }
        else if c == '/' { out.push('_'); }
        else if c != '=' { out.push(c); }
    }
}

fn websocket_accept_key(client_key: const u8[:], out: u8[>..]&) {
    var combined: u8[>..] = [];
    combined.append(client_key);
    combined.append("258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    var digest: u8[>..] = [];
    sha1_bytes(combined[..], digest);
    base64::encode(out, digest[..]);
}

// SHA-256 shard routing over length-prefixed `(worker, binding, key)` identities
// matching `crates/storage/src/state.rs` (32 fixed shards).
fn state_shard_index(worker: const u8[:], binding: const u8[:], key: const u8[:]) -> i64 {
    var buf: u8[>..] = [];
    write_be64(buf, worker.len as! u64);
    buf.append(worker);
    write_be64(buf, binding.len as! u64);
    buf.append(binding);
    write_be64(buf, key.len as! u64);
    buf.append(key);
    var digest: u8[>..] = [];
    sha256_bytes(buf[..], digest);
    let idx: i64 = digest[0] & 31;
    return idx;
}
