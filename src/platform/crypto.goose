namespace webcrypto;
import std;
import binary;

// The JS adapter sends byte strings prefixed by a little-endian u32 size.
// Decode those here and pass only typed arguments to the native provider.
extern fn digest(id: i64, data: const u8[:], out: u8[:]) -> bool = "evp_digest";
extern fn hmac(id: i64, key: const u8[:], data: const u8[:], out: u8[:]) -> bool = "evp_hmac";
extern fn gcm(encrypt: i64, tag_bytes: i64, key: const u8[:], iv: const u8[:], aad: const u8[:], data: const u8[:], out: u8[:]) -> bool = "evp_gcm";
extern fn pbkdf2(id: i64, rounds: i64, key: const u8[:], salt: const u8[:], out: u8[:]) -> bool = "evp_pbkdf2";
extern fn hkdf(id: i64, key: const u8[:], salt: const u8[:], info: const u8[:], out: u8[:]) -> bool = "evp_hkdf";

fn take(data: const u8[:], pos: i64&) -> const u8[:], bool {
    if data.len - pos < 4 { return "", false; }
    let size: i64 = binary::u32le(data, pos);
    pos += 4;
    if size > data.len - pos { return "", false; }
    pos += size;
    return data[pos - size..pos], true;
}

fn digest_len(id: i64) -> i64 {
    match id {
        1 => { return 20; },
        2 => { return 32; },
        3 => { return 48; },
        4 => { return 64; },
        _ => { return 0; },
    }
}

fn run(op: i64, data: const u8[:], out: u8[>..]&) -> bool {
    out.clear();
    var pos: i64 = 0;
    if op >= 1 && op <= 4 {
        out.resize(digest_len(op), 0);
        return digest(op, data, out[..]);
    }
    if op == 6 || op == 7 {
        if data.len < 4 { return false; }
        let tag_bytes: i64 = binary::u32le(data, 0);
        if tag_bytes != 4 && tag_bytes != 8 && (tag_bytes < 12 || tag_bytes > 16) { return false; }
        pos = 4;
        let key, ok = take(data, pos);
        if !ok || (key.len != 16 && key.len != 32) { return false; }
        let iv, ok_iv = take(data, pos);
        if !ok_iv || iv.len != 12 { return false; }
        let aad, ok_aad = take(data, pos);
        if !ok_aad { return false; }
        let size = data.len - pos + (if op == 6 { tag_bytes } else { -tag_bytes });
        if size < 0 { return false; }
        out.resize(size, 0);
        return gcm(if op == 6 { 1 } else { 0 }, tag_bytes, key, iv, aad, data[pos..], out[..]);
    }
    if data.len < 8 { return false; }
    let id: i64 = binary::u32le(data, 0);
    if digest_len(id) == 0 { return false; }
    if op == 5 {
        pos = 4;
        let key, ok = take(data, pos);
        if !ok { return false; }
        out.resize(digest_len(id), 0);
        return hmac(id, key, data[pos..], out[..]);
    }
    if op != 8 && op != 9 { return false; }
    pos = if op == 8 { 12 } else { 8 };
    if pos > data.len { return false; }
    let size: i64 = binary::u32le(data, pos - 4);
    if size <= 0 || size > 1048576 { return false; }
    let key, ok = take(data, pos);
    if !ok { return false; }
    if op == 8 {
        let rounds: i64 = binary::u32le(data, 4);
        if rounds == 0 { return false; }
        out.resize(size, 0);
        return pbkdf2(id, rounds, key, data[pos..], out[..]);
    }
    let salt, ok_salt = take(data, pos);
    if !ok_salt || id == 1 || size > 255 * digest_len(id) { return false; }
    out.resize(size, 0);
    return hkdf(id, key, salt, data[pos..], out[..]);
}
