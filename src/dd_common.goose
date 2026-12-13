// Shared types, validation, binary framing, JSON helpers, MIME lookup, and
// module path utilities for the Goose rewrite of `dd`.

import std;
import json;
import base64;

const DEFAULT_PUBLIC_BIND_ADDR: const u8[:] = "0.0.0.0:8080";
const DEFAULT_PRIVATE_BIND_ADDR: const u8[:] = "[::]:8081";
const DEFAULT_PRIVATE_SERVER_URL: const u8[:] = "http://127.0.0.1:8081";
const DEFAULT_PUBLIC_BASE_DOMAIN: const u8[:] = "example.com";

// Error kinds matching `crates/common/src/lib.rs`
const ERR_OK: i64 = 0;
const ERR_UNAUTHORIZED: i64 = 1;
const ERR_FORBIDDEN: i64 = 2;
const ERR_CONFLICT: i64 = 3;
const ERR_BAD_REQUEST: i64 = 4;
const ERR_NOT_FOUND: i64 = 5;
const ERR_OVERLOADED: i64 = 6;
const ERR_STORAGE_UNAVAILABLE: i64 = 7;
const ERR_RUNTIME: i64 = 8;
const ERR_INTERNAL: i64 = 9;

fn error_http_status(kind: i64) -> i64 {
    match kind {
        ERR_UNAUTHORIZED => { return 401; },
        ERR_FORBIDDEN => { return 403; },
        ERR_CONFLICT => { return 409; },
        ERR_BAD_REQUEST => { return 400; },
        ERR_NOT_FOUND => { return 404; },
        ERR_OVERLOADED => { return 503; },
        ERR_STORAGE_UNAVAILABLE => { return 503; },
        ERR_RUNTIME => { return 500; },
        _ => { return 500; },
    }
}

fn error_code_str(kind: i64) -> const u8[:] {
    match kind {
        ERR_UNAUTHORIZED => { return "unauthorized"; },
        ERR_FORBIDDEN => { return "forbidden"; },
        ERR_CONFLICT => { return "conflict"; },
        ERR_BAD_REQUEST => { return "invalid_request"; },
        ERR_NOT_FOUND => { return "not_found"; },
        ERR_OVERLOADED => { return "overloaded"; },
        ERR_STORAGE_UNAVAILABLE => { return "storage_unavailable"; },
        ERR_RUNTIME => { return "worker_runtime"; },
        _ => { return "internal"; },
    }
}

fn error_is_retryable(kind: i64) -> bool {
    return kind == ERR_OVERLOADED || kind == ERR_STORAGE_UNAVAILABLE || kind == ERR_INTERNAL;
}

fn write_error_json(kind: i64, message: const u8[:], trace_id: const u8[:], out: u8[>..]&) {
    out.append("{\"ok\":false,\"error\":");
    json::format_string(out, message);
    out.append(",\"code\":");
    json::format_string(out, error_code_str(kind));
    if trace_id.len > 0 {
        out.append(",\"trace_id\":");
        json::format_string(out, trace_id);
    } else {
        out.append(",\"trace_id\":null");
    }
    out.append(",\"retryable\":");
    json::format_bool(out, error_is_retryable(kind));
    out.push('}');
}

// --- Little-endian binary framing helpers ---
fn put_u32_le(out: u8[>..]&, v: u32) {
    out.push((v & 0xff) as! u8);
    out.push(((v >> 8) & 0xff) as! u8);
    out.push(((v >> 16) & 0xff) as! u8);
    out.push(((v >> 24) & 0xff) as! u8);
}

fn put_i64_le(out: u8[>..]&, v: i64) {
    let u: u64 = v as! u64;
    for i in 8 {
        out.push(((u >> ((i * 8) as! u64)) & 0xff) as! u8);
    }
}

fn put_bytes_u32(out: u8[>..]&, s: const u8[:]) {
    put_u32_le(out, s.len as! u32);
    out.append(s);
}

fn get_u32_le(b: const u8[:], off: i64) -> u32 {
    let b0: u32 = b[off];
    let b1: u32 = b[off + 1];
    let b2: u32 = b[off + 2];
    let b3: u32 = b[off + 3];
    return b0 | (b1 << 8) | (b2 << 16) | (b3 << 24);
}

fn get_i64_le(b: const u8[:], off: i64) -> i64 {
    var acc: u64 = 0;
    for i in 8 {
        let byte_u: u64 = b[off + i];
        acc = acc | (byte_u << ((i * 8) as! u64));
    }
    return acc as! i64;
}

// --- ASCII / string utilities ---
fn to_ascii_lower_byte(c: u8) -> u8 {
    if c >= 'A' && c <= 'Z' { return c + 32; }
    return c;
}

fn ascii_eq_ignore_case(a: const u8[:], b: const u8[:]) -> bool {
    if a.len != b.len { return false; }
    for i in a.len {
        if to_ascii_lower_byte(a[i]) != to_ascii_lower_byte(b[i]) { return false; }
    }
    return true;
}

fn ascii_starts_with(s: const u8[:], prefix: const u8[:]) -> bool {
    if s.len < prefix.len { return false; }
    return s[..prefix.len] == prefix;
}

fn ascii_ends_with(s: const u8[:], suffix: const u8[:]) -> bool {
    if s.len < suffix.len { return false; }
    return s[s.len - suffix.len..] == suffix;
}

fn ascii_starts_with_ci(s: const u8[:], prefix: const u8[:]) -> bool {
    if s.len < prefix.len { return false; }
    return ascii_eq_ignore_case(s[..prefix.len], prefix);
}

fn ascii_trim(s: const u8[:]) -> const u8[:] {
    var lo: i64 = 0;
    var hi: i64 = s.len;
    while lo < hi && (s[lo] == ' ' || s[lo] == '\t' || s[lo] == '\r' || s[lo] == '\n') { lo += 1; }
    while hi > lo && (s[hi - 1] == ' ' || s[hi - 1] == '\t' || s[hi - 1] == '\r' || s[hi - 1] == '\n') { hi -= 1; }
    return s[lo..hi];
}

fn append_ascii_lower(out: u8[>..]&, s: const u8[:]) {
    for c in s { out.push(to_ascii_lower_byte(c)); }
}

fn find_byte(s: const u8[:], needle: u8, start: i64) -> i64 {
    var i = start;
    while i < s.len {
        if s[i] == needle { return i; }
        i += 1;
    }
    return -1;
}

fn find_sub(hay: const u8[:], needle: const u8[:], start: i64) -> i64 {
    if needle.len == 0 { return start; }
    if hay.len < needle.len { return -1; }
    var i = start;
    let limit = hay.len - needle.len;
    while i <= limit {
        if hay[i..i + needle.len] == needle { return i; }
        i += 1;
    }
    return -1;
}

fn parse_i64_decimal(s: const u8[:]) -> i64, bool {
    let t = ascii_trim(s);
    if t.len == 0 { return 0, false; }
    var neg = false;
    var i: i64 = 0;
    if t[0] == '-' { neg = true; i = 1; }
    else if t[0] == '+' { i = 1; }
    if i >= t.len { return 0, false; }
    var acc: i64 = 0;
    while i < t.len {
        let c = t[i];
        if c < '0' || c > '9' { return 0, false; }
        let d: i64 = c - '0';
        acc = acc * 10 + d;
        i += 1;
    }
    if neg { acc = -acc; }
    return acc, true;
}

fn parse_hex_u64(s: const u8[:]) -> u64, bool {
    let t = ascii_trim(s);
    if t.len == 0 { return 0, false; }
    var acc: u64 = 0;
    for c in t {
        var d: u64 = 0;
        if c >= '0' && c <= '9' { d = (c - '0') as! u64; }
        else if c >= 'a' && c <= 'f' { d = ((c - 'a') + 10) as! u64; }
        else if c >= 'A' && c <= 'F' { d = ((c - 'A') + 10) as! u64; }
        else { return 0, false; }
        acc = (acc << 4) | d;
    }
    return acc, true;
}

fn hex_nibble(c: u8) -> i64 {
    if c >= '0' && c <= '9' { return c - '0'; }
    if c >= 'a' && c <= 'f' { return (c - 'a') + 10; }
    if c >= 'A' && c <= 'F' { return (c - 'A') + 10; }
    return -1;
}

fn percent_decode(s: const u8[:], out: u8[>..]&) -> bool {
    var i: i64 = 0;
    while i < s.len {
        if s[i] == '%' {
            if i + 2 >= s.len { return false; }
            let hi = hex_nibble(s[i + 1]);
            let lo = hex_nibble(s[i + 2]);
            if hi < 0 || lo < 0 { return false; }
            out.push(((hi << 4) | lo) as! u8);
            i += 3;
        } else {
            out.push(s[i]);
            i += 1;
        }
    }
    return true;
}

fn percent_decode_plus(s: const u8[:], out: u8[>..]&) -> bool {
    var i: i64 = 0;
    while i < s.len {
        if s[i] == '+' {
            out.push(' ');
            i += 1;
        } else if s[i] == '%' {
            if i + 2 >= s.len { return false; }
            let hi = hex_nibble(s[i + 1]);
            let lo = hex_nibble(s[i + 2]);
            if hi < 0 || lo < 0 { return false; }
            out.push(((hi << 4) | lo) as! u8);
            i += 3;
        } else {
            out.push(s[i]);
            i += 1;
        }
    }
    return true;
}

// --- Worker name validation matching `dd` rules ---
fn validate_worker_name(raw: const u8[:], normalized: u8[>..]&) -> bool {
    let name = ascii_trim(raw);
    if name.len == 0 || name.len > 63 { return false; }
    if name[0] == '-' || name[name.len - 1] == '-' { return false; }
    for c in name {
        let lower = to_ascii_lower_byte(c);
        let ok = (lower >= 'a' && lower <= 'z') || (lower >= '0' && lower <= '9') || lower == '-';
        if !ok { return false; }
        normalized.push(lower);
    }
    return true;
}

// --- Module path normalization & resolution matching `crates/common/src/lib.rs` ---
fn has_url_scheme(s: const u8[:]) -> bool {
    if s.len == 0 { return false; }
    let first = to_ascii_lower_byte(s[0]);
    if first < 'a' || first > 'z' { return false; }
    for i in 1..s.len {
        let c = s[i];
        if c == ':' { return true; }
        let l = to_ascii_lower_byte(c);
        if !((l >= 'a' && l <= 'z') || (l >= '0' && l <= '9') || c == '+' || c == '-' || c == '.') {
            return false;
        }
    }
    return false;
}

struct Span {
    off: i64 = 0,
    len: i64 = 0,
}

fn normalize_module_path(raw: const u8[:], out: u8[>..]&) -> bool {
    var seg_buf: u8[>..] = [];
    var segs: Span[>..<] = [];
    var i: i64 = 0;
    while i <= raw.len {
        var j = i;
        while j < raw.len && raw[j] != '/' && raw[j] != '\\' { j += 1; }
        let part = ascii_trim(raw[i..j]);
        if part.len > 0 && part != "." {
            if part == ".." {
                if segs.len == 0 { return false; }
                let _p = segs.pop();
            } else {
                let start = seg_buf.len;
                seg_buf.append(part);
                segs.push(Span { off: start, len: part.len });
            }
        }
        i = j + 1;
    }
    if segs.len == 0 { return false; }
    for idx in segs.len {
        if idx > 0 { out.push('/'); }
        let sp = segs[idx];
        out.append(seg_buf[sp.off..sp.off + sp.len]);
    }
    return true;
}

fn resolve_module_path(referrer: const u8[:], specifier_raw: const u8[:], out: u8[>..]&) -> bool {
    let spec = ascii_trim(specifier_raw);
    if spec.len == 0 { return false; }
    if spec[0] == '/' {
        var k: i64 = 0;
        while k < spec.len && spec[k] == '/' { k += 1; }
        return normalize_module_path(spec[k..], out);
    }
    if has_url_scheme(spec) { return false; }
    if !ascii_starts_with(spec, "./") && !ascii_starts_with(spec, "../") { return false; }
    var combined: u8[>..] = [];
    var last_slash: i64 = -1;
    for i in referrer.len {
        if referrer[i] == '/' { last_slash = i; }
    }
    if last_slash >= 0 {
        combined.append(referrer[..last_slash + 1]);
    }
    combined.append(spec);
    return normalize_module_path(combined[..], out);
}

// --- Static asset MIME detection ---
fn guess_content_type(path: const u8[:]) -> const u8[:] {
    var dot: i64 = -1;
    for i in path.len {
        if path[i] == '.' { dot = i; }
        else if path[i] == '/' { dot = -1; }
    }
    if dot < 0 || dot + 1 >= path.len { return "application/octet-stream"; }
    let ext = path[dot + 1..];
    if ascii_eq_ignore_case(ext, "html") || ascii_eq_ignore_case(ext, "htm") { return "text/html; charset=utf-8"; }
    if ascii_eq_ignore_case(ext, "js") || ascii_eq_ignore_case(ext, "mjs") { return "text/javascript; charset=utf-8"; }
    if ascii_eq_ignore_case(ext, "css") { return "text/css; charset=utf-8"; }
    if ascii_eq_ignore_case(ext, "json") { return "application/json; charset=utf-8"; }
    if ascii_eq_ignore_case(ext, "txt") { return "text/plain; charset=utf-8"; }
    if ascii_eq_ignore_case(ext, "svg") { return "image/svg+xml"; }
    if ascii_eq_ignore_case(ext, "png") { return "image/png"; }
    if ascii_eq_ignore_case(ext, "jpg") || ascii_eq_ignore_case(ext, "jpeg") { return "image/jpeg"; }
    if ascii_eq_ignore_case(ext, "gif") { return "image/gif"; }
    if ascii_eq_ignore_case(ext, "webp") { return "image/webp"; }
    if ascii_eq_ignore_case(ext, "ico") { return "image/x-icon"; }
    if ascii_eq_ignore_case(ext, "wasm") { return "application/wasm"; }
    if ascii_eq_ignore_case(ext, "woff2") { return "font/woff2"; }
    if ascii_eq_ignore_case(ext, "woff") { return "font/woff"; }
    if ascii_eq_ignore_case(ext, "xml") { return "application/xml"; }
    if ascii_eq_ignore_case(ext, "map") { return "application/json"; }
    return "application/octet-stream";
}

// --- DeployConfig validation matching `fixtures/config/deploy-config.json` ---
fn is_valid_binding_name(name: const u8[:]) -> bool {
    if name.len == 0 || name.len > 128 { return false; }
    for c in name {
        let ok = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_';
        if !ok { return false; }
    }
    return true;
}

fn json_is_obj(n: const json::Node&) -> bool {
    match n.val { json::Obj _ => { return true; }, _ => { return false; } }
}
fn json_is_arr(n: const json::Node&) -> bool {
    match n.val { json::Arr _ => { return true; }, _ => { return false; } }
}
fn json_is_str(n: const json::Node&) -> bool {
    match n.val { json::Str _ => { return true; }, _ => { return false; } }
}
fn json_is_bool(n: const json::Node&) -> bool {
    match n.val { json::Bool _ => { return true; }, _ => { return false; } }
}
fn json_is_null(n: const json::Node&) -> bool {
    match n.val { json::Null => { return true; }, _ => { return false; } }
}

fn validate_deploy_config_json(config_node: json::Node?, err_out: u8[>..]&) -> bool {
    guard config_node else { return true; }
    if !json_is_obj(config_node) {
        err_out.append("config must be a JSON object");
        return false;
    }
    var cur .= config_node.first;
    while cur {
        let k = cur.key;
        if k == "public" {
            if !json_is_bool(cur) { err_out.append("config.public must be boolean"); return false; }
        } else if k == "runtime" {
            let runtime, ok = json::as_string(cur);
            if !ok || runtime != "scriptw" { err_out.append("config.runtime must be scriptw"); return false; }
        } else if k == "egress_allow_hosts" {
            if !json_is_arr(cur) { err_out.append("config.egress_allow_hosts must be array"); return false; }
            var item .= cur.first;
            while item {
                if !json_is_str(item) { err_out.append("egress host must be string"); return false; }
                item .= item.next;
            }
        } else if k == "cache" {
            if !json_is_obj(cur) { err_out.append("config.cache must be object"); return false; }
            var cf .= cur.first;
            while cf {
                if cf.key != "enabled" || !json_is_bool(cf) {
                    err_out.append("unknown or invalid field in config.cache");
                    return false;
                }
                cf .= cf.next;
            }
        } else if k == "internal" {
            if !json_is_obj(cur) { err_out.append("config.internal must be object"); return false; }
            var inf .= cur.first;
            while inf {
                if inf.key != "trace" {
                    err_out.append("unknown field in config.internal");
                    return false;
                }
                if !json_is_null(inf) && !json_is_obj(inf) {
                    err_out.append("config.internal.trace must be object or null");
                    return false;
                }
                if json_is_obj(inf) {
                    var has_worker = false;
                    var tf .= inf.first;
                    while tf {
                        if tf.key == "worker" {
                            if !json_is_str(tf) { err_out.append("trace.worker must be string"); return false; }
                            has_worker = true;
                        } else if tf.key == "path" {
                            if !json_is_str(tf) { err_out.append("trace.path must be string"); return false; }
                        } else {
                            err_out.append("unknown field in config.internal.trace");
                            return false;
                        }
                        tf .= tf.next;
                    }
                    if !has_worker { err_out.append("trace.worker is required"); return false; }
                }
                inf .= inf.next;
            }
        } else if k == "bindings" {
            if !json_is_arr(cur) { err_out.append("config.bindings must be array"); return false; }
            var b .= cur.first;
            while b {
                if !json_is_obj(b) { err_out.append("binding must be object"); return false; }
                let tn = json::member(b, "type");
                guard tn else { err_out.append("binding missing type"); return false; }
                let btype, ok_t = json::as_string(tn);
                if !ok_t { err_out.append("binding.type must be string"); return false; }
                let bn = json::member(b, "binding");
                guard bn else { err_out.append("binding missing binding name"); return false; }
                let bname, ok_n = json::as_string(bn);
                if !ok_n || !is_valid_binding_name(bname) {
                    err_out.append("invalid binding name");
                    return false;
                }
                var prev .= cur.first;
                while prev {
                    if prev == b { break; }
                    let pbn = json::member(prev, "binding");
                    if pbn {
                        let pbname, pok = json::as_string(pbn);
                        if pok && pbname == bname {
                            err_out.append("duplicate binding name");
                            return false;
                        }
                    }
                    prev .= prev.next;
                }
                if btype == "kv" || btype == "memory" {
                    var bf .= b.first;
                    while bf {
                        if bf.key != "type" && bf.key != "binding" {
                            err_out.append("unknown field in kv/memory binding");
                            return false;
                        }
                        bf .= bf.next;
                    }
                } else if btype == "service" {
                    let sn = json::member(b, "service");
                    guard sn else { err_out.append("service binding missing service"); return false; }
                    let sname, ok_s = json::as_string(sn);
                    var norm_s: u8[>..] = [];
                    if !ok_s || !validate_worker_name(sname, norm_s) {
                        err_out.append("invalid service target worker name");
                        return false;
                    }
                    var bf .= b.first;
                    while bf {
                        if bf.key != "type" && bf.key != "binding" && bf.key != "service" {
                            err_out.append("unknown field in service binding");
                            return false;
                        }
                        bf .= bf.next;
                    }
                } else {
                    err_out.append("unsupported binding type");
                    return false;
                }
                b .= b.next;
            }
        } else {
            err_out.append("unknown field in config");
            return false;
        }
        cur .= cur.next;
    }
    return true;
}

// --- Static `_headers` rule matcher ---
fn match_glob_path(pattern: const u8[:], path: const u8[:]) -> bool {
    if pattern == path { return true; }
    if ascii_ends_with(pattern, "/*") {
        let prefix = pattern[..pattern.len - 1];
        return ascii_starts_with(path, prefix);
    }
    if pattern == "*" { return true; }
    return false;
}

fn apply_asset_headers(rules: const u8[:], path: const u8[:], out_headers_json: u8[>..]&) {
    // Emits pairs separated by \n as "name: value\n" for all matching sections.
    var active = false;
    var i: i64 = 0;
    while i < rules.len {
        var nl = find_byte(rules, '\n', i);
        if nl < 0 { nl = rules.len; }
        let line = rules[i..nl];
        let trimmed = ascii_trim(line);
        if trimmed.len > 0 && trimmed[0] != '#' {
            let is_indented = line[0] == ' ' || line[0] == '\t';
            if !is_indented {
                active = match_glob_path(trimmed, path);
            } else if active {
                let colon = find_byte(trimmed, ':', 0);
                if colon > 0 {
                    let hname = ascii_trim(trimmed[..colon]);
                    let hval = ascii_trim(trimmed[colon + 1..]);
                    if hname.len > 0 {
                        out_headers_json.append(hname);
                        out_headers_json.append(": ");
                        out_headers_json.append(hval);
                        out_headers_json.push('\n');
                    }
                }
            }
        }
        i = nl + 1;
    }
}

// --- JSON subtree re-serializer (used for persisting DeployConfig / assets / modules / capabilities) ---
recursive fn json_serialize_node(n: const json::Node&, out: u8[>..]&) {
    match n.val {
        json::Null => { out.append("null"); },
        json::Bool b => { json::format_bool(out, b.v); },
        json::Int iv => { format_int(out, iv.v); },
        json::Num fv => { json::format_number(out, fv.v); },
        json::Str sv => { json::format_string(out, sv.s); },
        json::Arr _ => {
            out.push('[');
            var cur .= n.first;
            var first = true;
            while cur {
                if !first { out.push(','); }
                first = false;
                json_serialize_node(cur, out);
                cur .= cur.next;
            }
            out.push(']');
        },
        json::Obj _ => {
            out.push('{');
            var cur .= n.first;
            var first = true;
            while cur {
                if !first { out.push(','); }
                first = false;
                json::format_key(out, cur.key);
                json_serialize_node(cur, out);
                cur .= cur.next;
            }
            out.push('}');
        },
    }
}
