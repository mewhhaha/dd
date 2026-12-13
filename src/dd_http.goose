// HTTP/1.1 parser & serializer + RFC 6455 WebSocket handshake & framing in pure Goose.

import std;
import dd_common;
import dd_crypto;

struct HttpHeaderSpan {
    name_off: i64 = 0,
    name_len: i64 = 0,
    val_off: i64 = 0,
    val_len: i64 = 0,
}

root struct HttpRequest {
    method: u8[>..] = [],
    target: u8[>..] = [],
    path: u8[>..] = [],
    query: u8[>..] = [],
    version: u8[>..] = [],
    hdr_buf: u8[>..] = [],
    headers: HttpHeaderSpan[>..] = [],
    body: u8[>..] = [],
    keep_alive: bool = true,
    is_chunked: bool = false,
    content_length: i64 = -1,
    consumed: i64 = 0,
}

fn http_req_clear(req: HttpRequest&) {
    req.method.clear();
    req.target.clear();
    req.path.clear();
    req.query.clear();
    req.version.clear();
    req.hdr_buf.clear();
    req.headers.clear();
    req.body.clear();
    req.keep_alive = true;
    req.is_chunked = false;
    req.content_length = -1;
    req.consumed = 0;
}

fn http_req_header(req: const HttpRequest&, name: const u8[:], out: u8[>..]&) -> bool {
    for i in req.headers.len {
        let h = req.headers[i];
        let hn = req.hdr_buf[h.name_off..h.name_off + h.name_len];
        if ascii_eq_ignore_case(hn, name) {
            out.append(req.hdr_buf[h.val_off..h.val_off + h.val_len]);
            return true;
        }
    }
    return false;
}

fn http_req_has_header_token(req: const HttpRequest&, name: const u8[:], token: const u8[:]) -> bool {
    for i in req.headers.len {
        let h = req.headers[i];
        let hn = req.hdr_buf[h.name_off..h.name_off + h.name_len];
        if !ascii_eq_ignore_case(hn, name) { continue; }
        let hv = req.hdr_buf[h.val_off..h.val_off + h.val_len];
        var p: i64 = 0;
        while p <= hv.len {
            var q = find_byte(hv, ',', p);
            if q < 0 { q = hv.len; }
            let part = ascii_trim(hv[p..q]);
            if ascii_eq_ignore_case(part, token) { return true; }
            p = q + 1;
        }
    }
    return false;
}

fn http_query_param(query: const u8[:], key: const u8[:], out: u8[>..]&) -> bool {
    var p: i64 = 0;
    while p < query.len {
        var amp = find_byte(query, '&', p);
        if amp < 0 { amp = query.len; }
        let pair = query[p..amp];
        if pair.len > 0 {
            let eq = find_byte(pair, '=', 0);
            var kraw = pair;
            var vraw = pair[pair.len..];
            if eq >= 0 {
                kraw = pair[..eq];
                vraw = pair[eq + 1..];
            }
            var kdec: u8[>..] = [];
            if percent_decode_plus(kraw, kdec) && kdec[..] == key {
                let _ok = percent_decode_plus(vraw, out);
                return true;
            }
        }
        p = amp + 1;
    }
    return false;
}

// Parse one HTTP/1.x request from `buf`.
// Returns: 1 = complete request parsed (req.consumed bytes), 0 = need more bytes, -1 = bad request.
fn http_parse_request(buf: const u8[:], max_body_bytes: i64, req: HttpRequest&) -> i64 {
    http_req_clear(req);
    let hdr_end = find_sub(buf, "\r\n\r\n", 0);
    if hdr_end < 0 {
        if buf.len > 65536 { return -1; }
        return 0;
    }
    let line_end = find_sub(buf, "\r\n", 0);
    if line_end < 0 || line_end > hdr_end { return -1; }
    let req_line = buf[..line_end];
    let sp1 = find_byte(req_line, ' ', 0);
    if sp1 <= 0 { return -1; }
    let sp2 = find_byte(req_line, ' ', sp1 + 1);
    if sp2 <= sp1 + 1 { return -1; }

    req.method.append(req_line[..sp1]);
    req.target.append(req_line[sp1 + 1..sp2]);
    req.version.append(req_line[sp2 + 1..]);

    // Split target into path + query (handle origin-form and absolute-form).
    let target = req.target[..];
    var path_buf: u8[>..] = [];
    if ascii_starts_with(target, "http://") || ascii_starts_with(target, "https://") {
        let scheme_end = find_sub(target, "://", 0);
        let slash = find_byte(target, '/', scheme_end + 3);
        if slash >= 0 { path_buf.append(target[slash..]); }
        else { path_buf.push('/'); }
    } else {
        path_buf.append(target);
    }
    let path_slice = path_buf[..];
    let qpos = find_byte(path_slice, '?', 0);
    if qpos >= 0 {
        req.path.append(path_slice[..qpos]);
        req.query.append(path_slice[qpos + 1..]);
    } else {
        req.path.append(path_slice);
    }

    var content_len: i64 = -1;
    var is_chunked = false;
    var has_conn_close = false;
    var has_conn_keepalive = false;

    var pos = line_end + 2;
    while pos < hdr_end {
        var next = find_sub(buf, "\r\n", pos);
        if next < 0 || next > hdr_end { next = hdr_end; }
        let hline = buf[pos..next];
        let colon = find_byte(hline, ':', 0);
        if colon <= 0 { return -1; }
        let raw_name = ascii_trim(hline[..colon]);
        let raw_val = ascii_trim(hline[colon + 1..]);
        let name_off = req.hdr_buf.len;
        append_ascii_lower(req.hdr_buf, raw_name);
        let name_len = req.hdr_buf.len - name_off;
        let val_off = req.hdr_buf.len;
        req.hdr_buf.append(raw_val);
        let val_len = req.hdr_buf.len - val_off;
        req.headers.push(HttpHeaderSpan {
            name_off: name_off,
            name_len: name_len,
            val_off: val_off,
            val_len: val_len,
        });
        let lname = req.hdr_buf[name_off..name_off + name_len];
        if lname == "content-length" {
            let parsed_len, ok_len = parse_i64_decimal(raw_val);
            if !ok_len || parsed_len < 0 { return -1; }
            if content_len >= 0 && content_len != parsed_len { return -1; }
            content_len = parsed_len;
        } else if lname == "transfer-encoding" {
            if find_sub(raw_val, "chunked", 0) >= 0 || find_sub(raw_val, "CHUNKED", 0) >= 0 || ascii_eq_ignore_case(raw_val, "chunked") {
                is_chunked = true;
            }
        } else if lname == "connection" {
            if ascii_eq_ignore_case(raw_val, "close") { has_conn_close = true; }
            else if ascii_eq_ignore_case(raw_val, "keep-alive") { has_conn_keepalive = true; }
        }
        pos = next + 2;
    }

    if req.version[..] == "HTTP/1.0" {
        req.keep_alive = has_conn_keepalive && !has_conn_close;
    } else {
        req.keep_alive = !has_conn_close;
    }

    req.is_chunked = is_chunked;
    req.content_length = content_len;

    let body_start = hdr_end + 4;
    if is_chunked {
        var cpos = body_start;
        loop {
            let crlf = find_sub(buf, "\r\n", cpos);
            if crlf < 0 { return 0; }
            var size_slice = buf[cpos..crlf];
            let semi = find_byte(size_slice, ';', 0);
            if semi >= 0 { size_slice = size_slice[..semi]; }
            let chunk_size_u, ok_hex = parse_hex_u64(size_slice);
            if !ok_hex { return -1; }
            let chunk_size: i64 = chunk_size_u as! i64;
            if chunk_size < 0 { return -1; }
            let data_start = crlf + 2;
            if chunk_size == 0 {
                // Consume trailing headers until CRLF (or empty CRLF).
                if data_start + 2 > buf.len { return 0; }
                if buf[data_start..data_start + 2] == "\r\n" {
                    req.consumed = data_start + 2;
                    return 1;
                }
                let trail_end = find_sub(buf, "\r\n\r\n", data_start);
                if trail_end < 0 { return 0; }
                req.consumed = trail_end + 4;
                return 1;
            }
            if req.body.len + chunk_size > max_body_bytes { return -1; }
            if data_start + chunk_size + 2 > buf.len { return 0; }
            if buf[data_start + chunk_size..data_start + chunk_size + 2] != "\r\n" { return -1; }
            req.body.append(buf[data_start..data_start + chunk_size]);
            cpos = data_start + chunk_size + 2;
        }
    } else if content_len > 0 {
        if content_len > max_body_bytes { return -1; }
        if body_start + content_len > buf.len { return 0; }
        req.body.append(buf[body_start..body_start + content_len]);
        req.consumed = body_start + content_len;
        return 1;
    } else {
        req.consumed = body_start;
        return 1;
    }
}

// Parse only HTTP/1.1 request line + headers (for incremental/streaming uploads).
// Returns 1 = headers complete (`req.consumed` = end of header block), 0 = incomplete, -1 = malformed.
fn http_parse_headers(buf: const u8[:], req: HttpRequest&) -> i64 {
    http_req_clear(req);
    let hdr_end = find_sub(buf, "\r\n\r\n", 0);
    if hdr_end < 0 {
        if buf.len > 65536 { return -1; }
        return 0;
    }
    let line_end = find_sub(buf, "\r\n", 0);
    if line_end < 0 || line_end > hdr_end { return -1; }
    let req_line = buf[..line_end];
    let sp1 = find_byte(req_line, ' ', 0);
    if sp1 <= 0 { return -1; }
    let sp2 = find_byte(req_line, ' ', sp1 + 1);
    if sp2 <= sp1 + 1 { return -1; }

    req.method.append(req_line[..sp1]);
    req.target.append(req_line[sp1 + 1..sp2]);
    req.version.append(req_line[sp2 + 1..]);

    let target = req.target[..];
    var path_buf: u8[>..] = [];
    if ascii_starts_with(target, "http://") || ascii_starts_with(target, "https://") {
        let scheme_end = find_sub(target, "://", 0);
        let slash = find_byte(target, '/', scheme_end + 3);
        if slash >= 0 { path_buf.append(target[slash..]); }
        else { path_buf.push('/'); }
    } else {
        path_buf.append(target);
    }
    let path_slice = path_buf[..];
    let qpos = find_byte(path_slice, '?', 0);
    if qpos >= 0 {
        req.path.append(path_slice[..qpos]);
        req.query.append(path_slice[qpos + 1..]);
    } else {
        req.path.append(path_slice);
    }

    var content_len: i64 = -1;
    var is_chunked = false;
    var has_conn_close = false;
    var has_conn_keepalive = false;

    var pos = line_end + 2;
    while pos < hdr_end {
        var next = find_sub(buf, "\r\n", pos);
        if next < 0 || next > hdr_end { next = hdr_end; }
        let hline = buf[pos..next];
        let colon = find_byte(hline, ':', 0);
        if colon <= 0 { return -1; }
        let raw_name = ascii_trim(hline[..colon]);
        let raw_val = ascii_trim(hline[colon + 1..]);
        let name_off = req.hdr_buf.len;
        append_ascii_lower(req.hdr_buf, raw_name);
        let name_len = req.hdr_buf.len - name_off;
        let val_off = req.hdr_buf.len;
        req.hdr_buf.append(raw_val);
        let val_len = req.hdr_buf.len - val_off;
        req.headers.push(HttpHeaderSpan {
            name_off: name_off,
            name_len: name_len,
            val_off: val_off,
            val_len: val_len,
        });
        let lname = req.hdr_buf[name_off..name_off + name_len];
        if lname == "content-length" {
            let parsed_len, ok_len = parse_i64_decimal(raw_val);
            if !ok_len || parsed_len < 0 { return -1; }
            if content_len >= 0 && content_len != parsed_len { return -1; }
            content_len = parsed_len;
        } else if lname == "transfer-encoding" {
            if find_sub(raw_val, "chunked", 0) >= 0 || find_sub(raw_val, "CHUNKED", 0) >= 0 || ascii_eq_ignore_case(raw_val, "chunked") {
                is_chunked = true;
            }
        } else if lname == "connection" {
            if ascii_eq_ignore_case(raw_val, "close") { has_conn_close = true; }
            else if ascii_eq_ignore_case(raw_val, "keep-alive") { has_conn_keepalive = true; }
        }
        pos = next + 2;
    }

    if req.version[..] == "HTTP/1.0" {
        req.keep_alive = has_conn_keepalive && !has_conn_close;
    } else {
        req.keep_alive = !has_conn_close;
    }
    req.is_chunked = is_chunked;
    req.content_length = content_len;
    req.consumed = hdr_end + 4;
    return 1;
}

// Decode a single incremental HTTP/1.1 chunk from `buf`.
// Returns: 1 = decoded chunk into `out_chunk`, 2 = final 0-chunk reached, 0 = need more bytes, -1 = error.
fn http_decode_chunk_step(buf: const u8[:], out_chunk: u8[>..]&, out_consumed: i64&) -> i64 {
    out_chunk.clear();
    out_consumed = 0;
    let crlf = find_sub(buf, "\r\n", 0);
    if crlf < 0 {
        if buf.len > 1024 { return -1; }
        return 0;
    }
    var size_slice = buf[..crlf];
    let semi = find_byte(size_slice, ';', 0);
    if semi >= 0 { size_slice = size_slice[..semi]; }
    let chunk_size_u, ok_hex = parse_hex_u64(size_slice);
    if !ok_hex { return -1; }
    let chunk_size: i64 = chunk_size_u as! i64;
    if chunk_size < 0 || chunk_size > 67108864 { return -1; }
    let data_start = crlf + 2;
    if chunk_size == 0 {
        if data_start + 2 > buf.len { return 0; }
        if buf[data_start..data_start + 2] == "\r\n" {
            out_consumed = data_start + 2;
            return 2;
        }
        let trail_end = find_sub(buf, "\r\n\r\n", data_start);
        if trail_end < 0 { return 0; }
        out_consumed = trail_end + 4;
        return 2;
    }
    if data_start + chunk_size + 2 > buf.len { return 0; }
    if buf[data_start + chunk_size..data_start + chunk_size + 2] != "\r\n" { return -1; }
    out_chunk.append(buf[data_start..data_start + chunk_size]);
    out_consumed = data_start + chunk_size + 2;
    return 1;
}

fn http_write_chunked_head(
    status: i64,
    extra_headers: const u8[:],
    keep_alive: bool,
    out: u8[>..]&,
) {
    out.append("HTTP/1.1 ");
    format_int(out, status);
    out.push(' ');
    out.append(http_status_reason(status));
    out.append("\r\n");

    var has_conn = false;
    var i: i64 = 0;
    while i < extra_headers.len {
        var nl = find_byte(extra_headers, '\n', i);
        if nl < 0 { nl = extra_headers.len; }
        let line = ascii_trim(extra_headers[i..nl]);
        let colon = find_byte(line, ':', 0);
        if colon > 0 {
            let hn = ascii_trim(line[..colon]);
            let hv = ascii_trim(line[colon + 1..]);
            if ascii_eq_ignore_case(hn, "transfer-encoding") || ascii_eq_ignore_case(hn, "content-length") {
                i = nl + 1;
                continue;
            }
            if ascii_eq_ignore_case(hn, "connection") { has_conn = true; }
            out.append(hn);
            out.append(": ");
            out.append(hv);
            out.append("\r\n");
        }
        i = nl + 1;
    }
    out.append("transfer-encoding: chunked\r\n");
    if !has_conn {
        if keep_alive { out.append("connection: keep-alive\r\n"); }
        else { out.append("connection: close\r\n"); }
    }
    out.append("\r\n");
}

fn http_write_chunk(data: const u8[:], out: u8[>..]&) {
    if data.len == 0 { return; }
    const HEX: const u8[:] = "0123456789abcdef";
    var n: u64 = data.len as! u64;
    var rev: u8[..20] = "";
    while n > 0 {
        rev.push(HEX[(n & 15) as! i64]);
        n = n >> 4;
    }
    var k = rev.len;
    while k > 0 {
        k -= 1;
        out.push(rev[k]);
    }
    out.append("\r\n");
    out.append(data);
    out.append("\r\n");
}

fn http_write_chunk_end(out: u8[>..]&) {
    out.append("0\r\n\r\n");
}

fn http_status_reason(status: i64) -> const u8[:] {
    match status {
        101 => { return "Switching Protocols"; },
        200 => { return "OK"; },
        201 => { return "Created"; },
        202 => { return "Accepted"; },
        204 => { return "No Content"; },
        205 => { return "Reset Content"; },
        206 => { return "Partial Content"; },
        301 => { return "Moved Permanently"; },
        302 => { return "Found"; },
        303 => { return "See Other"; },
        304 => { return "Not Modified"; },
        307 => { return "Temporary Redirect"; },
        308 => { return "Permanent Redirect"; },
        400 => { return "Bad Request"; },
        401 => { return "Unauthorized"; },
        403 => { return "Forbidden"; },
        404 => { return "Not Found"; },
        405 => { return "Method Not Allowed"; },
        409 => { return "Conflict"; },
        413 => { return "Payload Too Large"; },
        429 => { return "Too Many Requests"; },
        500 => { return "Internal Server Error"; },
        502 => { return "Bad Gateway"; },
        503 => { return "Service Unavailable"; },
        504 => { return "Gateway Timeout"; },
        _ => { return "OK"; },
    }
}

fn http_status_forbids_body(status: i64) -> bool {
    return (status >= 100 && status < 200) || status == 204 || status == 205 || status == 304;
}

// Write a complete HTTP/1.1 response. `extra_headers` is lines of "Name: Value\n".
fn http_write_response(
    status: i64,
    content_type: const u8[:],
    extra_headers: const u8[:],
    body: const u8[:],
    is_head: bool,
    keep_alive: bool,
    out: u8[>..]&,
) {
    out.append("HTTP/1.1 ");
    format_int(out, status);
    out.push(' ');
    out.append(http_status_reason(status));
    out.append("\r\n");

    var has_ct = false;
    var has_cl = false;
    var has_conn = false;

    var i: i64 = 0;
    while i < extra_headers.len {
        var nl = find_byte(extra_headers, '\n', i);
        if nl < 0 { nl = extra_headers.len; }
        let line = ascii_trim(extra_headers[i..nl]);
        let colon = find_byte(line, ':', 0);
        if colon > 0 {
            let hn = ascii_trim(line[..colon]);
            let hv = ascii_trim(line[colon + 1..]);
            if ascii_eq_ignore_case(hn, "transfer-encoding") {
                i = nl + 1;
                continue;
            }
            if ascii_eq_ignore_case(hn, "content-type") { has_ct = true; }
            if ascii_eq_ignore_case(hn, "content-length") { has_cl = true; }
            if ascii_eq_ignore_case(hn, "connection") { has_conn = true; }
            out.append(hn);
            out.append(": ");
            out.append(hv);
            out.append("\r\n");
        }
        i = nl + 1;
    }

    if !has_ct && content_type.len > 0 {
        out.append("content-type: ");
        out.append(content_type);
        out.append("\r\n");
    }
    let no_body = http_status_forbids_body(status);
    if !has_cl && !no_body {
        out.append("content-length: ");
        format_int(out, body.len);
        out.append("\r\n");
    }
    if !has_conn {
        if keep_alive { out.append("connection: keep-alive\r\n"); }
        else { out.append("connection: close\r\n"); }
    }
    out.append("\r\n");
    if !is_head && !no_body && body.len > 0 {
        out.append(body);
    }
}

// --- RFC 6455 WebSocket helpers ---
fn http_is_websocket_upgrade(req: const HttpRequest&) -> bool {
    if !http_req_has_header_token(req, "connection", "upgrade") { return false; }
    var upg: u8[>..] = [];
    if !http_req_header(req, "upgrade", upg) { return false; }
    return ascii_eq_ignore_case(ascii_trim(upg[..]), "websocket");
}

fn ws_write_handshake_response(req: const HttpRequest&, out: u8[>..]&) -> bool {
    var key: u8[>..] = [];
    if !http_req_header(req, "sec-websocket-key", key) { return false; }
    let trimmed = ascii_trim(key[..]);
    if trimmed.len == 0 { return false; }
    var accept: u8[>..] = [];
    websocket_accept_key(trimmed, accept);
    out.append("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ");
    out.append(accept[..]);
    out.append("\r\n\r\n");
    return true;
}

const WS_OP_CONT: i64 = 0;
const WS_OP_TEXT: i64 = 1;
const WS_OP_BINARY: i64 = 2;
const WS_OP_CLOSE: i64 = 8;
const WS_OP_PING: i64 = 9;
const WS_OP_PONG: i64 = 10;

root struct WsFrame {
    fin: bool = true,
    opcode: i64 = 0,
    payload: u8[>..] = [],
    consumed: i64 = 0,
}

// Returns 1 = frame decoded, 0 = need more bytes, -1 = protocol error.
fn ws_decode_frame(buf: const u8[:], max_payload: i64, frame: WsFrame&) -> i64 {
    frame.payload.clear();
    frame.consumed = 0;
    if buf.len < 2 { return 0; }
    let b0 = buf[0];
    let b1 = buf[1];
    frame.fin = (b0 & 0x80) != 0;
    frame.opcode = b0 & 0x0f;
    let masked = (b1 & 0x80) != 0;
    var plen: i64 = b1 & 0x7f;
    var off: i64 = 2;
    if plen == 126 {
        if buf.len < 4 { return 0; }
        let hi: i64 = buf[2];
        let lo: i64 = buf[3];
        plen = (hi << 8) | lo;
        off = 4;
    } else if plen == 127 {
        if buf.len < 10 { return 0; }
        var p64: u64 = 0;
        for k in 8 {
            let bv: u64 = buf[2 + k];
            p64 = (p64 << 8) | bv;
        }
        plen = p64 as! i64;
        off = 10;
    }
    if plen < 0 || plen > max_payload { return -1; }
    var mask_off = off;
    if masked { off += 4; }
    if off + plen > buf.len { return 0; }
    if masked {
        for i in plen {
            let m = buf[mask_off + (i & 3)];
            frame.payload.push(buf[off + i] ^ m);
        }
    } else {
        frame.payload.append(buf[off..off + plen]);
    }
    frame.consumed = off + plen;
    return 1;
}

fn ws_encode_frame(opcode: i64, payload: const u8[:], out: u8[>..]&) {
    out.push((0x80 | (opcode & 0x0f)) as! u8);
    let n = payload.len;
    if n < 126 {
        out.push(n as! u8);
    } else if n <= 65535 {
        out.push(126);
        out.push(((n >> 8) & 0xff) as! u8);
        out.push((n & 0xff) as! u8);
    } else {
        out.push(127);
        let n64: u64 = n as! u64;
        for k in 8 {
            let shift: u64 = ((7 - k) * 8) as! u64;
            out.push(((n64 >> shift) & 0xff) as! u8);
        }
    }
    out.append(payload);
}

fn ws_encode_close(code: i64, reason: const u8[:], out: u8[>..]&) {
    var payload: u8[>..] = [];
    payload.push(((code >> 8) & 0xff) as! u8);
    payload.push((code & 0xff) as! u8);
    payload.append(reason);
    ws_encode_frame(WS_OP_CLOSE, payload[..], out);
}
