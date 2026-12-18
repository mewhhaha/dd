// HTTP representation selection, shared by buffered and chunked responses.
// Codec ids match host/native/encoding.c. Zero denotes identity.
import std;
import dd_common;
import dd_http;

struct EncodingChoice {
    codec: i64 = 0,
    required: bool = false,
    blocked: bool = false,
}

fn coding_name(codec: i64) -> const u8[:] {
    if codec == 1 { return "br"; }
    if codec == 2 { return "zstd"; }
    if codec == 3 { return "gzip"; }
    if codec == 4 { return "deflate"; }
    return "identity";
}

// RFC 9110 qvalues in thousandths. Invalid weights cannot enable a coding.
fn coding_weight(param: const u8[:]) -> i64 {
    let eq = find_byte(param, '=', 0);
    if eq < 0 || !ascii_eq_ignore_case(ascii_trim(param[..eq]), "q") { return 0; }
    let val = ascii_trim(param[eq+1..]);
    if val.len == 0 || val.len > 5 || (val[0] != '0' && val[0] != '1') { return 0; }
    if val.len > 1 && val[1] != '.' { return 0; }
    var q: i64 = if val[0] == '1' { 1000 } else { 0 };
    var place: i64 = 100;
    var i: i64 = 2;
    while i < val.len {
        if val[i] < '0' || val[i] > '9' { return 0; }
        q += (val[i] - '0') * place;
        place /= 10;
        i += 1;
    }
    return if q <= 1000 { q } else { 0 };
}

fn encoding_request(req: const HttpRequest&) -> EncodingChoice {
    var weights: i64[6] = [-1; 6];
    var choice = EncodingChoice {};
    for h in req.headers {
        let name = req.hdr_buf[h.name_off..h.name_off+h.name_len];
        let value = req.hdr_buf[h.val_off..h.val_off+h.val_len];
        if name == "range" || (name == "cache-control" && encoding_token(value, "no-transform")) {
            choice.blocked = true;
        }
        if name != "accept-encoding" { continue; }
        var start: i64 = 0;
        while start < value.len {
            var end = find_byte(value, ',', start);
            if end < 0 { end = value.len; }
            let item = value[start..end];
            let semi = find_byte(item, ';', 0);
            let token = ascii_trim(if semi < 0 { item } else { item[..semi] });
            let q: i64 = if semi < 0 { 1000 } else { coding_weight(item[semi+1..]) };
            if token == "*" { weights[5] = q; }
            for i in 5 {
                if ascii_eq_ignore_case(token, coding_name(i)) { weights[i] = q; }
            }
            start = end + 1;
        }
    }
    // A wildcard only applies to unlisted codings. Identity is acceptable
    // by default, but an explicit preference for it outranks lower weights.
    choice.required = weights[0] == 0 || (weights[0] < 0 && weights[5] == 0);
    var best: i64 = 0;
    for i in 1..5 {
        let q = if weights[i] < 0 { weights[5] } else { weights[i] };
        if q > best && q >= weights[0] {
            best = q;
            choice.codec = i;
        }
    }
    return choice;
}

fn encoding_token(value: const u8[:], token: const u8[:]) -> bool {
    var pos: i64 = 0;
    while pos < value.len {
        var end = find_byte(value, ',', pos);
        if end < 0 { end = value.len; }
        if ascii_eq_ignore_case(ascii_trim(value[pos..end]), token) { return true; }
        pos = end + 1;
    }
    return false;
}

fn encoding_type(value: const u8[:]) -> bool {
    let semi = find_byte(value, ';', 0);
    let mime = ascii_trim(if semi < 0 { value } else { value[..semi] });
    if ascii_starts_with_ci(mime, "text/") { return !ascii_eq_ignore_case(mime, "text/event-stream"); }
    return ascii_eq_ignore_case(mime, "application/json") || ascii_eq_ignore_case(mime, "application/javascript") ||
        ascii_eq_ignore_case(mime, "application/xml") || ascii_eq_ignore_case(mime, "application/wasm") ||
        (mime.len > 5 && ascii_eq_ignore_case(mime[mime.len-5..], "+json")) ||
        (mime.len > 4 && ascii_eq_ignore_case(mime[mime.len-4..], "+xml"));
}

// Returns the negotiated codec, identity, or -1 for no acceptable variant.
// Only modify the wire headers. The front cache keeps the original response.
fn choose_encoding(choice: EncodingChoice, status: i64, headers: const u8[:], vary: bool&) -> i64 {
    if http_status_forbids_body(status) { return 0; }
    var allowed = !choice.blocked && status != 206;
    var suitable = false;
    var varies = false;
    var pos: i64 = 0;
    while pos < headers.len {
        var end = find_byte(headers, '\n', pos);
        if end < 0 { end = headers.len; }
        let line = headers[pos..end];
        pos = end + 1;
        let colon = find_byte(line, ':', 0);
        if colon <= 0 { continue; }
        let name = ascii_trim(line[..colon]);
        let value = ascii_trim(line[colon+1..]);
        if ascii_eq_ignore_case(name, "content-encoding") { return 0; }
        if ascii_eq_ignore_case(name, "content-type") { suitable = encoding_type(value); }
        if ascii_eq_ignore_case(name, "vary") && (encoding_token(value, "accept-encoding") ||
            encoding_token(value, "*")) { varies = true; }
        if ascii_eq_ignore_case(name, "content-range") || ascii_eq_ignore_case(name, "content-md5") ||
            ascii_eq_ignore_case(name, "digest") || ascii_eq_ignore_case(name, "content-digest") ||
            ascii_eq_ignore_case(name, "repr-digest") ||
            (ascii_eq_ignore_case(name, "cache-control") && encoding_token(value, "no-transform")) {
            allowed = false;
        }
    }
    vary = suitable && !varies;
    if allowed && suitable && choice.codec > 0 { return choice.codec; }
    return if choice.required { -1 } else { 0 };
}

fn encoding_headers(headers: const u8[:], codec: i64, add_vary: bool, out: u8[>..]&) {
    var vary = add_vary;
    var pos: i64 = 0;
    while pos < headers.len {
        var end = find_byte(headers, '\n', pos);
        if end < 0 { end = headers.len; }
        let line = ascii_trim(headers[pos..end]);
        pos = end + 1;
        let colon = find_byte(line, ':', 0);
        if colon <= 0 { continue; }
        let name = ascii_trim(line[..colon]);
        let value = ascii_trim(line[colon+1..]);
        if codec > 0 {
            if ascii_eq_ignore_case(name, "content-length") || ascii_eq_ignore_case(name, "accept-ranges") { continue; }
            if ascii_eq_ignore_case(name, "etag") && ascii_starts_with(value, "\"") {
                out.append("etag: W/");
                out.append(value);
                out.push('\n');
                continue;
            }
        }
        out.append(line);
        if vary && ascii_eq_ignore_case(name, "vary") {
            out.append(", Accept-Encoding");
            vary = false;
        }
        out.push('\n');
    }
    if vary { out.append("vary: Accept-Encoding\n"); }
    if codec > 0 {
        out.append("content-encoding: ");
        out.append(coding_name(codec));
        out.push('\n');
    }
}
