namespace client;
import std;
import platform.ascii;

root struct Request {
    headers: u8[>..] = [],
    valid: bool = true,
    timeout_ms: i64 = 30000,
    follow: bool = true,
    cancel_slot: i64 = -1,
}

root struct Response {
    status: i64 = 0,
    url: u8[>..] = [],
    error: u8[>..] = [],
    decoded: bool = false,
    headers: u8[>..] = [],
    body: u8[>..] = [],
}

fn token(s: const u8[:]) -> bool {
    if s.len == 0 { return false; }
    for c in s {
        if c <= 32 || c >= 127 || find_byte("()<>@,;:\\\"/[]?={}", c, 0) >= 0 { return false; }
    }
    return true;
}

fn header(req: Request&, name: const u8[:], value: const u8[:]) {
    if !token(name) { req.valid = false; return; }
    for c in value {
        if (c < 32 && c != '\t') || c == 127 { req.valid = false; return; }
    }
    req.headers.append(name);
    if value.len == 0 {
        // libcurl distinguishes an empty value from removing a default header.
        req.headers.push(';');
    } else {
        req.headers.append(": ");
        req.headers.append(value);
    }
    // Each field can be passed directly to curl_slist_append. Neither
    // names nor values can contain a NUL after the checks above.
    req.headers.push(0);
}

// A transfer can include a proxy handshake, informational responses and
// redirects. Expose only the final response, retaining repeated fields.
fn final_headers(res: const Response&) -> const u8[:] {
    let h = res.headers[..];
    var start: i64 = 0;
    var pos: i64 = 0;
    while pos < h.len {
        let end = find_byte(h, '\n', pos);
        if end < 0 { break; }
        if ascii_starts_with(h[pos..end], "HTTP/") { start = end + 1; }
        pos = end + 1;
    }
    return h[start..];
}

// libcurl leaves the original wire headers in place after decompression.
fn has_encoding(h: const u8[:]) -> bool {
    var pos: i64 = 0;
    loop {
        let k, v = next_header(h, pos, false);
        if k.len == 0 { return false; }
        if ascii_eq_ignore_case(k, "content-encoding") && !ascii_eq_ignore_case(v, "identity") { return true; }
    }
}

fn next_header(h: const u8[:], pos: i64&, decoded: bool) -> const u8[:], const u8[:] {
    while pos < h.len {
        var end = find_byte(h, '\n', pos);
        if end < 0 { end = h.len; }
        let line = ascii_trim(h[pos..end]);
        pos = end + 1;
        if line.len == 0 { break; }
        let col = find_byte(line, ':', 0);
        if col <= 0 { continue; }
        let name = line[..col];
        if decoded && (ascii_eq_ignore_case(name, "content-encoding") || ascii_eq_ignore_case(name, "content-length")) { continue; }
        return name, ascii_trim(line[col + 1..]);
    }
    return "", "";
}
