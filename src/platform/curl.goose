namespace client;
import std;
import platform.ascii;

// The native transfer returns the effective URL (or an error), raw response
// headers and the decoded body. Builders remain owned by the caller.
extern fn transfer(method: const u8[:], url: const u8[:], headers: const u8[:], body: const u8[:],
    timeout_ms: i64, max_redirects: i64, cancel_slot: i64) -> i64 = "http_perform";
extern fn http_size(i: i64) -> i64 = "http_size";
extern fn http_take(i: i64, dst: u8[:]) = "http_take";

fn take(i: i64, out: u8[>..]&) {
    out.resize(http_size(i), 0);
    http_take(i, out[..]);
}

extern fn parse_authority(url: const u8[:], dst: u8[:]) -> i64 = "http_authority";

fn authority(url: const u8[:], dst: u8[:]) -> i64 {
    if find_byte(url, 0, 0) >= 0 { return -1; }
    var target: u8[>..] = [];
    target.append(url);
    target.push(0);
    return parse_authority(target[..], dst);
}

fn send(req: const Request&, method: const u8[:], url: const u8[:], body: const u8[:], res: Response&) -> bool {
    if !req.valid || !token(method) || find_byte(url, 0, 0) >= 0 ||
       !(ascii_starts_with_ci(url, "http://") || ascii_starts_with_ci(url, "https://")) {
        res.error.append("invalid HTTP request");
        return false;
    }
    var target: u8[>..] = [];
    target.append(url);
    target.push(0);
    var verb: u8[>..] = [];
    verb.append(method);
    verb.push(0);
    var effective: u8[>..] = [];
    res.status = transfer(verb[..], target[..], req.headers[..], body, req.timeout_ms,
        if req.follow { 20 } else { 0 }, req.cancel_slot);
    take(0, effective);
    take(1, res.headers);
    take(2, res.body);
    if res.status <= 0 {
        res.error.append(effective[..]);
        return false;
    }
    res.url.append(effective[..]);
    if method != "HEAD" && res.status != 204 && res.status != 304 {
        res.decoded = has_encoding(final_headers(res));
    }
    return true;
}
