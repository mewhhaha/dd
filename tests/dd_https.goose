// Test transport only. The parent owns a socket pair and a temporary CA.
// Compile the same request and response helpers as dd without linking curl.
import std;
import platform.ascii;
import platform.http;
import https;
import codecs.stream;
import codecs.decode;
import fixture;

fn main() {
    var roots: u8[4096] = [0; 4096];
    var host: u8[253] = [0; 253];
    let nr = options(0, roots);
    let nh = options(1, host);
    var req = client::Request { follow: false };
    client::header(req, "X-Test", "goose");
    client::header(req, "X-Empty", "");
    assert(req.valid);
    var fields: u8[>..] = [];
    var start: i64 = 0;
    while start < req.headers.len {
        let end = find_byte(req.headers[..], 0, start);
        assert(end > start);
        let line = req.headers[start..end];
        if find_byte(line, ':', 0) < 0 {
            assert(line[line.len - 1] == ';');
            fields.append(line[..line.len - 1]);
            fields.push(':');
        } else { fields.append(line); }
        fields.append("\r\n");
        start = end + 1;
    }
    var c = https::Client {};
    var out: u8[>..] = [];
    https::start(c, host[..nh], 8443, roots[..nr], "POST", "/check?q=1", fields[..], "a\x00b", out, true);
    var buf: u8[18437] = [0; 18437];
    while https::active(c) {
        if out.len > 0 { transmit(out[..]); out.clear(); }
        let n = receive(buf);
        if n <= 0 { https::stop(c, false); break; }
        https::feed(c, buf[..n], out);
    }
    if out.len > 0 { transmit(out[..]); }
    if c.state == https::TLS_ERROR { report("TLS error"); return; }
    if c.state == https::TRUNCATED { report("truncated"); return; }
    assert(c.state == https::COMPLETE);
    var res = client::Response { status: c.response.status, .. };
    res.headers.append(c.response.headers[..]);
    // This fixture accepts a single small gzip member. Check the trailer
    // before exposing either the plaintext or the filtered response headers.
    if client::has_encoding(client::final_headers(res)) {
        var decoder = codecs::decoder(codecs::GZIP, 4096, 4096);
        var plain: u8[4096] = [0; 4096];
        let used, made, rc = codecs::decode(decoder, c.response.body[..], plain);
        if rc != codecs::END || used != c.response.body.len || codecs::finish(decoder) != 0 {
            report("decode error");
            return;
        }
        res.body.append(plain[..made]);
        res.decoded = true;
    } else { res.body.append(c.response.body[..]); }
    var reply: u8[>..] = [];
    format_int(reply, res.status);
    let h = client::final_headers(res);
    var pos: i64 = 0;
    loop {
        let name, value = client::next_header(h, pos, res.decoded);
        if name.len == 0 { break; }
        reply.push('\n');
        reply.append(name);
        reply.push(':');
        reply.append(value);
    }
    reply.push('\n');
    reply.append(res.body[..]);
    report(reply[..]);
}
