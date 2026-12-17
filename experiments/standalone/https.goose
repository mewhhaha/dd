namespace client;
import std;
import os;
import platform.ascii;
import platform.http;
import linux.wakeup;
import linux.fd;
import linux.file;
import http1;
import https;
import worker_tcp;
import content;

// Pollable cancellation words are created before forking transfer workers.
// A slot is drained only after the parent has consumed its previous result.
var cancellation: i64[16] = [-1;16];

fn open_slots() {
    for slot in cancellation.len {
        cancellation[slot] = linux::wakeup();
        assert(cancellation[slot] >= 0);
    }
}

fn close_slots() {
    for fd in cancellation { if fd >= 0 { let _ = linux::close(fd); } }
}

fn cancel_slot(slot: i64, value: i64) {
    if value == 0 { assert(linux::drain(cancellation[slot]) == 0); }
    else { assert(linux::notify(cancellation[slot]) == 0); }
}

fn read_setting(leaf: const u8[:], dst: u8[>..]&) -> bool {
    var dir = linux::Directory {};
    if linux::directory(".",dir) != 0 { return false; }
    var file = linux::File {};
    let rc = linux::open_readonly(dir,leaf,file);
    let _closed = linux::close(dir);
    if rc != 0 { return false; }
    var info = linux::FileStat {};
    var ok = false;
    if linux::stat(file,info) == 0 && info.size > 0 && info.size <= 65536 {
        dst.resize(info.size,0);
        let n, err = linux::read_at(file,0,dst);
        ok = err == 0 && n == info.size;
    }
    let _ = linux::close(file);
    return ok;
}

// Only operator-provisioned destinations. The worker's egress rule and
// the TLS hostname check are independent of this host:port to IPv4 map.
fn route(host: const u8[:], port: i64, ip: u8[:]) -> bool {
    var rows: u8[>..] = [];
    if !read_setting("https-routes",rows) { return false; }
    var key: u8[>..] = [];
    key.append(host);
    key.push(':');
    format_int(key,port);
    var pos: i64 = 0;
    while pos < rows.len {
        var end = find_byte(rows[..],'\n',pos);
        if end < 0 { end = rows.len; }
        let line = rows[pos..end];
        pos = end+1;
        let space = find_byte(line,' ',0);
        if space <= 0 || !ascii_eq_ignore_case(line[..space],key[..]) { continue; }
        var first = space+1;
        for i in 4 {
            let last = if i == 3 { line.len } else { find_byte(line,'.',first) };
            if last <= first { return false; }
            let n = http1::length(line[first..last],10,255);
            if n < 0 { return false; }
            ip[i] = n as u8;
            first = last+1;
        }
        return true;
    }
    return false;
}

fn send(req: const Request&, method: const u8[:], url: const u8[:], body: const u8[:], res: Response&) -> bool {
    let host, port, target = endpoint(url);
    var fields: u8[>..] = [];
    var roots: u8[>..] = [];
    var ip: u8[4] = [0;4];
    if req.follow || !req.valid || port == 0 || !request_fields(req,fields) ||
       req.cancel_slot < -1 || req.cancel_slot >= cancellation.len ||
       !route(host,port,ip) || !read_setting("https-root.der",roots) {
        res.error.append("missing HTTPS route, trust or invalid request");
        return false;
    }
    var c = https::Client {};
    var out: u8[>..] = [];
    var lease = ddtcp::Lease {};
    var content = coding::Content { plain:res.body, .. };
    let deadline = clock_ns()+req.timeout_ms*1000000;
    let _start = https::start(c,host,port,roots,method,target,fields,body,out,true);
    // A synchronous invocation has no transfer slot or external canceller.
    let wake = if req.cancel_slot < 0 { linux::wakeup() } else { cancellation[req.cancel_slot] };
    let ok = wake >= 0 && https::active(c) &&
        ddtcp::exchange_until(lease,content,c,out,ip,port,wake,deadline,res.error);
    if req.cancel_slot < 0 && wake >= 0 { let _ = linux::close(wake); }
    if !ok || c.state != https::COMPLETE {
        res.body.clear();
        if res.error.len == 0 { res.error.append("HTTPS verification or exchange failed"); }
        return false;
    }
    res.status = c.response.status;
    res.headers.append(c.response.headers[..]);
    res.url.append(url);
    res.decoded = content.kind != 0;
    return true;
}
