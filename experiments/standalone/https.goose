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

fn send(req: const Request&, method: const u8[:], url: const u8[:], body: const u8[:], res: Response&) -> bool {
    let host, port, target = endpoint(url);
    let plain = ascii_starts_with_ci(url,"http://");
    var fields: u8[>..] = [];
    var ip = Address {};
    if req.follow || !req.valid || port == 0 || !request_fields(req,fields) ||
       req.cancel_slot < -1 || req.cancel_slot >= cancellation.len {
        res.error.append("invalid outbound request");
        return false;
    }
    var c = https::Client {};
    var out: u8[>..] = [];
    if plain {
        if !ddtcp::start_cleartext(c,host,port,method,target,fields,body,out) {
            res.error.append("invalid HTTP request");
            return false;
        }
    } else if !load_roots(roots,root_bytes) {
        res.error.append("HTTPS disabled or invalid trust");
        return false;
    }
    var lease = ddtcp::Lease {};
    var content = coding::Content { plain:res.body, .. };
    let deadline = clock_ns()+req.timeout_ms*1000000;
    // A synchronous invocation has no transfer slot or external canceller.
    let wake = if req.cancel_slot < 0 { linux::wakeup() } else { cancellation[req.cancel_slot] };
    if wake >= 0 { lease.fd = route(host,port,plain,wake,deadline,ip); }
    if lease.fd < 0 {
        if req.cancel_slot < 0 && wake >= 0 { let _ = linux::close(wake); }
        if plain { res.error.append("HTTP destination unavailable or disallowed by --http-routes"); }
        else { res.error.append("HTTPS destination unavailable or disallowed"); }
        return false;
    }
    if !plain { let _start = https::start_pool(c,host,port,roots.pool,method,target,fields,body,out,true); }
    let ok = https::active(c) &&
        ddtcp::exchange_until(lease,content,c,out,ip.bytes[..ip.width],port,wake,deadline,res.error);
    if lease.fd >= 0 { ddtcp::release(lease,c); }
    if req.cancel_slot < 0 && wake >= 0 { let _ = linux::close(wake); }
    if !ok || c.state != https::COMPLETE {
        res.body.clear();
        if res.error.len == 0 {
            if plain { res.error.append("HTTP exchange failed"); }
            else { res.error.append("HTTPS verification or exchange failed"); }
        }
        return false;
    }
    res.status = c.response.status;
    res.headers.append(c.response.headers[..]);
    res.url.append(url);
    res.decoded = content.kind != 0;
    return true;
}
