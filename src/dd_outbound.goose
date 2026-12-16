// HTTP transfers run on a bounded pool. Only the event loop touches ES
// objects. Each completion returns to the realm that submitted the request.
import std;
import os;
import json;
import base64;
import dd_common;
import platform.http;
import runtime.notify;

extern fn http_authority(url: const u8[:], dst: u8[:]) -> i64 = "http_authority";
extern fn http_cancel_set(slot: i64, value: i64) = "http_cancel_set";
extern fn http_close() = "http_close";

const OUTBOUND_LIMIT: i64 = 16;
struct TransferSlot {
    realm: i64 = 0,
    id: i64 = 0,
}
var transfer_slots: TransferSlot[OUTBOUND_LIMIT] = [TransferSlot {}; OUTBOUND_LIMIT];

struct Transfer {
    slot: i64 = -1,
    split: i64 = 0,
    bytes: u8[>..] = [],
}
struct TransferResult {
    slot: i64 = -1,
    bytes: u8[>..] = [],
}
var transfer_threads: i64[>..] = [];
var transfer_seq: i64 = 0;
var transfer_count: i64 = 0;

fn allowed_destination(url: const u8[:], rules: const u8[:]) -> bool {
    if rules.len == 0 { return false; }
    var buf: u8[>..] = [];
    buf.resize(1024, 0);
    let len = http_authority(url, buf[..]);
    if len <= 0 { return false; }
    var end = len - 1;
    while end > 0 && buf[end] != ':' { end -= 1; }
    var start: i64 = 0;
    while start < rules.len {
        let next = find_byte(rules, '\n', start);
        if next < 0 { break; }
        let rule = rules[start..next];
        if rule == "*" || ascii_eq_ignore_case(rule, buf[..end]) || ascii_eq_ignore_case(rule, buf[..len]) { return true; }
        start = next + 1;
    }
    return false;
}

fn transfer_one(slot: i64, pay: const u8[:], rules: const u8[:], out: u8[>..]&) {
    var doc: json::Node[>..] = [];
    var dec: u8[>..] = [];
    let root, err = json::parse(pay[..], doc, dec);
    if err.len > 0 || !root { out.append("{\"error\":\"invalid fetch payload\"}"); return; }
    var method: u8[>..] = [];
    var url: u8[>..] = [];
    var body: u8[>..] = [];
    let mn = json::member(root, "method");
    if mn { let s, ok = json::as_string(mn); if ok { method.append(s); } }
    if method.len == 0 { method.append("GET"); }
    let un = json::member(root, "url");
    if un { let s, ok = json::as_string(un); if ok { url.append(s); } }
    if !allowed_destination(url[..], rules) {
        out.append("{\"error\":\"destination not allowed by egress_allow_hosts\"}");
        return;
    }
    let bn = json::member(root, "body_b64");
    if bn { let s, ok = json::as_string(bn); if ok { let _d = base64::decode(body, s); } }

    var req = client::Request { follow: false, cancel_slot: slot };
    let hn = json::member(root, "headers");
    if hn {
        var cur .= hn.first;
        while cur {
            let name .= cur.first;
            if name {
                let k, _ok0 = json::as_string(name);
                let val .= name.next;
                if val {
                    let v, _ok1 = json::as_string(val);
                    client::header(req, k, v);
                } else { client::header(req, k, ""); }
            }
            cur .= cur.next;
        }
    }
    var res = client::Response {};
    if !client::send(req, method[..], url[..], body[..], res) {
        out.append("{\"error\":");
        json::format_string(out, res.error[..]);
        out.push('}');
        return;
    }
    out.append("{\"status\":");
    format_int(out, res.status);
    out.append(",\"url\":");
    json::format_string(out, res.url[..]);
    out.append(",\"headers\":[");
    let headers = client::final_headers(res);
    var pos: i64 = 0;
    var first = true;
    loop {
        let k, v = client::next_header(headers, pos, res.decoded);
        if k.len == 0 { break; }
        if !first { out.push(','); }
        first = false;
        out.push('[');
        json::format_string(out, k);
        out.push(',');
        json::format_string(out, v);
        out.push(']');
    }
    var rb64: u8[>..] = [];
    base64::encode(rb64, res.body[..]);
    out.append("],\"body_b64\":");
    json::format_string(out, rb64[..]);
    out.push('}');
}

thread_fn transfer_worker() {
    loop {
        let task = qget<Transfer>();
        if task.slot < 0 { http_close(); return; }
        var done = TransferResult { slot: task.slot, .. };
        transfer_one(task.slot, task.bytes[task.split..], task.bytes[..task.split], done.bytes);
        assert(qput(done));
        dd_notify();
    }
}

fn submit_transfer(realm: i64, rules: const u8[:], pay: const u8[:]) -> i64 {
    if transfer_count >= OUTBOUND_LIMIT { return 0; }
    if transfer_threads.len == 0 {
        qlimit<Transfer>(OUTBOUND_LIMIT);
        qlimit<TransferResult>(OUTBOUND_LIMIT);
        for _ in 4 { transfer_threads.push(thread_spawn(transfer_worker)); }
    }
    var slot = 0;
    while transfer_slots[slot].id != 0 { slot += 1; }
    http_cancel_set(slot, 0);
    var task = Transfer { slot: slot, split: rules.len, .. };
    task.bytes.append(rules);
    task.bytes.append(pay);
    if !qput(task) { return 0; }
    transfer_seq += 1;
    transfer_slots[slot] = TransferSlot { realm, transfer_seq };
    transfer_count += 1;
    return transfer_seq;
}

fn cancel_transfer(realm: i64, id: i64) {
    for active, slot in transfer_slots {
        if active.realm == realm && active.id == id {
            http_cancel_set(slot, 1);
            return;
        }
    }
}

fn finish_transfer(slot: i64) -> TransferSlot {
    let active = transfer_slots[slot];
    transfer_slots[slot] = TransferSlot {};
    transfer_count -= 1;
    return active;
}

fn stop_transfers() {
    // All outstanding results fit in the return queue. Drain those first
    // so even a fully occupied submission queue has room for stop messages.
    while transfer_count > 0 {
        let done = qget<TransferResult>();
        let _active = finish_transfer(done.slot);
    }
    for _ in transfer_threads.len {
        var stop = Transfer {};
        assert(qput(stop));
    }
    for tid in transfer_threads { thread_wait(tid); }
}
