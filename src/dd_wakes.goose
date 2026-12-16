// Queue wake callbacks by worker, binding and Memory entity. Different
// connections in the same room must observe the same event order.
import std;
import os;
import dd_common;
import dd_worker;
import dd_sessions;
import dd_isolates;

struct Wake {
    id: i64,
    session: i64,
    off: i64,
    len: i64,
    deadline: i64,
    started: bool = false,
    script: i64 = -1,
    slot: i64 = -1,
}
var wakes: Wake[>..] = [];
var wake_data: u8[>..] = [];
var wake_seq: i64 = 0;
var wake_timeout_ns: i64 = 30000000000;

fn wake_same(a: i64, b: i64) -> bool {
    if a == b { return true; }
    let s = g_rt.ws_sessions[a];
    let t = g_rt.ws_sessions[b];
    return g_rt.ws_buf[s.worker_off..s.worker_off+s.worker_len] == g_rt.ws_buf[t.worker_off..t.worker_off+t.worker_len] &&
        g_rt.ws_buf[s.binding_off..s.binding_off+s.binding_len] == g_rt.ws_buf[t.binding_off..t.binding_off+t.binding_len] &&
        g_rt.ws_buf[s.entity_off..s.entity_off+s.entity_len] == g_rt.ws_buf[t.entity_off..t.entity_off+t.entity_len];
}

fn wake_close(session: i64, code: i64) {
    let s = g_rt.ws_sessions[session];
    if !s.open { return; }
    g_rt.ws_sessions[session].open = false;
    g_rt.ws_out.push(WsOutAction { conn_handle: s.conn_handle, kind: 3, code: code, .. });
}

fn enqueue_wake(session: i64, data: const u8[:], closing: bool) {
    if closing { g_rt.ws_sessions[session].open = false; }
    var count: i64 = 0;
    for job in wakes { if wake_same(job.session, session) { count += 1; } }
    if count >= 64 || wakes.len >= 512 || wake_data.len + data.len > 16777216 {
        wake_close(session, 1013);
        return;
    }
    wake_seq += 1;
    wakes.push(Wake { id: wake_seq, session: session, off: wake_data.len, len: data.len,
        deadline: clock_ns() + wake_timeout_ns, .. });
    wake_data.append(data);
}

fn wake_done(id: i64, error: const u8[:]) {
    for job, i in wakes {
        if job.id != id { continue; }
        if job.slot >= 0 { js_slots[job.slot].pins -= 1; }
        if error.len > 0 {
            let s = g_rt.ws_sessions[job.session];
            record_worker_console(g_rt.ws_buf[s.worker_off..s.worker_off+s.worker_len], "error", error);
            wake_close(job.session, 1011);
        }
        if g_rt.ws_sessions[job.session].conn_handle < 0 { g_rt.ws_reclaim = true; }
        wakes[i].id = 0;
        return;
    }
}

fn wake_compact() {
    var at: i64 = 0;
    var n: i64 = 0;
    for job in wakes {
        if job.id == 0 { continue; }
        if job.off != at { for j in job.len { wake_data[at+j] = wake_data[job.off+j]; } }
        wakes[n] = job;
        wakes[n].off = at;
        at += job.len;
        n += 1;
    }
    wakes.resize(n, Wake { 0, 0, 0, 0, 0, false, -1, -1 });
    wake_data.resize(at, 0);
}

// Run after completed wakes have been removed. Only the remaining jobs
// hold session indices across event loop ticks. Keep registration order for
// sockets.list() and update those indices as the strings move with each record.
fn reclaim_sessions() {
    if !g_rt.ws_reclaim { return; }
    g_rt.ws_reclaim = false;
    var remap: i64[>..] = [];
    remap.resize(g_rt.ws_sessions.len, -1);
    for job in wakes { remap[job.session] = 0; }
    var n: i64 = 0;
    var at: i64 = 0;
    for s, i in g_rt.ws_sessions {
        if s.conn_handle < 0 && remap[i] < 0 { continue; }
        remap[i] = n;
        let size = s.entity_off + s.entity_len - s.id_off;
        let shift = s.id_off - at;
        if shift > 0 {
            for j in size { g_rt.ws_buf[at+j] = g_rt.ws_buf[s.id_off+j]; }
            g_rt.ws_sessions[n] = s;
            g_rt.ws_sessions[n].id_off -= shift;
            g_rt.ws_sessions[n].worker_off -= shift;
            g_rt.ws_sessions[n].binding_off -= shift;
            g_rt.ws_sessions[n].entity_off -= shift;
        }
        at += size;
        n += 1;
    }
    for job, i in wakes { wakes[i].session = remap[job.session]; }
    g_rt.ws_sessions.resize(n, WsSessionRec {});
    g_rt.ws_buf.resize(at, 0);
}

fn pump_wakes() {
    let now = clock_ns();
    for job, i in wakes {
        if job.id == 0 { continue; }
        if job.script >= 0 && job.started { continue; }
        if now >= job.deadline {
            if job.slot >= 0 { js_abort(job.slot, "WebSocket wake deadline exceeded"); }
            else { wake_done(job.id, "WebSocket wake deadline exceeded"); }
            continue;
        }
        if job.started { continue; }
        wakes[i].script = -1;
        var blocked = false;
        for j in i {
            if wakes[j].id > 0 && wake_same(wakes[j].session, job.session) { blocked = true; break; }
        }
        if blocked { continue; }
        let s = g_rt.ws_sessions[job.session];
        let worker = g_rt.ws_buf[s.worker_off..s.worker_off+s.worker_len];
        let binding = g_rt.ws_buf[s.binding_off..s.binding_off+s.binding_len];
        let entity = g_rt.ws_buf[s.entity_off..s.entity_off+s.entity_len];
        let idx = rt_find_worker(worker);
        if idx < 0 { wake_done(job.id, "worker unavailable"); continue; }
        let w = g_rt.workers[idx];
        let event = wake_data[job.off..job.off+job.len];
        if w.scriptw {
            if !g_rt.dev_mode { wakes[i].script = idx; continue; }
            var input: u8[>..] = [];
            script_wake_payload(job, input);
            var output: u8[>..] = [];
            var err: u8[>..] = [];
            let _ok = rt_run_wasm(idx, input[..], output, err);
            wake_done(job.id, err[..]);
            continue;
        }
        if w.is_wasm { wake_done(job.id, "worker has no wake handler"); continue; }
        let slot = js_acquire(idx);
        if !js_room(slot, event.len) { continue; }
        wakes[i].started = true;
        wakes[i].slot = slot;
        js_slots[slot].pins += 1;
        var msg = JsPacket { kind: JS_WAKE, id: job.id, .. };
        js_pack(msg, worker, binding, entity, event);
        js_post(slot, msg);
    }
    wake_compact();
    reclaim_sessions();
}

fn script_wake_payload(job: Wake, input: u8[>..]&) {
    let s = g_rt.ws_sessions[job.session];
    input.push(1);
    put_bytes_u32(input, g_rt.ws_buf[s.binding_off..s.binding_off+s.binding_len]);
    put_bytes_u32(input, g_rt.ws_buf[s.entity_off..s.entity_off+s.entity_len]);
    put_bytes_u32(input, wake_data[job.off..job.off+job.len]);
}
