// The socket loop owns deployment metadata, storage and all descriptors.
// Each warm slot is a Goose thread with its own globals, VM and collector.
// Only values (numbers and owned UTF-8/byte slices) cross the queues.
import std;
import os;
import runtime.notify;
import platform.tcp;
import dd_common;
import dd_worker;
import dd_wakes;
import dd_outbound;
import es_core;
import es_gc;
import es_run;
import es_vm;

const JS_SLOTS: i64 = 8;
const JS_STOP: i64 = 0;
const JS_LOAD: i64 = 1;
const JS_FETCH: i64 = 3;
const JS_TRANSFER: i64 = 4;
const JS_SERVICE: i64 = 5;
const JS_WAKE: i64 = 6;
const JS_SIGNAL: i64 = 7;
const JS_TIMER: i64 = 8;

// Positive op values are host calls. Non-positive values report a turn.
const JS_FAILED: i64 = -1;
const JS_READY: i64 = -2;
const JS_LOAD_FAILED: i64 = -3;
const JS_HEAP_FULL: i64 = -4;

// Commands use kind. Host requests use the bridge operation in op.
// The three end offsets divide the payload into four independent fields.
struct JsPacket {
    slot: i64 = 0,
    op: i64 = 0,
    kind: i64 = 0,
    id: i64 = 0,
    num: i64 = 0,
    first: i64 = 0,
    second: i64 = 0,
    third: i64 = 0,
    data: u8[>..] = [],
}

fn js_pack(msg: JsPacket&, a: const u8[:], b: const u8[:], c: const u8[:], d: const u8[:]) {
    msg.data.append(a); msg.first = msg.data.len;
    msg.data.append(b); msg.second = msg.data.len;
    msg.data.append(c); msg.third = msg.data.len;
    msg.data.append(d);
}

// Goose queues are addressed by type. Host replies have a separate inbox
// so a second HTTP request can never be mistaken for an RPC result.
struct JsCommand0 { value: JsPacket, }
struct JsCommand1 { value: JsPacket, }
struct JsCommand2 { value: JsPacket, }
struct JsCommand3 { value: JsPacket, }
struct JsCommand4 { value: JsPacket, }
struct JsCommand5 { value: JsPacket, }
struct JsCommand6 { value: JsPacket, }
struct JsCommand7 { value: JsPacket, }

fn js_send_command(slot: i64, msg: const JsPacket&) {
    if slot == 0 { assert(qput(JsCommand0 { copy(msg) })); return; }
    if slot == 1 { assert(qput(JsCommand1 { copy(msg) })); return; }
    if slot == 2 { assert(qput(JsCommand2 { copy(msg) })); return; }
    if slot == 3 { assert(qput(JsCommand3 { copy(msg) })); return; }
    if slot == 4 { assert(qput(JsCommand4 { copy(msg) })); return; }
    if slot == 5 { assert(qput(JsCommand5 { copy(msg) })); return; }
    if slot == 6 { assert(qput(JsCommand6 { copy(msg) })); return; }
    if slot == 7 { assert(qput(JsCommand7 { copy(msg) })); return; }
    assert(false);
}

fn js_get_command(slot: i64) -> JsPacket {
    if slot == 0 { let m = qget<JsCommand0>(); return m.value; }
    if slot == 1 { let m = qget<JsCommand1>(); return m.value; }
    if slot == 2 { let m = qget<JsCommand2>(); return m.value; }
    if slot == 3 { let m = qget<JsCommand3>(); return m.value; }
    if slot == 4 { let m = qget<JsCommand4>(); return m.value; }
    if slot == 5 { let m = qget<JsCommand5>(); return m.value; }
    if slot == 6 { let m = qget<JsCommand6>(); return m.value; }
    let m = qget<JsCommand7>();
    return m.value;
}

struct JsAnswer0 { value: JsPacket, }
struct JsAnswer1 { value: JsPacket, }
struct JsAnswer2 { value: JsPacket, }
struct JsAnswer3 { value: JsPacket, }
struct JsAnswer4 { value: JsPacket, }
struct JsAnswer5 { value: JsPacket, }
struct JsAnswer6 { value: JsPacket, }
struct JsAnswer7 { value: JsPacket, }

fn js_send_answer(slot: i64, msg: const JsPacket&) {
    if slot == 0 { assert(qput(JsAnswer0 { copy(msg) })); return; }
    if slot == 1 { assert(qput(JsAnswer1 { copy(msg) })); return; }
    if slot == 2 { assert(qput(JsAnswer2 { copy(msg) })); return; }
    if slot == 3 { assert(qput(JsAnswer3 { copy(msg) })); return; }
    if slot == 4 { assert(qput(JsAnswer4 { copy(msg) })); return; }
    if slot == 5 { assert(qput(JsAnswer5 { copy(msg) })); return; }
    if slot == 6 { assert(qput(JsAnswer6 { copy(msg) })); return; }
    if slot == 7 { assert(qput(JsAnswer7 { copy(msg) })); return; }
    assert(false);
}

fn js_get_answer(slot: i64) -> JsPacket {
    if slot == 0 { let m = qget<JsAnswer0>(); return m.value; }
    if slot == 1 { let m = qget<JsAnswer1>(); return m.value; }
    if slot == 2 { let m = qget<JsAnswer2>(); return m.value; }
    if slot == 3 { let m = qget<JsAnswer3>(); return m.value; }
    if slot == 4 { let m = qget<JsAnswer4>(); return m.value; }
    if slot == 5 { let m = qget<JsAnswer5>(); return m.value; }
    if slot == 6 { let m = qget<JsAnswer6>(); return m.value; }
    let m = qget<JsAnswer7>();
    return m.value;
}

// Thread-private state. The VM never reads the server's runtime globals.
var js_self: i64 = -1;
var js_dev_mode: bool = false;

// Only JS owns the decoded packet text. Native queues keep their own
// UTF-8 bytes, never a VM string id. Interned names stay on the native path.
fn js_packet_text(vm: Es&, bytes: const u8[:]) -> Val {
    let start = vm.units.len;
    utf8_to_units(vm.units, bytes);
    return v_str(js_tail(vm, start));
}

fn js_rpc(es: Es&, op: i64, a: Val, b: Val, c: Val, d: Val) -> Val {
    var msg = JsPacket { op: op, slot: js_self, .. };
    if a.k == VK_NUM { msg.id = a.n as! i64; }
    js_val_to_utf8(es, a, msg.data); msg.first = msg.data.len;
    js_val_to_utf8(es, b, msg.data); msg.second = msg.data.len;
    js_val_to_utf8(es, c, msg.data); msg.third = msg.data.len;
    js_val_to_utf8(es, d, msg.data);
    assert(qput(msg));
    return js_host_result(es, op);
}

// Production streams already wait for the next pull after each write.
// The packet is owned by the queue and precedes the turn completion.
// Development streams push without waiting for pulls and still need replies.
fn js_needs_answer(op: i64, dev: bool) -> bool {
    return dev || (op != 21 && op != 22);
}

fn js_host_result(es: Es&, op: i64) -> Val {
    dd_notify();
    if !js_needs_answer(op, js_dev_mode) { return v_undef(); }
    let result = js_get_answer(js_self);
    if result.kind == VK_STR { return js_packet_text(es, result.data[..]); }
    if result.kind == VK_BOOL { return v_bool(result.id != 0); }
    if result.kind == VK_NUM { return v_int(result.id); }
    if result.kind == VK_NULL { return v_null(); }
    return v_undef();
}

fn js_call(vm: Es&, dev: bool, msg: const JsPacket&) -> bool {
    let a = msg.data[..msg.first];
    let b = msg.data[msg.first..msg.second];
    let c = msg.data[msg.second..msg.third];
    let d = msg.data[msg.third..];
    if msg.kind == JS_TIMER { run_event_loop(vm, 0); return true; }
    var name: const u8[:] = "__dd_load_worker";
    if msg.kind == JS_FETCH { name = "__dd_start_stream_fetch"; }
    if msg.kind == JS_WAKE { name = "__dd_invoke_wake"; }
    if msg.kind == JS_SERVICE { name = "__dd_dispatch_service"; }
    if msg.kind == JS_TRANSFER { name = "__dd_transfer"; }

    let cb, found = realm_hook(vm, 1, if msg.kind == JS_SIGNAL { a } else { name });
    if !found { return false; }
    let base = vm.sp;
    push(vm, cb);
    push(vm, v_undef());
    if msg.kind != JS_LOAD { push(vm, v_int(msg.id)); }
    if msg.kind == JS_SIGNAL {
        if b.len > 0 { push(vm, js_packet_text(vm, b)); }
    } else {
        push(vm, if msg.kind == JS_SERVICE || msg.kind == JS_TRANSFER { js_packet_text(vm, a) } else { v_str(str_new(vm, a)) });
        if msg.kind == JS_SERVICE { push(vm, v_int(msg.num)); }
        else if msg.kind != JS_TRANSFER {
            push(vm, if msg.kind == JS_LOAD { v_str(str_new(vm, b)) } else { js_packet_text(vm, b) });
            if msg.kind == JS_FETCH {
                push(vm, v_bool(msg.num != 0));
                push(vm, v_bool(dev));
            } else {
                push(vm, if msg.kind == JS_LOAD { v_str(str_new(vm, c)) } else { js_packet_text(vm, c) });
                push(vm, if msg.kind == JS_LOAD { v_str(str_new(vm, d)) } else { js_packet_text(vm, d) });
            }
        }
    }
    let argc = vm.sp - base - 2;
    let _v, ok = call_at(vm, base + 2, argc);
    vm.sp = base;
    run_microtasks(vm);
    return ok;
}

thread_fn js_thread(slot: i64, dev: bool, limit: i64, depth: i64) {
    js_self = slot;
    js_dev_mode = dev;
    var vm = Es {};
    let ready = js_init_heap(vm);
    vm.heap_limit = limit;
    if depth > 0 { vm.max_call_stack_depth = depth; }
    var gc_ns: i64 = 0;
    var loading = false;
    loop {
        let msg = js_get_command(slot);
        if msg.kind == JS_STOP { return; }
        begin_turn(vm, 1);
        if msg.kind == JS_LOAD { loading = true; }
        let ok = ready && js_call(vm, dev, msg);
        var event = JsPacket { slot: slot, kind: msg.kind, id: msg.id, num: msg.data.len, .. };
        if !ok || vm.fuel == 0 || vm.heap_exceeded {
            event.op = JS_FAILED;
            if vm.fuel == 0 && !vm.heap_exceeded {
                let sid = if msg.kind == JS_FETCH || msg.kind == JS_SIGNAL { msg.id } else { 0 };
                check_turn(vm, 1, sid);
            }
            event.data.append(if vm.heap_exceeded { "worker heap budget exhausted" } else { "worker execution budget exhausted" });
        }
        if loading {
            let v, found = realm_hook(vm, 1, "__dd_last_done");
            if event.op < 0 || (found && truthy(vm, v)) {
                if event.op == 0 {
                    rt_read_es_global_str(vm, 1, "__dd_last_error", event.data);
                    if event.data.len > 0 { event.op = JS_FAILED; }
                }
                event.op = if event.op < 0 { JS_LOAD_FAILED } else { JS_READY };
                loading = false;
                // Release temporary compiler and bytecode image buffers.
                let _trimmed = trim_memory();
            }
        }
        let before = clock_ns();
        let collections = vm.collections;
        if js_heap_bytes(vm) > limit { let _gc = gc_collect(vm); }
        else { gc_idle(vm); }
        if vm.collections > collections { gc_ns += clock_ns() - before; }
        event.first = js_heap_bytes(vm);
        if vm.heap_exceeded || event.first > limit {
            event.op = JS_HEAP_FULL;
            event.data.clear();
            event.data.append("worker heap budget exhausted");
        }
        event.second = gc_ns;
        event.third = next_timer_due(vm);
        assert(qput(event));
        dd_notify();
    }
}

// Event-loop state. A deployment ID outlives its slot, so a delayed result
// can never be delivered to an unrelated VM after eviction.
struct JsSlot {
    thread: i64 = -1,
    realm: i64 = -1,
    last: i64 = 0,
    pins: i64 = 0,
    queued: i64 = 0,
    bytes: i64 = 0,
    due: i64 = -1,
    heap: i64 = 0,
    gc_ns: i64 = 0,
    retiring: bool = false,
    aborted: bool = false,
    loading_until: i64 = 0,
    instance: i64 = 0,
    transfers: i64 = 0,
    name_off: i64 = 0,
    name_len: i64 = 0,
    rules_off: i64 = 0,
    rules_len: i64 = 0,
}
struct JsService {
    from: i64,
    to: i64,
    id: i64,
    deadline: i64,
}
var js_slots: JsSlot[>..] = [];
var js_services: JsService[>..] = [];
struct JsStream { id: i64, slot: i64, upgrade: i64 }
var js_live: JsStream[>..] = [];
var js_evictions: i64 = 0;
var js_serial: i64 = 0;
var js_stack_depth: i64 = 0;
var js_limit: i64 = 134217728;
var js_instance: i64 = 0;
var js_validating: i64 = -1;
var js_load_error: u8[>..] = [];
var js_stopping: bool = false;

fn js_pool_init() {
    var count = JS_SLOTS;
    var val: u8[>..] = [];
    if env("DD_JS_ISOLATES", val) {
        let n, ok = parse_i64_decimal(val[..]);
        if ok && n > 0 && n <= JS_SLOTS { count = n; }
    }
    val.clear();
    if env("DD_JS_HEAP_MB", val) {
        let n, ok = parse_i64_decimal(val[..]);
        if ok && n >= 8 && n <= 2048 { js_limit = n * 1048576; }
    }
    val.clear();
    if env("DD_WS_WAKE_TIMEOUT_MS", val) {
        let n, ok = parse_i64_decimal(val[..]);
        if ok && n > 0 && n <= 86400000 { wake_timeout_ns = n * 1000000; }
    }
    js_slots.resize(count, JsSlot {});
}

fn js_find(realm: i64) -> i64 {
    if realm <= 0 { return -1; }
    for lane, i in js_slots { if lane.realm == realm { return i; } }
    return -1;
}

fn js_post(slot: i64, msg: const JsPacket&) {
    js_slots[slot].queued += 1;
    js_slots[slot].bytes += msg.data.len;
    js_slots[slot].last = clock_ns();
    js_send_command(slot, msg);
}

fn js_room(slot: i64, bytes: i64) -> bool {
    return slot >= 0 && !js_stopping && !js_slots[slot].retiring && js_slots[slot].queued < 256 &&
        js_slots[slot].bytes + bytes <= 100663296 && js_slots[slot].pins < 256;
}

fn js_evict(slot: i64) {
    let lane = js_slots[slot];
    assert(lane.pins == 0 && lane.queued == 0);
    var stop = JsPacket {};
    js_send_command(slot, stop);
    thread_wait(lane.thread);
    js_slots[slot] = JsSlot {};
}

fn js_trim() {
    for lane, i in js_slots {
        if lane.realm > 0 && lane.pins == 0 && lane.queued == 0 &&
            (lane.retiring || lane.heap > js_limit) { js_evict(i); }
    }
}

fn js_reserve(w: WorkerEntry) -> i64 {
    var slot: i64 = -1;
    for lane, i in js_slots {
        if lane.realm < 0 { slot = i; break; }
        if lane.pins == 0 && lane.queued == 0 &&
            (slot < 0 || lane.last < js_slots[slot].last) { slot = i; }
    }
    if slot < 0 { return -1; }
    if js_slots[slot].realm > 0 { js_evict(slot); js_evictions += 1; }
    js_instance += 1;
    js_slots[slot] = JsSlot { thread: thread_spawn(js_thread, slot, g_rt.dev_mode, js_limit, js_stack_depth),
        realm: w.realm, loading_until: clock_ns() + 30000000000, instance: js_instance,
        name_off: w.name_off, name_len: w.name_len, rules_off: w.rules_off, rules_len: w.rules_len, .. };
    return slot;
}

fn js_load_packet(w: WorkerEntry) -> JsPacket {
    var msg = JsPacket { kind: JS_LOAD, .. };
    js_pack(msg, g_rt.str_buf[w.name_off..w.name_off+w.name_len], g_rt.str_buf[w.code_off..w.code_off+w.code_len],
        g_rt.str_buf[w.cfg_off..w.cfg_off+w.cfg_len], g_rt.str_buf[w.modules_off..w.modules_off+w.modules_len]);
    return msg;
}

fn js_begin_load(w: WorkerEntry) -> i64 {
    let slot = js_reserve(w);
    if slot < 0 { return -1; }
    let msg = js_load_packet(w);
    js_post(slot, msg);
    return slot;
}

// Only the control plane waits for module validation. Cold requests
// await the initializer inside their VM and leave the socket loop free.
fn js_load(w: WorkerEntry, err: u8[>..]&) -> i64 {
    let slot = js_begin_load(w);
    if slot < 0 { err.append("all worker isolates busy"); return -1; }
    js_validating = slot;
    js_load_error.clear();
    js_slots[slot].pins += 1;
    var poll = tcp::PollSet {};
    while js_slots[slot].loading_until > 0 {
        js_pump();
        if js_slots[slot].loading_until == 0 { break; }
        tcp::reset(poll);
        tcp::watch(poll, tcp::completion_fd(), false);
        let _n = tcp::wait(poll, js_timer_wait(5));
        let _fd = tcp::completion_fd();
    }
    js_validating = -1;
    js_slots[slot].pins -= 1;
    if js_slots[slot].aborted {
        err.append(js_load_error[..]);
        return -1;
    }
    return slot;
}

fn js_acquire(idx: i64) -> i64 {
    let w = g_rt.workers[idx];
    let slot = js_find(w.realm);
    if slot >= 0 { return if js_slots[slot].retiring { -1 } else { slot }; }
    if js_stopping { return -1; }
    let fresh = js_begin_load(w);
    if fresh >= 0 { g_rt.workers[idx].spawn_count += 1; }
    return fresh;
}

fn js_deliver(slot: i64, id: i64, data: const u8[:]) {
    if js_slots[slot].aborted { js_slots[slot].pins -= 1; return; }
    var reply = JsPacket { kind: JS_TRANSFER, id: id, .. };
    js_pack(reply, data, "", "", "");
    js_post(slot, reply);
    js_slots[slot].pins -= 1;
}

fn js_service_start(slot: i64, target: const u8[:], payload: const u8[:], depth: const u8[:]) -> i64 {
    let idx = rt_find_worker(target);
    if idx < 0 { return 0; }
    if g_rt.workers[idx].is_wasm { return -1; }
    let n, ok = parse_i64_decimal(depth);
    if !ok || n > 16 || js_services.len >= 128 { return 0; }
    let dest = js_acquire(idx);
    if !js_room(dest, payload.len) { return 0; }
    transfer_seq += 1;
    let id = transfer_seq;
    js_services.push(JsService { slot, dest, id, clock_ns() + 30000000000 });
    js_slots[slot].pins += 1;
    js_slots[dest].pins += 1;
    var msg = JsPacket { kind: JS_SERVICE, id: id, num: n, .. };
    js_pack(msg, payload, "", "", "");
    js_post(dest, msg);
    return id;
}

fn js_service_done(slot: i64, id: i64, data: const u8[:]) {
    for job, i in js_services {
        if job.to != slot || job.id != id { continue; }
        js_deliver(job.from, id, data);
        js_slots[slot].pins -= 1;
        let last = js_services.pop();
        if i < js_services.len { js_services[i] = last; }
        return;
    }
}

// An expired callback can still own promises. Discard its heap and
// reject late host calls before allowing the room to run another event.
// Already committed writes stand. Never replay a failed invocation.
fn js_abort(slot: i64, reason: const u8[:]) {
    if js_slots[slot].aborted { return; }
    if slot == js_validating { js_load_error.append(reason); }
    js_slots[slot].loading_until = 0;
    js_slots[slot].aborted = true;
    // Transfers complete independently. Invalidate this instance's ID
    // so they cannot reach a fresh heap of the same deployment.
    js_slots[slot].pins -= js_slots[slot].transfers;
    js_slots[slot].transfers = 0;
    js_slots[slot].instance = -1;
    js_slots[slot].retiring = true;
    var n = js_live.len;
    while n > 0 {
        n -= 1;
        let item = js_live[n];
        if item.slot == slot { stream_failure(item.id, reason); stream_finished(item.id); }
    }
    for job in wakes {
        if job.slot == slot && job.id > 0 { wake_done(job.id, reason); }
    }
    n = js_services.len;
    while n > 0 {
        n -= 1;
        let svc = js_services[n];
        if svc.to == slot || svc.from == slot {
            js_service_done(svc.to, svc.id, "{\"error\":\"worker isolate stopped\"}");
        }
    }
}

// Isolate deadlines use the same monotonic millisecond clock as js_pump.
// A queued turn will notify us with a new deadline when it finishes.
fn js_timer_wait(maximum: i64) -> i64 {
    if js_stopping || maximum == 0 { return maximum; }
    var next: i64 = -1;
    for lane in js_slots {
        if lane.due >= 0 && lane.queued == 0 && !lane.aborted && (next < 0 || lane.due < next) {
            next = lane.due;
        }
    }
    if next < 0 { return maximum; }
    return min(maximum, max(0, next - clock_ns() / 1000000));
}

fn js_pending() -> bool {
    if js_services.len > 0 || wakes.len > 0 || transfer_count > 0 { return true; }
    for lane in js_slots {
        if lane.queued > 0 || lane.retiring || lane.due >= 0 || lane.heap > js_limit { return true; }
    }
    return false;
}

fn js_pump() {
    // Limit host work in a turn so a busy worker cannot starve the poller.
    for _ in 128 {
        let msg, ready = qpoll<JsPacket>();
        if !ready { break; }
        let slot = msg.slot;
        if msg.op > 0 {
            var answer = JsPacket {};
            if !js_slots[slot].aborted { js_bridge(msg, answer); }
            if js_needs_answer(msg.op, g_rt.dev_mode) { js_send_answer(slot, answer); }
            continue;
        }
        js_slots[slot].queued -= 1;
        js_slots[slot].bytes -= msg.num;
        js_slots[slot].heap = msg.first;
        js_slots[slot].gc_ns = msg.second;
        js_slots[slot].due = msg.third;
        if msg.op == JS_HEAP_FULL || msg.op == JS_LOAD_FAILED {
            js_abort(slot, msg.data[..]);
        } else if msg.op == JS_READY {
            js_slots[slot].loading_until = 0;
        } else if msg.op == JS_FAILED {
            if msg.kind == JS_WAKE { wake_done(msg.id, msg.data[..]); }
            if msg.kind == JS_SERVICE { js_service_done(slot, msg.id, "{\"error\":\"worker execution budget exhausted\"}"); }
            if msg.kind == JS_FETCH && g_rt.streams.contains(msg.id) {
                stream_failure(msg.id, msg.data[..]);
                stream_finished(msg.id);
            }
        }
    }
    while transfer_count > 0 {
        let result, ok = qpoll<TransferResult>();
        if !ok { break; }
        let active = finish_transfer(result.slot);
        for lane, slot in js_slots {
            if lane.instance == active.realm {
                js_slots[slot].transfers -= 1;
                js_deliver(slot, active.id, result.bytes[..]);
                break;
            }
        }
    }
    let now = clock_ns();
    var i = js_services.len;
    while i > 0 {
        i -= 1;
        let job = js_services[i];
        if job.deadline <= now { js_service_done(job.to, job.id, "{\"error\":\"service timeout\"}"); }
    }
    for lane, slot in js_slots {
        if lane.loading_until > 0 && now >= lane.loading_until {
            js_abort(slot, "worker module failed to initialize");
            continue;
        }
        if !js_stopping && !lane.aborted && lane.due >= 0 && lane.due <= now / 1000000 && lane.queued == 0 {
            var tick = JsPacket { kind: JS_TIMER, .. };
            js_post(slot, tick);
        }
    }
    js_trim();
}

fn js_shutdown() {
    js_stopping = true;
    loop {
        js_pump();
        var pending = false;
        for lane in js_slots { if lane.queued > 0 { pending = true; } }
        if !pending { break; }
        sleep_ms(1);
    }
    for lane, i in js_slots {
        if lane.thread < 0 { continue; }
        var stop = JsPacket {};
        js_send_command(i, stop);
        thread_wait(lane.thread);
    }
}
