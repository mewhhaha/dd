// Native lanes on one executor share an inbox. A suspended guest retains
// its continuation in the native handle and gives the executor back until
// the server posts its reply. The interpreter and sync calls use private inboxes.
import std;
import scriptw.storage;
import binary;
import scriptw.pause;
import guest.abi;
import dd_crypto;
import dd_common;
import os;
import runtime.notify;
import runtime.executor;
import wtime.types.error;
import wtime.types.features;
import wtime.types.types;
import wtime.decode.module;
import wtime.runtime.engine;
import wtime.runtime.store;
import wtime.runtime.exec;

// Scriptw emits both the JS runtime and application. Bound their combined
// code separately from direct Wasm uploads, preserving the per-fetch fuel,
// memory and stack limits.
fn scriptw_config() -> wtype::Config {
    var cfg = wtype::config_untrusted_worker();
    cfg.features.stack_switching = true;
    cfg.limits.max_instructions = 4000000;
    cfg.limits.max_type_work = 4000000;
    cfg.limits.max_total_locals = 131072;
    return cfg;
}

const SCRIPTW_COLD: i64 = -5;
const SCRIPTW_EVICT: i64 = -2;
const SCRIPTW_DROP: i64 = -3;
const SCRIPTW_STREAM_START: i64 = 6;
const SCRIPTW_STREAM_CHUNK: i64 = 7;
// Internal queue message, outside the guest operation range.
const SCRIPTW_RELEASE_READ: i64 = 8;
// Native cores multiplex suspended instances. CPU permits stay independent
// of the number of outstanding durable operations.
const SYNC_LANE: i64 = 128;
const CORE_LANES: i64 = 16;

struct ScriptTask {
    lane: i64 = 0,
    key: i64 = 0,
    status: i64 = 0,
    code_len: i64 = 0,
    native: i64 = 0,
    token: StorageToken = StorageToken {},
    warm: bool = false,
    // Save the lane's previous instance instead of closing it.
    pause: bool = false,
    deadline: i64 = 0,
    data: u8[>..] = [],
}

struct ScriptResult {
    lane: i64,
    op: i64,
    first: i64,
    second: i64,
    local_reads: i64,
    local_points: i64,
    // How long the lane has run since its last message arrived.
    busy_ns: i64,
    transfer: StorageToken,
    data: u8[>..],
}

struct SyncResult { message: ScriptResult }

// Goose queues are typed. A lane never consumes another lane's reply.
struct Inbox0 { task: ScriptTask }
struct Inbox1 { task: ScriptTask }
struct Inbox2 { task: ScriptTask }
struct Inbox3 { task: ScriptTask }
struct Inbox4 { task: ScriptTask }
struct Inbox5 { task: ScriptTask }
struct Inbox6 { task: ScriptTask }
struct Inbox7 { task: ScriptTask }
struct Inbox8 { task: ScriptTask }

fn script_send(lane: i64, msg: const ScriptTask&) {
    if lane == 0 { assert(qput(Inbox0 { copy(msg) })); return; }
    if lane == 1 { assert(qput(Inbox1 { copy(msg) })); return; }
    if lane == 2 { assert(qput(Inbox2 { copy(msg) })); return; }
    if lane == 3 { assert(qput(Inbox3 { copy(msg) })); return; }
    if lane == 4 { assert(qput(Inbox4 { copy(msg) })); return; }
    if lane == 5 { assert(qput(Inbox5 { copy(msg) })); return; }
    if lane == 6 { assert(qput(Inbox6 { copy(msg) })); return; }
    if lane == 7 { assert(qput(Inbox7 { copy(msg) })); return; }
    if lane == SYNC_LANE { assert(qput(Inbox8 { copy(msg) })); return; }
    assert(false);
}

fn script_receive(lane: i64) -> ScriptTask {
    if lane == 0 { let m = qget<Inbox0>(); return m.task; }
    if lane == 1 { let m = qget<Inbox1>(); return m.task; }
    if lane == 2 { let m = qget<Inbox2>(); return m.task; }
    if lane == 3 { let m = qget<Inbox3>(); return m.task; }
    if lane == 4 { let m = qget<Inbox4>(); return m.task; }
    if lane == 5 { let m = qget<Inbox5>(); return m.task; }
    if lane == 6 { let m = qget<Inbox6>(); return m.task; }
    if lane == 7 { let m = qget<Inbox7>(); return m.task; }
    let m = qget<Inbox8>();
    return m.task;
}

struct CoreInbox0 { task: ScriptTask }
struct CoreInbox1 { task: ScriptTask }
struct CoreInbox2 { task: ScriptTask }
struct CoreInbox3 { task: ScriptTask }
struct CoreInbox4 { task: ScriptTask }
struct CoreInbox5 { task: ScriptTask }
struct CoreInbox6 { task: ScriptTask }
struct CoreInbox7 { task: ScriptTask }

fn try_core_send(lane: i64, msg: const ScriptTask&) -> bool {
    if lane == 0 { return qput(CoreInbox0 { copy(msg) }); }
    if lane == 1 { return qput(CoreInbox1 { copy(msg) }); }
    if lane == 2 { return qput(CoreInbox2 { copy(msg) }); }
    if lane == 3 { return qput(CoreInbox3 { copy(msg) }); }
    if lane == 4 { return qput(CoreInbox4 { copy(msg) }); }
    if lane == 5 { return qput(CoreInbox5 { copy(msg) }); }
    if lane == 6 { return qput(CoreInbox6 { copy(msg) }); }
    if lane == 7 { return qput(CoreInbox7 { copy(msg) }); }
    return false;
}

fn core_send(lane: i64, msg: const ScriptTask&) {
    assert(try_core_send(lane,msg));
}

fn core_receive(lane: i64) -> ScriptTask {
    if lane == 0 { let m = qget<CoreInbox0>(); return m.task; }
    if lane == 1 { let m = qget<CoreInbox1>(); return m.task; }
    if lane == 2 { let m = qget<CoreInbox2>(); return m.task; }
    if lane == 3 { let m = qget<CoreInbox3>(); return m.task; }
    if lane == 4 { let m = qget<CoreInbox4>(); return m.task; }
    if lane == 5 { let m = qget<CoreInbox5>(); return m.task; }
    if lane == 6 { let m = qget<CoreInbox6>(); return m.task; }
    let m = qget<CoreInbox7>();
    return m.task;
}

// Written and read only by the thread that runs the lane.
var script_began: i64[SYNC_LANE+1] = [0; SYNC_LANE+1];

fn script_publish(lane: i64, op: i64, local_reads: i64, local_points: i64, transfer: StorageToken, a: const u8[:], b: const u8[:], c: const u8[:]) {
    var msg = ScriptResult { lane, op, a.len, b.len, local_reads, local_points, clock_ns()-script_began[lane], transfer, [] };
    msg.data.append(a);
    msg.data.append(b);
    msg.data.append(c);
    if lane == SYNC_LANE {
        assert(qput(SyncResult { copy(msg) }));
    } else {
        assert(qput(msg));
        dd_notify();
    }
}

extern fn dd_guest_enabled() -> bool = "dd_guest_enabled";
extern fn dd_guest_interrupt(lane: i64, expired: i64) = "dd_guest_interrupt";
extern fn dd_guest_reset(h: i64, lane: i64, fuel: u64, pages: u64) -> i64 = "dd_guest_reset";
extern fn dd_guest_close(handle: i64) = "dd_guest_close";
extern fn dd_guest_open(peer: i64, tag: u64, wasm: const u8[:], core: i64, image: i64) -> i64 = "dd_guest_open";
extern fn dd_guest_parked(handle: i64) -> bool = "dd_guest_parked";
extern fn dd_guest_clear(handle: i64) = "dd_guest_clear";
// Load the embedded wtime library in the background while the server starts.
extern fn dd_guest_preload() = "dd_guest_preload";
extern fn dd_park_capacity() -> i64 = "dd_park_capacity";
extern fn dd_guest_read(h: i64, op: i64, pos: u64, dst: u8[:]) -> i64 = "dd_guest_bytes";
extern fn dd_guest_write(h: i64, op: i64, pos: u64, src: const u8[:]) -> i64 = "dd_guest_bytes";
extern fn dd_guest_step(h: i64, op: i64, a: u64, b: u64, words: u64[:]) -> i64 = "dd_guest_step";

root struct ScriptIO {
    budget: u64 = 0,
    fuel: u64 = 0,
    uses: i64 = 0,
    warm: bool = false,
    multiplex: bool = false,
    waiting: bool = false,
    pending_op: i64 = 0,
    pending_binding: i64 = 0,
    pending_end: i64 = 0,
    pending: u8[>..] = [],
    native: i64 = 0,
    kv: KvRows = KvRows {},
    point: StorageRow = StorageRow {},
    pinned: bool = false,
    scheduled_read: bool = false,
    local_reads: i64 = 0,
    local_points: i64 = 0,
    reply: u8[>..] = [],
    logs: u8[>..] = [],
    errors: u8[>..] = [],
    clock: bool = false,
    origin_ns: i64 = 0,
    started_ns: i64 = 0,
    fresh: bool = false,
    repeatable: bool = false,
    deadline: i64 = 0,
}

fn script_read(s: wrt::Store&, io: const ScriptIO&, pos: u64, len: u64, dst: u8[>..]&) -> wtype::Error {
    if io.native == 0 { return wrt::mem_read_slice(s,0,pos,len,dst); }
    let start = dst.len;
    if len <= 67108864 {
        dst.resize(start+(len as i64),0);
        if dd_guest_read(io.native,guest::READ,pos,dst[start..]) == 0 { return wtype::err_ok(); }
        dst.resize(start,0);
    }
    return wtype::err_trap(wtype::TrapCode.MemoryOutOfBounds,"out of bounds");
}

fn script_write(s: wrt::Store&, io: const ScriptIO&, pos: u64, src: const u8[:]) -> wtype::Error {
    if io.native == 0 { return wrt::mem_write_slice(s,0,pos,src); }
    if dd_guest_write(io.native,guest::WRITE,pos,src) == 0 { return wtype::err_ok(); }
    return wtype::err_trap(wtype::TrapCode.MemoryOutOfBounds,"out of bounds");
}

fn script_host(s: wrt::Store&, io: ScriptIO&, kind: u32, id: u32) -> wtype::Error {
    if kind == wrt::HOST_INTERRUPT {
        if executor::expired(io.deadline) {
            return wtype::err_new(wtype::ErrorKind.ResourceLimit, "Scriptw deadline exceeded");
        }
        return wtype::err_ok();
    }
    let dst = wtype::val_as_u32(s.stack.pop());
    if id == 1 {
        let n = wtype::val_as_u32(s.stack.pop());
        let vec = wtype::val_as_u32(s.stack.pop());
        let fd = wtype::val_as_u32(s.stack.pop());
        var count: u32 = 0;
        if n > 1024 { return wtype::err_new(wtype::ErrorKind.Host, "too many log buffers"); }
        for i in (n as i64) {
            let at = (vec as u64) + (i as u64)*8;
            var pair: u8[>..] = [];
            let read = script_read(s,io,at,8,pair);
            if !wtype::err_is_ok(read) { return read; }
            let ptr = binary::u32le(pair,0);
            let len = binary::u32le(pair,4);
            if len > 1048576 || io.logs.len + io.errors.len + len > 1048576 {
                return wtype::err_new(wtype::ErrorKind.Host, "Scriptw log limit");
            }
            let e = if fd == 1 { script_read(s, io, ptr, len, io.logs) }
                else { script_read(s, io, ptr, len, io.errors) };
            if !wtype::err_is_ok(e) { return e; }
            count += len;
        }
        var bytes: u8[>..] = [];
        binary::write_u32le(bytes,count);
        let e = script_write(s,io,dst,bytes);
        if !wtype::err_is_ok(e) { return e; }
    } else if id == 2 {
        return wtype::err_new(wtype::ErrorKind.Host, "Scriptw exited");
    } else if id == 3 {
        let _precision = s.stack.pop();
        let kind = wtype::val_as_u32(s.stack.pop());
        io.clock = true;
        let ns = if kind == 0 { time_ns() } else if kind == 2 { io.origin_ns } else { clock_ns() };
        var bytes: u8[>..] = [];
        binary::write_u64le(bytes,ns as! u64);
        let e = script_write(s,io,dst,bytes);
        if !wtype::err_is_ok(e) { return e; }
    } else if id == 4 {
        let ptr = wtype::val_as_u32(s.stack.pop());
        if dst != io.reply.len { return wtype::err_new(wtype::ErrorKind.Host, "invalid Scriptw reply length"); }
        let e = script_write(s,io,ptr,io.reply[..]);
        io.reply.clear();
        return e;
    } else { return wtype::err_new(wtype::ErrorKind.Host, "unknown Scriptw import"); }
    s.stack.push(wtype::val_i32(0));
    return wtype::err_ok();
}

fn script_link(eng: wrt::Engine&, s: wrt::Store&) -> wtype::Error {
    let wasi = "wasi_snapshot_preview1";
    let i = wtype::vt_i32();
    let none: wtype::ValType[>..] = [];
    let one: wtype::ValType[>..] = [i];
    let two: wtype::ValType[>..] = [i,i];
    let clock: wtype::ValType[>..] = [i,wtype::vt_i64(),i];
    let write: wtype::ValType[>..] = [i,i,i,i];
    let e = wrt::store_add_host_func(eng,s,wasi,"fd_write",wrt::HOST_GOOSE,1,write,one);
    if !wtype::err_is_ok(e) { return e; }
    let ex = wrt::store_add_host_func(eng,s,wasi,"proc_exit",wrt::HOST_GOOSE,2,one,none);
    if !wtype::err_is_ok(ex) { return ex; }
    let ec = wrt::store_add_host_func(eng,s,wasi,"clock_time_get",wrt::HOST_GOOSE,3,clock,one);
    if !wtype::err_is_ok(ec) { return ec; }
    return wrt::store_add_host_func(eng,s,"dd","bridge_read",wrt::HOST_GOOSE,4,two,none);
}

// A native yield returns through the same host handlers and lane inbox as
// the interpreter. No library call stays active while SQLite owns the job.
fn script_native_call(s: wrt::Store&, io: ScriptIO&, op: i64, a: u64, b: u64) -> wrt::RunOutcome {
    var words: u64[8] = [0;8];
    words[0] = s.fuel_remaining;
    var event = dd_guest_step(io.native,op,a,b,words);
    while event > 0 && event < guest::BRIDGE {
        let n = if event == 1 { 4 } else if event == 2 { 1 } else if event == 3 { 3 } else { 2 };
        for i in n { s.stack.push(wtype::val_u64(words[1+i])); }
        let e = script_host(s,io,wrt::HOST_GOOSE,event as u32);
        s.stack.clear();
        if !wtype::err_is_ok(e) { return wrt::stack_result(e); }
        event = dd_guest_step(io.native,guest::RESUME,0,0,words);
    }
    if event == guest::FUEL { return wrt::host_error("Scriptw out of fuel"); }
    if event < 0 { return wrt::host_error("Scriptw native execution trapped"); }
    s.fuel_remaining = words[0];
    s.last_results.clear();
    if event == guest::BRIDGE {
        for i in 7 { s.last_results.push(wtype::val_u32(words[i+1] as! u32)); }
        return wrt::RunOutcome { kind: wrt::OutcomeKind.Suspended, results_len: 7, .. };
    }
    s.last_results.push(wtype::val_u64(words[1]));
    return wrt::RunOutcome { results_len: 1, .. };
}

fn script_call(eng: wrt::Engine&, s: wrt::Store&, io: ScriptIO&, name: const u8[:], args: const wtype::Value[:]) -> wrt::RunOutcome {
    if io.native != 0 {
        let op = if name == "dd_fetch" { guest::FETCH } else if name == "dd_init" { guest::INIT }
            else if name == "dd_alloc" { guest::ALLOC } else if name == "dd_result" { guest::RESULT } else { guest::STATE };
        return script_native_call(s,io,op,if args.len > 0 { args[0].lo } else { 0 },if args.len > 1 { args[1].lo } else { 0 });
    }
    let ex, found = wrt::store_instance_export(s, 0, name);
    if !found { return wrt::host_error("missing Scriptw function"); }
    // dd_init, allocation and fetch share one allowance.
    s.limits.fuel = s.fuel_remaining;
    return wrt::invoke_func_with_host(eng,s,ex.addr,args) { k,id => script_host(s,io,k,id) };
}

fn script_resume(eng: wrt::Engine&, s: wrt::Store&, io: ScriptIO&, lane: i64, r: wrt::RunOutcome) -> wrt::RunOutcome {
    if io.native == 0 {
        let tag, found = wrt::store_instance_export(s, 0, "dd_bridge");
        if !found || r.tag.addr != tag.addr || r.results_len != 7 { return wrt::host_error("unexpected Scriptw suspension"); }
    }
    let pos = r.results_start;
    let op = wtype::val_as_u32(s.last_results[pos]);
    if op == SCRIPTW_RELEASE_READ || op > 18 { return wrt::host_error("invalid Scriptw operation"); }
    io.reply.clear();
    var status: i64 = 0;
    if op == 5 {
        // Randomness is local to this lane and prevents response reuse.
        io.clock = true;
        if !try_uuid_v4(io.reply) { return wrt::host_error("random bytes unavailable"); }
        status = io.reply.len;
    } else {
        var buf: u8[>..] = [];
        var ends: i64[3] = [0; 3];
        if op == 0 {
            put_u32_le(buf, wtype::val_as_u32(s.last_results[pos+1]));
            ends[0] = buf.len;
            ends[1] = buf.len;
        } else {
            for i in 3 {
                let ptr = wtype::val_as_u32(s.last_results[pos+1+i*2]);
                let len = wtype::val_as_u32(s.last_results[pos+2+i*2]);
                let e = script_read(s,io,ptr,len,buf);
                if !wtype::err_is_ok(e) { return wrt::stack_result(e); }
                ends[i] = buf.len;
            }
        }
        if executor::expired(io.deadline) { return wrt::host_error("Scriptw deadline exceeded"); }
        let memory = op == 4 && buf.len > ends[1];
        let first = memory && buf[ends[1]] == 'p';
        var transfer = StorageToken {};
        var local = false;
        var missing = false;
        if io.scheduled_read && memory && buf[ends[1]..] == "a" {
            // Ordered before the next request or final response on this lane.
            // There is no database work or result to wait for on release.
            io.scheduled_read = false;
            script_publish(lane,SCRIPTW_RELEASE_READ,0,0,transfer,"","","");
            local = true;
        } else if io.pinned {
            // The guest cannot supply a revision. Only a follow-up for this
            // exact entity may transfer the pin to the scheduler.
            if !memory || ends[0] != io.point.binding_len || ends[1] != io.point.key_end ||
                buf[..ends[1]] != io.point.bytes[..ends[1]] {
                return wrt::host_error("unexpected operation during Memory read");
            }
            let kind = buf[ends[1]];
            if kind == 'a' {
                release_point(io.point.token.observer);
                local = true;
            } else if kind == 'g' || kind == 'l' {
                transfer = io.point.token;
            } else { return wrt::host_error("unexpected Memory read command"); }
            io.pinned = false;
        } else if op == 1 && read_local_kv(io.kv,buf[..],ends[0],io.reply,missing) {
            io.local_reads += 1;
            local = true;
        } else if first && read_local_row(io.point,buf[..],ends[0],ends[1],io.reply) {
            io.local_points += 1;
            io.pinned = true;
            local = true;
        }
        if local {
            status = if missing { -2 } else { io.reply.len };
        } else {
            if io.multiplex {
                io.waiting = true;
                io.pending_op = 0;
                io.pending.clear();
                if (op == 1 || first) && buf.len <= 16384 {
                    io.pending_op = op;
                    io.pending_binding = ends[0];
                    io.pending_end = ends[1];
                    io.pending.append(buf);
                }
                script_publish(lane,op,0,0,transfer,buf[..ends[0]],buf[ends[0]..ends[1]],buf[ends[1]..]);
                return r;
            }
            if lane != SYNC_LANE { executor::release(); }
            script_publish(lane,op,0,0,transfer,buf[..ends[0]],buf[ends[0]..ends[1]],buf[ends[1]..]);
            let reply = script_receive(lane);
            if lane != SYNC_LANE { executor::acquire(); }
            if executor::expired(io.deadline) { return wrt::host_error("Scriptw deadline exceeded"); }
            if reply.key != 0 { return wrt::host_error("unexpected Scriptw reply"); }
            io.scheduled_read = lane != SYNC_LANE && reply.token.expected >= 0;
            if op == 1 {
                remember_kv(io.kv,reply.token,buf[..],ends[0],reply.data);
            } else if first && reply.token.expected >= 0 {
                remember_row(io.point,reply.token,buf[..],ends[0],ends[1],reply.data);
            }
            io.reply.append(reply.data);
            status = if reply.status == 0 { reply.data.len } else { reply.status };
        }
    }
    if io.native != 0 { return script_native_call(s,io,guest::RESUME,status as! u32,0); }
    s.stack.push(wtype::val_i32(status as! i32));
    var event = wrt::RunOutcome {};
    let e = wrt::install_segment(eng,s,r.continuation.idx,-1,1,false,event) { k,id =>
        wrt::stack_result(script_host(s,io,k,id))
    };
    if !wtype::err_is_ok(e) { return wrt::stack_result(e); }
    return wrt::run_active_frames(eng,s,0,0,0,0) { k,id => wrt::stack_result(script_host(s,io,k,id)) };
}

// Modes 0/1 restore/save the isolated snapshot. Mode 2 checks whether the
// live instance can handle another fetch. Housekeeping has separate fuel.
fn script_state(eng: wrt::Engine&, s: wrt::Store&, io: ScriptIO&, mode: i32) -> bool {
    let remaining = s.fuel_remaining;
    s.fuel_remaining = 4096;
    let args: wtype::Value[>..] = [wtype::val_i32(mode)];
    let r = script_call(eng,s,io,"dd_state",args);
    s.fuel_remaining = remaining;
    return r.kind == wrt::OutcomeKind.Returned && wtype::val_as_i32(s.last_results[r.results_start]) == 1;
}

fn script_failure(r: wrt::RunOutcome) -> wtype::Error {
    if !wtype::err_is_ok(r.err) { return r.err; }
    return wtype::err_new(wtype::ErrorKind.Host, "unexpected Scriptw execution outcome");
}

fn script_execute(eng: wrt::Engine&, module: wrt::ModuleHandle, lane: i64, data: const u8[:],
    io: ScriptIO&, out: u8[>..]&, s: wrt::Store&, image: u32[>..]&, budget: u64&, warm: bool, task: const ScriptTask&) -> wtype::Error {
    let resume = io.waiting;
    io.waiting = false;
    if executor::expired(io.deadline) { return wtype::err_new(wtype::ErrorKind.ResourceLimit, "Scriptw deadline exceeded"); }
    if !resume && (!warm || budget == 0) { io.origin_ns = time_ns(); }
    var initialized = budget > 0 || resume;
    if !initialized {
        if io.native != 0 {
            s.fuel_remaining = eng.config.limits.fuel;
            let left = dd_guest_reset(io.native,lane,s.fuel_remaining,eng.config.limits.max_memory_pages);
            if left > 0 {
                s.fuel_remaining = left as u64;
                initialized = true;
            } else if left < 0 {
                return wtype::err_new(wtype::ErrorKind.Host,"Scriptw native instantiation failed");
            }
        } else {
            wrt::store_init(s,eng);
            s.dense_limit = guest::SNAPSHOT_LIMIT;
            if io.deadline > 0 {
                s.poll_interrupt = true;
                s.quantum = 16384;
            }
            let link = script_link(eng,s);
            if !wtype::err_is_ok(link) { return link; }
            let inst, e = wrt::instantiate_module_with_host(eng,s,module) { k,id => script_host(s,io,k,id) };
            if !wtype::err_is_ok(e) { return e; }
        }
        let empty: wtype::Value[>..] = [];
        if !initialized {
            let init = script_call(eng,s,io,"dd_init",empty);
            if init.kind != wrt::OutcomeKind.Returned { return script_failure(init); }
            initialized = wtype::val_as_i32(s.last_results[init.results_start]) == 0;
        }
        if initialized && data.len == 0 { return wtype::err_ok(); }
        // Only the interpreter copies its memory here. A parked worker starts
        // every isolated fetch from its file, and other native ones start over.
        if initialized && !warm && io.native == 0 && !io.clock && io.logs.len == 0 && io.errors.len == 0 &&
            script_state(eng,s,io,1) {
            if s.mems[0].is_flat0 {
                image.append(s.fast_mem0);
                budget = s.fuel_remaining;
            }
        }
    } else if !resume {
        s.last_results.clear();
        s.fuel_remaining = budget;
    }
    if initialized {
        var r = wrt::RunOutcome {};
        if resume {
            io.scheduled_read = task.token.expected >= 0;
            if io.pending_op == 1 {
                remember_kv(io.kv,task.token,io.pending[..],io.pending_binding,task.data);
            } else if io.pending_op == 4 && io.scheduled_read {
                remember_row(io.point,task.token,io.pending[..],io.pending_binding,io.pending_end,task.data);
            }
            io.reply.append(task.data);
            let status = if task.status == 0 { task.data.len } else { task.status };
            r = script_native_call(s,io,guest::RESUME,status as! u32,0);
        } else {
            let size: wtype::Value[>..] = [wtype::val_u32(data.len as! u32)];
            let alloc = script_call(eng,s,io,"dd_alloc",size);
            if alloc.kind != wrt::OutcomeKind.Returned { return script_failure(alloc); }
            let ptr = wtype::val_as_u32(s.last_results[alloc.results_start]);
            let wrote = script_write(s,io,ptr,data);
            if !wtype::err_is_ok(wrote) { return wrote; }
            let args: wtype::Value[>..] = [wtype::val_u32(ptr),size[0]];
            r = script_call(eng,s,io,"dd_fetch",args);
        }
        while r.kind == wrt::OutcomeKind.Suspended {
            r = script_resume(eng,s,io,lane,r);
            if io.waiting { return wtype::err_ok(); }
        }
        if r.kind != wrt::OutcomeKind.Returned { return script_failure(r); }
        let packed = s.last_results[r.results_start].lo;
        if packed >> 32 != 0 && packed != 0xffffffffffffffff {
            let read = script_read(s,io,packed as! u32,packed >> 32,out);
            if !wtype::err_is_ok(read) { return read; }
            if warm {
                // Leave the JS heap intact, but give each fetch fresh fuel.
                // A suspended task, native exception or oversized heap retires
                // the instance. Never replay a completed fetch.
                budget = 0;
                if script_state(eng,s,io,2) && (io.native == 0 ||
                    dd_guest_step(io.native,guest::CAN_REUSE,0,0,[]) == 0) {
                    budget = eng.config.limits.fuel;
                }
                return wtype::err_ok();
            }
            // Clock reads and logs during fetch must happen on every request.
            // They do not invalidate a clean snapshot taken before fetch.
            let reset = script_state(eng,s,io,0);
            io.repeatable = reset && !io.clock && io.logs.len == 0 && io.errors.len == 0;
            if reset && budget > 0 && s.mems[0].is_flat0 && image.len == s.fast_mem0.len {
                s.fast_mem0.clear();
                s.fast_mem0.append(image);
            } else { budget = 0; }
            return wtype::err_ok();
        }
    }
    let index: wtype::Value[>..] = [wtype::val_i32(1)];
    let error = script_call(eng,s,io,"dd_result",index);
    if error.kind != wrt::OutcomeKind.Returned { return script_failure(error); }
    let packed = s.last_results[error.results_start].lo;
    let read = script_read(s,io,packed as! u32,packed >> 32,out);
    if !wtype::err_is_ok(read) { return read; }
    return wtype::err_new(wtype::ErrorKind.Host, "Scriptw fetch did not settle");
}

// The event loop owns the module cache. A native template can also hold
// one validated Store until its first handoff. Each inbox receives its own
// retained handle so eviction cannot invalidate an active fetch.
const SCRIPT_MODULES: i64 = 8;
const SCRIPT_CODE_LIMIT: i64 = 24 << 20;
struct ScriptModule {
    key: i64, used: i64, start: i64, size: i64, native: i64, tag: u64, mapped_bytes: i64, parked: bool,
}
root struct ScriptCache {
    tick: i64 = 0,
    native_loads: i64 = 0,
    mapped: i64 = 0,
    mapped_bytes: i64 = 0,
    // Parked workers hold clean file pages, so they have their own limit.
    parked: i64 = 0,
    park_limit: i64 = 0,
    artifact_hits: i64 = 0,
    compilations: i64 = 0,
    artifact_dir: u8[>..] = [],
    modules: ScriptModule[>..] = [],
    bytes: u8[>..] = [],
}

var script_cache = ScriptCache {};

fn script_remove(index: i64) {
    let entry = script_cache.modules[index];
    if entry.native != 0 { dd_guest_close(entry.native); }
    script_cache.mapped_bytes -= entry.mapped_bytes;
    if entry.parked { script_cache.parked -= 1; }
    // Compact only on eviction. No lane borrows a slice of this arena.
    let end = entry.start + entry.size;
    if entry.size > 0 {
        for i in end..script_cache.bytes.len { script_cache.bytes[i-entry.size] = script_cache.bytes[i]; }
    }
    script_cache.bytes.resize(script_cache.bytes.len-entry.size,0);
    for i in index+1..script_cache.modules.len {
        var next = script_cache.modules[i];
        next.start -= entry.size;
        script_cache.modules[i-1] = next;
    }
    let _ = script_cache.modules.pop();
}

// The compiler already ran a parked worker's startup, so there is nothing
// left to validate before publishing it.
fn script_is_parked(key: i64) -> bool {
    for entry in script_cache.modules { if entry.key == key { return entry.parked; } }
    return false;
}

fn script_forget(key: i64) {
    script_forget_paused(key);
    // A lane can still hold an instance. It must not be paused later.
    for lane in script_keys.len {
        if script_keys[lane] == key { script_natives[lane] = 0; }
    }
    for i in script_cache.modules.len {
        if script_cache.modules[i].key == key { script_remove(i); return; }
    }
}

fn script_publish(key: i64, bytes: const u8[:], native: i64, tag: u64, mapped_bytes: i64 = 0) {
    // Mapped artifacts omit the Wasm copy, but still count toward the
    // same aggregate limit as fresh compilations.
    let cost = bytes.len + mapped_bytes;
    let parked = dd_guest_parked(native);
    if parked && script_cache.park_limit == 0 { script_cache.park_limit = max(dd_park_capacity(),1); }
    loop {
        let full = if parked { script_cache.parked >= script_cache.park_limit }
            else { script_cache.modules.len - script_cache.parked >= SCRIPT_MODULES ||
                script_cache.bytes.len + script_cache.mapped_bytes + cost > SCRIPT_CODE_LIMIT };
        if !full { break; }
        var oldest: i64 = -1;
        for i in script_cache.modules.len {
            if script_cache.modules[i].parked != parked { continue; }
            if oldest < 0 || script_cache.modules[i].used < script_cache.modules[oldest].used { oldest = i; }
        }
        if oldest < 0 { break; }
        script_remove(oldest);
    }
    if parked { script_cache.parked += 1; }
    script_cache.mapped_bytes += mapped_bytes;
    script_cache.tick += 1;
    script_cache.modules.push(ScriptModule { key, script_cache.tick, script_cache.bytes.len, bytes.len, native, tag, mapped_bytes, parked });
    script_cache.bytes.append(bytes);
}

fn script_load(msg: ScriptTask&, resident: bool) -> bool {
    for i in script_cache.modules.len {
        let entry = script_cache.modules[i];
        if entry.key != msg.key { continue; }
        script_cache.tick += 1;
        script_cache.modules[i].used = script_cache.tick;
        if resident { return true; }
        if entry.native != 0 {
            let core = if msg.lane == SYNC_LANE { 0 } else { msg.lane % script_core_count % script_libraries };
            msg.native = dd_guest_open(entry.native,entry.tag,"",core,0);
            if msg.native == 0 { msg.code_len = -1; return true; }
        }
        if msg.native == 0 {
            msg.data.append(script_cache.bytes[entry.start..entry.start+entry.size]);
            msg.code_len = entry.size;
        }
        if msg.native != 0 { script_cache.native_loads += 1; }
        return true;
    }
    return false;
}

fn start_turn(io: ScriptIO&, task: const ScriptTask&, out: u8[>..]&) {
    io.deadline = task.deadline;
    io.local_reads = 0;
    io.local_points = 0;
    io.scheduled_read = false;
    io.clock = false;
    io.repeatable = false;
    io.logs.clear();
    io.errors.clear();
    io.reply.clear();
    out.clear();
}

fn finish_turn(lane: i64, io: ScriptIO&, out: u8[>..]&, e: wtype::Error) {
    // A trap or deadline can interrupt the guest before finally.
    if io.pinned {
        release_point(io.point.token.observer);
        io.pinned = false;
    }
    var op: i64 = -2;
    if !wtype::err_is_ok(e) {
        op = -1;
        if out.len == 0 { wtype::format_error(out,e); }
    } else if lane != SYNC_LANE && io.repeatable {
        op = 5;
    }
    if lane != SYNC_LANE { executor::release(); }
    script_publish(lane,op,io.local_reads,io.local_points,StorageToken {},out[..],io.logs[..],io.errors[..]);
}

fn retire_native(io: ScriptIO&) {
    io.budget = 0;
    io.uses = 0;
    io.kv.count = 0;
    io.kv.bytes.clear();
    io.point.token = StorageToken {};
}

// The Store here is scratch space for host calls. The Wasm stack, memory
// and globals live in the lane's own guest. Save fuel at every suspension.
fn native_turn(eng: wrt::Engine&, store: wrt::Store&, io: ScriptIO&, task: const ScriptTask&) {
    if task.key == SCRIPTW_DROP { dd_guest_close(task.native); return; }
    if task.key == SCRIPTW_EVICT {
        io.waiting = false;
        io.scheduled_read = false;
        io.fuel = 0;
        leave_native(io.native,task.pause,native_words(io));
        io.native = 0;
        retire_native(io);
        return;
    }
    executor::acquire();
    script_began[task.lane] = clock_ns();
    var out: u8[>..] = [];
    var image: u32[>..] = [];
    var previous: i64 = 0;
    var words: u64[3] = [0;3];
    if task.key > 0 {
        if task.native != 0 {
            // Tear down the lane's previous worker after this response.
            previous = io.native;
            words = native_words(io);
            retire_native(io);
            io.native = task.native;
            var saved: u64[3] = [0;3];
            if dd_guest_wake(io.native,task.lane,saved) {
                io.budget = saved[0];
                io.uses = saved[1] as! i64;
                io.origin_ns = saved[2] as! i64;
            }
        }
        io.warm = task.warm;
        start_turn(io,task,out);
        io.started_ns = clock_ns();
        io.fresh = io.budget == 0;
    } else {
        assert(io.waiting);
        store.fuel_remaining = io.fuel;
    }
    let e = script_execute(eng,wrt::ModuleHandle {},task.lane,task.data[..],io,out,store,
        image,io.budget,io.warm,task);
    if io.waiting {
        io.fuel = store.fuel_remaining;
        executor::release();
        leave_native(previous,task.pause,words);
        return;
    }
    if io.budget > 0 { time_native(io.native,clock_ns()-io.started_ns,io.fresh as i64); }
    finish_turn(task.lane,io,out,e);
    leave_native(previous,task.pause,words);
    io.uses += 1;
    if io.budget == 0 || io.uses >= 4096 || !wtype::err_is_ok(e) {
        retire_native(io);
        dd_guest_clear(io.native);
    }
}

extern fn posix_pin_cpu(index: i64) -> i64 = "posix_pin_cpu";

thread_fn script_core(core: i64, pin: i64) {
    if pin != 0 { let _ = posix_pin_cpu(core); }
    var pool = wdec::Module {};
    var eng = wrt::Engine { pool: pool, .. };
    let cfg = scriptw_config();
    let _init = wrt::engine_init(eng,cfg);
    var store = wrt::Store {};
    // Goose root owners have independent resizable fields and must be locals.
    var lane0 = ScriptIO { multiplex: true, .. };
    var lane1 = ScriptIO { multiplex: true, .. };
    var lane2 = ScriptIO { multiplex: true, .. };
    var lane3 = ScriptIO { multiplex: true, .. };
    var lane4 = ScriptIO { multiplex: true, .. };
    var lane5 = ScriptIO { multiplex: true, .. };
    var lane6 = ScriptIO { multiplex: true, .. };
    var lane7 = ScriptIO { multiplex: true, .. };
    var lane8 = ScriptIO { multiplex: true, .. };
    var lane9 = ScriptIO { multiplex: true, .. };
    var lane10 = ScriptIO { multiplex: true, .. };
    var lane11 = ScriptIO { multiplex: true, .. };
    var lane12 = ScriptIO { multiplex: true, .. };
    var lane13 = ScriptIO { multiplex: true, .. };
    var lane14 = ScriptIO { multiplex: true, .. };
    var lane15 = ScriptIO { multiplex: true, .. };
    loop {
        let task = core_receive(core);
        if task.key == -1 { break; }
        let local = task.lane / script_core_count;
        assert(local < CORE_LANES);
        if local == 0 { native_turn(eng,store,lane0,task); }
        if local == 1 { native_turn(eng,store,lane1,task); }
        if local == 2 { native_turn(eng,store,lane2,task); }
        if local == 3 { native_turn(eng,store,lane3,task); }
        if local == 4 { native_turn(eng,store,lane4,task); }
        if local == 5 { native_turn(eng,store,lane5,task); }
        if local == 6 { native_turn(eng,store,lane6,task); }
        if local == 7 { native_turn(eng,store,lane7,task); }
        if local == 8 { native_turn(eng,store,lane8,task); }
        if local == 9 { native_turn(eng,store,lane9,task); }
        if local == 10 { native_turn(eng,store,lane10,task); }
        if local == 11 { native_turn(eng,store,lane11,task); }
        if local == 12 { native_turn(eng,store,lane12,task); }
        if local == 13 { native_turn(eng,store,lane13,task); }
        if local == 14 { native_turn(eng,store,lane14,task); }
        if local == 15 { native_turn(eng,store,lane15,task); }
    }
    dd_guest_close(lane0.native);
    dd_guest_close(lane1.native);
    dd_guest_close(lane2.native);
    dd_guest_close(lane3.native);
    dd_guest_close(lane4.native);
    dd_guest_close(lane5.native);
    dd_guest_close(lane6.native);
    dd_guest_close(lane7.native);
    dd_guest_close(lane8.native);
    dd_guest_close(lane9.native);
    dd_guest_close(lane10.native);
    dd_guest_close(lane11.native);
    dd_guest_close(lane12.native);
    dd_guest_close(lane13.native);
    dd_guest_close(lane14.native);
    dd_guest_close(lane15.native);
}

thread_fn script_thread(lane: i64) {
    var task = script_receive(lane);
    loop {
        if task.key == SCRIPTW_EVICT { task = script_receive(lane); }
        if task.key <= 0 { break; }
        if lane != SYNC_LANE { executor::acquire(); }
        let key = task.key;
        var pool = wdec::Module {};
        var eng = wrt::Engine { pool: pool, .. };
        let cfg = scriptw_config();
        let _init = wrt::engine_init(eng,cfg);
        let native = task.native;
        var module = wrt::ModuleHandle {};
        var err = wtype::err_ok();
        if native == 0 {
            let loaded, e = wrt::engine_compile_module(eng,task.data[..task.code_len]);
            module = loaded;
            err = e;
        }
        while task.key == key {
            // Retire periodically to bound retained exception and continuation arenas.
            var store = wrt::Store {};
            var image: u32[>..] = [];
            var budget: u64 = 0;
            // Native restoration additionally checks for live fiber handles
            // and exception pages. Avoid rebuilding its large Store frame
            // at the interpreter's much shorter retirement interval.
            let reuse_limit = if native != 0 { 4096 } else { 64 };
            var io = ScriptIO { native: native, .. };
            var out: u8[>..] = [];
            for _ in reuse_limit {
                start_turn(io,task,out);
                let e = if native == 0 && dd_guest_enabled() && wtype::err_is_ok(err) {
                    wtype::err_new(wtype::ErrorKind.Host,"Scriptw native execution unavailable")
                } else if wtype::err_is_ok(err) {
                    script_execute(eng,module,lane,task.data[task.code_len..],io,out,store,image,budget,task.warm,task)
                } else { err };
                finish_turn(lane,io,out,e);
                task = script_receive(lane);
                if task.key != key { break; }
                if lane != SYNC_LANE { executor::acquire(); }
                if budget == 0 || !wtype::err_is_ok(e) || store.cont_vals.len > 16384 { break; }
            }
        }
        if native != 0 { dd_guest_close(native); }
    }
}

var script_core_count: i64 = 1;
var script_pin: i64 = 0;
// Executors with a library of their own run guests at the same time.
var script_libraries: i64 = 1;
var core_threads: i64[8] = [-1; 8];
var script_owners: i64[SYNC_LANE+1] = [-1; SYNC_LANE+1];
// The native instance in each lane, for pausing it.
var script_natives: i64[SYNC_LANE+1] = [0; SYNC_LANE+1];
var script_threads: i64[SYNC_LANE+1] = [-1; SYNC_LANE+1];
var script_keys: i64[SYNC_LANE+1] = [0; SYNC_LANE+1];

fn dd_scriptw_submit(lane: i64, key: i64, data: const u8[:], status: i64, deadline: i64, warm: bool, token: StorageToken) -> i64 {
    var msg = ScriptTask { lane: lane, key: key, status: status, warm: warm, deadline: deadline, token: token, .. };
    if key != 0 {
        let resident = script_keys[lane] == key;
        if !resident && lane != SYNC_LANE { msg.native = script_take_paused(key,lane % script_core_count); }
        if msg.native == 0 && !script_load(msg, resident) && !resident { return SCRIPTW_COLD; }
        if msg.code_len < 0 { return -1; }
        // The extra slots are native continuations only.
        if !resident && lane >= 8 && lane != SYNC_LANE && msg.native == 0 { return -1; }
        if !resident {
            let core = if msg.native != 0 && lane != SYNC_LANE { lane % script_core_count } else { -1 };
            // The same core replaces a native instance in place.
            if script_owners[lane] < 0 || script_owners[lane] != core { script_evict(lane); }
            else { msg.pause = script_hold(lane); }
            script_owners[lane] = core;
            script_natives[lane] = msg.native;
        }
        script_keys[lane] = key;
    }
    msg.data.append(data);
    let core = script_owners[lane];
    if core >= 0 {
        if core_threads[core] < 0 { core_threads[core] = thread_spawn(script_core,core,script_pin); }
        core_send(core,msg);
    } else {
        if script_threads[lane] < 0 { script_threads[lane] = thread_spawn(script_thread,lane); }
        script_send(lane,msg);
    }
    return 0;
}

fn script_unpack(msg: const ScriptResult&, a: u8[>..]&, b: u8[>..]&, c: u8[>..]&) {
    a.append(msg.data[..msg.first]);
    b.append(msg.data[msg.first..msg.first+msg.second]);
    c.append(msg.data[msg.first+msg.second..]);
}

fn dd_scriptw_step(lane: i64, key: i64, data: const u8[:], status: i64, warm: bool, a: u8[>..]&, b: u8[>..]&, c: u8[>..]&) -> i64 {
    let rc = dd_scriptw_submit(lane,key,data,status,0,warm,StorageToken {});
    if rc != 0 { return rc; }
    if lane != SYNC_LANE {
        let event = qget<ScriptResult>();
        script_unpack(event,a,b,c);
        return event.op;
    }
    let reply = qget<SyncResult>();
    script_unpack(reply.message,a,b,c);
    return reply.message.op;
}

// Only the event loop evicts, and only between requests. The inbox orders
// teardown before any subsequent submission, even for the same deployment.
fn script_evict(lane: i64, pause: bool = false) {
    if script_keys[lane] == 0 { return; }
    let held = pause && script_hold(lane);
    script_keys[lane] = 0;
    script_natives[lane] = 0;
    let evict = ScriptTask { lane: lane, key: SCRIPTW_EVICT, pause: held, .. };
    if script_owners[lane] >= 0 {
        core_send(script_owners[lane],evict);
        script_owners[lane] = -1;
    } else { script_send(lane,evict); }
}

fn script_shutdown() {
    while script_cache.modules.len > 0 { script_remove(script_cache.modules.len-1); }
    for core in core_threads.len {
        if core_threads[core] < 0 { continue; }
        let stop = ScriptTask { key: -1, .. };
        core_send(core,stop);
        thread_wait(core_threads[core]);
        core_threads[core] = -1;
    }
    script_close_paused();
    for lane in script_keys.len {
        script_keys[lane] = 0;
        script_owners[lane] = -1;
        if script_threads[lane] < 0 { continue; }
        let stop = ScriptTask { key: -1, .. };
        script_send(lane,stop);
        thread_wait(script_threads[lane]);
        script_threads[lane] = -1;
    }
}
