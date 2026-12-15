// Each lane owns its wtime engine. A suspended job waits on the same inbox
// for its KV reply. Only the server thread has access to worker bindings.
import std;
import binary;
import guest.abi;
import os;
import runtime.notify;
import runtime.executor;
import wtime.types.error;
import wtime.types.features;
import wtime.types.types;
import wtime.decode.module;
import wtime.decode.decoder;
import wtime.validate.validator;
import wtime.runtime.engine;
import wtime.runtime.store;
import wtime.runtime.exec;

const SCRIPTW_COLD: i64 = -5;
const SYNC_LANE: i64 = 8;

struct ScriptTask {
    key: i64 = 0,
    status: i64 = 0,
    code_len: i64 = 0,
    deadline: i64 = 0,
    data: u8[>..] = [],
}

struct ScriptResult {
    lane: i64,
    op: i64,
    first: i64,
    second: i64,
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
    if lane == 8 { assert(qput(Inbox8 { copy(msg) })); return; }
    assert(false);
}

fn script_receive(lane: i64) -> ScriptTask {
    if lane == 0 { let m = qget<Inbox0>(); return copy(m.task); }
    if lane == 1 { let m = qget<Inbox1>(); return copy(m.task); }
    if lane == 2 { let m = qget<Inbox2>(); return copy(m.task); }
    if lane == 3 { let m = qget<Inbox3>(); return copy(m.task); }
    if lane == 4 { let m = qget<Inbox4>(); return copy(m.task); }
    if lane == 5 { let m = qget<Inbox5>(); return copy(m.task); }
    if lane == 6 { let m = qget<Inbox6>(); return copy(m.task); }
    if lane == 7 { let m = qget<Inbox7>(); return copy(m.task); }
    let m = qget<Inbox8>();
    return copy(m.task);
}

fn script_publish(lane: i64, op: i64, a: const u8[:], b: const u8[:], c: const u8[:]) {
    var msg = ScriptResult { lane, op, a.len, b.len, [] };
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

extern fn dd_guest_cached(lane: i64, key: i64, source: const u8[:], names: const u8[:], deploy: i64) -> i64 = "dd_guest_cached";
extern fn dd_guest_clear_modules() = "dd_guest_clear_modules";
extern fn dd_guest_interrupt(lane: i64, expired: i64) = "dd_guest_interrupt";
extern fn dd_guest_reset(h: i64, lane: i64, fuel: u64, pages: u64) -> i64 = "dd_guest_reset";
extern fn dd_guest_close(lane: i64) = "dd_guest_close";
extern fn dd_guest_prepare(lane: i64, key: i64) -> i64 = "dd_guest_prepare";
extern fn dd_guest_open(lane: i64, key: i64, tag: u64, wasm: const u8[:], fuel: u64[:]) -> i64 = "dd_guest_open";
extern fn dd_guest_offer(lane: i64, budget: u64) -> i64 = "dd_guest_offer";
extern fn dd_guest_read(h: i64, op: i64, pos: u64, dst: u8[:]) -> i64 = "dd_guest_bytes";
extern fn dd_guest_write(h: i64, op: i64, pos: u64, src: const u8[:]) -> i64 = "dd_guest_bytes";
extern fn dd_guest_step(h: i64, op: i64, a: u64, b: u64, words: u64[:]) -> i64 = "dd_guest_step";

root struct ScriptIO {
    native: i64 = 0,
    reply: u8[>..] = [],
    logs: u8[>..] = [],
    errors: u8[>..] = [],
    clock: bool = false,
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
        let ns = if kind == 0 { time_ns() } else { clock_ns() };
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
    while event > 0 && event < guest::KV {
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
    if event == guest::KV {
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
    if op < 1 || op > 3 { return wrt::host_error("invalid Scriptw operation"); }
    var buf: u8[>..] = [];
    var ends: i64[3] = [0; 3];
    for i in 3 {
        let ptr = wtype::val_as_u32(s.last_results[pos+1+i*2]);
        let len = wtype::val_as_u32(s.last_results[pos+2+i*2]);
        let e = script_read(s,io,ptr,len,buf);
        if !wtype::err_is_ok(e) { return wrt::stack_result(e); }
        ends[i] = buf.len;
    }
    if executor::expired(io.deadline) { return wrt::host_error("Scriptw deadline exceeded"); }
    if lane != SYNC_LANE { executor::release(); }
    script_publish(lane,op,buf[..ends[0]],buf[ends[0]..ends[1]],buf[ends[1]..]);
    let reply = script_receive(lane);
    if lane != SYNC_LANE { executor::acquire(); }
    if executor::expired(io.deadline) { return wrt::host_error("Scriptw deadline exceeded"); }
    if reply.key != 0 { return wrt::host_error("unexpected Scriptw reply"); }
    io.reply.clear();
    io.reply.append(reply.data);
    let status = if reply.status == 0 { reply.data.len } else { reply.status };
    if io.native != 0 { return script_native_call(s,io,guest::RESUME,status as! u32,0); }
    s.stack.push(wtype::val_i32(status as! i32));
    var event = wrt::RunOutcome {};
    let e = wrt::install_segment(eng,s,r.continuation.idx,-1,1,false,event) { k,id =>
        wrt::stack_result(script_host(s,io,k,id))
    };
    if !wtype::err_is_ok(e) { return wrt::stack_result(e); }
    return wrt::run_active_frames(eng,s,0,0,0,0) { k,id => wrt::stack_result(script_host(s,io,k,id)) };
}

// The compiler checks the RNG and continuation table before saving or
// restoring globals. Housekeeping has a separate, bounded fuel allowance.
fn script_state(eng: wrt::Engine&, s: wrt::Store&, io: ScriptIO&, save: i32) -> bool {
    let remaining = s.fuel_remaining;
    s.fuel_remaining = 4096;
    let args: wtype::Value[>..] = [wtype::val_i32(save)];
    let r = script_call(eng,s,io,"dd_state",args);
    s.fuel_remaining = remaining;
    return r.kind == wrt::OutcomeKind.Returned && wtype::val_as_i32(s.last_results[r.results_start]) == 1;
}

fn script_failure(r: wrt::RunOutcome) -> wtype::Error {
    if !wtype::err_is_ok(r.err) { return r.err; }
    return wtype::err_new(wtype::ErrorKind.Host, "unexpected Scriptw execution outcome");
}

fn script_execute(eng: wrt::Engine&, module: wrt::ModuleHandle, lane: i64, data: const u8[:],
    io: ScriptIO&, out: u8[>..]&, s: wrt::Store&, image: u32[>..]&, budget: u64&) -> wtype::Error {
    if executor::expired(io.deadline) { return wtype::err_new(wtype::ErrorKind.ResourceLimit, "Scriptw deadline exceeded"); }
    var initialized = budget > 0;
    if !initialized {
        if io.native != 0 {
            s.fuel_remaining = eng.config.limits.fuel;
            if dd_guest_reset(io.native,lane,s.fuel_remaining,eng.config.limits.max_memory_pages) != 0 {
                return wtype::err_new(wtype::ErrorKind.Host,"Scriptw native instantiation failed");
            }
        } else {
            wrt::store_init(s,eng);
            s.dense_limit = 2 << 20;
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
        let init = script_call(eng,s,io,"dd_init",empty);
        if init.kind != wrt::OutcomeKind.Returned { return script_failure(init); }
        initialized = wtype::val_as_i32(s.last_results[init.results_start]) == 0;
        if initialized && data.len == 0 && io.native == 0 { return wtype::err_ok(); }
        if initialized && !io.clock && io.logs.len == 0 && io.errors.len == 0 &&
            script_state(eng,s,io,1) {
            if io.native != 0 {
                if dd_guest_step(io.native,guest::SNAPSHOT,0,0,[]) == 0 { budget = s.fuel_remaining; }
            } else if s.mems[0].is_flat0 {
                image.append(s.fast_mem0);
                budget = s.fuel_remaining;
            }
        }
        if initialized && data.len == 0 { return wtype::err_ok(); }
    } else {
        s.last_results.clear();
        s.fuel_remaining = budget;
    }
    if initialized {
        let size: wtype::Value[>..] = [wtype::val_u32(data.len as! u32)];
        let alloc = script_call(eng,s,io,"dd_alloc",size);
        if alloc.kind != wrt::OutcomeKind.Returned { return script_failure(alloc); }
        let ptr = wtype::val_as_u32(s.last_results[alloc.results_start]);
        let wrote = script_write(s,io,ptr,data);
        if !wtype::err_is_ok(wrote) { return wrote; }
        let args: wtype::Value[>..] = [wtype::val_u32(ptr),size[0]];
        var r = script_call(eng,s,io,"dd_fetch",args);
        while r.kind == wrt::OutcomeKind.Suspended { r = script_resume(eng,s,io,lane,r); }
        if r.kind != wrt::OutcomeKind.Returned { return script_failure(r); }
        let packed = s.last_results[r.results_start].lo;
        if packed >> 32 != 0 && packed != 0xffffffffffffffff {
            let read = script_read(s,io,packed as! u32,packed >> 32,out);
            if !wtype::err_is_ok(read) { return read; }
            // Clock reads and logs during fetch must happen on every request.
            // They do not invalidate a clean snapshot taken before fetch.
            let reset = script_state(eng,s,io,0);
            io.repeatable = reset && !io.clock && io.logs.len == 0 && io.errors.len == 0;
            if !reset || budget == 0 {
                budget = 0;
            } else if io.native != 0 {
                if dd_guest_step(io.native,guest::RESTORE,0,0,[]) != 0 { budget = 0; }
            } else if s.mems[0].is_flat0 && image.len == s.fast_mem0.len {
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

// A native worker needs the bridge tag and the same resource and feature
// checks as before. Leave interpreter instruction pools and type interning
// to the fallback path. Release the decoded module before serving requests.
fn script_native_open(lane: i64, key: i64, wasm: const u8[:], cfg: const wtype::Config&) -> i64, wtype::Error {
    var m = wdec::Module {};
    let decoded = wdec::decode_module(wasm,cfg.features,cfg.limits,m);
    if !wtype::err_is_ok(decoded) { return 0, decoded; }
    let valid = wval::validate_module(m,cfg.features,cfg.limits);
    if !wtype::err_is_ok(valid) { return 0, valid; }
    if !m.has_start && m.memories.len == 1 && m.imported_tags == 0 {
        for ex in m.exports {
            if ex.kind == wtype::ExternalKind.Tag && wdec::mod_slice(m,ex.name) == "dd_bridge" {
                return dd_guest_open(lane,key,ex.index,wasm,[]), valid;
            }
        }
    }
    return 0, valid;
}

thread_fn script_thread(lane: i64) {
    var mode: u8[>..] = [];
    let _mode = env("DD_SCRIPTW_NATIVE",mode);
    var task = script_receive(lane);
    while task.key > 0 {
        if lane != SYNC_LANE { executor::acquire(); }
        let key = task.key;
        var pool = wdec::Module {};
        var eng = wrt::Engine { pool: pool, .. };
        var cfg = wtype::config_untrusted_worker();
        cfg.features.stack_switching = true;
        let _init = wrt::engine_init(eng,cfg);
        var module = wrt::ModuleHandle {};
        var err = wtype::err_ok();
        var native: i64 = 0;
        var seed: u64[1] = [0];
        if task.code_len == 0 {
            // Submission reserved a validated module, possibly with its pristine store.
            native = dd_guest_open(lane,key,0,"",seed);
            if native == 0 { err = wtype::err_new(wtype::ErrorKind.Host,"missing prepared Scriptw worker"); }
        } else {
            let wasm = task.data[..task.code_len];
            if mode[..] != "0" {
                let handle, check = script_native_open(lane,key,wasm,cfg);
                native = handle;
                err = check;
            }
            if native == 0 && mode[..] != "required" && wtype::err_is_ok(err) {
                let decoded, e = wrt::engine_compile_module(eng,wasm);
                module = decoded;
                err = e;
            }
        }
        while task.key == key {
            // Retire periodically to bound retained exception and continuation arenas.
            var store = wrt::Store {};
            var image: u32[>..] = [];
            var budget = seed[0];
            seed[0] = 0;
            // Native restoration additionally checks for live fiber handles
            // and exception pages. Avoid rebuilding its large Store frame
            // at the interpreter's much shorter retirement interval.
            let reuse_limit = if native != 0 { 1024 } else { 64 };
            for _ in reuse_limit {
                var io = ScriptIO { native: native, deadline: task.deadline, .. };
                var out: u8[>..] = [];
                let e = if native == 0 && mode[..] == "required" && wtype::err_is_ok(err) {
                    wtype::err_new(wtype::ErrorKind.Host,"Scriptw native execution unavailable")
                } else if wtype::err_is_ok(err) {
                    script_execute(eng,module,lane,task.data[task.code_len..],io,out,store,image,budget)
                } else { err };
                var op: i64 = -2;
                if !wtype::err_is_ok(e) {
                    op = -1;
                    if out.len == 0 { wtype::format_error(out,e); }
                } else if lane == SYNC_LANE && native != 0 && task.code_len == task.data.len && budget > 0 {
                    native = dd_guest_offer(lane,budget);
                    budget = 0;
                } else if lane != SYNC_LANE && io.repeatable {
                    op = 5;
                }
                if lane != SYNC_LANE { executor::release(); }
                script_publish(lane,op,out[..],io.logs[..],io.errors[..]);
                task = script_receive(lane);
                if task.key != key { break; }
                if lane != SYNC_LANE { executor::acquire(); }
                if budget == 0 || !wtype::err_is_ok(e) || store.cont_vals.len > 16384 { break; }
            }
        }
        if native != 0 { dd_guest_close(lane); }
    }
}

var script_threads: i64[9] = [-1; 9];
var script_keys: i64[9] = [0; 9];

fn dd_scriptw_submit(lane: i64, key: i64, wasm: const u8[:], data: const u8[:], status: i64, deadline: i64) -> i64 {
    if key != 0 && script_keys[lane] != key && wasm.len == 0 &&
        dd_guest_prepare(lane,key) == 0 { return SCRIPTW_COLD; }
    if script_threads[lane] < 0 {
        script_threads[lane] = thread_spawn(script_thread,lane);
    }
    if key != 0 { script_keys[lane] = key; }
    var msg = ScriptTask { key, status, wasm.len, deadline, [] };
    msg.data.append(wasm);
    msg.data.append(data);
    script_send(lane,msg);
    return 0;
}

fn script_unpack(msg: const ScriptResult&, a: u8[>..]&, b: u8[>..]&, c: u8[>..]&) {
    a.append(msg.data[..msg.first]);
    b.append(msg.data[msg.first..msg.first+msg.second]);
    c.append(msg.data[msg.first+msg.second..]);
}

fn dd_scriptw_step(key: i64, wasm: const u8[:], data: const u8[:], status: i64, a: u8[>..]&, b: u8[>..]&, c: u8[>..]&) -> i64 {
    let rc = dd_scriptw_submit(SYNC_LANE,key,wasm,data,status,0);
    if rc != 0 { return rc; }
    let reply = qget<SyncResult>();
    script_unpack(reply.message,a,b,c);
    return reply.message.op;
}

fn dd_scriptw_poll(a: u8[>..]&, b: u8[>..]&, c: u8[>..]&) -> i64 {
    let reply, ok = qpoll<ScriptResult>();
    if !ok { return -1; }
    script_unpack(reply,a,b,c);
    return reply.lane * 8 + reply.op + 2;
}

fn script_shutdown() {
    for lane in 9 {
        if script_threads[lane] < 0 { continue; }
        let stop = ScriptTask { key: -1, .. };
        script_send(lane,stop);
        thread_wait(script_threads[lane]);
        script_threads[lane] = -1;
        script_keys[lane] = 0;
    }
    dd_guest_clear_modules();
}
