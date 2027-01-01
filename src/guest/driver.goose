namespace wcapi;
import std;
import guest.abi;
import guest.park;
import guest.compile;
import c_api.instances;
import c_api.handles;
import c_api.modules;
import c_api.errors;
import c_api.native;
import c_api.linker;
import c_api.fibers;
import wasi.store_cont;
import wasi.store_machine;

// Keep the export arguments, result slot and scheduler cursors alive across
// returns to the server. No pointers into the host's temporary slices survive.
let D_ENGINE: u64 = 0;
let D_LINKER: u64 = 8;
let D_MODULE: u64 = 16;
let D_TAG: u64 = 24;
let D_STORE: u64 = 32;
let D_INSTANCE: u64 = 40;
let D_ROOT: u64 = 48;
let D_CURRENT: u64 = 56;
let D_ARGS: u64 = 64;
let D_RESULT: u64 = 80;
let D_IMAGE: u64 = 88;
let D_SIZE: u64 = 96;
let D_RESUME: u64 = 104;
// Nonzero for a pooled shell. It holds the next idle shell while pooled.
let D_SHELL: u64 = 112;
// Bytes at the start of a shell's memory range that may hold a worker's pages.
let D_MAPPED: u64 = 120;
let D_PROCESS_SIZE: u64 = 128;

fn dd_drop_instance(h: u64) {
    // An abandoned suspension can still have a live root. It belongs to
    // the frame, unlike child stacks which drop_fibers must unmap.
    let root = load(h+D_ROOT) as! i64;
    if load(h+D_RESUME) != 0 && root >= 0 {
        let slot = load(load(h+D_INSTANCE)+8);
        fn forget(fs: wwasi::FiberStore&) -> i64 {
            fs.stacks[root] = wwasi::Fiber {};
            return 0;
        }
        let _ = with_fibers(slot+FIBERS,load(h+D_ENGINE),forget);
    }
    wtime_instance_delete(load(h+D_INSTANCE));
    wtime_store_delete(load(h+D_STORE));
    release(load(h+D_IMAGE));
    save(h+D_STORE,0);
    save(h+D_INSTANCE,0);
    save(h+D_IMAGE,0);
    save(h+D_RESUME,0);
}

fn dd_close(h: u64) {
    if load(h+D_SHELL) != 0 { shell_close(h); return; }
    dd_drop_instance(h);
    wtime_module_delete(load(h+D_MODULE));
    wtime_linker_delete(load(h+D_LINKER));
    wtime_engine_delete(load(h+D_ENGINE));
    release(h);
}

fn dd_link(l: u64, callback_ptr: u64, group: const u8[:], name: const u8[:], params: const u8[:], results: u64, id: u64) -> bool {
    let scalar: u8[1] = [0];
    let e = wtime_linker_define_func(l,address(group),address(name),address(params),params.len as u64,
        address(scalar),results,callback_ptr,id,0);
    if e == 0 { return true; }
    wtime_error_delete(e);
    return false;
}

fn dd_engine() -> u64 {
    let cfg = wtime_config_new();
    if cfg == 0 { return 0; }
    wtime_config_consume_fuel(cfg,1);
    wtime_config_epoch_interruption(cfg,1);
    wtime_config_cont_stack_size(cfg,262144);
    let eng = wtime_engine_new(cfg,0);
    wtime_config_delete(cfg);
    return eng;
}

fn dd_linker(eng: u64, cb: u64) -> u64 {
    let l = wtime_linker_new(eng,0);
    if l == 0 { return 0; }
    let wasi = "wasi_snapshot_preview1\x00";
    let i: u8[4] = [0;4];
    let clock: u8[3] = [0,1,0];
    if !dd_link(l,cb,wasi,"fd_write\x00",i,1,1) || !dd_link(l,cb,wasi,"proc_exit\x00",i[..1],0,2)
        || !dd_link(l,cb,wasi,"clock_time_get\x00",clock,1,3) || !dd_link(l,cb,"dd\x00","bridge_read\x00",i[..2],0,4) {
        wtime_linker_delete(l);
        return 0;
    }
    return l;
}

fn dd_open(peer: u64, image: bool, tag: u64, cb: u64, data: u64, len: u64) -> i64 {
    let eng = if peer != 0 { load(peer+D_ENGINE) } else { dd_engine() };
    if eng == 0 { return 0; }
    if peer != 0 { retain_engine(eng); }
    let h = alloc(D_PROCESS_SIZE);
    if h == 0 { wtime_engine_delete(eng); return 0; }
    save(h+D_ENGINE,eng);
    save(h+D_TAG,tag);
    let l = dd_linker(eng,cb);
    save(h+D_LINKER,l);
    if l == 0 { dd_close(h); return 0; }
    // Only the immutable machine image crosses library boundaries. The
    // originating template is retained under the host lifetime lock.
    let mod = if peer != 0 { load(peer+D_MODULE) } else if image {
        wtime_module_deserialize(eng,data,len,0)
    } else { dd_module(eng,data,len) };
    if peer != 0 { retain_module(mod); }
    if mod == 0 { dd_close(h); return 0; }
    save(h+D_MODULE,mod);
    return h as i64;
}

fn dd_reset(h: u64, fuel: u64, pages: u64, interrupt: u64, owner: u64) -> i64 {
    if load(h+D_SHELL) != 0 { return shell_resume(h,fuel,pages,interrupt,owner); }
    dd_drop_instance(h);
    let s = wtime_store_new(load(h+D_ENGINE),0);
    if s == 0 { return -1; }
    save(h+D_STORE,s);
    save(s+BALANCE,fuel);
    let instance = wtime_linker_instantiate(load(h+D_LINKER),s,load(h+D_MODULE),0);
    if instance == 0 { return -1; }
    save(h+D_INSTANCE,instance);
    let f = load(load(instance+8)+FRAME);
    if interrupt != 0 { save(f+(wwasi::CTX as u64)+216,interrupt); }
    if load(f+MEM_MAX) > pages { save(f+MEM_MAX,pages); }
    return 0;
}

// ABI 5 exits on imports (-1), memory growth (-2), stack switching (-3)
// and collection (-4). Only the exported bridge tag escapes to the server.
// A paused fiber still owns its stack. Return before fiber_transition would
// search for a Wasm parent handler and report an unhandled suspension.
fn dd_enter(h: u64, slot: u64, f: u64, words: u64, resume: u64) -> i64 {
    var status = enter(f,resume);
    while status == -2 {
        save(f+336,grow(f,slot));
        status = enter(f,1);
    }
    if status == -1 {
        let bindings = load(slot+BINDINGS);
        let idx = load(f+264);
        if bindings == 0 || idx >= load(bindings) { return 1; }
        let def = load(bindings+8+8*idx);
        let n = load(def+PARAMS);
        if n > 7 { return 1; }
        native_copy(words+8,load(f+272),n*8);
        if load(def+RESULTS) > 0 { save(load(f+280),0); }
        save(h+D_RESUME,load(def+USER));
        return 0;
    }
    if status == -3 && load(f+272) == 5 && load(f+280) == load(h+D_TAG) {
        // Read the seven bridge arguments in place. Apply fiber_data's
        // full payload bounds before skipping the continuation handle.
        let payload = load(f+488);
        let count = load(f+496);
        let floor = load(f+(wwasi::CTX as u64)+40);
        let top = load(f+288);
        if count < 8 || count > 8192 || payload < floor || payload > top ||
            top-payload < count*8 { return 1; }
        native_copy(words+8,payload+8,56);
        save(h+D_RESUME,guest::BRIDGE as u64);
        return 0;
    }
    return status;
}

// Do not deserialize and repack the fiber store for a plain host call.
// Only Wasm's own stack switches, unwinding and collection need it.
fn dd_drive(h: u64, slot: u64, f: u64, words: u64, initial: i64) -> i64 {
    let eng = load(h+D_ENGINE);
    fn drive(fs: wwasi::FiberStore&) -> i64 {
        var root = load(h+D_ROOT) as! i64;
        var current = load(h+D_CURRENT) as! i64;
        var header: u8[>..] = [];
        header.resize(wwasi::CTX+152,0);
        var status = initial;
        while true {
            var resume: i64 = 1;
            if load(h+D_RESUME) != 0 {
                save(h+D_ROOT,root as! u64);
                save(h+D_CURRENT,current as! u64);
                return 0;
            } else if status == -4 {
                save(f+336,collect_guest(slot,f,fs));
            } else if status == -3 || current != root {
                copy_in(f,header);
                read_stack_pool(eng,fs.pool);
                // Keep all 256 KiB child stacks plus ABI buffers within 16 MiB.
                fs.pool.limit = 16777216 / (fs.pool.bytes + wwasi::FIBER_BUFFERS);
                resume = wwasi::fiber_transition(fs,header,0,header.len,root,current,status);
                write_stack_pool(eng,fs.pool);
                copy_out(f,header);
            } else {
                if root >= 0 { fs.stacks[root] = wwasi::Fiber {}; }
                return status;
            }
            status = dd_enter(h,slot,f,words,resume as u64);
        }
        return 1;
    }
    // A KV or Memory call can yield and resume with the same set of
    // fibers. Reuse the slot's private mapping when the new image fits.
    // The pinned wtime allocator maps and unmaps on each replacement.
    let ptr = slot+FIBERS;
    let image = load(ptr);
    if image == 0 { return empty_fibers(drive); }
    fn persist(fs: wwasi::FiberStore&) -> i64 {
        let status = drive(fs);
        var bytes: u8[>..] = [];
        fiber_bytes(fs,bytes);
        var dst = image;
        if bytes.len as u64 > load(image) {
            dst = alloc(bytes.len as u64);
            release(image);
            save(ptr,dst);
            if dst == 0 {
                read_stack_pool(eng,fs.pool);
                wwasi::release_fibers(fs);
                write_stack_pool(eng,fs.pool);
                return 12;
            }
        }
        copy_out(dst,bytes);
        return status;
    }
    return read_fibers(image,persist);
}

let FUEL_RESERVE: u64 = 744; // CTX+waot::FUEL_RESERVE

fn dd_start(h: u64, f: u64, name: const u8[:], np: u64, a: u64, b: u64, fuel: u64) -> bool {
    let ex = lookup_export(load(h+D_MODULE),name,true);
    if ex == 0 || load(ex+32) != np || load(ex+40) != 1 || load(h+D_RESUME) != 0 { return false; }
    save(h+D_ROOT,0xffffffffffffffff);
    save(h+D_CURRENT,0xffffffffffffffff);
    save(h+D_ARGS,a);
    save(h+D_ARGS+8,b);
    save(f+296,load(ex+16));
    save(f+312,load(ex+24));
    save(f+320,h+D_ARGS);
    save(f+328,h+D_RESULT);
    // Compiled code takes the rest in slices, see store_fuel_more.
    let slice = if fuel < (waot::FUEL_SLICE as u64) { fuel } else { waot::FUEL_SLICE as u64 };
    save(f+232,slice);
    save(f+FUEL_RESERVE,fuel-slice);
    return true;
}

// Enter the guest for one export or resume a suspended call.
fn dd_call(h: u64, slot: u64, f: u64, op: i64, a: u64, b: u64, data: u64) -> i64 {
    if op == guest::RESUME {
        let event = load(h+D_RESUME);
        if event == 0 { return -1; }
        if event == guest::BRIDGE { save(load(f+488)+8,a); }
        save(h+D_RESUME,0);
        save(f+336,0);
    } else {
        let fuel = load(data);
        if fuel == 0 { return guest::FUEL; }
        let name = if op == guest::INIT { "dd_init" } else if op == guest::ALLOC { "dd_alloc" }
            else if op == guest::FETCH { "dd_fetch" } else if op == guest::RESULT { "dd_result" } else { "dd_state" };
        let np: u64 = if op == guest::INIT { 0 } else if op == guest::FETCH { 2 } else { 1 };
        if !dd_start(h,f,name,np,a,b,fuel) { return -1; }
    }
    var status = dd_enter(h,slot,f,data,if op == guest::RESUME { 1 } else { 0 });
    // A second host yield before another stack switch leaves the saved
    // fiber chain intact (for example bridge_read after a storage reply).
    if load(h+D_RESUME) == 0 && (status < 0 || load(h+D_ROOT) != 0xffffffffffffffff) {
        status = dd_drive(h,slot,f,data,status);
    }
    if status == 0x7fff0004 { return guest::FUEL; }
    if status != 0 { return guest::TRAP; }
    let slice = load(f+232);
    save(data,(if slice > 0x7fffffffffffffff { 0 } else { slice })+load(f+FUEL_RESERVE));
    if load(h+D_RESUME) != 0 { return load(h+D_RESUME) as i64; }
    save(data+8,load(h+D_RESULT));
    return 0;
}

export fn dd_dispatch(h: u64, op: i64, a: u64, b: u64, data: u64, len: u64) -> i64 {
    if op == guest::OPEN { return dd_open(h,false,a,b,data,len); }
    if op == guest::OPEN_IMAGE {
        if h == 0 { return dd_open(0,true,a,b,data,len); }
        let mod = load(h+D_MODULE);
        return dd_open(0,true,a,b,load(mod+IMAGE),load(mod+IMAGE_SIZE));
    }
    // The compiler process exports only immutable module bytes. Never
    // persist a Store, live worker heap or process-local handle.
    if op == guest::COPY_IMAGE {
        let mod = load(h+D_MODULE);
        let size = load(mod+IMAGE_SIZE);
        if len == 0 { return size as i64; }
        if len != size { return -1; }
        native_copy(data,load(mod+IMAGE),size);
        return 0;
    }
    if op == guest::PARK { return park_build(h,a,b); }
    if op == guest::PARK_IMAGE {
        if load(h+D_IMAGE) == 0 || len != load(h+D_SIZE) { return -1; }
        native_copy(data,load(h+D_IMAGE),len);
        return 0;
    }
    if op == guest::PARK_LOAD { return park_load(a,b,data,len); }
    if op == guest::PARK_UNLOAD { park_unload(h); return 0; }
    if op == guest::PARK_OPEN { return shell_open(h) as i64; }
    if op == guest::PARK_CLEAR { return if load(h+D_SHELL) != 0 && shell_clear(h) { 0 } else { -1 }; }
    if op == guest::PAUSE_LAYOUT { return pause_layout(h,data); }
    if op == guest::CODE_RANGE {
        let mod = load(h+D_MODULE);
        save(data,load(mod+CODE)+load(mod+MOD_RX));
        save(data+8,load(mod+CODE)+load(mod+MOD_END));
        return 0;
    }
    if op == guest::PAUSE_WAKE { pause_wake(h,a); return 0; }
    if op == guest::REGISTERS { registers = a != 0; return 0; }
    if op == guest::BODIES_LOAD { return dd_bodies_load(data,len); }
    if op == guest::BODIES_SAVE { return dd_bodies_save(data,len); }
    if op == guest::CLOSE { dd_close(h); return 0; }
    if op == guest::RESET { return dd_reset(h,a,b,data,len); }
    let slot = load(load(h+D_INSTANCE)+8);
    let f = load(slot+FRAME);
    let mem = load(slot+MEMORY);
    let size = load(f+MEM_BYTES);
    if op == guest::READ || op == guest::WRITE {
        if a > size || len > size-a { return -1; }
        if len > 0 {
            if op == guest::READ { native_copy(data,mem+a,len); }
            else { native_copy(mem+a,data,len); }
        }
        return 0;
    }
    if op == guest::CAN_REUSE {
        let fibers = load(slot+FIBERS);
        if fibers != 0 && load(fibers+FIBER_STATE) != 0 { return -1; }
        // ABI 5 allocates a linked list of 64 KiB exception slabs. A caught
        // throw leaves the first slab allocated even after a normal return.
        // Keep it with its owning warm instance, including its cursor and
        // any live exception references. Retire on growth to a second slab.
        let slab = load(f+464);
        return if slab != 0 && load(slab) != 0 { -1 } else { 0 };
    }
    if len != 64 { return -1; }
    return dd_call(h,slot,f,op,a,b,data);
}
