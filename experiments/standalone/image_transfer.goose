// The event loop serializes publication after draining active requests.
// The compiler and synchronous validation worker never share this mailbox.
const SCRIPTW_INSTALL: i64 = -3;
const SCRIPTW_DISCARD: i64 = -4;
const IMAGE_TIMEOUT_NS: i64 = 2000000000;
extern fn dd_image_target(id: i64);
extern fn dd_image_watch(id: i64, serial: i64) -> i64;
extern fn dd_image_write(bytes: const u8[:]) -> i64;
extern fn dd_image_read(bytes: u8[:], id: i64, serial: i64) -> i64;
extern fn dd_image_ack(id: i64, serial: i64, accepted: i64);
extern fn dd_image_wait(id: i64, serial: i64, remaining: i64) -> i64;
extern fn dd_image_finish(id: i64, cancel: i64) -> i64;

var image_serial: i64 = 1;
var image_failed: bool = false;

fn watch_executors() {
    image_failed = false;
    image_serial += 1;
    for id in core_threads {
        if id >= 0 { assert(dd_image_watch(id,image_serial) == 0); }
    }
}

fn release_executor(core: i64, cancel: bool) {
    let id = core_threads[core];
    if dd_image_finish(id,if cancel { 1 } else { 0 }) == 0 { return; }
    thread_wait(id);
    core_threads[core] = -1;
    for lane in SYNC_LANE {
        if script_owners[lane] != core { continue; }
        script_keys[lane] = 0;
        script_owners[lane] = -1;
    }
}

// Until publication the parent still owns the previous cache. Each child
// has one spare template slot, so an unsuccessful transfer cannot evict
// any of those modules. A newly forked core inherits the published set.
fn distribute_template(key: i64, tag: u64, image: const u8[:]) -> bool {
    var count: i64 = 0;
    for id in core_threads { if id >= 0 { count += 1; } }
    if count == 0 { return true; }
    if dd_image_write(image) != 0 { return false; }
    var task = ScriptTask { key:SCRIPTW_INSTALL, status:key, code_len:image.len, .. };
    put_i64_le(task.data,image_serial);
    put_i64_le(task.data,tag as! i64);
    for entry in script_cache.modules { put_i64_le(task.data,entry.key); }
    let deadline = clock_ns()+IMAGE_TIMEOUT_NS;
    var sent: bool[8] = [false;8];
    for id,core in core_threads {
        if id < 0 { continue; }
        task.native = id;
        dd_image_target(id);
        sent[core] = try_core_send(core,task);
    }
    var ok = true;
    for id,core in core_threads {
        if id < 0 { continue; }
        // The guest clock is relative to startup. The runner measures the
        // remaining duration on its own monotonic clock.
        let result = if sent[core] { dd_image_wait(id,image_serial,deadline-clock_ns()) } else { -1 };
        if result < 0 { release_executor(core,true); }
        if result != 1 { ok = false; }
    }
    if !ok {
        // The inbox orders cleanup before the next request or deployment.
        let discard = ScriptTask { key:SCRIPTW_DISCARD, status:key, .. };
        for id,core in core_threads {
            if id < 0 { continue; }
            dd_image_target(id);
            if !try_core_send(core,discard) { release_executor(core,true); }
        }
    }
    return ok;
}

fn discard_template(key: i64) {
    for i in inherited.len {
        if inherited[i].key == key {
            dd_guest_close(inherited[i].native);
            inherited[i] = Template {};
        }
    }
}

fn receive_template(task: const ScriptTask&) {
    let data = task.data[..];
    let serial = get_i64_le(data,0);
    let tag = get_i64_le(data,8) as! u64;
    var image: u8[>..] = [];
    image.resize(task.code_len,0);
    // The host checks both the worker generation and transfer serial.
    if dd_image_read(image[..],task.native,serial) != 0 { return; }
    var slot: i64 = -1;
    for i in inherited.len {
        let old = inherited[i].key;
        var keep = false;
        for j in 2..data.len/8 {
            if get_i64_le(data,j*8) == old { keep = true; break; }
        }
        if keep { continue; }
        dd_guest_close(inherited[i].native);
        inherited[i] = Template {};
        slot = i;
    }
    let native = if slot < 0 { 0 } else { dd_guest_open(0,tag,image[..],0,1) };
    if native > 0 { inherited[slot] = Template { task.status,native,tag }; }
    dd_image_ack(task.native,serial,if native > 0 { 1 } else { 0 });
}
