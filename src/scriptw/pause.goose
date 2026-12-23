// Idle native instances whose memory waits on disk. Only the event loop
// touches this list. The instance itself belongs to one core thread, which
// saves, restores and closes it in the order of its inbox.
import std;
import scriptw.host;

extern fn dd_pause_open(dir: const u8[:]) -> bool = "dd_pause_open";
extern fn dd_guest_pausable(h: i64) -> bool = "dd_guest_pausable";
extern fn dd_guest_pause(h: i64, words: const u64[:]) = "dd_guest_pause";
extern fn dd_guest_wake(h: i64, lane: i64, words: u64[:]) -> bool = "dd_guest_wake";
extern fn dd_pause_settle() = "dd_pause_settle";
extern fn dd_guest_spent(h: i64) -> bool = "dd_guest_spent";
extern fn dd_guest_timed(h: i64, ns: i64, fresh: i64) = "dd_guest_timed";
extern fn dd_pause_count(which: i64) -> i64 = "dd_pause_count";

const PAUSED_LIMIT: i64 = 1024;

struct PausedInstance { key: i64, native: i64, core: i64, since: i64 }
root struct PausedList {
    // Zero until the data directory is known, so nothing is paused before.
    keep_ms: i64 = 0,
    swept: i64 = 0,
    list: PausedInstance[>..] = [],
}

var script_paused = PausedList {};

fn script_drop_paused(index: i64) {
    let entry = script_paused.list[index];
    let drop = ScriptTask { lane: entry.core, key: SCRIPTW_DROP, native: entry.native, .. };
    core_send(entry.core,drop);
    remove_at(script_paused.list,index);
}

fn script_forget_paused(key: i64) {
    var i: i64 = 0;
    while i < script_paused.list.len {
        if script_paused.list[i].key == key { script_drop_paused(i); } else { i += 1; }
    }
}

fn script_pause_open(dir: const u8[:], keep_ms: i64) {
    if keep_ms > 0 && dir.len > 0 && dd_pause_open(dir) { script_paused.keep_ms = keep_ms; }
}

// 0 instances paused so far, 1 woken so far, 2 bytes on disk, 3 paused now
fn script_pause_count(which: i64) -> i64 {
    return if which == 3 { script_paused.list.len } else { dd_pause_count(which) };
}

fn time_native(native: i64, ns: i64, fresh: i64) { dd_guest_timed(native,ns,fresh); }

// What a paused instance needs besides its memory. A budget of zero means
// that it cannot serve another request.
fn native_words(io: const ScriptIO&) -> u64[3] {
    return [io.budget,io.uses as! u64,io.origin_ns as! u64];
}

// A core is done with a lane's previous instance.
fn leave_native(native: i64, pause: bool, words: const u64[:]) {
    if pause { dd_guest_pause(native,words); } else { dd_guest_close(native); }
    dd_pause_settle();
}

// The core that holds an instance of this deployment, or -1.
fn script_paused_core(key: i64) -> i64 {
    for entry in script_paused.list { if entry.key == key { return entry.core; } }
    return -1;
}

fn script_take_paused(key: i64, core: i64) -> i64 {
    var i = script_paused.list.len - 1;
    while i >= 0 {
        let entry = script_paused.list[i];
        if entry.key == key && entry.core == core {
            remove_at(script_paused.list,i);
            return entry.native;
        }
        i -= 1;
    }
    return 0;
}

// Take over a lane's idle instance. The next message to its core must tell
// the core to pause it.
fn script_hold(lane: i64) -> bool {
    let core = script_owners[lane];
    let native = script_natives[lane];
    if script_paused.keep_ms == 0 || core < 0 || lane == SYNC_LANE || native == 0 ||
        script_keys[lane] <= 0 || !dd_guest_pausable(native) { return false; }
    if script_paused.list.len >= PAUSED_LIMIT { script_drop_paused(0); }
    script_paused.list.push(PausedInstance { script_keys[lane], native, core, clock_ns() });
    return true;
}

// Entries are in the order in which they were paused.
fn script_expire_paused() {
    let now = clock_ns();
    if script_paused.list.len == 0 || now - script_paused.swept < 100000000 { return; }
    script_paused.swept = now;
    while script_paused.list.len > 0 && now - script_paused.list[0].since > script_paused.keep_ms * 1000000 {
        script_drop_paused(0);
    }
    var i: i64 = 0;
    while i < script_paused.list.len {
        // The core could not save it, for example because the disk is full.
        if dd_guest_spent(script_paused.list[i].native) { script_drop_paused(i); } else { i += 1; }
    }
}

fn script_close_paused() {
    for entry in script_paused.list { dd_guest_close(entry.native); }
    script_paused.list.clear();
}
