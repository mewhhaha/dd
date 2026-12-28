"""Keep compiled templates in the standalone server instead of parked workers.

Parked workers share one file mapping between threads. Standalone executors are
separate processes that inherit compiled templates, and their provider checks
every guest entry point it binds.
"""
from event_loop import cut, replace

NO_PAUSE = """import scriptw.host;

fn script_pause_open(dir: const u8[:], keep_ms: i64) {}
fn script_pause_count(which: i64) -> i64 { return 0; }
fn script_paused_core(key: i64) -> i64 { return -1; }
fn script_take_paused(key: i64, core: i64) -> i64 { return 0; }
fn script_hold(lane: i64) -> bool { return false; }
fn script_forget_paused(key: i64) {}
fn script_expire_paused() {}
fn script_close_paused() {}
fn time_native(native: i64, ns: i64, fresh: i64) {}
fn native_words(io: const ScriptIO&) -> u64[3] { return [0;3]; }
fn leave_native(native: i64, pause: bool, words: const u64[:]) { dd_guest_close(native); }
"""


def unpark(src):
    path = src/"guest/driver.goose"
    code = replace(path.read_text(), "import guest.park;\n", "")
    code = replace(code, "    if load(h+D_SHELL) != 0 { shell_close(h); return; }\n", "")
    code = replace(code, "    if load(h+D_SHELL) != 0 { return shell_resume(h,fuel,pages,interrupt,owner); }\n", "")
    code = cut(code, "    if op == guest::PARK {", "    if op == guest::CLOSE {")
    # Its compiler runs in a thread of the server, which cannot hold a session.
    code = replace(code, "import guest.compile;\n", "")
    code = replace(code, "dd_module(eng,data,len)", "wtime_module_new(eng,data,len,0)")
    path.write_text(code)
    (src/"guest/compile.goose").unlink()
    (src/"guest/park.goose").unlink()
    path = src/"guest/abi.goose"
    # The provider still names these operations. No caller issues them.
    path.write_text(path.read_text() + "\nconst SNAPSHOT: i64 = 5;\nconst RESTORE: i64 = 6;\n")

    path = src/"dd_artifact.goose"
    code = replace(path.read_text(), ", runtime: const u8[:]) -> bool {", ") -> bool {")
    code = cut(code, "    if native != 0 && runtime.len > 0 { save_runtime_memory(",
               "    put_u32_le(out,bytes.len as! u32);")
    path.write_text(code)
    path = src/"dd_worker.goose"
    code = replace(path.read_text(), "    dd_guest_preload();\n", "")
    path.write_text(replace(code, "    if !in_memory { scriptw_prepare_bodies(); }\n", ""))

    # Executors are processes, so idle instances cannot move between them.
    (src/"scriptw/pause.goose").write_text(NO_PAUSE)

    path = src/"scriptw/host.goose"
    code = cut(path.read_text(), "extern fn dd_guest_parked(", "extern fn dd_guest_read(")
    code = cut(code, "    let parked = dd_guest_parked(native);", "    if parked { script_cache.parked += 1; }",
               """    let parked = false;
    while script_cache.modules.len >= SCRIPT_MODULES ||
        script_cache.bytes.len + script_cache.mapped_bytes + cost > SCRIPT_CODE_LIMIT {
        var oldest: i64 = 0;
        for i in script_cache.modules.len {
            if script_cache.modules[i].used < script_cache.modules[oldest].used { oldest = i; }
        }
        script_remove(oldest);
    }
""")
    # A process keeps one instance per lane, so evict before replacing it.
    code = cut(code, "    var previous: i64 = 0;\n", "    if task.key > 0 {")
    code = cut(code, "        if task.native != 0 {\n            // Tear down", "        io.warm = task.warm;",
               "        if task.native != 0 { io.native = task.native; }\n")
    if code.count("leave_native(previous,task.pause,words);\n") != 2:
        raise ValueError("review lane replacement")
    code = code.replace("        leave_native(previous,task.pause,words);\n", "")
    code = replace(code, "    leave_native(previous,task.pause,words);\n", "")
    code = replace(code, "        dd_guest_clear(io.native);\n", "")
    code = cut(code, "            if script_owners[lane] < 0 || script_owners[lane] != core {", "            script_owners[lane] = core;",
               "            script_evict(lane);\n")
    path.write_text(code)
