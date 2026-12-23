"""Keep compiled templates in the standalone server instead of parked workers.

Parked workers share one file mapping between threads. Standalone executors are
separate processes that inherit compiled templates, and their provider checks
every guest entry point it binds.
"""
from event_loop import cut, replace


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
    code = cut(path.read_text(), "    if native != 0 {\n        let size = dd_guest_step(native,guest::PARK,",
               "    put_u32_le(out,bytes.len as! u32);")
    path.write_text(code)
    path = src/"dd_worker.goose"
    code = replace(path.read_text(), "    dd_guest_preload();\n", "")
    path.write_text(replace(code, "    if !in_memory { scriptw_prepare_bodies(); }\n", ""))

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
    if code.count("dd_guest_close(previous);\n") != 2:
        raise ValueError("review lane replacement")
    code = code.replace("        dd_guest_close(previous);\n", "").replace("    dd_guest_close(previous);\n", "")
    code = replace(code, "        dd_guest_clear(io.native);\n", "")
    code = replace(code, "if script_owners[lane] < 0 || script_owners[lane] != core { script_evict(lane); }",
                   "script_evict(lane);")
    path.write_text(code)
