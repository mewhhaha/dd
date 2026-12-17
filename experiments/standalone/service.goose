fn stop_sync_executor() {
    if script_threads[SYNC_LANE] < 0 { return; }
    let stop = ScriptTask { key: -1, .. };
    script_send(SYNC_LANE,stop);
    thread_wait(script_threads[SYNC_LANE]);
    script_threads[SYNC_LANE] = -1;
    script_keys[SYNC_LANE] = 0;
}

// A cold service call cannot replace the snapshots of running cores.
// Give just the synchronous child one extra template at fork. Its local
// registry owns that copy until the process exits. No pointer crosses IPC.
fn start_service_executor(key: i64, native: i64, tag: u64) {
    assert(native > 0 && script_threads[SYNC_LANE] < 0);
    inherited[SCRIPT_MODULES] = Template { key,native,tag };
    script_threads[SYNC_LANE] = thread_spawn(script_thread,SYNC_LANE);
    inherited[SCRIPT_MODULES] = Template {};
    dd_guest_close(native);
    script_keys[SYNC_LANE] = key;
    script_cache.native_loads += 1;
}
