// Measure Goose + the local Turso adapter independently of HTTP and Scriptw.
import std;
import os;
import dd_common;
import dd_storage;
import turso.host;
import platform.process;

var store = DdStorage {};
const VALUE: const u8[:] = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";

fn report(label: const u8[:], start: i64, operations: i64) {
    let elapsed = clock_ns() - start;
    var line: u8[>..] = [];
    format(line, label, ": ", operations, " operations, ", elapsed / operations, " ns/op\n");
    write_stdout(line[..]);
}

fn benchmark() -> bool {
    if !storage_init(store, "", true) { return false; }
    if !state_kv_put(store, "worker", "STORE", "key", VALUE, "text") { return false; }
    var value: u8[>..] = [];
    var encoding: u8[>..] = [];
    let reads = 12000;
    let writes = 3000;
    let start = clock_ns();
    for _ in reads {
        value.clear();
        encoding.clear();
        let rc = state_kv_get(store, "worker", "STORE", "key", value, encoding);
        if rc != 1 || value[..] != VALUE || encoding[..] != "text" { return false; }
    }
    report("in-memory KV get", start, reads);
    let idx = state_shard_index("worker", "STORE", "key");
    let before = store.shard_versions[idx];
    let write_start = clock_ns();
    for _ in writes {
        if !state_kv_put(store, "worker", "STORE", "key", VALUE, "text") { return false; }
    }
    report("in-memory KV put", write_start, writes);
    if store.shard_versions[idx] != before + writes { return false; }

    let grouped_start = clock_ns();
    for _ in (writes / 8) {
        var batch = kv_group_begin(store, idx);
        for _ in 8 {
            // Charge the same per-key routing cost as the HTTP scheduler.
            if state_shard_index("worker", "STORE", "key") != idx { return false; }
            kv_group_write(store, batch, "worker", "STORE", "key", VALUE, "text", false);
        }
        if !kv_group_finish(store, batch) { return false; }
    }
    report("in-memory KV put (8 per commit)", grouped_start, writes);
    let latest = store.shard_versions[idx];
    if latest != before + writes * 2 || store.group_commits != writes / 8 { return false; }

    // A group with a failed second write must roll back the first write
    // and its version update. Inject a conflict inside this temporary DB.
    let commands = store.committed_commands;
    var group = kv_group_begin(store, idx);
    kv_group_write(store, group, "worker", "STORE", "key", "intermediate", "text", false);
    if group.failed { return false; }
    var params = SqlParams {};
    if dd_db_exec(group.db, "UPDATE worker_kv SET version = version + 100", sqlp_finish(params)) != 1 { return false; }
    kv_group_write(store, group, "worker", "STORE", "key", "", "json", true);
    if kv_group_finish(store, group) || store.committed_commands != commands { return false; }
    value.clear();
    encoding.clear();
    if state_kv_get(store, "worker", "STORE", "key", value, encoding) != 1 || value[..] != VALUE { return false; }

    // Simulate a writer whose local version predates another writer's commits.
    // A successful put must advance the persisted floor and replace the value.
    store.shard_versions[idx] = before;
    if !state_kv_put(store, "worker", "STORE", "key", "latest", "text") { return false; }
    value.clear();
    encoding.clear();
    return store.shard_versions[idx] > latest
        && state_kv_get(store, "worker", "STORE", "key", value, encoding) == 1
        && value[..] == "latest";
}

fn main() {
    if !benchmark() {
        write_stderr("KV value or version check failed\n");
        process::exit(1);
    }
}
