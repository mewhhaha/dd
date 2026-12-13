// Measure Goose + the local Turso adapter independently of HTTP and Scriptw.
import std;
import os;
import dd_common;
import dd_storage;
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
    let latest = store.shard_versions[idx];
    if latest != before + writes { return false; }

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
