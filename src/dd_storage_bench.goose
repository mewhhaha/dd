// Measure Goose + the local SQLite adapter independently of HTTP and Scriptw.
import std;
import os;
import dd_common;
import dd_storage;
import sqlite.host;
import platform.process;
import platform.tcp;

var store = DdStorage {};
const VALUE: const u8[:] = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";

fn report(label: const u8[:], start: i64, operations: i64) {
    let elapsed = clock_ns() - start;
    var line: u8[>..] = [];
    format(line, label, ": ", operations, " operations, ", elapsed / operations, " ns/op\n");
    write_stdout(line[..]);
}

// A name collision on the last schema statement must leave no partial
// tables or floor. Removing it must allow a retry on the same connection.
fn check_schema_rollback(db: i64) -> bool {
    if dd_db_exec(db, "CREATE TABLE existing(id INTEGER)", "") < 0 ||
       dd_db_exec(db, "CREATE INDEX memory_outbox ON existing(id)", "") < 0 ||
       init_state_shard_schema(db) { return false; }
    var params = SqlParams {};
    var res = SqlResult {};
    sqlp_reset(params);
    return sql_query(db, "SELECT name FROM sqlite_schema WHERE type = 'table' AND name != 'existing'", params, res)
        && res.row_count == 0
        && dd_db_exec(db, "DROP INDEX memory_outbox", "") >= 0
        && init_state_shard_schema(db)
        && dd_db_exec(db, "UPDATE state_floor SET version = 42 WHERE singleton = 1", "") == 1
        && init_state_shard_schema(db)
        && sql_query(db, "SELECT version FROM state_floor WHERE singleton = 1", params, res)
        && res.row_count == 1 && sql_cell_i64(res, 0, 0) == 42;
}

// Exercise the asynchronous transaction path independently of HTTP. A
// stale second mutation must roll the entire batch and the floor back.
fn check_batch(db: i64, shard: i64, floor: i64) -> bool {
    var batch: u8[>..] = [];
    kv_batch_begin(batch, floor, 2);
    var p = SqlParams {};
    for _ in 2 {
        kv_params(p, "worker", "STORE", "key");
        // Use the same version twice to force a conflict on the second row.
        kv_write_params(p, "uncommitted", "text", false, 1);
        sql_batch_add(batch, KV_UPSERT_SQL, p);
    }
    kv_batch_end(batch);
    var poll = tcp::PollSet {};
    tcp::watch(poll, tcp::completion_fd(), false);
    if dd_db_submit(db, shard, 1, batch[..]) != 0 || tcp::wait(poll, 5000) <= 0 { return false; }
    var out: u8[>..] = [];
    var memory = MemoryResult {};
    if dd_db_poll(out, memory) != -2 - shard { return false; }
    var res = SqlResult {};
    sqlp_reset(p);
    if !sql_query(db, "SELECT version FROM state_floor WHERE singleton = 1", p, res)
        || res.row_count != 1 || sql_cell_i64(res, 0, 0) != floor { return false; }
    var enc: u8[>..] = [];
    return state_kv_get(store, "worker", "STORE", "key", out, enc) == 1 && out[..] == VALUE;
}

// Model another writer between the initial page and a lazy read. Neither
// a point lookup nor a prefix scan may observe the new revision.
fn check_memory_revision() -> bool {
    var reply: u8[>..] = [];
    var version: i64 = -1;
    let seed = "[{\"op\":\"put\",\"k\":\"a\"},{\"op\":\"put\",\"k\":\"b\"},{\"op\":\"put\",\"k\":\"c\"},{\"op\":\"put\",\"k\":\"d\"},{\"op\":\"put\",\"k\":\"z\",\"v\":\"old\"}]";
    if state_mem_commit(store, "worker", "M", "id", seed, false, "", "", "[]", reply, -1) != 1 { return false; }
    if !memory_step(store, "worker", "M", "id", "r", version, reply) || version < 0 { return false; }
    let writes = store.committed_commands;
    let shard = state_shard_index("worker", "M", "id");
    let floor = store.shard_versions[shard];
    for _ in 100 {
        if state_mem_commit(store, "worker", "M", "id", "[]", false, "", "", "[]", reply, version) != 1 { return false; }
        var observed = version;
        if !memory_step(store, "worker", "M", "id", "v", observed, reply) || observed != -1 { return false; }
    }
    if store.committed_commands != writes || store.shard_versions[shard] != floor
        || memory_version(store.shard_dbs[shard], "worker", "M", "id") != version { return false; }
    let change = "[{\"op\":\"put\",\"k\":\"z\",\"v\":\"new\"}]";
    if state_mem_commit(store, "worker", "M", "id", change, false, "", "", "[]", reply, -1) != 1 { return false; }
    reply.clear();
    if memory_step(store, "worker", "M", "id", "gz", version, reply) { return false; }
    if memory_step(store, "worker", "M", "id", "lz", version, reply) { return false; }
    if state_mem_commit(store, "worker", "M", "id", "[]", false, "", "", "[]", reply, version) != -1 { return false; }
    if memory_step(store, "worker", "M", "id", "v", version, reply) || version != -1 { return false; }
    return store.committed_commands == writes + 1 && reply.len == 0;
}

// Exercise a stale revision and a constraint failure after a row has
// already been written. Neither can consume a version or undo its peers.
fn check_memory_group() -> bool {
    let shard = state_shard_index("parallel", "ROOMS", "57");
    let db = ensure_state_shard(store, shard);
    if db < 0 { return false; }
    let floor = store.shard_versions[shard];
    if dd_db_exec(db, "CREATE TEMP TRIGGER reject_item BEFORE INSERT ON memory_meta WHEN NEW.entity_key = '118' BEGIN SELECT RAISE(ABORT, 'reject'); END", "") < 0 { return false; }
    var job = SqlJob { db: db, token: shard, write: true, floor: floor, group_count: 4, batch: [], .. };
    let command = "c{\"ops\":[{\"op\":\"put\",\"k\":\"n\",\"v\":\"1\"}],\"idem_key\":\"id\",\"idem_result\":\"ok\"}";
    for entity in ["57", "86", "118", "122"] {
        var args: u8[>..] = [];
        args.append("ROOMS");
        args.append(entity);
        args.append(command);
        add_memory_commit(job.batch, "parallel", args, 5, 5 + entity.len, if entity == "86" { 99 } else { 0 });
    }
    var rows: u8[>..] = [];
    var result = MemoryResult {};
    if dd_db_exec(db, "BEGIN IMMEDIATE", "") < 0 || !apply_memory_group(job, result, rows)
        || dd_db_exec(db, "COMMIT", "") < 0 { return false; }
    // A stale revision must be distinguishable from the failed SQL write.
    let conflict = "{\"conflict\":true}";
    if result.committed != 2 || result.floor != floor + 2 || rows.len != 20 + conflict.len
        || get_u32_le(rows, 6) != conflict.len || rows[10..10 + conflict.len] != conflict
        || get_u32_le(rows, 10 + conflict.len) != 0xffffffff { return false; }
    var params = SqlParams {};
    var res = SqlResult {};
    return memory_version(db, "parallel", "ROOMS", "57") == floor + 1
        && memory_version(db, "parallel", "ROOMS", "122") == floor + 2
        && sql_query(db, "SELECT COUNT(*) FROM memory_state WHERE worker = 'parallel'", params, res)
        && sql_cell_i64(res, 0, 0) == 2;
}

// Exercise the full admission limit, then a group in which an early
// rejection cancels its descendants and an independent object commits.
fn check_memory_chain() -> bool {
    let shard = state_shard_index("parallel", "ROOMS", "126");
    let db = ensure_state_shard(store, shard);
    if db < 0 { return false; }
    let floor = memory_version(db,"parallel","ROOMS","122");
    let command = "c{\"ops\":[{\"op\":\"put\",\"k\":\"n\",\"v\":\"1\"}],\"actions\":[],\"outbox\":[],\"idem_key\":\"\",\"idem_result\":\"\"}";
    for pass in 2 {
        var job = SqlJob { db: db, token: shard, write: true, group_count: 128, floor: floor + 128*pass, batch: [], .. };
        for i in job.group_count {
            var args: u8[>..] = [];
            args.append("ROOMS");
            let independent = pass == 1 && i == 127;
            args.append(if independent { "165" } else { "126" });
            args.append(command);
            // The first command of the second group has a stale revision.
            add_memory_commit(job.batch,"parallel",args,5,8,if independent || i == 0 { 0 } else { -1-i });
        }
        var rows: u8[>..] = [];
        var result = MemoryResult {};
        if dd_db_exec(db,"BEGIN IMMEDIATE","") < 0 || !apply_memory_group(job,result,rows)
            || dd_db_exec(db,"COMMIT","") < 0 { return false; }
        if result.committed != (if pass == 0 { 128 } else { 1 }) ||
           result.floor != floor + 128 + pass || result.revisions[127] != result.floor ||
           memory_version(db,"parallel","ROOMS","126") != floor + 128 { return false; }
    }
    return memory_version(db,"parallel","ROOMS","165") == floor + 129;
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

    if !check_batch(store.shard_dbs[idx], idx, latest) { return false; }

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
    let db = dd_db_open(":memory:");
    let schema_ok = db >= 0 && check_schema_rollback(db);
    if db >= 0 { dd_db_close(db); }
    let ok = schema_ok && benchmark() && check_memory_revision() && check_memory_group() && check_memory_chain();
    storage_close(store);
    if !ok {
        write_stderr("Storage value or version check failed\n");
        process::exit(1);
    }
}
