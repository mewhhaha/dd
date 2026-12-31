// The event loop lends a warm lane an authorized row and a read-only
// observer. Only the event loop submits SQL jobs or grants write access.
import std;
import sqlite.host;
import runtime.notify;

struct StorageToken {
    // A process lane offers a KV shard generation or a Memory lookup ID.
    cache_id: i64 = 0,
    reuse: bool = false, // Only an explicit acknowledgement omits the value.
    observer: i64 = -1,
    version: i64 = -1,  // SQLite data_version sampled before the lookup
    expected: i64 = -1, // entity revision for read-only Memory snapshots
    missing: bool = false, // The KV key had no value at this version.
}

struct StorageRow {
    token: StorageToken = StorageToken {},
    binding_len: i64 = 0,
    key_end: i64 = 0,
    query_len: i64 = 0,
    bytes: u8[>..] = [],
}

fn remember_row(row: StorageRow&, token: StorageToken, query: const u8[:],
    binding_len: i64, key_end: i64, value: const u8[:]) {
    if token.observer < 0 || query.len + value.len > 16384 { return; }
    row.token = token;
    row.binding_len = binding_len;
    row.key_end = key_end;
    row.query_len = query.len;
    row.bytes.clear();
    row.bytes.append(query);
    row.bytes.append(value);
}

fn release_point(db: i64) {
    if sql_memory_unpin(db) != 0 { dd_notify(); }
}

// Check all boundaries as well as bytes. In particular a Memory query
// contains the entity followed by the command byte and the item key.
fn read_local_row(row: const StorageRow&, query: const u8[:], binding_len: i64,
    key_end: i64, reply: u8[>..]&) -> bool {
    let db = row.token.observer;
    if db < 0 || row.binding_len != binding_len || row.key_end != key_end ||
        row.query_len != query.len || row.bytes[..row.query_len] != query { return false; }
    let point = row.token.expected >= 0;
    if point && sql_memory_try_pin(db) == 0 { return false; }
    if sql_version(db) != row.token.version {
        if point { release_point(db); }
        return false;
    }
    reply.append(row.bytes[row.query_len..]);
    return true;
}

// Keep a small working set, including keys that were found to be absent.
// One slot alone misses on every alternating read. Clear the arena as a
// unit when full, so invalidating a deployment never retains an old index.
const KV_ROWS: i64 = 32;
const KV_ROW_BYTES: i64 = 32768;
struct KvEntry {
    token: StorageToken = StorageToken {},
    start: i64 = 0, split: i64 = 0, end: i64 = 0,
    binding_len: i64 = 0,
}
struct KvRows {
    entries: KvEntry[32] = [KvEntry {}; 32],
    count: i64 = 0,
    bytes: u8[>..] = [],
}

fn remember_kv(rows: KvRows&, token: StorageToken, query: const u8[:],
    binding_len: i64, value: const u8[:]) {
    let size = query.len + value.len;
    if (token.observer < 0 && token.cache_id == 0) || size > 16384 { return; }
    if rows.count == KV_ROWS || rows.bytes.len + size > KV_ROW_BYTES {
        rows.count = 0;
        rows.bytes.clear();
    }
    let start = rows.bytes.len;
    rows.entries[rows.count] = KvEntry { token, start, start + query.len, start + size, binding_len };
    rows.count += 1;
    rows.bytes.append(query);
    rows.bytes.append(value);
}

fn find_kv(rows: const KvRows&, query: const u8[:], binding_len: i64) -> i64 {
    for i in rows.count {
        let index = rows.count - i - 1;
        let row = rows.entries[index];
        if row.binding_len == binding_len && rows.bytes[row.start..row.split] == query { return index; }
    }
    return -1;
}

fn read_local_kv(rows: const KvRows&, query: const u8[:], binding_len: i64, reply: u8[>..]&, missing: bool&) -> bool {
    let index = find_kv(rows,query,binding_len);
    if index < 0 { return false; }
    let row = rows.entries[index];
    if row.token.observer < 0 || sql_version(row.token.observer) != row.token.version { return false; }
    missing = row.token.missing;
    reply.append(rows.bytes[row.split..row.end]);
    return true;
}
