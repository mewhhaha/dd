// The event loop lends a warm lane an authorized row and a read-only
// observer. Only the event loop submits SQL jobs or grants write access.
import std;
import sqlite.host;
import runtime.notify;

struct StorageToken {
    point_id: i64 = 0, // Process lanes can offer a cached value for scheduler validation.
    observer: i64 = -1,
    version: i64 = -1,  // SQLite data_version sampled before the lookup
    expected: i64 = -1, // entity revision for read-only Memory snapshots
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

// Keep a small working set under the original 16 KiB KV budget.
// One slot alone misses on every alternating read. Clear the arena as a
// unit when full, so invalidating a deployment never retains an old index.
struct KvEntry {
    token: StorageToken = StorageToken {},
    start: i64 = 0, split: i64 = 0, end: i64 = 0,
    binding_len: i64 = 0,
}
struct KvRows {
    entries: KvEntry[8] = [KvEntry {}; 8],
    count: i64 = 0,
    bytes: u8[>..] = [],
}

fn remember_kv(rows: KvRows&, token: StorageToken, query: const u8[:],
    binding_len: i64, value: const u8[:]) {
    let size = query.len + value.len;
    if token.observer < 0 || size > 16384 { return; }
    if rows.count == 8 || rows.bytes.len + size > 16384 {
        rows.count = 0;
        rows.bytes.clear();
    }
    let start = rows.bytes.len;
    rows.entries[rows.count] = KvEntry { token, start, start + query.len, start + size, binding_len };
    rows.count += 1;
    rows.bytes.append(query);
    rows.bytes.append(value);
}

fn read_local_kv(rows: const KvRows&, query: const u8[:], binding_len: i64, reply: u8[>..]&) -> bool {
    for i in rows.count {
        let row = rows.entries[rows.count - i - 1];
        if row.binding_len != binding_len || rows.bytes[row.start..row.split] != query { continue; }
        if sql_version(row.token.observer) != row.token.version { return false; }
        reply.append(rows.bytes[row.split..row.end]);
        return true;
    }
    return false;
}
