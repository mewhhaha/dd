// Retain the reader's scheduler token in the supervisor. The child sees
// only its usual authorized shard number, never a parent connection.
var read_slots: i64[4] = [-1; 4];

fn borrow_reader(st: const DdStorage&, shard: i64) -> i64 {
    if quarantined[shard] { return -1; }
    var readers = 0;
    for channel, i in sql_channels {
        if channel.shard == shard && read_slots[i] >= 0 { readers += 1; }
    }
    return if readers < 2 { available_sql_for(shard) } else { -1 };
}

fn release_reader(id: i64) {
    read_slots[id] = -1;
}

fn submit_reader(reader: i64, slot: i64, shard: i64, expected: i64, name_len: i64,
    binding: i64, end: i64, data: const u8[:]) -> bool {
    var msg = SqlJob { db: shard+1, token: shard, write: false, memory: true,
        expected: expected, name_len: name_len, binding_len: binding, key_end: end, batch: [], .. };
    msg.batch.append(data);
    assert(reader == available_sql_for(shard));
    if !submit_sql(msg) { return false; }
    read_slots[reader] = slot;
    return true;
}

// Persistent per-dispatcher shard connection pool (up to 8 open shards).
// Idle connections hold only shared WAL_DMS and DB locks (never WRITE, CKPT,
// or WAL_READ pins), so external SQLite writers and checkpoints proceed freely.
// Errors immediately evict and close the connection; shutdown closes all.
const SHARD_CACHE_SLOTS: i64 = 8;
struct CachedShard {
    shard: i64 = -1,
    db: i64 = 0,
    writable: bool = false,
    pending: bool = false,
    tick: i64 = 0,
}
var cached_shards: CachedShard[SHARD_CACHE_SLOTS] = [CachedShard {}; SHARD_CACHE_SLOTS];
var cached_shard_tick: i64 = 0;

fn acquire_cached_shard(shard: i64, writer: bool) -> i64 {
    cached_shard_tick += 1;
    var victim: i64 = 0;
    var empty: i64 = -1;
    for entry, i in cached_shards {
        if entry.shard == shard {
            if entry.db > 0 && ddsql::owner(entry.db) >= 0 && (!writer || entry.writable) {
                cached_shards[i].tick = cached_shard_tick;
                return entry.db;
            }
            if entry.db > 0 && ddsql::owner(entry.db) >= 0 { dd_db_close(entry.db); }
            let db = local_shard(shard, writer);
            if db > 0 {
                cached_shards[i] = CachedShard { shard: shard, db: db, writable: writer, tick: cached_shard_tick };
            } else {
                cached_shards[i] = CachedShard {};
            }
            return db;
        }
        if entry.shard < 0 && empty < 0 { empty = i; }
        if entry.tick < cached_shards[victim].tick { victim = i; }
    }
    let slot = if empty >= 0 { empty } else { victim };
    if cached_shards[slot].db > 0 && ddsql::owner(cached_shards[slot].db) >= 0 {
        if cached_shards[slot].pending { checkpoint_shard(cached_shards[slot].db,true); }
        if ddsql::owner(cached_shards[slot].db) >= 0 { dd_db_close(cached_shards[slot].db); }
    }
    let db = local_shard(shard, writer);
    if db > 0 {
        cached_shards[slot] = CachedShard { shard: shard, db: db, writable: writer, tick: cached_shard_tick };
    } else {
        cached_shards[slot] = CachedShard {};
    }
    return db;
}

fn evict_cached_shard(shard: i64) {
    for entry, i in cached_shards {
        if entry.shard == shard {
            if entry.db > 0 && ddsql::owner(entry.db) >= 0 { dd_db_close(entry.db); }
            cached_shards[i] = CachedShard {};
            return;
        }
    }
}

fn close_cached_shards() {
    for entry, i in cached_shards {
        if entry.db > 0 && ddsql::owner(entry.db) >= 0 { dd_db_close(entry.db); }
        cached_shards[i] = CachedShard {};
    }
}

fn completion_token(channel: i64, token: i64) -> i64 {
    let slot = read_slots[channel];
    if slot < 0 { return token; }
    let id = STATE_SHARDS + slot;
    return if token >= 0 { id } else { -2-id };
}

// A receipt follows the durable WAL sync. Let a burst of reads and writes
// finish before syncing the database, but bound growth under sustained load.
import linux.shared;
import sqlite.sql_checkpoint;

const CHECKPOINT_IDLE_FRAMES: i64 = 48;
const CHECKPOINT_BUSY_FRAMES: i64 = 1000;
var maintenance_due: bool = false;

fn checkpoint_shard(db: i64, idle: bool = false) {
    let owner = ddsql::owner(db);
    if owner < 0 { return; }
    let frames = linux::load_acquire(ddsql::pool[owner].reader.region,16);
    if frames < CHECKPOINT_IDLE_FRAMES { return; }
    if !idle && frames < CHECKPOINT_BUSY_FRAMES {
        for entry, i in cached_shards {
            if entry.db == db {
                cached_shards[i].pending = true;
                maintenance_due = true;
                return;
            }
        }
    }
    var hook = ddsql::CheckpointHook {};
    let _ = ddsql::attempt_reset(ddsql::pool[owner],hook,true);
}

fn idle_checkpoints(channel: i64) {
    if !maintenance_due || linux::wait_one(channel,linux::READ,64) != 0 { return; }
    maintenance_due = false;
    for entry, i in cached_shards {
        if !entry.pending { continue; }
        cached_shards[i].pending = false;
        checkpoint_shard(entry.db,true);
        if ddsql::owner(entry.db) < 0 { cached_shards[i] = CachedShard {}; }
    }
}

// The SQL owner keeps its own handles. Nothing here can read through one.
fn reader_handle(id: i64) -> i64 { return -1; }
