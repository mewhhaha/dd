// Retain the reader's scheduler token in the supervisor. The child sees
// only its usual authorized shard number, never a parent connection.
var read_slots: i64[4] = [-1; 4];

fn borrow_reader(st: const DdStorage&, shard: i64) -> i64 {
    if quarantined[shard] { return -1; }
    var readers = 0;
    for channel, i in sql_channels {
        if channel.shard == shard && read_slots[i] >= 0 { readers += 1; }
    }
    return if readers < 2 { available_sql() } else { -1 };
}

fn release_reader(id: i64) {
    read_slots[id] = -1;
}

fn submit_reader(reader: i64, slot: i64, shard: i64, expected: i64, name_len: i64,
    binding: i64, end: i64, data: const u8[:]) -> bool {
    var msg = SqlJob { db: shard+1, token: shard, write: false, memory: true,
        expected: expected, name_len: name_len, binding_len: binding, key_end: end, batch: [], .. };
    msg.batch.append(data);
    assert(reader == available_sql());
    if !submit_sql(msg) { return false; }
    read_slots[reader] = slot;
    return true;
}

fn completion_token(channel: i64, token: i64) -> i64 {
    let slot = read_slots[channel];
    if slot < 0 { return token; }
    let id = STATE_SHARDS + slot;
    return if token >= 0 { id } else { -2-id };
}

// A new executor opens the shard for each job and replays its WAL. Try
// once after a successful write, before closing the idle connection.
// mxFrame is only a hint. The pager rechecks the index under its locks.
// A pinned reader defers maintenance to the next write, never the receipt.
import linux.shared;
import sqlite.sql_checkpoint;

fn checkpoint_shard(db: i64) {
    let i = ddsql::owner(db);
    if linux::load_acquire(ddsql::pool[i].reader.region,16) < 48 { return; }
    var hook = ddsql::CheckpointHook {};
    let _ = ddsql::attempt_reset(ddsql::pool[i],hook,true);
}
