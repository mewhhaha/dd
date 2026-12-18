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
