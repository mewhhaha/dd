// The guest provides only the query. Offer a generation from this lane
// only after matching the complete key and the binding boundary.
fn offer_kv(io: ScriptIO&, query: const u8[:], binding: i64, transfer: StorageToken&) {
    io.kv_index = find_kv(io.kv,query,binding);
    if io.kv_index >= 0 {
        transfer.cache_id = io.kv.entries[io.kv_index].token.cache_id;
    }
    io.kv_query.clear();
    if query.len <= 16384 {
        io.kv_binding = binding;
        io.kv_query.append(query);
    }
}

// The scheduler checks authorization, queue order and the SQLite observer
// before acknowledging an offer. An empty value is also a valid cache fill.
fn resume_reply(io: ScriptIO&, task: const ScriptTask&) -> i64 {
    let id = task.token.cache_id;
    if id > 0 {
        assert(task.status == 0);
        if io.scheduled_read {
            if task.token.reuse {
                assert(id == io.point_id && task.data.len == 0);
                io.reply.append(io.point_data[..]);
                io.local_points += 1;
                return io.reply.len;
            }
            io.point_data.clear();
            io.point_data.append(task.data);
            io.point_id = id;
        } else if task.token.reuse {
            assert(io.kv_index >= 0 && task.data.len == 0);
            let row = io.kv.entries[io.kv_index];
            assert(row.token.cache_id == id);
            io.reply.append(io.kv.bytes[row.split..row.end]);
            io.local_reads += 1;
            return io.reply.len;
        } else {
            remember_kv(io.kv,task.token,io.kv_query[..],io.kv_binding,task.data);
        }
    }
    io.reply.append(task.data);
    return if task.status == 0 { task.data.len } else { task.status };
}
