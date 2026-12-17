// The scheduler returns an identity only for an authorized, cacheable point
// read. A matching identity acknowledges the lane's offer without resending
// the bytes. Keep the reservation for subsequent gets and lists in either case.
fn resume_reply(io: ScriptIO&, task: const ScriptTask&) -> i64 {
    let id = task.token.point_id;
    if id > 0 {
        assert(io.scheduled_read && task.status == 0);
        if id == io.point_id {
            assert(task.data.len == 0);
            io.reply.append(io.point_data[..]);
            io.local_points += 1;
            return io.reply.len;
        }
        io.point_data.clear();
        io.point_data.append(task.data);
        io.point_id = id;
    }
    io.reply.append(task.data);
    return if task.status == 0 { task.data.len } else { task.status };
}
