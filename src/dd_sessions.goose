// A socket belongs to the Memory scope that accepted it. The session
// strings are contiguous in registration order (ID, worker, binding, entity).
struct WsSessionRec {
    open: bool = false,
    id_off: i64 = 0,
    id_len: i64 = 0,
    conn_handle: i64 = -1, // Detached sessions live only while a wake references them.
    worker_off: i64 = 0,
    worker_len: i64 = 0,
    binding_off: i64 = 0,
    binding_len: i64 = 0,
    entity_off: i64 = 0,
    entity_len: i64 = 0,
}

fn ws_owned_by(s: WsSessionRec, buf: const u8[:], worker: const u8[:], binding: const u8[:], entity: const u8[:]) -> bool {
    return buf[s.worker_off..s.worker_off + s.worker_len] == worker
        && buf[s.binding_off..s.binding_off + s.binding_len] == binding
        && buf[s.entity_off..s.entity_off + s.entity_len] == entity;
}

fn ws_target(sessions: const WsSessionRec[:], buf: const u8[:], worker: const u8[:],
    binding: const u8[:], entity: const u8[:], handle: const u8[:], pending: i64 = -1) -> i64 {
    for s, i in sessions {
        if !s.open && i != pending { continue; }
        if buf[s.id_off..s.id_off + s.id_len] == handle && ws_owned_by(s, buf, worker, binding, entity) {
            return i;
        }
    }
    return -1;
}
