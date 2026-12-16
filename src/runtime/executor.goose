namespace executor;
import std;
import os;

// Goose queues are process-wide and keyed by payload type. Each runnable
// task borrows a permit, returning it before parking on an I/O reply.
struct Permit { id: i64 }

fn init(count: i64) {
    qlimit<Permit>(count);
    for i in count { assert(qput(Permit { i })); }
}

fn acquire() { let _permit = qget<Permit>(); }
fn release() { assert(qput(Permit { 0 })); }

// Absolute monotonic deadlines survive suspension. An operation that has
// already entered SQLite must finish its transaction before cancellation.
fn deadline(timeout_ms: i64) -> i64 {
    return if timeout_ms > 0 { clock_ns() + timeout_ms * 1000000 } else { 0 };
}

fn expired(end: i64) -> bool { end > 0 && clock_ns() >= end }

fn wait_ms(end: i64, maximum: i64) -> i64 {
    if end == 0 { return maximum; }
    let left = end - clock_ns();
    if left <= 0 { return 0; }
    let ms = (left + 999999) / 1000000;
    return if ms < maximum { ms } else { maximum };
}
