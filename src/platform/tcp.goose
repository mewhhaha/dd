namespace tcp;
import std;

// The native layer only owns the individual POSIX calls. The event loop
// builds a fresh snapshot of listeners and connections for each poll.
extern fn bind_ip(ip: const u8[:], port: i64) -> i64 = "posix_listen";
extern fn socket_port(fd: i64) -> i64 = "posix_port";
extern fn socket_accept(fd: i64) -> i64 = "posix_accept";
extern fn socket_close(fd: i64) = "posix_close";
extern fn socket_read(fd: i64, data: u8[:]) -> i64 = "posix_read";
extern fn socket_write(fd: i64, data: const u8[:]) -> i64 = "posix_write";
extern fn poll_fds(fds: i64[:], timeout_ms: i64) -> i64 = "posix_poll";

// A queued WebSocket action for a closed connection cannot target a reused fd.
var generation: i64 = 0;
fn handle(fd: i64) -> i64 {
    if fd < 0 { return fd; }
    generation = (generation % 2147483647) + 1;
    return (generation << 32) | fd;
}

fn descriptor(id: i64) -> i64 { id & 0xffffffff }

fn listen(address: const u8[:]) -> i64 {
    var colon = address.len;
    while colon > 0 && address[colon - 1] != ':' { colon -= 1; }
    if colon < 2 || colon >= address.len { return -1; }
    var port: i64 = 0;
    for c in address[colon..] {
        if c < '0' || c > '9' { return -1; }
        port = port * 10 + (c - '0');
        if port > 65535 { return -1; }
    }
    if address[0] == '[' {
        if colon < 4 || address[colon - 2] != ']' { return -1; }
        return handle(bind_ip(address[1..colon - 2], port));
    }
    for c in address[..colon - 1] { if c == ':' { return -1; } }
    return handle(bind_ip(address[..colon - 1], port));
}

fn local_port(id: i64) -> i64 { socket_port(descriptor(id)) }
fn accept(id: i64) -> i64 { handle(socket_accept(descriptor(id))) }
fn close(id: i64) { socket_close(descriptor(id)); }
fn write(id: i64, data: const u8[:]) -> i64 { socket_write(descriptor(id), data) }

// Read into the caller's reusable scratch space. 0 is EOF, -1 means retry.
fn read(id: i64, data: u8[:]) -> i64 { socket_read(descriptor(id), data) }

root struct PollSet {
    handles: i64[>..] = [],
    fds: i64[>..] = [],
}

fn reset(set: PollSet&) {
    set.handles.clear();
    set.fds.clear();
}

fn watch(set: PollSet&, id: i64, writable: bool) {
    // pollfd is an i32 fd and two i16 event masks on supported platforms.
    let events: i64 = if writable { 5 } else { 1 };
    set.handles.push(id);
    set.fds.push(descriptor(id) | (events << 32));
}

fn watch_disconnect(set: PollSet&, id: i64) {
    // poll always reports errors and hangups, even with no requested
    // events. A write-side FIN alone still permits a response.
    set.handles.push(id);
    set.fds.push(descriptor(id));
}

fn watch_write(set: PollSet&, id: i64) {
    set.handles.push(id);
    set.fds.push(descriptor(id) | (WRITE << 32));
}

fn wait(set: PollSet&, timeout_ms: i64) -> i64 {
    return poll_fds(set.fds[..], timeout_ms);
}

fn ready(set: const PollSet&, i: i64) -> i64 { set.fds[i] >> 48 }
const READ: i64 = 1;
const WRITE: i64 = 4;
const CLOSED: i64 = 8 | 16 | 32;

// Drain notifications before polling the worker and SQL completion queues.
extern fn completion_fd() -> i64 = "dd_completion_fd";
