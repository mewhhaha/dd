// The event loop sends each stream to one worker for its entire lifetime.
// Only that worker touches the codec state. A token is the fetch slot plus one.
import std;
import os;
import codecs.owner;

struct SecondQueue { job: EncodeJob }

// Cancellation returns the fetch slot. The next first chunk always discards
// the old state on the owning thread before using the same index.
fn encoder_drop(token: i64) {}

fn encode_chunk(state: codecs::Owner&, job: const EncodeJob&, input: const u8[:],
                output: u8[:], result: Encoded&) -> i64 {
    let slot = if job.encoder == 0 { job.slot } else { job.encoder - 1 };
    // Each worker handles four of the eight fetch slots. A separate index
    // serves buffered responses and empty streams between stream writes.
    let index = if slot < 0 { SCRIPTW_SLOTS / 2 } else { slot / 2 };
    if job.encoder == 0 {
        codecs::encoder_drop(state, index);
        if !codecs::encoder_new(state, index, job.codec) { return -1; }
    }
    let n = codecs::encoder_write(state, index, input, output, job.slot < 0);
    if n >= 0 && job.slot >= 0 { result.encoder = job.slot + 1; }
    return n;
}

thread_fn encoding_worker(lane: i64) {
    var state = codecs::Owner {};
    assert(SCRIPTW_SLOTS % 2 == 0 && SCRIPTW_SLOTS / 2 < state.kind.len);
    loop {
        if lane == 0 {
            let job = qget<EncodeJob>();
            if job.slot == ENCODE_STOP { return; }
            encode_work(job, state);
        } else {
            let item = qget<SecondQueue>();
            if item.job.slot == ENCODE_STOP { return; }
            encode_work(item.job, state);
        }
    }
}

fn start_encoders() {
    qlimit<EncodeJob>(ENCODE_LIMIT);
    qlimit<SecondQueue>(ENCODE_LIMIT);
    for lane in 2 { g_encoding.threads.push(thread_spawn(encoding_worker, lane)); }
}

fn submit_encode(job: const EncodeJob&, headers: const u8[:], body: const u8[:]) {
    let slot = if job.encoder == 0 { job.slot } else { job.encoder - 1 };
    let lane = if slot < 0 { job.conn } else { slot };
    if lane % 2 == 0 {
        var item = copy(job);
        item.bytes.append(headers);
        item.bytes.append(body);
        assert(qput(item));
    } else {
        var item = SecondQueue { job: copy(job) };
        item.job.bytes.append(headers);
        item.job.bytes.append(body);
        assert(qput(item));
    }
}

fn stop_encoders() {
    assert(qput(EncodeJob { slot: ENCODE_STOP, .. }));
    assert(qput(SecondQueue { job: EncodeJob { slot: ENCODE_STOP, .. } }));
}
