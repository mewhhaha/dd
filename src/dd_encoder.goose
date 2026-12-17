// Native encoders are movable handles. Either worker can process a chunk.
import std;
import os;

extern fn encoder_new(codec: i64) -> i64 = "dd_encoder_new";
extern fn encoder_write(ctx: i64, data: const u8[:], output: u8[:], finish: i64) -> i64 = "dd_encoder_write";
extern fn encoder_drop(ctx: i64) = "dd_encoder_drop";

fn encode_chunk(ctx: i64&, job: const EncodeJob&, input: const u8[:], output: u8[:], result: Encoded&) -> i64 {
    ctx = if job.encoder == 0 { encoder_new(job.codec) } else { job.encoder };
    let finish = job.slot < 0;
    let n = encoder_write(ctx, input, output, if finish { 1 } else { 0 });
    if finish || n < 0 { encoder_drop(ctx); }
    else { result.encoder = ctx; }
    return n;
}

thread_fn encoding_worker() {
    loop {
        let job = qget<EncodeJob>();
        if job.slot == ENCODE_STOP { return; }
        var ctx: i64 = 0;
        encode_work(job, ctx);
    }
}

fn start_encoders() {
    qlimit<EncodeJob>(ENCODE_LIMIT);
    for _ in 2 { g_encoding.threads.push(thread_spawn(encoding_worker)); }
}

fn submit_encode(meta: const EncodeJob&, headers: const u8[:], body: const u8[:]) {
    var job = copy(meta);
    job.bytes.append(headers);
    job.bytes.append(body);
    assert(qput(job));
}

fn stop_encoders() {
    for _ in g_encoding.threads { assert(qput(EncodeJob { slot: ENCODE_STOP, .. })); }
}
