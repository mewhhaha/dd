namespace wcapi;
import c_api.handles;
import c_api.modules;
import c_api.native;
import runtime.digest;
import aot.serialized;
import aot.store_compile;
import aot.store_baseline;
import aot.store_incremental;
import validate.reuse;

// Only the disposable compiler process uses these bodies. It compiles one
// module, so the session never serves two workers.
var registers = false;
var bodies = waot::StoreSession {};
var bodies_checked = wval::BodyReuse {};

// Load the compiled runtime of an earlier build step, or start to record one.
fn dd_bodies_load(data: u64, len: u64) -> i64 {
    bodies.seeded = true;
    bodies.saving = len == 0;
    if bodies.saving { return 0; }
    var raw: u8[>..] = [];
    let e = read_slice(data,len,"runtime bodies",raw);
    if e != 0 { wtime_error_delete(e); return -1; }
    return if waot::baseline_unpack(bodies,bodies_checked,raw) { 0 } else { -1 };
}

// Return the size of the recording, and copy it once a buffer fits.
fn dd_bodies_save(data: u64, len: u64) -> i64 {
    var out: u8[>..] = [];
    if bodies.next.len > 0 { waot::baseline_pack(bodies,bodies_checked,out); }
    if len == out.len as u64 { copy_out(data,out); }
    return out.len;
}

fn dd_module(eng: u64, ptr: u64, n: u64) -> u64 {
    var raw: u8[>..] = [];
    let e = read_slice(ptr,n,"wasm_bytes",raw);
    if e != 0 { wtime_error_delete(e); return 0; }
    var cfg = profile(eng);
    cfg.registers = registers;
    var elf: u8[>..] = [];
    var msg: u8[>..] = [];
    if waot::baseline_compile(bodies,bodies_checked,raw,cfg,elf,msg) != waot::CompileOutcome.Compiled { return 0; }
    var version: u8[>..] = [];
    var digest: u8[>..] = [];
    var artifact: u8[>..] = [];
    waot::store_version(cfg,version,false,[],wwasi::STORE_TARGET);
    wrt::sha256(raw,digest);
    if !waot::write_module_image(artifact,elf,version,digest,0) { return 0; }
    return module_from_image(eng,artifact,0);
}
