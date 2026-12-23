// Compile workers with and without reusing the runtime's compiled bodies.
// Built inside wtime's source tree by tests/bodies.py.
import std;
import decode.module;
import runtime.engine;
import types.types;
import aot.store_compile;
import aot.store_incremental;

fn compile(raw: const u8[:], bodies: const u8[:], reuse: bool, elf: u8[>..]&) -> i64 {
    var session = waot::StoreSession { seeded: true, reuse: reuse, .. };
    session.previous.append(bodies);
    // Same profile as dd_engine in src/guest/driver.goose.
    let profile = waot::StoreProfile { fuel: true, epoch: true, .. };
    var msg: u8[>..] = [];
    if waot::try_store_compile(session,raw,profile,elf,msg,false,[],[],"") != waot::CompileOutcome.Compiled || !session.seeded {
        print("compile failed: ",msg[..]);
        return -1;
    }
    return session.reused;
}

fn main() {
    var name: u8[>..] = [];
    var bodies: u8[>..] = [];
    arg(1,name);
    let _read = read_file(name,bodies);
    var damaged: u8[>..] = [];
    damaged.append(bodies);
    damaged[bodies.len/2] ^= 1;
    for i in 2..arg_count() {
        var raw: u8[>..] = [];
        name.clear();
        arg(i,name);
        let _wasm = read_file(name,raw);
        var full: u8[>..] = [];
        var elf: u8[>..] = [];
        let none = compile(raw,bodies[64..],false,full);
        let reused = compile(raw,bodies[64..],true,elf);
        var plain: u8[>..] = [];
        let ignored = compile(raw,damaged[64..],true,plain);
        // An empty worker has about 780 functions, nearly all in the runtime.
        if none != 0 || ignored != 0 || reused < 700 || full[..] != elf[..] {
            print("FAIL ",name[..]," reused ",reused," of the compiled bodies");
            return;
        }
        name.append(".elf");
        let _written = write_file(name,elf);
    }
    print("PASS");
}
