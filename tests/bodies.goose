// Compile workers with and without reusing the runtime's compiled bodies.
// Built inside wtime's source tree by tests/bodies.py.
import std;
import decode.module;
import decode.decoder;
import runtime.engine;
import validate.validator;
import types.types;
import types.error;
import types.features;
import aot.store_compile;
import aot.store_incremental;
import aot.store_baseline;
import validate.reuse;

fn compile(raw: const u8[:], bodies: const u8[:], reuse: bool, elf: u8[>..]&) -> i64 {
    var session = waot::StoreSession { seeded: true, reuse: reuse, .. };
    var checked = wval::BodyReuse {};
    let _ok = waot::baseline_unpack(session,checked,bodies);
    if !reuse { checked.previous.clear(); }
    // Same profile as dd_engine in src/guest/driver.goose.
    let profile = waot::StoreProfile { fuel: true, epoch: true, registers: true, .. };
    var msg: u8[>..] = [];
    if waot::baseline_compile(session,checked,raw,profile,elf,msg) != waot::CompileOutcome.Compiled || !session.seeded {
        print("compile failed: ",msg[..]);
        return -1;
    }
    // Skipping validation goes together with reusing the code.
    if session.missed || checked.hits*10 < session.reused*9 {
        print("validated ",session.reused-checked.hits," known bodies again");
        return -1;
    }
    return session.reused;
}

// Validate a module with and without skipping known bodies. Return -1 if the
// two disagree in any way, 0 if the module is invalid, and otherwise 1 plus
// the number of skipped bodies.
fn agree(raw: const u8[:], checked: wval::BodyReuse&) -> i64 {
    var cfg = wtype::config_all_phase3();
    let profile = waot::StoreProfile { fuel: true, epoch: true, .. };
    cfg.features = waot::store_validation_features(profile);
    var full = wdec::Module {};
    var fast = wdec::Module {};
    let syntax = wdec::decode_module(raw,cfg.features,cfg.limits,full);
    if !wtype::err_is_ok(syntax) { return 0; }
    let _decoded = wdec::decode_module(raw,cfg.features,cfg.limits,fast);
    let a = wval::validate_for_codegen(full,cfg.features,cfg.limits,true,false);
    let b = wval::validate_for_codegen(fast,cfg.features,cfg.limits,true,false,&checked);
    if wtype::err_is_ok(a) != wtype::err_is_ok(b) { return -1; }
    if !wtype::err_is_ok(a) { return if a.msg == b.msg { 0 } else { -1 }; }
    for x,i in full.bodies {
        let y = fast.bodies[i];
        if x.stack_peak != y.stack_peak || x.maximum_nesting != y.maximum_nesting ||
            x.needs_stack_restore != y.needs_stack_restore || x.has_deep_return != y.has_deep_return { return -1; }
    }
    for x,i in full.insns { if x.aux != fast.insns[i].aux { return -1; } }
    return if full.root_maps_complete == fast.root_maps_complete { 1+checked.hits } else { -1 };
}

// Change single bytes in every section that validity depends on. Skipping
// must never accept a module that the full validation refuses.
fn mutate(raw: const u8[:], bodies: const u8[:]) -> bool {
    var session = waot::StoreSession {};
    var checked = wval::BodyReuse {};
    if !waot::baseline_unpack(session,checked,bodies) { return false; }
    let profile = waot::StoreProfile { fuel: true, epoch: true, .. };
    waot::baseline_policy(profile,wtype::config_all_phase3().limits,checked.policy);
    var bytes: u8[>..] = [];
    bytes.append(raw);
    if agree(bytes,checked) < 700 { print("FAIL the unchanged module validates in full"); return false; }
    let known = checked.globals;
    var seed: u64 = 0x9e3779b97f4a7c15;
    var refused: i64[14] = [0;14];
    var accepted: i64[14] = [0;14];
    var pos: i64 = 8;
    while pos < raw.len {
        let id = raw[pos] as i64;
        var size: i64 = 0;
        var shift: u32 = 0;
        loop {
            pos += 1;
            size |= ((raw[pos]&127) as i64)<<shift;
            shift += 7;
            if raw[pos] < 128 { break; }
        }
        pos += 1;
        // Types, imports, functions, tables, memory, globals, exports, code and tags
        let tries: i64 = if id == 10 { 120 } else if id == 3 { 80 } else if id == 1 || id == 6 { 40 }
            else if id == 2 || id == 4 || id == 5 || id == 7 || id == 13 { 15 } else { 0 };
        for _ in tries {
            seed ^= seed<<13;
            seed ^= seed>>7;
            seed ^= seed<<17;
            let at = pos+((seed%(size as u64)) as! i64);
            let old = bytes[at];
            // Prefer small changes, which more often stay well-formed.
            bytes[at] = if (seed>>40)%2 == 0 { old^1 } else { old^((1+(seed>>48)%127) as! u8) };
            let result = agree(bytes,checked);
            if result < 0 { print("FAIL section ",id," byte ",at," from ",old," to ",bytes[at]); return false; }
            if result == 0 { refused[id] += 1; } else { accepted[id] += 1; }
            bytes[at] = old;
        }
        // Make a mutable number immutable, so that a store to it is invalid.
        var frozen: i64 = 0;
        var last: i64 = -1;
        for at in pos+1..pos+size-1 {
            if id != 6 || frozen == 60 { break; }
            if bytes[at] != 1 || bytes[at-1] < 0x7c || bytes[at-1] > 0x7f || bytes[at+1] < 0x41 || bytes[at+1] > 0x44 { continue; }
            bytes[at] = 0;
            if agree(bytes,checked) < 0 { print("FAIL global at byte ",at); return false; }
            // Other bodies refuse this module too, so check the comparison.
            if checked.globals <= last || checked.globals >= known { print("FAIL global ",frozen," passes as known"); return false; }
            last = checked.globals;
            bytes[at] = 1;
            frozen += 1;
        }
        pos += size;
    }
    // The changes must reach the validator and not only the decoder's checks.
    if refused[3] < 10 || refused[10] < 10 || accepted[10] < 10 { print("FAIL too few useful changes"); return false; }
    return agree(bytes,checked) >= 700;
}

// A longer recursion group makes two types differ that were equal before.
fn longer_group() -> bool {
    // A function that stores ref.null 1 in a local of type (ref null 0).
    let head: u8[14] = [0,0x61,0x73,0x6d,1,0,0,0,1,7,2,0x60,0,0];
    let body: u8[17] = [3,2,1,0,10,11,1,9,1,1,0x63,0,0xd0,1,0x21,0,0x0b];
    var separate: u8[>..] = [];
    separate.append(head);
    separate.append([0x60,0,0]);
    separate.append(body);
    var grouped: u8[>..] = [];
    grouped.append(head);
    grouped[9] = 12;
    grouped.append([0x4e,2,0x60,0,0,0x60,0,0]);
    grouped.append(body);
    var checked = wval::BodyReuse { saving: true, .. };
    if agree(separate,checked) != 1 { return false; }
    checked.previous.append(checked.next);
    checked.saving = false;
    return agree(separate,checked) == 2 && agree(grouped,checked) == 0;
}

fn main() {
    if !longer_group() { print("FAIL a longer recursion group passes as known"); return; }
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
        if i == 2 && !mutate(raw,bodies[64..]) { return; }
        name.append(".elf");
        let _written = write_file(name,elf);
    }
    print("PASS");
}
