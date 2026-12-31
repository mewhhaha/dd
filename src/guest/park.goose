namespace wcapi;
import std;
import guest.abi;
import guest.driver;
import wasi.store_cont;
import c_api.native;
import c_api.handles;
import c_api.instances;
import c_api.linker;
import c_api.modules;
import c_api.fibers;
import c_api.layout;

// A parked worker resumes without decoding, linking or running any startup
// code. The compiler process initializes the module twice, in two separate
// mappings. It parks the worker only if both runs made no host call and left
// identical linear memory, and if every difference between their frames is a
// pointer into a known mapping. Those pointers become relocations.
//
// File layout: one header page, the native image, linear memory (without its
// trailing zeroes), the frame prefix, the fiber directory, the export directory
// and the three relocation lists. The first three start on page boundaries. The
// frame is mostly empty table space, so it is stored as (offset, length, bytes)
// runs that end with a zero length.
let PARK_MAGIC: u64 = 0x31304b5241504444; // "DDPARK01"
let P_MAGIC: u64 = 0;
let P_SIZE: u64 = 8;
let P_IMAGE: u64 = 16;
let P_IMAGE_SIZE: u64 = 24;
let P_RO: u64 = 32;
let P_RX: u64 = 40;
let P_END: u64 = 48;
let P_MEMORY: u64 = 56;
let P_MEMORY_FILE: u64 = 64;
let P_MEMORY_SIZE: u64 = 72;
let P_FUEL: u64 = 80;
let P_TAG: u64 = 88;
let P_EXTENT: u64 = 96; // frame prefix and guest stack
let P_IMPORTS: u64 = 104;
// Offset, length and relocation count for each relocated section.
let P_FRAME: u64 = 112;
let P_FIBERS: u64 = 136;
let P_EXPORTS: u64 = 160;
let P_RELOCS: u64 = 184;
let P_BINDINGS: u64 = 192;
let PARK_PAGE: u64 = 4096;
let PARK_LIMIT: u64 = 8388608;

// Module extension for a parked image. The file mapping and its descriptor
// belong to the host, which outlives every module that refers to them.
let PM_FILE: u64 = 208;
let PM_FD: u64 = 216;
let PM_BINDINGS: u64 = 224;
let PM_FILL: u64 = 232; // host function that expands the frame
let PM_SIZE: u64 = 240;

let RELOC_CODE: u64 = 1;
let RELOC_MEMORY: u64 = 2;
let RELOC_FRAME: u64 = 3;

struct ParkBases {
    code: u64 = 0,
    code_end: u64 = 0,
    memory: u64 = 0,
    frame: u64 = 0,
    frame_end: u64 = 0,
}

fn park_bases(h: u64) -> ParkBases {
    let mod = load(h+D_MODULE);
    let slot = load(load(h+D_INSTANCE)+8);
    let f = load(slot+FRAME);
    return ParkBases { code: load(mod+CODE), code_end: load(mod+CODE)+load(mod+IMAGE_SIZE),
        memory: load(slot+MEMORY), frame: f, frame_end: load(f+288)+16 };
}

// Classify every word that differs between two independent instances. Linear
// memory can be mapped right behind the frame. When the frame also ends on a
// page boundary, the top of its stack and the base of the memory are the same
// address in both instances, and only the cell tells which one is meant.
fn park_diff(x: u64, y: u64, size: u64, a: ParkBases, b: ParkBases, relocs: u64[>..]&) -> bool {
    if (size&7) != 0 || size > 67108864 { return false; }
    var at: u64 = 0;
    while at < size {
        let u = load(x+at);
        let v = load(y+at);
        if u != v {
            var kind: u64 = 0;
            let memory = u == a.memory && v == b.memory;
            let frame = u >= a.frame && u < a.frame_end && u-a.frame == v-b.frame;
            if u >= a.code && u < a.code_end && u-a.code == v-b.code { kind = RELOC_CODE; }
            else if memory && frame {
                if x != a.frame { return false; }
                if at == 288 { kind = RELOC_FRAME; }
                else if at == 352 || at == 512 { kind = RELOC_MEMORY; }
                else { return false; }
            }
            else if memory { kind = RELOC_MEMORY; }
            else if frame { kind = RELOC_FRAME; }
            else { return false; }
            relocs.push((at << 2) | kind);
        }
        at += 8;
    }
    return true;
}

// Run the initializer to completion. Any import call depends on the host,
// so it disqualifies the worker.
fn park_start(peer: u64, fuel: u64, pages: u64) -> u64 {
    let mod = load(peer+D_MODULE);
    let cb = load(load(load(peer+D_LINKER)+DEFINITIONS)+HOST_CALL);
    let h = dd_open(0,true,load(peer+D_TAG),cb,load(mod+IMAGE),load(mod+IMAGE_SIZE));
    if h == 0 { return 0; }
    if dd_reset(h as! u64,fuel,pages,0,0) != 0 { dd_close(h as! u64); return 0; }
    let slot = load(load(h as! u64+D_INSTANCE)+8);
    let f = load(slot+FRAME);
    let raw: u8[64] = [0;64];
    let words = address(raw);
    save(words,fuel);
    if dd_call(h as! u64,slot,f,guest::INIT,0,0,words) != 0 || (load(words+8)&0xffffffff) != 0 {
        dd_close(h as! u64);
        return 0;
    }
    save(h as! u64+D_SIZE,load(words));
    // No pending jobs, collection or unwinding may survive in the image.
    save(words,4096);
    if dd_call(h as! u64,slot,f,guest::STATE,2,0,words) != 0 || (load(words+8)&0xffffffff) != 1 {
        dd_close(h as! u64);
        return 0;
    }
    // These cells describe one call. The next entry sets them again.
    for at in [232,264,272,280,296,312,320,328,336] { save(f+(at as u64),0); }
    save(f+(wwasi::CTX as u64)+216,0);
    return h as! u64;
}

// Count child stacks that this directory still has mapped. The entry frame
// borrows its stack, so it matters only when it owns children.
fn owned_stacks(image: u64) -> i64 {
    var bytes: u8[>..] = [];
    bytes.resize((load(image+16)-64) as i64,0);
    copy_in(image+64,bytes);
    let stacks,ok = from_bytes<wwasi::Fiber[>..]>(bytes);
    if !ok { return -1; }
    var n: i64 = 0;
    for stack in stacks { if stack.owns_mapping { n += 1; } }
    return n;
}

fn park_pair(a: u64, b: u64, out: u64) -> bool {
    let mod = load(a+D_MODULE);
    let slot = load(load(a+D_INSTANCE)+8);
    let peer = load(load(b+D_INSTANCE)+8);
    let f = load(slot+FRAME);
    let g = load(peer+FRAME);
    let size = load(f+MEM_BYTES);
    if load(a+D_SIZE) != load(b+D_SIZE) || size == 0 || size > PARK_LIMIT || size != load(g+MEM_BYTES) ||
        load(f+464) != 0 || load(slot+EXTRA_MEMORIES) != 0 || load(slot+MANAGED_HEAP) != 0 || load(slot+MEM_SHIFT) != 16 {
        return false;
    }
    let mem = load(slot+MEMORY);
    let other = load(peer+MEMORY);
    var used: u64 = 0;
    for i in size/8 {
        let at = (i as u64)*8;
        let v = load(mem+at);
        if v != load(other+at) { return false; }
        if v != 0 { used = at+8; }
    }
    used = (used+PARK_PAGE-1) & ~(PARK_PAGE-1);
    let bases = park_bases(a);
    let shifted = park_bases(b);
    let floor = load(f+(wwasi::CTX as u64)+40)-f;
    var relocs: u64[>..] = [];
    if !park_diff(f,g,floor,bases,shifted,relocs) { return false; }
    let frame_relocs = relocs.len;
    let fibers = load(slot+FIBERS);
    var fibers_size: u64 = 0;
    if fibers != 0 {
        fibers_size = load(fibers);
        // Continuations or stacks left over from startup cannot be parked.
        if load(fibers+FIBER_STATE) != 0 || owned_stacks(fibers) != 0 || load(peer+FIBERS) == 0 ||
            load(load(peer+FIBERS)) != fibers_size { return false; }
        fibers_size = (fibers_size+7) & ~7;
        if !park_diff(fibers,load(peer+FIBERS),fibers_size,bases,shifted,relocs) { return false; }
    }
    let fiber_relocs = relocs.len-frame_relocs;
    let exports = load(mod+EXPORTS);
    var exports_size: u64 = 8;
    while load(exports+exports_size-8) != 0 { exports_size += load(exports+exports_size-8); }
    if !park_diff(exports,load(load(b+D_MODULE)+EXPORTS),exports_size,bases,shifted,relocs) { return false; }

    let image_size = load(mod+IMAGE_SIZE);
    let memory_at = PARK_PAGE+((image_size+PARK_PAGE-1) & ~(PARK_PAGE-1));
    let frame_at = memory_at+used;
    var runs: u64[>..] = [];
    let fibers_at = frame_at+frame_runs(f,floor,runs);
    let exports_at = fibers_at+fibers_size;
    let relocs_at = exports_at+exports_size;
    let total = relocs_at+8*(relocs.len as u64);
    let bindings = load(slot+BINDINGS);
    let imports = if bindings == 0 { 0 as u64 } else { load(bindings) };
    if imports > 32 { return false; }
    let p = alloc(total);
    if p == 0 { return false; }
    save(p+P_MAGIC,PARK_MAGIC);
    save(p+P_SIZE,total);
    save(p+P_IMAGE,PARK_PAGE);
    save(p+P_IMAGE_SIZE,image_size);
    save(p+P_RO,load(mod+MOD_RO));
    save(p+P_RX,load(mod+MOD_RX));
    save(p+P_END,load(mod+MOD_END));
    save(p+P_MEMORY,memory_at);
    save(p+P_MEMORY_FILE,used);
    save(p+P_MEMORY_SIZE,size);
    save(p+P_FUEL,load(a+D_SIZE));
    save(p+P_TAG,load(a+D_TAG));
    save(p+P_EXTENT,bases.frame_end-f);
    save(p+P_IMPORTS,imports);
    save(p+P_FRAME,frame_at);
    save(p+P_FRAME+8,floor);
    save(p+P_FRAME+16,frame_relocs as u64);
    save(p+P_FIBERS,fibers_at);
    save(p+P_FIBERS+8,fibers_size);
    save(p+P_FIBERS+16,fiber_relocs as u64);
    save(p+P_EXPORTS,exports_at);
    save(p+P_EXPORTS+8,exports_size);
    save(p+P_EXPORTS+16,(relocs.len-frame_relocs-fiber_relocs) as u64);
    save(p+P_RELOCS,relocs_at);
    for i in imports { save(p+P_BINDINGS+8*(i as u64),load(load(bindings+8+8*(i as u64))+USER)); }
    native_copy(p+PARK_PAGE,load(mod+IMAGE),image_size);
    if used > 0 { native_copy(p+memory_at,mem,used); }
    if fibers_size > 0 { native_copy(p+fibers_at,fibers,fibers_size); }
    native_copy(p+exports_at,exports,exports_size);
    for r,i in relocs {
        // Keep offsets from each mapping instead of this process's addresses.
        let section = if i < frame_relocs { f } else if i < frame_relocs+fiber_relocs { p+fibers_at } else { p+exports_at };
        let cell = section+(r >> 2);
        let kind = r&3;
        save(cell,load(cell)-(if kind == RELOC_FRAME { bases.frame } else if kind == RELOC_CODE { bases.code } else { bases.memory }));
        save(p+relocs_at+8*(i as u64),r);
    }
    // This instance is about to close, so its frame could be rebased in place.
    var packed: u64 = p+frame_at;
    var run: i64 = 0;
    while run < runs.len {
        save(packed,runs[run]);
        save(packed+8,runs[run+1]);
        native_copy(packed+16,f+runs[run],runs[run+1]);
        packed += 16+runs[run+1];
        run += 2;
    }
    release(load(out+D_IMAGE));
    save(out+D_IMAGE,p);
    save(out+D_SIZE,total);
    return true;
}

// Join nonzero words into runs, keeping short gaps to limit their number.
fn frame_runs(f: u64, floor: u64, runs: u64[>..]&) -> u64 {
    var size: u64 = 16;
    var start: u64 = 0;
    var end: u64 = 0;
    var at: u64 = 0;
    while at < floor {
        if load(f+at) != 0 {
            if end != 0 && at-end > 256 {
                runs.push(start);
                runs.push(end-start);
                size += 16+end-start;
                start = at;
            } else if end == 0 { start = at; }
            end = at+8;
        }
        at += 8;
    }
    runs.push(start);
    runs.push(end-start);
    return size+16+end-start;
}

fn park_build(h: u64, fuel: u64, pages: u64) -> i64 {
    let a = park_start(h,fuel,pages);
    if a == 0 { return 0; }
    let b = park_start(h,fuel,pages);
    let ok = b != 0 && park_pair(a,b,h);
    dd_close(a);
    if b != 0 { dd_close(b); }
    return if ok { load(h+D_SIZE) as i64 } else { 0 };
}

fn park_relocate(dst: u64, list: u64, count: u64, code: u64, memory: u64, frame: u64) {
    var at = list;
    let end = list+8*count;
    while at < end {
        let r = load(at);
        let kind = r&3;
        let p = dst+(r >> 2);
        save(p,load(p)+(if kind == RELOC_FRAME { frame } else if kind == RELOC_CODE { code } else { memory }));
        at += 8;
    }
}

// The engine, linker and idle shells are shared by all parked workers in this
// mapping of the library. Calls into the library are serialized.
var park_engine: u64 = 0;
var park_linker: u64 = 0;
var idle_shells: u64 = 0;
var idle_count: i64 = 0;
let SHELL_END: u64 = 1; // terminates the idle list
let SHELL_LIMIT: i64 = 16;
let SHELL_FRAME: u64 = 67108864;

fn park_load(file: u64, fd: u64, cb: u64, fill: u64) -> i64 {
    if load(file+P_MAGIC) != PARK_MAGIC || load(file+P_EXTENT) > SHELL_FRAME { return 0; }
    if park_linker == 0 {
        if park_engine == 0 { park_engine = dd_engine(); }
        if park_engine == 0 { return 0; }
        park_linker = dd_linker(park_engine,cb);
        if park_linker == 0 { return 0; }
    }
    let mod = alloc(PM_SIZE);
    if mod == 0 { return 0; }
    let code = file+load(file+P_IMAGE);
    save(mod+MOD_ENGINE,park_engine);
    save(mod+MOD_REFS,1);
    save(mod+IMAGE,code);
    save(mod+IMAGE_SIZE,load(file+P_IMAGE_SIZE));
    save(mod+CODE,code);
    save(mod+MOD_RO,load(file+P_RO));
    save(mod+MOD_RX,load(file+P_RX));
    save(mod+MOD_END,load(file+P_END));
    save(mod+PM_FILE,file);
    save(mod+PM_FD,fd);
    save(mod+PM_FILL,fill);
    let size = load(file+P_EXPORTS+8);
    let exports = alloc(size);
    let imports = load(file+P_IMPORTS);
    let bindings = alloc(8+8*imports);
    if exports == 0 || bindings == 0 { release(exports); release(bindings); release(mod); return 0; }
    native_copy(exports,file+load(file+P_EXPORTS),size);
    let skip = load(file+P_FRAME+16)+load(file+P_FIBERS+16);
    park_relocate(exports,file+load(file+P_RELOCS)+8*skip,load(file+P_EXPORTS+16),code,0,0);
    save(mod+EXPORTS,exports);
    save(bindings,imports);
    for i in imports {
        let user = load(file+P_BINDINGS+8*(i as u64));
        var def = load(park_linker+DEFINITIONS);
        while def != 0 && load(def+USER) != user { def = load(def+NEXT_DEF); }
        if def == 0 { release(exports); release(bindings); release(mod); return 0; }
        save(bindings+8+8*(i as u64),def);
    }
    save(mod+PM_BINDINGS,bindings);
    return mod as i64;
}

fn park_unload(mod: u64) {
    // Shells never retain a module, so the host unloads only after closing them.
    release(load(mod+EXPORTS));
    release(load(mod+PM_BINDINGS));
    release(mod);
}

// A shell owns address space and bookkeeping, never worker data. Its memory
// and frame are emptied on close, before another worker can receive it.
fn shell_open(mod: u64) -> u64 {
    if idle_shells != 0 && idle_shells != SHELL_END {
        let h = idle_shells;
        idle_shells = load(h+D_SHELL);
        idle_count -= 1;
        save(h+D_SHELL,SHELL_END);
        shell_bind(h,mod);
        return h;
    }
    let h = alloc(D_PROCESS_SIZE);
    let instance = alloc(16);
    let slot = alloc(SLOT_SIZE);
    let memory = reserve(0,RESERVATION,0,0x4022,-1,0);
    let frame = reserve(0,SHELL_FRAME,3,0x4022,-1,0);
    if h == 0 || instance == 0 || slot == 0 || memory <= 0 || frame <= 0 {
        if memory > 0 { let _ = unmap(memory as u64,RESERVATION); }
        if frame > 0 { let _ = unmap(frame as u64,SHELL_FRAME); }
        release(slot);
        release(instance);
        release(h);
        return 0;
    }
    save(instance+8,slot);
    save(slot+MEMORY,memory as u64);
    save(slot+FRAME,frame as u64);
    save(slot+MEM_SHIFT,16);
    save(h+D_ENGINE,park_engine);
    save(h+D_INSTANCE,instance);
    save(h+D_SHELL,SHELL_END);
    shell_bind(h,mod);
    return h;
}

fn shell_bind(h: u64, mod: u64) {
    let slot = load(load(h+D_INSTANCE)+8);
    save(h+D_MODULE,mod);
    save(h+D_TAG,load(load(mod+PM_FILE)+P_TAG));
    save(slot+MODULE,mod);
    save(slot+BINDINGS,load(mod+PM_BINDINGS));
}

// Release every page the previous worker could have written.
fn shell_clear(h: u64) -> bool {
    let slot = load(load(h+D_INSTANCE)+8);
    let f = load(slot+FRAME);
    save(h+D_RESUME,0);
    // The frame can still be empty when resuming failed halfway, so it
    // cannot tell whether an earlier worker's memory is mapped.
    let mapped = load(h+D_MAPPED);
    if mapped == 0 { return true; }
    let root = load(h+D_ROOT) as! i64;
    let fibers = load(slot+FIBERS);
    if fibers != 0 && owned_stacks(fibers) != 0 {
        if root >= 0 {
            fn forget(fs: wwasi::FiberStore&) -> i64 {
                if root < fs.stacks.len { fs.stacks[root] = wwasi::Fiber {}; }
                return 0;
            }
            let _ = with_fibers(slot+FIBERS,load(h+D_ENGINE),forget);
        }
        drop_fibers(load(slot+FIBERS),load(h+D_ENGINE));
        save(slot+FIBERS,0);
    }
    var head = load(f+464);
    while head != 0 {
        let next = load(head);
        let _ = unmap(head,65536);
        head = next;
    }
    let mem = load(slot+MEMORY);
    let size = max(mapped,load(f+MEM_BYTES));
    if reserve(mem,size,0,0x4032,-1,0) as u64 != mem || advise(f,SHELL_FRAME,4) != 0 { return false; }
    save(h+D_MAPPED,0);
    return true;
}

fn shell_close(h: u64) {
    if shell_clear(h) && idle_count < SHELL_LIMIT {
        if idle_shells == 0 { idle_shells = SHELL_END; }
        save(h+D_SHELL,idle_shells);
        idle_shells = h;
        idle_count += 1;
        return;
    }
    let instance = load(h+D_INSTANCE);
    let slot = load(instance+8);
    let _ = unmap(load(slot+MEMORY),RESERVATION);
    let _ = unmap(load(slot+FRAME),SHELL_FRAME);
    release(load(slot+FIBERS));
    release(slot);
    release(instance);
    release(h);
}

// Return the fuel left over from initialization.
fn shell_resume(h: u64, fuel: u64, pages: u64, interrupt: u64, owner: u64) -> i64 {
    let mod = load(h+D_MODULE);
    let file = load(mod+PM_FILE);
    let slot = load(load(h+D_INSTANCE)+8);
    let f = load(slot+FRAME);
    let mem = load(slot+MEMORY);
    let left = load(file+P_FUEL);
    let size = load(file+P_MEMORY_SIZE);
    let used = load(file+P_MEMORY_FILE);
    if left == 0 || left > fuel || (size >> 16) > pages || !shell_clear(h) { return -1; }
    save(h+D_MAPPED,max(size,PARK_PAGE));
    if used > 0 && reserve(mem,used,3,0x12,load(mod+PM_FD) as i64,load(file+P_MEMORY)) as u64 != mem { return -1; }
    if size > used && protect(mem+used,size-used,3) != 0 { return -1; }
    let code = load(mod+CODE);
    let list = file+load(file+P_RELOCS);
    let count = load(file+P_FRAME+16);
    let raw: u8[24] = [0;24];
    let words = address(raw);
    save(words,code);
    save(words+8,mem);
    save(words+16,f);
    // The host expands the frame, and faults in the pages that the previous
    // fetches of this worker wrote with one call per range.
    if callback(load(mod+PM_FILL),owner,words,3,0,0) != 0 { return -1; }
    let fibers_size = load(file+P_FIBERS+8);
    if fibers_size == 0 {
        // The previous worker's empty directory belongs to its own state.
        release(load(slot+FIBERS));
        save(slot+FIBERS,0);
    } else {
        var fibers = load(slot+FIBERS);
        // Allocations keep their length in the preceding header.
        if fibers == 0 || load(fibers-16) < fibers_size+16 {
            release(fibers);
            fibers = alloc(fibers_size);
            save(slot+FIBERS,fibers);
            if fibers == 0 { return -1; }
        }
        native_copy(fibers,file+load(file+P_FIBERS),fibers_size);
        park_relocate(fibers,list+8*count,load(file+P_FIBERS+16),code,mem,f);
    }
    if interrupt != 0 { save(f+(wwasi::CTX as u64)+216,interrupt); }
    else { save(f+(wwasi::CTX as u64)+216,load(h+D_ENGINE)+INTERRUPT); }
    if load(f+MEM_MAX) > pages { save(f+MEM_MAX,pages); }
    return left as i64;
}

// Fill in where an idle instance keeps its state. The host saves the pages it
// wrote and restores them at the same addresses, so nothing is relocated.
// Fiber stacks and other mappings are not covered, so they rule it out.
fn pause_layout(h: u64, words: u64) -> i64 {
    let mod = load(h+D_MODULE);
    let slot = load(load(h+D_INSTANCE)+8);
    let f = load(slot+FRAME);
    let fibers = load(slot+FIBERS);
    if load(h+D_RESUME) != 0 || load(slot+EXTRA_MEMORIES) != 0 || load(slot+MANAGED_HEAP) != 0 ||
        load(mod+CODE) != load(mod+IMAGE) || (fibers != 0 && owned_stacks(fibers) != 0) { return -1; }
    save(words,load(slot+MEMORY));
    save(words+8,load(f+MEM_BYTES));
    save(words+16,f);
    save(words+24,load(f+288)+16-f);
    save(words+32,load(mod+CODE));
    save(words+40,load(mod+IMAGE_SIZE));
    save(words+48,load(mod+MOD_RX));
    save(words+56,load(mod+MOD_END));
    return 0;
}

fn pause_wake(h: u64, interrupt: u64) {
    let f = load(load(load(h+D_INSTANCE)+8)+FRAME);
    save(f+(wwasi::CTX as u64)+216,if interrupt != 0 { interrupt } else { load(h+D_ENGINE)+INTERRUPT });
}
