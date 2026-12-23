// One compiler process per cold artifact.
// Return immutable bytes in bounded pieces with one outstanding packet.
import linux.file;
import platform.tcp;
extern fn gl_private(fd: i64, directory: i64) -> i64;

struct CompilerPacket { size: i64, data: u8[>..] }
struct CompilerCredit { ready: bool }
struct InputCredit { ready: bool }
struct CompilerInput { size: i64, data: u8[>..] }

thread_fn compile_artifact() {
    tcp::detach_server_sockets();
    var input: u8[>..] = [];
    loop {
        let part = qget<CompilerInput>();
        input.append(part.data);
        assert(qput(InputCredit { true }));
        if input.len == part.size { break; }
    }
    let request = input[..];
    let bindings: i64 = get_u32_le(request,65);
    let offset = COMPILER_HEADER + bindings;
    let modules: i64 = get_u32_le(request,offset-4);
    var artifact: u8[>..] = [];
    sha256_bytes(request,artifact);
    var error: u8[>..] = [];
    if !scriptw_emit(request[offset+modules..],request[COMPILER_HEADER-4..offset-4],
                     request[offset..offset+modules],true,artifact,error,"") {
        if error.len > 60000 { error.resize(60000,0); }
        assert(qput(CompilerPacket { -1,copy(error) }));
        return;
    }
    var digest: u8[>..] = [];
    sha256_bytes(artifact,digest);
    artifact.append(digest);
    var pos: i64 = 0;
    while pos < artifact.len {
        let end = min(pos+60000,artifact.len);
        var packet = CompilerPacket { artifact.len,[] };
        packet.data.append(artifact[pos..end]);
        assert(qput(packet));
        let ack = qget<CompilerCredit>();
        if !ack.ready { return; }
        pos = end;
    }
}

fn read_artifact(dir: const linux::Directory&, name: const u8[:], data: u8[>..]&) -> bool {
    var file = linux::File {};
    if linux::open_readonly(dir,name,file) != 0 { return false; }
    var info = linux::FileStat {};
    var ok = false;
    if gl_private(file.handle-1,0) == 1 && linux::stat(file,info) == 0 &&
       info.size > ARTIFACT_HEADER+32 && info.size <= ARTIFACT_LIMIT {
        while data.len < info.size {
            data.append(ARTIFACT_ZERO[..min(info.size-data.len,ARTIFACT_ZERO.len)]);
        }
        let n, rc = linux::read_at(file,0,data[..]);
        ok = rc == 0 && n == info.size;
    }
    let _ = linux::close(file);
    return ok;
}

fn scriptw_prepare(key: i64, source: const u8[:], bindings: const u8[:], modules: const u8[:], err: u8[>..]&, service: bool = false) -> bool {
    if !service { watch_executors(); }
    let ok = prepare_image(key,source,bindings,modules,err,service);
    if !service {
        for id,core in core_threads { if id >= 0 { release_executor(core,false); } }
    }
    return ok;
}

fn prepare_image(key: i64, source: const u8[:], bindings: const u8[:], modules: const u8[:], err: u8[>..]&, service: bool) -> bool {
    var compiler_request: u8[>..] = [];
    compiler_request.append(BUILD_ID);
    compiler_request.push(1);
    put_bytes_u32(compiler_request,bindings);
    put_bytes_u32(compiler_request,modules);
    compiler_request.append(source);
    var id: u8[>..] = [];
    sha256_bytes(compiler_request,id);
    var path: u8[>..] = [];
    path.append("scriptw-");
    hex_encode(id,path);
    var data: u8[>..] = [];
    var dir = linux::Directory {};
    let cache = linux::directory(".",dir) == 0 && gl_private(dir.handle-1,1) == 1;
    let hit = cache && read_artifact(dir,path[..],data) && scriptw_install(key,id,data,true,false,service);
    if dir.handle != 0 { let _ = linux::close(dir); }
    if data.len > 0 { dd_image_discard(data[..]); }
    if !service && image_failed { err.append("Scriptw executor failed to acknowledge image"); return false; }
    if hit { script_cache.artifact_hits += 1; return true; }
    script_cache.compilations += 1;
    data.clear();
    let worker = thread_spawn(compile_artifact);
    var offset: i64 = 0;
    while offset < compiler_request.len {
        let end = min(offset+60000,compiler_request.len);
        var part = CompilerInput { compiler_request.len, [] };
        part.data.append(compiler_request[offset..end]);
        assert(qput(part));
        let ack = qget<InputCredit>();
        assert(ack.ready);
        offset = end;
    }
    var size: i64 = 0;
    loop {
        let packet = qget<CompilerPacket>();
        if packet.size < 0 { err.append(packet.data); break; }
        if size == 0 { size = packet.size; }
        let ok = size == packet.size && size <= ARTIFACT_LIMIT && packet.data.len > 0 &&
            packet.data.len <= size-data.len;
        assert(qput(CompilerCredit { ok }));
        if !ok { err.append("invalid Scriptw image transfer"); break; }
        data.append(packet.data);
        if data.len == size { break; }
    }
    thread_wait(worker);
    if err.len > 0 { return false; }
    if !scriptw_install(key,id,data,true,true,service) {
        if !service && image_failed { err.append("Scriptw executor failed to acknowledge image"); }
        else { err.append("invalid Scriptw image"); }
        return false;
    }
    if cache && !write_file_atomic(path,data) { write_stderr("dd: artifact persistence failed\n"); }
    return true;
}

const ARTIFACT_ZERO: u8[65536] = [0;65536];
extern fn dd_image_discard(bytes: u8[:]);
