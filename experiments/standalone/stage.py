"""Compose DD's Linux-only standalone server in a disposable tree."""
from pathlib import Path
import hashlib
import shutil
import sys

work, source, wtime, goosew, bootstrap = (Path(arg).resolve() for arg in sys.argv[1:6])
sys.path[:0] = [str(work/"linux/integration"), str(work/"scripts")]
from event_loop import replace, cut
import dd
import native_build
import full_guest
import live_registered
import sql_registration
import artifact_guest
import build
import dd_link

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import storage_opt
import templates


def crypto(src, provider):
    shutil.copyfile(provider/"evp.goose", src/"dd_evp.goose")
    path = src/"platform/crypto.goose"
    code = cut(path.read_text(), "// The JS adapter", "fn take(", "import dd_evp;\n")
    for name in ("digest", "hmac", "gcm", "pbkdf2", "hkdf"):
        code = replace(code, "return "+name+"(", "return ddevp::"+name+"(")
    code = replace(code, "size > 1048576", "size > ddevp::MAX_DERIVED")
    code = replace(code, "    out.clear();", "    ddevp::discard(out);\n    if data.len > ddevp::MAX_FRAME { return false; }")
    path.write_text(code)


def outbound(src, provider, deps):
    for path in deps.glob("*.goose"):
        if path.name in ("fixture.goose","dd_https.goose"):
            continue
        dest = src/path.name
        if dest.exists():
            raise ValueError(f"duplicate module {dest}")
        shutil.copyfile(path, dest)
    for name in ("trust", "publication", "content", "tcp", "resolver"):
        code = (provider/(name+".goose")).read_text().replace("import ascii;", "import platform.ascii;")
        (src/("worker_tcp.goose" if name == "tcp" else name+".goose")).write_text(code)
    adapter = (provider/"adapter.goose").read_text().split("fn send(")[0]
    adapter = replace(adapter, "let ALLOW_CLEARTEXT = false;", "let ALLOW_CLEARTEXT = true;")
    adapter = replace(adapter, r"find_byte(req.headers[..], '\n', pos)", "find_byte(req.headers[..], 0, pos)")
    client = (HERE/"https.goose").read_text() + (HERE/"resolution.goose").read_text()
    (src/"platform/curl.goose").write_text(client + adapter)
    path = src/"dd_server.goose"
    options = ""
    for flag, field in (("https-ca-file", "ca_file"), ("https-resolv-conf", "resolver_file"),
                        ("https-routes", "routes_file"), ("http-routes", "http_routes_file")):
        options += f"""        }} else if s == "--{flag}" || ascii_starts_with(s,"--{flag}=") {{
            if !client::option(s,"--{flag}",i,argc,client::{field}) {{ process::exit(1); return false; }}
"""
    options += """        } else if ascii_starts_with(s,"--https-") || ascii_starts_with(s,"--http-") {
            write_stderr("dd: unknown outbound option\\n");
            process::exit(1);
            return false;
"""
    marker = '        } else if s == "--data-dir" && i + 1 < argc {'
    code = replace(path.read_text(), marker, options+marker)
    code = replace(code, "    if !parse_server_args() { return; }", """    if !parse_server_args() { return; }
    if !client::configure() { process::exit(1); return; }""")
    code = replace(code, "[--data-dir DIR]", "[--data-dir DIR] [--https-ca-file PEM] [--https-resolv-conf FILE] [--https-routes FILE] [--http-routes FILE]")
    path.write_text("import platform.curl;\n"+code)
    path = src/"dd_outbound.goose"
    code = cut(path.read_text(),"extern fn http_cancel_set", "const OUTBOUND_LIMIT", "import platform.tcp;\n")
    code = code.replace("http_cancel_set(", "client::cancel_slot(")
    code = replace(code,"http_close(); return;", "return;")
    code = replace(code,"thread_fn transfer_worker() {","thread_fn transfer_worker() {\n    tcp::detach_server_sockets();")
    code = replace(code, "        assert(qput(done));", r'''        if done.bytes.len > 60000 {
            done.bytes.clear();
            done.bytes.append("{\"error\":\"transfer too large\"}");
        }
        assert(qput(done));''')
    code = replace(code, "if transfer_count >= OUTBOUND_LIMIT", "if pay.len + rules.len > 60000 || transfer_count >= OUTBOUND_LIMIT")
    code = replace(code, "        qlimit<Transfer>", "        client::open_slots();\n        qlimit<Transfer>")
    code = replace(code, "    for tid in transfer_threads { thread_wait(tid); }", "    for tid in transfer_threads { thread_wait(tid); }\n    client::close_slots();")
    path.write_text(code)


def compiler(src):
    path = src/"dd_artifact.goose"
    code = cut(path.read_text(),"extern fn dd_artifact_id", "fn scriptw_emit(")
    code = cut(code, "// stdin carries", "fn scriptw_install(")
    code = code[:code.index("fn scriptw_prepare(")]
    code = replace(code,"import platform.crypto;","")
    code = replace(code,"    var digest: u8[32] = [0;32];\n    if !webcrypto::digest(2,data[..end],digest) ||",
                   "    var digest: u8[>..] = [];\n    sha256_bytes(data[..end],digest);\n    if")
    # Native handle transfers cannot cross the standalone process boundary.
    code += "fn dd_guest_resumes() -> i64 { return 0; }\n"
    path.write_text(code + (HERE/"compiler.goose").read_text())
    path = src/"dd_server.goose"
    path.write_text(replace(path.read_text(),"    if scriptw_compiler_main() { return; }\n",""))
    path = src/"dd_worker.goose"
    path.write_text(replace(path.read_text(),"    if !in_memory { scriptw_artifact_dir(data_dir); }\n",""))


def deployment(src):
    # Only deployment uploads use the larger HTTP budget.
    path = src/"dd_http.goose"
    code = replace(path.read_text(), "fn http_parse_body(buf: const u8[:], max_body_bytes: i64,",
                   "fn http_parse_body(buf: const u8[:], limit: i64,")
    code = replace(code, "    let body_start = req.consumed;", """    let max_body_bytes = if req.method[..] == "POST" && req.path[..] == "/v1/deploy" {
        limit
    } else { min(limit,524288) };
    let body_start = req.consumed;""")
    path.write_text(code)
    path = src/"dd_storage.goose"
    # Goose SQLite provisions the shard in the provider. Its schema checks
    # run outside write transactions, which accept only data mutations.
    code = cut(path.read_text(), "fn init_state_shard_schema(", "fn create_state_shard_schema(", "")
    code = replace(code, "fn create_state_shard_schema(", "fn init_state_shard_schema(")
    start = code.index("    let now_ms = now_unix_ms();", code.index("fn ctrl_save_deployment("))
    end = code.index("    sqlp_i64(p, now_ms);", start)
    code = code[:start] + """    let now_ms = now_unix_ms();
    var p = SqlParams {};
    sqlp_reset(p);
    sqlp_text(p, dep_id[..]);
    sqlp_text(p, worker);
    if !deployment_text(p,source) || !deployment_text(p,config_json) ||
       !deployment_text(p,assets_json) || !deployment_text(p,server_modules_json) { return false; }
    if has_asset_headers {
        if !deployment_text(p,asset_headers) { return false; }
    } else { sqlp_null(p); }
    var empty = SqlParams {};
    sqlp_reset(empty);
    if dd_db_exec(st.control_db, "BEGIN IMMEDIATE", sqlp_finish(empty)) < 0 { return false; }
""" + code[end:]
    detail = code.index("fn ctrl_get_deployment_json(")
    code = code[:detail] + code[detail:].replace("    if res.row_count == 0 { return 0; }",
        "    if res.row_count == 0 { return 0; }\n    if !deployment_fields(res,0,6) { return -1; }", 1)
    path.write_text(replace(code, "fn ctrl_save_deployment(", (HERE/"deployment.goose").read_text()+"\nfn ctrl_save_deployment("))
    path = src/"dd_worker.goose"
    code = replace(path.read_text(), "        let wname = sql_cell_bytes(res, r, 0);",
                   """        if !deployment_fields(res,r,2) {
            rt_record_restore_failure(sql_cell_bytes(res,r,0));
            continue;
        }
        let wname = sql_cell_bytes(res, r, 0);""")
    code = replace(code, "    if res.row_count == 0 || sql_cell_bytes(res, 0, 0) != name {",
                   """    if res.row_count > 0 && !deployment_fields(res,0,2) {
        err_out.append("missing or damaged deployment object");
        return ERR_STORAGE_UNAVAILABLE;
    }
    if res.row_count == 0 || sql_cell_bytes(res, 0, 0) != name {""")
    path.write_text(code)


def process_storage(src):
    # The process host has eight guest lanes plus its synchronous lane.
    path = src/"scriptw/host.goose"
    code = replace(path.read_text(), "const SYNC_LANE: i64 = 128;", "const SYNC_LANE: i64 = 8;")
    path.write_text(code)
    path = src/"dd_scheduler.goose"
    code = cut(path.read_text(), "    // Native admission", "    g_fetch.fd = tcp::completion_fd();", "")
    # The process SQL owner supplies its own dispatch and recovery protocol.
    code = replace(code, "WRITE_GROUP_BYTES: i64 = 1 << 20", "WRITE_GROUP_BYTES: i64 = 49152")
    path.write_text(replace(code, "!enqueue_sql(copy(request))", "!qput(request)"))
    path = src/"platform/process.goose"
    code = replace(path.read_text(), 'extern fn cpus() -> i64 = "posix_cpus";', "fn cpus() -> i64 { return 1; }")
    code = replace(code, 'extern fn rename_new(from: const u8[:], to: const u8[:]) -> bool = "posix_rename_new";',
                   "fn rename_new(from: const u8[:], to: const u8[:]) -> bool { return false; }")
    path.write_text(code)
    path = src/"dd_storage.goose"
    code = cut(path.read_text(), "        if job.token >= STATE_SHARDS {", "        var rows: u8[>..] = [];", "")
    # The event loop never opens a shard here, so it cannot read one itself.
    code = replace(code, "const LOCAL_STORAGE: bool = true;", "const LOCAL_STORAGE: bool = false;")
    code = replace(code, 'extern fn sql_epoch(db: i64, idle: i64) -> i64 = "sql_epoch";',
                   "fn sql_epoch(db: i64, idle: i64) -> i64 { return -1; }")
    path.write_text(replace(code, "return if enqueue_sql(SqlJob", "return if qput(SqlJob"))


def process_receipts(dest):
    # The provider applies each command to a private page set and rejects
    # unsupported triggers. Its allocated revision is known before pages
    # are published. Transfer it only inside a successful sealed receipt.
    path = dest/"dd_storage.goose"
    code = path.read_text()
    # Only the dispatched writer can checkpoint its existing shard.
    code = replace(code, "    let db = ddsql::open(leaf[..]);", """    ddsql::allow_checkpoints = writer;
    let db = ddsql::open(leaf[..]);
    ddsql::allow_checkpoints = false;""")
    # COMMIT has synced the log and released the write lock. Seal its
    # receipt before maintenance, then close before serving the next job.
    code = replace(code, "            dd_db_close(job.db);",
                   "            if !ok || !(commit || job.write) { dd_db_close(job.db); }")
    seal = "        assert(linux::write(channel,record[..8]) == 8);"
    code = replace(code, seal, seal + """
        if ok && (commit || job.write) {
            checkpoint_shard(job.db);
            dd_db_close(job.db);
        }""")
    start = code.index("        // A trigger may", code.index("fn commit_step("))
    end = code.index("        // Only a freshly committed", start)
    code = code[:start] + """        st.verified_revision = st.shard_versions[state_shard_index(worker,binding,entity)];
""" + code[end:]
    code = replace(code, "    for _ in job.group_count {\n        if b.len-pos < 24",
                   "    for pos_index in job.group_count {\n        if b.len-pos < 24")
    code = replace(code, "        if get_i64_le(b,pos+16) < 0 { return false; }",
                   """        let expected = get_i64_le(b,pos+16);
        if expected == -1 || expected < -1-pos_index { return false; }""")
    code = replace(code, "    if ok { buf.append(data); }", """    if ok && result.committed > 0 {
        for j in SCRIPTW_SLOTS { put_i64_le(buf,result.revisions[j]); }
    }
    if ok { buf.append(data); }""")
    code = replace(code, "        out.append(buf[40..]);", """        var start = 40;
        if token >= 0 && memory.committed > 0 {
            assert(buf.len >= start + SCRIPTW_SLOTS*8);
            for j in SCRIPTW_SLOTS {
                memory.revisions[j] = get_i64_le(buf,start);
                start += 8;
            }
        }
        out.append(buf[start..]);""")
    code = replace(code, "            return -2-lost.token;", "            return completion_token(i,-2-lost.token);")
    code = replace(code, "        sql_intents[i].bytes.clear();\n        return token;",
                   "        sql_intents[i].bytes.clear();\n        return completion_token(i,token);")
    path.write_text(code + "\n" + (HERE/"readers.goose").read_text())


def install(work, src, tree, provider, deps, opt):
    sql_registration.register(work,src,work/"out/dd-sql")
    dd.bind_server_platform(src)
    crypto(src,provider)
    outbound(src,provider,deps)
    compiler(src)
    deployment(src)
    process_storage(src)
    live_registered.install(src, fault_controls=False)
    live_registered.watch_sql(src)
    native_build.prepare_driver(src,tree)
    build.install_runner_bindings(tree)
    full_guest.install(tree,src,artifacts=True)
    artifact_guest.cache_binding(tree)
    dest = tree/"src/guest"
    live_registered.install_workers(dest,src)
    process_receipts(dest)
    listener_options(tree)
    limits(tree)
    storage_replies(tree)
    services(tree)
    image_transfer(tree)
    storage_opt.install(tree)
    native_artifacts(tree)
    digest = hashlib.sha256(opt.encode())
    for tool in (goosew, bootstrap):
        digest.update(hashlib.sha256(tool.read_bytes()).digest())
    for module in sorted((tree/"src").rglob("*")):
        if module.is_file():
            digest.update(module.relative_to(tree).as_posix().encode())
            digest.update(hashlib.sha256(module.read_bytes()).digest())
    with (dest/"dd_artifact.goose").open("a") as f:
        f.write(f'\nconst BUILD_ID: const u8[:] = "{digest.hexdigest()}";\n')


def native_artifacts(tree):
    # Reuse the pinned HTTPS provider's private x64 linker and CPUID-gated
    # streaming SHA-256. Only the server gets these bindings, never JS guests.
    sys.path.insert(0, str(work/"https/tests/dd"))
    import native
    native.install_file_equal(tree, build)
    guest = tree/"src/guest"
    native.enable_sha_hw(guest)
    path = guest/"dd_crypto.goose"
    code = cut(path.read_text(), "const SHA256_K:", "fn sha1_bytes(", """import guest.sha256;

fn sha256_bytes(msg: const u8[:], out: u8[>..]&) {
    let digest = bignum::sha256(msg);
    out.append(digest[..]);
}

""")
    path.write_text(code)


def listener_options(tree):
    # The standalone host only binds DD listeners. Match host/native/posix.c
    # so a restart can reclaim the port while closed connections are in TIME_WAIT.
    path = tree/"src/aot/support/runner.goose"
    code = replace(path.read_text(), "        if op == 1 { return sys_bind(fd, addr, 28); }",
                   """        if op == 1 {
            var enabled: u32[1] = [1];
            let result = sys_set_option(fd, 1, 2, enabled, 4); // SOL_SOCKET, SO_REUSEADDR
            if result < 0 { return result; }
            // Accepted sockets inherit TCP_NODELAY, matching native dd.
            let delay = sys_set_option(fd, 6, 1, enabled, 4); // IPPROTO_TCP, TCP_NODELAY
            if delay < 0 { return delay; }
            return sys_bind(fd, addr, 28);
        }""")
    path.write_text(code)


def services(tree):
    # Only a cold synchronous call needs a private template. Deploys and
    # ordinary cache misses still publish to the shared eight-module set.
    path = tree/"src/guest/dd_wasm.goose"
    code = replace(path.read_text(), "fn scriptw_rebuild(worker: i64, err: u8[>..]&)",
                   "fn scriptw_rebuild(worker: i64, err: u8[>..]&, service: bool = false)")
    code = replace(code, "w.modules_off + w.modules_len], err);", "w.modules_off + w.modules_len], err, service);")
    code = replace(code, "if !scriptw_rebuild(worker, err)", "if !scriptw_rebuild(worker, err, lane == SYNC_LANE)")
    path.write_text(code)
    path = tree/"src/guest/dd_artifact.goose"
    code = replace(path.read_text(), "required: bool, fresh: bool)", "required: bool, fresh: bool, service: bool)")
    # The native template owns the installed data. Charge the Wasm length
    # against the module limit without keeping another copy.
    code = replace(code, "    script_publish(key,data[ARTIFACT_HEADER..ARTIFACT_HEADER+n],native,tag);",
                   """    if !service && !distribute_template(key,tag,data[ARTIFACT_HEADER+n..end]) {
        image_failed = true;
        dd_guest_close(native);
        return false;
    }
    stop_sync_executor();
    if service { start_service_executor(key,native,tag); }
    else { script_publish(key,"",native,tag,n); }""")
    path.write_text(code)
    path = tree/"src/scriptw/host.goose"
    code = replace(path.read_text(), "var inherited: Template[8] = [Template {};8];",
                   "var inherited: Template[SCRIPT_MODULES+1] = [Template {};SCRIPT_MODULES+1];")
    code = replace(code, "    inherited = [Template {};8];", "    inherited = [Template {};SCRIPT_MODULES+1];")
    code = cut(code, "        let stop = ScriptTask { key: -1, .. };\n        script_send(SYNC_LANE,stop);",
               "    }\n    script_unpack(reply.message", "        stop_sync_executor();\n")
    path.write_text(code + "\n" + (HERE/"service.goose").read_text())


def image_transfer(tree):
    path = tree/"src/scriptw/host.goose"
    code = replace(path.read_text(), "    for pid in core_threads { assert(pid < 0); }", "")
    code = replace(code, "        let task = core_receive(core);", """        let task = core_receive(core);
        if task.key == SCRIPTW_INSTALL { receive_template(task); continue; }
        if task.key == SCRIPTW_DISCARD { discard_template(task.status); continue; }""")
    path.write_text(code + "\n" + (HERE/"image_transfer.goose").read_text())

    path = tree/"src/guest/dd_worker.goose"
    # Reset the transient error even when validation fails before compilation.
    code = replace(path.read_text(), "    var is_wasm = false;", "    image_failed = false;\n    var is_wasm = false;")
    code = replace(code, "        return ERR_BAD_REQUEST;\n    }\n    if !ctrl_save_deployment(",
                   "        return if image_failed { ERR_OVERLOADED } else { ERR_BAD_REQUEST };\n    }\n    if !ctrl_save_deployment(")
    code = replace(code, "        return ERR_RUNTIME;\n    }\n    let rc = ctrl_rollback(",
                   "        return if image_failed { ERR_OVERLOADED } else { ERR_RUNTIME };\n    }\n    let rc = ctrl_rollback(")
    path.write_text(code)

    aot = tree/"src/aot"
    path = aot/"x64_process.goose"
    imports = ("target", "watch", "write", "read", "ack", "wait", "finish", "discard")
    selectors = "".join(f'name == "dd_image_{name}" || ' for name in imports)
    path.write_text(replace(path.read_text(), 'name == "gl_interrupt" ||', selectors + 'name == "gl_interrupt" ||'))
    path = aot/"support/runner.goose"
    code = replace(path.read_text(), "alloc_shared_buffer(GL_BASE+GL_QUEUES*GL_RING)",
                   "alloc_shared_buffer(DD_IMAGE_BASE+DD_IMAGE_LIMIT)")
    code = replace(code, "fn gl_reap(slot: i64, blocking: bool) {", """fn gl_reap(slot: i64, blocking: bool) {
    if buffer_get(dd_watch_word(slot)) != 0 { return; }""")
    code = replace(code, "fn gl_lock(base: i64, key: i64)", "fn gl_lock(base: i64, key: i64, inbox: i64 = 0)")
    # A worker may die holding its inbox. Bound the supervisor's wait but
    # still unregister the waiter before returning to the recovery path.
    code = replace(code, "fn gl_acquire_ring(q: i64) {", "fn gl_acquire_ring(q: i64, timed: bool) -> bool {")
    code = replace(code, "    if buffer_cas(q+8,0,1) == 0 { return; }", """    if buffer_cas(q+8,0,1) == 0 { return true; }
    var acquired = true;""")
    code = replace(code, "        if view_now()-start > 5000000000 { host_fail(); }",
                   """        if timed && view_now()-start > 25000000 { acquired = false; break; }
        if view_now()-start > 5000000000 { host_fail(); }""")
    code = replace(code, "    }\n}\n\nfn gl_lock(", "    }\n    return acquired;\n}\n\nfn gl_lock(")
    code = replace(code, "        gl_acquire_ring(q);", """        if inbox != 0 { buffer_set(inbox,q); }
        if !gl_acquire_ring(q,inbox != 0) { return 0; }""")
    code = replace(code, "    let q = gl_lock(gl_state(),key);\n    let count = buffer_get(q+32);",
                   """    let base = gl_state();
    let q = gl_lock(base,key,dd_take_target(base));
    if q == 0 { return 0; }
    let count = buffer_get(q+32);""")
    path.write_text(code + "\n" + (HERE/"image_runner.goose").read_text())


def storage_replies(tree):
    # Process lanes cannot use the supervisor's SQLite handles. Exchange an
    # opaque row identity on the same ordered bridge as the read itself.
    path = tree/"src/scriptw/host.goose"
    code = replace(path.read_text(), "    scheduled_read: bool = false,", """    scheduled_read: bool = false,
    kv: KvRows = KvRows {},
    kv_index: i64 = -1,
    kv_binding: i64 = 0,
    kv_query: u8[>..] = [],
    point_id: i64 = 0,
    point_data: u8[>..] = [],""")
    code = replace(code, "                io.waiting = true;", """                io.waiting = true;
                if op == 1 { offer_kv(io,buf[..ends[1]],ends[0],transfer); }
                if memory && buf[ends[1]] == 'p' { transfer.cache_id = io.point_id; }""")
    code = replace(code, "StorageToken { expected: token.expected, .. }",
                   "StorageToken { cache_id: token.cache_id, reuse: token.reuse, expected: token.expected, .. }")
    code = replace(code, "fn retire_native(io: ScriptIO&) {", """fn retire_native(io: ScriptIO&) {
    io.kv.count = 0;
    io.kv.bytes.clear();
    io.kv_query.clear();
    io.kv_index = -1;
    io.point_id = 0;
    io.point_data.clear();""")
    code = replace(code, """            io.reply.append(task.data);
            let status = if task.status == 0 { task.data.len } else { task.status };""",
                   "            let status = resume_reply(io,task);")
    path.write_text(code + "\n" + (HERE/"storage_reply.goose").read_text())


def server_output(tree):
    # A CLI's cumulative 256 MiB budget can expire halfway through an
    # unrelated deployment. Only the DD server defaults to no lifetime cap.
    # Preserve the read/list limits and operator-supplied --output-limit.
    aot = tree/"src/aot"
    host = aot/"x64_host.goose"
    host.write_text(replace(host.read_text(), """    x64_mov_ri32(a, RAX, 268435456);
    x64_mov_mr(a, true, R15, OUTPUT_LIMIT, RAX);
    host_next_arg(a, done); // program name""", """    x64_mov_mi32(a, true, R15, OUTPUT_LIMIT, -1);
    host_next_arg(a, done); // program name"""))

    # Expose the existing counter only to wtime's private support module.
    # There is a single writer in the supervisor. Check before charging so
    # exhaustion returns a failed atomic write instead of trapping the host.
    path = aot/"x64_process.goose"
    code = replace(path.read_text(), 'name == "output_limit" {',
                   'name == "output_limit" || name == "file_written" {')
    path.write_text(replace(code, "x64_mov_rm(a, true, RAX, RAX, OUTPUT_LIMIT);",
                            'x64_mov_rm(a, true, RAX, RAX, if name == "file_written" { FILE_WRITTEN } else { OUTPUT_LIMIT });'))
    path = aot/"support/process.goose"
    code = replace(path.read_text(), "extern fn output_limit() -> i64;", """extern fn write_limit() -> u64 = "output_limit";
extern fn file_written() -> u64;
fn output_limit() -> i64 {
    let n = write_limit() as i64;
    return if n == -1 { 268435456 } else { n };
}""")
    path.write_text(replace(code, """    charge_output(size);
    var name: u8[256]""", """    if (size as u64) > write_limit() - file_written() { return 0; }
    charge_output(size);
    var name: u8[256]"""))


def limits(tree):
    server_output(tree)
    # Process queues have fixed-size message slots. Budget the encoded job,
    # headers, logs and codec expansion separately from the worker payload.
    runner = tree/"src/aot/support/runner.goose"
    runner.write_text(replace(runner.read_text(), "const GL_PACKET: i64 = 65536;",
                             "const GL_PACKET: i64 = 1048576;"))
    path = tree/"src/scriptw/host.goose"
    # Cache misses use the synchronous lane. Preserve the running worker
    # after a successful warm fetch. Validation and failures still reap it.
    code = replace(path.read_text(), "    if reply.message.op < 0 {",
                   "    if reply.message.op < 0 && (!warm || reply.message.op != -2) {")
    code = replace(code, "if len <= 67108864 {",
                   "if len <= 524288 && dst.len <= 524288 - (len as i64) {")
    code = replace(code, "    let local_token = StorageToken", """    if data.len > 524288 {
        if key == 0 { script_evict(lane); }
        return -1;
    }
    let local_token = StorageToken""")
    code = replace(code, "    if lane != SYNC_LANE { executor::release(); }\n    script_publish(lane,op,io.local_reads",
                   """    if io.logs.len + io.errors.len > 131072 {
        io.logs.clear();
        io.errors.clear();
        io.errors.append("console output too large");
    }
    if lane != SYNC_LANE { executor::release(); }
    script_publish(lane,op,io.local_reads""")
    path.write_text(code)
    path = tree/"src/guest/dd_encoding.goose"
    code = replace(path.read_text(), "g_encoding.buffered + headers.len + body.len <= ENCODE_BYTES",
                   "headers.len + body.len <= 524288 && g_encoding.buffered + headers.len + body.len <= ENCODE_BYTES")
    path.write_text(code)
    path = tree/"src/guest/dd_host.goose"
    code = path.read_text()
    code = replace(code,"    assert(g_srv.data_dir.len == 0 && g_srv.private_token.len > 0);",r'''    if g_srv.data_dir.len != 0 || g_srv.private_token.len == 0 {
        write_stderr("Use a disposable working directory, --data-dir= and --private-token\n");
        process::exit(1);
        return;
    }''')
    # Keep admission and draining. Only the synchronous validation lane
    # needs a new snapshot when a module is published.
    path.write_text(replace(code, "    if rotating { retire_executors(); }", ""))

    path = tree/"src/guest/dd_scheduler.goose"
    code = replace(path.read_text(), "    if rc == SCRIPTW_COLD {", """    if rc == SCRIPTW_COLD {
        if g_fetch.active > 1 {
            g_fetch.jobs[slot].refused = 503;
            complete_fetch(slot, -1, "", "", "", true);
            return;
        }""")
    # The parser still owns the current request on a synchronous admission
    # failure. Requeueing those bytes would retry the same request forever.
    code = replace(code, "logs: const u8[:], errors: const u8[:]) {\n    let job = g_fetch.jobs[slot];",
                   "logs: const u8[:], errors: const u8[:], admitting: bool = false) {\n    let job = g_fetch.jobs[slot];")
    code = replace(code, 'complete_fetch(slot, -1, err[..], "", "");',
                   '''if image_failed { g_fetch.jobs[slot].refused = 503; }
            complete_fetch(slot, -1, err[..], "", "", true);''')
    code = replace(code, 'complete_fetch(slot, -1, "Scriptw worker unavailable", "", "");',
                   'complete_fetch(slot, -1, "Scriptw worker unavailable", "", "", module_key != 0);')
    code = replace(code, "    if conn.active && !conn.close_after_write &&",
                   "    if !admitting && conn.active && !conn.close_after_write &&")
    code = replace(code, "    let can_memoize = repeated", """    if input.len > 524288 {
        send_error(cidx, ERR_BAD_REQUEST, "Scriptw request exceeds 512 KiB", head, req.keep_alive);
        return;
    }
    let can_memoize = repeated""")
    path.write_text(code)


def main(opt):
    src = work/"current"
    tree = work/"wt"
    shutil.copytree(source, src, ignore=shutil.ignore_patterns("wtime"))
    templates.unpark(src)
    for folder in ("src", "scripts"):
        shutil.copytree(wtime/folder, tree/folder, ignore=shutil.ignore_patterns("guest"))
    install(work, src, tree, work/"https/integrations/dd", work/"https/build", opt)
    result = work/"result"
    result.mkdir()
    artifact_guest.link_host(result, tree, goosew, bootstrap, opt, "guest/dd_host.goose",
                             lower=dd_link.intrinsics)


if __name__ == "__main__":
    main(sys.argv[6])
