"""Standalone Goose storage transaction fast-path optimizations.

Integrated directly into experiments/standalone/stage.py so every pinned
standalone build reproduces all optimizations from this repository without
editing sibling provider checkouts.
"""
from pathlib import Path
from event_loop import replace

HERE = Path(__file__).resolve().parent


def install(tree):
    sqlite = tree / "src/sqlite"
    guest = tree / "src/guest"
    aot = tree / "src/aot"
    linux_dir = tree / "src/linux"

    patch_x64_and_linux_io(aot, linux_dir)
    patch_wal(sqlite)
    patch_zero_loops(sqlite)
    patch_leaf_and_memory(sqlite)
    patch_live_wal_and_write(sqlite)
    patch_sql_owner_and_write(sqlite)
    patch_checkpoint(sqlite)
    patch_dd_storage(guest)


def patch_x64_and_linux_io(aot, linux_dir):
    # 1. Add wt_write op==3 full-slice pwrite64 fast path (preserving op==0's
    #    4096-byte chunk contract) so multi-frame WAL appends issue one pwrite64.
    proc = aot / "x64_process.goose"
    proc.write_text(replace(
        proc.read_text(),
        """        x64_test_rr(a, true, RAX, RAX);
        x64_jcc(a, CC_NE, slow);
        x64_mov_rm(a, true, RSI, RSP, 40); // ptr
        x64_mov_rm(a, true, RDX, RSP, 32); // size
        host_range(a, RSI, RDX, fail);
        // Preserve wtime's 4096-byte per-call write chunk contract (L8 partial I/O
        // and rollback-journal fault boundaries) while still avoiding the 64 KiB
        // support_enter bounce copy.
        let write_ok = x64_new_label(a);
        x64_cmp_ri(a, true, RDX, 4096);
        x64_jcc(a, CC_BE, write_ok);
        x64_mov_ri32(a, RDX, 4096);
        x64_bind(a, write_ok);""",
        """        let do_pwrite = x64_new_label(a);
        let write_ok = x64_new_label(a);
        x64_test_rr(a, true, RAX, RAX);
        x64_jcc(a, CC_E, do_pwrite);
        x64_cmp_ri(a, true, RAX, 3);
        x64_jcc(a, CC_NE, slow);
        x64_bind(a, do_pwrite);
        x64_mov_rm(a, true, RSI, RSP, 40); // ptr
        x64_mov_rm(a, true, RDX, RSP, 32); // size
        host_range(a, RSI, RDX, fail);
        x64_mov_rm(a, true, RAX, RSP, 8);  // reload op (host_range clobbers RAX)
        x64_cmp_ri(a, true, RAX, 3);
        x64_jcc(a, CC_E, write_ok);
        x64_cmp_ri(a, true, RDX, 4096);
        x64_jcc(a, CC_BE, write_ok);
        x64_mov_ri32(a, RDX, 4096);
        x64_bind(a, write_ok);""",
    ))

    # 2. Match stock SQLite PRAGMA synchronous=FULL on Linux: use fdatasync
    #    (wt_ctl op 4) for regular files while keeping fsync (op 3) for dirs,
    #    and expose write_at_bulk() for full-slice WAL pwrite64.
    f = linux_dir / "file.goose"
    code = f.read_text()
    code = replace(
        code,
        """fn sync(file: const File&) -> i64 {
    if file.handle == 0 { return BAD_FD; }
    return control(file.handle-1, 3, 0);
}""",
        """fn sync(file: const File&) -> i64 {
    if file.handle == 0 { return BAD_FD; }
    return control(file.handle-1, 4, 0);
}""",
    )
    code += """
fn write_at_bulk(file: const File&, offset: i64, src: const u8[:]) -> i64, i64 {
    if file.handle == 0 { return 0, BAD_FD; }
    if !valid_extent(offset, src.len) { return 0, INVALID; }
    var done: i64 = 0;
    while done < src.len {
        let n = write_at_op(src[done..], file.handle-1, offset+done, 3);
        if n < 0 { return done, n; }
        if n == 0 { return done, -5; }
        done += n;
    }
    return done, 0;
}
"""
    f.write_text(code)


def patch_wal(sqlite):
    # Use native x86-64 WAL checksum across all page-sized accumulate() calls.
    wal = sqlite / "wal.goose"
    code = wal.read_text()
    code = replace(code, "import binary;", "import binary;\nimport linux.shared;")
    code = replace(
        code,
        "fn accumulate(sum: WalSum&, data: const u8[:]) {",
        """fn accumulate(sum: WalSum&, data: const u8[:]) {
    if data.len >= 64 && (data.len & 7) == 0 {
        let a, b = linux::wal_checksum(data, sum.a as i64, sum.b as i64, sum.big);
        sum.a = a as u32;
        sum.b = b as u32;
        return;
    }""",
    )
    wal.write_text(code)

    # Avoid per-byte zero-fill loop in encode_suffix.
    wa = sqlite / "wal_append.goose"
    code = wa.read_text()
    code = replace(
        code,
        "    out.resize(count * FRAME_SIZE, 0);",
        """    let want = count * FRAME_SIZE;
    while out.len < want { out.append(ZERO_PAGE[..min(want - out.len, PAGE_SIZE)]); }""",
    )
    wa.write_text(code)


def patch_zero_loops(sqlite):
    # Direct AOT lowers per-byte zero loops and vec.resize(n, 0) to byte loops.
    # Copy an immutable ZERO_PAGE span instead.
    create = sqlite / "create.goose"
    code = create.read_text()
    code = replace(
        code,
        "const PAGE_SIZE: i64 = 4096;",
        "const PAGE_SIZE: i64 = 4096;\nconst ZERO_PAGE: u8[4096] = [0; 4096];",
    )
    code = replace(
        code,
        "    for i in data.len { data[i] = 0; }\n    data[0] = 5;",
        "    data.move_from(ZERO_PAGE[..data.len]);\n    data[0] = 5;",
    )
    create.write_text(code)

    idx = sqlite / "index.goose"
    code = idx.read_text()
    code = replace(
        code,
        "fn clear_leaf(data: u8[:], kind: u8) {\n    for i in data.len { data[i] = 0; }",
        "fn clear_leaf(data: u8[:], kind: u8) {\n    data.move_from(ZERO_PAGE[..data.len]);",
    )
    idx.write_text(code)

    pager = sqlite / "pager.goose"
    code = pager.read_text()
    code = replace(
        code,
        "    ready: bool = false,\n}",
        "    ready: bool = false,\n    layout_verified: bool = false,\n    max_kv_rev: i64 = -1,\n    max_mem_rev: i64 = -1,\n    max_meta_rev: i64 = -1,\n}",
    )
    code = replace(
        code,
        "        let data = edit(tx,n);\n        for i in data.len { data[i] = 0; }",
        "        let data = edit(tx,n);\n        data.move_from(ZERO_PAGE[..data.len]);",
    )
    code = replace(
        code,
        "    var blank: u8[PAGE_SIZE] = [0; PAGE_SIZE];\n    tx.dirty.append(blank[..]);",
        "    tx.dirty.append(ZERO_PAGE[..]);",
    )
    code = replace(
        code,
        "        let trunk = edit(tx,head);\n        for i in trunk.len { trunk[i] = 0; }",
        "        let trunk = edit(tx,head);\n        trunk.move_from(ZERO_PAGE[..trunk.len]);",
    )
    # Keep page 1 as the final commit frame even when an earlier command staged
    # a freelist update onto page 1.
    code = replace(
        code,
        """fn seal_group(tx: ChangeSet&) -> bool {
    if tx.db.local || tx.ready || tx.numbers.len == 0 { return false; }
    bump_generation(tx);
    tx.ready = true;
    return true;
}""",
        """fn seal_group(tx: ChangeSet&) -> bool {
    if tx.db.local || tx.ready || tx.numbers.len == 0 { return false; }
    bump_generation(tx);
    let last = tx.numbers.len - 1;
    for n, idx in tx.numbers {
        if n == 1 && idx < last {
            var p1: u8[PAGE_SIZE] = [0; PAGE_SIZE];
            p1[..].move_from(tx.dirty[idx * PAGE_SIZE..(idx + 1) * PAGE_SIZE]);
            for j in idx..last {
                tx.numbers[j] = tx.numbers[j + 1];
                tx.dirty[j * PAGE_SIZE..(j + 1) * PAGE_SIZE].move_from(
                    tx.dirty[(j + 1) * PAGE_SIZE..(j + 2) * PAGE_SIZE]);
            }
            tx.numbers[last] = 1;
            tx.dirty[last * PAGE_SIZE..(last + 1) * PAGE_SIZE].move_from(p1[..]);
            break;
        }
    }
    tx.ready = true;
    return true;
}""",
    )
    pager.write_text(code)


def patch_leaf_and_memory(sqlite):
    leaf = sqlite / "leaf.goose"
    code = leaf.read_text()
    code = replace(code, "import binary;", "import binary;\nimport linux.shared;")
    # Avoid 48 KiB create_shard() allocation in shard_layout().
    code = replace(
        code,
        "fn shard_layout(db: Database) -> bool {\n    return state_size(db.pages) && mutable_layout(db,false);\n}",
        "fn shard_layout(db: Database) -> bool {\n    var mkv: i64 = -1;\n    var mmem: i64 = -1;\n    var mmeta: i64 = -1;\n    return shard_layout_checked(db, \"\", mkv, mmem, mmeta);\n}",
    )
    # Zero-allocation persisted_floor read.
    code = replace(
        code,
        """fn persisted_floor(db: Database) -> i64 {
    var cur = Cursor { db: db, .. };
    var row = Row {};
    if start(cur, 2).len != 0 || binary::u16be(page(db, 2), 3) != 1 { return -1; }
    let found, why = next(cur, row);
    if !found || why.len != 0 || row.rowid != 1 || row.values.len != 2
        || row.values[0].kind != Kind.Null || row.values[1].kind != Kind.Integer {
        return -1;
    }
    return row.values[1].integer;
}""",
        """fn persisted_floor(db: Database) -> i64 {
    return persisted_floor_fast(db);
}""",
    )
    # Reuse validated layout and max-revision scans (kv, mem, meta) in reserve_versions.
    code = replace(
        code,
        "    if !shard_layout(db) { return \"unsupported shard layout\"; }",
        "    if !tx.layout_verified && !shard_layout(db) { return \"unsupported shard layout\"; }",
    )
    code = replace(
        code,
        "    if !floor_covers(db, 5, 7, base) || !floor_covers(db, 7, 3, base) {",
        "    if (tx.max_mem_rev >= 0 && tx.max_mem_rev > base) || (tx.max_mem_rev < 0 && !floor_covers(db, 5, 7, base))"
        " || (tx.max_meta_rev >= 0 && tx.max_meta_rev > base) || (tx.max_meta_rev < 0 && !floor_covers(db, 7, 3, base)) {",
    )
    code = replace(
        code,
        "    if !floor_covers(db, 3, 6, base) { return \"invalid KV record or version\"; }",
        "    if (tx.max_kv_rev >= 0 && tx.max_kv_rev > base) || (tx.max_kv_rev < 0 && !floor_covers(db, 3, 6, base)) { return \"invalid KV record or version\"; }",
    )
    # Fast O(log N) in-place value-only update path before full scan, and
    # avoid unconditionally dirtying root page 5 on leaf-only updates.
    code = replace(
        code,
        "    if mutable && !collect_free(tx.db,if cache { 3 } else { 12 },tx.free) { return \"invalid freelist\"; }\n"
        "    for n in tx.numbers { if n == number { return \"duplicate table edit\"; } }\n"
        "    let db = tx.db;\n"
        "    let _ = edit(tx, number);",
        "    for n in tx.numbers { if n == number { return \"duplicate table edit\"; } }\n"
        "    if !cache && !control && try_inplace_upsert(tx, number, changes, ceiling) == 1 { return \"\"; }\n"
        "    if mutable && !collect_free(tx.db,if cache { 3 } else { 12 },tx.free) { return \"invalid freelist\"; }\n"
        "    let db = tx.db;\n"
        "    if !cache && number != 5 { let _ = edit(tx, number); }",
    )
    # Preserve leaf page placement on fallback repacks for memory_state / cache.
    code = replace(
        code,
        """    if cache || number == 5 {
        // Repartition both trees from one private page pool on membership
        // changes. A value-only refresh preserves every index page.
        for n in layout.tables { if !retire(tx.free,n) { return "invalid mutable child"; } }
        if rebuild {
            for n in layout.indexes { if !retire(tx.free,n) { return "invalid index child"; } }
        }
        var kept: Cell[>..] = [];
        for cell in cells { if cell.payload.len != 0 { kept.push(cell); } }
        let err = pack_table(tx,number,kept[..],NO_CHANGES[..]);
        if err.len != 0 || !rebuild { return err; }
        return pack_index(tx,number+1,keys[..],NO_CHANGES[..]);
    }""",
        """    if cache || number == 5 {
        // Preserve existing leaf page numbers in forward order and skip
        // dirtying byte-identical leaves or root pages.
        if rebuild {
            for n in layout.indexes { if !retire(tx.free,n) { return "invalid index child"; } }
        }
        var kept: Cell[>..] = [];
        for cell in cells { if cell.payload.len != 0 { kept.push(cell); } }
        let err = pack_mutable_table(tx,number,kept[..],layout.tables[..]);
        if err.len != 0 || !rebuild { return err; }
        return pack_index(tx,number+1,keys[..],NO_CHANGES[..]);
    }""",
    )
    leaf.write_text(code + "\n" + (HERE / "leaf_fast.goose").read_text())

    # Skip redundant shard_layout in begin_memory when already validated, use
    # O(log N) indexed lookup on memory_meta for existing entities, and stage
    # memory_meta (page 7) before memory_state (leaf pages) so WAL frame index 1
    # is always page 7 for torn-WAL cold recovery classification.
    mem = sqlite / "memory.goose"
    code = mem.read_text()
    code = replace(
        code,
        """    if tx.ready || tx.numbers.len != 0 || !shard_layout(tx.db) { return Decision.Reject; }
    var row = Row {};
    if cmd.token.len > 0 {
        let hit = memory_lookup(tx.db, 9, cmd.entity, cmd.token, row);
        if hit < 0 { return Decision.Reject; }
        if hit == 1 {
            replay.append(bytes(row, row.values[4]));
            return Decision.Replay;
        }
    }
    let meta = memory_lookup(tx.db, 7, cmd.entity, "", row);
    if meta < 0 { return Decision.Reject; }
    let actual = if meta == 0 { 0 } else { row.values[3].integer };
    if cmd.expected >= 0 && cmd.expected != actual { return Decision.Stale; }
    epoch = if meta == 0 { 1 } else { row.values[4].integer };""",
        """    if tx.ready || tx.numbers.len != 0 || (!tx.layout_verified && !shard_layout(tx.db)) { return Decision.Reject; }
    if cmd.token.len > 0 {
        var rrow = Row {};
        let hit = memory_lookup(tx.db, 9, cmd.entity, cmd.token, rrow);
        if hit < 0 { return Decision.Reject; }
        if hit == 1 {
            replay.append(bytes(rrow, rrow.values[4]));
            return Decision.Replay;
        }
    }
    var actual: i64 = 0;
    epoch = 1;
    if !(tx.layout_verified && lookup_meta_fast(tx.db, cmd.entity, actual, epoch) == 1) {
        var row = Row {};
        let meta = memory_lookup(tx.db, 7, cmd.entity, "", row);
        if meta < 0 { return Decision.Reject; }
        actual = if meta == 0 { 0 } else { row.values[3].integer };
        epoch = if meta == 0 { 1 } else { row.values[4].integer };
    }
    if cmd.expected >= 0 && cmd.expected != actual { return Decision.Stale; }""",
    )
    code = replace(
        code,
        """fn stage_command(tx: ChangeSet&, cmd: Command, items: const Revisions&, version: i64, epoch: i64) -> bool {
    if stage_rows(tx, 5, items, version-1).len != 0 { return false; }
    return stage_meta(tx,cmd.entity,version,epoch) && stage_receipt(tx,cmd,version);
}""",
        """fn stage_command(tx: ChangeSet&, cmd: Command, items: const Revisions&, version: i64, epoch: i64) -> bool {
    if !stage_meta(tx,cmd.entity,version,epoch) { return false; }
    if stage_rows(tx, 5, items, version-1).len != 0 { return false; }
    return stage_receipt(tx,cmd,version);
}""",
    )
    mem.write_text(code)


def patch_live_wal_and_write(sqlite):
    # Propagate guarded flag through publish_mark so writers holding WRITE+CKPT
    # use bulk read_region instead of 24x load_acquire per header check.
    lw = sqlite / "live_wal.goose"
    code = lw.read_text()
    code = replace(
        code,
        "fn publish_mark(r: const WalReader&, retry: bool) -> Pin {",
        "fn publish_mark(r: const WalReader&, retry: bool, guarded: bool = false) -> Pin {",
    )
    code = replace(
        code,
        "    if !consistent(r, mx) { return changed_header(r,retry); }",
        "    if !consistent(r, mx, guarded) { return changed_header(r,retry); }",
    )
    code = replace(
        code,
        "                let result = publish_mark(r,retry);",
        "                let result = publish_mark(r,retry,guarded);",
    )
    lw.write_text(code)

    # Batch new-EOF WAL frame writes into a single bulk pwrite64 syscall
    # (preserving payload-before-header ordering whenever overwriting reused
    # sectors) and avoid per-byte zero loops on SHM region growth.
    lwr = sqlite / "live_write.goose"
    code = lwr.read_text()
    code = replace(
        code,
        "    buf.resize(sqlite::index_bytes(last),0);",
        "    zero_buffer(buf,sqlite::index_bytes(last));",
    )
    code = replace(
        code,
        """    for i in count {
        let offset = i*sqlite::FRAME_SIZE;
        let frame = frames[offset..offset+sqlite::FRAME_SIZE];
        // In a reused sector the old salt remains invalid while its
        // payload changes. Never expose an old payload under new salts
        // at a syscall boundary. New EOF frames use header-first order.
        if start+offset < reuse {
            let bytes,err = linux::write_at(r.log,start+offset+24,frame[24..]);
            if bytes != 4096 || err != 0 { return sqlite::Outcome.Uncertain; }
            observer.phase("payload",i);
        }
        let h, rc = linux::write_at(r.log,start+offset,frame[..24]);
        if h != 24 || rc != 0 { return sqlite::Outcome.Uncertain; }
        observer.phase("header",i);
        if start+offset >= reuse {
            let n, issue = linux::write_at(r.log,start+offset+24,frame[24..]);
            if n != 4096 || issue != 0 { return sqlite::Outcome.Uncertain; }
        }
        observer.phase("frame",i);
    }""",
        """    if start >= reuse {
        let wrote, werr = linux::write_at_bulk(r.log, start, frames);
        if wrote != frames.len || werr != 0 { return sqlite::Outcome.Uncertain; }
        for i in count {
            observer.phase("header",i);
            observer.phase("frame",i);
        }
    } else {
        for i in count {
            let offset = i*sqlite::FRAME_SIZE;
            let frame = frames[offset..offset+sqlite::FRAME_SIZE];
            if start+offset < reuse {
                let bytes,err = linux::write_at(r.log,start+offset+24,frame[24..]);
                if bytes != 4096 || err != 0 { return sqlite::Outcome.Uncertain; }
                observer.phase("payload",i);
            }
            let h, rc = linux::write_at(r.log,start+offset,frame[..24]);
            if h != 24 || rc != 0 { return sqlite::Outcome.Uncertain; }
            observer.phase("header",i);
            if start+offset >= reuse {
                let n, issue = linux::write_at(r.log,start+offset+24,frame[24..]);
                if n != 4096 || issue != 0 { return sqlite::Outcome.Uncertain; }
            }
            observer.phase("frame",i);
        }
    }""",
    )
    code = replace(
        code,
        "    if !index_header(r.region,check[..]) || check[..] != header[..] { return sqlite::Outcome.Uncertain; }",
        "    if !index_header(r.region,check[..],-1,true) || !linux::memeq(check[..],header[..]) { return sqlite::Outcome.Uncertain; }",
    )
    lwr.write_text(code)

    # Replace image.resize(..., 0) in compact_image with zero_buffer.
    win = sqlite / "window.goose"
    code = win.read_text()
    code = replace(
        code,
        "    image.resize(w.pages*4096,0);",
        "    zero_buffer(image,w.pages*4096);",
    )
    win.write_text(code)


def patch_sql_owner_and_write(sqlite):
    owner = sqlite / "sql_owner.goose"
    code = owner.read_text()
    # Drop per-connection shard cache on close.
    code = replace(
        code,
        "    forget_writer(db);",
        "    forget_writer(db);\n    drop_shard_cache(i);",
    )
    # Serve hot point/version/KV reads directly from the validated ShardCache
    # while holding reader pin and WAL_CKPT, and coalesce unlocking WAL_CKPT
    # + WAL_READ+slot into one OFD unlock (bytes 121..127, preserving WAL_DMS=128).
    code = replace(
        code,
        "                var w = pager_linux::Window { db: c.reader.db, wal: c.reader.log, .. };\n"
        "                var before: u8[56] = [0;56];",
        """                if c.target == sqlite::Target.None && scoped_reads < 0 {
                    let cached = cached_shard_read(owner(c.db));
                    if cached != -2 {
                        let start = if guarded { pager_linux::WAL_CKPT } else { pager_linux::WAL_READ + c.reader.slot };
                        let span = if guarded { 7 } else { 1 };
                        c.reader.pinned = false;
                        c.reader.slot = -1;
                        if linux::unlock(c.reader.shm,start,span) != 0 { close(c.db); return -1; }
                        return cached;
                    }
                }
                var w = pager_linux::Window { db: c.reader.db, wal: c.reader.log, .. };
                var before: u8[56] = [0;56];""",
    )
    owner.write_text(code)

    sw = sqlite / "sql_write.goose"
    code = sw.read_text()
    code = replace(
        code,
        "import linux.lock;",
        "import linux.lock;\nimport linux.file;\nimport linux.shared;\nimport os;\n"
        "import sqlite.wal;\nimport sqlite.wal_index;\nimport sqlite.wal_layout;\n"
        "import sqlite.wal_append;\nimport sqlite.leaf;\nimport sqlite.pager;",
    )
    # Coalesce release_writer's 3 contiguous OFD unlocks (WAL_WRITE=120,
    # WAL_CKPT=121, WAL_READ=123..127) into one syscall while preserving WAL_DMS=128.
    code = replace(
        code,
        """fn release_writer(c: Connection&) -> bool {
    forget_writer(c.db);
    // A failed unlock leaves the descriptor unfit for reuse.
    let ckpt = linux::unlock(c.reader.shm,pager_linux::WAL_CKPT,1);
    let write = linux::unlock(c.reader.shm,pager_linux::WAL_WRITE,1);
    let released = pager_linux::release_pin(c.reader);
    if ckpt != 0 || write != 0 || !released { close(c.db); return false; }
    c.active = false;
    c.failed = false;
    return true;
}""",
        """fn release_writer(c: Connection&) -> bool {
    forget_writer(c.db);
    let rc = linux::unlock(c.reader.shm,pager_linux::WAL_WRITE,8);
    c.reader.pinned = false;
    c.reader.slot = -1;
    if rc != 0 { close(c.db); return false; }
    c.active = false;
    c.failed = false;
    return true;
}""",
    )
    # Use guarded=true inside acquire() once WRITE and CKPT are held.
    code = replace(
        code,
        "    if pager_linux::index_header(c.reader.region,c.reader.header[..]) {\n"
        "        let pin = pager_linux::pin_slot(c.reader,true,false,c.reader.may_backfill);",
        "    if pager_linux::index_header(c.reader.region,c.reader.header[..],-1,true) {\n"
        "        let pin = pager_linux::pin_slot(c.reader,true,false,c.reader.may_backfill,true);",
    )
    # Drop cached layout proof on non-memory_group KV/control transactions.
    code = replace(
        code,
        "fn begin(c: Connection&, tx: Pending&, catalog: bool = false) -> i64 {\n    forget_writer(c.db);",
        "fn begin(c: Connection&, tx: Pending&, catalog: bool = false) -> i64 {\n    forget_writer(c.db);\n    drop_shard_cache(owner(c.db));",
    )
    # Route memory_group through unified single-pass cached writer path.
    code = replace(
        code,
        """fn memory_group<G,H>(id: i64, group: G&, hook: H&) -> i64 {
    let i = owner(id);""",
        """fn memory_group<G,H>(id: i64, group: G&, hook: H&) -> i64 {
    return memory_group_fast(id, group, hook);
}

fn memory_group_legacy<G,H>(id: i64, group: G&, hook: H&) -> i64 {
    let i = owner(id);""",
    )
    sw.write_text(code + "\n" + (HERE / "shard_cache.goose").read_text())


def patch_checkpoint(sqlite):
    # Skip redundant WAL/DB sync and duplicate map_index fstat in finish_reset
    # when backfill already synced/mapped. Always sync after truncation.
    lr = sqlite / "live_reset.goose"
    code = lr.read_text()
    code = replace(
        code,
        "fn finish_reset<S>(r: WalReader&, region: u8[:], observer: S&, live: bool) -> sqlite::Outcome {",
        "fn finish_reset<S>(r: WalReader&, region: u8[:], observer: S&, live: bool, already_synced: bool = false, already_mapped: bool = false) -> sqlite::Outcome {",
    )
    code = replace(
        code,
        """    if !restart_header(region[..])
        || !map_index(r,region.len,true,observer)
        || linux::sync(r.log) != 0 {
        return sqlite::Outcome.Failed;
    }
    observer.phase("logsync",0);
    if linux::sync(r.db) != 0 { return sqlite::Outcome.Failed; }""",
        """    if !restart_header(region[..])
        || (!already_mapped && !map_index(r,region.len,true,observer))
        || (!already_synced && linux::sync(r.log) != 0) {
        return sqlite::Outcome.Failed;
    }
    observer.phase("logsync",0);
    if !already_synced && linux::sync(r.db) != 0 { return sqlite::Outcome.Failed; }""",
    )
    lr.write_text(code)

    cp = sqlite / "sql_checkpoint.goose"
    code = cp.read_text()
    code = replace(
        code,
        """                if fast {
                    result = pager_linux::backfill_and_reset_fast(c.reader,hook,c.target,word_reader,c.catalog);
                } else {""",
        """                if fast {
                    let cslot = owner(c.db);
                    result = checkpoint_cached_fast(cslot,hook);
                    if result == sqlite::Outcome.Rejected {
                        drop_shard_cache(cslot);
                        result = pager_linux::backfill_and_reset_fast(c.reader,hook,c.target,word_reader,c.catalog);
                    }
                } else {""",
    )
    cp.write_text(code)


def patch_dd_storage(guest):
    st = guest / "dd_storage.goose"
    code = st.read_text()

    # 1. Propagate layout_verified and max-revision proofs (kv, mem, meta) into
    #    child item ChangeSets inside apply_staged_group, stage item.free before
    #    release_item, pass verified shard index into commit_step/group_nodes
    #    (avoiding 3 redundant SHA-256 hashes per commit), and avoid copy(job) +
    #    re-encoding on single-command commits.
    code = replace(
        code,
        "fn commit_step(item: sqlite::ChangeSet&, st: DdStorage&, worker: const u8[:], binding: const u8[:], entity: const u8[:],\n"
        "    request: const u8[:], expected: i64&, reply: u8[>..]&) -> bool {",
        "fn commit_step(item: sqlite::ChangeSet&, st: DdStorage&, worker: const u8[:], binding: const u8[:], entity: const u8[:],\n"
        "    request: const u8[:], expected: i64&, reply: u8[>..]&, shard_hint: i64 = -1) -> bool {",
    )
    code = replace(
        code,
        "        let rc = group_nodes(item, st, worker, binding, entity, ops, k.len > 0, k, v, json::member(root, \"outbox\"), replay, version);",
        "        let idx = if shard_hint >= 0 { shard_hint } else { state_shard_index(worker, binding, entity) };\n"
        "        let rc = group_nodes(item, st, worker, binding, entity, ops, k.len > 0, k, v, json::member(root, \"outbox\"), replay, version, idx);",
    )
    code = replace(
        code,
        "        st.verified_revision = st.shard_versions[state_shard_index(worker,binding,entity)];",
        "        st.verified_revision = st.shard_versions[idx];",
    )
    code = replace(
        code,
        "fn group_nodes(item: sqlite::ChangeSet&, st: DdStorage&, worker: const u8[:], binding: const u8[:],\n"
        "        entity: const u8[:], ops: const json::Node&, has_token: bool, token: const u8[:],\n"
        "        result: const u8[:], outbox: const json::Node?, replay: u8[>..]&, expected: i64) -> i64 {\n"
        "    let idx = state_shard_index(worker, binding, entity);",
        "fn group_nodes(item: sqlite::ChangeSet&, st: DdStorage&, worker: const u8[:], binding: const u8[:],\n"
        "        entity: const u8[:], ops: const json::Node&, has_token: bool, token: const u8[:],\n"
        "        result: const u8[:], outbox: const json::Node?, replay: u8[>..]&, expected: i64, shard_hint: i64 = -1) -> i64 {\n"
        "    let idx = if shard_hint >= 0 { shard_hint } else { state_shard_index(worker, binding, entity) };",
    )
    code = replace(
        code,
        """        var item = sqlite::ChangeSet { db: sqlite::local_view(tx), .. };
        if commit_step(item, st,worker,args[..binding],args[binding..key],args[key..],expected,reply) {
            result.revisions[pos] = st.verified_revision;
            if !sqlite::release_item(tx, item) { return false; }""",
        """        var item = sqlite::ChangeSet { db: sqlite::local_view(tx), layout_verified: tx.layout_verified,
            max_kv_rev: if pos == 0 { tx.max_kv_rev } else { -1 },
            max_mem_rev: if pos == 0 { tx.max_mem_rev } else { -1 },
            max_meta_rev: if pos == 0 { tx.max_meta_rev } else { -1 }, .. };
        if commit_step(item, st,worker,args[..binding],args[binding..key],args[key..],expected,reply,job.token) {
            result.revisions[pos] = st.verified_revision;
            if item.free.changed { sqlite::stage_free(item); }
            if !sqlite::release_item(tx, item) { return false; }""",
    )
    # Single-command commit fast path in route_commit/stage_group: skips
    # copy(job), add_memory_commit re-encoding, and redundant SHA-256 in valid_group.
    code = replace(
        code,
        """fn stage_group(work: ServerGroup&, tx: sqlite::ChangeSet&, floor: i64) -> bool {
    work.job.floor = floor;
    let staged = apply_staged_group(tx,work.job,work.result,work.rows)
        && work.rows.len <= 49152 && (work.result.committed == 0) == (tx.numbers.len == 0);
    if staged && (work.job.cut == 1 || work.job.cut == 3 || work.job.cut == 4) {
        assert(work.result.committed == work.job.group_count && tx.numbers.len > 0);
        stop_writer(work.channel);
    }
    return staged;
}

fn route_commit(channel: i64, job: const SqlJob&, result: MemoryResult&, rows: u8[>..]&) -> bool {
    var group = ServerGroup { job: copy(job), channel: channel, .. };
    if job.memory {
        // A single callback uses the same transaction and replay checks.
        group.job.batch.clear();
        add_memory_commit(group.job.batch,job.batch[..job.name_len],job.batch[job.name_len..],
            job.binding_len,job.key_end,job.expected);
        group.job.group_count = 1;
    }
    if !valid_group(group.job,job.token,1) { return false; }
    var hook = ddsql::Recovery {};
    if ddsql::memory_group(job.db,group,hook) != 0 { return false; }
    result = group.result;
    if job.memory {
        if group.rows.len < 4 || get_u32_le(group.rows,0) as i64 != group.rows.len-4 { return false; }
        rows.append(group.rows[4..]);
    } else { rows.append(group.rows[..]); }
    return true;
}""",
        """fn apply_staged_single(tx: sqlite::ChangeSet&, job: const SqlJob&, result: MemoryResult&, rows: u8[>..]&) -> bool {
    var st = DdStorage { grouping_memory: true, verify_point: true, .. };
    st.shard_dbs[job.token] = job.db;
    st.shard_versions[job.token] = job.floor;
    st.verified_revision = -1;
    let worker = job.batch[..job.name_len];
    let args = job.batch[job.name_len..];
    var expected = job.expected;
    var item = sqlite::ChangeSet { db: sqlite::local_view(tx), layout_verified: tx.layout_verified,
        max_kv_rev: tx.max_kv_rev, max_mem_rev: tx.max_mem_rev, max_meta_rev: tx.max_meta_rev, .. };
    if commit_step(item, st, worker, args[..job.binding_len], args[job.binding_len..job.key_end],
            args[job.key_end..], expected, rows, job.token) {
        result.revisions[0] = st.verified_revision;
        if item.free.changed { sqlite::stage_free(item); }
        if !sqlite::release_item(tx, item) { return false; }
    } else {
        rows.clear();
        return false;
    }
    result.floor = st.shard_versions[job.token];
    result.committed = st.committed_commands;
    return true;
}

fn stage_group(work: ServerGroup&, tx: sqlite::ChangeSet&, floor: i64) -> bool {
    work.job.floor = floor;
    let staged = (if work.job.memory { apply_staged_single(tx,work.job,work.result,work.rows) }
                  else { apply_staged_group(tx,work.job,work.result,work.rows) })
        && work.rows.len <= 49152 && (work.result.committed == 0) == (tx.numbers.len == 0);
    if staged && (work.job.cut == 1 || work.job.cut == 3 || work.job.cut == 4) {
        let want = if work.job.memory { 1 } else { work.job.group_count };
        assert(work.result.committed == want && tx.numbers.len > 0);
        stop_writer(work.channel);
    }
    return staged;
}

var commit_group = ServerGroup {
    job: SqlJob { db: 0, token: 0, write: false, batch: [], .. },
    channel: -1,
    ..
};

fn route_commit(channel: i64, job: const SqlJob&, result: MemoryResult&, rows: u8[>..]&) -> bool {
    if job.memory {
        if job.expected < 0 || job.batch.len > 49152 - 24 { return false; }
    } else if !valid_group(job,job.token,1) { return false; }
    commit_group.channel = channel;
    commit_group.job.cut = job.cut;
    commit_group.job.db = job.db;
    commit_group.job.token = job.token;
    commit_group.job.write = job.write;
    commit_group.job.group_count = job.group_count;
    commit_group.job.memory = job.memory;
    commit_group.job.floor = job.floor;
    commit_group.job.expected = job.expected;
    commit_group.job.name_len = job.name_len;
    commit_group.job.binding_len = job.binding_len;
    commit_group.job.key_end = job.key_end;
    commit_group.job.batch.clear();
    commit_group.job.batch.append(job.batch[..]);
    commit_group.result.expected = -1;
    commit_group.result.floor = 0;
    commit_group.result.committed = 0;
    for j in SCRIPTW_SLOTS { commit_group.result.revisions[j] = -1; }
    commit_group.rows.clear();
    var hook = ddsql::Recovery {};
    if ddsql::memory_group(job.db,commit_group,hook) != 0 { return false; }
    result.expected = commit_group.result.expected;
    result.floor = commit_group.result.floor;
    result.committed = commit_group.result.committed;
    for j in SCRIPTW_SLOTS { result.revisions[j] = commit_group.result.revisions[j]; }
    rows.append(commit_group.rows[..]);
    return true;
}""",
    )

    # 2. Persistent per-dispatcher shard connection pool in sql_worker (up to 8
    #    open shards), hoisted buffers (including MemoryResult), and direct
    #    blocking read_ready_packet (eliminating 1 redundant poll syscall per job).
    code = replace(
        code,
        """fn sql_worker(channel: i64) {
    loop {
        var record: u8[>..] = [];
        if !get_packet(channel,record,-1) || record[..] == "x" { return; }""",
        """fn sql_worker(channel: i64) {
    var record: u8[>..] = [];
    var rows: u8[>..] = [];
    var memory = MemoryResult {};
    loop {
        if !read_ready_packet(channel,record) || record[..] == "x" {
            close_cached_shards();
            return;
        }""",
    )
    code = replace(
        code,
        "        job.db = local_shard(job.token,commit || job.write);\n"
        "        var rows: u8[>..] = [];\n"
        "        var ok = false;\n"
        "        var memory = MemoryResult {};",
        "        job.db = acquire_cached_shard(job.token,commit || job.write);\n"
        "        rows.clear();\n"
        "        var ok = false;\n"
        "        memory.expected = -1;\n"
        "        memory.floor = 0;\n"
        "        memory.committed = 0;\n"
        "        for j in SCRIPTW_SLOTS { memory.revisions[j] = -1; }",
    )
    code = replace(
        code,
        """        if job.db > 0 {
            assert(ddsql::owner(job.db) >= 0);
            if !ok || !(commit || job.write) { dd_db_close(job.db); }
        }""",
        """        if job.db > 0 && (!ok || ddsql::owner(job.db) < 0) {
            evict_cached_shard(job.token);
        }""",
    )
    code = replace(
        code,
        """        if ok && (commit || job.write) {
            checkpoint_shard(job.db);
            dd_db_close(job.db);
        }""",
        """        if ok && (commit || job.write) {
            checkpoint_shard(job.db);
            if ddsql::owner(job.db) < 0 { evict_cached_shard(job.token); }
        }""",
    )

    # 3. Eliminate 65 KiB per-byte zero-fill loop in get_packet, skip redundant
    #    wait_one on already-ready descriptors, hoist PollSet in supervise_sql,
    #    reuse submit_buf in submit_sql, and skip decode_record on happy path.
    code = replace(
        code,
        """struct SqlChannel {
    pid: i64 = 0, fd: i64 = -1, shard: i64 = -1, serial: i64 = 0,
}""",
        """struct SqlChannel {
    pid: i64 = 0, fd: i64 = -1, shard: i64 = -1, last_shard: i64 = -1, serial: i64 = 0,
}
var packet_scratch: u8[SQL_LIMIT+1] = [0;SQL_LIMIT+1];
var submit_buf: u8[>..] = [];""",
    )
    code = replace(
        code,
        """fn get_packet(fd: i64, buf: u8[>..]&, timeout: i64) -> bool {
    let ready = linux::wait_one(fd,linux::READ,timeout);
    if ready <= 0 || (ready & linux::READ) == 0 { return false; }
    buf.resize(SQL_LIMIT+1,0);
    let n = linux::read(fd,buf[..]);
    if n < 1 || n > SQL_LIMIT { buf.clear(); return false; }
    buf.resize(n,0);
    return true;
}""",
        """fn read_ready_packet(fd: i64, buf: u8[>..]&) -> bool {
    var n: i64 = 0;
    loop {
        n = linux::read(fd,packet_scratch[..]);
        if n != linux::INTR { break; }
    }
    if n < 1 || n > SQL_LIMIT { buf.clear(); return false; }
    buf.clear();
    buf.append(packet_scratch[..n]);
    return true;
}

fn get_packet(fd: i64, buf: u8[>..]&, timeout: i64) -> bool {
    let ready = linux::wait_one(fd,linux::READ,timeout);
    if ready <= 0 || (ready & linux::READ) == 0 { return false; }
    return read_ready_packet(fd,buf);
}""",
    )
    # Prefer idle dispatcher channel with shard affinity & reuse submit_buf.
    code = replace(
        code,
        """fn available_sql() -> i64 {
    for lane,i in sql_channels { if lane.pid > 0 && lane.shard < 0 { return i; } }
    return -1;
}

fn submit_sql(job: const SqlJob&) -> bool {
    let i = available_sql();""",
        """fn available_sql() -> i64 {
    for lane,i in sql_channels { if lane.pid > 0 && lane.shard < 0 { return i; } }
    return -1;
}

fn available_sql_for(shard: i64) -> i64 {
    var fallback: i64 = -1;
    for lane,i in sql_channels {
        if lane.pid > 0 && lane.shard < 0 {
            if lane.last_shard == shard { return i; }
            if fallback < 0 { fallback = i; }
        }
    }
    return fallback;
}

fn submit_sql(job: const SqlJob&) -> bool {
    let i = available_sql_for(job.token);""",
    )
    code = replace(
        code,
        "    var buf: u8[>..] = [];\n    put_i64_le(buf,sql_channels[i].serial);",
        "    submit_buf.clear();\n    put_i64_le(submit_buf,sql_channels[i].serial);",
    )
    code = replace(
        code,
        """    put_i64_le(buf,job.token);
    put_i64_le(buf,if job.write { 1 } else { 0 });
    put_i64_le(buf,job.group_count);
    put_i64_le(buf,if job.memory { 1 } else { 0 });
    put_i64_le(buf,job.floor);
    put_i64_le(buf,job.expected);
    put_i64_le(buf,job.name_len);
    put_i64_le(buf,job.binding_len);
    put_i64_le(buf,job.key_end);
    put_i64_le(buf,job.cut);
    buf.append(job.batch);
    sql_intents[i].bytes.clear();
    sql_intents[i].bytes.append(buf);
    sql_channels[i].shard = job.token;
    if linux::write(sql_channels[i].fd,buf[..]) != buf.len { promote(i); }""",
        """    put_i64_le(submit_buf,job.token);
    put_i64_le(submit_buf,if job.write { 1 } else { 0 });
    put_i64_le(submit_buf,job.group_count);
    put_i64_le(submit_buf,if job.memory { 1 } else { 0 });
    put_i64_le(submit_buf,job.floor);
    put_i64_le(submit_buf,job.expected);
    put_i64_le(submit_buf,job.name_len);
    put_i64_le(submit_buf,job.binding_len);
    put_i64_le(submit_buf,job.key_end);
    put_i64_le(submit_buf,job.cut);
    submit_buf.append(job.batch);
    sql_intents[i].bytes.clear();
    sql_intents[i].bytes.append(submit_buf);
    sql_channels[i].shard = job.token;
    sql_channels[i].last_shard = job.token;
    if linux::write(sql_channels[i].fd,submit_buf[..]) != submit_buf.len { promote(i); }""",
    )
    # Pass MemoryResult by const reference to sql_result (avoids 1048B copy/job).
    code = replace(
        code,
        "fn sql_result(buf: u8[>..]&, serial: i64, shard: i64, ok: bool,\n"
        "              result: MemoryResult, data: const u8[:]) {",
        "fn sql_result(buf: u8[>..]&, serial: i64, shard: i64, ok: bool,\n"
        "              result: const MemoryResult&, data: const u8[:]) {",
    )
    # Read ready completion directly into packet_scratch in dd_db_poll (zero
    # intermediate heap vector alloc + copy per SQL completion).
    code = replace(
        code,
        """        var buf: u8[>..] = [];
        if (flags & linux::HUP) != 0 || !get_packet(lane.fd,buf,0) {
            promote(i);
            continue;
        }
        assert(buf.len >= 40 && get_i64_le(buf,0) == lane.serial);
        let token = get_i64_le(buf,8);
        assert(token == lane.shard || token == -2-lane.shard);
        memory = MemoryResult { get_i64_le(buf,16),get_i64_le(buf,24),get_i64_le(buf,32) };
        var start = 40;
        if token >= 0 && memory.committed > 0 {
            assert(buf.len >= start + SCRIPTW_SLOTS*8);
            for j in SCRIPTW_SLOTS {
                memory.revisions[j] = get_i64_le(buf,start);
                start += 8;
            }
        }
        out.append(buf[start..]);""",
        """        var plen: i64 = 0;
        if (flags & linux::HUP) == 0 {
            loop {
                plen = linux::read(lane.fd,packet_scratch[..]);
                if plen != linux::INTR { break; }
            }
        }
        if (flags & linux::HUP) != 0 || plen < 1 || plen > SQL_LIMIT {
            promote(i);
            continue;
        }
        let pkt = packet_scratch[..plen];
        assert(plen >= 40 && get_i64_le(pkt,0) == lane.serial);
        let token = get_i64_le(pkt,8);
        assert(token == lane.shard || token == -2-lane.shard);
        memory.expected = get_i64_le(pkt,16);
        memory.floor = get_i64_le(pkt,24);
        memory.committed = get_i64_le(pkt,32);
        var start = 40;
        if token >= 0 && memory.committed > 0 {
            assert(plen >= start + SCRIPTW_SLOTS*8);
            for j in SCRIPTW_SLOTS {
                memory.revisions[j] = get_i64_le(pkt,start);
                start += 8;
            }
        }
        out.append(pkt[start..]);""",
    )
    # Avoid decode_record allocation and per-loop PollSet alloc in supervise_sql.
    code = replace(
        code,
        """fn released(fd: i64, serial: i64, job: const SqlJob&, record: const u8[:], reply: u8[>..]&) -> bool {
    if linux::write(fd,record) != record.len || !get_packet(fd,reply,5000) || reply.len < 40 { return false; }
    let token = get_i64_le(reply,8);
    if get_i64_le(reply,0) != serial || (token != job.token && token != -2-job.token) { return false; }
    var seal: u8[9] = [0;9];
    return linux::wait_one(fd,linux::READ,5000) == linux::READ &&
        linux::read(fd,seal[..]) == 8 && get_i64_le(seal,0) == serial;
}""",
        """fn released(fd: i64, serial: i64, shard: i64, record: const u8[:], reply: u8[>..]&) -> bool {
    if linux::write(fd,record) != record.len || !get_packet(fd,reply,5000) || reply.len < 40 { return false; }
    let token = get_i64_le(reply,8);
    if get_i64_le(reply,0) != serial || (token != shard && token != -2-shard) { return false; }
    var seal: u8[9] = [0;9];
    return linux::wait_one(fd,linux::READ,5000) == linux::READ &&
        linux::read(fd,seal[..]) == 8 && get_i64_le(seal,0) == serial;
}""",
    )
    code = replace(
        code,
        """    var last = 0;
    loop {
        var poll = linux::PollSet {};
        let up = linux::watch(poll,parent,linux::READ);
        let down = linux::watch(poll,child.fd,linux::READ);
        let n = linux::wait(poll,-1);
        if n == linux::INTR { continue; }
        assert(n > 0);
        if linux::ready(poll,down) != 0 {
            assert((linux::ready(poll,down) & linux::HUP) != 0);
            assert(linux::join(child.pid) >= 0 && linux::close(child.fd) == 0);
            child = spawn_dispatcher(parent);
        }
        if linux::ready(poll,up) == 0 { continue; }
        if !get_packet(parent,record,0) || record[..] == "x" { break; }
        let job = decode_record(record[..]);
        let serial = get_i64_le(record,0);
        assert(serial > last);
        last = serial;
        if job.cut != 0 {
            var pid_line: u8[>..] = [];
            format_int(pid_line,child.pid);
            pid_line.push(10);
            write_stdout(pid_line);
            flush_stdout();
        }
        // Startup-only cut before forwarding a queued KV mutation.
        if job.cut == 9 { stop_writer(parent); }
        reply.clear();
        if !released(child.fd,serial,job,record[..],reply) {
            var status = -1;
            let flags = linux::wait_one(child.fd,0,0);
            if flags > 0 && (flags & linux::HUP) != 0 {
                status = linux::join(child.pid);
                assert(status >= 0);
            } else { assert(linux::cancel(child.pid) == 0); }
            assert(linux::close(child.fd) == 0);
            var result = MemoryResult {};
            recover_sql(job,status,reply[..],result);
            sql_result(reply,serial,job.token,false,result,"");
            child = spawn_dispatcher(parent);
        }""",
        """    var last = 0;
    var poll = linux::PollSet {};
    var up = linux::watch(poll,parent,linux::READ);
    var down = linux::watch(poll,child.fd,linux::READ);
    loop {
        let n = linux::wait(poll,-1);
        if n == linux::INTR { continue; }
        assert(n > 0);
        if linux::ready(poll,down) != 0 {
            assert((linux::ready(poll,down) & linux::HUP) != 0);
            assert(linux::join(child.pid) >= 0 && linux::close(child.fd) == 0);
            child = spawn_dispatcher(parent);
            linux::reset(poll);
            up = linux::watch(poll,parent,linux::READ);
            down = linux::watch(poll,child.fd,linux::READ);
            continue;
        }
        if linux::ready(poll,up) == 0 { continue; }
        if !read_ready_packet(parent,record) || record[..] == "x" { break; }
        assert(record.len >= 88);
        let serial = get_i64_le(record,0);
        let shard = get_i64_le(record,8);
        let cut = get_i64_le(record,80);
        assert(serial > last && shard >= 0 && shard < STATE_SHARDS);
        last = serial;
        if cut != 0 {
            var pid_line: u8[>..] = [];
            format_int(pid_line,child.pid);
            pid_line.push(10);
            write_stdout(pid_line);
            flush_stdout();
        }
        // Startup-only cut before forwarding a queued KV mutation.
        if cut == 9 { stop_writer(parent); }
        reply.clear();
        if !released(child.fd,serial,shard,record[..],reply) {
            let job = decode_record(record[..]);
            var status = -1;
            let flags = linux::wait_one(child.fd,0,0);
            if flags > 0 && (flags & linux::HUP) != 0 {
                status = linux::join(child.pid);
                assert(status >= 0);
            } else { assert(linux::cancel(child.pid) == 0); }
            assert(linux::close(child.fd) == 0);
            var result = MemoryResult {};
            recover_sql(job,status,reply[..],result);
            sql_result(reply,serial,shard,false,result,"");
            child = spawn_dispatcher(parent);
            linux::reset(poll);
            up = linux::watch(poll,parent,linux::READ);
            down = linux::watch(poll,child.fd,linux::READ);
        }""",
    )
    st.write_text(code)

    # 4. Zero-allocation stack path for state_shard_index (eliminates 3 heap
    #    vectors per shard hash in both the event loop and sql_worker).
    crypto = guest / "dd_crypto.goose"
    ccode = crypto.read_text()
    ccode = replace(
        ccode,
        """fn state_shard_index(worker: const u8[:], binding: const u8[:], key: const u8[:]) -> i64 {
    var buf: u8[>..] = [];
    write_be64(buf, worker.len as! u64);
    buf.append(worker);
    write_be64(buf, binding.len as! u64);
    buf.append(binding);
    write_be64(buf, key.len as! u64);
    buf.append(key);
    var digest: u8[>..] = [];
    sha256_bytes(buf[..], digest);
    let idx: i64 = digest[0] & 31;
    return idx;
}""",
        """fn put_be64_at(dst: u8[:], off: i64, v: u64) {
    for i in 8 { dst[off + i] = ((v >> (56 - i * 8)) & 0xff) as! u8; }
}

fn state_shard_index(worker: const u8[:], binding: const u8[:], key: const u8[:]) -> i64 {
    let total = 24 + worker.len + binding.len + key.len;
    if total <= 183 {
        var padded: u8[192] = [0; 192];
        var p: i64 = 0;
        put_be64_at(padded[..], p, worker.len as! u64); p += 8;
        padded[p..p + worker.len].move_from(worker); p += worker.len;
        put_be64_at(padded[..], p, binding.len as! u64); p += 8;
        padded[p..p + binding.len].move_from(binding); p += binding.len;
        put_be64_at(padded[..], p, key.len as! u64); p += 8;
        padded[p..p + key.len].move_from(key); p += key.len;
        padded[p] = 0x80;
        let plen = ((total + 9 + 63) / 64) * 64;
        put_be64_at(padded[..], plen - 8, (total as! u64) * 8);
        var h0: u32 = 0x6a09e667;
        var h1: u32 = 0xbb67ae85;
        var h2: u32 = 0x3c6ef372;
        var h3: u32 = 0xa54ff53a;
        var h4: u32 = 0x510e527f;
        var h5: u32 = 0x9b05688c;
        var h6: u32 = 0x1f83d9ab;
        var h7: u32 = 0x5be0cd19;
        var w: u32[64] = [0; 64];
        var off: i64 = 0;
        while off < plen {
            for i in 16 { w[i] = read_be32(padded[..], off + i * 4); }
            for i in 16..64 {
                let s0 = rotr32_u(w[i - 15], 7) ^ rotr32_u(w[i - 15], 18) ^ (w[i - 15] >> 3);
                let s1 = rotr32_u(w[i - 2], 17) ^ rotr32_u(w[i - 2], 19) ^ (w[i - 2] >> 10);
                w[i] = w[i - 16] + s0 + w[i - 7] + s1;
            }
            var a = h0; var b = h1; var c = h2; var d = h3;
            var e = h4; var f = h5; var g = h6; var h = h7;
            for i in 64 {
                let s1 = rotr32_u(e, 6) ^ rotr32_u(e, 11) ^ rotr32_u(e, 25);
                let ch = (e & f) ^ ((~e) & g);
                let temp1 = h + s1 + ch + SHA256_K[i] + w[i];
                let s0 = rotr32_u(a, 2) ^ rotr32_u(a, 13) ^ rotr32_u(a, 22);
                let maj = (a & b) ^ (a & c) ^ (b & c);
                let temp2 = s0 + maj;
                h = g; g = f; f = e; e = d + temp1;
                d = c; c = b; b = a; a = temp1 + temp2;
            }
            h0 = h0 + a; h1 = h1 + b; h2 = h2 + c; h3 = h3 + d;
            h4 = h4 + e; h5 = h5 + f; h6 = h6 + g; h7 = h7 + h;
            off += 64;
        }
        return ((h0 >> 24) & 31) as i64;
    }
    var buf: u8[>..] = [];
    write_be64(buf, worker.len as! u64);
    buf.append(worker);
    write_be64(buf, binding.len as! u64);
    buf.append(binding);
    write_be64(buf, key.len as! u64);
    buf.append(key);
    var digest: u8[>..] = [];
    sha256_bytes(buf[..], digest);
    let idx: i64 = digest[0] & 31;
    return idx;
}""",
    )
    crypto.write_text(ccode)
