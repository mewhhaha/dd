// Fast placement-preserving shard layout check and indexed in-place updates.
// Preserves all SQLite B-tree invariants, schema/trigger checks, overflow
// ownership, and version monotonicity. Falls back cleanly to full stage_rows
// on inserts, deletes, overflow changes, or leaf splits.

fn shard_roots_match(db: Database) -> bool {
    if db.pages < 12 || page(db, 1)[100] != 13 || page(db, 2)[0] != 13 { return false; }
    if db.pages == 12 {
        if page(db, 3)[0] != 13 || page(db, 4)[0] != 10
            || page(db, 5)[0] != 13 || page(db, 6)[0] != 10 { return false; }
    }
    return page(db, 7)[0] == 13 && page(db, 8)[0] == 10
        && page(db, 9)[0] == 13 && page(db, 10)[0] == 10
        && page(db, 11)[0] == 13 && page(db, 12)[0] == 10;
}

// Zero-allocation read of state_floor singleton row (page 2, rowid 1).
fn persisted_floor_fast(db: Database) -> i64 {
    if db.pages < 2 || db.page_size != PAGE_SIZE || db.usable != PAGE_SIZE { return -1; }
    let data = page(db, 2);
    if data.len != PAGE_SIZE || data[0] != 13 || binary::u16be(data, 3) != 1 { return -1; }
    let first: i64 = binary::u16be(data, 5);
    var pos: i64 = binary::u16be(data, 8);
    if first < 10 || first > PAGE_SIZE || pos < first || pos >= PAGE_SIZE { return -1; }
    let sz, sok = read_varint(data, pos);
    let rid, rok = read_varint(data, pos);
    if !sok || !rok || rid != 1 || sz < 1 || sz > local_size(PAGE_SIZE, sz) || pos + sz > PAGE_SIZE { return -1; }
    var vals: Value[2] = [Value {}; 2];
    if decode_fixed(data[pos..pos + sz], vals[..]) != 2
        || vals[0].kind != Kind.Null || vals[1].kind != Kind.Integer
        || vals[1].integer < 0 { return -1; }
    return vals[1].integer;
}

// Verify local_cells() on a single table leaf page and, if every row is a
// valid record for `table`, report its maximum revision in `max_out`.
fn leaf_local_max(data: const u8[:], table: i64, ver_col: i64, max_out: i64&) -> bool {
    let count: i64 = binary::u16be(data, 3);
    let first: i64 = binary::u16be(data, 5);
    if data[0] != 13 || first < 8 + count * 2 || first > PAGE_SIZE { return false; }
    var vals: Value[12] = [Value {}; 12];
    var highest: i64 = 0;
    var all_valid = true;
    for i in count {
        var pos: i64 = binary::u16be(data, 8 + 2 * i);
        if pos < first { return false; }
        let size, ok = read_varint(data, pos);
        if !ok || size <= 0 || size > PAGE_SIZE - 35 { return false; }
        let rid, good = read_varint(data, pos);
        if !good || size > PAGE_SIZE - pos { return false; }
        if all_valid {
            let vcnt = decode_fixed(data[pos..pos + size], vals[..]);
            if rid <= 0 || vcnt <= ver_col || !valid_record(table, vals[..vcnt], 9223372036854775807, false) {
                all_valid = false;
            } else {
                let v = vals[ver_col].integer;
                if v > highest { highest = v; }
            }
        }
    }
    if all_valid { max_out = highest; }
    return true;
}

fn claim_tree_max(db: Database, table: i64, blob: i64, ver_col: i64, seen: u8[:], max_rev: i64&) -> bool {
    var layout = TreeLayout {};
    var cur = Cursor { db: db, .. };
    if !mutable_children(db, table, layout) || start(cur, table).len != 0 { return false; }
    cur.seen[..].move_from(seen);
    for n in layout.indexes { if !claim(cur, n) { return false; } }
    var row = Row {};
    var highest: i64 = 0;
    loop {
        let more, err = next(cur, row);
        if err.len != 0 { return false; }
        if !more { break; }
        if row.payload.len > (if table == 2 { MAX_CACHE_RECORD } else { MAX_MUTABLE_RECORD })
            || !valid_record(table, row.values[..], 9223372036854775807, false)
            || bytes(row, row.values[blob]).len > (if table == 2 { MAX_CACHE_BODY } else { MAX_BLOB }) {
            return false;
        }
        if ver_col >= 0 {
            let v = row.values[ver_col].integer;
            if v > highest { highest = v; }
        }
    }
    seen.move_from(cur.seen[..]);
    if ver_col >= 0 { max_rev = highest; }
    return true;
}

// Validate shard layout without allocating a 48 KiB reference database.
// If proof_leaf (3996 bytes) matches page 1's sqlite_schema leaf byte-for-byte,
// skip re-parsing sqlite_schema. Captures max revisions for worker_kv (3),
// memory_state (5), and memory_meta (7) on both 12-page and multi-page shards.
fn shard_layout_checked(db: Database, proof_leaf: const u8[:], max_kv: i64&, max_mem: i64&, max_meta: i64&) -> bool {
    max_kv = -1;
    max_mem = -1;
    max_meta = -1;
    if !state_size(db.pages) || db.page_size != PAGE_SIZE || db.usable != PAGE_SIZE { return false; }
    let header = page(db, 1);
    if binary::u32be(header, 52) != 0 || binary::u32be(header, 64) != 0 { return false; }
    if !shard_roots_match(db) { return false; }
    if proof_leaf.len != 3996 || !linux::memeq(header[100..], proof_leaf) {
        var sdb = db;
        sdb.pages = 12;
        if !matches_shard_leaf(sdb) { return false; }
    }
    var free = FreePages {};
    if !collect_free(db, 12, free) { return false; }
    if db.pages == 12 {
        if !leaf_local_max(page(db, 3), 3, 6, max_kv)
            || !leaf_local_max(page(db, 5), 5, 7, max_mem) {
            return false;
        }
        return leaf_local_max(page(db, 7), 7, 3, max_meta);
    }
    var seen: u8[MAX_PAGER_PAGES] = [0; MAX_PAGER_PAGES];
    for i in 12 { seen[i] = 1; }
    for i in free.count { seen[free.slots[i] - 1] = 1; }
    if !leaf_local_max(page(db, 7), 7, 3, max_meta) { return false; }
    for n in [2, 8, 9, 10, 11, 12] { if !local_cells(page(db, n)) { return false; } }
    if !claim_tree_max(db, 5, 4, 7, seen[..db.pages], max_mem) { return false; }
    if !claim_tree_max(db, 3, 3, 6, seen[..db.pages], max_kv) { return false; }
    for i in db.pages { if seen[i] == 0 { return false; } }
    return true;
}

// Fast zero-allocation O(log N) lookup of an existing memory_meta row via
// primary index page 8 and leaf page 7. Returns 1 when found and verified,
// or 0 to fall back to linear memory_lookup (e.g. brand-new entity).
fn lookup_meta_fast(db: Database, k: Key, actual_out: i64&, epoch_out: i64&) -> i64 {
    if db.pages < 12 || db.page_size != PAGE_SIZE { return 0; }
    let idx = page(db, 8);
    if idx.len != PAGE_SIZE || idx[0] != 10 { return 0; }
    let icount: i64 = binary::u16be(idx, 3);
    let ifirst: i64 = binary::u16be(idx, 5);
    if icount == 0 || ifirst < 8 + 2 * icount || ifirst > PAGE_SIZE { return 0; }
    let target = IndexKey { parts: [k.worker, k.binding, k.key, ""], arity: 3, rowid: 0, slot: 0 };
    var ivals: Value[6] = [Value {}; 6];
    var lo = 0;
    var hi = icount;
    var rowid: i64 = 0;
    while lo < hi {
        let mid = (lo + hi) / 2;
        var pos: i64 = binary::u16be(idx, 8 + 2 * mid);
        if pos < ifirst || pos >= PAGE_SIZE { return 0; }
        let sz, ok = read_varint(idx, pos);
        if !ok || sz < 1 || sz > min(1002, PAGE_SIZE - pos) { return 0; }
        let irec = idx[pos..pos + sz];
        if decode_fixed(irec, ivals[..]) != 4 { return 0; }
        if ivals[0].kind != Kind.Text || ivals[1].kind != Kind.Text
            || ivals[2].kind != Kind.Text || ivals[3].kind != Kind.Integer
            || ivals[3].integer < 1 { return 0; }
        let cur = pk(irec, ivals[..], 7, ivals[3].integer, 0, false);
        if index_less(cur, target) { lo = mid + 1; }
        else if index_less(target, cur) { hi = mid; }
        else { rowid = ivals[3].integer; break; }
    }
    if rowid < 1 { return 0; }

    let tbl = page(db, 7);
    if tbl.len != PAGE_SIZE || tbl[0] != 13 { return 0; }
    let tcount: i64 = binary::u16be(tbl, 3);
    let tfirst: i64 = binary::u16be(tbl, 5);
    if tcount == 0 || tfirst < 8 + 2 * tcount || tfirst > PAGE_SIZE { return 0; }
    lo = 0;
    hi = tcount;
    while lo < hi {
        let mid = (lo + hi) / 2;
        var pos: i64 = binary::u16be(tbl, 8 + 2 * mid);
        if pos < tfirst || pos >= PAGE_SIZE { return 0; }
        let sz, sok = read_varint(tbl, pos);
        let cid, cok = read_varint(tbl, pos);
        if !sok || !cok || sz < 1 || sz > PAGE_SIZE - 35 || cid < 1 { return 0; }
        if cid < rowid { lo = mid + 1; } else { hi = mid; }
    }
    if lo >= tcount { return 0; }
    var pos: i64 = binary::u16be(tbl, 8 + 2 * lo);
    if pos < tfirst || pos >= PAGE_SIZE { return 0; }
    let sz, sok = read_varint(tbl, pos);
    let cid, cok = read_varint(tbl, pos);
    if !sok || !cok || cid != rowid || sz < 1 || sz > PAGE_SIZE - 35 || pos + sz > PAGE_SIZE { return 0; }
    let rec = tbl[pos..pos + sz];
    var vals: Value[6] = [Value {}; 6];
    if decode_fixed(rec, vals[..]) != 5 || !valid_record(7, vals[..5], 9223372036854775807, false) { return 0; }
    if rec[vals[0].start..vals[0].end] != k.worker
        || rec[vals[1].start..vals[1].end] != k.binding
        || rec[vals[2].start..vals[2].end] != k.key { return 0; }
    actual_out = vals[3].integer;
    epoch_out = vals[4].integer;
    return 1;
}

fn tx_page(tx: const ChangeSet&, number: i64) -> const u8[:] {
    for existing, i in tx.numbers {
        if existing == number {
            let off = i * PAGE_SIZE;
            return tx.dirty[off..off + PAGE_SIZE];
        }
    }
    return page(tx.db, number);
}

fn staged_or_tx_page(tx: const ChangeSet&, staged_nums: const i64[:], staged_pages: const u8[:], number: i64) -> const u8[:] {
    for existing, i in staged_nums {
        if existing == number {
            let off = i * PAGE_SIZE;
            return staged_pages[off..off + PAGE_SIZE];
        }
    }
    return tx_page(tx, number);
}

// Indexed O(log N) in-place update for value-only upserts on memory_state (5)
// and memory_meta (7). Overwrites exact-size cells in place or repacks only
// the single modified leaf, preserving all other leaves, interior nodes, and
// primary index pages. Never mutates tx unless every change succeeds.
// Returns 1 if applied, 0 to fall back cleanly.
fn try_inplace_upsert(tx: ChangeSet&, number: i64, changes: const Revisions&, ceiling: i64) -> i64 {
    if (number != 5 && number != 7) || !tx.layout_verified
        || tx.db.page_size != PAGE_SIZE || tx.db.usable != PAGE_SIZE
        || !state_size(tx.db.pages) || changes.entries.len == 0 {
        return 0;
    }
    for change in changes.entries {
        if change.action != Action.Upsert || change.end - change.start > PAGE_SIZE - 35 {
            return 0;
        }
    }
    let multi = changes.entries.len > 1;
    var staged_nums: i64[>..] = [];
    var staged_pages: u8[>..] = [];
    var new_vals: Value[12] = [Value {}; 12];
    var old_vals: Value[12] = [Value {}; 12];
    var ivals: Value[6] = [Value {}; 6];
    var enc: u8[>..] = [];
    var rebuilt: u8[PAGE_SIZE] = [0; PAGE_SIZE];
    for change in changes.entries {
        let payload = changes.buf[change.start..change.end];
        let vcnt = decode_fixed(payload, new_vals[..]);
        if vcnt < 0 || !valid_record(number, new_vals[..vcnt], 9223372036854775807, false) {
            return 0;
        }
        let item = pk(payload, new_vals[..vcnt], number, 0, 0, false);

        // 1. Seek primary key in index (number + 1).
        var idx_page = number + 1;
        var rowid: i64 = 0;
        var found = false;
        for depth in 32 {
            if idx_page < 1 || idx_page > tx.db.pages { break; }
            let data = tx_page(tx, idx_page);
            if data.len != PAGE_SIZE || (data[0] != 2 && data[0] != 10) { break; }
            let leaf = data[0] == 10;
            let ptrs = if leaf { 8 } else { 12 };
            let count: i64 = binary::u16be(data, 3);
            let first: i64 = binary::u16be(data, 5);
            if first < ptrs + 2 * count || first > PAGE_SIZE || (count == 0 && depth != 0) { break; }
            var lo = 0;
            var hi = count;
            var bad = false;
            while lo < hi {
                let mid = (lo + hi) / 2;
                let off: i64 = binary::u16be(data, ptrs + 2 * mid);
                if off < first || off >= (if leaf { PAGE_SIZE } else { PAGE_SIZE - 4 }) { bad = true; break; }
                var pos = off + (if leaf { 0 } else { 4 });
                let sz, ok = read_varint(data, pos);
                if !ok || sz < 1 || sz > min(1002, PAGE_SIZE - pos) { bad = true; break; }
                let irec = data[pos..pos + sz];
                if decode_fixed(irec, ivals[..]) != item.arity + 1 { bad = true; break; }
                var types_ok = true;
                for k in item.arity { if ivals[k].kind != Kind.Text { types_ok = false; break; } }
                let idv = ivals[item.arity];
                if !types_ok || idv.kind != Kind.Integer || idv.integer < 1 { bad = true; break; }
                let k = pk(irec, ivals[..], number, idv.integer, 0, false);
                if index_less(k, item) { lo = mid + 1; }
                else if index_less(item, k) { hi = mid; }
                else { rowid = idv.integer; found = true; break; }
            }
            if bad || found || leaf { break; }
            let child_off: i64 = if lo == count { 8 } else { binary::u16be(data, 12 + 2 * lo) };
            if child_off < 0 || child_off + 4 > PAGE_SIZE { break; }
            idx_page = binary::u32be(data, child_off);
            if idx_page <= 12 { break; }
        }
        if !found || rowid < 1 { return 0; }

        // 2. Seek rowid in table (number).
        var tbl_page = number;
        var leaf_no: i64 = 0;
        var slot: i64 = -1;
        for depth in 32 {
            if tbl_page < 1 || tbl_page > tx.db.pages { break; }
            let data = staged_or_tx_page(tx, staged_nums[..], staged_pages[..], tbl_page);
            if data.len != PAGE_SIZE || (data[0] != 5 && data[0] != 13) { break; }
            let leaf = data[0] == 13;
            let ptrs = if leaf { 8 } else { 12 };
            let count: i64 = binary::u16be(data, 3);
            let first: i64 = binary::u16be(data, 5);
            if first < ptrs + 2 * count || first > PAGE_SIZE || (count == 0 && depth != 0) { break; }
            var lo = 0;
            var hi = count;
            var bad = false;
            while lo < hi {
                let mid = (lo + hi) / 2;
                let off: i64 = binary::u16be(data, ptrs + 2 * mid);
                if off < first || off >= (if leaf { PAGE_SIZE } else { PAGE_SIZE - 4 }) { bad = true; break; }
                var pos = off;
                if leaf {
                    let sz, ok = read_varint(data, pos);
                    if !ok || sz < 1 || sz > MAX_MUTABLE_RECORD { bad = true; break; }
                } else { pos += 4; }
                let cid, ok = read_varint(data, pos);
                if !ok || cid < 1 { bad = true; break; }
                if cid < rowid { lo = mid + 1; } else { hi = mid; }
            }
            if bad { break; }
            if leaf {
                if lo < count {
                    leaf_no = tbl_page;
                    slot = lo;
                }
                break;
            }
            let child_off: i64 = if lo == count { 8 } else { binary::u16be(data, 12 + 2 * lo) };
            if child_off < 0 || child_off + 4 > PAGE_SIZE { break; }
            tbl_page = binary::u32be(data, child_off);
            if tbl_page <= 12 { break; }
        }
        if leaf_no < 1 || slot < 0 { return 0; }

        // 3. Validate target cell and build replacement without mutating tx yet.
        var same_len = false;
        var old_off: i64 = 0;
        var old_end: i64 = 0;
        var ok_leaf = false;
        enc.clear();
        write_varint(enc, payload.len);
        write_varint(enc, rowid);
        enc.append(payload);
        {
            let data = staged_or_tx_page(tx, staged_nums[..], staged_pages[..], leaf_no);
            let count: i64 = binary::u16be(data, 3);
            let first: i64 = binary::u16be(data, 5);
            if data[0] == 13 && slot < count && first >= 8 + 2 * count && first <= PAGE_SIZE {
                old_off = binary::u16be(data, 8 + 2 * slot);
                var pos = old_off;
                let osz, sok = read_varint(data, pos);
                let oid, iok = read_varint(data, pos);
                if old_off >= first && sok && iok && oid == rowid
                    && osz > 0 && osz <= PAGE_SIZE - 35 && pos + osz <= PAGE_SIZE {
                    old_end = pos + osz;
                    let orec = data[pos..old_end];
                    let ocnt = decode_fixed(orec, old_vals[..]);
                    var pk_ok = ocnt >= 0 && valid_record(number, old_vals[..ocnt], ceiling, false);
                    if pk_ok {
                        for k in item.arity {
                            if orec[old_vals[k].start..old_vals[k].end] != item.parts[k] {
                                pk_ok = false;
                                break;
                            }
                        }
                    }
                    if pk_ok {
                        if enc.len == old_end - old_off {
                            same_len = true;
                            if multi {
                                rebuilt[..].move_from(data);
                                rebuilt[old_off..old_end].move_from(enc[..]);
                            }
                            ok_leaf = true;
                        } else {
                            rebuilt[..].move_from(ZERO_PAGE[..]);
                            init_leaf(rebuilt[..], 0);
                            var prev: i64 = 0;
                            var fit = true;
                            for i in count {
                                if i == slot {
                                    if rowid <= prev || insert_encoded(rebuilt[..], 0, i, enc[..], "").len != 0 {
                                        fit = false;
                                        break;
                                    }
                                    prev = rowid;
                                } else {
                                    let coff: i64 = binary::u16be(data, 8 + 2 * i);
                                    var cpos = coff;
                                    let csz, csok = read_varint(data, cpos);
                                    let cid, ciok = read_varint(data, cpos);
                                    if coff < first || !csok || !ciok || csz <= 0 || csz > MAX_MUTABLE_RECORD || cid <= prev {
                                        fit = false;
                                        break;
                                    }
                                    prev = cid;
                                    let cloc = local_size(PAGE_SIZE, csz);
                                    let cend = cpos + cloc + (if cloc == csz { 0 } else { 4 });
                                    if cend > PAGE_SIZE || insert_encoded(rebuilt[..], 0, i, data[coff..cend], "").len != 0 {
                                        fit = false;
                                        break;
                                    }
                                }
                            }
                            ok_leaf = fit;
                        }
                    }
                }
            }
        }
        if !ok_leaf { return 0; }
        if !multi {
            let dst = edit(tx, leaf_no);
            if same_len {
                dst[old_off..old_end].move_from(enc[..]);
            } else {
                dst[..].move_from(rebuilt[..]);
            }
            return 1;
        }
        var found_staged = -1;
        for n, si in staged_nums {
            if n == leaf_no { found_staged = si; break; }
        }
        if found_staged >= 0 {
            staged_pages[found_staged * PAGE_SIZE..(found_staged + 1) * PAGE_SIZE].move_from(rebuilt[..]);
        } else {
            staged_nums.push(leaf_no);
            staged_pages.append(rebuilt[..]);
        }
    }
    for n, si in staged_nums {
        edit(tx, n).move_from(staged_pages[si * PAGE_SIZE..(si + 1) * PAGE_SIZE]);
    }
    return 1;
}

// Placement-preserving repack for mutable tables (memory_state and cache_entries).
// Reuses existing leaf page numbers in forward order and skips marking pages dirty
// when rebuilt bytes are identical to the original page in tx.db.
fn pack_mutable_table(tx: ChangeSet&, root_page: i64, cells: const Cell[:], old_leaves: const i64[:]) -> const u8[:] {
    var leaf_buf: u8[PAGE_SIZE] = [0; PAGE_SIZE];
    clear_leaf(leaf_buf[..], 13);
    var nodes: Child[>..] = [];
    var used = 0;
    for cell, i in cells {
        var first = cell.overflow;
        let local = local_size(PAGE_SIZE, cell.payload.len);
        if local < cell.payload.len && first == 0 {
            first = allocate_chain(tx, cell.payload[local..]);
            if first == 0 { return "overflow page limit"; }
        }
        let err = place_cell(leaf_buf[..], cell, first);
        if err.len == 0 { continue; }
        if err != LEAF_FULL || i == 0 { return err; }
        var leaf = 0;
        if used < old_leaves.len {
            leaf = old_leaves[used];
            used += 1;
        } else {
            leaf = allocate_page(tx);
            if leaf == 0 { return "KV page limit"; }
        }
        if leaf > tx.db.pages || !linux::memeq(leaf_buf[..], page(tx.db, leaf)) {
            edit(tx, leaf).move_from(leaf_buf[..]);
        }
        nodes.push(Child { number: leaf, maximum: cells[i - 1].rowid });
        clear_leaf(leaf_buf[..], 13);
        let why = place_cell(leaf_buf[..], cell, first);
        if why.len != 0 { return why; }
    }
    if nodes.len == 0 {
        for n in old_leaves {
            if !retire(tx.free, n) { return "invalid mutable child"; }
        }
        if !linux::memeq(leaf_buf[..], page(tx.db, root_page)) {
            edit(tx, root_page).move_from(leaf_buf[..]);
        }
        return "";
    }
    var last_leaf = 0;
    if used < old_leaves.len {
        last_leaf = old_leaves[used];
        used += 1;
    } else {
        last_leaf = allocate_page(tx);
        if last_leaf == 0 { return "KV page limit"; }
    }
    if last_leaf > tx.db.pages || !linux::memeq(leaf_buf[..], page(tx.db, last_leaf)) {
        edit(tx, last_leaf).move_from(leaf_buf[..]);
    }
    nodes.push(Child { number: last_leaf, maximum: cells[cells.len - 1].rowid });
    for j in used..old_leaves.len {
        if !retire(tx.free, old_leaves[j]) { return "invalid mutable child"; }
    }
    var root_buf: u8[PAGE_SIZE] = [0; PAGE_SIZE];
    if !table_interior(root_buf[..], nodes[..]) { return "invalid KV branch"; }
    if !linux::memeq(root_buf[..], page(tx.db, root_page)) {
        edit(tx, root_page).move_from(root_buf[..]);
    }
    return "";
}
