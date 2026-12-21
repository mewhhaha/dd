// Per-connection validated compact shard cache for the standalone SQL worker.
// Keeps the contiguous image, WAL index, and file stamps across jobs on the
// same persistent connection while enforcing every lock, header, salt, checksum,
// and catalog validation invariant.

const CACHE_SLOTS: i64 = 8;
const CACHE_IMG_STRIDE: i64 = sqlite::MAX_PAGER_PAGES * 4096;
const CACHE_REG_STRIDE: i64 = sqlite::LIVE_INDEX_LIMIT;
const CACHE_LAT_STRIDE: i64 = 4096;
const PUB_MAX_FRAMES: i64 = sqlite::MAX_PAGER_PAGES;

struct ShardCache {
    db_id: i64 = 0,
    tick: i64 = 0,
    valid: bool = false,
    layout_valid: bool = false,
    max_kv: i64 = -1,
    max_mem: i64 = -1,
    max_meta: i64 = -1,
    synced_mx: i64 = 0,
    img_len: i64 = 0,
    reg_len: i64 = 0,
    lat_len: i64 = 0,
    header: u8[48] = [0; 48],
    db_stamp: u8[56] = [0; 56],
    wal_stamp: u8[56] = [0; 56],
    wal_head: u8[32] = [0; 32],
    mx: i64 = 0,
    pages: i64 = 0,
    a: i64 = 0,
    b: i64 = 0,
}

var shard_caches: ShardCache[CACHE_SLOTS] = [ShardCache {}; CACHE_SLOTS];
var shard_cache_tick: i64 = 0;
var cache_img_arena: u8[>..] = [];
var cache_reg_arena: u8[>..] = [];
var cache_lat_arena: i64[>..] = [];
var cache_pub_reg: u8[>..] = [];
var pub_frames_buf: u8[PUB_MAX_FRAMES * sqlite::FRAME_SIZE] = [0; PUB_MAX_FRAMES * sqlite::FRAME_SIZE];

fn find_cache_slot(db_id: i64) -> i64 {
    if db_id <= 0 { return -1; }
    for k in CACHE_SLOTS {
        if shard_caches[k].db_id == db_id { return k; }
    }
    return -1;
}

fn acquire_cache_slot(db_id: i64) -> i64 {
    shard_cache_tick += 1;
    var victim: i64 = 0;
    var empty: i64 = -1;
    for k in CACHE_SLOTS {
        if shard_caches[k].db_id == db_id {
            shard_caches[k].tick = shard_cache_tick;
            return k;
        }
        if shard_caches[k].db_id == 0 && empty < 0 { empty = k; }
        if shard_caches[k].tick < shard_caches[victim].tick { victim = k; }
    }
    let k = if empty >= 0 { empty } else { victim };
    reset_cache_slot(k);
    shard_caches[k].db_id = db_id;
    shard_caches[k].tick = shard_cache_tick;
    let img_need = (k + 1) * CACHE_IMG_STRIDE;
    if cache_img_arena.len < img_need { pager_linux::zero_buffer(cache_img_arena, img_need); }
    let reg_need = (k + 1) * CACHE_REG_STRIDE;
    if cache_reg_arena.len < reg_need { pager_linux::zero_buffer(cache_reg_arena, reg_need); }
    let lat_need = (k + 1) * CACHE_LAT_STRIDE;
    if cache_lat_arena.len < lat_need { cache_lat_arena.resize(lat_need, 0); }
    return k;
}

fn reset_cache_slot(k: i64) {
    if k < 0 || k >= CACHE_SLOTS { return; }
    shard_caches[k] = ShardCache {};
}

fn drop_shard_cache_id(db_id: i64) {
    let k = find_cache_slot(db_id);
    if k >= 0 { reset_cache_slot(k); }
}

fn drop_shard_cache(pool_idx: i64) {
    if pool_idx < 0 || pool_idx >= pool.len { return; }
    drop_shard_cache_id(pool[pool_idx].db);
}

fn cache_file_stamp(file: const linux::File&, out: u8[:], size_out: i64&) -> bool {
    var raw: u8[144] = [0; 144];
    if file.handle <= 0 || linux::read_at_op(raw[..], file.handle - 1, 0, 3) != 144 { return false; }
    if (binary::u32le(raw[..], 24) & 0xf000) != 0x8000 { return false; }
    let sz, ok = binary::read_i64le(raw[..], 48);
    if !ok || sz < 0 { return false; }
    size_out = sz;
    out[..16].move_from(raw[..16]);
    out[16..24].move_from(raw[48..56]);
    out[24..56].move_from(raw[88..120]);
    return true;
}

fn cache_finish_latest(k: i64) {
    let base = k * CACHE_LAT_STRIDE;
    let n = shard_caches[k].lat_len;
    if n <= 1 { return; }
    sort(cache_lat_arena[base..base + n]) { a, b => a < b };
    var size = 0;
    for i in n {
        let word = cache_lat_arena[base + i];
        if size == 0 || cache_lat_arena[base + size - 1] / pager_linux::FRAME_UNIT != word / pager_linux::FRAME_UNIT {
            size += 1;
        }
        cache_lat_arena[base + size - 1] = word;
    }
    shard_caches[k].lat_len = size;
}

// Synchronize cache slot for pool[slot] with the live pinned snapshot
// (caller holds reader pin and WAL_CKPT; writer also holds WAL_WRITE).
// Returns cache slot index k >= 0 on success, or -1 to fall back.
fn sync_shard_cache(slot: i64, need_writer: bool, physical_out: i64&) -> i64 {
    if !pool[slot].reader.pinned || pool[slot].reader.slot < 0 || pool[slot].reader.slot > 4 { return -1; }
    let mx: i64 = if pool[slot].reader.slot == 0 { 0 } else { binary::u32le(pool[slot].reader.header[..], 16) };
    if mx > sqlite::LIVE_FRAMES || mx > CACHE_LAT_STRIDE { return -1; }
    var db_stamp: u8[56] = [0; 56];
    var wal_stamp: u8[56] = [0; 56];
    var db_size: i64 = 0;
    var wal_size: i64 = 0;
    if !cache_file_stamp(pool[slot].reader.db, db_stamp[..], db_size)
        || db_size < 4096 || db_size > sqlite::MAX_PAGER_PAGES * 4096 {
        drop_shard_cache(slot);
        return -1;
    }
    let hdr_pages: i64 = binary::u32le(pool[slot].reader.header[..], 20);
    if mx > 0 && (hdr_pages < 1 || hdr_pages > sqlite::MAX_PAGER_PAGES) {
        drop_shard_cache(slot);
        return -1;
    }
    if !cache_file_stamp(pool[slot].reader.log, wal_stamp[..], wal_size) {
        drop_shard_cache(slot);
        return -1;
    }

    let k = acquire_cache_slot(pool[slot].db);
    let ibase = k * CACHE_IMG_STRIDE;
    let rbase = k * CACHE_REG_STRIDE;
    let lbase = k * CACHE_LAT_STRIDE;

    // 1. Exact cache hit: identical 48-byte WAL-index header and identical db/wal stamps.
    if shard_caches[k].valid && shard_caches[k].db_id == pool[slot].db
        && linux::memeq(shard_caches[k].header[..], pool[slot].reader.header[..])
        && linux::memeq(shard_caches[k].db_stamp[..], db_stamp[..])
        && linux::memeq(shard_caches[k].wal_stamp[..], wal_stamp[..]) {
        if mx == 0 {
            if pool[slot].reader.slot == 0 && wal_size == 0
                && (!need_writer || pager_linux::empty_extent(pool[slot].reader)) {
                physical_out = 0;
                return k;
            }
        } else {
            let need_end = 32 + mx * sqlite::FRAME_SIZE;
            if pool[slot].reader.slot > 0 && wal_size == need_end
                && shard_caches[k].reg_len == sqlite::index_bytes(mx) {
                if need_writer {
                    var shm_info = linux::FileStat {};
                    if linux::stat(pool[slot].reader.shm, shm_info) != 0
                        || shm_info.size < shard_caches[k].reg_len
                        || shm_info.size > sqlite::LIVE_INDEX_LIMIT
                        || shm_info.size % 4096 != 0 {
                        reset_cache_slot(k);
                        return -1;
                    }
                }
                physical_out = wal_size;
                return k;
            }
        }
    }

    // A changed file or WAL header invalidates the entire proof, including
    // earlier frames. Use the provider's pinned snapshot validator on misses.
    shard_caches[k].valid = false;
    shard_caches[k].layout_valid = false;
    shard_caches[k].max_kv = -1;
    shard_caches[k].max_mem = -1;
    shard_caches[k].max_meta = -1;
    shard_caches[k].synced_mx = 0;
    shard_caches[k].img_len = 0;
    shard_caches[k].reg_len = 0;
    shard_caches[k].lat_len = 0;

    if mx == 0 {
        if pool[slot].reader.slot != 0 || db_size % 4096 != 0 { return -1; }
        if need_writer && !pager_linux::empty_extent(pool[slot].reader) { return -1; }
        let pages = db_size / 4096;
        if hdr_pages != 0 && hdr_pages != pages { return -1; }
        if !pager_linux::read_exact(pool[slot].reader.db, 0, cache_img_arena[ibase..ibase + db_size]) {
            return -1;
        }
        let db_chk, perr = sqlite::parse_header(cache_img_arena[ibase..ibase + db_size], true, pool[slot].reader.allow_blank);
        if perr.len != 0 || db_chk.page_size != 4096 || db_chk.pages != pages {
            return -1;
        }
        shard_caches[k].db_id = pool[slot].db;
        shard_caches[k].img_len = db_size;
        shard_caches[k].mx = 0;
        shard_caches[k].pages = pages;
        shard_caches[k].header[..].move_from(pool[slot].reader.header[..]);
        shard_caches[k].db_stamp[..].move_from(db_stamp[..]);
        shard_caches[k].wal_stamp[..].move_from(wal_stamp[..]);
        shard_caches[k].valid = true;
        physical_out = 0;
        return k;
    }

    if pool[slot].reader.slot <= 0 { return -1; }
    let physical = if need_writer { pager_linux::append_extent(pool[slot].reader, mx) }
        else if wal_size >= 32 + mx * sqlite::FRAME_SIZE { wal_size } else { -1 };
    if physical < 32 + mx * sqlite::FRAME_SIZE { return -1; }

    var w = pager_linux::Window { db: pool[slot].reader.db, wal: pool[slot].reader.log, .. };
    var image: u8[>..] = [];
    if !pager_linux::scan_window(w, mx, pool[slot].reader.header[..])
        || !pager_linux::compact_image(w, pool[slot].reader.allow_blank, image)
        || w.latest.len > CACHE_LAT_STRIDE || w.region.len > CACHE_REG_STRIDE {
        return -1;
    }
    cache_img_arena[ibase..ibase + image.len].move_from(image[..]);
    cache_reg_arena[rbase..rbase + w.region.len].move_from(w.region[..]);
    cache_lat_arena[lbase..lbase + w.latest.len].move_from(w.latest[..]);
    shard_caches[k].img_len = image.len;
    shard_caches[k].reg_len = w.region.len;
    shard_caches[k].lat_len = w.latest.len;
    shard_caches[k].wal_head[..].move_from(w.head[..]);
    shard_caches[k].mx = mx;
    shard_caches[k].pages = w.pages;
    shard_caches[k].a = w.a;
    shard_caches[k].b = w.b;
    shard_caches[k].header[..].move_from(pool[slot].reader.header[..]);
    shard_caches[k].db_stamp[..].move_from(db_stamp[..]);
    shard_caches[k].wal_stamp[..].move_from(wal_stamp[..]);
    shard_caches[k].valid = true;
    physical_out = physical;
    return k;
}

// Fast in-memory B-tree point lookup over a validated contiguous shard image.
fn image_locate(img: const u8[:], pages: i64, table: i64, key: sqlite::IndexKey, row: sqlite::Row&) -> i64 {
    var idx_page = table + 1;
    var rowid: i64 = 0;
    var found = false;
    var ivals: sqlite::Value[6] = [sqlite::Value {}; 6];
    for depth in 32 {
        if idx_page < 1 || idx_page > pages { return -1; }
        let data = img[(idx_page - 1) * 4096..idx_page * 4096];
        if data[0] != 2 && data[0] != 10 { return -1; }
        let leaf = data[0] == 10;
        let count = pager_linux::node_count(data, leaf);
        if count < 0 || (count == 0 && depth != 0) { return -1; }
        var lo = 0;
        var hi = count;
        while lo < hi {
            let mid = (lo + hi) / 2;
            let off = pager_linux::cell_offset(data, leaf, mid);
            if off < 0 { return -1; }
            var pos = off + (if leaf { 0 } else { 4 });
            let sz, ok = sqlite::read_varint(data, pos);
            if !ok || sz < 1 || sz > min(1002, 4096 - pos) { return -1; }
            let irec = data[pos..pos + sz];
            if sqlite::decode_fixed(irec, ivals[..]) != key.arity + 1 { return -1; }
            for k in key.arity { if ivals[k].kind != sqlite::Kind.Text { return -1; } }
            let idv = ivals[key.arity];
            if idv.kind != sqlite::Kind.Integer || idv.integer < 1 { return -1; }
            let k = sqlite::pk(irec, ivals[..], table, idv.integer, 0);
            if sqlite::index_less(k, key) { lo = mid + 1; }
            else if sqlite::index_less(key, k) { hi = mid; }
            else { rowid = idv.integer; found = true; break; }
        }
        if found { break; }
        if leaf { return 0; }
        let ptr = if lo == count { 8 } else { pager_linux::cell_offset(data, false, lo) };
        if ptr < 0 { return -1; }
        idx_page = binary::u32be(data, ptr);
        if idx_page <= 12 { return -1; }
    }
    if !found || rowid < 1 { return -1; }

    var tbl_page = table;
    for depth in 32 {
        if tbl_page < 1 || tbl_page > pages { return -1; }
        let data = img[(tbl_page - 1) * 4096..tbl_page * 4096];
        if data[0] != 5 && data[0] != 13 { return -1; }
        let leaf = data[0] == 13;
        let count = pager_linux::node_count(data, leaf);
        if count < 0 || (count == 0 && depth != 0) { return -1; }
        var lo = 0;
        var hi = count;
        while lo < hi {
            let mid = (lo + hi) / 2;
            let cid, ok = pager_linux::cell_rowid_limit(data, leaf, mid, sqlite::MAX_MUTABLE_RECORD);
            if !ok { return -1; }
            if cid < rowid { lo = mid + 1; } else { hi = mid; }
        }
        if leaf {
            if lo == count { return -1; }
            let cid, ok = pager_linux::cell_rowid_limit(data, true, lo, sqlite::MAX_MUTABLE_RECORD);
            if !ok || cid != rowid { return -1; }
            if lo > 0 {
                let prev_id, pok = pager_linux::cell_rowid_limit(data, true, lo - 1, sqlite::MAX_MUTABLE_RECORD);
                if !pok || prev_id >= cid { return -1; }
            }
            var pos = pager_linux::cell_offset(data, true, lo);
            if pos < 0 { return -1; }
            let sz, sok = sqlite::read_varint(data, pos);
            let rid, rok = sqlite::read_varint(data, pos);
            if !sok || !rok || rid != rowid || sz < 1 || sz > sqlite::MAX_MUTABLE_RECORD { return -1; }
            let local = sqlite::local_size(4096, sz);
            if local + (if sz == local { 0 } else { 4 }) > 4096 - pos { return -1; }
            row.payload.clear();
            row.payload.append(data[pos..pos + local]);
            row.rowid = rid;
            row.overflow = 0;
            if sz != local {
                var link: i64 = binary::u32be(data, pos + local);
                row.overflow = link;
                var hops = 0;
                while row.payload.len < sz {
                    hops += 1;
                    if hops > pages || link <= 12 || link > pages || link == tbl_page { return -1; }
                    let part = img[(link - 1) * 4096..link * 4096];
                    let take = min(4092, sz - row.payload.len);
                    row.payload.append(part[4..4 + take]);
                    link = binary::u32be(part, 0);
                }
                if link != 0 { return -1; }
            }
            if sqlite::decode(row).len != 0
                || !sqlite::valid_record(table, row.values[..], 9223372036854775807, false)
                || (table != 7 && sqlite::bytes(row, row.values[if table == 3 { 3 } else { 4 }]).len > sqlite::MAX_BLOB) {
                return -1;
            }
            for k in key.arity {
                if sqlite::bytes(row, row.values[k]) != key.parts[k] { return -1; }
            }
            return 1;
        }
        if lo < count && lo > 0 {
            let cid, ok = pager_linux::cell_rowid_limit(data, false, lo, sqlite::MAX_MUTABLE_RECORD);
            let prev_id, pok = pager_linux::cell_rowid_limit(data, false, lo - 1, sqlite::MAX_MUTABLE_RECORD);
            if !ok || !pok || prev_id >= cid { return -1; }
        }
        let ptr = if lo == count { 8 } else { pager_linux::cell_offset(data, false, lo) };
        if ptr < 0 { return -1; }
        tbl_page = binary::u32be(data, ptr);
        if tbl_page <= 12 { return -1; }
    }
    return -1;
}

// Serve hot single-key shard reads directly from a validated cached image.
// Returns >= 0 on handled query, -1 on error, -2 to fall back to Window.
fn cached_shard_read(slot: i64) -> i64 {
    let p = pool[slot].plan;
    if p != Plan.Point && p != Plan.MemoryVersion && p != Plan.Get
        && p != Plan.KvEncoded && p != Plan.KvValue && p != Plan.Floor {
        return -2;
    }
    var phys: i64 = 0;
    let k = sync_shard_cache(slot, false, phys);
    if k < 0 { return -2; }
    let pages = shard_caches[k].pages;
    if pages < 12 { return -2; }
    let ibase = k * CACHE_IMG_STRIDE;
    let img = cache_img_arena[ibase..ibase + shard_caches[k].img_len];
    let head = img[..4096];
    let parsed, herr = sqlite::parse_geometry(head, pages * 4096, true);
    if herr.len != 0 || parsed.page_size != 4096 || parsed.usable != 4096 || head[100] != 13
        || binary::u32be(head, 52) != 0 || binary::u32be(head, 64) != 0 {
        return -1;
    }
    if pool[slot].catalog.kind != sqlite::Target.Shard
        || !linux::memeq(head[100..], pool[slot].catalog.leaf[..]) {
        var sdb = parsed;
        sdb.pages = 12;
        if !sqlite::matches_shard_leaf(sdb) { return -1; }
        pool[slot].catalog.leaf[..].move_from(head[100..]);
        pool[slot].catalog.kind = sqlite::Target.Shard;
    }

    if p == Plan.Floor {
        let data = img[4096..8192];
        if pager_linux::node_count(data, true) != 1 || data[0] != 13 { return -1; }
        var pos = pager_linux::cell_offset(data, true, 0);
        if pos < 0 { return -1; }
        let sz, ok = sqlite::read_varint(data, pos);
        let id, complete = sqlite::read_varint(data, pos);
        if !ok || !complete || id != 1 || sz < 1 || sz > sqlite::local_size(4096, sz) || sz > 4096 - pos { return -1; }
        var vals: sqlite::Value[2] = [sqlite::Value {}; 2];
        if sqlite::decode_fixed(data[pos..pos + sz], vals[..]) != 2
            || vals[0].kind != sqlite::Kind.Null || vals[1].kind != sqlite::Kind.Integer
            || vals[1].integer < 0 { return -1; }
        pool[slot].value = vals[1].integer;
        return 1;
    }

    if p == Plan.KvValue {
        for j in 3 {
            if (pool[slot].params[j].tag != 3 && pool[slot].params[j].tag != 1)
                || pool[slot].params[j].length < 0
                || pool[slot].params[j].length > pool[slot].params[j].text.len {
                return 0;
            }
        }
        var row = sqlite::Row {};
        let hit = image_locate(img, pages, 3, bound_key(pool[slot], false), row);
        if hit != 1 { return hit; }
        if row.values[5].integer != 0 { return 0; }
        let blob = sqlite::bytes(row, row.values[3]);
        pool[slot].blob_len = blob.len;
        pool[slot].blob[..blob.len].move_from(blob);
        return 1;
    }

    let rslot = pool[slot].projection;
    results[rslot].offset = 0;
    results[rslot].used = 0;
    results[rslot].count = 0;
    pool[slot].blob_len = -1;
    pool[slot].value = 0;
    for j in 3 {
        if pool[slot].params[j].length < 0 || pool[slot].params[j].tag == 4 {
            return if p == Plan.Point { 1 } else { 0 };
        }
    }
    var key = bound_key(pool[slot], false);
    var row = sqlite::Row {};
    if p == Plan.KvEncoded {
        let rc = image_locate(img, pages, 3, key, row);
        if rc != 1 { return rc; }
        if row.values[5].integer != 0 { return 0; }
        if !project(results[rslot], row, 3) || !project(results[rslot], row, 4) { return -1; }
        return 1;
    }
    if p != Plan.Get {
        let rc = image_locate(img, pages, 7, key, row);
        if rc < 0 { return -1; }
        if rc == 1 { pool[slot].value = row.values[3].integer; }
        if p == Plan.MemoryVersion { return rc; }
    }
    if pool[slot].params[3].length < 0 || pool[slot].params[3].tag == 4 {
        return if p == Plan.Get { 0 } else { 1 };
    }
    key.arity = 4;
    key.parts[3] = pool[slot].params[3].text[..pool[slot].params[3].length];
    let hit = image_locate(img, pages, 5, key, row);
    if hit < 0 { return -1; }
    if hit == 1 && row.values[6].integer == 0 {
        let data = sqlite::bytes(row, row.values[4]);
        if data.len > pool[slot].blob.len { return -1; }
        pool[slot].blob_len = data.len;
        pool[slot].blob[..data.len].move_from(data);
    } else if p == Plan.Get { return 0; }
    return 1;
}

// Only reuse the cached image and checksums under the same writer lock.
// Delegate generation changes, sync ordering and publication to the pager.
fn publish_cached_locked<H>(slot: i64, k: i64, tx: const sqlite::ChangeSet&, hook: H&, physical: i64,
                            new_head: u8[:], next_hdr: u8[:],
                            in_place_reg_out: bool&, last_a: i64&, last_b: i64&, pages_out: i64&) -> sqlite::Outcome {
    let pages = sqlite::prepared_pages(tx);
    if pages == 0 || tx.db.image[18] != 2 || tx.db.image[19] != 2 { return sqlite::Outcome.Rejected; }
    if !pager_linux::confirm_slot(pool[slot].reader, true) { return sqlite::Outcome.Busy; }
    let old_mx = shard_caches[k].mx;
    let count = tx.numbers.len;
    if count < 1 || count > PUB_MAX_FRAMES { return sqlite::Outcome.Rejected; }
    let rbase = k * CACHE_REG_STRIDE;
    in_place_reg_out = false;

    if old_mx == 0 {
        if pool[slot].reader.slot != 0 || !pager_linux::empty_extent(pool[slot].reader)
            || !pager_linux::separate_files(pool[slot].reader.db, pool[slot].reader.shm) {
            return sqlite::Outcome.RecoveryRequired;
        }
        var salts: u8[8] = [0; 8];
        if !random_bytes(salts[..]) || salts[..] == pool[slot].reader.header[32..40] {
            return sqlite::Outcome.Failed;
        }
        sqlite::generation_header(new_head, salts[..]);
    }
    let backfill = linux::load_acquire(pool[slot].reader.region, 96);
    if old_mx > sqlite::LIVE_FRAMES || backfill < 0 || backfill > old_mx
        || linux::load_acquire(pool[slot].reader.region, 128) < backfill {
        return sqlite::Outcome.Rejected;
    }
    let last = old_mx + count;
    if last > sqlite::LIVE_FRAMES { return sqlite::Outcome.Rejected; }

    for j in count {
        pub_frames_buf[j * sqlite::FRAME_SIZE + 24..(j + 1) * sqlite::FRAME_SIZE].move_from(
            tx.dirty[j * 4096..(j + 1) * 4096]);
    }
    let flen = count * sqlite::FRAME_SIZE;
    let head = if old_mx == 0 { new_head[..] } else { shard_caches[k].wal_head[..] };
    var sum = sqlite::WalSum {
        a: shard_caches[k].a as u32,
        b: shard_caches[k].b as u32,
        big: (head[3] & 1) != 0,
    };
    if old_mx == 0 {
        sum.a = binary::u32be(head, 24);
        sum.b = binary::u32be(head, 28);
    }
    sqlite::seal_frames(tx.numbers[..], pages, head[16..24], sum, pub_frames_buf[..flen]);
    last_a = sum.a;
    last_b = sum.b;
    pages_out = pages;

    let active = shard_caches[k].reg_len;
    let end = 32 + old_mx * sqlite::FRAME_SIZE;
    var res = sqlite::Outcome.Rejected;
    if old_mx == 0 {
        res = pager_linux::publish_generation_reader(pool[slot].reader, pool[slot].dir, head,
            pub_frames_buf[..flen], hook, cache_pub_reg, word_reader);
    } else if backfill < old_mx && active == pager_linux::SHM_SIZE && active == sqlite::index_bytes(last)
        && pool[slot].reader.region.token != 0 && physical == end {
        let reg = cache_reg_arena[rbase..rbase + active];
        if !pager_linux::lookup_matches_reader(pool[slot].reader, reg, word_reader) {
            return sqlite::Outcome.RecoveryRequired;
        }
        hook.phase("locked", 0);
        res = pager_linux::publish_frames(pool[slot].reader, old_mx, end, pub_frames_buf[..flen], reg, hook);
        in_place_reg_out = true;
    } else {
        cache_pub_reg.clear();
        cache_pub_reg.append(cache_reg_arena[rbase..rbase + active]);
        res = pager_linux::publish_suffix_reader(pool[slot].reader, old_mx, pub_frames_buf[..flen],
            cache_pub_reg, hook, word_reader, physical);
    }
    if res == sqlite::Outcome.Committed {
        if !pager_linux::index_header(pool[slot].reader.region, next_hdr, -1, true) {
            return sqlite::Outcome.Uncertain;
        }
    }
    return res;
}

// Fast unified memory_group: single validated load, single layout check,
// in-place edits, direct zero-copy publish, and in-place cache update.
fn memory_group_fast<G, H>(id: i64, group: G&, hook: H&) -> i64 {
    let i = owner(id);
    if i < 0 || !pool[i].writable || pool[i].active || pool[i].stmt != 0
        || pool[i].memory != 0 || pool[i].observer.pending != 0
        || pool[i].observer.failed { return -1; }
    let rc = lock_writer(pool[i]);
    if rc != 0 { return rc; }
    var physical: i64 = -1;
    let k = sync_shard_cache(i, true, physical);
    if k < 0 {
        // Fall back before staging any commands, e.g. if readers pin a
        // WAL larger than the compact cache can represent.
        drop_shard_cache(i);
        if !release_writer(pool[i]) { return -1; }
        return memory_group_legacy(id, group, hook);
    }
    let ibase = k * CACHE_IMG_STRIDE;
    let rbase = k * CACHE_REG_STRIDE;
    let lbase = k * CACHE_LAT_STRIDE;
    var status = sqlite::Outcome.Rejected;
    var applied_count: i64 = 0;
    var applied_added: i64 = 0;
    var in_place_reg = false;
    var new_head: u8[32] = [0; 32];
    var next_hdr: u8[48] = [0; 48];
    var last_a: i64 = 0;
    var last_b: i64 = 0;
    var pages_out: i64 = 0;
    var did_write = false;
    {
        let img = cache_img_arena[ibase..ibase + shard_caches[k].img_len];
        let db, err = sqlite::parse_header(img, true);
        if err.len == 0 {
            var layout_ok = shard_caches[k].layout_valid;
            if !layout_ok {
                var mkv: i64 = -1;
                var mmem: i64 = -1;
                var mmeta: i64 = -1;
                let has_proof = pool[i].catalog.kind == sqlite::Target.Shard;
                layout_ok = sqlite::shard_layout_checked(db,
                    if has_proof { pool[i].catalog.leaf[..] } else { "" }, mkv, mmem, mmeta);
                if layout_ok {
                    if !has_proof || !linux::memeq(img[100..4096], pool[i].catalog.leaf[..]) {
                        pool[i].catalog.leaf[..].move_from(img[100..4096]);
                        pool[i].catalog.kind = sqlite::Target.Shard;
                    }
                    shard_caches[k].layout_valid = true;
                    shard_caches[k].max_kv = mkv;
                    shard_caches[k].max_mem = mmem;
                    shard_caches[k].max_meta = mmeta;
                }
            }
            if layout_ok {
                var tx = sqlite::ChangeSet {
                    db: db,
                    layout_verified: true,
                    max_kv_rev: shard_caches[k].max_kv,
                    max_mem_rev: shard_caches[k].max_mem,
                    max_meta_rev: shard_caches[k].max_meta,
                    ..
                };
                let floor = sqlite::persisted_floor_fast(db);
                if floor >= 0 && group.stage_group(tx, floor) {
                    if tx.numbers.len == 0 {
                        status = sqlite::Outcome.Committed;
                    } else if sqlite::seal_group(tx) {
                        status = publish_cached_locked(i, k, tx, hook, physical,
                            new_head[..], next_hdr[..], in_place_reg, last_a, last_b, pages_out);
                        if status == sqlite::Outcome.Committed {
                            did_write = true;
                            applied_count = tx.numbers.len;
                            applied_added = tx.added;
                        }
                    }
                }
            }
        }
    }
    if did_write {
        if pool[i].reader.slot >= 0
            && (in_place_reg || cache_pub_reg.len <= CACHE_REG_STRIDE)
            && shard_caches[k].lat_len + applied_count <= CACHE_LAT_STRIDE {
            var next_wal_stamp: u8[56] = [0; 56];
            var wsize: i64 = 0;
            if cache_file_stamp(pool[i].reader.log, next_wal_stamp[..], wsize) {
                let old_mx = shard_caches[k].mx;
                if applied_added > 0 {
                    shard_caches[k].img_len = pages_out * 4096;
                }
                for j in applied_count {
                    let foff = j * sqlite::FRAME_SIZE;
                    let n: i64 = binary::u32be(pub_frames_buf[..], foff);
                    cache_img_arena[ibase + (n - 1) * 4096..ibase + n * 4096].move_from(
                        pub_frames_buf[foff + 24..foff + sqlite::FRAME_SIZE]);
                    cache_lat_arena[lbase + shard_caches[k].lat_len] = n * pager_linux::FRAME_UNIT + (old_mx + j + 1);
                    shard_caches[k].lat_len += 1;
                }
                cache_finish_latest(k);
                if !in_place_reg {
                    cache_reg_arena[rbase..rbase + cache_pub_reg.len].move_from(cache_pub_reg[..]);
                    shard_caches[k].reg_len = cache_pub_reg.len;
                }
                if old_mx == 0 {
                    shard_caches[k].wal_head[..].move_from(new_head[..]);
                }
                let new_mx = old_mx + applied_count;
                shard_caches[k].mx = new_mx;
                shard_caches[k].synced_mx = new_mx;
                shard_caches[k].pages = pages_out;
                shard_caches[k].a = last_a;
                shard_caches[k].b = last_b;
                shard_caches[k].header[..].move_from(next_hdr[..]);
                shard_caches[k].wal_stamp[..].move_from(next_wal_stamp[..]);
                let db_post, perr = sqlite::parse_header(cache_img_arena[ibase..ibase + shard_caches[k].img_len], true);
                if perr.len == 0 {
                    let new_floor = sqlite::persisted_floor_fast(db_post);
                    if new_floor >= 0 {
                        if shard_caches[k].max_mem >= 0 && new_floor > shard_caches[k].max_mem {
                            shard_caches[k].max_mem = new_floor;
                        }
                        if shard_caches[k].max_meta >= 0 && new_floor > shard_caches[k].max_meta {
                            shard_caches[k].max_meta = new_floor;
                        }
                    }
                }
                shard_caches[k].valid = true;
                shard_caches[k].layout_valid = true;
            } else {
                reset_cache_slot(k);
            }
        } else {
            reset_cache_slot(k);
        }
    } else if status != sqlite::Outcome.Committed {
        reset_cache_slot(k);
    }
    return finish_implicit(pool[i], status);
}

// Fast cached checkpoint backfill + reset under held exclusive WRITE+CKPT+RECOVER+READ0..4.
// Reuses validated shard_caches[k], verifies SHM lookup with AVX2 memeq, skips
// redundant WAL sync when this connection already synced WAL at `mx` with an
// unchanged file stamp, writes only unique dirty pages out of cache_img_arena,
// verifies written .db pages with AVX2 memeq, resets WAL, and keeps cache warm at mx=0.
fn checkpoint_cached_fast<S>(slot: i64, observer: S&) -> sqlite::Outcome {
    let k = find_cache_slot(pool[slot].db);
    if k < 0 || !shard_caches[k].valid || !shard_caches[k].layout_valid {
        return sqlite::Outcome.Rejected;
    }
    let mx: i64 = binary::u32le(pool[slot].reader.header[..], 16);
    if mx <= 0 || mx != shard_caches[k].mx { return sqlite::Outcome.Rejected; }
    var db_stamp: u8[56] = [0; 56];
    var wal_stamp: u8[56] = [0; 56];
    var db_size: i64 = 0;
    var wal_size: i64 = 0;
    if !linux::memeq(shard_caches[k].header[..], pool[slot].reader.header[..])
        || !cache_file_stamp(pool[slot].reader.db, db_stamp[..], db_size)
        || !cache_file_stamp(pool[slot].reader.log, wal_stamp[..], wal_size)
        || !linux::memeq(shard_caches[k].db_stamp[..], db_stamp[..])
        || !linux::memeq(shard_caches[k].wal_stamp[..], wal_stamp[..])
        || wal_size != 32 + mx * sqlite::FRAME_SIZE {
        return sqlite::Outcome.Rejected;
    }
    let ibase = k * CACHE_IMG_STRIDE;
    let rbase = k * CACHE_REG_STRIDE;
    let lbase = k * CACHE_LAT_STRIDE;
    let reg_len = shard_caches[k].reg_len;
    let lat_len = shard_caches[k].lat_len;
    let prior = linux::load_acquire(pool[slot].reader.region, 96);
    if prior < 0 || prior > mx { return sqlite::Outcome.Rejected; }
    let mapped_single = pool[slot].reader.region.token != 0 && reg_len == pager_linux::SHM_SIZE;
    if !mapped_single && !pager_linux::map_index(pool[slot].reader, reg_len, false, observer) {
        return sqlite::Outcome.Failed;
    }
    if !pager_linux::lookup_matches_reader(pool[slot].reader, cache_reg_arena[rbase..rbase + reg_len], word_reader) {
        return sqlite::Outcome.Rejected;
    }
    if prior > 0 {
        for j in lat_len {
            let word = cache_lat_arena[lbase + j];
            if word % pager_linux::FRAME_UNIT > prior { continue; }
            let n = word / pager_linux::FRAME_UNIT;
            if !pager_linux::read_exact(pool[slot].reader.db, (n - 1) * 4096, pager_linux::scratch_page[..])
                || !linux::memeq(pager_linux::scratch_page[..], cache_img_arena[ibase + (n - 1) * 4096..ibase + n * 4096]) {
                return sqlite::Outcome.Rejected;
            }
        }
    }
    if prior < mx {
        if !pager_linux::publish_word(pool[slot].reader, 128, mx as u32) { return sqlite::Outcome.Failed; }
        linux::shared_barrier();
        observer.phase("attempt", 0);
        if shard_caches[k].synced_mx != mx {
            if linux::sync(pool[slot].reader.log) != 0 { return sqlite::Outcome.Failed; }
        }
        observer.phase("logsync", 0);
        let first = if lat_len > 0 && cache_lat_arena[lbase] / pager_linux::FRAME_UNIT == 1 { 1 } else { 0 };
        for j in lat_len {
            let word = cache_lat_arena[lbase + (j + first) % lat_len];
            let frame = word % pager_linux::FRAME_UNIT;
            if frame <= prior { continue; }
            let idx = word / pager_linux::FRAME_UNIT - 1;
            let n, rc = linux::write_at(pool[slot].reader.db, idx * 4096,
                cache_img_arena[ibase + idx * 4096..ibase + (idx + 1) * 4096]);
            if n != 4096 || rc != 0 { return sqlite::Outcome.Failed; }
            observer.phase("page", idx + 1);
        }
        if linux::sync(pool[slot].reader.db) != 0 { return sqlite::Outcome.Failed; }
        observer.phase("dbsync", 0);
    }
    var post_info = linux::FileStat {};
    if linux::stat(pool[slot].reader.db, post_info) != 0
        || post_info.size != shard_caches[k].pages * 4096 {
        return sqlite::Outcome.Failed;
    }
    for j in lat_len {
        let n = cache_lat_arena[lbase + j] / pager_linux::FRAME_UNIT;
        if !pager_linux::read_exact(pool[slot].reader.db, (n - 1) * 4096, pager_linux::scratch_page[..])
            || !linux::memeq(pager_linux::scratch_page[..], cache_img_arena[ibase + (n - 1) * 4096..ibase + n * 4096]) {
            return sqlite::Outcome.Failed;
        }
    }
    if !pager_linux::consistent(pool[slot].reader, mx, true) { return sqlite::Outcome.Failed; }
    if prior < mx && !pager_linux::publish_word(pool[slot].reader, 96, mx as u32) {
        return sqlite::Outcome.Failed;
    }
    cache_reg_arena[rbase..rbase + 48].move_from(pool[slot].reader.header[..]);
    let res = pager_linux::finish_reset(pool[slot].reader, cache_reg_arena[rbase..rbase + reg_len],
        observer, true, prior < mx, mapped_single);
    if res == sqlite::Outcome.Committed {
        var new_hdr: u8[48] = [0; 48];
        var new_db_stamp: u8[56] = [0; 56];
        var new_wal_stamp: u8[56] = [0; 56];
        var dsz: i64 = 0;
        var wsz: i64 = 0;
        if pager_linux::index_header(pool[slot].reader.region, new_hdr[..], -1, true)
            && cache_file_stamp(pool[slot].reader.db, new_db_stamp[..], dsz)
            && cache_file_stamp(pool[slot].reader.log, new_wal_stamp[..], wsz)
            && dsz == shard_caches[k].pages * 4096 && wsz == 0 {
            shard_caches[k].mx = 0;
            shard_caches[k].synced_mx = 0;
            shard_caches[k].a = 0;
            shard_caches[k].b = 0;
            shard_caches[k].reg_len = 0;
            shard_caches[k].lat_len = 0;
            shard_caches[k].header[..].move_from(new_hdr[..]);
            shard_caches[k].db_stamp[..].move_from(new_db_stamp[..]);
            shard_caches[k].wal_stamp[..].move_from(new_wal_stamp[..]);
            shard_caches[k].valid = true;
            shard_caches[k].layout_valid = true;
        } else {
            reset_cache_slot(k);
        }
    } else {
        reset_cache_slot(k);
    }
    return res;
}
