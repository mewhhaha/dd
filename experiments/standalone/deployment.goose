// SQLite owns activation and history. Publish immutable content before
// BEGIN so any committed reference survives a crash or a failed rollback.
// These files are durable state, independent of the disposable AOT cache.
import linux.file;
import platform.ascii;

const OBJECT_PREFIX: const u8[:] = "dd-object-v1-";
const DEPLOY_BYTES: i64 = 67108864;

fn deployment_text(p: SqlParams&, value: const u8[:]) -> bool {
    if value.len <= 2048 && !ascii_starts_with(value,OBJECT_PREFIX) {
        sqlp_text(p,value);
        return true;
    }
    if value.len > DEPLOY_BYTES { return false; }
    var name: u8[>..] = [];
    name.append(OBJECT_PREFIX);
    sha256_hex(value,name);
    if !write_file_atomic(name,value) { return false; }
    var dir = linux::Directory {};
    if linux::directory(".",dir) != 0 { return false; }
    let synced = linux::sync(dir) == 0;
    if linux::close(dir) != 0 || !synced { return false; }
    sqlp_text(p,name[..]);
    return true;
}

fn read_object(name: const u8[:], out: u8[>..]&) -> bool {
    if name.len != OBJECT_PREFIX.len+64 { return false; }
    for c in name[OBJECT_PREFIX.len..] {
        if !(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'f') { return false; }
    }
    var dir = linux::Directory {};
    if linux::directory(".",dir) != 0 { return false; }
    var file = linux::File {};
    let rc = linux::open_readonly(dir,name,file);
    let _ = linux::close(dir);
    if rc != 0 { return false; }
    var info = linux::FileStat {};
    var ok = false;
    if linux::stat(file,info) == 0 && info.size > 0 && info.size <= DEPLOY_BYTES {
        out.resize(info.size,0);
        let n, err = linux::read_at(file,0,out[..]);
        ok = err == 0 && n == info.size;
    }
    if linux::close(file) != 0 || !ok { return false; }
    var digest: u8[>..] = [];
    sha256_hex(out[..],digest);
    return digest[..] == name[OBJECT_PREFIX.len..];
}

// Resolve the five deployment columns before borrowing slices of the row.
// Preserve SQL NULLs and inline rows from earlier catalogs.
fn deployment_fields(res: SqlResult&, row: i64, first: i64) -> bool {
    for col in first..first+5 {
        let name = sql_cell_bytes(res,row,col);
        if !ascii_starts_with(name,OBJECT_PREFIX) { continue; }
        var data: u8[>..] = [];
        if !read_object(name,data) { return false; }
        let idx = row*res.col_count+col;
        res.cells[idx].off = res.raw.len;
        res.cells[idx].len = data.len;
        res.raw.append(data);
    }
    return true;
}
