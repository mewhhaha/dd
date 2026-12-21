// Private to the standalone SQL worker. Build a new database anonymously
// so a crash cannot leave a partial header or an abandoned temporary name.
// linkat cannot replace an existing shard, even if a peer wins the race.
export fn dd_install_shard(dir: i64, ptr: i64, len: i64, data: i64, size: i64) -> i64 {
    if dir < 0 || len != 11 || size != 12*4096 { return -1; }
    var name: u8[256] = [0;256];
    guest_copy(ptr,name[..len]);
    if name[..6] != "shard-" || name[8..11] != ".db" || name[6] < '0' || name[6] > '3'
        || name[7] < '0' || name[7] > '9' || (name[6] == '3' && name[7] > '1') { return -1; }
    guest_check(data,size);
    var dot: u8[256] = [0;256];
    dot[0] = '.';
    // O_TMPFILE | O_RDWR | O_CLOEXEC, same mode and umask as open_file.
    let fd = sys_openat(dir,dot,0x490002,438);
    if fd < 0 { return fd; }
    var rc: i64 = -1;
    if write_buffer(fd,store_address(data),size) == size && sys_fsync(fd) == 0 {
        var source: u8[256] = [0;256];
        proc_path(fd,source);
        rc = sys_linkat(-100,source,dir,name,1024);
    }
    let _ = sys_close(fd);
    return rc;
}
