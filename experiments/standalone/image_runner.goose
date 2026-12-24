// Private to the standalone DD host. A single supervisor stages one verified
// image in the sparse mapping inherited by all executors. No guest receives
// an address into another process. Bytes are immutable until every recipient
// has acknowledged the copy or been reaped.
const DD_IMAGE_LIMIT: i64 = 128 << 20;
const DD_INBOXES: i64 = GL_BASE+GL_QUEUES*GL_RING;
const DD_IMAGE_BASE: i64 = DD_INBOXES+4096;

// Only the supervisor writes this page. Associate the next typed qput
// with its single consumer, including when that consumer stopped holding
// the inbox lock. Do not recover any queue shared with other consumers.
export fn dd_image_target(id: i64) {
    if buffer_get(gl_runtime()+8) != 0 { host_fail(); }
    let slot = dd_image_slot(id);
    if slot == 0 || buffer_get(dd_watch_word(slot)) == 0 { host_fail(); }
    let index = (id-1)%GL_WORKERS+1;
    buffer_set(gl_state()+DD_INBOXES,index);
}

fn dd_take_target(base: i64) -> i64 {
    if buffer_get(gl_runtime()+8) != 0 { return 0; }
    let index = buffer_get(base+DD_INBOXES);
    if index == 0 { return 0; }
    buffer_set(base+DD_INBOXES,0);
    return base+DD_INBOXES+index*8;
}

export fn dd_image_write(ptr: i64, size: i64) -> i64 {
    if buffer_get(gl_runtime()+8) != 0 || size <= 0 || size > DD_IMAGE_LIMIT { return -1; }
    guest_check(ptr,size);
    store_copy(gl_state()+DD_IMAGE_BASE,store_address(ptr),size);
    view_fence();
    return 0;
}

// Worker handles include a generation, unlike slot numbers and OS PIDs.
fn dd_image_slot(id: i64) -> i64 {
    if id < 1 { return 0; }
    let slot = gl_state()+((id-1)%GL_WORKERS)*32;
    if buffer_get(slot) != id || buffer_get(slot+16) == 0 { return 0; }
    return slot;
}

// The fourth scheduler word now signals worker exit. Keep transfer state
// after the inbox addresses in DD's shared page, one word per worker.
fn dd_watch_word(slot: i64) -> i64 {
    let base = gl_state();
    let index = (slot-base)/32;
    return base+DD_INBOXES+(GL_WORKERS+1+index)*8;
}

// A negative serial reserves an idle core for recovery by the supervisor.
// A positive serial is an acknowledgement, -1 is an explicit rejection.
// Outside this window the regular fail-fast scheduler owns all exits.
export fn dd_image_watch(id: i64, serial: i64) -> i64 {
    let slot = dd_image_slot(id);
    if slot == 0 || buffer_get(gl_runtime()+8) != 0 || serial < 2 { return -1; }
    return if buffer_cas(dd_watch_word(slot),0,(0-serial) as! u64) == 0 { 0 } else { -1 };
}

fn dd_image_recipient(id: i64, serial: i64) -> i64 {
    let slot = dd_image_slot(id);
    if slot == 0 || buffer_get(gl_runtime()+8) == 0 ||
       buffer_get(gl_runtime()+24) != (id-1)%GL_WORKERS+1 ||
       serial < 2 || buffer_get(dd_watch_word(slot)) != 0-serial { return 0; }
    return slot;
}

export fn dd_image_read(ptr: i64, size: i64, id: i64, serial: i64) -> i64 {
    if dd_image_recipient(id,serial) == 0 || size <= 0 || size > DD_IMAGE_LIMIT { return -1; }
    guest_check(ptr,size);
    view_fence();
    store_copy(store_address(ptr),gl_state()+DD_IMAGE_BASE,size);
    return 0;
}

export fn dd_image_ack(id: i64, serial: i64, accepted: i64) {
    let slot = dd_image_recipient(id,serial);
    if slot == 0 { return; }
    let result = if accepted == 1 { serial } else { -1 };
    let _ = buffer_cas(dd_watch_word(slot),(0-serial) as! u64,result as! u64);
    var zero: i64[2] = [0;2];
    let _wake = view_futex(dd_watch_word(slot),1,1,zero);
}

fn dd_image_exited(slot: i64) -> bool {
    let pid = buffer_get(slot+8);
    if pid == 0 { return true; }
    var status: i32[1] = [0];
    let rc = sys_wait4(pid,status,WAIT_CLONE|1,0);
    if rc == 0 || rc == -4 { return false; }
    if rc != pid { host_fail(); }
    buffer_set(slot+8,0);
    return true;
}

export fn dd_image_wait(id: i64, serial: i64, remaining: i64) -> i64 {
    let start = view_now();
    let slot = dd_image_slot(id);
    if slot == 0 || buffer_get(gl_runtime()+8) != 0 || serial < 2 { return -1; }
    loop {
        if dd_image_exited(slot) { return -1; }
        let state = buffer_get(dd_watch_word(slot));
        if state == serial { return 1; }
        if state == -1 { return 0; }
        let left = remaining-(view_now()-start);
        if state != 0-serial || left <= 0 { return -1; }
        // Also notice a dead child that will never signal the futex.
        var delay: i64[2] = [0,if left < 20000000 { left } else { 20000000 }];
        let _ = view_futex(dd_watch_word(slot),0,state,delay);
    }
}

// Only idle, explicitly reserved Scriptw cores can be cancelled. Keep
// ownership of the slot until thread_wait consumes this exact generation.
export fn dd_image_finish(id: i64, cancel: i64) -> i64 {
    let slot = dd_image_slot(id);
    if slot == 0 || buffer_get(gl_runtime()+8) != 0 || buffer_get(dd_watch_word(slot)) == 0 { host_fail(); }
    if !dd_image_exited(slot) && cancel != 0 {
        let killed = sys_kill(buffer_get(slot+8),9);
        if killed != 0 && killed != -3 { host_fail(); }
        let until = view_now()+1000000000;
        while !dd_image_exited(slot) {
            if view_now() >= until { host_fail(); }
            gs_os_sleep_ms(1);
        }
    }
    let inbox = gl_state()+DD_INBOXES+((id-1)%GL_WORKERS+1)*8;
    let q = buffer_get(inbox);
    if q != 0 && buffer_get(slot+8) == 0 {
        // Reaped, no live request and no competing reader or writer.
        // Discard pending commands and any partially consumed entry.
        buffer_set(q+24,0);
        buffer_set(q+32,0);
        buffer_set(q+48,0);
        buffer_set(q+56,0);
        buffer_set(q+8,0);
    }
    buffer_set(inbox,0);
    buffer_set(dd_watch_word(slot),0);
    return if buffer_get(slot+8) == 0 { -1 } else { 0 };
}

// The temporary restore buffer lives in private linear memory. Discard only
// whole pages inside it, leaving both neighbouring allocations untouched.
export fn dd_image_discard(ptr: i64, size: i64) {
    guest_check(ptr,size);
    let base = store_address(ptr);
    let start = (base + 4095) & ~4095;
    let end = (base + size) & ~4095;
    if end > start { let _ = store_advise(start,end-start,4); }
}
