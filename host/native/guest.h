#pragma once
#define _GNU_SOURCE
#include "bytes.h"
#include <stdatomic.h>
typedef struct {
    uint64_t *ptr;
    size_t len;
} U64s;

#ifdef DD_GUEST
#include <dlfcn.h>
#include <fcntl.h>
#include <limits.h>
#include <openssl/sha.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/xattr.h>
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <ucontext.h>
#include <unistd.h>

// A wtime cdylib serializes entry. Give each opted-in executor an
// independent mapping. A handle always calls back into its own mapping.
typedef int64_t (*Dispatch)(int64_t, int64_t, uint64_t, uint64_t, void *, size_t);
// A parked worker file, mapped once for the whole process. Text and the frame
// template are shared. Each instance maps the initial memory privately.
typedef struct {
    int fd, refs;
    uint8_t *base;
    size_t size;
    _Atomic int64_t used_ns; // latest request on a used instance
    Dispatch dispatch[8];
    int64_t modules[8];
    // Pages written by the first fetch, as (memory or frame, first, count).
    // Published once and then immutable.
    _Atomic int hot_count;
    struct { uint32_t frame, first, count; } hot[64];
} Park;
// Where a paused instance's memory is, see pause.c.
typedef struct Pause Pause;
typedef struct {
    Park *park;
    Pause *pause;
    _Atomic int64_t fresh_ns; // first request of a new instance
    _Atomic int spent; // could not be paused, starts over
    uint8_t *shared; // start of the memory that maps the runtime's data
    uint64_t bases[3]; // code, memory and frame of a resumed instance
    Dispatch dispatch;
    int64_t guest;
    uint64_t code[2]; // where its machine code is, for guard faults
} Guest;

void dd_guest_clear(int64_t h);
_Atomic uint32_t *dd_interrupt_word(int64_t lane);
void dd_pause_forget(Guest *g);
void dd_pause_unshare(Guest *g);
#endif
