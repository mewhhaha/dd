// The private Goose wtime linker emits an ELF shared object. Keep it inside
// the executable so a release has no runtime toolchain or library path.
#define _GNU_SOURCE
#include "bytes.h"
#include <stdatomic.h>

// Stable, aligned interrupt words for the native scheduler slots. Only
// the event loop writes these. wtime polls them at calls and loop headers.
static _Atomic uint32_t interrupts[128];
_Bool dd_guest_enabled(void) {
#ifdef DD_GUEST
    return 1;
#else
    return 0;
#endif
}

void dd_guest_interrupt(int64_t lane, int64_t expired) {
    if ((uint64_t)lane < sizeof interrupts / sizeof interrupts[0]) atomic_store(&interrupts[lane], expired ? 0x7fff0002 : 0);
}

#ifdef DD_GUEST
#include <dlfcn.h>
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <unistd.h>

__asm__(".pushsection .rodata\n.balign 16\ndd_guest_begin:\n"
        ".incbin \"" DD_GUEST "\"\ndd_guest_end:\n.popsection");
extern const unsigned char dd_guest_begin[], dd_guest_end[];
// A wtime cdylib serializes entry. Give each opted-in executor an
// independent mapping. A handle always calls back into its own mapping.
typedef int64_t (*Dispatch)(int64_t, int64_t, uint64_t, uint64_t, void *, size_t);
typedef struct {
    Dispatch dispatch;
    int64_t guest;
} Guest;
static Dispatch runtimes[8];
static void *(*host_error)(const char *);
// Module references are acquired on the event loop and can be dropped
// by any lane. Serialize retain/release independently of guest execution.
static pthread_mutex_t lifetime = PTHREAD_MUTEX_INITIALIZER;

static Dispatch load_guest(void) {
    int fd = memfd_create("dd-wtime", MFD_CLOEXEC);
    if (fd < 0) return NULL;
    size_t size = (uintptr_t)dd_guest_end - (uintptr_t)dd_guest_begin;
    for (size_t pos = 0; pos < size;) {
        ssize_t n = write(fd, dd_guest_begin + pos, size - pos);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) goto done;
        pos += (size_t)n;
    }
    char path[64];
    snprintf(path, sizeof path, "/proc/self/fd/%d", fd);
    void *lib = dlopen(path, RTLD_NOW | RTLD_LOCAL);
    if (lib) {
        if (!host_error) host_error = dlsym(lib, "wtime_error_new");
        Dispatch dispatch = dlsym(lib, "dd_dispatch");
        // dlopen caches path names. Keep the descriptor open so another
        // executor cannot reuse this /proc path for a different mapping.
        if (dispatch && host_error) return dispatch;
        dlclose(lib);
    }
done:
    close(fd);
    return NULL;
}

// wtime requires a non-null function when checking an import's signature.
// The Goose driver yields imports itself. Scriptw modules have no start.
static void *unexpected_import(void *ctx, void *p, size_t np, void *r, size_t nr) {
    return host_error("unexpected Scriptw import outside execution");
}
#endif

int64_t dd_guest_open(int64_t peer, uint64_t tag, Bytes wasm, int64_t core, int64_t image) {
#ifdef DD_GUEST
    if ((uint64_t)core >= 8) return 0;
    Guest *parent = (Guest *)peer;
    Guest *h = malloc(sizeof *h);
    if (!h) return 0;
    pthread_mutex_lock(&lifetime);
    if (!runtimes[core]) runtimes[core] = load_guest();
    h->dispatch = runtimes[core];
    h->guest = 0;
    if (h->dispatch) {
        int op = image || (parent && parent->dispatch != h->dispatch) ? 14 : 0;
        h->guest = h->dispatch(parent ? parent->guest : 0, op, tag,
                               (uintptr_t)unexpected_import, wasm.ptr, wasm.len);
    }
    pthread_mutex_unlock(&lifetime);
    if (h->guest) return (int64_t)h;
    free(h);
#endif
    return 0;
}

void dd_guest_close(int64_t handle) {
#ifdef DD_GUEST
    if (!handle) return;
    Guest *h = (Guest *)handle;
    pthread_mutex_lock(&lifetime);
    h->dispatch(h->guest, 1, 0, 0, NULL, 0);
    pthread_mutex_unlock(&lifetime);
    free(h);
#endif
}

int64_t dd_guest_reset(int64_t h, int64_t lane, uint64_t fuel, uint64_t pages) {
#ifdef DD_GUEST
    void *word = (uint64_t)lane < sizeof interrupts / sizeof interrupts[0] ? (void *)&interrupts[lane] : NULL;
    Guest *g = (Guest *)h;
    return g->dispatch(g->guest, 2, fuel, pages, word, 0);
#else
    return -1;
#endif
}

int64_t dd_guest_bytes(int64_t h, int64_t op, uint64_t offset, Bytes bytes) {
#ifdef DD_GUEST
    Guest *g = (Guest *)h;
    return g->dispatch(g->guest, op, offset, 0, bytes.ptr, bytes.len);
#else
    return -1;
#endif
}

int64_t dd_guest_step(int64_t h, int64_t op, uint64_t a, uint64_t b, Bytes words) {
#ifdef DD_GUEST
    Guest *g = (Guest *)h;
    return g->dispatch(g->guest, op, a, b, words.ptr, words.len * sizeof(uint64_t));
#else
    return -1;
#endif
}
