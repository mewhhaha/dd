// The private Goose wtime linker emits an ELF shared object. Keep it inside
// the executable so a release has no runtime toolchain or library path.
#define _GNU_SOURCE
#include "bytes.h"
#include <stdatomic.h>

// Stable, aligned interrupt words for the eight scheduler slots. Only
// the event loop writes these. wtime polls them at calls and loop headers.
static _Atomic uint32_t interrupts[8];
void dd_guest_interrupt(int64_t lane, int64_t expired) {
    if ((uint64_t)lane < 8) atomic_store(&interrupts[lane], expired ? 0x7fff0002 : 0);
}

#ifdef DD_GUEST
#include <dlfcn.h>
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <sys/mman.h>
#include <unistd.h>

__asm__(".pushsection .rodata\n.balign 16\ndd_guest_begin:\n"
        ".incbin \"" DD_GUEST "\"\ndd_guest_end:\n.popsection");
extern const unsigned char dd_guest_begin[], dd_guest_end[];
static int64_t (*dispatch)(int64_t, int64_t, uint64_t, uint64_t, void *, size_t);
static void *(*host_error)(const char *);
static pthread_once_t once = PTHREAD_ONCE_INIT;
// Protect handle lifetimes when adopting an immutable compiled module
// from another lane. The stores and their mutable state are always private.
static pthread_mutex_t registry = PTHREAD_MUTEX_INITIALIZER;
struct Guest { int64_t key, handle; uint64_t tag; };
static struct Guest live[9], pending[9];

static void load_guest(void) {
    int fd = memfd_create("dd-wtime", MFD_CLOEXEC);
    if (fd < 0) return;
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
    if (lib) host_error = dlsym(lib, "wtime_error_new");
    if (host_error) dispatch = dlsym(lib, "dd_dispatch");
done:
    close(fd);
}

// wtime requires a non-null function when checking an import's signature.
// The Goose driver yields imports itself. Scriptw modules have no start.
static void *unexpected_import(void *ctx, void *p, size_t np, void *r, size_t nr) {
    return host_error("unexpected Scriptw import outside execution");
}
#endif

// Reserve an independent handle before queuing a public or service call.
// A deployment ID is unique and the peer already passed Wasm validation.
// Retain the module under the registry lock so a concurrent lane switch
// cannot invalidate it. Never wait for a compilation on the event loop.
int64_t dd_guest_prepare(int64_t lane, int64_t key) {
#ifdef DD_GUEST
    if ((uint64_t)lane >= 9 || pthread_mutex_trylock(&registry)) return 0;
    for (int i = 0; i < 9 && !pending[lane].handle; ++i) {
        struct Guest peer = live[i];
        if (peer.key != key || !peer.handle) continue;
        int64_t h = dispatch(peer.handle, 0, peer.tag, (uintptr_t)unexpected_import, NULL, 0);
        if (h) pending[lane] = (struct Guest){key, h, peer.tag};
    }
    int64_t ready = pending[lane].key == key && pending[lane].handle;
    pthread_mutex_unlock(&registry);
    return ready;
#else
    return 0;
#endif
}

int64_t dd_guest_open(int64_t lane, int64_t key, uint64_t tag, Bytes wasm) {
#ifdef DD_GUEST
    pthread_once(&once, load_guest);
    if (!dispatch || (uint64_t)lane >= 9) return 0;
    pthread_mutex_lock(&registry);
    if (!wasm.len) {
        struct Guest next = pending[lane];
        if (!next.handle || next.key != key) {
            pthread_mutex_unlock(&registry);
            return 0;
        }
        live[lane] = next;
        pending[lane] = (struct Guest){0};
        pthread_mutex_unlock(&registry);
        return next.handle;
    }
    int64_t peer = 0;
    for (int i = 0; i < 9; ++i)
        if (live[i].key == key && live[i].handle) peer = live[i].handle;
    int64_t h = dispatch(peer, 0, tag, (uintptr_t)unexpected_import, wasm.ptr, wasm.len);
    live[lane] = (struct Guest){key, h, tag};
    pthread_mutex_unlock(&registry);
    return h;
#endif
    return 0;
}

void dd_guest_close(int64_t lane) {
#ifdef DD_GUEST
    pthread_mutex_lock(&registry);
    dispatch(live[lane].handle, 1, 0, 0, NULL, 0);
    live[lane].handle = 0;
    pthread_mutex_unlock(&registry);
#endif
}

int64_t dd_guest_reset(int64_t h, int64_t lane, uint64_t fuel, uint64_t pages) {
#ifdef DD_GUEST
    void *word = (uint64_t)lane < 8 ? (void *)&interrupts[lane] : NULL;
    return dispatch(h, 2, fuel, pages, word, 0);
#else
    return -1;
#endif
}

int64_t dd_guest_bytes(int64_t h, int64_t op, uint64_t offset, Bytes bytes) {
#ifdef DD_GUEST
    return dispatch(h, op, offset, 0, bytes.ptr, bytes.len);
#else
    return -1;
#endif
}

int64_t dd_guest_step(int64_t h, int64_t op, uint64_t a, uint64_t b, Bytes words) {
#ifdef DD_GUEST
    return dispatch(h, op, a, b, words.ptr, words.len * sizeof(uint64_t));
#else
    return -1;
#endif
}
