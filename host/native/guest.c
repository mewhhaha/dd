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
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>

__asm__(".pushsection .rodata\n.balign 16\ndd_guest_begin:\n"
        ".incbin \"" DD_GUEST "\"\ndd_guest_end:\n.popsection");
extern const unsigned char dd_guest_begin[], dd_guest_end[];
static int64_t (*dispatch)(int64_t, int64_t, uint64_t, uint64_t, void *, size_t);
static void *(*host_error)(const char *);
static pthread_once_t once = PTHREAD_ONCE_INIT;
// The event loop only reserves references. Even a short call into wtime
// may wait for a running guest, so only worker threads enter the library.
// Never hold the registry lock across dispatch.
static pthread_mutex_t registry = PTHREAD_MUTEX_INITIALIZER;
struct Guest {
    int64_t key, handle;
    uint64_t tag;
    _Atomic unsigned refs;
};
static struct Guest *live[9], *pending[9], *deployed;
static uint64_t pending_fuel[9], deployed_fuel;
static int64_t pending_key[9];

// The compiler, adapter and wtime profile are fixed for the process. Match
// every other compiler input byte-for-byte, including ordered binding names.
// Keep only module-only linkers. No deployed Store, request, KV result or
// interrupt pointer belongs in this cache.
enum { MODULE_COUNT = 4, INPUT_LIMIT = 1024 * 1024 };
struct Compilation {
    struct Guest *module;
    int64_t key;
    size_t source_len, names_len;
    unsigned char *input;
};
static struct Compilation recent[MODULE_COUNT], candidate;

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

static struct Guest *new_guest(int64_t key, uint64_t tag, struct Guest *peer, Bytes wasm) {
    struct Guest *g = malloc(sizeof *g);
    if (!g) return NULL;
    int64_t h = dispatch(peer ? peer->handle : 0, 0, tag, (uintptr_t)unexpected_import, wasm.ptr, wasm.len);
    if (!h) { free(g); return NULL; }
    *g = (struct Guest){key, h, tag, 1};
    return g;
}

static struct Guest *retain_peer(int64_t key) {
    for (int i = 0; i < 9; ++i) {
        struct Guest *g = live[i];
        if (g && g->key == key) {
            atomic_fetch_add(&g->refs, 1);
            return g;
        }
    }
    return NULL;
}

static void release_guest(struct Guest *g) {
    if (g && atomic_fetch_sub(&g->refs, 1) == 1) {
        dispatch(g->handle, 1, 0, 0, NULL, 0);
        free(g);
    }
}

// Called on the synchronous worker before it publishes initialization.
// Only successful, snapshot-eligible deployments can populate the cache.
static void remember_compilation(struct Guest *g) {
    if (candidate.key != g->key) return;
    // The guest reports the combined native code and image size.
    if (dispatch(g->handle, 14, 0, 0, NULL, 0) <= 0) return;
    struct Guest *module = new_guest(g->key, g->tag, g, (Bytes){0});
    if (!module) return;
    struct Compilation old = recent[MODULE_COUNT - 1];
    memmove(recent + 1, recent, sizeof recent - sizeof recent[0]);
    recent[0] = candidate;
    recent[0].module = module;
    candidate = (struct Compilation){0};
    release_guest(old.module);
    free(old.input);
}
#endif

// Deployment is synchronous. The server owns the input until it submits
// the task, then waits for the worker before starting another deployment.
int64_t dd_guest_cached(int64_t lane, int64_t key, Bytes source, Bytes names, int64_t deploy) {
#ifdef DD_GUEST
    if ((uint64_t)lane >= 9) return 0;
    if (deploy) {
        free(candidate.input);
        candidate = (struct Compilation){0};
    }
    if (!source.len || source.len > INPUT_LIMIT || names.len > INPUT_LIMIT - source.len)
        return 0;
    for (size_t i = 0; i < MODULE_COUNT; ++i) {
        struct Compilation entry = recent[i];
        if (!entry.module || entry.source_len != source.len || entry.names_len != names.len ||
            memcmp(entry.input, source.ptr, source.len) ||
            (names.len && memcmp(entry.input + source.len, names.ptr, names.len))) continue;
        memmove(recent + 1, recent, i * sizeof entry);
        recent[0] = entry;
        pthread_mutex_lock(&registry);
        atomic_fetch_add(&entry.module->refs, 1);
        pending[lane] = entry.module;
        pending_key[lane] = key;
        pthread_mutex_unlock(&registry);
        return 1;
    }
    if (!deploy) return 0;
    unsigned char *input = malloc(source.len + names.len);
    if (input) {
        memcpy(input, source.ptr, source.len);
        if (names.len) memcpy(input + source.len, names.ptr, names.len);
        candidate = (struct Compilation){NULL, key, source.len, names.len, input};
    }
#endif
    return 0;
}

void dd_guest_clear_modules(void) {
#ifdef DD_GUEST
    for (size_t i = 0; i < MODULE_COUNT; ++i) {
        release_guest(recent[i].module);
        free(recent[i].input);
        recent[i] = (struct Compilation){0};
    }
    free(candidate.input);
    candidate = (struct Compilation){0};
#endif
}

// At most one initialized deployment is waiting for its first public
// request. Give the synchronous lane a separate linker for service calls.
int64_t dd_guest_offer(int64_t lane, uint64_t budget) {
#ifdef DD_GUEST
    struct Guest *owner = live[lane];
    struct Guest *next = new_guest(owner->key, owner->tag, owner, (Bytes){0});
    if (!next) return owner->handle;
    remember_compilation(owner);
    pthread_mutex_lock(&registry);
    struct Guest *old = deployed;
    deployed = owner;
    deployed_fuel = budget;
    live[lane] = next;
    pthread_mutex_unlock(&registry);
    release_guest(old);
    return next->handle;
#else
    return 0;
#endif
}

// Only the first public lane may take the pristine Store. Other lanes
// retain a peer purely to clone its immutable module on their own thread.
int64_t dd_guest_prepare(int64_t lane, int64_t key) {
#ifdef DD_GUEST
    if ((uint64_t)lane >= 9) return 0;
    pthread_mutex_lock(&registry);
    if (!pending[lane]) {
        pending_key[lane] = key;
        if (lane < 8 && deployed && deployed->key == key) {
            pending[lane] = deployed;
            pending_fuel[lane] = deployed_fuel;
            deployed = NULL;
        } else {
            pending[lane] = retain_peer(key);
        }
    }
    int64_t ready = pending[lane] && pending_key[lane] == key;
    pthread_mutex_unlock(&registry);
    return ready;
#else
    return 0;
#endif
}

int64_t dd_guest_open(int64_t lane, int64_t key, uint64_t tag, Bytes wasm, Bytes fuel) {
#ifdef DD_GUEST
    pthread_once(&once, load_guest);
    if (!dispatch || (uint64_t)lane >= 9) return 0;
    pthread_mutex_lock(&registry);
    struct Guest *peer = wasm.len ? retain_peer(key) : pending[lane];
    int64_t reserved = pending_key[lane];
    pending_key[lane] = 0;
    uint64_t budget = pending_fuel[lane];
    pending[lane] = NULL;
    pending_fuel[lane] = 0;
    pthread_mutex_unlock(&registry);
    if (!wasm.len && (!peer || reserved != key || fuel.len != 1)) {
        release_guest(peer);
        return 0;
    }

    struct Guest *next;
    if (budget && !wasm.len && lane < 8) {
        next = peer;
        // A failed rebind leaves fuel at zero and forces fresh instantiation.
        if (dispatch(next->handle, 13, 0, 0, (void *)&interrupts[lane], 0) == 0)
            *(uint64_t *)fuel.ptr = budget;
    } else {
        next = new_guest(key, peer ? peer->tag : tag, peer, wasm);
        release_guest(peer);
    }
    pthread_mutex_lock(&registry);
    live[lane] = next;
    pthread_mutex_unlock(&registry);
    return next ? next->handle : 0;
#else
    return 0;
#endif
}

void dd_guest_close(int64_t lane) {
#ifdef DD_GUEST
    pthread_mutex_lock(&registry);
    struct Guest *g = live[lane];
    live[lane] = NULL;
    struct Guest *unused = NULL;
    if (lane == 8) {
        unused = deployed;
        deployed = NULL;
    }
    pthread_mutex_unlock(&registry);
    release_guest(g);
    release_guest(unused);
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
