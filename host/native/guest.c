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
#include <fcntl.h>
#include <limits.h>
#include <openssl/sha.h>
#include <string.h>
#include <sys/stat.h>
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
// Shared by the template and its children. The fd is sealed before
// publication. Only the lifetime lock changes the reference count.
typedef struct {
    int fd, refs;
    uint64_t size, count, fuel;
    uint64_t globals[];
} Seed;
typedef struct {
    Seed *seed;
    uint64_t ready;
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
    Guest *h = calloc(1, sizeof *h);
    if (!h) return 0;
    pthread_mutex_lock(&lifetime);
    if (!runtimes[core]) runtimes[core] = load_guest();
    h->dispatch = runtimes[core];
    if (h->dispatch) {
        int op = image || (parent && parent->dispatch != h->dispatch) ? 14 : 0;
        h->guest = h->dispatch(parent ? parent->guest : 0, op, tag,
                               (uintptr_t)unexpected_import, wasm.ptr, wasm.len);
    }
    if (h->guest && parent) {
        if ((h->seed = parent->seed)) h->seed->refs++;
        if (parent->ready && parent->dispatch == h->dispatch) {
            // Exchange whole handles, including their Store and linker.
            // Both belong to the same module and the same wtime library.
            int64_t empty = h->guest;
            h->guest = parent->guest;
            parent->guest = empty;
            h->ready = parent->ready;
            parent->ready = 0;
        }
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
    if (h->seed && !--h->seed->refs) {
        close(h->seed->fd);
        free(h->seed);
    }
    pthread_mutex_unlock(&lifetime);
    free(h);
#endif
}

static _Atomic int64_t adoptions, clones;

int64_t dd_guest_metric(int64_t which) {
    return atomic_load(which ? &clones : &adoptions);
}

#ifdef DD_GUEST
enum { SEED = 16, ADOPT = 17, CLONE = 18 };

static int clone_seed(Guest *g) {
    Seed *s = g->seed;
    uint64_t words[8] = {s->count, s->fd, s->size, (uintptr_t)s->globals};
    return g->dispatch(g->guest, CLONE, 0, 0, words, sizeof words);
}

static Seed *seal_seed(const uint64_t *layout, uint64_t fuel) {
    uint64_t count = layout[0], size = layout[2];
    const uint8_t *base = (void *)(uintptr_t)layout[1];
    if (!count || count > 131072 || !size || size > (8 << 20)) return NULL;
    int fd = memfd_create("dd-initial-memory", MFD_CLOEXEC | MFD_ALLOW_SEALING);
    if (fd < 0) return NULL;
    for (size_t pos = 0; pos < size;) {
        ssize_t n = write(fd, base + pos, size - pos);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) goto fail;
        pos += n;
    }
    if (fcntl(fd, F_ADD_SEALS, F_SEAL_WRITE | F_SEAL_GROW | F_SEAL_SHRINK | F_SEAL_SEAL)) goto fail;
    Seed *s = malloc(sizeof *s + count * 8);
    if (!s) goto fail;
    *s = (Seed){fd, 1, size, count, fuel};
    memcpy(s->globals, (void *)(uintptr_t)layout[3], count * 8);
    return s;
fail:
    close(fd);
    return NULL;
}

// Called only by the synchronous validator before any lane can run.
// No guest pointers or mutable state are persisted in the artifact.
static int publish_seed(Guest *g, Guest *parent, uint64_t fuel, Bytes words) {
    if (!parent || !fuel || words.len != 8 || g->dispatch != parent->dispatch) return -1;
    pthread_mutex_lock(&lifetime);
    int rc = -1;
    if (!parent->seed && !parent->ready && !g->seed &&
        !g->dispatch(g->guest, SEED, 0, 0, words.ptr, 64)) {
        int64_t empty = parent->guest;
        parent->guest = g->guest;
        g->guest = empty;
        parent->ready = fuel;
        parent->seed = seal_seed((uint64_t *)words.ptr, fuel);
        // Share the original instance's pages too. Failure to create a
        // seed still permits one transfer of the intact validated guest.
        if (parent->seed) clone_seed(parent);
        rc = 0;
    }
    pthread_mutex_unlock(&lifetime);
    return rc;
}
#endif

int64_t dd_guest_reset(int64_t h, int64_t lane, uint64_t fuel, uint64_t pages) {
#ifdef DD_GUEST
    void *word = (uint64_t)lane < sizeof interrupts / sizeof interrupts[0] ? (void *)&interrupts[lane] : NULL;
    Guest *g = (Guest *)h;
    if (g->ready) {
        uint64_t left = g->ready;
        g->ready = 0;
        if (left <= fuel && !g->dispatch(g->guest, ADOPT, 0, 0, word, 0)) {
            atomic_fetch_add(&adoptions, 1);
            return left;
        }
    }
    if (g->dispatch(g->guest, 2, fuel, pages, word, 0)) return -1;
    if (g->seed && g->seed->fuel <= fuel && !clone_seed(g)) {
        atomic_fetch_add(&clones, 1);
        return g->seed->fuel;
    }
    return 0;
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
    if (op == SEED) return publish_seed(g, (Guest *)a, b, words);
    return g->dispatch(g->guest, op, a, b, words.ptr, words.len * sizeof(uint64_t));
#else
    return -1;
#endif
}

// Read a private native artifact without materializing its Wasm or its
// serialized image in the server's Goose heap. Fault private copies before
// checking the digest so later edits cannot change the validated bytes.
// Fall back to the portable loader if the kernel lacks this advice.
int64_t dd_guest_cached(Bytes path, Bytes id, int64_t limit, int64_t wasm_limit, Bytes bridge) {
#if defined(DD_GUEST) && defined(MADV_POPULATE_WRITE)
    if (path.len >= PATH_MAX || memchr(path.ptr, 0, path.len) || id.len != 32 || bridge.len != 12) return 0;
    char name[PATH_MAX];
    memcpy(name, path.ptr, path.len);
    name[path.len] = 0;
    int fd = open(name, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0) return 0;
    struct stat st;
    int64_t result = 0;
    if (fstat(fd, &st) || st.st_uid != geteuid() || !S_ISREG(st.st_mode) ||
        (st.st_mode & 022) || st.st_size <= 44 + 32 || st.st_size > limit) goto done;
    size_t size = st.st_size, end = size - 32;
    uint8_t *data = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_PRIVATE, fd, 0);
    if (data == MAP_FAILED) goto done;
    uint8_t digest[32];
    if (!madvise(data, size, MADV_POPULATE_WRITE) && !mprotect(data, size, PROT_READ) &&
        !memcmp(id.ptr, data, 32) && SHA256(data, end, digest) && !memcmp(digest, data + end, 32)) {
        // Linux x86-64 uses the same little-endian layout as scriptw_install.
        uint32_t n;
        uint64_t tag;
        memcpy(&n, data + 32, sizeof n);
        memcpy(&tag, data + 36, sizeof tag);
        if (n && n <= wasm_limit && n < end - 44) {
            memcpy(bridge.ptr, &tag, sizeof tag);
            memcpy(bridge.ptr + 8, &n, sizeof n);
            result = dd_guest_open(0, tag, (Bytes){ data + 44 + n, end - 44 - n }, 0, 1);
        }
    }
    munmap(data, size);
done:
    close(fd);
    return result;
#else
    return 0;
#endif
}
