// Keep idle worker instances on disk instead of in memory.
//
// Pausing writes the pages that an instance changed to disk and returns them
// to the kernel. The instance keeps its address range, so waking it restores
// the same bytes at the same addresses. Only an instance between requests is
// paused. It has no open connection, timer or host call.
//
// Unlike a parked worker, a running one can hold request data and secrets.
// The file has no name and disappears with the process. Its contents are
// encrypted with a random key that exists only in this process, so nothing can
// read them later, not even from the raw disk. Each state is read once.
#include "guest.h"
#include <openssl/evp.h>
#include <openssl/rand.h>

#ifdef DD_GUEST
enum { PAGE = 4096, CHUNK = 256 << 10, SLOTS = 1100 };
#define STRIDE ((off_t)64 << 20)
#define DISK_LIMIT ((int64_t)1 << 30)
enum { L_MEMORY, L_MEMORY_SIZE, L_FRAME, L_FRAME_SIZE, L_CODE, L_CODE_SIZE, L_RX, L_END, L_WORDS };

typedef struct { uint8_t *at; size_t size; } Run;
struct Pause {
    int slot, count, room, charged;
    int64_t bytes;
    uint64_t words[3], nonce;
    uint8_t tag[16];
    Run *runs;
};

static int file = -1;
static uint8_t key[32];
static char folder[PATH_MAX];
static _Atomic int64_t counts[3];
static _Atomic uint64_t nonces;
static pthread_mutex_t slots_lock = PTHREAD_MUTEX_INITIALIZER;
static uint8_t used[SLOTS];
static _Thread_local uint8_t *chunk;
static _Thread_local Pause *finished; // restored, still to be deleted

static int nameless(void) {
    int fd = open(folder, O_TMPFILE | O_RDWR | O_CLOEXEC, 0600);
    if (fd >= 0) return fd;
    char name[PATH_MAX + 16];
    snprintf(name, sizeof name, "%s/.pause-XXXXXX", folder);
    fd = mkostemp(name, O_CLOEXEC);
    if (fd >= 0 && unlink(name)) {
        close(fd);
        fd = -1;
    }
    return fd;
}

uint8_t dd_pause_open(Bytes dir) {
    struct rlimit limit;
    // Writing past a file size limit would kill the server.
    if (file >= 0 || dir.len >= sizeof folder || memchr(dir.ptr, 0, dir.len) ||
        getrlimit(RLIMIT_FSIZE, &limit) || limit.rlim_cur != RLIM_INFINITY || RAND_bytes(key, sizeof key) != 1) return 0;
    memcpy(folder, dir.ptr, dir.len);
    file = nameless();
    return file >= 0;
}

static int take_slot(void) {
    int slot = -1;
    pthread_mutex_lock(&slots_lock);
    for (int i = 0; slot < 0 && i < SLOTS; ++i)
        if (!used[i]) used[slot = i] = 1;
    pthread_mutex_unlock(&slots_lock);
    return slot;
}

static void drop_state(Pause *p) {
    if (!p) return;
    if (p->slot >= 0) {
        fallocate(file, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, p->slot * STRIDE, STRIDE);
        pthread_mutex_lock(&slots_lock);
        used[p->slot] = 0;
        pthread_mutex_unlock(&slots_lock);
    }
    if (p->charged) atomic_fetch_sub(&counts[2], p->bytes);
    free(p->runs);
    free(p);
}

// Add the pages of a range that the process owns: present or swapped out, and
// neither a file page nor shared. The rest comes back on its own, and so does
// a page of zeros where no file lies below.
static int find_pages(int map, Pause *p, uint64_t from, uint64_t to, int skip_zeros) {
    uint64_t entries[512];
    for (uint64_t at = from; at < to; at += 512 * PAGE) {
        size_t n = (to - at) / PAGE < 512 ? (to - at) / PAGE : 512;
        if (pread(map, entries, n * 8, at / PAGE * 8) != (ssize_t)(n * 8)) return 0;
        for (size_t i = 0; i < n; ++i) {
            if (!(entries[i] >> 62) || (entries[i] >> 61) & 1) continue;
            uint8_t *page = (uint8_t *)at + i * PAGE;
            if (skip_zeros && !page[0] && !memcmp(page, page + 1, PAGE - 1)) continue;
            p->bytes += PAGE;
            if (p->count && p->runs[p->count - 1].at + p->runs[p->count - 1].size == page) {
                p->runs[p->count - 1].size += PAGE;
                continue;
            }
            if (p->count == p->room) {
                int room = p->room ? 2 * p->room : 32;
                Run *runs = realloc(p->runs, room * sizeof *runs);
                if (!runs) return 0;
                p->runs = runs;
                p->room = room;
            }
            p->runs[p->count++] = (Run){ page, PAGE };
        }
    }
    return 1;
}

static int transfer(int out, uint8_t *data, size_t size, off_t at) {
    while (size) {
        ssize_t n = out ? pwrite(file, data, size, at) : pread(file, data, size, at);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return 0;
        data += n;
        size -= n;
        at += n;
    }
    return 1;
}

// Encrypt the pages into the file, or decrypt them back into place.
static int copy_state(Pause *p, int out) {
    EVP_CIPHER_CTX *ctx = EVP_CIPHER_CTX_new();
    uint8_t iv[12] = { 0 };
    int ok = 0, n;
    if (!chunk) chunk = malloc(CHUNK);
    memcpy(iv, &p->nonce, 8);
    if (!ctx || !chunk || EVP_CipherInit_ex(ctx, EVP_aes_256_gcm(), NULL, key, iv, out) != 1) goto done;
    off_t at = p->slot * STRIDE;
    int64_t left = p->bytes;
    size_t fill = 0, ready = 0;
    for (int i = 0; i < p->count; ++i) {
        for (size_t pos = 0; pos < p->runs[i].size;) {
            if (!out && fill == ready) {
                ready = left < CHUNK ? left : CHUNK;
                if (!transfer(0, chunk, ready, at)) goto done;
                at += ready;
                left -= ready;
                fill = 0;
            }
            size_t size = p->runs[i].size - pos, space = (out ? CHUNK : ready) - fill;
            if (size > space) size = space;
            uint8_t *page = p->runs[i].at + pos;
            if (EVP_CipherUpdate(ctx, out ? chunk + fill : page, &n, out ? page : chunk + fill, size) != 1) goto done;
            pos += size;
            fill += size;
            if (out && fill == CHUNK) {
                if (!transfer(1, chunk, fill, at)) goto done;
                at += fill;
                fill = 0;
            }
        }
    }
    if (out && fill && !transfer(1, chunk, fill, at)) goto done;
    uint8_t rest[16];
    if (!out && EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_TAG, 16, p->tag) != 1) goto done;
    if (EVP_CipherFinal_ex(ctx, rest, &n) != 1) goto done;
    if (out && EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_GET_TAG, 16, p->tag) != 1) goto done;
    ok = 1;
done:
    EVP_CIPHER_CTX_free(ctx);
    return ok;
}

// Machine code of a worker that was not loaded from a parked file sits in
// private memory. Move it to a nameless file, so it can leave memory as well.
// It holds no worker data. Each segment is replaced in one step, because
// another lane may be running it.
static int unload_code(int map, const uint64_t *w) {
    uint64_t entry, code = w[L_CODE], rx = w[L_RX], end = (w[L_END] + PAGE - 1) & ~(uint64_t)(PAGE - 1);
    if (code % PAGE || rx % PAGE || end > ((w[L_CODE_SIZE] + PAGE - 1) & ~(uint64_t)(PAGE - 1)) ||
        pread(map, &entry, 8, (code + rx) / PAGE * 8) != 8) return 0;
    if (!(entry >> 62) || (entry >> 61) & 1) return 1;
    int fd = nameless(), ok = 0;
    if (fd < 0) return 0;
    size_t size = w[L_CODE_SIZE], pos = 0;
    while (pos < size) {
        ssize_t n = write(fd, (uint8_t *)code + pos, size - pos);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) goto done;
        pos += n;
    }
    ok = (!rx || mmap((void *)code, rx, PROT_READ, MAP_PRIVATE | MAP_FIXED, fd, 0) != MAP_FAILED) &&
         mmap((void *)(code + rx), end - rx, PROT_READ | PROT_EXEC, MAP_PRIVATE | MAP_FIXED, fd, rx) != MAP_FAILED &&
         (end >= size || mmap((void *)(code + end), size - end, PROT_READ, MAP_PRIVATE | MAP_FIXED, fd, end) != MAP_FAILED);
done:
    close(fd);
    return ok;
}

// The caller owns the instance, and it is between requests.
void dd_guest_pause(int64_t h, U64s words) {
    Guest *g = (Guest *)h;
    uint64_t w[L_WORDS];
    int map = -1;
    Pause *p = NULL;
    if (!words.ptr[0] || g->dispatch(g->guest, 27, 0, 0, w, sizeof w)) goto spent;
    map = open("/proc/self/pagemap", O_RDONLY | O_CLOEXEC);
    p = calloc(1, sizeof *p);
    if (map < 0 || !p) goto spent;
    p->slot = -1;
    // The library reads the start of the frame when it closes an instance.
    uint64_t memory = w[L_MEMORY], memory_end = memory + w[L_MEMORY_SIZE];
    uint64_t frame = (w[L_FRAME] + PAGE) & ~(uint64_t)(PAGE - 1);
    uint64_t frame_end = (w[L_FRAME] + w[L_FRAME_SIZE]) & ~(uint64_t)(PAGE - 1);
    if (memory % PAGE || memory_end % PAGE || frame > frame_end || !unload_code(map, w) ||
        !find_pages(map, p, memory, memory_end, !g->park) || !find_pages(map, p, frame, frame_end, !g->park)) goto spent;
    int64_t total = atomic_fetch_add(&counts[2], p->bytes) + p->bytes;
    p->charged = 1;
    if (p->bytes > STRIDE || total > DISK_LIMIT || (p->slot = take_slot()) < 0) goto spent;
    p->nonce = atomic_fetch_add(&nonces, 1);
    memcpy(p->words, words.ptr, sizeof p->words);
    if (!copy_state(p, 1) || madvise((void *)memory, memory_end - memory, MADV_DONTNEED) ||
        madvise((void *)frame, frame_end - frame, MADV_DONTNEED)) goto spent;
    close(map);
    g->pause = p;
    atomic_fetch_add(&counts[0], 1);
    return;
spent:
    if (map >= 0) close(map);
    drop_state(p);
    dd_guest_clear(h);
    atomic_store(&g->spent, 1);
}

// Delete the state that this thread restored last. It runs after the response.
void dd_pause_settle(void) {
    drop_state(finished);
    finished = NULL;
}

// Restore a paused instance for this lane. False means that the instance
// starts over, like a new one.
uint8_t dd_guest_wake(int64_t h, int64_t lane, U64s words) {
    Guest *g = (Guest *)h;
    Pause *p = g->pause;
    atomic_store(&g->spent, 0);
    if (!p) return 0;
    g->pause = NULL;
    dd_pause_settle();
    finished = p;
    // Take each run in one call instead of one fault per page.
    for (int i = 0; i < p->count; ++i) madvise(p->runs[i].at, p->runs[i].size, MADV_POPULATE_WRITE);
    int ok = copy_state(p, 0);
    memcpy(words.ptr, p->words, sizeof p->words);
    if (!ok) {
        fputs("dd: could not restore a paused worker, starting it again\n", stderr);
        dd_guest_clear(h);
        return 0;
    }
    g->dispatch(g->guest, 28, (uintptr_t)dd_interrupt_word(lane), 0, NULL, 0);
    atomic_fetch_add(&counts[1], 1);
    return 1;
}

void dd_pause_forget(Guest *g) {
    drop_state(g->pause);
    g->pause = NULL;
}

// Record how long a request took on a new instance or on a used one.
void dd_guest_timed(int64_t h, int64_t ns, int64_t fresh) {
    Guest *g = (Guest *)h;
    if (fresh) atomic_store(&g->fresh_ns, ns);
    else if (g->park) atomic_store(&g->park->used_ns, ns);
}

// Pausing costs about 0.1 ms. A worker that starts from its parked file must
// save more than that, by building state in its first request that later ones
// use. Any other worker has to repeat its whole startup.
uint8_t dd_guest_pausable(int64_t h) {
    Guest *g = (Guest *)h;
    if (file < 0) return 0;
    if (!g->park) return 1;
    int64_t fresh = atomic_load(&g->fresh_ns), later = atomic_load(&g->park->used_ns);
    return fresh > 500000 && fresh > 2 * later;
}

uint8_t dd_guest_spent(int64_t h) { return atomic_load(&((Guest *)h)->spent); }
int64_t dd_pause_count(int64_t which) { return atomic_load(&counts[which]); }
#else
uint8_t dd_pause_open(Bytes dir) { return 0; }
void dd_guest_pause(int64_t h, U64s words) {}
uint8_t dd_guest_wake(int64_t h, int64_t lane, U64s words) { return 0; }
void dd_guest_timed(int64_t h, int64_t ns, int64_t fresh) {}
void dd_pause_settle(void) {}
uint8_t dd_guest_pausable(int64_t h) { return 0; }
uint8_t dd_guest_spent(int64_t h) { return 0; }
int64_t dd_pause_count(int64_t which) { return 0; }
#endif
