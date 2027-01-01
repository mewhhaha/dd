// The private Goose wtime linker emits an ELF shared object. Keep it inside
// the executable so a release has no runtime toolchain or library path.
#include "guest.h"
#include "cpu.h"

// Stable, aligned interrupt words for the native scheduler slots. Only
// the event loop writes these. Compiled code reads them once per slice of fuel.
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
__asm__(".pushsection .rodata\n.balign 16\ndd_guest_begin:\n"
        ".incbin \"" DD_GUEST "\"\ndd_guest_end:\n.popsection");
extern const unsigned char dd_guest_begin[], dd_guest_end[];
static Dispatch runtimes[8];
static void *(*host_error)(const char *);
// Module references are acquired on the event loop and can be dropped
// by any lane. Serialize retain/release independently of guest execution.
static pthread_mutex_t lifetime = PTHREAD_MUTEX_INITIALIZER;

enum { REGISTERS = 30 };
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
        if (dispatch && host_error) {
            dispatch(0, REGISTERS, dd_cpu_v3(), 0, NULL, 0);
            return dispatch;
        }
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

enum { PARK_LOAD = 21, PARK_UNLOAD = 22, PARK_OPEN = 23 };
// Word offsets in the header written by src/guest/park.goose.
enum { P_SIZE = 1, P_IMAGE, P_IMAGE_SIZE, P_RO, P_RX, P_END, P_MEMORY, P_MEMORY_FILE, P_MEMORY_SIZE,
       P_TAG = 11, P_EXTENT,
       P_FRAME = 14, P_FRAME_RELOCS = 16, P_RELOCS = 23 };
enum { P_ID = 512, P_PAGE = 4096 };

// The caller holds the lifetime lock.
static void drop_park(Park *p) {
    if (--p->refs) return;
    for (int i = 0; i < 8; ++i)
        if (p->modules[i]) p->dispatch[i](p->modules[i], PARK_UNLOAD, 0, 0, NULL, 0);
    munmap(p->base, p->size);
    close(p->fd);
    free(p);
}

// Expand the packed frame into an empty shell and add this process's
// addresses. bases holds the code, memory and frame mappings.
static void *fill_frame(void *guest, void *bases, size_t n, void *r, size_t nr) {
    Guest *g = guest;
    Park *p = g->park;
    const uint8_t *file = p->base;
    const uint64_t *head = (uint64_t *)file, *base = bases;
    memcpy(g->bases, bases, sizeof g->bases);
    int hot = atomic_load_explicit(&p->hot_count, memory_order_acquire);
    for (int i = 0; i < hot; ++i)
        madvise((uint8_t *)base[1 + p->hot[i].frame] + (size_t)p->hot[i].first * P_PAGE,
                (size_t)p->hot[i].count * P_PAGE, MADV_POPULATE_WRITE);
    const uint8_t *run = file + head[P_FRAME];
    uint8_t *frame = (uint8_t *)base[2];
    for (;;) {
        uint64_t at, len;
        memcpy(&at, run, 8);
        memcpy(&len, run + 8, 8);
        if (!len) break;
        memcpy(frame + at, run + 16, len);
        run += 16 + len;
    }
    const uint64_t *list = (uint64_t *)(file + head[P_RELOCS]);
    for (uint64_t i = 0; i < head[P_FRAME_RELOCS]; ++i)
        *(uint64_t *)(frame + (list[i] >> 2)) += base[(list[i] & 3) - 1];
    return NULL;
}

// Remember which pages one complete fetch copied, so later instances can
// take them in batches instead of one fault at a time.
static void learn_pages(Guest *g) {
    Park *p = g->park;
    if (!g->bases[1] || atomic_load(&p->hot_count)) return;
    int fd = open("/proc/self/pagemap", O_RDONLY | O_CLOEXEC), count = 0;
    if (fd < 0) return;
    const uint64_t *head = (uint64_t *)p->base;
    uint64_t pages[2] = { head[P_MEMORY_SIZE] / P_PAGE, head[P_EXTENT] / P_PAGE }, map[512];
    for (int frame = 0; frame < 2; ++frame) {
        uint32_t start = 0, length = 0;
        for (uint64_t at = 0; at < pages[frame]; at += 512) {
            size_t n = pages[frame] - at < 512 ? pages[frame] - at : 512;
            off_t offset = (g->bases[1 + frame] / P_PAGE + at) * 8;
            if (pread(fd, map, n * 8, offset) != (ssize_t)(n * 8)) goto done;
            for (size_t i = 0; i <= n; ++i) {
                // Present, and neither a file page nor shared.
                int written = i < n && (map[i] >> 63) && !((map[i] >> 61) & 1);
                if (written && length++ == 0) start = at + i;
                if (written || !length || (i == n && at + n < pages[frame])) continue;
                if (count < 64) {
                    p->hot[count].frame = frame;
                    p->hot[count].first = start;
                    p->hot[count++].count = length;
                }
                length = 0;
            }
        }
    }
done:
    close(fd);
    atomic_store_explicit(&p->hot_count, count, memory_order_release);
}

static int64_t open_shell(Park *p, int64_t core, Dispatch dispatch) {
    if (!p->modules[core]) {
        p->dispatch[core] = dispatch;
        p->modules[core] = dispatch(0, PARK_LOAD, (uintptr_t)p->base, p->fd, unexpected_import,
                                    (uintptr_t)fill_frame);
    }
    return p->modules[core] ? dispatch(p->modules[core], PARK_OPEN, 0, 0, NULL, 0) : 0;
}
#endif

// Pass the runtime's compiled bodies to or from the compiler. They belong to
// the library and not to a module, so there is no guest handle.
int64_t dd_guest_bodies(int64_t op, Bytes data) {
#ifdef DD_GUEST
    pthread_mutex_lock(&lifetime);
    if (!runtimes[0]) runtimes[0] = load_guest();
    Dispatch dispatch = runtimes[0];
    pthread_mutex_unlock(&lifetime);
    return dispatch ? dispatch(0, op, 0, 0, data.ptr, data.len) : -1;
#else
    return -1;
#endif
}

int64_t dd_guest_open(int64_t peer, uint64_t tag, Bytes wasm, int64_t core, int64_t image) {
#ifdef DD_GUEST
    if ((uint64_t)core >= 8) return 0;
    Guest *parent = (Guest *)peer;
    Guest *h = calloc(1, sizeof *h);
    if (!h) return 0;
    pthread_mutex_lock(&lifetime);
    if (!runtimes[core]) runtimes[core] = load_guest();
    h->dispatch = runtimes[core];
    if (h->dispatch && parent && parent->park) {
        h->guest = open_shell(parent->park, core, h->dispatch);
        if (h->guest) {
            h->park = parent->park;
            h->park->refs++;
        }
        pthread_mutex_unlock(&lifetime);
        if (h->guest) return (int64_t)h;
        free(h);
        return 0;
    }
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
    // Without its pages there is nothing to learn from.
    int paused = h->pause != NULL;
    dd_pause_forget(h);
    dd_pause_unshare(h);
    pthread_mutex_lock(&lifetime);
    if (h->park && h->guest && !paused) learn_pages(h);
    if (h->guest) h->dispatch(h->guest, 1, 0, 0, NULL, 0);
    if (h->park) drop_park(h->park);
    pthread_mutex_unlock(&lifetime);
    free(h);
#endif
}

#ifdef DD_GUEST
static void *preload(void *unused) {
    pthread_mutex_lock(&lifetime);
    if (!runtimes[0]) runtimes[0] = load_guest();
    pthread_mutex_unlock(&lifetime);
    return NULL;
}
#endif

void dd_guest_preload(void) {
#ifdef DD_GUEST
    pthread_t thread;
    if (!pthread_create(&thread, NULL, preload, NULL)) pthread_detach(thread);
#endif
}

#ifdef DD_GUEST
_Atomic uint32_t *dd_interrupt_word(int64_t lane) {
    return (uint64_t)lane < sizeof interrupts / sizeof interrupts[0] ? &interrupts[lane] : NULL;
}
#endif

static _Atomic int64_t resumes;

int64_t dd_guest_resumes(void) { return atomic_load(&resumes); }

int64_t dd_guest_reset(int64_t h, int64_t lane, uint64_t fuel, uint64_t pages) {
#ifdef DD_GUEST
    void *word = (void *)dd_interrupt_word(lane);
    Guest *g = (Guest *)h;
    if (g->park) {
        int64_t left = g->dispatch(g->guest, 2, fuel, pages, word, (uintptr_t)g);
        if (left > 0) atomic_fetch_add(&resumes, 1);
        return left;
    }
    dd_pause_unshare(g);
    return g->dispatch(g->guest, 2, fuel, pages, word, 0) ? -1 : 0;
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

#ifdef DD_GUEST
// Compiled code reads and writes its memory without comparing the address with
// the size. An address outside faults: a reservation covers every address that
// 32 bits plus an offset can reach, and only the memory itself is accessible.
enum { FAULT_STACK = 65536 };
#define RESERVATION 8590000128ull // c_api/layout.goose
static __thread Guest *running;
static __thread char guarded;
static struct sigaction before;

// Leave the worker like its own trap exits do, see store_restore in wtime: the
// stack goes back to RBX, where the entry saved six registers.
static void on_fault(int sig, siginfo_t *info, void *context) {
    greg_t *r = ((ucontext_t *)context)->uc_mcontext.gregs;
    uint64_t pc = r[REG_RIP], at = (uint64_t)info->si_addr;
    Guest *g = running;
    if (!g || pc < g->code[0] || pc >= g->code[1] || at - (uint64_t)r[REG_R12] >= RESERVATION) {
        // Not ours. The instruction runs again and faults for good.
        sigaction(sig, &before, NULL);
        return;
    }
    greg_t *saved = (greg_t *)r[REG_RBX];
    r[REG_R15] = saved[0];
    r[REG_R14] = saved[1];
    r[REG_R13] = saved[2];
    r[REG_R12] = saved[3];
    r[REG_RBP] = saved[4];
    r[REG_RBX] = saved[5];
    r[REG_RIP] = saved[6];
    r[REG_RSP] = (greg_t)(saved + 7);
    r[REG_RAX] = r[REG_R11] = 2; // out of bounds memory access
}

static void install_faults(void) {
    struct sigaction action = { 0 };
    action.sa_sigaction = on_fault;
    action.sa_flags = SA_SIGINFO | SA_ONSTACK;
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGSEGV, &action, &before)) abort();
}

// Each thread that runs workers takes the signal on a stack of its own, since
// the worker's stack may be full. It lasts as long as the thread.
static void guard_thread(void) {
    static pthread_once_t once = PTHREAD_ONCE_INIT;
    pthread_once(&once, install_faults);
    stack_t stack = { .ss_size = FAULT_STACK };
    stack.ss_sp = mmap(NULL, FAULT_STACK, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (stack.ss_sp == MAP_FAILED || sigaltstack(&stack, NULL)) {
        perror("dd: could not set up a stack for memory faults");
        abort();
    }
    guarded = 1;
}
#endif

int64_t dd_guest_step(int64_t h, int64_t op, uint64_t a, uint64_t b, Bytes words) {
#ifdef DD_GUEST
    Guest *g = (Guest *)h;
    if (!guarded) guard_thread();
    if (!g->code[1]) g->dispatch(g->guest, 29, 0, 0, g->code, sizeof g->code);
    running = g;
    int64_t status = g->dispatch(g->guest, op, a, b, words.ptr, words.len * sizeof(uint64_t));
    running = NULL;
    return status;
#else
    return -1;
#endif
}

// Return a spent instance's pages. Resuming it starts from the file again.
void dd_guest_clear(int64_t h) {
#ifdef DD_GUEST
    Guest *g = (Guest *)h;
    if (!g || !g->park) return;
    pthread_mutex_lock(&lifetime);
    learn_pages(g);
    pthread_mutex_unlock(&lifetime);
    g->dispatch(g->guest, 24, 0, 0, NULL, 0);
    g->bases[1] = 0;
#endif
}

uint8_t dd_guest_parked(int64_t h) {
#ifdef DD_GUEST
    return h && ((Guest *)h)->park;
#else
    return 0;
#endif
}

// Each parked worker keeps one descriptor open. Leave room for sockets.
int64_t dd_park_capacity(void) {
#ifdef DD_GUEST
    struct rlimit limit;
    if (getrlimit(RLIMIT_NOFILE, &limit)) return 64;
    if (limit.rlim_cur < limit.rlim_max && limit.rlim_cur < 65536) {
        limit.rlim_cur = limit.rlim_max < 65536 ? limit.rlim_max : 65536;
        if (setrlimit(RLIMIT_NOFILE, &limit) && getrlimit(RLIMIT_NOFILE, &limit)) return 64;
    }
    return limit.rlim_cur / 4 > 4096 ? 4096 : limit.rlim_cur / 4;
#else
    return 0;
#endif
}

#ifdef DD_GUEST
static const char stamp_name[] = "user.dd.verified";

// Checking a digest costs more than resuming a worker. Record on the inode
// that this exact file passed. An edit changes its times or size and a copy
// changes its inode, so either forces another full check.
static int verified(int fd, const struct stat *st, int save) {
    uint64_t now[4] = { st->st_ino, st->st_size, st->st_mtim.tv_sec, st->st_mtim.tv_nsec }, old[4];
    if (save) return !fsync(fd) && !fsetxattr(fd, stamp_name, now, sizeof now, 0);
    return fgetxattr(fd, stamp_name, old, sizeof old) == sizeof old && !memcmp(old, now, sizeof now);
}

// Takes ownership of the descriptor.
static int64_t open_park(int fd, const struct stat *st, Bytes id, Bytes bridge) {
    size_t size = st->st_size;
    uint8_t *data = mmap(NULL, size, PROT_READ, MAP_PRIVATE, fd, 0);
    if (data == MAP_FAILED) goto fail;
    uint64_t *head = (uint64_t *)data;
    uint8_t digest[32];
    if (head[P_SIZE] != size - 32 || memcmp(data + P_ID, id.ptr, 32) || head[P_IMAGE] != P_PAGE ||
        head[P_IMAGE_SIZE] > size || head[P_RX] > head[P_END] || head[P_END] > head[P_IMAGE_SIZE] ||
        (head[P_RX] | head[P_MEMORY] | head[P_MEMORY_FILE]) & (P_PAGE - 1) ||
        head[P_MEMORY] > size || head[P_MEMORY_FILE] > size - head[P_MEMORY]) goto unmap;
    if (!verified(fd, st, 0)) {
        if (!SHA256(data, size - 32, digest) || memcmp(digest, data + size - 32, 32)) goto unmap;
        verified(fd, st, 1);
    }
    if (mprotect(data + P_PAGE + head[P_RX], (head[P_END] - head[P_RX] + P_PAGE - 1) & ~(size_t)(P_PAGE - 1),
                 PROT_READ | PROT_EXEC)) goto unmap;
    Park *p = calloc(1, sizeof *p);
    Guest *h = calloc(1, sizeof *h);
    if (!p || !h) {
        free(p);
        free(h);
        goto unmap;
    }
    *p = (Park){ .fd = fd, .refs = 1, .base = data, .size = size };
    h->park = p;
    memcpy(bridge.ptr, &head[P_TAG], 8);
    memset(bridge.ptr + 8, 0, 4);
    return (int64_t)h;
unmap:
    munmap(data, size);
fail:
    close(fd);
    return 0;
}
#endif

// Keep a parked worker in memory when there is no artifact directory.
int64_t dd_park_memory(Bytes file, Bytes id, Bytes bridge) {
#ifdef DD_GUEST
    if (file.len < P_PAGE + 32 || id.len != 32 || bridge.len != 12) return 0;
    int fd = memfd_create("dd-parked", MFD_CLOEXEC);
    if (fd < 0) return 0;
    for (size_t pos = 0; pos < file.len;) {
        ssize_t n = write(fd, file.ptr + pos, file.len - pos);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) { close(fd); return 0; }
        pos += n;
    }
    struct stat st;
    if (fstat(fd, &st)) { close(fd); return 0; }
    return open_park(fd, &st, id, bridge);
#else
    return 0;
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
    uint64_t magic;
    if (size > P_PAGE + 32 && pread(fd, &magic, 8, 0) == 8 && magic == 0x31304b5241504444)
        return open_park(fd, &st, id, bridge);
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
