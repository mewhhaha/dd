// Pause and wake workers directly through the host ABI, and check that their
// writes never reach the runtime data that all of them share. The build passes
// the guest library in DD_GUEST, like scripts/build-native.py.
#include "../host/native/guest.c"
#include "../host/native/pause.c"

enum { READ = 3, WRITE = 4, FUEL = 1 << 30, PAGES = 1024 };
static uint8_t build[64], *fresh;
static size_t memory_size;
static uint64_t tag;
static Bytes wasm;

void dd_artifact_id(Bytes out) { memcpy(out.ptr, build, 64); }

static void check(int ok, const char *message) {
    if (ok) return;
    fprintf(stderr, "FAIL %s\n", message);
    exit(1);
}

static Bytes slurp(const char *folder, const char *name) {
    char path[PATH_MAX];
    struct stat st;
    snprintf(path, sizeof path, "%s/%s", folder, name);
    int fd = open(path, O_RDONLY);
    check(fd >= 0 && !fstat(fd, &st), path);
    Bytes b = { malloc(st.st_size), st.st_size };
    check(b.ptr && read(fd, b.ptr, b.len) == (ssize_t)b.len, path);
    close(fd);
    return b;
}

static int64_t start(void) {
    int64_t h = dd_guest_open(0, tag, wasm, 0, 0);
    check(h && !dd_guest_reset(h, 0, FUEL, PAGES), "start a worker");
    return h;
}

static int equals(int64_t h, const uint8_t *want) {
    uint8_t *buf = malloc(memory_size);
    check(buf && !dd_guest_bytes(h, READ, 0, (Bytes){ buf, memory_size }), "read guest memory");
    int same = !memcmp(buf, want, memory_size);
    free(buf);
    return same;
}

static void nap(int64_t h) {
    uint64_t words[3] = { 7, 8, 9 }, back[3] = { 0 };
    dd_guest_pause(h, (U64s){ words, 3 });
    check(!dd_guest_spent(h), "pause a worker");
    check(dd_guest_wake(h, 0, (U64s){ back, 3 }) && !memcmp(words, back, sizeof words), "wake a worker");
    dd_pause_settle();
}

int main(int argc, char **argv) {
    check(argc == 3, "usage: pause FOLDER shared|separate");
    int sharing = !strcmp(argv[2], "shared");
    Bytes original = slurp(argv[1], "runtime-memory"), bytes = slurp(argv[1], "tag");
    wasm = slurp(argv[1], "wasm");
    memcpy(build, original.ptr, 64);
    memcpy(&tag, bytes.ptr, 8);
    check(dd_pause_open((Bytes){ (uint8_t *)argv[1], strlen(argv[1]) }), "open the pause file");

    int64_t a = start(), b = start();
    uint64_t w[L_WORDS];
    check(!((Guest *)a)->dispatch(((Guest *)a)->guest, 27, 0, 0, w, sizeof w), "find the memory");
    memory_size = w[L_MEMORY_SIZE];
    fresh = malloc(memory_size);
    uint8_t *mine = malloc(memory_size);
    check(!dd_guest_bytes(a, READ, 0, (Bytes){ fresh, memory_size }), "read guest memory");
    nap(a);
    nap(b);
    check(!!((Guest *)a)->shared == sharing && !!((Guest *)b)->shared == sharing, "share only an intact file");
    check(equals(a, fresh) && equals(b, fresh), "waking restores the memory");

    // Write to every page of one worker.
    memcpy(mine, fresh, memory_size);
    for (size_t at = 0; at < memory_size; at += PAGE) {
        uint8_t secret[8] = "secret!";
        size_t to = at + at / PAGE % 500 * 8;
        check(!dd_guest_bytes(a, WRITE, to, (Bytes){ secret, 8 }), "write guest memory");
        memcpy(mine + to, secret, 8);
    }
    for (int round = 0; round < 3; ++round) {
        check(equals(a, mine), "a worker keeps its own writes");
        check(equals(b, fresh), "another worker must not see them");
        int64_t c = start();
        nap(c);
        check(equals(c, fresh), "a later worker must not see them");
        dd_guest_close(c);
        if (sharing) {
            check(base_size == original.len - BASE_HEADER && !memcmp(base, original.ptr + BASE_HEADER, base_size),
                  "the shared copy must not change");
        }
        nap(a);
    }

    // Lose the whole state. The worker starts over without any of it.
    uint64_t words[3] = { 1, 1, 1 };
    dd_guest_pause(a, (U64s){ words, 3 });
    Pause *p = ((Guest *)a)->pause;
    check(p && !fallocate(file, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, p->slot * STRIDE, STRIDE), "lose the state");
    check(!dd_guest_wake(a, 0, (U64s){ words, 3 }), "refuse a lost state");
    check(!dd_guest_reset(a, 0, FUEL, PAGES) && equals(a, fresh), "start over");
    nap(a);
    check(equals(a, fresh), "pause again after starting over");

    // The next workers take the same address ranges from the pool.
    dd_guest_close(a);
    dd_guest_close(b);
    for (int i = 0; i < 4; ++i) {
        int64_t next = start();
        check(equals(next, fresh), "a new worker must not see old memory");
        nap(next);
        if (i % 2) dd_guest_close(next);
    }
    check(atomic_load(&counts[2]) == 0, "nothing stays on disk");
    return 0;
}
