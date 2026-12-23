// Resume parked workers directly through the host ABI. The build passes the
// guest library in DD_GUEST, like scripts/build-native.py.
#include "../host/native/guest.c"
#include "../host/native/pause.c"
#include <stdio.h>

// Only pausing asks for the build, and this test does not pause.
void dd_artifact_id(Bytes out) {}

enum { READ = 3, INIT_FUEL = 1 << 30, PAGES = 1024 };

static void check(int ok, const char *message) {
    if (ok) return;
    fprintf(stderr, "FAIL %s\n", message);
    exit(1);
}

static int64_t load(const char *path, uint64_t *tag, uint64_t *used, uint64_t *size) {
    FILE *f = fopen(path, "rb");
    uint8_t id[32], bridge[12];
    uint64_t head[P_PAGE / 8];
    check(f && fread(head, 1, P_PAGE, f) == P_PAGE, "read the parked worker");
    fclose(f);
    memcpy(id, (uint8_t *)head + P_ID, 32);
    *used = head[P_MEMORY_FILE];
    *size = head[P_MEMORY_FILE + 1];
    int64_t h = dd_guest_cached((Bytes){ (uint8_t *)path, strlen(path) }, (Bytes){ id, 32 },
                                1 << 28, 1 << 28, (Bytes){ bridge, 12 });
    check(h != 0, "load the parked worker");
    memcpy(tag, bridge, 8);
    return h;
}

static uint64_t data_size(void) {
    char line[256];
    uint64_t kib = 0;
    FILE *f = fopen("/proc/self/status", "r");
    while (f && fgets(line, sizeof line, f)) sscanf(line, "VmData: %lu", &kib);
    if (f) fclose(f);
    return kib * 1024;
}

static int clean(int64_t h, uint64_t from, uint64_t to) {
    static uint8_t buf[65536];
    for (uint64_t at = from; at < to; at += sizeof buf) {
        size_t n = to - at < sizeof buf ? to - at : sizeof buf;
        check(!dd_guest_bytes(h, READ, at, (Bytes){ buf, n }), "read guest memory");
        for (size_t i = 0; i < n; ++i) if (buf[i]) return 0;
    }
    return 1;
}

int main(int argc, char **argv) {
    check(argc == 3, "usage: parked LARGE SMALL");
    uint64_t tag[2], used[2], size[2];
    int64_t large = load(argv[1], &tag[0], &used[0], &size[0]);
    int64_t small = load(argv[2], &tag[1], &used[1], &size[1]);
    check(used[0] > used[1], "the first worker needs more initial data");

    int64_t warm = dd_guest_open(large, tag[0], (Bytes){ 0 }, 0, 0);
    check(warm && dd_guest_reset(warm, 0, INIT_FUEL, PAGES) > 0, "resume a worker");

    // Let the file mapping through, then refuse the writable zero pages.
    int64_t failing = dd_guest_open(large, tag[0], (Bytes){ 0 }, 0, 0);
    struct rlimit old, limit;
    check(failing && !getrlimit(RLIMIT_DATA, &old), "open a second instance");
    limit = old;
    limit.rlim_cur = data_size() + used[0] + 4096;
    check(size[0] - used[0] > 65536, "the worker needs zero pages");
    check(!setrlimit(RLIMIT_DATA, &limit), "limit writable memory");
    int64_t left = dd_guest_reset(failing, 0, INIT_FUEL, PAGES);
    check(!setrlimit(RLIMIT_DATA, &old), "restore the limit");
    check(left < 0, "the resume must fail");
    dd_guest_close(failing);

    // The next worker takes the same address range from the pool.
    int64_t next = dd_guest_open(small, tag[1], (Bytes){ 0 }, 0, 0);
    check(next && dd_guest_reset(next, 0, INIT_FUEL, PAGES) > 0, "resume after a failure");
    check(clean(next, used[1], size[1]), "a worker must not see another worker's memory");
    dd_guest_close(next);
    dd_guest_close(warm);
    dd_guest_close(small);
    dd_guest_close(large);
    puts("PASS parked workers stay isolated after a failed resume");
    return 0;
}
