// Run a small module through the host ABI, and check that whatever it does
// wrong ends as a trap of that worker. The build passes the guest library in
// DD_GUEST, like scripts/build-native.py. tests/guest.py writes the module.
#include "../host/native/guest.c"
#include "../host/native/pause.c"
#include <sys/wait.h>
#include <time.h>

enum { INIT = 8, ALLOC, FETCH, RESULT, STATE, TRAP = -1, FUEL = -2, PAGES = 4 };
static int64_t h;
static uint64_t words[8];

void dd_artifact_id(Bytes out) { memset(out.ptr, 0, out.len); }

static void check(int ok, const char *message) {
    if (ok) return;
    fprintf(stderr, "FAIL %s\n", message);
    exit(1);
}

static void fresh(void) { check(!dd_guest_reset(h, 0, 1 << 20, PAGES), "start the worker"); }

static int64_t call(int64_t op, uint64_t a, uint64_t b, uint64_t fuel) {
    memset(words, 0, sizeof words);
    words[0] = fuel;
    return dd_guest_step(h, op, a, b, (Bytes){ (uint8_t *)words, 8 });
}

static void *expire(void *unused) {
    usleep(50000);
    dd_guest_interrupt(0, 1);
    return NULL;
}

static double seconds(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec + t.tv_nsec / 1e9;
}

static void *run(void *path) {
    static uint8_t wasm[4096];
    int fd = open(path, O_RDONLY);
    ssize_t n = read(fd, wasm, sizeof wasm);
    check(n > 0, "read the module");
    h = dd_guest_open(0, 0, (Bytes){ wasm, n }, 0, 0);
    check(h != 0, "compile the module");

    // Loads, stores and a load with a large constant offset.
    static const struct { int op; uint32_t at; int ok; } cases[] = {
        { ALLOC, 0, 1 }, { ALLOC, 65532, 1 }, { ALLOC, 65533, 0 }, { ALLOC, 65536, 0 }, { ALLOC, 1 << 20, 0 },
        { ALLOC, 0x7fffffff, 0 }, { ALLOC, 0x80000000, 0 }, { ALLOC, 0xffffffff, 0 },
        { STATE, 65532, 1 }, { STATE, 65533, 0 }, { STATE, 0xffffffff, 0 },
        { RESULT, 0, 0 }, { RESULT, 0x7fffffff, 0 }, { RESULT, 0x80000000, 0 }, { RESULT, 0xffffffff, 0 },
    };
    for (size_t i = 0; i < sizeof cases / sizeof *cases; ++i) {
        fresh();
        int64_t status = call(cases[i].op, cases[i].at, 0, 1 << 20);
        if (status != (cases[i].ok ? 0 : TRAP)) fprintf(stderr, "operation %d at %u: %ld\n", cases[i].op, cases[i].at, (long)status);
        check(status == (cases[i].ok ? 0 : TRAP), "an access outside of the memory must trap, and only that");
    }

    // The memory can grow into the reserved range, up to the limit.
    fresh();
    check(!call(FETCH, 2, 65536, 1 << 20) && words[1] == 0, "read a new page");
    check(call(FETCH, 2, 0x30000, 1 << 20) == TRAP, "read beyond the new pages");
    fresh();
    check(!call(FETCH, 2, 65536, 1 << 20), "the worker starts again after a trap");

    // Endless recursion runs into the stack limit.
    fresh();
    check(call(FETCH, 1, 0, 1ull << 40) == TRAP, "recursion must trap");

    // An endless loop spends all its fuel, whether or not it fills a slice.
    static const uint64_t budgets[] = { 1, 50, 99999, 100000, 100001, 12345678 };
    for (size_t i = 0; i < sizeof budgets / sizeof *budgets; ++i) {
        fresh();
        check(call(FETCH, 0, 0, budgets[i]) == FUEL, "a loop must run out of fuel");
    }
    // A finite one gives back what is left. The cost does not depend on slices.
    uint64_t cost = 0;
    static const uint64_t budgets2[] = { 1 << 24, 5000000, 1ull << 40 };
    for (size_t i = 0; i < sizeof budgets2 / sizeof *budgets2; ++i) {
        fresh();
        check(!call(FETCH, 3, 300000, budgets2[i]) && words[1] == 300000, "count to 300,000");
        uint64_t spent = budgets2[i] - words[0];
        check(spent > 300000 && spent < 5000000 && (!cost || spent == cost), "count the fuel");
        cost = spent;
    }

    // A deadline stops a loop soon, however much fuel it has.
    pthread_t thread;
    fresh();
    check(!pthread_create(&thread, NULL, expire, NULL), "start a thread");
    double from = seconds();
    check(call(FETCH, 0, 0, 1ull << 50) == TRAP, "a deadline must stop the loop");
    double took = seconds() - from;
    pthread_join(thread, NULL);
    check(took >= 0.04 && took < 1, "a deadline must stop the loop in time");
    dd_guest_interrupt(0, 0);
    fresh();
    check(!call(ALLOC, 0, 0, 1 << 20), "the worker runs again after a deadline");
    dd_guest_close(h);
    return NULL;
}

int main(int argc, char **argv) {
    check(argc == 2, "usage: guest MODULE");
    // Every thread that runs workers needs its own stack for the signal.
    for (int i = 0; i < 2; ++i) {
        pthread_t thread;
        check(!pthread_create(&thread, NULL, run, argv[1]) && !pthread_join(thread, NULL), "run a thread");
    }
    // A fault of the host itself still ends the process.
    pid_t child = fork();
    if (!child) {
        struct rlimit none = { 0, 0 };
        setrlimit(RLIMIT_CORE, &none);
        *(volatile int *)16 = 1;
        _exit(0);
    }
    int status;
    waitpid(child, &status, 0);
    check(WIFSIGNALED(status) && WTERMSIG(status) == SIGSEGV, "a fault outside of a worker must not be hidden");
    return 0;
}
