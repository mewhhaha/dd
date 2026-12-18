// Linux-only test fixture for verify-durable-state.py. Delay one state shard
// sync in the disposable server process, then perform the real syscall.
// The rename tells the client exactly when the commit is waiting.
#define _GNU_SOURCE
#include <stdio.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

static void hold(int fd) {
    if (access("hold-sync", F_OK) == 0) {
        char name[64], path[4096];
        snprintf(name, sizeof(name), "/proc/self/fd/%d", fd);
        ssize_t n = readlink(name, path, sizeof(path) - 1);
        if (n > 0) {
            path[n] = '\0';
            if (strstr(path, "/state/shard-") && rename("hold-sync", "sync-waiting") == 0) {
                for (int i = 0; i < 15000 && access("sync-waiting", F_OK) == 0; ++i)
                    usleep(1000);
            }
        }
    }
}

int fdatasync(int fd) {
    hold(fd);
    return syscall(SYS_fdatasync, fd);
}

int fsync(int fd) {
    hold(fd);
    return syscall(SYS_fsync, fd);
}
