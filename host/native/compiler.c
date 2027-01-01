// A clean exec keeps compiler allocations and wtime's compilation engine
// out of the threaded server. Only the two anonymous files carry worker data.
#define _GNU_SOURCE
#include "bytes.h"
#include "cpu.h"
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <spawn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#ifdef __APPLE__
#include <mach-o/dyld.h>
#include <crt_externs.h>
#else
#include <pthread.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/resource.h>
extern char **environ;
#endif

void dd_artifact_id(Bytes out) {
    if (out.len != 64) return;
    memcpy(out.ptr, DD_ARTIFACT_ID, 64);
    // Files of a processor with AVX2 are of no use to one without it.
    if (!dd_cpu_v3()) out.ptr[63] = '-';
}

// Serialized images contain executable code. Require an operator-owned
// private directory under the trusted data root, even for an existing cache.
uint8_t dd_artifact_private(Bytes path, int64_t directory) {
    if (path.len >= PATH_MAX || memchr(path.ptr, 0, path.len)) return 0;
    char name[PATH_MAX];
    memcpy(name, path.ptr, path.len);
    name[path.len] = 0;
    if (directory && mkdir(name, 0700) && errno != EEXIST) return 0;
    struct stat st;
    if (lstat(name, &st) || st.st_uid != geteuid()) return 0;
    if (directory) return S_ISDIR(st.st_mode) && !(st.st_mode & 077);
    return S_ISREG(st.st_mode) && !(st.st_mode & 022);
}

static int scratch(void) {
#ifndef __APPLE__
    int mem = memfd_create("dd-compiler", MFD_CLOEXEC);
    if (mem >= 3) return mem;
    if (mem >= 0) {
        int high = fcntl(mem, F_DUPFD_CLOEXEC, 3);
        close(mem);
        return high;
    }
#endif
    // Also allow interpreter-only hosts without memfd_create.
    FILE *f = tmpfile();
    if (!f) return -1;
    int fd = fcntl(fileno(f), F_DUPFD_CLOEXEC, 3);
    fclose(f);
    return fd;
}

// The child reuses the runtime's compiled bodies from this file if it can.
int64_t dd_compile_worker(Bytes request, Bytes bodies) {
    char file[PATH_MAX];
    if (bodies.len >= sizeof file) return -1;
    memcpy(file, bodies.ptr, bodies.len);
    file[bodies.len] = 0;
#ifdef __APPLE__
    char path[PATH_MAX];
    uint32_t size = sizeof path;
    if (_NSGetExecutablePath(path, &size)) return -1;
    char **env = *_NSGetEnviron();
#else
    char path[] = "/proc/self/exe";
    char **env = environ;
#endif
    char *args[] = {path, "--compile-scriptw", bodies.len ? file : NULL, NULL};
    int input = scratch(), output = scratch();
    int result = -1;
    if (input < 0 || output < 0) goto done;
    for (size_t pos = 0; pos < request.len;) {
        ssize_t n = write(input, request.ptr + pos, request.len - pos);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) goto done;
        pos += n;
    }
    if (lseek(input, 0, SEEK_SET) < 0) goto done;
    posix_spawn_file_actions_t actions;
    if (posix_spawn_file_actions_init(&actions)) goto done;
    pid_t pid;
    int failed = posix_spawn_file_actions_adddup2(&actions, input, 0) ||
                 posix_spawn_file_actions_adddup2(&actions, output, 1) ||
                 posix_spawn(&pid, path, &actions, NULL, args, env);
    posix_spawn_file_actions_destroy(&actions);
    if (failed) goto done;
    int status;
    while (waitpid(pid, &status, 0) < 0) {
        if (errno != EINTR) goto done;
    }
    if (WIFEXITED(status) && WEXITSTATUS(status) == 0) result = output;
done:
    if (input >= 0) close(input);
    if (result < 0 && output >= 0) close(output);
    return result;
}

#ifndef __APPLE__
static void *compile_bodies(void *path) {
    char *args[] = {"/proc/self/exe", "--compile-runtime", path, NULL};
    pid_t pid;
    if (!posix_spawn(&pid, args[0], NULL, NULL, args, environ))
        while (waitpid(pid, NULL, 0) < 0 && errno == EINTR);
    free(path);
    return NULL;
}
#endif

// Compile the runtime once per build while the server is already serving.
void dd_compile_bodies(Bytes path) {
#ifndef __APPLE__
    char *copy = strndup((char *)path.ptr, path.len);
    pthread_t thread;
    if (!copy || pthread_create(&thread, NULL, compile_bodies, copy)) free(copy);
    else pthread_detach(thread);
#endif
}

// Yield to requests, and stop with the server.
void dd_compile_background(void) {
#ifndef __APPLE__
    prctl(PR_SET_PDEATHSIG, SIGKILL);
    setpriority(PRIO_PROCESS, 0, 10);
#endif
}

int64_t dd_compile_size(int64_t fd) {
    return lseek(fd, 0, SEEK_END);
}

uint8_t dd_compile_finish(int64_t fd, Bytes out) {
    size_t pos = 0;
    while (pos < out.len) {
        ssize_t n = pread(fd, out.ptr + pos, out.len - pos, pos);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        pos += n;
    }
    close(fd);
    return pos == out.len;
}
