#define _GNU_SOURCE
#define _POSIX_C_SOURCE 200809L
#include "bytes.h"
#ifdef __linux__
#include <sched.h>
#endif

int64_t posix_cpus(void) {
#ifdef __linux__
    cpu_set_t allowed;
    if (sched_getaffinity(0, sizeof allowed, &allowed) == 0) return CPU_COUNT(&allowed);
#endif
    return 1;
}

// Respect the CPUs available to the process, including container cpusets.
int64_t posix_pin_cpu(int64_t index) {
#ifdef __linux__
    cpu_set_t allowed;
    if (sched_getaffinity(0, sizeof allowed, &allowed) != 0) return -1;
    for (int i = 0; i < CPU_SETSIZE; ++i) {
        if (!CPU_ISSET(i, &allowed) || index-- != 0) continue;
        cpu_set_t selected;
        CPU_ZERO(&selected);
        CPU_SET(i, &selected);
        return sched_setaffinity(0, sizeof selected, &selected);
    }
#endif
    return -1;
}
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

uint8_t posix_rename_new(Bytes from, Bytes to) {
    char old[PATH_MAX], name[PATH_MAX];
    if (from.len >= sizeof old || to.len >= sizeof name ||
        memchr(from.ptr, 0, from.len) || memchr(to.ptr, 0, to.len)) return 0;
    memcpy(old, from.ptr, from.len);
    old[from.len] = 0;
    memcpy(name, to.ptr, to.len);
    name[to.len] = 0;
#ifdef __linux__
    if (!renameat2(AT_FDCWD, old, AT_FDCWD, name, RENAME_NOREPLACE)) return 1;
    if (errno != EINVAL && errno != ENOSYS) return 0;
#endif
    return !link(old, name) && !unlink(old);
}

// Compare resolved paths so a config-relative file may use ./ and ../
// within the project, even when the project directory is a symlink.
uint8_t posix_file_within(Bytes root, Bytes file) {
    char name[PATH_MAX], base[PATH_MAX], target[PATH_MAX];
    if (root.len >= sizeof name || file.len >= sizeof name ||
        memchr(root.ptr, 0, root.len) || memchr(file.ptr, 0, file.len)) return 0;
    memcpy(name, root.ptr, root.len);
    name[root.len] = 0;
    if (!realpath(name, base)) return 0;
    memcpy(name, file.ptr, file.len);
    name[file.len] = 0;
    if (!realpath(name, target)) return 0;
    size_t n = strlen(base);
    return strncmp(base, target, n) == 0 && (n == 1 || target[n] == '/');
}

// Compare deployment inputs by file identity even when CLI paths mix
// relative names, absolute names and symbolic links.
uint8_t posix_file_id(Bytes path, Bytes dst) {
    char name[PATH_MAX];
    if (path.len >= sizeof name || memchr(path.ptr, 0, path.len) || dst.len != 16) return 0;
    memcpy(name, path.ptr, path.len);
    name[path.len] = 0;
    struct stat st;
    if (stat(name, &st) != 0) return 0;
    uint64_t id[2] = { st.st_dev, st.st_ino };
    memcpy(dst.ptr, id, sizeof id);
    return 1;
}

static _Atomic sig_atomic_t interrupted;
static void interrupt(int sig) { (void)sig; interrupted = 1; }

void posix_signals(void) {
    struct sigaction action = {0};
    sigemptyset(&action.sa_mask);
    action.sa_handler = interrupt;
    sigaction(SIGINT, &action, NULL);
    sigaction(SIGTERM, &action, NULL);
    signal(SIGPIPE, SIG_IGN);
}

uint8_t posix_interrupted(void) { return interrupted; }

static int nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL);
    return flags == -1 ? -1 : fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static int configure(int fd) {
    if (fd < 0) return -1;
    if (nonblocking(fd) < 0 || fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

int64_t posix_listen(Bytes ip, int64_t port) {
    char text[INET6_ADDRSTRLEN];
    if (ip.len >= sizeof text || memchr(ip.ptr, 0, ip.len) || port < 0 || port > 65535)
        return -1;
    memcpy(text, ip.ptr, ip.len);
    text[ip.len] = 0;
    union { struct sockaddr_in v4; struct sockaddr_in6 v6; } addr = {0};
    int family;
    socklen_t len;
    if (inet_pton(AF_INET, text, &addr.v4.sin_addr) == 1) {
        family = addr.v4.sin_family = AF_INET;
        addr.v4.sin_port = htons(port);
        len = sizeof addr.v4;
    } else if (inet_pton(AF_INET6, text, &addr.v6.sin6_addr) == 1) {
        family = addr.v6.sin6_family = AF_INET6;
        addr.v6.sin6_port = htons(port);
        len = sizeof addr.v6;
    } else return -1;
    int fd = configure(socket(family, SOCK_STREAM, 0));
    if (fd < 0) return -1;
    int on = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof on);
    if (bind(fd, (struct sockaddr *)&addr, len) || listen(fd, SOMAXCONN)) {
        close(fd);
        return -1;
    }
    return fd;
}

int64_t posix_port(int64_t fd) {
    struct sockaddr_storage addr;
    socklen_t len = sizeof addr;
    if (getsockname(fd, (struct sockaddr *)&addr, &len)) return -1;
    return addr.ss_family == AF_INET6
        ? ntohs(((struct sockaddr_in6 *)&addr)->sin6_port)
        : ntohs(((struct sockaddr_in *)&addr)->sin_port);
}

static int retry(void) {
    return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR;
}

int64_t posix_accept(int64_t listener) {
    int fd = accept(listener, NULL, NULL);
    if (fd < 0) return retry() ? -2 : -1;
    if (configure(fd) < 0) return -1;
    int on = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof on);
    return fd;
}

void posix_close(int64_t fd) { close(fd); }

int64_t posix_read(int64_t fd, Bytes dst) {
    if (fd == STDIN_FILENO && nonblocking(fd) < 0) return -2;
    ssize_t n = read(fd, dst.ptr, dst.len);
    return n >= 0 ? n : (retry() ? -1 : -2);
}

int64_t posix_write(int64_t fd, Bytes src) {
    ssize_t n = write(fd, src.ptr, src.len);
    return n >= 0 ? n : (retry() ? 0 : -1);
}

// Goose passes a packed array of (fd: i32, events: i16, revents: i16).
_Static_assert(sizeof(struct pollfd) == 8 && offsetof(struct pollfd, events) == 4 &&
               offsetof(struct pollfd, revents) == 6 && POLLIN == 1 && POLLOUT == 4,
               "unsupported pollfd ABI");

int64_t posix_poll(Bytes fds, int64_t timeout) {
    if (fds.len > INT_MAX) return -1;
    fds.len *= sizeof(int64_t);
    if (fds.len % sizeof(struct pollfd) || (uintptr_t)fds.ptr % _Alignof(struct pollfd) ||
        fds.len / sizeof(struct pollfd) > INT_MAX) return -1;
    if (interrupted) return 0;
    int n = poll((struct pollfd *)fds.ptr, fds.len / sizeof(struct pollfd), timeout);
    return n < 0 && errno == EINTR ? 0 : n;
}

// A level-triggered notification for the typed Goose queues. Payloads are
// published before the write, so a full pipe already guarantees a wakeup.
#include <stdlib.h>
static int events[2] = {-1, -1};
void process_exit(int64_t code) { exit((int)code); }

int64_t dd_completion_fd(void) {
    if (events[0] == -1) {
        if (pipe(events) || configure(events[0]) < 0 || configure(events[1]) < 0) abort();
    }
    char data[256];
    while (read(events[0], data, sizeof data) == sizeof data) {}
    return events[0];
}

void dd_notify(void) {
    while (write(events[1], "!", 1) < 0 && errno == EINTR) {}
}
