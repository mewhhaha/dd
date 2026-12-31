#define _POSIX_C_SOURCE 200809L
#include "bytes.h"
#define CURL_DISABLE_TYPECHECK
#include <curl/curl.h>
#include <dlfcn.h>
#include <stdlib.h>
#include <stdatomic.h>
#include <pthread.h>
#include <string.h>

// Goose allocates each output once the transfer has completed.
typedef struct { uint8_t *ptr; size_t len, cap; } Sink;
static _Thread_local Sink response[3];
static _Thread_local CURL *easy;
static pthread_once_t once = PTHREAD_ONCE_INIT;
static CURLcode initialized = CURLE_FAILED_INIT;

// libcurl brings some 25 more libraries. Load them with the first transfer,
// so that a server that makes none starts faster and stays smaller.
#undef curl_easy_setopt
#undef curl_easy_getinfo
#define CURL_CALLS(X) \
    X(global_init) X(easy_init) X(easy_cleanup) X(easy_perform) X(easy_reset) \
    X(easy_setopt) X(easy_getinfo) X(easy_strerror) X(slist_append) \
    X(slist_free_all) X(url) X(url_set) X(url_get) X(url_cleanup) X(free)
static struct {
#define X(name) __typeof__(curl_##name) *name;
    CURL_CALLS(X)
#undef X
} api;

static void init(void) {
#ifdef __APPLE__
    void *lib = dlopen("libcurl.4.dylib", RTLD_LAZY | RTLD_LOCAL);
#else
    void *lib = dlopen("libcurl.so.4", RTLD_LAZY | RTLD_LOCAL);
#endif
    if (!lib) return;
#define X(name) if (!(*(void **)&api.name = dlsym(lib, "curl_" #name))) return;
    CURL_CALLS(X)
#undef X
    initialized = api.global_init(CURL_GLOBAL_DEFAULT);
}

void http_close(void) {
    if (easy) api.easy_cleanup(easy);
    easy = NULL;
}

static size_t append(char *p, size_t size, size_t count, void *ctx) {
    Sink *s = ctx;
    if (size && count > (SIZE_MAX - s->len) / size) return 0;
    size_t n = size * count;
    if (n + s->len > s->cap) {
        size_t cap = n + s->len;
        if (cap < 4096) cap = 4096;
        if (cap < s->cap * 2) cap = s->cap * 2;
        uint8_t *ptr = realloc(s->ptr, cap);
        if (!ptr) return 0;
        s->ptr = ptr;
        s->cap = cap;
    }
    if (n) memcpy(s->ptr + s->len, p, n);
    s->len += n;
    return n;
}

int64_t http_size(int64_t i) { return response[i].len; }

void http_take(int64_t i, Bytes dst) {
    Sink *s = &response[i];
    if (dst.len != s->len) abort();
    if (dst.len) memcpy(dst.ptr, s->ptr, dst.len);
    free(s->ptr);
    *s = (Sink){0};
}

// Goose owns the terminated slices for the duration of this call.
static const char *terminated(Bytes src) {
    return src.len && !src.ptr[src.len - 1] ? (const char *)src.ptr : NULL;
}

// Use the transfer library's own URL parser for the policy decision.
int64_t http_authority(Bytes src, Bytes dst) {
    if (pthread_once(&once, init) || initialized != CURLE_OK) return -1;
    const char *url = terminated(src);
    char *host = NULL, *port = NULL;
    CURLU *u = api.url();
    int64_t n = -1;
    if (u && url && !api.url_set(u, CURLUPART_URL, url, CURLU_DISALLOW_USER)
        && !api.url_get(u, CURLUPART_HOST, &host, 0)
        && !api.url_get(u, CURLUPART_PORT, &port, CURLU_DEFAULT_PORT)) {
        size_t h = strlen(host), p = strlen(port);
        if (h + 1 + p <= dst.len) {
            memcpy(dst.ptr, host, h);
            dst.ptr[h] = ':';
            memcpy(dst.ptr + h + 1, port, p);
            n = h + 1 + p;
        }
    }
    api.free(port);
    api.free(host);
    api.url_cleanup(u);
    return n;
}

// One flag per OUTBOUND_LIMIT slot. The event loop retains the slot
// until the worker has returned from curl_easy_perform.
static atomic_int cancelled[16];

void http_cancel_set(int64_t slot, int64_t value) {
    if ((uint64_t)slot >= sizeof cancelled / sizeof *cancelled) abort();
    atomic_store(&cancelled[slot], value != 0);
}

static int progress(void *flag, curl_off_t total, curl_off_t now,
                    curl_off_t upload, curl_off_t sent) {
    (void)total; (void)now; (void)upload; (void)sent;
    return atomic_load((atomic_int *)flag);
}

// Keep the connection pool between transfers, never the request options.
int64_t http_perform(Bytes method, Bytes url, Bytes headers, Bytes body,
                     int64_t timeout, int64_t redirects, int64_t slot) {
    if (!easy) {
        if (pthread_once(&once, init) || initialized != CURLE_OK) return -1;
        easy = api.easy_init();
        if (!easy) return -1;
    }
    Sink *effective = response, *head = response+1, *data = response+2;
    const char *verb = terminated(method), *target = terminated(url);
    struct curl_slist *list = NULL;
    CURLcode rc = CURLE_BAD_FUNCTION_ARGUMENT;
    long status = 0;
    char *final_url = NULL;
    if (!verb || !target || (headers.len && !terminated(headers))) goto done;
    for (size_t pos = 0; pos < headers.len; ) {
        const char *line = (const char *)headers.ptr + pos;
        pos += strlen(line) + 1;
        struct curl_slist *next = api.slist_append(list, line);
        if (!next) { rc = CURLE_OUT_OF_MEMORY; goto done; }
        list = next;
    }

#define SET(opt, val) do { rc = api.easy_setopt(easy, CURLOPT_##opt, val); if (rc) goto done; } while (0)
    SET(NOSIGNAL, 1L);
    if (slot >= 0) {
        if ((uint64_t)slot >= sizeof cancelled / sizeof *cancelled) abort();
        SET(XFERINFODATA, &cancelled[slot]);
        SET(XFERINFOFUNCTION, progress);
        SET(NOPROGRESS, 0L);
    }
    SET(PROTOCOLS_STR, "http,https");
    SET(REDIR_PROTOCOLS_STR, "http,https");
    SET(URL, target);
    SET(TIMEOUT_MS, (long)timeout);
    SET(FOLLOWLOCATION, redirects > 0 ? 1L : 0L);
    SET(MAXREDIRS, (long)redirects);
    SET(ACCEPT_ENCODING, "");
    SET(HTTPHEADER, list);
    SET(HEADERFUNCTION, append);
    SET(HEADERDATA, head);
    SET(WRITEFUNCTION, append);
    SET(WRITEDATA, data);
    if (!strcmp(verb, "HEAD")) {
        SET(NOBODY, 1L);
    } else {
        if (body.len || !strcmp(verb, "POST")) {
            SET(POSTFIELDSIZE_LARGE, (curl_off_t)body.len);
            SET(POSTFIELDS, (const char *)body.ptr);
        }
        if (strcmp(verb, "POST") && (body.len || strcmp(verb, "GET")))
            SET(CUSTOMREQUEST, verb);
    }
#undef SET
    rc = api.easy_perform(easy);
    if (rc) goto done;
    rc = api.easy_getinfo(easy, CURLINFO_RESPONSE_CODE, &status);
    if (rc) goto done;
    rc = api.easy_getinfo(easy, CURLINFO_EFFECTIVE_URL, &final_url);
    if (!rc && final_url) append(final_url, 1, strlen(final_url), effective);
done:
    api.easy_reset(easy);
    api.slist_free_all(list);
    if (rc) {
        const char *msg = api.easy_strerror(rc);
        append((char *)msg, 1, strlen(msg), effective);
        return -1;
    }
    return status;
}
