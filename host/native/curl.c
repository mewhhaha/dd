#define _POSIX_C_SOURCE 200809L
#include "bytes.h"
#include <curl/curl.h>
#include <stdlib.h>
#include <stdatomic.h>
#include <pthread.h>
#include <string.h>

// Goose allocates each output once the transfer has completed.
typedef struct { uint8_t *ptr; size_t len, cap; } Sink;
static _Thread_local Sink response[3];
static _Thread_local CURL *easy;
static pthread_once_t once = PTHREAD_ONCE_INIT;
static CURLcode initialized;
static void init(void) { initialized = curl_global_init(CURL_GLOBAL_DEFAULT); }

void http_close(void) {
    if (easy) curl_easy_cleanup(easy);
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

static char *string(Bytes src) {
    if (memchr(src.ptr, 0, src.len)) return NULL;
    char *text = malloc(src.len + 1);
    if (text) {
        memcpy(text, src.ptr, src.len);
        text[src.len] = 0;
    }
    return text;
}

// Use the transfer library's own URL parser for the policy decision.
int64_t http_authority(Bytes src, Bytes dst) {
    if (pthread_once(&once, init) || initialized != CURLE_OK) return -1;
    char *url = string(src), *host = NULL, *port = NULL;
    CURLU *u = curl_url();
    int64_t n = -1;
    if (u && url && !curl_url_set(u, CURLUPART_URL, url, CURLU_DISALLOW_USER)
        && !curl_url_get(u, CURLUPART_HOST, &host, 0)
        && !curl_url_get(u, CURLUPART_PORT, &port, CURLU_DEFAULT_PORT)) {
        size_t h = strlen(host), p = strlen(port);
        if (h + 1 + p <= dst.len) {
            memcpy(dst.ptr, host, h);
            dst.ptr[h] = ':';
            memcpy(dst.ptr + h + 1, port, p);
            n = h + 1 + p;
        }
    }
    curl_free(port);
    curl_free(host);
    curl_url_cleanup(u);
    free(url);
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
        easy = curl_easy_init();
        if (!easy) return -1;
    }
    Sink *effective = response, *head = response+1, *data = response+2;
    char *verb = string(method), *target = string(url), *lines = string(headers);
    struct curl_slist *list = NULL;
    CURLcode rc = CURLE_BAD_FUNCTION_ARGUMENT;
    long status = 0;
    char *final_url = NULL;
    if (!verb || !target || !lines) goto done;
    char *save = NULL;
    for (char *line = strtok_r(lines, "\n", &save); line; line = strtok_r(NULL, "\n", &save)) {
        struct curl_slist *next = curl_slist_append(list, line);
        if (!next) { rc = CURLE_OUT_OF_MEMORY; goto done; }
        list = next;
    }

#define SET(opt, val) do { rc = curl_easy_setopt(easy, CURLOPT_##opt, val); if (rc) goto done; } while (0)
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
    rc = curl_easy_perform(easy);
    if (rc) goto done;
    rc = curl_easy_getinfo(easy, CURLINFO_RESPONSE_CODE, &status);
    if (rc) goto done;
    rc = curl_easy_getinfo(easy, CURLINFO_EFFECTIVE_URL, &final_url);
    if (!rc && final_url) append(final_url, 1, strlen(final_url), effective);
done:
    curl_easy_reset(easy);
    curl_slist_free_all(list);
    free(lines);
    free(target);
    free(verb);
    if (rc) {
        const char *msg = curl_easy_strerror(rc);
        append((char *)msg, 1, strlen(msg), effective);
        return -1;
    }
    return status;
}
