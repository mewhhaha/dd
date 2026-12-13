#define _POSIX_C_SOURCE 200809L
#include "bytes.h"
#include <curl/curl.h>
#include <stdlib.h>
#include <string.h>

// Rust owns the response buffers and copies them into Goose after perform.
typedef void Sink;
extern void platform_append(Sink *, const void *, size_t);

static size_t append(char *p, size_t size, size_t count, void *sink) {
    platform_append(sink, p, size * count);
    return size * count;
}

CURL *http_open(void) {
    if (curl_global_init(CURL_GLOBAL_DEFAULT) != CURLE_OK) return NULL;
    CURL *easy = curl_easy_init();
    if (!easy) curl_global_cleanup();
    return easy;
}

void http_close(CURL *easy) {
    curl_easy_cleanup(easy);
    curl_global_cleanup();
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

// Keep the connection pool between transfers, never the request options.
int64_t http_perform(CURL *easy, Bytes method, Bytes url, Bytes headers, Bytes body,
                     int64_t timeout, int64_t redirects, Sink *effective, Sink *head, Sink *data) {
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
    if (!rc && final_url) platform_append(effective, final_url, strlen(final_url));
done:
    curl_easy_reset(easy);
    curl_slist_free_all(list);
    free(lines);
    free(target);
    free(verb);
    if (rc) {
        const char *msg = curl_easy_strerror(rc);
        platform_append(effective, msg, strlen(msg));
        return -1;
    }
    return status;
}
