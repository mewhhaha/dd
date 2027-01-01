#define _POSIX_C_SOURCE 200809L
#include "bytes.h"
#include <sqlite3.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdatomic.h>
#include <string.h>
#include <errno.h>
#include <sys/stat.h>
#include <limits.h>

#if SQLITE_VERSION_NUMBER < 3035000
#error "dd requires SQLite 3.35 or later for RETURNING"
#endif

// The Goose scheduler lends a connection to exactly one execution thread
// at a time. Statements and their bindings never alias a Goose allocation.
enum { CACHE = 64 };
typedef struct {
    sqlite3 *conn;
    sqlite3_stmt *stmt[CACHE];
    sqlite3 *observer;
    sqlite3_stmt *version;
    atomic_int pending_writes;
    atomic_int memory_users;
    const volatile uint32_t *log; // the header of SQLite's index of the log
    uint32_t seen[12];
    sqlite3_stmt *foreign;
    int64_t commits;
    int64_t epoch;
} Database;

void dd_db_close(int64_t id) {
    Database *db = (Database *)(intptr_t)id;
    for (int i = 0; i < CACHE; ++i) sqlite3_finalize(db->stmt[i]);
    sqlite3_finalize(db->version);
    sqlite3_finalize(db->foreign);
    sqlite3_close(db->observer);
    sqlite3_close(db->conn);
    free(db);
}

int64_t sql_open(Bytes path) {
    if (!sqlite3_threadsafe() || !path.len || memchr(path.ptr, 0, path.len)) return -1;
    char *file = strndup((const char *)path.ptr, path.len);
    if (!file) return -1;
    for (char *p = file + 1; *p; ++p) {
        if (*p != '/') continue;
        *p = 0;
        if (mkdir(file, 0755) && errno != EEXIST) { free(file); return -1; }
        *p = '/';
    }
    Database *db = calloc(1, sizeof *db);
    if (!db) { free(file); return -1; }
    atomic_init(&db->pending_writes, 0);
    atomic_init(&db->memory_users, 0);
    int rc = sqlite3_open_v2(file, &db->conn,
        SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX, NULL);
    free(file);
    if (rc != SQLITE_OK || sqlite3_busy_timeout(db->conn, 500) != SQLITE_OK) {
        dd_db_close((intptr_t)db);
        return -1;
    }
    return (intptr_t)db;
}

// Open once on the event loop. This read-only connection sees commits
// from the local writer as well as other processes. Its sole statement
// lives until shutdown, after all script lanes have joined.
int64_t sql_observer(int64_t id) {
    Database *db = (Database *)(intptr_t)id;
    if (!db->observer) {
        const char *path = sqlite3_db_filename(db->conn, "main");
        if (!path || !*path || sqlite3_open_v2(path, &db->observer,
                SQLITE_OPEN_READONLY | SQLITE_OPEN_FULLMUTEX, NULL) != SQLITE_OK)
            return -1;
        if (sqlite3_prepare_v3(db->observer, "PRAGMA data_version", -1,
                SQLITE_PREPARE_PERSISTENT, &db->version, NULL) != SQLITE_OK)
            return -1;
    }
    return db->version ? id : -1;
}

// The scheduler publishes queued writes before sending any new work to
// this shard. A lane must fall back to the ordered queue until they drain.
void sql_pending_write(int64_t id, int64_t delta) {
    Database *db = (Database *)(intptr_t)id;
    atomic_fetch_add(&db->pending_writes, (int)delta);
}

// Bit zero reserves the shard for one local Memory read. Each queued or
// active scheduler callback adds two, preventing a new reader from passing
// a waiting writer. Only the scheduler tests the bit after registering.
void sql_memory_pending(int64_t id, int64_t delta) {
    Database *db = (Database *)(intptr_t)id;
    atomic_fetch_add(&db->memory_users, 2 * (int)delta);
}

int64_t sql_memory_pinned(int64_t id) {
    Database *db = (Database *)(intptr_t)id;
    return atomic_load(&db->memory_users) & 1;
}

int64_t sql_memory_try_pin(int64_t id) {
    Database *db = (Database *)(intptr_t)id;
    int idle = 0;
    return atomic_compare_exchange_strong(&db->memory_users, &idle, 1);
}

// A waiting scheduler may need a wakeup when a lane releases its pin.
int64_t sql_memory_unpin(int64_t id) {
    Database *db = (Database *)(intptr_t)id;
    return atomic_fetch_sub(&db->memory_users, 1) > 1;
}

// A busy observer is a cache miss. Never wait for another lane or touch
// the shard writer's connection here.
int64_t sql_version(int64_t id) {
    Database *db = (Database *)(intptr_t)id;
    if (atomic_load(&db->pending_writes)) return -1;
    sqlite3_stmt *stmt = db->version;
    sqlite3_mutex *lock = sqlite3_db_mutex(sqlite3_db_handle(stmt));
    if (!lock || sqlite3_mutex_try(lock) != SQLITE_OK) return -1;
    int64_t version = sqlite3_step(stmt) == SQLITE_ROW ? sqlite3_column_int64(stmt, 0) : -1;
    if (sqlite3_reset(stmt) != SQLITE_OK) version = -1;
    sqlite3_mutex_leave(lock);
    return version;
}

// A number that stays the same while no other connection has committed to
// this shard. Commits of this connection do not change it. Every commit
// writes a new header (12 words, first of two copies) into the shared index
// of the write-ahead log, a documented format, so looking at that memory
// says without a system call that nothing happened. Only the event loop
// calls this. It may use the connection itself only while the shard is idle,
// and gets -1 when it has to ask SQLite but cannot. Numbers are never
// reused, not even by another connection.
int64_t sql_epoch(int64_t id, int64_t idle) {
    static int64_t last;
    Database *db = (Database *)(intptr_t)id;
    uint32_t now[12];
    if (db->log) {
        for (int i = 0; i < 12; ++i) now[i] = db->log[i];
        atomic_thread_fence(memory_order_acquire);
        if (!memcmp(now, db->seen, sizeof now)) return db->epoch;
    }
    if (!idle) return -1;
    if (!db->foreign && sqlite3_prepare_v3(db->conn, "PRAGMA data_version", -1,
            SQLITE_PREPARE_PERSISTENT, &db->foreign, NULL) != SQLITE_OK) return -1;
    // The header was read before this question. A commit in between leaves
    // an old header behind, and so only makes the next call ask again.
    int64_t commits = sqlite3_step(db->foreign) == SQLITE_ROW ? sqlite3_column_int64(db->foreign, 0) : -1;
    if (sqlite3_reset(db->foreign) != SQLITE_OK || commits < 0) return -1;
    if (!db->epoch || commits != db->commits) db->epoch = ++last;
    db->commits = commits;
    if (db->log) {
        memcpy(db->seen, now, sizeof now);
        return db->epoch;
    }
    sqlite3_file *file = NULL;
    void volatile *map = NULL;
    if (sqlite3_file_control(db->conn, "main", SQLITE_FCNTL_FILE_POINTER, &file) == SQLITE_OK &&
        file && file->pMethods && file->pMethods->iVersion >= 2 && file->pMethods->xShmMap &&
        file->pMethods->xShmMap(file, 0, 32768, 0, &map) == SQLITE_OK) db->log = map;
    return db->epoch;
}

static int64_t result(int rc) {
    switch (rc & 255) {
    case SQLITE_OK: return 0;
    case SQLITE_BUSY: case SQLITE_LOCKED: return -2;
    case SQLITE_CONSTRAINT: return -3;
    default: return -1;
    }
}

int64_t dd_db_checkpoint(int64_t id) {
    Database *db = (Database *)(intptr_t)id;
    return result(sqlite3_wal_checkpoint_v2(db->conn, "main", SQLITE_CHECKPOINT_TRUNCATE, NULL, NULL));
}

int64_t sql_prepare(int64_t id, Bytes sql) {
    if (!sql.len || sql.len > INT_MAX || memchr(sql.ptr, 0, sql.len)) return -1;
    Database *db = (Database *)(intptr_t)id;
    unsigned h = 0;
    for (size_t i = 0; i < sql.len; ++i) h = h * 33 + sql.ptr[i];
    sqlite3_stmt **slot = &db->stmt[h % CACHE];
    if (*slot) {
        const char *text = sqlite3_sql(*slot);
        if (strlen(text) == sql.len && !memcmp(sql.ptr, text, sql.len)) return (intptr_t)*slot;
        sqlite3_finalize(*slot);
        *slot = NULL;
    }
    int rc = sqlite3_prepare_v3(db->conn, (char *)sql.ptr, (int)sql.len,
                                SQLITE_PREPARE_PERSISTENT, slot, NULL);
    if (rc != SQLITE_OK) return result(rc);
    return *slot ? (intptr_t)*slot : -1;
}

#define STMT ((sqlite3_stmt *)(intptr_t)id)
int64_t sql_parameters(int64_t id) { return sqlite3_bind_parameter_count(STMT); }
int64_t sql_columns(int64_t id) { return sqlite3_column_count(STMT); }
int64_t sql_bind_number(int64_t id, int64_t i, int64_t tag, int64_t value) {
    if (tag == 0) return result(sqlite3_bind_null(STMT, i));
    if (tag == 1) return result(sqlite3_bind_int64(STMT, i, value));
    double n;
    memcpy(&n, &value, sizeof n);
    return result(sqlite3_bind_double(STMT, i, n));
}
int64_t sql_bind_bytes(int64_t id, int64_t i, int64_t tag, Bytes value) {
    if (value.len > INT_MAX) return -1;
    const char *p = value.len ? (const char *)value.ptr : "";
    return result(tag == 3 ? sqlite3_bind_text(STMT, i, p, value.len, SQLITE_TRANSIENT)
                           : sqlite3_bind_blob(STMT, i, p, value.len, SQLITE_TRANSIENT));
}
int64_t sql_next(int64_t id) {
    int rc = sqlite3_step(STMT);
    return rc == SQLITE_ROW ? 1 : rc == SQLITE_DONE ? 0 : result(rc);
}
int64_t sql_changes(int64_t id) { return sqlite3_changes(sqlite3_db_handle(STMT)); }
void sql_finish(int64_t id) { sqlite3_reset(STMT); sqlite3_clear_bindings(STMT); }
int64_t sql_type(int64_t id, int64_t i) {
    int tag = sqlite3_column_type(STMT, i);
    return tag == SQLITE_NULL ? 0 : tag;
}
int64_t sql_number(int64_t id, int64_t i) {
    if (sqlite3_column_type(STMT, i) == SQLITE_INTEGER) return sqlite3_column_int64(STMT, i);
    double n = sqlite3_column_double(STMT, i);
    int64_t bits;
    memcpy(&bits, &n, sizeof bits);
    return bits;
}
int64_t sql_size(int64_t id, int64_t i) { return sqlite3_column_bytes(STMT, i); }
int64_t sql_copy(int64_t id, int64_t i, Bytes dst) {
    const void *p = sqlite3_column_blob(STMT, i);
    if (!p || dst.len != (size_t)sqlite3_column_bytes(STMT, i)) return -1;
    memcpy(dst.ptr, p, dst.len);
    return 0;
}
