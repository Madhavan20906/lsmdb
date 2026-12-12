/*
 * lsmdb.h — C interface to LSMDB, an LSM-tree key-value storage engine.
 *
 * Link against liblsmdb.a (plus -lpthread -ldl -lm) or liblsmdb.so, built by
 * `cargo build --release`.
 *
 * Conventions
 *  - Functions that can fail take `char **errptr`. Initialise it to NULL.
 *    On failure the function stores a NUL-terminated message there (free it
 *    with lsmdb_free) and returns 0 / NULL. On success *errptr is untouched.
 *  - Buffers returned by LSMDB (values, error strings) are freed with
 *    lsmdb_free. Keys and values returned by an iterator are borrowed and
 *    stay valid until the next call on that iterator.
 *  - An lsmdb_t may be used from many threads at once. Iterators and write
 *    batches must not be used from two threads at the same time.
 *  - Release every snapshot and iterator before lsmdb_close.
 */
#ifndef LSMDB_H
#define LSMDB_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct lsmdb_t lsmdb_t;
typedef struct lsmdb_writebatch_t lsmdb_writebatch_t;
typedef struct lsmdb_snapshot_t lsmdb_snapshot_t;
typedef struct lsmdb_iterator_t lsmdb_iterator_t;

typedef struct {
    int create_if_missing;   /* 1: create the database if it does not exist */
    size_t write_buffer_size;/* memtable bytes before a flush (default 4 MB) */
    size_t max_file_size;    /* target SSTable size (default 2 MB) */
    size_t block_cache_bytes;/* LRU block cache size; 0 disables (default 8 MB) */
    int bloom_bits_per_key;  /* bloom filter bits per key (default 10) */
} lsmdb_options_t;

void lsmdb_free(void *p);

/* ---- database ---- */
lsmdb_options_t lsmdb_options_default(void);
lsmdb_t *lsmdb_open(const char *path, const lsmdb_options_t *opts /* nullable */, char **errptr);
void lsmdb_close(lsmdb_t *db);

/* sync != 0: fsync the write-ahead log before returning (survives power loss). */
int lsmdb_put(lsmdb_t *db, const char *key, size_t klen, const char *val, size_t vlen, int sync, char **errptr);
int lsmdb_delete(lsmdb_t *db, const char *key, size_t klen, int sync, char **errptr);
int lsmdb_write(lsmdb_t *db, lsmdb_writebatch_t *batch, int sync, char **errptr);

/* Returns a malloc'd copy of the value (free with lsmdb_free), or NULL when
 * the key is absent (errptr untouched) or on error (errptr set).
 * snap may be NULL to read the latest state. */
char *lsmdb_get(lsmdb_t *db, const lsmdb_snapshot_t *snap, const char *key, size_t klen, size_t *vlen, char **errptr);

int lsmdb_flush(lsmdb_t *db, char **errptr);       /* memtable -> SSTable, waits */
int lsmdb_compact_all(lsmdb_t *db, char **errptr); /* full compaction, waits */
uint64_t lsmdb_last_sequence(lsmdb_t *db);

/* ---- atomic write batches ---- */
lsmdb_writebatch_t *lsmdb_writebatch_create(void);
void lsmdb_writebatch_destroy(lsmdb_writebatch_t *b);
void lsmdb_writebatch_put(lsmdb_writebatch_t *b, const char *key, size_t klen, const char *val, size_t vlen);
void lsmdb_writebatch_delete(lsmdb_writebatch_t *b, const char *key, size_t klen);
void lsmdb_writebatch_clear(lsmdb_writebatch_t *b);
uint32_t lsmdb_writebatch_count(const lsmdb_writebatch_t *b);

/* ---- snapshots (MVCC sequence numbers) ---- */
lsmdb_snapshot_t *lsmdb_snapshot_create(lsmdb_t *db);
void lsmdb_snapshot_release(lsmdb_snapshot_t *snap);
uint64_t lsmdb_snapshot_sequence(const lsmdb_snapshot_t *snap);

/* ---- forward range iterators ---- */
/* snap and upper_bound may be NULL. Iteration stops before the first key >= upper_bound. */
lsmdb_iterator_t *lsmdb_iterator_create(lsmdb_t *db, const lsmdb_snapshot_t *snap,
                                        const char *upper_bound, size_t ub_len, char **errptr);
void lsmdb_iterator_destroy(lsmdb_iterator_t *it);
void lsmdb_iter_seek_to_first(lsmdb_iterator_t *it);
void lsmdb_iter_seek(lsmdb_iterator_t *it, const char *key, size_t klen);
int lsmdb_iter_valid(const lsmdb_iterator_t *it);
void lsmdb_iter_next(lsmdb_iterator_t *it);
const char *lsmdb_iter_key(const lsmdb_iterator_t *it, size_t *len);
const char *lsmdb_iter_value(const lsmdb_iterator_t *it, size_t *len);
int lsmdb_iter_status(const lsmdb_iterator_t *it, char **errptr);

#ifdef __cplusplus
}
#endif
#endif /* LSMDB_H */
