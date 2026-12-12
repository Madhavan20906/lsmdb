/* Build: make -C examples/c   (after cargo build --release) */
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "lsmdb.h"

#define CHECK(err) do { if (err) { fprintf(stderr, "error: %s\n", err); exit(1); } } while (0)

int main(int argc, char **argv) {
    const char *path = argc > 1 ? argv[1] : "/tmp/lsmdb-c-example";
    char *err = NULL;
    lsmdb_options_t opts = lsmdb_options_default();
    lsmdb_t *db = lsmdb_open(path, &opts, &err);
    CHECK(err);

    lsmdb_put(db, "apple", 5, "red", 3, 1, &err);
    CHECK(err);
    lsmdb_snapshot_t *snap = lsmdb_snapshot_create(db);

    lsmdb_writebatch_t *b = lsmdb_writebatch_create();
    lsmdb_writebatch_put(b, "banana", 6, "yellow", 6);
    lsmdb_writebatch_put(b, "apple", 5, "green", 5);
    lsmdb_writebatch_delete(b, "cherry", 6);
    lsmdb_write(db, b, 1, &err);
    CHECK(err);
    lsmdb_writebatch_destroy(b);

    size_t vlen;
    char *v = lsmdb_get(db, NULL, "apple", 5, &vlen, &err);
    CHECK(err);
    assert(v && vlen == 5 && memcmp(v, "green", 5) == 0);
    lsmdb_free(v);
    v = lsmdb_get(db, snap, "apple", 5, &vlen, &err); /* as of the snapshot */
    assert(v && vlen == 3 && memcmp(v, "red", 3) == 0);
    lsmdb_free(v);
    assert(lsmdb_get(db, NULL, "cherry", 6, &vlen, &err) == NULL && err == NULL);

    lsmdb_iterator_t *it = lsmdb_iterator_create(db, NULL, NULL, 0, &err);
    CHECK(err);
    for (lsmdb_iter_seek_to_first(it); lsmdb_iter_valid(it); lsmdb_iter_next(it)) {
        size_t kl, vl;
        const char *k = lsmdb_iter_key(it, &kl), *val = lsmdb_iter_value(it, &vl);
        printf("%.*s = %.*s\n", (int)kl, k, (int)vl, val);
    }
    lsmdb_iter_status(it, &err);
    CHECK(err);
    lsmdb_iterator_destroy(it);
    lsmdb_snapshot_release(snap);
    lsmdb_close(db);
    puts("ok");
    return 0;
}
