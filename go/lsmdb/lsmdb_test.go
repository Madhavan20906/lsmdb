package lsmdb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
)

func TestBasic(t *testing.T) {
	db, err := Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Put([]byte("k"), []byte("v1"), true); err != nil {
		t.Fatal(err)
	}
	snap := db.NewSnapshot()
	defer snap.Close()
	if err := db.Put([]byte("k"), []byte("v2"), false); err != nil {
		t.Fatal(err)
	}
	if v, _ := db.Get([]byte("k")); string(v) != "v2" {
		t.Fatalf("got %q", v)
	}
	if v, _ := snap.Get([]byte("k")); string(v) != "v1" {
		t.Fatalf("snapshot got %q", v)
	}
	if err := db.Delete([]byte("k"), false); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Get([]byte("k")); err != ErrNotFound {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

// raftApply shows the intended RaftKV integration: each committed entry is
// applied together with the applied index in one atomic batch, so after a
// crash the state machine and its applied index never disagree.
func raftApply(db *DB, index uint64, key, value []byte) error {
	b := NewBatch()
	defer b.Close()
	b.Put(key, value)
	idx := make([]byte, 8)
	binary.BigEndian.PutUint64(idx, index)
	b.Put([]byte("\x00raft/applied_index"), idx)
	return db.Write(b, true)
}

func TestRaftStyleApplyAndReopen(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, &Options{WriteBufferSize: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 5000; i++ {
		if err := raftApply(db, i, []byte(fmt.Sprintf("user/%06d", i%1000)), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()

	db, err = Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	v, err := db.Get([]byte("\x00raft/applied_index"))
	if err != nil || binary.BigEndian.Uint64(v) != 5000 {
		t.Fatalf("applied index %v %v", v, err)
	}
	// Range scan of the user keyspace from a snapshot, as a Raft snapshot would.
	snap := db.NewSnapshot()
	defer snap.Close()
	it, err := db.NewIterator(snap, []byte("user0"))
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	n := 0
	for it.Seek([]byte("user/")); it.Valid(); it.Next() {
		if !bytes.HasPrefix(it.Key(), []byte("user/")) {
			t.Fatalf("unexpected key %q", it.Key())
		}
		n++
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if n != 1000 {
		t.Fatalf("scanned %d keys, want 1000", n)
	}
}

func TestConcurrentGoroutines(t *testing.T) {
	db, err := Open(t.TempDir(), &Options{WriteBufferSize: 128 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				k := []byte(fmt.Sprintf("g%d-%05d", g, i))
				if err := db.Put(k, k, i%50 == 0); err != nil {
					t.Error(err)
					return
				}
				if v, err := db.Get(k); err != nil || !bytes.Equal(v, k) {
					t.Errorf("read-your-write failed for %s", k)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}
