// Package lsmdb is a cgo binding to LSMDB, the Rust LSM-tree storage engine
// in this repository. Build the static library first:
//
//	cargo build --release   # from the repository root
//
// It is written to be the storage layer under a Raft state machine: apply a
// committed log entry as one atomic Batch that also records the applied
// index, and serve consistent reads and Raft snapshots from a Snapshot.
package lsmdb

/*
#cgo CFLAGS: -I${SRCDIR}/../../include
#cgo LDFLAGS: ${SRCDIR}/../../target/release/liblsmdb.a -lpthread -ldl -lm
#include <stdlib.h>
#include "lsmdb.h"
*/
import "C"

import (
	"errors"
	"runtime"
	"unsafe"
)

// ErrNotFound is returned by Get when the key does not exist.
var ErrNotFound = errors.New("lsmdb: not found")

// Options configures Open. Zero fields take the engine defaults.
type Options struct {
	WriteBufferSize int
	MaxFileSize     int
	BlockCacheBytes int
	BloomBitsPerKey int
}

// DB is safe for concurrent use.
type DB struct{ c *C.lsmdb_t }

func takeErr(e *C.char) error {
	if e == nil {
		return nil
	}
	defer C.lsmdb_free(unsafe.Pointer(e))
	return errors.New(C.GoString(e))
}

// bytesPtr returns a C pointer to b's data without copying. cgo pins the
// memory for the duration of the call.
func bytesPtr(b []byte) *C.char {
	if len(b) == 0 {
		return nil
	}
	return (*C.char)(unsafe.Pointer(&b[0]))
}

func boolInt(b bool) C.int {
	if b {
		return 1
	}
	return 0
}

// Open opens (creating if needed) the database at path.
func Open(path string, o *Options) (*DB, error) {
	opts := C.lsmdb_options_default()
	if o != nil {
		if o.WriteBufferSize > 0 {
			opts.write_buffer_size = C.size_t(o.WriteBufferSize)
		}
		if o.MaxFileSize > 0 {
			opts.max_file_size = C.size_t(o.MaxFileSize)
		}
		if o.BlockCacheBytes > 0 {
			opts.block_cache_bytes = C.size_t(o.BlockCacheBytes)
		}
		if o.BloomBitsPerKey > 0 {
			opts.bloom_bits_per_key = C.int(o.BloomBitsPerKey)
		}
	}
	cpath := C.CString(path)
	defer C.free(unsafe.Pointer(cpath))
	var e *C.char
	db := C.lsmdb_open(cpath, &opts, &e)
	if err := takeErr(e); err != nil {
		return nil, err
	}
	return &DB{c: db}, nil
}

// Close releases the database. Close every Snapshot and Iterator first.
func (db *DB) Close() {
	if db.c != nil {
		C.lsmdb_close(db.c)
		db.c = nil
	}
}

// Put writes key=value. With sync, the WAL is fsynced before returning.
func (db *DB) Put(key, value []byte, sync bool) error {
	var e *C.char
	C.lsmdb_put(db.c, bytesPtr(key), C.size_t(len(key)), bytesPtr(value), C.size_t(len(value)), boolInt(sync), &e)
	return takeErr(e)
}

// Delete removes key (writes a tombstone).
func (db *DB) Delete(key []byte, sync bool) error {
	var e *C.char
	C.lsmdb_delete(db.c, bytesPtr(key), C.size_t(len(key)), boolInt(sync), &e)
	return takeErr(e)
}

// Get returns the current value of key, or ErrNotFound.
func (db *DB) Get(key []byte) ([]byte, error) { return db.get(nil, key) }

func (db *DB) get(snap *Snapshot, key []byte) ([]byte, error) {
	var e *C.char
	var n C.size_t
	var cs *C.lsmdb_snapshot_t
	if snap != nil {
		cs = snap.c
	}
	v := C.lsmdb_get(db.c, cs, bytesPtr(key), C.size_t(len(key)), &n, &e)
	if err := takeErr(e); err != nil {
		return nil, err
	}
	if v == nil {
		return nil, ErrNotFound
	}
	defer C.lsmdb_free(unsafe.Pointer(v))
	return C.GoBytes(unsafe.Pointer(v), C.int(n)), nil
}

// Flush writes the memtable to an SSTable and waits for it.
func (db *DB) Flush() error {
	var e *C.char
	C.lsmdb_flush(db.c, &e)
	return takeErr(e)
}

// CompactAll compacts every level into the last one and waits.
func (db *DB) CompactAll() error {
	var e *C.char
	C.lsmdb_compact_all(db.c, &e)
	return takeErr(e)
}

// LastSequence is the MVCC sequence number of the last acknowledged write.
func (db *DB) LastSequence() uint64 { return uint64(C.lsmdb_last_sequence(db.c)) }

// Batch is an atomic group of writes. Not safe for concurrent use.
type Batch struct{ c *C.lsmdb_writebatch_t }

func NewBatch() *Batch {
	b := &Batch{c: C.lsmdb_writebatch_create()}
	runtime.SetFinalizer(b, (*Batch).Close)
	return b
}

func (b *Batch) Put(key, value []byte) {
	C.lsmdb_writebatch_put(b.c, bytesPtr(key), C.size_t(len(key)), bytesPtr(value), C.size_t(len(value)))
}

func (b *Batch) Delete(key []byte) {
	C.lsmdb_writebatch_delete(b.c, bytesPtr(key), C.size_t(len(key)))
}

func (b *Batch) Len() int { return int(C.lsmdb_writebatch_count(b.c)) }

func (b *Batch) Clear() { C.lsmdb_writebatch_clear(b.c) }

func (b *Batch) Close() {
	if b.c != nil {
		C.lsmdb_writebatch_destroy(b.c)
		b.c = nil
	}
}

// Write applies the batch atomically.
func (db *DB) Write(b *Batch, sync bool) error {
	var e *C.char
	C.lsmdb_write(db.c, b.c, boolInt(sync), &e)
	return takeErr(e)
}

// Snapshot is a consistent, read-only view at one sequence number.
type Snapshot struct {
	db *DB
	c  *C.lsmdb_snapshot_t
}

func (db *DB) NewSnapshot() *Snapshot {
	return &Snapshot{db: db, c: C.lsmdb_snapshot_create(db.c)}
}

func (s *Snapshot) Sequence() uint64 { return uint64(C.lsmdb_snapshot_sequence(s.c)) }

func (s *Snapshot) Get(key []byte) ([]byte, error) { return s.db.get(s, key) }

func (s *Snapshot) Close() {
	if s.c != nil {
		C.lsmdb_snapshot_release(s.c)
		s.c = nil
	}
}

// Iterator walks keys in order. Not safe for concurrent use.
type Iterator struct{ c *C.lsmdb_iterator_t }

// NewIterator iterates the latest state (snap == nil) or a snapshot, stopping
// before upperBound when it is non-nil.
func (db *DB) NewIterator(snap *Snapshot, upperBound []byte) (*Iterator, error) {
	var cs *C.lsmdb_snapshot_t
	if snap != nil {
		cs = snap.c
	}
	var ub *C.char
	if upperBound != nil {
		ub = C.CString(string(upperBound))
		defer C.free(unsafe.Pointer(ub))
	}
	var e *C.char
	it := C.lsmdb_iterator_create(db.c, cs, ub, C.size_t(len(upperBound)), &e)
	if err := takeErr(e); err != nil {
		return nil, err
	}
	return &Iterator{c: it}, nil
}

func (it *Iterator) SeekToFirst()    { C.lsmdb_iter_seek_to_first(it.c) }
func (it *Iterator) Seek(key []byte) { C.lsmdb_iter_seek(it.c, bytesPtr(key), C.size_t(len(key))) }
func (it *Iterator) Valid() bool     { return C.lsmdb_iter_valid(it.c) != 0 }
func (it *Iterator) Next()           { C.lsmdb_iter_next(it.c) }

// Key returns a copy of the current key.
func (it *Iterator) Key() []byte {
	var n C.size_t
	p := C.lsmdb_iter_key(it.c, &n)
	return C.GoBytes(unsafe.Pointer(p), C.int(n))
}

// Value returns a copy of the current value.
func (it *Iterator) Value() []byte {
	var n C.size_t
	p := C.lsmdb_iter_value(it.c, &n)
	return C.GoBytes(unsafe.Pointer(p), C.int(n))
}

func (it *Iterator) Err() error {
	var e *C.char
	C.lsmdb_iter_status(it.c, &e)
	return takeErr(e)
}

func (it *Iterator) Close() {
	if it.c != nil {
		C.lsmdb_iterator_destroy(it.c)
		it.c = nil
	}
}
