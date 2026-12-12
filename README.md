# LSMDB

An embedded key-value storage engine built the way LevelDB and RocksDB are:
a log-structured merge tree with a write-ahead log, a skip-list memtable,
immutable SSTables, background leveled compaction, MVCC snapshots, and a C ABI
so it can sit under a Go service. Written from scratch in Rust (about 4,000
lines of engine code; the only runtime dependencies are `crc32fast` and
`arc-swap`).

It is built to be the storage layer for [RaftKV](#raftkv-integration): the
replicated, consensus-based database on top, with this engine as the disk
underneath.

```
cargo test --release          # 35 tests: unit, model, crash, SIGKILL, C ABI
cargo run --release --bin db_bench -- --num 1000000
```

## What it does

| Area | Implementation |
|---|---|
| Write-ahead log | Every write batch is appended to the WAL (CRC32-framed records) before it touches memory. `sync: true` fsyncs before the write is acknowledged. Concurrent writers are **group-committed**: one append and one fsync per group. |
| Memtable | A concurrent skip list: one writer, any number of **lock-free readers** (nodes are published with release stores and never freed while the memtable lives). |
| SSTables | Sorted, immutable files: 4 KB data blocks with **prefix-compressed keys** and restart points, an index block, a **per-file bloom filter** (10 bits/key, ~1% false positives), CRC on every block. |
| Compaction | One background thread flushes the frozen memtable to L0 and runs **leveled compaction** (L0 by file count, L1+ by size with a x10 multiplier; round-robin file choice per level; trivial moves). **Tombstones** and overwritten versions are dropped once no snapshot can see them and no deeper level holds the key. |
| Reads | Memtable, then the frozen memtable, then L0 newest to oldest, then one file per level. Bloom filters skip files; a sharded **LRU block cache** skips disk reads. |
| MVCC | Every entry carries a 56-bit sequence number. **Snapshots** pin a sequence number; **range iterators** (with optional upper bound) read a consistent view. |
| Concurrency | **Reads never take the write lock.** A reader loads the visible sequence number, then an atomically swapped `SuperVersion` (memtable + frozen memtable + file list), and works on that frozen view. Writes are serialised through the group-commit queue: lock-free reads, single serialised writer. |
| Durability | MANIFEST of version edits, `CURRENT` switched with write-temp + fsync + rename + directory fsync. New WAL and SSTable directory entries are fsynced before anything depends on them. |
| Crash safety | Proven by fault-injection tests that drop unsynced data on a simulated power cut (below), plus a real `SIGKILL` test. |
| Embedding | Rust API, C header (`include/lsmdb.h`), static and shared libraries, and a Go cgo binding (`go/lsmdb`). |

## Architecture

```
                 write(batch)                                   get(key) / iter()
                      │                                               │
          ┌───────────▼────────────┐                    load visible_seq (atomic)
          │ writer queue (leader   │                    load SuperVersion (ArcSwap)
          │ merges a group)        │                               │
          └───────────┬────────────┘                               │
                      │ 1 append + 1 fsync per group               │
                ┌─────▼─────┐                                      │
                │  WAL .log │                                      │
                └─────┬─────┘                                      │
                      ▼                                            ▼
   ┌──────────────────────────────────────────────────────────────────────────┐
   │ SuperVersion { mem: skip list ◄─ inserts │ imm: frozen skip list │ Version }│
   └──────────────────────────────────────────────────────────────────────────┘
                                      │ background thread: flush
                                      ▼
   L0  [sst][sst][sst][sst]    overlapping, newest first      ── 4 files → compact
   L1  [sst|sst|sst|sst|sst]   sorted, non-overlapping, 10 MB
   L2  [sst|sst|sst|...    ]   100 MB
   ...                          x10 per level, up to L6
   MANIFEST-n  ← version edits (files added / removed), fsynced before install
   CURRENT     ← names the live manifest, replaced atomically by rename
```

### On-disk formats

```
WAL / MANIFEST record : masked_crc32(len ++ payload):u32 | len:u32 | payload
Write batch           : seq:u64 | count:u32 | (0x01 key value | 0x00 key)*
Internal key          : user_key ++ (seq << 8 | type):u64   — sorts by key asc, seq desc
SSTable               : [data block + trailer]* [bloom block + trailer]
                        [index block + trailer] [footer: filter handle, index handle, magic]
Block entry           : shared:varint | unshared:varint | vlen:varint | key[shared..] | value
Block trailer         : compression type (0) | masked crc32
```

### Write path

1. The writer joins the queue. The head of the queue becomes the leader and
   merges the batches behind it (up to 1 MB, never mixing a synced write into
   an unsynced group).
2. The leader makes room: if the memtable is full it syncs the old WAL,
   creates and fsyncs a new WAL (and the directory), freezes the memtable and
   wakes the background thread. L0 at 8 files slows writers by 1 ms; at 12
   they wait.
3. The leader assigns sequence numbers, appends the group to the WAL (and
   fsyncs if any writer asked), inserts into the memtable **without holding
   the state lock**, then publishes the new visible sequence number and wakes
   the followers.

### Read path

`get` loads `visible_seq` and then the `SuperVersion`. Everything with a
sequence number at or below `visible_seq` is in that view, because a memtable
is only frozen by the next write leader, after the previous leader published
its sequence. The lookup key `(user_key, seq)` is sought in the memtable, the
frozen memtable, every L0 file whose range covers the key (newest first), and
then one file per deeper level (binary search on file ranges). Each SSTable
probe checks the bloom filter before touching the index.

Iterators merge all of those sources and hide entries newer than their
sequence, older versions of each key, and deleted keys. An iterator holds its
`SuperVersion`, so the files it reads are not deleted underneath it.

### Compaction

`score(L0) = files / 4`, `score(Ln) = bytes / (10 MB × 10^(n-1))`; the highest
score ≥ 1 is compacted. L0 compactions take every L0 file; deeper levels take
the next file after the level's round-robin pointer. Inputs from level n and
the overlapping files of n+1 are merged into new files of ~2 MB, cut only at
user-key boundaries so no key spans two files at one level. An entry is
dropped when a newer version of the same key is visible to the oldest live
snapshot, or when it is a tombstone at or below that snapshot and no deeper
level holds the key. A long compaction yields to a pending memtable flush so
writers do not stall behind it. Obsolete files are deleted only when no
version a reader still holds refers to them.

### Recovery

`CURRENT` → manifest → replay edits into a version. Every WAL at or after the
manifest's log number is replayed (stopping at a torn tail record) into
memtables that are written out as L0 tables. A fresh manifest with a snapshot
of the state is written and `CURRENT` is swapped to it. Unreferenced tables,
old WALs and old manifests are then deleted.

## Crash safety

`kill -9` alone proves less than it looks: data a process wrote but never
fsynced is still in the OS page cache, so it survives the kill. The main crash
suite therefore runs on **`FaultFs`** (`src/fs.rs`), an in-memory file system
that models a power cut:

* bytes appended but not fsynced are lost on crash (or, with torn writes on, a
  random prefix of them survives);
* file creates, renames and deletes are rolled back unless the directory was
  fsynced afterwards;
* `power_off_after(n)` makes the n-th next file-system operation and every
  later one fail, so the crash can land **inside** a WAL append, a flush, a
  compaction, or a manifest update, on the background thread or the writer.

| Test (`tests/crash.rs`) | What it checks |
|---|---|
| `crash_between_writes_keeps_exactly_acknowledged_writes` | 40 seeds × 4 crash/recover rounds of random puts, deletes and batches with `sync`: after every crash the database holds **exactly** the acknowledged writes. |
| `power_loss_mid_operation_recovers_acknowledged_writes` | 120 seeds × 3 rounds, power cut after a random number of fs ops: the state is the acknowledged writes, or those plus the one write in flight. |
| `repeated_crashes_during_heavy_compaction` | Same, with long runs that trigger many flushes and multi-level compactions before the cut. |
| `unsynced_writes_recover_to_a_prefix` | With `sync: false`, recovery yields the state after some prefix of the writes, at least up to the last synced one (no holes). |
| `tests/kill9.rs` | A child process writes and reports each acknowledged write; it is `SIGKILL`ed at random points over 6 rounds on real files; every acknowledged write survives and nothing past the in-flight one appears. |
| `tests/model.rs` | proptest: random puts, deletes, gets, range scans, flushes, full compactions, reopens and snapshot reads against a `BTreeMap`. |

**The tests have teeth.** `scripts/fsync_mutation_check.py` removes each
fsync in the engine one at a time and reruns the crash suite. Every removal is
caught:

```
remove WAL fsync on sync writes             -> CAUGHT (4 tests fail)
remove dir fsync after L0 flush             -> CAUGHT (4 tests fail)
remove old WAL fsync at memtable switch     -> CAUGHT (1 tests fail)
remove dir fsync after creating a WAL       -> CAUGHT (4 tests fail)
remove manifest fsync                       -> CAUGHT (4 tests fail)
remove dir fsync after compaction outputs   -> CAUGHT (4 tests fail)
remove SSTable fsync                        -> CAUGHT (4 tests fail)
```

## Benchmarks

`db_bench`-style workloads, run against RocksDB's own `db_bench` with the
same shape by `scripts/bench_compare.py`.

Machine: 4 vCPU Intel(R) Xeon(R) Processor @ 2.30GHz, 16 GB RAM, Linux 6.18.44-fc-v1607. Entries: 1,000,000 (16 B keys, 100 B values, no compression).

| workload | engine | ops/s | p50 µs | p99 µs | p99.9 µs | write amp (incl. WAL) | write amp (excl. WAL) |
|---|---|---:|---:|---:|---:|---:|---:|
| fillseq | LSMDB | 518,538 | 0.85 | 4.62 | 15.85 | 3.18 | 1.99 |
| fillseq | RocksDB 8.9.1 | 652,712 | 1.00 | 2.87 | 19.95 | 2.19 | 1.06 |
| fillrandom | LSMDB | 364,346 | 1.35 | 6.31 | 30.11 | 5.61 | 4.41 |
| fillrandom | RocksDB 8.9.1 | 389,798 | 1.82 | 5.22 | 33.31 | 5.27 | 4.14 |
| overwrite | LSMDB | 373,948 | 1.28 | 4.78 | 26.31 | 7.79 | 6.59 |
| overwrite | RocksDB 8.9.1 | 422,755 | 1.68 | 3.92 | 21.61 | 6.49 | 5.36 |
| readrandom | LSMDB | 467,667 | 2.57 | 4.09 | 38.40 | – | – |
| readrandom | RocksDB 8.9.1 | 335,901 | 2.39 | 5.17 | 49.32 | – | – |
| readseq | LSMDB | 5,708,896 | 0.07 | 2.28 | 3.50 | – | – |
| readseq | RocksDB 8.9.1 | 3,755,621 | 0.51 | 1.79 | 3.73 | – | – |
| fillsync | LSMDB | 10,348 | 92.35 | 147.72 | 538.67 | 2.21 | 1.01 |
| fillsync | RocksDB 8.9.1 | 11,680 | 83.34 | 163.73 | 480.00 | 1.80 | 0.67 |
| fillsync (8 threads) | LSMDB | 24,349 | 326.81 | 552.43 | 694.24 | 2.08 | 1.01 |
| fillsync (8 threads) | RocksDB 8.9.1 | 36,891 | 210.85 | 377.26 | 1750.00 | 1.19 | 0.13 |

LSMDB `readrandom` read amplification: 1.45 SSTables checked per lookup, 0.81
of them skipped by the bloom filter, 0.574 blocks read from the file system
per lookup (10.6% block-cache hit rate with an 8 MB cache over ~80 MB of
tables). Random fills leave about 632k distinct keys, so about 37% of
`readrandom` lookups are misses, for both engines.

Full output: [`docs/bench-1m-raw.txt`](docs/bench-1m-raw.txt), machine-readable:
[`docs/bench-1m.json`](docs/bench-1m.json).


How to read this:

* **Same tree shape for both engines:** 16 B keys, 100 B values, no
  compression, 4 MB write buffer, 2 MB target files, 10 MB L1, ×10 per level,
  L0 triggers 4/8/12, 10-bit bloom filters, 8 MB block cache. RocksDB runs with
  `level_compaction_dynamic_level_bytes=false` (classic leveled sizing) and
  `max_background_jobs=2`; LSMDB uses one background thread.
* **Write amplification** = (WAL + flush + compaction bytes written) ÷ key+value
  bytes written by the benchmark, measured after flushing the memtable and
  waiting for compactions to finish. "Excl. WAL" is the flush + compaction
  part. RocksDB's numbers come from its `--statistics` counters; its timings
  come from a second run without `--statistics`, which would otherwise slow it.
* **This is not a claim that LSMDB is faster than RocksDB.** At one million
  entries (~110 MB) the whole database fits in the OS page cache, so these
  runs measure CPU paths, not disk. LSMDB does much less per operation: no
  compression, no statistics, no column families, no rate limiting, no
  write-stall controller, no pipelined or parallel compaction, and one
  background thread. RocksDB's advantages (parallel compaction, compression,
  direct I/O, partitioned filters, much better behaviour on large datasets and
  slow disks) do not show up at this size. Read the latency and
  amplification columns as "the design works and its costs are in the
  expected range", and the throughput columns with that caveat.
* `fillsync` writes 1% of the entries with an fsync per write; with 8
  threads, group commit lets one fsync cover many writers.
* Read amplification for `readrandom` is printed by `db_bench` (SSTables
  checked per lookup, lookups answered by bloom filters, blocks read from
  disk per lookup).

Reproduce:

```
sudo apt-get install rocksdb-tools     # provides RocksDB's db_bench (8.9.1 on Ubuntu 24.04)
cargo build --release
python3 scripts/bench_compare.py --num 1000000 --out results.md
```

## Using it

### Rust

```rust
use lsmdb::{Db, Options, ReadOptions, WriteBatch, WriteOptions};

let db = Db::open("/tmp/mydb", Options::default())?;
db.put(b"user/1", b"alice")?;

let mut batch = WriteBatch::new();
batch.put(b"user/2", b"bob");
batch.delete(b"user/1");
db.write(batch, WriteOptions { sync: true })?;   // atomic, durable on return

let snap = db.snapshot();                         // frozen view
let mut it = db.iter(ReadOptions {
    snapshot: Some(snap),
    upper_bound: Some(b"user0".to_vec()),
})?;
it.seek(b"user/");
while it.valid() {
    println!("{:?} = {:?}", it.key(), it.value());
    it.next();
}
```

### C

See `include/lsmdb.h` and `examples/c/example.c` (`make -C examples/c run`).
Errors come back through `char **errptr`; buffers are freed with `lsmdb_free`.

### Go

```go
import "github.com/Madhavan20906/lsmdb/go/lsmdb"

db, _ := lsmdb.Open("/tmp/mydb", nil)
defer db.Close()
b := lsmdb.NewBatch()
b.Put([]byte("k"), []byte("v"))
db.Write(b, true)
v, err := db.Get([]byte("k"))
```

Build the static library first (`cargo build --release`); the binding links
`target/release/liblsmdb.a`. `cd go && go test ./...` runs its tests.

## RaftKV integration

RaftKV (Go, Raft-replicated, sharded) needs three things from its storage
layer, and the C ABI gives each of them directly:

1. **Atomic, idempotent apply.** Each committed Raft entry is applied as one
   `WriteBatch` that writes the user's change *and* the key
   `raft/applied_index`. After a crash the state machine and the applied index
   can never disagree, so replaying the Raft log from `applied_index + 1` is
   safe. `go/lsmdb/lsmdb_test.go` (`TestRaftStyleApplyAndReopen`) does this.
2. **Durability where Raft needs it.** The Raft log's own fsync is what makes
   an entry committed; the state machine can then apply with `sync: false`
   and rely on log replay, or with `sync: true` to shorten replay.
3. **Snapshots for log compaction and new replicas.** An LSMDB snapshot plus a
   range iterator over the shard's key range streams a consistent image while
   writes continue; it carries the `applied_index` it was taken at.

The cost of crossing cgo (~100 ns per call) is small next to a Raft round
trip. Shards can map to key prefixes in one LSMDB instance or to one instance
per shard.

## Layout

```
src/
  db.rs           open/recover, write path (group commit), reads, background work, iterator
  version.rs      Version, VersionEdit, MANIFEST, compaction picking, level iterator
  table.rs        SSTable builder/reader/iterator      block.rs   prefix-compressed blocks
  skiplist.rs     concurrent skip list                memtable.rs
  log.rs          WAL/manifest record log             batch.rs   write batches
  bloom.rs        bloom filter                        cache.rs   sharded LRU block cache
  fs.rs           FileSystem trait, PosixFs, FaultFs  key.rs     internal keys
  capi.rs         C ABI                               stats.rs   amplification counters
  bin/db_bench.rs benchmark driver                    bin/crash_writer.rs  SIGKILL test helper
include/lsmdb.h   C header
go/lsmdb/         Go cgo binding and tests
tests/            db_basic, model (proptest), crash (FaultFs), kill9, capi
scripts/          bench_compare.py, fsync_mutation_check.py
```

## Tests

```
make test                               # cargo tests, C example, Go tests
cargo test --release                    # Rust tests only
python3 scripts/fsync_mutation_check.py # shows each fsync is covered by a test
```

## Limitations

These are deliberate scope cuts, not hidden bugs:

* No compression; blocks are stored raw.
* Forward iteration only (no `prev`).
* One background thread does both flushes and compactions (a long compaction
  does yield to a pending flush). No subcompactions.
* Open tables are cached without a limit (no `max_open_files`).
* The manifest is rewritten on every open rather than reused.
* Writes are serialised; only reads are lock-free. The table and block caches
  use short, sharded mutexes.
* No range deletes, merge operators, column families, TTL or checkpoints.
* A non-tail corrupt WAL record ends replay of that log; there is no
  paranoid mode that reports it as an error.
* Benchmarks so far are single-node and in-page-cache (see above).

## License

MIT
