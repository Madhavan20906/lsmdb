//! The database: write path, read path, background flush and compaction,
//! snapshots, iterators and crash recovery.
//!
//! Concurrency model
//! -----------------
//! * **Writes** are serialised. Concurrent `write` calls queue up; the writer
//!   at the head of the queue becomes the *leader*, merges the batches queued
//!   behind it into one group, appends the group to the WAL with a single
//!   `fsync` (group commit), inserts it into the memtable, and wakes the others.
//! * **Reads never take the write lock.** The memtable, the immutable memtable
//!   and the current [`Version`] are bundled in a [`SuperVersion`] published
//!   through an atomic pointer (`ArcSwap`). A reader loads the visible sequence
//!   number, then the super-version, and works on that frozen view; the skip
//!   list supports readers concurrent with its single writer. The only locks a
//!   read can touch are short, sharded mutexes inside the table and block caches.
//! * **One background thread** flushes the immutable memtable to a level-0
//!   SSTable and runs leveled compactions. It holds the state mutex only to
//!   pick work and to install results, never while doing I/O on table data.

use crate::batch::WriteBatch;
use crate::cache::BlockCache;
use crate::error::{Error, Result};
use crate::fs::{FileSystem, PosixFs};
use crate::iter::{BoxIter, InternalIterator, MergingIterator};
use crate::key::{self, SequenceNumber, ValueType};
use crate::log::{read_log, LogWriter};
use crate::memtable::{Lookup, MemTable};
use crate::stats::{Stats, StatsSnapshot};
use crate::table::{TableBuilder, TableOptions};
use crate::table_cache::{table_file_name, TableCache};
use crate::version::{
    Compaction, FileMeta, LevelOptions, Version, VersionEdit, VersionSet, NUM_LEVELS,
};
use arc_swap::ArcSwap;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::Duration;

/// Tuning knobs. The defaults follow LevelDB.
#[derive(Clone)]
pub struct Options {
    pub create_if_missing: bool,
    pub error_if_exists: bool,
    /// Memtable size before it is frozen and flushed.
    pub write_buffer_size: usize,
    /// Target size of SSTables written by compaction.
    pub max_file_size: u64,
    pub block_size: usize,
    pub block_restart_interval: usize,
    pub bloom_bits_per_key: usize,
    /// Bytes of decoded blocks to cache; 0 disables the cache.
    pub block_cache_bytes: usize,
    pub l0_compaction_trigger: usize,
    pub l0_slowdown_trigger: usize,
    pub l0_stop_trigger: usize,
    pub l1_max_bytes: u64,
    pub level_multiplier: u64,
    pub fs: Arc<dyn FileSystem>,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            create_if_missing: true,
            error_if_exists: false,
            write_buffer_size: 4 << 20,
            max_file_size: 2 << 20,
            block_size: 4096,
            block_restart_interval: 16,
            bloom_bits_per_key: 10,
            block_cache_bytes: 8 << 20,
            l0_compaction_trigger: 4,
            l0_slowdown_trigger: 8,
            l0_stop_trigger: 12,
            l1_max_bytes: 10 << 20,
            level_multiplier: 10,
            fs: Arc::new(PosixFs),
        }
    }
}

#[derive(Clone, Copy, Default)]
pub struct WriteOptions {
    /// fsync the WAL before acknowledging. Without it a write survives a
    /// process crash but may be lost on power failure.
    pub sync: bool,
}

#[derive(Clone, Default)]
pub struct ReadOptions {
    /// Read as of this snapshot instead of the latest state.
    pub snapshot: Option<Snapshot>,
    /// Iterators stop before the first key >= this bound.
    pub upper_bound: Option<Vec<u8>>,
}

pub fn log_file_name(dir: &Path, number: u64) -> PathBuf {
    dir.join(format!("{number:06}.log"))
}

enum FileKind {
    Log(u64),
    Table(u64),
    Manifest(u64),
}

fn parse_file_name(name: &str) -> Option<FileKind> {
    if let Some(n) = name.strip_suffix(".log") {
        return n.parse().ok().map(FileKind::Log);
    }
    if let Some(n) = name.strip_suffix(".sst") {
        return n.parse().ok().map(FileKind::Table);
    }
    if let Some(n) = name.strip_prefix("MANIFEST-") {
        return n.parse().ok().map(FileKind::Manifest);
    }
    None
}

// ---------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------

type SnapshotList = Mutex<BTreeMap<SequenceNumber, usize>>;

/// A consistent point-in-time view. Compaction keeps every version a live
/// snapshot can see. Dropping the handle releases it.
pub struct Snapshot {
    seq: SequenceNumber,
    list: Arc<SnapshotList>,
}

impl Snapshot {
    pub fn sequence(&self) -> SequenceNumber {
        self.seq
    }
}

impl Clone for Snapshot {
    fn clone(&self) -> Self {
        *self.list.lock().unwrap().entry(self.seq).or_insert(0) += 1;
        Snapshot {
            seq: self.seq,
            list: self.list.clone(),
        }
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        let mut l = self.list.lock().unwrap();
        if let Some(c) = l.get_mut(&self.seq) {
            *c -= 1;
            if *c == 0 {
                l.remove(&self.seq);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Shared state
// ---------------------------------------------------------------------------

/// What a reader needs, frozen together.
pub struct SuperVersion {
    mem: Arc<MemTable>,
    imm: Option<Arc<MemTable>>,
    version: Arc<Version>,
}

struct State {
    versions: VersionSet,
    mem: Arc<MemTable>,
    imm: Option<Arc<MemTable>>,
    /// `None` while the write leader is appending to it without the lock.
    wal: Option<LogWriter>,
    wal_number: u64,
    /// Table numbers being written that are not yet in any version.
    pending_outputs: HashSet<u64>,
    bg_error: Option<Error>,
    shutting_down: bool,
    manual_compaction: bool,
}

struct WriterSlot {
    batch: Mutex<Option<WriteBatch>>,
    sync: bool,
    force_switch: bool,
    result: Mutex<Option<Result<()>>>,
}

struct Inner {
    dir: PathBuf,
    fs: Arc<dyn FileSystem>,
    opts: Options,
    stats: Arc<Stats>,
    block_cache: Option<Arc<BlockCache>>,
    tables: Arc<TableCache>,
    sv: ArcSwap<SuperVersion>,
    /// Highest sequence number whose write is fully in the memtable.
    visible_seq: AtomicU64,
    state: Mutex<State>,
    /// Signalled whenever background work finishes or is requested.
    bg_cv: Condvar,
    writers: Mutex<VecDeque<Arc<WriterSlot>>>,
    writers_cv: Condvar,
    snapshots: Arc<SnapshotList>,
}

/// An embedded LSM-tree key-value store.
pub struct Db {
    inner: Arc<Inner>,
    bg: Option<JoinHandle<()>>,
    _lock: Box<dyn Send + Sync>,
}

impl Db {
    pub fn open(path: impl AsRef<Path>, opts: Options) -> Result<Db> {
        let dir = path.as_ref().to_path_buf();
        let fs = opts.fs.clone();
        fs.create_dir_all(&dir)?;
        let lock = fs.lock(&dir.join("LOCK"))?;
        let stats = Arc::new(Stats::default());
        let block_cache =
            (opts.block_cache_bytes > 0).then(|| Arc::new(BlockCache::new(opts.block_cache_bytes)));
        let tables = Arc::new(TableCache::new(
            dir.clone(),
            fs.clone(),
            block_cache.clone(),
            stats.clone(),
        ));
        let level_opts = LevelOptions {
            l0_compaction_trigger: opts.l0_compaction_trigger,
            l1_max_bytes: opts.l1_max_bytes,
            level_multiplier: opts.level_multiplier,
        };
        let mut versions = VersionSet::new(dir.clone(), fs.clone(), level_opts);
        let exists = versions.recover()?;
        if exists && opts.error_if_exists {
            return Err(Error::InvalidArgument(format!(
                "{} already exists",
                dir.display()
            )));
        }
        if !exists && !opts.create_if_missing {
            return Err(Error::InvalidArgument(format!(
                "{} does not exist",
                dir.display()
            )));
        }

        let table_opts = TableOptions {
            block_size: opts.block_size,
            restart_interval: opts.block_restart_interval,
            bloom_bits_per_key: opts.bloom_bits_per_key,
        };
        let recovery_edit = recover_logs(&dir, &*fs, &opts, table_opts, &mut versions, &stats)?;
        let wal_number = versions.new_file_number();
        let mut wal_file = fs.create(&log_file_name(&dir, wal_number))?;
        wal_file.sync()?;
        let mut edit = recovery_edit;
        edit.log_number = Some(wal_number);
        versions.apply_recovered(&edit)?;
        // Writes CURRENT atomically and syncs the directory, which also makes
        // the new WAL's directory entry durable.
        versions.write_new_manifest()?;

        let mem = Arc::new(MemTable::new());
        let sv = SuperVersion {
            mem: mem.clone(),
            imm: None,
            version: versions.current(),
        };
        let last_seq = versions.last_sequence;
        let inner = Arc::new(Inner {
            dir,
            fs,
            opts,
            stats,
            block_cache,
            tables,
            sv: ArcSwap::from_pointee(sv),
            visible_seq: AtomicU64::new(last_seq),
            state: Mutex::new(State {
                versions,
                mem,
                imm: None,
                wal: Some(LogWriter::new(wal_file)),
                wal_number,
                pending_outputs: HashSet::new(),
                bg_error: None,
                shutting_down: false,
                manual_compaction: false,
            }),
            bg_cv: Condvar::new(),
            writers: Mutex::new(VecDeque::new()),
            writers_cv: Condvar::new(),
            snapshots: Arc::new(Mutex::new(BTreeMap::new())),
        });
        {
            let mut st = inner.state.lock().unwrap();
            inner.delete_obsolete_files(&mut st);
        }
        let bg = {
            let inner = inner.clone();
            std::thread::Builder::new()
                .name("lsmdb-bg".into())
                .spawn(move || inner.background_loop())?
        };
        Ok(Db {
            inner,
            bg: Some(bg),
            _lock: lock,
        })
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let mut b = WriteBatch::new();
        b.put(key, value);
        self.write(b, WriteOptions::default())
    }

    pub fn put_sync(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let mut b = WriteBatch::new();
        b.put(key, value);
        self.write(b, WriteOptions { sync: true })
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        let mut b = WriteBatch::new();
        b.delete(key);
        self.write(b, WriteOptions::default())
    }

    /// Applies `batch` atomically.
    pub fn write(&self, batch: WriteBatch, opts: WriteOptions) -> Result<()> {
        self.inner.write(Some(batch), opts.sync, false)
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let seq = self.inner.visible_seq.load(Ordering::Acquire);
        self.inner.get(key, seq)
    }

    pub fn get_with(&self, key: &[u8], opts: &ReadOptions) -> Result<Option<Vec<u8>>> {
        let seq = match &opts.snapshot {
            Some(s) => s.seq,
            None => self.inner.visible_seq.load(Ordering::Acquire),
        };
        self.inner.get(key, seq)
    }

    pub fn snapshot(&self) -> Snapshot {
        let mut l = self.inner.snapshots.lock().unwrap();
        let seq = self.inner.visible_seq.load(Ordering::Acquire);
        *l.entry(seq).or_insert(0) += 1;
        Snapshot {
            seq,
            list: self.inner.snapshots.clone(),
        }
    }

    /// A forward iterator over live keys, as of the snapshot in `opts` or now.
    pub fn iter(&self, opts: ReadOptions) -> Result<DbIterator> {
        let seq = match &opts.snapshot {
            Some(s) => s.seq,
            None => self.inner.visible_seq.load(Ordering::Acquire),
        };
        let sv = self.inner.sv.load_full();
        let mut children: Vec<BoxIter> = vec![Box::new(sv.mem.iter())];
        if let Some(imm) = &sv.imm {
            children.push(Box::new(imm.iter()));
        }
        children.extend(sv.version.iterators(&self.inner.tables)?);
        Ok(DbIterator {
            inner: MergingIterator::new(children),
            seq,
            upper_bound: opts.upper_bound,
            key: Vec::new(),
            value: Vec::new(),
            valid: false,
            _sv: sv,
            _snapshot: opts.snapshot,
        })
    }

    /// Freezes the memtable and waits until it is on disk as an SSTable.
    pub fn flush(&self) -> Result<()> {
        self.inner.write(None, false, true)?;
        let mut st = self.inner.state.lock().unwrap();
        while st.imm.is_some() && st.bg_error.is_none() {
            st = self.inner.bg_cv.wait(st).unwrap();
        }
        st.bg_error.clone().map_or(Ok(()), Err)
    }

    /// Flushes, then compacts every level down into the last one.
    pub fn compact_all(&self) -> Result<()> {
        self.flush()?;
        let mut st = self.inner.state.lock().unwrap();
        st.manual_compaction = true;
        self.inner.bg_cv.notify_all();
        while st.manual_compaction && st.bg_error.is_none() {
            st = self.inner.bg_cv.wait(st).unwrap();
        }
        st.bg_error.clone().map_or(Ok(()), Err)
    }

    /// Blocks until no flush or automatic compaction is pending.
    pub fn wait_for_compactions(&self) -> Result<()> {
        let mut st = self.inner.state.lock().unwrap();
        while st.bg_error.is_none() && (st.imm.is_some() || st.versions.needs_compaction()) {
            st = self.inner.bg_cv.wait(st).unwrap();
        }
        st.bg_error.clone().map_or(Ok(()), Err)
    }

    pub fn stats(&self) -> StatsSnapshot {
        let mut s = self.inner.stats.snapshot();
        if let Some(c) = &self.inner.block_cache {
            s.cache_hits = c.hits();
            s.cache_misses = c.misses();
        }
        s
    }

    /// (file count, bytes) for each level.
    pub fn level_summary(&self) -> Vec<(usize, u64)> {
        let v = self.inner.sv.load().version.clone();
        (0..NUM_LEVELS)
            .map(|l| (v.num_files(l), v.level_bytes(l)))
            .collect()
    }

    /// Bytes of all live SSTables.
    pub fn sst_bytes(&self) -> u64 {
        self.level_summary().iter().map(|l| l.1).sum()
    }

    pub fn last_sequence(&self) -> SequenceNumber {
        self.inner.visible_seq.load(Ordering::Acquire)
    }
}

impl Drop for Db {
    /// Stops the background thread. No flush happens: the WAL already holds
    /// everything, which is exactly the state a crash would leave.
    fn drop(&mut self) {
        {
            let mut st = self.inner.state.lock().unwrap();
            st.shutting_down = true;
            self.inner.bg_cv.notify_all();
        }
        if let Some(h) = self.bg.take() {
            let _ = h.join();
        }
        let mut st = self.inner.state.lock().unwrap();
        if let Some(w) = st.wal.as_mut() {
            let _ = w.sync();
        }
    }
}

// ---------------------------------------------------------------------------
// Recovery
// ---------------------------------------------------------------------------

/// Replays every WAL at or after the manifest's log number into memtables and
/// writes them out as level-0 tables. Returns the edit adding those tables.
fn recover_logs(
    dir: &Path,
    fs: &dyn FileSystem,
    opts: &Options,
    table_opts: TableOptions,
    versions: &mut VersionSet,
    stats: &Arc<Stats>,
) -> Result<VersionEdit> {
    let mut logs: Vec<u64> = fs
        .list(dir)?
        .iter()
        .filter_map(|n| match parse_file_name(n) {
            Some(FileKind::Log(x)) if x >= versions.log_number => Some(x),
            _ => None,
        })
        .collect();
    logs.sort();
    let mut edit = VersionEdit::default();
    let mut max_seq = versions.last_sequence;
    let mut mem = Arc::new(MemTable::new());
    if let Some(&newest) = logs.last() {
        versions.next_file_number = versions.next_file_number.max(newest + 1);
    }
    for &log in &logs {
        let contents = read_log(fs, &log_file_name(dir, log))?;
        for rec in &contents.records {
            let batch = WriteBatch::from_data(rec)?;
            batch.for_each(|seq, t, k, v| {
                mem.add(seq, t, k, v);
                max_seq = max_seq.max(seq);
            })?;
            if mem.approximate_memory() >= opts.write_buffer_size {
                let n = versions.new_file_number();
                if let Some(f) = write_level0_table(dir, fs, &mem, n, table_opts, stats)? {
                    edit.added.push((0, f));
                }
                mem = Arc::new(MemTable::new());
            }
        }
    }
    if !mem.is_empty() {
        let n = versions.new_file_number();
        if let Some(f) = write_level0_table(dir, fs, &mem, n, table_opts, stats)? {
            edit.added.push((0, f));
        }
    }
    versions.last_sequence = max_seq;
    Ok(edit)
}

/// Writes a memtable as an SSTable and makes it durable (data and directory
/// entry). Returns `None` for an empty memtable.
fn write_level0_table(
    dir: &Path,
    fs: &dyn FileSystem,
    mem: &Arc<MemTable>,
    number: u64,
    table_opts: TableOptions,
    stats: &Stats,
) -> Result<Option<FileMeta>> {
    let mut it = mem.iter();
    it.seek_to_first();
    if !it.valid() {
        return Ok(None);
    }
    let path = table_file_name(dir, number);
    let mut b = TableBuilder::new(fs.create(&path)?, table_opts);
    let smallest = it.key().to_vec();
    let mut largest = Vec::new();
    while it.valid() {
        b.add(it.key(), it.value())?;
        largest.clear();
        largest.extend_from_slice(it.key());
        it.next();
    }
    let size = b.finish()?;
    fs.sync_dir(dir)?;
    Stats::add(&stats.flush_bytes_written, size);
    Stats::add(&stats.flushes, 1);
    Ok(Some(FileMeta {
        number,
        size,
        smallest,
        largest,
    }))
}

// ---------------------------------------------------------------------------
// Inner: writes, reads, background work
// ---------------------------------------------------------------------------

const MAX_GROUP_BYTES: usize = 1 << 20;

impl Inner {
    fn table_opts(&self) -> TableOptions {
        TableOptions {
            block_size: self.opts.block_size,
            restart_interval: self.opts.block_restart_interval,
            bloom_bits_per_key: self.opts.bloom_bits_per_key,
        }
    }

    fn publish(&self, st: &State) {
        self.sv.store(Arc::new(SuperVersion {
            mem: st.mem.clone(),
            imm: st.imm.clone(),
            version: st.versions.current(),
        }));
    }

    fn set_bg_error(&self, st: &mut State, e: Error) {
        if st.bg_error.is_none() {
            st.bg_error = Some(e);
        }
        self.bg_cv.notify_all();
    }

    // ----- write path ------------------------------------------------------

    fn write(&self, batch: Option<WriteBatch>, sync: bool, force_switch: bool) -> Result<()> {
        let slot = Arc::new(WriterSlot {
            batch: Mutex::new(batch),
            sync,
            force_switch,
            result: Mutex::new(None),
        });
        let mut q = self.writers.lock().unwrap();
        q.push_back(slot.clone());
        loop {
            if let Some(r) = slot.result.lock().unwrap().take() {
                return r;
            }
            if Arc::ptr_eq(q.front().unwrap(), &slot) {
                break;
            }
            q = self.writers_cv.wait(q).unwrap();
        }

        // We are the leader: gather followers into one group.
        let mut merged = slot.batch.lock().unwrap().take();
        let mut group = 1;
        if let Some(m) = merged.as_mut() {
            let limit = if m.approximate_size() <= 128 << 10 {
                m.approximate_size() + (128 << 10)
            } else {
                MAX_GROUP_BYTES
            };
            for w in q.iter().skip(1) {
                if w.force_switch || (w.sync && !sync) {
                    break;
                }
                let mut wb = w.batch.lock().unwrap();
                let Some(b) = wb.as_ref() else { break };
                if m.approximate_size() + b.approximate_size() > limit {
                    break;
                }
                m.append(b);
                *wb = None;
                group += 1;
            }
        }
        drop(q);

        let r = self.write_group(merged, sync, force_switch);

        let mut q = self.writers.lock().unwrap();
        for i in 0..group {
            let w = q.pop_front().unwrap();
            if i > 0 {
                *w.result.lock().unwrap() = Some(r.clone());
            }
        }
        self.writers_cv.notify_all();
        r
    }

    fn write_group(&self, batch: Option<WriteBatch>, sync: bool, force_switch: bool) -> Result<()> {
        let mut st = self.state.lock().unwrap();
        st = self.make_room(st, force_switch)?;
        let Some(mut batch) = batch else {
            return Ok(());
        };
        if batch.is_empty() {
            return Ok(());
        }
        let first = st.versions.last_sequence + 1;
        batch.set_sequence(first);
        let last = first + batch.count() as u64 - 1;
        st.versions.last_sequence = last;
        let mut wal = st.wal.take().expect("leader owns the WAL");
        let mem = st.mem.clone();
        drop(st);

        // Only the leader runs here; the background thread can take the state
        // lock meanwhile (e.g. to install a compaction).
        let mut r = wal.add_record(batch.data());
        if r.is_ok() && sync {
            r = wal.sync();
        }
        Stats::add(&self.stats.wal_bytes_written, batch.data().len() as u64 + 8);
        if r.is_ok() {
            let mut user_bytes = 0u64;
            r = batch.for_each(|seq, t, k, v| {
                mem.add(seq, t, k, v);
                user_bytes += (k.len() + v.len()) as u64;
            });
            Stats::add(&self.stats.user_bytes_written, user_bytes);
        }
        let mut st = self.state.lock().unwrap();
        st.wal = Some(wal);
        match r {
            Ok(()) => {
                self.visible_seq.store(last, Ordering::Release);
                Ok(())
            }
            Err(e) => {
                // The WAL may hold a partial record; refuse further writes.
                self.set_bg_error(&mut st, e.clone());
                Err(e)
            }
        }
    }

    /// Ensures the memtable has space, freezing it (and switching WALs) when
    /// full and throttling writers when level 0 is backed up.
    fn make_room<'a>(
        &'a self,
        mut st: MutexGuard<'a, State>,
        force: bool,
    ) -> Result<MutexGuard<'a, State>> {
        let mut allow_delay = !force;
        let mut force = force;
        loop {
            if let Some(e) = &st.bg_error {
                return Err(e.clone());
            }
            if st.shutting_down {
                return Err(Error::Closed);
            }
            let l0 = st.versions.current().num_files(0);
            if allow_delay && l0 >= self.opts.l0_slowdown_trigger {
                // Spread the stall over many writes instead of one long wait.
                drop(st);
                Stats::add(&self.stats.write_stalls, 1);
                std::thread::sleep(Duration::from_millis(1));
                allow_delay = false;
                st = self.state.lock().unwrap();
            } else if !force && st.mem.approximate_memory() < self.opts.write_buffer_size {
                return Ok(st);
            } else if st.imm.is_some() || l0 >= self.opts.l0_stop_trigger {
                // Previous memtable still flushing, or too many L0 files.
                Stats::add(&self.stats.write_stalls, 1);
                st = self.bg_cv.wait(st).unwrap();
            } else {
                if force && st.mem.is_empty() {
                    return Ok(st);
                }
                self.switch_memtable(&mut st)?;
                force = false;
            }
        }
    }

    fn switch_memtable(&self, st: &mut State) -> Result<()> {
        let number = st.versions.new_file_number();
        let r = (|| -> Result<LogWriter> {
            // Sync the old WAL so a later synced write can never be recovered
            // while an earlier unsynced one is lost (keeps recovery a prefix).
            st.wal.as_mut().unwrap().sync()?;
            let mut f = self.fs.create(&log_file_name(&self.dir, number))?;
            f.sync()?;
            self.fs.sync_dir(&self.dir)?;
            Ok(LogWriter::new(f))
        })();
        let new_wal = match r {
            Ok(w) => w,
            Err(e) => {
                self.set_bg_error(st, e.clone());
                return Err(e);
            }
        };
        st.wal = Some(new_wal);
        st.wal_number = number;
        let old = std::mem::replace(&mut st.mem, Arc::new(MemTable::new()));
        st.imm = Some(old);
        self.publish(st);
        self.bg_cv.notify_all();
        Ok(())
    }

    // ----- read path -------------------------------------------------------

    fn get(&self, user_key: &[u8], seq: SequenceNumber) -> Result<Option<Vec<u8>>> {
        Stats::add(&self.stats.gets, 1);
        // `seq` was loaded before the super-version, so everything at or
        // below it is in this view (see module docs).
        let sv = self.sv.load_full();
        let mut r = sv.mem.get(user_key, seq);
        if r == Lookup::NotFound {
            if let Some(imm) = &sv.imm {
                r = imm.get(user_key, seq);
            }
        }
        if r == Lookup::NotFound {
            r = sv
                .version
                .get(&key::lookup_key(user_key, seq), &self.tables)?;
        }
        Ok(match r {
            Lookup::Found(v) => Some(v),
            _ => None,
        })
    }

    // ----- background work -------------------------------------------------

    fn background_loop(&self) {
        let mut st = self.state.lock().unwrap();
        loop {
            while !st.shutting_down
                && (st.bg_error.is_some()
                    || !(st.imm.is_some()
                        || st.manual_compaction
                        || st.versions.needs_compaction()))
            {
                st = self.bg_cv.wait(st).unwrap();
            }
            if st.shutting_down {
                return;
            }
            let r = if st.imm.is_some() {
                drop(st);
                self.flush_imm()
            } else if st.manual_compaction {
                drop(st);
                self.run_manual_compaction()
            } else {
                let c = st.versions.pick_compaction();
                drop(st);
                match c {
                    Some(c) => self.run_compaction(c),
                    None => Ok(()),
                }
            };
            st = self.state.lock().unwrap();
            if let Err(e) = r {
                self.set_bg_error(&mut st, e);
            }
            self.bg_cv.notify_all();
        }
    }

    /// Writes the immutable memtable to level 0 and installs it.
    fn flush_imm(&self) -> Result<()> {
        let (imm, number, log_number) = {
            let mut st = self.state.lock().unwrap();
            let Some(imm) = st.imm.clone() else {
                return Ok(());
            };
            let n = st.versions.new_file_number();
            st.pending_outputs.insert(n);
            (imm, n, st.wal_number)
        };
        let r = write_level0_table(
            &self.dir,
            &*self.fs,
            &imm,
            number,
            self.table_opts(),
            &self.stats,
        );
        let mut st = self.state.lock().unwrap();
        st.pending_outputs.remove(&number);
        let meta = r?;
        let mut edit = VersionEdit {
            log_number: Some(log_number),
            ..Default::default()
        };
        if let Some(m) = meta {
            edit.added.push((0, m));
        }
        st.versions.log_and_apply(edit)?;
        st.imm = None;
        self.publish(&st);
        self.delete_obsolete_files(&mut st);
        self.bg_cv.notify_all();
        Ok(())
    }

    fn run_manual_compaction(&self) -> Result<()> {
        for level in 0..NUM_LEVELS - 1 {
            loop {
                let c = {
                    let st = self.state.lock().unwrap();
                    if st.shutting_down {
                        return Ok(());
                    }
                    st.versions.manual_compaction(level)
                };
                match c {
                    Some(c) => self.run_compaction(c)?,
                    None => break,
                }
            }
        }
        let mut st = self.state.lock().unwrap();
        st.manual_compaction = false;
        self.bg_cv.notify_all();
        Ok(())
    }

    fn smallest_snapshot(&self) -> SequenceNumber {
        let l = self.snapshots.lock().unwrap();
        let now = self.visible_seq.load(Ordering::Acquire);
        l.keys().next().copied().map_or(now, |s| s.min(now))
    }

    fn run_compaction(&self, c: Compaction) -> Result<()> {
        let out_level = c.level + 1;
        if c.is_trivial_move() {
            let f = &c.inputs[0][0];
            let edit = VersionEdit {
                deleted: vec![(c.level, f.number)],
                added: vec![(out_level, (**f).clone())],
                ..Default::default()
            };
            let mut st = self.state.lock().unwrap();
            st.versions.log_and_apply(edit)?;
            Stats::add(&self.stats.trivial_moves, 1);
            self.publish(&st);
            return Ok(());
        }

        let smallest_snapshot = self.smallest_snapshot();
        let version = self.state.lock().unwrap().versions.current();
        let mut children: Vec<BoxIter> = Vec::new();
        for f in c.inputs.iter().flatten() {
            children.push(Box::new(self.tables.get(f.number)?.iter()));
        }
        let mut input = MergingIterator::new(children);
        input.seek_to_first();

        let mut outputs: Vec<FileMeta> = Vec::new();
        let mut builder: Option<(TableBuilder, u64, Vec<u8>, Vec<u8>)> = None;
        let mut current_key: Option<Vec<u8>> = None;
        let mut last_seq_for_key = u64::MAX;
        let mut count = 0u64;

        let result = (|| -> Result<()> {
            while input.valid() {
                count += 1;
                if count.is_multiple_of(1024) {
                    self.flush_imm_if_pending()?;
                }
                let ikey = input.key();
                let p =
                    key::parse(ikey).ok_or_else(|| Error::Corruption("bad key in table".into()))?;
                let first = current_key.as_deref() != Some(p.user_key);
                if first {
                    current_key = Some(p.user_key.to_vec());
                    last_seq_for_key = u64::MAX;
                }
                // A newer entry for this key is visible to every snapshot, so
                // this one can never be read again.
                let shadowed = last_seq_for_key <= smallest_snapshot;
                // A tombstone with nothing older beneath it to hide.
                let dead_tombstone = p.vtype == ValueType::Deletion
                    && p.seq <= smallest_snapshot
                    && version.is_base_level_for_key(out_level, p.user_key);
                last_seq_for_key = p.seq;
                if !(shadowed || dead_tombstone) {
                    // Only cut files between user keys, so no key spans two files.
                    if first
                        && builder
                            .as_ref()
                            .is_some_and(|b| b.0.file_size() >= self.opts.max_file_size)
                    {
                        outputs.push(self.finish_output(builder.take().unwrap())?);
                    }
                    if builder.is_none() {
                        let n = {
                            let mut st = self.state.lock().unwrap();
                            let n = st.versions.new_file_number();
                            st.pending_outputs.insert(n);
                            n
                        };
                        let f = self.fs.create(&table_file_name(&self.dir, n))?;
                        builder = Some((
                            TableBuilder::new(f, self.table_opts()),
                            n,
                            ikey.to_vec(),
                            Vec::new(),
                        ));
                    }
                    let b = builder.as_mut().unwrap();
                    b.0.add(ikey, input.value())?;
                    b.3.clear();
                    b.3.extend_from_slice(ikey);
                }
                input.next();
            }
            input.status()?;
            if let Some(b) = builder.take() {
                outputs.push(self.finish_output(b)?);
            }
            self.fs.sync_dir(&self.dir)?;
            Ok(())
        })();

        let mut st = self.state.lock().unwrap();
        let release = |st: &mut State| {
            for o in &outputs {
                st.pending_outputs.remove(&o.number);
            }
            if let Some(b) = &builder {
                st.pending_outputs.remove(&b.1);
            }
        };
        if let Err(e) = result {
            release(&mut st);
            return Err(e);
        }
        let mut edit = VersionEdit::default();
        for (i, files) in c.inputs.iter().enumerate() {
            for f in files {
                edit.deleted.push((c.level + i, f.number));
            }
        }
        let written: u64 = outputs.iter().map(|o| o.size).sum();
        for o in &outputs {
            edit.added.push((out_level, o.clone()));
        }
        let r = st.versions.log_and_apply(edit);
        release(&mut st);
        r?;
        Stats::add(&self.stats.compactions, 1);
        Stats::add(&self.stats.compaction_bytes_read, c.input_bytes());
        Stats::add(&self.stats.compaction_bytes_written, written);
        self.publish(&st);
        self.delete_obsolete_files(&mut st);
        Ok(())
    }

    fn finish_output(&self, b: (TableBuilder, u64, Vec<u8>, Vec<u8>)) -> Result<FileMeta> {
        let (builder, number, smallest, largest) = b;
        let size = builder.finish()?;
        Ok(FileMeta {
            number,
            size,
            smallest,
            largest,
        })
    }

    /// Lets a long compaction yield to a waiting memtable flush so writers
    /// do not stall behind it.
    fn flush_imm_if_pending(&self) -> Result<()> {
        let pending = self.state.lock().unwrap().imm.is_some();
        if pending {
            self.flush_imm()?;
        }
        Ok(())
    }

    /// Deletes WALs, manifests and tables nothing refers to any more.
    fn delete_obsolete_files(&self, st: &mut State) {
        let live = st.versions.live_files();
        let Ok(names) = self.fs.list(&self.dir) else {
            return;
        };
        for name in names {
            let keep = match parse_file_name(&name) {
                Some(FileKind::Log(n)) => n >= st.versions.log_number || n == st.wal_number,
                Some(FileKind::Table(n)) => live.contains(&n) || st.pending_outputs.contains(&n),
                Some(FileKind::Manifest(n)) => n == st.versions.manifest_number,
                None => true,
            };
            if !keep {
                if let Some(FileKind::Table(n)) = parse_file_name(&name) {
                    self.tables.evict(n);
                }
                let _ = self.fs.remove(&self.dir.join(&name));
            }
        }
    }
}

// ---------------------------------------------------------------------------
// User-facing iterator
// ---------------------------------------------------------------------------

/// Iterates live user keys in order as of one sequence number, hiding older
/// versions and deleted keys. Holds the super-version it was created from, so
/// the files it reads stay on disk until it is dropped.
pub struct DbIterator {
    inner: MergingIterator,
    seq: SequenceNumber,
    upper_bound: Option<Vec<u8>>,
    key: Vec<u8>,
    value: Vec<u8>,
    valid: bool,
    _sv: Arc<SuperVersion>,
    _snapshot: Option<Snapshot>,
}

impl DbIterator {
    fn find_next(&mut self, mut skip: Option<Vec<u8>>) {
        while self.inner.valid() {
            let Some(p) = key::parse(self.inner.key()) else {
                self.inner.next();
                continue;
            };
            if p.seq <= self.seq && skip.as_deref() != Some(p.user_key) {
                match p.vtype {
                    ValueType::Deletion => skip = Some(p.user_key.to_vec()),
                    ValueType::Value => {
                        if self
                            .upper_bound
                            .as_deref()
                            .is_some_and(|ub| p.user_key >= ub)
                        {
                            break;
                        }
                        self.key.clear();
                        self.key.extend_from_slice(p.user_key);
                        self.value.clear();
                        self.value.extend_from_slice(self.inner.value());
                        self.valid = true;
                        return;
                    }
                }
            }
            self.inner.next();
        }
        self.valid = false;
    }

    pub fn valid(&self) -> bool {
        self.valid
    }

    pub fn seek_to_first(&mut self) {
        self.inner.seek_to_first();
        self.find_next(None);
    }

    /// Positions at the first key >= `user_key`.
    pub fn seek(&mut self, user_key: &[u8]) {
        self.inner.seek(&key::lookup_key(user_key, self.seq));
        self.find_next(None);
    }

    pub fn next(&mut self) {
        let skip = std::mem::take(&mut self.key);
        self.inner.next();
        self.find_next(Some(skip));
    }

    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub fn value(&self) -> &[u8] {
        &self.value
    }

    pub fn status(&self) -> Result<()> {
        self.inner.status()
    }

    /// Collects the remaining entries (convenient in tests).
    pub fn collect_remaining(&mut self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        while self.valid() {
            out.push((self.key.clone(), self.value.clone()));
            self.next();
        }
        self.status()?;
        Ok(out)
    }
}
