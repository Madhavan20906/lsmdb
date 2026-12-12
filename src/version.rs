//! Versions: which SSTables make up the tree, and how that changes.
//!
//! A [`Version`] is an immutable list of files per level. A [`VersionEdit`]
//! describes a change (files added and removed, counters bumped). Edits are
//! appended to the MANIFEST log and fsynced before the new version is
//! installed, so the set of live files on disk is always the one some
//! durable prefix of the manifest describes. `CURRENT` names the manifest.

use crate::coding::{put_length_prefixed, put_varint32, put_varint64, Decoder};
use crate::error::{corruption, Error, Result};
use crate::fs::FileSystem;
use crate::iter::{BoxIter, InternalIterator};
use crate::key::{self, SequenceNumber};
use crate::log::{read_log, LogWriter};
use crate::memtable::Lookup;
use crate::table::TableIterator;
use crate::table_cache::TableCache;
use std::cmp::Ordering;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

pub const NUM_LEVELS: usize = 7;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMeta {
    pub number: u64,
    pub size: u64,
    /// Smallest and largest internal keys in the file.
    pub smallest: Vec<u8>,
    pub largest: Vec<u8>,
}

impl FileMeta {
    fn contains_user_key(&self, uk: &[u8]) -> bool {
        key::user_key(&self.smallest) <= uk && uk <= key::user_key(&self.largest)
    }
    fn overlaps(&self, lo: &[u8], hi: &[u8]) -> bool {
        !(key::user_key(&self.largest) < lo || key::user_key(&self.smallest) > hi)
    }
}

pub fn manifest_file_name(dir: &Path, number: u64) -> PathBuf {
    dir.join(format!("MANIFEST-{number:06}"))
}

pub fn current_file_name(dir: &Path) -> PathBuf {
    dir.join("CURRENT")
}

// ---------------------------------------------------------------------------
// VersionEdit
// ---------------------------------------------------------------------------

const TAG_LOG_NUMBER: u32 = 1;
const TAG_NEXT_FILE: u32 = 2;
const TAG_LAST_SEQ: u32 = 3;
const TAG_DELETED: u32 = 4;
const TAG_ADDED: u32 = 5;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct VersionEdit {
    pub log_number: Option<u64>,
    pub next_file_number: Option<u64>,
    pub last_sequence: Option<SequenceNumber>,
    pub deleted: Vec<(usize, u64)>,
    pub added: Vec<(usize, FileMeta)>,
}

impl VersionEdit {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        if let Some(v) = self.log_number {
            put_varint32(&mut out, TAG_LOG_NUMBER);
            put_varint64(&mut out, v);
        }
        if let Some(v) = self.next_file_number {
            put_varint32(&mut out, TAG_NEXT_FILE);
            put_varint64(&mut out, v);
        }
        if let Some(v) = self.last_sequence {
            put_varint32(&mut out, TAG_LAST_SEQ);
            put_varint64(&mut out, v);
        }
        for &(level, n) in &self.deleted {
            put_varint32(&mut out, TAG_DELETED);
            put_varint32(&mut out, level as u32);
            put_varint64(&mut out, n);
        }
        for (level, f) in &self.added {
            put_varint32(&mut out, TAG_ADDED);
            put_varint32(&mut out, *level as u32);
            put_varint64(&mut out, f.number);
            put_varint64(&mut out, f.size);
            put_length_prefixed(&mut out, &f.smallest);
            put_length_prefixed(&mut out, &f.largest);
        }
        out
    }

    pub fn decode(src: &[u8]) -> Result<VersionEdit> {
        let mut e = VersionEdit::default();
        let mut d = Decoder::new(src);
        let bad = || Error::Corruption("bad version edit".into());
        while !d.is_empty() {
            match d.varint32().ok_or_else(bad)? {
                TAG_LOG_NUMBER => e.log_number = Some(d.varint64().ok_or_else(bad)?),
                TAG_NEXT_FILE => e.next_file_number = Some(d.varint64().ok_or_else(bad)?),
                TAG_LAST_SEQ => e.last_sequence = Some(d.varint64().ok_or_else(bad)?),
                TAG_DELETED => {
                    let level = d.varint32().ok_or_else(bad)? as usize;
                    let n = d.varint64().ok_or_else(bad)?;
                    if level >= NUM_LEVELS {
                        return Err(bad());
                    }
                    e.deleted.push((level, n));
                }
                TAG_ADDED => {
                    let level = d.varint32().ok_or_else(bad)? as usize;
                    let number = d.varint64().ok_or_else(bad)?;
                    let size = d.varint64().ok_or_else(bad)?;
                    let smallest = d.length_prefixed().ok_or_else(bad)?.to_vec();
                    let largest = d.length_prefixed().ok_or_else(bad)?.to_vec();
                    if level >= NUM_LEVELS || smallest.len() < 8 || largest.len() < 8 {
                        return Err(bad());
                    }
                    e.added.push((
                        level,
                        FileMeta {
                            number,
                            size,
                            smallest,
                            largest,
                        },
                    ));
                }
                _ => return Err(bad()),
            }
        }
        Ok(e)
    }
}

// ---------------------------------------------------------------------------
// Version
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone)]
pub struct Version {
    /// L0 is sorted by file number (oldest first) and may overlap.
    /// L1+ are sorted by smallest key and never overlap.
    pub files: [Vec<Arc<FileMeta>>; NUM_LEVELS],
}

impl Version {
    fn apply(&self, edit: &VersionEdit) -> Result<Version> {
        let mut v = self.clone();
        for &(level, n) in &edit.deleted {
            let before = v.files[level].len();
            v.files[level].retain(|f| f.number != n);
            if v.files[level].len() == before {
                return corruption(format!("edit deletes missing file {n} at level {level}"));
            }
        }
        for (level, f) in &edit.added {
            v.files[*level].push(Arc::new(f.clone()));
        }
        v.files[0].sort_by_key(|f| f.number);
        for files in v.files.iter_mut().skip(1) {
            files.sort_by(|a, b| key::compare(&a.smallest, &b.smallest));
        }
        for (level, files) in v.files.iter().enumerate().skip(1) {
            for w in files.windows(2) {
                if key::user_key(&w[0].largest) >= key::user_key(&w[1].smallest) {
                    return corruption(format!("overlapping files at level {level}"));
                }
            }
        }
        Ok(v)
    }

    pub fn num_files(&self, level: usize) -> usize {
        self.files[level].len()
    }

    pub fn level_bytes(&self, level: usize) -> u64 {
        self.files[level].iter().map(|f| f.size).sum()
    }

    pub fn total_files(&self) -> usize {
        self.files.iter().map(|l| l.len()).sum()
    }

    /// Point lookup through the SSTables, newest data first.
    pub fn get(&self, lookup: &[u8], tables: &TableCache) -> Result<Lookup> {
        let uk = key::user_key(lookup);
        for f in self.files[0].iter().rev() {
            if f.contains_user_key(uk) {
                match tables.get(f.number)?.get(lookup)? {
                    Lookup::NotFound => {}
                    r => return Ok(r),
                }
            }
        }
        for level in 1..NUM_LEVELS {
            let files = &self.files[level];
            let i = files.partition_point(|f| key::compare(&f.largest, lookup) == Ordering::Less);
            if i < files.len() && key::user_key(&files[i].smallest) <= uk {
                match tables.get(files[i].number)?.get(lookup)? {
                    Lookup::NotFound => {}
                    r => return Ok(r),
                }
            }
        }
        Ok(Lookup::NotFound)
    }

    /// Files at `level` overlapping the user-key range [lo, hi].
    pub fn overlapping(&self, level: usize, lo: &[u8], hi: &[u8]) -> Vec<Arc<FileMeta>> {
        self.files[level]
            .iter()
            .filter(|f| f.overlaps(lo, hi))
            .cloned()
            .collect()
    }

    /// True if no level deeper than `level` can contain `uk`.
    pub fn is_base_level_for_key(&self, level: usize, uk: &[u8]) -> bool {
        for files in self.files.iter().skip(level + 1) {
            let i = files.partition_point(|f| key::user_key(&f.largest) < uk);
            if i < files.len() && key::user_key(&files[i].smallest) <= uk {
                return false;
            }
        }
        true
    }

    /// One iterator per L0 file plus one concatenating iterator per level.
    pub fn iterators(&self, tables: &Arc<TableCache>) -> Result<Vec<BoxIter>> {
        let mut out: Vec<BoxIter> = Vec::new();
        for f in self.files[0].iter().rev() {
            out.push(Box::new(tables.get(f.number)?.iter()));
        }
        for level in 1..NUM_LEVELS {
            if !self.files[level].is_empty() {
                out.push(Box::new(LevelIterator::new(
                    self.files[level].clone(),
                    tables.clone(),
                )));
            }
        }
        Ok(out)
    }
}

/// Walks a sorted, non-overlapping run of files, opening each lazily.
pub struct LevelIterator {
    files: Vec<Arc<FileMeta>>,
    tables: Arc<TableCache>,
    index: usize,
    cur: Option<TableIterator>,
    err: Option<Error>,
}

impl LevelIterator {
    pub fn new(files: Vec<Arc<FileMeta>>, tables: Arc<TableCache>) -> Self {
        let index = files.len();
        LevelIterator {
            files,
            tables,
            index,
            cur: None,
            err: None,
        }
    }

    fn open(&mut self, i: usize) -> bool {
        self.index = i;
        self.cur = None;
        if i >= self.files.len() {
            return false;
        }
        match self.tables.get(self.files[i].number) {
            Ok(t) => {
                self.cur = Some(t.iter());
                true
            }
            Err(e) => {
                self.err = Some(e);
                false
            }
        }
    }

    fn skip_empty(&mut self) {
        while self.cur.as_ref().is_some_and(|c| !c.valid()) {
            if let Some(Err(e)) = self.cur.as_ref().map(|c| c.status()) {
                self.err = Some(e);
                self.cur = None;
                return;
            }
            if !self.open(self.index + 1) {
                return;
            }
            self.cur.as_mut().unwrap().seek_to_first();
        }
    }
}

impl InternalIterator for LevelIterator {
    fn valid(&self) -> bool {
        self.cur.as_ref().is_some_and(|c| c.valid())
    }
    fn seek_to_first(&mut self) {
        if self.open(0) {
            self.cur.as_mut().unwrap().seek_to_first();
        }
        self.skip_empty();
    }
    fn seek(&mut self, target: &[u8]) {
        let i = self
            .files
            .partition_point(|f| key::compare(&f.largest, target) == Ordering::Less);
        if self.open(i) {
            self.cur.as_mut().unwrap().seek(target);
        }
        self.skip_empty();
    }
    fn next(&mut self) {
        self.cur.as_mut().unwrap().next();
        self.skip_empty();
    }
    fn key(&self) -> &[u8] {
        self.cur.as_ref().unwrap().key()
    }
    fn value(&self) -> &[u8] {
        self.cur.as_ref().unwrap().value()
    }
    fn status(&self) -> Result<()> {
        if let Some(e) = &self.err {
            return Err(e.clone());
        }
        match &self.cur {
            Some(c) => c.status(),
            None => Ok(()),
        }
    }
}

// ---------------------------------------------------------------------------
// Compaction picking
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
pub struct LevelOptions {
    pub l0_compaction_trigger: usize,
    pub l1_max_bytes: u64,
    pub level_multiplier: u64,
}

impl LevelOptions {
    pub fn max_bytes(&self, level: usize) -> u64 {
        let mut b = self.l1_max_bytes;
        for _ in 1..level {
            b *= self.level_multiplier;
        }
        b
    }
}

pub struct Compaction {
    pub level: usize,
    /// inputs[0] from `level`, inputs[1] from `level + 1`.
    pub inputs: [Vec<Arc<FileMeta>>; 2],
}

impl Compaction {
    pub fn is_trivial_move(&self) -> bool {
        self.inputs[0].len() == 1 && self.inputs[1].is_empty()
    }
    pub fn input_bytes(&self) -> u64 {
        self.inputs.iter().flatten().map(|f| f.size).sum()
    }
}

fn user_range(files: &[Arc<FileMeta>]) -> (Vec<u8>, Vec<u8>) {
    let lo = files
        .iter()
        .map(|f| key::user_key(&f.smallest))
        .min()
        .unwrap()
        .to_vec();
    let hi = files
        .iter()
        .map(|f| key::user_key(&f.largest))
        .max()
        .unwrap()
        .to_vec();
    (lo, hi)
}

// ---------------------------------------------------------------------------
// VersionSet
// ---------------------------------------------------------------------------

pub struct VersionSet {
    dir: PathBuf,
    fs: Arc<dyn FileSystem>,
    pub opts: LevelOptions,
    current: Arc<Version>,
    /// Every version handed out, so obsolete-file deletion can see what
    /// readers still use.
    live: Vec<Weak<Version>>,
    pub next_file_number: u64,
    pub last_sequence: SequenceNumber,
    pub log_number: u64,
    manifest: Option<LogWriter>,
    pub manifest_number: u64,
    /// Round-robin cursor (largest user key last compacted) per level.
    compact_pointer: [Vec<u8>; NUM_LEVELS],
}

impl VersionSet {
    pub fn new(dir: PathBuf, fs: Arc<dyn FileSystem>, opts: LevelOptions) -> Self {
        VersionSet {
            dir,
            fs,
            opts,
            current: Arc::new(Version::default()),
            live: Vec::new(),
            next_file_number: 2,
            last_sequence: 0,
            log_number: 0,
            manifest: None,
            manifest_number: 0,
            compact_pointer: Default::default(),
        }
    }

    pub fn current(&self) -> Arc<Version> {
        self.current.clone()
    }

    pub fn new_file_number(&mut self) -> u64 {
        let n = self.next_file_number;
        self.next_file_number += 1;
        n
    }

    /// Loads state from CURRENT and the manifest it names. Returns false if
    /// there is no database here yet.
    pub fn recover(&mut self) -> Result<bool> {
        let cur = current_file_name(&self.dir);
        if !self.fs.exists(&cur) {
            return Ok(false);
        }
        let name = String::from_utf8(self.fs.read_all(&cur)?)
            .map_err(|_| Error::Corruption("CURRENT is not utf-8".into()))?;
        let name = name.trim_end();
        let number: u64 = name
            .strip_prefix("MANIFEST-")
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| Error::Corruption(format!("CURRENT names {name:?}")))?;
        let log = read_log(&*self.fs, &manifest_file_name(&self.dir, number))?;
        let mut v = Version::default();
        let (mut log_number, mut next_file, mut last_seq) = (None, None, None);
        for rec in &log.records {
            let e = VersionEdit::decode(rec)?;
            v = v.apply(&e)?;
            log_number = e.log_number.or(log_number);
            next_file = e.next_file_number.or(next_file);
            last_seq = e.last_sequence.or(last_seq);
        }
        let (Some(log_number), Some(next_file), Some(last_seq)) = (log_number, next_file, last_seq)
        else {
            return corruption("manifest is missing required fields");
        };
        self.current = Arc::new(v);
        self.log_number = log_number;
        self.next_file_number = next_file.max(number + 1);
        self.last_sequence = last_seq;
        self.manifest_number = number;
        Ok(true)
    }

    fn snapshot_edit(&self) -> VersionEdit {
        let mut e = VersionEdit {
            log_number: Some(self.log_number),
            next_file_number: Some(self.next_file_number),
            last_sequence: Some(self.last_sequence),
            ..Default::default()
        };
        for (level, files) in self.current.files.iter().enumerate() {
            for f in files {
                e.added.push((level, (**f).clone()));
            }
        }
        e
    }

    /// Starts a fresh manifest holding a snapshot of the current state and
    /// atomically points CURRENT at it.
    pub fn write_new_manifest(&mut self) -> Result<()> {
        let number = self.new_file_number();
        let path = manifest_file_name(&self.dir, number);
        let mut w = LogWriter::new(self.fs.create(&path)?);
        w.add_record(&self.snapshot_edit().encode())?;
        w.sync()?;
        let tmp = self.dir.join("CURRENT.tmp");
        let mut f = self.fs.create(&tmp)?;
        f.append(format!("MANIFEST-{number:06}\n").as_bytes())?;
        f.sync()?;
        self.fs.rename(&tmp, &current_file_name(&self.dir))?;
        self.fs.sync_dir(&self.dir)?;
        self.manifest = Some(w);
        self.manifest_number = number;
        Ok(())
    }

    /// Durably records `edit` and installs the resulting version.
    pub fn log_and_apply(&mut self, mut edit: VersionEdit) -> Result<Arc<Version>> {
        if let Some(n) = edit.log_number {
            self.log_number = n;
        }
        edit.log_number = Some(self.log_number);
        edit.next_file_number = Some(self.next_file_number);
        edit.last_sequence = Some(self.last_sequence);
        let v = self.current.apply(&edit)?;
        let w = self.manifest.as_mut().ok_or(Error::Closed)?;
        w.add_record(&edit.encode())?;
        w.sync()?;
        self.install(v);
        Ok(self.current.clone())
    }

    /// Applies an edit produced during recovery without logging it; the
    /// following `write_new_manifest` persists the result.
    pub fn apply_recovered(&mut self, edit: &VersionEdit) -> Result<()> {
        if let Some(n) = edit.log_number {
            self.log_number = n;
        }
        let v = self.current.apply(edit)?;
        self.install(v);
        Ok(())
    }

    fn install(&mut self, v: Version) {
        let old = std::mem::replace(&mut self.current, Arc::new(v));
        self.live.retain(|w| w.strong_count() > 0);
        self.live.push(Arc::downgrade(&old));
    }

    /// File numbers referenced by the current version or any version a
    /// reader still holds.
    pub fn live_files(&mut self) -> std::collections::HashSet<u64> {
        self.live.retain(|w| w.strong_count() > 0);
        let mut s = std::collections::HashSet::new();
        let versions = self
            .live
            .iter()
            .filter_map(|w| w.upgrade())
            .chain(std::iter::once(self.current.clone()));
        for v in versions {
            for f in v.files.iter().flatten() {
                s.insert(f.number);
            }
        }
        s
    }

    /// Score > 1 means the level needs compacting.
    pub fn compaction_score(&self) -> (f64, usize) {
        let v = &self.current;
        let mut best = (
            v.files[0].len() as f64 / self.opts.l0_compaction_trigger as f64,
            0,
        );
        for level in 1..NUM_LEVELS - 1 {
            let s = v.level_bytes(level) as f64 / self.opts.max_bytes(level) as f64;
            if s > best.0 {
                best = (s, level);
            }
        }
        best
    }

    pub fn needs_compaction(&self) -> bool {
        self.compaction_score().0 >= 1.0
    }

    pub fn pick_compaction(&mut self) -> Option<Compaction> {
        let (score, level) = self.compaction_score();
        if score < 1.0 {
            return None;
        }
        let v = self.current.clone();
        let inputs0: Vec<Arc<FileMeta>> = if level == 0 {
            v.files[0].clone()
        } else {
            let ptr = &self.compact_pointer[level];
            let f = v.files[level]
                .iter()
                .find(|f| ptr.is_empty() || key::user_key(&f.largest) > ptr.as_slice())
                .or_else(|| v.files[level].first())?;
            vec![f.clone()]
        };
        let (lo, hi) = user_range(&inputs0);
        let inputs1 = v.overlapping(level + 1, &lo, &hi);
        self.compact_pointer[level] = hi;
        Some(Compaction {
            level,
            inputs: [inputs0, inputs1],
        })
    }

    /// A compaction over a whole user-key range, for `compact_range`.
    pub fn manual_compaction(&self, level: usize) -> Option<Compaction> {
        let v = &self.current;
        if v.files[level].is_empty() || level + 1 >= NUM_LEVELS {
            return None;
        }
        let inputs0 = v.files[level].clone();
        let (lo, hi) = user_range(&inputs0);
        let inputs1 = v.overlapping(level + 1, &lo, &hi);
        Some(Compaction {
            level,
            inputs: [inputs0, inputs1],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::{internal_key, ValueType};

    #[test]
    fn edit_roundtrip() {
        let e = VersionEdit {
            log_number: Some(4),
            next_file_number: Some(9),
            last_sequence: Some(1234),
            deleted: vec![(1, 7)],
            added: vec![(
                2,
                FileMeta {
                    number: 8,
                    size: 100,
                    smallest: internal_key(b"a", 1, ValueType::Value),
                    largest: internal_key(b"z", 2, ValueType::Deletion),
                },
            )],
        };
        assert_eq!(VersionEdit::decode(&e.encode()).unwrap(), e);
    }
}
