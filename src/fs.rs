//! File-system abstraction.
//!
//! The engine never touches `std::fs` directly. Everything goes through the
//! [`FileSystem`] trait so that tests can swap in [`FaultFs`], an in-memory
//! file system that models what a power failure does to a real disk:
//! bytes that were appended but never `fsync`ed may vanish, and directory
//! entries (creates, renames, deletes) that were not made durable with a
//! directory sync may roll back.

use crate::error::{Error, Result};
use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// An append-only file.
pub trait WritableFile: Send {
    fn append(&mut self, data: &[u8]) -> Result<()>;
    /// Hands buffered bytes to the OS. Survives a process crash, not a power cut.
    fn flush(&mut self) -> Result<()>;
    /// Flushes and fsyncs. Survives a power cut.
    fn sync(&mut self) -> Result<()>;
}

/// A read-only file supporting positional reads from many threads.
pub trait RandomAccessFile: Send + Sync {
    fn read_at(&self, offset: u64, len: usize) -> Result<Vec<u8>>;
    fn size(&self) -> u64;
}

pub trait FileSystem: Send + Sync {
    /// Creates (or truncates) a file for appending.
    fn create(&self, path: &Path) -> Result<Box<dyn WritableFile>>;
    fn open(&self, path: &Path) -> Result<Arc<dyn RandomAccessFile>>;
    fn read_all(&self, path: &Path) -> Result<Vec<u8>> {
        let f = self.open(path)?;
        f.read_at(0, f.size() as usize)
    }
    fn exists(&self, path: &Path) -> bool;
    /// File names (not paths) in `dir`.
    fn list(&self, dir: &Path) -> Result<Vec<String>>;
    fn remove(&self, path: &Path) -> Result<()>;
    fn rename(&self, from: &Path, to: &Path) -> Result<()>;
    fn create_dir_all(&self, dir: &Path) -> Result<()>;
    /// Makes creates, renames and deletes inside `dir` durable.
    fn sync_dir(&self, dir: &Path) -> Result<()>;
    /// Takes an exclusive lock that is released when the guard drops.
    fn lock(&self, path: &Path) -> Result<Box<dyn Send + Sync>>;
}

// ---------------------------------------------------------------------------
// Real POSIX file system
// ---------------------------------------------------------------------------

#[derive(Default, Clone, Copy)]
pub struct PosixFs;

struct PosixWritable {
    w: BufWriter<File>,
}

impl WritableFile for PosixWritable {
    fn append(&mut self, data: &[u8]) -> Result<()> {
        self.w.write_all(data)?;
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        self.w.flush()?;
        Ok(())
    }
    fn sync(&mut self) -> Result<()> {
        self.w.flush()?;
        self.w.get_ref().sync_data()?;
        Ok(())
    }
}

struct PosixRandom {
    f: File,
    size: u64,
}

impl RandomAccessFile for PosixRandom {
    fn read_at(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
        use std::os::unix::fs::FileExt;
        let mut buf = vec![0u8; len];
        self.f.read_exact_at(&mut buf, offset)?;
        Ok(buf)
    }
    fn size(&self) -> u64 {
        self.size
    }
}

impl FileSystem for PosixFs {
    fn create(&self, path: &Path) -> Result<Box<dyn WritableFile>> {
        let f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        Ok(Box::new(PosixWritable {
            w: BufWriter::with_capacity(64 * 1024, f),
        }))
    }
    fn open(&self, path: &Path) -> Result<Arc<dyn RandomAccessFile>> {
        let f = File::open(path)?;
        let size = f.metadata()?.len();
        Ok(Arc::new(PosixRandom { f, size }))
    }
    fn exists(&self, path: &Path) -> bool {
        path.exists()
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>> {
        let mut out = Vec::new();
        for e in std::fs::read_dir(dir)? {
            out.push(e?.file_name().to_string_lossy().into_owned());
        }
        Ok(out)
    }
    fn remove(&self, path: &Path) -> Result<()> {
        std::fs::remove_file(path)?;
        Ok(())
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        std::fs::rename(from, to)?;
        Ok(())
    }
    fn create_dir_all(&self, dir: &Path) -> Result<()> {
        std::fs::create_dir_all(dir)?;
        Ok(())
    }
    fn sync_dir(&self, dir: &Path) -> Result<()> {
        File::open(dir)?.sync_all()?;
        Ok(())
    }
    fn lock(&self, path: &Path) -> Result<Box<dyn Send + Sync>> {
        let f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        match f.try_lock() {
            Ok(()) => Ok(Box::new(f)),
            Err(_) => Err(Error::Io(format!(
                "{} is locked by another process",
                path.display()
            ))),
        }
    }
}

// ---------------------------------------------------------------------------
// Fault-injecting in-memory file system
// ---------------------------------------------------------------------------

struct Inode {
    data: Vec<u8>,
    /// Bytes `[0, synced_len)` survive a crash.
    synced_len: usize,
}

struct FaultState {
    inodes: HashMap<u64, Inode>,
    /// The namespace as the running process sees it.
    names: BTreeMap<PathBuf, u64>,
    /// The namespace as of the last directory sync: what a crash rolls back to.
    durable_names: BTreeMap<PathBuf, u64>,
    next_inode: u64,
    /// Handles from before a crash carry an old generation and are dead.
    generation: u64,
    /// Remaining mutating operations before simulated power loss.
    ops_until_power_loss: Option<u64>,
    powered_off: bool,
    rng: u64,
    /// If true a crash keeps a random prefix of unsynced bytes (torn writes)
    /// instead of dropping all of them.
    torn_writes: bool,
    mutating_ops: u64,
}

impl FaultState {
    fn rand(&mut self) -> u64 {
        // xorshift64*
        let mut x = self.rng;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng = x;
        x.wrapping_mul(0x2545F4914F6CDD1D)
    }

    /// Called at the start of every mutating operation.
    fn tick(&mut self, gen: Option<u64>) -> Result<()> {
        if let Some(g) = gen {
            if g != self.generation {
                return Err(Error::Io("stale file handle from before crash".into()));
            }
        }
        if self.powered_off {
            return Err(Error::Io("simulated power loss".into()));
        }
        self.mutating_ops += 1;
        if let Some(n) = self.ops_until_power_loss.as_mut() {
            if *n == 0 {
                self.powered_off = true;
                return Err(Error::Io("simulated power loss".into()));
            }
            *n -= 1;
        }
        Ok(())
    }
}

/// In-memory file system that can simulate a power failure.
///
/// * `append` without `sync` is visible to readers but is lost (or torn) on
///   [`FaultFs::crash`].
/// * `create`, `rename` and `remove` are rolled back on crash unless a
///   `sync_dir` happened afterwards.
/// * [`FaultFs::power_off_after`] makes the N-th next mutating operation (and
///   everything after it) fail, so a crash can land in the middle of a flush,
///   a compaction or a manifest update.
#[derive(Clone)]
pub struct FaultFs {
    state: Arc<Mutex<FaultState>>,
}

impl FaultFs {
    pub fn new(seed: u64) -> Self {
        FaultFs {
            state: Arc::new(Mutex::new(FaultState {
                inodes: HashMap::new(),
                names: BTreeMap::new(),
                durable_names: BTreeMap::new(),
                next_inode: 1,
                generation: 0,
                ops_until_power_loss: None,
                powered_off: false,
                rng: seed.wrapping_mul(0x9E3779B97F4A7C15) | 1,
                torn_writes: true,
                mutating_ops: 0,
            })),
        }
    }

    /// When false, a crash drops *all* unsynced bytes rather than a random suffix.
    pub fn set_torn_writes(&self, on: bool) {
        self.state.lock().unwrap().torn_writes = on;
    }

    /// Simulate power loss after `n` more mutating file-system operations.
    pub fn power_off_after(&self, n: u64) {
        self.state.lock().unwrap().ops_until_power_loss = Some(n);
    }

    pub fn is_powered_off(&self) -> bool {
        self.state.lock().unwrap().powered_off
    }

    pub fn mutating_ops(&self) -> u64 {
        self.state.lock().unwrap().mutating_ops
    }

    /// Applies crash semantics: unsynced data and un-synced directory changes
    /// are discarded, every open handle is invalidated, and power comes back.
    pub fn crash(&self) {
        let mut s = self.state.lock().unwrap();
        s.names = s.durable_names.clone();
        let live: std::collections::HashSet<u64> = s.names.values().copied().collect();
        s.inodes.retain(|id, _| live.contains(id));
        let ids: Vec<u64> = s.inodes.keys().copied().collect();
        for id in ids {
            let keep_extra = {
                let torn = s.torn_writes;
                let unsynced = {
                    let ino = &s.inodes[&id];
                    ino.data.len() - ino.synced_len
                };
                if torn && unsynced > 0 {
                    (s.rand() % (unsynced as u64 + 1)) as usize
                } else {
                    0
                }
            };
            let ino = s.inodes.get_mut(&id).unwrap();
            let new_len = ino.synced_len + keep_extra;
            ino.data.truncate(new_len);
            ino.synced_len = new_len;
        }
        s.generation += 1;
        s.powered_off = false;
        s.ops_until_power_loss = None;
    }

    /// Total bytes held, for tests.
    pub fn total_bytes(&self) -> usize {
        let s = self.state.lock().unwrap();
        s.inodes.values().map(|i| i.data.len()).sum()
    }
}

struct FaultWritable {
    fs: FaultFs,
    inode: u64,
    gen: u64,
}

impl WritableFile for FaultWritable {
    fn append(&mut self, data: &[u8]) -> Result<()> {
        let mut s = self.fs.state.lock().unwrap();
        s.tick(Some(self.gen))?;
        match s.inodes.get_mut(&self.inode) {
            Some(i) => {
                i.data.extend_from_slice(data);
                Ok(())
            }
            None => Err(Error::Io("file deleted".into())),
        }
    }
    fn flush(&mut self) -> Result<()> {
        Ok(())
    }
    fn sync(&mut self) -> Result<()> {
        let mut s = self.fs.state.lock().unwrap();
        s.tick(Some(self.gen))?;
        if let Some(i) = s.inodes.get_mut(&self.inode) {
            i.synced_len = i.data.len();
        }
        Ok(())
    }
}

struct FaultRandom {
    fs: FaultFs,
    inode: u64,
    size: u64,
}

impl RandomAccessFile for FaultRandom {
    fn read_at(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
        let s = self.fs.state.lock().unwrap();
        let ino = s
            .inodes
            .get(&self.inode)
            .ok_or_else(|| Error::Io("file gone".into()))?;
        let start = offset as usize;
        let end = start + len;
        if end > ino.data.len() {
            return Err(Error::Io("read past end of file".into()));
        }
        Ok(ino.data[start..end].to_vec())
    }
    fn size(&self) -> u64 {
        self.size
    }
}

impl FileSystem for FaultFs {
    fn create(&self, path: &Path) -> Result<Box<dyn WritableFile>> {
        let mut s = self.state.lock().unwrap();
        s.tick(None)?;
        let id = s.next_inode;
        s.next_inode += 1;
        s.inodes.insert(
            id,
            Inode {
                data: Vec::new(),
                synced_len: 0,
            },
        );
        s.names.insert(path.to_path_buf(), id);
        let gen = s.generation;
        Ok(Box::new(FaultWritable {
            fs: self.clone(),
            inode: id,
            gen,
        }))
    }
    fn open(&self, path: &Path) -> Result<Arc<dyn RandomAccessFile>> {
        let s = self.state.lock().unwrap();
        let id = *s
            .names
            .get(path)
            .ok_or_else(|| Error::Io(format!("{}: not found", path.display())))?;
        let size = s.inodes[&id].data.len() as u64;
        Ok(Arc::new(FaultRandom {
            fs: self.clone(),
            inode: id,
            size,
        }))
    }
    fn exists(&self, path: &Path) -> bool {
        self.state.lock().unwrap().names.contains_key(path)
    }
    fn list(&self, dir: &Path) -> Result<Vec<String>> {
        let s = self.state.lock().unwrap();
        Ok(s.names
            .keys()
            .filter(|p| p.parent() == Some(dir))
            .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
            .collect())
    }
    fn remove(&self, path: &Path) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        s.tick(None)?;
        s.names
            .remove(path)
            .map(|_| ())
            .ok_or_else(|| Error::Io(format!("{}: not found", path.display())))
    }
    fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        s.tick(None)?;
        let id = s
            .names
            .remove(from)
            .ok_or_else(|| Error::Io(format!("{}: not found", from.display())))?;
        s.names.insert(to.to_path_buf(), id);
        Ok(())
    }
    fn create_dir_all(&self, _dir: &Path) -> Result<()> {
        Ok(())
    }
    fn sync_dir(&self, dir: &Path) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        s.tick(None)?;
        let in_dir = |p: &PathBuf| p.parent() == Some(dir);
        let mut durable: BTreeMap<PathBuf, u64> = s
            .durable_names
            .iter()
            .filter(|(p, _)| !in_dir(p))
            .map(|(p, i)| (p.clone(), *i))
            .collect();
        for (p, i) in s.names.iter().filter(|(p, _)| in_dir(p)) {
            durable.insert(p.clone(), *i);
        }
        s.durable_names = durable;
        Ok(())
    }
    fn lock(&self, _path: &Path) -> Result<Box<dyn Send + Sync>> {
        Ok(Box::new(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsynced_data_is_lost_on_crash() {
        let fs = FaultFs::new(1);
        fs.set_torn_writes(false);
        let dir = Path::new("/db");
        let p = dir.join("a");
        let mut f = fs.create(&p).unwrap();
        f.append(b"hello").unwrap();
        f.sync().unwrap();
        fs.sync_dir(dir).unwrap();
        f.append(b" world").unwrap();
        assert_eq!(fs.read_all(&p).unwrap(), b"hello world");
        fs.crash();
        assert_eq!(fs.read_all(&p).unwrap(), b"hello");
        // old handle is dead
        assert!(f.append(b"x").is_err());
    }

    #[test]
    fn unsynced_create_and_rename_roll_back() {
        let fs = FaultFs::new(2);
        let dir = Path::new("/db");
        let mut f = fs.create(&dir.join("a")).unwrap();
        f.append(b"1").unwrap();
        f.sync().unwrap();
        fs.sync_dir(dir).unwrap();
        fs.create(&dir.join("b")).unwrap();
        fs.rename(&dir.join("a"), &dir.join("c")).unwrap();
        fs.crash();
        let mut names = fs.list(dir).unwrap();
        names.sort();
        assert_eq!(names, vec!["a".to_string()]);
    }

    #[test]
    fn power_off_fails_later_ops() {
        let fs = FaultFs::new(3);
        let dir = Path::new("/db");
        let mut f = fs.create(&dir.join("a")).unwrap();
        fs.power_off_after(1);
        f.append(b"x").unwrap();
        assert!(f.append(b"y").is_err());
        assert!(fs.create(&dir.join("b")).is_err());
        fs.crash();
        assert!(fs.create(&dir.join("b")).is_ok());
    }
}
