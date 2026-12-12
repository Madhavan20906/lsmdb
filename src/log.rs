//! Record log used for both the write-ahead log and the manifest.
//!
//! Each record is `masked_crc32(len ++ payload) : fixed32 | len : fixed32 | payload`.
//! A reader stops at the first record that is short or fails its checksum:
//! after a crash the only damage our write protocol can produce is a torn
//! tail, and everything before it was acknowledged only after it was synced.

use crate::coding::{decode_fixed32, put_fixed32};
use crate::error::Result;
use crate::fs::{FileSystem, WritableFile};
use std::path::Path;

const HEADER: usize = 8;

pub(crate) fn mask_crc(c: u32) -> u32 {
    c.rotate_right(15).wrapping_add(0xa282ead8)
}

pub(crate) fn crc_of(parts: &[&[u8]]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    for p in parts {
        h.update(p);
    }
    mask_crc(h.finalize())
}

pub struct LogWriter {
    file: Box<dyn WritableFile>,
    size: u64,
}

impl LogWriter {
    pub fn new(file: Box<dyn WritableFile>) -> Self {
        LogWriter { file, size: 0 }
    }

    /// Appends one record and hands it to the OS. Call [`LogWriter::sync`] to
    /// make it durable.
    pub fn add_record(&mut self, payload: &[u8]) -> Result<()> {
        let len = (payload.len() as u32).to_le_bytes();
        let mut buf = Vec::with_capacity(HEADER + payload.len());
        put_fixed32(&mut buf, crc_of(&[&len, payload]));
        buf.extend_from_slice(&len);
        buf.extend_from_slice(payload);
        self.file.append(&buf)?;
        self.file.flush()?;
        self.size += buf.len() as u64;
        Ok(())
    }

    pub fn sync(&mut self) -> Result<()> {
        self.file.sync()
    }

    pub fn size(&self) -> u64 {
        self.size
    }
}

pub struct LogContents {
    pub records: Vec<Vec<u8>>,
    /// Bytes after the last good record (a torn tail).
    pub dropped_bytes: usize,
}

pub fn read_log(fs: &dyn FileSystem, path: &Path) -> Result<LogContents> {
    let data = fs.read_all(path)?;
    let mut records = Vec::new();
    let mut pos = 0;
    while pos + HEADER <= data.len() {
        let crc = decode_fixed32(&data[pos..]);
        let len_bytes = &data[pos + 4..pos + 8];
        let len = decode_fixed32(len_bytes) as usize;
        if pos + HEADER + len > data.len() {
            break;
        }
        let payload = &data[pos + HEADER..pos + HEADER + len];
        if crc_of(&[len_bytes, payload]) != crc {
            break;
        }
        records.push(payload.to_vec());
        pos += HEADER + len;
    }
    Ok(LogContents {
        records,
        dropped_bytes: data.len() - pos,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::FaultFs;

    #[test]
    fn torn_tail_is_dropped() {
        let fs = FaultFs::new(7);
        let p = Path::new("/d/log");
        let mut w = LogWriter::new(fs.create(p).unwrap());
        w.add_record(b"one").unwrap();
        w.add_record(b"two").unwrap();
        w.sync().unwrap();
        fs.sync_dir(Path::new("/d")).unwrap();
        w.add_record(&[7u8; 1000]).unwrap();
        fs.crash();
        let c = read_log(&fs, p).unwrap();
        assert!(c.records.len() == 2 || c.records.len() == 3);
        assert_eq!(c.records[0], b"one");
        assert_eq!(c.records[1], b"two");
    }
}
