//! Sorted String Tables: immutable, sorted files of internal keys.
//!
//! ```text
//! [data block 0][trailer] ... [data block N][trailer]
//! [filter block][trailer]          bloom filter over every user key in the file
//! [index block][trailer]           last internal key of each data block -> handle
//! [footer: 40 bytes]               filter handle, index handle, magic
//! trailer := compression_type:u8 (always 0) | masked_crc32(block ++ type):fixed32
//! handle  := offset:fixed64 | size:fixed64   (in the footer)
//!          | varint64 offset | varint64 size   (in index entries)
//! ```

use crate::block::{Block, BlockBuilder, BlockIter};
use crate::bloom;
use crate::cache::BlockCache;
use crate::coding::{
    decode_fixed32, decode_fixed64, put_fixed32, put_fixed64, put_varint64, Decoder,
};
use crate::error::{corruption, Error, Result};
use crate::fs::{RandomAccessFile, WritableFile};
use crate::iter::InternalIterator;
use crate::key;
use crate::log::crc_of;
use crate::memtable::Lookup;
use crate::stats::Stats;
use std::sync::Arc;

const MAGIC: u64 = 0x4c53_4d44_4274_626c; // "LSMDBtbl"
const FOOTER_SIZE: usize = 40;
const TRAILER_SIZE: usize = 5;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockHandle {
    pub offset: u64,
    pub size: u64,
}

impl BlockHandle {
    fn encode_varint(&self, dst: &mut Vec<u8>) {
        put_varint64(dst, self.offset);
        put_varint64(dst, self.size);
    }
    fn decode_varint(src: &[u8]) -> Result<BlockHandle> {
        let mut d = Decoder::new(src);
        match (d.varint64(), d.varint64()) {
            (Some(offset), Some(size)) => Ok(BlockHandle { offset, size }),
            _ => corruption("bad block handle"),
        }
    }
}

#[derive(Clone, Copy)]
pub struct TableOptions {
    pub block_size: usize,
    pub restart_interval: usize,
    pub bloom_bits_per_key: usize,
}

impl Default for TableOptions {
    fn default() -> Self {
        TableOptions {
            block_size: 4096,
            restart_interval: 16,
            bloom_bits_per_key: 10,
        }
    }
}

pub struct TableBuilder {
    file: Box<dyn WritableFile>,
    opts: TableOptions,
    offset: u64,
    data: BlockBuilder,
    index: BlockBuilder,
    key_hashes: Vec<u32>,
    last_user_key: Vec<u8>,
    num_entries: u64,
}

impl TableBuilder {
    pub fn new(file: Box<dyn WritableFile>, opts: TableOptions) -> Self {
        TableBuilder {
            file,
            opts,
            offset: 0,
            data: BlockBuilder::new(opts.restart_interval),
            index: BlockBuilder::new(1),
            key_hashes: Vec::new(),
            last_user_key: Vec::new(),
            num_entries: 0,
        }
    }

    /// Keys must be added in increasing internal-key order.
    pub fn add(&mut self, ikey: &[u8], value: &[u8]) -> Result<()> {
        let uk = key::user_key(ikey);
        if self.num_entries == 0 || uk != self.last_user_key.as_slice() {
            self.key_hashes.push(bloom::bloom_hash(uk));
            self.last_user_key.clear();
            self.last_user_key.extend_from_slice(uk);
        }
        self.data.add(ikey, value);
        self.num_entries += 1;
        if self.data.estimated_size() >= self.opts.block_size {
            self.flush_data_block()?;
        }
        Ok(())
    }

    fn write_block(&mut self, contents: &[u8]) -> Result<BlockHandle> {
        let handle = BlockHandle {
            offset: self.offset,
            size: contents.len() as u64,
        };
        let mut trailer = Vec::with_capacity(TRAILER_SIZE);
        trailer.push(0u8);
        put_fixed32(&mut trailer, crc_of(&[contents, &[0u8]]));
        self.file.append(contents)?;
        self.file.append(&trailer)?;
        self.offset += (contents.len() + TRAILER_SIZE) as u64;
        Ok(handle)
    }

    fn flush_data_block(&mut self) -> Result<()> {
        if self.data.is_empty() {
            return Ok(());
        }
        let last = self.data.last_key().to_vec();
        let contents = self.data.finish();
        let h = self.write_block(&contents)?;
        let mut hv = Vec::new();
        h.encode_varint(&mut hv);
        self.index.add(&last, &hv);
        Ok(())
    }

    pub fn num_entries(&self) -> u64 {
        self.num_entries
    }

    /// Approximate bytes written so far (used to cut compaction outputs).
    pub fn file_size(&self) -> u64 {
        self.offset + self.data.estimated_size() as u64
    }

    /// Writes filter, index and footer, then fsyncs. Returns the file size.
    pub fn finish(mut self) -> Result<u64> {
        self.flush_data_block()?;
        let filter = bloom::build(&self.key_hashes, self.opts.bloom_bits_per_key);
        let fh = self.write_block(&filter)?;
        let index = self.index.finish();
        let ih = self.write_block(&index)?;
        let mut footer = Vec::with_capacity(FOOTER_SIZE);
        put_fixed64(&mut footer, fh.offset);
        put_fixed64(&mut footer, fh.size);
        put_fixed64(&mut footer, ih.offset);
        put_fixed64(&mut footer, ih.size);
        put_fixed64(&mut footer, MAGIC);
        self.file.append(&footer)?;
        self.offset += FOOTER_SIZE as u64;
        self.file.sync()?;
        Ok(self.offset)
    }
}

fn read_raw_block(file: &dyn RandomAccessFile, h: BlockHandle, stats: &Stats) -> Result<Vec<u8>> {
    let mut buf = file.read_at(h.offset, h.size as usize + TRAILER_SIZE)?;
    Stats::add(&stats.block_reads, 1);
    Stats::add(&stats.block_read_bytes, buf.len() as u64);
    let n = h.size as usize;
    let expected = decode_fixed32(&buf[n + 1..]);
    if buf[n] != 0 {
        return corruption("unknown block compression type");
    }
    if crc_of(&[&buf[..n], &[0u8]]) != expected {
        return corruption(format!("block checksum mismatch at offset {}", h.offset));
    }
    buf.truncate(n);
    Ok(buf)
}

pub struct Table {
    file: Arc<dyn RandomAccessFile>,
    number: u64,
    index: Arc<Block>,
    filter: Vec<u8>,
    cache: Option<Arc<BlockCache>>,
    stats: Arc<Stats>,
}

impl Table {
    pub fn open(
        file: Arc<dyn RandomAccessFile>,
        number: u64,
        cache: Option<Arc<BlockCache>>,
        stats: Arc<Stats>,
    ) -> Result<Table> {
        let size = file.size();
        if size < FOOTER_SIZE as u64 {
            return corruption(format!("table {number} too short"));
        }
        let footer = file.read_at(size - FOOTER_SIZE as u64, FOOTER_SIZE)?;
        if decode_fixed64(&footer[32..]) != MAGIC {
            return corruption(format!("table {number}: bad magic"));
        }
        let fh = BlockHandle {
            offset: decode_fixed64(&footer[0..]),
            size: decode_fixed64(&footer[8..]),
        };
        let ih = BlockHandle {
            offset: decode_fixed64(&footer[16..]),
            size: decode_fixed64(&footer[24..]),
        };
        if fh.offset + fh.size + TRAILER_SIZE as u64 > size
            || ih.offset + ih.size + TRAILER_SIZE as u64 > size
        {
            return corruption(format!("table {number}: bad footer handles"));
        }
        let filter = read_raw_block(&*file, fh, &stats)?;
        let index = Arc::new(Block::new(read_raw_block(&*file, ih, &stats)?)?);
        Ok(Table {
            file,
            number,
            index,
            filter,
            cache,
            stats,
        })
    }

    fn block(&self, h: BlockHandle) -> Result<Arc<Block>> {
        if let Some(c) = &self.cache {
            if let Some(b) = c.get(self.number, h.offset) {
                return Ok(b);
            }
        }
        let b = Arc::new(Block::new(read_raw_block(&*self.file, h, &self.stats)?)?);
        if let Some(c) = &self.cache {
            c.insert(self.number, h.offset, b.clone());
        }
        Ok(b)
    }

    pub fn may_contain(&self, user_key: &[u8]) -> bool {
        bloom::may_contain(&self.filter, user_key)
    }

    /// Point lookup of the newest version of `user_key` visible at the
    /// sequence encoded in `lookup` (an internal key).
    pub fn get(&self, lookup: &[u8]) -> Result<Lookup> {
        let uk = key::user_key(lookup);
        Stats::add(&self.stats.get_tables_checked, 1);
        if !self.may_contain(uk) {
            Stats::add(&self.stats.get_bloom_negatives, 1);
            return Ok(Lookup::NotFound);
        }
        let mut idx = self.index.iter();
        idx.seek(lookup);
        idx.status()?;
        if !idx.valid() {
            return Ok(Lookup::NotFound);
        }
        let h = BlockHandle::decode_varint(idx.value())?;
        let block = self.block(h)?;
        let mut it = block.iter();
        it.seek(lookup);
        it.status()?;
        if it.valid() {
            let p =
                key::parse(it.key()).ok_or_else(|| Error::Corruption("bad internal key".into()))?;
            if p.user_key == uk {
                return Ok(match p.vtype {
                    key::ValueType::Value => Lookup::Found(it.value().to_vec()),
                    key::ValueType::Deletion => Lookup::Deleted,
                });
            }
        }
        Ok(Lookup::NotFound)
    }

    pub fn iter(self: &Arc<Self>) -> TableIterator {
        TableIterator {
            table: self.clone(),
            index: self.index.iter(),
            data: None,
            err: None,
        }
    }
}

/// Two-level iterator: walks the index block and opens data blocks lazily.
pub struct TableIterator {
    table: Arc<Table>,
    index: BlockIter,
    data: Option<BlockIter>,
    err: Option<Error>,
}

impl TableIterator {
    fn load_block(&mut self) -> bool {
        self.data = None;
        if !self.index.valid() {
            return false;
        }
        let r = BlockHandle::decode_varint(self.index.value()).and_then(|h| self.table.block(h));
        match r {
            Ok(b) => {
                self.data = Some(b.iter());
                true
            }
            Err(e) => {
                self.err = Some(e);
                false
            }
        }
    }

    /// Advances over empty or exhausted data blocks.
    fn skip_empty(&mut self) {
        while self.data.as_ref().is_none_or(|d| !d.valid()) {
            if !self.index.valid() || self.err.is_some() {
                self.data = None;
                return;
            }
            self.index.next();
            if !self.load_block() {
                return;
            }
            self.data.as_mut().unwrap().seek_to_first();
        }
    }
}

impl InternalIterator for TableIterator {
    fn valid(&self) -> bool {
        self.data.as_ref().is_some_and(|d| d.valid())
    }
    fn seek_to_first(&mut self) {
        self.index.seek_to_first();
        if self.load_block() {
            self.data.as_mut().unwrap().seek_to_first();
        }
        self.skip_empty();
    }
    fn seek(&mut self, target: &[u8]) {
        self.index.seek(target);
        if self.load_block() {
            self.data.as_mut().unwrap().seek(target);
        }
        self.skip_empty();
    }
    fn next(&mut self) {
        self.data.as_mut().unwrap().next();
        self.skip_empty();
    }
    fn key(&self) -> &[u8] {
        self.data.as_ref().unwrap().key()
    }
    fn value(&self) -> &[u8] {
        self.data.as_ref().unwrap().value()
    }
    fn status(&self) -> Result<()> {
        if let Some(e) = &self.err {
            return Err(e.clone());
        }
        self.index.status()?;
        if let Some(d) = &self.data {
            d.status()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::{FaultFs, FileSystem};
    use crate::key::{internal_key, lookup_key, ValueType};
    use std::path::Path;

    fn build(fs: &FaultFs, n: u32) -> Arc<Table> {
        let p = Path::new("/t/1.sst");
        let mut b = TableBuilder::new(
            fs.create(p).unwrap(),
            TableOptions {
                block_size: 256,
                ..Default::default()
            },
        );
        for i in 0..n {
            let k = format!("key{:06}", i);
            b.add(
                &internal_key(k.as_bytes(), 10, ValueType::Value),
                format!("val{i}").as_bytes(),
            )
            .unwrap();
            if i % 10 == 0 {
                b.add(&internal_key(k.as_bytes(), 5, ValueType::Deletion), b"")
                    .unwrap();
            }
        }
        b.finish().unwrap();
        let stats = Arc::new(Stats::default());
        Arc::new(
            Table::open(
                fs.open(p).unwrap(),
                1,
                Some(Arc::new(BlockCache::new(1 << 20))),
                stats,
            )
            .unwrap(),
        )
    }

    #[test]
    fn point_lookups() {
        let fs = FaultFs::new(1);
        let t = build(&fs, 1000);
        assert_eq!(
            t.get(&lookup_key(b"key000123", 100)).unwrap(),
            Lookup::Found(b"val123".to_vec())
        );
        assert_eq!(
            t.get(&lookup_key(b"key000120", 7)).unwrap(),
            Lookup::Deleted
        );
        assert_eq!(
            t.get(&lookup_key(b"key000121", 7)).unwrap(),
            Lookup::NotFound
        );
        assert_eq!(t.get(&lookup_key(b"nope", 100)).unwrap(), Lookup::NotFound);
    }

    #[test]
    fn full_scan_and_seek() {
        let fs = FaultFs::new(1);
        let t = build(&fs, 500);
        let mut it = t.iter();
        it.seek_to_first();
        let mut n = 0;
        while it.valid() {
            n += 1;
            it.next();
        }
        it.status().unwrap();
        assert_eq!(n, 550);
        it.seek(&lookup_key(b"key000250", 100));
        assert_eq!(key::user_key(it.key()), b"key000250");
    }

    #[test]
    fn detects_corruption() {
        let fs = FaultFs::new(1);
        let p = Path::new("/t/2.sst");
        let mut b = TableBuilder::new(fs.create(p).unwrap(), TableOptions::default());
        for i in 0..100u32 {
            b.add(&internal_key(&i.to_be_bytes(), 1, ValueType::Value), b"v")
                .unwrap();
        }
        b.finish().unwrap();
        let mut data = fs.read_all(p).unwrap();
        data[10] ^= 0xff;
        let p2 = Path::new("/t/3.sst");
        let mut w = fs.create(p2).unwrap();
        w.append(&data).unwrap();
        let t = Arc::new(
            Table::open(fs.open(p2).unwrap(), 3, None, Arc::new(Stats::default())).unwrap(),
        );
        let mut it = t.iter();
        it.seek_to_first();
        assert!(it.status().is_err());
    }
}
