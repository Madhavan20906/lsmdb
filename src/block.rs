//! Data and index blocks with prefix-compressed keys.
//!
//! ```text
//! entry   := varint32 shared | varint32 unshared | varint32 value_len
//!            | key[shared..] | value
//! block   := entry* | fixed32 restart_offset* | fixed32 num_restarts
//! ```
//!
//! Every `restart_interval` entries the key is stored whole (shared = 0) and
//! its offset recorded as a restart point, so a seek binary-searches the
//! restart points and then scans at most `restart_interval` entries.

use crate::coding::{decode_fixed32, get_varint32, put_fixed32, put_varint32};
use crate::error::{corruption, Error, Result};
use crate::iter::InternalIterator;
use crate::key;
use std::cmp::Ordering;
use std::sync::Arc;

pub struct BlockBuilder {
    buf: Vec<u8>,
    restarts: Vec<u32>,
    counter: usize,
    restart_interval: usize,
    last_key: Vec<u8>,
    entries: usize,
}

impl BlockBuilder {
    pub fn new(restart_interval: usize) -> Self {
        BlockBuilder {
            buf: Vec::new(),
            restarts: vec![0],
            counter: 0,
            restart_interval,
            last_key: Vec::new(),
            entries: 0,
        }
    }

    pub fn add(&mut self, k: &[u8], v: &[u8]) {
        debug_assert!(self.entries == 0 || key::compare(k, &self.last_key) == Ordering::Greater);
        let mut shared = 0;
        if self.counter < self.restart_interval {
            let max = self.last_key.len().min(k.len());
            while shared < max && self.last_key[shared] == k[shared] {
                shared += 1;
            }
        } else {
            self.restarts.push(self.buf.len() as u32);
            self.counter = 0;
        }
        put_varint32(&mut self.buf, shared as u32);
        put_varint32(&mut self.buf, (k.len() - shared) as u32);
        put_varint32(&mut self.buf, v.len() as u32);
        self.buf.extend_from_slice(&k[shared..]);
        self.buf.extend_from_slice(v);
        self.last_key.clear();
        self.last_key.extend_from_slice(k);
        self.counter += 1;
        self.entries += 1;
    }

    pub fn estimated_size(&self) -> usize {
        self.buf.len() + self.restarts.len() * 4 + 4
    }

    pub fn is_empty(&self) -> bool {
        self.entries == 0
    }

    pub fn last_key(&self) -> &[u8] {
        &self.last_key
    }

    /// Returns the finished block and resets the builder.
    pub fn finish(&mut self) -> Vec<u8> {
        let mut out = std::mem::take(&mut self.buf);
        for &r in &self.restarts {
            put_fixed32(&mut out, r);
        }
        put_fixed32(&mut out, self.restarts.len() as u32);
        self.restarts = vec![0];
        self.counter = 0;
        self.last_key.clear();
        self.entries = 0;
        out
    }
}

pub struct Block {
    data: Vec<u8>,
    restart_offset: usize,
    num_restarts: usize,
}

impl Block {
    pub fn new(data: Vec<u8>) -> Result<Block> {
        if data.len() < 4 {
            return corruption("block too small");
        }
        let num_restarts = decode_fixed32(&data[data.len() - 4..]) as usize;
        let need = num_restarts.checked_mul(4).and_then(|x| x.checked_add(4));
        match need {
            Some(n) if n <= data.len() && num_restarts > 0 => Ok(Block {
                restart_offset: data.len() - n,
                num_restarts,
                data,
            }),
            _ => corruption("bad block restart array"),
        }
    }

    pub fn size(&self) -> usize {
        self.data.len()
    }

    fn restart_point(&self, i: usize) -> usize {
        decode_fixed32(&self.data[self.restart_offset + 4 * i..]) as usize
    }

    pub fn iter(self: &Arc<Self>) -> BlockIter {
        BlockIter {
            block: self.clone(),
            offset: self.restart_offset, // invalid
            next_offset: self.restart_offset,
            key: Vec::new(),
            value: (0, 0),
            err: None,
        }
    }
}

pub struct BlockIter {
    block: Arc<Block>,
    /// Offset of the current entry; == restart_offset when invalid.
    offset: usize,
    next_offset: usize,
    key: Vec<u8>,
    value: (usize, usize),
    err: Option<Error>,
}

impl BlockIter {
    /// Decodes the entry at `next_offset`. Returns false at end or on error.
    fn parse_next(&mut self) -> bool {
        let data = &self.block.data;
        let limit = self.block.restart_offset;
        self.offset = self.next_offset;
        if self.offset >= limit {
            self.offset = limit;
            return false;
        }
        let mut p = self.offset;
        let read = |p: &mut usize| -> Option<u32> {
            let (v, n) = get_varint32(&data[*p..limit])?;
            *p += n;
            Some(v)
        };
        let (Some(shared), Some(unshared), Some(vlen)) = (read(&mut p), read(&mut p), read(&mut p))
        else {
            return self.corrupt();
        };
        let (shared, unshared, vlen) = (shared as usize, unshared as usize, vlen as usize);
        if shared > self.key.len() || p + unshared + vlen > limit {
            return self.corrupt();
        }
        self.key.truncate(shared);
        self.key.extend_from_slice(&data[p..p + unshared]);
        p += unshared;
        self.value = (p, p + vlen);
        self.next_offset = p + vlen;
        true
    }

    fn corrupt(&mut self) -> bool {
        self.err = Some(Error::Corruption("bad block entry".into()));
        self.offset = self.block.restart_offset;
        false
    }

    fn seek_to_restart(&mut self, i: usize) {
        self.key.clear();
        self.next_offset = self.block.restart_point(i);
    }
}

impl InternalIterator for BlockIter {
    fn valid(&self) -> bool {
        self.offset < self.block.restart_offset
    }
    fn seek_to_first(&mut self) {
        self.seek_to_restart(0);
        self.parse_next();
    }
    fn seek(&mut self, target: &[u8]) {
        // Binary search for the last restart point whose key < target.
        let (mut lo, mut hi) = (0, self.block.num_restarts - 1);
        while lo < hi {
            let mid = (lo + hi).div_ceil(2);
            self.seek_to_restart(mid);
            if !self.parse_next() {
                return;
            }
            if key::compare(&self.key, target) == Ordering::Less {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        self.seek_to_restart(lo);
        while self.parse_next() {
            if key::compare(&self.key, target) != Ordering::Less {
                return;
            }
        }
    }
    fn next(&mut self) {
        self.parse_next();
    }
    fn key(&self) -> &[u8] {
        &self.key
    }
    fn value(&self) -> &[u8] {
        &self.block.data[self.value.0..self.value.1]
    }
    fn status(&self) -> Result<()> {
        match &self.err {
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::{internal_key, ValueType};

    #[test]
    fn build_and_seek() {
        let mut b = BlockBuilder::new(4);
        let keys: Vec<Vec<u8>> = (0..100u32)
            .map(|i| internal_key(format!("key{:05}", i * 2).as_bytes(), 1, ValueType::Value))
            .collect();
        for (i, k) in keys.iter().enumerate() {
            b.add(k, format!("v{i}").as_bytes());
        }
        let block = Arc::new(Block::new(b.finish()).unwrap());
        let mut it = block.iter();
        it.seek_to_first();
        let mut n = 0;
        while it.valid() {
            assert_eq!(it.key(), &keys[n][..]);
            assert_eq!(it.value(), format!("v{n}").as_bytes());
            n += 1;
            it.next();
        }
        assert_eq!(n, 100);
        // seek to an absent key lands on the next one
        it.seek(&internal_key(b"key00051", 1, ValueType::Value));
        assert_eq!(key::user_key(it.key()), b"key00052");
        it.seek(&internal_key(b"key00000", 1, ValueType::Value));
        assert_eq!(key::user_key(it.key()), b"key00000");
        it.seek(&internal_key(b"zzz", 1, ValueType::Value));
        assert!(!it.valid());
    }
}
