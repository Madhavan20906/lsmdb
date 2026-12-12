//! The in-memory write buffer: a skip list of internal keys.

use crate::iter::InternalIterator;
use crate::key::{self, SequenceNumber, ValueType};
use crate::skiplist::{Cursor, SkipList};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Result of a point lookup in one layer of the tree.
#[derive(Debug, PartialEq, Eq)]
pub enum Lookup {
    Found(Vec<u8>),
    Deleted,
    NotFound,
}

pub struct MemTable {
    list: SkipList,
    bytes: AtomicUsize,
}

impl Default for MemTable {
    fn default() -> Self {
        Self::new()
    }
}

impl MemTable {
    pub fn new() -> Self {
        MemTable {
            list: SkipList::new(),
            bytes: AtomicUsize::new(0),
        }
    }

    pub fn add(&self, seq: SequenceNumber, t: ValueType, user_key: &[u8], value: &[u8]) {
        let ikey = key::internal_key(user_key, seq, t);
        self.list.insert(&ikey, value);
        // key + value + node overhead (pointers, boxes)
        self.bytes
            .fetch_add(ikey.len() + value.len() + 64, Ordering::Relaxed);
    }

    pub fn approximate_memory(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }

    pub fn len(&self) -> usize {
        self.list.len()
    }

    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    /// Looks up the newest version of `user_key` with sequence <= `seq`.
    pub fn get(&self, user_key: &[u8], seq: SequenceNumber) -> Lookup {
        let lk = key::lookup_key(user_key, seq);
        let mut c = unsafe { Cursor::new(&self.list) };
        c.seek(&lk);
        if c.valid() {
            let p = key::parse(c.key()).expect("valid internal key");
            if p.user_key == user_key {
                return match p.vtype {
                    ValueType::Value => Lookup::Found(c.value().to_vec()),
                    ValueType::Deletion => Lookup::Deleted,
                };
            }
        }
        Lookup::NotFound
    }

    pub fn iter(self: &Arc<Self>) -> MemTableIterator {
        let cursor = unsafe { Cursor::new(&self.list) };
        MemTableIterator {
            _mem: self.clone(),
            cursor,
        }
    }
}

/// Owns an `Arc<MemTable>` so the skip list outlives the cursor.
pub struct MemTableIterator {
    _mem: Arc<MemTable>,
    cursor: Cursor,
}

impl InternalIterator for MemTableIterator {
    fn valid(&self) -> bool {
        self.cursor.valid()
    }
    fn seek_to_first(&mut self) {
        self.cursor.seek_to_first()
    }
    fn seek(&mut self, target: &[u8]) {
        self.cursor.seek(target)
    }
    fn next(&mut self) {
        self.cursor.next()
    }
    fn key(&self) -> &[u8] {
        self.cursor.key()
    }
    fn value(&self) -> &[u8] {
        self.cursor.value()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_and_tombstones() {
        let m = MemTable::new();
        m.add(1, ValueType::Value, b"k", b"v1");
        m.add(2, ValueType::Value, b"k", b"v2");
        m.add(3, ValueType::Deletion, b"k", b"");
        assert_eq!(m.get(b"k", 1), Lookup::Found(b"v1".to_vec()));
        assert_eq!(m.get(b"k", 2), Lookup::Found(b"v2".to_vec()));
        assert_eq!(m.get(b"k", 3), Lookup::Deleted);
        assert_eq!(m.get(b"k", 0), Lookup::NotFound);
        assert_eq!(m.get(b"j", 9), Lookup::NotFound);
    }
}
