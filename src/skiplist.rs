//! A concurrent skip list: one writer at a time, any number of lock-free readers.
//!
//! This is the LevelDB design. Nodes are never removed or freed while the list
//! is alive, and a new node is fully initialised before it is published with a
//! `Release` store into its predecessors' `next` pointers. Readers only ever
//! follow pointers with `Acquire` loads, so they see either the old list or the
//! new list with the node completely built, and never take a lock.
//!
//! Writers are serialised by an internal mutex that readers never touch.

use crate::key;
use std::cmp::Ordering as CmpOrdering;
use std::ptr;
use std::sync::atomic::{AtomicPtr, AtomicUsize, Ordering};
use std::sync::Mutex;

pub const MAX_HEIGHT: usize = 12;
const BRANCHING: u64 = 4;

struct Node {
    key: Box<[u8]>,
    value: Box<[u8]>,
    next: Box<[AtomicPtr<Node>]>,
}

impl Node {
    fn alloc(key: &[u8], value: &[u8], height: usize) -> *mut Node {
        let next = (0..height)
            .map(|_| AtomicPtr::new(ptr::null_mut()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Box::into_raw(Box::new(Node {
            key: key.into(),
            value: value.into(),
            next,
        }))
    }
    #[inline]
    fn next(&self, level: usize) -> *mut Node {
        self.next[level].load(Ordering::Acquire)
    }
}

struct WriterState {
    rng: u64,
    /// Every allocated node, freed on drop.
    nodes: Vec<*mut Node>,
}

pub struct SkipList {
    head: *mut Node,
    max_height: AtomicUsize,
    len: AtomicUsize,
    writer: Mutex<WriterState>,
}

// SAFETY: nodes are immutable after publication except for their atomic next
// pointers; mutation of the structure is serialised by `writer`.
unsafe impl Send for SkipList {}
unsafe impl Sync for SkipList {}

impl Default for SkipList {
    fn default() -> Self {
        Self::new()
    }
}

impl SkipList {
    pub fn new() -> Self {
        SkipList {
            head: Node::alloc(&[], &[], MAX_HEIGHT),
            max_height: AtomicUsize::new(1),
            len: AtomicUsize::new(0),
            writer: Mutex::new(WriterState {
                rng: 0xdeadbeef,
                nodes: Vec::new(),
            }),
        }
    }

    pub fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn random_height(rng: &mut u64) -> usize {
        let mut h = 1;
        loop {
            *rng ^= *rng << 13;
            *rng ^= *rng >> 7;
            *rng ^= *rng << 17;
            if h < MAX_HEIGHT && (*rng).is_multiple_of(BRANCHING) {
                h += 1;
            } else {
                return h;
            }
        }
    }

    /// Returns the first node whose key is >= `target`, filling `prev` with
    /// the last node before it at each level.
    fn find_ge(&self, target: &[u8], mut prev: Option<&mut [*mut Node; MAX_HEIGHT]>) -> *mut Node {
        let mut x = self.head;
        let mut level = self.max_height.load(Ordering::Acquire) - 1;
        loop {
            // SAFETY: x is head or a published node; nodes live as long as self.
            let next = unsafe { (*x).next(level) };
            let go_right = !next.is_null()
                && unsafe { key::compare(&(*next).key, target) } == CmpOrdering::Less;
            if go_right {
                x = next;
            } else {
                if let Some(p) = prev.as_deref_mut() {
                    p[level] = x;
                }
                if level == 0 {
                    return next;
                }
                level -= 1;
            }
        }
    }

    /// Inserts an entry. Internal keys are unique (they carry a sequence
    /// number), so duplicates are a caller bug.
    pub fn insert(&self, ikey: &[u8], value: &[u8]) {
        let mut w = self.writer.lock().unwrap();
        let mut prev = [ptr::null_mut(); MAX_HEIGHT];
        let found = self.find_ge(ikey, Some(&mut prev));
        debug_assert!(
            found.is_null() || unsafe { key::compare(&(*found).key, ikey) } != CmpOrdering::Equal
        );
        let height = Self::random_height(&mut w.rng);
        let cur_max = self.max_height.load(Ordering::Relaxed);
        if height > cur_max {
            for p in prev.iter_mut().take(height).skip(cur_max) {
                *p = self.head;
            }
            // Readers that see the new height before the node is linked just
            // find null at the new levels of head and drop down.
            self.max_height.store(height, Ordering::Release);
        }
        let node = Node::alloc(ikey, value, height);
        w.nodes.push(node);
        for (i, &p) in prev.iter().enumerate().take(height) {
            // SAFETY: node is private until the Release store below publishes it.
            unsafe {
                (*node).next[i].store((*p).next[i].load(Ordering::Relaxed), Ordering::Relaxed);
                (*p).next[i].store(node, Ordering::Release);
            }
        }
        self.len.fetch_add(1, Ordering::Release);
    }
}

impl Drop for SkipList {
    fn drop(&mut self) {
        let w = self.writer.get_mut().unwrap();
        for &n in &w.nodes {
            // SAFETY: we own every node and nobody can reference them any more.
            unsafe { drop(Box::from_raw(n)) };
        }
        unsafe { drop(Box::from_raw(self.head)) };
    }
}

/// A cursor into a skip list. It borrows the list through a raw pointer, so
/// the owner (a memtable iterator) must keep the list alive.
pub struct Cursor {
    list: *const SkipList,
    node: *mut Node,
}

unsafe impl Send for Cursor {}

impl Cursor {
    /// # Safety
    /// `list` must outlive the cursor.
    pub unsafe fn new(list: *const SkipList) -> Cursor {
        Cursor {
            list,
            node: ptr::null_mut(),
        }
    }
    pub fn valid(&self) -> bool {
        !self.node.is_null()
    }
    pub fn key(&self) -> &[u8] {
        unsafe { &(*self.node).key }
    }
    pub fn value(&self) -> &[u8] {
        unsafe { &(*self.node).value }
    }
    pub fn next(&mut self) {
        self.node = unsafe { (*self.node).next(0) };
    }
    pub fn seek(&mut self, target: &[u8]) {
        self.node = unsafe { (*self.list).find_ge(target, None) };
    }
    pub fn seek_to_first(&mut self) {
        self.node = unsafe { (*(*self.list).head).next(0) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::{internal_key, ValueType};
    use std::sync::Arc;

    #[test]
    fn insert_and_scan_sorted() {
        let l = SkipList::new();
        let mut keys: Vec<u32> = (0..2000).map(|i| (i * 7919) % 2000).collect();
        for &k in &keys {
            l.insert(&internal_key(&k.to_be_bytes(), 1, ValueType::Value), b"v");
        }
        keys.sort();
        let mut c = unsafe { Cursor::new(&l) };
        c.seek_to_first();
        let mut got = Vec::new();
        while c.valid() {
            got.push(u32::from_be_bytes(
                key::user_key(c.key()).try_into().unwrap(),
            ));
            c.next();
        }
        assert_eq!(got, keys);
        c.seek(&internal_key(
            &500u32.to_be_bytes(),
            u64::MAX >> 8,
            ValueType::Value,
        ));
        assert_eq!(key::user_key(c.key()), 500u32.to_be_bytes());
    }

    #[test]
    fn readers_run_alongside_writer() {
        let l = Arc::new(SkipList::new());
        let w = {
            let l = l.clone();
            std::thread::spawn(move || {
                for i in 0..20000u32 {
                    l.insert(
                        &internal_key(&i.to_be_bytes(), 1, ValueType::Value),
                        &i.to_le_bytes(),
                    );
                }
            })
        };
        let readers: Vec<_> = (0..3)
            .map(|_| {
                let l = l.clone();
                std::thread::spawn(move || {
                    for _ in 0..50 {
                        let mut c = unsafe { Cursor::new(&*l) };
                        c.seek_to_first();
                        let mut last: Option<u32> = None;
                        while c.valid() {
                            let k = u32::from_be_bytes(key::user_key(c.key()).try_into().unwrap());
                            assert_eq!(c.value(), &k.to_le_bytes());
                            if let Some(p) = last {
                                assert!(k > p);
                            }
                            last = Some(k);
                            c.next();
                        }
                    }
                })
            })
            .collect();
        w.join().unwrap();
        for r in readers {
            r.join().unwrap();
        }
        assert_eq!(l.len(), 20000);
    }
}
