//! Iterators over internal keys, and the merging iterator that combines them.

use crate::error::Result;
use crate::key;
use std::cmp::Ordering;

/// A forward iterator over (internal key, value) pairs in internal-key order.
pub trait InternalIterator: Send {
    fn valid(&self) -> bool;
    fn seek_to_first(&mut self);
    /// Positions at the first entry with internal key >= `target`.
    fn seek(&mut self, target: &[u8]);
    fn next(&mut self);
    fn key(&self) -> &[u8];
    fn value(&self) -> &[u8];
    fn status(&self) -> Result<()> {
        Ok(())
    }
}

pub type BoxIter = Box<dyn InternalIterator>;

/// Merges several sorted iterators into one sorted stream. Children are
/// few (memtables + L0 files + one per level), so a linear scan for the
/// minimum beats a heap in practice.
pub struct MergingIterator {
    children: Vec<BoxIter>,
    current: Option<usize>,
}

impl MergingIterator {
    pub fn new(children: Vec<BoxIter>) -> Self {
        MergingIterator {
            children,
            current: None,
        }
    }

    fn find_smallest(&mut self) {
        let mut best: Option<usize> = None;
        for (i, c) in self.children.iter().enumerate() {
            if !c.valid() {
                continue;
            }
            best = match best {
                None => Some(i),
                Some(b) => {
                    if key::compare(c.key(), self.children[b].key()) == Ordering::Less {
                        Some(i)
                    } else {
                        Some(b)
                    }
                }
            };
        }
        self.current = best;
    }
}

impl InternalIterator for MergingIterator {
    fn valid(&self) -> bool {
        self.current.is_some()
    }
    fn seek_to_first(&mut self) {
        for c in &mut self.children {
            c.seek_to_first();
        }
        self.find_smallest();
    }
    fn seek(&mut self, target: &[u8]) {
        for c in &mut self.children {
            c.seek(target);
        }
        self.find_smallest();
    }
    fn next(&mut self) {
        if let Some(i) = self.current {
            self.children[i].next();
            self.find_smallest();
        }
    }
    fn key(&self) -> &[u8] {
        self.children[self.current.unwrap()].key()
    }
    fn value(&self) -> &[u8] {
        self.children[self.current.unwrap()].value()
    }
    fn status(&self) -> Result<()> {
        for c in &self.children {
            c.status()?;
        }
        Ok(())
    }
}

/// An iterator over an in-memory sorted vector, used in tests.
#[cfg(test)]
pub struct VecIter {
    pub items: Vec<(Vec<u8>, Vec<u8>)>,
    pub pos: usize,
}

#[cfg(test)]
impl InternalIterator for VecIter {
    fn valid(&self) -> bool {
        self.pos < self.items.len()
    }
    fn seek_to_first(&mut self) {
        self.pos = 0;
    }
    fn seek(&mut self, target: &[u8]) {
        self.pos = self
            .items
            .partition_point(|(k, _)| key::compare(k, target) == Ordering::Less);
    }
    fn next(&mut self) {
        self.pos += 1;
    }
    fn key(&self) -> &[u8] {
        &self.items[self.pos].0
    }
    fn value(&self) -> &[u8] {
        &self.items[self.pos].1
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::{internal_key, ValueType};

    fn vi(keys: &[(&str, u64)]) -> BoxIter {
        Box::new(VecIter {
            items: keys
                .iter()
                .map(|(k, s)| (internal_key(k.as_bytes(), *s, ValueType::Value), vec![]))
                .collect(),
            pos: 0,
        })
    }

    #[test]
    fn merges_in_order() {
        let mut m = MergingIterator::new(vec![
            vi(&[("a", 3), ("c", 1)]),
            vi(&[("a", 5), ("b", 2)]),
            vi(&[]),
        ]);
        m.seek_to_first();
        let mut got = Vec::new();
        while m.valid() {
            let p = key::parse(m.key()).unwrap();
            got.push((String::from_utf8(p.user_key.to_vec()).unwrap(), p.seq));
            m.next();
        }
        assert_eq!(
            got,
            vec![
                ("a".into(), 5),
                ("a".into(), 3),
                ("b".into(), 2),
                ("c".into(), 1)
            ]
        );
    }
}
