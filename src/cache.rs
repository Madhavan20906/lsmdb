//! Sharded LRU cache of decoded blocks, keyed by (file number, block offset).
//!
//! File numbers are never reused, so blocks of deleted files simply age out.

use crate::block::Block;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

const SHARDS: usize = 16;

type Key = (u64, u64);

struct Shard {
    map: HashMap<Key, (Arc<Block>, u64)>,
    lru: BTreeMap<u64, Key>,
    tick: u64,
    usage: usize,
    capacity: usize,
}

impl Shard {
    fn get(&mut self, k: Key) -> Option<Arc<Block>> {
        self.tick += 1;
        let tick = self.tick;
        let (b, t) = self.map.get_mut(&k)?;
        self.lru.remove(t);
        *t = tick;
        self.lru.insert(tick, k);
        Some(b.clone())
    }

    fn insert(&mut self, k: Key, b: Arc<Block>) {
        self.tick += 1;
        let tick = self.tick;
        let size = b.size();
        if let Some((old, t)) = self.map.insert(k, (b, tick)) {
            self.lru.remove(&t);
            self.usage -= old.size();
        }
        self.lru.insert(tick, k);
        self.usage += size;
        while self.usage > self.capacity {
            let Some((_, victim)) = self.lru.pop_first() else {
                break;
            };
            if let Some((b, _)) = self.map.remove(&victim) {
                self.usage -= b.size();
            }
        }
    }
}

pub struct BlockCache {
    shards: Vec<Mutex<Shard>>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl BlockCache {
    pub fn new(capacity_bytes: usize) -> Self {
        BlockCache {
            shards: (0..SHARDS)
                .map(|_| {
                    Mutex::new(Shard {
                        map: HashMap::new(),
                        lru: BTreeMap::new(),
                        tick: 0,
                        usage: 0,
                        capacity: capacity_bytes / SHARDS,
                    })
                })
                .collect(),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    fn shard(&self, k: Key) -> &Mutex<Shard> {
        let h = k.0.wrapping_mul(0x9E3779B97F4A7C15) ^ k.1.wrapping_mul(0xC2B2AE3D27D4EB4F);
        &self.shards[(h >> 32) as usize % SHARDS]
    }

    pub fn get(&self, file: u64, offset: u64) -> Option<Arc<Block>> {
        let r = self
            .shard((file, offset))
            .lock()
            .unwrap()
            .get((file, offset));
        if r.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }
        r
    }

    pub fn insert(&self, file: u64, offset: u64, b: Arc<Block>) {
        self.shard((file, offset))
            .lock()
            .unwrap()
            .insert((file, offset), b);
    }

    pub fn usage(&self) -> usize {
        self.shards.iter().map(|s| s.lock().unwrap().usage).sum()
    }

    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    pub fn misses(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::BlockBuilder;

    fn block(n: usize) -> Arc<Block> {
        let mut b = BlockBuilder::new(16);
        b.add(
            &crate::key::internal_key(b"k", 1, crate::key::ValueType::Value),
            &vec![0u8; n],
        );
        Arc::new(Block::new(b.finish()).unwrap())
    }

    #[test]
    fn evicts_least_recently_used() {
        let c = BlockCache::new(SHARDS * 3000);
        // force everything into one shard's view by checking total usage bound
        for i in 0..1000 {
            c.insert(1, i, block(1000));
        }
        assert!(c.usage() <= SHARDS * 3000);
        c.insert(9, 9, block(10));
        assert!(c.get(9, 9).is_some());
        assert!(c.get(1, 0).is_none());
    }
}
