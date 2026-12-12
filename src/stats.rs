//! Engine-wide counters used to compute write and read amplification.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Default)]
pub struct Stats {
    /// Key + value bytes handed to `write` by users.
    pub user_bytes_written: AtomicU64,
    pub wal_bytes_written: AtomicU64,
    pub flush_bytes_written: AtomicU64,
    pub compaction_bytes_read: AtomicU64,
    pub compaction_bytes_written: AtomicU64,
    pub flushes: AtomicU64,
    pub compactions: AtomicU64,
    pub trivial_moves: AtomicU64,
    pub gets: AtomicU64,
    /// SSTables consulted by gets (bloom checked).
    pub get_tables_checked: AtomicU64,
    /// SSTables skipped by their bloom filter.
    pub get_bloom_negatives: AtomicU64,
    /// Data/index blocks read from disk (cache misses), by any reader.
    pub block_reads: AtomicU64,
    pub block_read_bytes: AtomicU64,
    pub write_stalls: AtomicU64,
}

/// A point-in-time copy of [`Stats`] plus derived ratios.
#[derive(Debug, Clone, Default)]
pub struct StatsSnapshot {
    pub user_bytes_written: u64,
    pub wal_bytes_written: u64,
    pub flush_bytes_written: u64,
    pub compaction_bytes_read: u64,
    pub compaction_bytes_written: u64,
    pub flushes: u64,
    pub compactions: u64,
    pub trivial_moves: u64,
    pub gets: u64,
    pub get_tables_checked: u64,
    pub get_bloom_negatives: u64,
    pub block_reads: u64,
    pub block_read_bytes: u64,
    pub write_stalls: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
}

impl Stats {
    pub fn add(c: &AtomicU64, n: u64) {
        c.fetch_add(n, Relaxed);
    }

    pub fn snapshot(&self) -> StatsSnapshot {
        StatsSnapshot {
            user_bytes_written: self.user_bytes_written.load(Relaxed),
            wal_bytes_written: self.wal_bytes_written.load(Relaxed),
            flush_bytes_written: self.flush_bytes_written.load(Relaxed),
            compaction_bytes_read: self.compaction_bytes_read.load(Relaxed),
            compaction_bytes_written: self.compaction_bytes_written.load(Relaxed),
            flushes: self.flushes.load(Relaxed),
            compactions: self.compactions.load(Relaxed),
            trivial_moves: self.trivial_moves.load(Relaxed),
            gets: self.gets.load(Relaxed),
            get_tables_checked: self.get_tables_checked.load(Relaxed),
            get_bloom_negatives: self.get_bloom_negatives.load(Relaxed),
            block_reads: self.block_reads.load(Relaxed),
            block_read_bytes: self.block_read_bytes.load(Relaxed),
            write_stalls: self.write_stalls.load(Relaxed),
            cache_hits: 0,
            cache_misses: 0,
        }
    }
}

impl StatsSnapshot {
    /// Bytes written to disk (WAL + flushes + compactions) per user byte.
    pub fn write_amplification(&self) -> f64 {
        if self.user_bytes_written == 0 {
            return 0.0;
        }
        (self.wal_bytes_written + self.flush_bytes_written + self.compaction_bytes_written) as f64
            / self.user_bytes_written as f64
    }

    /// Same, excluding the WAL (comparable to RocksDB's per-level W-Amp).
    pub fn write_amplification_excluding_wal(&self) -> f64 {
        if self.user_bytes_written == 0 {
            return 0.0;
        }
        (self.flush_bytes_written + self.compaction_bytes_written) as f64
            / self.user_bytes_written as f64
    }

    /// SSTables whose bloom filter was checked per get.
    pub fn tables_checked_per_get(&self) -> f64 {
        if self.gets == 0 {
            return 0.0;
        }
        self.get_tables_checked as f64 / self.gets as f64
    }

    /// Delta between two snapshots (counters only).
    pub fn since(&self, earlier: &StatsSnapshot) -> StatsSnapshot {
        StatsSnapshot {
            user_bytes_written: self.user_bytes_written - earlier.user_bytes_written,
            wal_bytes_written: self.wal_bytes_written - earlier.wal_bytes_written,
            flush_bytes_written: self.flush_bytes_written - earlier.flush_bytes_written,
            compaction_bytes_read: self.compaction_bytes_read - earlier.compaction_bytes_read,
            compaction_bytes_written: self.compaction_bytes_written
                - earlier.compaction_bytes_written,
            flushes: self.flushes - earlier.flushes,
            compactions: self.compactions - earlier.compactions,
            trivial_moves: self.trivial_moves - earlier.trivial_moves,
            gets: self.gets - earlier.gets,
            get_tables_checked: self.get_tables_checked - earlier.get_tables_checked,
            get_bloom_negatives: self.get_bloom_negatives - earlier.get_bloom_negatives,
            block_reads: self.block_reads - earlier.block_reads,
            block_read_bytes: self.block_read_bytes - earlier.block_read_bytes,
            write_stalls: self.write_stalls - earlier.write_stalls,
            cache_hits: self.cache_hits - earlier.cache_hits,
            cache_misses: self.cache_misses - earlier.cache_misses,
        }
    }
}
