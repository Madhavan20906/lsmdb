#![allow(dead_code)]
use lsmdb::{FaultFs, Options};
use std::sync::Arc;

/// Options with tiny buffers so a few thousand keys exercise flushes,
/// multi-level compaction and file splitting.
pub fn small_options() -> Options {
    Options {
        write_buffer_size: 32 << 10,
        max_file_size: 16 << 10,
        block_size: 1024,
        l1_max_bytes: 64 << 10,
        level_multiplier: 4,
        block_cache_bytes: 256 << 10,
        ..Options::default()
    }
}

pub fn fault_options(fs: &FaultFs) -> Options {
    Options {
        fs: Arc::new(fs.clone()),
        ..small_options()
    }
}

pub fn key(i: u64) -> Vec<u8> {
    format!("key{i:08}").into_bytes()
}

pub fn value(i: u64, gen: u64) -> Vec<u8> {
    let mut v = format!("value-{i}-{gen}-").into_bytes();
    v.resize(40 + (i % 50) as usize, b'x');
    v
}
