//! Keeps open SSTable readers, keyed by file number.

use crate::cache::BlockCache;
use crate::error::Result;
use crate::fs::FileSystem;
use crate::stats::Stats;
use crate::table::Table;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

pub fn table_file_name(dir: &std::path::Path, number: u64) -> PathBuf {
    dir.join(format!("{number:06}.sst"))
}

pub struct TableCache {
    dir: PathBuf,
    fs: Arc<dyn FileSystem>,
    block_cache: Option<Arc<BlockCache>>,
    stats: Arc<Stats>,
    tables: Mutex<HashMap<u64, Arc<Table>>>,
}

impl TableCache {
    pub fn new(
        dir: PathBuf,
        fs: Arc<dyn FileSystem>,
        block_cache: Option<Arc<BlockCache>>,
        stats: Arc<Stats>,
    ) -> Self {
        TableCache {
            dir,
            fs,
            block_cache,
            stats,
            tables: Mutex::new(HashMap::new()),
        }
    }

    pub fn get(&self, number: u64) -> Result<Arc<Table>> {
        if let Some(t) = self.tables.lock().unwrap().get(&number) {
            return Ok(t.clone());
        }
        // Open outside the lock; a racing opener just wins or loses the insert.
        let file = self.fs.open(&table_file_name(&self.dir, number))?;
        let t = Arc::new(Table::open(
            file,
            number,
            self.block_cache.clone(),
            self.stats.clone(),
        )?);
        Ok(self
            .tables
            .lock()
            .unwrap()
            .entry(number)
            .or_insert(t)
            .clone())
    }

    pub fn evict(&self, number: u64) {
        self.tables.lock().unwrap().remove(&number);
    }
}
