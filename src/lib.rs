//! LSMDB: an LSM-tree key-value storage engine.
//!
//! See the README for the design. The main entry point is [`Db`].

pub mod batch;
pub mod block;
pub mod bloom;
pub mod cache;
pub mod coding;
pub mod error;
pub mod fs;
pub mod iter;
pub mod key;
pub mod log;
pub mod memtable;
pub mod skiplist;
pub mod stats;
pub mod table;
pub mod table_cache;
pub mod version;
pub mod db;

pub use batch::WriteBatch;
pub use db::{Db, DbIterator, Options, ReadOptions, Snapshot, WriteOptions};
pub use error::{Error, Result};
pub use fs::{FaultFs, FileSystem, PosixFs};
pub use stats::StatsSnapshot;
pub mod capi;
