//! Helper for the kill -9 test: writes keys `<prefix>-<i>` with fsync and
//! prints `acked <i>` after each write is acknowledged, until killed.
use lsmdb::{Db, Options, WriteBatch, WriteOptions};

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let (dir, prefix, sync) = (
        &args[1],
        &args[2],
        args.get(3).map(|s| s == "sync").unwrap_or(true),
    );
    let opts = Options {
        write_buffer_size: 64 << 10,
        max_file_size: 32 << 10,
        l1_max_bytes: 128 << 10,
        level_multiplier: 4,
        ..Options::default()
    };
    let db = Db::open(dir, opts).expect("open");
    use std::io::Write;
    let stdout = std::io::stdout();
    for i in 0u64.. {
        let mut b = WriteBatch::new();
        b.put(
            format!("{prefix}-{i:08}").as_bytes(),
            format!("value-{prefix}-{i}").repeat(4).as_bytes(),
        );
        db.write(b, WriteOptions { sync }).expect("write");
        let mut out = stdout.lock();
        writeln!(out, "acked {i}").unwrap();
        out.flush().unwrap();
    }
}
