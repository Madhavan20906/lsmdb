//! db_bench-style benchmark driver, modelled on LevelDB/RocksDB `db_bench`.
//!
//! ```text
//! cargo run --release --bin db_bench -- --num 1000000 --value_size 100 \
//!     --benchmarks fillseq,fillrandom,overwrite,readrandom,readseq,fillsync
//! ```
//!
//! For each benchmark it prints throughput, latency percentiles and, for
//! write benchmarks, write amplification measured after background
//! compaction has caught up; for reads, tables checked and blocks read from
//! disk per lookup.

use lsmdb::{Db, Options, ReadOptions, StatsSnapshot, WriteBatch, WriteOptions};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone)]
struct Args {
    db: PathBuf,
    num: u64,
    reads: Option<u64>,
    value_size: usize,
    key_size: usize,
    benchmarks: Vec<String>,
    threads: usize,
    cache_size: usize,
    write_buffer_size: usize,
    json: Option<PathBuf>,
}

fn parse_args() -> Args {
    let mut a = Args {
        db: PathBuf::from("bench-data/lsmdb"),
        num: 1_000_000,
        reads: None,
        value_size: 100,
        key_size: 16,
        benchmarks: "fillseq,fillrandom,overwrite,readrandom,readseq"
            .split(',')
            .map(String::from)
            .collect(),
        threads: 1,
        cache_size: 8 << 20,
        write_buffer_size: 4 << 20,
        json: None,
    };
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < argv.len() {
        let (flag, val) = match argv[i].split_once('=') {
            Some((f, v)) => (f.to_string(), v.to_string()),
            None => {
                i += 1;
                (
                    argv[i - 1].clone(),
                    argv.get(i).cloned().unwrap_or_default(),
                )
            }
        };
        i += 1;
        match flag.trim_start_matches('-') {
            "db" => a.db = val.into(),
            "num" => a.num = val.parse().unwrap(),
            "reads" => a.reads = Some(val.parse().unwrap()),
            "value_size" => a.value_size = val.parse().unwrap(),
            "key_size" => a.key_size = val.parse().unwrap(),
            "benchmarks" => a.benchmarks = val.split(',').map(String::from).collect(),
            "threads" => a.threads = val.parse().unwrap(),
            "cache_size" => a.cache_size = val.parse().unwrap(),
            "write_buffer_size" => a.write_buffer_size = val.parse().unwrap(),
            "json" => a.json = Some(val.into()),
            other => panic!("unknown flag --{other}"),
        }
    }
    a
}

/// Small deterministic PRNG so runs are repeatable without extra deps.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^ (z >> 31)
    }
}

fn make_key(i: u64, size: usize) -> Vec<u8> {
    let s = format!("{i:0width$}", width = size);
    s.into_bytes()
}

fn make_value(rng: &mut Rng, size: usize) -> Vec<u8> {
    let mut v = Vec::with_capacity(size);
    while v.len() < size {
        v.extend_from_slice(&rng.next().to_le_bytes());
    }
    v.truncate(size);
    v
}

struct Hist(Vec<u64>);
impl Hist {
    fn pct(&self, p: f64) -> f64 {
        if self.0.is_empty() {
            return 0.0;
        }
        let idx = ((self.0.len() as f64 - 1.0) * p).round() as usize;
        self.0[idx] as f64 / 1000.0
    }
}

struct Report {
    name: String,
    ops: u64,
    secs: f64,
    bytes: u64,
    lat: Hist,
    stats: StatsSnapshot,
    levels: Vec<(usize, u64)>,
    is_write: bool,
}

impl Report {
    fn print(&self) {
        let micros_per_op = self.secs * 1e6 / self.ops as f64;
        let mbps = self.bytes as f64 / self.secs / 1048576.0;
        println!(
            "{:<12} : {:>9.3} micros/op {:>10.0} ops/sec {:>7.1} MB/s | p50 {:>7.2} us  p99 {:>8.2} us  p99.9 {:>8.2} us  max {:>9.2} us",
            self.name,
            micros_per_op,
            self.ops as f64 / self.secs,
            mbps,
            self.lat.pct(0.50),
            self.lat.pct(0.99),
            self.lat.pct(0.999),
            self.lat.pct(1.0),
        );
        let s = &self.stats;
        if self.is_write {
            println!(
                "{:<12}   write-amp {:.2} (incl. WAL) / {:.2} (excl. WAL); flushed {:.1} MB, compacted read {:.1} MB write {:.1} MB in {} compactions + {} trivial moves; stalls {}",
                "",
                s.write_amplification(),
                s.write_amplification_excluding_wal(),
                s.flush_bytes_written as f64 / 1048576.0,
                s.compaction_bytes_read as f64 / 1048576.0,
                s.compaction_bytes_written as f64 / 1048576.0,
                s.compactions,
                s.trivial_moves,
                s.write_stalls,
            );
        } else if s.gets > 0 {
            println!(
                "{:<12}   read-amp: {:.2} SSTables checked/get, {:.2} skipped by bloom/get, {:.3} blocks read from disk/get; cache hit rate {:.1}%",
                "",
                s.tables_checked_per_get(),
                s.get_bloom_negatives as f64 / s.gets as f64,
                s.block_reads as f64 / s.gets as f64,
                100.0 * s.cache_hits as f64 / (s.cache_hits + s.cache_misses).max(1) as f64,
            );
        }
        let lv: Vec<String> = self
            .levels
            .iter()
            .enumerate()
            .filter(|(_, l)| l.0 > 0)
            .map(|(i, l)| format!("L{i}:{}f/{:.1}MB", l.0, l.1 as f64 / 1048576.0))
            .collect();
        println!("{:<12}   levels {}", "", lv.join(" "));
    }

    fn json(&self) -> String {
        let s = &self.stats;
        format!(
            "{{\"name\":\"{}\",\"ops\":{},\"secs\":{:.4},\"ops_per_sec\":{:.1},\"mb_per_sec\":{:.2},\"p50_us\":{:.3},\"p99_us\":{:.3},\"p999_us\":{:.3},\"max_us\":{:.3},\"write_amp\":{:.3},\"write_amp_excl_wal\":{:.3},\"tables_per_get\":{:.3},\"blocks_read_per_get\":{:.4},\"compactions\":{}}}",
            self.name,
            self.ops,
            self.secs,
            self.ops as f64 / self.secs,
            self.bytes as f64 / self.secs / 1048576.0,
            self.lat.pct(0.5),
            self.lat.pct(0.99),
            self.lat.pct(0.999),
            self.lat.pct(1.0),
            if self.is_write { s.write_amplification() } else { 0.0 },
            if self.is_write { s.write_amplification_excluding_wal() } else { 0.0 },
            s.tables_checked_per_get(),
            if s.gets > 0 { s.block_reads as f64 / s.gets as f64 } else { 0.0 },
            s.compactions,
        )
    }
}

fn open(a: &Args, fresh: bool) -> Arc<Db> {
    if fresh {
        let _ = std::fs::remove_dir_all(&a.db);
    }
    let opts = Options {
        block_cache_bytes: a.cache_size,
        write_buffer_size: a.write_buffer_size,
        ..Options::default()
    };
    Arc::new(Db::open(&a.db, opts).expect("open db"))
}

/// Runs `per_thread(thread, ops, latencies)` on `threads` threads.
fn run_threads(
    threads: usize,
    f: impl Fn(usize, &mut Vec<u64>) -> u64 + Send + Sync + 'static,
) -> (f64, u64, Hist) {
    let f = Arc::new(f);
    let start = Instant::now();
    let handles: Vec<_> = (0..threads)
        .map(|t| {
            let f = f.clone();
            std::thread::spawn(move || {
                let mut lat = Vec::new();
                let bytes = f(t, &mut lat);
                (lat, bytes)
            })
        })
        .collect();
    let mut all = Vec::new();
    let mut bytes = 0;
    for h in handles {
        let (l, b) = h.join().unwrap();
        all.extend(l);
        bytes += b;
    }
    let secs = start.elapsed().as_secs_f64();
    all.sort_unstable();
    (secs, bytes, Hist(all))
}

fn write_bench(a: &Args, name: &str, db: &Arc<Db>, seq: bool, n: u64, sync: bool) -> Report {
    let before = db.stats();
    let threads = a.threads;
    let (key_size, value_size, num) = (a.key_size, a.value_size, a.num);
    let dbc = db.clone();
    let (secs, bytes, lat) = run_threads(threads, move |t, lat| {
        let mut rng = Rng(1000 + t as u64);
        let per = n / threads as u64;
        let mut bytes = 0;
        for i in 0..per {
            let k = if seq {
                t as u64 * per + i
            } else {
                rng.next() % num
            };
            let key = make_key(k, key_size);
            let val = make_value(&mut rng, value_size);
            let mut b = WriteBatch::new();
            b.put(&key, &val);
            bytes += (key.len() + val.len()) as u64;
            let t0 = Instant::now();
            dbc.write(b, WriteOptions { sync }).unwrap();
            lat.push(t0.elapsed().as_nanos() as u64);
        }
        bytes
    });
    // Count the flush and compaction debt this workload created.
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    Report {
        name: name.into(),
        ops: lat.0.len() as u64,
        secs,
        bytes,
        lat,
        stats: db.stats().since(&before),
        levels: db.level_summary(),
        is_write: true,
    }
}

fn read_random(a: &Args, name: &str, db: &Arc<Db>, missing: bool) -> Report {
    let before = db.stats();
    let n = a.reads.unwrap_or(a.num);
    let threads = a.threads;
    let (key_size, num) = (a.key_size, a.num);
    let dbc = db.clone();
    let found = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let fc = found.clone();
    let (secs, bytes, lat) = run_threads(threads, move |t, lat| {
        let mut rng = Rng(77 + t as u64);
        let mut bytes = 0;
        for _ in 0..n / threads as u64 {
            let k = rng.next() % num;
            let mut key = make_key(k, key_size);
            if missing {
                key.push(b'.');
            }
            let t0 = Instant::now();
            let v = dbc.get(&key).unwrap();
            lat.push(t0.elapsed().as_nanos() as u64);
            if let Some(v) = v {
                bytes += (key.len() + v.len()) as u64;
                fc.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        bytes
    });
    eprintln!(
        "{name}: {} of {} keys found",
        found.load(std::sync::atomic::Ordering::Relaxed),
        lat.0.len()
    );
    Report {
        name: name.into(),
        ops: lat.0.len() as u64,
        secs,
        bytes,
        lat,
        stats: db.stats().since(&before),
        levels: db.level_summary(),
        is_write: false,
    }
}

fn read_seq(_a: &Args, db: &Arc<Db>) -> Report {
    let before = db.stats();
    let mut it = db.iter(ReadOptions::default()).unwrap();
    let mut lat = Vec::new();
    let mut bytes = 0;
    let start = Instant::now();
    let t0 = Instant::now();
    it.seek_to_first();
    lat.push(t0.elapsed().as_nanos() as u64);
    while it.valid() {
        bytes += (it.key().len() + it.value().len()) as u64;
        let t0 = Instant::now();
        it.next();
        lat.push(t0.elapsed().as_nanos() as u64);
    }
    it.status().unwrap();
    let secs = start.elapsed().as_secs_f64();
    lat.sort_unstable();
    Report {
        name: "readseq".into(),
        ops: lat.len() as u64,
        secs,
        bytes,
        lat: Hist(lat),
        stats: db.stats().since(&before),
        levels: db.level_summary(),
        is_write: false,
    }
}

fn main() {
    let a = parse_args();
    println!(
        "LSMDB db_bench: keys {} bytes, values {} bytes, entries {}, threads {}, block cache {} MB, write buffer {} MB",
        a.key_size,
        a.value_size,
        a.num,
        a.threads,
        a.cache_size >> 20,
        a.write_buffer_size >> 20
    );
    println!("------------------------------------------------");
    let mut db: Option<Arc<Db>> = None;
    let mut reports = Vec::new();
    for b in a.benchmarks.clone() {
        let r = match b.as_str() {
            "fillseq" => {
                drop(db.take());
                let d = open(&a, true);
                let r = write_bench(&a, "fillseq", &d, true, a.num, false);
                db = Some(d);
                r
            }
            "fillrandom" => {
                drop(db.take());
                let d = open(&a, true);
                let r = write_bench(&a, "fillrandom", &d, false, a.num, false);
                db = Some(d);
                r
            }
            "overwrite" => {
                let d = db.get_or_insert_with(|| open(&a, false)).clone();
                write_bench(&a, "overwrite", &d, false, a.num, false)
            }
            "fillsync" => {
                drop(db.take());
                let d = open(&a, true);
                let n = (a.num / 100).max(1000);
                let r = write_bench(&a, &format!("fillsync/{}t", a.threads), &d, false, n, true);
                db = Some(d);
                r
            }
            "readrandom" => {
                let d = db.get_or_insert_with(|| open(&a, false)).clone();
                read_random(&a, "readrandom", &d, false)
            }
            "readmissing" => {
                let d = db.get_or_insert_with(|| open(&a, false)).clone();
                read_random(&a, "readmissing", &d, true)
            }
            "readseq" => {
                let d = db.get_or_insert_with(|| open(&a, false)).clone();
                read_seq(&a, &d)
            }
            "compact" => {
                let d = db.get_or_insert_with(|| open(&a, false)).clone();
                let t = Instant::now();
                d.compact_all().unwrap();
                println!(
                    "compact      : {:.2} s, levels {:?}",
                    t.elapsed().as_secs_f64(),
                    d.level_summary()
                );
                continue;
            }
            "sleep" => {
                std::thread::sleep(Duration::from_secs(1));
                continue;
            }
            other => panic!("unknown benchmark {other}"),
        };
        r.print();
        reports.push(r);
    }
    if let Some(path) = &a.json {
        let body: Vec<String> = reports.iter().map(|r| r.json()).collect();
        std::fs::write(path, format!("[\n  {}\n]\n", body.join(",\n  "))).unwrap();
    }
}
