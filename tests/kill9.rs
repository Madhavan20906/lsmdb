//! Real-process crash test: a child process writes with fsync and reports
//! each acknowledged write; we SIGKILL it at a random moment, reopen the
//! database and check that every acknowledged write is there and nothing
//! beyond the one in-flight write is.
//!
//! Note: SIGKILL only kills the process. Data the child handed to the OS is
//! still in the page cache, so this test cannot detect a missing fsync; the
//! `crash` tests (FaultFs) cover that. This one covers real files, real
//! threads and recovery from a process that died mid-flush or mid-compaction.

use lsmdb::{Db, Options};
use rand::{Rng, SeedableRng};
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};

fn run_round(dir: &std::path::Path, prefix: &str, kill_after: u64, sync: bool) -> u64 {
    let mut child = Command::new(env!("CARGO_BIN_EXE_crash_writer"))
        .args([
            dir.to_str().unwrap(),
            prefix,
            if sync { "sync" } else { "nosync" },
        ])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut acked = None;
    while let Some(Ok(l)) = lines.next() {
        let i: u64 = l.strip_prefix("acked ").unwrap().parse().unwrap();
        acked = Some(i);
        if i >= kill_after {
            break;
        }
    }
    child.kill().unwrap(); // SIGKILL
    child.wait().unwrap();
    // The child kept writing until the signal landed: drain the pipe to learn
    // the last write it really acknowledged.
    for l in lines.map_while(|l| l.ok()) {
        if let Some(i) = l.strip_prefix("acked ").and_then(|s| s.parse().ok()) {
            acked = Some(i);
        }
    }
    acked.expect("child acknowledged nothing")
}

#[test]
fn sigkill_loses_no_acknowledged_write() {
    let dir = tempfile::tempdir().unwrap();
    let mut rng = rand::rngs::StdRng::seed_from_u64(42);
    let mut rounds = Vec::new();
    for round in 0..6 {
        let prefix = format!("r{round}");
        // Unsynced writes also survive a process kill: the WAL is handed to
        // the OS on every write.
        let sync = round % 2 == 0;
        let acked = run_round(dir.path(), &prefix, rng.gen_range(200..4000), sync);
        rounds.push((prefix, acked));
        let db = Db::open(dir.path(), Options::default()).unwrap();
        for (prefix, acked) in &rounds {
            for i in 0..=*acked {
                let k = format!("{prefix}-{i:08}");
                let v = db.get(k.as_bytes()).unwrap();
                assert_eq!(
                    v,
                    Some(format!("value-{prefix}-{i}").repeat(4).into_bytes()),
                    "lost acked {k}"
                );
            }
            // Only the write in flight when the kill landed may exist beyond.
            assert_eq!(
                db.get(format!("{prefix}-{:08}", acked + 2).as_bytes())
                    .unwrap(),
                None
            );
        }
    }
}
