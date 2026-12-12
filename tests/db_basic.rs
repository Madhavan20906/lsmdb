mod common;
use common::*;
use lsmdb::{Db, Options, ReadOptions, WriteBatch, WriteOptions};
use std::collections::BTreeMap;
use std::sync::Arc;

#[test]
fn put_get_delete() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::default()).unwrap();
    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"2").unwrap();
    assert_eq!(db.get(b"a").unwrap(), Some(b"1".to_vec()));
    db.put(b"a", b"3").unwrap();
    assert_eq!(db.get(b"a").unwrap(), Some(b"3".to_vec()));
    db.delete(b"a").unwrap();
    assert_eq!(db.get(b"a").unwrap(), None);
    assert_eq!(db.get(b"zzz").unwrap(), None);
    assert_eq!(db.get(b"b").unwrap(), Some(b"2".to_vec()));
}

#[test]
fn reopen_recovers_from_wal_and_tables() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open(dir.path(), small_options()).unwrap();
        for i in 0..3000 {
            db.put(&key(i), &value(i, 0)).unwrap();
        }
        db.flush().unwrap();
        for i in 0..100 {
            db.delete(&key(i)).unwrap();
        }
        db.put(b"last", b"in-wal-only").unwrap();
    }
    let db = Db::open(dir.path(), small_options()).unwrap();
    for i in 0..100 {
        assert_eq!(db.get(&key(i)).unwrap(), None);
    }
    for i in 100..3000 {
        assert_eq!(db.get(&key(i)).unwrap(), Some(value(i, 0)), "key {i}");
    }
    assert_eq!(db.get(b"last").unwrap(), Some(b"in-wal-only".to_vec()));
}

#[test]
fn compaction_builds_levels_and_keeps_data() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), small_options()).unwrap();
    let mut model = BTreeMap::new();
    for gen in 0..4u64 {
        for i in 0..4000u64 {
            let i = (i * 7919 + gen) % 4000;
            db.put(&key(i), &value(i, gen)).unwrap();
            model.insert(key(i), value(i, gen));
        }
    }
    db.wait_for_compactions().unwrap();
    let levels = db.level_summary();
    assert!(
        levels[1..].iter().any(|l| l.0 > 0),
        "expected data below L0: {levels:?}"
    );
    assert!(levels[0].0 < 4, "L0 should be compacted: {levels:?}");
    for (k, v) in &model {
        assert_eq!(db.get(k).unwrap().as_ref(), Some(v));
    }
    let s = db.stats();
    assert!(s.compactions > 0);
    assert!(s.write_amplification() > 1.0);
}

#[test]
fn compact_all_drops_overwritten_and_deleted_data() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), small_options()).unwrap();
    for gen in 0..3 {
        for i in 0..2000 {
            db.put(&key(i), &value(i, gen)).unwrap();
        }
    }
    for i in 0..1000 {
        db.delete(&key(i)).unwrap();
    }
    db.compact_all().unwrap();
    let levels = db.level_summary();
    let nonempty: Vec<usize> = (0..levels.len()).filter(|&l| levels[l].0 > 0).collect();
    assert_eq!(nonempty.len(), 1, "everything in one level: {levels:?}");
    // 1000 live keys of ~65 bytes each; 3 generations + tombstones would be far bigger.
    let live_bytes: u64 = (1000..2000)
        .map(|i| (key(i).len() + value(i, 2).len() + 8) as u64)
        .sum();
    assert!(
        db.sst_bytes() < live_bytes * 2,
        "sst {} live {}",
        db.sst_bytes(),
        live_bytes
    );
    let mut it = db.iter(ReadOptions::default()).unwrap();
    it.seek_to_first();
    let all = it.collect_remaining().unwrap();
    assert_eq!(all.len(), 1000);
    assert_eq!(all[0].0, key(1000));
    assert_eq!(all[0].1, value(1000, 2));
}

#[test]
fn snapshots_see_a_frozen_view_across_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), small_options()).unwrap();
    for i in 0..1000 {
        db.put(&key(i), &value(i, 0)).unwrap();
    }
    let snap = db.snapshot();
    for i in 0..1000 {
        if i % 2 == 0 {
            db.delete(&key(i)).unwrap();
        } else {
            db.put(&key(i), &value(i, 1)).unwrap();
        }
    }
    db.compact_all().unwrap();
    let ro = ReadOptions {
        snapshot: Some(snap.clone()),
        ..Default::default()
    };
    for i in 0..1000 {
        assert_eq!(db.get_with(&key(i), &ro).unwrap(), Some(value(i, 0)));
        let now = db.get(&key(i)).unwrap();
        assert_eq!(now, if i % 2 == 0 { None } else { Some(value(i, 1)) });
    }
    let mut it = db.iter(ro).unwrap();
    it.seek_to_first();
    assert_eq!(it.collect_remaining().unwrap().len(), 1000);
    drop(snap);
}

#[test]
fn range_iteration_with_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), small_options()).unwrap();
    for i in 0..500 {
        db.put(&key(i), &value(i, 0)).unwrap();
    }
    db.flush().unwrap();
    for i in 250..300 {
        db.delete(&key(i)).unwrap();
    }
    let mut it = db
        .iter(ReadOptions {
            upper_bound: Some(key(320)),
            ..Default::default()
        })
        .unwrap();
    it.seek(&key(240));
    let got: Vec<Vec<u8>> = it
        .collect_remaining()
        .unwrap()
        .into_iter()
        .map(|e| e.0)
        .collect();
    let want: Vec<Vec<u8>> = (240..250).chain(300..320).map(key).collect();
    assert_eq!(got, want);
}

#[test]
fn atomic_batches() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path(), Options::default()).unwrap();
    let mut b = WriteBatch::new();
    b.put(b"x", b"1");
    b.put(b"y", b"2");
    b.delete(b"x");
    db.write(b, WriteOptions { sync: true }).unwrap();
    assert_eq!(db.get(b"x").unwrap(), None);
    assert_eq!(db.get(b"y").unwrap(), Some(b"2".to_vec()));
}

#[test]
fn concurrent_writers_and_readers() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(dir.path(), small_options()).unwrap());
    let writers: Vec<_> = (0..4u64)
        .map(|t| {
            let db = db.clone();
            std::thread::spawn(move || {
                for i in 0..2000u64 {
                    let k = t * 100_000 + i;
                    db.write(
                        {
                            let mut b = WriteBatch::new();
                            b.put(&key(k), &value(k, 0));
                            b
                        },
                        WriteOptions { sync: i % 100 == 0 },
                    )
                    .unwrap();
                }
            })
        })
        .collect();
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let db = db.clone();
            std::thread::spawn(move || {
                for round in 0..20 {
                    // A snapshot must show, for each writer, a prefix of its keys.
                    let snap = db.snapshot();
                    let ro = ReadOptions {
                        snapshot: Some(snap),
                        ..Default::default()
                    };
                    let mut it = db.iter(ro).unwrap();
                    it.seek_to_first();
                    let keys = it.collect_remaining().unwrap();
                    let mut per_writer = [0u64; 4];
                    for (k, v) in keys {
                        let n: u64 = std::str::from_utf8(&k[3..]).unwrap().parse().unwrap();
                        let (t, i) = (n / 100_000, n % 100_000);
                        assert_eq!(
                            i, per_writer[t as usize],
                            "round {round}: gap in writer {t}"
                        );
                        assert_eq!(v, value(n, 0));
                        per_writer[t as usize] += 1;
                    }
                }
            })
        })
        .collect();
    for w in writers {
        w.join().unwrap();
    }
    for r in readers {
        r.join().unwrap();
    }
    db.wait_for_compactions().unwrap();
    for t in 0..4u64 {
        for i in 0..2000u64 {
            let k = t * 100_000 + i;
            assert_eq!(db.get(&key(k)).unwrap(), Some(value(k, 0)));
        }
    }
}

#[test]
fn second_open_is_locked_out() {
    let dir = tempfile::tempdir().unwrap();
    let _db = Db::open(dir.path(), Options::default()).unwrap();
    assert!(Db::open(dir.path(), Options::default()).is_err());
}
