//! Crash-safety tests on top of `FaultFs`.
//!
//! A simulated crash throws away every byte that was not fsynced and every
//! directory change that was not followed by a directory fsync, keeping a
//! random prefix of unsynced data to model torn writes. These tests check:
//!
//! * with `sync = true`, recovery yields **exactly** the acknowledged writes
//!   (the one write in flight at the crash may or may not be there);
//! * with `sync = false`, recovery yields the state after some prefix of the
//!   writes that is at least as long as the last synced write.
//!
//! Crashes are injected both between operations and in the middle of them
//! (including during background flushes, compactions and manifest updates),
//! by cutting power after a random number of file-system operations.

mod common;
use common::*;
use lsmdb::{Db, FaultFs, ReadOptions, WriteBatch, WriteOptions};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn dump(db: &Db) -> Model {
    let mut it = db.iter(ReadOptions::default()).unwrap();
    it.seek_to_first();
    it.collect_remaining().unwrap().into_iter().collect()
}

#[derive(Clone, Debug)]
enum Op {
    Put(u64, Vec<u8>),
    Delete(u64),
    Batch(Vec<(u64, Option<Vec<u8>>)>),
}

fn random_op(rng: &mut StdRng, keys: u64, gen: u64) -> Op {
    match rng.gen_range(0..10) {
        0..=5 => {
            let k = rng.gen_range(0..keys);
            Op::Put(k, value(k, gen))
        }
        6..=7 => Op::Delete(rng.gen_range(0..keys)),
        _ => Op::Batch(
            (0..rng.gen_range(1..20))
                .map(|_| {
                    let k = rng.gen_range(0..keys);
                    (
                        k,
                        if rng.gen_bool(0.8) {
                            Some(value(k, gen))
                        } else {
                            None
                        },
                    )
                })
                .collect(),
        ),
    }
}

fn apply_model(m: &mut Model, op: &Op) {
    match op {
        Op::Put(k, v) => {
            m.insert(key(*k), v.clone());
        }
        Op::Delete(k) => {
            m.remove(&key(*k));
        }
        Op::Batch(items) => {
            for (k, v) in items {
                match v {
                    Some(v) => m.insert(key(*k), v.clone()),
                    None => m.remove(&key(*k)),
                };
            }
        }
    }
}

fn apply_db(db: &Db, op: &Op, sync: bool) -> lsmdb::Result<()> {
    let mut b = WriteBatch::new();
    match op {
        Op::Put(k, v) => b.put(&key(*k), v),
        Op::Delete(k) => b.delete(&key(*k)),
        Op::Batch(items) => {
            for (k, v) in items {
                match v {
                    Some(v) => b.put(&key(*k), v),
                    None => b.delete(&key(*k)),
                }
            }
        }
    }
    db.write(b, WriteOptions { sync })
}

/// Drops the DB the way a power cut would: nothing more reaches the disk.
fn crash(db: Db, fs: &FaultFs) {
    fs.power_off_after(0);
    drop(db);
    fs.crash();
}

#[test]
fn crash_between_writes_keeps_exactly_acknowledged_writes() {
    for seed in 0..40u64 {
        let mut rng = StdRng::seed_from_u64(seed);
        let fs = FaultFs::new(seed);
        let mut model = Model::new();
        let mut gen = 0;
        for round in 0..4 {
            let db = Db::open("/db", fault_options(&fs)).unwrap();
            assert_eq!(
                dump(&db),
                model,
                "seed {seed} round {round}: state after recovery"
            );
            let n = rng.gen_range(0..1500);
            for _ in 0..n {
                gen += 1;
                let op = random_op(&mut rng, 600, gen);
                apply_db(&db, &op, true).unwrap();
                apply_model(&mut model, &op);
            }
            crash(db, &fs);
        }
    }
}

#[test]
fn power_loss_mid_operation_recovers_acknowledged_writes() {
    let mut crashes_in_background = 0;
    for seed in 0..120u64 {
        let mut rng = StdRng::seed_from_u64(seed ^ 0xabcdef);
        let fs = FaultFs::new(seed);
        let mut model = Model::new();
        let mut gen = 0;
        for round in 0..3 {
            let db = Db::open("/db", fault_options(&fs)).unwrap();
            let got = dump(&db);
            assert_eq!(got, model, "seed {seed} round {round}");
            // Cut power after a random number of fs operations from now.
            fs.power_off_after(rng.gen_range(0..800));
            let mut in_flight: Option<Op> = None;
            for _ in 0..3000 {
                gen += 1;
                let op = random_op(&mut rng, 400, gen);
                match apply_db(&db, &op, true) {
                    Ok(()) => apply_model(&mut model, &op),
                    Err(_) => {
                        in_flight = Some(op);
                        break;
                    }
                }
            }
            if in_flight.is_none() {
                // Power stayed on through every write; pull the plug now.
                crash(db, &fs);
                continue;
            }
            if fs.mutating_ops() > 0 && fs.is_powered_off() {
                crashes_in_background += 1;
            }
            drop(db);
            fs.crash();
            let db = Db::open("/db", fault_options(&fs)).unwrap();
            let got = dump(&db);
            let mut with_op = model.clone();
            apply_model(&mut with_op, in_flight.as_ref().unwrap());
            assert!(
                got == model || got == with_op,
                "seed {seed} round {round}: recovered state is neither the acknowledged writes \
                 nor acknowledged + in-flight ({} vs {} keys)",
                got.len(),
                model.len()
            );
            model = got;
            crash(db, &fs);
        }
    }
    assert!(crashes_in_background > 0);
}

#[test]
fn unsynced_writes_recover_to_a_prefix() {
    for seed in 0..40u64 {
        let mut rng = StdRng::seed_from_u64(seed ^ 0x5eed);
        let fs = FaultFs::new(seed);
        let db = Db::open("/db", fault_options(&fs)).unwrap();
        let mut states = vec![Model::new()];
        let mut last_synced = 0;
        for i in 1..=1200u64 {
            let op = random_op(&mut rng, 150, i);
            let sync = rng.gen_ratio(1, 50);
            apply_db(&db, &op, sync).unwrap();
            let mut m = states.last().unwrap().clone();
            apply_model(&mut m, &op);
            states.push(m);
            if sync {
                last_synced = i as usize;
            }
        }
        crash(db, &fs);
        let db = Db::open("/db", fault_options(&fs)).unwrap();
        let got = dump(&db);
        let prefix = (last_synced..states.len())
            .rev()
            .find(|&k| states[k] == got);
        assert!(
            prefix.is_some(),
            "seed {seed}: recovered state is not a prefix of the writes at or after the last sync ({last_synced})"
        );
    }
}

#[test]
fn repeated_crashes_during_heavy_compaction() {
    // Long-running: many flushes and compactions per round, crash anywhere.
    for seed in 0..10u64 {
        let mut rng = StdRng::seed_from_u64(seed + 999);
        let fs = FaultFs::new(seed + 999);
        fs.set_torn_writes(seed % 2 == 0);
        let mut model = Model::new();
        let mut gen = 0;
        for _round in 0..6 {
            let db = Db::open("/db", fault_options(&fs)).unwrap();
            assert_eq!(dump(&db), model);
            fs.power_off_after(rng.gen_range(500..5000));
            let in_flight: Option<Op>;
            loop {
                gen += 1;
                let op = random_op(&mut rng, 3000, gen);
                match apply_db(&db, &op, true) {
                    Ok(()) => apply_model(&mut model, &op),
                    Err(_) => {
                        in_flight = Some(op);
                        break;
                    }
                }
            }
            drop(db);
            fs.crash();
            let db = Db::open("/db", fault_options(&fs)).unwrap();
            let got = dump(&db);
            let mut with_op = model.clone();
            apply_model(&mut with_op, in_flight.as_ref().unwrap());
            assert!(got == model || got == with_op, "seed {seed}");
            model = got;
            crash(db, &fs);
        }
    }
}
