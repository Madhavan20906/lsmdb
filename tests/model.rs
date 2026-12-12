//! Property test: random operation sequences against a BTreeMap model,
//! including flushes, full compactions, reopens and snapshot reads.

mod common;
use common::*;
use lsmdb::{Db, FaultFs, ReadOptions, Snapshot};
use proptest::prelude::*;
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
enum Op {
    Put(u16, u16),
    Delete(u16),
    Get(u16),
    Scan(u16, u16),
    Flush,
    CompactAll,
    Reopen,
    TakeSnapshot,
    CheckSnapshot,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        30 => (0..300u16, any::<u16>()).prop_map(|(k, v)| Op::Put(k, v)),
        10 => (0..300u16).prop_map(Op::Delete),
        15 => (0..320u16).prop_map(Op::Get),
        5 => (0..300u16, 0..300u16).prop_map(|(a, b)| Op::Scan(a.min(b), a.max(b))),
        2 => Just(Op::Flush),
        1 => Just(Op::CompactAll),
        1 => Just(Op::Reopen),
        2 => Just(Op::TakeSnapshot),
        3 => Just(Op::CheckSnapshot),
    ]
}

fn val(k: u16, v: u16) -> Vec<u8> {
    let mut out = format!("v{k}-{v}").into_bytes();
    out.resize(20 + (v % 200) as usize, b'.');
    out
}

fn scan(db: &Db, ro: ReadOptions, lo: u16, hi: u16) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut it = db
        .iter(ReadOptions {
            upper_bound: Some(key(hi as u64)),
            ..ro
        })
        .unwrap();
    it.seek(&key(lo as u64));
    it.collect_remaining().unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 64, .. ProptestConfig::default() })]

    #[test]
    fn matches_btreemap(ops in proptest::collection::vec(op(), 1..1500)) {
        let fs = FaultFs::new(1);
        let mut opts = fault_options(&fs);
        opts.write_buffer_size = 8 << 10;
        opts.max_file_size = 4 << 10;
        opts.l1_max_bytes = 16 << 10;
        let mut db = Db::open("/db", opts.clone()).unwrap();
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        #[allow(clippy::type_complexity)]
        let mut snap: Option<(Snapshot, BTreeMap<Vec<u8>, Vec<u8>>)> = None;
        for op in ops {
            match op {
                Op::Put(k, v) => {
                    db.put(&key(k as u64), &val(k, v)).unwrap();
                    model.insert(key(k as u64), val(k, v));
                }
                Op::Delete(k) => {
                    db.delete(&key(k as u64)).unwrap();
                    model.remove(&key(k as u64));
                }
                Op::Get(k) => {
                    prop_assert_eq!(db.get(&key(k as u64)).unwrap(), model.get(&key(k as u64)).cloned());
                }
                Op::Scan(lo, hi) => {
                    let want: Vec<_> = model
                        .range(key(lo as u64)..key(hi as u64))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    prop_assert_eq!(scan(&db, ReadOptions::default(), lo, hi), want);
                }
                Op::Flush => db.flush().unwrap(),
                Op::CompactAll => db.compact_all().unwrap(),
                Op::Reopen => {
                    // Snapshots do not survive a reopen.
                    snap = None;
                    drop(db);
                    db = Db::open("/db", opts.clone()).unwrap();
                }
                Op::TakeSnapshot => snap = Some((db.snapshot(), model.clone())),
                Op::CheckSnapshot => {
                    if let Some((s, m)) = &snap {
                        let ro = ReadOptions { snapshot: Some(s.clone()), ..Default::default() };
                        let got = scan(&db, ro.clone(), 0, 400);
                        let want: Vec<_> = m.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                        prop_assert_eq!(got, want);
                        for k in (0..300u16).step_by(37) {
                            prop_assert_eq!(db.get_with(&key(k as u64), &ro).unwrap(), m.get(&key(k as u64)).cloned());
                        }
                    }
                }
            }
        }
        db.wait_for_compactions().unwrap();
        let all = scan(&db, ReadOptions::default(), 0, 400);
        let want: Vec<_> = model.into_iter().collect();
        prop_assert_eq!(all, want);
    }
}
