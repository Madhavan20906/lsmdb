//! Exercises the C ABI from Rust (the Go and C examples exercise it from
//! their own languages).
use lsmdb::capi::*;
use std::ffi::{c_char, CString};
use std::ptr;

unsafe fn get(db: *mut lsmdb_t, snap: *const lsmdb_snapshot_t, k: &str) -> Option<Vec<u8>> {
    let mut err: *mut c_char = ptr::null_mut();
    let mut len = 0;
    let v = lsmdb_get(
        db,
        snap,
        k.as_ptr() as *const c_char,
        k.len(),
        &mut len,
        &mut err,
    );
    assert!(err.is_null());
    if v.is_null() {
        return None;
    }
    let out = std::slice::from_raw_parts(v as *const u8, len).to_vec();
    lsmdb_free(v as *mut _);
    Some(out)
}

#[test]
fn c_api_roundtrip() {
    unsafe {
        let dir = tempfile::tempdir().unwrap();
        let path = CString::new(dir.path().to_str().unwrap()).unwrap();
        let mut err: *mut c_char = ptr::null_mut();
        let opts = lsmdb_options_default();
        let db = lsmdb_open(path.as_ptr(), &opts, &mut err);
        assert!(err.is_null() && !db.is_null());

        assert_eq!(
            lsmdb_put(db, "a".as_ptr() as _, 1, "1".as_ptr() as _, 1, 1, &mut err),
            1
        );
        let snap = lsmdb_snapshot_create(db);
        let b = lsmdb_writebatch_create();
        lsmdb_writebatch_put(b, "a".as_ptr() as _, 1, "2".as_ptr() as _, 1);
        lsmdb_writebatch_put(b, "b".as_ptr() as _, 1, "3".as_ptr() as _, 1);
        assert_eq!(lsmdb_writebatch_count(b), 2);
        assert_eq!(lsmdb_write(db, b, 0, &mut err), 1);
        lsmdb_writebatch_destroy(b);
        assert_eq!(get(db, ptr::null(), "a"), Some(b"2".to_vec()));
        assert_eq!(get(db, snap, "a"), Some(b"1".to_vec()));
        assert_eq!(get(db, snap, "b"), None);
        assert_eq!(lsmdb_delete(db, "b".as_ptr() as _, 1, 0, &mut err), 1);
        assert_eq!(get(db, ptr::null(), "b"), None);
        assert_eq!(lsmdb_flush(db, &mut err), 1);

        let it = lsmdb_iterator_create(db, snap, ptr::null(), 0, &mut err);
        lsmdb_iter_seek_to_first(it);
        let mut seen = Vec::new();
        while lsmdb_iter_valid(it) != 0 {
            let (mut kl, mut vl) = (0, 0);
            let k = lsmdb_iter_key(it, &mut kl);
            let v = lsmdb_iter_value(it, &mut vl);
            seen.push((
                std::slice::from_raw_parts(k as *const u8, kl).to_vec(),
                std::slice::from_raw_parts(v as *const u8, vl).to_vec(),
            ));
            lsmdb_iter_next(it);
        }
        assert_eq!(lsmdb_iter_status(it, &mut err), 1);
        assert_eq!(seen, vec![(b"a".to_vec(), b"1".to_vec())]);
        lsmdb_iterator_destroy(it);
        lsmdb_snapshot_release(snap);
        lsmdb_close(db);

        // A second open while the first is alive must fail with an error.
        let db1 = lsmdb_open(path.as_ptr(), ptr::null(), &mut err);
        let db2 = lsmdb_open(path.as_ptr(), ptr::null(), &mut err);
        assert!(db2.is_null() && !err.is_null());
        lsmdb_free(err as *mut _);
        lsmdb_close(db1);
    }
}
