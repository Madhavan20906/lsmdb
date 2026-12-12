//! C ABI, so LSMDB can be embedded from C, C++ or Go (cgo). See
//! `include/lsmdb.h` for the documented interface.
//!
//! Conventions
//! * Functions that can fail take `char **errptr`. On failure they store a
//!   heap-allocated message there (free it with `lsmdb_free`) and return 0 or
//!   NULL. On success `*errptr` is left untouched.
//! * Buffers returned by LSMDB (values, error strings) are freed with
//!   `lsmdb_free`. Key and value pointers from an iterator are borrowed and
//!   valid until the next call on that iterator.
//! * `lsmdb_t` may be used from many threads at once. Iterators and write
//!   batches may not be shared between threads without external locking.
//! * A panic never unwinds into C: it is turned into an error.

#![allow(clippy::missing_safety_doc, non_camel_case_types)]

use crate::{Db, DbIterator, Options, ReadOptions, Snapshot, WriteBatch, WriteOptions};
use std::alloc::{alloc, dealloc, Layout};
use std::ffi::{c_char, c_int, CStr};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;

pub struct lsmdb_t {
    db: Db,
}
pub struct lsmdb_writebatch_t {
    batch: WriteBatch,
}
pub struct lsmdb_snapshot_t {
    snap: Snapshot,
}
pub struct lsmdb_iterator_t {
    it: DbIterator,
}

#[repr(C)]
pub struct lsmdb_options_t {
    pub create_if_missing: c_int,
    pub write_buffer_size: usize,
    pub max_file_size: usize,
    pub block_cache_bytes: usize,
    pub bloom_bits_per_key: c_int,
}

// ----- allocation shared with C -----------------------------------------------

const HDR: usize = 16;

/// Allocates `len` bytes (+1 for a NUL) with a hidden size header so that
/// `lsmdb_free` needs only the pointer.
unsafe fn alloc_buf(data: &[u8]) -> *mut c_char {
    let total = HDR + data.len() + 1;
    let layout = Layout::from_size_align(total, 16).unwrap();
    let p = alloc(layout);
    if p.is_null() {
        return ptr::null_mut();
    }
    (p as *mut usize).write(total);
    let body = p.add(HDR);
    ptr::copy_nonoverlapping(data.as_ptr(), body, data.len());
    *body.add(data.len()) = 0;
    body as *mut c_char
}

/// Frees a buffer returned by LSMDB (a value or an error string). NULL is a no-op.
#[no_mangle]
pub unsafe extern "C" fn lsmdb_free(p: *mut std::ffi::c_void) {
    if p.is_null() {
        return;
    }
    let base = (p as *mut u8).sub(HDR);
    let total = (base as *mut usize).read();
    dealloc(base, Layout::from_size_align(total, 16).unwrap());
}

unsafe fn set_err(errptr: *mut *mut c_char, msg: &str) {
    if !errptr.is_null() {
        if !(*errptr).is_null() {
            lsmdb_free(*errptr as *mut _);
        }
        *errptr = alloc_buf(msg.as_bytes());
    }
}

unsafe fn slice<'a>(p: *const c_char, len: usize) -> &'a [u8] {
    if len == 0 {
        &[]
    } else {
        std::slice::from_raw_parts(p as *const u8, len)
    }
}

/// Runs `f`, converting errors and panics into `errptr`.
unsafe fn guard<T>(errptr: *mut *mut c_char, fail: T, f: impl FnOnce() -> crate::Result<T>) -> T {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => {
            set_err(errptr, &e.to_string());
            fail
        }
        Err(_) => {
            set_err(errptr, "internal panic in lsmdb");
            fail
        }
    }
}

// ----- database ------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn lsmdb_options_default() -> lsmdb_options_t {
    let o = Options::default();
    lsmdb_options_t {
        create_if_missing: 1,
        write_buffer_size: o.write_buffer_size,
        max_file_size: o.max_file_size as usize,
        block_cache_bytes: o.block_cache_bytes,
        bloom_bits_per_key: o.bloom_bits_per_key as c_int,
    }
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_open(
    path: *const c_char,
    opts: *const lsmdb_options_t,
    errptr: *mut *mut c_char,
) -> *mut lsmdb_t {
    guard(errptr, ptr::null_mut(), || {
        let path = CStr::from_ptr(path)
            .to_str()
            .map_err(|_| crate::Error::InvalidArgument("path is not utf-8".into()))?;
        let mut o = Options::default();
        if let Some(c) = opts.as_ref() {
            o.create_if_missing = c.create_if_missing != 0;
            o.write_buffer_size = c.write_buffer_size;
            o.max_file_size = c.max_file_size as u64;
            o.block_cache_bytes = c.block_cache_bytes;
            o.bloom_bits_per_key = c.bloom_bits_per_key.max(0) as usize;
        }
        Ok(Box::into_raw(Box::new(lsmdb_t {
            db: Db::open(path, o)?,
        })))
    })
}

/// Stops background work and closes the database. Every snapshot and
/// iterator must be released first.
#[no_mangle]
pub unsafe extern "C" fn lsmdb_close(db: *mut lsmdb_t) {
    if !db.is_null() {
        drop(Box::from_raw(db));
    }
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_put(
    db: *mut lsmdb_t,
    key: *const c_char,
    klen: usize,
    val: *const c_char,
    vlen: usize,
    sync: c_int,
    errptr: *mut *mut c_char,
) -> c_int {
    guard(errptr, 0, || {
        let mut b = WriteBatch::new();
        b.put(slice(key, klen), slice(val, vlen));
        (*db).db.write(b, WriteOptions { sync: sync != 0 })?;
        Ok(1)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_delete(
    db: *mut lsmdb_t,
    key: *const c_char,
    klen: usize,
    sync: c_int,
    errptr: *mut *mut c_char,
) -> c_int {
    guard(errptr, 0, || {
        let mut b = WriteBatch::new();
        b.delete(slice(key, klen));
        (*db).db.write(b, WriteOptions { sync: sync != 0 })?;
        Ok(1)
    })
}

/// Returns a newly allocated copy of the value, or NULL if the key is absent
/// (with `*errptr` untouched) or on error (with `*errptr` set).
/// `snap` may be NULL to read the latest state.
#[no_mangle]
pub unsafe extern "C" fn lsmdb_get(
    db: *mut lsmdb_t,
    snap: *const lsmdb_snapshot_t,
    key: *const c_char,
    klen: usize,
    vlen: *mut usize,
    errptr: *mut *mut c_char,
) -> *mut c_char {
    guard(errptr, ptr::null_mut(), || {
        let ro = ReadOptions {
            snapshot: snap.as_ref().map(|s| s.snap.clone()),
            ..Default::default()
        };
        match (*db).db.get_with(slice(key, klen), &ro)? {
            Some(v) => {
                *vlen = v.len();
                Ok(alloc_buf(&v))
            }
            None => {
                *vlen = 0;
                Ok(ptr::null_mut())
            }
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_write(
    db: *mut lsmdb_t,
    batch: *mut lsmdb_writebatch_t,
    sync: c_int,
    errptr: *mut *mut c_char,
) -> c_int {
    guard(errptr, 0, || {
        (*db)
            .db
            .write((*batch).batch.clone(), WriteOptions { sync: sync != 0 })?;
        Ok(1)
    })
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_flush(db: *mut lsmdb_t, errptr: *mut *mut c_char) -> c_int {
    guard(errptr, 0, || (*db).db.flush().map(|_| 1))
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_compact_all(db: *mut lsmdb_t, errptr: *mut *mut c_char) -> c_int {
    guard(errptr, 0, || (*db).db.compact_all().map(|_| 1))
}

/// Sequence number of the last acknowledged write.
#[no_mangle]
pub unsafe extern "C" fn lsmdb_last_sequence(db: *mut lsmdb_t) -> u64 {
    (*db).db.last_sequence()
}

// ----- write batches ---------------------------------------------------------------

#[no_mangle]
pub extern "C" fn lsmdb_writebatch_create() -> *mut lsmdb_writebatch_t {
    Box::into_raw(Box::new(lsmdb_writebatch_t {
        batch: WriteBatch::new(),
    }))
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_writebatch_destroy(b: *mut lsmdb_writebatch_t) {
    if !b.is_null() {
        drop(Box::from_raw(b));
    }
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_writebatch_put(
    b: *mut lsmdb_writebatch_t,
    key: *const c_char,
    klen: usize,
    val: *const c_char,
    vlen: usize,
) {
    (*b).batch.put(slice(key, klen), slice(val, vlen));
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_writebatch_delete(
    b: *mut lsmdb_writebatch_t,
    key: *const c_char,
    klen: usize,
) {
    (*b).batch.delete(slice(key, klen));
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_writebatch_clear(b: *mut lsmdb_writebatch_t) {
    (*b).batch.clear();
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_writebatch_count(b: *const lsmdb_writebatch_t) -> u32 {
    (*b).batch.count()
}

// ----- snapshots -------------------------------------------------------------------

#[no_mangle]
pub unsafe extern "C" fn lsmdb_snapshot_create(db: *mut lsmdb_t) -> *mut lsmdb_snapshot_t {
    Box::into_raw(Box::new(lsmdb_snapshot_t {
        snap: (*db).db.snapshot(),
    }))
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_snapshot_release(snap: *mut lsmdb_snapshot_t) {
    if !snap.is_null() {
        drop(Box::from_raw(snap));
    }
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_snapshot_sequence(snap: *const lsmdb_snapshot_t) -> u64 {
    (*snap).snap.sequence()
}

// ----- iterators -------------------------------------------------------------------

/// Creates an iterator, unpositioned. `snap` may be NULL (latest state).
/// `upper_bound` may be NULL (no bound); otherwise iteration stops before
/// the first key >= it.
#[no_mangle]
pub unsafe extern "C" fn lsmdb_iterator_create(
    db: *mut lsmdb_t,
    snap: *const lsmdb_snapshot_t,
    upper_bound: *const c_char,
    ub_len: usize,
    errptr: *mut *mut c_char,
) -> *mut lsmdb_iterator_t {
    guard(errptr, ptr::null_mut(), || {
        let ro = ReadOptions {
            snapshot: snap.as_ref().map(|s| s.snap.clone()),
            upper_bound: (!upper_bound.is_null()).then(|| slice(upper_bound, ub_len).to_vec()),
        };
        Ok(Box::into_raw(Box::new(lsmdb_iterator_t {
            it: (*db).db.iter(ro)?,
        })))
    })
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_iterator_destroy(it: *mut lsmdb_iterator_t) {
    if !it.is_null() {
        drop(Box::from_raw(it));
    }
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_iter_seek_to_first(it: *mut lsmdb_iterator_t) {
    (*it).it.seek_to_first();
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_iter_seek(
    it: *mut lsmdb_iterator_t,
    key: *const c_char,
    klen: usize,
) {
    (*it).it.seek(slice(key, klen));
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_iter_valid(it: *const lsmdb_iterator_t) -> c_int {
    (*it).it.valid() as c_int
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_iter_next(it: *mut lsmdb_iterator_t) {
    (*it).it.next();
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_iter_key(
    it: *const lsmdb_iterator_t,
    len: *mut usize,
) -> *const c_char {
    let k = (*it).it.key();
    *len = k.len();
    k.as_ptr() as *const c_char
}

#[no_mangle]
pub unsafe extern "C" fn lsmdb_iter_value(
    it: *const lsmdb_iterator_t,
    len: *mut usize,
) -> *const c_char {
    let v = (*it).it.value();
    *len = v.len();
    v.as_ptr() as *const c_char
}

/// Returns 1 if the iterator has seen no error, else 0 with `*errptr` set.
#[no_mangle]
pub unsafe extern "C" fn lsmdb_iter_status(
    it: *const lsmdb_iterator_t,
    errptr: *mut *mut c_char,
) -> c_int {
    guard(errptr, 0, || (*it).it.status().map(|_| 1))
}
