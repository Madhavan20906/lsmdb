//! Internal keys.
//!
//! Every entry the engine stores is keyed by an *internal key*:
//!
//! ```text
//! user_key ++ fixed64_le((sequence << 8) | value_type)
//! ```
//!
//! Internal keys sort by user key ascending, then by sequence number
//! descending, so the newest version of a key is met first by a forward scan.

use crate::coding::{decode_fixed64, put_fixed64};
use std::cmp::Ordering;

pub type SequenceNumber = u64;

/// Largest sequence number that fits in the 56 bits left after the type byte.
pub const MAX_SEQUENCE: SequenceNumber = (1 << 56) - 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ValueType {
    /// A tombstone.
    Deletion = 0,
    Value = 1,
}

impl ValueType {
    pub fn from_u8(b: u8) -> Option<ValueType> {
        match b {
            0 => Some(ValueType::Deletion),
            1 => Some(ValueType::Value),
            _ => None,
        }
    }
}

/// Used when seeking: because types sort descending, the largest type value
/// sorts first among entries with the same sequence number.
pub const VALUE_TYPE_FOR_SEEK: ValueType = ValueType::Value;

pub fn pack_tag(seq: SequenceNumber, t: ValueType) -> u64 {
    debug_assert!(seq <= MAX_SEQUENCE);
    (seq << 8) | t as u64
}

pub fn make_internal_key(dst: &mut Vec<u8>, user_key: &[u8], seq: SequenceNumber, t: ValueType) {
    dst.extend_from_slice(user_key);
    put_fixed64(dst, pack_tag(seq, t));
}

pub fn internal_key(user_key: &[u8], seq: SequenceNumber, t: ValueType) -> Vec<u8> {
    let mut v = Vec::with_capacity(user_key.len() + 8);
    make_internal_key(&mut v, user_key, seq, t);
    v
}

#[inline]
pub fn user_key(ikey: &[u8]) -> &[u8] {
    &ikey[..ikey.len() - 8]
}

#[inline]
pub fn tag(ikey: &[u8]) -> u64 {
    decode_fixed64(&ikey[ikey.len() - 8..])
}

#[inline]
pub fn sequence(ikey: &[u8]) -> SequenceNumber {
    tag(ikey) >> 8
}

#[inline]
pub fn value_type(ikey: &[u8]) -> Option<ValueType> {
    ValueType::from_u8((tag(ikey) & 0xff) as u8)
}

/// A decoded internal key.
#[derive(Debug, Clone, Copy)]
pub struct ParsedKey<'a> {
    pub user_key: &'a [u8],
    pub seq: SequenceNumber,
    pub vtype: ValueType,
}

pub fn parse(ikey: &[u8]) -> Option<ParsedKey<'_>> {
    if ikey.len() < 8 {
        return None;
    }
    let t = tag(ikey);
    Some(ParsedKey {
        user_key: user_key(ikey),
        seq: t >> 8,
        vtype: ValueType::from_u8((t & 0xff) as u8)?,
    })
}

/// The ordering used everywhere inside the engine.
#[inline]
pub fn compare(a: &[u8], b: &[u8]) -> Ordering {
    match user_key(a).cmp(user_key(b)) {
        Ordering::Equal => tag(b).cmp(&tag(a)),
        o => o,
    }
}

/// The internal key to seek to when looking for `user_key` as of `seq`.
pub fn lookup_key(user_key: &[u8], seq: SequenceNumber) -> Vec<u8> {
    internal_key(user_key, seq, VALUE_TYPE_FOR_SEEK)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordering() {
        let a1 = internal_key(b"a", 1, ValueType::Value);
        let a5 = internal_key(b"a", 5, ValueType::Value);
        let a5d = internal_key(b"a", 5, ValueType::Deletion);
        let b0 = internal_key(b"b", 0, ValueType::Value);
        assert_eq!(compare(&a5, &a1), Ordering::Less);
        assert_eq!(compare(&a5, &a5d), Ordering::Less);
        assert_eq!(compare(&a1, &b0), Ordering::Less);
        let p = parse(&a5d).unwrap();
        assert_eq!(
            (p.user_key, p.seq, p.vtype),
            (&b"a"[..], 5, ValueType::Deletion)
        );
    }
}
