//! Atomic write batches.
//!
//! Encoding (the same bytes go into the WAL):
//!
//! ```text
//! fixed64 sequence | fixed32 count | record*
//! record := 0x01 varstring(key) varstring(value)    -- put
//!         | 0x00 varstring(key)                     -- delete
//! ```

use crate::coding::{decode_fixed32, decode_fixed64, put_length_prefixed, Decoder};
use crate::error::{corruption, Result};
use crate::key::{SequenceNumber, ValueType};

const HEADER: usize = 12;

#[derive(Clone, Debug)]
pub struct WriteBatch {
    rep: Vec<u8>,
}

impl Default for WriteBatch {
    fn default() -> Self {
        Self::new()
    }
}

impl WriteBatch {
    pub fn new() -> Self {
        WriteBatch {
            rep: vec![0; HEADER],
        }
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) {
        self.set_count(self.count() + 1);
        self.rep.push(ValueType::Value as u8);
        put_length_prefixed(&mut self.rep, key);
        put_length_prefixed(&mut self.rep, value);
    }

    pub fn delete(&mut self, key: &[u8]) {
        self.set_count(self.count() + 1);
        self.rep.push(ValueType::Deletion as u8);
        put_length_prefixed(&mut self.rep, key);
    }

    pub fn clear(&mut self) {
        self.rep.truncate(HEADER);
        self.rep[..HEADER].fill(0);
    }

    pub fn count(&self) -> u32 {
        decode_fixed32(&self.rep[8..12])
    }

    fn set_count(&mut self, n: u32) {
        self.rep[8..12].copy_from_slice(&n.to_le_bytes());
    }

    pub fn sequence(&self) -> SequenceNumber {
        decode_fixed64(&self.rep[..8])
    }

    pub(crate) fn set_sequence(&mut self, seq: SequenceNumber) {
        self.rep[..8].copy_from_slice(&seq.to_le_bytes());
    }

    pub fn is_empty(&self) -> bool {
        self.count() == 0
    }

    pub fn approximate_size(&self) -> usize {
        self.rep.len()
    }

    pub(crate) fn data(&self) -> &[u8] {
        &self.rep
    }

    /// Appends all records of `other` (used to merge a write group).
    pub(crate) fn append(&mut self, other: &WriteBatch) {
        self.set_count(self.count() + other.count());
        self.rep.extend_from_slice(&other.rep[HEADER..]);
    }

    pub(crate) fn from_data(data: &[u8]) -> Result<WriteBatch> {
        if data.len() < HEADER {
            return corruption("write batch too small");
        }
        Ok(WriteBatch { rep: data.to_vec() })
    }

    /// Calls `f(seq, type, key, value)` for every record, assigning sequence
    /// numbers consecutively from the batch's base sequence.
    pub fn for_each(
        &self,
        mut f: impl FnMut(SequenceNumber, ValueType, &[u8], &[u8]),
    ) -> Result<()> {
        let mut d = Decoder::new(&self.rep[HEADER..]);
        let mut seq = self.sequence();
        let mut found = 0;
        while !d.is_empty() {
            let t = d.byte().and_then(ValueType::from_u8);
            let Some(t) = t else {
                return corruption("bad write batch tag");
            };
            let Some(k) = d.length_prefixed() else {
                return corruption("bad write batch key");
            };
            let v: &[u8] = match t {
                ValueType::Value => match d.length_prefixed() {
                    Some(v) => v,
                    None => return corruption("bad write batch value"),
                },
                ValueType::Deletion => &[],
            };
            f(seq, t, k, v);
            seq += 1;
            found += 1;
        }
        if found != self.count() {
            return corruption("write batch count mismatch");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let mut b = WriteBatch::new();
        b.put(b"k1", b"v1");
        b.delete(b"k2");
        b.set_sequence(100);
        let b2 = WriteBatch::from_data(b.data()).unwrap();
        let mut got = Vec::new();
        b2.for_each(|s, t, k, v| got.push((s, t, k.to_vec(), v.to_vec())))
            .unwrap();
        assert_eq!(
            got,
            vec![
                (100, ValueType::Value, b"k1".to_vec(), b"v1".to_vec()),
                (101, ValueType::Deletion, b"k2".to_vec(), vec![]),
            ]
        );
    }
}
