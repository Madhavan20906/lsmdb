//! Little-endian fixed-width and LEB128 varint encodings.

pub fn put_fixed32(dst: &mut Vec<u8>, v: u32) {
    dst.extend_from_slice(&v.to_le_bytes());
}

pub fn put_fixed64(dst: &mut Vec<u8>, v: u64) {
    dst.extend_from_slice(&v.to_le_bytes());
}

pub fn decode_fixed32(src: &[u8]) -> u32 {
    u32::from_le_bytes(src[..4].try_into().unwrap())
}

pub fn decode_fixed64(src: &[u8]) -> u64 {
    u64::from_le_bytes(src[..8].try_into().unwrap())
}

pub fn put_varint32(dst: &mut Vec<u8>, v: u32) {
    put_varint64(dst, v as u64)
}

pub fn put_varint64(dst: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        dst.push((v as u8) | 0x80);
        v >>= 7;
    }
    dst.push(v as u8);
}

pub fn varint_length(mut v: u64) -> usize {
    let mut n = 1;
    while v >= 0x80 {
        v >>= 7;
        n += 1;
    }
    n
}

/// Decodes a varint from the front of `src`, returning the value and the
/// number of bytes consumed.
pub fn get_varint64(src: &[u8]) -> Option<(u64, usize)> {
    let mut result = 0u64;
    for (i, &b) in src.iter().enumerate().take(10) {
        result |= ((b & 0x7f) as u64) << (7 * i);
        if b & 0x80 == 0 {
            return Some((result, i + 1));
        }
    }
    None
}

pub fn get_varint32(src: &[u8]) -> Option<(u32, usize)> {
    let (v, n) = get_varint64(src)?;
    if v > u32::MAX as u64 {
        return None;
    }
    Some((v as u32, n))
}

pub fn put_length_prefixed(dst: &mut Vec<u8>, s: &[u8]) {
    put_varint32(dst, s.len() as u32);
    dst.extend_from_slice(s);
}

/// A cursor over a byte slice for decoding.
pub struct Decoder<'a> {
    pub buf: &'a [u8],
}

impl<'a> Decoder<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Decoder { buf }
    }
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }
    pub fn varint32(&mut self) -> Option<u32> {
        let (v, n) = get_varint32(self.buf)?;
        self.buf = &self.buf[n..];
        Some(v)
    }
    pub fn varint64(&mut self) -> Option<u64> {
        let (v, n) = get_varint64(self.buf)?;
        self.buf = &self.buf[n..];
        Some(v)
    }
    pub fn fixed64(&mut self) -> Option<u64> {
        if self.buf.len() < 8 {
            return None;
        }
        let v = decode_fixed64(self.buf);
        self.buf = &self.buf[8..];
        Some(v)
    }
    pub fn fixed32(&mut self) -> Option<u32> {
        if self.buf.len() < 4 {
            return None;
        }
        let v = decode_fixed32(self.buf);
        self.buf = &self.buf[4..];
        Some(v)
    }
    pub fn byte(&mut self) -> Option<u8> {
        let (&b, rest) = self.buf.split_first()?;
        self.buf = rest;
        Some(b)
    }
    pub fn length_prefixed(&mut self) -> Option<&'a [u8]> {
        let len = self.varint32()? as usize;
        if self.buf.len() < len {
            return None;
        }
        let (s, rest) = self.buf.split_at(len);
        self.buf = rest;
        Some(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varint_roundtrip() {
        let vals = [0u64, 1, 127, 128, 300, 1 << 21, u32::MAX as u64, u64::MAX];
        let mut buf = Vec::new();
        for &v in &vals {
            put_varint64(&mut buf, v);
        }
        let mut d = Decoder::new(&buf);
        for &v in &vals {
            assert_eq!(d.varint64(), Some(v));
            assert_eq!(varint_length(v), {
                let mut b = Vec::new();
                put_varint64(&mut b, v);
                b.len()
            });
        }
        assert!(d.is_empty());
    }

    #[test]
    fn truncated_varint_is_none() {
        assert_eq!(get_varint64(&[0x80, 0x80]), None);
    }
}
