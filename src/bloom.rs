//! Per-file bloom filter over user keys (LevelDB's double-hashing scheme).

/// LevelDB's 32-bit hash (a Murmur-like mix).
pub fn hash(data: &[u8], seed: u32) -> u32 {
    const M: u32 = 0xc6a4a793;
    let mut h = seed ^ (data.len() as u32).wrapping_mul(M);
    let mut chunks = data.chunks_exact(4);
    for c in &mut chunks {
        let w = u32::from_le_bytes(c.try_into().unwrap());
        h = h.wrapping_add(w);
        h = h.wrapping_mul(M);
        h ^= h >> 16;
    }
    let rest = chunks.remainder();
    if !rest.is_empty() {
        if rest.len() >= 3 {
            h = h.wrapping_add((rest[2] as u32) << 16);
        }
        if rest.len() >= 2 {
            h = h.wrapping_add((rest[1] as u32) << 8);
        }
        h = h.wrapping_add(rest[0] as u32);
        h = h.wrapping_mul(M);
        h ^= h >> 24;
    }
    h
}

pub fn bloom_hash(key: &[u8]) -> u32 {
    hash(key, 0xbc9f1d34)
}

/// Builds a filter from precomputed key hashes. Layout: bit array, then one
/// byte holding the number of probes.
pub fn build(hashes: &[u32], bits_per_key: usize) -> Vec<u8> {
    let k = ((bits_per_key as f64) * 0.69).round().clamp(1.0, 30.0) as u8;
    let bits = (hashes.len() * bits_per_key).max(64);
    let bytes = bits.div_ceil(8);
    let bits = bytes * 8;
    let mut out = vec![0u8; bytes];
    for &h0 in hashes {
        let mut h = h0;
        let delta = h.rotate_left(15);
        for _ in 0..k {
            let pos = (h as usize) % bits;
            out[pos / 8] |= 1 << (pos % 8);
            h = h.wrapping_add(delta);
        }
    }
    out.push(k);
    out
}

/// Returns false only if `key` is definitely absent.
pub fn may_contain(filter: &[u8], key: &[u8]) -> bool {
    if filter.len() < 2 {
        return true;
    }
    let k = filter[filter.len() - 1];
    if k > 30 {
        return true; // reserved for future encodings
    }
    let bits = (filter.len() - 1) * 8;
    let mut h = bloom_hash(key);
    let delta = h.rotate_left(15);
    for _ in 0..k {
        let pos = (h as usize) % bits;
        if filter[pos / 8] & (1 << (pos % 8)) == 0 {
            return false;
        }
        h = h.wrapping_add(delta);
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_false_negatives_and_low_fp_rate() {
        let n = 10_000u32;
        let hashes: Vec<u32> = (0..n).map(|i| bloom_hash(&i.to_be_bytes())).collect();
        let f = build(&hashes, 10);
        for i in 0..n {
            assert!(may_contain(&f, &i.to_be_bytes()));
        }
        let fp = (n..n * 3)
            .filter(|i| may_contain(&f, &i.to_be_bytes()))
            .count();
        let rate = fp as f64 / (2 * n) as f64;
        assert!(rate < 0.02, "false positive rate {rate}");
    }
}
