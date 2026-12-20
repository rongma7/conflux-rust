// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! Nibble sequences. A key byte splits into its high then its low nibble.

/// Expand a byte key into one nibble per element.
pub fn key_to_nibbles(key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(key.len() * 2);
    for b in key {
        out.push(b >> 4);
        out.push(b & 0x0f);
    }
    out
}

/// Pack an even-length nibble sequence back into bytes.
pub fn nibbles_to_key(nibbles: &[u8]) -> Vec<u8> {
    assert!(nibbles.len() % 2 == 0, "a key is a whole number of bytes");
    nibbles.chunks(2).map(|p| (p[0] << 4) | p[1]).collect()
}

pub fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

/// A compressed path stored two nibbles per byte. Packing is relative to the
/// start of the path, not to its depth in the trie; the hashing rule, which
/// does depend on the depth, unpacks it first.
#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct NibblePath {
    len: u16,
    packed: Box<[u8]>,
}

impl NibblePath {
    pub fn from_nibbles(nibbles: &[u8]) -> Self {
        assert!(nibbles.len() <= u16::MAX as usize);
        let mut packed = vec![0u8; (nibbles.len() + 1) / 2];
        for (i, n) in nibbles.iter().enumerate() {
            if i % 2 == 0 {
                packed[i / 2] |= n << 4;
            } else {
                packed[i / 2] |= n;
            }
        }
        Self {
            len: nibbles.len() as u16,
            packed: packed.into_boxed_slice(),
        }
    }

    pub fn len(&self) -> usize { self.len as usize }

    pub fn is_empty(&self) -> bool { self.len == 0 }

    pub fn get(&self, i: usize) -> u8 {
        debug_assert!(i < self.len());
        let b = self.packed[i / 2];
        if i % 2 == 0 {
            b >> 4
        } else {
            b & 0x0f
        }
    }

    pub fn to_nibbles(&self) -> Vec<u8> {
        (0..self.len()).map(|i| self.get(i)).collect()
    }

    /// How many leading nibbles of `self` equal those of `other`.
    pub fn common_prefix_len(&self, other: &[u8]) -> usize {
        let n = self.len().min(other.len());
        (0..n).take_while(|&i| self.get(i) == other[i]).count()
    }

    pub fn heap_size(&self) -> usize { self.packed.len() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        for len in 0..9 {
            let n: Vec<u8> = (0..len).map(|i| (i * 7 % 16) as u8).collect();
            let p = NibblePath::from_nibbles(&n);
            assert_eq!(p.to_nibbles(), n);
            assert_eq!(p.common_prefix_len(&n), len);
        }
        let k = vec![0xa7, 0x1f, 0x03];
        assert_eq!(nibbles_to_key(&key_to_nibbles(&k)), k);
    }
}
