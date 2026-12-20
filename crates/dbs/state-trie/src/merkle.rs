// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The hashing rules of a Conflux trie node.
//!
//! node merkle := keccak('n' ‖ child_0 ‖ … ‖ child_15 [‖ 'v' ‖ value])
//!   - an empty child slot is `MERKLE_NULL_NODE`;
//!   - no value means no `'v'` at all, a tombstone is `'v'` with nothing after
//!     it.
//!
//! path merkle := keccak(info ‖ packed path ‖ node merkle), or the node merkle
//! itself when the compressed path is empty;
//!   - info = 128 + 64 × (path starts at an odd depth) + (steps as u8) % 63;
//!   - the packed path is aligned to absolute depth: a path starting at an odd
//!     depth has its first nibble alone in the low half of the first byte, and
//!     a path ending at an odd depth leaves the low half of its last byte zero.
//!
//! A parent stores the path merkle of each child. The root has no compressed
//! path, so a trie's root is the root node's node merkle.

use keccak_hash::keccak;
use primitives::{MerkleHash, MERKLE_NULL_NODE};

pub const CHILDREN_COUNT: usize = 16;

pub type ChildrenMerkles = [MerkleHash; CHILDREN_COUNT];

pub const NULL_CHILDREN: ChildrenMerkles = [MERKLE_NULL_NODE; CHILDREN_COUNT];

pub fn node_merkle(
    children: &ChildrenMerkles, maybe_value: Option<&[u8]>,
) -> MerkleHash {
    let mut buffer = Vec::with_capacity(
        1 + 32 * CHILDREN_COUNT + maybe_value.map_or(0, |v| 1 + v.len()),
    );
    buffer.push(b'n');
    for c in children {
        buffer.extend_from_slice(c.as_bytes());
    }
    if let Some(value) = maybe_value {
        buffer.push(b'v');
        buffer.extend_from_slice(value);
    }
    keccak(&buffer)
}

/// `path` is the compressed path as nibbles and `start_depth` the depth of
/// its first nibble.
pub fn path_merkle(
    path: &[u8], start_depth: usize, node_merkle: &MerkleHash,
) -> MerkleHash {
    if path.is_empty() {
        return *node_merkle;
    }
    let odd_start = start_depth % 2 == 1;
    let mut buffer = Vec::with_capacity(2 + path.len() / 2 + 32);
    // The old engine casts the step count to u8 before taking it modulo 63.
    // State keys never reach 256 nibbles, but keep the rule exact.
    buffer.push(128 + 64 * (odd_start as u8) + (path.len() as u8) % 63);
    let mut rest = path;
    if odd_start {
        buffer.push(rest[0]);
        rest = &rest[1..];
    }
    for pair in rest.chunks(2) {
        let low = if pair.len() == 2 { pair[1] } else { 0 };
        buffer.push((pair[0] << 4) | low);
    }
    buffer.extend_from_slice(node_merkle.as_bytes());
    keccak(&buffer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_path_is_identity() {
        let h = keccak(b"x");
        assert_eq!(path_merkle(&[], 3, &h), h);
    }

    #[test]
    fn odd_start_packs_first_nibble_alone() {
        let h = keccak(b"x");
        // depth 1, nibbles [a, b, c] → info, 0x0a, 0xbc
        let mut expect = vec![128 + 64 + 3, 0x0a, 0xbc];
        expect.extend_from_slice(h.as_bytes());
        assert_eq!(path_merkle(&[0xa, 0xb, 0xc], 1, &h), keccak(&expect));
        // depth 2, nibbles [a, b, c] → info, 0xab, 0xc0
        let mut expect = vec![128 + 3, 0xab, 0xc0];
        expect.extend_from_slice(h.as_bytes());
        assert_eq!(path_merkle(&[0xa, 0xb, 0xc], 2, &h), keccak(&expect));
    }
}
