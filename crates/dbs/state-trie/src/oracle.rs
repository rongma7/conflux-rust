// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! A slow, stateless reference: the root of a trie computed straight from its
//! sorted key set by recursive grouping. It shares only the hashing rules of
//! [`crate::merkle`] with the incremental trie, not its structure code.
//!
//! A value is the stored bytes; an empty value is a tombstone and hashes as
//! `'v'` followed by nothing.

use crate::{
    merkle::{node_merkle, path_merkle, NULL_CHILDREN},
    nibbles::key_to_nibbles,
};
use primitives::{MerkleHash, MERKLE_NULL_NODE};
use std::collections::BTreeMap;

pub fn trie_root(entries: &BTreeMap<Vec<u8>, Vec<u8>>) -> MerkleHash {
    if entries.is_empty() {
        return MERKLE_NULL_NODE;
    }
    let expanded: Vec<(Vec<u8>, &[u8])> = entries
        .iter()
        .map(|(k, v)| (key_to_nibbles(k), v.as_slice()))
        .collect();
    core_at(&expanded, 0)
}

/// Node merkle of the node at depth `d` holding all `entries`, which share
/// their first `d` nibbles.
fn core_at(entries: &[(Vec<u8>, &[u8])], d: usize) -> MerkleHash {
    let mut children = NULL_CHILDREN;
    let mut value = None;
    let mut rest = entries;
    if let Some((k, v)) = rest.first() {
        if k.len() == d {
            value = Some(*v);
            rest = &rest[1..];
        }
    }
    while !rest.is_empty() {
        let nibble = rest[0].0[d];
        let end = rest
            .iter()
            .position(|(k, _)| k[d] != nibble)
            .unwrap_or(rest.len());
        children[nibble as usize] = subtree(&rest[..end], d + 1);
        rest = &rest[end..];
    }
    node_merkle(&children, value)
}

/// Path merkle of the child subtree starting at depth `d`.
fn subtree(entries: &[(Vec<u8>, &[u8])], d: usize) -> MerkleHash {
    let first = &entries[0].0;
    let last = &entries[entries.len() - 1].0;
    // Sorted input: the common prefix of all keys is that of the first and
    // the last.
    let mut end = d;
    while end < first.len() && end < last.len() && first[end] == last[end] {
        end += 1;
    }
    let core = core_at(entries, end);
    path_merkle(&first[d..end], d, &core)
}
