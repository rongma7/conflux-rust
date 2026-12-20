// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The snapshot trie, stored as a table of node hashes.
//!
//! The snapshot trie holds the full state under plain keys. Its values live
//! elsewhere (the versioned key-value store); this module keeps only what is
//! needed to hash and prove: one [`Row`] per node that has children, keyed by
//! the node's *position*, the nibble path from the root to the first nibble
//! of its compressed path. Children are addressed by position too: child `j`
//! of a node whose compressed path ends at nibble path `E` sits at `E ‖ j`,
//! so splitting or merging a compressed path moves only the one row whose
//! position changes.
//!
//! A node without children, a leaf, has no row. Its parent's row has its
//! path merkle; whoever needs the leaf itself (its key and value) asks a
//! [`LeafSource`], which answers from the key-value store: the leaf is the
//! only key under its position.
//!
//! - [`merge`]: apply a sorted batch of changes to one version, producing the
//!   rows of the next version.
//! - [`build`]: build every row from a sorted key-value stream.
//! - [`store`]: the rows of several versions in RocksDB.
//! - [`proof`] and [`exact_node`]: read paths for light-client proofs and
//!   storage roots.

pub mod build;
pub mod merge;
pub mod store;

pub use build::{Builder, RootParts};
pub use merge::{merge, MergeOutput, MergeStats};
pub use store::SnapshotStore;

use crate::{
    mem_trie::ProofNode,
    merkle::{node_merkle, path_merkle, ChildrenMerkles, NULL_CHILDREN},
    nibbles::{common_prefix_len, key_to_nibbles},
};
use primitives::{MerkleHash, MERKLE_NULL_NODE};

pub type Result<T> = std::result::Result<T, String>;

/// A node that has at least one child (or, for the root, any node).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    /// The compressed path as nibbles; empty for the root.
    pub path: Vec<u8>,
    pub value: Option<Box<[u8]>>,
    /// The path merkle of each child, `MERKLE_NULL_NODE` where there is none.
    pub children: ChildrenMerkles,
    /// Bit `j` is set when child `j` has a row of its own.
    pub branch_mask: u16,
}

impl Row {
    pub fn node_merkle(&self) -> MerkleHash {
        node_merkle(&self.children, self.value.as_deref())
    }

    pub fn child(&self, j: u8) -> Option<Child> {
        let merkle = self.children[j as usize];
        (merkle != MERKLE_NULL_NODE).then(|| Child {
            merkle,
            is_branch: self.branch_mask & (1 << j) != 0,
        })
    }

    /// `[path len][packed path][mask: u16 LE][branch mask: u16 LE]
    /// [32 bytes per child present][0, or 1 ‖ value]`.
    pub fn encode(&self) -> Vec<u8> {
        assert!(self.path.len() <= u8::MAX as usize);
        let present: Vec<usize> = (0..16)
            .filter(|&j| self.children[j] != MERKLE_NULL_NODE)
            .collect();
        let mut out = Vec::with_capacity(
            6 + self.path.len() / 2
                + 32 * present.len()
                + self.value.as_ref().map_or(0, |v| v.len()),
        );
        out.push(self.path.len() as u8);
        for pair in self.path.chunks(2) {
            let low = if pair.len() == 2 { pair[1] } else { 0 };
            out.push((pair[0] << 4) | low);
        }
        let mask = present.iter().fold(0u16, |m, &j| m | 1 << j);
        out.extend_from_slice(&mask.to_le_bytes());
        out.extend_from_slice(&self.branch_mask.to_le_bytes());
        for j in present {
            out.extend_from_slice(self.children[j].as_bytes());
        }
        match &self.value {
            None => out.push(0),
            Some(v) => {
                out.push(1);
                out.extend_from_slice(v);
            }
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Row> {
        let bad = || format!("corrupt snapshot row of {} bytes", bytes.len());
        let path_len = *bytes.first().ok_or_else(bad)? as usize;
        let mut at = 1 + (path_len + 1) / 2;
        if bytes.len() < at + 5 {
            return Err(bad());
        }
        let path = (0..path_len)
            .map(|i| {
                let b = bytes[1 + i / 2];
                if i % 2 == 0 {
                    b >> 4
                } else {
                    b & 0x0f
                }
            })
            .collect();
        let mask = u16::from_le_bytes([bytes[at], bytes[at + 1]]);
        let branch_mask = u16::from_le_bytes([bytes[at + 2], bytes[at + 3]]);
        at += 4;
        let mut children = NULL_CHILDREN;
        for j in 0..16 {
            if mask & (1 << j) != 0 {
                let h = bytes.get(at..at + 32).ok_or_else(bad)?;
                children[j] = MerkleHash::from_slice(h);
                at += 32;
            }
        }
        let value = match bytes.get(at) {
            Some(0) if at + 1 == bytes.len() => None,
            Some(1) => Some(bytes[at + 1..].into()),
            _ => return Err(bad()),
        };
        Ok(Row {
            path,
            value,
            children,
            branch_mask,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Child {
    pub merkle: MerkleHash,
    pub is_branch: bool,
}

/// Rows of one version. `pos` is a nibble path, one nibble per element.
pub trait RowSource: Sync {
    fn row(&self, pos: &[u8]) -> Result<Option<Row>>;
}

/// Leaves of one version, from the key-value store.
pub trait LeafSource: Sync {
    /// The only key under the nibble path `pos` and its value; the key is
    /// returned as nibbles. Called only where the trie has a leaf at `pos`.
    fn leaf_under(&self, pos: &[u8]) -> Result<(Vec<u8>, Box<[u8]>)>;
}

pub fn leaf_merkle(value: &[u8]) -> MerkleHash {
    node_merkle(&NULL_CHILDREN, Some(value))
}

pub fn root<R: RowSource>(rows: &R) -> Result<MerkleHash> {
    Ok(match rows.row(&[])? {
        None => MERKLE_NULL_NODE,
        Some(r) => r.node_merkle(),
    })
}

/// The nodes from the root down along `key`, ending where the key is found,
/// where it leaves a compressed path, or where the child it needs is
/// missing; the same walk as [`crate::TrieVersion::proof`].
pub fn proof<R: RowSource, L: LeafSource>(
    rows: &R, leaves: &L, key: &[u8],
) -> Result<Vec<ProofNode>> {
    let mut out = Vec::new();
    let Some(mut row) = rows.row(&[])? else {
        return Ok(out);
    };
    let k = key_to_nibbles(key);
    let mut start = 0;
    loop {
        let nm = row.node_merkle();
        out.push(ProofNode {
            compressed_path: row.path.clone(),
            path_start_depth: start,
            children: row.children,
            value: row.value.clone(),
            merkle: if start == 0 {
                nm
            } else {
                path_merkle(&row.path, start, &nm)
            },
        });
        let rest = &k[start..];
        let cp = common_prefix_len(&row.path, rest);
        if cp < row.path.len() || cp == rest.len() {
            return Ok(out);
        }
        let end = start + row.path.len();
        let Some(child) = row.child(k[end]) else {
            return Ok(out);
        };
        let pos = &k[..end + 1];
        if child.is_branch {
            row = rows
                .row(pos)?
                .ok_or_else(|| format!("missing snapshot row {:?}", pos))?;
            start = end + 1;
        } else {
            let (leaf_key, value) = leaves.leaf_under(pos)?;
            out.push(ProofNode {
                compressed_path: leaf_key[end + 1..].to_vec(),
                path_start_depth: end + 1,
                children: NULL_CHILDREN,
                value: Some(value),
                merkle: child.merkle,
            });
            return Ok(out);
        }
    }
}

/// The node whose full path is exactly `key`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExactNode {
    /// The node merkle, without the compressed path.
    pub node_merkle: MerkleHash,
    pub value: Option<Box<[u8]>>,
}

pub fn exact_node<R: RowSource, L: LeafSource>(
    rows: &R, leaves: &L, key: &[u8],
) -> Result<Option<ExactNode>> {
    let Some(mut row) = rows.row(&[])? else {
        return Ok(None);
    };
    let k = key_to_nibbles(key);
    let mut start = 0;
    loop {
        let rest = &k[start..];
        if common_prefix_len(&row.path, rest) < row.path.len() {
            return Ok(None);
        }
        if rest.len() == row.path.len() {
            return Ok(Some(ExactNode {
                node_merkle: row.node_merkle(),
                value: row.value,
            }));
        }
        let end = start + row.path.len();
        let Some(child) = row.child(k[end]) else {
            return Ok(None);
        };
        let pos = &k[..end + 1];
        if child.is_branch {
            row = rows
                .row(pos)?
                .ok_or_else(|| format!("missing snapshot row {:?}", pos))?;
            start = end + 1;
        } else {
            let (leaf_key, value) = leaves.leaf_under(pos)?;
            if leaf_key != k {
                return Ok(None);
            }
            return Ok(Some(ExactNode {
                node_merkle: leaf_merkle(&value),
                value: Some(value),
            }));
        }
    }
}

#[cfg(test)]
mod tests;
