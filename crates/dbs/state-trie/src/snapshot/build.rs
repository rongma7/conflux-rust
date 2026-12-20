// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! Build every row of a snapshot trie from its key-value pairs in key
//! order, in one pass and with memory bounded by the trie depth.
//!
//! Open nodes along the path of the latest key sit on a stack. A new key
//! closes every open node deeper than where it leaves the previous key; a
//! closed node gets its hash and, once its parent is known, its row. Rows
//! come out children first, each exactly once.
//!
//! Several builders can run over disjoint key ranges that each fall under
//! one child of the root, say one per first nibble; [`RootParts`] then joins
//! their root children into the root row.

use super::{leaf_merkle, Result, Row};
use crate::{
    merkle::{node_merkle, path_merkle, ChildrenMerkles, NULL_CHILDREN},
    nibbles::{common_prefix_len, key_to_nibbles},
};
use primitives::{MerkleHash, MERKLE_NULL_NODE};

/// `sink(position, encoded row)` receives every row but the root's.
pub struct Builder<F> {
    /// Open nodes, shallowest first; the bottom one is the root.
    frames: Vec<Frame>,
    /// The latest key, not yet known to be a leaf or a node with children.
    pending: Option<(Vec<u8>, Box<[u8]>)>,
    sink: F,
}

struct Frame {
    /// Full nibble path to the end of the node's compressed path.
    full: Vec<u8>,
    value: Option<Box<[u8]>>,
    children: ChildrenMerkles,
    branch_mask: u16,
}

impl Frame {
    fn new(full: Vec<u8>, value: Option<Box<[u8]>>) -> Self {
        Frame {
            full,
            value,
            children: NULL_CHILDREN,
            branch_mask: 0,
        }
    }

    fn close(self) -> Closed {
        Closed {
            node_merkle: node_merkle(&self.children, self.value.as_deref()),
            row: Some(Row {
                path: vec![],
                value: self.value,
                children: self.children,
                branch_mask: self.branch_mask,
            }),
            full: self.full,
        }
    }
}

/// A finished node waiting for its parent.
struct Closed {
    full: Vec<u8>,
    node_merkle: MerkleHash,
    row: Option<Row>,
}

fn attach<F: FnMut(&[u8], Vec<u8>) -> Result<()>>(
    sink: &mut F, parent: &mut Frame, c: Closed,
) -> Result<()> {
    let start = parent.full.len() + 1;
    let j = c.full[parent.full.len()] as usize;
    let path = &c.full[start..];
    parent.children[j] = path_merkle(path, start, &c.node_merkle);
    if let Some(mut row) = c.row {
        row.path = path.to_vec();
        parent.branch_mask |= 1 << j;
        sink(&c.full[..start], row.encode())?;
    }
    Ok(())
}

impl<F: FnMut(&[u8], Vec<u8>) -> Result<()>> Builder<F> {
    pub fn new(sink: F) -> Self {
        Builder {
            frames: vec![Frame::new(vec![], None)],
            pending: None,
            sink,
        }
    }

    /// Keys must be non-empty and strictly increasing.
    pub fn push(&mut self, key: &[u8], value: Box<[u8]>) -> Result<()> {
        let k = key_to_nibbles(key);
        assert!(!k.is_empty(), "a state key is never empty");
        if let Some((pk, pv)) = self.pending.take() {
            assert!(pk < k, "keys must be strictly increasing");
            let d = common_prefix_len(&pk, &k);
            if d == pk.len() {
                // The previous key is a node with the new key below it. Every
                // open node is above it.
                self.frames.push(Frame::new(pk, Some(pv)));
            } else {
                let mut cur = Closed {
                    full: pk,
                    node_merkle: leaf_merkle(&pv),
                    row: None,
                };
                while self.frames.last().unwrap().full.len() > d {
                    let mut f = self.frames.pop().unwrap();
                    attach(&mut self.sink, &mut f, cur)?;
                    cur = f.close();
                }
                if self.frames.last().unwrap().full.len() < d {
                    let mut f = Frame::new(k[..d].to_vec(), None);
                    attach(&mut self.sink, &mut f, cur)?;
                    self.frames.push(f);
                } else {
                    attach(
                        &mut self.sink,
                        self.frames.last_mut().unwrap(),
                        cur,
                    )?;
                }
            }
        }
        self.pending = Some((k, value));
        Ok(())
    }

    /// Close everything; the root row is left to [`RootParts::emit`].
    pub fn finish(mut self) -> Result<RootParts> {
        if let Some((pk, pv)) = self.pending.take() {
            let mut cur = Closed {
                full: pk,
                node_merkle: leaf_merkle(&pv),
                row: None,
            };
            while self.frames.len() > 1 {
                let mut f = self.frames.pop().unwrap();
                attach(&mut self.sink, &mut f, cur)?;
                cur = f.close();
            }
            attach(&mut self.sink, &mut self.frames[0], cur)?;
        }
        let root = self.frames.pop().unwrap();
        Ok(RootParts {
            children: root.children,
            branch_mask: root.branch_mask,
        })
    }
}

/// The children of the root, from one or more builders.
#[derive(Clone, Debug)]
pub struct RootParts {
    pub children: ChildrenMerkles,
    pub branch_mask: u16,
}

impl RootParts {
    pub fn empty() -> Self {
        RootParts {
            children: NULL_CHILDREN,
            branch_mask: 0,
        }
    }

    /// Join the parts of a builder over other root children.
    pub fn absorb(&mut self, other: &RootParts) {
        for j in 0..16 {
            if other.children[j] != MERKLE_NULL_NODE {
                assert_eq!(
                    self.children[j], MERKLE_NULL_NODE,
                    "two builders under one root child"
                );
                self.children[j] = other.children[j];
            }
        }
        self.branch_mask |= other.branch_mask;
    }

    /// Hand the root row to `sink`, unless the trie is empty, and answer
    /// the root.
    pub fn emit<F: FnMut(&[u8], Vec<u8>) -> Result<()>>(
        self, mut sink: F,
    ) -> Result<MerkleHash> {
        if self.children.iter().all(|c| *c == MERKLE_NULL_NODE) {
            return Ok(MERKLE_NULL_NODE);
        }
        let row = Row {
            path: vec![],
            value: None,
            children: self.children,
            branch_mask: self.branch_mask,
        };
        sink(&[], row.encode())?;
        Ok(row.node_merkle())
    }
}
