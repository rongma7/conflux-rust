// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! Apply a sorted batch of changes to one version of the snapshot trie.
//!
//! The walk follows the changes down from the root and reads only the rows
//! on their paths. A compressed path is walked one nibble at a time, as a
//! chain of virtual nodes with one child and no value: a change that leaves
//! the chain turns that virtual node into a real branch (a split), and a
//! node left with one child and no value folds into its child (a merge).
//! Either way only the row whose position changes moves.
//!
//! A leaf has no row, so a change that lands on a leaf's position asks the
//! [`LeafSource`] of the old version for the leaf, then rebuilds that small
//! subtree from scratch. An unchanged node that moves (its parent folds
//! into it) is read back the same way, its row or its leaf.
//!
//! The 16 subtrees under the root are merged one after the other, and the
//! rows of each are handed out as soon as it is done (see [`merge_with`]),
//! so that the rows of a large batch need not all be in memory at once. The
//! 16 subtrees under each node of the next levels are merged in parallel.

use super::{leaf_merkle, Child, LeafSource, Result, Row, RowSource};
use crate::{
    merkle::{path_merkle, NULL_CHILDREN},
    nibbles::{common_prefix_len, key_to_nibbles},
};
use primitives::{MerkleHash, MERKLE_NULL_NODE};
use rayon::prelude::*;
use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicU64, Ordering},
};

/// Rows the new version writes (`Some`, encoded) or deletes (`None`), by
/// position.
pub type Writes = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

pub struct MergeOutput {
    pub root: MerkleHash,
    pub writes: Writes,
    pub stats: MergeStats,
}

#[derive(Clone, Debug, Default)]
pub struct MergeStats {
    pub rows_read: u64,
    pub leaves_read: u64,
}

/// Levels below the root whose 16 children are merged in parallel: nodes
/// whose compressed path ends at a depth in `1..PAR_DEPTH`.
const PAR_DEPTH: usize = 3;
/// Fewer changes than this under a node are not worth a parallel split.
const PAR_MIN_CHANGES: usize = 256;

/// `changes` are sorted by key, keys unique and non-empty; `None` deletes.
/// `rows` and `leaves` are the old version.
pub fn merge<R: RowSource, L: LeafSource>(
    rows: &R, leaves: &L, changes: &[(Vec<u8>, Option<Box<[u8]>>)],
) -> Result<MergeOutput> {
    let mut writes = Writes::new();
    let (root, stats) = merge_with(rows, leaves, changes, |part| {
        writes.extend(part);
        Ok(())
    })?;
    Ok(MergeOutput {
        root,
        writes,
        stats,
    })
}

/// [`merge`], handing the rows to write to `sink` in parts instead: one part
/// for each subtree under the root that changes, in order, then one for the
/// root. Every position of a part is under that subtree (the root's part
/// has only the root), so the parts are disjoint, and a part touches no
/// position the merge reads afterwards. Answers the new root.
pub fn merge_with<R: RowSource, L: LeafSource>(
    rows: &R, leaves: &L, changes: &[(Vec<u8>, Option<Box<[u8]>>)],
    mut sink: impl FnMut(Writes) -> Result<()>,
) -> Result<(MerkleHash, MergeStats)> {
    let changes: Vec<Change> = changes
        .iter()
        .map(|(k, v)| {
            assert!(!k.is_empty(), "a state key is never empty");
            Change {
                key: key_to_nibbles(k),
                value: v.as_deref(),
            }
        })
        .collect();
    assert!(
        changes.windows(2).all(|w| w[0].key < w[1].key),
        "changes must be sorted with unique keys"
    );
    let ctx = Ctx {
        rows,
        leaves,
        rows_read: AtomicU64::new(0),
        leaves_read: AtomicU64::new(0),
    };
    let old_root = rows.row(&[])?;
    let had_root = old_root.is_some();
    let old_root = old_root.unwrap_or_else(empty_row);
    // The root has no compressed path and never folds into a child, so the
    // node at `[j]` stays the root's child `j`: whatever its subtree becomes
    // is placed under `[j]`.
    let ranges = by_nibble(&changes, 0);
    let mut root = empty_row();
    for (j, (a, b)) in ranges.into_iter().enumerate() {
        let old = old_root.child(j as u8);
        if a == b {
            if let Some(c) = old {
                set_child(&mut root, j, c);
            }
            continue;
        }
        let mut w = W::default();
        let pos = vec![j as u8];
        let sub = ctx.merge_slot(&pos, old, &changes[a..b], &mut w)?;
        if let Some(c) = ctx.place(pos, sub, &mut w) {
            set_child(&mut root, j, c);
        }
        sink(w.0)?;
    }
    let mut w = W::default();
    let root_merkle = if root.children.iter().all(|c| *c == MERKLE_NULL_NODE) {
        if had_root {
            w.delete(vec![]);
        }
        MERKLE_NULL_NODE
    } else {
        w.put(vec![], &root);
        root.node_merkle()
    };
    sink(w.0)?;
    Ok((
        root_merkle,
        MergeStats {
            rows_read: ctx.rows_read.into_inner(),
            leaves_read: ctx.leaves_read.into_inner(),
        },
    ))
}

fn empty_row() -> Row {
    Row {
        path: vec![],
        value: None,
        children: NULL_CHILDREN,
        branch_mask: 0,
    }
}

fn set_child(row: &mut Row, j: usize, c: Child) {
    row.children[j] = c.merkle;
    if c.is_branch {
        row.branch_mask |= 1 << j;
    }
}

fn child_pos(pos: &[u8], j: u8) -> Vec<u8> {
    let mut p = Vec::with_capacity(pos.len() + 1);
    p.extend_from_slice(pos);
    p.push(j);
    p
}

struct Change<'a> {
    key: Vec<u8>,
    value: Option<&'a [u8]>,
}

/// Splits off the change whose key ends at depth `d`, if any; it sorts
/// first among keys sharing those `d` nibbles.
fn split_here<'s, 'a>(
    changes: &'s [Change<'a>], d: usize,
) -> (Option<&'s Change<'a>>, &'s [Change<'a>]) {
    match changes.first() {
        Some(c) if c.key.len() == d => (Some(c), &changes[1..]),
        _ => (None, changes),
    }
}

/// Ranges of `changes`, all longer than `d`, by their nibble at `d`.
fn by_nibble(changes: &[Change], d: usize) -> [(usize, usize); 16] {
    let mut out = [(0, 0); 16];
    let mut at = 0;
    for (j, range) in out.iter_mut().enumerate() {
        let end =
            at + changes[at..].partition_point(|c| c.key[d] as usize <= j);
        *range = (at, end);
        at = end;
    }
    out
}

#[derive(Default)]
struct W(Writes);

impl W {
    fn put(&mut self, pos: Vec<u8>, row: &Row) {
        self.0.insert(pos, Some(row.encode()));
    }

    /// A node that is written at a position wins over one that left it,
    /// whichever is recorded first.
    fn delete(&mut self, pos: Vec<u8>) { self.0.entry(pos).or_insert(None); }

    fn absorb(&mut self, other: W) {
        for (pos, row) in other.0 {
            match row {
                Some(r) => {
                    self.0.insert(pos, Some(r));
                }
                None => self.delete(pos),
            }
        }
    }
}

/// The new state of the subtree at the position it was asked about.
enum Sub {
    Empty,
    /// Unchanged, and still at that position: the parent keeps its hash.
    Same(Child),
    Node(NewNode),
}

/// A node whose final position its parent decides.
struct NewNode {
    /// Compressed path from the position it was asked about.
    path: Vec<u8>,
    node_merkle: MerkleHash,
    /// Its row, `path` not yet set, when it has children.
    row: Option<Row>,
    /// Where its row was in the old version.
    old_pos: Option<Vec<u8>>,
}

fn prepend(nibbles: &[u8], sub: Sub) -> Sub {
    match sub {
        Sub::Node(mut n) => {
            let mut path = nibbles.to_vec();
            path.extend_from_slice(&n.path);
            n.path = path;
            Sub::Node(n)
        }
        Sub::Empty => Sub::Empty,
        Sub::Same(_) => unreachable!("an unchanged node does not move"),
    }
}

fn empty_subs() -> Vec<Sub> { (0..16).map(|_| Sub::Empty).collect() }

struct Ctx<'a, R, L> {
    rows: &'a R,
    leaves: &'a L,
    rows_read: AtomicU64,
    leaves_read: AtomicU64,
}

impl<'a, R: RowSource, L: LeafSource> Ctx<'a, R, L> {
    fn row(&self, pos: &[u8]) -> Result<Row> {
        self.rows_read.fetch_add(1, Ordering::Relaxed);
        self.rows
            .row(pos)?
            .ok_or_else(|| format!("missing snapshot row {:?}", pos))
    }

    fn leaf(&self, pos: &[u8]) -> Result<(Vec<u8>, Box<[u8]>)> {
        self.leaves_read.fetch_add(1, Ordering::Relaxed);
        self.leaves.leaf_under(pos)
    }

    /// The 16 children of the node `row`, whose compressed path ends at
    /// `end`, under `changes`, all of which are longer than `end`.
    fn children_subs(
        &self, end: &[u8], row: &Row, changes: &[Change], w: &mut W,
    ) -> Result<Vec<Sub>> {
        let ranges = by_nibble(changes, end.len());
        let slot = |j: usize, w: &mut W| {
            let (a, b) = ranges[j];
            self.merge_slot(
                &child_pos(end, j as u8),
                row.child(j as u8),
                &changes[a..b],
                w,
            )
        };
        if end.len() < PAR_DEPTH && changes.len() >= PAR_MIN_CHANGES {
            let results: Vec<Result<(Sub, W)>> = (0..16)
                .into_par_iter()
                .map(|j| {
                    let mut cw = W::default();
                    let sub = slot(j, &mut cw)?;
                    Ok((sub, cw))
                })
                .collect();
            let mut subs = Vec::with_capacity(16);
            for r in results {
                let (sub, cw) = r?;
                w.absorb(cw);
                subs.push(sub);
            }
            Ok(subs)
        } else {
            let mut subs = Vec::with_capacity(16);
            for j in 0..16 {
                subs.push(slot(j, w)?);
            }
            Ok(subs)
        }
    }

    /// The subtree at `pos`, which in the old version was `child`.
    fn merge_slot(
        &self, pos: &[u8], child: Option<Child>, changes: &[Change], w: &mut W,
    ) -> Result<Sub> {
        if changes.is_empty() {
            return Ok(child.map_or(Sub::Empty, Sub::Same));
        }
        match child {
            None => {
                let entries = inserts(changes);
                Ok(self.build_fresh(pos, &entries, w))
            }
            Some(c) if !c.is_branch => {
                let (leaf_key, leaf_value) = self.leaf(pos)?;
                let mut entries: Vec<(&[u8], &[u8])> =
                    Vec::with_capacity(changes.len() + 1);
                let mut leaf_placed = false;
                for ch in changes {
                    if !leaf_placed && leaf_key.as_slice() < ch.key.as_slice() {
                        entries.push((&leaf_key, &leaf_value));
                        leaf_placed = true;
                    }
                    if ch.key == leaf_key {
                        leaf_placed = true;
                    }
                    if let Some(v) = ch.value {
                        entries.push((&ch.key, v));
                    }
                }
                if !leaf_placed {
                    entries.push((&leaf_key, &leaf_value));
                }
                Ok(self.build_fresh(pos, &entries, w))
            }
            Some(_) => {
                let row = self.row(pos)?;
                self.merge_branch(pos, &row, pos.len(), 0, changes, w)
            }
        }
    }

    /// The node `row`, which in the old version sits at depth `row_start`;
    /// `skip` nibbles of its compressed path are already behind `pos`.
    fn merge_branch(
        &self, pos: &[u8], row: &Row, row_start: usize, skip: usize,
        changes: &[Change], w: &mut W,
    ) -> Result<Sub> {
        let d = pos.len();
        let rest = &row.path[skip..];
        let (here, below) = split_here(changes, d);
        if rest.is_empty() {
            let value = match here {
                Some(c) => c.value.map(Box::from),
                None => row.value.clone(),
            };
            let subs = self.children_subs(pos, row, below, w)?;
            return self.finish(
                pos,
                value,
                subs,
                Some(pos[..row_start].to_vec()),
                w,
            );
        }
        let r = rest[0];
        let lo = below.partition_point(|c| c.key[d] < r);
        let hi = below.partition_point(|c| c.key[d] <= r);
        let leaving = |cs: &[Change]| cs.iter().any(|c| c.value.is_some());
        // Deletes of keys that leave the compressed path delete nothing.
        let splits = here.map_or(false, |c| c.value.is_some())
            || leaving(&below[..lo])
            || leaving(&below[hi..]);
        let inner = self.merge_branch(
            &child_pos(pos, r),
            row,
            row_start,
            skip + 1,
            &below[lo..hi],
            w,
        )?;
        if !splits {
            return Ok(prepend(&[r], inner));
        }
        let mut subs = empty_subs();
        subs[r as usize] = inner;
        for (j, (a, b)) in by_nibble(below, d).into_iter().enumerate() {
            if j != r as usize {
                let entries = inserts(&below[a..b]);
                subs[j] =
                    self.build_fresh(&child_pos(pos, j as u8), &entries, w);
            }
        }
        let value = here.and_then(|c| c.value.map(Box::from));
        self.finish(pos, value, subs, None, w)
    }

    /// The trie of `entries`, all under `pos`, none of which was there
    /// before.
    fn build_fresh(
        &self, pos: &[u8], entries: &[(&[u8], &[u8])], w: &mut W,
    ) -> Sub {
        let d = pos.len();
        match entries {
            [] => Sub::Empty,
            [(k, v)] => Sub::Node(NewNode {
                path: k[d..].to_vec(),
                node_merkle: leaf_merkle(v),
                row: None,
                old_pos: None,
            }),
            [(first, first_value), .., (last, _)] => {
                let e = d + common_prefix_len(&first[d..], &last[d..]);
                let end = &first[..e];
                let (value, rest) = if first.len() == e {
                    (Some(Box::from(*first_value)), &entries[1..])
                } else {
                    (None, entries)
                };
                let mut subs = empty_subs();
                let mut at = 0;
                while at < rest.len() {
                    let j = rest[at].0[e];
                    let n = rest[at..].partition_point(|(k, _)| k[e] == j);
                    subs[j as usize] = self.build_fresh(
                        &child_pos(end, j),
                        &rest[at..at + n],
                        w,
                    );
                    at += n;
                }
                // Two or more entries diverge at `e`, or one ends there:
                // nothing folds, so nothing needs reading.
                let node = self
                    .finish(end, value, subs, None, w)
                    .expect("a fresh node does not fold");
                prepend(&first[d..e], node)
            }
        }
    }

    /// The node whose compressed path ends at `end`, given its value and
    /// its children; `old_pos` is where its row was in the old version.
    fn finish(
        &self, end: &[u8], value: Option<Box<[u8]>>, mut subs: Vec<Sub>,
        old_pos: Option<Vec<u8>>, w: &mut W,
    ) -> Result<Sub> {
        let live: Vec<usize> = (0..16)
            .filter(|&j| !matches!(subs[j], Sub::Empty))
            .collect();
        if value.is_none() && live.len() <= 1 {
            if let Some(op) = old_pos {
                w.delete(op);
            }
            let Some(&j) = live.first() else {
                return Ok(Sub::Empty);
            };
            let sub = std::mem::replace(&mut subs[j], Sub::Empty);
            let n = self.resolve(&child_pos(end, j as u8), sub)?;
            return Ok(prepend(&[j as u8], Sub::Node(n)));
        }
        let mut row = Row {
            path: vec![],
            value,
            children: NULL_CHILDREN,
            branch_mask: 0,
        };
        for (j, sub) in subs.into_iter().enumerate() {
            if let Some(c) = self.place(child_pos(end, j as u8), sub, w) {
                set_child(&mut row, j, c);
            }
        }
        let node_merkle = row.node_merkle();
        let has_children = !live.is_empty();
        Ok(Sub::Node(NewNode {
            path: vec![],
            node_merkle,
            row: has_children.then_some(row),
            old_pos,
        }))
    }

    /// Make `sub`, which was asked about at `pos`, movable: read back an
    /// unchanged node.
    fn resolve(&self, pos: &[u8], sub: Sub) -> Result<NewNode> {
        match sub {
            Sub::Node(n) => Ok(n),
            Sub::Same(c) if c.is_branch => {
                let row = self.row(pos)?;
                Ok(NewNode {
                    path: row.path.clone(),
                    node_merkle: row.node_merkle(),
                    row: Some(row),
                    old_pos: Some(pos.to_vec()),
                })
            }
            Sub::Same(_) => {
                let (key, value) = self.leaf(pos)?;
                Ok(NewNode {
                    path: key[pos.len()..].to_vec(),
                    node_merkle: leaf_merkle(&value),
                    row: None,
                    old_pos: None,
                })
            }
            Sub::Empty => unreachable!("only a live child is resolved"),
        }
    }

    /// Put `sub` at `pos` for good: record its row and answer what its
    /// parent stores.
    fn place(&self, pos: Vec<u8>, sub: Sub, w: &mut W) -> Option<Child> {
        match sub {
            Sub::Empty => None,
            Sub::Same(c) => Some(c),
            Sub::Node(n) => {
                let merkle = path_merkle(&n.path, pos.len(), &n.node_merkle);
                let is_branch = n.row.is_some();
                if let Some(op) = n.old_pos {
                    if !is_branch || op != pos {
                        w.delete(op);
                    }
                }
                if let Some(mut row) = n.row {
                    row.path = n.path;
                    w.put(pos, &row);
                }
                Some(Child { merkle, is_branch })
            }
        }
    }
}

fn inserts<'c>(changes: &'c [Change]) -> Vec<(&'c [u8], &'c [u8])> {
    changes
        .iter()
        .filter_map(|c| c.value.map(|v| (c.key.as_slice(), v)))
        .collect()
}
