// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! An in-memory, copy-on-write trie.
//!
//! Nodes are immutable once shared. A [`TrieVersion`] is a root pointer:
//! cloning it is free, and changing the clone copies only the nodes on the
//! paths it changes (`Arc::make_mut`), so sibling versions — epochs of
//! different forks inside one period — share everything else. A node created
//! by the current batch of changes is not shared yet and is changed in place.
//!
//! Each node caches its merkle; a node changed or copied starts with an empty
//! cache, so computing a root hashes only the nodes the changes touched.
//!
//! Values are byte strings, the empty one being a tombstone, which hashes
//! differently from no value at all.
//!
//! Shape: the root has no compressed path; every other node carries the
//! longest path its subtree shares, so the trie of a key set is unique.

use crate::{
    merkle::{node_merkle, path_merkle, ChildrenMerkles, NULL_CHILDREN},
    nibbles::{key_to_nibbles, nibbles_to_key, NibblePath},
};
use primitives::{MerkleHash, MERKLE_NULL_NODE};
use std::{
    collections::HashSet,
    sync::{Arc, OnceLock},
};

pub struct Node {
    /// The compressed path leading into this node; empty for the root.
    path: NibblePath,
    value: Option<Box<[u8]>>,
    /// Bit `i` is set when child `i` exists; `children` holds the existing
    /// ones in nibble order.
    mask: u16,
    children: Box<[Arc<Node>]>,
    /// The path merkle, which is what the parent stores; for the root, which
    /// has no path, the node merkle.
    merkle: OnceLock<MerkleHash>,
}

impl Clone for Node {
    /// Cloning is how a shared node is copied before a change, so the copy
    /// starts without a cached merkle.
    fn clone(&self) -> Self {
        Self {
            path: self.path.clone(),
            value: self.value.clone(),
            mask: self.mask,
            children: self.children.clone(),
            merkle: OnceLock::new(),
        }
    }
}

impl Node {
    fn new(path: &[u8], value: Option<Box<[u8]>>) -> Self {
        Self {
            path: NibblePath::from_nibbles(path),
            value,
            mask: 0,
            children: Box::new([]),
            merkle: OnceLock::new(),
        }
    }

    /// `Ok(i)` when child `nibble` exists at `children[i]`, else `Err(i)`
    /// where it would be inserted.
    fn child_pos(&self, nibble: u8) -> Result<usize, usize> {
        let below = (self.mask & ((1u16 << nibble) - 1)).count_ones() as usize;
        if self.mask & (1 << nibble) != 0 {
            Ok(below)
        } else {
            Err(below)
        }
    }

    fn child(&self, nibble: u8) -> Option<&Arc<Node>> {
        self.child_pos(nibble).ok().map(|i| &self.children[i])
    }

    fn add_child(&mut self, nibble: u8, child: Arc<Node>) {
        let pos = self.child_pos(nibble).unwrap_err();
        let mut v = std::mem::take(&mut self.children).into_vec();
        v.insert(pos, child);
        self.children = v.into_boxed_slice();
        self.mask |= 1 << nibble;
    }

    fn remove_child(&mut self, nibble: u8) {
        let pos = self.child_pos(nibble).unwrap();
        let mut v = std::mem::take(&mut self.children).into_vec();
        v.remove(pos);
        self.children = v.into_boxed_slice();
        self.mask &= !(1 << nibble);
    }

    fn child_nibbles(&self) -> impl Iterator<Item = u8> + '_ {
        (0..16u8).filter(move |n| self.mask & (1 << n) != 0)
    }

    /// The node merkle; `depth` is where this node's path starts.
    fn node_merkle(&self, depth: usize) -> MerkleHash {
        let child_depth = depth + self.path.len() + 1;
        let mut table = NULL_CHILDREN;
        for (nibble, child) in self.child_nibbles().zip(self.children.iter()) {
            table[nibble as usize] = child.cached_merkle(child_depth, false);
        }
        node_merkle(&table, self.value.as_deref())
    }

    fn children_merkles(&self, depth: usize) -> ChildrenMerkles {
        let child_depth = depth + self.path.len() + 1;
        let mut table = NULL_CHILDREN;
        for (nibble, child) in self.child_nibbles().zip(self.children.iter()) {
            table[nibble as usize] = child.cached_merkle(child_depth, false);
        }
        table
    }

    fn cached_merkle(&self, depth: usize, is_root: bool) -> MerkleHash {
        *self.merkle.get_or_init(|| {
            let core = self.node_merkle(depth);
            if is_root {
                core
            } else {
                path_merkle(&self.path.to_nibbles(), depth, &core)
            }
        })
    }

    fn heap_size(&self) -> usize {
        self.path.heap_size()
            + self.value.as_ref().map_or(0, |v| v.len())
            + self.children.len() * std::mem::size_of::<Arc<Node>>()
    }
}

/// Insert below `slot`; `key` starts where the slot's node path starts.
fn insert(slot: &mut Arc<Node>, key: &[u8], value: Box<[u8]>) {
    let node = Arc::make_mut(slot);
    node.merkle = OnceLock::new();
    let cp = node.path.common_prefix_len(key);
    if cp < node.path.len() {
        // The key leaves this node's path halfway: a branch takes over the
        // shared part and the old node moves one level down.
        let old_path = node.path.to_nibbles();
        let mut moved =
            std::mem::replace(node, Node::new(&old_path[..cp], None));
        moved.path = NibblePath::from_nibbles(&old_path[cp + 1..]);
        moved.merkle = OnceLock::new();
        node.add_child(old_path[cp], Arc::new(moved));
        if key.len() == cp {
            node.value = Some(value);
        } else {
            node.add_child(
                key[cp],
                Arc::new(Node::new(&key[cp + 1..], Some(value))),
            );
        }
        return;
    }
    let rest = &key[cp..];
    if rest.is_empty() {
        node.value = Some(value);
        return;
    }
    match node.child_pos(rest[0]) {
        Ok(i) => insert(&mut node.children[i], &rest[1..], value),
        Err(_) => node
            .add_child(rest[0], Arc::new(Node::new(&rest[1..], Some(value)))),
    }
}

/// Remove a key known to be present below `slot`. Answers whether the
/// slot's node is left empty and must be dropped by the parent.
fn remove_present(slot: &mut Arc<Node>, key: &[u8], is_root: bool) -> bool {
    let node = Arc::make_mut(slot);
    node.merkle = OnceLock::new();
    let rest = &key[node.path.len()..];
    if rest.is_empty() {
        node.value = None;
    } else {
        let i = node.child_pos(rest[0]).unwrap();
        if remove_present(&mut node.children[i], &rest[1..], false) {
            node.remove_child(rest[0]);
        }
    }
    if is_root {
        return node.value.is_none() && node.children.is_empty();
    }
    if node.value.is_none() {
        match node.children.len() {
            0 => return true,
            1 => {
                // A non-root node with no value and one child is not a
                // branch: fold the child into it.
                let nibble = node.mask.trailing_zeros() as u8;
                let child = node.children[0].clone();
                let mut path = node.path.to_nibbles();
                path.push(nibble);
                path.extend(child.path.to_nibbles());
                let mut merged = (*child).clone();
                merged.path = NibblePath::from_nibbles(&path);
                *node = merged;
            }
            _ => {}
        }
    }
    false
}

/// One node on the path a proof walks, as a proof needs it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProofNode {
    /// The compressed path as nibbles.
    pub compressed_path: Vec<u8>,
    /// Depth of the first nibble of the compressed path.
    pub path_start_depth: usize,
    pub children: ChildrenMerkles,
    pub value: Option<Box<[u8]>>,
    /// What the parent stores for this node: the path merkle, or for the
    /// root its node merkle.
    pub merkle: MerkleHash,
}

/// The node whose full path is exactly a given key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExactNode<'a> {
    /// The node merkle, without the compressed path.
    pub node_merkle: MerkleHash,
    pub value: Option<&'a [u8]>,
}

/// One version of a trie.
#[derive(Clone, Default)]
pub struct TrieVersion {
    root: Option<Arc<Node>>,
}

impl TrieVersion {
    pub fn new() -> Self { Self::default() }

    pub fn is_empty(&self) -> bool { self.root.is_none() }

    /// Set `key` to `value`; an empty value stores a tombstone.
    pub fn insert(&mut self, key: &[u8], value: Box<[u8]>) {
        let nibbles = key_to_nibbles(key);
        let root = self
            .root
            .get_or_insert_with(|| Arc::new(Node::new(&[], None)));
        insert(root, &nibbles, value);
    }

    /// Remove `key` altogether (not a tombstone). Answers whether it was
    /// there. The delta and intermediate tries never remove; the snapshot
    /// trie does.
    pub fn remove(&mut self, key: &[u8]) -> bool {
        if self.get(key).is_none() {
            return false;
        }
        let nibbles = key_to_nibbles(key);
        let root = self.root.as_mut().unwrap();
        if remove_present(root, &nibbles, true) {
            self.root = None;
        }
        true
    }

    /// The stored value: `Some(&[])` is a tombstone.
    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        let node = self.find_exact(&key_to_nibbles(key))?.0;
        node.value.as_deref()
    }

    pub fn merkle_root(&self) -> MerkleHash {
        match &self.root {
            None => MERKLE_NULL_NODE,
            Some(root) => root.cached_merkle(0, true),
        }
    }

    /// Every stored entry whose key starts with `prefix`, tombstones
    /// included, in key order.
    pub fn iter_prefix(&self, prefix: &[u8]) -> Vec<(Vec<u8>, Box<[u8]>)> {
        let mut out = Vec::new();
        let Some(mut node) = self.root.as_ref() else {
            return out;
        };
        let p = key_to_nibbles(prefix);
        let mut consumed: Vec<u8> = Vec::new();
        loop {
            let rest = &p[consumed.len()..];
            let cp = node.path.common_prefix_len(rest);
            if cp == rest.len() {
                consumed.extend(node.path.to_nibbles());
                collect(node, &mut consumed, &mut out);
                return out;
            }
            if cp < node.path.len() {
                return out;
            }
            consumed.extend(node.path.to_nibbles());
            let nibble = p[consumed.len()];
            match node.child(nibble) {
                None => return out,
                Some(child) => {
                    consumed.push(nibble);
                    node = child;
                }
            }
        }
    }

    /// The node whose full path is exactly `key`, if any.
    pub fn exact_node(&self, key: &[u8]) -> Option<ExactNode<'_>> {
        let (node, depth) = self.find_exact(&key_to_nibbles(key))?;
        Some(ExactNode {
            node_merkle: node.node_merkle(depth),
            value: node.value.as_deref(),
        })
    }

    /// The nodes from the root down along `key`, ending where the key is
    /// found, where it leaves a compressed path, or where the child it needs
    /// is missing.
    pub fn proof(&self, key: &[u8]) -> Vec<ProofNode> {
        let mut out = Vec::new();
        let Some(mut node) = self.root.as_ref() else {
            return out;
        };
        let k = key_to_nibbles(key);
        let mut depth = 0;
        let mut is_root = true;
        loop {
            out.push(ProofNode {
                compressed_path: node.path.to_nibbles(),
                path_start_depth: depth,
                children: node.children_merkles(depth),
                value: node.value.clone(),
                merkle: node.cached_merkle(depth, is_root),
            });
            let rest = &k[depth..];
            let cp = node.path.common_prefix_len(rest);
            if cp < node.path.len() || cp == rest.len() {
                return out;
            }
            depth += node.path.len();
            match node.child(k[depth]) {
                None => return out,
                Some(child) => {
                    node = child;
                    depth += 1;
                    is_root = false;
                }
            }
        }
    }

    /// Bytes of the nodes reachable from this version that `seen` does not
    /// hold yet, which it then holds: summed over several versions, every
    /// node they share counts once.
    pub fn heap_size_unseen(&self, seen: &mut HashSet<*const Node>) -> usize {
        fn walk(n: &Arc<Node>, seen: &mut HashSet<*const Node>) -> usize {
            if !seen.insert(Arc::as_ptr(n)) {
                return 0;
            }
            // The two reference counts share the node's allocation.
            2 * std::mem::size_of::<usize>()
                + std::mem::size_of::<Node>()
                + n.heap_size()
                + n.children.iter().map(|c| walk(c, seen)).sum::<usize>()
        }
        self.root.as_ref().map_or(0, |r| walk(r, seen))
    }

    /// Bytes of the nodes reachable from this version, counting a shared
    /// node once per version that reaches it. Only for measurement.
    pub fn approx_heap_size(&self) -> usize {
        fn walk(n: &Node) -> usize {
            std::mem::size_of::<Node>()
                + n.heap_size()
                + n.children.iter().map(|c| walk(c)).sum::<usize>()
        }
        self.root.as_ref().map_or(0, |r| walk(r))
    }

    fn find_exact(&self, k: &[u8]) -> Option<(&Node, usize)> {
        let mut node = self.root.as_ref()?;
        let mut depth = 0;
        loop {
            let rest = &k[depth..];
            if node.path.common_prefix_len(rest) < node.path.len() {
                return None;
            }
            if rest.len() == node.path.len() {
                return Some((node, depth));
            }
            depth += node.path.len();
            node = node.child(k[depth])?;
            depth += 1;
        }
    }
}

/// Append every entry of `node`'s subtree; `full` is the full nibble path to
/// the end of `node`'s compressed path.
fn collect(
    node: &Node, full: &mut Vec<u8>, out: &mut Vec<(Vec<u8>, Box<[u8]>)>,
) {
    if let Some(v) = &node.value {
        out.push((nibbles_to_key(full), v.clone()));
    }
    for (nibble, child) in node.child_nibbles().zip(node.children.iter()) {
        let len = full.len();
        full.push(nibble);
        full.extend(child.path.to_nibbles());
        collect(child, full, out);
        full.truncate(len);
    }
}

#[cfg(test)]
mod tests;
