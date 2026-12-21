// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

use super::*;
use crate::{
    merkle::{node_merkle, path_merkle},
    oracle::trie_root,
};
use std::collections::BTreeMap;

struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u32 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) as u32
    }

    fn below(&mut self, n: u32) -> u32 { self.next() % n }
}

/// Keys over a tiny alphabet so prefixes collide and paths split and merge.
fn small_key(r: &mut Lcg) -> Vec<u8> {
    let len = r.below(5) as usize;
    (0..len).map(|_| (r.below(3) as u8) * 0x11).collect()
}

fn value(r: &mut Lcg) -> Vec<u8> {
    // One in four is empty: a tombstone.
    match r.below(4) {
        0 => vec![],
        _ => (0..1 + r.below(3)).map(|_| r.next() as u8).collect(),
    }
}

fn check_against_map(t: &TrieVersion, map: &BTreeMap<Vec<u8>, Vec<u8>>) {
    assert_eq!(t.merkle_root(), trie_root(map));
    assert_eq!(t.is_empty(), map.is_empty());
}

#[test]
fn every_op_matches_oracle() {
    let mut r = Lcg(1);
    let mut t = TrieVersion::new();
    let mut map = BTreeMap::new();
    for _ in 0..6000 {
        let k = small_key(&mut r);
        if r.below(3) == 0 {
            assert_eq!(t.remove(&k), map.remove(&k).is_some());
        } else {
            let v = value(&mut r);
            t.insert(&k, v.clone().into_boxed_slice());
            map.insert(k.clone(), v);
        }
        check_against_map(&t, &map);
        for (k, v) in &map {
            assert_eq!(t.get(k), Some(v.as_slice()));
        }
    }
}

#[test]
fn batched_ops_match_oracle() {
    // Several changes between two root computations, as in one epoch.
    let mut r = Lcg(2);
    let mut t = TrieVersion::new();
    let mut map = BTreeMap::new();
    for _ in 0..400 {
        for _ in 0..1 + r.below(20) {
            let k = small_key(&mut r);
            if r.below(4) == 0 {
                t.remove(&k);
                map.remove(&k);
            } else {
                let v = value(&mut r);
                t.insert(&k, v.clone().into_boxed_slice());
                map.insert(k, v);
            }
        }
        check_against_map(&t, &map);
    }
}

#[test]
fn wide_keys_match_oracle() {
    // Real key shapes: 20-byte accounts, 32-byte padded account parts and
    // long storage keys sharing them.
    let mut r = Lcg(3);
    let accounts: Vec<Vec<u8>> = (0..40)
        .map(|i| {
            let len = if i % 2 == 0 { 20 } else { 32 };
            (0..len).map(|_| r.next() as u8).collect()
        })
        .collect();
    let mut t = TrieVersion::new();
    let mut map = BTreeMap::new();
    for i in 0..3000 {
        let mut k = accounts[r.below(40) as usize].clone();
        match r.below(3) {
            0 => {}
            1 => k.extend_from_slice(b"data"),
            _ => {
                k.extend_from_slice(b"data");
                k.extend((0..64).map(|_| r.next() as u8));
            }
        }
        let v = value(&mut r);
        t.insert(&k, v.clone().into_boxed_slice());
        map.insert(k, v);
        if i % 50 == 0 {
            check_against_map(&t, &map);
        }
    }
    check_against_map(&t, &map);
}

#[test]
fn long_paths_cross_the_63_step_mark() {
    // Two keys sharing 100 bytes: a compressed path of 199 nibbles.
    let mut map = BTreeMap::new();
    let mut t = TrieVersion::new();
    for last in [1u8, 2] {
        let mut k = vec![7u8; 100];
        k.push(last);
        t.insert(&k, Box::new([last]));
        map.insert(k, vec![last]);
    }
    check_against_map(&t, &map);
}

#[test]
fn versions_do_not_see_each_other() {
    let mut r = Lcg(4);
    let mut base = TrieVersion::new();
    let mut base_map = BTreeMap::new();
    for _ in 0..500 {
        let k = small_key(&mut r);
        let v = value(&mut r);
        base.insert(&k, v.clone().into_boxed_slice());
        base_map.insert(k, v);
    }
    let base_root = base.merkle_root();

    // Two forks off the same base.
    let mut forks = vec![];
    for _ in 0..2 {
        let mut t = base.clone();
        let mut map = base_map.clone();
        for _ in 0..100 {
            let k = small_key(&mut r);
            if r.below(3) == 0 {
                t.remove(&k);
                map.remove(&k);
            } else {
                let v = value(&mut r);
                t.insert(&k, v.clone().into_boxed_slice());
                map.insert(k, v);
            }
        }
        forks.push((t, map));
    }
    assert_eq!(base.merkle_root(), base_root);
    check_against_map(&base, &base_map);
    for (t, map) in &forks {
        check_against_map(t, map);
    }
    // Dropping the base leaves the forks intact.
    drop(base);
    for (t, map) in &forks {
        check_against_map(t, map);
    }
}

/// Versions that share nodes count them once; one that shares all of
/// them adds nothing.
#[test]
fn heap_size_counts_shared_nodes_once() {
    let mut r = Lcg(5);
    let mut base = TrieVersion::new();
    for _ in 0..500 {
        base.insert(&small_key(&mut r), value(&mut r).into_boxed_slice());
    }
    let mut fork = base.clone();
    for _ in 0..20 {
        fork.insert(&small_key(&mut r), value(&mut r).into_boxed_slice());
    }
    let alone = |t: &TrieVersion| t.heap_size_unseen(&mut HashSet::new());
    let mut seen = HashSet::new();
    let base_size = base.heap_size_unseen(&mut seen);
    assert_eq!(base_size, alone(&base));
    assert_eq!(base.clone().heap_size_unseen(&mut seen), 0);
    let fork_extra = fork.heap_size_unseen(&mut seen);
    assert!(fork_extra > 0, "the fork has nodes of its own");
    assert!(
        fork_extra < alone(&fork),
        "the fork's shared nodes were counted again"
    );
    assert!(alone(&fork) > base_size / 2);
}

#[test]
fn iter_prefix_matches_map() {
    let mut r = Lcg(5);
    let mut t = TrieVersion::new();
    let mut map = BTreeMap::new();
    for _ in 0..800 {
        let k = small_key(&mut r);
        let v = value(&mut r);
        t.insert(&k, v.clone().into_boxed_slice());
        map.insert(k, v);
    }
    for _ in 0..300 {
        let p = small_key(&mut r);
        let expect: Vec<(Vec<u8>, Box<[u8]>)> = map
            .iter()
            .filter(|(k, _)| k.starts_with(&p))
            .map(|(k, v)| (k.clone(), v.clone().into_boxed_slice()))
            .collect();
        assert_eq!(t.iter_prefix(&p), expect, "prefix {:?}", p);
    }
}

/// Recompute every proof node's merkle from its contents and check the chain
/// up to the root.
fn check_proof(t: &TrieVersion, key: &[u8]) {
    let proof = t.proof(key);
    if t.is_empty() {
        assert!(proof.is_empty());
        return;
    }
    assert_eq!(proof[0].merkle, t.merkle_root());
    let k = key_to_nibbles(key);
    for (i, n) in proof.iter().enumerate() {
        let core = node_merkle(&n.children, n.value.as_deref());
        let expect = if i == 0 {
            core
        } else {
            path_merkle(&n.compressed_path, n.path_start_depth, &core)
        };
        assert_eq!(n.merkle, expect);
        if i + 1 < proof.len() {
            let child = &proof[i + 1];
            let nibble = k[child.path_start_depth - 1];
            assert_eq!(n.children[nibble as usize], child.merkle);
        }
    }
    // The walk ends on the key's node exactly when the key is stored.
    let last = proof.last().unwrap();
    let end = last.path_start_depth + last.compressed_path.len();
    let found = end == k.len()
        && k[last.path_start_depth..].starts_with(&last.compressed_path);
    assert_eq!(found && last.value.is_some(), t.get(key).is_some());
}

#[test]
fn proofs_and_exact_nodes_are_consistent() {
    let mut r = Lcg(6);
    let mut t = TrieVersion::new();
    let mut map = BTreeMap::new();
    for _ in 0..600 {
        let k = small_key(&mut r);
        let v = value(&mut r);
        t.insert(&k, v.clone().into_boxed_slice());
        map.insert(k, v);
    }
    for _ in 0..400 {
        let k = small_key(&mut r);
        check_proof(&t, &k);
        if let Some(n) = t.exact_node(&k) {
            let last = t.proof(&k).pop().unwrap();
            assert_eq!(
                n.node_merkle,
                node_merkle(&last.children, last.value.as_deref())
            );
            assert_eq!(n.value, map.get(&k).map(|v| v.as_slice()));
        }
    }
}

#[test]
fn tombstone_differs_from_absent() {
    let mut a = TrieVersion::new();
    a.insert(b"ab", Box::new([1]));
    let mut b = a.clone();
    b.insert(b"a", Box::new([]));
    assert_ne!(a.merkle_root(), b.merkle_root());
    assert_eq!(b.get(b"a"), Some(&[][..]));
    assert_eq!(a.get(b"a"), None);
}
