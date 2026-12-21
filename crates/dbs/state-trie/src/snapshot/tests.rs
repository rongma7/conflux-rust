// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

use super::*;
use crate::{oracle::trie_root, TrieVersion};
use cfx_types::H256;
use std::collections::{BTreeMap, BTreeSet};

type Map = BTreeMap<Vec<u8>, Vec<u8>>;
type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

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

/// Short keys over bytes that differ in the high nibble, the low nibble or
/// both, so paths split and merge at odd and even depths; now and then a
/// long key, to cross the 63-step mark of the path hash.
fn key(r: &mut Lcg) -> Vec<u8> {
    const BYTES: [u8; 5] = [0x00, 0x01, 0x10, 0x11, 0x22];
    let mut k = if r.below(20) == 0 {
        vec![0x77; 40]
    } else {
        vec![]
    };
    let len = 1 + r.below(4) as usize;
    k.extend((0..len).map(|_| BYTES[r.below(5) as usize]));
    k
}

fn value(r: &mut Lcg) -> Vec<u8> {
    (0..1 + r.below(3)).map(|_| r.next() as u8).collect()
}

fn random_map(r: &mut Lcg, n: usize) -> Map {
    (0..n).map(|_| (key(r), value(r))).collect()
}

struct MapRows<'a>(&'a Rows);

impl RowSource for MapRows<'_> {
    fn row(&self, pos: &[u8]) -> Result<Option<Row>> {
        self.0.get(pos).map(|r| Row::decode(r)).transpose()
    }
}

struct MapLeaves<'a>(&'a Map);

impl LeafSource for MapLeaves<'_> {
    fn leaf_under(&self, pos: &[u8]) -> Result<(Vec<u8>, Box<[u8]>)> {
        let mut lo: Vec<u8> = pos
            .chunks(2)
            .map(|p| p[0] << 4 | p.get(1).copied().unwrap_or(0))
            .collect();
        if pos.is_empty() {
            lo.clear();
        }
        let (k, v) = self
            .0
            .range(lo..)
            .next()
            .ok_or_else(|| format!("no leaf under {:?}", pos))?;
        let n = key_to_nibbles(k);
        if !n.starts_with(pos) {
            return Err(format!("no leaf under {:?}", pos));
        }
        Ok((n, v.clone().into_boxed_slice()))
    }
}

fn build_rows(map: &Map) -> (MerkleHash, Rows) {
    let mut rows = Rows::new();
    let mut b = Builder::new(|pos: &[u8], row: Vec<u8>| {
        assert!(
            rows.insert(pos.to_vec(), row).is_none(),
            "row written twice"
        );
        Ok(())
    });
    for (k, v) in map {
        b.push(k, v.clone().into_boxed_slice()).unwrap();
    }
    let parts = b.finish().unwrap();
    let root = parts
        .emit(|pos, row| {
            rows.insert(pos.to_vec(), row);
            Ok(())
        })
        .unwrap();
    (root, rows)
}

fn apply(rows: &mut Rows, writes: &merge::Writes) {
    for (pos, row) in writes {
        match row {
            Some(r) => rows.insert(pos.clone(), r.clone()),
            None => rows.remove(pos),
        };
    }
}

/// Every row reachable from the root of `src`.
fn reachable(src: &impl RowSource) -> Rows {
    fn walk(src: &impl RowSource, pos: &mut Vec<u8>, out: &mut Rows) {
        let row = src.row(pos).unwrap().expect("a branch child has a row");
        let mut end = pos.clone();
        end.extend_from_slice(&row.path);
        for j in 0..16u8 {
            if let Some(c) = row.child(j) {
                if c.is_branch {
                    let mut p = end.clone();
                    p.push(j);
                    walk(src, &mut p, out);
                }
            }
        }
        out.insert(pos.clone(), row.encode());
    }
    let mut out = Rows::new();
    if src.row(&[]).unwrap().is_some() {
        walk(src, &mut vec![], &mut out);
    }
    out
}

fn mem_trie(map: &Map) -> TrieVersion {
    let mut t = TrieVersion::new();
    for (k, v) in map {
        t.insert(k, v.clone().into_boxed_slice());
    }
    t
}

/// Proofs and exact nodes of `rows` match those of the in-memory trie of
/// the same keys, for every key and for keys that are not there.
fn check_reads(rows: &impl RowSource, map: &Map, r: &mut Lcg) {
    let t = mem_trie(map);
    let leaves = MapLeaves(map);
    let probes: Vec<Vec<u8>> =
        map.keys().cloned().chain((0..50).map(|_| key(r))).collect();
    for k in probes {
        assert_eq!(
            proof(rows, &leaves, &k).unwrap(),
            t.proof(&k),
            "proof of {:?}",
            k
        );
        let ours = exact_node(rows, &leaves, &k).unwrap();
        let theirs = t.exact_node(&k).map(|e| ExactNode {
            node_merkle: e.node_merkle,
            value: e.value.map(Box::from),
        });
        assert_eq!(ours, theirs, "exact node of {:?}", k);
    }
}

#[test]
fn row_roundtrip() {
    let mut r = Lcg(3);
    for path_len in [0usize, 1, 2, 7, 64] {
        let mut row = Row {
            path: (0..path_len).map(|_| r.below(16) as u8).collect(),
            value: None,
            children: crate::merkle::NULL_CHILDREN,
            branch_mask: 0,
        };
        for j in [0usize, 5, 15] {
            row.children[j] = keccak_hash::keccak([j as u8]);
        }
        row.branch_mask = 1 << 5;
        assert_eq!(Row::decode(&row.encode()).unwrap(), row);
        row.value = Some(Box::from(&b"xyz"[..]));
        assert_eq!(Row::decode(&row.encode()).unwrap(), row);
        row.value = Some(Box::from(&b""[..]));
        assert_eq!(Row::decode(&row.encode()).unwrap(), row);
    }
}

#[test]
fn build_matches_oracle_and_reads_match_mem_trie() {
    let mut r = Lcg(11);
    for n in [0usize, 1, 2, 3, 10, 60, 300] {
        for _ in 0..8 {
            let map = random_map(&mut r, n);
            let (root, rows) = build_rows(&map);
            assert_eq!(root, trie_root(&map));
            assert_eq!(super::root(&MapRows(&rows)).unwrap(), root);
            assert_eq!(reachable(&MapRows(&rows)), rows, "no stray rows");
            check_reads(&MapRows(&rows), &map, &mut r);
        }
    }
}

#[test]
fn build_in_parts_equals_one_build() {
    let mut r = Lcg(12);
    for _ in 0..20 {
        let map = random_map(&mut r, 200);
        let (root, rows) = build_rows(&map);
        let mut parts_rows = Rows::new();
        let mut parts = RootParts::empty();
        for first in 0..16u8 {
            let mut b = Builder::new(|pos: &[u8], row: Vec<u8>| {
                parts_rows.insert(pos.to_vec(), row);
                Ok(())
            });
            for (k, v) in map.iter().filter(|(k, _)| k[0] >> 4 == first) {
                b.push(k, v.clone().into_boxed_slice()).unwrap();
            }
            parts.absorb(&b.finish().unwrap());
        }
        let root2 = parts
            .emit(|pos, row| {
                parts_rows.insert(pos.to_vec(), row);
                Ok(())
            })
            .unwrap();
        assert_eq!(root2, root);
        assert_eq!(parts_rows, rows);
    }
}

fn random_changes(
    r: &mut Lcg, map: &Map, n: usize,
) -> Vec<(Vec<u8>, Option<Box<[u8]>>)> {
    let keys: Vec<&Vec<u8>> = map.keys().collect();
    let mut changes = BTreeMap::new();
    for _ in 0..n {
        let k = if !keys.is_empty() && r.below(2) == 0 {
            keys[r.below(keys.len() as u32) as usize].clone()
        } else {
            key(r)
        };
        // Deletes are common, so subtrees empty out and paths fold.
        let v = if r.below(5) < 2 {
            None
        } else {
            Some(value(r).into_boxed_slice())
        };
        changes.insert(k, v);
    }
    changes.into_iter().collect()
}

fn apply_to_map(map: &mut Map, changes: &[(Vec<u8>, Option<Box<[u8]>>)]) {
    for (k, v) in changes {
        match v {
            Some(v) => map.insert(k.clone(), v.to_vec()),
            None => map.remove(k),
        };
    }
}

#[test]
fn merge_matches_a_fresh_build() {
    let mut r = Lcg(21);
    for round in 0..300 {
        let mut map = random_map(&mut r, [0, 1, 5, 40, 200][round % 5]);
        let (_, mut rows) = build_rows(&map);
        for _ in 0..5 {
            let n = 1 + r.below(60) as usize;
            let changes = random_changes(&mut r, &map, n);
            let out =
                merge(&MapRows(&rows), &MapLeaves(&map), &changes).unwrap();
            apply_to_map(&mut map, &changes);
            apply(&mut rows, &out.writes);
            let (root, fresh) = build_rows(&map);
            assert_eq!(out.root, trie_root(&map));
            assert_eq!(out.root, root);
            assert_eq!(
                rows, fresh,
                "the merged row table equals a fresh build"
            );
        }
    }
}

#[test]
fn merge_in_parallel_matches_a_fresh_build() {
    // Enough changes for the top levels to split across threads.
    let mut r = Lcg(22);
    let mut map: Map = (0..3000u32)
        .map(|i| {
            (
                keccak_hash::keccak(i.to_be_bytes()).as_bytes()[..6].to_vec(),
                value(&mut r),
            )
        })
        .collect();
    let (_, mut rows) = build_rows(&map);
    for round in 0..4u32 {
        let mut changes = BTreeMap::new();
        let keys: Vec<Vec<u8>> = map.keys().cloned().collect();
        for i in 0..1500u32 {
            let k = if i % 3 == 0 {
                keccak_hash::keccak((round * 10000 + i + 5000).to_be_bytes())
                    .as_bytes()[..6]
                    .to_vec()
            } else {
                keys[r.below(keys.len() as u32) as usize].clone()
            };
            changes.insert(
                k,
                if i % 4 == 0 {
                    None
                } else {
                    Some(value(&mut r).into_boxed_slice())
                },
            );
        }
        let changes: Vec<_> = changes.into_iter().collect();
        let out = merge(&MapRows(&rows), &MapLeaves(&map), &changes).unwrap();
        apply_to_map(&mut map, &changes);
        apply(&mut rows, &out.writes);
        let (root, fresh) = build_rows(&map);
        assert_eq!(out.root, root);
        assert_eq!(rows, fresh);
    }
}

fn id(n: u64) -> H256 { H256::from_low_u64_be(n) }

/// Every version the store holds reads back as a fresh build of its keys.
fn check_store(store: &SnapshotStore, maps: &BTreeMap<H256, Map>, r: &mut Lcg) {
    let ids: BTreeSet<H256> = store.version_ids().into_iter().collect();
    assert_eq!(ids, maps.keys().copied().collect());
    for (v, map) in maps {
        let (root, fresh) = build_rows(map);
        let view = store.view(v).unwrap();
        assert_eq!(store.root(v), Some(root));
        assert_eq!(super::root(&view).unwrap(), root);
        assert_eq!(reachable(&view), fresh, "rows of version {:?}", v);
        check_reads(&view, map, r);
    }
}

#[test]
fn store_keeps_versions_across_merges_forks_and_drops() {
    let dir = tempfile::tempdir().unwrap();
    let mut r = Lcg(31);
    for trial in 0..6u64 {
        let path = dir.path().join(format!("t{}", trial));
        let mut store = SnapshotStore::open(&path, 8 << 20).unwrap();
        let mut maps: BTreeMap<H256, Map> = BTreeMap::new();
        let genesis = random_map(&mut r, 150);
        {
            let mut w = store.bulk_writer().unwrap();
            let mut b =
                Builder::new(|pos: &[u8], row: Vec<u8>| w.put(pos, row));
            for (k, v) in &genesis {
                b.push(k, v.clone().into_boxed_slice()).unwrap();
            }
            let parts = b.finish().unwrap();
            drop(w);
            store.finish_bulk(id(1), parts).unwrap();
        }
        maps.insert(id(1), genesis);
        check_store(&store, &maps, &mut r);
        let mut next_id = 2u64;
        for step in 0..30 {
            let live: Vec<H256> = maps.keys().copied().collect();
            let action = r.below(10);
            if action < 6 || live.len() == 1 {
                // Mostly on the base, sometimes a fork off another version.
                let parent = if r.below(3) == 0 {
                    live[r.below(live.len() as u32) as usize]
                } else {
                    store.base().unwrap()
                };
                let pmap = maps[&parent].clone();
                let n = 1 + r.below(40) as usize;
                let changes = random_changes(&mut r, &pmap, n);
                let report = store
                    .merge(&parent, id(next_id), &changes, &MapLeaves(&pmap))
                    .unwrap();
                let mut m = pmap;
                apply_to_map(&mut m, &changes);
                assert_eq!(report.root, trie_root(&m));
                maps.insert(id(next_id), m);
                next_id += 1;
            } else {
                let victim = live[r.below(live.len() as u32) as usize];
                store.drop_version(&victim).unwrap();
                maps.remove(&victim);
            }
            if step % 7 == 6 {
                drop(store);
                store = SnapshotStore::open(&path, 8 << 20).unwrap();
            }
            check_store(&store, &maps, &mut r);
        }
    }
}

/// Leaves that fail from the `n`th read on, to cut a merge short.
struct FailingLeaves<'a> {
    inner: MapLeaves<'a>,
    left: std::sync::atomic::AtomicI64,
}

impl LeafSource for FailingLeaves<'_> {
    fn leaf_under(&self, pos: &[u8]) -> Result<(Vec<u8>, Box<[u8]>)> {
        use std::sync::atomic::Ordering;
        if self.left.fetch_sub(1, Ordering::SeqCst) <= 0 {
            return Err("cut".into());
        }
        self.inner.leaf_under(pos)
    }
}

/// A merge that fails halfway, on the base or not, changes no version:
/// while the store stays open (its rows taken back out at once, or left as
/// a crash would leave them) and once it is opened again; and it leaves no
/// rows behind.
#[test]
fn a_cut_merge_changes_no_version() {
    let dir = tempfile::tempdir().unwrap();
    let mut r = Lcg(57);
    let (mut cut, mut cut_on_base, mut cut_fork) = (0, 0, 0);
    for trial in 0..12u64 {
        let leave = trial % 2 == 1;
        let path = dir.path().join(format!("t{}", trial));
        let mut store = SnapshotStore::open(&path, 8 << 20).unwrap();
        store
            .leave_cut_merges
            .store(leave, std::sync::atomic::Ordering::Relaxed);
        let mut maps: BTreeMap<H256, Map> = BTreeMap::new();
        let genesis = random_map(&mut r, 400);
        {
            let mut w = store.bulk_writer().unwrap();
            let mut b =
                Builder::new(|pos: &[u8], row: Vec<u8>| w.put(pos, row));
            for (k, v) in &genesis {
                b.push(k, v.clone().into_boxed_slice()).unwrap();
            }
            let parts = b.finish().unwrap();
            drop(w);
            store.finish_bulk(id(1), parts).unwrap();
        }
        maps.insert(id(1), genesis);
        let mut next_id = 2u64;
        for _ in 0..25 {
            let live: Vec<H256> = maps.keys().copied().collect();
            if r.below(6) == 0 && live.len() > 1 {
                let victim = live[r.below(live.len() as u32) as usize];
                store.drop_version(&victim).unwrap();
                maps.remove(&victim);
                continue;
            }
            // Half on the base, half forks off another version if any.
            let base = store.base().unwrap();
            let others: Vec<H256> =
                live.iter().copied().filter(|v| *v != base).collect();
            let parent = if r.below(2) == 0 && !others.is_empty() {
                others[r.below(others.len() as u32) as usize]
            } else {
                base
            };
            let pmap = maps[&parent].clone();
            let n = 20 + r.below(80) as usize;
            let changes = random_changes(&mut r, &pmap, n);
            // Cut about half of the merges, at a random leaf read.
            let left = match r.below(2) {
                0 => i64::MAX,
                _ => r.below(16) as i64,
            };
            let leaves = FailingLeaves {
                inner: MapLeaves(&pmap),
                left: left.into(),
            };
            match store.merge(&parent, id(next_id), &changes, &leaves) {
                Ok(report) => {
                    let mut m = pmap;
                    apply_to_map(&mut m, &changes);
                    assert_eq!(report.root, trie_root(&m));
                    maps.insert(id(next_id), m);
                    next_id += 1;
                }
                Err(_) => {
                    cut += 1;
                    check_store(&store, &maps, &mut r);
                    if leave {
                        match store.leftovers().1 {
                            Some((true, false)) => cut_on_base += 1,
                            Some((false, true)) => cut_fork += 1,
                            None => {}
                            other => panic!("pending record {:?}", other),
                        }
                        drop(store);
                        store = SnapshotStore::open(&path, 8 << 20).unwrap();
                        store
                            .leave_cut_merges
                            .store(leave, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            }
            check_store(&store, &maps, &mut r);
            let (vids, pending) = store.leftovers();
            assert!(pending.is_none(), "a merge record is left");
            assert!(
                vids.is_subset(&store.layer_vids()),
                "layer rows of versions that are not layers: {:?} vs {:?}",
                vids,
                store.layer_vids()
            );
        }
    }
    // Left as a crash leaves them, with rows written: on the base and not.
    assert!(
        cut > 20 && cut_on_base > 5 && cut_fork > 5,
        "cut {} merges, {} on the base, {} forks, after writing rows",
        cut,
        cut_on_base,
        cut_fork
    );
}

/// Dropping the base folds its heir's layer into the base in batches: one
/// cut after any batch changes no version, while the store stays open (the
/// fold taken back at once, or left as a crash would leave it) and once it
/// is opened again; the drop then goes through.
#[test]
fn a_cut_fold_changes_no_version() {
    use std::sync::atomic::Ordering::Relaxed;
    let dir = tempfile::tempdir().unwrap();
    let mut r = Lcg(83);
    let mut cut = 0;
    for trial in 0..16u64 {
        let leave = trial % 2 == 1;
        let path = dir.path().join(format!("t{}", trial));
        let mut store = SnapshotStore::open(&path, 8 << 20).unwrap();
        let mut maps: BTreeMap<H256, Map> = BTreeMap::new();
        let genesis = random_map(&mut r, 300);
        {
            let mut w = store.bulk_writer().unwrap();
            let mut b =
                Builder::new(|pos: &[u8], row: Vec<u8>| w.put(pos, row));
            for (k, v) in &genesis {
                b.push(k, v.clone().into_boxed_slice()).unwrap();
            }
            let parts = b.finish().unwrap();
            drop(w);
            store.finish_bulk(id(1), parts).unwrap();
        }
        maps.insert(id(1), genesis);
        // Versions on the base and forks off them, so that the base has
        // several children when it is dropped.
        for next_id in 2..8u64 {
            let live: Vec<H256> = maps.keys().copied().collect();
            let parent = live[r.below(live.len() as u32) as usize];
            let pmap = maps[&parent].clone();
            let n = 30 + r.below(60) as usize;
            let changes = random_changes(&mut r, &pmap, n);
            store
                .merge(&parent, id(next_id), &changes, &MapLeaves(&pmap))
                .unwrap();
            let mut m = pmap;
            apply_to_map(&mut m, &changes);
            maps.insert(id(next_id), m);
        }
        while maps.len() > 1 {
            let base = store.base().unwrap();
            let has_child = maps.len() > 1;
            if has_child && r.below(2) == 0 {
                store.leave_cut_merges.store(leave, Relaxed);
                store.cut_folds_after.store(r.below(6) as usize, Relaxed);
                if store.drop_version(&base).is_err() {
                    cut += 1;
                    check_store(&store, &maps, &mut r);
                    if leave {
                        drop(store);
                        store = SnapshotStore::open(&path, 8 << 20).unwrap();
                    }
                    check_store(&store, &maps, &mut r);
                    assert!(store.leftovers().1.is_none());
                    store.cut_folds_after.store(usize::MAX, Relaxed);
                    store.leave_cut_merges.store(false, Relaxed);
                    continue;
                }
                store.cut_folds_after.store(usize::MAX, Relaxed);
                store.leave_cut_merges.store(false, Relaxed);
            } else {
                store.drop_version(&base).unwrap();
            }
            maps.remove(&base);
            check_store(&store, &maps, &mut r);
            let (vids, pending) = store.leftovers();
            assert!(pending.is_none());
            assert!(vids.is_subset(&store.layer_vids()));
        }
    }
    assert!(cut > 15, "only {} folds were cut", cut);
}
