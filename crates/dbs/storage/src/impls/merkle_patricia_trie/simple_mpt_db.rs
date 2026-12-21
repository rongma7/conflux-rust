// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The node store of [`SimpleMpt`](super::simple_mpt::SimpleMpt): the trie
//! nodes in memory, keyed by their path, and the sorted key-value input the
//! merger builds a trie from.

pub fn mpt_node_path_to_db_key(path: &dyn CompressedPathTrait) -> Vec<u8> {
    let path_slice = path.path_slice();
    let path_mask = path.path_mask();
    debug_assert_eq!(
        CompressedPathRaw::second_nibble(path_mask),
        CompressedPathRaw::NO_MISSING_NIBBLE
    );

    let full_slice = if CompressedPathRaw::has_second_nibble(path_mask) {
        path_slice
    } else {
        &path_slice[0..path_slice.len() - 1]
    };

    let mut result = Vec::with_capacity(1 + path.path_steps() as usize);
    // Root node has empty compressed_path, so we always prefix the compressed
    // path with letter p.
    result.push('p' as u8);

    for full_byte in full_slice {
        result.push(CompressedPathRaw::first_nibble(*full_byte));
        result.push(CompressedPathRaw::second_nibble(*full_byte));
    }
    if CompressedPathRaw::no_second_nibble(path_mask) {
        result
            .push(CompressedPathRaw::first_nibble(*path_slice.last().unwrap()));
    }

    result
}

pub fn mpt_node_path_from_db_key(db_key: &[u8]) -> Result<CompressedPathRaw> {
    // The 'p' letter.
    let mut offset = 1;

    let last_offset = db_key.len() - 1;
    let mut path = CompressedPathRaw::new_zeroed(
        (db_key.len() / 2).try_into()?,
        // When last_offset is odd, 0xf0 is set to path_mask, otherwise
        // 0.
        CompressedPathRaw::second_nibble_mask() * ((last_offset & 1) as u8),
    );
    let path_mut = path.path_slice_mut();

    let mut path_index = 0;
    while offset < last_offset {
        path_mut[path_index] = CompressedPathRaw::set_second_nibble(
            CompressedPathRaw::from_first_nibble(db_key[offset]),
            db_key[offset + 1],
        );
        offset += 2;
        path_index += 1;
    }

    // A half-byte at the end.
    if offset == last_offset {
        path_mut[path_index] =
            CompressedPathRaw::from_first_nibble(db_key[offset]);
    }

    Ok(path)
}

#[derive(Clone, Default)]
pub struct SimpleMptDb {
    db: BTreeMap<Vec<u8>, SnapshotMptNode>,
    in_place_mode: bool,
    already_written: HashSet<Vec<u8>>,
    discard_write: bool,
}

impl SimpleMptDb {
    /// With discard_write, it tests if the MptMerger does not rely on the value
    /// to write to work correctly. In other words, MptMerger works correctly
    /// only reading the data to merge.
    pub fn new_discard_write() -> Self {
        Self {
            discard_write: true,
            ..Default::default()
        }
    }

    #[cfg(test)]
    fn reset(&mut self, in_place_mode: bool) {
        self.in_place_mode = in_place_mode;
        self.already_written.clear();
    }
}

struct SimpleMptDbIter<'a>(
    btree_map::Range<'a, Vec<u8>, SnapshotMptNode>,
);

impl SnapshotMptTraitRead for SimpleMptDb {
    fn get_merkle_root(&self) -> MerkleHash { unimplemented!() }

    fn load_node(
        &mut self, path: &dyn CompressedPathTrait,
    ) -> Result<Option<SnapshotMptNode>> {
        let result = Ok(self.db.get(&mpt_node_path_to_db_key(path)).cloned());
        if CHECK_LOADED_SNAPSHOT_MPT_NODE {
            if let Ok(Some(node)) = &result {
                node.is_valid(path);
            }
        }
        result
    }
}

impl SnapshotMptTraitReadAndIterate for SimpleMptDb {
    fn iterate_subtree_trie_nodes_without_root(
        &mut self, path: &dyn CompressedPathTrait,
    ) -> Result<Box<dyn SnapshotMptIteraterTrait + '_>> {
        let begin_key_excl = mpt_node_path_to_db_key(path);

        let mut end_key_excl = begin_key_excl.clone();
        // The key is non empty. See also comment for compressed_path_to_db_key.
        *end_key_excl.last_mut().unwrap() += 1;

        Ok(Box::new(SimpleMptDbIter(self.db.range((
            Excluded(begin_key_excl),
            Excluded(end_key_excl),
        )))))
    }
}

impl SnapshotMptTraitRw for SimpleMptDb {
    fn delete_node(&mut self, path: &dyn CompressedPathTrait) -> Result<()> {
        if self.discard_write {
            return Ok(());
        }
        let key = mpt_node_path_to_db_key(path);
        let old_value = self.db.remove(&key);
        if self.in_place_mode {
            assert!(
                old_value.is_some(),
                "Shouldn't delete node {:?} in in-place mode",
                key
            );
        } else {
            panic!("Shouldn't call delete_node in save-as mode. key {:?}", key);
        }
        if self.already_written.contains(&key) {
            panic!("Shouldn't delete a newly written node. key {:?}", key);
        }
        Ok(())
    }

    fn write_node(
        &mut self, path: &dyn CompressedPathTrait, trie_node: &SnapshotMptNode,
    ) -> Result<()> {
        if self.discard_write {
            return Ok(());
        }
        let key = mpt_node_path_to_db_key(path);
        self.db.insert(key.clone(), trie_node.clone());
        if !self.already_written.insert(key.clone()) {
            panic!("Shouldn't write a node more than one time. key {:?}", key);
        }
        Ok(())
    }
}

impl FallibleIterator for SimpleMptDbIter<'_> {
    type Error = Error;
    type Item = (CompressedPathRaw, SnapshotMptNode);

    fn next(&mut self) -> Result<Option<Self::Item>> {
        match self.0.next() {
            Some((k, v)) => {
                Ok(Some((mpt_node_path_from_db_key(k)?, v.clone())))
            }
            None => Ok(None),
        }
    }
}

#[derive(Default)]
pub struct DumpedMptKvIterator {
    pub kv: Vec<MptKeyValue>,
}

pub struct DumpedMptKvFallibleIterator {
    pub kv: Vec<MptKeyValue>,
    pub index: usize,
}

impl DumpedMptKvIterator {
    pub fn iterate<'a, DeltaMptDumper: KVInserter<MptKeyValue>>(
        &self, dumper: &mut DeltaMptDumper,
    ) -> Result<()> {
        let mut sorted_kv = self.kv.clone();
        sorted_kv.sort();
        for kv_item in sorted_kv {
            dumper.push(kv_item)?;
        }
        Ok(())
    }
}

impl FallibleIterator for DumpedMptKvFallibleIterator {
    type Error = Error;
    type Item = MptKeyValue;

    fn next(&mut self) -> Result<Option<Self::Item>> {
        let result = Ok(self.kv.get(self.index).cloned());
        self.index += 1;
        result
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::impls::merkle_patricia_trie::MptMerger;
    use primitives::MERKLE_NULL_NODE;
    use rand::{seq::SliceRandom, Rng, SeedableRng};
    use rand_chacha::ChaChaRng;

    const TEST_NUMBER_OF_KEYS: usize = 100000;

    fn get_rng_for_test() -> ChaChaRng { ChaChaRng::from_seed([123; 32]) }

fn generate_keys(number_of_keys: usize) -> Vec<Vec<u8>> {
        let mut rng = get_rng_for_test();
    
        let mut keys_num: Vec<u64> = Default::default();
    
        for _i in 0..number_of_keys {
            keys_num.push(rng.random());
        }
    
        keys_num.sort();
    
        let mut keys = vec![];
        let mut last_key = keys_num[0];
        for key in &keys_num[1..number_of_keys] {
            if *key != last_key {
                keys.push(Vec::from(key.to_ne_bytes()));
            }
            last_key = *key;
        }
    
        keys.shuffle(&mut rng);
        keys
    }

    /// The root the merger builds, in both modes, against the reference
    /// that computes it straight from the sorted key set.
    fn assert_snapshot_mpt_formation(mpt_kv_iter: &DumpedMptKvIterator) {
        let expected = cfx_state_trie::oracle::trie_root(
            &mpt_kv_iter
                .kv
                .iter()
                .map(|(k, v)| (k.clone(), v.to_vec()))
                .collect(),
        );
        let mut empty_snapshot_mpt = SimpleMptDb::default();
        let mut new_snapshot_mpt = SimpleMptDb::default();

        // Save-as mode.
        new_snapshot_mpt.reset(/* in_place_mode */ true);
        let snapshot_merkle_root = MptMerger::new(
            Some(&mut empty_snapshot_mpt),
            &mut new_snapshot_mpt,
        )
        .merge(&mpt_kv_iter)
        .unwrap();
        assert_eq!(expected, snapshot_merkle_root);

        empty_snapshot_mpt.reset(/* in_place_mode */ true);
        let snapshot_merkle_root = MptMerger::new(None, &mut empty_snapshot_mpt)
            .merge(&mpt_kv_iter)
            .unwrap();
        assert_eq!(expected, snapshot_merkle_root);
        assert_eq!(empty_snapshot_mpt.db.len(), new_snapshot_mpt.db.len());
    }

    #[test]
    fn test_merkle_root() {
        // Merkle root of empty db.
        assert_snapshot_mpt_formation(&DumpedMptKvIterator::default());

        // Merkle root of random set of keys.
        let mut rng = get_rng_for_test();
        for _i in 0..5 {
            let keys: Vec<Vec<u8>> = generate_keys(TEST_NUMBER_OF_KEYS)
                .iter()
                .filter(|_| rng.random_bool(0.1))
                .cloned()
                .collect();
            let mpt_kv_iter = DumpedMptKvIterator {
                kv: keys.iter().map(|k| (k[..].into(), k[..].into())).collect(),
            };
            assert_snapshot_mpt_formation(&mpt_kv_iter);
        }
    }


    #[test]
    fn test_delete_all() {
        let mut rng = get_rng_for_test();
        let keys: Vec<Vec<u8>> = generate_keys(TEST_NUMBER_OF_KEYS)
            .iter()
            .filter(|_| rng.random_bool(0.5))
            .cloned()
            .collect();
        let mpt_kv_iter = DumpedMptKvIterator {
            kv: keys.iter().map(|k| (k[..].into(), k[..].into())).collect(),
        };

        let mut empty_snapshot_mpt = SimpleMptDb::default();
        let mut snapshot_mpt = SimpleMptDb::default();

        // Now snapshot_mpt contains key-values.
        snapshot_mpt.reset(/* in_place_mode */ false);
        MptMerger::new(Some(&mut empty_snapshot_mpt), &mut snapshot_mpt)
            .merge(&mpt_kv_iter)
            .unwrap();

        let mpt_deleter = DumpedMptKvIterator {
            kv: keys
                .iter()
                .map(|k| (k[..].into(), Default::default()))
                .collect(),
        };

        // Save-as mode.
        empty_snapshot_mpt.reset(/* in_place_mode */ false);
        let merkle_root =
            MptMerger::new(Some(&mut snapshot_mpt), &mut empty_snapshot_mpt)
                .merge(&mpt_deleter)
                .unwrap();
        assert_eq!(MERKLE_NULL_NODE, merkle_root);
        assert_eq!(0, empty_snapshot_mpt.db.len());

        // In-place mode
        snapshot_mpt.reset(/* in_place_mode */ true);
        let merkle_root = MptMerger::new(None, &mut snapshot_mpt)
            .merge(&mpt_deleter)
            .unwrap();
        assert_eq!(MERKLE_NULL_NODE, merkle_root);
        assert_eq!(0, snapshot_mpt.db.len());
    }

    #[test]
    fn test_mpt_node_path_to_from_db_key() {
        let mut rng = get_rng_for_test();
        for _ in 0..1000 {
            let len = rng.random_range(1..8);
            let mut bytes: Vec<u8> = (0..len).map(|_| rng.random()).collect();
            // Paths with the first nibble, of either parity. A path of an odd
            // number of nibbles has the last byte's second nibble zeroed, as
            // the trie keeps it.
            let mask = if rng.random_bool(0.5) {
                CompressedPathRaw::NO_MISSING_NIBBLE
            } else {
                *bytes.last_mut().unwrap() &= 0xf0;
                CompressedPathRaw::second_nibble_mask()
            };
            let path = CompressedPathRaw::new(&bytes, mask);
            let db_key = mpt_node_path_to_db_key(&path);
            let loaded = mpt_node_path_from_db_key(&db_key).unwrap();
            assert_eq!(
                &path as &dyn CompressedPathTrait,
                &loaded as &dyn CompressedPathTrait,
            );
        }
    }
}

use crate::{
    impls::{
        errors::*,
        merkle_patricia_trie::{
            CompressedPathRaw, CompressedPathTrait, KVInserter, MptKeyValue,
        },
    },
    storage_db::{
        snapshot_mpt::CHECK_LOADED_SNAPSHOT_MPT_NODE, SnapshotMptIteraterTrait,
        SnapshotMptNode, SnapshotMptTraitRead, SnapshotMptTraitReadAndIterate,
        SnapshotMptTraitRw,
    },
};
use fallible_iterator::FallibleIterator;
use primitives::MerkleHash;
use std::{
    collections::{btree_map, BTreeMap, HashSet},
    convert::TryInto,
    ops::Bound::Excluded,
};
