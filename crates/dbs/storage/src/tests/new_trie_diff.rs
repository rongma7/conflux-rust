// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! Cross-check of the `cfx-state-trie` crate against this engine.
//!
//! A random single chain of epochs crossing several snapshot periods is
//! committed through this engine. Independently, a plain model recomputes
//! each epoch's three roots with `cfx_state_trie` alone, following the layer
//! rules (snapshot = full state two boundaries back under plain keys,
//! intermediate = the delta root at the last boundary, delta = this period's
//! writes under padded keys, tombstones kept). The two must agree bit for
//! bit.

use super::new_state_manager_for_unit_test_with_snapshot_epoch_count;
use crate::{
    state::Changeset, state_manager::StorageVersion, CommitMeta, OpenOptions,
    StorageEngine,
};
use cfx_state_trie::{
    delta_key::{delta_mpt_padding, to_delta_mpt_key_bytes},
    TrieVersion,
};
use cfx_types::{Address, Space, H256};
use primitives::{
    MerkleHash, StateRoot, StorageKey, StorageKeyWithSpace, MERKLE_NULL_NODE,
};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaChaRng;
use std::collections::BTreeMap;

/// An owned description of a storage key.
#[derive(Clone, Debug)]
enum KeyDesc {
    Account(Address, Space),
    StorageRoot(Address, Space),
    Storage(Address, [u8; 32], Space),
    CodeRoot(Address, Space),
    Code(Address, H256, Space),
    DepositList(Address),
    VoteList(Address),
}

impl KeyDesc {
    fn with<R>(&self, f: impl FnOnce(StorageKeyWithSpace) -> R) -> R {
        let (key, space) = match self {
            KeyDesc::Account(a, s) => (StorageKey::AccountKey(&a.0), *s),
            KeyDesc::StorageRoot(a, s) => {
                (StorageKey::StorageRootKey(&a.0), *s)
            }
            KeyDesc::Storage(a, k, s) => (
                StorageKey::StorageKey {
                    address_bytes: &a.0,
                    storage_key: k,
                },
                *s,
            ),
            KeyDesc::CodeRoot(a, s) => (StorageKey::CodeRootKey(&a.0), *s),
            KeyDesc::Code(a, h, s) => (
                StorageKey::CodeKey {
                    address_bytes: &a.0,
                    code_hash_bytes: &h.0,
                },
                *s,
            ),
            KeyDesc::DepositList(a) => {
                (StorageKey::DepositListKey(&a.0), Space::Native)
            }
            KeyDesc::VoteList(a) => {
                (StorageKey::VoteListKey(&a.0), Space::Native)
            }
        };
        f(StorageKeyWithSpace { key, space })
    }

    fn plain_key(&self) -> Vec<u8> { self.with(|k| k.to_key_bytes()) }
}

fn key_pool(rng: &mut ChaChaRng, n_accounts: usize) -> Vec<KeyDesc> {
    let mut pool = vec![];
    for i in 0..n_accounts {
        let a = Address::from(rng.random::<[u8; 20]>());
        let s = if i % 3 == 0 {
            Space::Ethereum
        } else {
            Space::Native
        };
        pool.push(KeyDesc::Account(a, s));
        pool.push(KeyDesc::StorageRoot(a, s));
        pool.push(KeyDesc::CodeRoot(a, s));
        pool.push(KeyDesc::Code(a, H256::from(rng.random::<[u8; 32]>()), s));
        for _ in 0..4 {
            pool.push(KeyDesc::Storage(a, rng.random(), s));
        }
        if s == Space::Native {
            pool.push(KeyDesc::DepositList(a));
            pool.push(KeyDesc::VoteList(a));
        }
    }
    pool
}

fn plain_root(state: &BTreeMap<Vec<u8>, Vec<u8>>) -> MerkleHash {
    let mut t = TrieVersion::new();
    for (k, v) in state {
        t.insert(k, v.clone().into_boxed_slice());
    }
    t.merkle_root()
}

#[test]
fn three_roots_match_the_old_engine() {
    for seed in [7u8, 8, 9] {
        check_one_chain(seed);
    }
}

fn check_one_chain(seed: u8) {
    const N: u64 = 10;
    const EPOCHS: u64 = 75;
    let manager =
        new_state_manager_for_unit_test_with_snapshot_epoch_count(N as u32);
    let engine: std::sync::Arc<crate::StorageManager> = (*manager).clone();
    let mut rng = ChaChaRng::from_seed([seed; 32]);
    let pool = key_pool(&mut rng, 12);

    // The model.
    let mut state: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut state_at_height: Vec<BTreeMap<Vec<u8>, Vec<u8>>> = vec![];
    let mut delta = TrieVersion::new();
    let mut delta_root_at_height: Vec<MerkleHash> = vec![];
    // Coordinates of the current period.
    let mut snapshot_root = MERKLE_NULL_NODE;
    let mut intermediate_root = MERKLE_NULL_NODE;
    let mut padding = delta_mpt_padding(&snapshot_root, &intermediate_root);

    let mut parent = StorageVersion::Empty;
    for height in 0..EPOCHS {
        // The child of a boundary epoch starts a new period.
        if height > N && (height - 1) % N == 0 {
            let boundary = height - 1;
            snapshot_root = if boundary >= 2 * N {
                plain_root(&state_at_height[(boundary - N) as usize])
            } else {
                MERKLE_NULL_NODE
            };
            intermediate_root = delta_root_at_height[boundary as usize];
            padding = delta_mpt_padding(&snapshot_root, &intermediate_root);
            delta = TrieVersion::new();
        }

        let mut changeset = Changeset::new();
        let n_changes = match rng.random_range(0..6) {
            0 => 0,
            _ => rng.random_range(1..25),
        };
        for _ in 0..n_changes {
            let desc = &pool[rng.random_range(0..pool.len())];
            let value: Option<Box<[u8]>> = if rng.random_range(0..4) == 0 {
                None
            } else {
                let len = rng.random_range(1..40);
                Some((0..len).map(|_| rng.random::<u8>()).collect())
            };
            changeset.insert(desc.plain_key(), value.clone());
            let delta_key = desc.with(|k| to_delta_mpt_key_bytes(&k, &padding));
            match value {
                None => {
                    state.remove(&desc.plain_key());
                    delta.insert(&delta_key, Box::new([]));
                }
                Some(v) => {
                    state.insert(desc.plain_key(), v.to_vec());
                    delta.insert(&delta_key, v);
                }
            }
        }

        let epoch_id = H256::from_low_u64_be(height + 1);
        let got = engine
            .clone()
            .commit(parent, changeset, CommitMeta { epoch_id, height })
            .unwrap();
        let expect = StateRoot {
            snapshot_root,
            intermediate_delta_root: intermediate_root,
            delta_root: delta.merkle_root(),
        };
        assert_eq!(got, expect, "roots differ at height {}", height);

        state_at_height.push(state.clone());
        delta_root_at_height.push(delta.merkle_root());
        parent = StorageVersion::Epoch(epoch_id);

        // Reads through the old engine see the model's state.
        let view = engine
            .clone()
            .open_state(parent, OpenOptions::new())
            .unwrap()
            .unwrap();
        for desc in pool.iter().step_by(7) {
            let got = desc.with(|k| view.get(k)).unwrap();
            assert_eq!(
                got.map(|v| v.to_vec()),
                state.get(&desc.plain_key()).cloned(),
                "read differs at height {}",
                height
            );
        }
    }
    // The run reached a real snapshot and a real intermediate trie.
    assert_ne!(snapshot_root, MERKLE_NULL_NODE);
    assert_ne!(intermediate_root, MERKLE_NULL_NODE);
}
