// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The new engine against the old one.
//!
//! Random chains of epochs are committed to both: a main line with forks
//! off it, some of them crossing snapshot boundaries, with confirmations
//! that let both collect, and restarts of the new engine. After every
//! commit the two must answer the same three roots, and every epoch both
//! can open must read the same: point reads, and prefix lookups of every
//! kind the state code issues, including the prefix that stops inside a
//! storage key, which the old engine answers from the snapshot only.

use crate::{EngineConfig, StateEngine};
use cfx_storage::{
    Changeset, CommitMeta, OpenOptions, StateConfirmedView,
    StorageConfiguration, StorageEngine, StorageManager, StorageVersion,
    StorageView,
};
use cfx_types::{Address, Space, H256};
use primitives::{EpochId, StorageKey, StorageKeyWithSpace};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaChaRng;
use std::sync::Arc;

const N: u32 = 10;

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

struct Pool {
    keys: Vec<KeyDesc>,
    accounts: Vec<(Address, Space, Vec<[u8; 32]>)>,
}

fn key_pool(rng: &mut ChaChaRng, n_accounts: usize) -> Pool {
    let mut keys = vec![];
    let mut accounts = vec![];
    for i in 0..n_accounts {
        // A few addresses share their first byte, so that address prefix
        // lookups find more than one account.
        let mut a = Address::from(rng.random::<[u8; 20]>());
        a.0[0] = (i % 4) as u8;
        let s = if i % 3 == 0 {
            Space::Ethereum
        } else {
            Space::Native
        };
        keys.push(KeyDesc::Account(a, s));
        keys.push(KeyDesc::StorageRoot(a, s));
        keys.push(KeyDesc::CodeRoot(a, s));
        keys.push(KeyDesc::Code(a, H256::from(rng.random::<[u8; 32]>()), s));
        let mut slots = vec![];
        for j in 0..6 {
            // Slots share leading bytes in pairs, like the sponsor
            // whitelist keys a partial prefix is used for.
            let mut k: [u8; 32] = rng.random();
            k[0] = (j / 2) as u8;
            k[1] = 7;
            slots.push(k);
            keys.push(KeyDesc::Storage(a, k, s));
        }
        if s == Space::Native {
            keys.push(KeyDesc::DepositList(a));
            keys.push(KeyDesc::VoteList(a));
        }
        accounts.push((a, s, slots));
    }
    Pool { keys, accounts }
}

/// The prefixes the state code looks up, for one account.
fn prefixes(
    rng: &mut ChaChaRng, pool: &Pool,
) -> Vec<(Vec<u8>, Option<Vec<u8>>, Space, u8)> {
    // (address, storage key part, space, kind)
    let mut out = vec![];
    for _ in 0..3 {
        let (a, s, slots) =
            &pool.accounts[rng.random_range(0..pool.accounts.len())];
        let slot = slots[rng.random_range(0..slots.len())];
        out.push((a.0.to_vec(), None, *s, 0)); // all storage of the account
        out.push((a.0.to_vec(), Some(slot[..2].to_vec()), *s, 1)); // inside a storage key
        out.push((a.0.to_vec(), Some(slot[..1].to_vec()), *s, 1));
        out.push((a.0[..1].to_vec(), None, Space::Native, 2)); // address prefix
    }
    out.push((vec![], None, Space::Native, 3)); // everything
    out
}

fn lookup(
    view: &dyn StorageView, p: &(Vec<u8>, Option<Vec<u8>>, Space, u8),
) -> Vec<(Vec<u8>, Box<[u8]>)> {
    let (a, part, space, kind) = p;
    let key = match kind {
        0 => StorageKey::StorageRootKey(a),
        1 => StorageKey::StorageKey {
            address_bytes: a,
            storage_key: part.as_ref().unwrap(),
        },
        2 => StorageKey::AddressPrefixKey(a),
        _ => StorageKey::EmptyKey,
    };
    let mut kvs: Vec<_> =
        view.iter_prefix(key.with_space(*space)).unwrap().collect();
    kvs.sort();
    kvs
}

struct Confirmed<'a> {
    height: u64,
    pivot: &'a [EpochId],
}

impl StateConfirmedView for Confirmed<'_> {
    fn confirmed_height(&self) -> u64 { self.height }

    fn stable_checkpoint_height(&self) -> u64 { 0 }

    fn era_epoch_count(&self) -> u64 { 20000 }

    fn pivot_hash_at_height(
        &self, height: u64,
    ) -> std::result::Result<EpochId, String> {
        self.pivot
            .get(height as usize)
            .copied()
            .ok_or_else(|| format!("no pivot at {}", height))
    }
}

struct Epoch {
    id: EpochId,
    height: u64,
}

fn open_new(dir: &std::path::Path) -> Arc<StateEngine> {
    let mut config = EngineConfig::new(dir.to_path_buf(), N);
    config.snapshot_cache_bytes = 8 << 20;
    config.flat_confirm_interval = 7;
    StateEngine::open(config).unwrap()
}

/// Drop the engine once its background work is over, and open it again.
fn restart(
    engine: Arc<StateEngine>, dir: &std::path::Path,
) -> Arc<StateEngine> {
    engine.wait_for_snapshots();
    engine.wait_for_flat_confirmation();
    while Arc::strong_count(&engine) > 1 {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    drop(engine);
    open_new(dir)
}

fn compare_views(
    new: &Arc<StateEngine>, old: &Arc<StorageManager>, epoch: EpochId,
    rng: &mut ChaChaRng, pool: &Pool, what: &str,
) -> bool {
    let version = StorageVersion::Epoch(epoch);
    let Some(nv) = new.clone().open_state(version, OpenOptions::new()).unwrap()
    else {
        return false;
    };
    let Some(ov) = old.clone().open_state(version, OpenOptions::new()).unwrap()
    else {
        return false;
    };
    for desc in &pool.keys {
        let n = desc.with(|k| nv.get(k)).unwrap();
        let o = desc.with(|k| ov.get(k)).unwrap();
        assert_eq!(n, o, "{}: get {:?} at {:?}", what, desc, epoch);
    }
    for p in prefixes(rng, pool) {
        assert_eq!(
            lookup(&*nv, &p),
            lookup(&*ov, &p),
            "{}: prefix {:?} at {:?}",
            what,
            p,
            epoch
        );
    }
    true
}

/// Where two debug renderings first differ, for a readable failure.
fn first_difference(a: &str, b: &str) -> String {
    let i = a
        .bytes()
        .zip(b.bytes())
        .position(|(x, y)| x != y)
        .unwrap_or(a.len().min(b.len()));
    let from = i.saturating_sub(400);
    format!(
        "new: ...{}\nold: ...{}",
        &a[from..(i + 200).min(a.len())],
        &b[from..(i + 200).min(b.len())]
    )
}

/// Proofs of every key, and storage roots with their proofs for every
/// account: the same nodes as the old engine's, and each proof checks
/// against the epoch's roots.
fn compare_proofs(
    new: &Arc<StateEngine>, old: &Arc<StorageManager>, epoch: EpochId,
    pool: &Pool, what: &str, cov: &mut ProofCoverage,
) {
    let nv = new.view(&epoch).unwrap().unwrap();
    let ov = old
        .open_layered_state(&epoch, OpenOptions::new(), true)
        .unwrap()
        .unwrap();
    let root = nv.record.state_root();
    let padding = nv.record.intermediate_padding.clone();
    for desc in &pool.keys {
        let (nval, nproof) = desc.with(|k| nv.get_with_proof(k)).unwrap();
        let (oval, oproof) = desc.with(|k| ov.get_with_proof(k)).unwrap();
        if nproof.intermediate_proof.is_some() {
            cov.to_intermediate += 1;
        }
        if let Some(p) = &nproof.snapshot_proof {
            if p.number_nodes() > 1 && nval.is_some() {
                cov.to_snapshot_leaf += 1;
            }
        }
        assert_eq!(
            nval, oval,
            "{}: proved value {:?} at {:?}",
            what, desc, epoch
        );
        assert!(
            nproof == oproof,
            "{}: proof {:?} at {:?}\n{}",
            what,
            desc,
            epoch,
            first_difference(
                &format!("{:?}", nproof),
                &format!("{:?}", oproof)
            )
        );
        assert!(
            nproof.is_valid_kv(
                &desc.plain_key(),
                nval.as_deref(),
                root.clone(),
                padding.clone()
            ),
            "{}: proof {:?} at {:?} does not check",
            what,
            desc,
            epoch
        );
    }
    for (a, s, _) in &pool.accounts {
        let address = cfx_types::AddressWithSpace {
            address: *a,
            space: *s,
        };
        let (nroot, nproof) = nv.get_storage_root_with_proof(&address).unwrap();
        if nroot.snapshot.is_some() {
            cov.snapshot_roots += 1;
        }
        if nroot.delta == primitives::MptValue::TombStone {
            cov.tombstone_roots += 1;
        }
        let (oroot, oproof) = ov.get_storage_root_with_proof(&address).unwrap();
        assert_eq!(
            (
                nroot.delta.clone(),
                nroot.intermediate.clone(),
                nroot.snapshot
            ),
            (
                oroot.delta.clone(),
                oroot.intermediate.clone(),
                oroot.snapshot
            ),
            "{}: storage root {:?} at {:?}",
            what,
            a,
            epoch
        );
        assert_eq!(
            nproof, oproof,
            "{}: storage root proof {:?} at {:?}",
            what, a, epoch
        );
        let key = StorageKey::new_storage_root_key(a).with_space(*s);
        assert!(
            nproof.is_valid(
                &key.to_key_bytes(),
                &nroot,
                root.clone(),
                padding.clone()
            ),
            "{}: storage root proof {:?} at {:?} does not check",
            what,
            a,
            epoch
        );
    }
}

/// What a run went through, to check that the paths that matter were taken.
#[derive(Default, Debug)]
struct Coverage {
    compared: usize,
    /// Fork epochs that start a period on a fork boundary epoch: their
    /// padding and snapshot differ from the main line's.
    forked_periods: usize,
    restarts: usize,
    collections: usize,
    /// Proofs that reached each layer, and storage roots with a node in
    /// the snapshot or a tombstone in the delta trie.
    proofs: ProofCoverage,
}

#[derive(Default, Debug)]
struct ProofCoverage {
    to_intermediate: usize,
    to_snapshot_leaf: usize,
    snapshot_roots: usize,
    tombstone_roots: usize,
}

fn run_chain(seed: u8, epochs: usize) -> Coverage {
    let mut cov = Coverage::default();
    let tmp = tempfile::tempdir().unwrap();
    let new_dir = tmp.path().join("new");
    let old_dir = tmp.path().join("old");
    std::fs::create_dir_all(&old_dir).unwrap();
    // Both keep one period below the confirmed height, the node's default.
    let mut old_conf =
        StorageConfiguration::new_default(old_dir.to_str().unwrap(), N, 20000);
    old_conf.additional_maintained_snapshot_count = 1;
    let old = Arc::new(StorageManager::new(old_conf).unwrap());
    let mut new = open_new(&new_dir);
    let mut rng = ChaChaRng::from_seed([seed; 32]);
    let pool = key_pool(&mut rng, 10);

    let mut all: Vec<Epoch> = vec![];
    // The main line, by height.
    let mut pivot: Vec<EpochId> = vec![];
    // The tip of the fork being extended, if any.
    let mut fork: Option<usize> = None;
    // The height the fork branches off the main line at.
    let mut fork_base = 0u64;
    let mut confirmed = 0u64;
    // The higher of the two openable lower bounds the engines answered.
    let mut bound = 0u64;
    let mut compared = 0usize;
    let mut next_id = 1u64;

    for step in 0..epochs {
        // The parent: the main tip, a fork tip, or a new fork off a recent
        // main epoch above the confirmed height.
        let parent: Option<usize> = if all.is_empty() {
            None
        } else if let (Some(f), true) = (fork, rng.random_range(0..3) > 0) {
            Some(f)
        } else if rng.random_range(0..12) == 0
            && pivot.len() as u64 > confirmed + 3
        {
            let h = rng.random_range(confirmed + 1..pivot.len() as u64);
            fork = None;
            fork_base = h;
            all.iter().position(|e| e.id == pivot[h as usize])
        } else {
            all.iter().position(|e| e.id == *pivot.last().unwrap())
        };
        if let Some(i) = parent {
            let parent_on_main =
                pivot.get(all[i].height as usize) == Some(&all[i].id);
            if !parent_on_main && (all[i].height + 1) % N as u64 == 1 {
                cov.forked_periods += 1;
            }
        }
        let on_main = match parent {
            None => true,
            Some(i) => pivot.last() == Some(&all[i].id),
        };

        let mut changeset = Changeset::new();
        let n_changes = match rng.random_range(0..6) {
            0 => 0,
            _ => rng.random_range(1..25),
        };
        for _ in 0..n_changes {
            let desc = &pool.keys[rng.random_range(0..pool.keys.len())];
            let value: Option<Box<[u8]>> = match rng.random_range(0..12) {
                0..=2 => None,
                3 => Some(Box::new([])),
                _ => {
                    let len = rng.random_range(1..40);
                    Some((0..len).map(|_| rng.random::<u8>()).collect())
                }
            };
            changeset.insert(desc.plain_key(), value);
        }

        let id = H256::from_low_u64_be(next_id);
        next_id += 1;
        let height = parent.map_or(0, |i| all[i].height + 1);
        let parent_version = parent.map_or(StorageVersion::Empty, |i| {
            StorageVersion::Epoch(all[i].id)
        });
        let meta = CommitMeta {
            epoch_id: id,
            height,
        };
        let got = new
            .clone()
            .commit(parent_version, changeset.clone(), meta)
            .unwrap();
        let expect =
            old.clone().commit(parent_version, changeset, meta).unwrap();
        assert_eq!(
            got, expect,
            "seed {} step {}: roots differ at height {}",
            seed, step, height
        );
        all.push(Epoch { id, height });
        let idx = all.len() - 1;
        if on_main {
            pivot.push(id);
        } else {
            fork = Some(idx);
        }
        if fork.is_some() && rng.random_range(0..(2 * N)) == 0 {
            fork = None;
        }

        assert!(
            compare_views(&new, &old, id, &mut rng, &pool, "tip"),
            "seed {} step {}: the new tip cannot be opened",
            seed,
            step
        );
        compare_proofs(&new, &old, id, &pool, "tip", &mut cov.proofs);
        compared += 1;
        // An older epoch, which may be on a fork.
        let back = &all[rng.random_range(0..all.len())];
        if back.height >= bound
            && compare_views(&new, &old, back.id, &mut rng, &pool, "older")
        {
            compare_proofs(
                &new,
                &old,
                back.id,
                &pool,
                "older",
                &mut cov.proofs,
            );
        }

        if step % 9 == 8 && pivot.len() as u64 > 3 * N as u64 {
            let c = pivot.len() as u64 - 2 * N as u64 - 1;
            if c > confirmed {
                confirmed = c;
                // A fork below the confirmed height is dead.
                if fork_base <= confirmed {
                    fork = None;
                }
                let view = Confirmed {
                    height: confirmed,
                    pivot: &pivot,
                };
                cov.collections += 1;
                // Below the maintained height the old engine may read with a
                // later snapshot than the epoch's own (it falls back to the
                // one at the intermediate epoch once the snapshot is gone).
                // Neither engine is opened there by consensus.
                bound = new
                    .notify_state_confirmed(&view)
                    .max(old.notify_state_confirmed(&view))
                    .max(confirmed.saturating_sub(N as u64));
            }
        }
        if step % 37 == 36 {
            new = restart(new, &new_dir);
            cov.restarts += 1;
            // Nothing the engine still has to answer for was lost.
            for (h, e) in pivot.iter().enumerate() {
                if h as u64 >= bound {
                    assert!(
                        new.usable_as_base(e).unwrap(),
                        "seed {} step {}: main epoch at height {} lost in a restart",
                        seed,
                        step,
                        h
                    );
                }
            }
        }
    }
    assert!(
        compared > epochs / 2,
        "too few epochs compared: {}",
        compared
    );
    // The run made real snapshots.
    let tip = new.record(pivot.last().unwrap()).unwrap();
    assert_ne!(tip.snapshot_root, primitives::MERKLE_NULL_NODE);
    new.wait_for_snapshots();
    cov.compared = compared;
    cov
}

#[test]
fn matches_the_old_engine() {
    let mut forked_periods = 0;
    for seed in [1u8, 2, 3] {
        let cov = run_chain(seed, 160);
        println!("seed {}: {:?}", seed, cov);
        forked_periods += cov.forked_periods;
        let p = &cov.proofs;
        assert!(
            p.to_intermediate > 0 && p.to_snapshot_leaf > 0,
            "proofs did not reach every layer: {:?}",
            p
        );
        assert!(p.snapshot_roots > 0, "no storage root in a snapshot");
    }
    assert!(forked_periods > 0, "no fork started a period of its own");
}

/// Longer chains; run by hand (`--ignored`).
#[test]
#[ignore]
fn matches_the_old_engine_long() {
    for seed in 10u8..18 {
        let cov = run_chain(seed, 600);
        println!("seed {}: {:?}", seed, cov);
    }
}
