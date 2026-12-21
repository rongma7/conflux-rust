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
    Changeset, CommitMeta, NodeStorage, OpenOptions, SnapshotInfo,
    SnapshotKeptToProvideSyncStatus, StateConfirmedView, StorageConfiguration,
    StorageEngine, StorageManager, StorageVersion, StorageView, TrieProof,
};
use cfx_types::{Address, Space, H256};
use primitives::{EpochId, StateRoot, StorageKey, StorageKeyWithSpace};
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
    checkpoint: u64,
    era: u64,
}

impl StateConfirmedView for Confirmed<'_> {
    fn confirmed_height(&self) -> u64 { self.height }

    fn stable_checkpoint_height(&self) -> u64 { self.checkpoint }

    fn era_epoch_count(&self) -> u64 { self.era }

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

/// Everything the engine answers along a chain, step by step, checked
/// against what the old engine answered on the same chain.
///
/// The old engine is gone from the tree; its answers are kept in
/// `testdata/old_engine/<name>.txt`, recorded while both engines still ran
/// side by side and answered the same. One line per step: the step, then
/// the first 8 hex digits of a keccak over the roots, the reads, the proofs
/// and what is served to a sync in that step.
struct Transcript {
    name: String,
    lines: Vec<String>,
    step: [Vec<u8>; 4],
}

const ROOTS: usize = 0;
const READS: usize = 1;
const PROOFS: usize = 2;
const SYNC: usize = 3;

impl Transcript {
    fn new(name: &str) -> Self {
        Transcript {
            name: name.to_string(),
            lines: vec![],
            step: Default::default(),
        }
    }

    fn add(&mut self, kind: usize, bytes: &[u8]) {
        let part = &mut self.step[kind];
        part.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
        part.extend_from_slice(bytes);
    }

    fn add_value(&mut self, kind: usize, value: &Option<Box<[u8]>>) {
        match value {
            None => self.add(kind, b"none"),
            Some(v) => {
                self.add(kind, b"some");
                self.add(kind, v)
            }
        }
    }

    fn end_step(&mut self, step: usize) {
        let digest =
            |b: &[u8]| format!("{:x}", keccak_hash::keccak(b))[..8].to_string();
        let parts: Vec<String> =
            self.step.iter().map(|p| digest(p)).collect();
        self.lines.push(format!("{} {}", step, parts.join(" ")));
        self.step = Default::default();
    }

    fn path(&self) -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("testdata/old_engine")
            .join(format!("{}.txt", self.name))
    }

    /// Check the run against the old engine's answers.
    fn finish(self) {
        let path = self.path();
        let mut got = self.lines.join("\n");
        got.push('\n');
        if std::env::var_os("STATE_ENGINE_RECORD_OLD").is_some() {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, got).unwrap();
            return;
        }
        let expect = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("{}: {}", path.display(), e));
        const KINDS: [&str; 4] = ["roots", "reads", "proofs", "sync"];
        for (g, e) in got.lines().zip(expect.lines()) {
            if g != e {
                let (gs, es): (Vec<_>, Vec<_>) =
                    (g.split(' ').collect(), e.split(' ').collect());
                let what: Vec<_> = (0..4)
                    .filter(|&i| gs.get(i + 1) != es.get(i + 1))
                    .map(|i| KINDS[i])
                    .collect();
                panic!(
                    "{}: the old engine answered otherwise at step {}, in \
                     the {}: got {:?}, the old engine {:?}",
                    self.name,
                    gs[0],
                    what.join(", "),
                    g,
                    e
                );
            }
        }
        assert_eq!(
            got.lines().count(),
            expect.lines().count(),
            "{}: steps",
            self.name
        );
    }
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
    rng: &mut ChaChaRng, pool: &Pool, what: &str, t: &mut Transcript,
) -> bool {
    let version = StorageVersion::Epoch(epoch);
    let nv = new.clone().open_state(version, OpenOptions::new()).unwrap();
    let ov = old.clone().open_state(version, OpenOptions::new()).unwrap();
    // The old engine opens dead forks a while longer; what the new one
    // opens, the old one does.
    assert!(
        nv.is_none() || ov.is_some(),
        "{}: only the new engine opens {:?}",
        what,
        epoch
    );
    t.add(READS, &[nv.is_some() as u8]);
    let (Some(nv), Some(ov)) = (nv, ov) else {
        return false;
    };
    for desc in &pool.keys {
        let n = desc.with(|k| nv.get(k)).unwrap();
        let o = desc.with(|k| ov.get(k)).unwrap();
        assert_eq!(n, o, "{}: get {:?} at {:?}", what, desc, epoch);
        t.add_value(READS, &n);
    }
    for p in prefixes(rng, pool) {
        let n = lookup(&*nv, &p);
        assert_eq!(
            n,
            lookup(&*ov, &p),
            "{}: prefix {:?} at {:?}",
            what,
            p,
            epoch
        );
        t.add(READS, &(n.len() as u64).to_be_bytes());
        for (k, v) in &n {
            t.add(READS, k);
            t.add(READS, v);
        }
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
    pool: &Pool, what: &str, cov: &mut ProofCoverage, t: &mut Transcript,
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
        t.add_value(PROOFS, &nval);
        t.add(PROOFS, &rlp::encode(&nproof));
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
        t.add(
            PROOFS,
            format!(
                "{:?}",
                (&nroot.delta, &nroot.intermediate, &nroot.snapshot)
            )
            .as_bytes(),
        );
        t.add(PROOFS, &rlp::encode(&nproof));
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
    /// Main-chain snapshots below the confirmed height that both engines
    /// serve to a sync, and that neither does.
    sync_served: usize,
    sync_refused: usize,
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

/// Whether `provider` serves the snapshot `id` to a sync, and if so, the
/// whole of it.
fn served(
    provider: &dyn NodeStorage, id: &EpochId,
) -> Option<(H256, Vec<Vec<u8>>, Vec<Box<[u8]>>)> {
    let slice = provider
        .slice_snapshot_for_manifest(id, None, 1 << 20, 1)
        .ok()
        .flatten()?;
    let chunk = provider
        .load_snapshot_kv_range(id, &[], None, u64::MAX)
        .unwrap()
        .expect("a snapshot with a manifest has entries to load");
    Some((slice.merkle_root, chunk.keys, chunk.values))
}

/// A chain like the node runs, compared with the old engine after every
/// commit. The stable checkpoint stays an era below the confirmed height;
/// with an era as long as the old default nothing is kept for sync.
fn run_chain(name: &str, seed: u8, epochs: usize, era: u64) -> Coverage {
    let mut cov = Coverage::default();
    let mut t = Transcript::new(&format!("{}_seed{}", name, seed));
    let tmp = tempfile::tempdir().unwrap();
    let new_dir = tmp.path().join("new");
    let old_dir = tmp.path().join("old");
    std::fs::create_dir_all(&old_dir).unwrap();
    // Both keep one period below the confirmed height, the node's default.
    let mut old_conf =
        StorageConfiguration::new_default(old_dir.to_str().unwrap(), N, era);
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
        t.add(ROOTS, &rlp::encode(&got));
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
            compare_views(&new, &old, id, &mut rng, &pool, "tip", &mut t),
            "seed {} step {}: the new tip cannot be opened",
            seed,
            step
        );
        compare_proofs(
            &new,
            &old,
            id,
            &pool,
            "tip",
            &mut cov.proofs,
            &mut t,
        );
        compared += 1;
        // An older epoch, which may be on a fork.
        let back = &all[rng.random_range(0..all.len())];
        if back.height >= bound
            && compare_views(
                &new, &old, back.id, &mut rng, &pool, "older", &mut t,
            )
        {
            compare_proofs(
                &new,
                &old,
                back.id,
                &pool,
                "older",
                &mut cov.proofs,
                &mut t,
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
                    checkpoint: (confirmed / era).saturating_sub(1) * era,
                    era,
                };
                cov.collections += 1;
                // Below the maintained height the old engine may read with a
                // later snapshot than the epoch's own (it falls back to the
                // one at the intermediate epoch once the snapshot is gone).
                // Neither engine is opened there by consensus.
                let new_bound = new.notify_state_confirmed(&view);
                let old_bound = old.notify_state_confirmed(&view);
                bound = new_bound.max(confirmed.saturating_sub(N as u64));
                assert!(
                    old_bound <= bound,
                    "seed {} step {}: the old engine's lower bound {} \
                     above {}",
                    seed,
                    step,
                    old_bound,
                    bound
                );
                t.add(SYNC, &new_bound.to_be_bytes());
                // Both serve the same snapshots to a sync, the same.
                new.wait_for_snapshots();
                for h in (N as u64..confirmed).step_by(N as usize) {
                    let id = pivot[h as usize];
                    let got = served(&*new, &id);
                    let mut expect = served(&*old, &id);
                    // The old engine deletes a snapshot only once the last
                    // handle to it closes, which may come a little later.
                    for _ in 0..100 {
                        if got.is_some() || expect.is_none() {
                            break;
                        }
                        std::thread::sleep(std::time::Duration::from_millis(
                            20,
                        ));
                        expect = served(&*old, &id);
                    }
                    assert_eq!(
                        got.is_some(),
                        expect.is_some(),
                        "seed {} step {}: the snapshot at {} is served by \
                         the new engine: {}, by the old: {} (confirmed {}, \
                         checkpoint {})",
                        seed,
                        step,
                        h,
                        got.is_some(),
                        expect.is_some(),
                        confirmed,
                        view.checkpoint
                    );
                    assert!(
                        got == expect,
                        "seed {} step {}: the snapshot at {} differs",
                        seed,
                        step,
                        h
                    );
                    match got {
                        Some((root, keys, values)) => {
                            cov.sync_served += 1;
                            t.add(SYNC, root.as_bytes());
                            for (k, v) in keys.iter().zip(&values) {
                                t.add(SYNC, k);
                                t.add(SYNC, v);
                            }
                        }
                        None => {
                            cov.sync_refused += 1;
                            t.add(SYNC, b"refused");
                        }
                    }
                }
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
        t.end_step(step);
    }
    t.finish();
    assert!(
        compared > epochs / 2,
        "too few epochs compared: {}",
        compared
    );
    // The run made real snapshots.
    let tip = new.record(pivot.last().unwrap()).unwrap();
    assert_ne!(tip.snapshot_root, primitives::MERKLE_NULL_NODE);
    new.wait_for_snapshots();
    // The tries the engine holds are reported, shared nodes once.
    let tries: usize = {
        let tables = new.tables.read();
        tables.versions.values().map(|v| v.approx_heap_size()).sum()
    };
    let reported = new.heap_size(&mut malloc_size_of::new_malloc_size_ops());
    assert!(
        reported > 0 && reported < tries,
        "heap size {} against {} with shared nodes counted per version",
        reported,
        tries
    );
    cov.compared = compared;
    cov
}

#[test]
fn matches_the_old_engine() {
    let mut forked_periods = 0;
    for seed in [1u8, 2, 3] {
        let cov = run_chain("matches", seed, 160, 20000);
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
        let cov = run_chain("long", seed, 600, 20000);
        println!("seed {}: {:?}", seed, cov);
    }
}

/// The snapshots the old engine keeps for sync below the maintained
/// height (`provide_more_snapshot_for_sync = checkpoint`, with the snapshot
/// before each checkpoint), with an era of four periods so that the stable
/// checkpoint moves up several times.
#[test]
fn keeps_the_old_engines_sync_snapshots() {
    for seed in [4u8, 5] {
        let cov = run_chain("sync_snapshots", seed, 400, 4 * N as u64);
        println!("seed {}: {:?}", seed, cov);
        assert!(cov.sync_served > 0 && cov.sync_refused > 0, "{:?}", cov);
    }
}

fn random_changeset(rng: &mut ChaChaRng, pool: &Pool) -> Changeset {
    let mut changeset = Changeset::new();
    for _ in 0..rng.random_range(0..25) {
        let desc = &pool.keys[rng.random_range(0..pool.keys.len())];
        let value: Option<Box<[u8]>> = match rng.random_range(0..12) {
            0..=2 => None,
            3 => Some(Box::new([])),
            _ => {
                let len = rng.random_range(1..80);
                Some((0..len).map(|_| rng.random::<u8>()).collect())
            }
        };
        changeset.insert(desc.plain_key(), value);
    }
    changeset
}

/// A whole manifest, slice by slice, as a receiver asks for it.
fn manifest(
    provider: &dyn NodeStorage, snapshot: &EpochId, chunk_size: u64,
) -> (H256, Vec<Vec<u8>>, Vec<TrieProof>) {
    let (mut boundaries, mut proofs) = (vec![], vec![]);
    let mut root = None;
    let mut start: Option<Vec<u8>> = None;
    loop {
        let slice = provider
            .slice_snapshot_for_manifest(
                snapshot,
                start.as_deref(),
                chunk_size,
                3,
            )
            .unwrap()
            .expect("the provider serves the snapshot");
        assert!(root.map_or(true, |r| r == slice.merkle_root));
        root = Some(slice.merkle_root);
        start = slice.chunk_boundaries.last().cloned().or(start);
        boundaries.extend(slice.chunk_boundaries);
        proofs.extend(slice.chunk_boundary_proofs);
        if !slice.has_next {
            break;
        }
    }
    (root.unwrap(), boundaries, proofs)
}

/// Restore `snapshot` on `receiver` from `provider`, the chunks coming in
/// out of order. (The sync drops a chunk that comes twice before the
/// engine sees it; the old engine's restore does not take one.)
fn sync_from(
    receiver: Arc<dyn NodeStorage>, provider: &dyn NodeStorage,
    info: &SnapshotInfo, parent: &SnapshotInfo, synced_root: StateRoot,
    rng: &mut ChaChaRng,
) {
    let id = *info.get_snapshot_epoch_id();
    let (root, boundaries, proofs) = manifest(provider, &id, 400);
    assert_eq!(root, info.merkle_root);
    assert!(boundaries.len() > 3, "too few chunks: {}", boundaries.len());
    let mut restore = receiver
        .begin_snapshot_restore(info, boundaries.clone(), proofs)
        .unwrap();
    let mut ranges: Vec<(Vec<u8>, Option<Vec<u8>>)> = vec![];
    let mut lower = vec![];
    for b in &boundaries {
        ranges.push((lower, Some(b.clone())));
        lower = b.clone();
    }
    ranges.push((lower, None));
    for i in (1..ranges.len()).rev() {
        ranges.swap(i, rng.random_range(0..=i));
    }
    let mut done = std::collections::HashSet::new();
    for (lower, upper) in &ranges {
        let chunk = provider
            .load_snapshot_kv_range(&id, lower, upper.as_deref(), 1 << 20)
            .unwrap()
            .unwrap();
        assert!(!chunk.exceeded_max_rlp_size);
        let values: Vec<Vec<u8>> =
            chunk.values.iter().map(|v| v.to_vec()).collect();
        let first_copy = done.insert((lower.clone(), upper.clone()));
        // A wrong value anywhere in a chunk is refused.
        if first_copy && !values.is_empty() {
            let mut bad = values.clone();
            let i = rng.random_range(0..bad.len());
            bad[i].push(1);
            assert!(
                !restore.restore_chunk(upper, &chunk.keys, bad).unwrap(),
                "a wrong value at {} of {} keys got through",
                i,
                values.len()
            );
        }
        assert!(
            restore.restore_chunk(upper, &chunk.keys, values).unwrap(),
            "chunk {:?}..{:?} of {} keys refused",
            lower,
            upper,
            chunk.keys.len(),
        );
    }
    let finished = receiver.finish_snapshot_restore(
        restore,
        info.clone(),
        Some(parent.clone()),
        synced_root,
    );
    finished.unwrap();
}

/// Both sides of a snapshot sync, each engine serving the other: the old
/// engine restores a snapshot the new one serves and the other way round.
/// Afterwards both run on from the synced epoch and must answer the roots
/// of the node that never synced, and read as each other does.
#[test]
fn snapshot_sync_between_engines() {
    let tmp = tempfile::tempdir().unwrap();
    let old_engine = |name: &str| {
        let dir = tmp.path().join(name);
        std::fs::create_dir_all(&dir).unwrap();
        let conf =
            StorageConfiguration::new_default(dir.to_str().unwrap(), N, 20000);
        Arc::new(StorageManager::new(conf).unwrap())
    };
    let mut rng = ChaChaRng::from_seed([9; 32]);
    let pool = key_pool(&mut rng, 12);
    let a = open_new(&tmp.path().join("a"));
    let o = old_engine("o");

    // The providers run a chain of six periods.
    let n = N as usize;
    let mut chain: Vec<(EpochId, Changeset, StateRoot)> = vec![];
    for h in 0..=6 * n {
        let id = H256::from_low_u64_be(h as u64 + 1);
        let changeset = random_changeset(&mut rng, &pool);
        let parent = match h {
            0 => StorageVersion::Empty,
            _ => StorageVersion::Epoch(chain[h - 1].0),
        };
        let meta = CommitMeta {
            epoch_id: id,
            height: h as u64,
        };
        let root = a.clone().commit(parent, changeset.clone(), meta).unwrap();
        let expect = o.clone().commit(parent, changeset.clone(), meta).unwrap();
        assert_eq!(root, expect, "height {}", h);
        chain.push((id, changeset, root));
    }
    a.wait_for_snapshots();

    let s = 3 * n;
    let sid = chain[s].0;
    let (ap, op): (&dyn NodeStorage, &dyn NodeStorage) = (&*a, &*o);
    assert_eq!(ap.snapshot_height(&sid), Some(s as u64));
    assert_eq!(op.snapshot_height(&sid), Some(s as u64));
    let whole = |p: &dyn NodeStorage| {
        let c = p.load_snapshot_kv_range(&sid, &[], None, u64::MAX).unwrap();
        let c = c.unwrap();
        (c.keys, c.values)
    };
    let mut t = Transcript::new("sync_between_engines");
    let (keys, values) = whole(ap);
    assert_eq!((&keys, &values), (&whole(op).0, &whole(op).1));
    for (k, v) in keys.iter().zip(&values) {
        t.add(SYNC, k);
        t.add(SYNC, v);
    }
    let (a_root, a_bounds, a_proofs) = manifest(ap, &sid, 400);
    let (o_root, o_bounds, o_proofs) = manifest(op, &sid, 400);
    assert_eq!(a_root, o_root);
    assert_eq!(a_bounds, o_bounds, "manifest boundaries");
    assert!(a_proofs == o_proofs, "manifest boundary proofs");
    t.add(SYNC, a_root.as_bytes());
    for (b, p) in a_bounds.iter().zip(&a_proofs) {
        t.add(SYNC, b);
        t.add(SYNC, &rlp::encode(p));
    }
    t.end_step(0);

    let ids = |r: std::ops::RangeInclusive<usize>| {
        r.map(|h| chain[h].0).collect::<Vec<_>>()
    };
    let info = SnapshotInfo {
        snapshot_info_kept_to_provide_sync: Default::default(),
        serve_one_step_sync: false,
        merkle_root: a_root,
        height: s as u64,
        parent_snapshot_epoch_id: chain[s - n].0,
        parent_snapshot_height: (s - n) as u64,
        pivot_chain_parts: ids(s - n + 1..=s),
    };
    // The root of the snapshot below: what the epochs after the synced one
    // name as their snapshot root.
    let parent = SnapshotInfo {
        snapshot_info_kept_to_provide_sync:
            SnapshotKeptToProvideSyncStatus::InfoOnly,
        serve_one_step_sync: false,
        merkle_root: chain[s + 1].2.snapshot_root,
        height: (s - n) as u64,
        parent_snapshot_epoch_id: chain[s - 2 * n].0,
        parent_snapshot_height: (s - 2 * n) as u64,
        pivot_chain_parts: ids(s - 2 * n + 1..=s - n),
    };
    let synced_root = chain[s].2.clone();

    // The receivers have committed genesis, as a node has.
    let b = open_new(&tmp.path().join("b"));
    let o2 = old_engine("o2");
    for e in [b.clone() as Arc<dyn StorageEngine>, o2.clone()] {
        let meta = CommitMeta {
            epoch_id: chain[0].0,
            height: 0,
        };
        e.commit(StorageVersion::Empty, chain[0].1.clone(), meta)
            .unwrap();
    }

    // Each sync shuffles with its own random stream.
    sync_from(
        b.clone(),
        op,
        &info,
        &parent,
        synced_root.clone(),
        &mut ChaChaRng::from_seed([21; 32]),
    );
    sync_from(
        o2.clone(),
        ap,
        &info,
        &parent,
        synced_root,
        &mut ChaChaRng::from_seed([22; 32]),
    );

    assert!(compare_views(&b, &o2, sid, &mut rng, &pool, "synced", &mut t));
    t.end_step(1);
    for h in s + 1..=6 * n {
        let (id, changeset, root) = &chain[h];
        let parent = StorageVersion::Epoch(chain[h - 1].0);
        let meta = CommitMeta {
            epoch_id: *id,
            height: h as u64,
        };
        let got = b.clone().commit(parent, changeset.clone(), meta).unwrap();
        assert_eq!(&got, root, "new receiver, height {}", h);
        let got = o2.clone().commit(parent, changeset.clone(), meta).unwrap();
        assert_eq!(&got, root, "old receiver, height {}", h);
        t.add(ROOTS, &rlp::encode(root));
        assert!(compare_views(
            &b,
            &o2,
            *id,
            &mut rng,
            &pool,
            "after sync",
            &mut t
        ));
        let address = cfx_types::AddressWithSpace {
            address: pool.accounts[0].0,
            space: pool.accounts[0].1,
        };
        if h <= s + n {
            // Both refuse proofs while the synced state stands in for the
            // tries below it.
            let nv = b.clone().open_provable(id).unwrap().unwrap();
            let ov = o2.clone().open_provable(id).unwrap().unwrap();
            assert!(nv.get_storage_root(&address).is_err());
            assert!(ov.get_storage_root(&address).is_err());
        } else {
            let mut cov = ProofCoverage::default();
            compare_proofs(
                &b,
                &o2,
                *id,
                &pool,
                "after sync",
                &mut cov,
                &mut t,
            );
        }
        t.end_step(h);
    }
    t.finish();
}

/// Every start of a node commits the genesis again and opens its state.
/// Once collection has moved the flat store past it, the genesis still has
/// to open, from its delta trie, with the state and root it had.
#[test]
fn genesis_opens_after_collection_and_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("a");
    let mut rng = ChaChaRng::from_seed([11; 32]);
    let pool = key_pool(&mut rng, 12);
    let mut engine = open_new(&dir);
    let n = N as usize;
    let mut pivot = vec![];
    let mut genesis = None;
    for h in 0..=6 * n {
        let id = H256::from_low_u64_be(h as u64 + 1);
        let changeset = random_changeset(&mut rng, &pool);
        let parent = match h {
            0 => StorageVersion::Empty,
            _ => StorageVersion::Epoch(pivot[h - 1]),
        };
        let meta = CommitMeta {
            epoch_id: id,
            height: h as u64,
        };
        let root = engine
            .clone()
            .commit(parent, changeset.clone(), meta)
            .unwrap();
        if h == 0 {
            genesis = Some((id, changeset, meta, root));
        }
        pivot.push(id);
    }
    engine.wait_for_snapshots();
    // Confirmed epoch by epoch, as consensus does; one more period than
    // that is kept by default.
    let mut bound = 0;
    for height in 0..=5 * N as u64 {
        bound = engine.notify_state_confirmed(&Confirmed {
            height,
            pivot: &pivot,
            checkpoint: 0,
            era: 20000,
        });
        engine.wait_for_flat_confirmation();
    }
    assert_eq!(bound, 4 * N as u64);
    let (id, changeset, meta, root) = genesis.unwrap();
    assert!(
        !engine.flat.is_readable(&id.0).unwrap(),
        "the flat store still has the genesis; nothing is tested"
    );

    engine = restart(engine, &dir);
    let again = engine
        .clone()
        .commit(StorageVersion::Empty, changeset.clone(), meta)
        .unwrap();
    assert_eq!(again, root);
    assert_eq!(engine.clone().state_root(&id).unwrap(), Some(root));
    let view = engine
        .clone()
        .open_state(StorageVersion::Epoch(id), OpenOptions::new())
        .unwrap()
        .expect("the genesis opens");
    for desc in &pool.keys {
        let expect = changeset
            .get(&desc.plain_key())
            .cloned()
            .flatten()
            .filter(|v| !v.is_empty());
        assert_eq!(desc.with(|k| view.get(k).unwrap()), expect);
    }
}

/// Below the confirmed height the engine keeps only some delta tries and
/// replays the others from the log when a scan or a proof needs them: an
/// engine that keeps every third height answers every openable epoch's
/// scans and proofs as one that keeps them all.
#[test]
fn replayed_tries_answer_as_kept_ones() {
    let tmp = tempfile::tempdir().unwrap();
    let open = |name: &str, stride: u64| {
        let mut config = EngineConfig::new(tmp.path().join(name), N);
        config.snapshot_cache_bytes = 8 << 20;
        config.flat_confirm_interval = 7;
        config.trie_version_stride = stride;
        StateEngine::open(config).unwrap()
    };
    let all = open("all", 1);
    let some = open("some", 3);
    let mut rng = ChaChaRng::from_seed([13; 32]);
    let pool = key_pool(&mut rng, 12);
    let mut pivot: Vec<EpochId> = vec![];
    for h in 0..=6 * N as usize {
        let id = H256::from_low_u64_be(h as u64 + 1);
        let changeset = random_changeset(&mut rng, &pool);
        let parent = match h {
            0 => StorageVersion::Empty,
            _ => StorageVersion::Epoch(pivot[h - 1]),
        };
        let meta = CommitMeta {
            epoch_id: id,
            height: h as u64,
        };
        let a = all.clone().commit(parent, changeset.clone(), meta).unwrap();
        let b = some.clone().commit(parent, changeset, meta).unwrap();
        assert_eq!(a, b);
        pivot.push(id);
    }
    let confirmed = 5 * N as u64 + 3;
    let mut bound = 0;
    for e in [&all, &some] {
        e.wait_for_snapshots();
        bound = e.notify_state_confirmed(&Confirmed {
            height: confirmed,
            pivot: &pivot,
            checkpoint: 0,
            era: 20000,
        });
        e.wait_for_flat_confirmation();
    }
    let kept = |e: &Arc<StateEngine>| e.tables.read().versions.len();
    assert!(
        kept(&some) < kept(&all),
        "nothing was replayed: {} tries kept, {} with all",
        kept(&some),
        kept(&all)
    );
    let mut replayed = 0;
    for (h, id) in pivot.iter().enumerate() {
        let (Some(a), Some(b)) =
            (all.view(id).unwrap(), some.view(id).unwrap())
        else {
            assert!((h as u64) < bound, "epoch {} does not open", h);
            continue;
        };
        replayed += b.tries.get().is_none() as usize;
        for desc in &pool.keys {
            let pa = desc.with(|k| a.get_with_proof(k).unwrap());
            let pb = desc.with(|k| b.get_with_proof(k).unwrap());
            assert!(pa == pb, "epoch {}", h);
        }
        for (address, space, _) in &pool.accounts {
            let prefix =
                StorageKey::new_account_key(address).with_space(*space);
            let mut sa: Vec<_> = a.iter_prefix(prefix).unwrap().collect();
            let mut sb: Vec<_> = b.iter_prefix(prefix).unwrap().collect();
            sa.sort();
            sb.sort();
            assert_eq!(sa, sb, "epoch {}", h);
        }
    }
    assert!(replayed > 5, "only {} epochs were replayed", replayed);
}
