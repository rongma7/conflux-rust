// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

use crate::{
    leaves::FlatLeaves,
    meta::MetaDb,
    record::EpochRecord,
    view::{EmptyView, EpochView, FullStateView, Tries},
};
use cfx_state_trie::{
    delta_key::{
        delta_mpt_padding, storage_key_from_delta_mpt_key,
        to_delta_mpt_key_bytes, GENESIS_DELTA_MPT_KEY_PADDING,
    },
    snapshot::SnapshotStore,
    TrieVersion,
};
use cfx_storage::{
    Changeset, CommitMeta, ConsensusRecoveryView, Error, OpenOptions,
    RecoveryPlan, Result, StateConfirmedView, StorageEngine, StorageVersion,
    StorageView,
};
use log::{debug, info, warn};
use parking_lot::{Condvar, Mutex, RwLock};
use primitives::{
    EpochId, MerkleHash, StateRoot, StorageKeyWithSpace, MERKLE_NULL_NODE,
    NULL_EPOCH,
};
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, OnceLock,
    },
    time::Instant,
};
use storage2_flat::{
    CommitOutcome, ConfirmLimits, FlatMemory, FlatStore, RocksDbMemory,
};

#[derive(Clone, Debug)]
pub struct EngineConfig {
    /// The engine keeps everything under this directory: `flat` (the
    /// values), `snapshot` (the snapshot node table), `meta` (the epoch
    /// records and the changeset log).
    pub path: PathBuf,
    /// N, the length of a snapshot period.
    pub snapshot_epoch_count: u32,
    /// How many periods below the confirmed height are maintained; what
    /// stays openable reaches one to two periods further down, see
    /// `first_openable_height`.
    pub additional_maintained_snapshot_count: u32,
    /// Below the confirmed height, the delta tries kept in memory: those of
    /// period ends and of heights that are multiples of this; the others
    /// are replayed from the log when a scan or a proof needs them.
    pub trie_version_stride: u64,
    /// Block cache of the snapshot node table.
    pub snapshot_cache_bytes: usize,
    /// The memtables of the snapshot node table, all columns together.
    pub snapshot_write_buffer_bytes: usize,
    /// Never raise the history floor of the flat store: the state of every
    /// confirmed epoch stays readable through it.
    pub archive: bool,
    /// With `archive`: the height from which every confirmed epoch's whole
    /// state is served, by plain reads of the flat store, once its layers
    /// are collected (the old engine's single MPT); the space it is served
    /// for, if only one.
    pub full_state_start_height: Option<u64>,
    pub full_state_space: Option<cfx_types::Space>,
    /// Move the flat store's confirmed part up once the confirmed height is
    /// this far above where it was last moved.
    pub flat_confirm_interval: u64,
    /// Which snapshots below the openable bound stay to serve snapshot sync.
    pub sync_snapshots: SyncSnapshots,
    /// The block caches and write buffers of the flat store's two
    /// databases; `None`: cfx-storage2's defaults.
    pub flat_memory: Option<FlatMemory>,
    /// The changes each batch of a flat store confirmation writes at most;
    /// `None`: cfx-storage2's default. A batch goes into one write buffer
    /// whole, so with a small `flat_memory` it must be small too.
    pub flat_confirm_changes: Option<usize>,
    /// The threads that make a snapshot version, a pool of the engine's
    /// own: the merge is background work with periods of time to finish,
    /// it must not take every core from the reads, the commits and the
    /// databases, nor hold up the other users of rayon's global pool.
    pub snapshot_merge_threads: usize,
}

/// The old engine's `provide_more_snapshot_for_sync` and the two switches
/// that refine it. Its other rule, `multiple_of_<m>`, never keeps anything
/// there (the flag it waits for is never set), so it has no counterpart.
#[derive(Clone, Debug)]
pub struct SyncSnapshots {
    /// `checkpoint`: the snapshots at the stable checkpoint and at every
    /// era boundary above it.
    pub stable_checkpoint: bool,
    /// With `stable_checkpoint`: also the snapshot one period below each of
    /// those (`keep_snapshot_before_stable_checkpoint`).
    pub before_stable_checkpoint: bool,
    /// With `stable_checkpoint`: also the snapshot one era below the stable
    /// checkpoint (`keep_era_genesis_snapshot`).
    pub era_genesis: bool,
}

impl SyncSnapshots {
    /// Whether the main-chain snapshot at `height` stays: the old engine's
    /// `extra_snapshots_to_keep_predicate`.
    pub(crate) fn keep(
        &self, height: u64, n: u64, checkpoint: u64, era: u64,
    ) -> bool {
        if !self.stable_checkpoint {
            return false;
        }
        let on_era = |h: u64| h >= checkpoint && (h - checkpoint) % era == 0;
        if on_era(height) {
            return true;
        }
        if on_era(height + n) {
            return self.before_stable_checkpoint;
        }
        self.era_genesis && height == checkpoint.saturating_sub(era)
    }
}

impl EngineConfig {
    pub fn new(path: PathBuf, snapshot_epoch_count: u32) -> Self {
        EngineConfig {
            path,
            snapshot_epoch_count,
            additional_maintained_snapshot_count: 1,
            trie_version_stride: 500,
            snapshot_cache_bytes: 256 << 20,
            snapshot_write_buffer_bytes: 256 << 20,
            archive: false,
            full_state_start_height: None,
            full_state_space: None,
            flat_confirm_interval: 1000,
            sync_snapshots: SyncSnapshots {
                stable_checkpoint: true,
                before_stable_checkpoint: true,
                era_genesis: false,
            },
            // About 1 GiB in all, measured at mainnet scale: below the old
            // engine's memory, still faster than it.
            flat_memory: Some(FlatMemory {
                historical: RocksDbMemory {
                    block_cache_mib: 384,
                    write_buffer_mib: 384,
                },
                pending: RocksDbMemory {
                    block_cache_mib: 64,
                    write_buffer_mib: 192,
                },
            }),
            // Well below a quarter of the smallest write buffer of a
            // history table under the budget above.
            flat_confirm_changes: Some(16384),
            snapshot_merge_threads: 4,
        }
    }
}

/// The state engine: values in the flat store (①), the delta and
/// intermediate tries in memory (②), the snapshot trie as a node table
/// (③), the changeset log (④) and the epoch records (⑤).
pub struct StateEngine {
    config: EngineConfig,
    pub(crate) flat: Arc<FlatStore>,
    pub(crate) snapshots: SnapshotStore,
    /// Where the snapshot merges run; see
    /// [`EngineConfig::snapshot_merge_threads`].
    merge_pool: rayon::ThreadPool,
    pub(crate) meta: MetaDb,
    pub(crate) tables: RwLock<Tables>,
    /// Commits are serialized; so are collections against them.
    pub(crate) commit_lock: Mutex<()>,
    /// Snapshot versions being made, by the epoch they are the state of.
    making: Mutex<HashMap<EpochId, Arc<Making>>>,
    /// The confirmed height the flat store was last moved to.
    pub(crate) flat_confirmed: AtomicU64,
    flat_confirming: Arc<AtomicBool>,
    /// The openable lower bound published by the last collection.
    bound: AtomicU64,
    /// The maintained height the last collection ran for. The bound moves
    /// once a period; the tries below the confirmed height go with every
    /// confirmation.
    collected_for: AtomicU64,
    /// The snapshots kept for sync below the openable bound, by height.
    pub(crate) sync_kept: Mutex<HashMap<EpochId, u64>>,
    /// The intermediate height of the bound when the kept snapshots were
    /// last decided; kept across restarts.
    sync_period: AtomicU64,
}

#[derive(Default)]
pub(crate) struct Tables {
    pub records: HashMap<EpochId, Arc<EpochRecord>>,
    /// The delta trie version each epoch left, for the epochs that can
    /// still be opened or are an intermediate layer of one.
    pub versions: HashMap<EpochId, TrieVersion>,
}

#[derive(Default)]
struct Making {
    result: Mutex<Option<std::result::Result<MerkleHash, String>>>,
    done: Condvar,
}

fn err(msg: impl Into<String>) -> Error { Error::Msg(msg.into()) }

/// The lowest height that stays openable when the state at `maintained` has
/// to be kept: the first epoch after the snapshot that state is built on.
/// This is between one and two periods below `maintained`, and moves one
/// period at a time. Nodes have always answered reads that far back.
fn first_openable_height(maintained: u64, n: u32) -> u64 {
    let intermediate =
        maintained - crate::node::delta_height(maintained, n) as u64;
    match intermediate.saturating_sub(n as u64) {
        0 => 0,
        snapshot => snapshot + 1,
    }
}

/// The delta trie key of a plain key.
fn delta_key(
    key: &[u8], padding: &cfx_state_trie::delta_key::DeltaMptKeyPadding,
) -> Vec<u8> {
    to_delta_mpt_key_bytes(
        &StorageKeyWithSpace::from_key_bytes_unchecked(key),
        padding,
    )
}

impl StateEngine {
    pub fn open(config: EngineConfig) -> Result<Arc<Self>> {
        std::fs::create_dir_all(&config.path)
            .map_err(|e| err(format!("create {:?}: {}", config.path, e)))?;
        let mut flat = FlatStore::open_with_memory(
            &config.path.join("flat"),
            config.flat_memory,
        )
        .map_err(|e| err(e.to_string()))?;
        if let Some(changes) = config.flat_confirm_changes {
            flat = flat.with_confirm_limits(ConfirmLimits { changes });
        }
        let snapshots = SnapshotStore::open_with_write_buffers(
            &config.path.join("snapshot"),
            config.snapshot_cache_bytes,
            config.snapshot_write_buffer_bytes,
        )
        .map_err(err)?;
        if snapshots.version_ids().is_empty() {
            // The snapshot of the first two periods is the empty state.
            snapshots
                .finish_bulk(
                    NULL_EPOCH,
                    cfx_state_trie::snapshot::RootParts::empty(),
                )
                .map_err(err)?;
        }
        let meta = MetaDb::open(&config.path.join("meta")).map_err(err)?;
        // A snapshot sync replaces every version; a crash after that and
        // before the entries go leaves entries whose version is gone.
        let sync_kept = meta
            .sync_snapshots()
            .map_err(err)?
            .into_iter()
            .filter(|(e, _)| snapshots.root(e).is_some())
            .collect();
        let sync_period = meta.sync_period().map_err(err)?.unwrap_or(u64::MAX);
        let flat_confirmed = flat
            .historical_tip()
            .map_err(|e| err(e.to_string()))?
            .map_or(0, |(_, h)| h);
        let merge_pool = rayon::ThreadPoolBuilder::new()
            .num_threads(config.snapshot_merge_threads.max(1))
            .thread_name(|_| "snapshot merge".into())
            .build()
            .map_err(|e| err(format!("snapshot merge pool: {}", e)))?;
        let engine = StateEngine {
            config,
            merge_pool,
            flat: Arc::new(flat),
            snapshots,
            meta,
            tables: Default::default(),
            commit_lock: Mutex::new(()),
            making: Default::default(),
            flat_confirmed: AtomicU64::new(flat_confirmed),
            flat_confirming: Default::default(),
            bound: AtomicU64::new(0),
            collected_for: AtomicU64::new(0),
            sync_kept: Mutex::new(sync_kept),
            sync_period: AtomicU64::new(sync_period),
        };
        engine.load()?;
        Ok(Arc::new(engine))
    }

    pub(crate) fn n(&self) -> u32 { self.config.snapshot_epoch_count }

    /// Rebuild the delta trie versions from the log, period by period.
    fn load(&self) -> Result<()> {
        let started = Instant::now();
        let mut records = self.meta.records().map_err(err)?;
        records.sort_by_key(|(_, r)| r.height);
        let mut tables = self.tables.write();
        let mut replayed = 0usize;
        for (epoch, record) in records {
            // The first epoch of a period (its parent is its intermediate
            // epoch) starts from an empty trie; the parent's record may be
            // collected by then.
            let base = match &record.parent {
                None => Some(TrieVersion::new()),
                Some(p) if *p == record.intermediate_id => {
                    Some(TrieVersion::new())
                }
                Some(p) => tables.versions.get(p).cloned(),
            };
            if record.synced_parent_root.is_some() {
                // A synced epoch has no delta trie of its own here.
                tables.versions.insert(epoch, TrieVersion::new());
                tables.records.insert(epoch, Arc::new(record));
                continue;
            }
            let changeset = self.meta.changeset(&epoch).map_err(err)?;
            if let (Some(mut version), Some(changeset)) = (base, changeset) {
                for (k, v) in &changeset {
                    version.insert(
                        &delta_key(k, &record.delta_padding),
                        v.clone().unwrap_or_default(),
                    );
                    replayed += 1;
                }
                if version.merkle_root() != record.delta_root {
                    return Err(err(format!(
                        "the log of epoch {:?} replays to a delta root other \
                         than the recorded one",
                        epoch
                    )));
                }
                tables.versions.insert(epoch, version);
            }
            tables.records.insert(epoch, Arc::new(record));
        }
        info!(
            "state engine: loaded {} epochs, {} delta tries, {} writes \
             replayed in {:?}",
            tables.records.len(),
            tables.versions.len(),
            replayed,
            started.elapsed()
        );
        Ok(())
    }

    /// The record of an epoch that can be opened, and its delta and
    /// intermediate tries if they are kept (`None`: replayed when needed,
    /// see [`StateEngine::epoch_tries`]).
    fn openable(
        &self, epoch: &EpochId,
    ) -> Result<Option<(Arc<EpochRecord>, Option<Tries>)>> {
        let found = {
            let tables = self.tables.read();
            let Some(record) = tables.records.get(epoch).cloned() else {
                return Ok(None);
            };
            let intermediate = match &record.intermediate_padding {
                None => Some(None),
                Some(_) => tables
                    .versions
                    .get(&record.intermediate_id)
                    .cloned()
                    .map(Some),
            };
            let tries = match (tables.versions.get(epoch), intermediate) {
                (Some(d), Some(i)) => Some((d.clone(), i)),
                // Above the bound every epoch stays openable, its delta
                // trie kept or replayable from the log (see `collect`).
                _ if record.height >= self.bound.load(Ordering::Acquire) => {
                    None
                }
                _ => return Ok(None),
            };
            (record, tries)
        };
        // Before the first snapshot the tries hold the whole state, so an
        // epoch there stays open after the flat store dropped it: the
        // genesis, which every start opens, is one.
        if found.0.snapshot_id != NULL_EPOCH
            && !self
                .flat
                .is_readable(&epoch.0)
                .map_err(|e| err(e.to_string()))?
        {
            return Ok(None);
        }
        Ok(Some(found))
    }

    /// The delta trie of `epoch`: kept, or replayed from the log onto the
    /// nearest ancestor whose trie is kept, or onto the empty trie its
    /// period starts from. `None` when the epoch or a log is gone.
    pub(crate) fn delta_version(
        &self, epoch: &EpochId,
    ) -> Result<Option<TrieVersion>> {
        let mut chain = Vec::new();
        let start = {
            let tables = self.tables.read();
            let mut e = *epoch;
            loop {
                if let Some(v) = tables.versions.get(&e) {
                    break v.clone();
                }
                let Some(r) = tables.records.get(&e) else {
                    return Ok(None);
                };
                if r.synced_parent_root.is_some() {
                    // Its trie is always kept; gone, it is collected.
                    return Ok(None);
                }
                chain.push((e, r.clone()));
                match r.parent {
                    Some(p) if p != r.intermediate_id => e = p,
                    _ => break TrieVersion::new(),
                }
            }
        };
        let mut version = start;
        for (e, r) in chain.iter().rev() {
            let Some(changeset) = self.meta.changeset(e).map_err(err)? else {
                return Ok(None);
            };
            Self::apply(&mut version, r, &changeset);
        }
        if let Some((e, r)) = chain.first() {
            if version.merkle_root() != r.delta_root {
                return Err(err(format!(
                    "the log of epoch {:?} replays to a delta root other than \
                     the recorded one",
                    e
                )));
            }
        }
        Ok(Some(version))
    }

    /// The delta and intermediate tries of an epoch, replayed if not kept.
    pub(crate) fn epoch_tries(
        &self, epoch: &EpochId, record: &EpochRecord,
    ) -> Result<Tries> {
        let gone = |e: &EpochId| {
            err(format!("the delta trie of epoch {:?} is collected", e))
        };
        let delta = self.delta_version(epoch)?.ok_or_else(|| gone(epoch))?;
        let intermediate = match &record.intermediate_padding {
            None => None,
            Some(_) => Some(
                self.delta_version(&record.intermediate_id)?
                    .ok_or_else(|| gone(&record.intermediate_id))?,
            ),
        };
        Ok((delta, intermediate))
    }

    /// The root of snapshot version `id`, whose base is version `base`;
    /// made now if it is not made yet.
    fn snapshot_root(
        self: &Arc<Self>, id: &EpochId, base: &EpochId,
    ) -> std::result::Result<MerkleHash, String> {
        if *id == NULL_EPOCH {
            return Ok(MERKLE_NULL_NODE);
        }
        if let Some(root) = self.snapshots.root(id) {
            return Ok(root);
        }
        let making = self.start_making(*id, *base);
        let mut result = making.result.lock();
        while result.is_none() {
            making.done.wait(&mut result);
        }
        result.clone().unwrap()
    }

    /// Make snapshot version `id` on a thread of its own, unless it is
    /// made or being made.
    fn start_making(
        self: &Arc<Self>, id: EpochId, base: EpochId,
    ) -> Arc<Making> {
        let mut making = self.making.lock();
        if let Some(m) = making.get(&id) {
            return m.clone();
        }
        let m = Arc::new(Making::default());
        if let Some(root) = self.snapshots.root(&id) {
            *m.result.lock() = Some(Ok(root));
            return m;
        }
        making.insert(id, m.clone());
        let engine = self.clone();
        let task = m.clone();
        std::thread::Builder::new()
            .name("snapshot merge".into())
            .spawn(move || {
                let result = engine.make_snapshot(&id, &base);
                if let Err(e) = &result {
                    warn!(
                        "state engine: making snapshot {:?} failed: {}",
                        id, e
                    );
                }
                *task.result.lock() = Some(result);
                task.done.notify_all();
                engine.making.lock().remove(&id);
            })
            .expect("spawn the snapshot merge thread");
        m
    }

    /// Snapshot version `id` = version `base` with the delta trie `id` left
    /// merged in. The leaves are read from the flat store at `base`.
    fn make_snapshot(
        &self, id: &EpochId, base: &EpochId,
    ) -> std::result::Result<MerkleHash, String> {
        let started = Instant::now();
        let version = self
            .delta_version(id)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("no delta trie of epoch {:?}", id))?;
        let mut changes: Vec<(Vec<u8>, Option<Box<[u8]>>)> = version
            .iter_prefix(&[])
            .into_iter()
            .map(|(k, v)| {
                let key = storage_key_from_delta_mpt_key(&k).to_key_bytes();
                (key, (!v.is_empty()).then_some(v))
            })
            .collect();
        changes.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let collected = started.elapsed();
        let leaves = FlatLeaves::new(&self.flat, base.0);
        let report = self
            .merge_pool
            .install(|| self.snapshots.merge(base, *id, &changes, &leaves))?;
        info!(
            "state engine: snapshot {:?} made from {:?}: {} changes, root \
             {:?}, {:?} (collect {:?}, merge {:?} of which leaves {} in \
             {:?}, write {:?}), rows read {} written {} deleted {}",
            id,
            base,
            changes.len(),
            report.root,
            started.elapsed(),
            collected,
            report.compute,
            leaves.reads.load(Ordering::Relaxed),
            std::time::Duration::from_nanos(
                leaves.read_ns.load(Ordering::Relaxed)
            ),
            report.undo + report.write,
            report.rows_read,
            report.rows_written,
            report.rows_deleted,
        );
        Ok(report.root)
    }

    /// Whether a snapshot version is made, for tests and measurements.
    /// The snapshot versions being made now, by the epoch they are the
    /// state of.
    pub fn snapshots_in_progress(&self) -> Vec<EpochId> {
        self.making.lock().keys().copied().collect()
    }

    pub fn snapshot_made(&self, id: &EpochId) -> bool {
        self.snapshots.root(id).is_some()
    }

    /// Wait until no snapshot version is being made.
    pub fn wait_for_snapshots(&self) {
        loop {
            let pending: Vec<Arc<Making>> =
                self.making.lock().values().cloned().collect();
            if pending.is_empty() {
                return;
            }
            for m in pending {
                let mut result = m.result.lock();
                while result.is_none() {
                    m.done.wait(&mut result);
                }
            }
        }
    }

    pub fn record(&self, epoch: &EpochId) -> Option<Arc<EpochRecord>> {
        self.tables.read().records.get(epoch).cloned()
    }

    /// The layout the child of `parent` is committed in, and the delta
    /// version it starts from.
    fn child_layout(
        self: &Arc<Self>, parent: StorageVersion,
    ) -> Result<(EpochRecord, TrieVersion)> {
        let StorageVersion::Epoch(p) = parent else {
            return Ok((
                EpochRecord {
                    parent: None,
                    height: 0,
                    delta_height: 0,
                    snapshot_id: NULL_EPOCH,
                    snapshot_root: MERKLE_NULL_NODE,
                    intermediate_id: NULL_EPOCH,
                    intermediate_root: MERKLE_NULL_NODE,
                    intermediate_padding: None,
                    delta_padding: GENESIS_DELTA_MPT_KEY_PADDING.clone(),
                    delta_root: MERKLE_NULL_NODE,
                    synced_parent_root: None,
                },
                TrieVersion::new(),
            ));
        };
        let unavailable = || {
            err(format!(
                "commit: the parent version {:?} is not available",
                parent
            ))
        };
        let pr = self.record(&p).ok_or_else(unavailable)?;
        let pv = self.delta_version(&p)?.ok_or_else(unavailable)?;
        if let Some(snapshot_root) = pr.synced_parent_root {
            // The child of the epoch a snapshot sync restored. The old
            // engine has neither the snapshot below the synced epoch nor
            // its delta trie: the synced state, which is both merged, is
            // read as the snapshot layer, under the root of the snapshot
            // below; the intermediate layer has the synced epoch's delta
            // root and nothing to read, and no padding, which also keeps
            // the synced snapshot from being made again.
            if pr.delta_height != self.n() {
                return Err(err(format!(
                    "the synced epoch {:?} is not a snapshot boundary",
                    p
                )));
            }
            let intermediate_root = pr.delta_root;
            return Ok((
                EpochRecord {
                    parent: Some(p),
                    height: pr.height + 1,
                    delta_height: 1,
                    snapshot_id: p,
                    snapshot_root,
                    intermediate_id: p,
                    intermediate_root,
                    intermediate_padding: None,
                    delta_padding: delta_mpt_padding(
                        &snapshot_root,
                        &intermediate_root,
                    ),
                    delta_root: MERKLE_NULL_NODE,
                    synced_parent_root: None,
                },
                TrieVersion::new(),
            ));
        }
        if pr.delta_height == self.n() {
            // The child of a boundary epoch starts a period: the snapshot
            // moves up to the parent's intermediate epoch, the parent's
            // delta trie becomes the intermediate layer.
            let snapshot_id = pr.intermediate_id;
            let snapshot_root = self
                .snapshot_root(&snapshot_id, &pr.snapshot_id)
                .map_err(err)?;
            let intermediate_root = pr.delta_root;
            Ok((
                EpochRecord {
                    parent: Some(p),
                    height: pr.height + 1,
                    delta_height: 1,
                    snapshot_id,
                    snapshot_root,
                    intermediate_id: p,
                    intermediate_root,
                    intermediate_padding: Some(pr.delta_padding.clone()),
                    delta_padding: delta_mpt_padding(
                        &snapshot_root,
                        &intermediate_root,
                    ),
                    delta_root: MERKLE_NULL_NODE,
                    synced_parent_root: None,
                },
                TrieVersion::new(),
            ))
        } else {
            Ok((
                EpochRecord {
                    parent: Some(p),
                    height: pr.height + 1,
                    delta_height: pr.delta_height + 1,
                    delta_root: MERKLE_NULL_NODE,
                    synced_parent_root: None,
                    ..(*pr).clone()
                },
                pv,
            ))
        }
    }

    fn apply(
        version: &mut TrieVersion, record: &EpochRecord, changeset: &Changeset,
    ) {
        for (k, v) in changeset {
            // An empty value is a tombstone, as `None` is.
            version.insert(
                &delta_key(k, &record.delta_padding),
                v.clone().unwrap_or_default(),
            );
        }
    }

    fn commit_inner(
        self: &Arc<Self>, parent: StorageVersion, changeset: Changeset,
        meta: CommitMeta,
    ) -> Result<StateRoot> {
        let _serial = self.commit_lock.lock();
        let epoch = meta.epoch_id;
        let (mut record, mut version) = self.child_layout(parent)?;
        Self::apply(&mut version, &record, &changeset);
        record.delta_root = version.merkle_root();

        if let Some(existing) = self.record(&epoch) {
            if existing.state_root() != record.state_root()
                || existing.parent != record.parent
            {
                return Err(err(format!(
                    "epoch {:?} committed again with a different state",
                    epoch
                )));
            }
            if self.tables.read().versions.contains_key(&epoch) {
                return Ok(record.state_root());
            }
        }

        let flat_changes = changeset
            .iter()
            .map(|(k, v)| {
                let v = v.clone().filter(|v| !v.is_empty());
                (Box::from(k.as_slice()), v)
            })
            .collect();
        match self
            .flat
            .commit(record.parent.map(|p| p.0), epoch.0, flat_changes)
            .map_err(|e| err(e.to_string()))?
        {
            CommitOutcome::Added | CommitOutcome::AlreadyPresent => {}
            // Every start commits the genesis again; once the flat store
            // has moved past it, its state is served from its delta trie.
            CommitOutcome::ParentMissing if record.parent.is_none() => {}
            CommitOutcome::ParentMissing => {
                return Err(err(format!(
                    "commit: the flat store cannot take epoch {:?} on {:?}",
                    epoch, parent
                )))
            }
        }
        self.meta.put(&epoch, &record, &changeset).map_err(err)?;
        let root = record.state_root();
        let trigger = record.intermediate_padding.is_some()
            && record.delta_height >= self.n() / 3;
        let (snapshot_id, intermediate_id) =
            (record.snapshot_id, record.intermediate_id);
        {
            let mut tables = self.tables.write();
            tables.records.insert(epoch, Arc::new(record));
            tables.versions.insert(epoch, version);
        }
        if trigger && !self.snapshot_made(&intermediate_id) {
            self.start_making(intermediate_id, snapshot_id);
        }
        debug!("state engine: committed {:?}, {:?}", epoch, root);
        Ok(root)
    }

    /// Move the flat store's confirmed part up, on a thread of its own.
    fn confirm_flat(&self, view: &dyn StateConfirmedView) {
        let confirmed = view.confirmed_height();
        let last = self.flat_confirmed.load(Ordering::Acquire);
        if confirmed < last + self.config.flat_confirm_interval {
            return;
        }
        if self.flat_confirming.swap(true, Ordering::AcqRel) {
            return;
        }
        let pivot = match view.pivot_hash_at_height(confirmed) {
            Ok(p) => p,
            Err(e) => {
                warn!("state engine: no pivot at {}: {}", confirmed, e);
                self.flat_confirming.store(false, Ordering::Release);
                return;
            }
        };
        self.flat_confirmed.store(confirmed, Ordering::Release);
        let flat = self.flat.clone();
        let running = self.flat_confirming.clone();
        std::thread::Builder::new()
            .name("flat store confirmation".into())
            .spawn(move || {
                match flat.confirm(confirmed, &pivot.0) {
                    Ok(t) => info!(
                        "state engine: flat store confirmed to {}: {:?}",
                        confirmed, t
                    ),
                    Err(e) => warn!(
                        "state engine: flat store confirmation to {} failed: {}",
                        confirmed, e
                    ),
                }
                // Let go of the store before saying so: whoever waits for
                // this may close the engine and open its directory again.
                drop(flat);
                running.store(false, Ordering::Release);
            })
            .expect("spawn the flat store confirmation thread");
    }

    /// Wait until no confirmation of the flat store is running.
    pub fn wait_for_flat_confirmation(&self) {
        while self.flat_confirming.load(Ordering::Acquire) {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    /// Forget everything below `bound` that no epoch at `bound` or above
    /// needs, except the snapshots kept for sync.
    fn collect(
        &self, bound: u64, view: &dyn StateConfirmedView,
    ) -> std::result::Result<(), String> {
        let _serial = self.commit_lock.lock();
        let n = self.n() as u64;
        let mut tables = self.tables.write();
        let openable: Vec<Arc<EpochRecord>> = tables
            .records
            .values()
            .filter(|r| r.height >= bound)
            .cloned()
            .collect();
        let mut versions: HashSet<EpochId> = tables
            .records
            .iter()
            .filter(|(_, r)| r.height >= bound)
            .map(|(e, _)| *e)
            .collect();
        let mut periods = HashSet::new();
        let mut snapshots = HashSet::new();
        let mut floor = bound;
        for r in &openable {
            versions.insert(r.intermediate_id);
            periods.insert(r.intermediate_id);
            if let Some(ir) = tables.records.get(&r.intermediate_id) {
                periods.insert(ir.intermediate_id);
            }
            snapshots.insert(r.snapshot_id);
            snapshots.insert(r.intermediate_id);
            floor = floor.min(
                if r.snapshot_id == NULL_EPOCH {
                    0
                } else {
                    (r.height - r.delta_height as u64).saturating_sub(n)
                },
            );
        }
        // Keep the records and the log of every period a kept delta trie
        // is in, so that a restart can replay it.
        let dropped: Vec<EpochId> = tables
            .records
            .iter()
            .filter(|(e, r)| {
                r.height < bound
                    && !versions.contains(e)
                    && !periods.contains(&r.intermediate_id)
            })
            .map(|(e, _)| *e)
            .collect();
        // Below the confirmed height no epoch is built on any more, and
        // reads go to the flat store: keep the tries of the period ends
        // (the intermediate tries and snapshots to come) and of every
        // `trie_version_stride`-th height, and replay the others from the
        // log when a scan or a proof needs them.
        let confirmed = view.confirmed_height();
        let stride = self.config.trie_version_stride.max(1);
        let t = &mut *tables;
        let records = &t.records;
        t.versions.retain(|e, _| {
            versions.contains(e)
                && records.get(e).map_or(true, |r| {
                    r.height >= confirmed
                        || r.height % stride == 0
                        || r.delta_height == 0
                        || r.delta_height == self.n()
                        || r.synced_parent_root.is_some()
                })
        });
        for e in &dropped {
            tables.records.remove(e);
        }
        drop(tables);
        self.meta.remove(&dropped)?;

        let making: HashSet<EpochId> =
            self.making.lock().keys().copied().collect();
        let unneeded: Vec<EpochId> = self
            .snapshots
            .version_ids()
            .into_iter()
            .filter(|id| !snapshots.contains(id) && !making.contains(id))
            .collect();
        let to_drop = self.keep_for_sync(bound, &unneeded, view)?;
        for id in &to_drop {
            self.snapshots.drop_version(id)?;
        }
        // Serving a kept snapshot reads its whole state from the flat store.
        if let Some(h) = self.sync_kept.lock().values().min() {
            floor = floor.min(*h);
        }
        if !self.config.archive {
            self.flat.raise_floor(floor).map_err(|e| e.to_string())?;
        }
        debug!(
            "state engine: collected below {}: {} records dropped, flat \
             floor {}",
            bound,
            dropped.len(),
            floor
        );
        Ok(())
    }
}

impl StateEngine {
    /// The state of a committed epoch, with what only this engine offers
    /// on it: proofs and storage roots.
    /// Decide which of the snapshot versions no openable epoch needs stay
    /// for sync, and record the decision; the others are returned, to be
    /// dropped. Only main-chain snapshots are kept; one kept earlier is
    /// dropped once the rule no longer keeps it (the checkpoint moved up).
    /// Like the old engine, which skips a maintenance round while the
    /// bound stays in one period, a kept snapshot is only reconsidered
    /// once the bound enters a new period.
    fn keep_for_sync(
        &self, bound: u64, unneeded: &[EpochId], view: &dyn StateConfirmedView,
    ) -> std::result::Result<Vec<EpochId>, String> {
        let n = self.n() as u64;
        let period = bound - crate::node::delta_height(bound, self.n()) as u64;
        let new_period = self.sync_period.load(Ordering::Acquire) != period;
        let checkpoint = view.stable_checkpoint_height();
        let era = view.era_epoch_count();
        let rule = &self.config.sync_snapshots;
        let mut kept = self.sync_kept.lock();
        let (mut added, mut removed, mut to_drop) = (vec![], vec![], vec![]);
        for id in unneeded {
            if *id == NULL_EPOCH {
                // The empty state of the first two periods; nothing to sync.
                to_drop.push(*id);
                continue;
            }
            let height = match kept.get(id) {
                Some(h) => Some(*h),
                None => {
                    self.flat.commit_height(&id.0).ok().flatten().filter(|h| {
                        view.pivot_hash_at_height(*h).ok() == Some(*id)
                    })
                }
            };
            match height {
                Some(_) if kept.contains_key(id) && !new_period => {}
                Some(h) if rule.keep(h, n, checkpoint, era) => {
                    if !kept.contains_key(id) {
                        added.push((*id, h));
                    }
                }
                _ => {
                    if kept.contains_key(id) {
                        removed.push(*id);
                    }
                    to_drop.push(*id);
                }
            }
        }
        // Recorded before the versions go: a crash in between leaves a
        // version without an entry, decided again at the next collection.
        self.meta.update_sync_snapshots(
            Some(period).filter(|_| new_period),
            &added,
            &removed,
        )?;
        self.sync_period.store(period, Ordering::Release);
        for (id, h) in added {
            info!("state engine: snapshot {:?} at {} kept for sync", id, h);
            kept.insert(id, h);
        }
        for id in removed {
            info!("state engine: snapshot {:?} no longer kept for sync", id);
            kept.remove(&id);
        }
        Ok(to_drop)
    }

    pub fn view(
        self: &Arc<Self>, epoch: &EpochId,
    ) -> Result<Option<EpochView>> {
        let Some((record, tries)) = self.openable(epoch)? else {
            return Ok(None);
        };
        let tries_only = record.snapshot_id == NULL_EPOCH
            && !self
                .flat
                .is_readable(&epoch.0)
                .map_err(|e| err(e.to_string()))?;
        Ok(Some(EpochView {
            engine: self.clone(),
            epoch: *epoch,
            record,
            tries: tries.map(OnceLock::from).unwrap_or_default(),
            tries_only,
        }))
    }
}

impl StateEngine {
    /// The whole state of a confirmed epoch whose layers are collected, on
    /// an archive node that serves full states from its height.
    pub(crate) fn full_state_view(
        self: &Arc<Self>, epoch: &EpochId,
    ) -> Result<Option<FullStateView>> {
        let Some(start) = self.config.full_state_start_height else {
            return Ok(None);
        };
        if !self.config.archive
            || !self
                .flat
                .is_readable(&epoch.0)
                .map_err(|e| err(e.to_string()))?
        {
            return Ok(None);
        }
        match self
            .flat
            .commit_height(&epoch.0)
            .map_err(|e| err(e.to_string()))?
        {
            Some(h) if h >= start => Ok(Some(FullStateView {
                engine: self.clone(),
                epoch: *epoch,
            })),
            _ => Ok(None),
        }
    }

    pub(crate) fn full_state_config(
        &self,
    ) -> (Option<u64>, Option<cfx_types::Space>) {
        (
            self.config.full_state_start_height,
            self.config.full_state_space,
        )
    }
}

impl StorageEngine for StateEngine {
    fn open_state(
        self: Arc<Self>, version: StorageVersion, _opts: OpenOptions,
    ) -> Result<Option<Box<dyn StorageView>>> {
        let StorageVersion::Epoch(epoch) = version else {
            return Ok(Some(Box::new(EmptyView)));
        };
        if let Some(v) = self.view(&epoch)? {
            return Ok(Some(Box::new(v)));
        }
        Ok(self
            .full_state_view(&epoch)?
            .map(|v| Box::new(v) as Box<dyn StorageView>))
    }

    fn commit(
        self: Arc<Self>, parent: StorageVersion, changeset: Changeset,
        meta: CommitMeta,
    ) -> Result<StateRoot> {
        self.commit_inner(parent, changeset, meta)
    }

    fn preview_genesis_root(
        self: Arc<Self>, changeset: &Changeset,
    ) -> Result<StateRoot> {
        let (mut record, mut version) =
            self.child_layout(StorageVersion::Empty)?;
        Self::apply(&mut version, &record, changeset);
        record.delta_root = version.merkle_root();
        Ok(record.state_root())
    }

    fn usable_as_base(&self, base: &EpochId) -> Result<bool> {
        Ok(self.openable(base)?.is_some())
    }

    /// Every commit is durable once `commit` returns, so the replay can
    /// start where consensus proposes.
    fn plan_recovery(&self, view: &dyn ConsensusRecoveryView) -> RecoveryPlan {
        RecoveryPlan {
            recompute_start_height: view.proposed_recompute_start_height(),
        }
    }

    fn notify_state_confirmed(&self, view: &dyn StateConfirmedView) -> u64 {
        self.confirm_flat(view);
        let gap = self.config.additional_maintained_snapshot_count as u64
            * self.n() as u64;
        let maintained = view.confirmed_height().saturating_sub(gap);
        let current = self.bound.load(Ordering::Acquire);
        let bound = first_openable_height(maintained, self.n()).max(current);
        debug!(
            "state engine: state confirmed at height {}, \
             first_available_state_height {}",
            view.confirmed_height(),
            bound
        );
        if maintained <= self.collected_for.load(Ordering::Acquire) {
            return current;
        }
        match self.collect(bound, view) {
            Ok(()) => {
                self.bound.store(bound, Ordering::Release);
                self.collected_for.store(maintained, Ordering::Release);
                bound
            }
            Err(e) => {
                warn!(
                    "state engine: collecting below {} failed: {}; retried \
                     at the next confirmation",
                    bound, e
                );
                current
            }
        }
    }
}
