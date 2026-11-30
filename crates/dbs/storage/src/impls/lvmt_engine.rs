// Copyright 2026 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The LVMT variant of the storage engine, implementing the same
//! `StorageEngine` trait the layered MPT engine implements. The caller
//! chooses between the two at construction time via `StorageConfiguration`.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use cfx_internal_common::StateRootWithAuxInfo;
use parking_lot::Mutex;
use primitives::{EpochId, MerkleHash, StateRoot, StorageKeyWithSpace};

use crate::{
    impls::{errors::*, proof_rpc_pool::ProofRpcPool, state_proof::StateProof},
    state::{Changeset, CommitMeta, StorageView},
    state_manager::{
        ConsensusRecoveryView, OpenOptions, RecoveryPlan, StateConfirmedView,
        StorageEngine, StorageVersion, StoreStatus,
    },
    MptKeyValue, StorageConfiguration,
};

/// An LVMT-backed read view. Wraps the backend state object and converts
/// storage2's error flavor into the storage crate's `Error`.
pub struct LvmtStorageView(storage2::LvmtState);

impl StorageView for LvmtStorageView {
    fn get(
        &self, access_key: StorageKeyWithSpace,
    ) -> Result<Option<Box<[u8]>>> {
        let key = access_key.to_key_bytes();
        self.0.get(&key).map_err(backend_to_storage_err)
    }

    fn iter_prefix(
        &self, access_key_prefix: StorageKeyWithSpace,
    ) -> Result<Box<dyn Iterator<Item = MptKeyValue>>> {
        let lower = access_key_prefix.to_key_bytes();
        let upper = storage2::to_key_prefix_iter_upper_bound(&lower);
        let pairs = self
            .0
            .iter_range(&lower, upper.as_deref())
            .map_err(backend_to_storage_err)?;
        Ok(Box::new(pairs.into_iter().map(|(k, v)| (k, v))))
    }

    /// Hold the LVMT backend read lock once for the whole batch so a caller
    /// (e.g. `GlobalStat::loaded`) that reads many keys up front amortizes
    /// the lock over the batch rather than paying for every entry.
    fn get_batch(
        &self, keys: &[StorageKeyWithSpace],
    ) -> Result<Vec<Option<Box<[u8]>>>> {
        let key_bytes: Vec<Vec<u8>> =
            keys.iter().map(|k| k.to_key_bytes()).collect();
        let key_refs: Vec<&[u8]> =
            key_bytes.iter().map(|k| k.as_slice()).collect();
        self.0.get_batch(&key_refs).map_err(backend_to_storage_err)
    }
}

/// The LVMT state engine. Holds the backend handle (shared with every
/// `LvmtStorageView` it has handed out).
pub struct LvmtStorageEngine {
    manager: Arc<storage2::LvmtStateManager>,
    /// Function-level lock that serializes `notify_state_confirmed` so its
    /// read-compute-write dance against the backend and the openable lower
    /// bound cannot interleave across callers. The unit payload is
    /// intentional: this guard only provides mutual exclusion.
    maintenance_lock: Mutex<()>,
    /// Dedicated single-threaded rayon pools for LVMT proof RPC. Isolates
    /// amt's `par_iter` from the global rayon pool so a burst of proof
    /// requests cannot contend with state commit.
    proof_rpc_pool: Arc<ProofRpcPool>,
    /// Pending-part retention window in commits (= epochs). Non-pivot
    /// branches whose fork point is above `confirmed_height - W` stay
    /// reachable in pending so mining preflight can replay them. Mirrors
    /// the MPT engine's `additional_maintained_snapshot_count ×
    /// snapshot_epoch_count` window on a per-commit granularity — the
    /// layered MPT engine reaps snapshot-period chunks, LVMT reaps per
    /// commit. See `工作总结/T3-step2-lvmt-alignment-draft-2026-11-24.md`
    /// §3 direction A.
    pending_retention_commits: u64,
    /// The snapshots served to peers. A snapshot depends on the commit and
    /// on the receiver's base, so both are the key; preparing one reads
    /// every item of the commit (or of what changed above the base), so it
    /// is done on a thread of its own and the last few are kept.
    exports: Arc<Mutex<ExportCache>>,
    /// The genesis hash, and the genesis root computed by
    /// `preview_genesis_root` at startup. After an import or a GC the
    /// genesis state may no longer be readable; its root is still needed.
    genesis: Mutex<(Option<EpochId>, Option<StateRoot>)>,
    /// Keep every historical state: `enable_single_mpt_storage`, which the
    /// configuration only lets an archive node turn on, keeps the full state
    /// history under the MPT engine.
    keep_full_history: bool,
    /// The historical GC, run on a thread of its own.
    history_gc: Arc<HistoryGc>,
    /// Tests only: refusals still to be made, see
    /// `StorageConfiguration::dev_lvmt_refused_truncations`.
    refused_truncations: std::sync::atomic::AtomicU64,
    refused_imports: std::sync::atomic::AtomicU64,
}

/// Takes one of the refusals still to be made, if any.
fn take_refusal(left: &std::sync::atomic::AtomicU64) -> bool {
    use std::sync::atomic::Ordering;
    left.fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
        .is_ok()
}

#[derive(Default)]
struct HistoryGc {
    running: std::sync::atomic::AtomicBool,
    /// The lowest readable height, as of the last collection.
    floor: std::sync::atomic::AtomicU64,
}

/// A snapshot served to peers: the commit, the receiver's base and the chunk
/// size budget.
type ExportKey = (EpochId, Option<(EpochId, u64)>, usize);

/// The number of snapshots kept prepared for serving.
const MAX_KEPT_EXPORTS: usize = 4;

/// The number of snapshots prepared at the same time.
const MAX_CONCURRENT_EXPORT_PREPARATIONS: usize = 2;

/// How long no new snapshot is prepared after a truncation or an import was
/// refused because one was being prepared: enough for the sync to ask again,
/// so that it is not refused by the next preparation in turn.
const EXPORT_HOLD_AFTER_REFUSAL: Duration = Duration::from_secs(120);

#[derive(Default)]
struct ExportCache {
    /// Most recently used last.
    ready: Vec<(ExportKey, Arc<LvmtExport>)>,
    preparing: Vec<ExportKey>,
    /// Bumped when the history is truncated: a preparation started before
    /// is not kept.
    generation: u64,
    /// Imports under way. The store refuses every import step while a
    /// snapshot is prepared, so none is started meanwhile.
    imports: usize,
    /// No snapshot is started before this: a truncation or an import was
    /// refused and is to be retried.
    held_until: Option<Instant>,
}

impl ExportCache {
    fn may_start_preparing(&self) -> bool {
        self.imports == 0
            && self
                .held_until
                .map_or(true, |until| Instant::now() >= until)
    }

    fn hold_after_refusal(&mut self) {
        self.held_until = Some(Instant::now() + EXPORT_HOLD_AFTER_REFUSAL);
    }
}

/// Counts an import under way in the export cache while it lives.
struct ImportUnderWay(Arc<Mutex<ExportCache>>);

impl Drop for ImportUnderWay {
    fn drop(&mut self) { self.0.lock().imports -= 1; }
}

/// The scalars of an LVMT snapshot manifest, and the ids of its chunks.
#[derive(Clone, Debug)]
pub struct LvmtManifestInfo {
    pub commit: EpochId,
    pub height: u64,
    /// The LVMT state root of the commit: the hash `StateRoot::genesis`
    /// carries for an LVMT state.
    pub state_root: MerkleHash,
    /// The receiver's historical tip the snapshot goes on top of.
    pub base: Option<(EpochId, u64)>,
    pub chunk_ids: Vec<Vec<u8>>,
}

impl LvmtManifestInfo {
    pub fn decode(manifest: &[u8]) -> Result<Self> {
        let (header, chunk_ids) =
            storage2::SnapshotManifestHeader::decode(manifest)
                .map_err(backend_to_storage_err)?;
        Ok(Self {
            commit: s2_to_epoch(header.commit_id),
            height: header.height,
            state_root: s2_to_merkle(header.state_root),
            base: header.base.map(|(c, h)| (s2_to_epoch(c), h)),
            chunk_ids,
        })
    }
}

/// Why the store refused to start an import.
#[derive(Debug)]
pub enum LvmtImportRefused {
    /// The base of the manifest is not the historical tip of the store, e.g.
    /// the tip moved since the request.
    BaseIsNotTheTip(String),
    /// The historical tip is not an ancestor of the snapshot's commit: the
    /// local history is on another fork. Truncate to the common ancestor and
    /// request again.
    BaseNotAncestor,
    /// A snapshot is being prepared for a peer; ask again later. No new one
    /// is started for a while meanwhile.
    ExportBeingPrepared,
    Failed(Error),
}

/// The snapshot of a commit as served to peers. While it lives, historical
/// GC keeps the commit readable.
pub struct LvmtExport(storage2::LvmtSnapshotExport);

impl LvmtExport {
    pub fn manifest_bytes(&self, max_bytes: usize) -> Result<Vec<u8>> {
        self.0
            .manifest_bytes(max_bytes)
            .map_err(backend_to_storage_err)
    }

    pub fn load_chunk(
        &self, chunk_id: &[u8], max_bytes: usize,
    ) -> Result<Vec<u8>> {
        self.0
            .load_chunk(chunk_id, max_bytes)
            .map_err(backend_to_storage_err)
    }
}

/// What applying one chunk did.
pub use storage2::ChunkApplied as LvmtChunkApplied;

/// An import being written; see `LvmtStorageEngine::begin_import`.
/// While it lives, no snapshot is prepared for peers: the store would refuse
/// the import steps meanwhile.
pub struct LvmtImportSession {
    import: storage2::LvmtImport,
    _under_way: ImportUnderWay,
}

impl LvmtImportSession {
    pub fn apply_chunk(&mut self, chunk: &[u8]) -> Result<LvmtChunkApplied> {
        self.import
            .apply_chunk(chunk)
            .map_err(backend_to_storage_err)
    }

    pub fn missing_chunks(&self) -> usize { self.import.missing_chunks() }

    /// Makes the imported commit readable and reopens the store on it, the
    /// pending part dropped.
    pub fn finalize(self) -> Result<EpochId> {
        self.import
            .finalize()
            .map(s2_to_epoch)
            .map_err(backend_to_storage_err)
    }

    /// Takes the store back to the base of the import.
    pub fn abort(self) -> Result<()> {
        self.import.abort().map_err(backend_to_storage_err)
    }
}

impl LvmtStorageEngine {
    /// The historical tip `(commit, height)`: the base an import goes on top
    /// of. `None` without historical commits.
    pub fn historical_tip(&self) -> Result<Option<(EpochId, u64)>> {
        Ok(self
            .manager
            .historical_tip()
            .map_err(backend_to_storage_err)?
            .map(|(c, h)| (s2_to_epoch(c), h)))
    }

    /// The snapshot of `commit` for a receiver whose historical tip is
    /// `base`, if it is prepared. Otherwise starts preparing it on a thread of
    /// its own, unless that is under way or too many are, and returns `None`:
    /// the receiver asks again after its request times out. Preparing reads
    /// every item of the commit (or of what changed above the base), which
    /// is too long for the network thread that serves the request.
    pub fn prepared_snapshot_export(
        &self, commit: &EpochId, base: Option<(EpochId, u64)>,
        max_chunk_bytes: usize,
    ) -> Option<Arc<LvmtExport>> {
        let key = (*commit, base, max_chunk_bytes);
        let generation = {
            let mut cache = self.exports.lock();
            if let Some(i) = cache.ready.iter().position(|(k, _)| *k == key) {
                let entry = cache.ready.remove(i);
                let export = entry.1.clone();
                cache.ready.push(entry);
                return Some(export);
            }
            if cache.preparing.contains(&key)
                || cache.preparing.len() >= MAX_CONCURRENT_EXPORT_PREPARATIONS
            {
                return None;
            }
            if !cache.may_start_preparing() {
                debug!(
                    "LVMT: not preparing the snapshot of {:?} while an import \
                     or a truncation waits",
                    commit
                );
                return None;
            }
            cache.preparing.push(key);
            cache.generation
        };
        info!(
            "LVMT: preparing the snapshot of {:?} for base {:?}",
            commit, base
        );
        let manager = self.manager.clone();
        let exports = self.exports.clone();
        let spawned = std::thread::Builder::new()
            .name("LVMT snapshot export".into())
            .spawn(move || {
                let prepared = manager.prepare_snapshot(
                    epoch_to_s2(&key.0),
                    key.1.map(|(c, h)| (epoch_to_s2(&c), h)),
                    key.2,
                );
                let mut cache = exports.lock();
                cache.preparing.retain(|k| *k != key);
                match prepared {
                    Ok(export) if cache.generation == generation => {
                        info!(
                            "LVMT: the snapshot of {:?} for base {:?} is ready",
                            key.0, key.1
                        );
                        if cache.ready.len() >= MAX_KEPT_EXPORTS {
                            cache.ready.remove(0);
                        }
                        cache.ready.push((key, Arc::new(LvmtExport(export))));
                    }
                    Ok(_) => debug!(
                        "LVMT: the history was truncated while the snapshot \
                         of {:?} was prepared, not kept",
                        key.0
                    ),
                    Err(e) => debug!(
                        "LVMT: cannot prepare the snapshot of {:?} for base \
                         {:?}: {}",
                        key.0,
                        key.1,
                        backend_to_storage_err(e)
                    ),
                }
            });
        if let Err(e) = spawned {
            warn!("LVMT: cannot start preparing a snapshot: {}", e);
            self.exports.lock().preparing.retain(|k| *k != key);
        }
        None
    }

    /// Starts importing the snapshot of an encoded manifest on top of the
    /// historical tip. Chunks are written as they are applied; until
    /// `finalize`, a stop takes the store back to the tip.
    pub fn begin_import(
        &self, manifest: &[u8],
    ) -> std::result::Result<LvmtImportSession, LvmtImportRefused> {
        // Counted before the store is asked, so that no preparation starts
        // in between.
        self.exports.lock().imports += 1;
        let under_way = ImportUnderWay(self.exports.clone());
        let begun = if take_refusal(&self.refused_imports) {
            info!("LVMT: refusing the import as configured for tests");
            Err(storage2::Error::ExportBeingPrepared)
        } else {
            self.manager.begin_import(manifest)
        };
        match begun {
            Ok(import) => Ok(LvmtImportSession {
                import,
                _under_way: under_way,
            }),
            Err(storage2::Error::ExportBeingPrepared) => {
                drop(under_way);
                self.exports.lock().hold_after_refusal();
                Err(LvmtImportRefused::ExportBeingPrepared)
            }
            Err(storage2::Error::BaseIsNotTheTip(msg)) => {
                Err(LvmtImportRefused::BaseIsNotTheTip(msg))
            }
            Err(storage2::Error::BaseNotAncestor) => {
                Err(LvmtImportRefused::BaseNotAncestor)
            }
            Err(e) => Err(LvmtImportRefused::Failed(backend_to_storage_err(e))),
        }
    }

    /// Truncates the historical part to `height`, dropping everything above
    /// it. The state at `height` must be readable. Returns `false` if a
    /// snapshot is being prepared for a peer: nothing was truncated, ask
    /// again later. No new one is started for a while meanwhile.
    pub fn truncate_history(&self, height: u64) -> Result<bool> {
        info!("LVMT: truncating the history to height {}", height);
        {
            let mut cache = self.exports.lock();
            cache.ready.clear();
            cache.generation += 1;
        }
        let truncated = if take_refusal(&self.refused_truncations) {
            info!("LVMT: refusing the truncation as configured for tests");
            Err(storage2::Error::ExportBeingPrepared)
        } else {
            self.manager.truncate_history(height)
        };
        match truncated {
            Ok(()) => Ok(true),
            Err(storage2::Error::ExportBeingPrepared) => {
                info!(
                    "LVMT: a snapshot is being prepared, truncating to height \
                     {} later",
                    height
                );
                self.exports.lock().hold_after_refusal();
                Ok(false)
            }
            Err(e) => Err(backend_to_storage_err(e)),
        }
    }

    pub fn new(conf: StorageConfiguration) -> Result<Self> {
        let historical = conf.path_storage_dir.join("lvmt_historical");
        let pending = conf.path_storage_dir.join("lvmt_pending");
        // cfx-storage2's `LvmtStorage::new` is the recovery hook: on open it
        // runs pending-part recovery when the pending database is non-empty
        // and falls back to a clean bootstrap on failure. Hosting it here is
        // all the host side has to do for LVMT shutdown recovery.
        let had_pending = pending.exists();
        let manager = storage2::LvmtStateManager::new_arc(historical, pending)
            .map_err(backend_to_storage_err)?;
        info!(
            "LVMT storage engine opened (pending_db preexisting = {})",
            had_pending
        );
        let proof_rpc_pool =
            Arc::new(ProofRpcPool::new(conf.lvmt_proof_pool_threads)?);
        // Explicit override wins; otherwise fall back to the MPT engine's
        // equivalent retention window so LVMT's user-visible fork-mining
        // reach stays on parity with MPT by default.
        let pending_retention_commits =
            conf.lvmt_pending_retention_commits.unwrap_or_else(|| {
                u64::from(conf.additional_maintained_snapshot_count)
                    * u64::from(conf.consensus_param.snapshot_epoch_count)
            });
        info!(
            "LVMT pending retention window: {} commits (override={:?}, \
             additional_maintained_snapshot_count={}, snapshot_epoch_count={})",
            pending_retention_commits,
            conf.lvmt_pending_retention_commits,
            conf.additional_maintained_snapshot_count,
            conf.consensus_param.snapshot_epoch_count,
        );
        if conf.dev_lvmt_export_preparation_pause_ms > 0
            || conf.dev_lvmt_export_load_pause_ms > 0
        {
            warn!(
                "LVMT: pausing {} ms in every snapshot preparation and {} ms \
                 in every chunk load, as configured for tests",
                conf.dev_lvmt_export_preparation_pause_ms,
                conf.dev_lvmt_export_load_pause_ms
            );
        }
        // Set even when zero: the pauses are process-wide.
        storage2::set_export_pauses(
            Duration::from_millis(conf.dev_lvmt_export_preparation_pause_ms),
            Duration::from_millis(conf.dev_lvmt_export_load_pause_ms),
        );
        let history_gc = Arc::new(HistoryGc::default());
        history_gc.floor.store(
            manager.history_floor().map_err(backend_to_storage_err)?,
            std::sync::atomic::Ordering::Release,
        );
        let keep_full_history = conf.enable_single_mpt_storage;
        if keep_full_history {
            info!(
                "LVMT keeps the full state history (enable_single_mpt_storage)"
            );
        }
        Ok(Self {
            manager,
            maintenance_lock: Mutex::new(()),
            proof_rpc_pool,
            pending_retention_commits,
            exports: Default::default(),
            genesis: Mutex::new((None, None)),
            keep_full_history,
            history_gc,
            refused_truncations: conf.dev_lvmt_refused_truncations.into(),
            refused_imports: conf.dev_lvmt_refused_imports.into(),
        })
    }

    pub fn proof_rpc_pool(&self) -> &Arc<ProofRpcPool> { &self.proof_rpc_pool }

    /// Reads the committed state at `epoch` and returns the value together
    /// with an LVMT proof against that state's root. Used by the light-node
    /// proof RPC path through `StorageManager::get_with_proof`.
    pub fn get_with_proof(
        &self, epoch: &EpochId, key: StorageKeyWithSpace,
    ) -> Result<(Option<Box<[u8]>>, StateProof)> {
        let state = self
            .manager
            .open_state_at_epoch(epoch_to_s2(epoch))
            .map_err(backend_to_storage_err)?
            .ok_or_else(|| {
                Error::Msg(format!(
                    "LVMT state at epoch {:?} is not available",
                    epoch
                ))
            })?;
        let key_bytes = key.to_key_bytes();
        let (value, proof_bytes) = state
            .get_with_proof(&key_bytes)
            .map_err(backend_to_storage_err)?;
        Ok((value, StateProof::Lvmt(proof_bytes)))
    }

    /// Looks up the state root stored for a given epoch, with the aux info
    /// placeholder slots the on-wire row demands. `Ok(None)` when the epoch
    /// is not readable here, except for the genesis, whose root computed at
    /// startup is returned.
    pub fn state_root_at(
        &self, epoch: &EpochId,
    ) -> Result<Option<StateRootWithAuxInfo>> {
        let state = self
            .manager
            .open_state_at_epoch(epoch_to_s2(epoch))
            .map_err(backend_to_storage_err)?;
        let root = match state.and_then(|s| s.cached_state_root()) {
            Some(root) => Some(lvmt_root(root)),
            None => match &*self.genesis.lock() {
                (Some(genesis), root) if genesis == epoch => root.clone(),
                _ => None,
            },
        };
        Ok(root.map(StateRootWithAuxInfo::from_state_root))
    }

    /// Records the genesis hash, so that `state_root_at` answers for the
    /// genesis once its state is not readable.
    pub fn notify_genesis_hash(&self, genesis_hash: EpochId) {
        self.genesis.lock().0 = Some(genesis_hash);
    }
}

fn epoch_to_s2(id: &EpochId) -> storage2::H256 {
    storage2::H256::from_slice(id.as_bytes())
}

fn s2_to_epoch(h: storage2::H256) -> EpochId {
    EpochId::from_slice(h.as_bytes())
}

fn s2_to_merkle(h: storage2::H256) -> MerkleHash {
    MerkleHash::from_slice(h.as_bytes())
}

fn backend_to_storage_err(e: storage2::Error) -> Error {
    Error::Msg(format!("LVMT backend: {}", e))
}

/// Builds the one state root form the layered engine committed via
/// `StateRoot::genesis`: LVMT condenses a whole state into one hash and
/// parks it on the `delta_root` slot, leaving the snapshot and
/// intermediate-delta slots empty. This matches what the aux info decoder
/// expects after the refactor: its four placeholder slots are zero and
/// `state_root_hash` is the single hash that matters.
fn lvmt_root(single_hash: storage2::H256) -> StateRoot {
    StateRoot::genesis(&s2_to_merkle(single_hash))
}

impl LvmtStorageEngine {
    /// Raises the lowest readable height of the historical part to the
    /// stable checkpoint minus an era, where the MPT engine keeps its era
    /// genesis, and returns the lowest readable height as of the last
    /// collection finished. The engine lowers the floor to the historical tip
    /// and below every snapshot being served. Only a floor above the current
    /// one starts a collection, so the stable checkpoint, which moves an era
    /// at a time, is what triggers the work. Nothing is collected when the
    /// full history is kept.
    ///
    /// Reads between the floor reported and the one applied fail as reads of
    /// any state no longer held: the state availability boundary lags the
    /// collection by one call.
    fn collect_history(&self, view: &dyn StateConfirmedView) -> u64 {
        use std::sync::atomic::Ordering;
        if self.keep_full_history {
            return 0;
        }
        let floor = view
            .stable_checkpoint_height()
            .saturating_sub(view.era_epoch_count());
        let gc = &self.history_gc;
        // It costs time linear in what is collected, under the storage write
        // lock, so it runs on a thread of its own rather than hold up the
        // consensus thread; the floor reported is the one of the last
        // collection. A collection under way covers the next floor too: the
        // next call starts one if the floor is still above.
        if floor > gc.floor.load(Ordering::Acquire)
            && !gc.running.swap(true, Ordering::AcqRel)
        {
            let manager = self.manager.clone();
            let gc_on_thread = gc.clone();
            let spawned = std::thread::Builder::new()
                .name("LVMT history GC".into())
                .spawn(move || {
                    let gc = gc_on_thread;
                    let started = std::time::Instant::now();
                    let applied = match manager.gc_history(floor) {
                        Ok(applied) => {
                            if started.elapsed()
                                > std::time::Duration::from_millis(100)
                            {
                                info!(
                                    "LVMT historical GC to height {} (asked \
                                     {}) took {:?}",
                                    applied,
                                    floor,
                                    started.elapsed()
                                );
                            }
                            Some(applied)
                        }
                        Err(e) => {
                            warn!(
                                "LVMT historical GC to height {} failed: {:?}",
                                floor, e
                            );
                            manager.history_floor().ok()
                        }
                    };
                    if let Some(applied) = applied {
                        gc.floor.store(applied, Ordering::Release);
                    }
                    gc.running.store(false, Ordering::Release);
                });
            if let Err(e) = spawned {
                warn!("LVMT: cannot start the historical GC: {}", e);
                gc.running.store(false, Ordering::Release);
            }
        }
        gc.floor.load(Ordering::Acquire)
    }
}

impl StorageEngine for LvmtStorageEngine {
    fn open_state(
        self: Arc<Self>, version: StorageVersion, _opts: OpenOptions,
    ) -> Result<Option<Box<dyn StorageView>>> {
        match version {
            StorageVersion::Empty => Ok(Some(Box::new(LvmtStorageView(
                self.manager.open_state_for_genesis_write(),
            )))),
            StorageVersion::Epoch(epoch) => {
                let state = self
                    .manager
                    .open_state_at_epoch(epoch_to_s2(&epoch))
                    .map_err(backend_to_storage_err)?;
                Ok(state.map(|s| {
                    Box::new(LvmtStorageView(s)) as Box<dyn StorageView>
                }))
            }
        }
    }

    fn commit(
        self: Arc<Self>, parent: StorageVersion, changeset: Changeset,
        meta: CommitMeta,
    ) -> Result<StateRoot> {
        let mut state = match parent {
            StorageVersion::Empty => {
                self.manager.open_state_for_genesis_write()
            }
            StorageVersion::Epoch(parent_id) => self
                .manager
                .open_state_for_next_epoch(epoch_to_s2(&parent_id))
                .map_err(backend_to_storage_err)?,
        };
        for (key, value) in changeset {
            match value {
                Some(v) => {
                    state.set(&key, v).map_err(backend_to_storage_err)?
                }
                None => state.delete(&key).map_err(backend_to_storage_err)?,
            }
        }
        let root = state
            .commit(epoch_to_s2(&meta.epoch_id))
            .map_err(backend_to_storage_err)?;
        Ok(lvmt_root(root))
    }

    fn preview_genesis_root(
        self: Arc<Self>, changeset: &Changeset,
    ) -> Result<StateRoot> {
        let mut state = self.manager.open_state_for_genesis_write();
        for (key, value) in changeset {
            match value {
                Some(v) => {
                    state.set(key, v.clone()).map_err(backend_to_storage_err)?
                }
                None => state.delete(key).map_err(backend_to_storage_err)?,
            }
        }
        let root =
            state.compute_state_root().map_err(backend_to_storage_err)?;
        let root = lvmt_root(root);
        self.genesis.lock().1 = Some(root.clone());
        Ok(root)
    }

    fn usable_as_base(&self, base: &EpochId) -> Result<bool> {
        Ok(self
            .manager
            .open_state_at_epoch(epoch_to_s2(base))
            .map_err(backend_to_storage_err)?
            .is_some())
    }

    /// LVMT keeps every committed state, so whether a store holds more than
    /// the genesis decides the catch-up path: such a store always replays
    /// from what it holds.
    fn store_status(&self) -> Result<Option<StoreStatus>> {
        let shape =
            self.manager.store_shape().map_err(backend_to_storage_err)?;
        Ok(Some(match shape {
            storage2::StoreShape::Empty => StoreStatus::Empty,
            // The root of a store without history is the first commit, which
            // the client always makes for the genesis.
            storage2::StoreShape::SinglePendingRoot => StoreStatus::GenesisOnly,
            storage2::StoreShape::Other => StoreStatus::Other,
        }))
    }

    /// LVMT does not rebuild snapshots, so the engine never pulls the replay
    /// start height below the one consensus proposed.
    fn plan_recovery(&self, view: &dyn ConsensusRecoveryView) -> RecoveryPlan {
        RecoveryPlan {
            recompute_start_height: view.proposed_recompute_start_height(),
        }
    }

    /// Marks the confirmed epoch as the new pivot, advances the openable
    /// lower bound at snapshot boundaries, and kicks off the
    /// pending-to-history migration plus the pending-area cleanup on a
    /// detached thread.
    ///
    /// The computation of `maintained_state_height_lower_bound` and
    /// `first_available_state_height` mirrors the MPT engine so that the
    /// `StateAvailabilityBoundary` moves at the same cadence under either
    /// backend. The returned value is the new physical openable lower bound;
    /// any failure along the way is logged and the previous bound is kept.
    fn notify_state_confirmed(&self, view: &dyn StateConfirmedView) -> u64 {
        // Serialize concurrent callers so the read-compute-write dance
        // against the backend and the openable lower bound cannot
        // interleave. No deadlock risk: this lock is private to this
        // engine, nothing outside acquires it, and the caller holds no
        // storage locks when it enters here.
        let _guard = self.maintenance_lock.lock();
        let confirmed_height = view.confirmed_height();
        // The lowest readable height, raised first: it does not depend on
        // the pending part, and every return below reports it.
        let floor = self.collect_history(view);

        // The pending part has to cover `(target_height, pivot_tip]`:
        // consensus can still reorg there, mining's blame / deferred-state
        // preflight can replay non-pivot forks there, and RPC reads pivot
        // epoch state out of it. `target_height` sits `pending_retention
        // _commits` below `confirmed_height` so forks whose point is in
        // `(target, confirmed]` stay reachable — the MPT engine's
        // `confirmed - additional_maintained_snapshot_count × snapshot
        // _epoch_count` window, per commit instead of per snapshot period.
        let target_height =
            confirmed_height.saturating_sub(self.pending_retention_commits);
        // Mirrors the MPT engine's `H ≤ physical_openable_lower_bound`
        // short-circuit in `maintain_state_confirmed`: the target has not
        // yet risen above the engine's openable lower bound (0 under LVMT
        // until a historical GC path lands), so nothing to prune or
        // migrate this round.
        if target_height == 0 {
            info!(
                "LVMT notify_state_confirmed: confirmed_height {} within \
                 retention window {} (target {}), skipping maintenance",
                confirmed_height, self.pending_retention_commits, target_height,
            );
            return floor;
        }
        // After an import (or a truncation) the pending part starts right
        // above the historical tip, which can be above the target for a
        // while: nothing to migrate until the target passes it.
        match self.manager.historical_tip() {
            Ok(Some((_, tip_height))) if target_height <= tip_height => {
                debug!(
                    "LVMT notify_state_confirmed: target {} not above the \
                     historical tip {}, skipping maintenance",
                    target_height, tip_height
                );
                return floor;
            }
            Ok(_) => {}
            Err(e) => {
                warn!(
                    "LVMT notify_state_confirmed({}, target {}): historical tip \
                     lookup failed: {:?}; maintenance failed",
                    confirmed_height, target_height, e
                );
                return floor;
            }
        }
        let pivot_hash = match view.pivot_hash_at_height(target_height) {
            Ok(hash) => hash,
            Err(msg) => {
                warn!(
                    "LVMT notify_state_confirmed({}, target {}): pivot lookup failed: {}; maintenance failed",
                    confirmed_height, target_height, msg
                );
                return floor;
            }
        };
        let pivot_s2 = epoch_to_s2(&pivot_hash);

        let non_pivot_removed = match self.manager.make_pivot(pivot_s2) {
            Ok(b) => b,
            Err(e) => {
                warn!(
                    "LVMT notify_state_confirmed({}, target {}): make_pivot failed: {:?}; maintenance failed",
                    confirmed_height, target_height, e
                );
                return floor;
            }
        };
        let adjust_pending_root = match self
            .manager
            .is_newer_than_pending_root(target_height)
        {
            Ok(b) => b,
            Err(e) => {
                warn!(
                    "LVMT notify_state_confirmed({}, target {}): is_newer_than_pending_root failed: {:?}; maintenance failed",
                    confirmed_height, target_height, e
                );
                return floor;
            }
        };

        if non_pivot_removed || adjust_pending_root {
            let migrate = if adjust_pending_root {
                // The engine finds the new root as the ancestor of the
                // given commit at `target_height`. Before cfx-storage2
                // `8e74023` the search started at the commit's parent, so a
                // commit at the target itself was never found; the confirmed
                // pivot block, strictly above the target, is found either
                // way.
                let confirmed_hash =
                    match view.pivot_hash_at_height(confirmed_height) {
                        Ok(hash) => hash,
                        Err(msg) => {
                            warn!(
                                "LVMT notify_state_confirmed({}, target {}): \
                                 pivot lookup failed: {}; maintenance failed",
                                confirmed_height, target_height, msg
                            );
                            return floor;
                        }
                    };
                Some((target_height, epoch_to_s2(&confirmed_hash)))
            } else {
                None
            };
            match self.manager.maintenance_deferred(migrate) {
                Ok(m) => m.spawn(),
                Err(e) => {
                    warn!(
                        "LVMT notify_state_confirmed({}, target {}): maintenance_deferred failed: {:?}; maintenance failed",
                        confirmed_height, target_height, e
                    );
                    return floor;
                }
            }
        }

        // "RPC lowest readable state height": the floor of the historical
        // GC above.
        let first_available_state_height = floor;
        info!(
            "LVMT notify_state_confirmed: confirmed_height {} target {} \
             pending_new_root_height {} first_available_state_height {}",
            confirmed_height,
            target_height,
            target_height,
            first_available_state_height,
        );
        first_available_state_height
    }
}
