//! LVMT storage backend, isolated from the host project's type world.
//!
//! Every value this crate accepts or returns is in cfx-storage2's own types
//! (ethereum-types 0.9, primitive-types 0.7). The storage crate above us
//! lives in ethereum-types 0.16; the two never meet directly — the storage
//! crate hands us 32-byte arrays and treats what it gets back as the state
//! root bytes, same width, no version crossing in either direction.

use std::{
    collections::BTreeMap,
    ops::Bound,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use amt::{AmtParams, CreateMode};
use cfx_storage2::{
    backends::{
        impls::kvdb_rocksdb::WrappedRocksDb, HistoricalTableName,
        PendingTableName,
    },
    verify_lvmt_proof, Applied, ExportPin, HistoricalReader, ImportSession,
    LvmtProof, LvmtStorage, Manifest, ManifestHeader, PendingCleanup,
    PendingSnapshot, PreparedCommit, SnapshotExport, SnapshotSyncError,
    StorageError,
};
pub use ethereum_types::H256;
use once_cell::sync::Lazy;
use parking_lot::RwLock;

pub type PE = ark_bls12_381::Bls12_381;
pub const TEST_LEVEL: usize = 16;

pub static AMT: Lazy<AmtParams<PE>> = Lazy::new(|| {
    let pp_path = Path::new(env!("WORKSPACE_ROOT")).join("pp");
    AmtParams::from_dir_mont(
        pp_path,
        TEST_LEVEL,
        TEST_LEVEL,
        CreateMode::Neither,
        None,
    )
});

/// What every operation this crate exposes can fail with. The upper storage
/// crate converts this into its own `cfx_db_errors::storage::Error`.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("LVMT backend error: {0}")]
    Backend(String),
    #[error("read-only state cannot be written")]
    ReadOnlyState,
    #[error("read-only state has no base to prove against")]
    NoBaseState,
    #[error("state root was asked for before it was computed")]
    StateRootUncomputed,
    #[error("malformed LVMT proof: {0}")]
    MalformedProof(String),
    /// The base of a snapshot is not the historical tip of the store.
    #[error("snapshot base is not the historical tip: {0}")]
    BaseIsNotTheTip(String),
    /// The base of a snapshot is not an ancestor of the snapshot's commit:
    /// the local history is on another fork.
    #[error("snapshot base is not an ancestor of the snapshot's commit")]
    BaseNotAncestor,
    /// A truncation or an import step was refused because a snapshot is
    /// being prepared without the store's lock. Retry once it is done.
    #[error("a snapshot is being prepared")]
    ExportBeingPrepared,
}

pub type Result<T> = std::result::Result<T, Error>;

fn backend_err<E: std::fmt::Debug>(e: E) -> Error {
    Error::Backend(format!("{:?}", e))
}

/// Like `backend_err`, keeping apart the snapshot errors the host acts on.
fn snapshot_err(e: StorageError) -> Error {
    match e {
        StorageError::SnapshotSync(SnapshotSyncError::BaseNotAncestor) => {
            Error::BaseNotAncestor
        }
        StorageError::SnapshotSync(
            e @ SnapshotSyncError::BaseIsNotTheTip { .. },
        ) => Error::BaseIsNotTheTip(e.to_string()),
        StorageError::SnapshotSync(SnapshotSyncError::ExportBeingPrepared) => {
            Error::ExportBeingPrepared
        }
        e => backend_err(e),
    }
}

type Backend = LvmtStorage<
    WrappedRocksDb<HistoricalTableName>,
    WrappedRocksDb<PendingTableName>,
>;

type BackendHistoricalReader = HistoricalReader<
    WrappedRocksDb<HistoricalTableName>,
    WrappedRocksDb<PendingTableName>,
>;

/// A read-only or writable LVMT state view at a given epoch.
pub struct LvmtState {
    backend: Arc<RwLock<Backend>>,
    /// `None` on the writable state used for the genesis commit.
    /// `Some(epoch_id)` on a read-only state (and on a writable state built
    /// for the next epoch of an existing one, where it is the parent's id).
    base_epoch_id: Option<H256>,
    /// `None` on a read-only state. `Some(..)` on a writable state, including
    /// the genesis one.
    changes: Option<BTreeMap<Box<[u8]>, Option<Box<[u8]>>>>,
    /// Filled by `compute_state_root`; `commit` consumes `cached_prepared`
    /// once it has it, skipping the second compute pass.
    cached_state_root: Option<H256>,
    cached_prepared: Option<PreparedCommit>,
}

impl LvmtState {
    pub fn is_writable(&self) -> bool { self.changes.is_some() }

    pub fn get(&self, key: &[u8]) -> Result<Option<Box<[u8]>>> {
        if let Some(changes) = &self.changes {
            if let Some(v) = changes.get(key) {
                return Ok(v.clone());
            }
        }
        if let Some(epoch_id) = self.base_epoch_id {
            let guard = self.backend.read();
            let reader = guard.as_reader().map_err(backend_err)?;
            let value = reader
                .get(epoch_id, key.to_vec().into_boxed_slice())
                .map_err(backend_err)?
                .map(|v| v.get_value())
                .flatten();
            Ok(value)
        } else {
            Ok(None)
        }
    }

    pub fn get_batch(&self, keys: &[&[u8]]) -> Result<Vec<Option<Box<[u8]>>>> {
        let mut results: Vec<Option<Box<[u8]>>> =
            Vec::with_capacity(keys.len());
        let mut need_backend: Vec<(usize, Box<[u8]>)> = Vec::new();

        for (i, key) in keys.iter().enumerate() {
            if let Some(changes) = &self.changes {
                if let Some(v) = changes.get(*key) {
                    results.push(v.clone());
                    continue;
                }
            }
            results.push(None);
            need_backend.push((i, key.to_vec().into_boxed_slice()));
        }

        if !need_backend.is_empty() {
            if let Some(epoch_id) = self.base_epoch_id {
                let guard = self.backend.read();
                let reader = guard.as_reader().map_err(backend_err)?;
                for (idx, key) in need_backend {
                    let value = reader
                        .get(epoch_id, key)
                        .map_err(backend_err)?
                        .map(|v| v.get_value())
                        .flatten();
                    results[idx] = value;
                }
            }
        }

        Ok(results)
    }

    /// Yields every key-value pair the state holds in `[lower, upper)`,
    /// overlaying the pending changeset on top of the base-state iteration.
    pub fn iter_range(
        &self, lower: &[u8], upper: Option<&[u8]>,
    ) -> Result<Vec<(Vec<u8>, Box<[u8]>)>> {
        let lower_box: Box<[u8]> = lower.to_vec().into_boxed_slice();
        let upper_box: Option<Box<[u8]>> =
            upper.map(|u| u.to_vec().into_boxed_slice());

        let mut keys_values: BTreeMap<Box<[u8]>, Box<[u8]>> =
            if let Some(epoch_id) = self.base_epoch_id {
                let guard = self.backend.read();
                let reader = guard.as_reader().map_err(backend_err)?;
                reader
                    .iter_range(epoch_id, lower_box.clone(), upper_box.clone())
                    .map_err(backend_err)?
                    .into_iter()
                    .filter_map(|(k, lvmt_value)| {
                        lvmt_value.get_value().map(|v| (k, v))
                    })
                    .collect()
            } else {
                BTreeMap::new()
            };

        if let Some(changes) = &self.changes {
            let start = Bound::Included(lower_box);
            let end = match upper_box {
                Some(u) => Bound::Excluded(u),
                None => Bound::Unbounded,
            };
            for (key, value) in changes.range((start, end)) {
                match value {
                    Some(v) => {
                        keys_values.insert(key.clone(), v.clone());
                    }
                    None => {
                        keys_values.remove(key);
                    }
                }
            }
        }

        Ok(keys_values
            .into_iter()
            .map(|(k, v)| (k.into_vec(), v))
            .collect())
    }

    pub fn set(&mut self, key: &[u8], value: Box<[u8]>) -> Result<()> {
        self.change(key.to_vec().into_boxed_slice(), Some(value))
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<()> {
        self.change(key.to_vec().into_boxed_slice(), None)
    }

    fn change(
        &mut self, key: Box<[u8]>, value: Option<Box<[u8]>>,
    ) -> Result<()> {
        let map = self.changes.as_mut().ok_or(Error::ReadOnlyState)?;
        map.insert(key, value);
        self.cached_state_root = None;
        self.cached_prepared = None;
        Ok(())
    }

    /// Returns the proof in cfx-storage2's own `LvmtProof::to_bytes()` wire
    /// shape. The caller is responsible for any further wrapping.
    pub fn get_with_proof(
        &self, key: &[u8],
    ) -> Result<(Option<Box<[u8]>>, Vec<u8>)> {
        let epoch_id = self.base_epoch_id.ok_or(Error::NoBaseState)?;
        let guard = self.backend.read();
        let reader = guard.as_reader().map_err(backend_err)?;
        let (value, proof) = reader
            .get_with_proof(epoch_id, key, &AMT)
            .map_err(backend_err)?;
        let value = value.and_then(|v| v.get_value()).map(Into::into);
        Ok((value, proof.to_bytes()))
    }

    /// Computes the state root the current changeset would commit to, and
    /// caches the `PreparedCommit` so a following `commit` call reuses it.
    pub fn compute_state_root(&mut self) -> Result<H256> {
        if let Some(root) = self.cached_state_root {
            return Ok(root);
        }
        let base = self.base_epoch_id;
        let changes_iter = self
            .changes
            .as_ref()
            .into_iter()
            .flat_map(|map| map.iter())
            .map(|(k, v)| (k.clone(), v.clone()));

        let prepared = self
            .backend
            .read()
            .prepare_commit(base, changes_iter, &AMT)
            .map_err(backend_err)?;
        let state_root = prepared.state_root();

        self.cached_state_root = Some(state_root);
        self.cached_prepared = Some(prepared);
        Ok(state_root)
    }

    pub fn cached_state_root(&self) -> Option<H256> { self.cached_state_root }

    /// Writes the changeset to disk under `epoch` and returns the state
    /// root of this commit.
    pub fn commit(&mut self, epoch: H256) -> Result<H256> {
        let changes = self
            .changes
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default();
        let cached_prepared = self.cached_prepared.take();

        let mut guard = self.backend.write();
        let mut manager = guard.as_manager().map_err(backend_err)?;

        if manager
            .query_commit_existence(&epoch)
            .map_err(backend_err)?
        {
            let root = manager
                .get_state_root(epoch)
                .map_err(backend_err)?
                .expect("committed epoch must have a state root");
            self.cached_state_root = Some(root);
            return Ok(root);
        }

        let state_root = match cached_prepared {
            Some(prepared) => manager
                .commit_prepared(epoch, prepared)
                .map_err(backend_err)?,
            None => manager
                .commit(self.base_epoch_id, epoch, changes.into_iter(), &AMT)
                .map_err(backend_err)?,
        };

        self.cached_state_root = Some(state_root);
        Ok(state_root)
    }
}

/// Snapshot write + pending GC handed out by
/// [`LvmtStateManager::maintenance_deferred`]. Both parts are detached from
/// the backend lock; run them on a background thread.
pub struct LvmtMaintenance {
    pub snapshot: Option<PendingSnapshot<WrappedRocksDb<PendingTableName>>>,
    pub cleanup: Option<PendingCleanup<WrappedRocksDb<PendingTableName>>>,
}

impl LvmtMaintenance {
    pub fn spawn(self) {
        if self.snapshot.is_none() && self.cleanup.is_none() {
            return;
        }
        let LvmtMaintenance { snapshot, cleanup } = self;
        let spawned = std::thread::Builder::new()
            .name("lvmt-maintain".into())
            .spawn(move || {
                if let Some(snap) = snapshot {
                    if let Err(e) = snap.run() {
                        log::error!(
                            "LVMT pending snapshot task failed: {:?}",
                            e
                        );
                    }
                }
                if let Some(cleanup) = cleanup {
                    if let Err(e) = cleanup.run() {
                        log::error!(
                            "LVMT pending cleanup task failed: {:?}",
                            e
                        );
                    }
                }
            });
        if let Err(e) = spawned {
            log::error!(
                "failed to spawn LVMT maintenance thread: {:?}; skipping snapshot/cleanup this round",
                e
            );
        }
    }
}

/// The shape of the store, as far as the host's catch-up cares.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreShape {
    /// No commit at all.
    Empty,
    /// No historical commit, and a single pending commit that is the root.
    SinglePendingRoot,
    /// Anything else.
    Other,
}

pub struct LvmtStateManager {
    backend: Arc<RwLock<Backend>>,
}

impl LvmtStateManager {
    pub fn new_arc(
        historical_db_path: PathBuf, pending_db_path: PathBuf,
    ) -> Result<Arc<Self>> {
        let lvmt_storage =
            LvmtStorage::new_from_paths(&historical_db_path, &pending_db_path)
                .map_err(backend_err)?;
        Ok(Arc::new(Self {
            backend: Arc::new(RwLock::new(lvmt_storage)),
        }))
    }

    /// The shape of the store. The pending root sits right above the
    /// historical tip, so a root above height 0 means the historical part
    /// holds commits.
    ///
    /// Takes the write lock: the pending commit list is only reachable
    /// through the manager view.
    pub fn store_shape(&self) -> Result<StoreShape> {
        let mut guard = self.backend.write();
        let manager = guard.as_manager().map_err(backend_err)?;
        let key_value_store = manager.get_key_value_store();
        if key_value_store.get_height_of_root() > 0 {
            return Ok(StoreShape::Other);
        }
        Ok(match key_value_store.pending_commit_ids().len() {
            0 => StoreShape::Empty,
            1 => StoreShape::SinglePendingRoot,
            _ => StoreShape::Other,
        })
    }

    /// Opens a read-only state at the given committed epoch. Returns `None`
    /// when the epoch is not on this node.
    pub fn open_state_at_epoch(
        self: &Arc<Self>, epoch_id: H256,
    ) -> Result<Option<LvmtState>> {
        let maybe_state_root = self
            .backend
            .read()
            .as_reader()
            .map_err(backend_err)?
            .get_state_root(epoch_id)
            .map_err(backend_err)?;
        Ok(maybe_state_root.map(|state_root| LvmtState {
            backend: self.backend.clone(),
            base_epoch_id: Some(epoch_id),
            changes: None,
            cached_state_root: Some(state_root),
            cached_prepared: None,
        }))
    }

    /// Opens a writable state that will commit as the child epoch of
    /// `parent_epoch_id`.
    pub fn open_state_for_next_epoch(
        self: &Arc<Self>, parent_epoch_id: H256,
    ) -> Result<LvmtState> {
        // Warms the key_value_store's CurrentMap to the parent, so that
        // subsequent gets hit the O(1) path. Only a pending commit can be
        // checked out; right after an import the parent is the imported
        // historical commit, and reads go the historical way.
        if let Err(e) = self
            .backend
            .read()
            .as_reader()
            .map_err(backend_err)?
            .checkout_current(parent_epoch_id)
        {
            log::debug!(
                "parent {:?} not checked out (not pending): {:?}",
                parent_epoch_id,
                e
            );
        }
        Ok(LvmtState {
            backend: self.backend.clone(),
            base_epoch_id: Some(parent_epoch_id),
            changes: Some(BTreeMap::new()),
            cached_state_root: None,
            cached_prepared: None,
        })
    }

    /// Opens a writable state whose commit becomes the genesis epoch.
    pub fn open_state_for_genesis_write(self: &Arc<Self>) -> LvmtState {
        LvmtState {
            backend: self.backend.clone(),
            base_epoch_id: None,
            changes: Some(BTreeMap::new()),
            cached_state_root: None,
            cached_prepared: None,
        }
    }

    pub fn make_pivot(&self, commit_id: H256) -> Result<bool> {
        let mut guard = self.backend.write();
        let mut manager = guard.as_manager().map_err(backend_err)?;
        manager.make_pivot(commit_id).map_err(backend_err)
    }

    /// Acquires the backend write lock once, does the lock-held portion of
    /// the pending-to-history migration (when `migrate` is `Some`) and the
    /// snapshot/cleanup bookkeeping, then returns the detached tasks for a
    /// background thread.
    pub fn maintenance_deferred(
        &self, migrate: Option<(u64, H256)>,
    ) -> Result<LvmtMaintenance> {
        let mut guard = self.backend.write();
        let snapshot = if let Some((new_root_height, pivot_commit_id)) = migrate
        {
            guard
                .confirmed_pending_to_history_with_height_deferring_snapshot(
                    new_root_height,
                    pivot_commit_id,
                )
                .map_err(backend_err)?
        } else {
            None
        };
        let cleanup = guard.pending_cleanup().map_err(backend_err)?;
        Ok(LvmtMaintenance { snapshot, cleanup })
    }

    pub fn is_newer_than_pending_root(&self, height: u64) -> Result<bool> {
        Ok(self
            .backend
            .read()
            .as_reader()
            .map_err(backend_err)?
            .is_newer_than_pending_root(height))
    }
}

/// The scalars of an encoded snapshot manifest the host checks against
/// consensus before trusting the rest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotManifestHeader {
    pub commit_id: H256,
    pub height: u64,
    pub state_root: H256,
    /// The receiver's historical tip the snapshot goes on top of; `None` for
    /// an empty store.
    pub base: Option<(H256, u64)>,
}

impl SnapshotManifestHeader {
    /// Decodes the header of an encoded manifest, and the ids of its chunks.
    pub fn decode(manifest: &[u8]) -> Result<(Self, Vec<Vec<u8>>)> {
        let header = ManifestHeader::from_manifest_bytes(manifest)
            .map_err(backend_err)?;
        let manifest = Manifest::from_bytes(manifest).map_err(backend_err)?;
        Ok((
            Self {
                commit_id: header.commit_id,
                height: header.height,
                state_root: header.state_root,
                base: manifest.base,
            },
            manifest.chunk_id_bytes(),
        ))
    }
}

/// The snapshot of one commit as served to peers, see
/// [`LvmtStateManager::prepare_snapshot`]. While it lives, historical GC
/// keeps the commit readable.
pub struct LvmtSnapshotExport {
    source: ExportSource,
    export: SnapshotExport,
    _pin: ExportPin,
}

/// Where the chunks of an export are read from.
enum ExportSource {
    /// A historical commit: read without the store's lock, so commits go on
    /// meanwhile. The store keeps truncations and imports apart from each
    /// load.
    Historical(BackendHistoricalReader),
    /// A commit still in the pending part: read under the store's lock.
    Locked(Arc<RwLock<Backend>>),
}

impl LvmtSnapshotExport {
    pub fn manifest_bytes(&self, max_bytes: usize) -> Result<Vec<u8>> {
        self.export.manifest_bytes(max_bytes).map_err(backend_err)
    }

    /// Must not be called with the store's lock held: a truncation or an
    /// import step holding the write lock may wait for this load to end.
    pub fn load_chunk(
        &self, chunk_id: &[u8], max_bytes: usize,
    ) -> Result<Vec<u8>> {
        match &self.source {
            ExportSource::Historical(reader) => reader
                .load_chunk(&self.export, chunk_id, max_bytes)
                .map_err(backend_err),
            ExportSource::Locked(backend) => {
                let guard = backend.read();
                let reader = guard.as_reader().map_err(backend_err)?;
                self.export
                    .load_chunk(&reader, chunk_id, max_bytes)
                    .map_err(backend_err)
            }
        }
    }
}

/// What applying one chunk of an import did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChunkApplied {
    Accepted,
    /// A data chunk whose anchor chunks are not all applied yet: nothing was
    /// kept, apply the same bytes again later.
    Deferred,
    AlreadyApplied,
}

/// An import of a snapshot being written, see
/// [`LvmtStateManager::begin_import`].
pub struct LvmtImport {
    backend: Arc<RwLock<Backend>>,
    session: ImportSession,
}

impl LvmtImport {
    /// Verifies and writes one encoded chunk.
    pub fn apply_chunk(&mut self, chunk: &[u8]) -> Result<ChunkApplied> {
        let guard = self.backend.read();
        let applied = self
            .session
            .apply_chunk(&*guard, chunk, &AMT)
            .map_err(snapshot_err)?;
        Ok(match applied {
            Applied::Accepted => ChunkApplied::Accepted,
            Applied::Deferred => ChunkApplied::Deferred,
            Applied::AlreadyApplied => ChunkApplied::AlreadyApplied,
        })
    }

    pub fn missing_chunks(&self) -> usize { self.session.missing_chunks() }

    /// Makes the imported commit readable once every chunk is applied, drops
    /// the pending part and reopens the store on the commit.
    pub fn finalize(self) -> Result<H256> {
        let mut guard = self.backend.write();
        self.session.finalize(&mut *guard).map_err(snapshot_err)
    }

    /// Takes the store back to the base of the import.
    pub fn abort(self) -> Result<()> {
        let mut guard = self.backend.write();
        self.session.abort(&mut *guard).map_err(snapshot_err)
    }
}

impl LvmtStateManager {
    /// The historical tip `(commit, height)`, or `None` without historical
    /// commits. An import goes on top of it.
    pub fn historical_tip(&self) -> Result<Option<(H256, u64)>> {
        self.backend
            .read()
            .as_reader()
            .map_err(backend_err)?
            .historical_tip()
            .map_err(backend_err)
    }

    /// Plans the snapshot of `commit` for a receiver whose historical tip is
    /// `base` (`None`: an empty receiver), with chunks of at most
    /// `max_chunk_bytes`.
    ///
    /// A historical commit is planned without the store's lock, so commits
    /// and confirmations go on meanwhile; truncations and import steps are
    /// refused with [`Error::ExportBeingPrepared`] until it is done. A
    /// commit still in the pending part is planned under the read lock.
    /// Must not be called with the store's lock held.
    pub fn prepare_snapshot(
        &self, commit: H256, base: Option<(H256, u64)>, max_chunk_bytes: usize,
    ) -> Result<LvmtSnapshotExport> {
        let reader = self.backend.read().historical_reader();
        match reader.prepare_snapshot_with_base(commit, base, max_chunk_bytes) {
            Ok(export) => {
                let height = export.header().height;
                let guard = self.backend.read();
                let pin = guard.pin_export(height);
                // GC does nothing while an export is being prepared, and the
                // height is pinned from here on; in between, GC may have
                // passed it, which leaves an export that cannot be served.
                let floor = guard.history_floor().map_err(backend_err)?;
                if floor > height {
                    return Err(Error::Backend(format!(
                        "the history was collected above the snapshot at \
                         height {} (floor {}) while it was prepared",
                        height, floor
                    )));
                }
                log::info!(
                    "LVMT snapshot of {:?} prepared without the store's lock",
                    commit
                );
                Ok(LvmtSnapshotExport {
                    source: ExportSource::Historical(reader),
                    export,
                    _pin: pin,
                })
            }
            // Not historical: still in the pending part, or unknown.
            Err(StorageError::SnapshotSync(
                SnapshotSyncError::CommitNotFound(_),
            )) => {
                let guard = self.backend.read();
                let reader = guard.as_reader().map_err(backend_err)?;
                let export = reader
                    .prepare_snapshot_with_base(commit, base, max_chunk_bytes)
                    .map_err(snapshot_err)?;
                let pin = guard.pin_export(export.header().height);
                log::info!(
                    "LVMT snapshot of {:?} is in the pending part, prepared \
                     under the store's lock",
                    commit
                );
                Ok(LvmtSnapshotExport {
                    source: ExportSource::Locked(self.backend.clone()),
                    export,
                    _pin: pin,
                })
            }
            Err(e) => Err(snapshot_err(e)),
        }
    }

    /// Starts importing the snapshot of an encoded manifest on top of the
    /// historical tip. Fails with [`Error::BaseIsNotTheTip`] or
    /// [`Error::BaseNotAncestor`] when the manifest does not fit the store.
    pub fn begin_import(&self, manifest: &[u8]) -> Result<LvmtImport> {
        let mut guard = self.backend.write();
        let session =
            guard.begin_import(manifest, &AMT).map_err(snapshot_err)?;
        Ok(LvmtImport {
            backend: self.backend.clone(),
            session,
        })
    }

    /// Removes an unfinished import, going back to its base.
    pub fn abort_import(&self) -> Result<bool> {
        self.backend.write().abort_import().map_err(snapshot_err)
    }

    /// Truncates the historical part to `height`, dropping everything above
    /// it, the pending part included. The state at `height` must be readable.
    pub fn truncate_history(&self, height: u64) -> Result<()> {
        self.backend
            .write()
            .truncate_history(height)
            .map_err(snapshot_err)
    }

    /// Raises the lowest readable height to `floor`, lowered to the
    /// historical tip and to the lowest exported height; returns the floor
    /// applied.
    pub fn gc_history(&self, floor: u64) -> Result<u64> {
        self.backend.write().gc_history(floor).map_err(backend_err)
    }

    pub fn history_floor(&self) -> Result<u64> {
        self.backend.read().history_floor().map_err(backend_err)
    }
}

/// Verifies an LVMT proof produced by [`LvmtState::get_with_proof`].
/// Returns `Ok(Some(value))` if the key is present (empty value = deleted),
/// `Ok(None)` if the key was never written, and `Err` if the proof does not
/// check out against `state_root`.
/// Tests only: every later snapshot preparation of a historical commit, and
/// every chunk load of such a snapshot, pauses this long once the store keeps
/// it apart from truncations and imports (zero: no pause). A truncation or an
/// import begun meanwhile is refused during a preparation, and waits for a
/// load. Preparations of a pending commit do not pause.
pub fn set_export_pauses(preparation: Duration, load: Duration) {
    cfx_storage2::export_pauses::set_preparation_pause(preparation);
    cfx_storage2::export_pauses::set_load_pause(load);
}

pub fn verify_lvmt(
    state_root: &H256, key: &[u8], proof_bytes: &[u8],
) -> Result<Option<Box<[u8]>>> {
    let proof = LvmtProof::from_bytes(proof_bytes)
        .map_err(|e| Error::MalformedProof(format!("{:?}", e)))?;
    let proven = verify_lvmt_proof(&AMT, state_root, key, &proof)
        .map_err(|e| Error::Backend(format!("proof invalid: {:?}", e)))?;
    Ok(proven.and_then(|v| v.get_value()))
}

/// Computes the exclusive upper bound a key prefix translates into for a
/// range iteration. Returns `None` when the prefix is all-`0xff`, meaning
/// the iteration runs to the end.
pub fn to_key_prefix_iter_upper_bound(key_prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = key_prefix.to_vec();
    if upper.is_empty() {
        return None;
    }
    let len = upper.len();
    for i in 0..len {
        if upper[len - 1 - i] == 255 {
            upper[len - 1 - i] = 0;
        } else {
            upper[len - 1 - i] += 1;
            return Some(upper);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use std::{sync::mpsc, thread, time::Duration};

    use super::*;

    fn epoch(n: u64) -> H256 { H256::from_low_u64_be(n + 1) }

    /// A store with commits at heights `0..=top` on one chain, each writing
    /// a key of its own, and the history migrated up to `historical`: the
    /// pending root goes to the height above it.
    fn store(dir: &Path, top: u64, historical: u64) -> Arc<LvmtStateManager> {
        let manager = LvmtStateManager::new_arc(
            dir.join("historical"),
            dir.join("pending"),
        )
        .unwrap();
        let mut state = manager.open_state_for_genesis_write();
        state.set(b"key-0", b"value-0".to_vec().into()).unwrap();
        state.commit(epoch(0)).unwrap();
        for n in 1..=top {
            let mut state =
                manager.open_state_for_next_epoch(epoch(n - 1)).unwrap();
            let key = format!("key-{}", n);
            let value = format!("value-{}", n);
            state
                .set(key.as_bytes(), value.into_bytes().into())
                .unwrap();
            state.commit(epoch(n)).unwrap();
        }
        let maintenance = manager
            .maintenance_deferred(Some((historical + 1, epoch(top))))
            .unwrap();
        if let Some(snapshot) = maintenance.snapshot {
            snapshot.run().unwrap();
        }
        if let Some(cleanup) = maintenance.cleanup {
            cleanup.run().unwrap();
        }
        assert_eq!(
            manager.historical_tip().unwrap(),
            Some((epoch(historical), historical))
        );
        manager
    }

    fn import(
        manager: &Arc<LvmtStateManager>, export: &LvmtSnapshotExport,
    ) -> H256 {
        let manifest = export.manifest_bytes(usize::MAX).unwrap();
        let (_, chunk_ids) = SnapshotManifestHeader::decode(&manifest).unwrap();
        let mut session = manager.begin_import(&manifest).unwrap();
        let mut deferred = vec![];
        for id in &chunk_ids {
            let chunk = export.load_chunk(id, usize::MAX).unwrap();
            if session.apply_chunk(&chunk).unwrap() == ChunkApplied::Deferred {
                deferred.push(chunk);
            }
        }
        for chunk in deferred {
            assert_ne!(
                session.apply_chunk(&chunk).unwrap(),
                ChunkApplied::Deferred
            );
        }
        session.finalize().unwrap()
    }

    /// A historical commit is exported through the reader that holds no
    /// borrow of the store: its chunks load while another thread holds the
    /// store's write lock, as a commit does. The export imports into an
    /// empty store with the sender's state root.
    #[test]
    fn historical_export_does_not_take_the_lock() {
        let dir = tempfile::tempdir().unwrap();
        let sender = store(&dir.path().join("sender"), 8, 5);
        let export = sender.prepare_snapshot(epoch(3), None, 1 << 16).unwrap();
        assert!(matches!(export.source, ExportSource::Historical(_)));

        let manifest = export.manifest_bytes(usize::MAX).unwrap();
        let (_, chunk_ids) = SnapshotManifestHeader::decode(&manifest).unwrap();
        let export = Arc::new(export);
        let (locked_tx, locked_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let backend = sender.backend.clone();
        let writer = thread::spawn(move || {
            let _guard = backend.write();
            locked_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        locked_rx.recv().unwrap();
        let (loaded_tx, loaded_rx) = mpsc::channel();
        {
            let export = export.clone();
            let id = chunk_ids[0].clone();
            thread::spawn(move || {
                loaded_tx.send(export.load_chunk(&id, usize::MAX)).unwrap();
            });
        }
        let loaded = loaded_rx.recv_timeout(Duration::from_secs(30));
        release_tx.send(()).unwrap();
        writer.join().unwrap();
        assert!(
            matches!(loaded, Ok(Ok(_))),
            "a chunk did not load while the write lock was held"
        );

        let empty = LvmtStateManager::new_arc(
            dir.path().join("receiver").join("historical"),
            dir.path().join("receiver").join("pending"),
        )
        .unwrap();
        assert_eq!(import(&empty, &export), epoch(3));
        assert_eq!(
            empty
                .open_state_at_epoch(epoch(3))
                .unwrap()
                .unwrap()
                .get(b"key-3")
                .unwrap()
                .as_deref(),
            Some(&b"value-3"[..])
        );
    }

    /// A commit still in the pending part is exported under the lock, and
    /// imports the same way.
    #[test]
    fn pending_export_takes_the_lock() {
        let dir = tempfile::tempdir().unwrap();
        let sender = store(&dir.path().join("sender"), 8, 5);
        let export = sender.prepare_snapshot(epoch(7), None, 1 << 16).unwrap();
        assert!(matches!(export.source, ExportSource::Locked(_)));
        let empty = LvmtStateManager::new_arc(
            dir.path().join("receiver").join("historical"),
            dir.path().join("receiver").join("pending"),
        )
        .unwrap();
        assert_eq!(import(&empty, &export), epoch(7));
    }

    /// A commit the store does not have is not exported either way.
    #[test]
    fn unknown_commit_is_not_exported() {
        let dir = tempfile::tempdir().unwrap();
        let sender = store(dir.path(), 4, 2);
        assert!(sender.prepare_snapshot(epoch(100), None, 1 << 16).is_err());
    }
}
