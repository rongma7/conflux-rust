// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! What the node asks of the engine beyond execution: proofs, the state
//! export, and both sides of a snapshot sync.

use crate::{
    engine::StateEngine,
    proof::to_trie_proof,
    record::EpochRecord,
    view::{EpochView, FullStateView},
    FlatLeaves,
};
use cfx_state_trie::{
    delta_key::delta_mpt_padding,
    nibbles::key_to_nibbles,
    snapshot::{self, Builder},
    TrieVersion,
};
use cfx_storage::{
    Changeset, Error, ExportableState, NodeStorage, ProvableState, Result,
    SnapshotChunkVerifier, SnapshotInfo, SnapshotKvChunk,
    SnapshotManifestSlice, SnapshotRestore, StateProof, StorageRootProof,
    TrieProof,
};
use cfx_types::{AddressWithSpace, Space};
use log::info;
use malloc_size_of::MallocSizeOfOps;
use primitives::{
    EpochId, StateRoot, StorageKeyWithSpace, StorageRoot, NULL_EPOCH,
};
use std::{
    sync::{atomic::Ordering, Arc},
    time::Instant,
};
use storage2_flat::{FlatStore, ImportSession};

fn err(msg: impl Into<String>) -> Error { Error::Msg(msg.into()) }

fn flat_err(e: storage2_flat::Error) -> Error { err(e.to_string()) }

/// Keys read from the flat store at a time when scanning a range.
const SCAN_BATCH: usize = 4096;

/// The size the old snapshot sync counts for one entry: the RLP string
/// lengths of the key and the value.
fn rlp_str_len(len: usize) -> u64 {
    if len <= 55 {
        len as u64 + 1
    } else {
        let mut len_of_len = 0u64;
        while (len >> (8 * len_of_len)) > 0 {
            len_of_len += 1;
        }
        len as u64 + 1 + len_of_len
    }
}

fn rlp_key_value_len(key_len: usize, value_len: usize) -> u64 {
    rlp_str_len(key_len) + rlp_str_len(value_len)
}

/// Every entry in `[from, to)` of the flat store at `commit`, in key order,
/// handed to `f` until it answers `false`.
fn scan(
    flat: &FlatStore, commit: &EpochId, from: &[u8], to: Option<&[u8]>,
    mut f: impl FnMut(&[u8], &[u8]) -> Result<bool>,
) -> Result<()> {
    let mut start = from.to_vec();
    loop {
        let batch = flat
            .range(&commit.0, &start, to, SCAN_BATCH)
            .map_err(flat_err)?;
        let full = batch.len() == SCAN_BATCH;
        for (k, v) in &batch {
            if !f(k, v)? {
                return Ok(());
            }
        }
        match batch.last() {
            Some((k, _)) if full => {
                start = k.to_vec();
                start.push(0);
            }
            _ => return Ok(()),
        }
    }
}

/// The smallest key above every key starting with `prefix`; `None` when
/// there is none.
fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut p = prefix.to_vec();
    while p.last() == Some(&0xff) {
        p.pop();
    }
    *p.last_mut()? += 1;
    Some(p)
}

impl EpochView {
    /// An epoch of the period after a snapshot sync, which has the synced
    /// state whole but not the tries below it: the old engine refuses
    /// proofs there, and so does this one.
    fn check_provable(&self, op: &'static str) -> Result<()> {
        if self.record.intermediate_padding.is_none()
            && self.record.intermediate_id != NULL_EPOCH
        {
            return Err(Error::UnsupportedByFreshlySyncedSnapshot(op).into());
        }
        Ok(())
    }
}

impl ProvableState for EpochView {
    fn state_root(&self) -> Result<StateRoot> { Ok(self.record.state_root()) }

    fn get_with_proof(
        &self, key: StorageKeyWithSpace,
    ) -> Result<(Option<Box<[u8]>>, StateProof)> {
        self.check_provable("proof")?;
        EpochView::get_with_proof(self, key)
    }

    fn get_storage_root(
        &self, address: &AddressWithSpace,
    ) -> Result<StorageRoot> {
        self.check_provable("proof")?;
        EpochView::get_storage_root(self, address)
    }

    fn get_storage_root_with_proof(
        &self, address: &AddressWithSpace,
    ) -> Result<(StorageRoot, StorageRootProof)> {
        self.check_provable("proof")?;
        EpochView::get_storage_root_with_proof(self, address)
    }
}

/// An epoch's state for the export, restricted to one space if asked.
pub struct ExportView {
    view: EpochView,
    space: Option<Space>,
}

impl cfx_storage::StorageView for ExportView {
    fn get(&self, key: StorageKeyWithSpace) -> Result<Option<Box<[u8]>>> {
        self.view.get(key)
    }

    fn iter_prefix(
        &self, prefix: StorageKeyWithSpace,
    ) -> Result<Box<dyn Iterator<Item = cfx_storage::MptKeyValue>>> {
        self.view.iter_prefix(prefix)
    }
}

impl ExportableState for ExportView {
    /// The old engine's three-step traversal, the snapshot layer streamed
    /// from the flat store rather than collected.
    fn read_all_with_callback(
        &mut self, prefix: StorageKeyWithSpace,
        callback: &mut dyn FnMut(cfx_storage::MptKeyValue),
        only_account_key: bool,
    ) -> Result<()> {
        let keep = |k: &[u8]| {
            let key = StorageKeyWithSpace::from_key_bytes_unchecked(k);
            if let Some(space) = self.space {
                if key.space != space {
                    return false;
                }
            }
            !only_account_key
                || matches!(key.key, primitives::StorageKey::AccountKey(_))
        };
        let (upper, seen) = self.view.upper_layers(&prefix);
        for (k, v) in upper {
            if keep(&k) {
                callback((k, v));
            }
        }
        let r = &self.view.record;
        if r.snapshot_id == NULL_EPOCH {
            return Ok(());
        }
        let plain = prefix.to_key_bytes();
        let end = prefix_end(&plain);
        scan(
            &self.view.engine.flat,
            &r.snapshot_id,
            &plain,
            end.as_deref(),
            |k, v| {
                if !seen.contains(k) && keep(k) {
                    callback((k.to_vec(), v.into()));
                }
                Ok(true)
            },
        )
    }
}

/// The whole state of an archived epoch for the export.
pub struct FullExportView {
    view: FullStateView,
    space: Option<Space>,
}

impl cfx_storage::StorageView for FullExportView {
    fn get(&self, key: StorageKeyWithSpace) -> Result<Option<Box<[u8]>>> {
        self.view.get(key)
    }

    fn iter_prefix(
        &self, prefix: StorageKeyWithSpace,
    ) -> Result<Box<dyn Iterator<Item = cfx_storage::MptKeyValue>>> {
        self.view.iter_prefix(prefix)
    }
}

impl ExportableState for FullExportView {
    fn read_all_with_callback(
        &mut self, prefix: StorageKeyWithSpace,
        callback: &mut dyn FnMut(cfx_storage::MptKeyValue),
        only_account_key: bool,
    ) -> Result<()> {
        let space = self.space;
        let plain = prefix.to_key_bytes();
        let end = prefix_end(&plain);
        scan(
            &self.view.engine.flat,
            &self.view.epoch,
            &plain,
            end.as_deref(),
            |k, v| {
                let key = StorageKeyWithSpace::from_key_bytes_unchecked(k);
                if space.map_or(true, |s| key.space == s)
                    && (!only_account_key
                        || matches!(
                            key.key,
                            primitives::StorageKey::AccountKey(_)
                        ))
                {
                    callback((k.to_vec(), v.into()));
                }
                Ok(true)
            },
        )
    }
}

/// A snapshot being restored into the flat store: the chunks are checked
/// against the manifest, then written as an import of the synced epoch.
struct FlatRestore {
    verifier: SnapshotChunkVerifier,
    session: ImportSession<Arc<FlatStore>>,
}

impl SnapshotRestore for FlatRestore {
    fn restore_chunk(
        &mut self, upper_bound_excl: &Option<Vec<u8>>, keys: &Vec<Vec<u8>>,
        values: Vec<Vec<u8>>,
    ) -> Result<bool> {
        if self.verifier.is_verified(upper_bound_excl) {
            return Ok(true);
        }
        if !self
            .verifier
            .verify_chunk(upper_bound_excl, keys, &values)?
        {
            return Ok(false);
        }
        let items = keys
            .iter()
            .zip(values)
            .map(|(k, v)| (Box::from(k.as_slice()), v.into_boxed_slice()))
            .collect();
        self.session.chunk(items).map_err(flat_err)?;
        Ok(true)
    }

    fn into_any(self: Box<Self>) -> Box<dyn std::any::Any> { self }
}

impl StateEngine {
    /// The snapshot version `id` built whole from the flat store at `id`,
    /// in place of every version there was.
    fn rebuild_snapshots_from_flat(
        &self, id: &EpochId,
    ) -> Result<primitives::MerkleHash> {
        let started = Instant::now();
        self.snapshots.reset().map_err(err)?;
        let stale: Vec<EpochId> =
            self.sync_kept.lock().drain().map(|(e, _)| e).collect();
        self.meta
            .update_sync_snapshots(None, &[], &stale)
            .map_err(err)?;
        let mut rows = self.snapshots.bulk_writer().map_err(err)?;
        let mut keys = 0u64;
        let parts = {
            let mut builder =
                Builder::new(|pos: &[u8], row: Vec<u8>| rows.put(pos, row));
            scan(&self.flat, id, &[], None, |k, v| {
                keys += 1;
                builder.push(k, v.into()).map_err(err)?;
                Ok(true)
            })?;
            builder.finish().map_err(err)?
        };
        rows.flush().map_err(err)?;
        let root = self.snapshots.finish_bulk(*id, parts).map_err(err)?;
        info!(
            "state engine: snapshot {:?} built from the flat store: {} keys, \
             root {:?}, {:?}",
            id,
            keys,
            root,
            started.elapsed()
        );
        Ok(root)
    }
}

impl NodeStorage for StateEngine {
    /// The root of a committed epoch, whether or not its state can still be
    /// opened: a restart commits the genesis again after a snapshot sync
    /// collected its state.
    fn state_root(
        self: Arc<Self>, epoch: &EpochId,
    ) -> Result<Option<StateRoot>> {
        Ok(self.record(epoch).map(|r| r.state_root()))
    }

    /// The epoch a snapshot sync restored has no layers of its own here;
    /// the old engine does not open it for proofs either.
    fn open_provable(
        self: Arc<Self>, epoch: &EpochId,
    ) -> Result<Option<Box<dyn ProvableState>>> {
        Ok(self
            .view(epoch)?
            .filter(|v| v.record.synced_parent_root.is_none())
            .map(|v| Box::new(v) as Box<dyn ProvableState>))
    }

    fn open_exportable(
        self: Arc<Self>, epoch: &EpochId, space: Option<Space>,
    ) -> Result<Option<Box<dyn ExportableState>>> {
        if let Some(view) = self.view(epoch)? {
            return Ok(Some(Box::new(ExportView { view, space })));
        }
        Ok(self.full_state_view(epoch)?.map(|view| {
            Box::new(FullExportView { view, space }) as Box<dyn ExportableState>
        }))
    }

    fn snapshot_height(&self, snapshot_epoch_id: &EpochId) -> Option<u64> {
        if *snapshot_epoch_id == NULL_EPOCH
            || self.snapshots.root(snapshot_epoch_id).is_none()
        {
            return None;
        }
        match self.flat.is_readable(&snapshot_epoch_id.0) {
            Ok(true) => {}
            _ => return None,
        }
        self.flat.commit_height(&snapshot_epoch_id.0).ok().flatten()
    }

    /// Cuts where the old engine's slicer cuts: a chunk ends before the
    /// first key at which its entries, that key's included, reach
    /// `chunk_size`. The old slicer walks subtrees and takes a whole one
    /// whose size is exactly what is left; there it cuts a few keys later.
    /// Any key of the snapshot is a valid boundary to a receiver.
    fn slice_snapshot_for_manifest(
        &self, snapshot_epoch_id: &EpochId, start_key: Option<&[u8]>,
        chunk_size: u64, max_chunks: usize,
    ) -> Result<Option<SnapshotManifestSlice>> {
        if self.snapshot_height(snapshot_epoch_id).is_none() {
            return Ok(None);
        }
        let id = *snapshot_epoch_id;
        let merkle_root = self.snapshots.root(&id).unwrap();
        let mut chunk_boundaries = vec![];
        let mut remaining = chunk_size;
        let mut first = true;
        scan(&self.flat, &id, start_key.unwrap_or(&[]), None, |k, v| {
            let size = rlp_key_value_len(k.len(), v.len());
            // The first key of the slice starts its first chunk.
            if !first && remaining <= size {
                chunk_boundaries.push(k.to_vec());
                remaining = chunk_size;
                if chunk_boundaries.len() == max_chunks {
                    return Ok(false);
                }
            }
            first = false;
            remaining = remaining.saturating_sub(size);
            Ok(true)
        })?;
        let has_next = chunk_boundaries.len() == max_chunks;
        let rows = self.snapshots.view(&id).map_err(err)?;
        let leaves = FlatLeaves::new(&self.flat, id.0);
        let chunk_boundary_proofs = chunk_boundaries
            .iter()
            .map(|k| {
                let nodes = snapshot::proof(&rows, &leaves, k).map_err(err)?;
                to_trie_proof(nodes, &key_to_nibbles(k))
            })
            .collect::<Result<Vec<TrieProof>>>()?;
        Ok(Some(SnapshotManifestSlice {
            merkle_root,
            chunk_boundaries,
            chunk_boundary_proofs,
            has_next,
        }))
    }

    fn load_snapshot_kv_range(
        &self, snapshot_epoch_id: &EpochId, lower_bound_incl: &[u8],
        upper_bound_excl: Option<&[u8]>, max_rlp_size: u64,
    ) -> Result<Option<SnapshotKvChunk>> {
        if self.snapshot_height(snapshot_epoch_id).is_none() {
            return Ok(None);
        }
        let mut keys = Vec::new();
        let mut values = Vec::new();
        let mut rlp_size = 0;
        let mut exceeded_max_rlp_size = false;
        scan(
            &self.flat,
            snapshot_epoch_id,
            lower_bound_incl,
            upper_bound_excl,
            |k, v| {
                rlp_size += rlp_key_value_len(k.len(), v.len());
                if rlp_size > max_rlp_size {
                    exceeded_max_rlp_size = true;
                    return Ok(false);
                }
                keys.push(k.to_vec());
                values.push(Box::from(v));
                Ok(true)
            },
        )?;
        Ok(Some(SnapshotKvChunk {
            keys,
            values,
            exceeded_max_rlp_size,
        }))
    }

    fn begin_snapshot_restore(
        &self, snapshot: &SnapshotInfo, chunk_boundaries: Vec<Vec<u8>>,
        chunk_boundary_proofs: Vec<TrieProof>,
    ) -> Result<Box<dyn SnapshotRestore>> {
        let verifier = SnapshotChunkVerifier::new(
            chunk_boundaries,
            chunk_boundary_proofs,
            snapshot.merkle_root,
        )?;
        let session = self
            .flat
            .begin_import_shared(
                &snapshot.get_snapshot_epoch_id().0,
                snapshot.height,
            )
            .map_err(flat_err)?;
        Ok(Box::new(FlatRestore { verifier, session }))
    }

    fn finish_snapshot_restore(
        self: Arc<Self>, restore: Box<dyn SnapshotRestore>,
        snapshot: SnapshotInfo, parent: Option<SnapshotInfo>,
        synced_state_root: StateRoot,
    ) -> Result<()> {
        let restore = restore
            .into_any()
            .downcast::<FlatRestore>()
            .map_err(|_| err("a snapshot restore of another engine"))?;
        if !restore.verifier.is_completed() {
            return Err(err("the snapshot restore is missing chunks"));
        }
        let epoch = *snapshot.get_snapshot_epoch_id();
        let height = snapshot.height;
        let _serial = self.commit_lock.lock();
        let FlatRestore { session, .. } = *restore;
        session.finish().map_err(flat_err)?;
        self.flat_confirmed.store(height, Ordering::Release);

        let root = self.rebuild_snapshots_from_flat(&epoch)?;
        if root != snapshot.merkle_root {
            return Err(err(format!(
                "the synced snapshot {:?} has root {:?}, not {:?}",
                epoch, root, snapshot.merkle_root
            )));
        }
        let parent_root = match &parent {
            Some(p) => p.merkle_root,
            None => {
                return Err(err(format!(
                    "the snapshot before the synced snapshot {:?} is unknown",
                    epoch
                )))
            }
        };
        let record = EpochRecord {
            parent: None,
            height,
            delta_height: delta_height(height, self.n()),
            snapshot_id: epoch,
            snapshot_root: synced_state_root.snapshot_root,
            intermediate_id: snapshot.parent_snapshot_epoch_id,
            intermediate_root: synced_state_root.intermediate_delta_root,
            intermediate_padding: None,
            delta_padding: delta_mpt_padding(
                &synced_state_root.snapshot_root,
                &synced_state_root.intermediate_delta_root,
            ),
            delta_root: synced_state_root.delta_root,
            synced_parent_root: Some(parent_root),
        };
        self.meta
            .put(&epoch, &record, &Changeset::new())
            .map_err(err)?;
        {
            let mut tables = self.tables.write();
            tables.records.insert(epoch, Arc::new(record));
            tables.versions.insert(epoch, TrieVersion::new());
        }
        info!(
            "state engine: snapshot sync restored epoch {:?} at height {}",
            epoch, height
        );
        Ok(())
    }

    fn full_state_start_height(&self) -> Option<u64> {
        self.full_state_config().0
    }

    fn full_state_space(&self) -> Option<Space> { self.full_state_config().1 }

    fn notify_genesis_hash(&self, _genesis_hash: EpochId) {}

    fn log_usage(&self) {
        let tables = self.tables.read();
        info!(
            "state engine: {} epoch records, {} delta tries, {} snapshot \
             versions",
            tables.records.len(),
            tables.versions.len(),
            self.snapshots.version_ids().len()
        );
    }

    /// The delta and intermediate tries, each node once however many
    /// versions share it, and the epoch records. The RocksDB caches of the
    /// flat store and the snapshot table are not counted. The tries are
    /// walked outside the table lock: a version's nodes never change.
    fn heap_size(&self, _ops: &mut MallocSizeOfOps) -> usize {
        let (versions, records) = {
            let tables = self.tables.read();
            let versions: Vec<TrieVersion> =
                tables.versions.values().cloned().collect();
            (versions, tables.records.len())
        };
        let mut seen = std::collections::HashSet::new();
        let tries: usize =
            versions.iter().map(|v| v.heap_size_unseen(&mut seen)).sum();
        let per_record = std::mem::size_of::<EpochId>()
            + std::mem::size_of::<Arc<EpochRecord>>()
            + 2 * std::mem::size_of::<usize>()
            + std::mem::size_of::<EpochRecord>();
        tries + records * per_record
    }
}

/// The delta height of an epoch at `height`: 1..=N within a period, N at
/// a boundary.
pub(crate) fn delta_height(height: u64, n: u32) -> u32 {
    if height == 0 {
        0
    } else {
        ((height - 1) % n as u64) as u32 + 1
    }
}
