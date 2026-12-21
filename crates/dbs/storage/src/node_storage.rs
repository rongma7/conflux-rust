// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! What the rest of the node asks of the state storage beyond executing and
//! committing epochs: proofs for the light protocol and the RPC, serving and
//! receiving snapshots in a snapshot sync, the state export, and a few
//! things the client does at startup. Any engine that implements this can
//! run under the node.

use crate::{
    impls::errors::Result, snapshot_info::SnapshotInfo, MptKeyValue,
    StateProof, StorageEngine, StorageRootProof, StorageView, TrieProof,
};
use cfx_types::{AddressWithSpace, Space};
use malloc_size_of::MallocSizeOfOps;
use primitives::{
    EpochId, MerkleHash, StateRoot, StorageKeyWithSpace, StorageRoot,
};
use std::sync::Arc;

/// One epoch's state, with the proofs the light protocol serves from it and
/// the storage roots the RPC answers.
pub trait ProvableState: StorageView {
    fn state_root(&self) -> Result<StateRoot>;

    /// The value under `key`, and the proof of it in each layer.
    fn get_with_proof(
        &self, key: StorageKeyWithSpace,
    ) -> Result<(Option<Box<[u8]>>, StateProof)>;

    fn get_storage_root(
        &self, address: &AddressWithSpace,
    ) -> Result<StorageRoot>;

    fn get_storage_root_with_proof(
        &self, address: &AddressWithSpace,
    ) -> Result<(StorageRoot, StorageRootProof)>;
}

/// One epoch's state for the state export, which reads all of it.
pub trait ExportableState: StorageView {
    /// Calls `callback` for every key under `prefix`; with
    /// `only_account_key`, only for account keys.
    fn read_all_with_callback(
        &mut self, prefix: StorageKeyWithSpace,
        callback: &mut dyn FnMut(MptKeyValue), only_account_key: bool,
    ) -> Result<()>;
}

/// The boundaries of a run of chunks of a snapshot, with the proofs that
/// they are in it: one slice of a snapshot sync manifest.
pub struct SnapshotManifestSlice {
    pub merkle_root: MerkleHash,
    pub chunk_boundaries: Vec<Vec<u8>>,
    pub chunk_boundary_proofs: Vec<TrieProof>,
    pub has_next: bool,
}

/// The entries of a snapshot in one key range, and whether the read stopped
/// early because they would have exceeded the size asked for.
pub struct SnapshotKvChunk {
    pub keys: Vec<Vec<u8>>,
    pub values: Vec<Box<[u8]>>,
    pub exceeded_max_rlp_size: bool,
}

/// A snapshot being restored from the chunks of a snapshot sync.
pub trait SnapshotRestore: Send + Sync {
    /// Checks one chunk against the manifest and keeps it. The chunk is
    /// named by its exclusive upper bound, `None` for the last one. Answers
    /// whether the chunk was valid.
    fn restore_chunk(
        &mut self, upper_bound_excl: &Option<Vec<u8>>, keys: &Vec<Vec<u8>>,
        values: Vec<Vec<u8>>,
    ) -> Result<bool>;

    /// For the engine that made it, to take it back when it is finished.
    fn into_any(self: Box<Self>) -> Box<dyn std::any::Any>;
}

pub trait NodeStorage: StorageEngine {
    /// The state root of a committed epoch; `None` when the epoch cannot be
    /// opened.
    fn state_root(
        self: Arc<Self>, epoch: &EpochId,
    ) -> Result<Option<StateRoot>>;

    /// The state of a committed epoch with proofs on it; `None` when the
    /// epoch cannot be opened.
    fn open_provable(
        self: Arc<Self>, epoch: &EpochId,
    ) -> Result<Option<Box<dyn ProvableState>>>;

    /// The state of a committed epoch for the state export, restricted to
    /// `space` if given.
    fn open_exportable(
        self: Arc<Self>, epoch: &EpochId, space: Option<Space>,
    ) -> Result<Option<Box<dyn ExportableState>>>;

    // Serving a snapshot sync.

    /// The height of the snapshot at `snapshot_epoch_id`, if this storage
    /// has it to serve.
    fn snapshot_height(&self, snapshot_epoch_id: &EpochId) -> Option<u64>;

    /// Cuts the snapshot, from `start_key` or its start, into at most
    /// `max_chunks` chunks of about `chunk_size` bytes of RLP each.
    fn slice_snapshot_for_manifest(
        &self, snapshot_epoch_id: &EpochId, start_key: Option<&[u8]>,
        chunk_size: u64, max_chunks: usize,
    ) -> Result<Option<SnapshotManifestSlice>>;

    fn load_snapshot_kv_range(
        &self, snapshot_epoch_id: &EpochId, lower_bound_incl: &[u8],
        upper_bound_excl: Option<&[u8]>, max_rlp_size: u64,
    ) -> Result<Option<SnapshotKvChunk>>;

    // Receiving a snapshot sync.

    /// Starts restoring the snapshot the manifest describes.
    fn begin_snapshot_restore(
        &self, snapshot: &SnapshotInfo, chunk_boundaries: Vec<Vec<u8>>,
        chunk_boundary_proofs: Vec<TrieProof>,
    ) -> Result<Box<dyn SnapshotRestore>>;

    /// Lands a restore whose chunks have all come in: the synced epoch can
    /// be built on afterwards, its state root being `synced_state_root`.
    /// `parent` is the snapshot before, when the sync learned it.
    fn finish_snapshot_restore(
        self: Arc<Self>, restore: Box<dyn SnapshotRestore>,
        snapshot: SnapshotInfo, parent: Option<SnapshotInfo>,
        synced_state_root: StateRoot,
    ) -> Result<()>;

    // Startup and upkeep.

    /// The height from which every epoch's whole state stays readable, and
    /// the space it covers if only one; `None` when old states are not
    /// kept.
    fn full_state_start_height(&self) -> Option<u64>;

    fn full_state_space(&self) -> Option<Space>;

    fn notify_genesis_hash(&self, genesis_hash: EpochId);

    /// Logs the storage's usage counters.
    fn log_usage(&self);

    fn heap_size(&self, ops: &mut MallocSizeOfOps) -> usize;
}
