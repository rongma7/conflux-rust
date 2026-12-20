// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

use crate::sync::state::storage::{Chunk, ChunkKey};
use cfx_storage::{
    Error as StorageError, NodeStorage, Result as StorageResult, SnapshotInfo,
    SnapshotRestore,
};
use primitives::{EpochId, StateRoot};
use std::sync::Arc;

pub struct Restorer {
    pub snapshot_epoch_id: EpochId,

    /// The verifier for chunks.
    /// Initialized after receiving a valid manifest.
    verifier: Option<Box<dyn SnapshotRestore>>,
}

impl Restorer {
    pub fn new(snapshot_epoch_id: EpochId) -> Self {
        Restorer {
            snapshot_epoch_id,
            verifier: None,
        }
    }

    pub fn initialize_verifier(&mut self, verifier: Box<dyn SnapshotRestore>) {
        self.verifier = Some(verifier);
    }

    /// Append a chunk for restoration.
    pub fn append(&mut self, key: ChunkKey, chunk: Chunk) -> bool {
        match &mut self.verifier {
            // Not waiting for chunks
            None => false,
            Some(verifier) => {
                match verifier.restore_chunk(
                    &key.upper_bound_excl,
                    &chunk.keys,
                    chunk.values,
                ) {
                    Ok(true) => true,
                    Ok(false) => false,
                    Err(e) => {
                        warn!("error for restore_chunk: err={:?}", e);
                        false
                    }
                }
            }
        }
    }

    /// Lands the restored snapshot in the storage once all chunks are in.
    pub fn finalize_restoration(
        &mut self, storage: Arc<dyn NodeStorage>, snapshot_info: SnapshotInfo,
        parent_snapshot_info: Option<SnapshotInfo>,
        synced_state_root: StateRoot,
    ) -> StorageResult<()> {
        let restore = self.verifier.take().ok_or_else(|| {
            StorageError::Msg(format!(
                "snapshot restore of {:?} finalized without a restore in \
                 progress",
                self.snapshot_epoch_id
            ))
        })?;
        storage.finish_snapshot_restore(
            restore,
            snapshot_info,
            parent_snapshot_info,
            synced_state_root,
        )
    }
}
