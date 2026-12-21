// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

#[derive(Clone, Copy, Debug, DeriveMallocSizeOf, PartialEq)]
#[repr(u8)]
pub enum SnapshotKeptToProvideSyncStatus {
    No = 0,
    InfoOnly = 1,
    InfoAndSnapshot = 2,
}

impl Default for SnapshotKeptToProvideSyncStatus {
    fn default() -> Self { SnapshotKeptToProvideSyncStatus::No }
}

impl Encodable for SnapshotKeptToProvideSyncStatus {
    fn rlp_append(&self, s: &mut RlpStream) {
        s.append_internal(&(*self as u8));
    }
}

impl Decodable for SnapshotKeptToProvideSyncStatus {
    fn decode(rlp: &Rlp) -> std::result::Result<Self, DecoderError> {
        match rlp.as_val::<u8>()? {
            0 => Ok(Self::No),
            1 => Ok(Self::InfoOnly),
            2 => Ok(Self::InfoAndSnapshot),
            _ => Err(DecoderError::Custom(
                "invalid SnapshotKeptToProvideSyncStatus",
            )),
        }
    }
}

#[derive(Clone, Default, DeriveMallocSizeOf, Debug)]
pub struct SnapshotInfo {
    /// This field is true when the snapshot info is kept but the snapshot
    /// itself is removed, or when
    pub snapshot_info_kept_to_provide_sync: SnapshotKeptToProvideSyncStatus,
    // FIXME: update serve_one_step_sync at maintenance.
    pub serve_one_step_sync: bool,

    pub merkle_root: MerkleHash,
    pub parent_snapshot_height: u64,
    pub height: u64,
    pub parent_snapshot_epoch_id: EpochId,
    // the last element of pivot_chain_parts is the epoch id of the snapshot
    // itself.
    #[debug(skip)]
    pub pivot_chain_parts: Vec<EpochId>,
}

impl Encodable for SnapshotInfo {
    fn rlp_append(&self, s: &mut RlpStream) {
        s.begin_list(7)
            .append(&self.snapshot_info_kept_to_provide_sync)
            .append(&CompatBool(self.serve_one_step_sync))
            .append(&self.merkle_root)
            .append(&self.parent_snapshot_height)
            .append(&self.height)
            .append(&self.parent_snapshot_epoch_id)
            .append_list(&self.pivot_chain_parts);
    }
}

impl Decodable for SnapshotInfo {
    fn decode(rlp: &Rlp) -> std::result::Result<Self, DecoderError> {
        Ok(SnapshotInfo {
            snapshot_info_kept_to_provide_sync: rlp.val_at(0)?,
            serve_one_step_sync: rlp.val_at::<CompatBool>(1)?.0,
            merkle_root: rlp.val_at(2)?,
            parent_snapshot_height: rlp.val_at(3)?,
            height: rlp.val_at(4)?,
            parent_snapshot_epoch_id: rlp.val_at(5)?,
            pivot_chain_parts: rlp.list_at(6)?,
        })
    }
}

impl SnapshotInfo {
    pub fn genesis_snapshot_info() -> Self {
        Self {
            snapshot_info_kept_to_provide_sync: Default::default(),
            serve_one_step_sync: false,
            merkle_root: MERKLE_NULL_NODE,
            parent_snapshot_height: 0,
            height: 0,
            parent_snapshot_epoch_id: NULL_EPOCH,
            pivot_chain_parts: vec![NULL_EPOCH],
        }
    }

    pub fn get_snapshot_epoch_id(&self) -> &EpochId {
        self.pivot_chain_parts.last().unwrap()
    }

    pub fn get_epoch_id_at_height(&self, height: u64) -> Option<&EpochId> {
        if height < self.parent_snapshot_height {
            None
        } else if height == self.parent_snapshot_height {
            Some(&self.parent_snapshot_epoch_id)
        } else if height > self.height {
            None
        } else {
            let index =
                usize::try_from(height - self.parent_snapshot_height - 1)
                    .ok()?;
            self.pivot_chain_parts.get(index)
        }
    }
}

use derive_more::Debug;
use malloc_size_of_derive::MallocSizeOf as DeriveMallocSizeOf;
use primitives::{
    CompatBool, EpochId, MerkleHash, MERKLE_NULL_NODE, NULL_EPOCH,
};
use rlp::{Decodable, DecoderError, Encodable, Rlp, RlpStream};
