// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The state engine's interface: what consensus, execution and the node
//! ask of the state storage, the proof types it answers with, and what a
//! snapshot sync is described by. The engine is `cfx-state-engine`.

#[macro_use]
extern crate log;

pub mod utils;

pub(crate) use cfx_state_trie::delta_key as delta_mpt_key;
mod node_storage;
mod snapshot_info;
mod state;
mod state_manager;

mod impls;

// The export surface. The modules above are private; everything this crate
// exports is named one by one in the `pub use` items below.
//
// The public entry point, the state handle and the commit vocabulary:
pub use self::{
    impls::errors::{Error, Result},
    state::{Changeset, CommitMeta, StorageView},
    state_manager::{
        ConsensusRecoveryView, OpenOptions, RecoveryPlan, StateConfirmedView,
        StorageEngine, StorageVersion,
    },
};
// What the node asks of an engine beyond execution:
pub use self::{
    impls::defaults,
    node_storage::{
        ExportableState, NodeStorage, ProvableState, SnapshotKvChunk,
        SnapshotManifestSlice, SnapshotRestore,
    },
};

// Proof data types, needed by the light protocol and by the RPC layer.
pub use self::impls::{
    node_merkle_proof::{NodeMerkleProof, StorageRootProof},
    state_proof::StateProof,
};
// The trie proof and node types a proof is made of, and the check of a
// snapshot sync chunk, from the MPT crate.
pub use cfx_mpt::{
    CompressedPathRaw, MptKeyValue, SnapshotChunkVerifier, TrieProof,
    TrieProofNode, VanillaChildrenTable,
};

// What a snapshot is described by in a snapshot sync.
pub use self::snapshot_info::{SnapshotInfo, SnapshotKeptToProvideSyncStatus};

// The delta MPT key prefix type and its derivation, recomputed by the light
// protocol when it verifies a proof locally.
pub use self::delta_mpt_key::{delta_mpt_padding, DeltaMptKeyPadding};
