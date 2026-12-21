// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

// TODO: check them again and reason about the safety of each usage.
#![allow(clippy::mut_from_ref)]

#[macro_use]
extern crate cfx_util_macros;
#[macro_use]
extern crate log;

#[macro_use]
pub mod utils;

pub(crate) use cfx_state_trie::delta_key as delta_mpt_key;
mod node_storage;
mod snapshot_info;
mod state;
mod state_manager;
#[macro_use]
pub(crate) mod storage_db;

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
pub use self::node_storage::{
    ExportableState, NodeStorage, ProvableState, SnapshotKvChunk,
    SnapshotManifestSlice, SnapshotRestore,
};
// Construction configuration:
pub use self::impls::defaults;

// Proof data types, needed by the light protocol and by the RPC layer.
pub use self::impls::{
    merkle_patricia_trie::{trie_proof::TrieProofNode, TrieProof},
    node_merkle_proof::{NodeMerkleProof, StorageRootProof},
    state_proof::StateProof,
};

// The simple_mpt algorithm family, used outside the state engine.
pub use self::impls::merkle_patricia_trie::simple_mpt::*;

// Snapshot sync: what a snapshot is described by, and the check of its
// chunks against the manifest.
pub use self::{
    impls::snapshot_sync::SnapshotChunkVerifier,
    snapshot_info::{SnapshotInfo, SnapshotKeptToProvideSyncStatus},
};

// The delta MPT key prefix type and its derivation, recomputed by the light
// protocol when it verifies a proof locally.
pub use self::delta_mpt_key::{delta_mpt_padding, DeltaMptKeyPadding};

// The engine's own error type is exported as `Error` and `Result` above.

// Legacy exports, tracked by `dev-support/check_storage_exports.py`:
pub use self::{
    impls::{
        merkle_patricia_trie::{
            CompressedPathRaw, MptKeyValue, VanillaChildrenTable,
        },
        storage_db::{
            kvdb_rocksdb::KvdbRocksdb,
            kvdb_sqlite::{KvdbSqlite, KvdbSqliteStatements},
        },
    },
    storage_db::{KeyValueDbTrait, KeyValueDbTraitRead},
};

