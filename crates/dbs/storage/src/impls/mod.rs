// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

#[macro_use]
pub(super) mod merkle_patricia_trie;
pub(super) mod node_merkle_proof;
pub(super) mod snapshot_sync;
pub(super) mod state_proof;
pub(super) mod storage_db;

pub(super) use cfx_db_errors::storage as errors;

pub mod defaults {
    pub const DEFAULT_EXECUTION_PREFETCH_THREADS: usize = 4;
}
