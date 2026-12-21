// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

pub(super) mod node_merkle_proof;
pub(super) mod state_proof;

pub(super) use cfx_db_errors::storage as errors;

pub mod defaults {
    pub const DEFAULT_EXECUTION_PREFETCH_THREADS: usize = 4;
}
