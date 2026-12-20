// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The Conflux state trie, independent of any storage backend.
//!
//! - [`merkle`]: the node and path hashing rules every one of the three state
//!   tries (snapshot, intermediate, delta) uses.
//! - [`delta_key`]: the padded key layout of the intermediate and delta tries.
//! - [`mem_trie`]: an in-memory, copy-on-write trie. One value of
//!   [`mem_trie::TrieVersion`] is one version; versions derived from each other
//!   share every node neither of them changed.
//! - [`snapshot`]: the snapshot trie as a table of node hashes in RocksDB,
//!   several versions at once, updated by merging a batch of changes.
//! - [`oracle`]: a slow reference that computes a root straight from a sorted
//!   key set, used to check the incremental code.

#[macro_use]
extern crate lazy_static;

pub mod delta_key;
pub mod mem_trie;
pub mod merkle;
pub mod nibbles;
pub mod oracle;
pub mod snapshot;

pub use mem_trie::{ProofNode, TrieVersion};
