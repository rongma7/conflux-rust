// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The Merkle Patricia trie in the node format of the Conflux state: trie
//! nodes, compressed paths and children tables, the trie proof, a cursor and
//! a merger over a node store, the in-memory `SimpleMpt` (transaction and
//! receipt roots), and the check of a snapshot sync chunk against its
//! manifest.

// TODO: check them again and reason about the safety of each usage.
#![allow(clippy::mut_from_ref)]

#[macro_use]
extern crate cfx_util_macros;
#[macro_use]
extern crate log;

pub mod utils;

#[macro_use]
pub mod merkle_patricia_trie;
pub mod slice_verifier;
pub mod snapshot_mpt;

pub use cfx_db_errors::storage as errors;

pub use self::{
    merkle_patricia_trie::{
        simple_mpt::*, trie_proof::TrieProofNode, CompressedPathRaw,
        MptKeyValue, TrieProof, VanillaChildrenTable,
    },
    slice_verifier::SnapshotChunkVerifier,
};
