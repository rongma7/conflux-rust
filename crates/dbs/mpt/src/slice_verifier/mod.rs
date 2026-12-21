// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The check of a snapshot sync chunk: the key-values of a key range, with
//! the proofs of its two boundaries, against the snapshot's merkle root.

pub mod chunk_verifier;
mod mpt_slice_verifier;
mod slice_restore_read_write_path_node;

pub use self::chunk_verifier::SnapshotChunkVerifier;
