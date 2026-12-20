// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

/// Checks the chunks of a snapshot sync against the manifest, without
/// keeping them: the checks of [`super::FullSyncVerifier`], for an engine
/// that stores what it receives its own way.
pub struct SnapshotChunkVerifier {
    number_chunks: usize,
    merkle_root: MerkleHash,
    chunk_boundaries: Vec<Vec<u8>>,
    chunk_boundary_proofs: Vec<TrieProof>,
    chunk_verified: Vec<bool>,
    number_incomplete_chunk: usize,
    chunk_index_by_upper_key: HashMap<Vec<u8>, usize>,
}

impl SnapshotChunkVerifier {
    pub fn new(
        chunk_boundaries: Vec<Vec<u8>>, chunk_boundary_proofs: Vec<TrieProof>,
        merkle_root: MerkleHash,
    ) -> Result<Self> {
        let number_chunks = chunk_boundaries.len() + 1;
        if number_chunks != chunk_boundary_proofs.len() + 1 {
            bail!(Error::InvalidSnapshotSyncProof)
        }
        let mut chunk_index_by_upper_key = HashMap::new();
        let mut prev_boundary: Option<&[u8]> = None;
        for (chunk_index, (chunk_boundary, proof)) in chunk_boundaries
            .iter()
            .zip(chunk_boundary_proofs.iter())
            .enumerate()
        {
            if let Some(prev) = prev_boundary {
                if chunk_boundary.as_slice() <= prev {
                    bail!(Error::InvalidSnapshotSyncProof)
                }
            }
            prev_boundary = Some(chunk_boundary.as_slice());
            if chunk_boundary.len() > CompressedPathRaw::MAX_PATH_BYTES {
                bail!(Error::InvalidSnapshotSyncProof)
            }
            if merkle_root.ne(proof.get_merkle_root()) {
                bail!(Error::InvalidSnapshotSyncProof)
            }
            if proof.number_leaf_nodes() != 1 {
                bail!(Error::InvalidSnapshotSyncProof)
            }
            if proof.if_proves_key(&*chunk_boundary)
                != (true, proof.get_proof_nodes().last())
            {
                bail!(Error::InvalidSnapshotSyncProof)
            }
            chunk_index_by_upper_key
                .insert(chunk_boundary.clone(), chunk_index);
        }
        Ok(Self {
            number_chunks,
            merkle_root,
            chunk_boundaries,
            chunk_boundary_proofs,
            chunk_verified: vec![false; number_chunks],
            number_incomplete_chunk: number_chunks,
            chunk_index_by_upper_key,
        })
    }

    pub fn merkle_root(&self) -> &MerkleHash { &self.merkle_root }

    pub fn is_completed(&self) -> bool { self.number_incomplete_chunk == 0 }

    fn chunk_index(&self, chunk_upper_key: &Option<Vec<u8>>) -> Option<usize> {
        match chunk_upper_key {
            None => Some(self.number_chunks - 1),
            Some(upper_key) => {
                self.chunk_index_by_upper_key.get(upper_key).copied()
            }
        }
    }

    /// Whether the chunk named by its exclusive upper bound was checked
    /// and found valid already.
    pub fn is_verified(&self, chunk_upper_key: &Option<Vec<u8>>) -> bool {
        self.chunk_index(chunk_upper_key)
            .map_or(false, |i| self.chunk_verified[i])
    }

    /// Checks the chunk named by its exclusive upper bound, and answers
    /// whether it is valid. A chunk checked before is not checked again.
    pub fn verify_chunk(
        &mut self, chunk_upper_key: &Option<Vec<u8>>, keys: &Vec<Vec<u8>>,
        values: &Vec<Vec<u8>>,
    ) -> Result<bool> {
        let Some(chunk_index) = self.chunk_index(chunk_upper_key) else {
            warn!(
                "chunk key {:?} does not match boundaries in manifest",
                chunk_upper_key
            );
            return Ok(false);
        };
        if self.chunk_verified[chunk_index] {
            return Ok(true);
        }
        if keys.len() != values.len() {
            return Ok(false);
        }
        for key in keys {
            if key.len() > CompressedPathRaw::MAX_PATH_BYTES {
                warn!("chunk contains an over-long key, rejecting chunk");
                return Ok(false);
            }
        }
        for pair in keys.windows(2) {
            if pair[1] <= pair[0] {
                warn!("chunk key not in order");
                return Ok(false);
            }
        }

        let (key_range_left, maybe_left_proof) = if chunk_index == 0 {
            (vec![], None)
        } else {
            let left = self.chunk_boundaries[chunk_index - 1].clone();
            if let Some(first_key) = keys.first() {
                if first_key < &left {
                    warn!(
                        "first chunk key {:?} less than left range {:?}",
                        first_key, left
                    );
                    return Ok(false);
                }
            }
            (left, self.chunk_boundary_proofs.get(chunk_index - 1))
        };
        let (maybe_key_range_right_excl, maybe_right_proof) =
            if chunk_index == self.number_chunks - 1 {
                (None, None)
            } else {
                let right = self.chunk_boundaries[chunk_index].clone();
                if let Some(last_key) = keys.last() {
                    if last_key >= &right {
                        warn!(
                            "last chunk key {:?} larger than right range {:?}",
                            last_key, right,
                        );
                        return Ok(false);
                    }
                }
                (Some(right), self.chunk_boundary_proofs.get(chunk_index))
            };

        let chunk_verifier = MptSliceVerifier::new(
            maybe_left_proof,
            &*key_range_left,
            maybe_right_proof,
            maybe_key_range_right_excl.as_ref().map(|v| &**v),
            self.merkle_root.clone(),
        );
        if !chunk_verifier.restore(keys, values)?.is_valid {
            return Ok(false);
        }
        self.chunk_verified[chunk_index] = true;
        self.number_incomplete_chunk -= 1;
        Ok(true)
    }
}

use crate::impls::{
    errors::*,
    merkle_patricia_trie::{CompressedPathRaw, TrieProof},
    snapshot_sync::restoration::mpt_slice_verifier::MptSliceVerifier,
};
use primitives::MerkleHash;
use std::collections::HashMap;
