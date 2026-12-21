// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! Proofs in the old engine's wire format, built from the new tries.
//!
//! A proof is the list of nodes from a trie's root down along a key; each
//! of the three layers gives its own, and the light protocol checks them
//! against the three roots. The nodes the new tries walk are the nodes the
//! old engine walked, so only their encoding is done here.

use crate::{
    leaves::FlatLeaves,
    view::{flat_err, EpochView},
};
use cfx_state_trie::{
    delta_key::to_delta_mpt_key_bytes, nibbles::key_to_nibbles, snapshot,
    ProofNode,
};
use cfx_storage::{
    CompressedPathRaw, Error, NodeMerkleProof, Result, StateProof,
    StorageRootProof, TrieProof, TrieProofNode, VanillaChildrenTable,
};
use primitives::{
    MptValue, StorageKey, StorageKeyWithSpace, StorageRoot, NULL_EPOCH,
};

fn trie_err(e: String) -> Error { Error::Msg(e) }

/// A tombstone reads as nothing.
fn non_empty(v: &[u8]) -> Option<Box<[u8]>> {
    Some(v.into()).filter(|v: &Box<[u8]>| !v.is_empty())
}

/// The old encoding of a node's compressed path: the nibbles packed two to
/// a byte from the key's byte boundary, so a path starting at an odd depth
/// carries the nibble before it in its first byte, marked missing; an odd
/// end is padded with a zero nibble, marked missing. An empty path at an
/// odd depth is thus one byte with both halves marked missing.
fn compressed_path(node: &ProofNode, key: &[u8]) -> CompressedPathRaw {
    let mut nibbles = Vec::with_capacity(node.compressed_path.len() + 2);
    let mut mask = 0u8;
    if node.path_start_depth % 2 == 1 {
        nibbles.push(key[node.path_start_depth - 1]);
        mask |= CompressedPathRaw::first_nibble_mask();
    }
    nibbles.extend_from_slice(&node.compressed_path);
    if nibbles.len() % 2 == 1 {
        nibbles.push(0);
        mask |= CompressedPathRaw::second_nibble_mask();
    }
    let bytes: Vec<u8> = nibbles.chunks(2).map(|p| p[0] << 4 | p[1]).collect();
    CompressedPathRaw::new(&bytes, mask)
}

/// `key` is the key the proof was walked for, as nibbles.
pub(crate) fn to_trie_proof(
    nodes: Vec<ProofNode>, key: &[u8],
) -> Result<TrieProof> {
    let nodes = nodes
        .iter()
        .map(|n| {
            TrieProofNode::new(
                VanillaChildrenTable::from(n.children),
                n.value.clone(),
                compressed_path(n, key),
                n.path_start_depth % 2 == 1,
            )
        })
        .collect();
    TrieProof::new(nodes)
}

impl EpochView {
    fn trie_proof(
        trie: &cfx_state_trie::TrieVersion, key: &[u8],
    ) -> Result<Option<TrieProof>> {
        if trie.is_empty() {
            return Ok(None);
        }
        Ok(Some(to_trie_proof(trie.proof(key), &key_to_nibbles(key))?))
    }

    fn snapshot_proof(&self, key: &[u8]) -> Result<TrieProof> {
        let id = self.record.snapshot_id;
        let rows = self.engine.snapshots.view(&id).map_err(trie_err)?;
        let leaves = FlatLeaves::new(&self.engine.flat, id.0);
        let nodes = snapshot::proof(&rows, &leaves, key).map_err(trie_err)?;
        if nodes.is_empty() {
            // The old snapshot trie always has a root node, without
            // children or value when the snapshot is empty.
            return TrieProof::new(vec![TrieProofNode::new(
                Default::default(),
                None,
                Default::default(),
                false,
            )]);
        }
        to_trie_proof(nodes, &key_to_nibbles(key))
    }

    /// The value under `key` and the proof of it: the delta trie's path,
    /// then the intermediate trie's if the delta trie has nothing for the
    /// key, then the snapshot's if neither has.
    pub fn get_with_proof(
        &self, key: StorageKeyWithSpace,
    ) -> Result<(Option<Box<[u8]>>, StateProof)> {
        let mut proof = StateProof::default();
        let r = &self.record;
        let (delta, intermediate) = self.tries()?;
        let delta_key = to_delta_mpt_key_bytes(&key, &r.delta_padding);
        proof.with_delta(Self::trie_proof(delta, &delta_key)?);
        if let Some(v) = delta.get(&delta_key) {
            return Ok((non_empty(v), proof));
        }
        if let (Some(t), Some(p)) = (intermediate, &r.intermediate_padding) {
            let k = to_delta_mpt_key_bytes(&key, p);
            proof.with_intermediate(Self::trie_proof(t, &k)?);
            if let Some(v) = t.get(&k) {
                return Ok((non_empty(v), proof));
            }
        }
        let plain = key.to_key_bytes();
        proof.with_snapshot(Some(self.snapshot_proof(&plain)?));
        if r.snapshot_id == NULL_EPOCH {
            return Ok((None, proof));
        }
        let value = self
            .engine
            .flat
            .get(&r.snapshot_id.0, &plain)
            .map_err(flat_err)?;
        Ok((value, proof))
    }

    /// The node merkles under an account's storage root key in the three
    /// layers, a tombstone in a trie taken as such.
    pub fn get_storage_root(
        &self, address: &cfx_types::AddressWithSpace,
    ) -> Result<StorageRoot> {
        Ok(self.storage_root::<false>(address)?.0)
    }

    pub fn get_storage_root_with_proof(
        &self, address: &cfx_types::AddressWithSpace,
    ) -> Result<(StorageRoot, StorageRootProof)> {
        self.storage_root::<true>(address)
    }

    fn storage_root<const WITH_PROOF: bool>(
        &self, address: &cfx_types::AddressWithSpace,
    ) -> Result<(StorageRoot, NodeMerkleProof)> {
        let key = StorageKey::new_storage_root_key(&address.address)
            .with_space(address.space);
        let mut proof = NodeMerkleProof::default();
        let r = &self.record;
        let in_trie = |trie: &cfx_state_trie::TrieVersion,
                       k: &[u8]|
         -> MptValue<primitives::MerkleHash> {
            match trie.exact_node(k) {
                None => MptValue::None,
                Some(n) if n.value.map_or(false, |v| v.is_empty()) => {
                    MptValue::TombStone
                }
                Some(n) => MptValue::Some(n.node_merkle),
            }
        };

        let delta_key = to_delta_mpt_key_bytes(&key, &r.delta_padding);
        let (delta_trie, intermediate_trie) = self.tries()?;
        let delta = in_trie(delta_trie, &delta_key);
        if WITH_PROOF {
            proof.with_delta(Self::trie_proof(delta_trie, &delta_key)?);
        }

        let intermediate = match (intermediate_trie, &r.intermediate_padding) {
            (Some(t), Some(p)) if !t.is_empty() => {
                let k = to_delta_mpt_key_bytes(&key, p);
                if WITH_PROOF {
                    proof.with_intermediate(Self::trie_proof(t, &k)?);
                }
                in_trie(t, &k)
            }
            _ => MptValue::None,
        };

        let plain = key.to_key_bytes();
        let id = r.snapshot_id;
        let rows = self.engine.snapshots.view(&id).map_err(trie_err)?;
        let leaves = FlatLeaves::new(&self.engine.flat, id.0);
        let snapshot = snapshot::exact_node(&rows, &leaves, &plain)
            .map_err(trie_err)?
            .map(|n| n.node_merkle);
        if WITH_PROOF {
            proof.with_snapshot(Some(self.snapshot_proof(&plain)?));
        }

        Ok((
            StorageRoot {
                delta,
                intermediate,
                snapshot,
            },
            proof,
        ))
    }
}
