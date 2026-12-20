// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! What the engine records about each epoch, and the changeset it committed.

use cfx_state_trie::delta_key::DeltaMptKeyPadding;
use cfx_storage::Changeset;
use primitives::{EpochId, MerkleHash, StateRoot};

/// The three-layer layout one epoch was committed in, and its delta root.
///
/// The layout follows the old engine: an epoch at delta height `d` in the
/// period after boundary `intermediate_id` reads the full state of
/// `snapshot_id`, the delta trie of `intermediate_id` frozen as its
/// intermediate layer, and its own delta trie, padded with `delta_padding`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EpochRecord {
    /// `None` for an epoch committed on the empty base (genesis).
    pub parent: Option<EpochId>,
    pub height: u64,
    /// 0 for genesis, then 1..=N within each period.
    pub delta_height: u32,
    pub snapshot_id: EpochId,
    pub snapshot_root: MerkleHash,
    /// The boundary epoch whose delta trie is this epoch's intermediate
    /// layer; it also names the period this epoch belongs to.
    pub intermediate_id: EpochId,
    pub intermediate_root: MerkleHash,
    /// `None` when there is no intermediate trie (the first period).
    pub intermediate_padding: Option<DeltaMptKeyPadding>,
    pub delta_padding: DeltaMptKeyPadding,
    pub delta_root: MerkleHash,
    /// Set on the epoch a snapshot sync restored: the root of the snapshot
    /// before it. The node has the synced state whole but neither that
    /// snapshot nor the epoch's delta trie, so the period after it reads
    /// the synced state as its snapshot layer under this root, with an
    /// intermediate layer that has a root and no content.
    pub synced_parent_root: Option<MerkleHash>,
}

impl EpochRecord {
    pub fn state_root(&self) -> StateRoot {
        StateRoot {
            snapshot_root: self.snapshot_root,
            intermediate_delta_root: self.intermediate_root,
            delta_root: self.delta_root,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(1 + 32 * 9 + 12);
        let flags = self.parent.is_some() as u8
            | (self.intermediate_padding.is_some() as u8) << 1
            | (self.synced_parent_root.is_some() as u8) << 2;
        out.push(flags);
        if let Some(p) = &self.parent {
            out.extend_from_slice(p.as_bytes());
        }
        out.extend_from_slice(&self.height.to_be_bytes());
        out.extend_from_slice(&self.delta_height.to_be_bytes());
        for h in [
            &self.snapshot_id,
            &self.snapshot_root,
            &self.intermediate_id,
            &self.intermediate_root,
        ] {
            out.extend_from_slice(h.as_bytes());
        }
        if let Some(p) = &self.intermediate_padding {
            out.extend_from_slice(&p[..]);
        }
        out.extend_from_slice(&self.delta_padding[..]);
        out.extend_from_slice(self.delta_root.as_bytes());
        if let Some(r) = &self.synced_parent_root {
            out.extend_from_slice(r.as_bytes());
        }
        out
    }

    pub fn decode(b: &[u8]) -> Result<Self, String> {
        let mut r = Reader(b);
        let flags = r.take(1)?[0];
        let parent = if flags & 1 != 0 {
            Some(r.hash()?)
        } else {
            None
        };
        let height = u64::from_be_bytes(r.take(8)?.try_into().unwrap());
        let delta_height = u32::from_be_bytes(r.take(4)?.try_into().unwrap());
        let snapshot_id = r.hash()?;
        let snapshot_root = r.hash()?;
        let intermediate_id = r.hash()?;
        let intermediate_root = r.hash()?;
        let intermediate_padding = if flags & 2 != 0 {
            Some(r.padding()?)
        } else {
            None
        };
        let delta_padding = r.padding()?;
        let delta_root = r.hash()?;
        let synced_parent_root = if flags & 4 != 0 {
            Some(r.hash()?)
        } else {
            None
        };
        if !r.0.is_empty() {
            return Err("trailing bytes in an epoch record".into());
        }
        Ok(EpochRecord {
            parent,
            height,
            delta_height,
            snapshot_id,
            snapshot_root,
            intermediate_id,
            intermediate_root,
            intermediate_padding,
            delta_padding,
            delta_root,
            synced_parent_root,
        })
    }
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        if self.0.len() < n {
            return Err("truncated record".into());
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Ok(head)
    }

    fn hash(&mut self) -> Result<EpochId, String> {
        Ok(EpochId::from_slice(self.take(32)?))
    }

    fn padding(&mut self) -> Result<DeltaMptKeyPadding, String> {
        let mut p = DeltaMptKeyPadding::default();
        p.copy_from_slice(self.take(32)?);
        Ok(p)
    }

    fn len(&mut self) -> Result<usize, String> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()) as usize)
    }
}

pub fn encode_changeset(changeset: &Changeset) -> Vec<u8> {
    let size: usize = changeset
        .iter()
        .map(|(k, v)| 9 + k.len() + v.as_ref().map_or(0, |v| v.len()))
        .sum();
    let mut out = Vec::with_capacity(4 + size);
    out.extend_from_slice(&(changeset.len() as u32).to_be_bytes());
    for (k, v) in changeset {
        out.extend_from_slice(&(k.len() as u32).to_be_bytes());
        out.extend_from_slice(k);
        match v {
            None => out.push(0),
            Some(v) => {
                out.push(1);
                out.extend_from_slice(&(v.len() as u32).to_be_bytes());
                out.extend_from_slice(v);
            }
        }
    }
    out
}

pub fn decode_changeset(b: &[u8]) -> Result<Changeset, String> {
    let mut r = Reader(b);
    let n = r.len()?;
    let mut out = Changeset::new();
    for _ in 0..n {
        let klen = r.len()?;
        let k = r.take(klen)?.to_vec();
        let v = match r.take(1)?[0] {
            0 => None,
            _ => {
                let vlen = r.len()?;
                Some(Box::from(r.take(vlen)?))
            }
        };
        out.insert(k, v);
    }
    if !r.0.is_empty() {
        return Err("trailing bytes in a changeset".into());
    }
    Ok(out)
}
