// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! Read handles on one version of the state.

use crate::{engine::StateEngine, record::EpochRecord};
use cfx_state_trie::{
    delta_key::{storage_key_from_delta_mpt_key, to_delta_mpt_key_bytes},
    TrieVersion,
};
use cfx_storage::{Error, MptKeyValue, Result, StorageView};
use primitives::{EpochId, StorageKey, StorageKeyWithSpace, NULL_EPOCH};
use std::{
    collections::HashSet,
    sync::{Arc, OnceLock},
};

/// An epoch's delta trie and, if it has one, its intermediate trie.
pub(crate) type Tries = (TrieVersion, Option<TrieVersion>);

/// The empty base: nothing in it.
pub struct EmptyView;

impl StorageView for EmptyView {
    fn get(&self, _key: StorageKeyWithSpace) -> Result<Option<Box<[u8]>>> {
        Ok(None)
    }

    fn iter_prefix(
        &self, _prefix: StorageKeyWithSpace,
    ) -> Result<Box<dyn Iterator<Item = MptKeyValue>>> {
        Ok(Box::new(std::iter::empty()))
    }
}

/// The state of one committed epoch.
pub struct EpochView {
    pub(crate) engine: Arc<StateEngine>,
    pub(crate) epoch: EpochId,
    pub(crate) record: Arc<EpochRecord>,
    /// Set when the view opens if the engine keeps them, else replayed the
    /// first time a scan or a proof needs them: plain reads go to the flat
    /// store.
    pub(crate) tries: OnceLock<Tries>,
    /// Read from the tries alone: an epoch before the first snapshot that
    /// the flat store has dropped.
    pub(crate) tries_only: bool,
}

impl EpochView {
    pub(crate) fn tries(&self) -> Result<&Tries> {
        if let Some(t) = self.tries.get() {
            return Ok(t);
        }
        let t = self.engine.epoch_tries(&self.epoch, &self.record)?;
        let _ = self.tries.set(t);
        Ok(self.tries.get().unwrap())
    }

    /// The first two steps of the old lookup: the entries under `prefix`
    /// in the delta trie, then in the intermediate trie, a key in the
    /// first hiding the same key in the second. Answers the entries that
    /// are not tombstones, and every key seen, to hide in the snapshot.
    pub(crate) fn upper_layers(
        &self, prefix: &StorageKeyWithSpace,
    ) -> Result<(Vec<MptKeyValue>, HashSet<Vec<u8>>)> {
        let (delta, intermediate) = self.tries()?;
        let address_prefix = match prefix.key {
            StorageKey::AddressPrefixKey(p) => Some(p),
            _ => None,
        };
        let mut result = Vec::new();
        let mut seen: HashSet<Vec<u8>> = HashSet::new();
        let r = &self.record;
        let mut layers = vec![(delta, &r.delta_padding)];
        if let (Some(t), Some(p)) = (intermediate, &r.intermediate_padding) {
            layers.push((t, p));
        }
        for (trie, padding) in layers {
            let padded = to_delta_mpt_key_bytes(prefix, padding);
            for (k, v) in trie.iter_prefix(&padded) {
                let k = storage_key_from_delta_mpt_key(&k).to_key_bytes();
                if let Some(p) = address_prefix {
                    if !k.starts_with(p) {
                        continue;
                    }
                }
                if seen.insert(k.clone()) && !v.is_empty() {
                    result.push((k, v));
                }
            }
        }
        Ok((result, seen))
    }
}

pub(crate) fn flat_err(e: storage2_flat::Error) -> Error {
    Error::Msg(e.to_string())
}

impl StorageView for EpochView {
    /// The flat store holds the state each epoch reads, the three layers
    /// merged: every write reaches both through the changeset.
    fn get(&self, key: StorageKeyWithSpace) -> Result<Option<Box<[u8]>>> {
        if self.tries_only {
            let r = &self.record;
            let (delta, intermediate) = self.tries()?;
            let mut layers = vec![(delta, &r.delta_padding)];
            if let (Some(t), Some(p)) = (intermediate, &r.intermediate_padding)
            {
                layers.push((t, p));
            }
            for (trie, padding) in layers {
                if let Some(v) =
                    trie.get(&to_delta_mpt_key_bytes(&key, padding))
                {
                    return Ok((!v.is_empty()).then(|| v.into()));
                }
            }
            return Ok(None);
        }
        self.engine
            .flat
            .get(&self.epoch.0, &key.to_key_bytes())
            .map_err(flat_err)
    }

    /// The old engine's three-step lookup, kept as it is because what it
    /// answers decides roots (`delete_all` deletes what it lists): the
    /// delta trie and the intermediate trie are each searched with the
    /// prefix padded their own way, then the snapshot with the plain
    /// prefix; a key found in an upper layer, tombstone or not, hides the
    /// same key below. A prefix that stops inside the part of a key the
    /// padding is computed from pads wrongly and finds nothing in the two
    /// tries, so the snapshot's values come through unmasked; that is the
    /// behaviour to keep.
    fn iter_prefix(
        &self, prefix: StorageKeyWithSpace,
    ) -> Result<Box<dyn Iterator<Item = MptKeyValue>>> {
        let (mut result, seen) = self.upper_layers(&prefix)?;
        let r = &self.record;
        if r.snapshot_id != NULL_EPOCH {
            let plain = prefix.to_key_bytes();
            for (k, v) in self
                .engine
                .flat
                .iter_prefix(&r.snapshot_id.0, &plain)
                .map_err(flat_err)?
            {
                if !seen.contains(&k) {
                    result.push((k, v));
                }
            }
        }
        Ok(Box::new(result.into_iter()))
    }
}

/// The whole state of an epoch read straight from the flat store, as the
/// old engine's single MPT serves it on an archive node: no layers, so no
/// proofs and none of the layered lookup's quirks.
pub struct FullStateView {
    pub(crate) engine: Arc<StateEngine>,
    pub(crate) epoch: EpochId,
}

impl StorageView for FullStateView {
    fn get(&self, key: StorageKeyWithSpace) -> Result<Option<Box<[u8]>>> {
        self.engine
            .flat
            .get(&self.epoch.0, &key.to_key_bytes())
            .map_err(flat_err)
    }

    fn iter_prefix(
        &self, prefix: StorageKeyWithSpace,
    ) -> Result<Box<dyn Iterator<Item = MptKeyValue>>> {
        let items = self
            .engine
            .flat
            .iter_prefix(&self.epoch.0, &prefix.to_key_bytes())
            .map_err(flat_err)?;
        Ok(Box::new(items.into_iter()))
    }
}
