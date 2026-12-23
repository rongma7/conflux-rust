// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! Starting an engine at a period boundary from the layers another
//! implementation kept there, instead of from genesis.
//!
//! The offline replay of mainnet history resumes from checkpoints written by
//! another engine. A checkpoint at a boundary epoch `B` holds everything the
//! next period is computed from: the full state of the boundary `B - N`, the
//! snapshot layer of that period, and the delta trie of `B` itself, which
//! becomes its intermediate layer. The epochs before `B` are not imported;
//! `B` is the only epoch the engine has, and the commits on top of it take
//! the ordinary path.

use crate::{engine::StateEngine, record::EpochRecord};
use cfx_state_trie::{
    delta_key::{delta_mpt_padding, to_delta_mpt_key_bytes},
    snapshot::Builder,
    TrieVersion,
};
use cfx_storage::{Changeset, Error, Result};
use log::info;
use primitives::{
    EpochId, MerkleHash, StateRoot, StorageKeyWithSpace, NULL_EPOCH,
};
use std::{
    sync::{atomic::Ordering, Arc},
    time::Instant,
};
use storage2_flat::CommitOutcome;

fn err(msg: impl Into<String>) -> Error { Error::Msg(msg.into()) }

/// Keys handed to the flat store per import chunk.
const FLAT_CHUNK: usize = 65536;

/// The boundary epoch an engine is started at, and what names its layers.
pub struct BoundaryEpoch {
    pub epoch: EpochId,
    pub height: u64,
    pub state_root: StateRoot,
    /// The boundary two periods below, whose full state is the epoch's
    /// snapshot layer.
    pub snapshot_id: EpochId,
    /// The boundary one period below, whose full state is given whole.
    pub intermediate_id: EpochId,
}

impl StateEngine {
    /// Start a fresh engine at the boundary epoch `at`.
    ///
    /// `intermediate_state` is the full state of `at.intermediate_id`, in
    /// ascending key order; it becomes snapshot version `intermediate_id`,
    /// the snapshot layer of the period after `at`, and the flat store at
    /// `intermediate_id`. `delta` is what the period ending at `at`
    /// changed, a removed key as `None`; it is `at`'s delta trie, the
    /// intermediate layer of the next period, and it goes into the flat
    /// store as `at` on top of `intermediate_id`.
    ///
    /// The epoch gets no intermediate trie, as an epoch a snapshot sync
    /// restored does not: it can be read and built on, not proved. Returns
    /// the root of snapshot version `intermediate_id`.
    ///
    /// Only an engine that has committed nothing but the genesis can take
    /// the import, and one the import failed on is to be thrown away. The
    /// root of the snapshot version is not checked here: the caller knows
    /// what it should be, from the padding of the next period.
    pub fn import_boundary(
        self: &Arc<Self>, at: BoundaryEpoch,
        intermediate_state: &mut dyn Iterator<
            Item = Result<(Vec<u8>, Box<[u8]>)>,
        >,
        delta: Changeset,
    ) -> Result<MerkleHash> {
        let started = Instant::now();
        let n = self.n() as u64;
        if at.height == 0 || at.height % n != 0 {
            return Err(err(format!(
                "import: height {} is not a snapshot boundary",
                at.height
            )));
        }
        // The null epoch names the empty snapshot of the first two periods.
        if at.intermediate_id == NULL_EPOCH
            || (at.snapshot_id == NULL_EPOCH) != (at.height == 2 * n)
        {
            return Err(err("import: a boundary named as the null epoch"));
        }
        let _serial = self.commit_lock.lock();
        // A fresh engine has the empty snapshot of the first two periods
        // and at most the genesis.
        if self
            .snapshots
            .version_ids()
            .iter()
            .any(|v| *v != NULL_EPOCH)
            || self.tables.read().records.values().any(|r| r.height > 0)
        {
            return Err(err("import: the engine already holds epochs"));
        }

        // ② The delta trie of the boundary epoch, in its own padding.
        let delta_padding = delta_mpt_padding(
            &at.state_root.snapshot_root,
            &at.state_root.intermediate_delta_root,
        );
        let mut version = TrieVersion::new();
        for (k, v) in &delta {
            version.insert(
                &to_delta_mpt_key_bytes(
                    &StorageKeyWithSpace::from_key_bytes_unchecked(k),
                    &delta_padding,
                ),
                v.clone().unwrap_or_default(),
            );
        }
        if version.merkle_root() != at.state_root.delta_root {
            return Err(err(format!(
                "import: the delta of {:?} has root {:?}, not {:?}",
                at.epoch,
                version.merkle_root(),
                at.state_root.delta_root
            )));
        }

        // ③ and ① in one pass over the intermediate state: snapshot version
        // `intermediate_id`, and the flat store at `intermediate_id`, which
        // the next snapshot merge reads its leaves from. The delta then goes
        // on top of it as the boundary epoch, as a commit does.
        //
        // The flat store numbers a commit one above its parent, and the
        // epochs in between are not there: it takes the base right below the
        // boundary, not at its own height, so that the boundary and
        // everything above it have in the flat store the height they have in
        // the chain, by which they are confirmed and reclaimed.
        let base_height = at.height - 1;
        let mut session = self
            .flat
            .begin_import_shared(&at.intermediate_id.0, base_height)
            .map_err(|e| err(e.to_string()))?;
        self.snapshots.reset().map_err(err)?;
        let mut rows = self.snapshots.bulk_writer().map_err(err)?;
        let mut chunk = Vec::with_capacity(FLAT_CHUNK);
        let mut keys = 0u64;
        let mut last: Option<Vec<u8>> = None;
        let parts = {
            let mut builder =
                Builder::new(|pos: &[u8], row: Vec<u8>| rows.put(pos, row));
            for item in intermediate_state {
                let (k, v) = item?;
                if last.as_ref().is_some_and(|l| *l >= k) {
                    return Err(err("import: the state is not in key order"));
                }
                chunk.push((Box::from(k.as_slice()), v.clone()));
                builder.push(&k, v).map_err(err)?;
                keys += 1;
                if chunk.len() >= FLAT_CHUNK {
                    session
                        .chunk(std::mem::take(&mut chunk))
                        .map_err(|e| err(e.to_string()))?;
                }
                last = Some(k);
            }
            builder.finish().map_err(err)?
        };
        if !chunk.is_empty() {
            session.chunk(chunk).map_err(|e| err(e.to_string()))?;
        }
        rows.flush().map_err(err)?;
        let snapshot_root = self
            .snapshots
            .finish_bulk(at.intermediate_id, parts)
            .map_err(err)?;
        session.finish().map_err(|e| err(e.to_string()))?;
        self.flat_confirmed.store(base_height, Ordering::Release);
        let flat_changes = delta
            .iter()
            .map(|(k, v)| {
                let v = v.clone().filter(|v| !v.is_empty());
                (Box::from(k.as_slice()), v)
            })
            .collect();
        match self
            .flat
            .commit(Some(at.intermediate_id.0), at.epoch.0, flat_changes)
            .map_err(|e| err(e.to_string()))?
        {
            CommitOutcome::Added => {}
            other => {
                return Err(err(format!(
                    "import: the flat store took the boundary as {:?}",
                    other
                )))
            }
        }

        // ⑤ and ④: the record, and the delta as the epoch's changeset, so
        // that a restart rebuilds its trie from the log.
        let record = EpochRecord {
            parent: None,
            height: at.height,
            delta_height: self.n(),
            snapshot_id: at.snapshot_id,
            snapshot_root: at.state_root.snapshot_root,
            intermediate_id: at.intermediate_id,
            intermediate_root: at.state_root.intermediate_delta_root,
            intermediate_padding: None,
            delta_padding,
            delta_root: at.state_root.delta_root,
            synced_parent_root: None,
        };
        self.meta.put(&at.epoch, &record, &delta).map_err(err)?;
        {
            let mut tables = self.tables.write();
            tables.records.insert(at.epoch, Arc::new(record));
            tables.versions.insert(at.epoch, version);
        }
        info!(
            "state engine: imported boundary {:?} at height {}: {} keys at \
             {:?}, {} delta keys, snapshot root {:?}, {:?}",
            at.epoch,
            at.height,
            keys,
            at.intermediate_id,
            delta.len(),
            snapshot_root,
            started.elapsed()
        );
        Ok(snapshot_root)
    }
}
