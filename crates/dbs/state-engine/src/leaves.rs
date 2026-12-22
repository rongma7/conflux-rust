// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The leaves of a snapshot version, read from the flat store at the epoch
//! the snapshot is the state of.

use cfx_state_trie::{
    nibbles::key_to_nibbles,
    snapshot::{LeafSource, Result},
};
use std::sync::atomic::{AtomicU64, Ordering};
use storage2_flat::{CommitId, FlatStore, HistoricalReader};

pub struct FlatLeaves<'a> {
    pub flat: &'a FlatStore,
    pub commit: CommitId,
    /// The commit pinned once for every read, when it is historical; a
    /// pending commit is read through the store each time.
    historical: Option<HistoricalReader>,
    /// Leaves read, and the nanoseconds the reads took.
    pub reads: AtomicU64,
    pub read_ns: AtomicU64,
}

impl<'a> FlatLeaves<'a> {
    pub fn new(flat: &'a FlatStore, commit: CommitId) -> Self {
        // An error here (the state is not readable) comes back from the
        // reads, which take the other way then.
        let historical = flat.historical_reader(&commit).ok().flatten();
        FlatLeaves {
            flat,
            commit,
            historical,
            reads: AtomicU64::new(0),
            read_ns: AtomicU64::new(0),
        }
    }
}

/// The bytes of a nibble path, an odd last nibble taken as the high half
/// of a byte whose low half is 0: the smallest key under the path.
pub fn pack_nibbles(pos: &[u8]) -> Vec<u8> {
    pos.chunks(2)
        .map(|p| p[0] << 4 | p.get(1).copied().unwrap_or(0))
        .collect()
}

/// The smallest key above every key under the nibble path `pos`; `None`
/// when there is none (the path is all `f`s).
pub fn upper_bound(pos: &[u8]) -> Option<Vec<u8>> {
    let mut p = pos.to_vec();
    while p.last() == Some(&15) {
        p.pop();
    }
    *p.last_mut()? += 1;
    Some(pack_nibbles(&p))
}

impl LeafSource for FlatLeaves<'_> {
    fn leaf_under(&self, pos: &[u8]) -> Result<(Vec<u8>, Box<[u8]>)> {
        let started = std::time::Instant::now();
        let from = pack_nibbles(pos);
        let to = upper_bound(pos);
        let found = match &self.historical {
            Some(h) => h.first_in_range(&from, to.as_deref()),
            None => {
                self.flat.first_in_range(&self.commit, &from, to.as_deref())
            }
        }
        .map_err(|e| e.to_string())?;
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.read_ns
            .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
        match found {
            Some((k, v)) => Ok((key_to_nibbles(&k), v)),
            None => Err(format!(
                "no key under {:?} in the flat store at {:?}",
                pos, self.commit
            )),
        }
    }
}
