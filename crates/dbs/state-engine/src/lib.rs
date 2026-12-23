// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The Conflux state engine.
//!
//! The data is kept once, in the cfx-storage2 flat store, a key-value store
//! with a version per epoch; the three state tries are kept only to compute
//! the roots:
//!
//! - ① the flat store: the value of every key at every epoch that can still be
//!   opened. Point reads go here.
//! - ② the delta tries, in memory: one copy-on-write version per epoch, so
//!   forks share what they did not change. An epoch's delta root comes from its
//!   version, and the version left by a boundary epoch is the intermediate
//!   layer of the next period.
//! - ③ the snapshot trie, as a table of node hashes with several versions
//!   (`cfx_state_trie::snapshot::SnapshotStore`). Once a period is a third in,
//!   the intermediate layer is merged into the current snapshot on a thread of
//!   its own; the leaves it needs come from ① at the snapshot's epoch.
//! - ④ the changeset of every epoch and ⑤ the record of the layout it was
//!   committed in, in a RocksDB of their own. A restart replays ④ into ②.
//!
//! The layout rules, the key padding, the tombstones and the prefix lookup
//! are the old engine's, so that the three roots of every epoch are the
//! same bit for bit.

mod engine;
mod import;
mod leaves;
mod meta;
mod node;
mod proof;
pub mod record;
mod view;

#[cfg(test)]
mod tests;

pub use engine::{EngineConfig, StateEngine, SyncSnapshots};
pub use import::BoundaryEpoch;
pub use leaves::{pack_nibbles, upper_bound, FlatLeaves};
pub use storage2_flat::{FlatMemory, RocksDbMemory};
pub use view::EpochView;
