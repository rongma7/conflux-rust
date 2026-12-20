// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The Conflux state trie, independent of any storage backend.
//!
//! - [`delta_key`]: the padded key layout of the intermediate and delta tries.

#[macro_use]
extern crate lazy_static;

pub mod delta_key;
