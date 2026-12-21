// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The key-value stores of the block database: RocksDB, the default, and
//! SQLite, the option `block_db_type = "sqlite"`. The state is not kept
//! here; it is the state engine's.

#[macro_use]
extern crate cfx_util_macros;
#[macro_use]
extern crate log;

#[doc(hidden)]
#[macro_use]
pub mod utils;
#[macro_use]
pub mod key_value_db;
pub mod kvdb_rocksdb;
pub mod kvdb_sqlite;
pub mod sqlite;

use cfx_db_errors::storage as errors;

pub use self::{
    key_value_db::{KeyValueDbTrait, KeyValueDbTraitRead},
    kvdb_rocksdb::KvdbRocksdb,
    kvdb_sqlite::{KvdbSqlite, KvdbSqliteStatements},
};
