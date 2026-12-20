// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The epoch records and the changeset log, in a RocksDB of their own.

use crate::record::{decode_changeset, encode_changeset, EpochRecord};
use cfx_storage::Changeset;
use primitives::EpochId;
use rocksdb::{
    ColumnFamily, ColumnFamilyDescriptor, IteratorMode, Options, WriteBatch, DB,
};
use std::path::Path;

const CF_RECORD: &str = "record";
const CF_LOG: &str = "log";

pub struct MetaDb {
    db: DB,
}

fn db_err(e: rocksdb::Error) -> String { format!("engine metadata: {}", e) }

impl MetaDb {
    pub fn open(path: &Path) -> Result<Self, String> {
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        let cfds = vec![
            ColumnFamilyDescriptor::new(CF_RECORD, Options::default()),
            ColumnFamilyDescriptor::new(CF_LOG, Options::default()),
        ];
        let db = DB::open_cf_descriptors(&opts, path, cfds).map_err(db_err)?;
        Ok(MetaDb { db })
    }

    fn cf(&self, name: &str) -> &ColumnFamily {
        self.db.cf_handle(name).unwrap()
    }

    /// Write the record of `epoch` and its changeset together.
    pub fn put(
        &self, epoch: &EpochId, record: &EpochRecord, changeset: &Changeset,
    ) -> Result<(), String> {
        let mut batch = WriteBatch::default();
        batch.put_cf(self.cf(CF_RECORD), epoch.as_bytes(), record.encode());
        batch.put_cf(
            self.cf(CF_LOG),
            epoch.as_bytes(),
            encode_changeset(changeset),
        );
        self.db.write(batch).map_err(db_err)
    }

    pub fn remove(&self, epochs: &[EpochId]) -> Result<(), String> {
        if epochs.is_empty() {
            return Ok(());
        }
        let mut batch = WriteBatch::default();
        for e in epochs {
            batch.delete_cf(self.cf(CF_RECORD), e.as_bytes());
            batch.delete_cf(self.cf(CF_LOG), e.as_bytes());
        }
        self.db.write(batch).map_err(db_err)
    }

    pub fn records(&self) -> Result<Vec<(EpochId, EpochRecord)>, String> {
        let mut out = Vec::new();
        for item in self.db.iterator_cf(self.cf(CF_RECORD), IteratorMode::Start)
        {
            let (k, v) = item.map_err(db_err)?;
            out.push((EpochId::from_slice(&k), EpochRecord::decode(&v)?));
        }
        Ok(out)
    }

    pub fn changeset(
        &self, epoch: &EpochId,
    ) -> Result<Option<Changeset>, String> {
        self.db
            .get_pinned_cf(self.cf(CF_LOG), epoch.as_bytes())
            .map_err(db_err)?
            .map(|b| decode_changeset(&b))
            .transpose()
    }
}
