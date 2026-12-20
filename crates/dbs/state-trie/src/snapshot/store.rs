// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! Several versions of the snapshot row table in one RocksDB.
//!
//! One version, the *base*, is stored in full in column `base`, keyed by
//! position. Every other version `v` is a layer in column `layer`: the rows
//! in which `v` differs from one neighbouring version, its *link*, keyed by
//! `v`'s number and the position (a deleted row is stored as absent). A
//! read at `v` looks in `v`'s layer, then its link's, and so on down to the
//! base. Links form a tree whose root is the base.
//!
//! - A merge on top of the base writes the new rows into the base in place and
//!   turns the old base into a layer of the rows it overwrote (an undo layer),
//!   so the newest snapshot, the one read most, is read directly.
//! - A merge on top of any other version stores the new version as a layer on
//!   it (a fork).
//! - Dropping a version folds its layer into the versions that link to it.
//!
//! Few versions are alive at once (the snapshot in use, the next one, those
//! kept for sync, rare forks), so chains stay short.
//!
//! Merges and drops are serialized. Readers see each one take effect
//! atomically: the row changes and the new version table go in together
//! under the table's write lock.

use super::{merge::merge, LeafSource, Result, RootParts, Row, RowSource};
use cfx_types::H256;
use parking_lot::{Mutex, RwLock};
use primitives::MerkleHash;
use rocksdb::{
    BlockBasedOptions, Cache, ColumnFamily, ColumnFamilyDescriptor,
    DBCompressionType, Direction, IteratorMode, Options, WriteBatch,
    WriteOptions, DB,
};
use std::{
    collections::HashMap,
    path::Path,
    time::{Duration, Instant},
};

const CF_BASE: &str = "base";
const CF_LAYER: &str = "layer";
const CF_META: &str = "meta";
const META_BASE: &[u8] = b"base";
const META_VERSION: u8 = b'v';

fn db_err(e: rocksdb::Error) -> String { format!("snapshot store: {}", e) }

pub struct SnapshotStore {
    db: DB,
    versions: RwLock<Versions>,
    writer: Mutex<()>,
}

#[derive(Clone, Default)]
struct Versions {
    map: HashMap<H256, VersionInfo>,
    base: Option<H256>,
}

#[derive(Clone, Copy, Debug)]
struct VersionInfo {
    vid: u32,
    link: Option<H256>,
    root: MerkleHash,
}

impl VersionInfo {
    fn encode(&self) -> Vec<u8> {
        let mut out = self.vid.to_be_bytes().to_vec();
        match &self.link {
            None => out.push(0),
            Some(l) => {
                out.push(1);
                out.extend_from_slice(l.as_bytes());
            }
        }
        out.extend_from_slice(self.root.as_bytes());
        out
    }

    fn decode(b: &[u8]) -> Result<Self> {
        let bad = || "corrupt snapshot version record".to_string();
        let vid = u32::from_be_bytes(
            b.get(0..4).ok_or_else(bad)?.try_into().unwrap(),
        );
        let (link, at) = match b.get(4) {
            Some(0) => (None, 5),
            Some(1) => {
                (Some(H256::from_slice(b.get(5..37).ok_or_else(bad)?)), 37)
            }
            _ => return Err(bad()),
        };
        let root = b.get(at..at + 32).ok_or_else(bad)?;
        Ok(VersionInfo {
            vid,
            link,
            root: MerkleHash::from_slice(root),
        })
    }
}

/// What one merge did and how long it took.
#[derive(Clone, Debug)]
pub struct MergeReport {
    pub root: MerkleHash,
    pub rows_read: u64,
    pub leaves_read: u64,
    pub rows_written: u64,
    pub rows_deleted: u64,
    pub bytes_written: u64,
    /// Walking the changes and hashing.
    pub compute: Duration,
    /// Building the write batch, undo layer included.
    pub undo: Duration,
    pub write: Duration,
}

fn layer_key(vid: u32, pos: &[u8]) -> Vec<u8> {
    let mut k = Vec::with_capacity(4 + pos.len());
    k.extend_from_slice(&vid.to_be_bytes());
    k.extend_from_slice(pos);
    k
}

/// A layer entry: `[0]` for no row, `[1] ‖ row`.
fn layer_value(row: Option<&[u8]>) -> Vec<u8> {
    match row {
        None => vec![0],
        Some(r) => {
            let mut v = Vec::with_capacity(1 + r.len());
            v.push(1);
            v.extend_from_slice(r);
            v
        }
    }
}

fn meta_key(id: &H256) -> Vec<u8> {
    let mut k = vec![META_VERSION];
    k.extend_from_slice(id.as_bytes());
    k
}

fn cf_options(cache: &Cache) -> Options {
    let mut bb = BlockBasedOptions::default();
    bb.set_block_cache(cache);
    bb.set_bloom_filter(10.0, false);
    bb.set_cache_index_and_filter_blocks(true);
    let mut cf = Options::default();
    cf.set_block_based_table_factory(&bb);
    cf.set_write_buffer_size(128 << 20);
    cf.set_max_write_buffer_number(4);
    cf.set_target_file_size_base(64 << 20);
    // Hashes do not compress; positions are prefix-compressed by the block
    // format anyway.
    cf.set_compression_type(DBCompressionType::None);
    cf
}

impl SnapshotStore {
    pub fn open(path: &Path, cache_bytes: usize) -> Result<Self> {
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        opts.set_max_background_jobs(4);
        opts.set_max_open_files(4096);
        let cache = Cache::new_lru_cache(cache_bytes).map_err(db_err)?;
        let cfds = vec![
            ColumnFamilyDescriptor::new(CF_BASE, cf_options(&cache)),
            ColumnFamilyDescriptor::new(CF_LAYER, cf_options(&cache)),
            ColumnFamilyDescriptor::new(CF_META, Options::default()),
        ];
        let db = DB::open_cf_descriptors(&opts, path, cfds).map_err(db_err)?;
        let mut versions = Versions::default();
        {
            let meta = db.cf_handle(CF_META).unwrap();
            for item in db.iterator_cf(meta, IteratorMode::Start) {
                let (k, v) = item.map_err(db_err)?;
                if &*k == META_BASE {
                    versions.base = Some(H256::from_slice(&v));
                } else if k.first() == Some(&META_VERSION) && k.len() == 33 {
                    versions.map.insert(
                        H256::from_slice(&k[1..]),
                        VersionInfo::decode(&v)?,
                    );
                }
            }
        }
        Ok(SnapshotStore {
            db,
            versions: RwLock::new(versions),
            writer: Mutex::new(()),
        })
    }

    fn cf(&self, name: &str) -> &ColumnFamily {
        self.db.cf_handle(name).unwrap()
    }

    pub fn root(&self, id: &H256) -> Option<MerkleHash> {
        self.versions.read().map.get(id).map(|v| v.root)
    }

    pub fn base(&self) -> Option<H256> { self.versions.read().base }

    pub fn version_ids(&self) -> Vec<H256> {
        self.versions.read().map.keys().copied().collect()
    }

    /// Reads at version `id`.
    pub fn view(&self, id: &H256) -> Result<View<'_>> {
        if !self.versions.read().map.contains_key(id) {
            return Err(format!("no snapshot version {:?}", id));
        }
        Ok(View {
            store: self,
            id: *id,
            capture: None,
        })
    }

    /// The row of version `id` at `pos`; `capture` keeps the stored bytes.
    fn row_at(
        &self, id: &H256, pos: &[u8], capture: Option<&Capture>,
    ) -> Result<Option<Row>> {
        let versions = self.versions.read();
        let mut v = versions
            .map
            .get(id)
            .ok_or_else(|| format!("no snapshot version {:?}", id))?;
        while let Some(link) = v.link {
            if let Some(entry) = self
                .db
                .get_pinned_cf(self.cf(CF_LAYER), &layer_key(v.vid, pos))
                .map_err(db_err)?
            {
                let row = (entry[0] != 0).then(|| &entry[1..]);
                if let Some(c) = capture {
                    c.put(pos, row);
                }
                return row.map(Row::decode).transpose();
            }
            v = &versions.map[&link];
        }
        let row = self
            .db
            .get_pinned_cf(self.cf(CF_BASE), pos)
            .map_err(db_err)?;
        if let Some(c) = capture {
            c.put(pos, row.as_deref());
        }
        row.as_deref().map(Row::decode).transpose()
    }

    /// For building the first version: write rows straight into the base.
    /// Only valid while the store has no version.
    pub fn bulk_writer(&self) -> Result<BulkWriter<'_>> {
        if !self.versions.read().map.is_empty() {
            return Err(
                "bulk load into a snapshot store that has versions".into()
            );
        }
        Ok(BulkWriter {
            store: self,
            batch: WriteBatch::default(),
            rows: 0,
        })
    }

    /// Write the root row of a bulk-built trie and make it version `id`, the
    /// base.
    pub fn finish_bulk(
        &self, id: H256, parts: RootParts,
    ) -> Result<MerkleHash> {
        let _w = self.writer.lock();
        let mut versions = self.versions.write();
        if !versions.map.is_empty() {
            return Err(
                "bulk load into a snapshot store that has versions".into()
            );
        }
        let mut batch = WriteBatch::default();
        let root = parts.emit(|pos, row| {
            batch.put_cf(self.cf(CF_BASE), pos, &row);
            Ok(())
        })?;
        let info = VersionInfo {
            vid: 0,
            link: None,
            root,
        };
        batch.put_cf(self.cf(CF_META), &meta_key(&id), &info.encode());
        batch.put_cf(self.cf(CF_META), META_BASE, id.as_bytes());
        self.db.write(batch).map_err(db_err)?;
        self.db.flush().map_err(db_err)?;
        versions.map.insert(id, info);
        versions.base = Some(id);
        Ok(root)
    }

    /// Make version `id` from `parent` and `changes` (sorted plain keys,
    /// `None` deletes). `leaves` reads `parent`'s key-value pairs.
    pub fn merge<L: LeafSource>(
        &self, parent: &H256, id: H256,
        changes: &[(Vec<u8>, Option<Box<[u8]>>)], leaves: &L,
    ) -> Result<MergeReport> {
        let _w = self.writer.lock();
        if self.versions.read().map.contains_key(&id) {
            return Err(format!("snapshot version {:?} exists", id));
        }
        let on_base = self.base() == Some(*parent);
        // On the base, the undo layer needs the rows the merge overwrites.
        // The merge reads each of them on its way down, except at positions
        // where the old version has no row: inside an old compressed path
        // (a split) or under an old leaf or empty slot (new subtrees).
        let capture = Capture::default();
        let view = View {
            capture: on_base.then_some(&capture),
            ..self.view(parent)?
        };
        let t = Instant::now();
        let out = merge(&view, leaves, changes)?;
        let compute = t.elapsed();

        let t = Instant::now();
        let current = self.versions.read().clone();
        let parent_info = current.map[parent];
        let vid = current.map.values().map(|v| v.vid).max().unwrap_or(0) + 1;
        let mut batch = WriteBatch::default();
        let (base, layer) = (self.cf(CF_BASE), self.cf(CF_LAYER));
        let mut bytes = 0u64;
        let mut deleted = 0u64;
        for (pos, row) in &out.writes {
            bytes += (pos.len() + row.as_ref().map_or(0, |r| r.len())) as u64;
            deleted += row.is_none() as u64;
            if on_base {
                let old = capture.take(pos);
                // Release builds of this workspace keep debug assertions on,
                // so check with a read only under the unit tests.
                #[cfg(test)]
                assert_eq!(
                    old,
                    self.db
                        .get_pinned_cf(base, pos)
                        .map_err(db_err)?
                        .map(|r| r.to_vec()),
                    "the merge read every row it overwrites"
                );
                batch.put_cf(
                    layer,
                    &layer_key(parent_info.vid, pos),
                    &layer_value(old.as_deref()),
                );
                match row {
                    Some(r) => batch.put_cf(base, pos, r),
                    None => batch.delete_cf(base, pos),
                }
            } else {
                batch.put_cf(
                    layer,
                    &layer_key(vid, pos),
                    &layer_value(row.as_deref()),
                );
            }
        }
        let undo = t.elapsed();

        let t = Instant::now();
        let mut next = current;
        let info = VersionInfo {
            vid,
            link: (!on_base).then_some(*parent),
            root: out.root,
        };
        next.map.insert(id, info);
        if on_base {
            next.map.get_mut(parent).unwrap().link = Some(id);
            next.base = Some(id);
        }
        self.stage_versions(&mut batch, &next, &[*parent, id], &[])?;
        {
            let mut versions = self.versions.write();
            self.db.write(batch).map_err(db_err)?;
            *versions = next;
        }
        Ok(MergeReport {
            root: out.root,
            rows_read: out.stats.rows_read,
            leaves_read: out.stats.leaves_read,
            rows_written: out.writes.len() as u64 - deleted,
            rows_deleted: deleted,
            bytes_written: bytes,
            compute,
            undo,
            write: t.elapsed(),
        })
    }

    /// Forget every version, for a bulk load of a state from elsewhere (a
    /// snapshot sync).
    pub fn reset(&self) -> Result<()> {
        let _w = self.writer.lock();
        let mut versions = self.versions.write();
        // Row positions are nibbles and layer keys start with a version
        // number below 2^31, meta keys with a letter: all are below 0xff.
        let end = [0xffu8; 8];
        for name in [CF_BASE, CF_LAYER, CF_META] {
            self.db
                .delete_range_cf(self.cf(name), &[][..], &end[..])
                .map_err(db_err)?;
        }
        self.db.flush().map_err(db_err)?;
        *versions = Versions::default();
        Ok(())
    }

    /// Forget version `id`; versions built on it stay readable.
    pub fn drop_version(&self, id: &H256) -> Result<()> {
        let _w = self.writer.lock();
        let mut next = self.versions.read().clone();
        let v = *next
            .map
            .get(id)
            .ok_or_else(|| format!("no snapshot version {:?}", id))?;
        let mut children: Vec<H256> = next
            .map
            .iter()
            .filter(|(_, i)| i.link == Some(*id))
            .map(|(k, _)| *k)
            .collect();
        children.sort();
        let mut batch = WriteBatch::default();
        let (base, layer) = (self.cf(CF_BASE), self.cf(CF_LAYER));
        let mut changed = children.clone();
        match v.link {
            Some(link) => {
                // row(child) = its layer, else row(v) = v's layer, else
                // row(link): copy v's entries the child does not override.
                let own = self.layer_entries(v.vid)?;
                for c in &children {
                    let cvid = next.map[c].vid;
                    for (pos, entry) in &own {
                        let k = layer_key(cvid, pos);
                        if self
                            .db
                            .get_pinned_cf(layer, &k)
                            .map_err(db_err)?
                            .is_none()
                        {
                            batch.put_cf(layer, &k, entry);
                        }
                    }
                    next.map.get_mut(c).unwrap().link = Some(link);
                }
            }
            None if children.is_empty() => {
                batch.delete_range_cf(base, &[][..], &[0xffu8][..]);
                next.base = None;
            }
            None => {
                // The first child becomes the base; the others, which were
                // relative to v, get v's rows wherever the new base differs.
                let heir = children[0];
                let heir_vid = next.map[&heir].vid;
                let heir_entries = self.layer_entries(heir_vid)?;
                for c in &children[1..] {
                    let cvid = next.map[c].vid;
                    for (pos, _) in &heir_entries {
                        let k = layer_key(cvid, pos);
                        if self
                            .db
                            .get_pinned_cf(layer, &k)
                            .map_err(db_err)?
                            .is_none()
                        {
                            let old = self
                                .db
                                .get_pinned_cf(base, pos)
                                .map_err(db_err)?;
                            batch.put_cf(
                                layer,
                                &k,
                                &layer_value(old.as_deref()),
                            );
                        }
                    }
                    next.map.get_mut(c).unwrap().link = Some(heir);
                }
                for (pos, entry) in &heir_entries {
                    match entry[0] {
                        0 => batch.delete_cf(base, pos),
                        _ => batch.put_cf(base, pos, &entry[1..]),
                    }
                }
                batch.delete_range_cf(
                    layer,
                    &heir_vid.to_be_bytes(),
                    &(heir_vid + 1).to_be_bytes(),
                );
                next.map.get_mut(&heir).unwrap().link = None;
                next.base = Some(heir);
            }
        }
        batch.delete_range_cf(
            layer,
            &v.vid.to_be_bytes(),
            &(v.vid + 1).to_be_bytes(),
        );
        next.map.remove(id);
        changed.retain(|c| c != id);
        self.stage_versions(&mut batch, &next, &changed, &[*id])?;
        let mut versions = self.versions.write();
        self.db.write(batch).map_err(db_err)?;
        *versions = next;
        Ok(())
    }

    /// Every entry of the layer of version number `vid`, by position.
    fn layer_entries(&self, vid: u32) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        let prefix = vid.to_be_bytes();
        let mode = IteratorMode::From(&prefix, Direction::Forward);
        for item in self.db.iterator_cf(self.cf(CF_LAYER), mode) {
            let (k, v) = item.map_err(db_err)?;
            if !k.starts_with(&prefix) {
                break;
            }
            out.push((k[4..].to_vec(), v.to_vec()));
        }
        Ok(out)
    }

    fn stage_versions(
        &self, batch: &mut WriteBatch, next: &Versions, changed: &[H256],
        removed: &[H256],
    ) -> Result<()> {
        let meta = self.cf(CF_META);
        for id in changed {
            if let Some(info) = next.map.get(id) {
                batch.put_cf(meta, &meta_key(id), &info.encode());
            }
        }
        for id in removed {
            batch.delete_cf(meta, &meta_key(id));
        }
        match &next.base {
            Some(b) => batch.put_cf(meta, META_BASE, b.as_bytes()),
            None => batch.delete_cf(meta, META_BASE),
        }
        Ok(())
    }

    /// Flush memtables and compact everything, for measuring disk use.
    pub fn compact(&self) -> Result<()> {
        for name in [CF_BASE, CF_LAYER] {
            self.db.flush_cf(self.cf(name)).map_err(db_err)?;
            self.db.compact_range_cf(
                self.cf(name),
                None::<&[u8]>,
                None::<&[u8]>,
            );
        }
        Ok(())
    }

    pub fn property(&self, cf: &str, name: &str) -> Option<u64> {
        self.db
            .property_int_value_cf(self.cf(cf), name)
            .ok()
            .flatten()
    }
}

pub struct View<'a> {
    store: &'a SnapshotStore,
    id: H256,
    capture: Option<&'a Capture>,
}

impl RowSource for View<'_> {
    fn row(&self, pos: &[u8]) -> Result<Option<Row>> {
        self.store.row_at(&self.id, pos, self.capture)
    }
}

/// Rows a merge read, as stored, by position; sharded for parallel readers.
struct Capture {
    shards: Vec<Mutex<HashMap<Vec<u8>, Option<Vec<u8>>>>>,
}

impl Default for Capture {
    fn default() -> Self {
        Capture {
            shards: (0..16).map(|_| Mutex::new(HashMap::new())).collect(),
        }
    }
}

impl Capture {
    fn shard(&self, pos: &[u8]) -> &Mutex<HashMap<Vec<u8>, Option<Vec<u8>>>> {
        &self.shards[pos.get(1).copied().unwrap_or(0) as usize & 15]
    }

    fn put(&self, pos: &[u8], row: Option<&[u8]>) {
        self.shard(pos)
            .lock()
            .entry(pos.to_vec())
            .or_insert_with(|| row.map(|r| r.to_vec()));
    }

    /// The row read at `pos`; none was read where the old version has none.
    fn take(&self, pos: &[u8]) -> Option<Vec<u8>> {
        self.shard(pos).lock().remove(pos).flatten()
    }
}

/// Writes rows of a bulk build into the base, in batches without the
/// write-ahead log; [`SnapshotStore::finish_bulk`] flushes them.
pub struct BulkWriter<'a> {
    store: &'a SnapshotStore,
    batch: WriteBatch,
    rows: u64,
}

impl BulkWriter<'_> {
    const BATCH_ROWS: u64 = 1 << 16;

    pub fn put(&mut self, pos: &[u8], row: Vec<u8>) -> Result<()> {
        self.batch.put_cf(self.store.cf(CF_BASE), pos, &row);
        self.rows += 1;
        if self.rows % Self::BATCH_ROWS == 0 {
            self.flush()?;
        }
        Ok(())
    }

    pub fn rows(&self) -> u64 { self.rows }

    pub fn flush(&mut self) -> Result<()> {
        if !self.batch.is_empty() {
            let mut opts = WriteOptions::default();
            opts.disable_wal(true);
            let batch = std::mem::take(&mut self.batch);
            self.store.db.write_opt(batch, &opts).map_err(db_err)?;
        }
        Ok(())
    }
}

impl Drop for BulkWriter<'_> {
    fn drop(&mut self) { let _ = self.flush(); }
}
