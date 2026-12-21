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

use super::{merge::merge_with, LeafSource, Result, RootParts, Row, RowSource};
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
/// A change of the rows under way, written in several batches: see
/// [`Pending`].
const META_PENDING: &[u8] = b"pending";

/// What to take back out of a change of the rows that did not finish.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Pending {
    /// The version number whose layer holds the old rows of the base the
    /// change overwrote so far (the base's own number).
    undo: Option<u32>,
    /// A version number not recorded yet whose layer the change wrote.
    unrecorded: Option<u32>,
}

impl Pending {
    fn encode(&self) -> Vec<u8> {
        let mut v = Vec::with_capacity(10);
        for x in [self.undo, self.unrecorded] {
            match x {
                None => v.extend_from_slice(&[0; 5]),
                Some(n) => {
                    v.push(1);
                    v.extend_from_slice(&n.to_be_bytes());
                }
            }
        }
        v
    }

    fn decode(b: &[u8]) -> Result<Self> {
        let bad = || "corrupt pending change record".to_string();
        let field = |at: usize| -> Result<Option<u32>> {
            let f = b.get(at..at + 5).ok_or_else(bad)?;
            Ok((f[0] != 0)
                .then(|| u32::from_be_bytes(f[1..].try_into().unwrap())))
        };
        Ok(Pending {
            undo: field(0)?,
            unrecorded: field(5)?,
        })
    }
}

/// Entries of a layer moved per write batch: when undoing a cut change, and
/// when dropping a version. Small under the unit tests, to cross batches.
#[cfg(not(test))]
const UNDO_BATCH: usize = 1 << 15;
#[cfg(test)]
const UNDO_BATCH: usize = 3;
const LAYER_CHUNK: usize = UNDO_BATCH;

fn db_err(e: rocksdb::Error) -> String { format!("snapshot store: {}", e) }

pub struct SnapshotStore {
    db: DB,
    versions: RwLock<Versions>,
    writer: Mutex<()>,
    /// Leave the rows of a failed merge as a crash would.
    #[cfg(test)]
    pub(super) leave_cut_merges: std::sync::atomic::AtomicBool,
    /// Fail a drop that folds into the base after this many batches.
    #[cfg(test)]
    pub(super) cut_folds_after: std::sync::atomic::AtomicUsize,
}

#[derive(Clone, Default)]
struct Versions {
    map: HashMap<H256, VersionInfo>,
    base: Option<H256>,
    /// While a merge on the base writes its rows: the base's version number,
    /// whose layer holds the rows the merge overwrote so far. Reads at the
    /// base look there first.
    undoing: Option<u32>,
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

/// The memtables of all columns together, by default.
pub const DEFAULT_WRITE_BUFFERS: usize = 256 << 20;

fn cf_options(cache: &Cache) -> Options {
    let mut bb = BlockBasedOptions::default();
    bb.set_block_cache(cache);
    bb.set_bloom_filter(10.0, false);
    bb.set_cache_index_and_filter_blocks(true);
    let mut cf = Options::default();
    cf.set_block_based_table_factory(&bb);
    cf.set_write_buffer_size(64 << 20);
    cf.set_max_write_buffer_number(4);
    cf.set_target_file_size_base(64 << 20);
    // Hashes do not compress; positions are prefix-compressed by the block
    // format anyway.
    cf.set_compression_type(DBCompressionType::None);
    cf
}

impl SnapshotStore {
    pub fn open(path: &Path, cache_bytes: usize) -> Result<Self> {
        Self::open_with_write_buffers(path, cache_bytes, DEFAULT_WRITE_BUFFERS)
    }

    /// Like [`SnapshotStore::open`], the memtables of all columns together
    /// held to about `write_buffer_bytes` (RocksDB flushes the largest when
    /// they pass it).
    pub fn open_with_write_buffers(
        path: &Path, cache_bytes: usize, write_buffer_bytes: usize,
    ) -> Result<Self> {
        let mut opts = Options::default();
        opts.set_db_write_buffer_size(write_buffer_bytes);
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
        Self::finish_cut_merge(&db)?;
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
            #[cfg(test)]
            leave_cut_merges: Default::default(),
            #[cfg(test)]
            cut_folds_after: usize::MAX.into(),
        })
    }

    /// Take back out the rows of a change that did not finish (see
    /// [`Pending`]): put back the rows of the base it overwrote from the
    /// undo layer, and drop the layer of the version it did not record.
    fn finish_cut_merge(db: &DB) -> Result<()> {
        let meta = db.cf_handle(CF_META).unwrap();
        let Some(record) = db.get_cf(meta, META_PENDING).map_err(db_err)?
        else {
            return Ok(());
        };
        let pending = Pending::decode(&record)?;
        let (base, layer) = (
            db.cf_handle(CF_BASE).unwrap(),
            db.cf_handle(CF_LAYER).unwrap(),
        );
        if let Some(undo) = pending.undo {
            // In batches; an undo entry stays until its row is back, so
            // this can be cut short too and run again.
            let prefix = undo.to_be_bytes();
            loop {
                let mut batch = WriteBatch::default();
                let mode = IteratorMode::From(&prefix, Direction::Forward);
                for item in db.iterator_cf(layer, mode).take(UNDO_BATCH) {
                    let (k, v) = item.map_err(db_err)?;
                    if !k.starts_with(&prefix) {
                        break;
                    }
                    match v[0] {
                        0 => batch.delete_cf(base, &k[4..]),
                        _ => batch.put_cf(base, &k[4..], &v[1..]),
                    }
                    batch.delete_cf(layer, &k);
                }
                if batch.is_empty() {
                    break;
                }
                db.write(batch).map_err(db_err)?;
            }
        }
        let mut batch = WriteBatch::default();
        if let Some(vid) = pending.unrecorded {
            batch.delete_range_cf(
                layer,
                &vid.to_be_bytes(),
                &(vid + 1).to_be_bytes(),
            );
        }
        batch.delete_cf(meta, META_PENDING);
        db.write(batch).map_err(db_err)?;
        Ok(())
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
        if versions.undoing == Some(v.vid) {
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
    ///
    /// The rows are written as the merge produces them, one subtree of the
    /// root at a time, each in its own write batch, so a merge holds the rows
    /// of one subtree in memory, not all of them. Until the last batch, which
    /// records the version, nobody reads them:
    /// - on the base, each batch also stores the rows it overwrites in the
    ///   parent's layer (its undo layer), which the base's reads look in first
    ///   meanwhile (`Versions::undoing`);
    /// - elsewhere they go to the layer of a version number nobody reads.
    ///
    /// A merge cut short leaves a record (`META_PENDING`) by which
    /// [`SnapshotStore::open`] takes its rows back out.
    pub fn merge<L: LeafSource>(
        &self, parent: &H256, id: H256,
        changes: &[(Vec<u8>, Option<Box<[u8]>>)], leaves: &L,
    ) -> Result<MergeReport> {
        let _w = self.writer.lock();
        let current = self.versions.read().clone();
        if current.map.contains_key(&id) {
            return Err(format!("snapshot version {:?} exists", id));
        }
        let parent_info = *current
            .map
            .get(parent)
            .ok_or_else(|| format!("no snapshot version {:?}", parent))?;
        let on_base = current.base == Some(*parent);
        let vid = current.map.values().map(|v| v.vid).max().unwrap_or(0) + 1;
        // On the base, the undo layer needs the rows the merge overwrites.
        // The merge reads each of them on its way down, except at positions
        // where the old version has no row: inside an old compressed path
        // (a split) or under an old leaf or empty slot (new subtrees).
        let capture = Capture::default();
        let view = View {
            capture: on_base.then_some(&capture),
            ..self.view(parent)?
        };
        let (base, layer) = (self.cf(CF_BASE), self.cf(CF_LAYER));
        let started = Instant::now();
        let (mut undo, mut write) = (Duration::ZERO, Duration::ZERO);
        let (mut rows_written, mut rows_deleted, mut bytes) =
            (0u64, 0u64, 0u64);
        let mut first = true;
        let mut last: Option<WriteBatch> = None;
        let merged = merge_with(&view, leaves, changes, |part| {
            let is_root = part.keys().any(|p| p.is_empty());
            let mut rows = part.into_iter().peekable();
            while rows.peek().is_some() {
                let t = Instant::now();
                let mut batch = WriteBatch::default();
                if first {
                    let pending = if on_base {
                        Pending {
                            undo: Some(parent_info.vid),
                            unrecorded: None,
                        }
                    } else {
                        Pending {
                            undo: None,
                            unrecorded: Some(vid),
                        }
                    };
                    batch.put_cf(
                        self.cf(CF_META),
                        META_PENDING,
                        &pending.encode(),
                    );
                }
                // A part may hold most of the rows, when the keys share
                // their first nibble: write it in batches of a bounded
                // size, each with the undo rows of what it overwrites.
                for (pos, row) in rows.by_ref().take(UNDO_BATCH) {
                    bytes += (pos.len() + row.as_ref().map_or(0, |r| r.len()))
                        as u64;
                    rows_deleted += row.is_none() as u64;
                    rows_written += row.is_some() as u64;
                    if on_base {
                        let old = capture.take(&pos);
                        // Release builds of this workspace keep debug
                        // assertions on, so check with a read only under
                        // the unit tests.
                        #[cfg(test)]
                        assert_eq!(
                            old,
                            self.db
                                .get_pinned_cf(base, &pos)
                                .map_err(db_err)?
                                .map(|r| r.to_vec()),
                            "the merge read every row it overwrites"
                        );
                        batch.put_cf(
                            layer,
                            &layer_key(parent_info.vid, &pos),
                            &layer_value(old.as_deref()),
                        );
                        match row {
                            Some(r) => batch.put_cf(base, &pos, &r),
                            None => batch.delete_cf(base, &pos),
                        }
                    } else {
                        batch.put_cf(
                            layer,
                            &layer_key(vid, &pos),
                            &layer_value(row.as_deref()),
                        );
                    }
                }
                undo += t.elapsed();
                if is_root {
                    // The root's part, the root's row alone, goes in with
                    // the version record.
                    last = Some(batch);
                    break;
                }
                let t = Instant::now();
                {
                    let mut versions = self.versions.write();
                    self.db.write(batch).map_err(db_err)?;
                    if on_base && first {
                        versions.undoing = Some(parent_info.vid);
                    }
                }
                first = false;
                write += t.elapsed();
            }
            // The rows the merge read in this part and did not overwrite;
            // the parts are disjoint, so none is needed again (the root's
            // row stays for the last part).
            capture.clear();
            Ok(())
        });
        let (root, stats) = match merged {
            Ok(m) => m,
            Err(e) => {
                #[cfg(test)]
                if self
                    .leave_cut_merges
                    .load(std::sync::atomic::Ordering::Relaxed)
                {
                    return Err(e);
                }
                // Each batch of the undo restores rows and drops their undo
                // entries together, so a read at the base, which looks at
                // the undo entry first, finds the old row either way.
                Self::finish_cut_merge(&self.db)?;
                self.versions.write().undoing = None;
                return Err(e);
            }
        };

        let t = Instant::now();
        let mut batch = last.unwrap_or_default();
        batch.delete_cf(self.cf(CF_META), META_PENDING);
        let mut next = current;
        let info = VersionInfo {
            vid,
            link: (!on_base).then_some(*parent),
            root,
        };
        next.map.insert(id, info);
        if on_base {
            next.map.get_mut(parent).unwrap().link = Some(id);
            next.base = Some(id);
        }
        next.undoing = None;
        self.stage_versions(&mut batch, &next, &[*parent, id], &[])?;
        {
            let mut versions = self.versions.write();
            self.db.write(batch).map_err(db_err)?;
            *versions = next;
        }
        write += t.elapsed();
        Ok(MergeReport {
            root,
            rows_read: stats.rows_read,
            leaves_read: stats.leaves_read,
            rows_written,
            rows_deleted,
            bytes_written: bytes,
            compute: started.elapsed().saturating_sub(undo + write),
            undo,
            write,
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
    ///
    /// Rows move in batches of a bounded size, so that dropping a version
    /// with a large layer does not take memory in proportion; each batch
    /// leaves every version reading as before:
    /// - entries copied into a version's layer equal what it read through the
    ///   version it links to;
    /// - rows folded into the base go with the rows they overwrite into the
    ///   dropped version's layer, which its reads look at first meanwhile.
    ///
    /// The last batch records the new links.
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
        let (base, layer) = (self.cf(CF_BASE), self.cf(CF_LAYER));
        let mut last = WriteBatch::default();
        let mut changed = children.clone();
        match v.link {
            Some(link) => {
                // row(child) = its layer, else row(v) = v's layer, else
                // row(link): copy v's entries the child does not override.
                for c in &children {
                    let cvid = next.map[c].vid;
                    self.layer_chunks(v.vid, |chunk| {
                        let mut batch = WriteBatch::default();
                        for (pos, entry) in &chunk {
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
                        self.db.write(batch).map_err(db_err)
                    })?;
                    next.map.get_mut(c).unwrap().link = Some(link);
                }
            }
            None if children.is_empty() => {
                last.delete_range_cf(base, &[][..], &[0xffu8][..]);
                next.base = None;
            }
            None => {
                // The first child becomes the base; the others, which were
                // relative to v, get v's rows wherever the new base differs.
                let heir = children[0];
                let heir_vid = next.map[&heir].vid;
                for c in &children[1..] {
                    let cvid = next.map[c].vid;
                    self.layer_chunks(heir_vid, |chunk| {
                        let mut batch = WriteBatch::default();
                        for (pos, _) in &chunk {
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
                        self.db.write(batch).map_err(db_err)
                    })?;
                    next.map.get_mut(c).unwrap().link = Some(heir);
                }
                // Fold the heir's layer into the base, v's reads going to
                // the rows it overwrites; a cut fold is undone on opening.
                let mut first = true;
                #[cfg(test)]
                let mut batches = 0;
                let folded = self.layer_chunks(heir_vid, |chunk| {
                    #[cfg(test)]
                    {
                        use std::sync::atomic::Ordering::Relaxed;
                        if batches == self.cut_folds_after.load(Relaxed) {
                            return Err("cut".into());
                        }
                        batches += 1;
                    }
                    let mut batch = WriteBatch::default();
                    if first {
                        let pending = Pending {
                            undo: Some(v.vid),
                            unrecorded: None,
                        };
                        batch.put_cf(
                            self.cf(CF_META),
                            META_PENDING,
                            &pending.encode(),
                        );
                    }
                    for (pos, entry) in &chunk {
                        let old =
                            self.db.get_pinned_cf(base, pos).map_err(db_err)?;
                        batch.put_cf(
                            layer,
                            &layer_key(v.vid, pos),
                            &layer_value(old.as_deref()),
                        );
                        match entry[0] {
                            0 => batch.delete_cf(base, pos),
                            _ => batch.put_cf(base, pos, &entry[1..]),
                        }
                    }
                    let mut versions = self.versions.write();
                    self.db.write(batch).map_err(db_err)?;
                    versions.undoing = Some(v.vid);
                    first = false;
                    Ok(())
                });
                if let Err(e) = folded {
                    #[cfg(test)]
                    if self
                        .leave_cut_merges
                        .load(std::sync::atomic::Ordering::Relaxed)
                    {
                        return Err(e);
                    }
                    Self::finish_cut_merge(&self.db)?;
                    self.versions.write().undoing = None;
                    return Err(e);
                }
                last.delete_range_cf(
                    layer,
                    &heir_vid.to_be_bytes(),
                    &(heir_vid + 1).to_be_bytes(),
                );
                next.map.get_mut(&heir).unwrap().link = None;
                next.base = Some(heir);
            }
        }
        last.delete_range_cf(
            layer,
            &v.vid.to_be_bytes(),
            &(v.vid + 1).to_be_bytes(),
        );
        last.delete_cf(self.cf(CF_META), META_PENDING);
        next.map.remove(id);
        next.undoing = None;
        changed.retain(|c| c != id);
        self.stage_versions(&mut last, &next, &changed, &[*id])?;
        let mut versions = self.versions.write();
        self.db.write(last).map_err(db_err)?;
        *versions = next;
        Ok(())
    }

    /// The entries of the layer of version number `vid`, by position, handed
    /// to `f` in chunks of at most `LAYER_CHUNK`. Each chunk is read anew
    /// from where the last ended, so no iterator stays open while `f`
    /// writes.
    fn layer_chunks(
        &self, vid: u32,
        mut f: impl FnMut(Vec<(Vec<u8>, Vec<u8>)>) -> Result<()>,
    ) -> Result<()> {
        let prefix = vid.to_be_bytes();
        let mut from = prefix.to_vec();
        loop {
            let mut chunk = Vec::new();
            let mut more = false;
            let mode = IteratorMode::From(&from, Direction::Forward);
            for item in self.db.iterator_cf(self.cf(CF_LAYER), mode) {
                let (k, v) = item.map_err(db_err)?;
                if !k.starts_with(&prefix) {
                    break;
                }
                if chunk.len() == LAYER_CHUNK {
                    from = k.to_vec();
                    more = true;
                    break;
                }
                chunk.push((k[4..].to_vec(), v.to_vec()));
            }
            if !chunk.is_empty() {
                f(chunk)?;
            }
            if !more {
                return Ok(());
            }
        }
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

    /// The version numbers that have layer entries, and the record of a
    /// change cut short, if any: whether it has an undo layer, whether an
    /// unrecorded version.
    #[cfg(test)]
    pub(super) fn leftovers(
        &self,
    ) -> (std::collections::BTreeSet<u32>, Option<(bool, bool)>) {
        let mut vids = std::collections::BTreeSet::new();
        for item in self.db.iterator_cf(self.cf(CF_LAYER), IteratorMode::Start)
        {
            let (k, _) = item.unwrap();
            vids.insert(u32::from_be_bytes(k[..4].try_into().unwrap()));
        }
        let pending = self
            .db
            .get_cf(self.cf(CF_META), META_PENDING)
            .unwrap()
            .map(|r| Pending::decode(&r).unwrap())
            .map(|p| (p.undo.is_some(), p.unrecorded.is_some()));
        (vids, pending)
    }

    /// The version numbers of the versions that are layers.
    #[cfg(test)]
    pub(super) fn layer_vids(&self) -> std::collections::BTreeSet<u32> {
        self.versions
            .read()
            .map
            .values()
            .filter(|v| v.link.is_some())
            .map(|v| v.vid)
            .collect()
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

    /// Forget every row read but the root's, which the merge reads first
    /// and overwrites last.
    fn clear(&self) {
        for s in &self.shards {
            s.lock().retain(|pos, _| pos.is_empty());
        }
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
