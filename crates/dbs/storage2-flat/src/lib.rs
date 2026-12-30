//! The cfx-storage2 multi-version flat key-value store, isolated from the
//! host project's type world.
//!
//! Every value this crate accepts or returns is a byte string or a 32-byte
//! array; commits are named by the 32-byte epoch hash. The store keeps one
//! version per epoch: the unconfirmed epochs form a tree (the pending part),
//! and the confirmed chain is the history.

use std::{
    collections::VecDeque,
    ops::Deref,
    path::Path,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
};

use cfx_storage2::{
    backends::impls::kvdb_rocksdb::WrappedRocksDb,
    flat::{
        AfterConfirm, FlatError, FlatHistoricalTable, FlatHistory, FlatImport,
        FlatPendingTable, FlatStorage, HistoryPin, HistoryReclaim,
        PendingCleanup, PrefixIter,
    },
    PendingError, StorageError,
};
use ethereum_types::H256;
use parking_lot::{Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, Instant};

/// How much one batch of a reclamation of the history does at most: rows
/// of the overwrite log, versions removed, commits removed. Smaller
/// batches hold the store's lock for less time, so a confirmation waits
/// less; the reclamation takes more batches. A limit of 0 is taken as 1.
pub use cfx_storage2::{
    backends::impls::kvdb_rocksdb::RocksDbMemory,
    flat::{ConfirmLimits, FlatMemory, ReclaimLimits},
};

type Storage = FlatStorage<
    WrappedRocksDb<FlatHistoricalTable>,
    WrappedRocksDb<FlatPendingTable>,
>;

/// The epoch hash naming a commit.
pub type CommitId = [u8; 32];

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("flat store error: {0}")]
    Backend(String),
}

pub type Result<T> = std::result::Result<T, Error>;

fn backend_err(e: FlatError) -> Error { Error::Backend(format!("{:?}", e)) }

fn to_s2(id: &CommitId) -> H256 { H256(*id) }

fn from_s2(id: H256) -> CommitId { id.0 }

/// What [`FlatStore::commit`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitOutcome {
    /// The commit was added.
    Added,
    /// The store has the commit already (a replay after a restart).
    AlreadyPresent,
    /// The parent is neither pending nor the historical tip: a fork below the
    /// confirmed part, or a parent the store never had. Nothing is written.
    ParentMissing,
}

/// The flat store, shared behind a lock: writes take it exclusively, reads
/// shared. The slow parts of a confirmation run without it.
/// See [`FlatStore::range_iter`].
pub struct RangeIter {
    from: Box<[u8]>,
    to: Option<Box<[u8]>>,
    source: RangeSource,
    /// Read from a pending commit and not handed out yet.
    buffer: VecDeque<(Box<[u8]>, Box<[u8]>)>,
}

enum RangeSource {
    History {
        history: FlatHistory<WrappedRocksDb<FlatHistoricalTable>>,
        commit: H256,
        /// Where the next batch starts; `None` when done.
        next: Option<Box<[u8]>>,
        _pin: HistoryPin,
    },
    Pending(PrefixIter<WrappedRocksDb<FlatHistoricalTable>>),
    Done,
}

impl RangeIter {
    fn take_buffered(
        &mut self, limit: usize,
    ) -> Result<Option<Vec<(Box<[u8]>, Box<[u8]>)>>> {
        let n = limit.min(self.buffer.len());
        Ok(Some(self.buffer.drain(..n).collect())
            .filter(|b: &Vec<_>| !b.is_empty()))
    }

    /// Up to `limit` keys (at least one) with their values; `None` when the
    /// iteration is done.
    pub fn next_batch(
        &mut self, limit: usize,
    ) -> Result<Option<Vec<(Box<[u8]>, Box<[u8]>)>>> {
        let limit = limit.max(1);
        match &mut self.source {
            RangeSource::Done => self.take_buffered(limit),
            RangeSource::History {
                history,
                commit,
                next,
                ..
            } => {
                let Some(from) = next.take() else {
                    return Ok(None);
                };
                let batch = history
                    .export(commit, &from, self.to.as_deref(), limit)
                    .map_err(backend_err)?;
                *next = batch.next;
                Ok(Some(batch.items).filter(|items| !items.is_empty()))
            }
            RangeSource::Pending(iter) => {
                while self.buffer.len() < limit {
                    let Some(batch) =
                        iter.next_batch(PREFIX_BATCH).map_err(backend_err)?
                    else {
                        self.source = RangeSource::Done;
                        break;
                    };
                    let mut ended = false;
                    for (k, v) in batch {
                        if *k < *self.from {
                            continue;
                        }
                        if self.to.as_deref().map_or(false, |to| *k >= *to) {
                            ended = true;
                            break;
                        }
                        self.buffer.push_back((k, v));
                    }
                    if ended {
                        self.source = RangeSource::Done;
                        break;
                    }
                }
                self.take_buffered(limit)
            }
        }
    }
}

/// Reads of the state of one historical commit, which stays readable while
/// this lives (it is pinned). Unlike the reads of [`FlatStore`], these take
/// no lock of the store and do not look the commit up again each time.
pub struct HistoricalReader {
    history: FlatHistory<WrappedRocksDb<FlatHistoricalTable>>,
    commit: H256,
    _pin: HistoryPin,
}

impl HistoricalReader {
    /// The first key in `[from, to)` (`to = None`: no upper end), with its
    /// value: one seek of the history.
    pub fn first_in_range(
        &self, from: &[u8], to: Option<&[u8]>,
    ) -> Result<Option<(Box<[u8]>, Box<[u8]>)>> {
        Ok(self
            .history
            .export(&self.commit, from, to, 1)
            .map_err(backend_err)?
            .items
            .into_iter()
            .next())
    }
}

pub struct FlatStore {
    storage: RwLock<Storage>,
    /// Serializes the confirmations, and the background work they leave.
    confirmations: Arc<Mutex<()>>,
    /// The background work of a confirmation is running.
    background_running: Arc<AtomicBool>,
    /// A reclamation of the history below the floor is running.
    reclaim_running: Arc<AtomicBool>,
    /// The threads of the background work and of the reclamations; joined
    /// when the store is dropped, so that the databases are closed then.
    threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
    /// The store is being dropped: a reclamation stops between batches.
    closing: Arc<AtomicBool>,
    /// Which import of the store's life is the last begun; changed holding
    /// `storage`.
    last_import: AtomicU64,
    /// The limits of each batch of a reclamation.
    reclaim_limits: ReclaimLimits,
    /// The limits of each batch a confirmation writes to the history.
    confirm_limits: ConfirmLimits,
    /// Waiting for `storage` to read it.
    read_waits: WaitCounter,
    /// Waiting for `storage` to add a commit.
    commit_waits: WaitCounter,
    /// Adding a commit, holding `storage`: writing it, checking it out.
    commit_writes: WaitCounter,
    commit_checkouts: WaitCounter,
}

/// How often and how long the store's lock was waited for.
#[derive(Default)]
struct WaitCounter {
    count: AtomicU64,
    waited: AtomicU64,
    total_ns: AtomicU64,
    max_ns: AtomicU64,
}

impl WaitCounter {
    fn record(&self, wait: Option<Duration>) {
        self.count.fetch_add(1, Ordering::Relaxed);
        if let Some(wait) = wait {
            let ns = wait.as_nanos() as u64;
            self.waited.fetch_add(1, Ordering::Relaxed);
            self.total_ns.fetch_add(ns, Ordering::Relaxed);
            self.max_ns.fetch_max(ns, Ordering::Relaxed);
        }
    }

    fn get(&self) -> LockWait {
        LockWait {
            count: self.count.load(Ordering::Relaxed),
            waited: self.waited.load(Ordering::Relaxed),
            total: Duration::from_nanos(self.total_ns.load(Ordering::Relaxed)),
            max: Duration::from_nanos(self.max_ns.load(Ordering::Relaxed)),
        }
    }
}

/// How long the store's lock was waited for, since the store was opened.
#[derive(Clone, Copy, Debug, Default)]
pub struct LockWait {
    /// Times the lock was taken.
    pub count: u64,
    /// Of them, the times it was not free at once.
    pub waited: u64,
    /// Waiting in all.
    pub total: Duration,
    /// The longest wait.
    pub max: Duration,
}

/// The waits for the store's lock of the reads and of the commits, and
/// the time the commits held it.
#[derive(Clone, Copy, Debug, Default)]
pub struct LockWaits {
    pub reads: LockWait,
    pub commits: LockWait,
    /// Writing the commits (`waited`, `total` and `max` are of all).
    pub commit_writes: LockWait,
    /// Checking them out (the same).
    pub commit_checkouts: LockWait,
}

/// How long a confirmation took.
#[derive(Clone, Copy, Debug)]
pub struct ConfirmTiming {
    /// Waiting for the store's lock, to prepare and to finish.
    pub lock_wait: Duration,
    /// Holding it, to prepare (shared) and to finish (exclusive).
    pub locked: Duration,
    /// Writing the history, not holding it.
    pub unlocked: Duration,
}

/// What a raise of the history floor did.
#[derive(Clone, Copy, Debug)]
pub struct GcRaise {
    /// The floor applied (not above the historical tip).
    pub floor: u64,
    /// Holding the store's lock to raise it.
    pub locked: Duration,
    /// A reclamation was started; `false` if one was still running.
    pub reclaim_started: bool,
}

/// A part of a commit taking longer is logged.
const SLOW_COMMIT: Duration = Duration::from_millis(50);

/// Keys read per batch when a prefix iteration collects all of it.
const PREFIX_BATCH: usize = 4096;

impl FlatStore {
    /// Opens the store in `dir` (created if missing): the history in
    /// `dir/history`, the pending part in `dir/pending`. The pending part is
    /// recovered.
    pub fn open(dir: &Path) -> Result<Self> {
        Self::open_with_memory(dir, None)
    }

    /// Like [`FlatStore::open`], the block cache and the write buffers of
    /// the two databases sized by `memory` (`None`: cfx-storage2's
    /// defaults). With a small budget, keep each write batch well below a
    /// table's share of it: see [`FlatStore::with_confirm_limits`].
    pub fn open_with_memory(
        dir: &Path, memory: Option<FlatMemory>,
    ) -> Result<Self> {
        let storage = Storage::open_paths_with_memory(
            dir.join("history"),
            dir.join("pending"),
            memory,
        )
        .map_err(backend_err)?;
        Ok(Self {
            storage: RwLock::new(storage),
            confirmations: Default::default(),
            background_running: Default::default(),
            reclaim_running: Default::default(),
            threads: Default::default(),
            closing: Default::default(),
            last_import: Default::default(),
            reclaim_limits: ReclaimLimits::default(),
            confirm_limits: ConfirmLimits::default(),
            read_waits: Default::default(),
            commit_waits: Default::default(),
            commit_writes: Default::default(),
            commit_checkouts: Default::default(),
        })
    }

    /// Takes the lock to read, counting the wait if it is not free.
    fn read_storage(&self) -> RwLockReadGuard<'_, Storage> {
        if let Some(guard) = self.storage.try_read() {
            self.read_waits.record(None);
            return guard;
        }
        let started = Instant::now();
        let guard = self.storage.read();
        self.read_waits.record(Some(started.elapsed()));
        guard
    }

    /// Takes the lock to add a commit, counting the wait if it is not free.
    fn commit_storage(&self) -> RwLockWriteGuard<'_, Storage> {
        if let Some(guard) = self.storage.try_write() {
            self.commit_waits.record(None);
            return guard;
        }
        let started = Instant::now();
        let guard = self.storage.write();
        self.commit_waits.record(Some(started.elapsed()));
        guard
    }

    /// How long the reads and the commits waited for the store's lock.
    pub fn lock_waits(&self) -> LockWaits {
        LockWaits {
            reads: self.read_waits.get(),
            commits: self.commit_waits.get(),
            commit_writes: self.commit_writes.get(),
            commit_checkouts: self.commit_checkouts.get(),
        }
    }

    /// Sets the limits of each batch of the reclamations to come (by default
    /// [`ReclaimLimits::default`]).
    pub fn with_reclaim_limits(mut self, limits: ReclaimLimits) -> Self {
        self.reclaim_limits = limits;
        self
    }

    /// Sets the limits of each batch the confirmations to come write to the
    /// history (by default [`ConfirmLimits::default`]).
    pub fn with_confirm_limits(mut self, limits: ConfirmLimits) -> Self {
        self.confirm_limits = limits;
        self
    }

    /// Adds `commit` on `parent` (`None`: the first commit of an empty
    /// store) with these changes (`None` deletes the key), and checks it out:
    /// the next epoch reads its parent fastest when it is checked out.
    pub fn commit(
        &self, parent: Option<CommitId>, commit: CommitId,
        changes: Vec<(Box<[u8]>, Option<Box<[u8]>>)>,
    ) -> Result<CommitOutcome> {
        let mut storage = self.commit_storage();
        {
            let reader = storage.as_reader().map_err(backend_err)?;
            if reader
                .commit_height(&to_s2(&commit))
                .map_err(backend_err)?
                .is_some()
            {
                return Ok(CommitOutcome::AlreadyPresent);
            }
            // `None` only names the parent of the first commit: with a
            // history there is a commit before it. Without one, a pending
            // root other than this commit is refused by the store.
            let parent_ok = match parent {
                None => {
                    storage.historical_tip().map_err(backend_err)?.is_none()
                }
                Some(parent) => Self::can_be_parent(&storage, &parent)?,
            };
            if !parent_ok {
                return Ok(CommitOutcome::ParentMissing);
            }
        }
        let writing = Instant::now();
        let written =
            storage.commit(parent.as_ref().map(to_s2), to_s2(&commit), changes);
        let write_time = writing.elapsed();
        self.commit_writes.record(Some(write_time));
        if write_time > SLOW_COMMIT {
            log::info!(
                "flat store: writing commit {:?} took {:?}",
                to_s2(&commit),
                write_time
            );
        }
        match written {
            Ok(()) => {}
            // The parent is the historical tip, but the pending part has a
            // root already: this commit would be a second one.
            Err(FlatError::Storage(StorageError::PendingError(
                PendingError::MultipleRootsNotAllowed,
            ))) => return Ok(CommitOutcome::ParentMissing),
            Err(e) => return Err(backend_err(e)),
        }
        let checking_out = Instant::now();
        let checked_out = storage.checkout_current(to_s2(&commit));
        let checkout_time = checking_out.elapsed();
        self.commit_checkouts.record(Some(checkout_time));
        if checkout_time > SLOW_COMMIT {
            log::info!(
                "flat store: checking out commit {:?} took {:?}",
                to_s2(&commit),
                checkout_time
            );
        }
        checked_out.map_err(backend_err)?;
        Ok(CommitOutcome::Added)
    }

    /// A commit can go on `parent` if it is pending, or the historical tip
    /// (when the pending part has no root yet, see `commit`).
    fn can_be_parent(storage: &Storage, parent: &CommitId) -> Result<bool> {
        let parent = to_s2(parent);
        let reader = storage.as_reader().map_err(backend_err)?;
        let Some(height) =
            reader.commit_height(&parent).map_err(backend_err)?
        else {
            return Ok(false);
        };
        if height >= storage.height_of_pending_root() {
            return Ok(true);
        }
        Ok(storage
            .historical_tip()
            .map_err(backend_err)?
            .map_or(false, |(tip, _)| tip == parent))
    }

    /// Whether the state of `commit` can be read.
    pub fn is_readable(&self, commit: &CommitId) -> Result<bool> {
        let storage = self.read_storage();
        let reader = storage.as_reader().map_err(backend_err)?;
        reader.is_readable(&to_s2(commit)).map_err(backend_err)
    }

    /// The value of `key` in the state of `commit`.
    pub fn get(
        &self, commit: &CommitId, key: &[u8],
    ) -> Result<Option<Box<[u8]>>> {
        let storage = self.read_storage();
        storage.get(&to_s2(commit), key).map_err(backend_err)
    }

    /// The values of `keys` in the state of `commit`, read under one lock.
    pub fn get_batch(
        &self, commit: &CommitId, keys: &[&[u8]],
    ) -> Result<Vec<Option<Box<[u8]>>>> {
        let storage = self.read_storage();
        let reader = storage.as_reader().map_err(backend_err)?;
        let commit = to_s2(commit);
        keys.iter()
            .map(|key| reader.get(&commit, key).map_err(backend_err))
            .collect()
    }

    /// The keys starting with `prefix` in the state of `commit`, with their
    /// values, in key order. Collected whole.
    pub fn iter_prefix(
        &self, commit: &CommitId, prefix: &[u8],
    ) -> Result<Vec<(Vec<u8>, Box<[u8]>)>> {
        let mut iter = {
            let storage = self.read_storage();
            storage
                .iter_prefix(&to_s2(commit), prefix)
                .map_err(backend_err)?
        };
        let mut items = Vec::new();
        while let Some(batch) =
            iter.next_batch(PREFIX_BATCH).map_err(backend_err)?
        {
            items.extend(batch.into_iter().map(|(k, v)| (k.into_vec(), v)));
        }
        Ok(items)
    }

    /// The first key in `[from, to)` (`to = None`: no upper end) in the
    /// state of `commit`, with its value. See [`FlatStore::range`].
    pub fn first_in_range(
        &self, commit: &CommitId, from: &[u8], to: Option<&[u8]>,
    ) -> Result<Option<(Box<[u8]>, Box<[u8]>)>> {
        Ok(self.range(commit, from, to, 1)?.into_iter().next())
    }

    /// The first `limit` keys in `[from, to)` (`to = None`: no upper end)
    /// in the state of `commit`, with their values, in key order. See
    /// [`FlatStore::range_iter`] for the cost.
    pub fn range(
        &self, commit: &CommitId, from: &[u8], to: Option<&[u8]>, limit: usize,
    ) -> Result<Vec<(Box<[u8]>, Box<[u8]>)>> {
        Ok(self
            .range_iter(commit, from, to)?
            .next_batch(limit)?
            .unwrap_or_default())
    }

    /// A reader of the state of `commit` if it is a historical commit;
    /// `None` if it is pending or unknown.
    pub fn historical_reader(
        &self, commit: &CommitId,
    ) -> Result<Option<HistoricalReader>> {
        let storage = self.read_storage();
        let reader = storage.as_reader().map_err(backend_err)?;
        let commit = to_s2(commit);
        match reader.commit_height(&commit).map_err(backend_err)? {
            Some(h) if h < storage.height_of_pending_root() => {
                let history = storage.history();
                let pin = history.pin(&commit).map_err(backend_err)?;
                Ok(Some(HistoricalReader {
                    history,
                    commit,
                    _pin: pin,
                }))
            }
            _ => Ok(None),
        }
    }

    /// An iteration over `[from, to)` (`to = None`: no upper end) in the
    /// state of `commit`, in key order, in batches; it holds no lock of the
    /// store between them.
    ///
    /// A historical commit is pinned for the iteration and each batch is
    /// one seek of the history. A pending commit is read by iterating the
    /// keys under the longest prefix that `from` and `to` share, from the
    /// first one: the keys before `from` under that prefix are passed over
    /// once, at the first batch.
    pub fn range_iter(
        &self, commit: &CommitId, from: &[u8], to: Option<&[u8]>,
    ) -> Result<RangeIter> {
        let storage = self.read_storage();
        let reader = storage.as_reader().map_err(backend_err)?;
        let height =
            reader.commit_height(&to_s2(commit)).map_err(backend_err)?;
        let source = match height {
            Some(h) if h < storage.height_of_pending_root() => {
                let history = storage.history();
                let pin = history.pin(&to_s2(commit)).map_err(backend_err)?;
                RangeSource::History {
                    history,
                    commit: to_s2(commit),
                    next: Some(Box::from(from)),
                    _pin: pin,
                }
            }
            _ => {
                let shared = match to {
                    None => 0,
                    Some(to) => from
                        .iter()
                        .zip(to.iter())
                        .take_while(|(a, b)| a == b)
                        .count(),
                };
                RangeSource::Pending(
                    storage
                        .iter_prefix(&to_s2(commit), &from[..shared])
                        .map_err(backend_err)?,
                )
            }
        };
        Ok(RangeIter {
            from: Box::from(from),
            to: to.map(Box::from),
            source,
            buffer: VecDeque::new(),
        })
    }

    /// The latest historical commit and its height, if any.
    pub fn historical_tip(&self) -> Result<Option<(CommitId, u64)>> {
        Ok(self
            .read_storage()
            .historical_tip()
            .map_err(backend_err)?
            .map(|(c, h)| (from_s2(c), h)))
    }

    /// The height of the commit, pending or historical.
    pub fn commit_height(&self, commit: &CommitId) -> Result<Option<u64>> {
        let storage = self.read_storage();
        let reader = storage.as_reader().map_err(backend_err)?;
        reader.commit_height(&to_s2(commit)).map_err(backend_err)
    }

    /// Makes the ancestor of `pivot` at `height` the root of the pending
    /// part: the commits below it go to history, and the forks off them are
    /// dropped. The history is written without holding the store's lock:
    /// only the preparation holds it, shared, and the change of the root,
    /// exclusively; both take time linear in the commits confirmed, not in
    /// their changes. The pending snapshot and cleanup it leaves are run on
    /// a thread of their own, unless the previous ones are still running
    /// (they are due again at the next confirmation then).
    ///
    /// A confirmation that fails after writing part of its history leaves
    /// the reads as they were; the next one goes on from it.
    pub fn confirm(
        &self, height: u64, pivot: &CommitId,
    ) -> Result<ConfirmTiming> {
        let _serial = self.confirmations.lock();
        let mut timing = ConfirmTiming {
            lock_wait: Duration::ZERO,
            locked: Duration::ZERO,
            unlocked: Duration::ZERO,
        };
        let started = Instant::now();
        let prepared = {
            let storage = self.storage.read();
            let locked_at = Instant::now();
            timing.lock_wait += locked_at - started;
            let prepared = storage.prepare_confirm(height, to_s2(pivot));
            timing.locked += locked_at.elapsed();
            prepared.map_err(backend_err)?
        };
        let Some(confirm) = prepared else {
            return Ok(timing);
        };
        let mut confirm = confirm.with_limits(self.confirm_limits);
        let writing = Instant::now();
        confirm.run().map_err(backend_err)?;
        timing.unlocked = writing.elapsed();
        let started = Instant::now();
        let (after, cleanup) = {
            let mut storage = self.storage.write();
            let locked_at = Instant::now();
            timing.lock_wait += locked_at - started;
            let finished = storage
                .finish_confirm(confirm)
                .and_then(|after| Ok((after, storage.pending_cleanup()?)));
            timing.locked += locked_at.elapsed();
            finished.map_err(backend_err)?
        };
        self.spawn_background(after, cleanup);
        Ok(timing)
    }

    /// Raises the lowest readable height of the history to `floor` (not
    /// above the historical tip), and reclaims the history below it on a
    /// thread of its own, in batches, unless a reclamation is still running:
    /// the next raise picks up what it left.
    pub fn raise_floor(&self, floor: u64) -> Result<GcRaise> {
        let (applied, reclaim, locked) = {
            let mut storage = self.storage.write();
            let locked_at = Instant::now();
            let (applied, reclaim) = storage
                .gc_history_deferring_reclaim(floor)
                .map_err(backend_err)?;
            (applied, reclaim, locked_at.elapsed())
        };
        let reclaim_started = self.spawn_reclaim(applied, reclaim);
        Ok(GcRaise {
            floor: applied,
            locked,
            reclaim_started,
        })
    }

    /// The lowest readable height of the history.
    pub fn history_floor(&self) -> Result<u64> {
        self.read_storage().history_floor().map_err(backend_err)
    }

    fn spawn_reclaim(
        &self, floor: u64,
        reclaim: HistoryReclaim<WrappedRocksDb<FlatHistoricalTable>>,
    ) -> bool {
        if self.reclaim_running.swap(true, Ordering::AcqRel) {
            return false;
        }
        let running = self.reclaim_running.clone();
        let closing = self.closing.clone();
        let reclaim = reclaim.with_limits(self.reclaim_limits);
        let spawned = std::thread::Builder::new()
            .name("flat store reclamation".into())
            .spawn(move || {
                let started = Instant::now();
                let (mut batches, mut versions, mut longest) =
                    (0u64, 0u64, Duration::ZERO);
                // A reclamation stopped early is picked up by the next
                // raise of the floor.
                while !closing.load(Ordering::Acquire) {
                    let batch_started = Instant::now();
                    match reclaim.run_batch() {
                        Ok(batch) => {
                            batches += 1;
                            versions += batch.versions as u64;
                            longest = longest.max(batch_started.elapsed());
                            if !batch.more {
                                break;
                            }
                        }
                        Err(e) => {
                            log::warn!(
                                "flat store: reclaiming the history failed: {:?}",
                                e
                            );
                            break;
                        }
                    }
                }
                log::info!(
                    "flat store: reclaimed {} versions below height {} in {} \
                     batches, {:?} (longest batch {:?})",
                    versions,
                    floor,
                    batches,
                    started.elapsed(),
                    longest
                );
                drop(reclaim);
                running.store(false, Ordering::Release);
            });
        match spawned {
            Ok(handle) => {
                self.keep_thread(handle);
                true
            }
            Err(e) => {
                log::warn!(
                    "flat store: cannot spawn the reclamation thread: {}",
                    e
                );
                self.reclaim_running.store(false, Ordering::Release);
                false
            }
        }
    }

    /// Begins importing the state of `commit` at `height` above the
    /// historical tip, which need not be an ancestor of `commit`: see
    /// [`ImportSession::finish`]. Until the import is finished, the store
    /// reads as before; dropped unfinished, it is aborted.
    pub fn begin_import(
        &self, commit: &CommitId, height: u64,
    ) -> Result<ImportSession<&Self>> {
        let (import, number) = self.begin_import_raw(commit, height)?;
        Ok(ImportSession {
            store: self,
            import: Some(import),
            number,
        })
    }

    /// [`FlatStore::begin_import`], the session holding the store: for an
    /// import written over a while, as the chunks of a snapshot sync come in.
    pub fn begin_import_shared(
        self: &Arc<Self>, commit: &CommitId, height: u64,
    ) -> Result<ImportSession<Arc<Self>>> {
        let (import, number) = self.begin_import_raw(commit, height)?;
        Ok(ImportSession {
            store: self.clone(),
            import: Some(import),
            number,
        })
    }

    /// Waits for a confirmation running: the store refuses an import while
    /// one is.
    fn begin_import_raw(
        &self, commit: &CommitId, height: u64,
    ) -> Result<(FlatImport, u64)> {
        let _serial = self.confirmations.lock();
        let mut storage = self.storage.write();
        let import = storage
            .begin_import(to_s2(commit), height)
            .map_err(backend_err)?;
        let number = self.last_import.fetch_add(1, Ordering::Relaxed) + 1;
        Ok((import, number))
    }

    fn spawn_background(
        &self, after: AfterConfirm<WrappedRocksDb<FlatPendingTable>>,
        cleanup: Option<PendingCleanup<WrappedRocksDb<FlatPendingTable>>>,
    ) {
        if self.background_running.swap(true, Ordering::AcqRel) {
            // A snapshot not written is fine: the store logs relative to it
            // all the same, and the next one supersedes it. The rest of
            // what the confirmation left is done here, without the lock.
            drop(after.into_snapshot());
            return;
        }
        let running = self.background_running.clone();
        let spawned = std::thread::Builder::new()
            .name("flat store maintenance".into())
            .spawn(move || {
                if let Err(e) = after.run() {
                    log::warn!("flat store: pending snapshot failed: {:?}", e);
                }
                if let Some(cleanup) = cleanup {
                    if let Err(e) = cleanup.run() {
                        log::warn!(
                            "flat store: pending cleanup failed: {:?}",
                            e
                        );
                    }
                }
                running.store(false, Ordering::Release);
            });
        match spawned {
            Ok(handle) => self.keep_thread(handle),
            Err(e) => {
                log::warn!(
                    "flat store: cannot spawn the maintenance thread: {}",
                    e
                );
                self.background_running.store(false, Ordering::Release);
            }
        }
    }

    /// Keep a background thread to join on drop; forget those finished.
    fn keep_thread(&self, handle: std::thread::JoinHandle<()>) {
        let mut threads = self.threads.lock();
        threads.retain(|t| !t.is_finished());
        threads.push(handle);
    }
}

impl Drop for FlatStore {
    fn drop(&mut self) {
        self.closing.store(true, Ordering::Release);
        for t in self.threads.get_mut().drain(..) {
            if t.join().is_err() {
                log::warn!("flat store: a background thread panicked");
            }
        }
    }
}

/// An import being written, see [`FlatStore::begin_import`].
pub struct ImportSession<S: Deref<Target = FlatStore>> {
    store: S,
    import: Option<FlatImport>,
    /// Which import of the store's life this is.
    number: u64,
}

impl<S: Deref<Target = FlatStore>> ImportSession<S> {
    /// Writes keys and their values; a key must not be in two chunks.
    pub fn chunk(&mut self, items: Vec<(Box<[u8]>, Box<[u8]>)>) -> Result<()> {
        let import = self.import.as_ref().expect("not finished");
        self.store
            .storage
            .write()
            .import_chunk(import, items)
            .map_err(backend_err)
    }

    /// Makes the imported commit the historical tip; the pending part starts
    /// again on it. The history below it is the chain of the previous tip,
    /// which may not be an ancestor of the import: in the same write, the
    /// floor is raised to the import, so that none of it is readable, before
    /// or after a stop. Its reclamation runs on a thread of its own, as for
    /// [`FlatStore::raise_floor`]. Returns the floor applied.
    pub fn finish(mut self) -> Result<u64> {
        let import = self.import.take().expect("not finished");
        let (floor, reclaim) = self
            .store
            .storage
            .write()
            .finish_import_raising_floor(import)
            .map_err(backend_err)?;
        self.store.spawn_reclaim(floor, reclaim);
        Ok(floor)
    }
}

impl<S: Deref<Target = FlatStore>> Drop for ImportSession<S> {
    fn drop(&mut self) {
        if self.import.take().is_some() {
            let mut storage = self.store.storage.write();
            // An import begun since has removed this one, and is not this
            // session's to abort.
            if self.store.last_import.load(Ordering::Relaxed) != self.number {
                return;
            }
            if let Err(e) = storage.abort_import() {
                log::warn!("flat store: aborting an import failed: {:?}", e);
            }
        }
    }
}

#[cfg(test)]
mod tests;
