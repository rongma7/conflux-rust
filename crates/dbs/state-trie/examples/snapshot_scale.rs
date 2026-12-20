// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The snapshot node table at mainnet scale: how long a period's merge takes
//! and how much disk the table needs.
//!
//! ```text
//! snapshot_scale <dir> gen <million keys> <threads>
//! snapshot_scale <dir> merge <rounds> <changes per round> <threads>
//! snapshot_scale <dir> verify <threads>
//! ```
//!
//! `gen` writes a synthetic state into `<dir>/kv` (plain key → value, what
//! the versioned key-value store would hold) and builds its node table in
//! `<dir>/trie`. The state is shaped like mainnet's: about 8% of the keys
//! are accounts, one in twenty accounts is a contract with a code key, a
//! storage root key and storage slots, and slot counts fall off as
//! 1 / rank, so a few contracts hold most of the storage. Values are short.
//!
//! `merge` applies rounds of changes, each a new snapshot version on top of
//! the last: 60% slot updates and 5% slot deletes (contracts picked in
//! proportion to their size), 25% new slots, 10% account updates. After each
//! round the key-value store is brought up to date outside the timing.
//!
//! `verify` recomputes the root from the key-value store from scratch and
//! compares it with the newest version.

use cfx_state_trie::{
    nibbles::key_to_nibbles,
    snapshot::{Builder, LeafSource, Result, RootParts, SnapshotStore},
};
use cfx_types::H256;
use keccak_hash::keccak;
use rayon::prelude::*;
use rocksdb::{
    BlockBasedOptions, Cache, DBOptions, LRUCacheOptions, SeekKey, Writable,
    WriteBatch, WriteOptions, DB,
};
use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

struct Params {
    accounts: u64,
    contracts: u64,
    /// Contract of rank `i` (from 0) has `max(1, k / (i + 1))` slots.
    k: f64,
}

impl Params {
    fn for_total(total: u64) -> Self {
        let accounts = total * 8 / 100;
        let contracts = accounts / 20;
        let harmonic: f64 = (1..=contracts).map(|i| 1.0 / i as f64).sum();
        let slots = (total - accounts - 2 * contracts) as f64;
        Params {
            accounts,
            contracts,
            k: slots / harmonic,
        }
    }

    fn slots(&self, i: u64) -> u64 {
        if i >= self.contracts {
            0
        } else {
            ((self.k / (i + 1) as f64) as u64).max(1)
        }
    }

    fn save(&self, dir: &Path) {
        std::fs::write(
            dir.join("params.txt"),
            format!("{} {} {}", self.accounts, self.contracts, self.k),
        )
        .unwrap();
    }

    fn load(dir: &Path) -> Self {
        let s = std::fs::read_to_string(dir.join("params.txt")).unwrap();
        let f: Vec<&str> = s.split_whitespace().collect();
        Params {
            accounts: f[0].parse().unwrap(),
            contracts: f[1].parse().unwrap(),
            k: f[2].parse().unwrap(),
        }
    }
}

fn address(i: u64) -> [u8; 20] {
    let mut seed = vec![b'a'];
    seed.extend_from_slice(&i.to_be_bytes());
    keccak(&seed).as_bytes()[..20].try_into().unwrap()
}

fn slot(i: u64, s: u64) -> [u8; 32] {
    let mut seed = i.to_be_bytes().to_vec();
    seed.extend_from_slice(&s.to_be_bytes());
    keccak(&seed).0
}

fn slot_key(addr: &[u8; 20], slot: &[u8; 32]) -> Vec<u8> {
    [&addr[..], b"data", &slot[..]].concat()
}

/// A short value derived from `seed`: accounts are about 70 bytes, the rest
/// 1 to 20.
fn value(seed: &[u8], round: u64, account: bool) -> Box<[u8]> {
    let mut s = seed.to_vec();
    s.extend_from_slice(&round.to_be_bytes());
    let h = keccak(&s);
    let len = if account {
        64 + h[0] as usize % 12
    } else {
        1 + h[0] as usize % 20
    };
    (0..len).map(|i| h[i % 32] ^ i as u8).collect()
}

fn open_kv(path: &Path) -> DB {
    let mut opts = DBOptions::new();
    opts.create_if_missing(true);
    opts.set_max_background_jobs(4);
    opts.set_max_open_files(4096);
    let mut cache_opts = LRUCacheOptions::new();
    cache_opts.set_capacity(1 << 30);
    let cache = Cache::new_lru_cache(cache_opts);
    let mut bb = BlockBasedOptions::new();
    bb.set_block_cache(&cache);
    bb.set_bloom_filter(10, false);
    let mut cf = rocksdb::ColumnFamilyOptions::new();
    cf.set_block_based_table_factory(&bb);
    cf.set_write_buffer_size(128 << 20);
    cf.set_target_file_size_base(64 << 20);
    DB::open_cf(
        opts,
        path.to_str().unwrap(),
        vec![rocksdb::rocksdb_options::ColumnFamilyDescriptor::new(
            "default", cf,
        )],
    )
    .unwrap()
}

struct KvLeaves<'a>(&'a DB);

impl LeafSource for KvLeaves<'_> {
    fn leaf_under(&self, pos: &[u8]) -> Result<(Vec<u8>, Box<[u8]>)> {
        let lo: Vec<u8> = pos
            .chunks(2)
            .map(|p| p[0] << 4 | p.get(1).copied().unwrap_or(0))
            .collect();
        let mut it = self.0.iter();
        it.seek(SeekKey::Key(&lo))?;
        if it.valid()? {
            let n = key_to_nibbles(it.key());
            if n.starts_with(pos) {
                return Ok((n, it.value().into()));
            }
        }
        Err(format!("no leaf under {:?}", pos))
    }
}

fn no_wal() -> WriteOptions {
    let mut o = WriteOptions::new();
    o.disable_wal(true);
    o
}

fn rss_mb() -> (u64, u64) {
    let s = std::fs::read_to_string("/proc/self/status").unwrap();
    let get = |name: &str| {
        s.lines()
            .find(|l| l.starts_with(name))
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0)
            / 1024
    };
    (get("VmRSS:"), get("VmHWM:"))
}

fn du_mb(path: &Path) -> u64 {
    let mut total = 0;
    if let Ok(rd) = std::fs::read_dir(path) {
        for e in rd.flatten() {
            let m = e.metadata().unwrap();
            total += if m.is_dir() {
                du_mb(&e.path()) * (1 << 20)
            } else {
                m.len()
            };
        }
    }
    total >> 20
}

fn pool(threads: usize) -> rayon::ThreadPool {
    rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build()
        .unwrap()
}

/// Prints `counter` every 30 s until dropped.
struct Progress {
    stop: Arc<AtomicBool>,
}

impl Progress {
    fn start(label: &'static str, counter: Arc<AtomicU64>) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let s = stop.clone();
        std::thread::spawn(move || {
            let t = Instant::now();
            while !s.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_secs(1));
                if t.elapsed().as_secs() % 30 == 0 {
                    let (rss, _) = rss_mb();
                    println!(
                        "  {} {:.1} M after {:.0} s, rss {} MB",
                        label,
                        counter.load(Ordering::Relaxed) as f64 / 1e6,
                        t.elapsed().as_secs_f64(),
                        rss
                    );
                }
            }
        });
        Progress { stop }
    }
}

impl Drop for Progress {
    fn drop(&mut self) { self.stop.store(true, Ordering::Relaxed); }
}

fn generate(dir: &Path, total: u64, threads: usize) {
    let p = Params::for_total(total);
    std::fs::create_dir_all(dir).unwrap();
    p.save(dir);
    let slots: u64 = (0..p.contracts).map(|i| p.slots(i)).sum();
    println!(
        "accounts {} contracts {} slots {} (largest {}), keys {}",
        p.accounts,
        p.contracts,
        slots,
        p.slots(0),
        p.accounts + 2 * p.contracts + slots
    );
    let t = Instant::now();
    let mut addrs: Vec<([u8; 20], u64)> = (0..p.accounts)
        .into_par_iter()
        .map(|i| (address(i), i))
        .collect();
    addrs.par_sort_unstable();
    println!("addresses sorted in {:.1} s", t.elapsed().as_secs_f64());

    let store = SnapshotStore::open(&dir.join("trie"), 1 << 30).unwrap();
    let kv = open_kv(&dir.join("kv"));
    let keys_done = Arc::new(AtomicU64::new(0));
    let progress = Progress::start("keys", keys_done.clone());
    let t = Instant::now();
    let parts: Vec<RootParts> = pool(threads).install(|| {
        (0..16u8)
            .into_par_iter()
            .map(|nib| {
                let lo = addrs.partition_point(|(a, _)| a[0] >> 4 < nib);
                let hi = addrs.partition_point(|(a, _)| a[0] >> 4 <= nib);
                let mut rows = store.bulk_writer().unwrap();
                let kv_batch = WriteBatch::new();
                let mut builder =
                    Builder::new(|pos: &[u8], row: Vec<u8>| rows.put(pos, row));
                let mut emit = |key: Vec<u8>, v: Box<[u8]>| {
                    kv_batch.put(&key, &v).unwrap();
                    if kv_batch.count() >= 1 << 16 {
                        kv.write_opt(&kv_batch, &no_wal()).unwrap();
                        kv_batch.clear();
                        keys_done.fetch_add(1 << 16, Ordering::Relaxed);
                    }
                    builder.push(&key, v).unwrap();
                };
                for (addr, i) in &addrs[lo..hi] {
                    emit(addr.to_vec(), value(addr, 0, true));
                    if *i < p.contracts {
                        let code_hash = keccak(addr);
                        emit(
                            [&addr[..], b"code", code_hash.as_bytes()].concat(),
                            value(code_hash.as_bytes(), 0, false),
                        );
                        emit(
                            [&addr[..], b"data"].concat(),
                            value(&addr[..4], 0, false),
                        );
                        let mut ss: Vec<[u8; 32]> =
                            (0..p.slots(*i)).map(|s| slot(*i, s)).collect();
                        ss.sort_unstable();
                        for s in &ss {
                            emit(slot_key(addr, s), value(s, 0, false));
                        }
                    }
                }
                drop(emit);
                let parts = builder.finish().unwrap();
                kv.write_opt(&kv_batch, &no_wal()).unwrap();
                rows.flush().unwrap();
                parts
            })
            .collect()
    });
    drop(progress);
    let mut root_parts = RootParts::empty();
    for part in &parts {
        root_parts.absorb(part);
    }
    let root = store
        .finish_bulk(H256::from_low_u64_be(0), root_parts)
        .unwrap();
    kv.flush(true).unwrap();
    println!(
        "built in {:.1} s, root {:?}, rss/hwm {:?} MB",
        t.elapsed().as_secs_f64(),
        root,
        rss_mb()
    );

    let t = Instant::now();
    store.compact().unwrap();
    kv.compact_range(None, None);
    println!(
        "compacted in {:.1} s; disk: trie {} MB, kv {} MB",
        t.elapsed().as_secs_f64(),
        du_mb(&dir.join("trie")),
        du_mb(&dir.join("kv"))
    );
    println!(
        "trie rows (estimate) {:?}",
        store.property("base", "rocksdb.estimate-num-keys")
    );
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 { self.next() % n }
}

fn changes_for_round(
    p: &Params, cumulative: &[u64], round: u64, n: usize,
) -> Vec<(Vec<u8>, Option<Box<[u8]>>)> {
    let mut rng =
        Rng(0x9e3779b97f4a7c15 ^ (round + 1).wrapping_mul(0x2545f4914f6cdd1d));
    let total_slots = *cumulative.last().unwrap();
    let mut out = std::collections::BTreeMap::new();
    let mut fresh = 0u64;
    while out.len() < n {
        let roll = rng.below(100);
        if roll < 10 {
            let addr = address(rng.below(p.accounts));
            let v = value(&addr, round + 1, true);
            out.insert(addr.to_vec(), Some(v));
            continue;
        }
        // A contract in proportion to its size.
        let g = rng.below(total_slots);
        let i = cumulative.partition_point(|&c| c <= g) as u64;
        let addr = address(i);
        if roll < 35 {
            // A new slot; indices past the initial ones, distinct per round.
            let s = slot(i, p.slots(i) + (round + 1) * 1_000_000_000 + fresh);
            fresh += 1;
            out.insert(slot_key(&addr, &s), Some(value(&s, round + 1, false)));
        } else {
            let s = slot(i, rng.below(p.slots(i)));
            let v = if roll < 40 {
                None
            } else {
                Some(value(&s, round + 1, false))
            };
            out.insert(slot_key(&addr, &s), v);
        }
    }
    out.into_iter().collect()
}

fn merge_rounds(dir: &Path, rounds: u64, n: usize, threads: usize) {
    let p = Params::load(dir);
    let mut cumulative = Vec::with_capacity(p.contracts as usize);
    let mut acc = 0;
    for i in 0..p.contracts {
        acc += p.slots(i);
        cumulative.push(acc);
    }
    let store = SnapshotStore::open(&dir.join("trie"), 1 << 30).unwrap();
    let kv = open_kv(&dir.join("kv"));
    let pool = pool(threads);
    let mut parent = store.base().unwrap();
    let first_round = parent.to_low_u64_be();
    println!(
        "disk before: trie {} MB, kv {} MB",
        du_mb(&dir.join("trie")),
        du_mb(&dir.join("kv"))
    );
    for round in first_round..first_round + rounds {
        let changes = changes_for_round(&p, &cumulative, round, n);
        let deletes = changes.iter().filter(|(_, v)| v.is_none()).count();
        let id = H256::from_low_u64_be(round + 1);
        let t = Instant::now();
        let report = pool
            .install(|| store.merge(&parent, id, &changes, &KvLeaves(&kv)))
            .unwrap();
        let total = t.elapsed();
        println!(
            "round {}: {} changes ({} deletes) merged in {:.2} s (walk+hash {:.2}, batch {:.2}, write {:.2}); \
             rows read {}, leaves read {}, rows written {}, deleted {}, {:.1} MB; rss/hwm {:?} MB",
            round + 1,
            changes.len(),
            deletes,
            total.as_secs_f64(),
            report.compute.as_secs_f64(),
            report.undo.as_secs_f64(),
            report.write.as_secs_f64(),
            report.rows_read,
            report.leaves_read,
            report.rows_written,
            report.rows_deleted,
            report.bytes_written as f64 / 1e6,
            rss_mb()
        );
        let batch = WriteBatch::new();
        for (k, v) in &changes {
            match v {
                Some(v) => batch.put(k, v).unwrap(),
                None => batch.delete(k).unwrap(),
            }
        }
        kv.write(&batch).unwrap();
        parent = id;
    }
    store.compact().unwrap();
    println!(
        "disk after (compacted, {} versions): trie {} MB, kv {} MB",
        store.version_ids().len(),
        du_mb(&dir.join("trie")),
        du_mb(&dir.join("kv"))
    );
}

fn verify(dir: &Path, threads: usize) {
    let store = SnapshotStore::open(&dir.join("trie"), 1 << 30).unwrap();
    let kv = open_kv(&dir.join("kv"));
    let t = Instant::now();
    let parts: Vec<RootParts> = pool(threads).install(|| {
        (0..16u8)
            .into_par_iter()
            .map(|nib| {
                let mut b = Builder::new(|_: &[u8], _: Vec<u8>| Ok(()));
                let mut it = kv.iter();
                it.seek(SeekKey::Key(&[nib << 4])).unwrap();
                while it.valid().unwrap() && it.key()[0] >> 4 == nib {
                    b.push(it.key(), it.value().into()).unwrap();
                    it.next().unwrap();
                }
                b.finish().unwrap()
            })
            .collect()
    });
    let mut root_parts = RootParts::empty();
    for part in &parts {
        root_parts.absorb(part);
    }
    let root = root_parts.emit(|_, _| Ok(())).unwrap();
    let base = store.base().unwrap();
    println!(
        "recomputed root {:?} in {:.1} s; newest version {:?} has {:?}: {}",
        root,
        t.elapsed().as_secs_f64(),
        base,
        store.root(&base).unwrap(),
        if Some(root) == store.root(&base) {
            "MATCH"
        } else {
            "MISMATCH"
        }
    );
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let dir = PathBuf::from(&args[1]);
    match args[2].as_str() {
        "gen" => generate(
            &dir,
            args[3].parse::<u64>().unwrap() * 1_000_000,
            args[4].parse().unwrap(),
        ),
        "merge" => merge_rounds(
            &dir,
            args[3].parse().unwrap(),
            args[4].parse().unwrap(),
            args[5].parse().unwrap(),
        ),
        "verify" => verify(&dir, args[3].parse().unwrap()),
        _ => panic!("unknown command"),
    }
}
