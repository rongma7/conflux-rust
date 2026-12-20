// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! Reads of the flat store at past versions, as the engine does them: the
//! leaves of a snapshot merge, the snapshot layer of a prefix lookup, and
//! point reads.
//!
//! ```text
//! flat_reads <dir> gen <million keys> <threads>
//! flat_reads <dir> run <epochs per period> <changes per period> <threads>
//! ```
//!
//! `gen` imports a synthetic state shaped like mainnet's (the generator of
//! the `snapshot_scale` example of cfx-state-trie) into a flat store as the
//! state of epoch 0, and builds its snapshot node table from the same keys.
//!
//! `run` commits two periods of epochs on top, each period changing
//! `<changes per period>` keys spread evenly over its epochs, and confirms
//! them into the history as it goes, as a node does. Then, with the state of
//! epoch 0 two periods deep in the history:
//!
//! - the first period's changes are merged into the snapshot table, the leaves
//!   read from the flat store at epoch 0, which is what making the next
//!   snapshot does; the root is then checked against a recomputation from the
//!   flat store at the end of the first period;
//! - prefix lookups of contract storage at epoch 0, as the snapshot layer of
//!   `iter_prefix` does them;
//! - point reads at epoch 0, at the end of the first period (history) and at
//!   the tip (pending).

use cfx_state_engine::FlatLeaves;
use cfx_state_trie::snapshot::{Builder, RootParts, SnapshotStore};
use cfx_types::H256;
use keccak_hash::keccak;
use rayon::prelude::*;
use std::{
    path::{Path, PathBuf},
    sync::{atomic::Ordering, mpsc, Arc},
    time::{Duration, Instant},
};
use storage2_flat::{CommitId, FlatStore};

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

struct Params {
    accounts: u64,
    contracts: u64,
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

fn cumulative(p: &Params) -> Vec<u64> {
    let mut out = Vec::with_capacity(p.contracts as usize);
    let mut acc = 0;
    for i in 0..p.contracts {
        acc += p.slots(i);
        out.push(acc);
    }
    out
}

/// The changes of one period: 60% slot updates and 5% slot deletes
/// (contracts in proportion to their size), 25% new slots, 10% accounts.
fn changes_for_period(
    p: &Params, cumulative: &[u64], period: u64, n: usize,
) -> Vec<(Vec<u8>, Option<Box<[u8]>>)> {
    let mut rng =
        Rng(0x9e3779b97f4a7c15 ^ (period + 1).wrapping_mul(0x2545f4914f6cdd1d));
    let total_slots = *cumulative.last().unwrap();
    let mut out = std::collections::BTreeMap::new();
    let mut fresh = 0u64;
    while out.len() < n {
        let roll = rng.below(100);
        if roll < 10 {
            let addr = address(rng.below(p.accounts));
            out.insert(addr.to_vec(), Some(value(&addr, period + 1, true)));
            continue;
        }
        let g = rng.below(total_slots);
        let i = cumulative.partition_point(|&c| c <= g) as u64;
        let addr = address(i);
        if roll < 35 {
            let s = slot(i, p.slots(i) + (period + 1) * 1_000_000_000 + fresh);
            fresh += 1;
            out.insert(slot_key(&addr, &s), Some(value(&s, period + 1, false)));
        } else {
            let s = slot(i, rng.below(p.slots(i)));
            let v = if roll < 40 {
                None
            } else {
                Some(value(&s, period + 1, false))
            };
            out.insert(slot_key(&addr, &s), v);
        }
    }
    out.into_iter().collect()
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

fn epoch_id(n: u64) -> CommitId { H256::from_low_u64_be(n + 1).0 }

fn generate(dir: &Path, total: u64, threads: usize) {
    let p = Params::for_total(total);
    std::fs::create_dir_all(dir).unwrap();
    p.save(dir);
    let mut addrs: Vec<([u8; 20], u64)> = (0..p.accounts)
        .into_par_iter()
        .map(|i| (address(i), i))
        .collect();
    addrs.par_sort_unstable();

    let flat = FlatStore::open(&dir.join("flat")).unwrap();
    let store = SnapshotStore::open(&dir.join("trie"), 1 << 30).unwrap();
    let t = Instant::now();
    let (tx, rx) = mpsc::sync_channel::<Vec<(Box<[u8]>, Box<[u8]>)>>(16);
    let importer = {
        let flat = &flat;
        std::thread::scope(|scope| {
            let importer = scope.spawn(move || {
                let mut session = flat.begin_import(&epoch_id(0), 0).unwrap();
                let (mut keys, mut chunks, mut busy) = (0u64, 0u64, Duration::ZERO);
                let mut last = Instant::now();
                for chunk in rx {
                    keys += chunk.len() as u64;
                    chunks += 1;
                    let w = Instant::now();
                    session.chunk(chunk).unwrap();
                    busy += w.elapsed();
                    if last.elapsed() > Duration::from_secs(30) {
                        last = Instant::now();
                        println!(
                            "  imported {:.1} M keys, {:.0} s in chunks, rss {:?} MB",
                            keys as f64 / 1e6,
                            busy.as_secs_f64(),
                            rss_mb()
                        );
                    }
                }
                let w = Instant::now();
                session.finish().unwrap();
                (keys, chunks, busy, w.elapsed())
            });
            let parts: Vec<RootParts> = pool(threads).install(|| {
                (0..16u8)
                    .into_par_iter()
                    .map(|nib| {
                        let lo =
                            addrs.partition_point(|(a, _)| a[0] >> 4 < nib);
                        let hi =
                            addrs.partition_point(|(a, _)| a[0] >> 4 <= nib);
                        let mut rows = store.bulk_writer().unwrap();
                        let mut chunk = Vec::with_capacity(1 << 16);
                        let mut builder =
                            Builder::new(|pos: &[u8], row: Vec<u8>| {
                                rows.put(pos, row)
                            });
                        let mut emit = |key: Vec<u8>, v: Box<[u8]>| {
                            chunk.push((Box::from(key.as_slice()), v.clone()));
                            if chunk.len() >= 1 << 16 {
                                tx.send(std::mem::take(&mut chunk)).unwrap();
                            }
                            builder.push(&key, v).unwrap();
                        };
                        for (addr, i) in &addrs[lo..hi] {
                            emit(addr.to_vec(), value(addr, 0, true));
                            if *i < p.contracts {
                                let code_hash = keccak(addr);
                                emit(
                                    [&addr[..], b"code", code_hash.as_bytes()]
                                        .concat(),
                                    value(code_hash.as_bytes(), 0, false),
                                );
                                emit(
                                    [&addr[..], b"data"].concat(),
                                    value(&addr[..4], 0, false),
                                );
                                let mut ss: Vec<[u8; 32]> = (0..p.slots(*i))
                                    .map(|s| slot(*i, s))
                                    .collect();
                                ss.sort_unstable();
                                for s in &ss {
                                    emit(slot_key(addr, s), value(s, 0, false));
                                }
                            }
                        }
                        drop(emit);
                        if !chunk.is_empty() {
                            tx.send(chunk).unwrap();
                        }
                        let parts = builder.finish().unwrap();
                        rows.flush().unwrap();
                        parts
                    })
                    .collect()
            });
            drop(tx);
            let mut root_parts = RootParts::empty();
            for part in &parts {
                root_parts.absorb(part);
            }
            let root =
                store.finish_bulk(H256(epoch_id(0)), root_parts).unwrap();
            println!("snapshot table built, root {:?}", root);
            importer.join().unwrap()
        })
    };
    let (keys, chunks, busy, finish) = importer;
    println!(
        "imported {} keys in {} chunks in {:.1} s ({:.1} s writing chunks, finish {:.1} s); \
         rss/hwm {:?} MB",
        keys,
        chunks,
        t.elapsed().as_secs_f64(),
        busy.as_secs_f64(),
        finish.as_secs_f64(),
        rss_mb()
    );
    drop(flat);
    store.compact().unwrap();
    println!(
        "disk: flat {} MB, trie {} MB",
        du_mb(&dir.join("flat")),
        du_mb(&dir.join("trie"))
    );
}

/// Latencies in microseconds: mean, p50, p99, max.
fn summary(mut us: Vec<f64>) -> String {
    if us.is_empty() {
        return "none".into();
    }
    us.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let mean = us.iter().sum::<f64>() / us.len() as f64;
    let at = |q: f64| us[((us.len() - 1) as f64 * q) as usize];
    format!(
        "n {} mean {:.1} p50 {:.1} p99 {:.1} max {:.1} µs",
        us.len(),
        mean,
        at(0.5),
        at(0.99),
        us[us.len() - 1]
    )
}

fn run(dir: &Path, epochs: u64, changes: usize, threads: usize) {
    let p = Params::load(dir);
    let cum = cumulative(&p);
    let flat = Arc::new(FlatStore::open(&dir.join("flat")).unwrap());
    let store = SnapshotStore::open(&dir.join("trie"), 1 << 30).unwrap();
    let pool = pool(threads);
    let base = epoch_id(0);
    println!(
        "disk before: flat {} MB, trie {} MB; history tip {:?}",
        du_mb(&dir.join("flat")),
        du_mb(&dir.join("trie")),
        flat.historical_tip().unwrap().map(|(_, h)| h)
    );

    // Two periods of epochs, confirmed as they go a little behind the tip.
    let periods: Vec<Vec<(Vec<u8>, Option<Box<[u8]>>)>> = (0..2)
        .map(|k| changes_for_period(&p, &cum, k, changes))
        .collect();
    let t = Instant::now();
    let mut commit_us = vec![];
    let mut confirm_s = vec![];
    for k in 0..2u64 {
        // Spread the period's changes over its epochs in a fixed shuffle.
        let mut order: Vec<usize> = (0..periods[k as usize].len()).collect();
        let mut rng = Rng(0x1234_5678 + k);
        for i in (1..order.len()).rev() {
            order.swap(i, rng.below(i as u64 + 1) as usize);
        }
        let per = order.len().div_ceil(epochs as usize);
        for e in 0..epochs {
            let height = k * epochs + e + 1;
            let mut c: Vec<(Box<[u8]>, Option<Box<[u8]>>)> =
                order[(e as usize * per).min(order.len())
                    ..((e as usize + 1) * per).min(order.len())]
                    .iter()
                    .map(|&i| {
                        let (key, v) = &periods[k as usize][i];
                        (Box::from(key.as_slice()), v.clone())
                    })
                    .collect();
            c.sort_by(|a, b| a.0.cmp(&b.0));
            let w = Instant::now();
            flat.commit(Some(epoch_id(height - 1)), epoch_id(height), c)
                .unwrap();
            commit_us.push(w.elapsed().as_secs_f64() * 1e6);
            if height % 500 == 0 && height > 100 {
                let w = Instant::now();
                flat.confirm(height - 100, &epoch_id(height)).unwrap();
                confirm_s.push(w.elapsed().as_secs_f64());
            }
        }
    }
    let tip = 2 * epochs;
    println!(
        "committed {} epochs in {:.1} s: commit {}; {} confirmations, {:.1} s in all, longest {:.2} s; \
         history tip {:?}; rss/hwm {:?} MB",
        tip,
        t.elapsed().as_secs_f64(),
        summary(commit_us),
        confirm_s.len(),
        confirm_s.iter().sum::<f64>(),
        confirm_s.iter().cloned().fold(0.0, f64::max),
        flat.historical_tip().unwrap().map(|(_, h)| h),
        rss_mb()
    );

    // The next snapshot: epoch 0's snapshot with the first period merged.
    let first = H256(epoch_id(epochs));
    let base_id = H256(base);
    let leaves = FlatLeaves::new(&flat, base);
    let t = Instant::now();
    let report = pool
        .install(|| store.merge(&base_id, first, &periods[0], &leaves))
        .unwrap();
    let reads = leaves.reads.load(Ordering::Relaxed);
    let read_ns = leaves.read_ns.load(Ordering::Relaxed);
    println!(
        "merge of {} changes with leaves from the history at epoch 0: {:.2} s \
         (walk+hash {:.2}, batch {:.2}, write {:.2}); rows read {}, leaves read {} \
         ({:.1} µs each, {:.2} s summed over {} threads)",
        periods[0].len(),
        t.elapsed().as_secs_f64(),
        report.compute.as_secs_f64(),
        report.undo.as_secs_f64(),
        report.write.as_secs_f64(),
        report.rows_read,
        reads,
        read_ns as f64 / 1e3 / reads.max(1) as f64,
        read_ns as f64 / 1e9,
        threads
    );

    // Prefix lookups at epoch 0: contracts at random ranks (mostly small),
    // and some of the larger ones for throughput.
    let mut rng = Rng(0xfeed);
    let mut small = vec![];
    let mut small_keys = 0usize;
    for _ in 0..2000 {
        let i = rng.below(p.contracts);
        let addr = address(i);
        let prefix = [&addr[..], b"data"].concat();
        let w = Instant::now();
        let found = flat.iter_prefix(&base, &prefix).unwrap();
        small.push(w.elapsed().as_secs_f64() * 1e6);
        small_keys += found.len();
    }
    println!(
        "prefix lookups at epoch 0, random contracts: {} ({} keys in all)",
        summary(small),
        small_keys
    );
    for i in [1000u64, 100, 10] {
        let addr = address(i);
        let prefix = [&addr[..], b"data"].concat();
        let w = Instant::now();
        let found = flat.iter_prefix(&base, &prefix).unwrap();
        let s = w.elapsed().as_secs_f64();
        println!(
            "prefix lookup at epoch 0, contract of rank {}: {} keys in {:.3} s ({:.2} M keys/s)",
            i,
            found.len(),
            s,
            found.len() as f64 / s / 1e6
        );
    }

    // Point reads of existing keys at three depths.
    let keys: Vec<Vec<u8>> = (0..100_000)
        .map(|_| {
            if rng.below(10) == 0 {
                address(rng.below(p.accounts)).to_vec()
            } else {
                let g = rng.below(*cum.last().unwrap());
                let i = cum.partition_point(|&c| c <= g) as u64;
                slot_key(&address(i), &slot(i, rng.below(p.slots(i))))
            }
        })
        .collect();
    for (label, commit) in [
        ("epoch 0 (history, two periods deep)", base),
        ("end of the first period (history)", epoch_id(epochs)),
        ("tip (pending, checked out)", epoch_id(tip)),
    ] {
        let mut us = Vec::with_capacity(keys.len());
        let mut found = 0;
        for k in &keys {
            let w = Instant::now();
            found += flat.get(&commit, k).unwrap().is_some() as usize;
            us.push(w.elapsed().as_secs_f64() * 1e6);
        }
        let t = Instant::now();
        pool.install(|| {
            keys.par_iter().for_each(|k| {
                flat.get(&commit, k).unwrap();
            })
        });
        println!(
            "point reads at {}: {} ({} found); {} threads: {:.0} k reads/s",
            label,
            summary(us),
            found,
            threads,
            keys.len() as f64 / t.elapsed().as_secs_f64() / 1e3
        );
    }

    // The merged root against a recomputation from the flat store at the
    // end of the first period.
    let t = Instant::now();
    let parts: Vec<RootParts> = pool.install(|| {
        (0..16u8)
            .into_par_iter()
            .map(|nib| {
                let mut b = Builder::new(|_: &[u8], _: Vec<u8>| Ok(()));
                for byte in (nib << 4)..=((nib << 4) | 15) {
                    for (k, v) in
                        flat.iter_prefix(&epoch_id(epochs), &[byte]).unwrap()
                    {
                        b.push(&k, v).unwrap();
                    }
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
    println!(
        "recomputed the root at the end of the first period in {:.1} s: {}",
        t.elapsed().as_secs_f64(),
        if root == report.root {
            "MATCH"
        } else {
            "MISMATCH"
        }
    );
    println!("rss/hwm {:?} MB", rss_mb());
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let dir = PathBuf::from(&args[1]);
    match args[2].as_str() {
        "gen" => generate(
            &dir,
            (args[3].parse::<f64>().unwrap() * 1e6) as u64,
            args[4].parse().unwrap(),
        ),
        "run" => run(
            &dir,
            args[3].parse().unwrap(),
            args[4].parse().unwrap(),
            args[5].parse().unwrap(),
        ),
        _ => panic!("unknown mode"),
    }
}
