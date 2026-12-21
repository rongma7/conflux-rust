// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! The old engine's layout bench, run on this engine: the same synthetic
//! blocks, so that its `roots.csv` must equal the old engine's byte for
//! byte, and the times, disk and memory compare.
//!
//! ```text
//! LB_DIR=/conflux-rust/.tmp/scale/run LB_ACCOUNTS=4000000 \
//!   LB_STEADY_EPOCHS=42000 LB_READS_PER_EPOCH=460 LB_WRITES_PER_EPOCH=336 \
//!   LB_ASYNC_CONFIRM=1 scale_bench
//! ```
//!
//! The workload (keys, values, the random streams, the confirmation every
//! 50 epochs trailing the tip by `LB_CONFIRM_LAG`, the stable checkpoint an
//! era behind the tip) is copied from `layout_bench.rs` of the flat-kv line
//! (`d6a9cd633`); the knobs are the same env vars. The engine is configured
//! as a node configures it with the mainnet defaults. Outputs in `LB_DIR`:
//!
//! - `epochs.csv`: per epoch, the seconds to open the parent's state, to read,
//!   to commit, and to hand over the confirmation;
//! - `roots.csv`: the three roots every 50 epochs;
//! - `snapshots.csv`: every snapshot made, from when it shows up as being made
//!   to when it is done;
//! - `disk.csv`: every 5 s, the bytes under each directory of the engine, the
//!   RSS, the I/O and jemalloc's statistics;
//! - `final_sizes.txt`, `log.txt` (log records of level info and above).
//!
//! With `MALLOC_CONF=prof:true,lg_prof_sample:19` and `LB_PROF_SECS=<n>` it
//! dumps a heap profile every n seconds into `LB_DIR` (read them with
//! jeprof). `LB_SNAPSHOT_CACHE_MB` sets the block cache of the snapshot
//! node table (default the engine's, 256); `LB_FLAT_MEMORY` and
//! `LB_FLAT_CONFIRM_CHANGES` the flat store's memory budget and confirmation
//! batches (see below). With `LB_ENGINE_HEAP=1`, every 1000 epochs the
//! progress line also gives what the engine reports of its own memory
//! (`heap_size`: the delta tries and records).

use cfx_state_engine::{
    EngineConfig, FlatMemory, RocksDbMemory, StateEngine, SyncSnapshots,
};
use cfx_storage::{
    Changeset, CommitMeta, OpenOptions, StateConfirmedView, StorageEngine,
    StorageVersion,
};
use cfx_types::{address_util::AddressUtil, Address, AddressSpaceUtil, H256};
use keccak_hash::keccak;
use primitives::{Account, EpochId, StorageKey, StorageKeyWithSpace};
use std::{
    collections::HashMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Condvar, Mutex,
    },
    thread,
    time::{Duration, Instant},
};

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .map(|v| v.parse().expect(name))
        .unwrap_or(default)
}

fn env_f64(name: &str, default: f64) -> f64 {
    std::env::var(name)
        .ok()
        .map(|v| v.parse().expect(name))
        .unwrap_or(default)
}

#[derive(Debug)]
struct Params {
    dir: PathBuf,
    snapshot_epochs: u64,
    era_epochs: u64,
    accounts: u64,
    slots_per_account: u64,
    load_per_epoch: u64,
    steady_epochs: u64,
    writes_per_epoch: u64,
    new_key_frac: f64,
    hot_frac: f64,
    hot_keys: u64,
    confirm_lag: u64,
    /// Random loaded keys read per steady epoch, before its writes.
    reads_per_epoch: u64,
}

impl Params {
    fn from_env() -> Self {
        Params {
            dir: PathBuf::from(
                std::env::var("LB_DIR")
                    .unwrap_or("/conflux-rust/.tmp/scale/run".into()),
            ),
            snapshot_epochs: env_u64("LB_SNAP", 2000),
            era_epochs: env_u64("LB_ERA", 20000),
            accounts: env_u64("LB_ACCOUNTS", 4_000_000),
            slots_per_account: env_u64("LB_SLOTS", 4),
            load_per_epoch: env_u64("LB_LOAD_PER_EPOCH", 2_500),
            steady_epochs: env_u64("LB_STEADY_EPOCHS", 42_000),
            writes_per_epoch: env_u64("LB_WRITES_PER_EPOCH", 200),
            new_key_frac: env_f64("LB_NEW_FRAC", 0.2),
            hot_frac: env_f64("LB_HOT_FRAC", 0.5),
            hot_keys: env_u64("LB_HOT_KEYS", 10_000),
            confirm_lag: env_u64("LB_CONFIRM_LAG", 100),
            reads_per_epoch: env_u64("LB_READS_PER_EPOCH", 200),
        }
    }

    fn total_keys(&self) -> u64 { self.accounts * (1 + self.slots_per_account) }
}

struct Rng64(u64);

impl Rng64 {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545F4914F6CDD1D)
    }

    fn below(&mut self, n: u64) -> u64 { self.next() % n }

    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

fn address_of(account: u64) -> Address {
    let h = keccak(&account.to_be_bytes());
    let mut address = Address::from_slice(&h.as_bytes()[0..20]);
    address.set_user_account_type_bits();
    address
}

fn slot_of(account: u64, slot: u64) -> H256 {
    let mut b = [0u8; 16];
    b[..8].copy_from_slice(&account.to_be_bytes());
    b[8..].copy_from_slice(&slot.to_be_bytes());
    keccak(&b)
}

/// Key index layout: index < accounts → account key; otherwise storage slot
/// (index - accounts) → (account = i % accounts, slot = i / accounts).
fn key_of(p: &Params, index: u64) -> Vec<u8> {
    if index < p.accounts {
        let address = address_of(index);
        StorageKey::new_account_key(&address)
            .with_native_space()
            .to_key_bytes()
    } else {
        let i = index - p.accounts;
        let account = i % p.accounts;
        let address = address_of(account);
        let slot_key = slot_of(account, i / p.accounts);
        StorageKey::new_storage_key(&address, slot_key.as_bytes())
            .with_native_space()
            .to_key_bytes()
    }
}

fn value_of(p: &Params, index: u64, version: u64) -> Box<[u8]> {
    if index < p.accounts {
        let address = address_of(index);
        let account = Account::new_empty_with_balance(
            &address.with_native_space(),
            &(1_000_000_000u64 + version).into(),
            &version.into(),
        );
        rlp::encode(&account).to_vec().into()
    } else {
        let account = (index - p.accounts) % p.accounts;
        // A storage value is the rlp of (value, owner); a 32-byte value and a
        // 20-byte owner is the common size.
        let mut v = Vec::with_capacity(56);
        v.extend_from_slice(&[0xf8, 0x36, 0xa0]);
        v.extend_from_slice(keccak(&version.to_be_bytes()).as_bytes());
        v.push(0x94);
        v.extend_from_slice(address_of(account).as_bytes());
        v.into()
    }
}

fn epoch_id(height: u64) -> EpochId { H256::from_low_u64_be(height + 1) }

#[derive(Clone, Copy)]
struct View {
    tip: u64,
    lag: u64,
    era: u64,
}

impl StateConfirmedView for View {
    fn confirmed_height(&self) -> u64 { self.tip.saturating_sub(self.lag) }

    fn stable_checkpoint_height(&self) -> u64 {
        // The stable checkpoint trails the tip by roughly one era.
        (self.tip / self.era).saturating_sub(1) * self.era
    }

    fn era_epoch_count(&self) -> u64 { self.era }

    fn pivot_hash_at_height(
        &self, height: u64,
    ) -> std::result::Result<EpochId, String> {
        Ok(epoch_id(height))
    }
}

fn dir_size(path: &Path) -> u64 {
    let mut total = 0;
    if let Ok(rd) = fs::read_dir(path) {
        for e in rd.flatten() {
            if let Ok(md) = e.metadata() {
                if md.is_dir() {
                    total += dir_size(&e.path());
                } else {
                    total += md.len();
                }
            }
        }
    }
    total
}

fn proc_io(field: &str) -> u64 {
    let s = fs::read_to_string("/proc/self/io").unwrap_or_default();
    s.lines()
        .find_map(|l| l.strip_prefix(field))
        .and_then(|r| r.trim().parse().ok())
        .unwrap_or(0)
}

fn proc_status_bytes(field: &str) -> u64 {
    let s = fs::read_to_string("/proc/self/status").unwrap_or_default();
    s.lines()
        .find_map(|l| l.strip_prefix(field))
        .and_then(|r| r.trim().trim_end_matches("kB").trim().parse().ok())
        .map_or(0, |kb: u64| kb * 1024)
}

fn rss_bytes() -> u64 { proc_status_bytes("VmRSS:") }

mod je {
    use std::{
        ffi::{c_char, c_int, c_void, CString},
        ptr,
    };

    // jemalloc is built without a prefix (the workspace enables
    // `unprefixed_malloc_on_supported_platforms`).
    extern "C" {
        fn mallctl(
            name: *const c_char, oldp: *mut c_void, oldlenp: *mut usize,
            newp: *mut c_void, newlen: usize,
        ) -> c_int;
    }

    fn read_usize(name: &str) -> u64 {
        let name = CString::new(name).unwrap();
        let mut v: usize = 0;
        let mut len = std::mem::size_of::<usize>();
        let rc = unsafe {
            mallctl(
                name.as_ptr(),
                &mut v as *mut usize as *mut c_void,
                &mut len,
                ptr::null_mut(),
                0,
            )
        };
        if rc == 0 {
            v as u64
        } else {
            0
        }
    }

    /// allocated, active, resident, mapped, metadata, retained.
    pub fn stats() -> [u64; 6] {
        // The statistics are refreshed by writing the epoch.
        let name = CString::new("epoch").unwrap();
        let mut e: u64 = 1;
        unsafe {
            mallctl(
                name.as_ptr(),
                ptr::null_mut(),
                ptr::null_mut(),
                &mut e as *mut u64 as *mut c_void,
                std::mem::size_of::<u64>(),
            );
        }
        [
            "stats.allocated",
            "stats.active",
            "stats.resident",
            "stats.mapped",
            "stats.metadata",
            "stats.retained",
        ]
        .map(read_usize)
    }

    /// Dumps a heap profile to `path`; does nothing unless profiling is on
    /// (`MALLOC_CONF=prof:true`).
    pub fn dump_profile(path: &std::path::Path) -> bool {
        let name = CString::new("prof.dump").unwrap();
        let file = CString::new(path.to_str().unwrap()).unwrap();
        let mut p: *const c_char = file.as_ptr();
        let rc = unsafe {
            mallctl(
                name.as_ptr(),
                ptr::null_mut(),
                ptr::null_mut(),
                &mut p as *mut *const c_char as *mut c_void,
                std::mem::size_of::<*const c_char>(),
            )
        };
        rc == 0
    }
}

/// Writes the log records of level info and above to a file, each with the
/// seconds since the bench started.
struct FileLogger {
    out: parking_lot::Mutex<fs::File>,
    start: Instant,
}

impl log::Log for FileLogger {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::Level::Info
    }

    fn log(&self, record: &log::Record) {
        if self.enabled(record.metadata()) {
            let _ = writeln!(
                self.out.lock(),
                "{:.1} {} {}: {}",
                self.start.elapsed().as_secs_f64(),
                record.level(),
                record.target(),
                record.args()
            );
        }
    }

    fn flush(&self) { let _ = self.out.lock().flush(); }
}

fn log_to(path: &Path, start: Instant) {
    let logger = FileLogger {
        out: parking_lot::Mutex::new(fs::File::create(path).unwrap()),
        start,
    };
    if log::set_boxed_logger(Box::new(logger)).is_ok() {
        log::set_max_level(log::LevelFilter::Info);
    }
}

/// The engine's directories sampled.
const DIRS: [&str; 3] = ["flat", "snapshot", "meta"];

fn main() {
    let p = Params::from_env();
    println!("scale bench params: {:?}", p);
    fs::create_dir_all(&p.dir).unwrap();
    let data_dir = p.dir.join("data");
    if data_dir.exists() {
        fs::remove_dir_all(&data_dir).unwrap();
    }
    fs::create_dir_all(&data_dir).unwrap();

    // As the node configures it (crates/client/src/common/mod.rs) with the
    // defaults of crates/config/src/configuration.rs: one more period kept,
    // the snapshots for sync at the checkpoint, before it, and at the era
    // genesis.
    let mut config =
        EngineConfig::new(data_dir.clone(), p.snapshot_epochs as u32);
    config.additional_maintained_snapshot_count = 1;
    // LB_FLAT_MEMORY=<history cache>,<history write buffers>,<pending
    // cache>,<pending write buffers> in MiB: the flat store's budget;
    // LB_FLAT_CONFIRM_CHANGES: the changes per batch of its confirmations.
    // "none" for either: cfx-storage2's default.
    if std::env::var("LB_FLAT_MEMORY").as_deref() == Ok("none") {
        config.flat_memory = None;
    } else if let Ok(m) = std::env::var("LB_FLAT_MEMORY") {
        let v: Vec<usize> = m
            .split(',')
            .map(|x| x.parse().expect("LB_FLAT_MEMORY"))
            .collect();
        assert_eq!(v.len(), 4, "LB_FLAT_MEMORY takes four numbers");
        config.flat_memory = Some(FlatMemory {
            historical: RocksDbMemory {
                block_cache_mib: v[0],
                write_buffer_mib: v[1],
            },
            pending: RocksDbMemory {
                block_cache_mib: v[2],
                write_buffer_mib: v[3],
            },
        });
    }
    if std::env::var("LB_FLAT_CONFIRM_CHANGES").as_deref() == Ok("none") {
        config.flat_confirm_changes = None;
    } else if let Ok(c) = std::env::var("LB_FLAT_CONFIRM_CHANGES") {
        config.flat_confirm_changes =
            Some(c.parse().expect("LB_FLAT_CONFIRM_CHANGES"));
    }
    // LB_SNAPSHOT_CACHE_MB: the block cache of the snapshot node table.
    config.snapshot_cache_bytes = env_u64(
        "LB_SNAPSHOT_CACHE_MB",
        (config.snapshot_cache_bytes >> 20) as u64,
    ) as usize
        * (1 << 20);
    config.sync_snapshots = SyncSnapshots {
        stable_checkpoint: true,
        before_stable_checkpoint: true,
        era_genesis: true,
    };
    let engine = StateEngine::open(config).unwrap();
    let storage: Arc<dyn StorageEngine> = engine.clone();

    let mut epochs_out = fs::File::create(p.dir.join("epochs.csv")).unwrap();
    writeln!(epochs_out, "height,t,open_s,read_s,commit_s,maintain_s").unwrap();
    let mut roots_out = fs::File::create(p.dir.join("roots.csv")).unwrap();
    let start = Instant::now();
    log_to(&p.dir.join("log.txt"), start);

    // Samples the disk and the snapshots being made: a snapshot's time is
    // from when it shows up as being made to when it is gone.
    let stop = Arc::new(AtomicBool::new(false));
    let tip_shared = Arc::new(AtomicU64::new(0));
    let sampler = {
        let stop = stop.clone();
        let tip = tip_shared.clone();
        let data_dir = data_dir.clone();
        let engine = engine.clone();
        let prof_every = env_f64("LB_PROF_SECS", 0.0);
        let prof_dir = p.dir.clone();
        let mut disk_out = fs::File::create(p.dir.join("disk.csv")).unwrap();
        let mut snap_out =
            fs::File::create(p.dir.join("snapshots.csv")).unwrap();
        thread::spawn(move || {
            writeln!(
                disk_out,
                "t,tip,{},rss,io_read,io_write,rss_anon,rss_file,\
                 je_allocated,je_active,je_resident,je_mapped,je_metadata,\
                 je_retained",
                DIRS.join(",")
            )
            .unwrap();
            writeln!(snap_out, "epoch,tip_at_start,start_t,end_t,secs")
                .unwrap();
            let mut running: HashMap<EpochId, (u64, f64)> = HashMap::new();
            let mut last_disk = -10.0;
            let mut last_prof = 0.0;
            while !stop.load(Ordering::Relaxed) {
                let t = start.elapsed().as_secs_f64();
                let now = engine.snapshots_in_progress();
                for e in &now {
                    running
                        .entry(*e)
                        .or_insert((tip.load(Ordering::Relaxed), t));
                }
                running.retain(|e, (tip0, t0)| {
                    if now.contains(e) {
                        return true;
                    }
                    writeln!(
                        snap_out,
                        "{:?},{},{:.1},{:.1},{:.1}",
                        e,
                        tip0,
                        t0,
                        t,
                        t - *t0
                    )
                    .unwrap();
                    snap_out.flush().unwrap();
                    false
                });
                if t - last_disk >= 5.0 {
                    last_disk = t;
                    let sizes: Vec<String> = DIRS
                        .iter()
                        .map(|d| dir_size(&data_dir.join(d)).to_string())
                        .collect();
                    let je: Vec<String> =
                        je::stats().iter().map(|v| v.to_string()).collect();
                    writeln!(
                        disk_out,
                        "{:.1},{},{},{},{},{},{},{},{}",
                        t,
                        tip.load(Ordering::Relaxed),
                        sizes.join(","),
                        rss_bytes(),
                        proc_io("read_bytes:"),
                        proc_io("write_bytes:"),
                        proc_status_bytes("RssAnon:"),
                        proc_status_bytes("RssFile:"),
                        je.join(",")
                    )
                    .unwrap();
                    disk_out.flush().unwrap();
                }
                if prof_every > 0.0 && t - last_prof >= prof_every {
                    last_prof = t;
                    je::dump_profile(&prof_dir.join(format!(
                        "heap.{:06}.{}.heap",
                        t as u64,
                        tip.load(Ordering::Relaxed)
                    )));
                }
                thread::sleep(Duration::from_millis(100));
            }
        })
    };

    let total_keys = p.total_keys();
    let load_epochs = (total_keys + p.load_per_epoch - 1) / p.load_per_epoch;
    let total_epochs = load_epochs + p.steady_epochs;
    println!(
        "total keys {} → {} load epochs, then {} steady epochs",
        total_keys, load_epochs, p.steady_epochs
    );

    // Genesis: empty.
    storage
        .clone()
        .commit(
            StorageVersion::Empty,
            Changeset::new(),
            CommitMeta {
                epoch_id: epoch_id(0),
                height: 0,
            },
        )
        .unwrap();

    // With LB_ASYNC_CONFIRM=1 a thread of its own reports the confirmations
    // to the engine, as the consensus thread of a node does, concurrently
    // with the commits; the latest confirmation pending replaces the
    // earlier ones.
    let async_confirm = env_u64("LB_ASYNC_CONFIRM", 0) != 0;
    let confirm_slot =
        Arc::new((Mutex::new((None::<View>, false)), Condvar::new()));
    let confirm_busy_ns = Arc::new(AtomicU64::new(0));
    let confirm_rounds = Arc::new(AtomicU64::new(0));
    let confirmer = async_confirm.then(|| {
        let (storage, slot, busy, rounds) = (
            storage.clone(),
            confirm_slot.clone(),
            confirm_busy_ns.clone(),
            confirm_rounds.clone(),
        );
        thread::spawn(move || loop {
            let view = {
                let (lock, cvar) = &*slot;
                let mut guard = lock.lock().unwrap();
                loop {
                    if let Some(view) = guard.0.take() {
                        break view;
                    }
                    if guard.1 {
                        return;
                    }
                    guard = cvar.wait(guard).unwrap();
                }
            };
            let t = Instant::now();
            storage.notify_state_confirmed(&view);
            busy.fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);
            rounds.fetch_add(1, Ordering::Relaxed);
        })
    });

    let mut rng = Rng64(0x9E3779B97F4A7C15);
    // A separate stream, so that the reads do not change the writes.
    let mut read_rng = Rng64(0xD1B54A32D192ED03);
    let mut next_new_key = total_keys;
    let mut loaded = 0u64;
    let mut window_start = Instant::now();
    let mut window_max = 0f64;

    for height in 1..=total_epochs {
        let parent = StorageVersion::Epoch(epoch_id(height - 1));
        let steady = height > load_epochs;

        let t_open = Instant::now();
        let mut read_s = 0.0;
        if steady && p.reads_per_epoch > 0 {
            let view = storage
                .clone()
                .open_state(parent, OpenOptions::new())
                .unwrap()
                .unwrap();
            let t_read = Instant::now();
            for _ in 0..p.reads_per_epoch {
                // Only loaded keys, so every read finds a value.
                let key = key_of(&p, read_rng.below(total_keys));
                let key =
                    StorageKeyWithSpace::from_key_bytes_checked(&key).unwrap();
                assert!(view.get(key).unwrap().is_some());
            }
            read_s = t_read.elapsed().as_secs_f64();
        }
        let open_s = t_open.elapsed().as_secs_f64() - read_s;

        let mut changeset = Changeset::new();
        if !steady {
            let end = (loaded + p.load_per_epoch).min(total_keys);
            for i in loaded..end {
                changeset.insert(key_of(&p, i), Some(value_of(&p, i, height)));
            }
            loaded = end;
        } else {
            for _ in 0..p.writes_per_epoch {
                let index = if rng.unit() < p.new_key_frac {
                    next_new_key += 1;
                    next_new_key - 1
                } else if rng.unit() < p.hot_frac {
                    rng.below(p.hot_keys.min(total_keys))
                } else {
                    rng.below(next_new_key)
                };
                changeset.insert(
                    key_of(&p, index),
                    Some(value_of(&p, index, height)),
                );
            }
        }

        let t_commit = Instant::now();
        let root = storage
            .clone()
            .commit(
                parent,
                changeset,
                CommitMeta {
                    epoch_id: epoch_id(height),
                    height,
                },
            )
            .unwrap();
        let commit_s = t_commit.elapsed().as_secs_f64();
        if height % 50 == 0 {
            writeln!(
                roots_out,
                "{},{:?},{:?},{:?}",
                height,
                root.snapshot_root,
                root.intermediate_delta_root,
                root.delta_root
            )
            .unwrap();
        }
        tip_shared.store(height, Ordering::Relaxed);

        let t_maintain = Instant::now();
        if height % 50 == 0 {
            let view = View {
                tip: height,
                lag: p.confirm_lag,
                era: p.era_epochs,
            };
            if async_confirm {
                let (lock, cvar) = &*confirm_slot;
                lock.lock().unwrap().0 = Some(view);
                cvar.notify_one();
            } else {
                storage.notify_state_confirmed(&view);
            }
        }
        let maintain_s = t_maintain.elapsed().as_secs_f64();

        let epoch_s = open_s + read_s + commit_s + maintain_s;
        window_max = window_max.max(epoch_s);
        writeln!(
            epochs_out,
            "{},{:.3},{:.4},{:.5},{:.4},{:.4}",
            height,
            start.elapsed().as_secs_f64(),
            open_s,
            read_s,
            commit_s,
            maintain_s
        )
        .unwrap();
        if height % 1000 == 0 || height == load_epochs {
            // Walking the tries is slow while they hold the whole state.
            let engine_heap = if env_u64("LB_ENGINE_HEAP", 0) != 0 {
                cfx_storage::NodeStorage::heap_size(
                    &*engine,
                    &mut malloc_size_of::new_malloc_size_ops(),
                )
            } else {
                0
            };
            let je = je::stats();
            println!(
                "height {} elapsed {:.0}s window {:.1}s max-epoch {:.3}s \
                 rss {}MB je-allocated {}MB engine-heap {}MB",
                height,
                start.elapsed().as_secs_f64(),
                window_start.elapsed().as_secs_f64(),
                window_max,
                rss_bytes() >> 20,
                je[0] >> 20,
                engine_heap >> 20,
            );
            window_start = Instant::now();
            window_max = 0.0;
            epochs_out.flush().unwrap();
            roots_out.flush().unwrap();
        }
    }

    if let Some(confirmer) = confirmer {
        {
            let (lock, cvar) = &*confirm_slot;
            lock.lock().unwrap().1 = true;
            cvar.notify_one();
        }
        confirmer.join().unwrap();
        println!(
            "confirmation thread: {} rounds, busy {:.1}s, done at {:.0}s",
            confirm_rounds.load(Ordering::Relaxed),
            confirm_busy_ns.load(Ordering::Relaxed) as f64 / 1e9,
            start.elapsed().as_secs_f64()
        );
    }

    // Let the background work finish, so that it is recorded.
    engine.wait_for_snapshots();
    engine.wait_for_flat_confirmation();
    thread::sleep(Duration::from_secs(6));
    stop.store(true, Ordering::Relaxed);
    sampler.join().unwrap();
    roots_out.flush().unwrap();

    let mut out = fs::File::create(p.dir.join("final_sizes.txt")).unwrap();
    for d in DIRS {
        writeln!(out, "{} {}", dir_size(&data_dir.join(d)), d).unwrap();
    }
    writeln!(out, "{} total", dir_size(&data_dir)).unwrap();
    println!("done in {:.0}s", start.elapsed().as_secs_f64());
}
