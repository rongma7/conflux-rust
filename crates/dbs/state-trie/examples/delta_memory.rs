// Copyright 2019 Conflux Foundation. All rights reserved.
// Conflux is free software and distributed under GNU General Public License.
// See http://www.gnu.org/licenses/

//! Memory and time of the in-memory delta / intermediate tries under the
//! steady part of the mainnet-calibrated layout bench workload: 336 writes
//! per epoch (20% new keys, half of the rest on 10k hot keys, the rest
//! uniform), 4M accounts × (1 + 4 slots), period 2000.
//!
//! Every epoch derives its version from its parent's (copy-on-write) and
//! computes its root. The versions of the last `WINDOW` epochs stay alive, as
//! the openable range would keep them; one epoch in `FORK_EVERY` also gets a
//! sibling fork with its own writes.
//!
//! Usage: delta_memory <window> <periods> [fork_every]

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use cfx_state_trie::{
    delta_key::{
        delta_mpt_padding, to_delta_mpt_key_bytes, DeltaMptKeyPadding,
    },
    TrieVersion,
};
use cfx_types::{Address, AddressUtil, H256};
use keccak_hash::keccak;
use primitives::{StorageKey, MERKLE_NULL_NODE};
use std::{collections::VecDeque, time::Instant};

const PERIOD: u64 = 2000;
const ACCOUNTS: u64 = 4_000_000;
const SLOTS: u64 = 4;
const WRITES: u64 = 336;

struct Rng64(u64);
impl Rng64 {
    fn next(&mut self) -> u64 {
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
    let mut a = Address::from_slice(&h.as_bytes()[0..20]);
    a.set_user_account_type_bits();
    a
}

fn delta_key(index: u64, padding: &DeltaMptKeyPadding) -> Vec<u8> {
    if index < ACCOUNTS {
        let a = address_of(index);
        to_delta_mpt_key_bytes(
            &StorageKey::new_account_key(&a).with_native_space(),
            padding,
        )
    } else {
        let i = index - ACCOUNTS;
        let account = i % ACCOUNTS;
        let a = address_of(account);
        let mut b = [0u8; 16];
        b[..8].copy_from_slice(&account.to_be_bytes());
        b[8..].copy_from_slice(&(i / ACCOUNTS).to_be_bytes());
        let slot = keccak(&b);
        to_delta_mpt_key_bytes(
            &StorageKey::new_storage_key(&a, slot.as_bytes())
                .with_native_space(),
            padding,
        )
    }
}

fn value(index: u64, version: u64) -> Box<[u8]> {
    // Account rlp is about 70 bytes, a storage value 56.
    let len = if index < ACCOUNTS { 70 } else { 56 };
    let h = keccak(&(index ^ version.rotate_left(32)).to_be_bytes());
    (0..len).map(|i| h.as_bytes()[i % 32]).collect()
}

fn rss_kb(field: &str) -> u64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap();
    s.lines()
        .find(|l| l.starts_with(field))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

fn epoch_writes(
    rng: &mut Rng64, next_new: &mut u64, padding: &DeltaMptKeyPadding,
    height: u64,
) -> Vec<(Vec<u8>, Box<[u8]>)> {
    let total = ACCOUNTS * (1 + SLOTS);
    (0..WRITES)
        .map(|_| {
            let index = if rng.unit() < 0.2 {
                *next_new = (*next_new + 1).min(total);
                *next_new - 1
            } else if rng.unit() < 0.5 {
                rng.below(10_000)
            } else {
                rng.below(*next_new)
            };
            (delta_key(index, padding), value(index, height))
        })
        .collect()
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let window: usize = args.get(1).map_or(2500, |s| s.parse().unwrap());
    let periods: u64 = args.get(2).map_or(3, |s| s.parse().unwrap());
    let fork_every: u64 = args.get(3).map_or(50, |s| s.parse().unwrap());

    let mut rng = Rng64(0x9e3779b97f4a7c15);
    // The steady phase of the bench starts with every key loaded.
    let mut next_new = ACCOUNTS * (1 + SLOTS) * 4 / 5;
    let mut padding = delta_mpt_padding(&MERKLE_NULL_NODE, &MERKLE_NULL_NODE);
    let mut tip = TrieVersion::new();
    let mut intermediate = TrieVersion::new();
    let mut kept: VecDeque<TrieVersion> = VecDeque::new();
    let mut forks: VecDeque<TrieVersion> = VecDeque::new();
    let (mut t_apply, mut t_root, mut max_epoch) = (0f64, 0f64, 0f64);

    println!(
        "window={} periods={} fork_every={}",
        window, periods, fork_every
    );
    println!(
        "height,rss_mb,hwm_mb,apply_s,root_s,max_epoch_ms,tip_entries_approx"
    );
    let t0 = Instant::now();
    for height in 1..=periods * PERIOD {
        if (height - 1) % PERIOD == 0 && height > 1 {
            intermediate = tip.clone();
            let ir = intermediate.merkle_root();
            padding = delta_mpt_padding(&H256::from_low_u64_be(height), &ir);
            tip = TrieVersion::new();
        }
        let writes = epoch_writes(&mut rng, &mut next_new, &padding, height);
        let t = Instant::now();
        let mut child = tip.clone();
        for (k, v) in &writes {
            child.insert(k, v.clone());
        }
        let a = t.elapsed().as_secs_f64();
        let _ = child.merkle_root();
        let e = t.elapsed().as_secs_f64();
        t_apply += a;
        t_root += e - a;
        max_epoch = max_epoch.max(e);

        if fork_every > 0 && height % fork_every == 0 {
            let mut sib = tip.clone();
            for (k, v) in
                epoch_writes(&mut rng, &mut next_new, &padding, height)
            {
                sib.insert(&k, v);
            }
            let _ = sib.merkle_root();
            forks.push_back(sib);
            if forks.len() > window / fork_every.max(1) as usize {
                forks.pop_front();
            }
        }

        kept.push_back(tip);
        if kept.len() > window {
            kept.pop_front();
        }
        tip = child;

        if height % 500 == 0 {
            println!(
                "{},{},{},{:.2},{:.2},{:.2},{}",
                height,
                rss_kb("VmRSS:") / 1024,
                rss_kb("VmHWM:") / 1024,
                t_apply,
                t_root,
                max_epoch * 1e3,
                tip.iter_prefix(&[]).len()
            );
            max_epoch = 0.0;
        }
    }
    println!("loop_s={:.1}", t0.elapsed().as_secs_f64());

    // Restart: rebuild the current period from its writes in one go.
    let mut all = vec![];
    for height in 0..PERIOD {
        all.extend(epoch_writes(&mut rng, &mut next_new, &padding, height));
    }
    let t = Instant::now();
    let mut rebuilt = TrieVersion::new();
    for (k, v) in &all {
        rebuilt.insert(k, v.clone());
    }
    let _ = rebuilt.merkle_root();
    println!(
        "rebuild_one_period: writes={} entries={} secs={:.2}",
        all.len(),
        rebuilt.iter_prefix(&[]).len(),
        t.elapsed().as_secs_f64()
    );
    drop((kept, forks, intermediate));
}
