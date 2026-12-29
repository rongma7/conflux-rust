//! Draw state keys at random from a checkpoint of cfx-minimal-execution, to
//! be read from a live node. Every kind of key in each space gets its own
//! uniform sample of `--per-kind`, from the full state and, separately, from
//! the keys written in the last period before the checkpoint ("hot"), so
//! that the few kinds are not drowned by the storage slots.
//!
//! One line per key: pool, space, kind, key in hex, address, slot in hex
//! ("-" where the kind has none).

use anyhow::Result;
use cfx_addr::{cfx_addr_encode, EncodingOptions, Network};
use cfx_replay::checkpoint::Checkpoint;
use cfx_state_trie::delta_key::storage_key_from_delta_mpt_key;
use cfx_types::Space;
use clap::Parser;
use primitives::{StorageKey, StorageKeyWithSpace};
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::{collections::BTreeMap, path::PathBuf};

#[derive(Parser)]
struct Args {
    #[arg(long)]
    checkpoint: PathBuf,
    #[arg(long, default_value_t = 500)]
    per_kind: usize,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// 1029 for mainnet; it decides the prefix of the addresses.
    #[arg(long, default_value_t = 1029)]
    network_id: u64,
}

type Kind = (&'static str, &'static str, &'static str);

#[derive(Default)]
struct Reservoir {
    seen: u64,
    keys: Vec<Vec<u8>>,
}

fn kind(pool: &'static str, key: &StorageKeyWithSpace) -> Option<Kind> {
    let space = match key.space {
        Space::Native => "core",
        Space::Ethereum => "evm",
    };
    let kind = match key.key {
        StorageKey::AccountKey(_) => "account",
        StorageKey::StorageRootKey(_) => "storage-root",
        StorageKey::StorageKey { .. } => "storage",
        StorageKey::CodeRootKey(_) => "code-root",
        StorageKey::CodeKey { .. } => "code",
        StorageKey::DepositListKey(_) => "deposit",
        StorageKey::VoteListKey(_) => "vote",
        StorageKey::EmptyKey | StorageKey::AddressPrefixKey(_) => return None,
    };
    Some((pool, space, kind))
}

fn main() -> Result<()> {
    let args = Args::parse();
    let mut rng = StdRng::seed_from_u64(args.seed);
    let mut pools: BTreeMap<Kind, Reservoir> = BTreeMap::new();
    let mut offer = |k: Kind, key: &[u8]| {
        let r = pools.entry(k).or_default();
        r.seen += 1;
        if r.keys.len() < args.per_kind {
            r.keys.push(key.to_vec());
        } else {
            let i = rng.random_range(0..r.seen);
            if (i as usize) < args.per_kind {
                r.keys[i as usize] = key.to_vec();
            }
        }
    };

    let checkpoint = Checkpoint::open(&args.checkpoint)?;
    for (padded, _) in &checkpoint.intermediate {
        let key = storage_key_from_delta_mpt_key(padded);
        if let Some(k) = kind("hot", &key) {
            offer(k, &key.to_key_bytes());
        }
    }
    for entry in checkpoint.snapshot()? {
        let (bytes, _) = entry?;
        let key = StorageKeyWithSpace::from_key_bytes_unchecked(&bytes);
        if let Some(k) = kind("all", &key) {
            offer(k, &bytes);
        }
    }

    let network = match args.network_id {
        1029 => Network::Main,
        1 => Network::Test,
        id => Network::Id(id),
    };
    for ((pool, space, kind), r) in &pools {
        eprintln!("{pool} {space} {kind}: {} of {}", r.keys.len(), r.seen);
        for bytes in &r.keys {
            let key = StorageKeyWithSpace::from_key_bytes_unchecked(bytes);
            let (address, slot) = match key.key {
                StorageKey::StorageKey {
                    address_bytes,
                    storage_key,
                } => (address_bytes, format!("0x{}", hex::encode(storage_key))),
                StorageKey::AccountKey(a)
                | StorageKey::StorageRootKey(a)
                | StorageKey::CodeRootKey(a)
                | StorageKey::DepositListKey(a)
                | StorageKey::VoteListKey(a) => (a, "-".into()),
                StorageKey::CodeKey { address_bytes, .. } => {
                    (address_bytes, "-".into())
                }
                _ => unreachable!("not sampled"),
            };
            let address = if *space == "core" {
                cfx_addr_encode(address, network, EncodingOptions::Simple)
                    .map_err(|e| anyhow::anyhow!("{e:?}"))?
            } else {
                format!("0x{}", hex::encode(address))
            };
            println!(
                "{pool} {space} {kind} {} {address} {slot}",
                hex::encode(bytes)
            );
        }
    }
    Ok(())
}
