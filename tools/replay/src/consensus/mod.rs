//! Replay executor: drive Conflux EVM execution over decoded packets and verify
//! each epoch's commitment against the chain.
//!
//! The implementation is split by responsibility across this module's children:
//! - [`setup`]      — construction and genesis
//! - [`drive`]      — per-epoch / per-block EVM execution and state maintenance
//! - [`settlement`] — block + transaction-fee reward settlement
//! - [`commitment`] — commitment comparison, height math, memory windows
//!
//! All four operate on the same [`Replayer`]; inherent methods resolve
//! across the split `impl` blocks, so only free items cross module lines.

use anyhow::{ensure, Result};
use cfxpack::{
    decode::decode_packet_ext,
    packet::{Block, Packet, FLAG_BLAMED, FLAG_PIVOT, FLAG_SKIPPED_EXECUTION},
};
use cfx_config::Configuration;
use cfx_executor::machine::Machine;
use cfx_state_engine::StateEngine;
use cfx_types::H256;
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};
use tempfile::TempDir;

mod commitment;
mod drive;
mod settlement;
mod setup;

pub(crate) use commitment::{EpochCommitment, ExecutedEpoch};

#[derive(Debug, Clone)]
pub struct Config {
    pub config_path: PathBuf,
    /// Where the state engine keeps its files. `None` puts them in a
    /// temporary directory removed on exit.
    pub state_dir: Option<PathBuf>,
    /// How far the confirmed height handed to the state engine trails the
    /// last executed epoch.
    pub confirm_lag: u64,
}

#[derive(Debug, Clone)]
pub struct RunReport {
    pub epoch_count: usize,
    pub block_count: usize,
    pub transaction_count: usize,
    pub receipts_root_prefix_matches: usize,
    pub logs_bloom_prefix_matches: usize,
    pub state_root_prefix_matches: usize,
    pub blamed_skipped: usize,
    pub fold_verified: usize,
    pub epochs: Vec<EpochReport>,
}

#[derive(Debug, Clone)]
pub struct EpochReport {
    pub pivot_height: u64,
    pub deferred_height: u64,
    pub pivot_hash: H256,
    pub pivot_timestamp: u64,
    pub block_count: usize,
    pub transaction_count: usize,
    pub computed_state_root: H256,
    pub expected_state_root_prefix: [u8; 4],
    pub state_root_prefix_match: bool,
    pub computed_receipts_root: H256,
    pub expected_receipts_root_prefix: [u8; 4],
    pub receipts_root_prefix_match: bool,
    pub computed_logs_bloom_hash: H256,
    pub expected_logs_bloom_hash_prefix: [u8; 4],
    pub logs_bloom_prefix_match: bool,
    /// The pivot was FLAG_BLAMED — comparison skipped entirely.
    pub blamed_skipped: bool,
    /// The pivot had blame>0 and was fold-verified against the aggregate root.
    pub fold_verified: bool,
}

pub struct Replayer {
    conf: Configuration,
    engine: Arc<StateEngine>,
    machine: Arc<Machine>,
    era_epoch_count: u64,
    snapshot_epoch_count: u32,
    confirm_lag: u64,
    /// Pivot hashes of the recent epochs, for the state engine's
    /// confirmation callback. Pruned to a few eras below the tip.
    pivot_hashes: BTreeMap<u64, H256>,
    previous_epoch_hash: H256,
    previous_epoch_pos_view: Option<u64>,
    previous_epoch_finalized_epoch: Option<u64>,
    commitments_by_height: BTreeMap<u64, EpochCommitment>,
    executed_epochs_by_height: BTreeMap<u64, ExecutedEpoch>,
    /// Most recent pivot height that was verified-OK (not blamed, not
    /// mismatched). Used by `prune_old_state` to keep commitments needed for
    /// fold verification.
    pub(crate) last_verified_ok_height: Option<u64>,
    /// Last, so that it is dropped after the engine has closed its files.
    _temp_dir: Option<TempDir>,
}

impl Replayer {
    pub fn execute_packet(&mut self, packet: &[u8]) -> Result<RunReport> {
        let pos_h = self.conf.raw_conf.pos_reference_enable_height;
        let input = decode_packet_ext(packet, pos_h)?;
        self.execute_input(&input)
    }

    pub fn execute_input(&mut self, input: &Packet) -> Result<RunReport> {
        ensure!(!input.blocks.is_empty(), "packet has no blocks");
        // Strip the epoch skipped-set blocks once, here at the input boundary.
        // Consensus never executes, numbers, rewards, or receipts them — they
        // are carried in the packet only for transaction recycling — so the rest
        // of the executor only ever sees the executed set and never has to
        // re-check the skipped flag.
        let blocks: Vec<&Block> = input
            .blocks
            .iter()
            .filter(|block| block.flags & FLAG_SKIPPED_EXECUTION == 0)
            .collect();
        ensure!(!blocks.is_empty(), "packet has no executed blocks");
        let mut epochs = Vec::new();
        let mut start = 0usize;
        let mut next_block_number = input.first_block_number;
        while start < blocks.len() {
            let Some(relative_pivot) = blocks[start..]
                .iter()
                .position(|block| block.flags & FLAG_PIVOT != 0)
            else {
                anyhow::bail!("epoch group has no pivot block");
            };
            let end = start + relative_pivot;
            let epoch_blocks = &blocks[start..=end];
            epochs.push(self.execute_epoch(epoch_blocks, next_block_number)?);
            next_block_number += epoch_blocks.len() as u64;
            start = end + 1;
        }

        let block_count = blocks.len();
        let transaction_count = blocks
            .iter()
            .map(|block| block.transactions.len())
            .sum();
        Ok(RunReport {
            epoch_count: epochs.len(),
            block_count,
            transaction_count,
            receipts_root_prefix_matches: epochs
                .iter()
                .filter(|epoch| epoch.receipts_root_prefix_match)
                .count(),
            logs_bloom_prefix_matches: epochs
                .iter()
                .filter(|epoch| epoch.logs_bloom_prefix_match)
                .count(),
            state_root_prefix_matches: epochs
                .iter()
                .filter(|epoch| epoch.state_root_prefix_match)
                .count(),
            blamed_skipped: epochs.iter().filter(|e| e.blamed_skipped).count(),
            fold_verified: epochs.iter().filter(|e| e.fold_verified).count(),
            epochs,
        })
    }

}

impl Drop for Replayer {
    /// The engine's snapshot merges and flat store confirmations run on
    /// threads of their own, each holding the engine. Let them finish and let
    /// go of it, so that the engine closes its files before the temporary
    /// directory under them is removed.
    fn drop(&mut self) {
        self.engine.wait_for_snapshots();
        self.engine.wait_for_flat_confirmation();
        while Arc::strong_count(&self.engine) > 1 {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }
}
