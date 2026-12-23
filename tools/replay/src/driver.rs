//! Drive the [`Replayer`](crate::consensus::Replayer) over an input source — a
//! single packet file, or a directory of `.cfxpack` containers replayed in
//! epoch order — and produce the final verdict.
//!
//! This is the node/sync slot of the original node: it only decides *what to
//! feed and when to persist/stop*. It is decoupled from the CLI and takes a
//! plain [`DriverConfig`], so it can be driven from a test or another tool.

use crate::{
    consensus::{Config, Replayer},
    report::{
        accumulate, finish_verdict, print_single_report, report_mismatches,
        ProgressLogger, StreakTracker, Totals,
    },
};
use anyhow::{Context, Result};
use cfxpack::container;
use std::path::{Path, PathBuf};

/// Everything the driver needs, mapped from whatever front-end (CLI, test) is
/// driving it. Holds no clap types.
pub struct DriverConfig {
    pub input: PathBuf,
    pub config_path: PathBuf,
    pub state_dir: Option<PathBuf>,
    pub confirm_lag: u64,
    /// A cfx-minimal-execution checkpoint to start from instead of genesis.
    pub checkpoint: Option<PathBuf>,
    /// Stop after the group that reaches this height.
    pub stop_height: Option<u64>,
    pub verbose_epochs: bool,
    pub max_mismatches: usize,
    pub anomaly_streak: usize,
}

/// Build the replayer, from genesis or from the checkpoint, and answer the
/// height it starts after.
pub fn build(cfg: &DriverConfig) -> Result<(Replayer, u64)> {
    let config = Config {
        config_path: cfg.config_path.clone(),
        state_dir: cfg.state_dir.clone(),
        confirm_lag: cfg.confirm_lag,
    };
    match &cfg.checkpoint {
        Some(path) => Replayer::from_checkpoint(config, path),
        None => Ok((Replayer::new(config)?, 0)),
    }
}

/// Replay `cfg.input` (file or container directory) through `replayer` and
/// produce the verdict.
pub fn run(
    replayer: &mut Replayer, cfg: &DriverConfig, resume_height: u64,
) -> Result<()> {
    if cfg.input.is_dir() {
        run_packed_dir(replayer, cfg, resume_height)
    } else {
        run_single(replayer, cfg)
    }
}

fn read_container(path: &Path) -> Result<Vec<u8>> {
    let raw = std::fs::read(path)
        .with_context(|| format!("read container {}", path.display()))?;
    if container::is_compressed(path) {
        let mut decoder = ruzstd::StreamingDecoder::new(raw.as_slice())
            .map_err(|e| anyhow::anyhow!("zstd init: {e}"))?;
        let mut out = Vec::with_capacity(raw.len() * 3);
        std::io::Read::read_to_end(&mut decoder, &mut out)
            .with_context(|| format!("zstd decompress {}", path.display()))?;
        Ok(out)
    } else {
        Ok(raw)
    }
}

fn run_single(replayer: &mut Replayer, cfg: &DriverConfig) -> Result<()> {
    let packet = read_container(&cfg.input)?;
    let report = replayer.execute_packet(&packet)?;
    print_single_report(&report);
    report_mismatches(
        &report.epochs,
        cfg.verbose_epochs,
        cfg.max_mismatches,
        &mut 0,
    );
    let mut streak = StreakTracker::default();
    for epoch in &report.epochs {
        streak.observe(epoch);
    }
    finish_verdict(&streak, cfg.anomaly_streak)
}

struct RunTracker {
    totals: Totals,
    streak: StreakTracker,
    progress: ProgressLogger,
    printed_mismatches: usize,
    groups_done: usize,
}

/// Execute one epoch-group and accumulate into the tracker.
/// Returns `true` when the caller should stop processing further groups.
fn process_group(
    tracker: &mut RunTracker, replayer: &mut Replayer, cfg: &DriverConfig,
    payload: &[u8], start_epoch: u64, end_epoch: u64,
) -> Result<bool> {
    let report = replayer.execute_packet(payload).with_context(|| {
        format!("execute group starting at epoch {start_epoch}")
    })?;
    accumulate(&mut tracker.totals, &report);
    report_mismatches(
        &report.epochs,
        cfg.verbose_epochs,
        cfg.max_mismatches,
        &mut tracker.printed_mismatches,
    );
    for epoch in &report.epochs {
        tracker.streak.observe(epoch);
    }
    let last_block_ts = report.epochs.last().map_or(0, |e| e.pivot_timestamp);

    tracker.groups_done += 1;
    tracker.progress.maybe_log(
        end_epoch,
        last_block_ts,
        tracker.groups_done,
        &tracker.totals,
        &tracker.streak,
    );
    if tracker.streak.longest_run() > cfg.anomaly_streak {
        return Ok(true);
    }
    Ok(false)
}

fn run_packed_dir(
    replayer: &mut Replayer, cfg: &DriverConfig, resume_height: u64,
) -> Result<()> {
    let files = container::collect_files(&cfg.input)?;
    let mut tracker = RunTracker {
        totals: Totals::default(),
        streak: StreakTracker::default(),
        progress: ProgressLogger::new(),
        printed_mismatches: 0,
        groups_done: 0,
    };
    let mut next_expected_epoch: Option<u64> = None;

    for path in &files {
        if container::end_epoch(path).is_some_and(|end| end <= resume_height) {
            continue;
        }
        let data = read_container(path)?;
        let entries = container::parse_directory(&data)
            .with_context(|| format!("parse container {}", path.display()))?;
        for (start_epoch, epoch_count, offset, length) in entries {
            let end_epoch = start_epoch + epoch_count.saturating_sub(1);
            if end_epoch <= resume_height {
                continue;
            }
            container::validate_contiguity(
                start_epoch,
                &mut next_expected_epoch,
                resume_height,
            )?;
            next_expected_epoch = Some(end_epoch + 1);
            let early_stop = process_group(
                &mut tracker,
                replayer,
                cfg,
                &data[offset..offset + length],
                start_epoch,
                end_epoch,
            )?;
            if early_stop
                || cfg.stop_height.is_some_and(|stop| end_epoch >= stop)
            {
                return print_summary_and_verdict(&files, &tracker, cfg);
            }
        }
    }

    print_summary_and_verdict(&files, &tracker, cfg)
}

fn print_summary_and_verdict(
    files: &[PathBuf], tracker: &RunTracker, cfg: &DriverConfig,
) -> Result<()> {
    println!(
        "executed packed dir: files={}, epochs={}, blocks={}, txs={}, receipt_matches={}, log_matches={}, state_matches={}, blamed_skipped={}, fold_verified={}",
        files.len(),
        tracker.totals.epoch_count,
        tracker.totals.block_count,
        tracker.totals.transaction_count,
        tracker.totals.receipts_root_prefix_matches,
        tracker.totals.logs_bloom_prefix_matches,
        tracker.totals.state_root_prefix_matches,
        tracker.totals.blamed_skipped,
        tracker.totals.fold_verified,
    );
    finish_verdict(&tracker.streak, cfg.anomaly_streak)
}
