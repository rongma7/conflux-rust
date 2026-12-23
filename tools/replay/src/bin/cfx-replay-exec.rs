//! CLI entry: parse args, arm the profiler, map to a `DriverConfig`, and run
//! the driver. No replay logic lives here — it is a thin shell over the
//! library.

use anyhow::Result;
use cfx_replay::driver::{self, DriverConfig};
use clap::Parser;
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(name = "cfx-replay-exec")]
struct Cli {
    /// A single packet file, or a directory of `.cfxpack` containers that are
    /// replayed in epoch order through one cumulative replayer.
    #[arg(long)]
    input: PathBuf,
    #[arg(long)]
    config: PathBuf,
    #[arg(long, default_value_t = false)]
    verbose_epochs: bool,
    #[arg(long, default_value_t = 20)]
    max_mismatches: usize,
    /// Maximum tolerable length of consecutive unexplained mismatches. With
    /// blame-labelled data (`.cfxpackb`), flagged and fold-verified pivots
    /// don't count as mismatches, so the default of 0 means any remaining
    /// mismatch is a failure. Increase for unlabelled data where blamed
    /// pivots produce legitimate short mismatch runs.
    #[arg(long, default_value_t = 0)]
    anomaly_streak: usize,
    /// Directory for the state engine's files; must be empty or absent.
    /// Without it the state lives in a temporary directory removed on exit.
    #[arg(long)]
    state_dir: Option<PathBuf>,
    /// How many epochs the confirmed height handed to the state engine
    /// trails the last executed epoch.
    #[arg(long, default_value_t = 100)]
    confirm_lag: u64,
    /// Start from this cfx-minimal-execution checkpoint, written at a
    /// snapshot boundary, instead of from genesis. Containers up to its
    /// height are skipped.
    #[arg(long)]
    checkpoint: Option<PathBuf>,
    /// Stop after the group of epochs that reaches this height.
    #[arg(long)]
    stop_height: Option<u64>,
}

impl Cli {
    fn into_driver_config(self) -> DriverConfig {
        DriverConfig {
            input: self.input,
            config_path: self.config,
            verbose_epochs: self.verbose_epochs,
            max_mismatches: self.max_mismatches,
            anomaly_streak: self.anomaly_streak,
            state_dir: self.state_dir,
            confirm_lag: self.confirm_lag,
            checkpoint: self.checkpoint,
            stop_height: self.stop_height,
        }
    }
}

fn main() -> Result<()> {
    // The state engine reports what fails in the background only through
    // `log`, so warnings are always shown; RUST_LOG=cfx_state_engine=info
    // adds the snapshot merges and confirmations.
    env_logger::Builder::from_env(
        env_logger::Env::default().default_filter_or("warn"),
    )
    .init();
    let cfg = Cli::parse().into_driver_config();
    // Build (genesis included) before arming the profiler, so the one-off
    // setup cost is excluded from the steady-state sample.
    let (mut replayer, resume_height) = driver::build(&cfg)?;

    // pprof-rs samples via SIGPROF/setitimer (no perf_event), so it works even
    // where perf_event_paranoid is locked down. Writes flamegraph.svg on exit.
    #[cfg(feature = "profile")]
    let profiler = pprof::ProfilerGuardBuilder::default()
        .frequency(997)
        .blocklist(&["libc", "libgcc", "pthread", "vdso"])
        .build()
        .ok();

    let result = driver::run(&mut replayer, &cfg, resume_height);

    #[cfg(feature = "profile")]
    if let Some(guard) = profiler {
        write_profile(guard);
    }

    result
}

#[cfg(feature = "profile")]
fn write_profile(guard: pprof::ProfilerGuard<'_>) {
    match guard.report().build() {
        Ok(report) => {
            if let Ok(file) = std::fs::File::create("flamegraph.svg") {
                let _ = report.flamegraph(file);
                eprintln!("profile: wrote flamegraph.svg");
            }
            // Folded stacks (`root;...;leaf count`) for textual self/total
            // analysis with awk.
            let mut folded = String::new();
            for (frames, count) in report.data.iter() {
                let mut stack: Vec<String> = Vec::new();
                for frame in frames.frames.iter().rev() {
                    for sym in frame.iter() {
                        stack.push(sym.to_string());
                    }
                }
                folded.push_str(&stack.join(";"));
                folded.push_str(&format!(" {count}\n"));
            }
            if std::fs::write("profile.folded", &folded).is_ok() {
                eprintln!(
                    "profile: wrote profile.folded ({} unique stacks)",
                    report.data.len()
                );
            }
        }
        Err(e) => eprintln!("profile: building report failed: {e}"),
    }
}
