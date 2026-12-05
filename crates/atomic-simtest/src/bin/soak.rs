//! Soak run: random pipelines against a real worker cluster while faults land.
//!
//! ```text
//! cargo build --release -p atomic-engine --bin integration
//! cargo run --release -p atomic-simtest --bin soak -- --duration 30m
//! ```
//!
//! See `crates/atomic-simtest/README.md` for the failure conditions and the outputs.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use atomic_simtest::soak::chaos::{ChaosSettings, plan};
use atomic_simtest::soak::duration::parse_duration;
use atomic_simtest::soak::state::install_interrupt_handler;
use atomic_simtest::soak::{self, SoakConfig};
use atomic_simtest::{SimSeed, integration_binary};
use clap::Parser;

/// Runs random pipelines on a local cluster for a fixed time while a seeded chaos driver
/// kills, restarts and freezes workers. Exits 0 when no failure condition held.
#[derive(Parser, Debug)]
#[command(name = "soak", version)]
struct Cli {
    /// How long to run, for example 90s, 30m, 6h or 1h30m.
    #[arg(long, value_parser = parse_duration)]
    duration: Option<Duration>,

    /// A one-minute run on two workers with faults every 8-15 s, for CI and tests.
    #[arg(long)]
    smoke: bool,

    /// Worker processes to start.
    #[arg(long)]
    workers: Option<usize>,

    /// A job with no answer after this long counts as a hang.
    #[arg(long, value_parser = parse_duration)]
    job_timeout: Option<Duration>,

    /// Seed for pipelines and faults. Defaults to ATOMIC_SIM_SEED, or a fresh seed.
    #[arg(long)]
    seed: Option<u64>,

    /// Where the CSV, the summary and replay files go.
    #[arg(long, default_value = "target/soak")]
    out_dir: PathBuf,

    /// The `integration` binary. Defaults to ATOMIC_INTEGRATION_BIN, then target/{debug,release}.
    #[arg(long)]
    integration_bin: Option<PathBuf>,

    /// Time between resource samples.
    #[arg(long, value_parser = parse_duration)]
    sample_interval: Option<Duration>,

    /// Samples this soon after a process starts are not judged for growth.
    /// Defaults to a tenth of the run, between 10 s and 15 min.
    #[arg(long, value_parser = parse_duration)]
    warmup: Option<Duration>,

    /// Shortest time between faults.
    #[arg(long, value_parser = parse_duration)]
    fault_gap_min: Option<Duration>,

    /// Longest time between faults.
    #[arg(long, value_parser = parse_duration)]
    fault_gap_max: Option<Duration>,

    /// An error this soon after a fault ends still counts as caused by it.
    #[arg(long, value_parser = parse_duration, default_value = "15s")]
    fault_grace: Duration,

    /// Growth over the post-warm-up span, as a fraction of the baseline, above which rss,
    /// fds or threads fail the run.
    #[arg(long, default_value_t = 0.5)]
    max_growth: f64,

    /// Keep one driver for the whole run instead of starting a new one after each fault.
    /// A driver does not take a restarted worker back into its pool, so expect errors once
    /// every worker has been dropped.
    #[arg(long)]
    keep_driver: bool,

    /// Least time one job takes. The engine reuses its connections, so 0 turns the pacing off
    /// and runs jobs back to back, which is the hardest load on the local ports.
    #[arg(long, value_parser = parse_duration, default_value = "250ms")]
    job_interval: Duration,

    /// Replay files to write at most.
    #[arg(long, default_value_t = 20)]
    max_replay_files: usize,

    /// Print the fault schedule for the seed and exit.
    #[arg(long)]
    print_plan: bool,

    /// Rerun the case in this replay file instead of soaking.
    #[arg(long, value_name = "FILE")]
    replay: Option<PathBuf>,

    /// With --replay: how many times to run the case.
    #[arg(long, default_value_t = 10)]
    repeat: u32,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match execute(&cli) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(message) => {
            eprintln!("soak: {message}");
            ExitCode::from(2)
        }
    }
}

fn execute(cli: &Cli) -> Result<bool, String> {
    let binary = match &cli.integration_bin {
        Some(path) => path.clone(),
        None => integration_binary().map_err(|e| e.to_string())?,
    };
    let smoke = cli.smoke;
    let job_timeout = cli
        .job_timeout
        .unwrap_or(Duration::from_secs(if smoke { 45 } else { 120 }));

    if let Some(file) = &cli.replay {
        let failed = soak::replay(&binary, file, cli.workers, cli.repeat, job_timeout)
            .map_err(|e| e.to_string())?;
        println!("{failed} of {} runs did not match the oracle", cli.repeat);
        return Ok(failed == 0);
    }

    let duration = cli
        .duration
        .unwrap_or(Duration::from_secs(if smoke { 60 } else { 30 * 60 }));
    let workers = cli.workers.unwrap_or(if smoke { 2 } else { 4 });
    if workers == 0 {
        return Err("--workers must be at least 1".to_string());
    }
    let fault_gap_min =
        cli.fault_gap_min
            .unwrap_or(Duration::from_secs(if smoke { 8 } else { 30 }));
    let fault_gap_max =
        cli.fault_gap_max
            .unwrap_or(Duration::from_secs(if smoke { 15 } else { 120 }));
    if fault_gap_min > fault_gap_max {
        return Err("--fault-gap-min must not exceed --fault-gap-max".to_string());
    }
    let seed = cli.seed.map_or_else(SimSeed::from_env, SimSeed::new);

    if cli.print_plan {
        let faults = plan(
            seed,
            ChaosSettings {
                workers,
                duration,
                min_gap: fault_gap_min,
                max_gap: fault_gap_max,
            },
        );
        println!("{}\n{}", seed.replay_line(), soak::print_plan(&faults));
        return Ok(true);
    }

    install_interrupt_handler();
    let config = SoakConfig {
        integration_bin: binary,
        workers,
        duration,
        job_timeout,
        seed,
        out_dir: cli.out_dir.clone(),
        sample_interval: cli.sample_interval.unwrap_or(Duration::from_secs(if smoke {
            2
        } else {
            10
        })),
        warmup: cli.warmup.unwrap_or_else(|| {
            (duration / 10).clamp(Duration::from_secs(10), Duration::from_secs(15 * 60))
        }),
        fault_gap_min,
        fault_gap_max,
        fault_grace: cli.fault_grace,
        max_growth: cli.max_growth,
        recycle_driver: !cli.keep_driver,
        job_interval: cli.job_interval,
        max_replay_files: cli.max_replay_files,
    };
    let summary = soak::run(&config).map_err(|e| e.to_string())?;
    println!("{}", summary.render());
    println!(
        "samples: {}\nsummary: {}\n{}",
        summary.samples_csv.display(),
        config.out_dir.join(soak::SUMMARY_JSON).display(),
        summary.replay_with
    );
    Ok(summary.passed)
}
