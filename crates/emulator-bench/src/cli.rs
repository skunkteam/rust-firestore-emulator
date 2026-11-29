//! Shared `clap` CLI definitions for `bench-report` and the `memory` DHAT benchmark binary.

use std::{
    env,
    ffi::{OsStr, OsString},
    path::PathBuf,
};

use clap::{ArgAction, Parser, Subcommand, builder::BoolishValueParser};

use crate::catalog::SuiteFilter;

/// Top-level CLI for the `bench-report` coordinator binary.
#[derive(Debug, Clone, Parser)]
#[command(
    name = "bench-report",
    about = "Coordinate emulator benchmarks, baseline snapshots, and PR comparison reports"
)]
pub struct BenchReportCli {
    /// Selected coordinator subcommand.
    #[command(subcommand)]
    pub command: BenchReportCommand,
}

/// Subcommands supported by `bench-report`.
#[derive(Debug, Clone, Subcommand)]
pub enum BenchReportCommand {
    /// List all canonical benchmark scenario IDs.
    List,
    /// Compare two saved baselines and render a GitHub-Flavored Markdown report.
    Compare {
        /// Saved baseline name for the "before" snapshot.
        base: String,
        /// Saved baseline name for the "after" snapshot.
        head: String,
        /// Optional positional suite filter.
        #[arg(value_enum, value_name = "SUITE")]
        suite_pos: Option<SuiteFilter>,
        /// Restrict the comparison output to a single suite.
        #[arg(
            long = "suite",
            value_enum,
            value_name = "SUITE",
            conflicts_with = "suite_pos"
        )]
        suite_flag: Option<SuiteFilter>,
    },
    /// Run benchmarks and atomically persist a provenance-tagged baseline snapshot.
    Save {
        /// Baseline snapshot name (letters, digits, '.', '_', '-' only).
        name: String,
        /// Optional positional suite filter.
        #[arg(value_enum, value_name = "SUITE")]
        suite_pos: Option<SuiteFilter>,
        /// Optional `--suite` flag filter.
        #[arg(
            long = "suite",
            value_enum,
            value_name = "SUITE",
            conflicts_with = "suite_pos"
        )]
        suite_flag: Option<SuiteFilter>,
        /// Run reduced Quick workload scales.
        #[arg(long, env = "BENCH_QUICK", action = ArgAction::SetTrue, value_parser = BoolishValueParser::new())]
        quick: bool,
        /// Run only DHAT memory benchmarks.
        #[arg(long, conflicts_with = "latency_only")]
        memory_only: bool,
        /// Run only Criterion latency benchmarks.
        #[arg(long, conflicts_with = "memory_only")]
        latency_only: bool,
    },
    /// Capture a symbolized DHAT heap profile for one scenario.
    Profile {
        /// Canonical scenario ID (`<suite>/<scenario>/<edition>`).
        scenario_id: String,
        /// Drop `dhat::Profiler` after `clear_database` to isolate residual leaks.
        #[arg(long)]
        leak: bool,
    },
}

impl BenchReportCommand {
    /// Returns the selected suite filter for `Compare` or `Save`, if any.
    #[must_use]
    pub const fn suite(&self) -> Option<SuiteFilter> {
        match self {
            Self::Compare {
                suite_pos,
                suite_flag,
                ..
            }
            | Self::Save {
                suite_pos,
                suite_flag,
                ..
            } => match suite_pos {
                Some(suite) => Some(*suite),
                None => *suite_flag,
            },
            Self::List | Self::Profile { .. } => None,
        }
    }
}

/// CLI for the `memory` DHAT benchmark binary (`harness = false`).
#[derive(Debug, Clone, Parser)]
#[command(
    name = "memory",
    about = "DHAT heap benchmark runner and isolated scenario worker"
)]
pub struct MemoryCli {
    /// Selected subcommand (prints usage and exits `0` when omitted).
    #[command(subcommand)]
    pub command: Option<MemoryCommand>,
}

/// Subcommands supported by the `memory` DHAT binary.
#[derive(Debug, Clone, Subcommand)]
pub enum MemoryCommand {
    /// Sequentially spawn isolated worker processes for selected scenarios and write summary JSON.
    Run {
        /// Output path for the serialized `BTreeMap<String, MemoryMetrics>` JSON.
        #[arg(long)]
        out:   PathBuf,
        /// Restrict execution to a single suite.
        #[arg(long, value_enum)]
        suite: Option<SuiteFilter>,
        /// Run reduced Quick workload scales.
        #[arg(long, env = "BENCH_QUICK", action = ArgAction::SetTrue, value_parser = BoolishValueParser::new())]
        quick: bool,
    },
    /// Execute one isolated scenario under `dhat::Alloc`.
    #[command(hide = true)]
    Worker {
        /// Canonical scenario ID (`<suite>/<scenario>/<edition>`).
        scenario_id: String,
        /// Run reduced Quick workload scales.
        #[arg(long, env = "BENCH_QUICK", action = ArgAction::SetTrue, value_parser = BoolishValueParser::new())]
        quick: bool,
        /// Write a symbolized DHAT JSON file instead of emitting `.testing()` stats.
        #[arg(long)]
        dhat_json: Option<PathBuf>,
        /// Drop `dhat::Profiler` after `clear_database` to isolate residual leaks.
        #[arg(long)]
        leak: bool,
    },
    /// Run a single profiled worker writing `./tmp/bench/dhat/<sanitized_id>.json`.
    Profile {
        /// Canonical scenario ID (`<suite>/<scenario>/<edition>`).
        scenario_id: String,
        /// Drop `dhat::Profiler` after `clear_database` to isolate residual leaks.
        #[arg(long)]
        leak: bool,
    },
}

/// Parses `MemoryCli` from `std::env::args_os()`, stripping Cargo's injected `--bench` flag.
///
/// # Errors
///
/// Returns a [`clap::Error`] if argument parsing fails or help/version output is requested.
pub fn parse_memory_cli() -> Result<MemoryCli, clap::Error> {
    parse_memory_cli_from(env::args_os())
}

/// Parses `MemoryCli` from an argument iterator, stripping Cargo's injected `--bench` flag.
///
/// `"--bench"` is stripped only when `idx > 0`, before `"--"`, and not immediately following a
/// value-taking option (`--out`, `--dhat-json`, `--suite`).
///
/// # Errors
///
/// Returns a [`clap::Error`] if argument parsing fails or help/version output is requested.
pub fn parse_memory_cli_from<I, T>(args: I) -> Result<MemoryCli, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let mut filtered = Vec::new();
    let mut after_double_dash = false;
    let mut expecting_value = false;

    for (idx, arg) in args.into_iter().enumerate() {
        let os: OsString = arg.into();
        if idx == 0 || after_double_dash {
            filtered.push(os);
            continue;
        }
        if expecting_value {
            expecting_value = false;
            filtered.push(os);
            continue;
        }
        if os == OsStr::new("--") {
            after_double_dash = true;
            filtered.push(os);
            continue;
        }
        if os == OsStr::new("--bench") {
            continue;
        }
        if os == OsStr::new("--out")
            || os == OsStr::new("--dhat-json")
            || os == OsStr::new("--suite")
        {
            expecting_value = true;
        }
        filtered.push(os);
    }

    MemoryCli::try_parse_from(filtered)
}
