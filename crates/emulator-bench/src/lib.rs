//! Local Criterion latency and DHAT heap benchmarking suite for the Firestore emulator.
//!
//! This crate separates a zero-emulator core (`catalog`, `cli`, `report`, plus path and
//! environment helpers) from the feature-gated `harness` runtime (`fixtures`, `wire`, `suites`).
//! Compiling with `--no-default-features` allows `bench-report` (`src/bin/bench_report.rs`) to list
//! scenarios and diff saved baselines even if emulator crates do not compile mid-refactor, while
//! the `latency`, `memory`, and `smoke` targets enable the `harness` feature.

use std::{
    env,
    path::{Path, PathBuf},
};

pub mod catalog;
pub mod cli;
#[cfg(feature = "harness")]
pub mod fixtures;
pub mod report;
#[cfg(feature = "harness")]
pub mod suites;
#[cfg(feature = "harness")]
pub mod wire;

/// Resolves the workspace repository root directory from `CARGO_MANIFEST_DIR`.
#[must_use]
pub fn workspace_root() -> PathBuf {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .parent()
        .and_then(Path::parent)
        .map_or_else(|| manifest_dir.join("../.."), Path::to_path_buf)
}

/// Resolves the repository-local temporary artifact directory for benchmarks.
///
/// Honors a non-empty `BENCH_TMP_DIR` environment variable; otherwise resolves
/// `<repo_root>/tmp/bench` relative to `CARGO_MANIFEST_DIR`.
#[must_use]
pub fn bench_tmp_dir() -> PathBuf {
    if let Some(dir) = env::var_os("BENCH_TMP_DIR")
        && !dir.is_empty()
    {
        return PathBuf::from(dir);
    }
    workspace_root().join("tmp/bench")
}

/// Resolves the Criterion output home directory.
///
/// Honors a non-empty `CRITERION_HOME` environment variable; otherwise resolves
/// `<bench_tmp_dir>/criterion`.
#[must_use]
pub fn criterion_home() -> PathBuf {
    if let Some(dir) = env::var_os("CRITERION_HOME")
        && !dir.is_empty()
    {
        return PathBuf::from(dir);
    }
    bench_tmp_dir().join("criterion")
}

/// Parses `BENCH_QUICK` from the process environment with `clap::builder::BoolishValueParser`
/// parity.
///
/// Unset or empty (`""`) values resolve to `Ok(false)`. Truthy ASCII case-insensitive values
/// (`"1"`, `"true"`, `"t"`, `"yes"`, `"y"`, `"on"`) resolve to `Ok(true)`, and falsy values
/// (`"0"`, `"false"`, `"f"`, `"no"`, `"n"`, `"off"`) resolve to `Ok(false)`.
///
/// # Errors
///
/// Returns an error if `BENCH_QUICK` is non-UTF-8 or holds any unrecognized value.
pub fn bench_quick_from_env() -> Result<bool, String> {
    match env::var("BENCH_QUICK") {
        Err(env::VarError::NotPresent) => Ok(false),
        Err(env::VarError::NotUnicode(_)) => {
            Err("invalid BENCH_QUICK value: environment variable is not valid UTF-8".to_owned())
        }
        Ok(raw) if raw.is_empty() => Ok(false),
        Ok(raw) => match raw.to_ascii_lowercase().as_str() {
            "1" | "true" | "t" | "yes" | "y" | "on" => Ok(true),
            "0" | "false" | "f" | "no" | "n" | "off" => Ok(false),
            _ => Err(format!(
                "invalid BENCH_QUICK value {raw:?}: expected one of 1/true/t/yes/y/on or \
                 0/false/f/no/n/off"
            )),
        },
    }
}
