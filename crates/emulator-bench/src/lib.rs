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

/// Resolve the repository-local temporary artifact directory for benchmarks.
///
/// Honors a non-empty `BENCH_TMP_DIR` environment variable; otherwise resolves
/// `<repo_root>/tmp/bench` relative to `CARGO_MANIFEST_DIR`.
pub fn bench_tmp_dir() -> PathBuf {
    if let Some(dir) = env::var_os("BENCH_TMP_DIR")
        && !dir.is_empty()
    {
        return PathBuf::from(dir);
    }
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .parent()
        .and_then(Path::parent)
        .map_or_else(|| manifest_dir.join("../.."), Path::to_path_buf)
        .join("tmp/bench")
}
