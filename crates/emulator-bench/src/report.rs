//! Baseline JSON persistence, Criterion/DHAT metric loading, and PR Markdown comparison reports.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{self, Write as _},
    fs::{self, OpenOptions},
    io::{ErrorKind, Write as _},
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};

use serde::{Deserialize, Serialize};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use crate::{
    bench_tmp_dir,
    catalog::{
        DhatScope, ScenarioDescriptor, ScenarioParams, SuiteFilter, find_scenario,
        scenarios_for_suite,
    },
    workspace_root,
};

/// Current baseline JSON snapshot schema version.
pub const SCHEMA_VERSION: u32 = 1;

/// Maximum allowed length in bytes for a baseline name (`NAME_MAX` minus `.tmp` suffix headroom).
pub const MAX_BASELINE_NAME_LEN: usize = 200;

/// Residual heap threshold (`4,096` bytes) above which comparison reports emit a warning.
pub const RESIDUAL_WARN_THRESHOLD_BYTES: u64 = 4_096;

static ATOMIC_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Persistent baseline snapshot written to `./tmp/bench/baselines/<name>.json`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BaselineSnapshot {
    /// Snapshot schema version (must equal [`SCHEMA_VERSION`]).
    pub schema_version: u32,
    /// Capture environment and git provenance metadata.
    pub provenance:     Provenance,
    /// Ordered per-scenario latency and memory records.
    pub scenarios:      Vec<ScenarioRecord>,
}

/// Environment and build provenance attached to a saved baseline snapshot.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Provenance {
    /// Validated baseline snapshot name.
    pub name: String,
    /// RFC 3339 UTC capture timestamp (or `"unknown"` on formatting failure).
    pub timestamp_utc: String,
    /// Abbreviated git `HEAD` commit hash (or `"unknown"`).
    pub git_sha: String,
    /// Whether the git working tree contained uncommitted modifications at capture time.
    pub git_dirty: bool,
    /// Output of `rustc --version` (or `"unknown"`).
    pub rustc_version: String,
    /// Host operating system (`std::env::consts::OS`).
    pub os: String,
    /// Host CPU architecture (`std::env::consts::ARCH`).
    pub arch: String,
    /// Cargo profile used for benchmark execution (`"bench"`).
    pub cargo_profile: String,
    /// Global allocator active during latency benchmarks (`None` for `--memory-only`).
    pub latency_allocator: Option<String>,
    /// Whether Quick scale mode was active.
    pub quick_mode: bool,
    /// Suites included in this snapshot.
    pub suites_included: Vec<SuiteFilter>,
    /// Whether `long_contention_timeout` was enabled on DHAT workers (`false` for
    /// `--latency-only`; Criterion latency always runs with `long_contention_timeout = false`).
    pub long_contention_timeout: bool,
}

/// Per-scenario measurement record inside a [`BaselineSnapshot`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScenarioRecord {
    /// Three-segment canonical scenario ID (`<suite>/<scenario>/<edition>`).
    pub canonical_id: String,
    /// DHAT profiling scope (`Retention` or `Peak`).
    pub dhat_scope: DhatScope,
    /// Human-readable denominator string reflecting active scale counts.
    pub denominator: String,
    /// Structured active-scale parameters for provenance checking.
    pub params: ScenarioParams,
    /// Criterion wall-clock latency summary (`None` for `--memory-only`).
    pub latency: Option<LatencyMetrics>,
    /// DHAT heap memory summary (`None` for `--latency-only`).
    pub memory: Option<MemoryMetrics>,
}

/// Criterion wall-clock latency summary for a single scenario.
#[derive(Copy, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LatencyMetrics {
    /// Median latency point estimate in nanoseconds.
    pub median_ns: f64,
    /// Lower 95% confidence interval bound on median latency in nanoseconds.
    pub ci_low_ns: f64,
    /// Upper 95% confidence interval bound on median latency in nanoseconds.
    pub ci_high_ns: f64,
    /// Mean latency point estimate in nanoseconds.
    pub mean_ns: f64,
    /// Optional Suite 5 `Code::Aborted` retry count across measured iterations.
    pub aborted_retries: Option<u64>,
}

/// DHAT logical heap metrics for a single scenario.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MemoryMetrics {
    /// Retained heap delta (`live.curr_bytes - post_clear.curr_bytes`) for `Retention` scope.
    pub retained_bytes:  Option<u64>,
    /// Live heap bytes remaining after `clear_database` teardown.
    pub residual_bytes:  u64,
    /// Global peak live heap bytes (`live.max_bytes`) observed in the DHAT window.
    pub peak_bytes:      u64,
    /// Cumulative allocated bytes (`live.total_bytes`) over the DHAT window.
    pub alloc_bytes:     u64,
    /// Cumulative allocation count (`live.total_blocks`) over the DHAT window.
    pub alloc_blocks:    u64,
    /// Optional Suite 5 `Code::Aborted` retry count from the DHAT worker run.
    pub aborted_retries: Option<u64>,
}

/// Statistical verdict comparing head vs. base median latency.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum LatencyVerdict {
    /// Head median improved by `>= 5.0%` with disjoint 95% confidence intervals.
    Faster,
    /// Head median regressed by `>= 5.0%` with disjoint 95% confidence intervals.
    Slower,
    /// Confidence intervals overlap, `|Δ%| < 5.0%`, or inputs are invalid/non-positive.
    Noise,
}

impl LatencyVerdict {
    /// Returns the Markdown table label (`"faster"`, `"slower"`, or `"~noise"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Faster => "faster",
            Self::Slower => "slower",
            Self::Noise => "~noise",
        }
    }
}

impl fmt::Display for LatencyVerdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Returns the default latency allocator label for the target operating system.
#[must_use]
pub const fn default_latency_allocator() -> &'static str {
    if cfg!(target_os = "linux") {
        "jemalloc"
    } else {
        "system"
    }
}

/// Validates a baseline name against `^[A-Za-z0-9][A-Za-z0-9._-]*$`, rejecting `..` and lengths
/// exceeding [`MAX_BASELINE_NAME_LEN`] bytes.
///
/// # Errors
///
/// Returns an error if `name` is empty, exceeds [`MAX_BASELINE_NAME_LEN`] bytes, contains `..`,
/// starts with a non-alphanumeric character, or contains characters outside `[A-Za-z0-9._-]`.
pub fn validate_baseline_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("invalid baseline name '': name must not be empty".to_owned());
    }
    if name.len() > MAX_BASELINE_NAME_LEN {
        return Err(format!(
            "invalid baseline name '{name}': name length {} exceeds maximum of \
             {MAX_BASELINE_NAME_LEN} bytes",
            name.len()
        ));
    }
    if name.contains("..") {
        return Err(format!(
            "invalid baseline name '{name}': name must not contain '..'"
        ));
    }
    let bytes = name.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() {
        return Err(format!(
            "invalid baseline name '{name}': name must start with an ASCII letter or digit \
             [A-Za-z0-9]"
        ));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(format!(
            "invalid baseline name '{name}': name may only contain [A-Za-z0-9._-]"
        ));
    }
    Ok(())
}

/// Returns `<bench_tmp_dir>/baselines/<name>.json` after validating `name`.
///
/// # Errors
///
/// Returns an error if [`validate_baseline_name`] rejects `name`.
pub fn baseline_path(name: &str) -> Result<PathBuf, String> {
    validate_baseline_name(name)?;
    Ok(bench_tmp_dir()
        .join("baselines")
        .join(format!("{name}.json")))
}

/// Collects build, toolchain, OS, and git provenance with safe fallbacks for sandboxed worktrees.
#[must_use]
pub fn collect_provenance(
    name: &str,
    quick_mode: bool,
    suites_included: Vec<SuiteFilter>,
    latency_allocator: Option<String>,
    long_contention_timeout: bool,
) -> Provenance {
    let timestamp_utc = OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_else(|_| "unknown".to_owned());
    let root = workspace_root();
    let (git_sha, git_dirty) = collect_git_state(&root);
    let rustc_version = collect_rustc_version();

    Provenance {
        name: name.to_owned(),
        timestamp_utc,
        git_sha,
        git_dirty,
        rustc_version,
        os: std::env::consts::OS.to_owned(),
        arch: std::env::consts::ARCH.to_owned(),
        cargo_profile: "bench".to_owned(),
        latency_allocator,
        quick_mode,
        suites_included,
        long_contention_timeout,
    }
}

/// Loads Criterion `estimates.json` and optional `<criterion_home>/suite5-retries.json`
/// for all requested `scenarios`.
///
/// # Errors
///
/// Returns an error if any requested `estimates.json` is missing, unreadable, malformed, or
/// contains non-finite, negative, or inverted confidence-interval values, or if an existing
/// `suite5-retries.json` cannot be read or parsed.
pub fn load_criterion_metrics(
    criterion_home: &Path,
    scenarios: &[&ScenarioDescriptor],
) -> Result<BTreeMap<String, LatencyMetrics>, String> {
    let retries_path = criterion_home.join("suite5-retries.json");
    let retries: BTreeMap<String, u64> = if retries_path.exists() {
        let bytes = fs::read(&retries_path).map_err(|err| {
            format!(
                "failed to read Suite 5 retries summary at {}: {err}",
                retries_path.display()
            )
        })?;
        serde_json::from_slice(&bytes).map_err(|err| {
            format!(
                "failed to parse Suite 5 retries summary at {}: {err}",
                retries_path.display()
            )
        })?
    } else {
        BTreeMap::new()
    };

    let mut out = BTreeMap::new();
    for desc in scenarios {
        let path = criterion_home.join(desc.estimates_rel_path());
        if !path.exists() {
            return Err(format!(
                "missing Criterion estimates.json for '{}' at {}",
                desc.canonical_id,
                path.display()
            ));
        }
        let bytes = fs::read(&path).map_err(|err| {
            format!(
                "failed to read Criterion estimates for '{}' at {}: {err}",
                desc.canonical_id,
                path.display()
            )
        })?;
        let parsed: CriterionEstimates = serde_json::from_slice(&bytes).map_err(|err| {
            format!(
                "failed to parse Criterion estimates for '{}' at {}: {err}",
                desc.canonical_id,
                path.display()
            )
        })?;

        let metrics = LatencyMetrics {
            median_ns: parsed.median.point_estimate,
            ci_low_ns: parsed.median.confidence_interval.lower_bound,
            ci_high_ns: parsed.median.confidence_interval.upper_bound,
            mean_ns: parsed.mean.point_estimate,
            aborted_retries: retries.get(desc.canonical_id).copied(),
        };
        validate_latency_metrics(desc.canonical_id, &metrics)?;

        out.insert(desc.canonical_id.to_owned(), metrics);
    }

    Ok(out)
}

/// Loads a DHAT memory summary map (`BTreeMap<canonical_id, MemoryMetrics>`) from `path`.
///
/// # Errors
///
/// Returns an error if `path` is missing, unreadable, or fails JSON deserialization.
pub fn load_memory_metrics(path: &Path) -> Result<BTreeMap<String, MemoryMetrics>, String> {
    if !path.exists() {
        return Err(format!(
            "missing DHAT memory metrics file at {}",
            path.display()
        ));
    }
    let bytes = fs::read(path).map_err(|err| {
        format!(
            "failed to read DHAT memory metrics at {}: {err}",
            path.display()
        )
    })?;
    serde_json::from_slice(&bytes).map_err(|err| {
        format!(
            "failed to parse DHAT memory metrics at {}: {err}",
            path.display()
        )
    })
}

struct TempFileGuard {
    path: Option<PathBuf>,
}

impl TempFileGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn path(&self) -> &Path {
        self.path.as_deref().unwrap_or_else(|| Path::new(""))
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            drop(fs::remove_file(path));
        }
    }
}

/// Atomically writes `value` as pretty-printed JSON to `path` via a unique temporary file in the
/// same parent directory followed by `fs::rename`.
///
/// Serialization runs in memory before creating the temporary file, and an internal RAII `Drop`
/// guard removes the temporary file if writing, syncing, renaming, or unwinding fails.
///
/// # Errors
///
/// Returns an error if `path` has no file name or points to an existing directory, if JSON
/// serialization fails, or if creating, writing, syncing, or renaming the temporary file fails.
pub fn write_json_atomic<T: Serialize + ?Sized>(path: &Path, value: &T) -> Result<(), String> {
    if path.as_os_str().is_empty() {
        return Err("invalid JSON output path '': path must not be empty".to_owned());
    }
    let file_name = path.file_name().ok_or_else(|| {
        format!(
            "invalid JSON output path {}: missing file name",
            path.display()
        )
    })?;
    if path.is_dir() {
        return Err(format!(
            "invalid JSON output path {}: target is a directory",
            path.display()
        ));
    }

    let encoded = serde_json::to_vec_pretty(value)
        .map_err(|err| format!("failed to serialize JSON for {}: {err}", path.display()))?;

    let parent = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    fs::create_dir_all(parent).map_err(|err| {
        format!(
            "failed to create output directory {}: {err}",
            parent.display()
        )
    })?;

    let file_stem = file_name.to_string_lossy();
    let mut opened = None;
    for _ in 0..64 {
        let seq = ATOMIC_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(".{file_stem}.{}.{seq}.tmp", std::process::id()));
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&candidate)
        {
            Ok(file) => {
                opened = Some((candidate, file));
                break;
            }
            Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
            Err(err) => {
                return Err(format!(
                    "failed to create temporary JSON file {}: {err}",
                    candidate.display()
                ));
            }
        }
    }
    let (tmp_path, mut file) = opened.ok_or_else(|| {
        format!(
            "failed to allocate unique temporary JSON file in {}",
            parent.display()
        )
    })?;
    let mut guard = TempFileGuard::new(tmp_path);

    let write_res = (|| -> Result<(), std::io::Error> {
        file.write_all(&encoded)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        drop(file);
        fs::rename(guard.path(), path)?;
        Ok(())
    })();

    if let Err(err) = write_res {
        return Err(format!(
            "failed to write JSON file to {}: {err}",
            path.display()
        ));
    }
    guard.disarm();
    Ok(())
}

/// Atomically writes `snapshot` to `path` via [`write_json_atomic`], validating
/// [`SCHEMA_VERSION`] and finite non-negative [`LatencyMetrics`] bounds before writing.
///
/// # Errors
///
/// Returns an error if `snapshot.schema_version != SCHEMA_VERSION`, if any scenario contains
/// invalid [`LatencyMetrics`], or if [`write_json_atomic`] fails.
pub fn write_snapshot_atomic(path: &Path, snapshot: &BaselineSnapshot) -> Result<(), String> {
    if snapshot.schema_version != SCHEMA_VERSION {
        return Err(format!(
            "unsupported baseline schema_version {} (expected {SCHEMA_VERSION})",
            snapshot.schema_version
        ));
    }
    for rec in &snapshot.scenarios {
        if let Some(latency) = &rec.latency {
            validate_latency_metrics(&rec.canonical_id, latency)?;
        }
    }
    write_json_atomic(path, snapshot)
}

/// Reads a [`BaselineSnapshot`] from `path`, rejecting unsupported `schema_version` values and
/// invalid [`LatencyMetrics`].
///
/// # Errors
///
/// Returns an error if `path` does not exist (including a `just bench-save <name>` hint), cannot
/// be read, has an unsupported `schema_version`, fails JSON deserialization, or contains invalid
/// [`LatencyMetrics`].
pub fn read_snapshot(path: &Path) -> Result<BaselineSnapshot, String> {
    match fs::symlink_metadata(path) {
        Ok(_) => {}
        Err(err) if err.kind() == ErrorKind::NotFound => {
            let hint_name = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .filter(|stem| validate_baseline_name(stem).is_ok())
                .unwrap_or("<name>");
            return Err(format!(
                "missing baseline snapshot at {}; run `just bench-save {hint_name}` first",
                path.display()
            ));
        }
        Err(err) => {
            return Err(format!(
                "failed to inspect baseline snapshot at {}: {err}",
                path.display()
            ));
        }
    }
    let bytes = fs::read(path).map_err(|err| {
        format!(
            "failed to read baseline snapshot at {}: {err}",
            path.display()
        )
    })?;

    #[derive(Deserialize)]
    struct SchemaHeader {
        schema_version: u32,
    }

    let header: SchemaHeader = serde_json::from_slice(&bytes).map_err(|err| {
        format!(
            "failed to parse baseline schema_version in {}: {err}",
            path.display()
        )
    })?;
    if header.schema_version != SCHEMA_VERSION {
        return Err(format!(
            "unsupported baseline schema_version {} in {} (expected {SCHEMA_VERSION})",
            header.schema_version,
            path.display()
        ));
    }

    let snapshot: BaselineSnapshot = serde_json::from_slice(&bytes).map_err(|err| {
        format!(
            "failed to parse baseline snapshot at {}: {err}",
            path.display()
        )
    })?;
    for rec in &snapshot.scenarios {
        if let Some(latency) = &rec.latency {
            validate_latency_metrics(&rec.canonical_id, latency)?;
        }
    }
    Ok(snapshot)
}

/// Classifies latency delta between `base` and `head` using closed-interval 95% CI overlap
/// and the `5.0%` noise floor.
#[must_use]
pub fn classify_latency_verdict(base: &LatencyMetrics, head: &LatencyMetrics) -> LatencyVerdict {
    if !is_valid_positive_latency(base) || !is_valid_positive_latency(head) {
        return LatencyVerdict::Noise;
    }
    let ci_overlaps = head.ci_low_ns <= base.ci_high_ns && base.ci_low_ns <= head.ci_high_ns;
    if ci_overlaps {
        return LatencyVerdict::Noise;
    }
    let delta_pct = ((head.median_ns - base.median_ns) / base.median_ns) * 100.0;
    if delta_pct.is_nan() {
        LatencyVerdict::Noise
    } else if delta_pct.is_infinite() {
        // Both medians are finite and positive, so `delta_pct` can only overflow to `+inf`.
        LatencyVerdict::Slower
    } else if delta_pct.abs() < 5.0 {
        LatencyVerdict::Noise
    } else if delta_pct < 0.0 {
        LatencyVerdict::Faster
    } else {
        LatencyVerdict::Slower
    }
}

/// Renders a GitHub-Flavored Markdown comparison report for `base` vs. `head`.
#[must_use]
pub fn render_comparison_markdown(
    base: &BaselineSnapshot,
    head: &BaselineSnapshot,
    suite_filter: Option<SuiteFilter>,
) -> String {
    let mut warnings = Vec::new();
    let base_map = index_snapshot_records(base, "base", &mut warnings);
    let head_map = index_snapshot_records(head, "head", &mut warnings);

    let rows: Vec<(&str, Option<&ScenarioRecord>, Option<&ScenarioRecord>)> =
        scenarios_for_suite(suite_filter)
            .into_iter()
            .filter_map(|desc| {
                let b = base_map.get(desc.canonical_id).copied();
                let h = head_map.get(desc.canonical_id).copied();
                (b.is_some() || h.is_some()).then_some((desc.canonical_id, b, h))
            })
            .collect();

    collect_comparison_warnings(base, head, suite_filter, &rows, &mut warnings);

    let mut out = String::new();
    let _ = writeln!(
        out,
        "## Firestore Emulator Benchmark Comparison: `{}` vs `{}`\n",
        base.provenance.name, head.provenance.name
    );

    if !warnings.is_empty() {
        out.push_str("> [!WARNING]\n");
        for warning in &warnings {
            let _ = writeln!(out, "> - {warning}");
        }
        out.push('\n');
    }

    render_provenance_section(&mut out, base, head, suite_filter, &rows);

    let has_memory = rows.iter().any(|(_, b, h)| {
        b.is_some_and(|r| r.memory.is_some()) || h.is_some_and(|r| r.memory.is_some())
    });
    if has_memory {
        render_memory_table(&mut out, &rows);
    }

    let has_latency = rows.iter().any(|(_, b, h)| {
        b.is_some_and(|r| r.latency.is_some()) || h.is_some_and(|r| r.latency.is_some())
    });
    if has_latency {
        render_latency_table(&mut out, &rows);
    }

    if !has_memory && !has_latency {
        match suite_filter {
            Some(suite) => {
                let _ = writeln!(
                    out,
                    "_No matching scenario metrics found for suite `{suite}`._"
                );
            }
            None => out.push_str("_No matching scenario metrics found for comparison._\n"),
        }
    }

    out
}

#[derive(Deserialize)]
struct CriterionEstimates {
    mean:   CriterionEstimate,
    median: CriterionEstimate,
}

#[derive(Deserialize)]
struct CriterionEstimate {
    confidence_interval: CriterionConfidenceInterval,
    point_estimate:      f64,
}

#[derive(Deserialize)]
struct CriterionConfidenceInterval {
    lower_bound: f64,
    upper_bound: f64,
}

fn validate_latency_metrics(id: &str, m: &LatencyMetrics) -> Result<(), String> {
    for (field, val) in [
        ("median_ns", m.median_ns),
        ("ci_low_ns", m.ci_low_ns),
        ("ci_high_ns", m.ci_high_ns),
        ("mean_ns", m.mean_ns),
    ] {
        if !val.is_finite() || val < 0.0 {
            return Err(format!(
                "invalid latency metrics for '{id}': {field} must be finite and >= 0.0 (got {val})"
            ));
        }
    }
    if m.ci_low_ns > m.ci_high_ns {
        return Err(format!(
            "invalid latency metrics for '{id}': inverted confidence interval ({} > {})",
            m.ci_low_ns, m.ci_high_ns
        ));
    }
    Ok(())
}

fn is_valid_positive_latency(m: &LatencyMetrics) -> bool {
    m.median_ns.is_finite()
        && m.median_ns > 0.0
        && m.ci_low_ns.is_finite()
        && m.ci_high_ns.is_finite()
        && m.ci_low_ns >= 0.0
        && m.ci_low_ns <= m.ci_high_ns
}

fn index_snapshot_records<'a>(
    snapshot: &'a BaselineSnapshot,
    role: &str,
    warnings: &mut Vec<String>,
) -> BTreeMap<&'a str, &'a ScenarioRecord> {
    let mut map = BTreeMap::new();
    for rec in &snapshot.scenarios {
        if find_scenario(&rec.canonical_id).is_none() {
            warnings.push(format!(
                "Unknown scenario `{}` in {role} `{}` ignored.",
                rec.canonical_id, snapshot.provenance.name
            ));
        }
        if map.insert(rec.canonical_id.as_str(), rec).is_some() {
            warnings.push(format!(
                "Duplicate scenario record `{}` in {role} `{}` (using last entry).",
                rec.canonical_id, snapshot.provenance.name
            ));
        }
    }
    map
}

fn push_mismatch_warning(
    warnings: &mut Vec<String>,
    label: &str,
    base_val: impl fmt::Display,
    head_val: impl fmt::Display,
) {
    warnings.push(format!(
        "Provenance mismatch (`{label}`): `{base_val}` vs `{head_val}`."
    ));
}

fn collect_comparison_warnings(
    base: &BaselineSnapshot,
    head: &BaselineSnapshot,
    suite_filter: Option<SuiteFilter>,
    rows: &[(&str, Option<&ScenarioRecord>, Option<&ScenarioRecord>)],
    warnings: &mut Vec<String>,
) {
    let bp = &base.provenance;
    let hp = &head.provenance;

    if bp.os != hp.os {
        push_mismatch_warning(warnings, "os", &bp.os, &hp.os);
    }
    if bp.arch != hp.arch {
        push_mismatch_warning(warnings, "arch", &bp.arch, &hp.arch);
    }
    if bp.cargo_profile != hp.cargo_profile {
        push_mismatch_warning(
            warnings,
            "cargo_profile",
            &bp.cargo_profile,
            &hp.cargo_profile,
        );
    }
    if bp.quick_mode != hp.quick_mode {
        push_mismatch_warning(warnings, "quick_mode", bp.quick_mode, hp.quick_mode);
    }
    if bp.rustc_version != hp.rustc_version {
        push_mismatch_warning(
            warnings,
            "rustc_version",
            &bp.rustc_version,
            &hp.rustc_version,
        );
    }
    if bp.latency_allocator != hp.latency_allocator {
        push_mismatch_warning(
            warnings,
            "latency_allocator",
            format_allocator(bp.latency_allocator.as_deref()),
            format_allocator(hp.latency_allocator.as_deref()),
        );
    }
    match suite_filter {
        None => {
            let b_suites: BTreeSet<SuiteFilter> = bp.suites_included.iter().copied().collect();
            let h_suites: BTreeSet<SuiteFilter> = hp.suites_included.iter().copied().collect();
            if b_suites != h_suites {
                push_mismatch_warning(
                    warnings,
                    "suites_included",
                    format_suite_list(&bp.suites_included),
                    format_suite_list(&hp.suites_included),
                );
            }
        }
        Some(suite) => {
            if !bp.suites_included.contains(&suite) {
                warnings.push(format!(
                    "Base `{}` does not include filtered suite `{suite}`.",
                    bp.name
                ));
            }
            if !hp.suites_included.contains(&suite) {
                warnings.push(format!(
                    "Head `{}` does not include filtered suite `{suite}`.",
                    hp.name
                ));
            }
        }
    }

    for &(id, b_opt, h_opt) in rows {
        if let (Some(b), Some(h)) = (b_opt, h_opt)
            && b.params != h.params
        {
            warnings.push(format!(
                "Scenario parameters mismatch for `{id}` (`{}` vs `{}`).",
                format_params_summary(&b.params),
                format_params_summary(&h.params)
            ));
        }
        if let Some(b_mem) = b_opt.and_then(|r| r.memory)
            && b_mem.residual_bytes > RESIDUAL_WARN_THRESHOLD_BYTES
        {
            warnings.push(format!(
                "Base `{}` residual heap after `clear_database` for `{id}` is {} (> 4,096 B).",
                bp.name,
                format_bytes(b_mem.residual_bytes)
            ));
        }
        if let Some(h_mem) = h_opt.and_then(|r| r.memory)
            && h_mem.residual_bytes > RESIDUAL_WARN_THRESHOLD_BYTES
        {
            warnings.push(format!(
                "Head `{}` residual heap after `clear_database` for `{id}` is {} (> 4,096 B).",
                hp.name,
                format_bytes(h_mem.residual_bytes)
            ));
        }
        if let (Some(b_mem), Some(h_mem)) =
            (b_opt.and_then(|r| r.memory), h_opt.and_then(|r| r.memory))
        {
            let delta = h_mem.residual_bytes.saturating_sub(b_mem.residual_bytes);
            if delta > RESIDUAL_WARN_THRESHOLD_BYTES {
                warnings.push(format!(
                    "Residual heap after `clear_database` for `{id}` increased by {} ({} → {}).",
                    format_bytes(delta),
                    format_bytes(b_mem.residual_bytes),
                    format_bytes(h_mem.residual_bytes)
                ));
            }
        }
    }
}

fn render_provenance_section(
    out: &mut String,
    base: &BaselineSnapshot,
    head: &BaselineSnapshot,
    suite_filter: Option<SuiteFilter>,
    rows: &[(&str, Option<&ScenarioRecord>, Option<&ScenarioRecord>)],
) {
    out.push_str(
        "| Snapshot | Git | Mode | Suites | Toolchain | Host / Allocator | DHAT Contention \
         Timeout | Captured (UTC) |\n",
    );
    out.push_str("| --- | --- | --- | --- | --- | --- | --- | --- |\n");
    for (role, snap) in [("Base", base), ("Head", head)] {
        let p = &snap.provenance;
        let dirty = if p.git_dirty { " (dirty)" } else { "" };
        let mode = if p.quick_mode {
            "Quick (`quick_mode=true`)"
        } else {
            "Balanced (`quick_mode=false`)"
        };
        let suites = format_suite_list(&p.suites_included);
        let allocator = format_allocator(p.latency_allocator.as_deref());
        let _ = writeln!(
            out,
            "| {role}: `{}` | `{}`{dirty} | {mode} | `{suites}` | `{}` (`{}`) | `{}/{}` · \
             `{allocator}` | `long_contention_timeout={}` | `{}` |",
            p.name,
            p.git_sha,
            p.rustc_version,
            p.cargo_profile,
            p.os,
            p.arch,
            p.long_contention_timeout,
            p.timestamp_utc
        );
    }
    if let Some(suite) = suite_filter {
        let _ = writeln!(out, "\n_Filtered to suite `{suite}`._");
    }

    if !rows.is_empty() {
        out.push_str("\n<details>\n<summary>Scenario Parameters</summary>\n\n");
        for &(id, b_opt, h_opt) in rows {
            match (b_opt, h_opt) {
                (Some(b), Some(h)) if b.params == h.params => {
                    let _ = writeln!(out, "- `{id}`: `{}`", format_params_summary(&h.params));
                }
                (Some(b), Some(h)) => {
                    let _ = writeln!(
                        out,
                        "- `{id}`: base=`{}` vs head=`{}`",
                        format_params_summary(&b.params),
                        format_params_summary(&h.params)
                    );
                }
                (Some(r), None) | (None, Some(r)) => {
                    let _ = writeln!(out, "- `{id}`: `{}`", format_params_summary(&r.params));
                }
                (None, None) => {}
            }
        }
        out.push_str("\n</details>\n");
    }
    out.push('\n');
}

fn format_optional_bytes_cell(base: Option<u64>, head: Option<u64>) -> String {
    match (base, head) {
        (Some(b), Some(h)) => format_bytes_change(b, h),
        (Some(b), None) => format!("{} → —", format_bytes(b)),
        (None, Some(h)) => format!("— → {}", format_bytes(h)),
        (None, None) => "—".to_owned(),
    }
}

fn format_alloc_churn_cell(b_mem: Option<MemoryMetrics>, h_mem: Option<MemoryMetrics>) -> String {
    match (b_mem, h_mem) {
        (Some(b), Some(h)) => format!(
            "{} ({} allocs) → {} ({} allocs) ({})",
            format_bytes(b.alloc_bytes),
            format_u64_commas(b.alloc_blocks),
            format_bytes(h.alloc_bytes),
            format_u64_commas(h.alloc_blocks),
            format_pct_u64(b.alloc_bytes, h.alloc_bytes)
        ),
        (Some(b), None) => format!(
            "{} ({} allocs) → —",
            format_bytes(b.alloc_bytes),
            format_u64_commas(b.alloc_blocks)
        ),
        (None, Some(h)) => format!(
            "— → {} ({} allocs)",
            format_bytes(h.alloc_bytes),
            format_u64_commas(h.alloc_blocks)
        ),
        (None, None) => "—".to_owned(),
    }
}

fn render_memory_table(
    out: &mut String,
    rows: &[(&str, Option<&ScenarioRecord>, Option<&ScenarioRecord>)],
) {
    out.push_str("### Heap Metrics (DHAT)\n\n");
    out.push_str("| Scenario | Scope | Denominator | Retained RAM | Peak RAM | Alloc Churn |\n");
    out.push_str("| --- | --- | --- | --- | --- | --- |\n");

    let mut retry_notes = Vec::new();
    for &(id, b_opt, h_opt) in rows {
        let b_mem = b_opt.and_then(|r| r.memory);
        let h_mem = h_opt.and_then(|r| r.memory);
        if b_mem.is_none() && h_mem.is_none() {
            continue;
        }
        let scope = h_opt.or(b_opt).map_or("—", |r| r.dhat_scope.table_label());
        let denom = format_denominator(b_opt, h_opt);

        let retained_cell = format_optional_bytes_cell(
            b_mem.and_then(|m| m.retained_bytes),
            h_mem.and_then(|m| m.retained_bytes),
        );
        let peak_cell =
            format_optional_bytes_cell(b_mem.map(|m| m.peak_bytes), h_mem.map(|m| m.peak_bytes));
        let churn_cell = format_alloc_churn_cell(b_mem, h_mem);

        let _ = writeln!(
            out,
            "| `{id}` | {scope} | {denom} | {retained_cell} | {peak_cell} | {churn_cell} |"
        );

        if let Some(note) = format_retries_note(
            id,
            b_mem.and_then(|m| m.aborted_retries),
            h_mem.and_then(|m| m.aborted_retries),
        ) {
            retry_notes.push(note);
        }
    }

    if !retry_notes.is_empty() {
        let _ = writeln!(
            out,
            "\n_Suite 5 `aborted_retries` (DHAT): {}._",
            retry_notes.join("; ")
        );
    }
    out.push_str(
        "\n_Legend: DHAT measures logical requested heap bytes (`Scope: total` = database + \
         transient peak; `Scope: delta` = workload peak above pre-seeded baseline), which differs \
         from OS physical RSS (`Activity Monitor`/`ps`) due to allocator arena overhead, dirty \
         pages, and fragmentation._\n\n",
    );
}

fn render_latency_table(
    out: &mut String,
    rows: &[(&str, Option<&ScenarioRecord>, Option<&ScenarioRecord>)],
) {
    out.push_str("### Wall-Clock Latency (Criterion)\n\n");
    out.push_str("| Scenario | Denominator | Median Latency | Verdict |\n");
    out.push_str("| --- | --- | --- | --- |\n");

    let mut retry_notes = Vec::new();
    for &(id, b_opt, h_opt) in rows {
        let b_lat = b_opt.and_then(|r| r.latency);
        let h_lat = h_opt.and_then(|r| r.latency);
        if b_lat.is_none() && h_lat.is_none() {
            continue;
        }
        let denom = format_denominator(b_opt, h_opt);

        let (median_cell, verdict_cell) = match (b_lat, h_lat) {
            (Some(b), Some(h)) => (
                format!(
                    "{} → {} ({})",
                    format_duration_ns(b.median_ns),
                    format_duration_ns(h.median_ns),
                    format_pct_f64(b.median_ns, h.median_ns)
                ),
                classify_latency_verdict(&b, &h).as_str(),
            ),
            (Some(b), None) => (format!("{} → —", format_duration_ns(b.median_ns)), "—"),
            (None, Some(h)) => (format!("— → {}", format_duration_ns(h.median_ns)), "—"),
            (None, None) => ("—".to_owned(), "—"),
        };

        let _ = writeln!(out, "| `{id}` | {denom} | {median_cell} | {verdict_cell} |");

        if let Some(note) = format_retries_note(
            id,
            b_lat.and_then(|l| l.aborted_retries),
            h_lat.and_then(|l| l.aborted_retries),
        ) {
            retry_notes.push(note);
        }
    }

    if !retry_notes.is_empty() {
        let _ = writeln!(
            out,
            "\n_Suite 5 `aborted_retries` (Criterion): {}._",
            retry_notes.join("; ")
        );
    }
    out.push('\n');
}

fn format_params_summary(params: &ScenarioParams) -> String {
    let mut parts = vec![
        format!("edition={}", params.edition),
        format!("scope={}", params.dhat_scope.table_label()),
        format!("quick_mode={}", params.quick_mode),
    ];
    for (name, value) in [
        ("docs", params.docs),
        ("updates_or_rounds", params.updates_or_rounds),
        ("dims_or_bytes", params.dims_or_bytes),
        ("limit", params.limit),
        ("streams", params.streams),
        ("workers", params.workers),
        ("ops_per_worker", params.ops_per_worker),
    ] {
        if let Some(val) = value {
            parts.push(format!("{name}={val}"));
        }
    }
    parts.join(", ")
}

fn format_allocator(allocator: Option<&str>) -> &str {
    allocator.unwrap_or("none")
}

fn format_denominator(b_opt: Option<&ScenarioRecord>, h_opt: Option<&ScenarioRecord>) -> String {
    match (b_opt, h_opt) {
        (Some(b), Some(h)) if b.denominator != h.denominator => {
            format!("{} / {}", b.denominator, h.denominator)
        }
        (Some(r), _) | (_, Some(r)) => r.denominator.clone(),
        (None, None) => "—".to_owned(),
    }
}

fn format_retries_note(id: &str, base: Option<u64>, head: Option<u64>) -> Option<String> {
    match (base, head) {
        (Some(b), Some(h)) => Some(format!("`{id}` {b} → {h}")),
        (Some(b), None) => Some(format!("`{id}` {b} → —")),
        (None, Some(h)) => Some(format!("`{id}` — → {h}")),
        (None, None) => None,
    }
}

fn format_suite_list(suites: &[SuiteFilter]) -> String {
    if suites.is_empty() {
        return "none".to_owned();
    }
    suites
        .iter()
        .map(|s| s.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

    let b = bytes as f64;
    if bytes < 1024 {
        format!("{bytes} B")
    } else if b < MIB {
        format!("{:.1} KiB", b / KIB)
    } else if b < GIB {
        format!("{:.2} MiB", b / MIB)
    } else {
        format!("{:.2} GiB", b / GIB)
    }
}

fn format_bytes_change(base: u64, head: u64) -> String {
    format!(
        "{} → {} ({})",
        format_bytes(base),
        format_bytes(head),
        format_pct_u64(base, head)
    )
}

fn format_pct_u64(base: u64, head: u64) -> String {
    match (base, head) {
        (0, 0) => "0.0%".to_owned(),
        (0, _) => "n/a".to_owned(),
        _ => {
            let pct = ((head as f64 - base as f64) / base as f64) * 100.0;
            format_signed_pct(pct)
        }
    }
}

fn format_pct_f64(base: f64, head: f64) -> String {
    if base == 0.0 && head == 0.0 {
        "0.0%".to_owned()
    } else if !base.is_finite() || !head.is_finite() || base <= 0.0 || head < 0.0 {
        "n/a".to_owned()
    } else {
        let pct = ((head - base) / base) * 100.0;
        format_signed_pct(pct)
    }
}

fn format_signed_pct(pct: f64) -> String {
    if !pct.is_finite() {
        "n/a".to_owned()
    } else if pct.abs() < 0.05 {
        "0.0%".to_owned()
    } else {
        format!("{pct:+.1}%")
    }
}

fn format_duration_ns(ns: f64) -> String {
    if !ns.is_finite() || ns < 0.0 {
        return "n/a".to_owned();
    }
    let ns = if ns == 0.0 { 0.0 } else { ns };
    if ns < 1_000.0 {
        format!("{ns:.0} ns")
    } else if ns < 1_000_000.0 {
        format!("{:.2} µs", ns / 1_000.0)
    } else if ns < 1_000_000_000.0 {
        format!("{:.2} ms", ns / 1_000_000.0)
    } else {
        format!("{:.2} s", ns / 1_000_000_000.0)
    }
}

fn format_u64_commas(n: u64) -> String {
    let raw = n.to_string();
    let mut out = String::with_capacity(raw.len() + raw.len() / 3);
    for (idx, ch) in raw.chars().rev().enumerate() {
        if idx > 0 && idx % 3 == 0 {
            out.push(',');
        }
        out.push(ch);
    }
    out.chars().rev().collect()
}

fn run_stdout_trimmed(program: &str, args: &[&str], current_dir: Option<&Path>) -> String {
    let mut cmd = Command::new(program);
    cmd.args(args);
    if let Some(dir) = current_dir {
        cmd.current_dir(dir);
    }
    cmd.output()
        .ok()
        .filter(|out| out.status.success())
        .and_then(|out| String::from_utf8(out.stdout).ok())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_owned())
}

fn collect_git_state(root: &Path) -> (String, bool) {
    let sha = run_stdout_trimmed("git", &["rev-parse", "--short", "HEAD"], Some(root));
    let dirty = Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(root)
        .output()
        .ok()
        .filter(|out| out.status.success())
        .is_some_and(|out| !out.stdout.iter().all(u8::is_ascii_whitespace));

    (sha, dirty)
}

fn collect_rustc_version() -> String {
    run_stdout_trimmed("rustc", &["--version"], None)
}
