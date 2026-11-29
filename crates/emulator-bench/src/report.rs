use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    fs::{self, OpenOptions},
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};

use serde::{Deserialize, Serialize};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use crate::{
    bench_tmp_dir,
    catalog::{DhatScope, ScenarioDescriptor, ScenarioParams, SuiteFilter, scenarios_for_suite},
};

/// Current baseline JSON snapshot schema version.
pub const SCHEMA_VERSION: u32 = 1;

/// Residual heap threshold (`4,096` bytes) above which comparison reports emit a warning.
pub const RESIDUAL_WARN_THRESHOLD_BYTES: u64 = 4_096;

static ATOMIC_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Persistent baseline snapshot written to `./tmp/bench/baselines/<name>.json`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BaselineSnapshot {
    pub schema_version: u32,
    pub provenance:     Provenance,
    pub scenarios:      Vec<ScenarioRecord>,
}

/// Environment and build provenance attached to a saved baseline snapshot.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Provenance {
    pub name: String,
    pub timestamp_utc: String,
    pub git_sha: String,
    pub git_dirty: bool,
    pub rustc_version: String,
    pub os: String,
    pub arch: String,
    pub cargo_profile: String,
    pub latency_allocator: Option<String>,
    pub quick_mode: bool,
    pub suites_included: Vec<SuiteFilter>,
    pub long_contention_timeout: bool,
}

/// Per-scenario measurement record inside a [`BaselineSnapshot`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScenarioRecord {
    pub canonical_id: String,
    pub dhat_scope: DhatScope,
    pub denominator: String,
    pub params: ScenarioParams,
    pub latency: Option<LatencyMetrics>,
    pub memory: Option<MemoryMetrics>,
}

/// Criterion wall-clock latency summary for a single scenario.
#[derive(Copy, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LatencyMetrics {
    pub median_ns: f64,
    pub ci_low_ns: f64,
    pub ci_high_ns: f64,
    pub mean_ns: f64,
    pub aborted_retries: Option<u64>,
}

/// DHAT logical heap metrics for a single scenario.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MemoryMetrics {
    pub retained_bytes:  Option<u64>,
    pub residual_bytes:  u64,
    pub peak_bytes:      u64,
    pub alloc_bytes:     u64,
    pub alloc_blocks:    u64,
    pub aborted_retries: Option<u64>,
}

/// Statistical verdict comparing head vs. base median latency.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum LatencyVerdict {
    Faster,
    Slower,
    Noise,
}

impl LatencyVerdict {
    /// Returns the Markdown table label (`"faster"`, `"slower"`, or `"~noise"`).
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
pub const fn default_latency_allocator() -> &'static str {
    if cfg!(target_os = "linux") {
        "jemalloc"
    } else {
        "system"
    }
}

/// Validates a baseline name against `^[A-Za-z0-9][A-Za-z0-9._-]*$` and rejects `..`.
pub fn validate_baseline_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("invalid baseline name '': name must not be empty".to_owned());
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
pub fn baseline_path(name: &str) -> Result<PathBuf, String> {
    validate_baseline_name(name)?;
    Ok(bench_tmp_dir()
        .join("baselines")
        .join(format!("{name}.json")))
}

/// Collects build, toolchain, OS, and git provenance with safe fallbacks for sandboxed worktrees.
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
    let root = repo_root();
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

        out.insert(
            desc.canonical_id.to_owned(),
            LatencyMetrics {
                median_ns: parsed.median.point_estimate,
                ci_low_ns: parsed.median.confidence_interval.lower_bound,
                ci_high_ns: parsed.median.confidence_interval.upper_bound,
                mean_ns: parsed.mean.point_estimate,
                aborted_retries: retries.get(desc.canonical_id).copied(),
            },
        );
    }

    Ok(out)
}

/// Loads a DHAT memory summary map (`BTreeMap<canonical_id, MemoryMetrics>`) from `path`.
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

/// Atomically writes `snapshot` to `path` via a temporary file in the same parent directory
/// followed by `rename`.
pub fn write_snapshot_atomic(path: &Path, snapshot: &BaselineSnapshot) -> Result<(), String> {
    if snapshot.schema_version != SCHEMA_VERSION {
        return Err(format!(
            "unsupported baseline schema_version {} (expected {SCHEMA_VERSION})",
            snapshot.schema_version
        ));
    }

    let parent = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    fs::create_dir_all(parent).map_err(|err| {
        format!(
            "failed to create baseline directory {}: {err}",
            parent.display()
        )
    })?;

    let file_stem = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("baseline.json");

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
                    "failed to create temporary baseline file {}: {err}",
                    candidate.display()
                ));
            }
        }
    }
    let (tmp_path, mut file) = opened.ok_or_else(|| {
        format!(
            "failed to allocate unique temporary baseline file in {}",
            parent.display()
        )
    })?;

    let encoded = serde_json::to_vec_pretty(snapshot)
        .map_err(|err| format!("failed to serialize baseline snapshot: {err}"))?;

    let write_res = (|| -> Result<(), std::io::Error> {
        file.write_all(&encoded)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp_path, path)?;
        Ok(())
    })();

    if let Err(err) = write_res {
        if tmp_path.exists() {
            drop(fs::remove_file(&tmp_path));
        }
        return Err(format!(
            "failed to write baseline snapshot to {}: {err}",
            path.display()
        ));
    }

    Ok(())
}

/// Reads a [`BaselineSnapshot`] from `path`, rejecting unsupported `schema_version` values.
pub fn read_snapshot(path: &Path) -> Result<BaselineSnapshot, String> {
    if !path.exists() {
        return Err(format!("missing baseline snapshot at {}", path.display()));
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

    serde_json::from_slice(&bytes).map_err(|err| {
        format!(
            "failed to parse baseline snapshot at {}: {err}",
            path.display()
        )
    })
}

/// Classifies latency delta between `base` and `head` using closed-interval 95% CI overlap
/// and the `5.0%` noise floor.
pub fn classify_latency_verdict(base: &LatencyMetrics, head: &LatencyMetrics) -> LatencyVerdict {
    if base.median_ns == 0.0 || !base.median_ns.is_finite() || !head.median_ns.is_finite() {
        return LatencyVerdict::Noise;
    }
    let ci_overlaps = head.ci_low_ns <= base.ci_high_ns && base.ci_low_ns <= head.ci_high_ns;
    let delta_pct = ((head.median_ns - base.median_ns) / base.median_ns) * 100.0;
    if !delta_pct.is_finite() || ci_overlaps || delta_pct.abs() < 5.0 {
        LatencyVerdict::Noise
    } else if delta_pct < 0.0 {
        LatencyVerdict::Faster
    } else {
        LatencyVerdict::Slower
    }
}

/// Renders a GitHub-Flavored Markdown comparison report for `base` vs. `head`.
pub fn render_comparison_markdown(
    base: &BaselineSnapshot,
    head: &BaselineSnapshot,
    suite_filter: Option<SuiteFilter>,
) -> String {
    let base_map: BTreeMap<&str, &ScenarioRecord> = base
        .scenarios
        .iter()
        .map(|rec| (rec.canonical_id.as_str(), rec))
        .collect();
    let head_map: BTreeMap<&str, &ScenarioRecord> = head
        .scenarios
        .iter()
        .map(|rec| (rec.canonical_id.as_str(), rec))
        .collect();

    let rows: Vec<(&str, Option<&ScenarioRecord>, Option<&ScenarioRecord>)> =
        scenarios_for_suite(suite_filter)
            .into_iter()
            .filter_map(|desc| {
                let b = base_map.get(desc.canonical_id).copied();
                let h = head_map.get(desc.canonical_id).copied();
                (b.is_some() || h.is_some()).then_some((desc.canonical_id, b, h))
            })
            .collect();

    let warnings = collect_comparison_warnings(base, head, suite_filter, &rows);

    let mut out = String::new();
    out.push_str(&format!(
        "## Firestore Emulator Benchmark Comparison: `{}` vs `{}`\n\n",
        base.provenance.name, head.provenance.name
    ));

    if !warnings.is_empty() {
        out.push_str("> [!WARNING]\n");
        for warning in &warnings {
            out.push_str(&format!("> - {warning}\n"));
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
        out.push_str("_No matching scenario metrics found for comparison._\n");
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

fn collect_comparison_warnings(
    base: &BaselineSnapshot,
    head: &BaselineSnapshot,
    suite_filter: Option<SuiteFilter>,
    rows: &[(&str, Option<&ScenarioRecord>, Option<&ScenarioRecord>)],
) -> Vec<String> {
    let mut warnings = Vec::new();
    let bp = &base.provenance;
    let hp = &head.provenance;

    if bp.os != hp.os {
        warnings.push(format!(
            "Provenance mismatch (`os`): `{}` vs `{}`.",
            bp.os, hp.os
        ));
    }
    if bp.arch != hp.arch {
        warnings.push(format!(
            "Provenance mismatch (`arch`): `{}` vs `{}`.",
            bp.arch, hp.arch
        ));
    }
    if bp.cargo_profile != hp.cargo_profile {
        warnings.push(format!(
            "Provenance mismatch (`cargo_profile`): `{}` vs `{}`.",
            bp.cargo_profile, hp.cargo_profile
        ));
    }
    if bp.quick_mode != hp.quick_mode {
        warnings.push(format!(
            "Provenance mismatch (`quick_mode`): `{}` vs `{}`.",
            bp.quick_mode, hp.quick_mode
        ));
    }
    if bp.rustc_version != hp.rustc_version {
        warnings.push(format!(
            "Provenance mismatch (`rustc_version`): `{}` vs `{}`.",
            bp.rustc_version, hp.rustc_version
        ));
    }
    if bp.latency_allocator != hp.latency_allocator {
        warnings.push(format!(
            "Provenance mismatch (`latency_allocator`): `{}` vs `{}`.",
            format_allocator(bp.latency_allocator.as_deref()),
            format_allocator(hp.latency_allocator.as_deref())
        ));
    }
    if suite_filter.is_none() {
        let b_suites: BTreeSet<SuiteFilter> = bp.suites_included.iter().copied().collect();
        let h_suites: BTreeSet<SuiteFilter> = hp.suites_included.iter().copied().collect();
        if b_suites != h_suites {
            warnings.push(format!(
                "Provenance mismatch (`suites_included`): `{}` vs `{}`.",
                format_suite_list(&bp.suites_included),
                format_suite_list(&hp.suites_included)
            ));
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

    warnings
}

fn render_provenance_section(
    out: &mut String,
    base: &BaselineSnapshot,
    head: &BaselineSnapshot,
    suite_filter: Option<SuiteFilter>,
    rows: &[(&str, Option<&ScenarioRecord>, Option<&ScenarioRecord>)],
) {
    out.push_str(
        "| Snapshot | Git | Mode | Suites | Toolchain | Host / Allocator | Contention Timeout | \
         Captured (UTC) |\n",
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
        out.push_str(&format!(
            "| {role}: `{}` | `{}`{dirty} | {mode} | `{suites}` | `{}` (`{}`) | `{}/{}` · \
             `{allocator}` | `long_contention_timeout={}` | `{}` |\n",
            p.name,
            p.git_sha,
            p.rustc_version,
            p.cargo_profile,
            p.os,
            p.arch,
            p.long_contention_timeout,
            p.timestamp_utc
        ));
    }
    if let Some(suite) = suite_filter {
        out.push_str(&format!("\n_Filtered to suite `{suite}`._\n"));
    }

    if !rows.is_empty() {
        out.push_str("\n<details>\n<summary>Scenario Parameters</summary>\n\n");
        for &(id, b_opt, h_opt) in rows {
            match (b_opt, h_opt) {
                (Some(b), Some(h)) if b.params == h.params => {
                    out.push_str(&format!("- `{id}`: {}\n", format_params_summary(&h.params)));
                }
                (Some(b), Some(h)) => {
                    out.push_str(&format!(
                        "- `{id}`: base=({}) vs head=({})\n",
                        format_params_summary(&b.params),
                        format_params_summary(&h.params)
                    ));
                }
                (Some(r), None) | (None, Some(r)) => {
                    out.push_str(&format!("- `{id}`: {}\n", format_params_summary(&r.params)));
                }
                (None, None) => {}
            }
        }
        out.push_str("\n</details>\n");
    }
    out.push('\n');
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

        let retained_cell = match (
            b_mem.and_then(|m| m.retained_bytes),
            h_mem.and_then(|m| m.retained_bytes),
        ) {
            (Some(b), Some(h)) => format_bytes_change(b, h),
            (Some(b), None) => format!("{} → —", format_bytes(b)),
            (None, Some(h)) => format!("— → {}", format_bytes(h)),
            (None, None) => "—".to_owned(),
        };

        let peak_cell = match (b_mem, h_mem) {
            (Some(b), Some(h)) => format_bytes_change(b.peak_bytes, h.peak_bytes),
            (Some(b), None) => format!("{} → —", format_bytes(b.peak_bytes)),
            (None, Some(h)) => format!("— → {}", format_bytes(h.peak_bytes)),
            (None, None) => "—".to_owned(),
        };

        let churn_cell = match (b_mem, h_mem) {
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
        };

        out.push_str(&format!(
            "| `{id}` | {scope} | {denom} | {retained_cell} | {peak_cell} | {churn_cell} |\n"
        ));

        if let Some(note) = format_retries_note(
            id,
            b_mem.and_then(|m| m.aborted_retries),
            h_mem.and_then(|m| m.aborted_retries),
        ) {
            retry_notes.push(note);
        }
    }

    if !retry_notes.is_empty() {
        out.push_str(&format!(
            "\n_Suite 5 `aborted_retries` (DHAT): {}._\n",
            retry_notes.join("; ")
        ));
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

        out.push_str(&format!(
            "| `{id}` | {denom} | {median_cell} | {verdict_cell} |\n"
        ));

        if let Some(note) = format_retries_note(
            id,
            b_lat.and_then(|l| l.aborted_retries),
            h_lat.and_then(|l| l.aborted_retries),
        ) {
            retry_notes.push(note);
        }
    }

    if !retry_notes.is_empty() {
        out.push_str(&format!(
            "\n_Suite 5 `aborted_retries` (Criterion): {}._\n",
            retry_notes.join("; ")
        ));
    }
    out.push('\n');
}

fn format_params_summary(params: &ScenarioParams) -> String {
    let mut parts = vec![
        format!("edition={}", params.edition),
        format!("scope={}", params.dhat_scope.table_label()),
        format!("quick_mode={}", params.quick_mode),
    ];
    if let Some(docs) = params.docs {
        parts.push(format!("docs={docs}"));
    }
    if let Some(updates) = params.updates_or_rounds {
        parts.push(format!("updates_or_rounds={updates}"));
    }
    if let Some(dims) = params.dims_or_bytes {
        parts.push(format!("dims_or_bytes={dims}"));
    }
    if let Some(limit) = params.limit {
        parts.push(format!("limit={limit}"));
    }
    if let Some(streams) = params.streams {
        parts.push(format!("streams={streams}"));
    }
    if let Some(workers) = params.workers {
        parts.push(format!("workers={workers}"));
    }
    if let Some(ops) = params.ops_per_worker {
        parts.push(format!("ops_per_worker={ops}"));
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
    } else if base == 0.0 || !base.is_finite() || !head.is_finite() {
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

fn repo_root() -> PathBuf {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .parent()
        .and_then(Path::parent)
        .map_or_else(|| manifest_dir.join("../.."), Path::to_path_buf)
}

fn collect_git_state(root: &Path) -> (String, bool) {
    let sha = Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .current_dir(root)
        .output()
        .ok()
        .filter(|out| out.status.success())
        .and_then(|out| String::from_utf8(out.stdout).ok())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_owned());

    let dirty = Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(root)
        .output()
        .ok()
        .filter(|out| out.status.success())
        .and_then(|out| String::from_utf8(out.stdout).ok())
        .is_some_and(|s| !s.trim().is_empty());

    (sha, dirty)
}

fn collect_rustc_version() -> String {
    Command::new("rustc")
        .arg("--version")
        .output()
        .ok()
        .filter(|out| out.status.success())
        .and_then(|out| String::from_utf8(out.stdout).ok())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_owned())
}
