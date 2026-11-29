//! `--no-default-features` coordinator CLI (`bench-report`) for listing scenarios, saving
//! provenance-tagged baselines, comparing baselines as Markdown, and running DHAT profiles.

#![allow(unused_crate_dependencies)]

use std::{
    collections::BTreeMap,
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    process::{Command, ExitCode},
};

use clap::Parser;
use emulator_bench::{
    bench_tmp_dir,
    catalog::{ScaleMode, SuiteFilter, all_scenarios, require_scenario, scenarios_for_suite},
    cli::{BenchReportCli, BenchReportCommand},
    criterion_home,
    report::{
        BaselineSnapshot, SCHEMA_VERSION, ScenarioRecord, baseline_path, collect_provenance,
        default_latency_allocator, load_criterion_metrics, load_memory_metrics, read_snapshot,
        render_comparison_markdown, validate_baseline_name, write_snapshot_atomic,
    },
    workspace_root,
};

fn main() -> ExitCode {
    let cli = BenchReportCli::parse();
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run(cli: BenchReportCli) -> Result<(), String> {
    let suite_filter = cli.command.suite();
    match cli.command {
        BenchReportCommand::List => {
            for desc in all_scenarios() {
                println!("{}", desc.canonical_id);
            }
            Ok(())
        }
        BenchReportCommand::Compare { base, head, .. } => run_compare(&base, &head, suite_filter),
        BenchReportCommand::Save {
            name,
            quick,
            memory_only,
            latency_only,
            ..
        } => run_save(name, suite_filter, quick, memory_only, latency_only),
        BenchReportCommand::Profile { scenario_id, leak } => run_profile(&scenario_id, leak),
    }
}

fn run_compare(
    base_name: &str,
    head_name: &str,
    suite_filter: Option<SuiteFilter>,
) -> Result<(), String> {
    let base_path = baseline_path(base_name)?;
    let head_path = baseline_path(head_name)?;
    let base = read_snapshot_for_compare(&base_path)?;
    let head = read_snapshot_for_compare(&head_path)?;
    print!("{}", render_comparison_markdown(&base, &head, suite_filter));
    Ok(())
}

fn read_snapshot_for_compare(path: &Path) -> Result<BaselineSnapshot, String> {
    match read_snapshot(path) {
        Ok(snap) => Ok(snap),
        Err(err)
            if fs::symlink_metadata(path)
                .is_err_and(|meta_err| meta_err.kind() == ErrorKind::NotFound) =>
        {
            let available = list_available_baselines();
            if available.is_empty() {
                Err(format!("{err} (no saved baselines found)"))
            } else {
                Err(format!(
                    "{err} (available baselines: {})",
                    available.join(", ")
                ))
            }
        }
        Err(err) => Err(err),
    }
}

fn list_available_baselines() -> Vec<String> {
    let dir = bench_tmp_dir().join("baselines");
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut names = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(file_name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if file_name.starts_with('.') {
            continue;
        }
        if path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        if !entry.file_type().is_ok_and(|ft| ft.is_file()) {
            continue;
        }
        if let Some(stem) = path.file_stem().and_then(|s| s.to_str()) {
            names.push(stem.to_owned());
        }
    }
    names.sort();
    names
}

fn run_save(
    name: String,
    suite_filter: Option<SuiteFilter>,
    quick: bool,
    memory_only: bool,
    latency_only: bool,
) -> Result<(), String> {
    validate_baseline_name(&name)?;
    let out_path = baseline_path(&name)?;
    if out_path.is_dir() {
        return Err(format!(
            "cannot save baseline '{name}': {} is a directory",
            out_path.display()
        ));
    }

    let mode = ScaleMode::from_quick(quick);
    let tmp_dir = absolutize(bench_tmp_dir())?;
    let crit_home = absolutize(criterion_home())?;
    let memory_run_path = tmp_dir.join("memory-run.json");
    let root = absolutize(workspace_root())?;

    if !latency_only && memory_run_path.is_dir() {
        return Err(format!(
            "cannot write ephemeral DHAT summary: {} is a directory",
            memory_run_path.display()
        ));
    }

    fs::create_dir_all(&tmp_dir).map_err(|err| {
        format!(
            "failed to create benchmark temp directory {}: {err}",
            tmp_dir.display()
        )
    })?;

    if !memory_only {
        prepare_criterion_home(&crit_home, &tmp_dir, &root, suite_filter)?;

        let mut cmd = cargo_bench_command(&root, "latency", &tmp_dir, &crit_home, quick);
        if let Some(suite) = suite_filter {
            cmd.arg("--").arg(format!("^{}/", suite.as_str()));
        }
        run_child_command(
            &mut cmd,
            "cargo bench --package emulator-bench --bench latency",
        )?;
    }

    if !latency_only {
        if memory_run_path.exists() {
            fs::remove_file(&memory_run_path).map_err(|err| {
                format!(
                    "failed to remove stale DHAT summary {}: {err}",
                    memory_run_path.display()
                )
            })?;
        }

        let mut cmd = cargo_bench_command(&root, "memory", &tmp_dir, &crit_home, quick);
        cmd.arg("--").arg("run").arg("--out").arg(&memory_run_path);
        if let Some(suite) = suite_filter {
            cmd.arg("--suite").arg(suite.as_str());
        }
        if quick {
            cmd.arg("--quick");
        }
        run_child_command(
            &mut cmd,
            "cargo bench --package emulator-bench --bench memory",
        )?;
    }

    let scenarios = scenarios_for_suite(suite_filter);
    let latency_map = if memory_only {
        BTreeMap::new()
    } else {
        load_criterion_metrics(&crit_home, &scenarios)?
    };
    let memory_map = if latency_only {
        BTreeMap::new()
    } else {
        load_memory_metrics(&memory_run_path)?
    };

    let mut records = Vec::with_capacity(scenarios.len());
    for desc in &scenarios {
        let latency = if memory_only {
            None
        } else {
            Some(*latency_map.get(desc.canonical_id).ok_or_else(|| {
                format!(
                    "missing Criterion latency metrics for '{}'",
                    desc.canonical_id
                )
            })?)
        };
        let memory = if latency_only {
            None
        } else {
            Some(*memory_map.get(desc.canonical_id).ok_or_else(|| {
                format!(
                    "missing DHAT memory metrics for '{}' in {}",
                    desc.canonical_id,
                    memory_run_path.display()
                )
            })?)
        };
        records.push(ScenarioRecord {
            canonical_id: desc.canonical_id.to_owned(),
            dhat_scope: desc.dhat_scope,
            denominator: desc.denominator(mode),
            params: desc.params(mode),
            latency,
            memory,
        });
    }

    let suites_included = match suite_filter {
        Some(suite) => vec![suite],
        None => SuiteFilter::ALL.to_vec(),
    };
    let latency_allocator = if memory_only {
        None
    } else {
        Some(default_latency_allocator().to_owned())
    };
    let provenance = collect_provenance(
        &name,
        quick,
        suites_included,
        latency_allocator,
        !latency_only,
    );
    let snapshot = BaselineSnapshot {
        schema_version: SCHEMA_VERSION,
        provenance,
        scenarios: records,
    };

    write_snapshot_atomic(&out_path, &snapshot)?;
    if !latency_only && memory_run_path.exists() {
        fs::remove_file(&memory_run_path).map_err(|err| {
            format!(
                "failed to clean up ephemeral DHAT summary {}: {err}",
                memory_run_path.display()
            )
        })?;
    }

    println!("Saved baseline to {}", out_path.display());
    Ok(())
}

fn prepare_criterion_home(
    crit_home: &Path,
    tmp_dir: &Path,
    root: &Path,
    suite_filter: Option<SuiteFilter>,
) -> Result<(), String> {
    if crit_home == tmp_dir
        || crit_home == root
        || crit_home == tmp_dir.join("baselines")
        || crit_home == tmp_dir.join("dhat")
        || crit_home.parent().is_none()
    {
        return Err(format!(
            "refusing to use unsafe CRITERION_HOME directory {}",
            crit_home.display()
        ));
    }

    match fs::symlink_metadata(crit_home) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "refusing symlinked CRITERION_HOME at {}",
                    crit_home.display()
                ));
            }
            if !meta.is_dir() {
                return Err(format!(
                    "CRITERION_HOME at {} exists and is not a directory",
                    crit_home.display()
                ));
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            fs::create_dir_all(crit_home).map_err(|create_err| {
                format!(
                    "failed to create Criterion directory {}: {create_err}",
                    crit_home.display()
                )
            })?;
        }
        Err(err) => {
            return Err(format!(
                "failed to inspect Criterion directory {}: {err}",
                crit_home.display()
            ));
        }
    }

    let retries_path = crit_home.join("suite5-retries.json");
    match fs::symlink_metadata(&retries_path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "refusing to remove symlink at {}",
                    retries_path.display()
                ));
            }
            if meta.is_dir() {
                return Err(format!(
                    "expected file at {}, found directory",
                    retries_path.display()
                ));
            }
            fs::remove_file(&retries_path).map_err(|err| {
                format!(
                    "failed to remove stale Suite 5 retries file {}: {err}",
                    retries_path.display()
                )
            })?;
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => {
            return Err(format!(
                "failed to inspect Suite 5 retries file {}: {err}",
                retries_path.display()
            ));
        }
    }

    let suites_to_clean = match suite_filter {
        Some(suite) => vec![suite],
        None => SuiteFilter::ALL.to_vec(),
    };
    for suite in suites_to_clean {
        let suite_dir = crit_home.join(suite.as_str());
        match fs::symlink_metadata(&suite_dir) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(format!(
                        "refusing to remove symlinked Criterion suite directory {}",
                        suite_dir.display()
                    ));
                }
                if meta.is_dir() {
                    fs::remove_dir_all(&suite_dir).map_err(|err| {
                        format!(
                            "failed to clear Criterion suite directory {}: {err}",
                            suite_dir.display()
                        )
                    })?;
                } else {
                    fs::remove_file(&suite_dir).map_err(|err| {
                        format!(
                            "failed to remove non-directory Criterion suite path {}: {err}",
                            suite_dir.display()
                        )
                    })?;
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => {
                return Err(format!(
                    "failed to inspect Criterion suite directory {}: {err}",
                    suite_dir.display()
                ));
            }
        }
    }

    Ok(())
}

fn run_profile(scenario_id: &str, leak: bool) -> Result<(), String> {
    let _desc = require_scenario(scenario_id)?;
    let tmp_dir = absolutize(bench_tmp_dir())?;
    let crit_home = absolutize(criterion_home())?;
    let root = absolutize(workspace_root())?;

    let mut cmd = cargo_bench_command(&root, "memory", &tmp_dir, &crit_home, false);
    cmd.arg("--").arg("profile").arg(scenario_id);
    if leak {
        cmd.arg("--leak");
    }
    run_child_command(
        &mut cmd,
        "cargo bench --package emulator-bench --bench memory -- profile",
    )
}

fn cargo_bench_command(
    repo_root: &Path,
    bench_target: &str,
    tmp_dir: &Path,
    crit_home: &Path,
    quick: bool,
) -> Command {
    let mut cmd = Command::new("cargo");
    cmd.current_dir(repo_root)
        .args([
            "bench",
            "--package",
            "emulator-bench",
            "--bench",
            bench_target,
        ])
        .env_remove("RUST_LOG")
        .env("BENCH_TMP_DIR", tmp_dir)
        .env("CRITERION_HOME", crit_home);
    if quick {
        cmd.env("BENCH_QUICK", "1");
    } else {
        cmd.env_remove("BENCH_QUICK");
    }
    cmd
}

fn run_child_command(cmd: &mut Command, label: &str) -> Result<(), String> {
    let status = cmd
        .status()
        .map_err(|err| format!("failed to spawn `{label}`: {err}"))?;
    if !status.success() {
        return match status.code() {
            Some(code) => Err(format!("command `{label}` failed with exit code {code}")),
            None => Err(format!("command `{label}` terminated by signal")),
        };
    }
    Ok(())
}

fn absolutize(path: PathBuf) -> Result<PathBuf, String> {
    std::path::absolute(&path)
        .map_err(|err| format!("failed to resolve absolute path {}: {err}", path.display()))
}
