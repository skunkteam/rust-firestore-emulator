#![allow(unused_crate_dependencies)]

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::{Command, ExitCode},
};

use clap::Parser;
use emulator_bench::{
    bench_tmp_dir,
    catalog::{ScaleMode, SuiteFilter, all_scenarios, find_scenario, scenarios_for_suite},
    cli::{BenchReportCli, BenchReportCommand},
    report::{
        BaselineSnapshot, SCHEMA_VERSION, ScenarioRecord, baseline_path, collect_provenance,
        default_latency_allocator, load_criterion_metrics, load_memory_metrics, read_snapshot,
        render_comparison_markdown, validate_baseline_name, write_snapshot_atomic,
    },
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
    let base = read_snapshot(&base_path)?;
    let head = read_snapshot(&head_path)?;
    print!("{}", render_comparison_markdown(&base, &head, suite_filter));
    Ok(())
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
    let mode = if quick {
        ScaleMode::Quick
    } else {
        ScaleMode::Balanced
    };
    let tmp_dir = absolutize(bench_tmp_dir())?;
    let criterion_home = absolutize(resolve_criterion_home(&tmp_dir))?;
    let memory_run_path = tmp_dir.join("memory-run.json");
    let root = workspace_root();

    fs::create_dir_all(&tmp_dir).map_err(|err| {
        format!(
            "failed to create benchmark temp directory {}: {err}",
            tmp_dir.display()
        )
    })?;

    if !memory_only {
        if criterion_home.exists() {
            fs::remove_dir_all(&criterion_home).map_err(|err| {
                format!(
                    "failed to clear Criterion directory {}: {err}",
                    criterion_home.display()
                )
            })?;
        }
        fs::create_dir_all(&criterion_home).map_err(|err| {
            format!(
                "failed to create Criterion directory {}: {err}",
                criterion_home.display()
            )
        })?;

        let mut cmd = cargo_bench_command(&root, "latency", &tmp_dir, &criterion_home, quick);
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

        let mut cmd = cargo_bench_command(&root, "memory", &tmp_dir, &criterion_home, quick);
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
        load_criterion_metrics(&criterion_home, &scenarios)?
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

fn run_profile(scenario_id: &str, leak: bool) -> Result<(), String> {
    if find_scenario(scenario_id).is_none() {
        return Err(format!(
            "unknown scenario ID '{scenario_id}'; run `just bench-list` to list all 21 canonical \
             IDs"
        ));
    }
    let tmp_dir = absolutize(bench_tmp_dir())?;
    let criterion_home = absolutize(resolve_criterion_home(&tmp_dir))?;
    let root = workspace_root();

    let mut cmd = cargo_bench_command(&root, "memory", &tmp_dir, &criterion_home, false);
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
    criterion_home: &Path,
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
        .env("CRITERION_HOME", criterion_home);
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

fn resolve_criterion_home(tmp_dir: &Path) -> PathBuf {
    std::env::var_os("CRITERION_HOME")
        .filter(|value| !value.is_empty())
        .map_or_else(|| tmp_dir.join("criterion"), PathBuf::from)
}

fn absolutize(path: PathBuf) -> Result<PathBuf, String> {
    std::path::absolute(&path)
        .map_err(|err| format!("failed to resolve absolute path {}: {err}", path.display()))
}

fn workspace_root() -> PathBuf {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .parent()
        .and_then(Path::parent)
        .map_or_else(|| manifest_dir.join("../.."), Path::to_path_buf)
}
