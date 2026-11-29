//! DHAT heap benchmark runner and isolated per-scenario worker (`harness = false`).

#![allow(unused_crate_dependencies)]

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

use std::{
    collections::BTreeMap,
    env, fs,
    path::Path,
    process::{Command, ExitCode, Stdio},
    time::Duration,
};

use clap::CommandFactory;
use emulator_bench::{
    bench_tmp_dir,
    catalog::{
        DhatScope, ScaleMode, ScenarioDescriptor, SuiteFilter, require_scenario,
        scenarios_for_suite,
    },
    cli::{MemoryCli, MemoryCommand, parse_memory_cli},
    fixtures::{bench_root_ref, pre_intern_ids},
    report::{MemoryMetrics, write_json_atomic},
    suites::{self, SuiteRunStats},
};
use emulator_database::{FirestoreConfig, FirestoreProject, reference::RootRef};

const DEFAULT_WORKER_TIMEOUT_SECS: u64 = 180;
const MAX_WORKER_TIMEOUT_SECS: u64 = 86_400;

fn main() -> ExitCode {
    let cli = match parse_memory_cli() {
        Ok(cli) => cli,
        Err(err) => err.exit(),
    };

    let Some(command) = cli.command else {
        if let Err(err) = MemoryCli::command().print_help() {
            eprintln!("error printing help: {err}");
            return ExitCode::FAILURE;
        }
        println!();
        return ExitCode::SUCCESS;
    };

    if cfg!(debug_assertions) {
        eprintln!(
            "error: benches/memory must run without debug assertions (use `just bench-save`, \
             `just bench-profile`, or `cargo bench --package emulator-bench --bench memory`)"
        );
        return ExitCode::FAILURE;
    }

    let result = match command {
        MemoryCommand::Run { out, suite, quick } => run_suite(&out, suite, quick),
        MemoryCommand::Worker {
            scenario_id,
            quick,
            dhat_json,
            leak,
        } => run_worker(&scenario_id, quick, dhat_json.as_deref(), leak),
        MemoryCommand::Profile { scenario_id, leak } => run_profile(&scenario_id, leak),
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn validate_output_file_path(path: &Path, flag: &str) -> Result<(), String> {
    if path.as_os_str().is_empty() {
        return Err(format!("invalid {flag} path '': path must not be empty"));
    }
    if path.file_name().is_none() {
        return Err(format!(
            "invalid {flag} path {}: missing file name",
            path.display()
        ));
    }
    if path.is_dir() {
        return Err(format!(
            "invalid {flag} path {}: target is a directory",
            path.display()
        ));
    }
    Ok(())
}

fn run_worker(
    scenario_id: &str,
    quick: bool,
    dhat_json: Option<&Path>,
    leak: bool,
) -> Result<(), String> {
    let desc = require_scenario(scenario_id)?;
    if let Some(json_path) = dhat_json {
        validate_output_file_path(json_path, "--dhat-json")?;
    }
    let mode = ScaleMode::from_quick(quick);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|err| format!("failed to build current_thread Tokio runtime: {err}"))?;

    rt.block_on(async {
        let project: &'static FirestoreProject =
            Box::leak(Box::new(FirestoreProject::new(FirestoreConfig {
                long_contention_timeout: true,
                default_enterprise: desc.edition.is_enterprise(),
                ..Default::default()
            })));
        let root = bench_root_ref();
        let interned = pre_intern_ids(&root);

        tokio::spawn(async { tokio::time::sleep(Duration::ZERO).await })
            .await
            .map_err(|err| format!("Tokio warmup task failed: {err}"))?;

        if let Some(json_path) = dhat_json
            && let Some(parent) = json_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|err| {
                format!(
                    "failed to create DHAT output directory {}: {err}",
                    parent.display()
                )
            })?;
        }

        let metrics_opt = execute_dhat_scope(desc, project, &root, mode, dhat_json, leak).await?;
        drop(interned);

        if let Some(metrics) = metrics_opt {
            let line = serde_json::to_string(&metrics)
                .map_err(|err| format!("failed to serialize MemoryMetrics: {err}"))?;
            println!("{line}");
        }
        Ok(())
    })
}

fn build_profiler(dhat_json: Option<&Path>) -> dhat::Profiler {
    match dhat_json {
        Some(json_path) => dhat::Profiler::builder().file_name(json_path).build(),
        None => dhat::Profiler::builder().testing().build(),
    }
}

async fn execute_dhat_scope(
    desc: &ScenarioDescriptor,
    project: &'static FirestoreProject,
    root: &RootRef,
    mode: ScaleMode,
    dhat_json: Option<&Path>,
    leak: bool,
) -> Result<Option<MemoryMetrics>, String> {
    let (stats, live, post_clear) = match desc.dhat_scope {
        DhatScope::Retention => {
            let profiler = build_profiler(dhat_json);
            let mut state = suites::seed(desc.key, project, mode).await?;
            let stats = suites::run_measured(desc.key, mode, &mut state).await?;
            if dhat_json.is_some() {
                if leak {
                    suites::teardown(project, state).await?;
                    drop(profiler);
                } else {
                    drop(state);
                    drop(profiler);
                    project.clear_database(root).await;
                }
                return Ok(None);
            }
            drop(state);
            let live = dhat::HeapStats::get();
            project.clear_database(root).await;
            let post_clear = dhat::HeapStats::get();
            drop(profiler);
            (stats, live, post_clear)
        }
        DhatScope::Peak => {
            let mut state = suites::seed(desc.key, project, mode).await?;
            let profiler = build_profiler(dhat_json);
            let stats = suites::run_measured(desc.key, mode, &mut state).await?;
            if dhat_json.is_some() {
                if leak {
                    suites::teardown(project, state).await?;
                    drop(profiler);
                } else {
                    drop(profiler);
                    suites::teardown(project, state).await?;
                }
                return Ok(None);
            }
            let live = dhat::HeapStats::get();
            suites::teardown(project, state).await?;
            let post_clear = dhat::HeapStats::get();
            drop(profiler);
            (stats, live, post_clear)
        }
    };

    build_memory_metrics(desc, mode, stats, &live, &post_clear).map(Some)
}

fn build_memory_metrics(
    desc: &ScenarioDescriptor,
    mode: ScaleMode,
    stats: SuiteRunStats,
    live: &dhat::HeapStats,
    post_clear: &dhat::HeapStats,
) -> Result<MemoryMetrics, String> {
    let live_curr = u64::try_from(live.curr_bytes)
        .map_err(|err| format!("{}: invalid live.curr_bytes: {err}", desc.canonical_id))?;
    let post_clear_curr = u64::try_from(post_clear.curr_bytes).map_err(|err| {
        format!(
            "{}: invalid post_clear.curr_bytes: {err}",
            desc.canonical_id
        )
    })?;
    let peak_bytes = u64::try_from(live.max_bytes)
        .map_err(|err| format!("{}: invalid live.max_bytes: {err}", desc.canonical_id))?;

    let retained_bytes = match desc.dhat_scope {
        DhatScope::Retention => {
            let retained = live_curr.checked_sub(post_clear_curr).ok_or_else(|| {
                format!(
                    "{}: post_clear.curr_bytes ({post_clear_curr}) exceeded live.curr_bytes \
                     ({live_curr})",
                    desc.canonical_id
                )
            })?;
            if let Some(min_expected) = suites::expected_min_retained_blob_bytes(desc.key, mode)
                && retained < min_expected
            {
                return Err(format!(
                    "{}: retained_bytes ({retained}) fell below expected blob floor \
                     ({min_expected})",
                    desc.canonical_id
                ));
            }
            Some(retained)
        }
        DhatScope::Peak => None,
    };

    Ok(MemoryMetrics {
        retained_bytes,
        residual_bytes: post_clear_curr,
        peak_bytes,
        alloc_bytes: live.total_bytes,
        alloc_blocks: live.total_blocks,
        aborted_retries: stats.aborted_retries,
    })
}

fn run_suite(out: &Path, suite: Option<SuiteFilter>, quick: bool) -> Result<(), String> {
    validate_output_file_path(out, "--out")?;
    let scenarios = scenarios_for_suite(suite);
    let exe = env::current_exe()
        .map_err(|err| format!("failed to resolve current memory executable: {err}"))?;
    let timeout = resolve_worker_timeout()?;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|err| format!("failed to build current_thread Tokio runtime: {err}"))?;

    let results = rt.block_on(async {
        let mut results = BTreeMap::new();
        for desc in scenarios {
            let mut cmd = tokio::process::Command::new(&exe);
            cmd.arg("worker").arg(desc.canonical_id);
            if quick {
                cmd.arg("--quick");
            }
            cmd.env_remove("RUST_LOG")
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true);

            let child = cmd.spawn().map_err(|err| {
                format!(
                    "failed to spawn DHAT worker for '{}': {err}",
                    desc.canonical_id
                )
            })?;
            let output = tokio::time::timeout(timeout, child.wait_with_output())
                .await
                .map_err(|_| {
                    format!(
                        "DHAT worker for '{}' timed out after {}s (override via \
                         BENCH_WORKER_TIMEOUT_SECS)",
                        desc.canonical_id,
                        timeout.as_secs()
                    )
                })?
                .map_err(|err| {
                    format!(
                        "failed waiting on DHAT worker for '{}': {err}",
                        desc.canonical_id
                    )
                })?;

            if !output.status.success() {
                let stderr = String::from_utf8_lossy(&output.stderr);
                return Err(format!(
                    "DHAT worker for '{}' failed ({}): {}",
                    desc.canonical_id,
                    output.status,
                    stderr.trim()
                ));
            }

            let stdout = String::from_utf8(output.stdout).map_err(|err| {
                format!(
                    "non-UTF8 stdout from DHAT worker '{}': {err}",
                    desc.canonical_id
                )
            })?;
            let json_line = stdout
                .lines()
                .rev()
                .map(str::trim)
                .find(|line| !line.is_empty())
                .ok_or_else(|| {
                    format!(
                        "DHAT worker for '{}' produced empty stdout",
                        desc.canonical_id
                    )
                })?;
            let metrics: MemoryMetrics = serde_json::from_str(json_line).map_err(|err| {
                format!(
                    "failed to parse MemoryMetrics JSON from '{}': {err} (line={json_line:?})",
                    desc.canonical_id
                )
            })?;

            eprintln!(
                "  memory: {} -> peak={} B, residual={} B, alloc={} B ({} blocks)",
                desc.canonical_id,
                metrics.peak_bytes,
                metrics.residual_bytes,
                metrics.alloc_bytes,
                metrics.alloc_blocks
            );
            results.insert(desc.canonical_id.to_owned(), metrics);
        }
        Ok::<_, String>(results)
    })?;

    write_json_atomic(out, &results)
}

fn run_profile(scenario_id: &str, leak: bool) -> Result<(), String> {
    let desc = require_scenario(scenario_id)?;
    let dhat_dir = bench_tmp_dir().join("dhat");
    fs::create_dir_all(&dhat_dir).map_err(|err| {
        format!(
            "failed to create DHAT directory {}: {err}",
            dhat_dir.display()
        )
    })?;
    let out_path = dhat_dir.join(format!("{}.json", desc.sanitized_id()));

    let exe = env::current_exe()
        .map_err(|err| format!("failed to resolve current memory executable: {err}"))?;
    let mut cmd = Command::new(&exe);
    cmd.arg("worker")
        .arg(desc.canonical_id)
        .arg("--dhat-json")
        .arg(&out_path)
        .env_remove("RUST_LOG")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    if leak {
        cmd.arg("--leak");
    }

    let status = cmd
        .status()
        .map_err(|err| format!("failed to spawn DHAT profile worker: {err}"))?;
    if !status.success() {
        return Err(format!("DHAT profile worker failed with {status}"));
    }

    println!("DHAT profile written to {}", out_path.display());
    println!(
        "Open https://nnethercote.github.io/dh_view/dh_view.html and load {}",
        out_path.display()
    );
    Ok(())
}

fn resolve_worker_timeout() -> Result<Duration, String> {
    match env::var("BENCH_WORKER_TIMEOUT_SECS") {
        Err(env::VarError::NotPresent) => Ok(Duration::from_secs(DEFAULT_WORKER_TIMEOUT_SECS)),
        Err(env::VarError::NotUnicode(_)) => {
            Err("BENCH_WORKER_TIMEOUT_SECS contains non-UTF-8 data".to_owned())
        }
        Ok(raw) if raw.trim().is_empty() => Ok(Duration::from_secs(DEFAULT_WORKER_TIMEOUT_SECS)),
        Ok(raw) => {
            let secs: u64 = raw
                .trim()
                .parse()
                .map_err(|err| format!("invalid BENCH_WORKER_TIMEOUT_SECS={raw:?}: {err}"))?;
            if secs == 0 || secs > MAX_WORKER_TIMEOUT_SECS {
                return Err(format!(
                    "BENCH_WORKER_TIMEOUT_SECS must be in 1..={MAX_WORKER_TIMEOUT_SECS} (got \
                     {secs})"
                ));
            }
            Ok(Duration::from_secs(secs))
        }
    }
}
