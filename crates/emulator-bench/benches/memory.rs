#![allow(unused_crate_dependencies)]

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

use std::{
    collections::BTreeMap,
    env,
    fs::{self, OpenOptions},
    io::{ErrorKind, Write},
    path::Path,
    process::{Command, ExitCode, Stdio},
    time::Duration,
};

use clap::CommandFactory;
use emulator_bench::{
    bench_tmp_dir,
    catalog::{DhatScope, ScaleMode, SuiteFilter, find_scenario, scenarios_for_suite},
    cli::{MemoryCli, MemoryCommand, parse_memory_cli},
    fixtures::{bench_root_ref, pre_intern_ids},
    report::MemoryMetrics,
    suites,
};
use emulator_database::{FirestoreConfig, FirestoreProject};

const DEFAULT_WORKER_TIMEOUT_SECS: u64 = 180;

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

    assert!(
        !cfg!(debug_assertions),
        "benches/memory must run without debug assertions (use `cargo bench`)"
    );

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

fn run_worker(
    scenario_id: &str,
    quick: bool,
    dhat_json: Option<&Path>,
    leak: bool,
) -> Result<(), String> {
    let desc = find_scenario(scenario_id).ok_or_else(|| {
        format!(
            "unknown scenario ID '{scenario_id}'; run `just bench-list` to list all 21 canonical \
             IDs"
        )
    })?;
    let mode = if quick {
        ScaleMode::Quick
    } else {
        ScaleMode::Balanced
    };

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

        if let Some(json_path) = dhat_json {
            if let Some(parent) = json_path.parent()
                && !parent.as_os_str().is_empty()
            {
                fs::create_dir_all(parent).map_err(|err| {
                    format!(
                        "failed to create DHAT output directory {}: {err}",
                        parent.display()
                    )
                })?;
            }

            match desc.dhat_scope {
                DhatScope::Retention => {
                    let profiler = dhat::Profiler::builder().file_name(json_path).build();
                    let mut state = suites::seed(desc.key, project, mode).await?;
                    let _stats = suites::run_measured(desc.key, project, mode, &mut state).await?;
                    if leak {
                        suites::teardown(desc.key, project, state).await?;
                        drop(profiler);
                    } else {
                        drop(state);
                        drop(profiler);
                        project.clear_database(&root).await;
                    }
                }
                DhatScope::Peak => {
                    let mut state = suites::seed(desc.key, project, mode).await?;
                    let profiler = dhat::Profiler::builder().file_name(json_path).build();
                    let _stats = suites::run_measured(desc.key, project, mode, &mut state).await?;
                    if leak {
                        suites::teardown(desc.key, project, state).await?;
                        drop(profiler);
                    } else {
                        drop(profiler);
                        suites::teardown(desc.key, project, state).await?;
                    }
                }
            }

            drop(interned);
            return Ok(());
        }

        let metrics = match desc.dhat_scope {
            DhatScope::Retention => {
                let profiler = dhat::Profiler::builder().testing().build();
                let mut state = suites::seed(desc.key, project, mode).await?;
                let stats = suites::run_measured(desc.key, project, mode, &mut state).await?;
                drop(state);
                let live = dhat::HeapStats::get();
                project.clear_database(&root).await;
                let post_clear = dhat::HeapStats::get();
                drop(profiler);

                let retained =
                    (live.curr_bytes as u64).saturating_sub(post_clear.curr_bytes as u64);
                if let Some(min_expected) = suites::expected_min_retained_blob_bytes(desc.key, mode)
                    && retained < min_expected
                {
                    return Err(format!(
                        "{}: retained_bytes ({retained}) fell below expected blob floor \
                         ({min_expected})",
                        desc.canonical_id
                    ));
                }

                MemoryMetrics {
                    retained_bytes:  Some(retained),
                    residual_bytes:  post_clear.curr_bytes as u64,
                    peak_bytes:      live.max_bytes as u64,
                    alloc_bytes:     live.total_bytes,
                    alloc_blocks:    live.total_blocks,
                    aborted_retries: stats.aborted_retries,
                }
            }
            DhatScope::Peak => {
                let mut state = suites::seed(desc.key, project, mode).await?;
                let profiler = dhat::Profiler::builder().testing().build();
                let stats = suites::run_measured(desc.key, project, mode, &mut state).await?;
                let live = dhat::HeapStats::get();
                suites::teardown(desc.key, project, state).await?;
                let post_clear = dhat::HeapStats::get();
                drop(profiler);

                MemoryMetrics {
                    retained_bytes:  None,
                    residual_bytes:  post_clear.curr_bytes as u64,
                    peak_bytes:      live.max_bytes as u64,
                    alloc_bytes:     live.total_bytes,
                    alloc_blocks:    live.total_blocks,
                    aborted_retries: stats.aborted_retries,
                }
            }
        };

        drop(interned);
        let line = serde_json::to_string(&metrics)
            .map_err(|err| format!("failed to serialize MemoryMetrics: {err}"))?;
        println!("{line}");
        Ok(())
    })
}

fn run_suite(out: &Path, suite: Option<SuiteFilter>, quick: bool) -> Result<(), String> {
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
                        "DHAT worker for '{}' timed out after {}s",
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
    let desc = find_scenario(scenario_id).ok_or_else(|| {
        format!(
            "unknown scenario ID '{scenario_id}'; run `just bench-list` to list all 21 canonical \
             IDs"
        )
    })?;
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
        Ok(raw) if !raw.trim().is_empty() => {
            let secs: u64 = raw
                .trim()
                .parse()
                .map_err(|err| format!("invalid BENCH_WORKER_TIMEOUT_SECS={raw:?}: {err}"))?;
            if secs == 0 {
                return Err("BENCH_WORKER_TIMEOUT_SECS must be > 0".to_owned());
            }
            Ok(Duration::from_secs(secs))
        }
        _ => Ok(Duration::from_secs(DEFAULT_WORKER_TIMEOUT_SECS)),
    }
}

fn write_json_atomic(path: &Path, value: &BTreeMap<String, MemoryMetrics>) -> Result<(), String> {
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

    let file_stem = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("memory-run.json");
    let mut opened = None;
    for seq in 0..64 {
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
                    "failed to create temp memory JSON {}: {err}",
                    candidate.display()
                ));
            }
        }
    }
    let (tmp_path, mut file) = opened.ok_or_else(|| {
        format!(
            "failed to allocate temp memory JSON in {}",
            parent.display()
        )
    })?;

    let encoded = serde_json::to_vec_pretty(value)
        .map_err(|err| format!("failed to serialize MemoryMetrics map: {err}"))?;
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
            "failed to write memory summary to {}: {err}",
            path.display()
        ));
    }
    Ok(())
}
