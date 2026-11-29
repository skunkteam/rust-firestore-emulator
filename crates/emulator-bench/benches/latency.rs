//! Criterion wall-clock latency benchmark harness (`harness = false`).

#![allow(unused_crate_dependencies)]

#[cfg(target_os = "linux")]
#[global_allocator]
static GLOBAL_ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::{
    cell::RefCell,
    collections::BTreeMap,
    env, fs,
    path::Path,
    process::ExitCode,
    rc::Rc,
    time::{Duration, Instant},
};

use criterion::{Criterion, SamplingMode};
use emulator_bench::{
    bench_quick_from_env,
    catalog::{SamplingStrategy, ScaleMode, SuiteFilter, scenarios_for_suite},
    criterion_home,
    fixtures::bench_root_ref,
    report::write_json_atomic,
    suites,
};
use emulator_database::{FirestoreConfig, FirestoreProject};

type Suite5CallLog = Rc<RefCell<BTreeMap<String, Vec<(u64, u64)>>>>;

fn leak_project(enterprise: bool) -> &'static FirestoreProject {
    Box::leak(Box::new(FirestoreProject::new(FirestoreConfig {
        long_contention_timeout: false,
        default_enterprise: enterprise,
        ..Default::default()
    })))
}

fn persist_suite5_retries(
    crit_home: &Path,
    calls: &BTreeMap<String, Vec<(u64, u64)>>,
    sample_size: usize,
) -> Result<(), String> {
    if calls.is_empty() || env::args_os().any(|arg| arg == "--test") {
        return Ok(());
    }

    let expected_iters = u64::try_from(sample_size)
        .map_err(|_| format!("sample_size ({sample_size}) exceeds u64::MAX"))?;
    let path = crit_home.join("suite5-retries.json");
    let mut merged: BTreeMap<String, u64> = if path.exists() {
        let bytes =
            fs::read(&path).map_err(|err| format!("failed to read {}: {err}", path.display()))?;
        serde_json::from_slice(&bytes)
            .map_err(|err| format!("failed to parse {}: {err}", path.display()))?
    } else {
        BTreeMap::new()
    };

    for (canonical_id, entries) in calls {
        if entries.len() < sample_size {
            return Err(format!(
                "{canonical_id}: expected at least {sample_size} iter_custom calls, got {}",
                entries.len()
            ));
        }
        let window = &entries[entries.len() - sample_size..];
        let total_iters: u64 = window.iter().map(|&(_, iters)| iters).sum();
        if total_iters != expected_iters {
            return Err(format!(
                "{canonical_id}: expected iters_per_sample == 1 ({sample_size} iterations across \
                 {sample_size} samples), got {total_iters}"
            ));
        }
        let measured_retries: u64 = window.iter().map(|&(retries, _)| retries).sum();
        merged.insert(canonical_id.clone(), measured_retries);
    }

    write_json_atomic(&path, &merged)
}

fn main() -> ExitCode {
    let crit_home = criterion_home();
    let quick = match bench_quick_from_env() {
        Ok(quick) => quick,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };
    let mode = ScaleMode::from_quick(quick);

    let standard_project = leak_project(false);
    let enterprise_project = leak_project(true);
    let root = bench_root_ref();

    let single_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build current_thread Tokio runtime");
    let multi_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("failed to build multi_thread Tokio runtime");

    let suite5_calls: Suite5CallLog = Rc::new(RefCell::new(BTreeMap::new()));
    let iter_custom_sample_size = if quick { 10 } else { 20 };

    let mut criterion = Criterion::default()
        .output_directory(&crit_home)
        .configure_from_args();

    for suite in SuiteFilter::ALL {
        let rt = match suite {
            SuiteFilter::Mvcc | SuiteFilter::Vectors | SuiteFilter::Queries => &single_rt,
            SuiteFilter::Listeners | SuiteFilter::MultiService => &multi_rt,
        };
        let mut group = criterion.benchmark_group(suite.as_str());

        for desc in scenarios_for_suite(Some(suite)) {
            let project = if desc.edition.is_enterprise() {
                enterprise_project
            } else {
                standard_project
            };
            let bench_id = desc.criterion_id();

            match desc.sampling {
                SamplingStrategy::Iter => {
                    let (sampling_mode, balanced_measure_secs) = match suite {
                        SuiteFilter::Vectors | SuiteFilter::Queries => (SamplingMode::Flat, 3),
                        SuiteFilter::Mvcc | SuiteFilter::Listeners | SuiteFilter::MultiService => {
                            (SamplingMode::Auto, 5)
                        }
                    };
                    group.sampling_mode(sampling_mode);
                    group.sample_size(if quick { 10 } else { 50 });
                    group.warm_up_time(if quick {
                        Duration::from_millis(200)
                    } else {
                        Duration::from_secs(1)
                    });
                    group.measurement_time(if quick {
                        Duration::from_secs(1)
                    } else {
                        Duration::from_secs(balanced_measure_secs)
                    });

                    let root = root.clone();
                    group.bench_function(bench_id, |b| {
                        rt.block_on(project.clear_database(&root));
                        let mut state = rt
                            .block_on(suites::seed(desc.key, project, mode))
                            .expect("seed failed");
                        b.iter(|| {
                            rt.block_on(suites::run_measured(desc.key, mode, &mut state))
                                .expect("run_measured failed")
                        });
                        rt.block_on(suites::teardown(project, state))
                            .expect("teardown failed");
                    });
                }
                SamplingStrategy::IterCustomFlat => {
                    group.sampling_mode(SamplingMode::Flat);
                    group.sample_size(iter_custom_sample_size);
                    group.warm_up_time(Duration::from_millis(1));
                    group.measurement_time(Duration::from_millis(1));

                    let root = root.clone();
                    let calls_map = Rc::clone(&suite5_calls);
                    group.bench_function(bench_id, |b| {
                        b.iter_custom(|iters| {
                            rt.block_on(async {
                                let mut elapsed = Duration::ZERO;
                                let mut call_retries = 0u64;
                                let mut saw_retries = false;

                                for _ in 0..iters {
                                    project.clear_database(&root).await;
                                    let mut state = suites::seed(desc.key, project, mode)
                                        .await
                                        .expect("seed failed");
                                    let start = Instant::now();
                                    let stats = suites::run_measured(desc.key, mode, &mut state)
                                        .await
                                        .expect("run_measured failed");
                                    elapsed += start.elapsed();
                                    if let Some(retries) = stats.aborted_retries {
                                        saw_retries = true;
                                        call_retries += retries;
                                    }
                                    suites::teardown(project, state)
                                        .await
                                        .expect("teardown failed");
                                }

                                if saw_retries {
                                    calls_map
                                        .borrow_mut()
                                        .entry(desc.canonical_id.to_owned())
                                        .or_default()
                                        .push((call_retries, iters));
                                }
                                elapsed
                            })
                        });
                    });
                }
            }
        }

        group.finish();
    }

    criterion.final_summary();

    if let Err(err) =
        persist_suite5_retries(&crit_home, &suite5_calls.borrow(), iter_custom_sample_size)
    {
        eprintln!("error: {err}");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}
