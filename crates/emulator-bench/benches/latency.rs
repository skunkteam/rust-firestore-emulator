#![allow(unused_crate_dependencies)]

#[cfg(target_os = "linux")]
#[global_allocator]
static GLOBAL_ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use std::{
    cell::RefCell,
    collections::BTreeMap,
    env, fs,
    path::{Path, PathBuf},
    rc::Rc,
    time::{Duration, Instant},
};

use criterion::{Criterion, SamplingMode};
use emulator_bench::{
    bench_tmp_dir,
    catalog::{SamplingStrategy, ScaleMode, SuiteFilter, scenarios_for_suite},
    fixtures::bench_root_ref,
    suites,
};
use emulator_database::{FirestoreConfig, FirestoreProject};

fn resolve_criterion_home() -> PathBuf {
    env::var_os("CRITERION_HOME")
        .filter(|val| !val.is_empty())
        .map_or_else(|| bench_tmp_dir().join("criterion"), PathBuf::from)
}

fn leak_project(enterprise: bool) -> &'static FirestoreProject {
    Box::leak(Box::new(FirestoreProject::new(FirestoreConfig {
        long_contention_timeout: false,
        default_enterprise: enterprise,
        ..Default::default()
    })))
}

fn persist_suite5_retries(
    criterion_home: &Path,
    retries: &BTreeMap<String, u64>,
) -> Result<(), String> {
    if retries.is_empty() {
        return Ok(());
    }
    fs::create_dir_all(criterion_home).map_err(|err| {
        format!(
            "failed to create criterion home {}: {err}",
            criterion_home.display()
        )
    })?;
    let path = criterion_home.join("suite5-retries.json");
    let json = serde_json::to_vec_pretty(retries)
        .map_err(|err| format!("failed to serialize suite5-retries.json: {err}"))?;
    fs::write(&path, json).map_err(|err| format!("failed to write {}: {err}", path.display()))
}

fn main() {
    let criterion_home = resolve_criterion_home();
    let quick = env::var_os("BENCH_QUICK").is_some_and(|val| val == "1");
    let mode = if quick {
        ScaleMode::Quick
    } else {
        ScaleMode::Balanced
    };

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

    let suite5_retries: Rc<RefCell<BTreeMap<String, u64>>> = Rc::new(RefCell::new(BTreeMap::new()));

    let mut criterion = Criterion::default()
        .output_directory(&criterion_home)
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
                            rt.block_on(suites::run_measured(desc.key, project, mode, &mut state))
                                .expect("run_measured failed")
                        });
                        rt.block_on(suites::teardown(desc.key, project, state))
                            .expect("teardown failed");
                        rt.block_on(project.clear_database(&root));
                    });
                }
                SamplingStrategy::IterCustomFlat => {
                    group.sampling_mode(SamplingMode::Flat);
                    group.sample_size(if quick { 10 } else { 20 });
                    group.warm_up_time(if quick {
                        Duration::from_millis(100)
                    } else {
                        Duration::from_millis(500)
                    });
                    group.measurement_time(if quick {
                        Duration::from_millis(100)
                    } else {
                        Duration::from_millis(200)
                    });

                    let root = root.clone();
                    let retries_map = Rc::clone(&suite5_retries);
                    group.bench_function(bench_id, |b| {
                        b.iter_custom(|iters| {
                            rt.block_on(async {
                                let mut elapsed = Duration::ZERO;
                                for _ in 0..iters {
                                    project.clear_database(&root).await;
                                    let mut state = suites::seed(desc.key, project, mode)
                                        .await
                                        .expect("seed failed");
                                    let start = Instant::now();
                                    let stats =
                                        suites::run_measured(desc.key, project, mode, &mut state)
                                            .await
                                            .expect("run_measured failed");
                                    elapsed += start.elapsed();
                                    if let Some(retries) = stats.aborted_retries {
                                        let mut map = retries_map.borrow_mut();
                                        let entry =
                                            map.entry(desc.canonical_id.to_owned()).or_insert(0);
                                        *entry += retries;
                                    }
                                    suites::teardown(desc.key, project, state)
                                        .await
                                        .expect("teardown failed");
                                }
                                project.clear_database(&root).await;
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

    if let Err(err) = persist_suite5_retries(&criterion_home, &suite5_retries.borrow()) {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}
