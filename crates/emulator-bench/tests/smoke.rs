#![allow(unused_crate_dependencies)]

use std::{
    collections::HashSet,
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

use emulator_bench::{
    bench_tmp_dir,
    catalog::{
        DhatScope, Edition, SCENARIOS, ScaleMode, ScenarioKey, SuiteFilter, all_scenarios,
        find_scenario, scenarios_for_suite,
    },
    cli::parse_memory_cli_from,
    report::{
        BaselineSnapshot, LatencyMetrics, LatencyVerdict, MemoryMetrics, Provenance,
        RESIDUAL_WARN_THRESHOLD_BYTES, SCHEMA_VERSION, ScenarioRecord, classify_latency_verdict,
        default_latency_allocator, load_criterion_metrics, load_memory_metrics, read_snapshot,
        render_comparison_markdown, validate_baseline_name, write_snapshot_atomic,
    },
    suites::{expected_min_retained_blob_bytes, verify_smoke_scenario},
};
use emulator_database::{FirestoreConfig, FirestoreProject};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct ScratchDir {
    path: PathBuf,
}

impl ScratchDir {
    fn new(prefix: &str) -> Self {
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = bench_tmp_dir()
            .join("smoke-tests")
            .join(format!("{prefix}-{}-{seq}", std::process::id()));
        fs::create_dir_all(&path).expect("create scratch test directory");
        Self { path }
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        if self.path.exists() {
            drop(fs::remove_dir_all(&self.path));
        }
    }
}

fn isolated_project(edition: Edition) -> &'static FirestoreProject {
    Box::leak(Box::new(FirestoreProject::new(FirestoreConfig {
        long_contention_timeout: false,
        default_enterprise: edition.is_enterprise(),
        ..Default::default()
    })))
}

async fn run_smoke(key: ScenarioKey, edition: Edition) {
    let project = isolated_project(edition);
    verify_smoke_scenario(key, project)
        .await
        .unwrap_or_else(|err| panic!("{key:?} smoke check failed: {err}"));
}

#[tokio::test]
async fn smoke_01_mvcc_partial_update_untouched() {
    run_smoke(ScenarioKey::MvccPartialUpdateUntouched, Edition::Standard).await;
}

#[tokio::test]
async fn smoke_02_mvcc_mutated_bytes_950k() {
    run_smoke(ScenarioKey::MvccMutatedBytes950k, Edition::Standard).await;
}

#[tokio::test]
async fn smoke_03_mvcc_point_get_latest() {
    run_smoke(ScenarioKey::MvccPointGetLatest, Edition::Standard).await;
}

#[tokio::test]
async fn smoke_04_mvcc_point_get_read_time() {
    run_smoke(ScenarioKey::MvccPointGetReadTime, Edition::Standard).await;
}

#[tokio::test]
async fn smoke_05_vectors_storage_partial_update() {
    run_smoke(ScenarioKey::VectorsStoragePartialUpdate, Edition::Standard).await;
}

#[tokio::test]
async fn smoke_06_vectors_find_nearest_cosine_standard() {
    run_smoke(
        ScenarioKey::VectorsFindNearestCosineStandard,
        Edition::Standard,
    )
    .await;
}

#[tokio::test]
async fn smoke_07_vectors_find_nearest_cosine_enterprise() {
    run_smoke(
        ScenarioKey::VectorsFindNearestCosineEnterprise,
        Edition::Enterprise,
    )
    .await;
}

#[tokio::test]
async fn smoke_08_vectors_find_nearest_euclidean_prefilter() {
    run_smoke(
        ScenarioKey::VectorsFindNearestEuclideanPrefilter,
        Edition::Standard,
    )
    .await;
}

#[tokio::test]
async fn smoke_09_vectors_find_nearest_dot_product() {
    run_smoke(ScenarioKey::VectorsFindNearestDotProduct, Edition::Standard).await;
}

#[tokio::test]
async fn smoke_10_vectors_find_nearest_pipeline() {
    run_smoke(ScenarioKey::VectorsFindNearestPipeline, Edition::Enterprise).await;
}

#[tokio::test]
async fn smoke_11_queries_structured_full() {
    run_smoke(ScenarioKey::QueriesStructuredFull, Edition::Standard).await;
}

#[tokio::test]
async fn smoke_12_queries_structured_projected() {
    run_smoke(ScenarioKey::QueriesStructuredProjected, Edition::Standard).await;
}

#[tokio::test]
async fn smoke_13_queries_all_descendants() {
    run_smoke(ScenarioKey::QueriesAllDescendants, Edition::Standard).await;
}

#[tokio::test]
async fn smoke_14_queries_aggregation_standard() {
    run_smoke(ScenarioKey::QueriesAggregationStandard, Edition::Standard).await;
}

#[tokio::test]
async fn smoke_15_queries_aggregation_enterprise() {
    run_smoke(
        ScenarioKey::QueriesAggregationEnterprise,
        Edition::Enterprise,
    )
    .await;
}

#[tokio::test]
async fn smoke_16_queries_pipeline_filter_sort_limit() {
    run_smoke(
        ScenarioKey::QueriesPipelineFilterSortLimit,
        Edition::Enterprise,
    )
    .await;
}

#[tokio::test]
async fn smoke_17_listeners_many_listeners_few_docs() {
    run_smoke(
        ScenarioKey::ListenersManyListenersFewDocs,
        Edition::Standard,
    )
    .await;
}

#[tokio::test]
async fn smoke_18_listeners_few_listeners_many_docs_enter_leave() {
    run_smoke(
        ScenarioKey::ListenersFewListenersManyDocsEnterLeave,
        Edition::Standard,
    )
    .await;
}

#[tokio::test]
async fn smoke_19_listeners_few_listeners_many_docs_ordered_reset() {
    run_smoke(
        ScenarioKey::ListenersFewListenersManyDocsOrderedReset,
        Edition::Standard,
    )
    .await;
}

#[tokio::test]
async fn smoke_20_multi_service_simulated_stack_standard() {
    run_smoke(
        ScenarioKey::MultiServiceSimulatedStackStandard,
        Edition::Standard,
    )
    .await;
}

#[tokio::test]
async fn smoke_21_multi_service_simulated_stack_enterprise() {
    run_smoke(
        ScenarioKey::MultiServiceSimulatedStackEnterprise,
        Edition::Enterprise,
    )
    .await;
}

#[test]
fn catalog_invariants_and_mappings() {
    let scenarios = all_scenarios();
    assert_eq!(scenarios.len(), 21);

    let mut canonical_ids = HashSet::new();
    let mut criterion_pairs = HashSet::new();
    for desc in scenarios {
        assert!(canonical_ids.insert(desc.canonical_id));
        assert!(criterion_pairs.insert((desc.criterion_group(), desc.criterion_id())));
        assert_eq!(desc.canonical_id.split('/').count(), 3);
        assert_eq!(desc.sanitized_id(), desc.canonical_id.replace('/', "__"));
        assert_eq!(find_scenario(desc.canonical_id), Some(desc));
    }
    assert!(find_scenario("nonexistent/scenario/standard").is_none());

    assert_eq!(scenarios_for_suite(None).len(), 21);
    assert_eq!(scenarios_for_suite(Some(SuiteFilter::Mvcc)).len(), 4);
    assert_eq!(scenarios_for_suite(Some(SuiteFilter::Vectors)).len(), 6);
    assert_eq!(scenarios_for_suite(Some(SuiteFilter::Queries)).len(), 6);
    assert_eq!(scenarios_for_suite(Some(SuiteFilter::Listeners)).len(), 3);
    assert_eq!(
        scenarios_for_suite(Some(SuiteFilter::MultiService)).len(),
        2
    );

    assert_eq!(
        SCENARIOS[0].denominator(ScaleMode::Balanced),
        "per 100×100 run"
    );
    assert_eq!(SCENARIOS[0].denominator(ScaleMode::Quick), "per 20×20 run");
    assert_ne!(
        SCENARIOS[0].params(ScaleMode::Balanced),
        SCENARIOS[0].params(ScaleMode::Quick)
    );

    assert_eq!(
        expected_min_retained_blob_bytes(ScenarioKey::MvccMutatedBytes950k, ScaleMode::Balanced),
        Some((10 * 10 * 950 * 1024) as u64)
    );
    assert_eq!(
        expected_min_retained_blob_bytes(ScenarioKey::MvccMutatedBytes950k, ScaleMode::Quick),
        Some((4 * 4 * 950 * 1024) as u64)
    );
    assert_eq!(
        expected_min_retained_blob_bytes(ScenarioKey::MvccMutatedBytes950k, ScaleMode::Smoke),
        Some((2 * 2 * 64 * 1024) as u64)
    );
    assert_eq!(
        expected_min_retained_blob_bytes(ScenarioKey::MvccPartialUpdateUntouched, ScaleMode::Smoke),
        None
    );
}

#[test]
fn cli_memory_strips_cargo_bench_flag() {
    let bare = parse_memory_cli_from(["memory", "--bench"]).expect("bare memory --bench parses");
    assert!(bare.command.is_none());

    let worker = parse_memory_cli_from([
        "memory",
        "--bench",
        "worker",
        "mvcc/partial_update_untouched/standard",
        "--quick",
    ])
    .expect("worker command parses");
    assert!(worker.command.is_some());
}

#[test]
fn report_baseline_name_validation() {
    assert!(validate_baseline_name("before").is_ok());
    assert!(validate_baseline_name("v1.2_rc-3").is_ok());
    for bad in [
        "", "..", "../bad", "feat/bad", ".hidden", "bad name", "a..b",
    ] {
        assert!(
            validate_baseline_name(bad).is_err(),
            "expected '{bad}' to be rejected"
        );
    }
}

#[test]
fn report_snapshot_roundtrip_and_errors() {
    let dir = ScratchDir::new("snapshot");
    let snap_path = dir.path.join("snap.json");
    let snapshot = sample_snapshot("base", SuiteFilter::ALL.to_vec(), false, 1024, 100.0);

    write_snapshot_atomic(&snap_path, &snapshot).expect("write snapshot");
    let loaded = read_snapshot(&snap_path).expect("read snapshot");
    assert_eq!(loaded, snapshot);

    let missing_err = read_snapshot(&dir.path.join("missing.json")).unwrap_err();
    assert!(missing_err.contains("missing baseline snapshot"));

    let bad_schema = serde_json::json!({
        "schema_version": SCHEMA_VERSION + 1,
        "provenance": snapshot.provenance,
        "scenarios": snapshot.scenarios,
    });
    let bad_path = dir.path.join("bad_schema.json");
    fs::write(&bad_path, serde_json::to_vec(&bad_schema).unwrap()).unwrap();
    let schema_err = read_snapshot(&bad_path).unwrap_err();
    assert!(schema_err.contains("unsupported baseline schema_version"));
}

#[test]
fn report_criterion_and_memory_loaders() {
    let dir = ScratchDir::new("loaders");
    let crit_home = dir.path.join("criterion");
    let desc = &SCENARIOS[19]; // MultiServiceSimulatedStackStandard
    let est_path = crit_home.join(desc.estimates_rel_path());
    fs::create_dir_all(est_path.parent().unwrap()).unwrap();
    fs::write(
        &est_path,
        r#"{
            "mean": { "confidence_interval": { "lower_bound": 95.0, "upper_bound": 105.0 }, "point_estimate": 100.0 },
            "median": { "confidence_interval": { "lower_bound": 90.0, "upper_bound": 110.0 }, "point_estimate": 98.5 }
        }"#,
    )
    .unwrap();
    fs::write(
        crit_home.join("suite5-retries.json"),
        r#"{"multi_service/simulated_stack/standard": 3}"#,
    )
    .unwrap();

    let metrics = load_criterion_metrics(&crit_home, &[desc]).expect("load criterion estimates");
    let m = metrics.get(desc.canonical_id).expect("scenario present");
    assert_eq!(m.median_ns, 98.5);
    assert_eq!(m.ci_low_ns, 90.0);
    assert_eq!(m.ci_high_ns, 110.0);
    assert_eq!(m.mean_ns, 100.0);
    assert_eq!(m.aborted_retries, Some(3));

    let missing_err = load_criterion_metrics(&crit_home, &[&SCENARIOS[0]]).unwrap_err();
    assert!(missing_err.contains("missing Criterion estimates.json"));

    let mem_path = dir.path.join("memory.json");
    let mem_err = load_memory_metrics(&mem_path).unwrap_err();
    assert!(mem_err.contains("missing DHAT memory metrics"));
}

#[test]
fn report_latency_verdict_boundaries() {
    let base = LatencyMetrics {
        median_ns: 100.0,
        ci_low_ns: 98.0,
        ci_high_ns: 102.0,
        mean_ns: 100.0,
        aborted_retries: None,
    };

    // Closed-interval boundary overlap (head.ci_low_ns == base.ci_high_ns) -> ~noise.
    let touch_ci = LatencyMetrics {
        median_ns: 120.0,
        ci_low_ns: 102.0,
        ci_high_ns: 125.0,
        mean_ns: 120.0,
        aborted_retries: None,
    };
    assert_eq!(
        classify_latency_verdict(&base, &touch_ci),
        LatencyVerdict::Noise
    );

    // Non-overlapping CI, but |delta%| < 5.0% -> ~noise.
    let small_delta = LatencyMetrics {
        median_ns: 104.9,
        ci_low_ns: 103.0,
        ci_high_ns: 106.0,
        mean_ns: 104.9,
        aborted_retries: None,
    };
    assert_eq!(
        classify_latency_verdict(&base, &small_delta),
        LatencyVerdict::Noise
    );

    // >= 5.0% faster and disjoint CI -> faster.
    let faster = LatencyMetrics {
        median_ns: 94.9,
        ci_low_ns: 93.0,
        ci_high_ns: 96.0,
        mean_ns: 94.9,
        aborted_retries: None,
    };
    assert_eq!(
        classify_latency_verdict(&base, &faster),
        LatencyVerdict::Faster
    );

    // >= 5.0% slower and disjoint CI -> slower.
    let slower = LatencyMetrics {
        median_ns: 105.1,
        ci_low_ns: 103.0,
        ci_high_ns: 107.0,
        mean_ns: 105.1,
        aborted_retries: None,
    };
    assert_eq!(
        classify_latency_verdict(&base, &slower),
        LatencyVerdict::Slower
    );

    // Zero median guard -> ~noise.
    let zero = LatencyMetrics {
        median_ns: 0.0,
        ci_low_ns: 0.0,
        ci_high_ns: 0.0,
        mean_ns: 0.0,
        aborted_retries: None,
    };
    assert_eq!(
        classify_latency_verdict(&zero, &slower),
        LatencyVerdict::Noise
    );
}

#[test]
fn report_markdown_warnings_and_formatting() {
    let base = sample_snapshot("before", vec![SuiteFilter::Mvcc], false, 0, 100.0);
    let mut head = sample_snapshot(
        "after",
        vec![SuiteFilter::Mvcc, SuiteFilter::Vectors],
        true,
        RESIDUAL_WARN_THRESHOLD_BYTES + 1,
        80.0,
    );
    head.provenance.os = "other-os".to_owned();
    // Set Scenario #1 churn 0 -> 0 (0.0%) and #3 churn 0 -> 1024 (n/a).
    head.scenarios[0].memory = Some(MemoryMetrics {
        retained_bytes:  Some(1024),
        residual_bytes:  RESIDUAL_WARN_THRESHOLD_BYTES + 1,
        peak_bytes:      2048,
        alloc_bytes:     0,
        alloc_blocks:    0,
        aborted_retries: None,
    });
    head.scenarios[1].memory = Some(MemoryMetrics {
        retained_bytes:  None,
        residual_bytes:  0,
        peak_bytes:      4096,
        alloc_bytes:     1024,
        alloc_blocks:    4,
        aborted_retries: None,
    });

    let md = render_comparison_markdown(&base, &head, None);
    assert!(md.contains("> [!WARNING]"));
    assert!(md.contains("Provenance mismatch (`os`)"));
    assert!(md.contains("Provenance mismatch (`quick_mode`)"));
    assert!(md.contains("Provenance mismatch (`suites_included`)"));
    assert!(md.contains("residual heap after `clear_database`"));
    assert!(md.contains("| `mvcc/partial_update_untouched/standard` | total |"));
    assert!(md.contains("0 B (0 allocs) → 0 B (0 allocs) (0.0%)"));
    assert!(md.contains("| `mvcc/point_get_latest/standard` | delta |"));
    assert!(md.contains("| — |"));
    assert!(md.contains("0 B (0 allocs) → 1.0 KiB (4 allocs) (n/a)"));
    assert!(md.contains("faster"));
    assert!(md.contains("Legend: DHAT measures logical requested heap bytes"));

    // Boundary check: exact 4,096 B residual triggers no residual warning.
    let clean_base = sample_snapshot("b1", vec![SuiteFilter::Mvcc], false, 4096, 100.0);
    let clean_head = sample_snapshot("b2", vec![SuiteFilter::Mvcc], false, 4096, 100.0);
    let clean_md = render_comparison_markdown(&clean_base, &clean_head, None);
    assert!(!clean_md.contains("> [!WARNING]"));
}

fn sample_snapshot(
    name: &str,
    suites_included: Vec<SuiteFilter>,
    quick_mode: bool,
    residual_bytes: u64,
    median_ns: f64,
) -> BaselineSnapshot {
    let mode = if quick_mode {
        ScaleMode::Quick
    } else {
        ScaleMode::Balanced
    };
    let ret_desc = &SCENARIOS[0];
    let peak_desc = &SCENARIOS[2];

    BaselineSnapshot {
        schema_version: SCHEMA_VERSION,
        provenance:     Provenance {
            name: name.to_owned(),
            timestamp_utc: "2026-11-27T00:00:00Z".to_owned(),
            git_sha: "abc1234".to_owned(),
            git_dirty: false,
            rustc_version: "rustc 1.90.0".to_owned(),
            os: std::env::consts::OS.to_owned(),
            arch: std::env::consts::ARCH.to_owned(),
            cargo_profile: "bench".to_owned(),
            latency_allocator: Some(default_latency_allocator().to_owned()),
            quick_mode,
            suites_included,
            long_contention_timeout: true,
        },
        scenarios:      vec![
            ScenarioRecord {
                canonical_id: ret_desc.canonical_id.to_owned(),
                dhat_scope: DhatScope::Retention,
                denominator: ret_desc.denominator(mode),
                params: ret_desc.params(mode),
                latency: Some(LatencyMetrics {
                    median_ns,
                    ci_low_ns: median_ns - 1.0,
                    ci_high_ns: median_ns + 1.0,
                    mean_ns: median_ns,
                    aborted_retries: None,
                }),
                memory: Some(MemoryMetrics {
                    retained_bytes: Some(1024),
                    residual_bytes,
                    peak_bytes: 2048,
                    alloc_bytes: 0,
                    alloc_blocks: 0,
                    aborted_retries: None,
                }),
            },
            ScenarioRecord {
                canonical_id: peak_desc.canonical_id.to_owned(),
                dhat_scope: DhatScope::Peak,
                denominator: peak_desc.denominator(mode),
                params: peak_desc.params(mode),
                latency: Some(LatencyMetrics {
                    median_ns,
                    ci_low_ns: median_ns - 1.0,
                    ci_high_ns: median_ns + 1.0,
                    mean_ns: median_ns,
                    aborted_retries: None,
                }),
                memory: Some(MemoryMetrics {
                    retained_bytes: None,
                    residual_bytes,
                    peak_bytes: 2048,
                    alloc_bytes: 0,
                    alloc_blocks: 0,
                    aborted_retries: None,
                }),
            },
        ],
    }
}
