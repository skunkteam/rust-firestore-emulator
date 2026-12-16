//! Smoke integration tests verifying all 28 scenarios, catalog invariants, `wire` gRPC
//! framing/stream handling, `report` safety/rendering, CLI parsing, transaction retry recovery,
//! and `.cargo/mutants.toml` workspace package sync.

#![allow(unused_crate_dependencies)]

use std::{
    collections::HashSet,
    convert::Infallible,
    env, fs,
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use clap::CommandFactory;
use emulator_bench::{
    bench_quick_from_env, bench_tmp_dir,
    catalog::{
        DhatScope, Edition, ScaleMode, ScenarioKey, ScenarioScale, SuiteFilter, all_scenarios,
        find_scenario, require_scenario, scenarios_for_suite,
    },
    cli::{BenchReportCli, BenchReportCommand, MemoryCli, MemoryCommand, parse_memory_cli_from},
    fixtures::{bench_root_ref, pre_intern_ids},
    report::{
        BaselineSnapshot, LatencyMetrics, LatencyVerdict, MAX_BASELINE_NAME_LEN, MemoryMetrics,
        Provenance, RESIDUAL_WARN_THRESHOLD_BYTES, SCHEMA_VERSION, ScenarioRecord,
        classify_latency_verdict, default_latency_allocator, load_criterion_metrics,
        load_memory_metrics, read_snapshot, render_comparison_markdown, validate_baseline_name,
        write_json_atomic, write_snapshot_atomic,
    },
    suites::{expected_min_retained_blob_bytes, verify_smoke_scenario},
    wire::{
        RawRequest, encode_grpc_frame, invoke_raw, invoke_raw_decode, invoke_raw_decode_stream,
        open_raw_listen,
    },
};
use emulator_database::{
    FirestoreConfig, FirestoreProject,
    reference::{CollectionRef, DocumentRef},
};
use googleapis::{
    fields,
    google::{
        firestore::v1::{
            BeginTransactionRequest, BeginTransactionResponse, CommitRequest, CommitResponse,
            Document, DocumentMask, GetDocumentRequest, ListenResponse, TargetChange,
            TransactionOptions, Value, Write, get_document_request, listen_response,
            target_change::TargetChangeType,
            transaction_options::{self, ReadWrite},
            write,
        },
        protobuf::Timestamp,
        rpc::Status as RpcStatus,
    },
};
use http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
use http_body::Frame;
use http_body_util::StreamBody;
use prost::Message;
use serde::Serialize;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Status, body::Body};
use tower::service_fn;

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

async fn run_smoke(key: ScenarioKey) {
    let project = isolated_project(key.descriptor().edition);
    verify_smoke_scenario(key, project)
        .await
        .unwrap_or_else(|err| panic!("{key:?} smoke check failed: {err}"));
}

#[tokio::test]
async fn smoke_01_mvcc_partial_update_untouched() {
    run_smoke(ScenarioKey::MvccPartialUpdateUntouched).await;
}

#[tokio::test]
async fn smoke_02_mvcc_mutated_bytes_950k() {
    run_smoke(ScenarioKey::MvccMutatedBytes950k).await;
}

#[tokio::test]
async fn smoke_03_mvcc_point_get_latest() {
    run_smoke(ScenarioKey::MvccPointGetLatest).await;
}

#[tokio::test]
async fn smoke_04_mvcc_point_get_read_time() {
    run_smoke(ScenarioKey::MvccPointGetReadTime).await;
}

#[tokio::test]
async fn smoke_05_vectors_storage_partial_update() {
    run_smoke(ScenarioKey::VectorsStoragePartialUpdate).await;
}

#[tokio::test]
async fn smoke_06_vectors_find_nearest_cosine_standard() {
    run_smoke(ScenarioKey::VectorsFindNearestCosineStandard).await;
}

#[tokio::test]
async fn smoke_07_vectors_find_nearest_cosine_enterprise() {
    run_smoke(ScenarioKey::VectorsFindNearestCosineEnterprise).await;
}

#[tokio::test]
async fn smoke_08_vectors_find_nearest_euclidean_prefilter() {
    run_smoke(ScenarioKey::VectorsFindNearestEuclideanPrefilter).await;
}

#[tokio::test]
async fn smoke_09_vectors_find_nearest_dot_product() {
    run_smoke(ScenarioKey::VectorsFindNearestDotProduct).await;
}

#[tokio::test]
async fn smoke_10_vectors_find_nearest_pipeline() {
    run_smoke(ScenarioKey::VectorsFindNearestPipeline).await;
}

#[tokio::test]
async fn smoke_11_queries_structured_full() {
    run_smoke(ScenarioKey::QueriesStructuredFull).await;
}

#[tokio::test]
async fn smoke_12_queries_structured_projected() {
    run_smoke(ScenarioKey::QueriesStructuredProjected).await;
}

#[tokio::test]
async fn smoke_13_queries_all_descendants() {
    run_smoke(ScenarioKey::QueriesAllDescendants).await;
}

#[tokio::test]
async fn smoke_14_queries_aggregation_standard() {
    run_smoke(ScenarioKey::QueriesAggregationStandard).await;
}

#[tokio::test]
async fn smoke_15_queries_aggregation_enterprise() {
    run_smoke(ScenarioKey::QueriesAggregationEnterprise).await;
}

#[tokio::test]
async fn smoke_16_queries_pipeline_filter_sort_limit() {
    run_smoke(ScenarioKey::QueriesPipelineFilterSortLimit).await;
}

#[tokio::test]
async fn smoke_17_listeners_many_listeners_few_docs() {
    run_smoke(ScenarioKey::ListenersManyListenersFewDocs).await;
}

#[tokio::test]
async fn smoke_18_listeners_few_listeners_many_docs_enter_leave() {
    run_smoke(ScenarioKey::ListenersFewListenersManyDocsEnterLeave).await;
}

#[tokio::test]
async fn smoke_19_listeners_few_listeners_many_docs_ordered_reset() {
    run_smoke(ScenarioKey::ListenersFewListenersManyDocsOrderedReset).await;
}

#[tokio::test]
async fn smoke_20_multi_service_simulated_stack_standard() {
    run_smoke(ScenarioKey::MultiServiceSimulatedStackStandard).await;
}

#[tokio::test]
async fn smoke_21_multi_service_simulated_stack_enterprise() {
    run_smoke(ScenarioKey::MultiServiceSimulatedStackEnterprise).await;
}

#[tokio::test]
async fn smoke_22_mvcc_partial_update_nested_maps() {
    run_smoke(ScenarioKey::MvccPartialUpdateNestedMaps).await;
}

#[tokio::test]
async fn smoke_23_mvcc_batch_get_single() {
    run_smoke(ScenarioKey::MvccBatchGetSingle).await;
}

#[tokio::test]
async fn smoke_24_queries_high_collection_count() {
    run_smoke(ScenarioKey::QueriesHighCollectionCount).await;
}

#[tokio::test]
async fn smoke_25_listeners_cross_service_fanout() {
    run_smoke(ScenarioKey::ListenersCrossServiceFanOut).await;
}

#[tokio::test]
async fn smoke_26_mvcc_partial_update_nested_subfields() {
    run_smoke(ScenarioKey::MvccPartialUpdateNestedSubfields).await;
}

#[tokio::test]
async fn smoke_27_mvcc_set_overwrite_partial_change() {
    run_smoke(ScenarioKey::MvccSetOverwritePartialChange).await;
}

#[tokio::test]
async fn smoke_28_mvcc_single_version_nested_maps() {
    run_smoke(ScenarioKey::MvccSingleVersionNestedMaps).await;
}

#[test]
fn catalog_invariants_and_mappings() {
    let scenarios = all_scenarios();
    assert_eq!(scenarios.len(), 28);

    let mut canonical_ids = HashSet::new();
    let mut criterion_pairs = HashSet::new();
    let mut rel_paths = HashSet::new();
    for desc in scenarios {
        assert_eq!(desc.key.descriptor(), desc);
        assert!(canonical_ids.insert(desc.canonical_id));
        assert!(criterion_pairs.insert((desc.criterion_group(), desc.criterion_id())));
        assert_eq!(desc.canonical_id.split('/').count(), 3);
        assert_eq!(desc.sanitized_id(), desc.canonical_id.replace('/', "__"));
        assert_eq!(find_scenario(desc.canonical_id), Some(desc));
        assert_eq!(require_scenario(desc.canonical_id), Ok(desc));
        assert!(rel_paths.insert(desc.estimates_rel_path()));
        for mode in [ScaleMode::Balanced, ScaleMode::Quick, ScaleMode::Smoke] {
            let params = desc.params(mode);
            assert_eq!(params.edition, desc.edition);
            assert_eq!(params.dhat_scope, desc.dhat_scope);
            assert_eq!(params.quick_mode, mode.is_quick());
            assert!(!desc.denominator(mode).is_empty());
        }
    }
    assert!(find_scenario("nonexistent/scenario/standard").is_none());
    let req_err = require_scenario("nonexistent/scenario/standard").unwrap_err();
    assert!(req_err.contains("28 canonical IDs"));

    assert_eq!(scenarios_for_suite(None).len(), 28);
    assert_eq!(scenarios_for_suite(Some(SuiteFilter::Mvcc)).len(), 9);
    assert_eq!(scenarios_for_suite(Some(SuiteFilter::Vectors)).len(), 6);
    assert_eq!(scenarios_for_suite(Some(SuiteFilter::Queries)).len(), 7);
    assert_eq!(scenarios_for_suite(Some(SuiteFilter::Listeners)).len(), 4);
    assert_eq!(
        scenarios_for_suite(Some(SuiteFilter::MultiService)).len(),
        2
    );

    let mvcc_untouched = ScenarioKey::MvccPartialUpdateUntouched.descriptor();
    assert_eq!(
        mvcc_untouched.denominator(ScaleMode::Balanced),
        "per 100×100 run"
    );
    assert_eq!(
        mvcc_untouched.denominator(ScaleMode::Quick),
        "per 20×20 run"
    );
    assert_ne!(
        mvcc_untouched.params(ScaleMode::Balanced),
        mvcc_untouched.params(ScaleMode::Quick)
    );

    let mvcc_nested = ScenarioKey::MvccPartialUpdateNestedMaps.descriptor();
    assert_eq!(
        mvcc_nested.denominator(ScaleMode::Balanced),
        "per 250×16 run"
    );
    assert_eq!(mvcc_nested.denominator(ScaleMode::Quick), "per 50×8 run");
    assert_eq!(
        mvcc_nested.params(ScaleMode::Balanced).dims_or_bytes,
        Some(32)
    );

    let mvcc_subfields = ScenarioKey::MvccPartialUpdateNestedSubfields.descriptor();
    assert_eq!(
        mvcc_subfields.denominator(ScaleMode::Balanced),
        "per 100×50 run"
    );
    assert_eq!(
        mvcc_subfields.denominator(ScaleMode::Quick),
        "per 20×10 run"
    );
    assert_eq!(
        mvcc_subfields.params(ScaleMode::Balanced).dims_or_bytes,
        Some(16 * 1024)
    );

    let mvcc_set_overwrite = ScenarioKey::MvccSetOverwritePartialChange.descriptor();
    assert_eq!(
        mvcc_set_overwrite.denominator(ScaleMode::Balanced),
        "per 50×20 run"
    );
    assert_eq!(
        mvcc_set_overwrite.denominator(ScaleMode::Quick),
        "per 10×10 run"
    );
    assert_eq!(
        mvcc_set_overwrite.params(ScaleMode::Balanced).dims_or_bytes,
        Some(16 * 1024)
    );

    let mvcc_single_ver = ScenarioKey::MvccSingleVersionNestedMaps.descriptor();
    assert_eq!(
        mvcc_single_ver.denominator(ScaleMode::Balanced),
        "per 1000-doc insert"
    );
    assert_eq!(
        mvcc_single_ver.denominator(ScaleMode::Quick),
        "per 250-doc insert"
    );
    assert_eq!(
        mvcc_single_ver.denominator(ScaleMode::Smoke),
        "per 4-doc insert"
    );
    let single_ver_params = mvcc_single_ver.params(ScaleMode::Balanced);
    assert_eq!(single_ver_params.docs, Some(1000));
    assert_eq!(single_ver_params.updates_or_rounds, None);
    assert_eq!(single_ver_params.dims_or_bytes, Some(32));

    let mvcc_batch_get = ScenarioKey::MvccBatchGetSingle.descriptor();
    assert_eq!(mvcc_batch_get.denominator(ScaleMode::Balanced), "per RPC");
    assert_eq!(
        mvcc_batch_get.params(ScaleMode::Balanced),
        ScenarioKey::MvccPointGetLatest
            .descriptor()
            .params(ScaleMode::Balanced)
    );

    let high_cols = ScenarioKey::QueriesHighCollectionCount.descriptor();
    assert_eq!(high_cols.denominator(ScaleMode::Balanced), "per query");
    let high_cols_params = high_cols.params(ScaleMode::Balanced);
    assert_eq!(high_cols_params.docs, Some(840));
    assert_eq!(high_cols_params.updates_or_rounds, Some(641));
    assert_eq!(high_cols_params.limit, Some(50));

    let cross_svc = ScenarioKey::ListenersCrossServiceFanOut.descriptor();
    assert_eq!(
        cross_svc.denominator(ScaleMode::Balanced),
        "per 5-round fan-out"
    );
    assert_eq!(
        cross_svc.denominator(ScaleMode::Quick),
        "per 3-round fan-out"
    );
    let cross_svc_params = cross_svc.params(ScaleMode::Balanced);
    assert_eq!(cross_svc_params.streams, Some(36));
    assert_eq!(cross_svc_params.docs, Some(360));
    assert_eq!(cross_svc_params.updates_or_rounds, Some(5));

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
fn pre_intern_ids_covers_all_scenarios_and_modes() {
    let root = bench_root_ref();
    let interned = pre_intern_ids(&root);
    assert_eq!(interned.root(), &root);
    assert_eq!(interned.collections().len(), 720);
    assert_eq!(interned.documents().len(), 11_166);

    let col_set: HashSet<&CollectionRef> = interned.collections().iter().collect();
    let doc_set: HashSet<&DocumentRef> = interned.documents().iter().collect();
    assert_eq!(col_set.len(), 720);
    assert_eq!(doc_set.len(), 11_166);

    let assert_col_and_docs = |col: &str, count: usize, counter: bool| {
        let col_ref: CollectionRef = format!("{root}/{col}").parse().unwrap();
        assert!(col_set.contains(&col_ref), "missing collection {col_ref}");
        for idx in 0..count {
            let id = if counter {
                format!("counter_{idx:02}")
            } else {
                format!("doc_{idx:04}")
            };
            let doc_ref: DocumentRef = format!("{col_ref}/{id}").parse().unwrap();
            assert!(doc_set.contains(&doc_ref), "missing document {doc_ref}");
        }
    };

    for desc in all_scenarios() {
        for mode in [ScaleMode::Balanced, ScaleMode::Quick, ScaleMode::Smoke] {
            match (desc.key, desc.scale(mode)) {
                (
                    ScenarioKey::MvccPartialUpdateUntouched,
                    ScenarioScale::MvccWrite { docs, .. },
                ) => assert_col_and_docs("col_mvcc_untouched", docs, false),
                (
                    ScenarioKey::MvccPartialUpdateNestedMaps,
                    ScenarioScale::MvccWrite { docs, .. },
                ) => assert_col_and_docs("col_mvcc_nested_maps", docs, false),
                (
                    ScenarioKey::MvccPartialUpdateNestedSubfields,
                    ScenarioScale::MvccWrite { docs, .. },
                ) => assert_col_and_docs("col_mvcc_nested_subfields", docs, false),
                (
                    ScenarioKey::MvccSetOverwritePartialChange,
                    ScenarioScale::MvccWrite { docs, .. },
                ) => assert_col_and_docs("col_mvcc_set_overwrite", docs, false),
                (
                    ScenarioKey::MvccSingleVersionNestedMaps,
                    ScenarioScale::MvccInsert { docs, .. },
                ) => assert_col_and_docs("col_mvcc_single_version", docs, false),
                (ScenarioKey::MvccMutatedBytes950k, ScenarioScale::MvccWrite { docs, .. }) => {
                    assert_col_and_docs("col_mvcc_blobs", docs, false);
                }
                (_, ScenarioScale::MvccPointGet { docs, .. }) => {
                    assert_col_and_docs("col_mvcc_versions", docs, false);
                }
                (_, ScenarioScale::VectorWrite { docs, .. }) => {
                    assert_col_and_docs("col_vec_update", docs, false);
                }
                (
                    ScenarioKey::VectorsFindNearestEuclideanPrefilter,
                    ScenarioScale::VectorSearch { docs, .. },
                ) => assert_col_and_docs("col_vec_768", docs, false),
                (_, ScenarioScale::VectorSearch { docs, .. }) => {
                    assert_col_and_docs("col_vec_1536", docs, false);
                }
                (
                    _,
                    ScenarioScale::FlatQuery { docs, .. } | ScenarioScale::Aggregation { docs, .. },
                ) => {
                    assert_col_and_docs("col_queries_flat", docs, false);
                }
                (
                    _,
                    ScenarioScale::AllDescendantsQuery {
                        parents,
                        items_per_parent,
                        ..
                    },
                ) => {
                    assert_col_and_docs("parents", parents, false);
                    for p in 0..parents {
                        assert_col_and_docs(
                            &format!("parents/doc_{p:04}/items"),
                            items_per_parent,
                            false,
                        );
                    }
                }
                (
                    _,
                    ScenarioScale::HighCollectionCountQuery {
                        target_docs,
                        extra_collections,
                        ..
                    },
                ) => {
                    assert_col_and_docs("col_queries_high_target", target_docs, false);
                    for i in 0..extra_collections {
                        assert_col_and_docs(
                            &format!("inboxes/doc_{i:04}/subscribers/doc_0000/documents"),
                            1,
                            false,
                        );
                    }
                }
                (_, ScenarioScale::ListenerFanOut { docs, .. }) => {
                    assert_col_and_docs("col_listen_few", docs, false);
                }
                (
                    _,
                    ScenarioScale::ListenerEnterLeave { docs, .. }
                    | ScenarioScale::ListenerOrderedReset { docs, .. },
                ) => assert_col_and_docs("col_listen_many", docs, false),
                (
                    _,
                    ScenarioScale::ListenerCrossServiceFanOut {
                        services,
                        docs_per_service,
                        ..
                    },
                ) => {
                    for svc in 0..services {
                        assert_col_and_docs(
                            &format!("col_listen_svc_{svc:02}"),
                            docs_per_service,
                            false,
                        );
                    }
                }
                (
                    _,
                    ScenarioScale::MultiService {
                        services,
                        docs_per_service,
                        counters,
                        ..
                    },
                ) => {
                    for svc in 0..services {
                        assert_col_and_docs(&format!("tasks_svc_{svc}"), docs_per_service, false);
                    }
                    assert_col_and_docs("col_counters", counters, true);
                }
                _ => unreachable!("unexpected key/scale combination: {:?}", desc.key),
            }
        }
    }
}

#[test]
fn cli_memory_and_bench_report_parsing() {
    let bare = parse_memory_cli_from(["memory", "--bench"]).expect("bare memory --bench parses");
    assert!(bare.command.is_none());
    let bare_no_flag = parse_memory_cli_from(["memory"]).expect("bare memory parses");
    assert!(bare_no_flag.command.is_none());

    // Value `--bench` after `--out`, `--dhat-json`, `--suite`, or after `--` must NOT be stripped.
    let out_bench_err =
        parse_memory_cli_from(["memory", "--bench", "run", "--out", "--bench", "real.json"])
            .unwrap_err();
    assert_eq!(
        out_bench_err.kind(),
        clap::error::ErrorKind::UnknownArgument
    );

    let dhat_bench_err = parse_memory_cli_from([
        "memory",
        "worker",
        "mvcc/partial_update_untouched/standard",
        "--dhat-json",
        "--bench",
        "real.json",
    ])
    .unwrap_err();
    assert_eq!(
        dhat_bench_err.kind(),
        clap::error::ErrorKind::UnknownArgument
    );

    let suite_bench_err = parse_memory_cli_from([
        "memory", "run", "--out", "out.json", "--suite", "--bench", "mvcc",
    ])
    .unwrap_err();
    assert_eq!(
        suite_bench_err.kind(),
        clap::error::ErrorKind::UnknownArgument
    );

    let run_ok =
        parse_memory_cli_from(["memory", "--bench", "run", "--out", "out.json", "--quick"])
            .expect("run command parses");
    match run_ok.command {
        Some(MemoryCommand::Run { out, quick, suite }) => {
            assert_eq!(out, PathBuf::from("out.json"));
            assert!(quick);
            assert!(suite.is_none());
        }
        other => panic!("expected Run, got {other:?}"),
    }

    let after_dd = parse_memory_cli_from(["memory", "--bench", "profile", "--", "--bench"])
        .expect("after -- preserves --bench");
    match after_dd.command {
        Some(MemoryCommand::Profile { scenario_id, leak }) => {
            assert_eq!(scenario_id, "--bench");
            assert!(!leak);
        }
        other => panic!("expected Profile, got {other:?}"),
    }

    // `worker` subcommand is hidden from `memory --help`.
    let mut help_buf = Vec::new();
    MemoryCli::command()
        .write_long_help(&mut help_buf)
        .expect("render memory help");
    let help_text = String::from_utf8(help_buf).unwrap();
    assert!(!help_text.contains("\n  worker "));

    // `BenchReportCli` subcommands & conflict validation.
    let list_cli = <BenchReportCli as clap::Parser>::try_parse_from(["bench-report", "list"])
        .expect("list parses");
    assert_eq!(list_cli.command.suite(), None);

    let cmp_pos = <BenchReportCli as clap::Parser>::try_parse_from([
        "bench-report",
        "compare",
        "before",
        "after",
        "mvcc",
    ])
    .expect("compare positional suite parses");
    assert_eq!(cmp_pos.command.suite(), Some(SuiteFilter::Mvcc));

    let cmp_flag = <BenchReportCli as clap::Parser>::try_parse_from([
        "bench-report",
        "compare",
        "before",
        "after",
        "--suite",
        "vectors",
    ])
    .expect("compare --suite parses");
    assert_eq!(cmp_flag.command.suite(), Some(SuiteFilter::Vectors));

    assert!(
        <BenchReportCli as clap::Parser>::try_parse_from([
            "bench-report",
            "compare",
            "before",
            "after",
            "mvcc",
            "--suite",
            "mvcc",
        ])
        .is_err()
    );

    let save_cli = <BenchReportCli as clap::Parser>::try_parse_from([
        "bench-report",
        "save",
        "head",
        "--suite",
        "queries",
        "--quick",
        "--memory-only",
    ])
    .expect("save parses");
    assert_eq!(save_cli.command.suite(), Some(SuiteFilter::Queries));
    assert!(matches!(
        save_cli.command,
        BenchReportCommand::Save {
            quick: true,
            memory_only: true,
            latency_only: false,
            ..
        }
    ));

    assert!(
        <BenchReportCli as clap::Parser>::try_parse_from([
            "bench-report",
            "save",
            "head",
            "mvcc",
            "--suite",
            "mvcc",
        ])
        .is_err()
    );
    assert!(
        <BenchReportCli as clap::Parser>::try_parse_from([
            "bench-report",
            "save",
            "head",
            "--memory-only",
            "--latency-only",
        ])
        .is_err()
    );

    let prof_cli = <BenchReportCli as clap::Parser>::try_parse_from([
        "bench-report",
        "profile",
        "mvcc/partial_update_untouched/standard",
        "--leak",
    ])
    .expect("profile --leak parses");
    assert_eq!(prof_cli.command.suite(), None);
    assert!(matches!(
        prof_cli.command,
        BenchReportCommand::Profile { leak: true, .. }
    ));
}

#[test]
fn cli_bench_quick_env_parsing() {
    if env::var_os("SMOKE_BENCH_QUICK_PROBE").is_some() {
        let env_res = bench_quick_from_env();
        let mode_res = ScaleMode::from_bench_quick_env();
        let cli_res =
            <BenchReportCli as clap::Parser>::try_parse_from(["bench-report", "save", "probe"]);
        match env::var("SMOKE_BENCH_QUICK_EXPECTED").as_deref() {
            Ok("true") => {
                assert_eq!(env_res, Ok(true));
                assert_eq!(mode_res, Ok(ScaleMode::Quick));
                let parsed = cli_res.expect("clap BENCH_QUICK=true");
                assert!(matches!(
                    parsed.command,
                    BenchReportCommand::Save { quick: true, .. }
                ));
            }
            Ok("false") => {
                assert_eq!(env_res, Ok(false));
                assert_eq!(mode_res, Ok(ScaleMode::Balanced));
                let parsed = cli_res.expect("clap BENCH_QUICK=false");
                assert!(matches!(
                    parsed.command,
                    BenchReportCommand::Save { quick: false, .. }
                ));
            }
            Ok("empty") => {
                assert_eq!(env_res, Ok(false));
                assert_eq!(mode_res, Ok(ScaleMode::Balanced));
            }
            Ok("err") => {
                assert!(env_res.is_err());
                assert!(mode_res.is_err());
                assert!(cli_res.is_err());
            }
            other => panic!("unexpected probe expectation: {other:?}"),
        }
        return;
    }

    let exe = env::current_exe().expect("resolve smoke test exe");
    for (raw, expected) in [
        (None, "false"),
        (Some(""), "empty"),
        (Some("1"), "true"),
        (Some("TRUE"), "true"),
        (Some("yes"), "true"),
        (Some("on"), "true"),
        (Some("0"), "false"),
        (Some("false"), "false"),
        (Some("off"), "false"),
        (Some("invalid"), "err"),
    ] {
        let mut cmd = Command::new(&exe);
        cmd.args(["--exact", "cli_bench_quick_env_parsing"])
            .env("SMOKE_BENCH_QUICK_PROBE", "1")
            .env("SMOKE_BENCH_QUICK_EXPECTED", expected);
        match raw {
            Some(val) => {
                cmd.env("BENCH_QUICK", val);
            }
            None => {
                cmd.env_remove("BENCH_QUICK");
            }
        }
        let output = cmd.output().expect("spawn smoke env probe");
        assert!(
            output.status.success(),
            "BENCH_QUICK={raw:?} probe failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn report_baseline_name_validation() {
    assert!(validate_baseline_name("before").is_ok());
    assert!(validate_baseline_name("v1.2_rc-3").is_ok());
    let max_ok = "a".repeat(MAX_BASELINE_NAME_LEN);
    assert!(validate_baseline_name(&max_ok).is_ok());
    let too_long = "a".repeat(MAX_BASELINE_NAME_LEN + 1);
    assert!(validate_baseline_name(&too_long).is_err());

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

    // Overwrite existing snapshot cleanly without leaving temp files behind.
    let updated = sample_snapshot("base2", SuiteFilter::ALL.to_vec(), false, 512, 95.0);
    write_snapshot_atomic(&snap_path, &updated).expect("overwrite snapshot");
    assert_eq!(read_snapshot(&snap_path).expect("re-read"), updated);

    let missing_err = read_snapshot(&dir.path.join("missing.json")).unwrap_err();
    assert!(missing_err.contains("missing baseline snapshot"));
    assert!(missing_err.contains("just bench-save missing"));

    let corrupt_path = dir.path.join("corrupt.json");
    fs::write(&corrupt_path, b"{not json").unwrap();
    assert!(read_snapshot(&corrupt_path).is_err());

    let bad_schema = serde_json::json!({
        "schema_version": SCHEMA_VERSION + 1,
        "provenance": snapshot.provenance,
        "scenarios": snapshot.scenarios,
    });
    let bad_path = dir.path.join("bad_schema.json");
    fs::write(&bad_path, serde_json::to_vec(&bad_schema).unwrap()).unwrap();
    let schema_err = read_snapshot(&bad_path).unwrap_err();
    assert!(schema_err.contains("unsupported baseline schema_version"));

    // Reject non-finite LatencyMetrics in write_snapshot_atomic and clean up .tmp on error.
    let mut nan_snap = snapshot.clone();
    nan_snap.scenarios[0].latency.as_mut().unwrap().median_ns = f64::NAN;
    assert!(write_snapshot_atomic(&snap_path, &nan_snap).is_err());

    struct FailSerialize;
    impl Serialize for FailSerialize {
        fn serialize<S>(&self, _serializer: S) -> Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            Err(serde::ser::Error::custom("intentional fail"))
        }
    }
    assert!(write_json_atomic(&dir.path.join("fail.json"), &FailSerialize).is_err());
    assert!(write_json_atomic(Path::new(""), &snapshot).is_err());
    assert!(write_json_atomic(&dir.path, &snapshot).is_err());
    let leftover_tmps: Vec<_> = fs::read_dir(&dir.path)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(
        leftover_tmps.is_empty(),
        "leftover tmp files: {leftover_tmps:?}"
    );
}

#[test]
fn report_criterion_and_memory_loaders() {
    let dir = ScratchDir::new("loaders");
    let crit_home = dir.path.join("criterion");
    let desc = ScenarioKey::MultiServiceSimulatedStackStandard.descriptor();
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

    // Absent suite5-retries.json yields `aborted_retries: None`.
    let no_retries = load_criterion_metrics(&crit_home, &[desc]).expect("load without retries");
    assert_eq!(no_retries[desc.canonical_id].aborted_retries, None);

    // Corrupt suite5-retries.json returns Err.
    let retries_path = crit_home.join("suite5-retries.json");
    fs::write(&retries_path, b"{bad").unwrap();
    assert!(load_criterion_metrics(&crit_home, &[desc]).is_err());

    fs::write(
        &retries_path,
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

    // Reject negative / inverted CI / non-finite estimates.json.
    fs::write(
        &est_path,
        r#"{
            "mean": { "confidence_interval": { "lower_bound": 95.0, "upper_bound": 105.0 }, "point_estimate": 100.0 },
            "median": { "confidence_interval": { "lower_bound": 110.0, "upper_bound": 90.0 }, "point_estimate": 98.5 }
        }"#,
    )
    .unwrap();
    assert!(load_criterion_metrics(&crit_home, &[desc]).is_err());

    fs::write(&est_path, b"{corrupt").unwrap();
    assert!(load_criterion_metrics(&crit_home, &[desc]).is_err());

    let missing_err = load_criterion_metrics(
        &crit_home,
        &[ScenarioKey::MvccPartialUpdateUntouched.descriptor()],
    )
    .unwrap_err();
    assert!(missing_err.contains("missing Criterion estimates.json"));

    let mem_path = dir.path.join("memory.json");
    let mem_err = load_memory_metrics(&mem_path).unwrap_err();
    assert!(mem_err.contains("missing DHAT memory metrics"));

    fs::write(&mem_path, b"{corrupt").unwrap();
    assert!(load_memory_metrics(&mem_path).is_err());
}

#[test]
fn report_latency_verdict_boundaries_and_non_finite_guards() {
    let base = LatencyMetrics {
        median_ns: 100.0,
        ci_low_ns: 98.0,
        ci_high_ns: 102.0,
        mean_ns: 100.0,
        aborted_retries: None,
    };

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

    for invalid in [
        LatencyMetrics {
            median_ns: 0.0,
            ci_low_ns: 0.0,
            ci_high_ns: 0.0,
            mean_ns: 0.0,
            aborted_retries: None,
        },
        LatencyMetrics {
            median_ns: -10.0,
            ci_low_ns: -11.0,
            ci_high_ns: -9.0,
            mean_ns: -10.0,
            aborted_retries: None,
        },
        LatencyMetrics {
            median_ns: f64::NAN,
            ci_low_ns: 90.0,
            ci_high_ns: 95.0,
            mean_ns: 92.0,
            aborted_retries: None,
        },
        LatencyMetrics {
            median_ns: f64::INFINITY,
            ci_low_ns: 110.0,
            ci_high_ns: 120.0,
            mean_ns: 115.0,
            aborted_retries: None,
        },
        LatencyMetrics {
            median_ns: 50.0,
            ci_low_ns: 55.0,
            ci_high_ns: 45.0,
            mean_ns: 50.0,
            aborted_retries: None,
        },
        LatencyMetrics {
            median_ns: 50.0,
            ci_low_ns: f64::NAN,
            ci_high_ns: 55.0,
            mean_ns: 50.0,
            aborted_retries: None,
        },
    ] {
        assert_eq!(
            classify_latency_verdict(&base, &invalid),
            LatencyVerdict::Noise
        );
        assert_eq!(
            classify_latency_verdict(&invalid, &slower),
            LatencyVerdict::Noise
        );
    }

    // Subnormal base -> large positive head overflows delta_pct to +inf -> Slower (when disjoint).
    let subnormal = LatencyMetrics {
        median_ns: f64::MIN_POSITIVE * 1e-10,
        ci_low_ns: f64::MIN_POSITIVE * 1e-10,
        ci_high_ns: f64::MIN_POSITIVE * 1e-9,
        mean_ns: f64::MIN_POSITIVE * 1e-10,
        aborted_retries: None,
    };
    assert_eq!(
        classify_latency_verdict(&subnormal, &slower),
        LatencyVerdict::Slower
    );
}

#[test]
fn report_markdown_warnings_modes_and_formatting() {
    let base = sample_snapshot("before", vec![SuiteFilter::Mvcc], false, 0, 100.0);
    let mut head = sample_snapshot(
        "after",
        vec![SuiteFilter::Mvcc, SuiteFilter::Vectors],
        true,
        RESIDUAL_WARN_THRESHOLD_BYTES + 1,
        80.0,
    );
    head.provenance.os = "other-os".to_owned();
    head.provenance.arch = "other-arch".to_owned();
    head.provenance.cargo_profile = "release".to_owned();
    head.provenance.rustc_version = "rustc 1.0.0".to_owned();
    head.provenance.latency_allocator = Some("custom-alloc".to_owned());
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
    assert!(md.contains("Provenance mismatch (`arch`)"));
    assert!(md.contains("Provenance mismatch (`cargo_profile`)"));
    assert!(md.contains("Provenance mismatch (`rustc_version`)"));
    assert!(md.contains("Provenance mismatch (`latency_allocator`)"));
    assert!(md.contains("Provenance mismatch (`quick_mode`)"));
    assert!(md.contains("Provenance mismatch (`suites_included`)"));
    assert!(md.contains("Scenario parameters mismatch"));
    assert!(md.contains("residual heap after `clear_database`"));
    assert!(md.contains("increased by 4.0 KiB"));
    assert!(md.contains("| `mvcc/partial_update_untouched/standard` | total |"));
    assert!(md.contains("0 B (0 allocs) → 0 B (0 allocs) (0.0%)"));
    assert!(md.contains("| `mvcc/point_get_latest/standard` | delta |"));
    assert!(md.contains("| — |"));
    assert!(md.contains("0 B (0 allocs) → 1.0 KiB (4 allocs) (n/a)"));
    assert!(md.contains("faster"));
    assert!(md.contains("Legend: DHAT measures logical requested heap bytes"));
    assert!(md.contains("- `mvcc/partial_update_untouched/standard`: base=`"));

    // Isolated residual delta assertions.
    let res_high_base = sample_snapshot("b", vec![SuiteFilter::Mvcc], false, 4097, 100.0);
    let res_high_head = sample_snapshot("h", vec![SuiteFilter::Mvcc], false, 4097, 100.0);
    let md_equal_high = render_comparison_markdown(&res_high_base, &res_high_head, None);
    assert!(md_equal_high.contains("Base `b` residual heap"));
    assert!(md_equal_high.contains("Head `h` residual heap"));
    assert!(!md_equal_high.contains("increased by"));

    let res_zero_head = sample_snapshot("h", vec![SuiteFilter::Mvcc], false, 0, 100.0);
    let md_improved = render_comparison_markdown(&res_high_base, &res_zero_head, None);
    assert!(md_improved.contains("Base `b` residual heap"));
    assert!(!md_improved.contains("Head `h` residual heap"));
    assert!(!md_improved.contains("increased by"));

    let res_100 = sample_snapshot("b", vec![SuiteFilter::Mvcc], false, 100, 100.0);
    let res_4200 = sample_snapshot("h", vec![SuiteFilter::Mvcc], false, 4200, 100.0);
    let md_delta = render_comparison_markdown(&res_100, &res_4200, None);
    assert!(!md_delta.contains("Base `b` residual heap"));
    assert!(md_delta.contains("Head `h` residual heap"));
    assert!(md_delta.contains("increased by 4.0 KiB (100 B → 4.1 KiB)"));

    // Boundary check: exact 4,096 B residual & delta triggers no warning; reordered suites_included
    // matches cleanly.
    let mut clean_base = sample_snapshot(
        "b1",
        vec![SuiteFilter::Queries, SuiteFilter::Mvcc],
        false,
        0,
        100.0,
    );
    clean_base.scenarios[0].latency.as_mut().unwrap().median_ns = 1_500.0; // µs
    let mut clean_head = sample_snapshot(
        "b2",
        vec![SuiteFilter::Mvcc, SuiteFilter::Queries],
        false,
        4096,
        100.0,
    );
    clean_head.scenarios[0].latency.as_mut().unwrap().median_ns = 1_500_000.0; // ms
    clean_head.scenarios[1].latency.as_mut().unwrap().median_ns = 1_500_000_000.0; // s
    let clean_md = render_comparison_markdown(&clean_base, &clean_head, None);
    assert!(!clean_md.contains("> [!WARNING]"));
    assert!(clean_md.contains("1.50 µs → 1.50 ms"));
    assert!(clean_md.contains("100 ns → 1.50 s"));

    // Non-finite / negative duration formatting fallback to n/a.
    let mut nonfinite_head = clean_head.clone();
    nonfinite_head.scenarios[0]
        .latency
        .as_mut()
        .unwrap()
        .median_ns = f64::NAN;
    nonfinite_head.scenarios[1]
        .latency
        .as_mut()
        .unwrap()
        .median_ns = -5.0;
    let nf_md = render_comparison_markdown(&clean_base, &nonfinite_head, None);
    assert!(nf_md.contains("→ n/a (n/a)"));

    // --memory-only, --latency-only, cross-mode, and filtered suite modes.
    let mut mem_only = sample_snapshot("m", vec![SuiteFilter::Mvcc], false, 0, 100.0);
    mem_only.provenance.latency_allocator = None;
    for rec in &mut mem_only.scenarios {
        rec.latency = None;
    }
    let mut lat_only = sample_snapshot("l", vec![SuiteFilter::Mvcc], false, 0, 100.0);
    lat_only.provenance.long_contention_timeout = false;
    for rec in &mut lat_only.scenarios {
        rec.memory = None;
    }
    let md_mem = render_comparison_markdown(&mem_only, &mem_only, Some(SuiteFilter::Mvcc));
    assert!(md_mem.contains("### Heap Metrics (DHAT)"));
    assert!(!md_mem.contains("### Wall-Clock Latency (Criterion)"));

    let md_lat = render_comparison_markdown(&lat_only, &lat_only, Some(SuiteFilter::Mvcc));
    assert!(!md_lat.contains("### Heap Metrics (DHAT)"));
    assert!(md_lat.contains("### Wall-Clock Latency (Criterion)"));

    let md_cross = render_comparison_markdown(&mem_only, &lat_only, None);
    assert!(md_cross.contains("### Heap Metrics (DHAT)"));
    assert!(md_cross.contains("### Wall-Clock Latency (Criterion)"));

    let md_empty_filtered =
        render_comparison_markdown(&mem_only, &lat_only, Some(SuiteFilter::Vectors));
    assert!(md_empty_filtered.contains("does not include filtered suite `vectors`"));
    assert!(
        md_empty_filtered.contains("_No matching scenario metrics found for suite `vectors`._")
    );

    // Duplicate & unknown scenario records produce warnings cleanly.
    let mut dup_unknown = clean_base.clone();
    dup_unknown.scenarios.push(clean_base.scenarios[0].clone());
    let mut unk = clean_base.scenarios[0].clone();
    unk.canonical_id = "bogus/unknown/standard".to_owned();
    dup_unknown.scenarios.push(unk);
    let md_du = render_comparison_markdown(&dup_unknown, &clean_head, None);
    assert!(md_du.contains("Unknown scenario `bogus/unknown/standard`"));
    assert!(md_du.contains("Duplicate scenario record"));
}

fn retain_without_keys(snapshot: &mut BaselineSnapshot, excluded: &[ScenarioKey]) {
    snapshot.scenarios.retain(|rec| {
        !excluded
            .iter()
            .any(|k| k.descriptor().canonical_id == rec.canonical_id)
    });
}

fn assert_migration_comparison_markdown(
    base: &BaselineSnapshot,
    head: &BaselineSnapshot,
    added_keys: &[ScenarioKey],
    unchanged_key: ScenarioKey,
    mode: ScaleMode,
    label: &str,
) {
    let md = render_comparison_markdown(base, head, None);
    assert!(
        !md.contains("> [!WARNING]"),
        "unexpected warnings in {label} comparison:\n{md}"
    );
    assert!(!md.contains("Provenance mismatch"));
    assert!(!md.contains("Scenario parameters mismatch"));
    assert!(!md.contains("Unknown scenario"));

    for key in added_keys {
        let desc = key.descriptor();
        let id = desc.canonical_id;
        let denom = desc.denominator(mode);
        let retained = match desc.dhat_scope {
            DhatScope::Retention => "— → 1.0 KiB",
            DhatScope::Peak => "—",
        };
        let mem_row = format!(
            "| `{id}` | {} | {denom} | {retained} | — → 2.0 KiB | — → 0 B (0 allocs) |",
            desc.dhat_scope.table_label()
        );
        assert!(
            md.contains(&mem_row),
            "missing memory row `{mem_row}`:\n{md}"
        );
        let lat_row = format!("| `{id}` | {denom} | — → 100 ns | — |");
        assert!(
            md.contains(&lat_row),
            "missing latency row `{lat_row}`:\n{md}"
        );
        assert!(md.contains(&format!("- `{id}`: `")));
    }

    // Pre-existing scenarios still compare `Some -> Some` cleanly.
    let unchanged = unchanged_key.descriptor();
    assert!(md.contains(&format!(
        "| `{}` | {} | 100 ns → 100 ns (0.0%) | ~noise |",
        unchanged.canonical_id,
        unchanged.denominator(mode)
    )));
}

#[test]
fn report_markdown_21_scenario_base_vs_25_scenario_head() {
    let keys_22_25 = [
        ScenarioKey::MvccPartialUpdateNestedMaps,
        ScenarioKey::MvccBatchGetSingle,
        ScenarioKey::QueriesHighCollectionCount,
        ScenarioKey::ListenersCrossServiceFanOut,
    ];
    let keys_26_28 = [
        ScenarioKey::MvccPartialUpdateNestedSubfields,
        ScenarioKey::MvccSetOverwritePartialChange,
        ScenarioKey::MvccSingleVersionNestedMaps,
    ];
    let mode = ScaleMode::Balanced;
    let mut head25 = full_catalog_snapshot("head25", mode);
    retain_without_keys(&mut head25, &keys_26_28);
    assert_eq!(head25.scenarios.len(), 25);

    let mut base21 = head25.clone();
    base21.provenance.name = "base21".to_owned();
    retain_without_keys(&mut base21, &keys_22_25);
    assert_eq!(base21.scenarios.len(), 21);

    assert_migration_comparison_markdown(
        &base21,
        &head25,
        &keys_22_25,
        ScenarioKey::MvccPointGetLatest,
        mode,
        "21-vs-25",
    );
}

#[test]
fn report_markdown_25_scenario_base_vs_28_scenario_head() {
    let keys_26_28 = [
        ScenarioKey::MvccPartialUpdateNestedSubfields,
        ScenarioKey::MvccSetOverwritePartialChange,
        ScenarioKey::MvccSingleVersionNestedMaps,
    ];
    let mode = ScaleMode::Balanced;
    let full28 = full_catalog_snapshot("head28", mode);
    assert_eq!(full28.scenarios.len(), 28);

    let mut base25 = full28.clone();
    base25.provenance.name = "base25".to_owned();
    retain_without_keys(&mut base25, &keys_26_28);
    assert_eq!(base25.scenarios.len(), 25);

    assert_migration_comparison_markdown(
        &base25,
        &full28,
        &keys_26_28,
        ScenarioKey::MvccPartialUpdateNestedMaps,
        mode,
        "25-vs-28",
    );
}

#[tokio::test]
async fn wire_unary_chunk_splitting_zero_len_and_errors() {
    let doc = Document {
        name: "projects/p/databases/(default)/documents/c/d".to_owned(),
        fields: fields!({ "k": 42i64 }),
        create_time: None,
        update_time: None,
    };
    let mut two_frames = encode_grpc_frame(&doc).to_vec();
    two_frames.extend_from_slice(&encode_grpc_frame(&doc));
    let req = RawRequest::from_frame(
        "/google.firestore.v1.Firestore/GetDocument",
        encode_grpc_frame(&doc),
    );

    // 1. Byte-by-byte chunking across 2 frames + trailing grpc-status=0.
    let two_frames_arc = Arc::new(two_frames);
    let split_svc = service_fn(move |_req: Request<Body>| {
        let data = Arc::clone(&two_frames_arc);
        async move {
            let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Status>>(data.len() + 2);
            tokio::spawn(async move {
                for &b in data.iter() {
                    drop(tx.send(Ok(Frame::data(Bytes::copy_from_slice(&[b])))).await);
                }
                let mut trailers = HeaderMap::new();
                trailers.insert("grpc-status", HeaderValue::from_static("0"));
                drop(tx.send(Ok(Frame::trailers(trailers))).await);
            });
            Ok::<_, Infallible>(Response::new(Body::new(StreamBody::new(
                ReceiverStream::new(rx),
            ))))
        }
    });
    let summary = invoke_raw(split_svc.clone(), &req)
        .await
        .expect("invoke_raw split");
    assert_eq!(summary.frame_count, 2);
    assert_eq!(summary.body_bytes, doc.encoded_len() * 2);

    let decoded_stream: Vec<Document> = invoke_raw_decode_stream(split_svc.clone(), &req)
        .await
        .expect("decode stream split");
    assert_eq!(decoded_stream, vec![doc.clone(), doc.clone()]);

    // `invoke_raw_decode` rejects != 1 frame (both 2 frames and 0 frames).
    let two_err = invoke_raw_decode::<_, Document>(split_svc, &req)
        .await
        .unwrap_err();
    assert_eq!(two_err.code(), Code::Internal);

    let zero_frames_svc = service_fn(|_req: Request<Body>| async move {
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", HeaderValue::from_static("0"));
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Status>>(1);
        drop(tx.send(Ok(Frame::trailers(trailers))).await);
        Ok::<_, Infallible>(Response::new(Body::new(StreamBody::new(
            ReceiverStream::new(rx),
        ))))
    });
    let zero_err = invoke_raw_decode::<_, Document>(zero_frames_svc, &req)
        .await
        .unwrap_err();
    assert_eq!(zero_err.code(), Code::Internal);

    // 2. Zero-length gRPC frame at chunk boundary (`payload_len == Some(0)`).
    let zero_len_svc = service_fn(|_req: Request<Body>| async move {
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Status>>(4);
        drop(
            tx.send(Ok(Frame::data(Bytes::from_static(&[0x00, 0, 0, 0, 0]))))
                .await,
        );
        drop(
            tx.send(Ok(Frame::data(Bytes::from_static(&[0x00, 0, 0, 0, 0]))))
                .await,
        );
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", HeaderValue::from_static("0"));
        drop(tx.send(Ok(Frame::trailers(trailers))).await);
        Ok::<_, Infallible>(Response::new(Body::new(StreamBody::new(
            ReceiverStream::new(rx),
        ))))
    });
    let zero_summary = invoke_raw(zero_len_svc, &req).await.unwrap();
    assert_eq!(zero_summary.frame_count, 2);
    assert_eq!(zero_summary.body_bytes, 0);
    let zero_decoded: Vec<Document> = invoke_raw_decode_stream(zero_len_svc, &req).await.unwrap();
    assert_eq!(zero_decoded, vec![Document::default(), Document::default()]);

    // 3. Compressed/invalid flag (`0x01`) rejected by both parsers.
    let bad_flag_svc = service_fn(|_req: Request<Body>| async move {
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Status>>(2);
        drop(
            tx.send(Ok(Frame::data(Bytes::from_static(&[0x01, 0, 0, 0, 1, 0]))))
                .await,
        );
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", HeaderValue::from_static("0"));
        drop(tx.send(Ok(Frame::trailers(trailers))).await);
        Ok::<_, Infallible>(Response::new(Body::new(StreamBody::new(
            ReceiverStream::new(rx),
        ))))
    });
    assert_eq!(
        invoke_raw(bad_flag_svc, &req).await.unwrap_err().code(),
        Code::Internal
    );
    assert_eq!(
        invoke_raw_decode_stream::<_, Document>(bad_flag_svc, &req)
            .await
            .unwrap_err()
            .code(),
        Code::Internal
    );

    // 4. Truncated frame EOF rejected by both parsers.
    let truncated_svc = service_fn(|_req: Request<Body>| async move {
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Status>>(2);
        drop(
            tx.send(Ok(Frame::data(Bytes::from_static(&[
                0x00, 0, 0, 0, 5, 1, 2,
            ]))))
            .await,
        );
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", HeaderValue::from_static("0"));
        drop(tx.send(Ok(Frame::trailers(trailers))).await);
        Ok::<_, Infallible>(Response::new(Body::new(StreamBody::new(
            ReceiverStream::new(rx),
        ))))
    });
    assert_eq!(
        invoke_raw(truncated_svc, &req).await.unwrap_err().code(),
        Code::Internal
    );
    assert_eq!(
        invoke_raw_decode_stream::<_, Document>(truncated_svc, &req)
            .await
            .unwrap_err()
            .code(),
        Code::Internal
    );

    // 5. Trailers-Only error headers with percent-encoding (`+` preserved, %2f/%3A decoded,
    // invalid %ZZ / truncated %2 preserved literally, UTF-8 decoded).
    let trailers_only_err = service_fn(|_req: Request<Body>| async move {
        let (_tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Status>>(1);
        let mut resp = Response::new(Body::new(StreamBody::new(ReceiverStream::new(rx))));
        resp.headers_mut()
            .insert("grpc-status", HeaderValue::from_static("10"));
        resp.headers_mut().insert(
            "grpc-message",
            HeaderValue::from_static("a+b%2fc%3A%C3%A9%ZZ%2"),
        );
        Ok::<_, Infallible>(resp)
    });
    let status = invoke_raw(trailers_only_err, &req).await.unwrap_err();
    assert_eq!(status.code(), Code::Aborted);
    assert_eq!(status.message(), "a+b/c:é%ZZ%2");

    // 6. Trailing grpc-status != 0, missing grpc-status, invalid grpc-status, and HTTP 500.
    let trailing_err = service_fn(|_req: Request<Body>| async move {
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Status>>(1);
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", HeaderValue::from_static("3"));
        trailers.insert("grpc-message", HeaderValue::from_static("bad%20arg"));
        drop(tx.send(Ok(Frame::trailers(trailers))).await);
        Ok::<_, Infallible>(Response::new(Body::new(StreamBody::new(
            ReceiverStream::new(rx),
        ))))
    });
    let err = invoke_raw(trailing_err, &req).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "bad arg");

    let missing_status = service_fn(|_req: Request<Body>| async move {
        let (_tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Status>>(1);
        Ok::<_, Infallible>(Response::new(Body::new(StreamBody::new(
            ReceiverStream::new(rx),
        ))))
    });
    assert_eq!(
        invoke_raw(missing_status, &req).await.unwrap_err().code(),
        Code::Internal
    );

    let invalid_status = service_fn(|_req: Request<Body>| async move {
        let (_tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Status>>(1);
        let mut resp = Response::new(Body::new(StreamBody::new(ReceiverStream::new(rx))));
        resp.headers_mut()
            .insert("grpc-status", HeaderValue::from_static("not_an_int"));
        Ok::<_, Infallible>(resp)
    });
    assert_eq!(
        invoke_raw(invalid_status, &req).await.unwrap_err().code(),
        Code::Internal
    );

    let http_500 = service_fn(|_req: Request<Body>| async move {
        let (_tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Status>>(1);
        let mut resp = Response::new(Body::new(StreamBody::new(ReceiverStream::new(rx))));
        *resp.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
        Ok::<_, Infallible>(resp)
    });
    assert_eq!(
        invoke_raw(http_500, &req).await.unwrap_err().code(),
        Code::Unknown
    );
}

#[tokio::test]
async fn wire_raw_listen_handle_error_eof_timeout_close_and_drop() {
    // 1. Immediate wakeup on TargetChange.cause.
    let cause_svc = service_fn(|_req: Request<Body>| async move {
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Status>>(2);
        let msg = ListenResponse {
            response_type: Some(listen_response::ResponseType::TargetChange(TargetChange {
                target_change_type: TargetChangeType::Remove as i32,
                target_ids: vec![1],
                cause: Some(RpcStatus {
                    code:    Code::InvalidArgument as i32,
                    message: "bad listen target".to_owned(),
                    details: Vec::new(),
                }),
                resume_token: Vec::new(),
                read_time: None,
            })),
        };
        drop(tx.send(Ok(Frame::data(encode_grpc_frame(&msg)))).await);
        Ok::<_, Infallible>(Response::new(Body::new(StreamBody::new(
            ReceiverStream::new(rx),
        ))))
    });
    let handle = open_raw_listen(cause_svc).await.expect("open cause stream");
    let err = handle
        .wait_for_initial(Duration::from_secs(5))
        .await
        .unwrap_err();
    assert!(err.contains("bad listen target"), "unexpected err: {err}");
    assert!(
        handle
            .close()
            .await
            .unwrap_err()
            .contains("bad listen target")
    );

    // 2. Immediate wakeup on body stream error + send_frame failure after inbound drop.
    let body_err_svc = service_fn(|req: Request<Body>| async move {
        drop(req); // closes inbound request stream immediately
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Status>>(1);
        drop(tx.send(Err(Status::unavailable("transport reset"))).await);
        Ok::<_, Infallible>(Response::new(Body::new(StreamBody::new(
            ReceiverStream::new(rx),
        ))))
    });
    let err_handle = open_raw_listen(body_err_svc)
        .await
        .expect("open err stream");
    let err = err_handle
        .wait_for_read_time(
            &Timestamp {
                seconds: 1,
                nanos:   0,
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap_err();
    assert!(
        err.contains("Listen response body error"),
        "unexpected err: {err}"
    );
    assert!(
        err_handle
            .send_frame(Bytes::from_static(b"x"))
            .await
            .is_err()
    );
    drop(err_handle); // exercises Drop safely on already-finished handle

    // 3. Immediate wakeup on premature clean EOF.
    let eof_svc = service_fn(|_req: Request<Body>| async move {
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, Status>>(1);
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", HeaderValue::from_static("0"));
        drop(tx.send(Ok(Frame::trailers(trailers))).await);
        Ok::<_, Infallible>(Response::new(Body::new(StreamBody::new(
            ReceiverStream::new(rx),
        ))))
    });
    let eof_handle = open_raw_listen(eof_svc).await.expect("open eof stream");
    let eof_err = eof_handle
        .wait_for_initial(Duration::from_secs(5))
        .await
        .unwrap_err();
    assert!(eof_err.contains("closed cleanly before expected read_time"));
    eof_handle.close().await.expect("clean EOF closes ok");

    // 4. Timeout formatting & Drop aborting an idle open collector task cleanly.
    let (_hold_tx, hold_rx) = mpsc::channel::<Result<Frame<Bytes>, Status>>(1);
    let hold_rx_opt = Arc::new(tokio::sync::Mutex::new(Some(hold_rx)));
    let idle_svc = service_fn(move |_req: Request<Body>| {
        let rx_holder = Arc::clone(&hold_rx_opt);
        async move {
            let rx = rx_holder.lock().await.take().expect("single open");
            Ok::<_, Infallible>(Response::new(Body::new(StreamBody::new(
                ReceiverStream::new(rx),
            ))))
        }
    });
    let idle_handle = open_raw_listen(idle_svc).await.expect("open idle stream");
    let timeout_err = idle_handle
        .wait_for_initial(Duration::from_millis(10))
        .await
        .unwrap_err();
    assert!(timeout_err.contains("timed out after"));
    assert!(timeout_err.contains("latest_read_time=None"));
    assert!(timeout_err.contains("eof=false"));
    drop(idle_handle);
}

#[tokio::test]
async fn suite5_contention_aborted_retry_transaction_recovers_standard_and_enterprise() {
    for edition in [Edition::Standard, Edition::Enterprise] {
        verify_retry_transaction_recovery(edition).await;
    }
}

async fn verify_retry_transaction_recovery(edition: Edition) {
    let project = isolated_project(edition);
    let service = emulator_bench::wire::grpc_service(project);
    let root = bench_root_ref();
    let db = format!(
        "projects/{}/databases/{}",
        root.project_id, root.database_id
    );
    let counter_name = format!("{root}/col_counters/counter_00");

    // Seed initial counter_00 = 0.
    let seed_req = RawRequest::new(
        "/google.firestore.v1.Firestore/Commit",
        &CommitRequest {
            database: db.clone(),
            writes: vec![Write {
                update_mask: None,
                update_transforms: Vec::new(),
                current_document: None,
                operation: Some(write::Operation::Update(Document {
                    name: counter_name.clone(),
                    fields: fields!({ "count": 0i64 }),
                    create_time: None,
                    update_time: None,
                })),
            }],
            transaction: Vec::new(),
            request_options: None,
        },
    );
    drop(
        invoke_raw_decode::<_, CommitResponse>(service.clone(), &seed_req)
            .await
            .expect("seed counter"),
    );

    let begin_req = |retry_transaction: Vec<u8>| {
        RawRequest::new(
            "/google.firestore.v1.Firestore/BeginTransaction",
            &BeginTransactionRequest {
                database: db.clone(),
                options: Some(TransactionOptions {
                    mode: Some(transaction_options::Mode::ReadWrite(ReadWrite {
                        retry_transaction,
                        ..Default::default()
                    })),
                }),
                request_options: None,
            },
        )
    };
    let get_in_txn = |txn_id: Vec<u8>| {
        RawRequest::new(
            "/google.firestore.v1.Firestore/GetDocument",
            &GetDocumentRequest {
                name: counter_name.clone(),
                mask: None,
                consistency_selector: Some(get_document_request::ConsistencySelector::Transaction(
                    txn_id,
                )),
                request_options: None,
            },
        )
    };
    let commit_in_txn = |count: i64, txn_id: Vec<u8>| {
        RawRequest::new(
            "/google.firestore.v1.Firestore/Commit",
            &CommitRequest {
                database: db.clone(),
                writes: vec![Write {
                    update_mask: Some(DocumentMask {
                        field_paths: vec!["count".to_owned()],
                    }),
                    update_transforms: Vec::new(),
                    current_document: None,
                    operation: Some(write::Operation::Update(Document {
                        name: counter_name.clone(),
                        fields: fields!({ "count": count }),
                        create_time: None,
                        update_time: None,
                    })),
                }],
                transaction: txn_id,
                request_options: None,
            },
        )
    };

    // Start T1 and T2, establish T1's older lock-order priority via an initial read before T2
    // reads `counter_00`, then commit conflicting write in T1 (wounding T2 in Standard and creating
    // write-skew in Enterprise).
    let t1: BeginTransactionResponse = invoke_raw_decode(service.clone(), &begin_req(Vec::new()))
        .await
        .expect("begin T1");
    let t2: BeginTransactionResponse = invoke_raw_decode(service.clone(), &begin_req(Vec::new()))
        .await
        .expect("begin T2");

    let t1_doc: Document = invoke_raw_decode(service.clone(), &get_in_txn(t1.transaction.clone()))
        .await
        .expect("T1 read counter_00");
    assert_eq!(t1_doc.fields.get("count"), Some(&Value::integer(0)));

    let t2_doc: Document = invoke_raw_decode(service.clone(), &get_in_txn(t2.transaction.clone()))
        .await
        .expect("T2 read counter_00");
    assert_eq!(t2_doc.fields.get("count"), Some(&Value::integer(0)));

    drop(
        invoke_raw_decode::<_, CommitResponse>(service.clone(), &commit_in_txn(10, t1.transaction))
            .await
            .expect("T1 commit wins"),
    );

    let aborted = invoke_raw_decode::<_, CommitResponse>(
        service.clone(),
        &commit_in_txn(1, t2.transaction.clone()),
    )
    .await
    .unwrap_err();
    assert_eq!(
        aborted.code(),
        Code::Aborted,
        "{edition:?}: expected Code::Aborted on contended T2 commit"
    );

    // Retry T2 via retry_transaction, observe 10, commit 11.
    let t2_retry: BeginTransactionResponse =
        invoke_raw_decode(service.clone(), &begin_req(t2.transaction))
            .await
            .expect("begin retry_transaction");
    let retried_doc: Document =
        invoke_raw_decode(service.clone(), &get_in_txn(t2_retry.transaction.clone()))
            .await
            .expect("retried T2 read");
    let cur = retried_doc
        .fields
        .get("count")
        .and_then(Value::as_integer)
        .expect("integer count");
    assert_eq!(cur, 10);

    drop(
        invoke_raw_decode::<_, CommitResponse>(
            service.clone(),
            &commit_in_txn(cur + 1, t2_retry.transaction),
        )
        .await
        .expect("retried commit succeeds"),
    );

    let final_req = RawRequest::new(
        "/google.firestore.v1.Firestore/GetDocument",
        &GetDocumentRequest {
            name: counter_name,
            mask: None,
            consistency_selector: None,
            request_options: None,
        },
    );
    let final_doc: Document = invoke_raw_decode(service, &final_req)
        .await
        .expect("final read");
    assert_eq!(final_doc.fields.get("count"), Some(&Value::integer(11)));

    project.clear_database(&root).await;
}

fn full_catalog_snapshot(name: &str, mode: ScaleMode) -> BaselineSnapshot {
    let mut snapshot = sample_snapshot(name, SuiteFilter::ALL.to_vec(), mode.is_quick(), 0, 100.0);
    snapshot.scenarios = all_scenarios()
        .iter()
        .map(|desc| ScenarioRecord {
            canonical_id: desc.canonical_id.to_owned(),
            dhat_scope: desc.dhat_scope,
            denominator: desc.denominator(mode),
            params: desc.params(mode),
            latency: Some(LatencyMetrics {
                median_ns: 100.0,
                ci_low_ns: 99.0,
                ci_high_ns: 101.0,
                mean_ns: 100.0,
                aborted_retries: None,
            }),
            memory: Some(MemoryMetrics {
                retained_bytes:  matches!(desc.dhat_scope, DhatScope::Retention).then_some(1024),
                residual_bytes:  0,
                peak_bytes:      2048,
                alloc_bytes:     0,
                alloc_blocks:    0,
                aborted_retries: None,
            }),
        })
        .collect();
    snapshot
}

fn sample_snapshot(
    name: &str,
    suites_included: Vec<SuiteFilter>,
    quick_mode: bool,
    residual_bytes: u64,
    median_ns: f64,
) -> BaselineSnapshot {
    let mode = ScaleMode::from_quick(quick_mode);
    let ret_desc = ScenarioKey::MvccPartialUpdateUntouched.descriptor();
    let peak_desc = ScenarioKey::MvccPointGetLatest.descriptor();

    BaselineSnapshot {
        schema_version: SCHEMA_VERSION,
        provenance:     Provenance {
            name: name.to_owned(),
            timestamp_utc: "2026-11-27T00:00:00Z".to_owned(),
            git_sha: "abc1234".to_owned(),
            git_dirty: false,
            rustc_version: "rustc 1.90.0".to_owned(),
            os: env::consts::OS.to_owned(),
            arch: env::consts::ARCH.to_owned(),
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

mod mutants_config_sync {
    use std::{
        collections::{BTreeMap, BTreeSet},
        fs,
        path::{Path, PathBuf},
    };

    use emulator_bench::workspace_root;

    #[derive(Debug, PartialEq, Eq)]
    enum TomlVal {
        Str(String),
        StrArray(Vec<String>),
        Other,
    }

    struct Scanner<'a> {
        b:   &'a [u8],
        pos: usize,
    }

    impl<'a> Scanner<'a> {
        fn new(s: &'a str) -> Self {
            Self {
                b:   s.as_bytes(),
                pos: 0,
            }
        }
        fn peek(&self) -> Option<u8> {
            self.b.get(self.pos).copied()
        }
        fn skip_ws(&mut self, newlines: bool) {
            loop {
                while matches!(self.peek(), Some(b' ' | b'\t'))
                    || (newlines && matches!(self.peek(), Some(b'\r' | b'\n')))
                {
                    self.pos += 1;
                }
                if !newlines || self.peek() != Some(b'#') {
                    return;
                }
                while self.peek().is_some_and(|c| c != b'\n') {
                    self.pos += 1;
                }
            }
        }
        fn parse_str(&mut self) -> Result<String, String> {
            let q = self.peek().ok_or("unexpected EOF in string")?;
            self.pos += 1;
            let mut out = Vec::new();
            while let Some(c) = self.peek() {
                self.pos += 1;
                if c == q {
                    return String::from_utf8(out).map_err(|e| format!("invalid UTF-8: {e}"));
                }
                if q == b'"' && c == b'\\' {
                    out.push(self.peek().ok_or("unterminated escape")?);
                    self.pos += 1;
                } else {
                    out.push(c);
                }
            }
            Err("unterminated TOML string".to_owned())
        }
        fn read_header(&mut self) -> Result<String, String> {
            let start = self.pos;
            while let Some(c) = self.peek() {
                if c == b'"' || c == b'\'' {
                    drop(self.parse_str()?);
                } else if c == b']' {
                    let s = std::str::from_utf8(&self.b[start + 1..self.pos])
                        .map_err(|e| format!("invalid UTF-8 in header: {e}"))?;
                    self.pos += usize::from(self.b.get(self.pos + 1) == Some(&b']')) + 1;
                    return Ok(s.trim().to_owned());
                } else {
                    self.pos += 1;
                }
            }
            Err("unterminated TOML header".to_owned())
        }
        fn skip_balanced(&mut self, open: u8, close: u8) -> Result<(), String> {
            let mut depth = 0usize;
            while let Some(c) = self.peek() {
                if c == b'"' || c == b'\'' {
                    drop(self.parse_str()?);
                } else if c == b'#' {
                    self.skip_ws(true);
                } else {
                    self.pos += 1;
                    depth = depth + usize::from(c == open) - usize::from(c == close);
                    if depth == 0 {
                        return Ok(());
                    }
                }
            }
            Err(format!("unterminated `{}` block", open as char))
        }
        fn parse_array(&mut self) -> Result<TomlVal, String> {
            self.pos += 1;
            let (mut items, mut all_str) = (Vec::new(), true);
            loop {
                self.skip_ws(true);
                match self.peek() {
                    Some(b']') => {
                        self.pos += 1;
                        return Ok(if all_str {
                            TomlVal::StrArray(items)
                        } else {
                            TomlVal::Other
                        });
                    }
                    Some(b'"' | b'\'') => items.push(self.parse_str()?),
                    Some(b'[') => {
                        all_str = false;
                        self.skip_balanced(b'[', b']')?;
                    }
                    Some(b'{') => {
                        all_str = false;
                        self.skip_balanced(b'{', b'}')?;
                    }
                    Some(_) => {
                        all_str = false;
                        while !matches!(
                            self.peek(),
                            None | Some(b',' | b']' | b'#' | b'\r' | b'\n')
                        ) {
                            self.pos += 1;
                        }
                    }
                    None => return Err("unterminated TOML array".to_owned()),
                }
                self.skip_ws(true);
                self.pos += usize::from(self.peek() == Some(b','));
            }
        }
        fn parse_value(&mut self) -> Result<TomlVal, String> {
            self.skip_ws(false);
            match self.peek() {
                Some(b'[') => self.parse_array(),
                Some(b'{') => {
                    self.skip_balanced(b'{', b'}')?;
                    Ok(TomlVal::Other)
                }
                Some(b'"' | b'\'') => Ok(TomlVal::Str(self.parse_str()?)),
                Some(_) => {
                    while !matches!(
                        self.peek(),
                        None | Some(b' ' | b'\t' | b'\r' | b'\n' | b'#' | b',' | b']' | b'}')
                    ) {
                        self.pos += 1;
                    }
                    Ok(TomlVal::Other)
                }
                None => Err("missing value after `=`".to_owned()),
            }
        }
    }

    fn parse_toml_flat(src: &str) -> Result<BTreeMap<String, TomlVal>, String> {
        let mut s = Scanner::new(src);
        let (mut sec, mut out) = (String::new(), BTreeMap::new());
        loop {
            s.skip_ws(true);
            match s.peek() {
                None => return Ok(out),
                Some(b'[') => sec = s.read_header()?,
                Some(_) => {
                    let start = s.pos;
                    while !matches!(s.peek(), None | Some(b'=' | b'\r' | b'\n')) {
                        s.pos += 1;
                    }
                    if s.peek() != Some(b'=') {
                        return Err(format!("expected `=` near byte {}", s.pos));
                    }
                    let key = std::str::from_utf8(&s.b[start..s.pos])
                        .map_err(|e| format!("invalid UTF-8 key: {e}"))?
                        .trim();
                    s.pos += 1;
                    let val = s.parse_value()?;
                    let full = if sec.is_empty() {
                        key.to_owned()
                    } else {
                        format!("{sec}.{key}")
                    };
                    drop(out.insert(full, val));
                }
            }
        }
    }

    fn seg_match(pat: &str, name: &str) -> Result<bool, String> {
        if pat.contains("**") || pat.contains('?') {
            return Err(format!("unsupported glob `{pat}`"));
        }
        let Some((pre, suf)) = pat.split_once('*') else {
            return Ok(pat == name);
        };
        if suf.contains('*') {
            return Err(format!("unsupported multi-`*` segment `{pat}`"));
        }
        Ok(name.len() >= pre.len() + suf.len() && name.starts_with(pre) && name.ends_with(suf))
    }

    fn split_segs(pat: &str) -> Result<Vec<&str>, String> {
        if pat.contains("**") || pat.contains('?') {
            return Err(format!("unsupported glob `{pat}`"));
        }
        Ok(pat
            .trim_end_matches('/')
            .split('/')
            .filter(|s| !s.is_empty() && *s != ".")
            .collect())
    }

    fn resolve_members(root: &Path, pattern: &str) -> Result<Vec<PathBuf>, String> {
        let mut dirs = vec![root.to_path_buf()];
        for seg in split_segs(pattern)? {
            let mut next = Vec::new();
            for dir in dirs {
                if !seg.contains('*') {
                    let p = dir.join(seg);
                    if p.is_dir() {
                        next.push(p);
                    }
                    continue;
                }
                for entry in fs::read_dir(&dir).map_err(|e| format!("{}: {e}", dir.display()))? {
                    let entry = entry.map_err(|e| format!("{}: {e}", dir.display()))?;
                    let p = entry.path();
                    if p.is_dir()
                        && let Some(n) = entry.file_name().to_str()
                        && seg_match(seg, n)?
                    {
                        next.push(p);
                    }
                }
            }
            dirs = next;
        }
        Ok(dirs)
    }

    fn discover_workspace_packages(root: &Path) -> Result<BTreeSet<String>, String> {
        let root_toml = parse_toml_flat(
            &fs::read_to_string(root.join("Cargo.toml"))
                .map_err(|e| format!("failed to read root Cargo.toml: {e}"))?,
        )?;
        let mut pkgs = BTreeSet::new();
        if let Some(TomlVal::Str(name)) = root_toml.get("package.name") {
            let _ = pkgs.insert(name.clone());
        }
        let Some(TomlVal::StrArray(members)) = root_toml.get("workspace.members") else {
            return Err("expected `workspace.members` array in root Cargo.toml".to_owned());
        };
        let excludes = match root_toml.get("workspace.exclude") {
            Some(TomlVal::StrArray(list)) => list
                .iter()
                .map(|p| split_segs(p))
                .collect::<Result<Vec<_>, _>>()?,
            None => Vec::new(),
            other => return Err(format!("expected `workspace.exclude` array, got {other:?}")),
        };
        for pattern in members {
            for dir in resolve_members(root, pattern)? {
                let rel: Vec<_> = dir
                    .strip_prefix(root)
                    .map(|r| {
                        r.components()
                            .filter_map(|c| c.as_os_str().to_str())
                            .collect()
                    })
                    .unwrap_or_default();
                let excluded = excludes.iter().any(|ex| {
                    !ex.is_empty()
                        && rel.len() >= ex.len()
                        && ex
                            .iter()
                            .zip(&rel)
                            .all(|(p, r)| seg_match(p, r) == Ok(true))
                });
                if excluded {
                    continue;
                }
                let manifest = dir.join("Cargo.toml");
                let crate_toml = parse_toml_flat(
                    &fs::read_to_string(&manifest)
                        .map_err(|e| format!("failed to read {}: {e}", manifest.display()))?,
                )?;
                let Some(TomlVal::Str(name)) = crate_toml.get("package.name") else {
                    return Err(format!("expected [package].name in {}", manifest.display()));
                };
                let _ = pkgs.insert(name.clone());
            }
        }
        Ok(pkgs)
    }

    fn validate_mutants_config(
        mutants_src: &str,
        workspace_packages: &BTreeSet<String>,
    ) -> Result<(), String> {
        let cfg = parse_toml_flat(mutants_src)?;
        if cfg.contains_key("test_workspace") {
            return Err(".cargo/mutants.toml must omit `test_workspace`".to_owned());
        }
        for key in ["additional_cargo_test_args", "additional_cargo_args"] {
            if let Some(TomlVal::StrArray(args)) = cfg.get(key)
                && args
                    .iter()
                    .any(|a| a == "--exclude" || a.starts_with("--exclude="))
            {
                return Err(format!(
                    ".cargo/mutants.toml `{key}` must not pass `--exclude`"
                ));
            }
        }
        let mut expected = workspace_packages.clone();
        if !expected.remove("emulator-bench") {
            return Err("expected `emulator-bench` in workspace packages".to_owned());
        }
        let Some(TomlVal::StrArray(test_packages)) = cfg.get("test_package") else {
            return Err(".cargo/mutants.toml must define `test_package`".to_owned());
        };
        let mut configured = BTreeSet::new();
        for pkg in test_packages {
            if !configured.insert(pkg.clone()) {
                return Err(format!("duplicate `{pkg}` in `test_package`"));
            }
        }
        if configured != expected {
            let missing: Vec<_> = expected.difference(&configured).collect();
            let stale: Vec<_> = configured.difference(&expected).collect();
            return Err(format!(
                "`test_package` drifted from non-bench workspace packages: missing={missing:?}, \
                 stale={stale:?}"
            ));
        }
        let Some(TomlVal::StrArray(globs)) = cfg.get("exclude_globs") else {
            return Err(".cargo/mutants.toml must define `exclude_globs`".to_owned());
        };
        for req in ["crates/emulator-tests/**", "crates/emulator-bench/**"] {
            if !globs.iter().any(|g| g == req) {
                return Err(format!("`exclude_globs` must include `{req}`"));
            }
        }
        Ok(())
    }

    #[test]
    fn mutants_config_matches_non_bench_workspace_packages() {
        let root = workspace_root();
        let workspace_packages =
            discover_workspace_packages(&root).expect("discover workspace packages");
        assert!(workspace_packages.contains("firestore-emulator"));
        assert!(workspace_packages.contains("emulator-bench"));
        assert!(workspace_packages.contains("emulator-tests"));

        let mutants_src =
            fs::read_to_string(root.join(".cargo/mutants.toml")).expect("read .cargo/mutants.toml");
        validate_mutants_config(&mutants_src, &workspace_packages)
            .unwrap_or_else(|err| panic!("{err}"));

        let reordered_ok =
            "test_tool = \"nextest\" # trailing comment\r\ntest_package = [\r\n'googleapis', # \
             inline comment\r\n\"emulator-tests\",\r\n\"emulator-tracing\", \
             \"emulator-http\",\r\n\"emulator-grpc\", \
             \"emulator-database\",\r\n\"firestore-emulator\", # trailing \
             comma\r\n]\r\nexclude_globs = [\"crates/emulator-bench/**\", \
             \"crates/emulator-tests/**\"]\r\nexclude_re = ['#\\[tracing::instrument']\r\n";
        assert_eq!(
            validate_mutants_config(reordered_ok, &workspace_packages),
            Ok(())
        );
        for bad in [
            "test_workspace = true\n",
            "test_workspace = false\n",
            "additional_cargo_test_args = [\"--exclude\", \"emulator-bench\"]\n",
            "additional_cargo_args = [\"--exclude=emulator-bench\"]\n",
        ] {
            assert!(
                validate_mutants_config(&format!("{reordered_ok}\n{bad}"), &workspace_packages)
                    .is_err()
            );
        }
        assert!(
            validate_mutants_config(
                &reordered_ok.replace(
                    "\"firestore-emulator\",",
                    "\"firestore-emulator\", \"googleapis\","
                ),
                &workspace_packages
            )
            .is_err()
        );
        assert!(
            validate_mutants_config(
                &reordered_ok.replace("\"emulator-tests\",", ""),
                &workspace_packages
            )
            .is_err()
        );
        assert!(
            validate_mutants_config(
                &reordered_ok.replace(
                    "\"emulator-tests\",",
                    "\"emulator-tests\", \"ghost-crate\","
                ),
                &workspace_packages
            )
            .is_err()
        );
        assert!(
            validate_mutants_config(
                &reordered_ok.replace("\"crates/emulator-tests/**\"", "\"crates/other/**\""),
                &workspace_packages
            )
            .is_err()
        );
        let scoped = parse_toml_flat(
            "[package]\nname = \"demo\"\n[workspace.package]\nname = \"wrong\"\n[[bin]]\nname = \
             \"bin-target\"\nversion = { workspace = true }\n",
        )
        .expect("parse scoped manifest");
        assert_eq!(
            scoped.get("package.name"),
            Some(&TomlVal::Str("demo".to_owned()))
        );
    }
}
