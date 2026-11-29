use std::{
    future::{Future, poll_fn},
    pin::Pin,
    task::Poll,
    time::Duration,
};

use emulator_database::{FirestoreProject, reference::RootRef};
use googleapis::google::{
    firestore::v1::{
        BeginTransactionResponse, CommitResponse, Document, ExecutePipelineResponse,
        RunAggregationQueryResponse, RunQueryResponse, Value,
        structured_query::{Direction, field_filter, find_nearest::DistanceMeasure},
    },
    protobuf::Timestamp,
};
use tokio::task::JoinSet;
use tonic::Code;

use crate::{
    catalog::{SCENARIOS, ScaleMode, ScenarioDescriptor, ScenarioKey},
    fixtures::{
        BENCH_SEED, RPC_COMMIT, SplitMix64, batch_commit_requests, bench_root_ref,
        build_aggregation_query_request, build_all_descendants_query_request,
        build_begin_rw_txn_request, build_blob_commit_frame, build_commit_counter_in_txn_request,
        build_find_nearest_pipeline_request, build_find_nearest_query_request,
        build_get_counter_in_txn_request, build_get_document_request, build_listen_doc_frame,
        build_listen_query_frame, build_listeners_enter_leave_round_commits,
        build_listeners_few_round_commits, build_listeners_ordered_reset_round_commits,
        build_listeners_seed_writes, build_mvcc_blob_seed_writes, build_mvcc_untouched_seed_writes,
        build_mvcc_untouched_update_requests, build_mvcc_versions_seed_batches,
        build_queries_flat_seed_writes, build_queries_pipeline_request,
        build_queries_subcollection_seed_writes, build_structured_flat_query_request,
        build_suite5_listen_frame, build_suite5_point_get_counter, build_suite5_read_time_query,
        build_suite5_seed_batches, build_suite5_task_batch_commit,
        build_vector_partial_update_requests, build_vector_seed_writes, counter_id, database_name,
        doc_id, doc_path, field_filter,
    },
    wire::{BenchClient, ListenCounts, RawListenHandle, RawRequest},
};

const LISTEN_TIMEOUT: Duration = Duration::from_secs(30);
const RMW_MAX_ATTEMPTS: usize = 10;

/// Per-scenario state prepared during [`seed`] and consumed across [`run_measured`] and
/// [`teardown`].
#[derive(Debug)]
pub struct ScenarioState {
    client: BenchClient,
    root: RootRef,
    requests: Vec<RawRequest>,
    doc_paths: Vec<String>,
    handles: Vec<RawListenHandle>,
    seed_read_time: Option<Timestamp>,
}

/// Optional telemetry emitted by [`run_measured`].
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct SuiteRunStats {
    pub aborted_retries: Option<u64>,
}

/// Returns the minimum expected retained blob bytes for retention floor assertions on
/// [`ScenarioKey::MvccMutatedBytes950k`].
pub const fn expected_min_retained_blob_bytes(key: ScenarioKey, mode: ScaleMode) -> Option<u64> {
    match key {
        ScenarioKey::MvccMutatedBytes950k => {
            let params = descriptor(key).params(mode);
            match (params.docs, params.updates_or_rounds, params.dims_or_bytes) {
                (Some(docs), Some(updates), Some(blob_len)) => {
                    Some((docs * updates * blob_len) as u64)
                }
                _ => None,
            }
        }
        _ => None,
    }
}

const fn descriptor(key: ScenarioKey) -> &'static ScenarioDescriptor {
    match key {
        ScenarioKey::MvccPartialUpdateUntouched => &SCENARIOS[0],
        ScenarioKey::MvccMutatedBytes950k => &SCENARIOS[1],
        ScenarioKey::MvccPointGetLatest => &SCENARIOS[2],
        ScenarioKey::MvccPointGetReadTime => &SCENARIOS[3],
        ScenarioKey::VectorsStoragePartialUpdate => &SCENARIOS[4],
        ScenarioKey::VectorsFindNearestCosineStandard => &SCENARIOS[5],
        ScenarioKey::VectorsFindNearestCosineEnterprise => &SCENARIOS[6],
        ScenarioKey::VectorsFindNearestEuclideanPrefilter => &SCENARIOS[7],
        ScenarioKey::VectorsFindNearestDotProduct => &SCENARIOS[8],
        ScenarioKey::VectorsFindNearestPipeline => &SCENARIOS[9],
        ScenarioKey::QueriesStructuredFull => &SCENARIOS[10],
        ScenarioKey::QueriesStructuredProjected => &SCENARIOS[11],
        ScenarioKey::QueriesAllDescendants => &SCENARIOS[12],
        ScenarioKey::QueriesAggregationStandard => &SCENARIOS[13],
        ScenarioKey::QueriesAggregationEnterprise => &SCENARIOS[14],
        ScenarioKey::QueriesPipelineFilterSortLimit => &SCENARIOS[15],
        ScenarioKey::ListenersManyListenersFewDocs => &SCENARIOS[16],
        ScenarioKey::ListenersFewListenersManyDocsEnterLeave => &SCENARIOS[17],
        ScenarioKey::ListenersFewListenersManyDocsOrderedReset => &SCENARIOS[18],
        ScenarioKey::MultiServiceSimulatedStackStandard => &SCENARIOS[19],
        ScenarioKey::MultiServiceSimulatedStackEnterprise => &SCENARIOS[20],
    }
}

/// Seeds database state and prepares pre-encoded workload requests or open listener handles.
pub async fn seed(
    key: ScenarioKey,
    project: &'static FirestoreProject,
    mode: ScaleMode,
) -> Result<ScenarioState, String> {
    let desc = descriptor(key);
    let params = desc.params(mode);
    let root = bench_root_ref();
    let db = database_name(&root);
    let client = BenchClient::new(project);

    let mut state = ScenarioState {
        client: client.clone(),
        root: root.clone(),
        requests: Vec::new(),
        doc_paths: Vec::new(),
        handles: Vec::new(),
        seed_read_time: None,
    };

    match key {
        ScenarioKey::MvccPartialUpdateUntouched => {
            let docs = params.docs.expect("docs present");
            let updates = params.updates_or_rounds.expect("updates present");
            let payload_bytes = params.dims_or_bytes.expect("payload bytes present");
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0101);
            let writes = build_mvcc_untouched_seed_writes(&root, docs, payload_bytes, &mut rng);
            send_batched_commits(&client, &db, writes, 100).await?;
            state.requests = build_mvcc_untouched_update_requests(&root, docs, updates);
        }
        ScenarioKey::MvccMutatedBytes950k => {
            let docs = params.docs.expect("docs present");
            let blob_len = params.dims_or_bytes.expect("blob bytes present");
            let writes = build_mvcc_blob_seed_writes(&root, docs, blob_len);
            send_batched_commits(&client, &db, writes, 100).await?;
            state.doc_paths = (0..docs)
                .map(|idx| doc_path(&root, "col_mvcc_blobs", &doc_id(idx)))
                .collect();
        }
        ScenarioKey::MvccPointGetLatest | ScenarioKey::MvccPointGetReadTime => {
            let docs = params.docs.expect("docs present");
            let revisions = params.updates_or_rounds.expect("revisions present");
            let midpoint_rev = (revisions / 2).max(1);
            let batches = build_mvcc_versions_seed_batches(&root, docs, revisions);
            let mut midpoint_ts: Option<Timestamp> = None;

            for (idx, req) in batches.iter().enumerate() {
                let resp: CommitResponse = client
                    .invoke_raw_decode(req)
                    .await
                    .map_err(|status| format!("MVCC version seed commit failed: {status}"))?;
                if idx + 1 == midpoint_rev {
                    midpoint_ts = resp.commit_time;
                }
            }

            let target_doc = doc_path(&root, "col_mvcc_versions", &doc_id(0));
            let read_time = match key {
                ScenarioKey::MvccPointGetLatest => None,
                ScenarioKey::MvccPointGetReadTime => {
                    let ts = midpoint_ts.ok_or_else(|| {
                        format!("missing midpoint commit_time at revision {midpoint_rev}")
                    })?;
                    state.seed_read_time = Some(ts);
                    Some(ts)
                }
                _ => unreachable!(),
            };
            state
                .requests
                .push(build_get_document_request(target_doc, read_time));
        }
        ScenarioKey::VectorsStoragePartialUpdate => {
            let docs = params.docs.expect("docs present");
            let updates = params.updates_or_rounds.expect("updates present");
            let dims = params.dims_or_bytes.expect("dims present");
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0205);
            let writes =
                build_vector_seed_writes(&root, "col_vec_update", docs, dims, mode, 0, &mut rng);
            send_batched_commits(&client, &db, writes, 100).await?;
            state.requests = build_vector_partial_update_requests(&root, docs, updates);
        }
        ScenarioKey::VectorsFindNearestCosineStandard
        | ScenarioKey::VectorsFindNearestCosineEnterprise
        | ScenarioKey::VectorsFindNearestDotProduct => {
            let docs = params.docs.expect("docs present");
            let dims = params.dims_or_bytes.expect("dims present");
            let limit = i32::try_from(params.limit.expect("limit present")).unwrap_or(i32::MAX);
            let (seed_xor, measure) = match key {
                ScenarioKey::VectorsFindNearestCosineStandard
                | ScenarioKey::VectorsFindNearestCosineEnterprise => {
                    (0x0206, DistanceMeasure::Cosine)
                }
                ScenarioKey::VectorsFindNearestDotProduct => (0x0209, DistanceMeasure::DotProduct),
                _ => unreachable!(),
            };
            let mut rng = SplitMix64::new(BENCH_SEED ^ seed_xor);
            let writes =
                build_vector_seed_writes(&root, "col_vec_1536", docs, dims, mode, 0, &mut rng);
            send_batched_commits(&client, &db, writes, 100).await?;
            let query_vec = rng.unit_vector(dims);
            state.requests.push(build_find_nearest_query_request(
                &root,
                "col_vec_1536",
                query_vec,
                measure,
                limit,
                None,
            ));
        }
        ScenarioKey::VectorsFindNearestEuclideanPrefilter => {
            let docs = params.docs.expect("docs present");
            let dims = params.dims_or_bytes.expect("dims present");
            let limit = i32::try_from(params.limit.expect("limit present")).unwrap_or(i32::MAX);
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0208);
            let writes =
                build_vector_seed_writes(&root, "col_vec_768", docs, dims, mode, 0, &mut rng);
            send_batched_commits(&client, &db, writes, 100).await?;
            let query_vec = rng.unit_vector(dims);
            state.requests.push(build_find_nearest_query_request(
                &root,
                "col_vec_768",
                query_vec,
                DistanceMeasure::Euclidean,
                limit,
                Some("c0"),
            ));
        }
        ScenarioKey::VectorsFindNearestPipeline => {
            let docs = params.docs.expect("docs present");
            let dims = params.dims_or_bytes.expect("dims present");
            let limit = i64::try_from(params.limit.expect("limit present")).unwrap_or(i64::MAX);
            let payload_bytes = if matches!(mode, ScaleMode::Smoke) {
                320 * 1024
            } else {
                0
            };
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0210);
            let writes = build_vector_seed_writes(
                &root,
                "col_vec_1536",
                docs,
                dims,
                mode,
                payload_bytes,
                &mut rng,
            );
            send_batched_commits(&client, &db, writes, 100).await?;
            let query_vec = rng.unit_vector(dims);
            state.requests.push(build_find_nearest_pipeline_request(
                &root,
                "col_vec_1536",
                query_vec,
                limit,
            ));
        }
        ScenarioKey::QueriesStructuredFull
        | ScenarioKey::QueriesStructuredProjected
        | ScenarioKey::QueriesAggregationStandard
        | ScenarioKey::QueriesAggregationEnterprise
        | ScenarioKey::QueriesPipelineFilterSortLimit => {
            let docs = params.docs.expect("docs present");
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0311);
            let writes = build_queries_flat_seed_writes(&root, docs, 2048, mode, &mut rng);
            send_batched_commits(&client, &db, writes, 100).await?;
            let req = match key {
                ScenarioKey::QueriesStructuredFull => {
                    let limit =
                        i32::try_from(params.limit.expect("limit present")).unwrap_or(i32::MAX);
                    build_structured_flat_query_request(&root, limit, false)
                }
                ScenarioKey::QueriesStructuredProjected => {
                    let limit =
                        i32::try_from(params.limit.expect("limit present")).unwrap_or(i32::MAX);
                    build_structured_flat_query_request(&root, limit, true)
                }
                ScenarioKey::QueriesAggregationStandard
                | ScenarioKey::QueriesAggregationEnterprise => {
                    build_aggregation_query_request(&root)
                }
                ScenarioKey::QueriesPipelineFilterSortLimit => {
                    let limit =
                        i64::try_from(params.limit.expect("limit present")).unwrap_or(i64::MAX);
                    build_queries_pipeline_request(&root, limit)
                }
                _ => unreachable!(),
            };
            state.requests.push(req);
        }
        ScenarioKey::QueriesAllDescendants => {
            let total_docs = params.docs.expect("docs present");
            let parents = params.updates_or_rounds.expect("parents present");
            let docs_per_parent = total_docs / parents;
            let limit = i32::try_from(params.limit.expect("limit present")).unwrap_or(i32::MAX);
            let writes =
                build_queries_subcollection_seed_writes(&root, parents, docs_per_parent, mode);
            send_batched_commits(&client, &db, writes, 100).await?;
            state
                .requests
                .push(build_all_descendants_query_request(&root, limit));
        }
        ScenarioKey::ListenersManyListenersFewDocs => {
            let streams = params.streams.expect("streams present");
            let docs = params.docs.expect("docs present");
            let rounds = params.updates_or_rounds.expect("rounds present");
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0417);
            let writes =
                build_listeners_seed_writes(&root, "col_listen_few", docs, 1024, true, &mut rng);
            send_batched_commits(&client, &db, writes, 100).await?;

            let doc_streams = streams / 2;
            let query_streams = streams - doc_streams;
            let mut handles = Vec::with_capacity(streams);

            for idx in 0..doc_streams {
                let frame = build_listen_doc_frame(
                    &root,
                    doc_path(&root, "col_listen_few", &doc_id(idx % docs)),
                );
                handles.push(client.open_listen_with_frame(frame).await?);
            }
            for _ in 0..query_streams {
                let frame = build_listen_query_frame(
                    &root,
                    "col_listen_few",
                    Some(field_filter(
                        "active",
                        field_filter::Operator::Equal,
                        Value::boolean(true),
                    )),
                    None,
                    None,
                );
                handles.push(client.open_listen_with_frame(frame).await?);
            }
            wait_all_initial(&handles, LISTEN_TIMEOUT).await?;
            state.handles = handles;
            state.requests = build_listeners_few_round_commits(&root, docs, rounds);
        }
        ScenarioKey::ListenersFewListenersManyDocsEnterLeave => {
            let streams = params.streams.expect("streams present");
            let docs = params.docs.expect("docs present");
            let rounds = params.updates_or_rounds.expect("rounds present");
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0418);
            let writes =
                build_listeners_seed_writes(&root, "col_listen_many", docs, 1024, false, &mut rng);
            send_batched_commits(&client, &db, writes, 100).await?;

            let mut handles = Vec::with_capacity(streams);
            for _ in 0..streams {
                let frame = build_listen_query_frame(
                    &root,
                    "col_listen_many",
                    Some(field_filter(
                        "active",
                        field_filter::Operator::Equal,
                        Value::boolean(true),
                    )),
                    None,
                    None,
                );
                handles.push(client.open_listen_with_frame(frame).await?);
            }
            wait_all_initial(&handles, LISTEN_TIMEOUT).await?;
            state.handles = handles;
            state.requests = build_listeners_enter_leave_round_commits(&root, rounds);
        }
        ScenarioKey::ListenersFewListenersManyDocsOrderedReset => {
            let streams = params.streams.expect("streams present");
            let docs = params.docs.expect("docs present");
            let rounds = params.updates_or_rounds.expect("rounds present");
            let limit = i32::try_from(params.limit.expect("limit present")).unwrap_or(i32::MAX);
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0419);
            let writes =
                build_listeners_seed_writes(&root, "col_listen_many", docs, 1024, false, &mut rng);
            send_batched_commits(&client, &db, writes, 100).await?;

            let mut handles = Vec::with_capacity(streams);
            for _ in 0..streams {
                let frame = build_listen_query_frame(
                    &root,
                    "col_listen_many",
                    Some(field_filter(
                        "active",
                        field_filter::Operator::Equal,
                        Value::boolean(true),
                    )),
                    Some(("rank", Direction::Ascending)),
                    Some(limit),
                );
                handles.push(client.open_listen_with_frame(frame).await?);
            }
            wait_all_initial(&handles, LISTEN_TIMEOUT).await?;
            state.handles = handles;
            state.requests = build_listeners_ordered_reset_round_commits(&root, rounds);
        }
        ScenarioKey::MultiServiceSimulatedStackStandard
        | ScenarioKey::MultiServiceSimulatedStackEnterprise => {
            let services = params.workers.expect("workers present");
            let total_docs = params.docs.expect("docs present");
            let docs_per_service = total_docs / services;
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0520);
            let batches =
                build_suite5_seed_batches(&root, services, docs_per_service, 16 * 1024, &mut rng);

            let mut last_commit_time: Option<Timestamp> = None;
            for req in &batches {
                let resp: CommitResponse = client
                    .invoke_raw_decode(req)
                    .await
                    .map_err(|status| format!("Suite 5 seed commit failed: {status}"))?;
                if let Some(ct) = resp.commit_time {
                    last_commit_time = Some(ct);
                }
            }
            state.seed_read_time = Some(
                last_commit_time
                    .ok_or_else(|| "Suite 5 seed commit returned no commit_time".to_owned())?,
            );

            let mut handles = Vec::with_capacity(services);
            for svc_idx in 0..services {
                let frame = build_suite5_listen_frame(&root, svc_idx);
                handles.push(client.open_listen_with_frame(frame).await?);
            }
            wait_all_initial(&handles, LISTEN_TIMEOUT).await?;
            state.handles = handles;
        }
    }

    Ok(state)
}

/// Executes the measured workload for `key` using the pre-seeded [`ScenarioState`].
pub async fn run_measured(
    key: ScenarioKey,
    _project: &'static FirestoreProject,
    mode: ScaleMode,
    state: &mut ScenarioState,
) -> Result<SuiteRunStats, String> {
    let params = descriptor(key).params(mode);

    match key {
        ScenarioKey::MvccPartialUpdateUntouched
        | ScenarioKey::MvccPointGetLatest
        | ScenarioKey::MvccPointGetReadTime
        | ScenarioKey::VectorsStoragePartialUpdate
        | ScenarioKey::VectorsFindNearestCosineStandard
        | ScenarioKey::VectorsFindNearestCosineEnterprise
        | ScenarioKey::VectorsFindNearestEuclideanPrefilter
        | ScenarioKey::VectorsFindNearestDotProduct
        | ScenarioKey::QueriesStructuredFull
        | ScenarioKey::QueriesStructuredProjected
        | ScenarioKey::QueriesAllDescendants
        | ScenarioKey::QueriesAggregationStandard
        | ScenarioKey::QueriesAggregationEnterprise
        | ScenarioKey::QueriesPipelineFilterSortLimit => {
            for req in &state.requests {
                let _summary = state.client.invoke_raw_ok(req).await?;
            }
            Ok(SuiteRunStats::default())
        }
        ScenarioKey::MvccMutatedBytes950k => {
            let updates = params.updates_or_rounds.expect("updates present");
            let blob_len = params.dims_or_bytes.expect("blob bytes present");
            for rev in 1..=updates {
                for path in &state.doc_paths {
                    let frame = build_blob_commit_frame(path, rev as i64, blob_len);
                    let req = RawRequest::from_frame(RPC_COMMIT, frame);
                    let _summary = state.client.invoke_raw_ok(&req).await?;
                    drop(req);
                }
            }
            Ok(SuiteRunStats::default())
        }
        ScenarioKey::VectorsFindNearestPipeline => {
            let summary = state.client.invoke_raw_ok(&state.requests[0]).await?;
            match mode {
                ScaleMode::Balanced | ScaleMode::Smoke => {
                    if summary.frame_count <= 1 {
                        return Err(format!(
                            "expected multi-frame ExecutePipeline response (> 1 MiB chunking) in \
                             {mode:?}, got frame_count={} body_bytes={}",
                            summary.frame_count, summary.body_bytes
                        ));
                    }
                }
                ScaleMode::Quick => {
                    if summary.frame_count < 1 {
                        return Err("expected at least 1 ExecutePipeline response frame".to_owned());
                    }
                }
            }
            Ok(SuiteRunStats::default())
        }
        ScenarioKey::ListenersManyListenersFewDocs
        | ScenarioKey::ListenersFewListenersManyDocsEnterLeave
        | ScenarioKey::ListenersFewListenersManyDocsOrderedReset => {
            let rounds = params.updates_or_rounds.expect("rounds present");
            for (round_idx, req) in state.requests.iter().enumerate() {
                let resp: CommitResponse = state
                    .client
                    .invoke_raw_decode(req)
                    .await
                    .map_err(|s| format!("listener round {round_idx} Commit failed: {s}"))?;
                let commit_time = resp.commit_time.ok_or_else(|| {
                    format!("listener round {round_idx} Commit returned no commit_time")
                })?;
                wait_all_read_time(&state.handles, &commit_time, LISTEN_TIMEOUT).await?;
            }

            let expected_post_resets = match key {
                ScenarioKey::ListenersManyListenersFewDocs => 0,
                ScenarioKey::ListenersFewListenersManyDocsEnterLeave
                | ScenarioKey::ListenersFewListenersManyDocsOrderedReset => rounds as u64,
                _ => unreachable!(),
            };
            for (idx, handle) in state.handles.iter().enumerate() {
                let counts = handle.counts();
                if counts.post_init_reset_count != expected_post_resets {
                    return Err(format!(
                        "{}: stream {idx} observed post_init_reset_count={}, expected \
                         {expected_post_resets}",
                        descriptor(key).canonical_id,
                        counts.post_init_reset_count
                    ));
                }
            }
            Ok(SuiteRunStats::default())
        }
        ScenarioKey::MultiServiceSimulatedStackStandard
        | ScenarioKey::MultiServiceSimulatedStackEnterprise => {
            run_suite5_measured(mode, state).await
        }
    }
}

async fn run_suite5_measured(
    mode: ScaleMode,
    state: &mut ScenarioState,
) -> Result<SuiteRunStats, String> {
    let params = descriptor(ScenarioKey::MultiServiceSimulatedStackStandard).params(mode);
    let services = params.workers.expect("workers present");
    let ops_per_worker = params.ops_per_worker.expect("ops_per_worker present");
    let seed_read_time = state
        .seed_read_time
        .ok_or_else(|| "Suite 5 missing seed_read_time".to_owned())?;
    let handles = std::mem::take(&mut state.handles);
    if handles.len() != services {
        let actual_len = handles.len();
        drop(close_all_handles(handles).await);
        return Err(format!(
            "Suite 5 expected {services} listen handles, got {actual_len}"
        ));
    }

    let mut join_set = JoinSet::new();
    for (worker_idx, handle) in handles.into_iter().enumerate() {
        let client = state.client.clone();
        let root = state.root.clone();
        join_set.spawn(async move {
            run_suite5_worker(
                worker_idx,
                handle,
                ops_per_worker,
                mode,
                &client,
                &root,
                seed_read_time,
            )
            .await
        });
    }

    let mut total_retries = 0u64;
    let mut returned_handles: Vec<(usize, RawListenHandle, u64)> = Vec::with_capacity(services);
    while let Some(joined) = join_set.join_next().await {
        match joined {
            Ok(Ok((worker_idx, handle, retries, task_batch_commits))) => {
                total_retries += retries;
                returned_handles.push((worker_idx, handle, task_batch_commits));
            }
            Ok(Err(err)) => {
                join_set.abort_all();
                while let Some(res) = join_set.join_next().await {
                    drop(res);
                }
                let handles_only: Vec<RawListenHandle> =
                    returned_handles.into_iter().map(|(_, h, _)| h).collect();
                drop(close_all_handles(handles_only).await);
                return Err(err);
            }
            Err(join_err) => {
                join_set.abort_all();
                while let Some(res) = join_set.join_next().await {
                    drop(res);
                }
                let handles_only: Vec<RawListenHandle> =
                    returned_handles.into_iter().map(|(_, h, _)| h).collect();
                drop(close_all_handles(handles_only).await);
                return Err(format!("Suite 5 worker task failed: {join_err}"));
            }
        }
    }

    returned_handles.sort_by_key(|(worker_idx, _, _)| *worker_idx);
    let mut handles_only = Vec::with_capacity(services);
    let mut expected_resets = Vec::with_capacity(services);
    for (worker_idx, handle, commits) in returned_handles {
        handles_only.push(handle);
        expected_resets.push((worker_idx, commits));
    }

    let counts_list = close_all_handles(handles_only).await?;
    for ((worker_idx, expected), counts) in expected_resets.into_iter().zip(counts_list) {
        if counts.post_init_reset_count != expected {
            return Err(format!(
                "Suite 5 stream {worker_idx} observed post_init_reset_count={}, expected \
                 {expected}",
                counts.post_init_reset_count
            ));
        }
    }

    Ok(SuiteRunStats {
        aborted_retries: Some(total_retries),
    })
}

async fn run_suite5_worker(
    worker_idx: usize,
    handle: RawListenHandle,
    ops_per_worker: usize,
    mode: ScaleMode,
    client: &BenchClient,
    root: &RootRef,
    seed_read_time: Timestamp,
) -> Result<(usize, RawListenHandle, u64, u64), String> {
    const SMOKE_OPS: [usize; 4] = [0, 1, 2, 4];

    let mut retries = 0u64;
    let mut task_batch_commits = 0u64;
    let mut doc0_is_done = false;

    let loop_res: Result<(), String> = async {
        for step in 0..ops_per_worker {
            let op_code = if matches!(mode, ScaleMode::Smoke) {
                *SMOKE_OPS
                    .get(step)
                    .ok_or_else(|| format!("Smoke op step {step} out of bounds"))?
            } else {
                step % 10
            };

            match op_code {
                0 | 3 | 7 => {
                    let counter_idx = worker_idx % 4;
                    let mut retry_transaction = Vec::new();
                    let mut committed = false;

                    for _attempt in 0..RMW_MAX_ATTEMPTS {
                        let begin_req = build_begin_rw_txn_request(
                            root,
                            std::mem::take(&mut retry_transaction),
                        );
                        let begin_resp: BeginTransactionResponse = client
                            .invoke_raw_decode(&begin_req)
                            .await
                            .map_err(|status| {
                                format!("worker {worker_idx} BeginTransaction failed: {status}")
                            })?;
                        let txn_id = begin_resp.transaction;

                        let get_req =
                            build_get_counter_in_txn_request(root, counter_idx, txn_id.clone());
                        let current_count =
                            match client.invoke_raw_decode::<Document>(&get_req).await {
                                Ok(doc) => doc
                                    .fields
                                    .get("count")
                                    .and_then(Value::as_integer)
                                    .ok_or_else(|| {
                                        format!(
                                            "worker {worker_idx} counter_{counter_idx:02} missing \
                                             integer 'count'"
                                        )
                                    })?,
                                Err(status) if status.code() == Code::Aborted => {
                                    retry_transaction = txn_id;
                                    retries += 1;
                                    continue;
                                }
                                Err(status) => {
                                    return Err(format!(
                                        "worker {worker_idx} txn GetDocument failed: {status}"
                                    ));
                                }
                            };

                        let commit_req = build_commit_counter_in_txn_request(
                            root,
                            counter_idx,
                            current_count + 1,
                            worker_idx,
                            txn_id.clone(),
                        );
                        match client
                            .invoke_raw_decode::<CommitResponse>(&commit_req)
                            .await
                        {
                            Ok(_) => {
                                committed = true;
                                break;
                            }
                            Err(status) if status.code() == Code::Aborted => {
                                retry_transaction = txn_id;
                                retries += 1;
                                continue;
                            }
                            Err(status) => {
                                return Err(format!(
                                    "worker {worker_idx} txn Commit failed: {status}"
                                ));
                            }
                        }
                    }

                    if !committed {
                        return Err(format!(
                            "worker {worker_idx} exhausted {RMW_MAX_ATTEMPTS} RMW attempts on \
                             counter_{counter_idx:02}"
                        ));
                    }
                }
                1 | 6 => {
                    let doc0_status = if doc0_is_done { "created" } else { "done" };
                    doc0_is_done = !doc0_is_done;
                    let seq = (step + 1) as i64;
                    let req = build_suite5_task_batch_commit(root, worker_idx, doc0_status, seq);
                    let resp: CommitResponse =
                        client.invoke_raw_decode(&req).await.map_err(|s| {
                            format!("worker {worker_idx} task batch Commit failed: {s}")
                        })?;
                    let ct = resp.commit_time.ok_or_else(|| {
                        format!("worker {worker_idx} task batch Commit missing commit_time")
                    })?;
                    handle.wait_for_read_time(&ct, LISTEN_TIMEOUT).await?;
                    task_batch_commits += 1;
                }
                2 | 5 | 9 => {
                    let req = build_suite5_read_time_query(root, worker_idx, seed_read_time);
                    let _summary = client.invoke_raw_ok(&req).await?;
                }
                4 | 8 => {
                    let counter_idx = (worker_idx * ops_per_worker + step) % 16;
                    let req = build_suite5_point_get_counter(root, counter_idx);
                    let _summary = client.invoke_raw_ok(&req).await?;
                }
                other => unreachable!("unexpected Suite 5 op_code {other}"),
            }
        }
        Ok(())
    }
    .await;

    if let Err(err) = loop_res {
        drop(handle.close().await);
        return Err(err);
    }

    Ok((worker_idx, handle, retries, task_batch_commits))
}

/// Closes any open listener handles (before database cleanup) and clears the database.
pub async fn teardown(
    _key: ScenarioKey,
    project: &'static FirestoreProject,
    state: ScenarioState,
) -> Result<(), String> {
    let ScenarioState {
        root,
        handles,
        requests,
        doc_paths,
        client,
        ..
    } = state;
    drop(requests);
    drop(doc_paths);
    drop(client);

    let close_res = close_all_handles(handles).await;
    project.clear_database(&root).await;
    close_res.map(|_| ())
}

/// Runs a full `Smoke`-scale verification pass for `key`, checking semantic invariants.
pub async fn verify_smoke_scenario(
    key: ScenarioKey,
    project: &'static FirestoreProject,
) -> Result<(), String> {
    let mode = ScaleMode::Smoke;
    let mut state = seed(key, project, mode).await?;

    let result = match key {
        ScenarioKey::MvccPartialUpdateUntouched => {
            let doc_name = doc_path(&state.root, "col_mvcc_untouched", &doc_id(0));
            let before = fetch_doc(&state.client, &doc_name).await?;
            assert_field_eq(&before, "rev", &Value::integer(0))?;
            let _stats = run_measured(key, project, mode, &mut state).await?;
            let after = fetch_doc(&state.client, &doc_name).await?;
            assert_update_time_advanced(&before, &after, "mvcc/partial_update_untouched")?;
            assert_field_eq(&after, "rev", &Value::integer(2))?;
            assert_eq_val(
                before.fields.get("body"),
                after.fields.get("body"),
                "untouched body preserved",
            )?;
            assert_eq_val(
                before.fields.get("meta"),
                after.fields.get("meta"),
                "untouched meta preserved",
            )?;
            assert_eq_val(
                before.fields.get("tags"),
                after.fields.get("tags"),
                "untouched tags preserved",
            )
        }
        ScenarioKey::MvccMutatedBytes950k => {
            let expected_floor = expected_min_retained_blob_bytes(key, mode)
                .ok_or_else(|| "expected blob floor for MvccMutatedBytes950k".to_owned())?;
            if expected_floor != (2 * 2 * 64 * 1024) as u64 {
                return Err(format!("unexpected smoke blob floor {expected_floor}"));
            }
            let doc_name = doc_path(&state.root, "col_mvcc_blobs", &doc_id(0));
            let before = fetch_doc(&state.client, &doc_name).await?;
            assert_field_eq(&before, "rev", &Value::integer(0))?;
            let _stats = run_measured(key, project, mode, &mut state).await?;
            let after = fetch_doc(&state.client, &doc_name).await?;
            assert_update_time_advanced(&before, &after, "mvcc/mutated_bytes_950k")?;
            assert_field_eq(&after, "rev", &Value::integer(2))?;
            let blob = after
                .fields
                .get("blob")
                .and_then(|v| match &v.value_type {
                    Some(googleapis::google::firestore::v1::value::ValueType::BytesValue(b)) => {
                        Some(b)
                    }
                    _ => None,
                })
                .ok_or_else(|| "missing BytesValue 'blob' after update".to_owned())?;
            if blob.len() != 64 * 1024 || blob[2] != (0xA5u8 ^ 1) {
                return Err("mutated blob bytes mismatch in Smoke".to_owned());
            }
            Ok(())
        }
        ScenarioKey::MvccPointGetLatest => {
            let _stats = run_measured(key, project, mode, &mut state).await?;
            let doc: Document = state
                .client
                .invoke_raw_decode(&state.requests[0])
                .await
                .map_err(|s| format!("MvccPointGetLatest decode failed: {s}"))?;
            assert_field_eq(&doc, "rev", &Value::integer(2))
        }
        ScenarioKey::MvccPointGetReadTime => {
            let _stats = run_measured(key, project, mode, &mut state).await?;
            let doc: Document = state
                .client
                .invoke_raw_decode(&state.requests[0])
                .await
                .map_err(|s| format!("MvccPointGetReadTime decode failed: {s}"))?;
            assert_field_eq(&doc, "rev", &Value::integer(1))?;
            if doc.update_time != state.seed_read_time {
                return Err(format!(
                    "expected read_time doc update_time {:?}, got {:?}",
                    state.seed_read_time, doc.update_time
                ));
            }
            Ok(())
        }
        ScenarioKey::VectorsStoragePartialUpdate => {
            let doc_name = doc_path(&state.root, "col_vec_update", &doc_id(0));
            let before = fetch_doc(&state.client, &doc_name).await?;
            assert_field_eq(&before, "rev", &Value::integer(0))?;
            let _stats = run_measured(key, project, mode, &mut state).await?;
            let after = fetch_doc(&state.client, &doc_name).await?;
            assert_update_time_advanced(&before, &after, "vectors/storage_partial_update")?;
            assert_field_eq(&after, "rev", &Value::integer(2))?;
            assert_eq_val(
                before.fields.get("embedding"),
                after.fields.get("embedding"),
                "untouched embedding preserved",
            )
        }
        ScenarioKey::VectorsFindNearestCosineStandard
        | ScenarioKey::VectorsFindNearestCosineEnterprise
        | ScenarioKey::VectorsFindNearestDotProduct => {
            let _stats = run_measured(key, project, mode, &mut state).await?;
            let docs = decode_query_docs(&state.client, &state.requests[0]).await?;
            assert_doc_count(&docs, 4, descriptor(key).canonical_id)?;
            assert_all_have_field(&docs, "dist", descriptor(key).canonical_id)
        }
        ScenarioKey::VectorsFindNearestEuclideanPrefilter => {
            let _stats = run_measured(key, project, mode, &mut state).await?;
            let docs = decode_query_docs(&state.client, &state.requests[0]).await?;
            assert_doc_count(&docs, 2, descriptor(key).canonical_id)?;
            assert_all_have_field(&docs, "dist", descriptor(key).canonical_id)?;
            for doc in &docs {
                assert_field_eq(doc, "category", &Value::string("c0"))?;
            }
            Ok(())
        }
        ScenarioKey::VectorsFindNearestPipeline => {
            let _stats = run_measured(key, project, mode, &mut state).await?;
            let docs = decode_pipeline_docs(&state.client, &state.requests[0]).await?;
            assert_doc_count(&docs, 4, descriptor(key).canonical_id)?;
            assert_all_have_field(&docs, "dist", descriptor(key).canonical_id)
        }
        ScenarioKey::QueriesStructuredFull => {
            let _stats = run_measured(key, project, mode, &mut state).await?;
            let docs = decode_query_docs(&state.client, &state.requests[0]).await?;
            assert_doc_count(&docs, 4, descriptor(key).canonical_id)?;
            assert_all_have_field(&docs, "blob_text", descriptor(key).canonical_id)
        }
        ScenarioKey::QueriesStructuredProjected => {
            let _stats = run_measured(key, project, mode, &mut state).await?;
            let docs = decode_query_docs(&state.client, &state.requests[0]).await?;
            assert_doc_count(&docs, 4, descriptor(key).canonical_id)?;
            for doc in &docs {
                if doc.fields.len() != 2
                    || !doc.fields.contains_key("bucket")
                    || !doc.fields.contains_key("score")
                {
                    return Err(format!(
                        "projected doc expected exactly [bucket, score], got {:?}",
                        doc.fields.keys().collect::<Vec<_>>()
                    ));
                }
            }
            Ok(())
        }
        ScenarioKey::QueriesAllDescendants => {
            let _stats = run_measured(key, project, mode, &mut state).await?;
            let docs = decode_query_docs(&state.client, &state.requests[0]).await?;
            assert_doc_count(&docs, 4, descriptor(key).canonical_id)?;
            assert_descending_scores(&docs)
        }
        ScenarioKey::QueriesAggregationStandard | ScenarioKey::QueriesAggregationEnterprise => {
            let _stats = run_measured(key, project, mode, &mut state).await?;
            let resp: RunAggregationQueryResponse = state
                .client
                .invoke_raw_decode(&state.requests[0])
                .await
                .map_err(|s| format!("aggregation decode failed: {s}"))?;
            let fields = resp
                .result
                .ok_or_else(|| "missing AggregationResult".to_owned())?
                .aggregate_fields;
            let expected_sum = 950 + 951 + 952 + 953;
            let expected_avg = (expected_sum as f64) / 4.0;
            if fields.get("count") != Some(&Value::integer(4)) {
                return Err(format!("expected COUNT=4, got {:?}", fields.get("count")));
            }
            if fields.get("sum_score") != Some(&Value::integer(expected_sum)) {
                return Err(format!(
                    "expected SUM={expected_sum}, got {:?}",
                    fields.get("sum_score")
                ));
            }
            if fields.get("avg_score") != Some(&Value::double(expected_avg)) {
                return Err(format!(
                    "expected AVG={expected_avg}, got {:?}",
                    fields.get("avg_score")
                ));
            }
            Ok(())
        }
        ScenarioKey::QueriesPipelineFilterSortLimit => {
            let _stats = run_measured(key, project, mode, &mut state).await?;
            let docs = decode_pipeline_docs(&state.client, &state.requests[0]).await?;
            assert_doc_count(&docs, 4, descriptor(key).canonical_id)?;
            assert_descending_scores(&docs)
        }
        ScenarioKey::ListenersManyListenersFewDocs => {
            let doc_name = doc_path(&state.root, "col_listen_few", &doc_id(0));
            let before = fetch_doc(&state.client, &doc_name).await?;
            let _stats = run_measured(key, project, mode, &mut state).await?;
            if state.handles[0].counts().init_reset_count != 0
                || state.handles[1].counts().init_reset_count != 1
            {
                return Err(format!(
                    "unexpected init_reset_count in #17: doc={}, query={}",
                    state.handles[0].counts().init_reset_count,
                    state.handles[1].counts().init_reset_count
                ));
            }
            let after = fetch_doc(&state.client, &doc_name).await?;
            assert_update_time_advanced(&before, &after, "listeners/many_listeners_few_docs")?;
            assert_field_eq(&after, "epoch", &Value::integer(2))
        }
        ScenarioKey::ListenersFewListenersManyDocsEnterLeave => {
            let doc_name = doc_path(&state.root, "col_listen_many", &doc_id(1));
            let before = fetch_doc(&state.client, &doc_name).await?;
            let _stats = run_measured(key, project, mode, &mut state).await?;
            for (idx, h) in state.handles.iter().enumerate() {
                if h.counts().init_reset_count != 1 {
                    return Err(format!(
                        "#18 stream {idx} init_reset_count={}, expected 1",
                        h.counts().init_reset_count
                    ));
                }
            }
            let after = fetch_doc(&state.client, &doc_name).await?;
            assert_update_time_advanced(
                &before,
                &after,
                "listeners/few_listeners_many_docs_enter_leave",
            )?;
            assert_field_eq(&after, "active", &Value::boolean(false))?;
            assert_field_eq(&after, "epoch", &Value::integer(2))
        }
        ScenarioKey::ListenersFewListenersManyDocsOrderedReset => {
            let doc_name = doc_path(&state.root, "col_listen_many", &doc_id(0));
            let before = fetch_doc(&state.client, &doc_name).await?;
            let _stats = run_measured(key, project, mode, &mut state).await?;
            for (idx, h) in state.handles.iter().enumerate() {
                if h.counts().init_reset_count != 1 {
                    return Err(format!(
                        "#19 stream {idx} init_reset_count={}, expected 1",
                        h.counts().init_reset_count
                    ));
                }
            }
            let after = fetch_doc(&state.client, &doc_name).await?;
            assert_update_time_advanced(
                &before,
                &after,
                "listeners/few_listeners_many_docs_ordered_reset",
            )?;
            assert_field_eq(&after, "rank", &Value::integer(2))?;
            assert_field_eq(&after, "epoch", &Value::integer(2))
        }
        ScenarioKey::MultiServiceSimulatedStackStandard
        | ScenarioKey::MultiServiceSimulatedStackEnterprise => {
            let seed_ts = state
                .seed_read_time
                .ok_or_else(|| "Suite 5 missing seed_read_time".to_owned())?;
            let task0_name = doc_path(&state.root, "tasks_svc_0", &doc_id(0));
            let before_task0 = fetch_doc(&state.client, &task0_name).await?;
            let stats = run_measured(key, project, mode, &mut state).await?;
            if stats.aborted_retries.is_none() {
                return Err("Suite 5 must return Some(aborted_retries)".to_owned());
            }
            if !state.handles.is_empty() {
                return Err(
                    "Suite 5 must close all listener handles inside run_measured".to_owned(),
                );
            }

            // Op 0: transactional RMW on counter_00 and counter_01.
            for w in 0..2usize {
                let cname = doc_path(&state.root, "col_counters", &counter_id(w));
                let cdoc = fetch_doc(&state.client, &cname).await?;
                assert_field_eq(&cdoc, "count", &Value::integer(1))?;
                assert_field_eq(&cdoc, "updated_by", &Value::integer(w as i64))?;
            }

            // Op 1: 5-doc batch commit toggling tasks_svc_0/doc_0000 to "done".
            let after_task0 = fetch_doc(&state.client, &task0_name).await?;
            assert_update_time_advanced(&before_task0, &after_task0, descriptor(key).canonical_id)?;
            assert_field_eq(&after_task0, "status", &Value::string("done"))?;

            // Op 2: read_time query still sees seeded "created" docs (doc_0000, doc_0002,
            // doc_0004).
            let rt_req = build_suite5_read_time_query(&state.root, 0, seed_ts);
            let rt_docs = decode_query_docs(&state.client, &rt_req).await?;
            assert_doc_count(&rt_docs, 3, "suite5 read_time query")?;

            // Op 4: point GetDocument on counter_00.
            let get_req = build_suite5_point_get_counter(&state.root, 0);
            let _counter = state
                .client
                .invoke_raw_decode::<Document>(&get_req)
                .await
                .map_err(|s| format!("Suite 5 point GetDocument failed: {s}"))?;

            Ok(())
        }
    };

    let teardown_res = teardown(key, project, state).await;
    result?;
    teardown_res
}

async fn send_batched_commits(
    client: &BenchClient,
    db: &str,
    writes: Vec<googleapis::google::firestore::v1::Write>,
    batch_size: usize,
) -> Result<(), String> {
    for req in batch_commit_requests(db, writes, batch_size) {
        let _summary = client.invoke_raw_ok(&req).await?;
    }
    Ok(())
}

async fn wait_all_initial(handles: &[RawListenHandle], timeout: Duration) -> Result<(), String> {
    try_join_all(handles.iter().map(|handle| async move {
        let _ts = handle.wait_for_initial(timeout).await?;
        Ok(())
    }))
    .await
}

async fn wait_all_read_time(
    handles: &[RawListenHandle],
    min_ts: &Timestamp,
    timeout: Duration,
) -> Result<(), String> {
    try_join_all(
        handles
            .iter()
            .map(|handle| handle.wait_for_read_time(min_ts, timeout)),
    )
    .await
}

async fn close_all_handles(handles: Vec<RawListenHandle>) -> Result<Vec<ListenCounts>, String> {
    let mut counts = Vec::with_capacity(handles.len());
    let mut first_err: Option<String> = None;
    for handle in handles {
        match handle.close().await {
            Ok(c) => counts.push(c),
            Err(err) if first_err.is_none() => first_err = Some(err),
            Err(_) => {}
        }
    }
    match first_err {
        Some(err) => Err(err),
        None => Ok(counts),
    }
}

type BoxedResultFuture<'a> = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;

async fn try_join_all<'a, F>(futs: impl IntoIterator<Item = F>) -> Result<(), String>
where
    F: Future<Output = Result<(), String>> + Send + 'a,
{
    let mut pending: Vec<BoxedResultFuture<'a>> =
        futs.into_iter().map(|f| Box::pin(f) as _).collect();
    if pending.is_empty() {
        return Ok(());
    }
    poll_fn(|cx| {
        let mut idx = 0;
        while idx < pending.len() {
            match pending[idx].as_mut().poll(cx) {
                Poll::Ready(Ok(())) => {
                    drop(pending.swap_remove(idx));
                }
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Pending => idx += 1,
            }
        }
        if pending.is_empty() {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    })
    .await
}

async fn fetch_doc(client: &BenchClient, doc_name: &str) -> Result<Document, String> {
    let req = build_get_document_request(doc_name.to_owned(), None);
    client
        .invoke_raw_decode::<Document>(&req)
        .await
        .map_err(|status| format!("GetDocument({doc_name}) failed: {status}"))
}

async fn decode_query_docs(
    client: &BenchClient,
    req: &RawRequest,
) -> Result<Vec<Document>, String> {
    let responses: Vec<RunQueryResponse> = client
        .invoke_raw_decode_stream(req)
        .await
        .map_err(|status| format!("RunQuery decode failed: {status}"))?;
    Ok(responses.into_iter().filter_map(|r| r.document).collect())
}

async fn decode_pipeline_docs(
    client: &BenchClient,
    req: &RawRequest,
) -> Result<Vec<Document>, String> {
    let responses: Vec<ExecutePipelineResponse> = client
        .invoke_raw_decode_stream(req)
        .await
        .map_err(|status| format!("ExecutePipeline decode failed: {status}"))?;
    Ok(responses.into_iter().flat_map(|r| r.results).collect())
}

fn assert_doc_count(docs: &[Document], expected: usize, label: &str) -> Result<(), String> {
    if docs.len() != expected {
        return Err(format!(
            "{label}: expected {expected} docs, got {}",
            docs.len()
        ));
    }
    Ok(())
}

fn assert_all_have_field(docs: &[Document], field: &str, label: &str) -> Result<(), String> {
    for doc in docs {
        if !doc.fields.contains_key(field) {
            return Err(format!("{label}: doc {} missing field '{field}'", doc.name));
        }
    }
    Ok(())
}

fn assert_field_eq(doc: &Document, field: &str, expected: &Value) -> Result<(), String> {
    let actual = doc.fields.get(field);
    if actual != Some(expected) {
        return Err(format!(
            "doc {} field '{field}' expected {expected:?}, got {actual:?}",
            doc.name
        ));
    }
    Ok(())
}

fn assert_eq_val(before: Option<&Value>, after: Option<&Value>, label: &str) -> Result<(), String> {
    if before != after {
        return Err(format!("{label}: mismatch ({before:?} vs {after:?})"));
    }
    Ok(())
}

fn assert_update_time_advanced(
    before: &Document,
    after: &Document,
    label: &str,
) -> Result<(), String> {
    match (before.update_time, after.update_time) {
        (Some(b), Some(a)) if a > b => Ok(()),
        _ => Err(format!(
            "{label}: update_time did not advance ({:?} -> {:?})",
            before.update_time, after.update_time
        )),
    }
}

fn assert_descending_scores(docs: &[Document]) -> Result<(), String> {
    let mut prev: Option<i64> = None;
    for doc in docs {
        let score = doc
            .fields
            .get("score")
            .and_then(Value::as_integer)
            .ok_or_else(|| format!("doc {} missing integer 'score'", doc.name))?;
        if let Some(p) = prev
            && score > p
        {
            return Err(format!("scores not descending: {p} followed by {score}"));
        }
        prev = Some(score);
    }
    Ok(())
}
