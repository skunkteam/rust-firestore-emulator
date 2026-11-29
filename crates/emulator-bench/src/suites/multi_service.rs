//! Suite 5 (`multi_service`) workload seeding, execution, and Smoke invariant verification.

use emulator_database::reference::RootRef;
use googleapis::google::{
    firestore::v1::{BeginTransactionResponse, CommitResponse, Document, Value},
    protobuf::Timestamp,
};
use tokio::task::JoinSet;
use tonic::Code;

use super::{
    LISTEN_TIMEOUT, ScenarioState, SuiteRunStats, assert_doc_count, assert_field_eq,
    assert_update_time_advanced, close_all_handles, decode_query_docs, fetch_doc, scale_to_i64,
    wait_all_initial,
};
use crate::{
    catalog::{SUITE5_MIN_TASK_DOCS, ScaleMode, ScenarioKey, ScenarioScale},
    fixtures::{
        BENCH_SEED, COL_COUNTERS, SplitMix64, build_begin_rw_txn_request,
        build_commit_counter_in_txn_request, build_get_counter_in_txn_request,
        build_suite5_listen_frame, build_suite5_point_get_counter, build_suite5_read_time_query,
        build_suite5_seed_batches, build_suite5_task_batch_commit, counter_id, doc_id, doc_path,
        task_collection,
    },
    wire::{BenchClient, RawListenHandle},
};

const RMW_MAX_ATTEMPTS: usize = 10;

struct WorkerResult {
    worker_idx: usize,
    handle: RawListenHandle,
    retries: u64,
    task_batch_commits: u64,
}

pub(crate) async fn seed(
    key: ScenarioKey,
    mode: ScaleMode,
    state: &mut ScenarioState,
) -> Result<(), String> {
    let ScenarioScale::MultiService {
        services,
        docs_per_service,
        payload_bytes,
        counters,
        ..
    } = key.descriptor().scale(mode)
    else {
        unreachable!("unexpected scale for Suite 5 scenario {key:?}");
    };

    let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0520);
    let batches = build_suite5_seed_batches(
        &state.root,
        services,
        docs_per_service,
        payload_bytes,
        counters,
        &mut rng,
    );

    let mut last_commit_time: Option<Timestamp> = None;
    for req in &batches {
        let resp: CommitResponse = state
            .client
            .invoke_raw_decode(req)
            .await
            .map_err(|status| format!("Suite 5 seed commit failed: {status}"))?;
        if let Some(ct) = resp.commit_time {
            last_commit_time = Some(ct);
        }
    }
    state.seed_read_time = Some(
        last_commit_time.ok_or_else(|| "Suite 5 seed commit returned no commit_time".to_owned())?,
    );

    let mut handles = Vec::with_capacity(services);
    for svc_idx in 0..services {
        let frame = build_suite5_listen_frame(&state.root, svc_idx);
        handles.push(state.client.open_listen_with_frame(frame).await?);
    }
    wait_all_initial(&handles, LISTEN_TIMEOUT).await?;
    state.handles = handles;

    Ok(())
}

pub(crate) async fn run_measured(
    key: ScenarioKey,
    mode: ScaleMode,
    state: &mut ScenarioState,
) -> Result<SuiteRunStats, String> {
    let ScenarioScale::MultiService {
        services,
        ops_per_worker,
        counters,
        ..
    } = key.descriptor().scale(mode)
    else {
        unreachable!("unexpected scale for Suite 5 scenario {key:?}");
    };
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
                counters,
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
            Ok(Ok(res)) => {
                total_retries += res.retries;
                returned_handles.push((res.worker_idx, res.handle, res.task_batch_commits));
            }
            Ok(Err(err)) => {
                cleanup_join_set(&mut join_set, returned_handles).await;
                return Err(err);
            }
            Err(join_err) => {
                cleanup_join_set(&mut join_set, returned_handles).await;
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

pub(crate) async fn verify_smoke(
    key: ScenarioKey,
    mode: ScaleMode,
    state: &mut ScenarioState,
) -> Result<(), String> {
    let ScenarioScale::MultiService {
        services,
        docs_per_service,
        ..
    } = key.descriptor().scale(mode)
    else {
        unreachable!("unexpected scale for Suite 5 scenario {key:?}");
    };
    let canonical_id = key.descriptor().canonical_id;
    let seed_ts = state
        .seed_read_time
        .ok_or_else(|| "Suite 5 missing seed_read_time".to_owned())?;
    let task0_col = task_collection(0);
    let task0_name = doc_path(&state.root, &task0_col, &doc_id(0));
    let before_task0 = fetch_doc(&state.client, &task0_name).await?;
    let stats = run_measured(key, mode, state).await?;
    if stats.aborted_retries.is_none() {
        return Err("Suite 5 must return Some(aborted_retries)".to_owned());
    }
    if !state.handles.is_empty() {
        return Err("Suite 5 must close all listener handles inside run_measured".to_owned());
    }

    // Op 0: transactional RMW across all active service counters.
    for w in 0..services {
        let cname = doc_path(&state.root, COL_COUNTERS, &counter_id(w));
        let cdoc = fetch_doc(&state.client, &cname).await?;
        assert_field_eq(&cdoc, "count", &Value::integer(1))?;
        assert_field_eq(
            &cdoc,
            "updated_by",
            &Value::integer(scale_to_i64(w, "worker_idx")?),
        )?;
    }

    // Op 1: 5-doc batch commit toggling tasks_svc_0/doc_0000 to "done".
    let after_task0 = fetch_doc(&state.client, &task0_name).await?;
    assert_update_time_advanced(&before_task0, &after_task0, canonical_id)?;
    assert_field_eq(&after_task0, "status", &Value::string("done"))?;

    // Op 2: read_time query still sees seeded "created" docs (even indices).
    let expected_created = docs_per_service.max(SUITE5_MIN_TASK_DOCS).div_ceil(2);
    let rt_req = build_suite5_read_time_query(&state.root, 0, seed_ts);
    let rt_docs = decode_query_docs(&state.client, &rt_req).await?;
    assert_doc_count(&rt_docs, expected_created, "suite5 read_time query")?;

    // Op 4: point GetDocument on counter_00.
    let get_req = build_suite5_point_get_counter(&state.root, 0);
    let _counter = state
        .client
        .invoke_raw_decode::<Document>(&get_req)
        .await
        .map_err(|s| format!("Suite 5 point GetDocument failed: {s}"))?;

    Ok(())
}

async fn cleanup_join_set(
    join_set: &mut JoinSet<Result<WorkerResult, String>>,
    returned_handles: Vec<(usize, RawListenHandle, u64)>,
) {
    join_set.abort_all();
    while let Some(res) = join_set.join_next().await {
        drop(res);
    }
    let handles_only: Vec<RawListenHandle> =
        returned_handles.into_iter().map(|(_, h, _)| h).collect();
    drop(close_all_handles(handles_only).await);
}

#[expect(
    clippy::too_many_arguments,
    reason = "worker context passes typed scale parameters without heap allocation"
)]
async fn run_suite5_worker(
    worker_idx: usize,
    handle: RawListenHandle,
    ops_per_worker: usize,
    counters: usize,
    mode: ScaleMode,
    client: &BenchClient,
    root: &RootRef,
    seed_read_time: Timestamp,
) -> Result<WorkerResult, String> {
    const SMOKE_OPS: [usize; 4] = [0, 1, 2, 4];

    let mut retries = 0u64;
    let mut task_batch_commits = 0u64;
    let mut doc0_is_done = false;
    let hot_counters = counters.clamp(1, 4);
    let total_counters = counters.max(1);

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
                    let counter_idx = worker_idx % hot_counters;
                    retries += run_rmw_counter_txn(worker_idx, counter_idx, client, root).await?;
                }
                1 | 6 => {
                    let doc0_status = if doc0_is_done { "created" } else { "done" };
                    doc0_is_done = !doc0_is_done;
                    let seq = scale_to_i64(step + 1, "seq")?;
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
                    let counter_idx = (worker_idx * ops_per_worker + step) % total_counters;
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

    Ok(WorkerResult {
        worker_idx,
        handle,
        retries,
        task_batch_commits,
    })
}

async fn run_rmw_counter_txn(
    worker_idx: usize,
    counter_idx: usize,
    client: &BenchClient,
    root: &RootRef,
) -> Result<u64, String> {
    let mut retries = 0u64;
    let mut retry_transaction = Vec::new();

    for _attempt in 0..RMW_MAX_ATTEMPTS {
        let begin_req = build_begin_rw_txn_request(root, std::mem::take(&mut retry_transaction));
        let begin_resp: BeginTransactionResponse = client
            .invoke_raw_decode(&begin_req)
            .await
            .map_err(|status| format!("worker {worker_idx} BeginTransaction failed: {status}"))?;
        let txn_id = begin_resp.transaction;

        let get_req = build_get_counter_in_txn_request(root, counter_idx, txn_id.clone());
        let current_count = match client.invoke_raw_decode::<Document>(&get_req).await {
            Ok(doc) => doc
                .fields
                .get("count")
                .and_then(Value::as_integer)
                .ok_or_else(|| {
                    format!("worker {worker_idx} counter_{counter_idx:02} missing integer 'count'")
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
            Ok(_) => return Ok(retries),
            Err(status) if status.code() == Code::Aborted => {
                retry_transaction = txn_id;
                retries += 1;
            }
            Err(status) => {
                return Err(format!("worker {worker_idx} txn Commit failed: {status}"));
            }
        }
    }

    Err(format!(
        "worker {worker_idx} exhausted {RMW_MAX_ATTEMPTS} RMW attempts on counter_{counter_idx:02}"
    ))
}
