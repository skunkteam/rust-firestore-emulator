//! Suite 4 (`listeners`) workload seeding, execution, and Smoke invariant verification.

use emulator_database::reference::RootRef;
use googleapis::google::firestore::v1::{
    CommitResponse, Value,
    structured_query::{Direction, field_filter},
};

use super::{
    LISTEN_TIMEOUT, ScenarioState, SuiteRunStats, assert_field_eq, assert_update_time_advanced,
    fetch_doc, scale_to_i32, scale_to_i64, scale_to_u64, send_batched_commits, wait_all_initial,
    wait_all_read_time, wait_per_handle_read_times,
};
use crate::{
    catalog::{ScaleMode, ScenarioKey, ScenarioScale},
    fixtures::{
        BENCH_SEED, COL_LISTEN_FEW, COL_LISTEN_MANY, SplitMix64, build_listen_doc_frame,
        build_listen_query_frame, build_listeners_cross_service_barrier_commit,
        build_listeners_cross_service_round_commits, build_listeners_enter_leave_round_commits,
        build_listeners_few_round_commits, build_listeners_ordered_reset_round_commits,
        build_listeners_seed_writes, doc_id, doc_path, field_filter, listen_service_collection,
    },
    wire::{BenchClient, RawListenHandle},
};

pub(crate) async fn seed(
    key: ScenarioKey,
    mode: ScaleMode,
    db: &str,
    state: &mut ScenarioState,
) -> Result<(), String> {
    match key.descriptor().scale(mode) {
        ScenarioScale::ListenerFanOut {
            streams,
            doc_streams,
            query_streams,
            docs,
            rounds,
            payload_bytes,
        } => {
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0417);
            let writes = build_listeners_seed_writes(
                &state.root,
                COL_LISTEN_FEW,
                docs,
                payload_bytes,
                true,
                &mut rng,
            );
            send_batched_commits(&state.client, db, writes, 100).await?;

            let mut handles = Vec::with_capacity(streams);
            for idx in 0..doc_streams {
                let frame = build_listen_doc_frame(
                    &state.root,
                    doc_path(&state.root, COL_LISTEN_FEW, &doc_id(idx % docs)),
                );
                handles.push(state.client.open_listen_with_frame(frame).await?);
            }
            let query_handles = open_query_listeners(
                &state.client,
                &state.root,
                COL_LISTEN_FEW,
                query_streams,
                None,
                None,
            )
            .await?;
            handles.extend(query_handles);

            wait_all_initial(&handles, LISTEN_TIMEOUT).await?;
            state.handles = handles;
            state.requests = build_listeners_few_round_commits(&state.root, docs, rounds);
        }
        ScenarioScale::ListenerEnterLeave {
            streams,
            docs,
            rounds,
            payload_bytes,
        } => {
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0418);
            let writes = build_listeners_seed_writes(
                &state.root,
                COL_LISTEN_MANY,
                docs,
                payload_bytes,
                false,
                &mut rng,
            );
            send_batched_commits(&state.client, db, writes, 100).await?;

            let handles = open_query_listeners(
                &state.client,
                &state.root,
                COL_LISTEN_MANY,
                streams,
                None,
                None,
            )
            .await?;
            wait_all_initial(&handles, LISTEN_TIMEOUT).await?;
            state.handles = handles;
            state.requests = build_listeners_enter_leave_round_commits(&state.root, rounds);
        }
        ScenarioScale::ListenerOrderedReset {
            streams,
            docs,
            rounds,
            limit,
            payload_bytes,
        } => {
            let limit_i32 = scale_to_i32(limit, "limit")?;
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0419);
            let writes = build_listeners_seed_writes(
                &state.root,
                COL_LISTEN_MANY,
                docs,
                payload_bytes,
                false,
                &mut rng,
            );
            send_batched_commits(&state.client, db, writes, 100).await?;

            let handles = open_query_listeners(
                &state.client,
                &state.root,
                COL_LISTEN_MANY,
                streams,
                Some(("rank", Direction::Ascending)),
                Some(limit_i32),
            )
            .await?;
            wait_all_initial(&handles, LISTEN_TIMEOUT).await?;
            state.handles = handles;
            state.requests = build_listeners_ordered_reset_round_commits(&state.root, rounds);
        }
        ScenarioScale::ListenerCrossServiceFanOut {
            services,
            docs_per_service,
            rounds,
            payload_bytes,
        } => {
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0425);
            let mut writes = Vec::with_capacity(services * docs_per_service);
            for svc_idx in 0..services {
                let col = listen_service_collection(svc_idx);
                writes.extend(build_listeners_seed_writes(
                    &state.root,
                    &col,
                    docs_per_service,
                    payload_bytes,
                    true,
                    &mut rng,
                ));
            }
            send_batched_commits(&state.client, db, writes, 100).await?;

            let mut handles = Vec::with_capacity(services);
            for svc_idx in 0..services {
                let col = listen_service_collection(svc_idx);
                handles.extend(
                    open_query_listeners(&state.client, &state.root, &col, 1, None, None).await?,
                );
            }
            wait_all_initial(&handles, LISTEN_TIMEOUT).await?;
            state.handles = handles;
            let mut requests =
                build_listeners_cross_service_round_commits(&state.root, services, rounds);
            requests.push(build_listeners_cross_service_barrier_commit(
                &state.root,
                services,
                rounds + 1,
            ));
            state.requests = requests;
        }
        other => unreachable!("unexpected scale {other:?} for listeners scenario {key:?}"),
    }

    Ok(())
}

pub(crate) async fn run_measured(
    key: ScenarioKey,
    mode: ScaleMode,
    state: &mut ScenarioState,
) -> Result<SuiteRunStats, String> {
    let canonical_id = key.descriptor().canonical_id;
    let expected_post_resets = match key.descriptor().scale(mode) {
        ScenarioScale::ListenerFanOut { .. } => {
            run_shared_round_commits(state).await?;
            0
        }
        ScenarioScale::ListenerEnterLeave { rounds, .. }
        | ScenarioScale::ListenerOrderedReset { rounds, .. } => {
            run_shared_round_commits(state).await?;
            scale_to_u64(rounds, "rounds")?
        }
        ScenarioScale::ListenerCrossServiceFanOut {
            services, rounds, ..
        } => {
            if state.handles.len() != services {
                return Err(format!(
                    "{canonical_id}: expected {services} listen handles, got {}",
                    state.handles.len()
                ));
            }
            let expected_requests = rounds * services + 1;
            if state.requests.len() != expected_requests {
                return Err(format!(
                    "{canonical_id}: expected {expected_requests} commit requests, got {}",
                    state.requests.len()
                ));
            }
            let Some((barrier_req, round_requests)) = state.requests.split_last() else {
                return Err(format!(
                    "{canonical_id}: missing final cross-service barrier commit request"
                ));
            };
            let mut round_ts = Vec::with_capacity(services);
            for (round_idx, round_reqs) in round_requests.chunks_exact(services).enumerate() {
                round_ts.clear();
                for (svc_idx, req) in round_reqs.iter().enumerate() {
                    let resp: CommitResponse =
                        state.client.invoke_raw_decode(req).await.map_err(|s| {
                            format!(
                                "cross-service round {round_idx} service {svc_idx} Commit failed: \
                                 {s}"
                            )
                        })?;
                    let commit_time = resp.commit_time.ok_or_else(|| {
                        format!(
                            "cross-service round {round_idx} service {svc_idx} Commit returned no \
                             commit_time"
                        )
                    })?;
                    round_ts.push(commit_time);
                }
                wait_per_handle_read_times(&state.handles, &round_ts, LISTEN_TIMEOUT).await?;
            }
            let barrier_resp: CommitResponse = state
                .client
                .invoke_raw_decode(barrier_req)
                .await
                .map_err(|s| format!("cross-service barrier Commit failed: {s}"))?;
            let barrier_ts = barrier_resp
                .commit_time
                .ok_or_else(|| "cross-service barrier Commit returned no commit_time".to_owned())?;
            wait_all_read_time(&state.handles, &barrier_ts, LISTEN_TIMEOUT).await?;
            0
        }
        other => unreachable!("unexpected scale {other:?} for listeners::run_measured"),
    };

    for (idx, handle) in state.handles.iter().enumerate() {
        let counts = handle.counts();
        if counts.post_init_reset_count != expected_post_resets {
            return Err(format!(
                "{canonical_id}: stream {idx} observed post_init_reset_count={}, expected \
                 {expected_post_resets}",
                counts.post_init_reset_count
            ));
        }
    }
    Ok(SuiteRunStats::default())
}

async fn run_shared_round_commits(state: &ScenarioState) -> Result<(), String> {
    for (round_idx, req) in state.requests.iter().enumerate() {
        let resp: CommitResponse = state
            .client
            .invoke_raw_decode(req)
            .await
            .map_err(|s| format!("listener round {round_idx} Commit failed: {s}"))?;
        let commit_time = resp
            .commit_time
            .ok_or_else(|| format!("listener round {round_idx} Commit returned no commit_time"))?;
        wait_all_read_time(&state.handles, &commit_time, LISTEN_TIMEOUT).await?;
    }
    Ok(())
}

pub(crate) async fn verify_smoke(
    key: ScenarioKey,
    mode: ScaleMode,
    state: &mut ScenarioState,
) -> Result<(), String> {
    let canonical_id = key.descriptor().canonical_id;
    match key.descriptor().scale(mode) {
        ScenarioScale::ListenerFanOut {
            doc_streams,
            rounds,
            ..
        } => {
            let doc_name = doc_path(&state.root, COL_LISTEN_FEW, &doc_id(0));
            let before = fetch_doc(&state.client, &doc_name).await?;
            let _stats = run_measured(key, mode, state).await?;

            let doc_handles = state
                .handles
                .get(..doc_streams)
                .ok_or_else(|| format!("{canonical_id}: missing doc listener handles"))?;
            let query_handles = state
                .handles
                .get(doc_streams..)
                .ok_or_else(|| format!("{canonical_id}: missing query listener handles"))?;
            assert_all_init_resets(doc_handles, 0, canonical_id)?;
            assert_all_init_resets(query_handles, 1, canonical_id)?;

            let after = fetch_doc(&state.client, &doc_name).await?;
            assert_update_time_advanced(&before, &after, canonical_id)?;
            assert_field_eq(
                &after,
                "epoch",
                &Value::integer(scale_to_i64(rounds, "rounds")?),
            )
        }
        ScenarioScale::ListenerEnterLeave { rounds, .. } => {
            let doc_name = doc_path(&state.root, COL_LISTEN_MANY, &doc_id(1));
            let before = fetch_doc(&state.client, &doc_name).await?;
            let _stats = run_measured(key, mode, state).await?;
            assert_all_init_resets(&state.handles, 1, canonical_id)?;
            let after = fetch_doc(&state.client, &doc_name).await?;
            assert_update_time_advanced(&before, &after, canonical_id)?;
            let expected_active = rounds > 0 && (rounds - 1) % 2 == 0;
            assert_field_eq(&after, "active", &Value::boolean(expected_active))?;
            assert_field_eq(
                &after,
                "epoch",
                &Value::integer(scale_to_i64(rounds, "rounds")?),
            )
        }
        ScenarioScale::ListenerOrderedReset { rounds, .. } => {
            let doc_name = doc_path(&state.root, COL_LISTEN_MANY, &doc_id(0));
            let before = fetch_doc(&state.client, &doc_name).await?;
            let _stats = run_measured(key, mode, state).await?;
            assert_all_init_resets(&state.handles, 1, canonical_id)?;
            let after = fetch_doc(&state.client, &doc_name).await?;
            assert_update_time_advanced(&before, &after, canonical_id)?;
            let step = scale_to_i64(rounds, "rounds")?;
            assert_field_eq(&after, "rank", &Value::integer(step))?;
            assert_field_eq(&after, "epoch", &Value::integer(step))
        }
        ScenarioScale::ListenerCrossServiceFanOut {
            services, rounds, ..
        } => {
            if services == 0 {
                return Err(format!("{canonical_id}: services must be > 0"));
            }
            let doc_names: Vec<String> = (0..services)
                .map(|svc_idx| {
                    let col = listen_service_collection(svc_idx);
                    doc_path(&state.root, &col, &doc_id(0))
                })
                .collect();
            let mut before_docs = Vec::with_capacity(services);
            for doc_name in &doc_names {
                let before = fetch_doc(&state.client, doc_name).await?;
                assert_field_eq(&before, "epoch", &Value::integer(0))?;
                before_docs.push(before);
            }

            let _stats = run_measured(key, mode, state).await?;
            assert_all_init_resets(&state.handles, 1, canonical_id)?;

            let barrier_epoch = rounds
                .checked_add(1)
                .ok_or_else(|| format!("{canonical_id}: rounds overflow"))?;
            let expected_epoch = Value::integer(scale_to_i64(barrier_epoch, "barrier_epoch")?);
            for (doc_name, before) in doc_names.iter().zip(&before_docs) {
                let after = fetch_doc(&state.client, doc_name).await?;
                assert_update_time_advanced(before, &after, canonical_id)?;
                assert_field_eq(&after, "epoch", &expected_epoch)?;
            }
            Ok(())
        }
        other => unreachable!("unexpected scale {other:?} for listeners::verify_smoke"),
    }
}

async fn open_query_listeners(
    client: &BenchClient,
    root: &RootRef,
    collection: &str,
    count: usize,
    order_by: Option<(&str, Direction)>,
    limit: Option<i32>,
) -> Result<Vec<RawListenHandle>, String> {
    let mut handles = Vec::with_capacity(count);
    for _ in 0..count {
        let frame = build_listen_query_frame(
            root,
            collection,
            Some(field_filter(
                "active",
                field_filter::Operator::Equal,
                Value::boolean(true),
            )),
            order_by,
            limit,
        );
        handles.push(client.open_listen_with_frame(frame).await?);
    }
    Ok(handles)
}

fn assert_all_init_resets(
    handles: &[RawListenHandle],
    expected: u64,
    label: &str,
) -> Result<(), String> {
    for (idx, handle) in handles.iter().enumerate() {
        let actual = handle.counts().init_reset_count;
        if actual != expected {
            return Err(format!(
                "{label} stream {idx} init_reset_count={actual}, expected {expected}"
            ));
        }
    }
    Ok(())
}
