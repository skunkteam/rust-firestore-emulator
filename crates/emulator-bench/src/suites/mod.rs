//! Suite-level workload orchestration (`seed`, `run_measured`, `teardown`, and `Smoke`
//! verification) across Suites 1–5.

mod listeners;
mod multi_service;
mod mvcc;
mod queries;
mod vectors;

use std::{
    future::{Future, poll_fn},
    pin::Pin,
    task::Poll,
    time::Duration,
};

use emulator_database::{FirestoreProject, reference::RootRef};
use googleapis::google::{
    firestore::v1::{Document, ExecutePipelineResponse, RunQueryResponse, Value, Write},
    protobuf::Timestamp,
};

use crate::{
    catalog::{ScaleMode, ScenarioKey, ScenarioScale},
    fixtures::{batch_commit_requests, bench_root_ref, build_get_document_request, database_name},
    wire::{BenchClient, ListenCounts, RawListenHandle, RawRequest},
};

pub(crate) const LISTEN_TIMEOUT: Duration = Duration::from_secs(30);

/// Per-scenario state prepared during [`seed`] and consumed across [`run_measured`] and
/// [`teardown`].
#[derive(Debug)]
pub struct ScenarioState {
    pub(crate) client: BenchClient,
    pub(crate) root: RootRef,
    pub(crate) requests: Vec<RawRequest>,
    pub(crate) doc_paths: Vec<String>,
    pub(crate) handles: Vec<RawListenHandle>,
    pub(crate) seed_read_time: Option<Timestamp>,
}

/// Optional telemetry emitted by [`run_measured`].
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct SuiteRunStats {
    /// Number of `Code::Aborted` transaction retries executed during Suite 5 runs.
    pub aborted_retries: Option<u64>,
}

/// Returns the minimum expected retained blob bytes for retention floor assertions on
/// [`ScenarioKey::MvccMutatedBytes950k`].
#[must_use]
pub fn expected_min_retained_blob_bytes(key: ScenarioKey, mode: ScaleMode) -> Option<u64> {
    match key {
        ScenarioKey::MvccMutatedBytes950k => match key.descriptor().scale(mode) {
            ScenarioScale::MvccWrite {
                docs,
                updates,
                payload_bytes,
            } => u64::try_from(docs)
                .ok()
                .and_then(|d| d.checked_mul(u64::try_from(updates).ok()?))
                .and_then(|n| n.checked_mul(u64::try_from(payload_bytes).ok()?)),
            _ => None,
        },
        _ => None,
    }
}

/// Seeds database state and prepares pre-encoded workload requests or open listener handles.
///
/// # Errors
///
/// Returns an error string if seeding commits, opening listen streams, or scale conversions fail.
pub async fn seed(
    key: ScenarioKey,
    project: &'static FirestoreProject,
    mode: ScaleMode,
) -> Result<ScenarioState, String> {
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
        ScenarioKey::MvccPartialUpdateUntouched
        | ScenarioKey::MvccMutatedBytes950k
        | ScenarioKey::MvccPointGetLatest
        | ScenarioKey::MvccPointGetReadTime
        | ScenarioKey::MvccPartialUpdateNestedMaps
        | ScenarioKey::MvccBatchGetSingle
        | ScenarioKey::MvccPartialUpdateNestedSubfields
        | ScenarioKey::MvccSetOverwritePartialChange
        | ScenarioKey::MvccSingleVersionNestedMaps => {
            mvcc::seed(key, mode, &db, &mut state).await?
        }
        ScenarioKey::VectorsStoragePartialUpdate
        | ScenarioKey::VectorsFindNearestCosineStandard
        | ScenarioKey::VectorsFindNearestCosineEnterprise
        | ScenarioKey::VectorsFindNearestEuclideanPrefilter
        | ScenarioKey::VectorsFindNearestDotProduct
        | ScenarioKey::VectorsFindNearestPipeline => {
            vectors::seed(key, mode, &db, &mut state).await?;
        }
        ScenarioKey::QueriesStructuredFull
        | ScenarioKey::QueriesStructuredProjected
        | ScenarioKey::QueriesAllDescendants
        | ScenarioKey::QueriesAggregationStandard
        | ScenarioKey::QueriesAggregationEnterprise
        | ScenarioKey::QueriesPipelineFilterSortLimit
        | ScenarioKey::QueriesHighCollectionCount => {
            queries::seed(key, mode, &db, &mut state).await?;
        }
        ScenarioKey::ListenersManyListenersFewDocs
        | ScenarioKey::ListenersFewListenersManyDocsEnterLeave
        | ScenarioKey::ListenersFewListenersManyDocsOrderedReset
        | ScenarioKey::ListenersCrossServiceFanOut => {
            listeners::seed(key, mode, &db, &mut state).await?;
        }
        ScenarioKey::MultiServiceSimulatedStackStandard
        | ScenarioKey::MultiServiceSimulatedStackEnterprise => {
            multi_service::seed(key, mode, &mut state).await?;
        }
    }

    Ok(state)
}

/// Executes the measured workload for `key` using the pre-seeded [`ScenarioState`].
///
/// # Errors
///
/// Returns an error string if any RPC fails or workload invariants are violated.
pub async fn run_measured(
    key: ScenarioKey,
    mode: ScaleMode,
    state: &mut ScenarioState,
) -> Result<SuiteRunStats, String> {
    match key {
        ScenarioKey::MvccPartialUpdateUntouched
        | ScenarioKey::MvccMutatedBytes950k
        | ScenarioKey::MvccPointGetLatest
        | ScenarioKey::MvccPointGetReadTime
        | ScenarioKey::MvccPartialUpdateNestedMaps
        | ScenarioKey::MvccBatchGetSingle
        | ScenarioKey::MvccPartialUpdateNestedSubfields
        | ScenarioKey::MvccSetOverwritePartialChange
        | ScenarioKey::MvccSingleVersionNestedMaps => mvcc::run_measured(key, mode, state).await,
        ScenarioKey::VectorsStoragePartialUpdate
        | ScenarioKey::VectorsFindNearestCosineStandard
        | ScenarioKey::VectorsFindNearestCosineEnterprise
        | ScenarioKey::VectorsFindNearestEuclideanPrefilter
        | ScenarioKey::VectorsFindNearestDotProduct
        | ScenarioKey::VectorsFindNearestPipeline => vectors::run_measured(key, mode, state).await,
        ScenarioKey::QueriesStructuredFull
        | ScenarioKey::QueriesStructuredProjected
        | ScenarioKey::QueriesAllDescendants
        | ScenarioKey::QueriesAggregationStandard
        | ScenarioKey::QueriesAggregationEnterprise
        | ScenarioKey::QueriesPipelineFilterSortLimit
        | ScenarioKey::QueriesHighCollectionCount => queries::run_measured(state).await,
        ScenarioKey::ListenersManyListenersFewDocs
        | ScenarioKey::ListenersFewListenersManyDocsEnterLeave
        | ScenarioKey::ListenersFewListenersManyDocsOrderedReset
        | ScenarioKey::ListenersCrossServiceFanOut => {
            listeners::run_measured(key, mode, state).await
        }
        ScenarioKey::MultiServiceSimulatedStackStandard
        | ScenarioKey::MultiServiceSimulatedStackEnterprise => {
            multi_service::run_measured(key, mode, state).await
        }
    }
}

/// Closes any open listener handles (before database cleanup) and clears the database.
///
/// # Errors
///
/// Returns an error string if closing any open listen handle fails.
pub async fn teardown(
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
///
/// # Errors
///
/// Returns an error string if seeding, measured execution, semantic verification, or teardown
/// fails.
pub async fn verify_smoke_scenario(
    key: ScenarioKey,
    project: &'static FirestoreProject,
) -> Result<(), String> {
    let mode = ScaleMode::Smoke;
    let mut state = seed(key, project, mode).await?;

    let result = match key {
        ScenarioKey::MvccPartialUpdateUntouched
        | ScenarioKey::MvccMutatedBytes950k
        | ScenarioKey::MvccPointGetLatest
        | ScenarioKey::MvccPointGetReadTime
        | ScenarioKey::MvccPartialUpdateNestedMaps
        | ScenarioKey::MvccBatchGetSingle
        | ScenarioKey::MvccPartialUpdateNestedSubfields
        | ScenarioKey::MvccSetOverwritePartialChange
        | ScenarioKey::MvccSingleVersionNestedMaps => {
            mvcc::verify_smoke(key, mode, &mut state).await
        }
        ScenarioKey::VectorsStoragePartialUpdate
        | ScenarioKey::VectorsFindNearestCosineStandard
        | ScenarioKey::VectorsFindNearestCosineEnterprise
        | ScenarioKey::VectorsFindNearestEuclideanPrefilter
        | ScenarioKey::VectorsFindNearestDotProduct
        | ScenarioKey::VectorsFindNearestPipeline => {
            vectors::verify_smoke(key, mode, &mut state).await
        }
        ScenarioKey::QueriesStructuredFull
        | ScenarioKey::QueriesStructuredProjected
        | ScenarioKey::QueriesAllDescendants
        | ScenarioKey::QueriesAggregationStandard
        | ScenarioKey::QueriesAggregationEnterprise
        | ScenarioKey::QueriesPipelineFilterSortLimit
        | ScenarioKey::QueriesHighCollectionCount => {
            queries::verify_smoke(key, mode, &mut state).await
        }
        ScenarioKey::ListenersManyListenersFewDocs
        | ScenarioKey::ListenersFewListenersManyDocsEnterLeave
        | ScenarioKey::ListenersFewListenersManyDocsOrderedReset
        | ScenarioKey::ListenersCrossServiceFanOut => {
            listeners::verify_smoke(key, mode, &mut state).await
        }
        ScenarioKey::MultiServiceSimulatedStackStandard
        | ScenarioKey::MultiServiceSimulatedStackEnterprise => {
            multi_service::verify_smoke(key, mode, &mut state).await
        }
    };

    let teardown_res = teardown(project, state).await;
    result?;
    teardown_res
}

pub(crate) fn scale_to_i32(value: usize, label: &str) -> Result<i32, String> {
    i32::try_from(value).map_err(|_| format!("{label} ({value}) exceeds i32::MAX"))
}

pub(crate) fn scale_to_i64(value: usize, label: &str) -> Result<i64, String> {
    i64::try_from(value).map_err(|_| format!("{label} ({value}) exceeds i64::MAX"))
}

pub(crate) fn scale_to_u64(value: usize, label: &str) -> Result<u64, String> {
    u64::try_from(value).map_err(|_| format!("{label} ({value}) exceeds u64::MAX"))
}

pub(crate) async fn send_batched_commits(
    client: &BenchClient,
    db: &str,
    writes: Vec<Write>,
    batch_size: usize,
) -> Result<(), String> {
    for req in batch_commit_requests(db, writes, batch_size) {
        let _summary = client.invoke_raw_ok(&req).await?;
    }
    Ok(())
}

pub(crate) async fn run_unary_requests(state: &ScenarioState) -> Result<SuiteRunStats, String> {
    for req in &state.requests {
        let _summary = state.client.invoke_raw_ok(req).await?;
    }
    Ok(SuiteRunStats::default())
}

pub(crate) fn first_request<'a>(
    state: &'a ScenarioState,
    label: &str,
) -> Result<&'a RawRequest, String> {
    state
        .requests
        .first()
        .ok_or_else(|| format!("{label}: missing prepared request"))
}

pub(crate) async fn wait_all_initial(
    handles: &[RawListenHandle],
    timeout: Duration,
) -> Result<(), String> {
    tokio::time::timeout(
        timeout,
        try_join_all(handles.iter().map(|handle| async move {
            let _ts = handle.wait_until_initial().await?;
            Ok(())
        })),
    )
    .await
    .map_err(|_| format_initial_handles_timeout(handles, timeout))?
}

pub(crate) async fn wait_all_read_time(
    handles: &[RawListenHandle],
    min_ts: &Timestamp,
    timeout: Duration,
) -> Result<(), String> {
    wait_read_times_iter(handles.iter().map(|handle| (handle, min_ts)), timeout).await
}

pub(crate) async fn wait_per_handle_read_times(
    handles: &[RawListenHandle],
    min_timestamps: &[Timestamp],
    timeout: Duration,
) -> Result<(), String> {
    if handles.len() != min_timestamps.len() {
        return Err(format!(
            "mismatched listen handle/timestamp counts ({} vs {})",
            handles.len(),
            min_timestamps.len()
        ));
    }
    wait_read_times_iter(handles.iter().zip(min_timestamps), timeout).await
}

async fn wait_read_times_iter<'a, I>(pairs: I, timeout: Duration) -> Result<(), String>
where
    I: Iterator<Item = (&'a RawListenHandle, &'a Timestamp)> + Clone,
{
    tokio::time::timeout(
        timeout,
        try_join_all(
            pairs
                .clone()
                .map(|(handle, min_ts)| handle.wait_until_read_time(min_ts)),
        ),
    )
    .await
    .map_err(|_| format_read_time_timeout(pairs, timeout))?
}

fn format_initial_handles_timeout(handles: &[RawListenHandle], timeout: Duration) -> String {
    if let Some((idx, handle)) = handles
        .iter()
        .enumerate()
        .find(|(_, handle)| handle.latest_read_time().is_none())
    {
        return format!("stream {idx}: {}", handle.format_timeout_error(timeout));
    }
    handles.first().map_or_else(
        || format!("timed out after {timeout:?} waiting on listen streams"),
        |handle| handle.format_timeout_error(timeout),
    )
}

fn format_read_time_timeout<'a>(
    pairs: impl Iterator<Item = (&'a RawListenHandle, &'a Timestamp)>,
    timeout: Duration,
) -> String {
    let mut first: Option<(usize, &RawListenHandle, &Timestamp)> = None;
    for (idx, (handle, min_ts)) in pairs.enumerate() {
        if first.is_none() {
            first = Some((idx, handle, min_ts));
        }
        if handle.latest_read_time().as_ref() < Some(min_ts) {
            return format!(
                "stream {idx} (expected read_time >= {min_ts:?}): {}",
                handle.format_timeout_error(timeout)
            );
        }
    }
    first.map_or_else(
        || format!("timed out after {timeout:?} waiting on listen streams"),
        |(idx, handle, min_ts)| {
            format!(
                "stream {idx} (expected read_time >= {min_ts:?}): {}",
                handle.format_timeout_error(timeout)
            )
        },
    )
}

pub(crate) async fn close_all_handles(
    handles: Vec<RawListenHandle>,
) -> Result<Vec<ListenCounts>, String> {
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

pub(crate) async fn fetch_doc(client: &BenchClient, doc_name: &str) -> Result<Document, String> {
    let req = build_get_document_request(doc_name.to_owned(), None);
    client
        .invoke_raw_decode::<Document>(&req)
        .await
        .map_err(|status| format!("GetDocument({doc_name}) failed: {status}"))
}

pub(crate) async fn decode_query_docs(
    client: &BenchClient,
    req: &RawRequest,
) -> Result<Vec<Document>, String> {
    let responses: Vec<RunQueryResponse> = client
        .invoke_raw_decode_stream(req)
        .await
        .map_err(|status| format!("RunQuery decode failed: {status}"))?;
    Ok(responses.into_iter().filter_map(|r| r.document).collect())
}

pub(crate) async fn decode_pipeline_docs(
    client: &BenchClient,
    req: &RawRequest,
) -> Result<Vec<Document>, String> {
    let responses: Vec<ExecutePipelineResponse> = client
        .invoke_raw_decode_stream(req)
        .await
        .map_err(|status| format!("ExecutePipeline decode failed: {status}"))?;
    Ok(responses.into_iter().flat_map(|r| r.results).collect())
}

pub(crate) fn assert_doc_count(
    docs: &[Document],
    expected: usize,
    label: &str,
) -> Result<(), String> {
    if docs.len() != expected {
        return Err(format!(
            "{label}: expected {expected} docs, got {}",
            docs.len()
        ));
    }
    Ok(())
}

pub(crate) fn assert_all_have_field(
    docs: &[Document],
    field: &str,
    label: &str,
) -> Result<(), String> {
    for doc in docs {
        if !doc.fields.contains_key(field) {
            return Err(format!("{label}: doc {} missing field '{field}'", doc.name));
        }
    }
    Ok(())
}

pub(crate) fn assert_field_eq(doc: &Document, field: &str, expected: &Value) -> Result<(), String> {
    let actual = doc.fields.get(field);
    if actual != Some(expected) {
        return Err(format!(
            "doc {} field '{field}' expected {expected:?}, got {actual:?}",
            doc.name
        ));
    }
    Ok(())
}

pub(crate) fn assert_eq_val(
    before: Option<&Value>,
    after: Option<&Value>,
    label: &str,
) -> Result<(), String> {
    if before != after {
        return Err(format!("{label}: mismatch ({before:?} vs {after:?})"));
    }
    Ok(())
}

pub(crate) fn assert_update_time_advanced(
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

pub(crate) fn assert_descending_scores(docs: &[Document]) -> Result<(), String> {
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
