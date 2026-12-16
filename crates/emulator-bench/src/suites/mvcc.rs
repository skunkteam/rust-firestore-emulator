//! Suite 1 (`mvcc`) workload seeding, execution, and Smoke invariant verification.

use googleapis::google::{
    firestore::v1::{
        BatchGetDocumentsResponse, CommitResponse, Document, Value, batch_get_documents_response,
        value::ValueType,
    },
    protobuf::Timestamp,
};

use super::{
    ScenarioState, SuiteRunStats, assert_doc_count, assert_eq_val, assert_field_eq,
    assert_update_time_advanced, decode_query_docs, expected_min_retained_blob_bytes, fetch_doc,
    first_request, run_unary_requests, scale_to_i64, scale_to_u64, send_batched_commits,
};
use crate::{
    catalog::{ScaleMode, ScenarioKey, ScenarioScale},
    fixtures::{
        BENCH_SEED, BLOB_FILL_BYTE, COL_MVCC_BLOBS, COL_MVCC_NESTED_MAPS,
        COL_MVCC_NESTED_SUBFIELDS, COL_MVCC_SET_OVERWRITE, COL_MVCC_SINGLE_VERSION,
        COL_MVCC_UNTOUCHED, COL_MVCC_VERSIONS, RPC_COMMIT, SplitMix64, batch_commit_requests,
        build_batch_get_documents_request, build_blob_commit_frame, build_collection_scan_request,
        build_get_document_request, build_mvcc_blob_seed_writes,
        build_mvcc_nested_maps_seed_writes, build_mvcc_nested_maps_seed_writes_in,
        build_mvcc_nested_subfields_seed_writes, build_mvcc_set_overwrite_workload,
        build_mvcc_untouched_seed_writes, build_mvcc_versions_seed_batches,
        build_nested_maps_partial_update_requests, build_nested_subfields_partial_update_requests,
        build_rev_partial_update_requests, doc_id, doc_path,
    },
    wire::RawRequest,
};

pub(crate) async fn seed(
    key: ScenarioKey,
    mode: ScaleMode,
    db: &str,
    state: &mut ScenarioState,
) -> Result<(), String> {
    match key.descriptor().scale(mode) {
        ScenarioScale::MvccWrite {
            docs,
            updates,
            payload_bytes,
        } if key == ScenarioKey::MvccPartialUpdateUntouched => {
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0101);
            let writes =
                build_mvcc_untouched_seed_writes(&state.root, docs, payload_bytes, &mut rng);
            send_batched_commits(&state.client, db, writes, 100).await?;
            state.requests =
                build_rev_partial_update_requests(&state.root, COL_MVCC_UNTOUCHED, docs, updates);
        }
        ScenarioScale::MvccWrite {
            docs,
            updates,
            payload_bytes,
        } if key == ScenarioKey::MvccPartialUpdateNestedMaps => {
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0104);
            let writes =
                build_mvcc_nested_maps_seed_writes(&state.root, docs, payload_bytes, &mut rng);
            send_batched_commits(&state.client, db, writes, 100).await?;
            state.requests = build_nested_maps_partial_update_requests(&state.root, docs, updates);
        }
        ScenarioScale::MvccWrite {
            docs,
            updates,
            payload_bytes,
        } if key == ScenarioKey::MvccPartialUpdateNestedSubfields => {
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0126);
            let writes =
                build_mvcc_nested_subfields_seed_writes(&state.root, docs, payload_bytes, &mut rng);
            send_batched_commits(&state.client, db, writes, 100).await?;
            state.requests =
                build_nested_subfields_partial_update_requests(&state.root, docs, updates);
        }
        ScenarioScale::MvccWrite {
            docs,
            updates,
            payload_bytes,
        } if key == ScenarioKey::MvccSetOverwritePartialChange => {
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0127);
            let (writes, requests) = build_mvcc_set_overwrite_workload(
                &state.root,
                docs,
                updates,
                payload_bytes,
                &mut rng,
            );
            send_batched_commits(&state.client, db, writes, 100).await?;
            state.requests = requests;
        }
        ScenarioScale::MvccInsert {
            docs,
            payload_bytes,
        } if key == ScenarioKey::MvccSingleVersionNestedMaps => {
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0128);
            let writes = build_mvcc_nested_maps_seed_writes_in(
                &state.root,
                COL_MVCC_SINGLE_VERSION,
                docs,
                payload_bytes,
                &mut rng,
            );
            state.requests = batch_commit_requests(db, writes, 100);
        }
        ScenarioScale::MvccWrite {
            docs,
            payload_bytes,
            ..
        } if key == ScenarioKey::MvccMutatedBytes950k => {
            let writes = build_mvcc_blob_seed_writes(&state.root, docs, payload_bytes);
            send_batched_commits(&state.client, db, writes, 100).await?;
            state.doc_paths = (0..docs)
                .map(|idx| doc_path(&state.root, COL_MVCC_BLOBS, &doc_id(idx)))
                .collect();
        }
        ScenarioScale::MvccPointGet {
            docs,
            revisions,
            pad_bytes,
        } => {
            let midpoint_rev = (revisions / 2).max(1);
            let batches = build_mvcc_versions_seed_batches(&state.root, docs, revisions, pad_bytes);
            let mut midpoint_ts: Option<Timestamp> = None;

            for (idx, req) in batches.iter().enumerate() {
                let resp: CommitResponse = state
                    .client
                    .invoke_raw_decode(req)
                    .await
                    .map_err(|status| format!("MVCC version seed commit failed: {status}"))?;
                if idx + 1 == midpoint_rev {
                    midpoint_ts = resp.commit_time;
                }
            }

            let target_doc = doc_path(&state.root, COL_MVCC_VERSIONS, &doc_id(0));
            match key {
                ScenarioKey::MvccPointGetLatest => {
                    state
                        .requests
                        .push(build_get_document_request(target_doc, None));
                }
                ScenarioKey::MvccPointGetReadTime => {
                    let ts = midpoint_ts.ok_or_else(|| {
                        format!("missing midpoint commit_time at revision {midpoint_rev}")
                    })?;
                    state.seed_read_time = Some(ts);
                    state
                        .requests
                        .push(build_get_document_request(target_doc, Some(ts)));
                }
                ScenarioKey::MvccBatchGetSingle => {
                    state.requests.push(build_batch_get_documents_request(
                        &state.root,
                        vec![target_doc],
                    ));
                }
                _ => unreachable!("unexpected key for MvccPointGet scale: {key:?}"),
            }
        }
        other => unreachable!("unexpected scale {other:?} for mvcc scenario {key:?}"),
    }

    Ok(())
}

pub(crate) async fn run_measured(
    key: ScenarioKey,
    mode: ScaleMode,
    state: &mut ScenarioState,
) -> Result<SuiteRunStats, String> {
    match key {
        ScenarioKey::MvccPartialUpdateUntouched
        | ScenarioKey::MvccPartialUpdateNestedMaps
        | ScenarioKey::MvccPartialUpdateNestedSubfields
        | ScenarioKey::MvccSetOverwritePartialChange
        | ScenarioKey::MvccSingleVersionNestedMaps
        | ScenarioKey::MvccPointGetLatest
        | ScenarioKey::MvccPointGetReadTime
        | ScenarioKey::MvccBatchGetSingle => run_unary_requests(state).await,
        ScenarioKey::MvccMutatedBytes950k => {
            let ScenarioScale::MvccWrite {
                updates,
                payload_bytes,
                ..
            } = key.descriptor().scale(mode)
            else {
                unreachable!("unexpected scale for MvccMutatedBytes950k");
            };
            for rev in 1..=updates {
                for path in &state.doc_paths {
                    let frame = build_blob_commit_frame(path, rev, payload_bytes);
                    let req = RawRequest::from_frame(RPC_COMMIT, frame);
                    let _summary = state.client.invoke_raw_ok(&req).await?;
                    drop(req);
                }
            }
            Ok(SuiteRunStats::default())
        }
        _ => unreachable!("unexpected key in mvcc::run_measured: {key:?}"),
    }
}

pub(crate) async fn verify_smoke(
    key: ScenarioKey,
    mode: ScaleMode,
    state: &mut ScenarioState,
) -> Result<(), String> {
    let canonical_id = key.descriptor().canonical_id;
    match (key, key.descriptor().scale(mode)) {
        (ScenarioKey::MvccPartialUpdateUntouched, ScenarioScale::MvccWrite { updates, .. }) => {
            let doc_name = doc_path(&state.root, COL_MVCC_UNTOUCHED, &doc_id(0));
            let before = fetch_doc(&state.client, &doc_name).await?;
            assert_field_eq(&before, "rev", &Value::integer(0))?;
            let _stats = run_measured(key, mode, state).await?;
            let after = fetch_doc(&state.client, &doc_name).await?;
            assert_update_time_advanced(&before, &after, canonical_id)?;
            assert_field_eq(
                &after,
                "rev",
                &Value::integer(scale_to_i64(updates, "updates")?),
            )?;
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
        (ScenarioKey::MvccPartialUpdateNestedMaps, ScenarioScale::MvccWrite { updates, .. }) => {
            const UNTOUCHED_FIELDS: [&str; 8] = [
                "task_id",
                "correlation_id",
                "error",
                "created_at",
                "routing",
                "trace",
                "payload",
                "labels",
            ];
            let doc_name = doc_path(&state.root, COL_MVCC_NESTED_MAPS, &doc_id(0));
            let before = fetch_doc(&state.client, &doc_name).await?;
            assert_field_count(&before, 10, "seeded", canonical_id)?;
            assert_field_eq(&before, "rev", &Value::integer(0))?;
            assert_field_eq(&before, "status", &Value::string("pending"))?;
            for field in UNTOUCHED_FIELDS {
                if !before.fields.contains_key(field) {
                    return Err(format!(
                        "{canonical_id}: seeded doc missing untouched field '{field}'"
                    ));
                }
            }
            let _stats = run_measured(key, mode, state).await?;
            let after = fetch_doc(&state.client, &doc_name).await?;
            assert_update_time_advanced(&before, &after, canonical_id)?;
            assert_field_count(&after, 10, "post-update", canonical_id)?;
            assert_field_eq(
                &after,
                "rev",
                &Value::integer(scale_to_i64(updates, "updates")?),
            )?;
            assert_field_eq(
                &after,
                "status",
                &Value::string(format!("step_{}", updates % 4)),
            )?;
            for field in UNTOUCHED_FIELDS {
                assert_eq_val(
                    before.fields.get(field),
                    after.fields.get(field),
                    &format!("untouched {field} preserved"),
                )?;
            }
            Ok(())
        }
        (
            ScenarioKey::MvccMutatedBytes950k,
            ScenarioScale::MvccWrite {
                docs,
                updates,
                payload_bytes,
            },
        ) => {
            let expected_floor = expected_min_retained_blob_bytes(key, mode)
                .ok_or_else(|| "expected blob floor for MvccMutatedBytes950k".to_owned())?;
            let docs_u64 = scale_to_u64(docs, "docs")?;
            let updates_u64 = scale_to_u64(updates, "updates")?;
            let payload_u64 = scale_to_u64(payload_bytes, "payload_bytes")?;
            let computed_floor = docs_u64
                .checked_mul(updates_u64)
                .and_then(|n| n.checked_mul(payload_u64))
                .ok_or_else(|| "smoke blob floor overflow".to_owned())?;
            if expected_floor != computed_floor {
                return Err(format!(
                    "unexpected smoke blob floor {expected_floor} (expected {computed_floor})"
                ));
            }
            let doc_name = doc_path(&state.root, COL_MVCC_BLOBS, &doc_id(0));
            let before = fetch_doc(&state.client, &doc_name).await?;
            assert_field_eq(&before, "rev", &Value::integer(0))?;
            let _stats = run_measured(key, mode, state).await?;
            let after = fetch_doc(&state.client, &doc_name).await?;
            assert_update_time_advanced(&before, &after, canonical_id)?;
            assert_field_eq(
                &after,
                "rev",
                &Value::integer(scale_to_i64(updates, "updates")?),
            )?;
            let blob = after
                .fields
                .get("blob")
                .and_then(|v| match &v.value_type {
                    Some(ValueType::BytesValue(b)) => Some(b),
                    _ => None,
                })
                .ok_or_else(|| "missing BytesValue 'blob' after update".to_owned())?;
            let mutated_idx = updates % payload_bytes;
            if blob.len() != payload_bytes
                || blob.get(mutated_idx).copied() != Some(BLOB_FILL_BYTE ^ 1)
            {
                return Err("mutated blob bytes mismatch in Smoke".to_owned());
            }
            Ok(())
        }
        (ScenarioKey::MvccPointGetLatest, ScenarioScale::MvccPointGet { revisions, .. }) => {
            let _stats = run_measured(key, mode, state).await?;
            let req = first_request(state, canonical_id)?;
            let doc: Document = state
                .client
                .invoke_raw_decode(req)
                .await
                .map_err(|s| format!("{canonical_id} decode failed: {s}"))?;
            assert_field_eq(
                &doc,
                "rev",
                &Value::integer(scale_to_i64(revisions, "revisions")?),
            )
        }
        (ScenarioKey::MvccPointGetReadTime, ScenarioScale::MvccPointGet { revisions, .. }) => {
            let _stats = run_measured(key, mode, state).await?;
            let req = first_request(state, canonical_id)?;
            let doc: Document = state
                .client
                .invoke_raw_decode(req)
                .await
                .map_err(|s| format!("{canonical_id} decode failed: {s}"))?;
            let midpoint_rev = (revisions / 2).max(1);
            assert_field_eq(
                &doc,
                "rev",
                &Value::integer(scale_to_i64(midpoint_rev, "midpoint_rev")?),
            )?;
            if doc.update_time != state.seed_read_time {
                return Err(format!(
                    "expected read_time doc update_time {:?}, got {:?}",
                    state.seed_read_time, doc.update_time
                ));
            }
            Ok(())
        }
        (ScenarioKey::MvccBatchGetSingle, ScenarioScale::MvccPointGet { revisions, .. }) => {
            let _stats = run_measured(key, mode, state).await?;
            let req = first_request(state, canonical_id)?;
            let responses: Vec<BatchGetDocumentsResponse> = state
                .client
                .invoke_raw_decode_stream(req)
                .await
                .map_err(|s| format!("{canonical_id} decode failed: {s}"))?;
            if responses.len() != 1 {
                return Err(format!(
                    "{canonical_id}: expected 1 BatchGetDocumentsResponse, got {}",
                    responses.len()
                ));
            }
            let doc = match responses.into_iter().next().and_then(|r| r.result) {
                Some(batch_get_documents_response::Result::Found(doc)) => doc,
                other => {
                    return Err(format!(
                        "{canonical_id}: expected Found(doc), got {other:?}"
                    ));
                }
            };
            assert_field_eq(
                &doc,
                "rev",
                &Value::integer(scale_to_i64(revisions, "revisions")?),
            )
        }
        (
            ScenarioKey::MvccPartialUpdateNestedSubfields,
            ScenarioScale::MvccWrite {
                updates,
                payload_bytes,
                ..
            },
        ) => verify_smoke_nested_subfields(key, mode, state, updates, payload_bytes).await,
        (
            ScenarioKey::MvccSetOverwritePartialChange,
            ScenarioScale::MvccWrite {
                updates,
                payload_bytes,
                ..
            },
        ) => verify_smoke_set_overwrite(key, mode, state, updates, payload_bytes).await,
        (
            ScenarioKey::MvccSingleVersionNestedMaps,
            ScenarioScale::MvccInsert {
                docs,
                payload_bytes,
            },
        ) => verify_smoke_single_version_nested_maps(key, mode, state, docs, payload_bytes).await,
        _ => unreachable!("unexpected scale for mvcc::verify_smoke: {key:?}"),
    }
}

async fn verify_smoke_nested_subfields(
    key: ScenarioKey,
    mode: ScaleMode,
    state: &mut ScenarioState,
    updates: usize,
    payload_bytes: usize,
) -> Result<(), String> {
    let canonical_id = key.descriptor().canonical_id;
    let doc_name = doc_path(&state.root, COL_MVCC_NESTED_SUBFIELDS, &doc_id(0));
    let before = fetch_doc(&state.client, &doc_name).await?;
    assert_field_count(&before, 4, "seeded", canonical_id)?;
    assert_nested_map_len(&before, &["state"], 4, "seeded", canonical_id)?;
    assert_field_eq(&before, "rev", &Value::integer(0))?;
    assert_nested_field_eq(&before, &["state", "code"], &Value::string("queued"))?;
    assert_nested_field_eq(&before, &["state", "retry_count"], &Value::integer(0))?;
    assert_string_field_len(
        nested_field(&before, &["state", "log"])?,
        payload_bytes,
        "state.log",
        canonical_id,
    )?;
    for path in [
        &["counters", "jobs", "default", "runs"][..],
        &["counters", "jobs", "default", "ok"][..],
        &["counters", "jobs", "other", "runs"][..],
        &["counters", "jobs", "other", "ok"][..],
    ] {
        assert_nested_field_eq(&before, path, &Value::integer(0))?;
    }

    let _stats = run_measured(key, mode, state).await?;
    let after = fetch_doc(&state.client, &doc_name).await?;
    assert_update_time_advanced(&before, &after, canonical_id)?;
    assert_field_count(&after, 4, "post-update", canonical_id)?;
    assert_nested_map_len(&after, &["state"], 4, "post-update", canonical_id)?;

    let updates_i64 = scale_to_i64(updates, "updates")?;
    assert_nested_field_eq(
        &after,
        &["state", "code"],
        &Value::string(format!("step_{}", updates % 4)),
    )?;
    assert_nested_field_eq(
        &after,
        &["state", "retry_count"],
        &Value::integer(updates_i64),
    )?;
    assert_nested_field_eq(
        &after,
        &["counters", "jobs", "default", "runs"],
        &Value::integer(updates_i64),
    )?;

    for path in [
        &["rev"][..],
        &["task_id"][..],
        &["state", "log"][..],
        &["state", "meta"][..],
        &["counters", "jobs", "default", "ok"][..],
        &["counters", "jobs", "other"][..],
    ] {
        assert_nested_field_preserved(&before, &after, path)?;
    }
    Ok(())
}

async fn verify_smoke_set_overwrite(
    key: ScenarioKey,
    mode: ScaleMode,
    state: &mut ScenarioState,
    updates: usize,
    payload_bytes: usize,
) -> Result<(), String> {
    let canonical_id = key.descriptor().canonical_id;
    let doc_name = doc_path(&state.root, COL_MVCC_SET_OVERWRITE, &doc_id(0));
    let before = fetch_doc(&state.client, &doc_name).await?;
    assert_field_count(&before, 4, "seeded", canonical_id)?;
    assert_nested_map_len(&before, &["state"], 3, "seeded", canonical_id)?;
    assert_field_eq(&before, "rev", &Value::integer(0))?;
    assert_nested_field_eq(&before, &["state", "code"], &Value::string("queued"))?;
    assert_string_field_len(
        nested_field(&before, &["state", "log"])?,
        payload_bytes,
        "state.log",
        canonical_id,
    )?;
    let _ = nested_field(&before, &["state", "meta", "worker"])?;
    let _ = nested_field(&before, &["routing", "service"])?;
    let _ = nested_field(&before, &["metadata", "schema"])?;

    let _stats = run_measured(key, mode, state).await?;
    let after = fetch_doc(&state.client, &doc_name).await?;
    assert_update_time_advanced(&before, &after, canonical_id)?;
    assert_field_count(&after, 4, "post-update", canonical_id)?;
    assert_nested_map_len(&after, &["state"], 3, "post-update", canonical_id)?;

    assert_field_eq(
        &after,
        "rev",
        &Value::integer(scale_to_i64(updates, "updates")?),
    )?;
    assert_nested_field_eq(
        &after,
        &["state", "code"],
        &Value::string(format!("step_{}", updates % 4)),
    )?;
    for path in [
        &["state", "log"][..],
        &["state", "meta"][..],
        &["routing"][..],
        &["metadata"][..],
    ] {
        assert_nested_field_preserved(&before, &after, path)?;
    }
    Ok(())
}

async fn verify_smoke_single_version_nested_maps(
    key: ScenarioKey,
    mode: ScaleMode,
    state: &mut ScenarioState,
    docs: usize,
    payload_bytes: usize,
) -> Result<(), String> {
    let canonical_id = key.descriptor().canonical_id;
    let scan_req = build_collection_scan_request(&state.root, COL_MVCC_SINGLE_VERSION);
    let before_docs = decode_query_docs(&state.client, &scan_req).await?;
    assert_doc_count(&before_docs, 0, &format!("{canonical_id} pre-run_measured"))?;
    let expected_batches = docs.div_ceil(100);
    if state.requests.len() != expected_batches {
        return Err(format!(
            "{canonical_id}: expected {expected_batches} pre-encoded batch(es), got {}",
            state.requests.len()
        ));
    }

    let _stats = run_measured(key, mode, state).await?;
    let after_docs = decode_query_docs(&state.client, &scan_req).await?;
    assert_doc_count(&after_docs, docs, canonical_id)?;

    for idx in 0..docs {
        let name = doc_path(&state.root, COL_MVCC_SINGLE_VERSION, &doc_id(idx));
        let doc = fetch_doc(&state.client, &name).await?;
        assert_field_count(&doc, 10, "inserted", canonical_id)?;
        assert_field_eq(&doc, "rev", &Value::integer(0))?;
        assert_nested_field_eq(
            &doc,
            &["routing", "service"],
            &Value::string(format!("svc_{:02}", idx % 35)),
        )?;
        assert_nested_field_eq(&doc, &["routing", "queue"], &Value::string("tasks"))?;
        assert_nested_field_eq(&doc, &["payload", "attempt"], &Value::integer(1))?;
        assert_nested_field_eq(
            &doc,
            &["payload", "metadata", "schema"],
            &Value::string("v1"),
        )?;
        assert_string_field_len(
            nested_field(&doc, &["payload", "entity_key"])?,
            payload_bytes,
            "payload.entity_key",
            canonical_id,
        )?;
    }
    Ok(())
}

fn assert_field_count(
    doc: &Document,
    expected: usize,
    phase: &str,
    canonical_id: &str,
) -> Result<(), String> {
    if doc.fields.len() != expected {
        return Err(format!(
            "{canonical_id}: expected {expected} {phase} top-level fields on {}, got {:?}",
            doc.name,
            doc.fields.keys().collect::<Vec<_>>()
        ));
    }
    Ok(())
}

fn assert_nested_map_len(
    doc: &Document,
    path: &[&str],
    expected: usize,
    phase: &str,
    canonical_id: &str,
) -> Result<(), String> {
    let map = nested_field(doc, path)?.as_map().ok_or_else(|| {
        format!(
            "{canonical_id}: expected map at '{}' on {}",
            path.join("."),
            doc.name
        )
    })?;
    if map.len() != expected {
        return Err(format!(
            "{canonical_id}: expected {expected} {phase} fields in '{}' on {}, got {:?}",
            path.join("."),
            doc.name,
            map.keys().collect::<Vec<_>>()
        ));
    }
    Ok(())
}

fn assert_nested_field_preserved(
    before: &Document,
    after: &Document,
    path: &[&str],
) -> Result<(), String> {
    assert_eq_val(
        Some(nested_field(before, path)?),
        Some(nested_field(after, path)?),
        &format!("untouched {} preserved", path.join(".")),
    )
}

fn nested_field<'a>(doc: &'a Document, path: &[&str]) -> Result<&'a Value, String> {
    let mut current = path
        .first()
        .and_then(|key| doc.fields.get(*key))
        .ok_or_else(|| format!("doc {} missing field '{}'", doc.name, path.join(".")))?;
    for &segment in &path[1..] {
        current = current
            .as_map()
            .and_then(|map| map.get(segment))
            .ok_or_else(|| format!("doc {} missing nested field '{}'", doc.name, path.join(".")))?;
    }
    Ok(current)
}

fn assert_nested_field_eq(doc: &Document, path: &[&str], expected: &Value) -> Result<(), String> {
    let actual = nested_field(doc, path)?;
    if actual != expected {
        return Err(format!(
            "doc {} field '{}' expected {expected:?}, got {actual:?}",
            doc.name,
            path.join(".")
        ));
    }
    Ok(())
}

fn assert_string_field_len(
    value: &Value,
    expected_len: usize,
    field_label: &str,
    canonical_id: &str,
) -> Result<(), String> {
    let actual_len = value.as_string().map(str::len);
    if actual_len != Some(expected_len) {
        return Err(format!(
            "{canonical_id}: expected string '{field_label}' of length {expected_len}, got \
             {actual_len:?}"
        ));
    }
    Ok(())
}
