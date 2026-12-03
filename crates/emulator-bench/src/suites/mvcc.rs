//! Suite 1 (`mvcc`) workload seeding, execution, and Smoke invariant verification.

use googleapis::google::{
    firestore::v1::{
        BatchGetDocumentsResponse, CommitResponse, Document, Value, batch_get_documents_response,
        value::ValueType,
    },
    protobuf::Timestamp,
};

use super::{
    ScenarioState, SuiteRunStats, assert_eq_val, assert_field_eq, assert_update_time_advanced,
    expected_min_retained_blob_bytes, fetch_doc, first_request, run_unary_requests, scale_to_i64,
    scale_to_u64, send_batched_commits,
};
use crate::{
    catalog::{ScaleMode, ScenarioKey, ScenarioScale},
    fixtures::{
        BENCH_SEED, BLOB_FILL_BYTE, COL_MVCC_BLOBS, COL_MVCC_NESTED_MAPS, COL_MVCC_UNTOUCHED,
        COL_MVCC_VERSIONS, RPC_COMMIT, SplitMix64, build_batch_get_documents_request,
        build_blob_commit_frame, build_get_document_request, build_mvcc_blob_seed_writes,
        build_mvcc_nested_maps_seed_writes, build_mvcc_untouched_seed_writes,
        build_mvcc_versions_seed_batches, build_nested_maps_partial_update_requests,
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
            if before.fields.len() != 10 {
                return Err(format!(
                    "{canonical_id}: expected 10 seeded top-level fields, got {:?}",
                    before.fields.keys().collect::<Vec<_>>()
                ));
            }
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
            if after.fields.len() != 10 {
                return Err(format!(
                    "{canonical_id}: expected 10 top-level fields after updates, got {:?}",
                    after.fields.keys().collect::<Vec<_>>()
                ));
            }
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
        _ => unreachable!("unexpected scale for mvcc::verify_smoke: {key:?}"),
    }
}
