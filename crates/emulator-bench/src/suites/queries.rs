//! Suite 3 (`queries`) workload seeding, execution, and Smoke invariant verification.

use googleapis::google::firestore::v1::{RunAggregationQueryResponse, Value};

use super::{
    ScenarioState, SuiteRunStats, assert_all_have_field, assert_descending_scores,
    assert_doc_count, assert_field_eq, decode_pipeline_docs, decode_query_docs, fetch_doc,
    first_request, run_unary_requests, scale_to_i32, scale_to_i64, send_batched_commits,
};
use crate::{
    catalog::{ScaleMode, ScenarioKey, ScenarioScale},
    fixtures::{
        BENCH_SEED, COL_QUERIES_FLAT, COL_QUERIES_HIGH_TARGET, SMOKE_QUERY_BASE_SCORE, SplitMix64,
        build_aggregation_query_request, build_all_descendants_query_request,
        build_high_collection_count_seed_writes, build_queries_flat_seed_writes,
        build_queries_pipeline_request, build_queries_subcollection_seed_writes,
        build_structured_flat_query_request, doc_id, doc_path, inbox_documents_collection,
    },
};

pub(crate) async fn seed(
    key: ScenarioKey,
    mode: ScaleMode,
    db: &str,
    state: &mut ScenarioState,
) -> Result<(), String> {
    match key.descriptor().scale(mode) {
        ScenarioScale::FlatQuery {
            docs,
            limit,
            payload_bytes,
        } => {
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0311);
            let writes = build_queries_flat_seed_writes(
                &state.root,
                COL_QUERIES_FLAT,
                docs,
                payload_bytes,
                mode,
                &mut rng,
            );
            send_batched_commits(&state.client, db, writes, 100).await?;
            let req = match key {
                ScenarioKey::QueriesStructuredFull => build_structured_flat_query_request(
                    &state.root,
                    COL_QUERIES_FLAT,
                    scale_to_i32(limit, "limit")?,
                    false,
                ),
                ScenarioKey::QueriesStructuredProjected => build_structured_flat_query_request(
                    &state.root,
                    COL_QUERIES_FLAT,
                    scale_to_i32(limit, "limit")?,
                    true,
                ),
                ScenarioKey::QueriesPipelineFilterSortLimit => {
                    build_queries_pipeline_request(&state.root, scale_to_i64(limit, "limit")?)
                }
                _ => unreachable!("unexpected key for FlatQuery scale: {key:?}"),
            };
            state.requests.push(req);
        }
        ScenarioScale::Aggregation {
            docs,
            payload_bytes,
        } => {
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0311);
            let writes = build_queries_flat_seed_writes(
                &state.root,
                COL_QUERIES_FLAT,
                docs,
                payload_bytes,
                mode,
                &mut rng,
            );
            send_batched_commits(&state.client, db, writes, 100).await?;
            state
                .requests
                .push(build_aggregation_query_request(&state.root));
        }
        ScenarioScale::AllDescendantsQuery {
            parents,
            items_per_parent,
            limit,
        } => {
            let writes = build_queries_subcollection_seed_writes(
                &state.root,
                parents,
                items_per_parent,
                mode,
            );
            send_batched_commits(&state.client, db, writes, 100).await?;
            state.requests.push(build_all_descendants_query_request(
                &state.root,
                scale_to_i32(limit, "limit")?,
            ));
        }
        ScenarioScale::HighCollectionCountQuery {
            target_docs,
            extra_collections,
            limit,
            payload_bytes,
        } => {
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0324);
            let writes = build_high_collection_count_seed_writes(
                &state.root,
                target_docs,
                extra_collections,
                payload_bytes,
                mode,
                &mut rng,
            );
            send_batched_commits(&state.client, db, writes, 100).await?;
            state.requests.push(build_structured_flat_query_request(
                &state.root,
                COL_QUERIES_HIGH_TARGET,
                scale_to_i32(limit, "limit")?,
                false,
            ));
        }
        other => unreachable!("unexpected scale {other:?} for queries scenario {key:?}"),
    }

    Ok(())
}

pub(crate) async fn run_measured(state: &mut ScenarioState) -> Result<SuiteRunStats, String> {
    run_unary_requests(state).await
}

pub(crate) async fn verify_smoke(
    key: ScenarioKey,
    mode: ScaleMode,
    state: &mut ScenarioState,
) -> Result<(), String> {
    let canonical_id = key.descriptor().canonical_id;
    let _stats = run_measured(state).await?;
    let req = first_request(state, canonical_id)?;

    match (key, key.descriptor().scale(mode)) {
        (ScenarioKey::QueriesStructuredFull, ScenarioScale::FlatQuery { docs, limit, .. }) => {
            let found = decode_query_docs(&state.client, req).await?;
            assert_doc_count(&found, docs.min(limit), canonical_id)?;
            assert_all_have_field(&found, "blob_text", canonical_id)
        }
        (ScenarioKey::QueriesStructuredProjected, ScenarioScale::FlatQuery { docs, limit, .. }) => {
            let found = decode_query_docs(&state.client, req).await?;
            assert_doc_count(&found, docs.min(limit), canonical_id)?;
            for doc in &found {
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
        (
            ScenarioKey::QueriesAllDescendants,
            ScenarioScale::AllDescendantsQuery {
                parents,
                items_per_parent,
                limit,
            },
        ) => {
            let found = decode_query_docs(&state.client, req).await?;
            assert_doc_count(
                &found,
                (parents * items_per_parent).min(limit),
                canonical_id,
            )?;
            assert_descending_scores(&found)
        }
        (
            ScenarioKey::QueriesAggregationStandard | ScenarioKey::QueriesAggregationEnterprise,
            ScenarioScale::Aggregation { docs, .. },
        ) => {
            let resp: RunAggregationQueryResponse = state
                .client
                .invoke_raw_decode(req)
                .await
                .map_err(|s| format!("aggregation decode failed: {s}"))?;
            let fields = resp
                .result
                .ok_or_else(|| "missing AggregationResult".to_owned())?
                .aggregate_fields;
            let docs_i64 = scale_to_i64(docs, "docs")?;
            let docs_f64 = f64::from(
                u32::try_from(docs).map_err(|_| format!("docs ({docs}) exceeds u32::MAX"))?,
            );
            let expected_sum: i64 = (0..docs_i64).map(|idx| SMOKE_QUERY_BASE_SCORE + idx).sum();
            let expected_avg = (expected_sum as f64) / docs_f64;

            if fields.get("count") != Some(&Value::integer(docs_i64)) {
                return Err(format!(
                    "expected COUNT={docs_i64}, got {:?}",
                    fields.get("count")
                ));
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
        (
            ScenarioKey::QueriesPipelineFilterSortLimit,
            ScenarioScale::FlatQuery { docs, limit, .. },
        ) => {
            let found = decode_pipeline_docs(&state.client, req).await?;
            assert_doc_count(&found, docs.min(limit), canonical_id)?;
            assert_descending_scores(&found)
        }
        (
            ScenarioKey::QueriesHighCollectionCount,
            ScenarioScale::HighCollectionCountQuery {
                target_docs,
                extra_collections,
                limit,
                ..
            },
        ) => {
            let found = decode_query_docs(&state.client, req).await?;
            assert_doc_count(&found, target_docs.min(limit), canonical_id)?;
            assert_descending_scores(&found)?;
            let expected_prefix = format!("{}/{COL_QUERIES_HIGH_TARGET}/", state.root);
            for doc in &found {
                if !doc.name.starts_with(&expected_prefix) {
                    return Err(format!(
                        "{canonical_id}: unexpected doc path '{}' (expected prefix \
                         '{expected_prefix}')",
                        doc.name
                    ));
                }
            }

            // Verify the extra nested inbox collections were actually persisted.
            let last_inbox = extra_collections
                .checked_sub(1)
                .ok_or_else(|| format!("{canonical_id}: extra_collections must be > 0"))?;
            let inbox_doc = doc_path(
                &state.root,
                &inbox_documents_collection(last_inbox),
                &doc_id(0),
            );
            let inbox = fetch_doc(&state.client, &inbox_doc).await?;
            assert_field_eq(&inbox, "delivered", &Value::boolean(true))?;
            assert_field_eq(
                &inbox,
                "seq",
                &Value::integer(scale_to_i64(last_inbox, "last_inbox")?),
            )
        }
        _ => unreachable!("unexpected scale for queries::verify_smoke: {key:?}"),
    }
}
