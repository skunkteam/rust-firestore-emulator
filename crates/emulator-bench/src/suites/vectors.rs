//! Suite 2 (`vectors`) workload seeding, execution, and Smoke invariant verification.

use googleapis::google::firestore::v1::{Value, structured_query::find_nearest::DistanceMeasure};

use super::{
    ScenarioState, SuiteRunStats, assert_all_have_field, assert_doc_count, assert_eq_val,
    assert_field_eq, assert_update_time_advanced, decode_pipeline_docs, decode_query_docs,
    fetch_doc, first_request, run_unary_requests, scale_to_i32, scale_to_i64, send_batched_commits,
};
use crate::{
    catalog::{ScaleMode, ScenarioKey, ScenarioScale},
    fixtures::{
        BENCH_SEED, COL_VEC_768, COL_VEC_1536, COL_VEC_UPDATE, SplitMix64,
        build_find_nearest_pipeline_request, build_find_nearest_query_request,
        build_rev_partial_update_requests, build_vector_seed_writes, doc_id, doc_path,
    },
};

pub(crate) async fn seed(
    key: ScenarioKey,
    mode: ScaleMode,
    db: &str,
    state: &mut ScenarioState,
) -> Result<(), String> {
    match key.descriptor().scale(mode) {
        ScenarioScale::VectorWrite {
            docs,
            updates,
            dims,
            category_mod,
        } => {
            let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0205);
            let writes = build_vector_seed_writes(
                &state.root,
                COL_VEC_UPDATE,
                docs,
                dims,
                category_mod,
                0,
                &mut rng,
            );
            send_batched_commits(&state.client, db, writes, 100).await?;
            state.requests =
                build_rev_partial_update_requests(&state.root, COL_VEC_UPDATE, docs, updates);
        }
        ScenarioScale::VectorSearch {
            docs,
            dims,
            limit,
            payload_bytes,
            category_mod,
        } => match key {
            ScenarioKey::VectorsFindNearestCosineStandard
            | ScenarioKey::VectorsFindNearestCosineEnterprise
            | ScenarioKey::VectorsFindNearestDotProduct => {
                let (seed_xor, measure) = match key {
                    ScenarioKey::VectorsFindNearestCosineStandard
                    | ScenarioKey::VectorsFindNearestCosineEnterprise => {
                        (0x0206, DistanceMeasure::Cosine)
                    }
                    ScenarioKey::VectorsFindNearestDotProduct => {
                        (0x0209, DistanceMeasure::DotProduct)
                    }
                    _ => unreachable!(),
                };
                let mut rng = SplitMix64::new(BENCH_SEED ^ seed_xor);
                let writes = build_vector_seed_writes(
                    &state.root,
                    COL_VEC_1536,
                    docs,
                    dims,
                    category_mod,
                    payload_bytes,
                    &mut rng,
                );
                send_batched_commits(&state.client, db, writes, 100).await?;
                let query_vec = rng.unit_vector(dims);
                state.requests.push(build_find_nearest_query_request(
                    &state.root,
                    COL_VEC_1536,
                    query_vec,
                    measure,
                    scale_to_i32(limit, "limit")?,
                    None,
                ));
            }
            ScenarioKey::VectorsFindNearestEuclideanPrefilter => {
                let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0208);
                let writes = build_vector_seed_writes(
                    &state.root,
                    COL_VEC_768,
                    docs,
                    dims,
                    category_mod,
                    payload_bytes,
                    &mut rng,
                );
                send_batched_commits(&state.client, db, writes, 100).await?;
                let query_vec = rng.unit_vector(dims);
                state.requests.push(build_find_nearest_query_request(
                    &state.root,
                    COL_VEC_768,
                    query_vec,
                    DistanceMeasure::Euclidean,
                    scale_to_i32(limit, "limit")?,
                    Some("c0"),
                ));
            }
            ScenarioKey::VectorsFindNearestPipeline => {
                let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0210);
                let writes = build_vector_seed_writes(
                    &state.root,
                    COL_VEC_1536,
                    docs,
                    dims,
                    category_mod,
                    payload_bytes,
                    &mut rng,
                );
                send_batched_commits(&state.client, db, writes, 100).await?;
                let query_vec = rng.unit_vector(dims);
                state.requests.push(build_find_nearest_pipeline_request(
                    &state.root,
                    COL_VEC_1536,
                    query_vec,
                    scale_to_i64(limit, "limit")?,
                ));
            }
            _ => unreachable!("unexpected key for VectorSearch scale: {key:?}"),
        },
        other => unreachable!("unexpected scale {other:?} for vectors scenario {key:?}"),
    }

    Ok(())
}

pub(crate) async fn run_measured(
    key: ScenarioKey,
    mode: ScaleMode,
    state: &mut ScenarioState,
) -> Result<SuiteRunStats, String> {
    match key {
        ScenarioKey::VectorsStoragePartialUpdate
        | ScenarioKey::VectorsFindNearestCosineStandard
        | ScenarioKey::VectorsFindNearestCosineEnterprise
        | ScenarioKey::VectorsFindNearestEuclideanPrefilter
        | ScenarioKey::VectorsFindNearestDotProduct => run_unary_requests(state).await,
        ScenarioKey::VectorsFindNearestPipeline => {
            let req = first_request(state, key.descriptor().canonical_id)?;
            let summary = state.client.invoke_raw_ok(req).await?;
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
        _ => unreachable!("unexpected key in vectors::run_measured: {key:?}"),
    }
}

pub(crate) async fn verify_smoke(
    key: ScenarioKey,
    mode: ScaleMode,
    state: &mut ScenarioState,
) -> Result<(), String> {
    let canonical_id = key.descriptor().canonical_id;
    match (key, key.descriptor().scale(mode)) {
        (ScenarioKey::VectorsStoragePartialUpdate, ScenarioScale::VectorWrite { updates, .. }) => {
            let doc_name = doc_path(&state.root, COL_VEC_UPDATE, &doc_id(0));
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
                before.fields.get("embedding"),
                after.fields.get("embedding"),
                "untouched embedding preserved",
            )
        }
        (
            ScenarioKey::VectorsFindNearestCosineStandard
            | ScenarioKey::VectorsFindNearestCosineEnterprise
            | ScenarioKey::VectorsFindNearestDotProduct,
            ScenarioScale::VectorSearch { docs, limit, .. },
        ) => {
            let _stats = run_measured(key, mode, state).await?;
            let req = first_request(state, canonical_id)?;
            let found = decode_query_docs(&state.client, req).await?;
            assert_doc_count(&found, docs.min(limit), canonical_id)?;
            assert_all_have_field(&found, "dist", canonical_id)
        }
        (
            ScenarioKey::VectorsFindNearestEuclideanPrefilter,
            ScenarioScale::VectorSearch {
                docs,
                limit,
                category_mod,
                ..
            },
        ) => {
            let _stats = run_measured(key, mode, state).await?;
            let req = first_request(state, canonical_id)?;
            let found = decode_query_docs(&state.client, req).await?;
            let expected = docs.div_ceil(category_mod.max(1)).min(limit);
            assert_doc_count(&found, expected, canonical_id)?;
            assert_all_have_field(&found, "dist", canonical_id)?;
            for doc in &found {
                assert_field_eq(doc, "category", &Value::string("c0"))?;
            }
            Ok(())
        }
        (
            ScenarioKey::VectorsFindNearestPipeline,
            ScenarioScale::VectorSearch { docs, limit, .. },
        ) => {
            let _stats = run_measured(key, mode, state).await?;
            let req = first_request(state, canonical_id)?;
            let found = decode_pipeline_docs(&state.client, req).await?;
            assert_doc_count(&found, docs.min(limit), canonical_id)?;
            assert_all_have_field(&found, "dist", canonical_id)
        }
        _ => unreachable!("unexpected scale for vectors::verify_smoke: {key:?}"),
    }
}
