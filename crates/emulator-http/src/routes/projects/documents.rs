use std::{collections::HashMap, sync::Arc};

use axum::{
    Json,
    http::{HeaderMap, Method, Uri},
    response::{IntoResponse, Response},
};
use emulator_database::{
    FirestoreDatabase, FirestoreProject,
    projection::{Project, Projection},
    query::Query,
    read_consistency::ReadConsistency,
    reference::{CollectionRef, DocumentRef, Ref},
};
use googleapis::google::{
    firestore::v1::{
        AggregationResult, ListCollectionIdsRequest, ListCollectionIdsResponse,
        ListDocumentsResponse, RunAggregationQueryRequest, RunAggregationQueryResponse,
        RunQueryRequest, RunQueryResponse, Value, run_aggregation_query_request, run_query_request,
        structured_aggregation_query,
    },
    protobuf::Timestamp,
};
use serde_json::json;
use tracing::{Level, Span, instrument};

use super::query_params::{DocumentQueryParams, percent_decode_path_segment};
use crate::error::{RestError, Result, parse_json_body};

const PHASE2_VERBS: &[&str] = &[
    "commit",
    "batchGet",
    "batchWrite",
    "beginTransaction",
    "rollback",
    "executePipeline",
    "partitionQuery",
];

pub(super) async fn dispatch_documents(
    project: &'static FirestoreProject,
    parsed_ref: Ref,
    verb: Option<&str>,
    method: Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Response> {
    let params = DocumentQueryParams::parse(uri.query())?;
    let db = project.database(parsed_ref.root()).await;

    match (method, parsed_ref, verb) {
        (Method::POST, parent @ (Ref::Root(_) | Ref::Document(_)), Some("listCollectionIds")) => {
            handle_list_collection_ids(&db, parent, headers, body).await
        }
        (Method::POST, parent @ (Ref::Root(_) | Ref::Document(_)), Some("runQuery")) => {
            handle_run_query(&db, parent, headers, body).await
        }
        (Method::POST, parent @ (Ref::Root(_) | Ref::Document(_)), Some("runAggregationQuery")) => {
            handle_run_aggregation_query(&db, parent, headers, body).await
        }
        (Method::POST, Ref::Document(_), Some(v)) if PHASE2_VERBS.contains(&v) => {
            Err(RestError::not_implemented(format!(
                "Firestore REST custom verb :{v} is not implemented yet"
            )))
        }
        (Method::GET, Ref::Collection(col_ref), None) => {
            handle_list_documents(&db, col_ref, params).await
        }
        (Method::POST, Ref::Collection(col_ref), None) => {
            handle_create_document(&db, col_ref, params, headers, body).await
        }
        (Method::GET, Ref::Document(doc_ref), None) => {
            handle_get_document(&db, doc_ref, params).await
        }
        (Method::PATCH, Ref::Document(doc_ref), None) => {
            handle_update_document(&db, doc_ref, params, headers, body).await
        }
        (Method::DELETE, Ref::Document(doc_ref), None) => {
            handle_delete_document(&db, doc_ref, params).await
        }
        (method, target_ref, verb) => {
            let suffix = verb.map(|v| format!(":{v}")).unwrap_or_default();
            Err(RestError::not_found_msg(format!(
                "Unsupported Firestore REST operation: {method} {target_ref}{suffix}"
            )))
        }
    }
}

#[instrument(level = Level::DEBUG, skip_all, fields(doc = %doc_ref), err(level = Level::DEBUG))]
async fn handle_get_document(
    db: &Arc<FirestoreDatabase>,
    doc_ref: DocumentRef,
    params: DocumentQueryParams,
) -> Result<Response> {
    let consistency = params.read_consistency()?;
    let projection = params.mask().map(Projection::try_from).transpose()?;
    let doc = db
        .get_doc(&doc_ref, consistency)
        .await?
        .ok_or_else(|| RestError::not_found_msg(format!("Document not found: {doc_ref}")))?;
    Ok(Json(projection.project(&doc)).into_response())
}

#[instrument(level = Level::DEBUG, skip_all, fields(collection = %col_ref), err(level = Level::DEBUG))]
async fn handle_list_documents(
    db: &Arc<FirestoreDatabase>,
    col_ref: CollectionRef,
    params: DocumentQueryParams,
) -> Result<Response> {
    let consistency = params.read_consistency()?;
    let parent = col_ref.parent();
    let leaf_collection_id = col_ref
        .collection_id
        .rsplit('/')
        .next()
        .unwrap_or(&col_ref.collection_id)
        .to_string();
    let mask = params.mask();
    let (documents, next_page_token) = db
        .list_docs(
            parent,
            leaf_collection_id,
            params.page_size.unwrap_or(0),
            params.page_token.unwrap_or_default(),
            params.order_by.unwrap_or_default(),
            mask,
            params.show_missing.unwrap_or(false),
            consistency,
        )
        .await?;
    Ok(Json(ListDocumentsResponse {
        documents,
        next_page_token,
    })
    .into_response())
}

/// Strict local ProtoJSON request body for `CreateDocument` and `UpdateDocument`.
///
/// Enforces `deny_unknown_fields` here rather than on `googleapis::google::firestore::v1::Document`
/// (which remains lenient for response/internal decoding), matching Cloud Firestore's
/// `400 INVALID_ARGUMENT` on unknown JSON fields while accepting and ignoring server-assigned
/// `createTime` / `updateTime`.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
struct DocumentWriteBody {
    name: Option<String>,
    fields: Option<HashMap<String, Value>>,
    create_time: Option<Timestamp>,
    update_time: Option<Timestamp>,
}

fn parse_document_write_body(
    headers: &HeaderMap,
    body: &[u8],
) -> Result<(String, HashMap<String, Value>)> {
    let DocumentWriteBody {
        name,
        fields,
        create_time: _,
        update_time: _,
    } = parse_json_body(headers, body)?;
    Ok((name.unwrap_or_default(), fields.unwrap_or_default()))
}

#[instrument(level = Level::DEBUG, skip_all, fields(collection = %col_ref), err(level = Level::DEBUG))]
async fn handle_create_document(
    db: &Arc<FirestoreDatabase>,
    col_ref: CollectionRef,
    params: DocumentQueryParams,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Response> {
    let (name, fields) = parse_document_write_body(headers, body)?;
    if !name.is_empty() {
        return Err(RestError::bad_request(
            "document.name must not be set on CreateDocument",
        ));
    }
    let mask = params.mask();
    let doc_id = params.document_id.as_deref().unwrap_or("");
    if doc_id.contains('/') {
        return Err(RestError::bad_request("documentId cannot contain '/'"));
    }
    let created = db.create_doc(&col_ref, doc_id, fields, mask).await?;
    Ok(Json(created).into_response())
}

#[instrument(level = Level::DEBUG, skip_all, fields(doc = %doc_ref), err(level = Level::DEBUG))]
async fn handle_update_document(
    db: &Arc<FirestoreDatabase>,
    doc_ref: DocumentRef,
    params: DocumentQueryParams,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Response> {
    let (name, fields) = parse_document_write_body(headers, body)?;
    if !name.is_empty() && name != doc_ref.to_string() {
        return Err(RestError::bad_request(
            "document.name does not match target URL path",
        ));
    }
    let current_document = params.precondition()?;
    let update_mask = params.update_mask();
    let mask = params.mask();
    let updated = db
        .update_doc(&doc_ref, fields, update_mask, current_document, mask)
        .await?;
    Ok(Json(updated).into_response())
}

#[instrument(level = Level::DEBUG, skip_all, fields(doc = %doc_ref), err(level = Level::DEBUG))]
async fn handle_delete_document(
    db: &Arc<FirestoreDatabase>,
    doc_ref: DocumentRef,
    params: DocumentQueryParams,
) -> Result<Response> {
    let current_document = params.precondition()?;
    db.delete_doc(&doc_ref, current_document).await?;
    Ok(Json(json!({})).into_response())
}

#[instrument(level = Level::DEBUG, skip_all, fields(parent = %parent), err(level = Level::DEBUG))]
async fn handle_list_collection_ids(
    db: &Arc<FirestoreDatabase>,
    parent: Ref,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Response> {
    let req: ListCollectionIdsRequest = parse_json_body(headers, body)?;
    if req.consistency_selector.is_some() {
        return Err(RestError::not_implemented(
            "ListCollectionIds with readTime over REST is not implemented yet",
        ));
    }
    let (collection_ids, next_page_token) = db
        .list_collection_ids(&parent, req.page_size, &req.page_token)
        .await?;
    Ok(Json(ListCollectionIdsResponse {
        collection_ids,
        next_page_token,
    })
    .into_response())
}

fn validate_request_parent(req_parent: &str, url_parent: &Ref) -> Result<()> {
    if !req_parent.is_empty() && req_parent != url_parent.to_string() {
        return Err(RestError::bad_request(
            "request.parent does not match target URL path",
        ));
    }
    Ok(())
}

fn ensure_supported_query_options(
    has_explain_options: bool,
    has_request_options: bool,
    has_find_nearest: bool,
) -> Result<()> {
    if has_explain_options {
        return Err(RestError::not_implemented(
            "explainOptions over REST is not implemented",
        ));
    }
    if has_request_options {
        return Err(RestError::not_implemented(
            "requestOptions over REST is not implemented",
        ));
    }
    if has_find_nearest {
        return Err(RestError::not_implemented(
            "StructuredQuery.findNearest over REST is not implemented",
        ));
    }
    Ok(())
}

#[instrument(level = Level::DEBUG, skip_all, fields(parent = %parent), err(level = Level::DEBUG))]
async fn handle_run_query(
    db: &Arc<FirestoreDatabase>,
    parent: Ref,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Response> {
    let req: RunQueryRequest = parse_json_body(headers, body)?;
    validate_request_parent(&req.parent, &parent)?;
    let Some(run_query_request::QueryType::StructuredQuery(structured_query)) = req.query_type
    else {
        return Err(RestError::bad_request(
            "missing structuredQuery in RunQueryRequest",
        ));
    };
    ensure_supported_query_options(
        req.explain_options.is_some(),
        req.request_options.is_some(),
        structured_query.find_nearest.is_some(),
    )?;
    let read_consistency = match req.consistency_selector {
        None => ReadConsistency::Default,
        Some(run_query_request::ConsistencySelector::ReadTime(ts)) => ReadConsistency::ReadTime(ts),
        Some(run_query_request::ConsistencySelector::NewTransaction(_)) => {
            return Err(RestError::not_implemented(
                "newTransaction over REST is not implemented",
            ));
        }
        Some(run_query_request::ConsistencySelector::Transaction(_)) => {
            return Err(RestError::not_implemented(
                "transactional runQuery over REST is not implemented yet",
            ));
        }
    };
    let mut query = Query::from_structured(
        parent,
        structured_query,
        read_consistency,
        db.enterprise_edition(),
    )?;
    let (read_time, docs) = db.run_query(&mut query).await?;
    let responses: Vec<RunQueryResponse> = if docs.is_empty() {
        vec![RunQueryResponse {
            read_time: Some(read_time),
            ..Default::default()
        }]
    } else {
        docs.into_iter()
            .map(|doc| RunQueryResponse {
                document: Some(doc),
                read_time: Some(read_time),
                ..Default::default()
            })
            .collect()
    };
    Ok(Json(responses).into_response())
}

#[instrument(
    level = Level::DEBUG,
    skip_all,
    fields(parent = %parent, agg_count = tracing::field::Empty),
    err(level = Level::DEBUG)
)]
async fn handle_run_aggregation_query(
    db: &Arc<FirestoreDatabase>,
    parent: Ref,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Response> {
    let req: RunAggregationQueryRequest = parse_json_body(headers, body)?;
    validate_request_parent(&req.parent, &parent)?;
    let Some(run_aggregation_query_request::QueryType::StructuredAggregationQuery(agg_query)) =
        req.query_type
    else {
        return Err(RestError::bad_request(
            "missing structuredAggregationQuery in RunAggregationQueryRequest",
        ));
    };
    let Some(structured_aggregation_query::QueryType::StructuredQuery(structured_query)) =
        agg_query.query_type
    else {
        return Err(RestError::bad_request(
            "missing structuredQuery in StructuredAggregationQuery",
        ));
    };
    ensure_supported_query_options(
        req.explain_options.is_some(),
        req.request_options.is_some(),
        structured_query.find_nearest.is_some(),
    )?;
    let read_consistency = match req.consistency_selector {
        None => ReadConsistency::Default,
        Some(run_aggregation_query_request::ConsistencySelector::ReadTime(ts)) => {
            ReadConsistency::ReadTime(ts)
        }
        Some(run_aggregation_query_request::ConsistencySelector::NewTransaction(_)) => {
            return Err(RestError::not_implemented(
                "newTransaction over REST is not implemented",
            ));
        }
        Some(run_aggregation_query_request::ConsistencySelector::Transaction(_)) => {
            return Err(RestError::not_implemented(
                "transactional runAggregationQuery over REST is not implemented yet",
            ));
        }
    };
    Span::current().record("agg_count", agg_query.aggregations.len());
    let (read_time, aggregate_fields) = db
        .run_aggregation_query(
            parent,
            structured_query,
            agg_query.aggregations,
            read_consistency,
        )
        .await?;
    let response = vec![RunAggregationQueryResponse {
        result: Some(AggregationResult { aggregate_fields }),
        transaction: vec![],
        read_time: Some(read_time),
        explain_metrics: None,
    }];
    Ok(Json(response).into_response())
}

pub(super) async fn unmatched_projects_route(method: Method, uri: Uri) -> Response {
    let path = uri.path();
    if method == Method::POST {
        match parse_root_phase2_verb_path(path) {
            Ok(Some((project_id, database_id, verb))) => {
                if let Err(err) = super::parse_root_ref(&project_id, &database_id) {
                    return err.into_response();
                }
                return RestError::not_implemented(format!(
                    "Firestore REST custom verb :{verb} is not implemented yet"
                ))
                .into_response();
            }
            Ok(None) => {}
            Err(err) => return err.into_response(),
        }
    }
    RestError::not_found_msg(format!(
        "Unknown projects endpoint: {method} /v1/projects{path}"
    ))
    .into_response()
}

fn parse_root_phase2_verb_path(raw_path: &str) -> Result<Option<(String, String, &'static str)>> {
    let mut parts = raw_path.strip_prefix('/').unwrap_or(raw_path).split('/');
    let (Some(raw_proj), Some("databases"), Some(raw_db), Some(last), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return Ok(None);
    };
    let Some(raw_verb) = last.strip_prefix("documents:") else {
        return Ok(None);
    };
    let Some(&verb) = PHASE2_VERBS.iter().find(|&&v| v == raw_verb) else {
        return Ok(None);
    };
    let project_id = percent_decode_path_segment(raw_proj)?;
    let database_id = percent_decode_path_segment(raw_db)?;
    Ok(Some((project_id, database_id, verb)))
}

#[cfg(test)]
mod tests {
    use axum::{
        body::to_bytes,
        http::{HeaderMap, HeaderValue, StatusCode, header},
    };
    use emulator_database::{FirestoreConfig, FirestoreProject, read_consistency::ReadConsistency};
    use googleapis::google::firestore::v1::Document;
    use googletest::prelude::*;

    use super::*;

    fn json_headers() -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        headers
    }

    #[gtest]
    #[tokio::test]
    async fn handle_create_document_assigns_auto_id_when_omitted_or_empty() {
        let project: &'static FirestoreProject =
            Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
        let root = "projects/p/databases/(default)".parse().unwrap();
        let db = project.database(&root).await;
        let top_col: CollectionRef = "projects/p/databases/(default)/documents/items"
            .parse()
            .unwrap();
        let sub_col: CollectionRef = "projects/p/databases/(default)/documents/items/parent/\
                                      children"
            .parse()
            .unwrap();

        for query in [None, Some("documentId="), Some("document_id=")] {
            let params = DocumentQueryParams::parse(query).unwrap();
            let resp = handle_create_document(
                &db,
                top_col.clone(),
                params,
                &json_headers(),
                br#"{"fields":{"a":{"integerValue":"7"},"b":{"stringValue":"x"}}}"#,
            )
            .await
            .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
            let created: Document = serde_json::from_slice(&bytes).unwrap();
            let doc_ref: DocumentRef = created.name.parse().unwrap();
            assert_eq!(doc_ref.collection_ref, top_col);
            assert_eq!(doc_ref.document_id.len(), 20);
            assert!(
                doc_ref
                    .document_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric())
            );
            assert_eq!(created.fields["a"].as_integer(), Some(7));
            assert!(
                db.get_doc(&doc_ref, ReadConsistency::Default)
                    .await
                    .unwrap()
                    .is_some()
            );
        }

        let sub_params = DocumentQueryParams::parse(Some("mask.fieldPaths=keep")).unwrap();
        let sub_resp = handle_create_document(
            &db,
            sub_col.clone(),
            sub_params,
            &json_headers(),
            br#"{"fields":{"keep":{"booleanValue":true},"hide":{"integerValue":"9"}}}"#,
        )
        .await
        .unwrap();
        assert_eq!(sub_resp.status(), StatusCode::OK);
        let sub_bytes = to_bytes(sub_resp.into_body(), usize::MAX).await.unwrap();
        let sub_doc: Document = serde_json::from_slice(&sub_bytes).unwrap();
        let sub_ref: DocumentRef = sub_doc.name.parse().unwrap();
        assert_eq!(sub_ref.collection_ref, sub_col);
        assert_eq!(sub_doc.fields.len(), 1);
        assert_eq!(sub_doc.fields["keep"].as_boolean(), Some(true));

        let empty_resp = handle_create_document(
            &db,
            top_col,
            DocumentQueryParams::parse(None).unwrap(),
            &json_headers(),
            br#"{}"#,
        )
        .await
        .unwrap();
        assert_eq!(empty_resp.status(), StatusCode::OK);
    }

    #[gtest]
    #[tokio::test]
    async fn handle_create_document_rejects_invalid_explicit_ids_and_non_empty_name() {
        let project: &'static FirestoreProject =
            Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
        let root = "projects/p/databases/(default)".parse().unwrap();
        let db = project.database(&root).await;
        let top_col: CollectionRef = "projects/p/databases/(default)/documents/items"
            .parse()
            .unwrap();

        let too_long = "x".repeat(1501);
        for bad_id in [".", "..", "__reserved__", "a/b", "a%2Fb", too_long.as_str()] {
            let query = format!("documentId={bad_id}");
            let params = DocumentQueryParams::parse(Some(&query)).unwrap();
            let err = handle_create_document(
                &db,
                top_col.clone(),
                params,
                &json_headers(),
                br#"{"fields":{}}"#,
            )
            .await
            .unwrap_err();
            assert_eq!(err.into_response().status(), StatusCode::BAD_REQUEST);
        }

        let name_err = handle_create_document(
            &db,
            top_col.clone(),
            DocumentQueryParams::parse(None).unwrap(),
            &json_headers(),
            br#"{"name":"projects/p/databases/(default)/documents/items/fixed","fields":{}}"#,
        )
        .await
        .unwrap_err();
        assert_eq!(name_err.into_response().status(), StatusCode::BAD_REQUEST);

        let unknown_err = handle_create_document(
            &db,
            top_col,
            DocumentQueryParams::parse(None).unwrap(),
            &json_headers(),
            br#"{"structuredQuery":{}}"#,
        )
        .await
        .unwrap_err();
        assert_eq!(
            unknown_err.into_response().status(),
            StatusCode::BAD_REQUEST
        );
    }

    #[gtest]
    #[tokio::test]
    async fn handle_update_document_validates_document_name_and_unknown_fields() {
        let project: &'static FirestoreProject =
            Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
        let root = "projects/p/databases/(default)".parse().unwrap();
        let db = project.database(&root).await;
        let doc_ref: DocumentRef = "projects/p/databases/(default)/documents/items/doc1"
            .parse()
            .unwrap();

        let matching_body =
            format!(r#"{{"name":"{doc_ref}","fields":{{"a":{{"integerValue":"1"}}}}}}"#);
        let ok_resp = handle_update_document(
            &db,
            doc_ref.clone(),
            DocumentQueryParams::parse(None).unwrap(),
            &json_headers(),
            matching_body.as_bytes(),
        )
        .await
        .unwrap();
        assert_eq!(ok_resp.status(), StatusCode::OK);

        let mismatched_err = handle_update_document(
            &db,
            doc_ref.clone(),
            DocumentQueryParams::parse(None).unwrap(),
            &json_headers(),
            br#"{"name":"projects/p/databases/(default)/documents/items/other","fields":{}}"#,
        )
        .await
        .unwrap_err();
        assert_eq!(
            mismatched_err.into_response().status(),
            StatusCode::BAD_REQUEST
        );

        let unknown_err = handle_update_document(
            &db,
            doc_ref,
            DocumentQueryParams::parse(None).unwrap(),
            &json_headers(),
            br#"{"structuredQuery":{}}"#,
        )
        .await
        .unwrap_err();
        assert_eq!(
            unknown_err.into_response().status(),
            StatusCode::BAD_REQUEST
        );
    }
}
