use std::{
    collections::BTreeSet,
    convert::Infallible,
    str::FromStr,
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    body::Body,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header},
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{delete, get, post},
};
use emulator_database::{
    ContentionSnapshot, ContentionSubscription, DatabaseConcurrencyMode, DatabaseEdition,
    FirestoreProject, GenericDatabaseError,
    event::ProjectEvent,
    reference::{Ref, RootRef},
    snapshot::{ImportSummary, SnapshotError},
};
use googleapis::google::protobuf::Timestamp;
use serde::Serialize;
use serde_json::json;
use tokio_stream::{
    Stream, StreamExt,
    wrappers::{BroadcastStream, errors::BroadcastStreamRecvError},
};

use crate::{
    error::{RestError, Result, method_not_allowed_fallback},
    telemetry::{
        CumulativeUsageSummary, GrpcRpcSnapshotProvider, RpcMetricsSnapshot, UsageSummaryMetadata,
        UsageSummaryResponse,
    },
};

#[derive(Clone, Debug)]
pub(crate) struct UsageSummaryState {
    pub(crate) project: &'static FirestoreProject,
    pub(crate) grpc_rpc_snapshot: GrpcRpcSnapshotProvider,
}

pub(crate) fn usage_summary_router(
    project: &'static FirestoreProject,
    grpc_rpc_snapshot: GrpcRpcSnapshotProvider,
) -> Router {
    Router::new()
        .route(
            "/emulator/v1/usage-summary",
            get(get_usage_summary).fallback(method_not_allowed_fallback("", "GET, HEAD")),
        )
        .with_state(UsageSummaryState {
            project,
            grpc_rpc_snapshot,
        })
}

pub(crate) fn router() -> Router<&'static FirestoreProject> {
    Router::new()
        .route(
            "/",
            get(list_databases).fallback(method_not_allowed_fallback("/emulator/v1", "GET, HEAD")),
        )
        .route(
            "/events",
            get(sse_events).fallback(method_not_allowed_fallback("/emulator/v1", "GET, HEAD")),
        )
        .route(
            "/export",
            get(export_snapshot).fallback(method_not_allowed_fallback("/emulator/v1", "GET, HEAD")),
        )
        .route(
            "/import",
            post(import_snapshot)
                .layer(DefaultBodyLimit::disable())
                .fallback(method_not_allowed_fallback("/emulator/v1", "POST")),
        )
        .route(
            "/contention",
            get(get_contention)
                .delete(delete_contention)
                .fallback(method_not_allowed_fallback(
                    "/emulator/v1",
                    "GET, HEAD, DELETE",
                )),
        )
        .route(
            "/contention/events",
            get(sse_contention_events)
                .fallback(method_not_allowed_fallback("/emulator/v1", "GET, HEAD")),
        )
        .route(
            "/{*ref}",
            delete(delete_by_ref).fallback(unmatched_emulator_route),
        )
        .fallback(unmatched_emulator_route)
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ImportedDatabaseResponse {
    name: String,
    project_id: String,
    database_id: String,
    database_edition: DatabaseEdition,
    concurrency_mode: DatabaseConcurrencyMode,
    document_count: u64,
    replaced: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ImportSummaryResponse {
    databases: Vec<ImportedDatabaseResponse>,
    total_databases: usize,
    total_documents: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    import_id: Option<u64>,
}

impl From<ImportSummary> for ImportSummaryResponse {
    fn from(summary: ImportSummary) -> Self {
        let total_databases = summary.total_databases();
        let total_documents = summary.total_documents();
        let import_id = summary.import_id;
        let databases = summary
            .databases
            .into_iter()
            .map(|db| ImportedDatabaseResponse {
                name: db.name.to_string(),
                project_id: db.name.project_id.to_string(),
                database_id: db.name.database_id.to_string(),
                database_edition: db.settings.edition,
                concurrency_mode: db.settings.concurrency_mode,
                document_count: db.document_count,
                replaced: db.replaced,
            })
            .collect();
        Self {
            databases,
            total_databases,
            total_documents,
            import_id,
        }
    }
}

fn sanitize_filename_segment(segment: &str) -> String {
    segment
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

fn default_download_filename(
    single_target: Option<&RootRef>,
    snapshot_time: Timestamp,
    all_prefix: &str,
    single_suffix: &str,
    ext: &str,
) -> String {
    const MAX_PREFIX_BYTES: usize = 200;
    let utc = snapshot_time.format_utc_compact();
    match single_target {
        Some(root) => {
            let tail = if single_suffix.is_empty() {
                format!("-{utc}.{ext}")
            } else {
                format!("-{single_suffix}-{utc}.{ext}")
            };
            let max_prefix = MAX_PREFIX_BYTES.min(255usize.saturating_sub(tail.len()));
            let mut prefix = format!(
                "{}-{}",
                sanitize_filename_segment(&root.project_id),
                sanitize_filename_segment(&root.database_id)
            );
            prefix.truncate(max_prefix);
            format!("{prefix}{tail}")
        }
        None => format!("{all_prefix}-{utc}.{ext}"),
    }
}

fn content_disposition_header(disposition_type: &str, filename: &str) -> Result<HeaderValue> {
    HeaderValue::from_str(&format!("{disposition_type}; filename=\"{filename}\""))
        .map_err(|err| RestError::internal(format!("Invalid Content-Disposition header: {err}")))
}

fn usage_summary_disposition(
    single_target: Option<&RootRef>,
    snapshot_time: Timestamp,
) -> Result<HeaderValue> {
    let filename = default_download_filename(
        single_target,
        snapshot_time,
        "firestore-emulator-usage-summary",
        "usage-summary",
        "json",
    );
    content_disposition_header("inline", &filename)
}

async fn get_usage_summary(
    State(state): State<UsageSummaryState>,
    method: Method,
    uri: Uri,
) -> Result<Response> {
    let targets = parse_database_targets(uri.query(), true)?;
    let unique_targets: BTreeSet<&RootRef> = targets.iter().collect();
    let targets_opt = (!unique_targets.is_empty())
        .then(|| unique_targets.iter().copied().cloned().collect::<Vec<_>>());
    let single_target = (unique_targets.len() == 1)
        .then(|| unique_targets.iter().next().copied())
        .flatten();

    if method == Method::HEAD {
        for root in &unique_targets {
            state
                .project
                .get_existing_database(root)
                .await
                .ok_or_else(|| {
                    RestError::from(GenericDatabaseError::NotFound(format!(
                        "database not found: {root}"
                    )))
                })?;
        }
        let disposition = usage_summary_disposition(single_target, Timestamp::now())?;
        return Ok((
            StatusCode::OK,
            [
                (
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                ),
                (header::CONTENT_DISPOSITION, disposition),
            ],
            Body::empty(),
        )
            .into_response());
    }

    let started = Instant::now();
    let summary = state.project.usage_summary(targets_opt.as_deref()).await?;
    let generated_at = Timestamp::now();
    let grpc = state.grpc_rpc_snapshot.get();
    let summary_generation_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let disposition = usage_summary_disposition(single_target, generated_at)?;

    let response = UsageSummaryResponse {
        metadata: UsageSummaryMetadata {
            schema_version: 1,
            emulator_version: env!("CARGO_PKG_VERSION").to_owned(),
            generated_at,
            uptime_ms: summary.telemetry.uptime_ms,
            summary_generation_ms,
            contains_resource_names: true,
            config: summary.telemetry.config,
        },
        live_databases: summary.live_databases,
        cumulative_since_boot: CumulativeUsageSummary {
            database_clears_total: summary.telemetry.database_clears_total,
            imports_total: summary.telemetry.imports_total,
            contention: summary.telemetry.contention,
            rpcs: RpcMetricsSnapshot { grpc },
        },
    };

    Ok((
        StatusCode::OK,
        [(header::CONTENT_DISPOSITION, disposition)],
        Json(response),
    )
        .into_response())
}

async fn export_snapshot(
    State(project): State<&'static FirestoreProject>,
    method: Method,
    uri: Uri,
) -> Result<Response> {
    let targets = parse_database_targets(uri.query(), true)?;

    let plan = if targets.is_empty() {
        project.prepare_export(None).await?
    } else {
        project.prepare_export(Some(&targets)).await?
    };

    let single_target = (!targets.is_empty())
        .then(|| plan.single_target())
        .flatten();
    let filename = default_download_filename(
        single_target,
        plan.snapshot_time(),
        "firestore-emulator-snapshot",
        "",
        "fsemu",
    );
    let disposition = content_disposition_header("attachment", &filename)?;

    let body = if method == Method::HEAD {
        Body::empty()
    } else {
        Body::from_stream(plan.into_stream())
    };

    Ok((
        StatusCode::OK,
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            ),
            (header::CONTENT_DISPOSITION, disposition),
        ],
        body,
    )
        .into_response())
}

fn resolve_request_host<'a>(headers: &'a HeaderMap, uri: &'a Uri) -> &'a str {
    headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|h| !h.is_empty())
        .or_else(|| {
            uri.authority()
                .map(|a| a.as_str().trim())
                .filter(|h| !h.is_empty())
        })
        .unwrap_or("127.0.0.1:8080")
}

fn ensure_octet_stream_content_type(headers: &HeaderMap, uri: &Uri) -> Result<()> {
    let mut content_types = headers.get_all(header::CONTENT_TYPE).iter();
    let found = match (content_types.next(), content_types.next()) {
        (None, _) => "<missing>",
        (Some(_), Some(_)) => "<multiple>",
        (Some(val), None) => match val.to_str() {
            Ok(raw) => {
                let media_type = raw.split(';').next().unwrap_or("").trim();
                if media_type.eq_ignore_ascii_case("application/octet-stream") {
                    return Ok(());
                }
                raw
            }
            Err(_) => "<non-utf8>",
        },
    };
    let host = resolve_request_host(headers, uri);
    Err(RestError::unsupported_media_type(format!(
        "Unsupported or missing Content-Type '{found}'. Snapshot import requires Content-Type: \
         application/octet-stream (for example: curl -X POST --data-binary @snapshot.fsemu -H \
         \"Content-Type: application/octet-stream\" http://{host}/emulator/v1/import)."
    )))
}

async fn import_snapshot(
    State(project): State<&'static FirestoreProject>,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<ImportSummaryResponse>> {
    if uri.query().is_some_and(|q| !q.is_empty()) {
        return Err(RestError::bad_request(
            "Snapshot import does not accept query parameters (POST the .fsemu body directly; all \
             databases in the snapshot are imported).",
        ));
    }
    ensure_octet_stream_content_type(&headers, &uri)?;

    let stream = body
        .into_data_stream()
        .map(|res| res.map_err(|err| SnapshotError::Stream(err.to_string())));
    let summary = project.import_snapshot(stream).await?;
    Ok(Json(ImportSummaryResponse::from(summary)))
}

async fn list_databases(State(project): State<&'static FirestoreProject>) -> impl IntoResponse {
    Json(project.database_names().await)
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum SseProjectEvent {
    DatabaseCreated {
        database:  RootRef,
        #[serde(rename = "importId", skip_serializing_if = "Option::is_none")]
        import_id: Option<u64>,
    },
    DatabaseCleared {
        database: RootRef,
    },
    DatabaseReplaced {
        database:  RootRef,
        #[serde(rename = "importId")]
        import_id: u64,
    },
    DatabaseConfigChanged {
        database: RootRef,
    },
    DocumentsChanged {
        database: RootRef,
        paths: Vec<String>,
        #[serde(rename = "updateTime")]
        update_time: Timestamp,
    },
}

impl From<ProjectEvent> for SseProjectEvent {
    fn from(event: ProjectEvent) -> Self {
        match event {
            ProjectEvent::DatabaseCreated {
                database,
                import_id,
            } => Self::DatabaseCreated {
                database,
                import_id,
            },
            ProjectEvent::DatabaseCleared { database } => Self::DatabaseCleared { database },
            ProjectEvent::DatabaseReplaced {
                database,
                import_id,
            } => Self::DatabaseReplaced {
                database,
                import_id,
            },
            ProjectEvent::DatabaseConfigChanged { database } => {
                Self::DatabaseConfigChanged { database }
            }
            ProjectEvent::DocumentsChanged {
                database,
                paths,
                update_time,
            } => Self::DocumentsChanged {
                database,
                paths,
                update_time,
            },
        }
    }
}

async fn sse_events(
    State(project): State<&'static FirestoreProject>,
) -> Sse<impl Stream<Item = std::result::Result<Event, Infallible>>> {
    let rx = project.subscribe_project_events();
    let stream = BroadcastStream::new(rx).filter_map(|item| match item {
        Ok(event) => json_sse_event("change", SseProjectEvent::from(event)),
        Err(BroadcastStreamRecvError::Lagged(skipped)) => {
            lagged_resync_event(skipped, "project event stream")
        }
    });

    Sse::new(stream).keep_alive(sse_keep_alive())
}

fn json_sse_event(
    event_name: &'static str,
    payload: impl Serialize,
) -> Option<std::result::Result<Event, Infallible>> {
    Event::default()
        .event(event_name)
        .json_data(payload)
        .ok()
        .map(Ok)
}

fn lagged_resync_event(
    skipped: u64,
    stream_name: &str,
) -> Option<std::result::Result<Event, Infallible>> {
    tracing::warn!(
        skipped,
        stream = stream_name,
        "SSE client lagged behind stream"
    );
    json_sse_event(
        "resync",
        json!({
            "type": "resync",
            "skipped": skipped,
        }),
    )
}

fn sse_keep_alive() -> KeepAlive {
    KeepAlive::new()
        .interval(Duration::from_secs(15))
        .text("heartbeat")
}

fn parse_database_targets(query: Option<&str>, allow_multiple: bool) -> Result<Vec<RootRef>> {
    let Some(query) = query else {
        return Ok(Vec::new());
    };
    let mut targets = Vec::new();
    for (key, val) in super::projects::parse_query_pairs(query)? {
        if key != "database" {
            return Err(RestError::bad_request(format!(
                "Unsupported query parameter: {key}"
            )));
        }
        if !allow_multiple && !targets.is_empty() {
            return Err(RestError::bad_request(
                "Duplicate database query parameter is not supported",
            ));
        }
        if val.is_empty() {
            return Err(RestError::bad_request(
                "database query parameter cannot be empty (expected \
                 projects/{project_id}/databases/{database_id})",
            ));
        }
        let root = RootRef::from_str(&val).map_err(|_| {
            RestError::bad_request(format!(
                "Invalid database resource name: {val} (expected \
                 projects/{{project_id}}/databases/{{database_id}})"
            ))
        })?;
        targets.push(root);
    }
    Ok(targets)
}

async fn get_contention(
    State(project): State<&'static FirestoreProject>,
    uri: Uri,
) -> Result<Json<ContentionSnapshot>> {
    let database = parse_database_targets(uri.query(), false)?
        .into_iter()
        .next();
    Ok(Json(project.contention_snapshot(database.as_ref()).await))
}

async fn delete_contention(
    State(project): State<&'static FirestoreProject>,
    uri: Uri,
) -> Result<Json<serde_json::Value>> {
    let database = parse_database_targets(uri.query(), false)?
        .into_iter()
        .next();
    project.clear_contention_history(database.as_ref()).await;
    Ok(Json(json!({})))
}

async fn sse_contention_events(
    State(project): State<&'static FirestoreProject>,
) -> Sse<impl Stream<Item = std::result::Result<Event, Infallible>>> {
    let ContentionSubscription { rx, guard } = project.subscribe_contention_events();
    let stream = BroadcastStream::new(rx).filter_map(move |item| {
        let _keep_alive = &guard;
        match item {
            Ok(event) => json_sse_event("contention", event),
            Err(BroadcastStreamRecvError::Lagged(skipped)) => {
                lagged_resync_event(skipped, "contention event stream")
            }
        }
    });

    Sse::new(stream).keep_alive(sse_keep_alive())
}

async fn delete_by_ref(
    State(project): State<&'static FirestoreProject>,
    uri: Uri,
) -> Result<Json<serde_json::Value>> {
    let raw_path = uri.path().strip_prefix('/').unwrap_or(uri.path());
    let decoded_ref = super::projects::decode_raw_path_segments(raw_path)?;
    let r: Ref = decoded_ref.parse()?;
    match r {
        Ref::Root(r) => {
            project.clear_database(&r).await;
        }
        Ref::Collection(_) | Ref::Document(_) => {
            if let Some(db) = project.get_existing_database(r.root()).await {
                let _deleted = db.delete_prefix(&r).await?;
            }
        }
    }
    Ok(Json(json!({})))
}

async fn unmatched_emulator_route(method: Method, uri: Uri) -> Response {
    RestError::not_found_msg(format!(
        "Unknown emulator endpoint: {method} /emulator/v1{}",
        uri.path()
    ))
    .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_download_filename_sanitizes_truncates_and_formats_utc() {
        let ts = Timestamp {
            seconds: 1_764_151_205, // 2025-11-26T10:00:05Z
            nanos:   123_456_789,
        };
        assert_eq!(
            default_download_filename(None, ts, "firestore-emulator-snapshot", "", "fsemu"),
            "firestore-emulator-snapshot-20251126T100005Z.fsemu"
        );
        assert_eq!(
            default_download_filename(
                None,
                ts,
                "firestore-emulator-usage-summary",
                "usage-summary",
                "json"
            ),
            "firestore-emulator-usage-summary-20251126T100005Z.json"
        );

        let default_db = RootRef::try_new("my project", "(default)").unwrap();
        assert_eq!(
            default_download_filename(
                Some(&default_db),
                ts,
                "firestore-emulator-snapshot",
                "",
                "fsemu"
            ),
            "my_project-_default_-20251126T100005Z.fsemu"
        );
        assert_eq!(
            default_download_filename(
                Some(&default_db),
                ts,
                "firestore-emulator-usage-summary",
                "usage-summary",
                "json"
            ),
            "my_project-_default_-usage-summary-20251126T100005Z.json"
        );

        let unicode_db = RootRef::try_new("projé_1.0-ok", "db@2").unwrap();
        assert_eq!(
            default_download_filename(
                Some(&unicode_db),
                ts,
                "firestore-emulator-snapshot",
                "",
                "fsemu"
            ),
            "proj__1.0-ok-db_2-20251126T100005Z.fsemu"
        );
        assert_eq!(
            default_download_filename(
                Some(&unicode_db),
                ts,
                "firestore-emulator-usage-summary",
                "usage-summary",
                "json"
            ),
            "proj__1.0-ok-db_2-usage-summary-20251126T100005Z.json"
        );

        let long_proj = "p".repeat(150);
        let long_db = "d".repeat(150);
        let long_root = RootRef::try_new(&long_proj, &long_db).unwrap();
        let filename = default_download_filename(
            Some(&long_root),
            ts,
            "firestore-emulator-snapshot",
            "",
            "fsemu",
        );
        assert!(filename.len() <= 255);
        let prefix = filename.strip_suffix("-20251126T100005Z.fsemu").unwrap();
        assert_eq!(prefix.len(), 200);
        assert!(prefix.is_ascii());

        let usage_filename = default_download_filename(
            Some(&long_root),
            ts,
            "firestore-emulator-usage-summary",
            "usage-summary",
            "json",
        );
        assert!(usage_filename.len() <= 255);
        let usage_prefix = usage_filename
            .strip_suffix("-usage-summary-20251126T100005Z.json")
            .unwrap();
        assert_eq!(usage_prefix.len(), 200);
        assert!(usage_prefix.is_ascii());

        let out_of_range = Timestamp {
            seconds: i64::MAX,
            nanos:   0,
        };
        assert_eq!(
            default_download_filename(
                None,
                out_of_range,
                "firestore-emulator-snapshot",
                "",
                "fsemu"
            ),
            "firestore-emulator-snapshot-19700101T000000Z.fsemu"
        );
    }

    #[test]
    fn parse_database_targets_unifies_single_multi_and_error_messages() {
        assert!(parse_database_targets(None, false).unwrap().is_empty());
        assert!(parse_database_targets(Some(""), true).unwrap().is_empty());

        let multi = parse_database_targets(
            Some(
                "database=projects/p/databases/(default)&database=projects/p/databases/other/\
                 documents",
            ),
            true,
        )
        .unwrap();
        assert_eq!(
            multi,
            vec![
                RootRef::try_new("p", "(default)").unwrap(),
                RootRef::try_new("p", "other").unwrap(),
            ]
        );

        let dup_err = parse_database_targets(
            Some("database=projects/p/databases/a&database=projects/p/databases/b"),
            false,
        )
        .unwrap_err();
        assert_eq!(
            dup_err.to_string(),
            "400 (INVALID_ARGUMENT): Duplicate database query parameter is not supported"
        );

        let unsupported_err = parse_database_targets(Some("foo=bar"), true).unwrap_err();
        assert_eq!(
            unsupported_err.to_string(),
            "400 (INVALID_ARGUMENT): Unsupported query parameter: foo"
        );

        let empty_err = parse_database_targets(Some("database="), true).unwrap_err();
        assert_eq!(
            empty_err.to_string(),
            "400 (INVALID_ARGUMENT): database query parameter cannot be empty (expected \
             projects/{project_id}/databases/{database_id})"
        );

        let invalid_err = parse_database_targets(Some("database=bad"), false).unwrap_err();
        assert_eq!(
            invalid_err.to_string(),
            "400 (INVALID_ARGUMENT): Invalid database resource name: bad (expected \
             projects/{project_id}/databases/{database_id})"
        );
    }

    #[test]
    fn sse_project_event_serializes_exact_camel_case_json() {
        let db = RootRef::try_new("p", "(default)").unwrap();
        let ts = Timestamp {
            seconds: 1_764_151_205,
            nanos:   0,
        };

        assert_eq!(
            serde_json::to_value(SseProjectEvent::from(ProjectEvent::DatabaseCreated {
                database:  db.clone(),
                import_id: None,
            }))
            .unwrap(),
            json!({
                "type": "database_created",
                "database": "projects/p/databases/(default)/documents",
            })
        );
        assert_eq!(
            serde_json::to_value(SseProjectEvent::from(ProjectEvent::DatabaseCreated {
                database:  db.clone(),
                import_id: Some(7),
            }))
            .unwrap(),
            json!({
                "type": "database_created",
                "database": "projects/p/databases/(default)/documents",
                "importId": 7,
            })
        );
        assert_eq!(
            serde_json::to_value(SseProjectEvent::from(ProjectEvent::DatabaseCleared {
                database: db.clone(),
            }))
            .unwrap(),
            json!({
                "type": "database_cleared",
                "database": "projects/p/databases/(default)/documents",
            })
        );
        assert_eq!(
            serde_json::to_value(SseProjectEvent::from(ProjectEvent::DatabaseReplaced {
                database:  db.clone(),
                import_id: 9,
            }))
            .unwrap(),
            json!({
                "type": "database_replaced",
                "database": "projects/p/databases/(default)/documents",
                "importId": 9,
            })
        );
        assert_eq!(
            serde_json::to_value(SseProjectEvent::from(ProjectEvent::DatabaseConfigChanged {
                database: db.clone(),
            }))
            .unwrap(),
            json!({
                "type": "database_config_changed",
                "database": "projects/p/databases/(default)/documents",
            })
        );
        assert_eq!(
            serde_json::to_value(SseProjectEvent::from(ProjectEvent::DocumentsChanged {
                database: db,
                paths: vec!["col/doc1".to_string()],
                update_time: ts,
            }))
            .unwrap(),
            json!({
                "type": "documents_changed",
                "database": "projects/p/databases/(default)/documents",
                "paths": ["col/doc1"],
                "updateTime": ts,
            })
        );
    }
}
