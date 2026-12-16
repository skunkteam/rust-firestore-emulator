use std::{collections::HashMap, sync::Arc, time::Duration};

use googleapis::{
    FieldMap,
    google::{
        firestore::v1::{
            Document, ListenRequest, ListenResponse, Precondition, StructuredQuery, Target, Value,
            Write, listen_request,
            listen_response::ResponseType,
            precondition,
            structured_query::CollectionSelector,
            target::{self, DocumentsTarget, QueryTarget as ProtoQueryTarget, query_target},
            target_change::TargetChangeType,
            write,
        },
        protobuf::Timestamp,
    },
};
use tokio::sync::mpsc;
use tokio_stream::{StreamExt, wrappers::ReceiverStream};

use super::*;
use crate::{
    DatabaseEdition, DatabaseSettings, FirestoreConfig, FirestoreProject, GenericDatabaseError,
    document::{DocumentVersion, StoredDocumentVersion},
    event::{DatabaseEvent, ProjectEvent},
    query::QueryBuilder,
    reference::{CollectionRef, DocumentRef, RootRef},
    snapshot::{ImportSummary, codec::encode_single_db_bytes},
};

fn add_target_request(
    root: &RootRef,
    target_type: target::TargetType,
    resume_type: Option<target::ResumeType>,
) -> ListenRequest {
    ListenRequest {
        database: root.to_string(),
        labels: Default::default(),
        target_change: Some(listen_request::TargetChange::AddTarget(Target {
            target_id: 1,
            once: false,
            expected_count: None,
            target_type: Some(target_type),
            resume_type,
        })),
        request_options: None,
    }
}

fn add_document_target_request(
    root: &RootRef,
    doc_path: impl Into<String>,
    resume_type: Option<target::ResumeType>,
) -> ListenRequest {
    add_target_request(
        root,
        target::TargetType::Documents(DocumentsTarget {
            documents: vec![doc_path.into()],
        }),
        resume_type,
    )
}

fn add_collection_query_target_request(root: &RootRef, collection_id: &str) -> ListenRequest {
    add_target_request(
        root,
        target::TargetType::Query(ProtoQueryTarget {
            parent:     root.to_string(),
            query_type: Some(query_target::QueryType::StructuredQuery(StructuredQuery {
                from: vec![CollectionSelector {
                    collection_id:   collection_id.to_string(),
                    all_descendants: false,
                }],
                ..Default::default()
            })),
        }),
        None,
    )
}

fn stored_doc_event(
    database: &Arc<FirestoreDatabase>,
    doc_ref: DocumentRef,
    update_time: Timestamp,
    fields: FieldMap,
) -> DatabaseEvent {
    DatabaseEvent {
        database: Arc::downgrade(database),
        update_time,
        updates: [(
            doc_ref.clone(),
            DocumentVersion::Stored(Arc::new(StoredDocumentVersion {
                name: doc_ref,
                create_time: update_time,
                update_time,
                fields,
            })),
        )]
        .into(),
    }
}

fn count_target_changes(msgs: &[ResponseType], kind: TargetChangeType) -> usize {
    msgs.iter()
        .filter(|rt| {
            matches!(
                rt,
                ResponseType::TargetChange(tc) if tc.target_change_type == kind as i32
            )
        })
        .count()
}

async fn drain_until_no_change(
    stream: &mut (impl tokio_stream::Stream<Item = Result<ListenResponse>> + Unpin),
) -> Vec<ResponseType> {
    let mut out = Vec::new();
    while let Some(frame) = stream.next().await {
        let resp = frame.expect("listener stream should not fail");
        let rt = resp.response_type.expect("response_type");
        let is_no_change = matches!(
            &rt,
            ResponseType::TargetChange(tc)
                if tc.target_change_type == TargetChangeType::NoChange as i32
                    && tc.target_ids.is_empty()
        );
        out.push(rt);
        if is_no_change {
            break;
        }
    }
    out
}

async fn replace_database_via_import(
    project: &'static FirestoreProject,
    root: &RootRef,
    settings: DatabaseSettings,
    docs: &[(&DocumentRef, &FieldMap)],
) -> ImportSummary {
    let bytes = encode_single_db_bytes(root, settings, docs);
    project
        .import_snapshot(tokio_stream::iter([Ok(bytes::Bytes::from(bytes))]))
        .await
        .unwrap()
}

#[tokio::test]
async fn dropping_response_stream_terminates_idle_listener_task() {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let (req_tx, req_rx) = mpsc::channel(4);

    let mut resp_stream = project.listen(ReceiverStream::new(req_rx));
    req_tx
        .send(add_document_target_request(
            &root,
            format!("{root}/col/doc1"),
            None,
        ))
        .await
        .unwrap();

    // Wait until initial snapshot framing reaches TargetChange(NoChange).
    while let Some(frame) = resp_stream.next().await {
        let frame = frame.unwrap();
        if let Some(ResponseType::TargetChange(tc)) = frame.response_type
            && tc.target_ids.is_empty()
        {
            break;
        }
    }

    // Drop the response stream while keeping `req_tx` alive on an idle database.
    drop(resp_stream);

    tokio::time::timeout(Duration::from_secs(1), req_tx.closed())
        .await
        .expect("listener task must exit when response receiver is dropped");
}

#[tokio::test]
async fn query_and_document_target_watermarks_and_reset_consistency() {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let db = project.database(&root).await;
    let doc_name = format!("{root}/col/doc1");

    // Pre-populate col/doc1.
    db.write(Write {
        operation: Some(write::Operation::Update(Document {
            name: doc_name.clone(),
            ..Default::default()
        })),
        current_document: Some(Precondition {
            condition_type: Some(precondition::ConditionType::Exists(false)),
        }),
        ..Default::default()
    })
    .await
    .unwrap();

    // 1. DocumentTarget::reset emits TargetChange(Reset) + DocumentChange and ignores stale
    //    DatabaseEvents at or before the pinned reset read_time.
    let doc_ref: DocumentRef = doc_name.parse().unwrap();
    let mut doc_target = DocumentTarget {
        name: doc_ref.clone(),
        last_read_time: Default::default(),
    };
    let (doc_reset_time, doc_msgs) = doc_target.reset(&db).await.unwrap();
    assert_eq!(doc_target.last_read_time, doc_reset_time);
    assert_eq!(doc_msgs.len(), 2);
    assert!(matches!(
        &doc_msgs[0],
        ResponseType::TargetChange(tc)
            if tc.target_change_type == TargetChangeType::Reset as i32
    ));
    assert!(matches!(&doc_msgs[1], ResponseType::DocumentChange(_)));

    let stale_doc_event = stored_doc_event(&db, doc_ref, doc_reset_time, Default::default());
    assert!(
        doc_target
            .process_event(&stale_doc_event)
            .unwrap()
            .is_empty()
    );

    // 2. QueryTarget::reset pins `last_reset_time` and ignores events at or before it.
    let mut target = QueryTarget::new(
        QueryBuilder::from_collection(format!("{root}/col").parse().unwrap())
            .build()
            .unwrap()
            .into(),
    );
    let (reset_time, init_msgs) = target.reset(&db).await.unwrap();
    assert_eq!(init_msgs.len(), 2); // Reset + DocumentChange(doc1)

    // An event at `reset_time` (or earlier) must be ignored completely even for an unseen doc.
    let stale_doc_ref: DocumentRef = format!("{root}/col/transient").parse().unwrap();
    let stale_event = stored_doc_event(&db, stale_doc_ref, reset_time, Default::default());
    let (_, skipped) = target.process_event(&db, &stale_event).await.unwrap();
    assert!(skipped.is_empty());
}

#[tokio::test]
async fn document_listener_rejects_invalid_resume_read_time() {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let (req_tx, req_rx) = mpsc::channel(4);

    let mut resp_stream = project.listen(ReceiverStream::new(req_rx));
    req_tx
        .send(add_document_target_request(
            &root,
            format!("{root}/col/doc1"),
            Some(target::ResumeType::ReadTime(Timestamp {
                seconds: -1,
                nanos:   0,
            })),
        ))
        .await
        .unwrap();

    let first = resp_stream
        .next()
        .await
        .expect("expected TargetChange(REMOVE) frame")
        .expect("invalid resume_type must emit TargetChange(REMOVE), not stream Err");
    let Some(ResponseType::TargetChange(tc)) = first.response_type else {
        panic!("expected TargetChange, got {first:?}");
    };
    assert_eq!(tc.target_change_type, TargetChangeType::Remove as i32);
    assert_eq!(tc.target_ids, vec![1]);
    let cause = tc
        .cause
        .expect("REMOVE frame must include RPC status cause");
    assert_eq!(cause.code, tonic::Code::InvalidArgument as i32);

    // Stream must stay open with `self.target == None`, accepting a subsequent AddTarget.
    req_tx
        .send(add_document_target_request(
            &root,
            format!("{root}/col/doc1"),
            None,
        ))
        .await
        .unwrap();

    let mut saw_add = false;
    let mut saw_no_change = false;
    while let Some(frame) = resp_stream.next().await {
        let frame = frame.unwrap();
        if let Some(ResponseType::TargetChange(tc)) = frame.response_type {
            if tc.target_change_type == TargetChangeType::Add as i32 {
                saw_add = true;
            } else if tc.target_change_type == TargetChangeType::NoChange as i32
                && tc.target_ids.is_empty()
            {
                saw_no_change = true;
                break;
            }
        }
    }
    assert!(saw_add && saw_no_change);
}

#[tokio::test]
async fn buffered_pre_clear_events_are_ignored_on_compatible_listeners() {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let db1 = project.database(&root).await;
    assert!(!db1.enterprise_edition());
    let col: CollectionRef = format!("{root}/col").parse().unwrap();
    let doc_ref: DocumentRef = format!("{root}/col/doc1").parse().unwrap();

    // 1. Direct Listener::process_event ignores events whose database handle is cleared.
    let (sender, mut rx) = mpsc::channel(16);
    let mut listener = Listener {
        id: 999,
        project,
        database_events: Default::default(),
        sender,
        target: Some(ListenerTarget::DocumentTarget(DocumentTarget {
            name: doc_ref.clone(),
            last_read_time: Default::default(),
        })),
    };

    let ts_event = Timestamp::now();
    let buffered_event = stored_doc_event(
        &db1,
        doc_ref.clone(),
        ts_event,
        FieldMap::from([("v".to_string(), Value::integer(1))]),
    );
    project.clear_database(&root).await;
    assert!(listener.process_event(&buffered_event).await.is_ok());
    assert!(
        rx.try_recv().is_err(),
        "cleared database event must emit no frames"
    );

    // 2. Live listen stream with buffered pre-clear event followed by replacement converges without
    //    aborting.
    let db_live = project.database(&root).await;
    db_live
        .create_doc(
            &col,
            "doc1",
            FieldMap::from([("v".to_string(), Value::integer(10))]),
            None,
        )
        .await
        .unwrap();

    let (req_tx, req_rx) = mpsc::channel(4);
    let mut resp_stream = project.listen(ReceiverStream::new(req_rx));
    req_tx
        .send(add_collection_query_target_request(&root, "col"))
        .await
        .unwrap();

    let _initial = drain_until_no_change(&mut resp_stream).await;

    // Enqueue a pre-clear event into `db_live`'s broadcast channel, then immediately replace
    // `db_live` via `import_snapshot`.
    db_live
        .update_doc(
            &doc_ref,
            FieldMap::from([("v".to_string(), Value::integer(20))]),
            None,
            None,
            None,
        )
        .await
        .unwrap();
    let replacement_fields = FieldMap::from([("v".to_string(), Value::integer(30))]);
    replace_database_via_import(
        project,
        &root,
        DatabaseSettings::for_edition(DatabaseEdition::Standard),
        &[(&doc_ref, &replacement_fields)],
    )
    .await;

    let after_replace = drain_until_no_change(&mut resp_stream).await;
    assert_eq!(
        count_target_changes(&after_replace, TargetChangeType::Reset),
        1
    );
    assert!(after_replace.iter().any(|rt| {
        matches!(
            rt,
            ResponseType::DocumentChange(dc)
                if dc.document.as_ref().and_then(|d| d.fields.get("v"))
                    == Some(&Value::integer(30))
        )
    }));

    drop(req_tx);
}

#[tokio::test]
async fn lagged_resubscribes_before_reset_and_converges_in_single_reset() {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let db1 = project.database(&root).await;
    assert!(!db1.enterprise_edition());
    let col: CollectionRef = format!("{root}/col").parse().unwrap();
    let doc_ref: DocumentRef = format!("{root}/col/doc1").parse().unwrap();

    db1.create_doc(
        &col,
        "doc1",
        FieldMap::from([("v".to_string(), Value::integer(1))]),
        None,
    )
    .await
    .unwrap();

    let (req_tx, req_rx) = mpsc::channel(4);
    let mut resp_stream = project.listen(ReceiverStream::new(req_rx));
    req_tx
        .send(add_document_target_request(
            &root,
            doc_ref.to_string(),
            None,
        ))
        .await
        .unwrap();

    let _initial = drain_until_no_change(&mut resp_stream).await;

    // Overflow `db1`'s broadcast buffer (> MAX_EVENT_BACKLOG) AND replace `db1` before
    // `Listener::go` polls `database_events` again. Re-subscribing inside the `Lagged` arm
    // ensures `old_db`'s closed channel never emits a second `(db_name, None)` reset.
    for _ in 0..(crate::database::MAX_EVENT_BACKLOG + 32) {
        db1.send_event(DatabaseEvent {
            database:    Arc::downgrade(&db1),
            update_time: Timestamp::now(),
            updates:     HashMap::new(),
        });
    }
    let replacement_fields = FieldMap::from([("v".to_string(), Value::integer(2))]);
    replace_database_via_import(
        project,
        &root,
        DatabaseSettings::for_edition(DatabaseEdition::Standard),
        &[(&doc_ref, &replacement_fields)],
    )
    .await;
    let db2 = project.database(&root).await;

    let recovery = drain_until_no_change(&mut resp_stream).await;
    assert_eq!(
        count_target_changes(&recovery, TargetChangeType::Reset),
        1,
        "Lagged recovery after replacement must emit exactly one Reset"
    );
    assert!(recovery.iter().any(|rt| {
        matches!(
            rt,
            ResponseType::DocumentChange(dc)
                if dc.document.as_ref().and_then(|d| d.fields.get("v")) == Some(&Value::integer(2))
        )
    }));

    // Verify the listener's subscription now tracks `db2` (not the dropped `db1`).
    db2.update_doc(
        &doc_ref,
        FieldMap::from([("v".to_string(), Value::integer(3))]),
        None,
        None,
        None,
    )
    .await
    .unwrap();
    let follow_up = drain_until_no_change(&mut resp_stream).await;
    assert!(follow_up.iter().any(|rt| {
        matches!(
            rt,
            ResponseType::DocumentChange(dc)
                if dc.document.as_ref().and_then(|d| d.fields.get("v")) == Some(&Value::integer(3))
        )
    }));

    drop(req_tx);
}

#[tokio::test]
async fn toctou_clear_retries_during_set_document_set_query_and_reset() {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let col: CollectionRef = format!("{root}/col").parse().unwrap();
    let doc_ref: DocumentRef = format!("{root}/col/doc1").parse().unwrap();

    // 1. set_document retries onto replacement database without sending duplicate Add.
    let db1 = project.database(&root).await;
    project.clear_database(&root).await;
    let db2 = project.database(&root).await;
    db2.create_doc(
        &col,
        "doc1",
        FieldMap::from([("v".to_string(), Value::integer(42))]),
        None,
    )
    .await
    .unwrap();

    let (sender, rx) = mpsc::channel(16);
    let mut resp_stream = ReceiverStream::new(rx);
    let mut listener = Listener {
        id: 1001,
        project,
        database_events: Default::default(),
        sender,
        target: None,
    };
    listener
        .set_document(Arc::clone(&db1), doc_ref.clone(), None)
        .await
        .unwrap();
    let set_doc_msgs = drain_until_no_change(&mut resp_stream).await;
    assert_eq!(
        count_target_changes(&set_doc_msgs, TargetChangeType::Add),
        1
    );
    assert!(set_doc_msgs.iter().any(|rt| {
        matches!(
            rt,
            ResponseType::DocumentChange(dc)
                if dc.document.as_ref().and_then(|d| d.fields.get("v"))
                    == Some(&Value::integer(42))
        )
    }));
    assert!(listener.database_events.contains_key(&root));

    // 2. reset on DocumentTarget retries onto replacement database.
    project.clear_database(&root).await;
    let db3 = project.database(&root).await;
    db3.create_doc(
        &col,
        "doc1",
        FieldMap::from([("v".to_string(), Value::integer(77))]),
        None,
    )
    .await
    .unwrap();
    listener.reset(Arc::clone(&db2)).await.unwrap();
    let reset_doc_msgs = drain_until_no_change(&mut resp_stream).await;
    assert_eq!(
        count_target_changes(&reset_doc_msgs, TargetChangeType::Reset),
        1
    );
    assert!(reset_doc_msgs.iter().any(|rt| {
        matches!(
            rt,
            ResponseType::DocumentChange(dc)
                if dc.document.as_ref().and_then(|d| d.fields.get("v"))
                    == Some(&Value::integer(77))
        )
    }));

    // 3. set_query and reset on QueryTarget retry onto replacement database.
    let query = QueryBuilder::from_collection(col.clone())
        .build()
        .unwrap()
        .into();
    project.clear_database(&root).await;
    let db4 = project.database(&root).await;
    db4.create_doc(
        &col,
        "doc1",
        FieldMap::from([("v".to_string(), Value::integer(99))]),
        None,
    )
    .await
    .unwrap();
    let (q_sender, q_rx) = mpsc::channel(16);
    let mut q_stream = ReceiverStream::new(q_rx);
    let mut q_listener = Listener {
        id: 1002,
        project,
        database_events: Default::default(),
        sender: q_sender,
        target: None,
    };
    q_listener
        .set_query(Arc::clone(&db3), query, None)
        .await
        .unwrap();
    let set_query_msgs = drain_until_no_change(&mut q_stream).await;
    assert_eq!(
        count_target_changes(&set_query_msgs, TargetChangeType::Add),
        1
    );
    assert_eq!(
        count_target_changes(&set_query_msgs, TargetChangeType::Reset),
        1
    );
    assert!(set_query_msgs.iter().any(|rt| {
        matches!(
            rt,
            ResponseType::DocumentChange(dc)
                if dc.document.as_ref().and_then(|d| d.fields.get("v"))
                    == Some(&Value::integer(99))
        )
    }));

    // Reset QueryTarget across clear.
    project.clear_database(&root).await;
    let _db5 = project.database(&root).await;
    q_listener.reset(Arc::clone(&db4)).await.unwrap();
    let reset_query_msgs = drain_until_no_change(&mut q_stream).await;
    assert_eq!(
        count_target_changes(&reset_query_msgs, TargetChangeType::Reset),
        1
    );

    // Only `Aborted` on a cleared DB is retryable; non-Aborted errors (including
    // `FailedPrecondition`, `InvalidArgument`, and `Internal`) and `Aborted` on an active DB
    // must not be treated as cleared-retryable.
    db4.set_enterprise_edition(true);
    let err = q_listener.reset(Arc::clone(&db4)).await.unwrap_err();
    assert!(matches!(err, GenericDatabaseError::FailedPrecondition(_)));
    assert_eq!(MAX_RESET_RETRIES, 3);
    assert!(!is_cleared_retryable(&db4, &err));
    assert!(!is_cleared_retryable(
        &db4,
        &GenericDatabaseError::invalid_argument("bad cursor"),
    ));
    assert!(!is_cleared_retryable(
        &db4,
        &GenericDatabaseError::internal("unexpected"),
    ));
    assert!(is_cleared_retryable(
        &db4,
        &GenericDatabaseError::aborted("cleared"),
    ));
    let active_db = project.database(&root).await;
    assert!(!is_cleared_retryable(
        &active_db,
        &GenericDatabaseError::aborted("contended"),
    ));
}

#[tokio::test]
async fn single_reset_convergence_for_compatible_document_listener() {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let db1 = project.database(&root).await;
    assert!(!db1.enterprise_edition());
    let col: CollectionRef = format!("{root}/col").parse().unwrap();
    let doc_ref: DocumentRef = format!("{root}/col/doc1").parse().unwrap();

    db1.create_doc(
        &col,
        "doc1",
        FieldMap::from([("v".to_string(), Value::integer(1))]),
        None,
    )
    .await
    .unwrap();

    let (req_tx, req_rx) = mpsc::channel(4);
    let mut resp_stream = project.listen(ReceiverStream::new(req_rx));
    req_tx
        .send(add_document_target_request(
            &root,
            doc_ref.to_string(),
            None,
        ))
        .await
        .unwrap();

    let _initial = drain_until_no_change(&mut resp_stream).await;

    let replacement_fields = FieldMap::from([("v".to_string(), Value::integer(2))]);
    replace_database_via_import(
        project,
        &root,
        DatabaseSettings::for_edition(DatabaseEdition::Standard),
        &[(&doc_ref, &replacement_fields)],
    )
    .await;

    let msgs = drain_until_no_change(&mut resp_stream).await;
    assert_eq!(count_target_changes(&msgs, TargetChangeType::Reset), 1);
    assert!(
        !msgs
            .iter()
            .any(|rt| matches!(rt, ResponseType::DocumentDelete(_))),
        "single-reset convergence must not observe an intermediate empty database"
    );
    assert!(msgs.iter().any(|rt| {
        matches!(
            rt,
            ResponseType::DocumentChange(dc)
                if dc.document.as_ref().and_then(|d| d.fields.get("v")) == Some(&Value::integer(2))
        )
    }));

    drop(req_tx);
}

#[tokio::test]
async fn query_listener_terminates_with_failed_precondition_on_edition_change() {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let db1 = project.database(&root).await;
    assert!(!db1.enterprise_edition());
    let col: CollectionRef = format!("{root}/col").parse().unwrap();

    let (req_tx, req_rx) = mpsc::channel(4);
    let mut resp_stream = project.listen(ReceiverStream::new(req_rx));
    req_tx
        .send(add_collection_query_target_request(&root, "col"))
        .await
        .unwrap();

    let _initial = drain_until_no_change(&mut resp_stream).await;

    // Replace `db1` (STANDARD) with `db2` configured as ENTERPRISE via `import_snapshot`.
    replace_database_via_import(
        project,
        &root,
        DatabaseSettings::for_edition(DatabaseEdition::Enterprise),
        &[],
    )
    .await;
    let db2 = project.database(&root).await;

    let err = resp_stream
        .next()
        .await
        .expect("stream must emit FailedPrecondition")
        .unwrap_err();
    assert_eq!(
        err,
        GenericDatabaseError::failed_precondition(format!(
            "Database {root} edition changed from STANDARD to ENTERPRISE; re-create query listener"
        ))
    );
    assert!(
        resp_stream.next().await.is_none(),
        "listener stream must terminate immediately after FailedPrecondition"
    );

    // Also verify `QueryTarget::process_event` checks edition before the stale-timestamp
    // early return, including ENTERPRISE -> STANDARD direction.
    let mut ent_target = QueryTarget::new(
        QueryBuilder::from_collection(col)
            .enterprise_edition(true)
            .build()
            .unwrap()
            .into(),
    );
    let (reset_time, _) = ent_target.reset(&db2).await.unwrap();
    db2.set_enterprise_edition(false);
    let stale_event = DatabaseEvent {
        database:    Arc::downgrade(&db2),
        update_time: reset_time,
        updates:     Default::default(),
    };
    let err = ent_target
        .process_event(&db2, &stale_event)
        .await
        .unwrap_err();
    assert_eq!(
        err,
        GenericDatabaseError::failed_precondition(format!(
            "Database {root} edition changed from ENTERPRISE to STANDARD; re-create query listener"
        ))
    );

    drop(req_tx);
}

#[tokio::test]
async fn clearing_edition_overridden_database_terminates_query_listener_without_ghost_db() {
    for (default_enterprise, overridden_enterprise, expected_msg) in [
        (
            false,
            true,
            "edition changed from ENTERPRISE to STANDARD; re-create query listener",
        ),
        (
            true,
            false,
            "edition changed from STANDARD to ENTERPRISE; re-create query listener",
        ),
    ] {
        let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig {
            default_enterprise,
            ..Default::default()
        })));
        let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
        let db = project.database(&root).await;
        db.set_enterprise_edition(overridden_enterprise);

        let (req_tx, req_rx) = mpsc::channel(4);
        let mut resp_stream = project.listen(ReceiverStream::new(req_rx));
        req_tx
            .send(add_collection_query_target_request(&root, "col"))
            .await
            .unwrap();

        let _initial = drain_until_no_change(&mut resp_stream).await;

        // Subscribe and drain any setup project events right before clearing.
        let mut proj_rx = project.subscribe_project_events();
        project.clear_database(&root).await;

        let err = resp_stream
            .next()
            .await
            .expect("stream must emit FailedPrecondition")
            .unwrap_err();
        assert_eq!(
            err,
            GenericDatabaseError::failed_precondition(format!("Database {root} {expected_msg}"))
        );
        assert!(
            resp_stream.next().await.is_none(),
            "listener stream must terminate immediately after FailedPrecondition"
        );

        assert!(
            project.get_existing_database(&root).await.is_none(),
            "clearing edition-overridden database must not lazily re-create a ghost database"
        );

        assert!(matches!(
            proj_rx.try_recv().unwrap(),
            ProjectEvent::DatabaseCleared { ref database } if database == &root
        ));
        assert!(
            proj_rx.try_recv().is_err(),
            "no DatabaseCreated or other project events may follow DatabaseCleared"
        );

        drop(req_tx);
    }
}

#[tokio::test]
async fn set_query_with_resume_type_retries_cleared_db_with_reset_and_rejects_edition_mismatch() {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let col: CollectionRef = format!("{root}/col").parse().unwrap();

    let db1 = project.database(&root).await;
    db1.create_doc(
        &col,
        "doc1",
        FieldMap::from([("v".to_string(), Value::integer(1))]),
        None,
    )
    .await
    .unwrap();
    let resume_ts = Timestamp::now();

    // Clear `db1` and populate replacement `db2` before `set_query` resumes.
    project.clear_database(&root).await;
    let db2 = project.database(&root).await;
    db2.create_doc(
        &col,
        "doc1",
        FieldMap::from([("v".to_string(), Value::integer(2))]),
        None,
    )
    .await
    .unwrap();

    let (sender, rx) = mpsc::channel(16);
    let mut resp_stream = ReceiverStream::new(rx);
    let mut listener = Listener {
        id: 1003,
        project,
        database_events: Default::default(),
        sender,
        target: None,
    };
    let query = QueryBuilder::from_collection(col.clone())
        .build()
        .unwrap()
        .into();
    listener
        .set_query(
            Arc::clone(&db1),
            query,
            Some(target::ResumeType::ReadTime(resume_ts)),
        )
        .await
        .unwrap();

    let msgs = drain_until_no_change(&mut resp_stream).await;
    assert_eq!(count_target_changes(&msgs, TargetChangeType::Add), 1);
    assert_eq!(count_target_changes(&msgs, TargetChangeType::Reset), 1);
    assert!(msgs.iter().any(|rt| {
        matches!(
            rt,
            ResponseType::DocumentChange(dc)
                if dc.document.as_ref().and_then(|d| d.fields.get("v"))
                    == Some(&Value::integer(2))
        )
    }));

    // Verify `QueryTarget::resume` enforces edition match before querying.
    let mut std_target =
        QueryTarget::new(QueryBuilder::from_collection(col).build().unwrap().into());
    db2.set_enterprise_edition(true);
    let err = std_target.resume(&db2, resume_ts).await.unwrap_err();
    assert!(matches!(err, GenericDatabaseError::FailedPrecondition(_)));
}

#[test]
fn parse_resume_type_validates_tokens_and_read_times() {
    assert_eq!(
        parse_resume_type(None).unwrap(),
        ParsedResumeType::FullSnapshot
    );
    assert_eq!(
        parse_resume_type(Some(target::ResumeType::ResumeToken(Vec::new()))).unwrap(),
        ParsedResumeType::FullSnapshot
    );

    let now = Timestamp::now();
    let valid_token = now.get_token().unwrap();
    assert_eq!(
        parse_resume_type(Some(target::ResumeType::ResumeToken(valid_token.clone()))).unwrap(),
        ParsedResumeType::ResumeAt(now)
    );
    // Boundary checks: `seconds == 0` is valid, and `== now` is non-future for both resume types.
    let epoch_plus_1ns = Timestamp {
        seconds: 0,
        nanos:   1,
    };
    assert_eq!(
        parse_resume_type(Some(target::ResumeType::ResumeToken(
            epoch_plus_1ns.get_token().unwrap()
        )))
        .unwrap(),
        ParsedResumeType::ResumeAt(epoch_plus_1ns)
    );
    assert_eq!(
        parse_resume_type_at(Some(target::ResumeType::ResumeToken(valid_token)), now).unwrap(),
        ParsedResumeType::ResumeAt(now)
    );
    assert_eq!(
        parse_resume_type_at(Some(target::ResumeType::ReadTime(now)), now).unwrap(),
        ParsedResumeType::ResumeAt(now)
    );

    let future = Timestamp {
        seconds: Timestamp::now().seconds + 60,
        nanos:   0,
    };
    let future_token = future.get_token().unwrap();
    for bad_token in [
        b"garbage".to_vec(),
        vec![0x00],
        vec![0xff; 16],
        future_token,
    ] {
        let err = parse_resume_type(Some(target::ResumeType::ResumeToken(bad_token))).unwrap_err();
        assert!(
            matches!(err, GenericDatabaseError::InvalidArgument(ref m) if m == "bad resume token"),
            "unexpected error: {err:?}"
        );
    }

    let zero_err = parse_resume_type(Some(target::ResumeType::ReadTime(Timestamp {
        seconds: 0,
        nanos:   0,
    })))
    .unwrap_err();
    assert!(matches!(
        zero_err,
        GenericDatabaseError::InvalidArgument(ref m) if m == "Must provide a read time."
    ));

    for invalid_ts in [
        Timestamp {
            seconds: -1,
            nanos:   0,
        },
        Timestamp {
            seconds: 1_700_000_000,
            nanos:   -1,
        },
        Timestamp {
            seconds: 1_700_000_000,
            nanos:   1_000_000_000,
        },
        Timestamp {
            seconds: 253_402_300_800,
            nanos:   0,
        },
    ] {
        let err = parse_resume_type(Some(target::ResumeType::ReadTime(invalid_ts))).unwrap_err();
        assert!(matches!(err, GenericDatabaseError::InvalidArgument(_)));
    }

    assert_eq!(
        parse_resume_type(Some(target::ResumeType::ReadTime(future))).unwrap(),
        ParsedResumeType::FutureReadTime(future)
    );

    let valid_rt = Timestamp {
        seconds: 0,
        nanos:   1,
    };
    assert_eq!(
        parse_resume_type(Some(target::ResumeType::ReadTime(valid_rt))).unwrap(),
        ParsedResumeType::ResumeAt(valid_rt)
    );
}

#[tokio::test]
async fn query_target_resume_tracks_suppressed_docs_and_avoids_reset() {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let db = project.database(&root).await;

    for (id, v) in [("doc1", 1i64), ("doc2", 2i64)] {
        db.write(Write {
            operation: Some(write::Operation::Update(Document {
                name: format!("{root}/col/{id}"),
                fields: FieldMap::from([("v".to_string(), Value::integer(v))]),
                ..Default::default()
            })),
            ..Default::default()
        })
        .await
        .unwrap();
    }

    let prev_time = Timestamp::now();

    // Update only doc2; doc1 remains unchanged since `prev_time`.
    db.write(Write {
        operation: Some(write::Operation::Update(Document {
            name: format!("{root}/col/doc2"),
            fields: FieldMap::from([("v".to_string(), Value::integer(20))]),
            ..Default::default()
        })),
        ..Default::default()
    })
    .await
    .unwrap();

    let mut target = QueryTarget::new(
        QueryBuilder::from_collection(format!("{root}/col").parse().unwrap())
            .build()
            .unwrap()
            .into(),
    );
    let (resume_read_time, msgs) = target.resume(&db, prev_time).await.unwrap();

    // No TargetChange::Reset; only doc2 DocumentChange + ExistenceFilter(count: 2).
    assert_eq!(msgs.len(), 2);
    assert!(matches!(
        &msgs[0],
        ResponseType::DocumentChange(dc)
            if dc.document.as_ref().is_some_and(|d| d.name.ends_with("/col/doc2"))
    ));
    assert!(matches!(
        &msgs[1],
        ResponseType::Filter(f) if f.target_id == 1 && f.count == 2 && f.unchanged_names.is_none()
    ));

    // Critical invariant: BOTH doc1 (suppressed) and doc2 are tracked at `resume_read_time`.
    assert_eq!(target.last_reset_time, resume_read_time);
    assert_eq!(target.doctargets_by_name.len(), 2);
    let doc1_ref: DocumentRef = format!("{root}/col/doc1").parse().unwrap();
    let doc2_ref: DocumentRef = format!("{root}/col/doc2").parse().unwrap();
    assert_eq!(
        target.doctargets_by_name[&doc1_ref].last_read_time,
        resume_read_time
    );
    assert_eq!(
        target.doctargets_by_name[&doc2_ref].last_read_time,
        resume_read_time
    );

    // Stale event at `resume_read_time` is ignored.
    let stale_event = stored_doc_event(
        &db,
        doc1_ref.clone(),
        resume_read_time,
        FieldMap::from([("v".to_string(), Value::integer(99))]),
    );
    let (_, skipped) = target.process_event(&db, &stale_event).await.unwrap();
    assert!(skipped.is_empty());

    // Subsequent event on previously suppressed `doc1` streams in-place WITHOUT Reset.
    let live_time = Timestamp::now();
    let live_event = stored_doc_event(
        &db,
        doc1_ref,
        live_time,
        FieldMap::from([("v".to_string(), Value::integer(10))]),
    );
    let (event_time, live_msgs) = target.process_event(&db, &live_event).await.unwrap();
    assert_eq!(event_time, live_time);
    assert_eq!(live_msgs.len(), 1);
    assert!(matches!(
        &live_msgs[0],
        ResponseType::DocumentChange(dc)
            if dc.document.as_ref().is_some_and(|d| {
                d.name.ends_with("/col/doc1")
                    && d.fields.get("v") == Some(&Value::integer(10))
            })
    ));
}

#[tokio::test]
async fn query_target_resume_falls_back_to_reset_on_historical_error_and_stays_atomic_on_abort() {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let db = project.database(&root).await;

    // At `prev_time`, `bad` stores a zero-magnitude Cosine vector (valid to store on Standard,
    // invalid to evaluate in Cosine `findNearest`).
    db.write(Write {
        operation: Some(write::Operation::Update(Document {
            name: format!("{root}/vec/good"),
            fields: FieldMap::from([("emb".to_string(), Value::vector([1.0, 0.0]))]),
            ..Default::default()
        })),
        ..Default::default()
    })
    .await
    .unwrap();
    db.write(Write {
        operation: Some(write::Operation::Update(Document {
            name: format!("{root}/vec/bad"),
            fields: FieldMap::from([("emb".to_string(), Value::vector([0.0, 0.0]))]),
            ..Default::default()
        })),
        ..Default::default()
    })
    .await
    .unwrap();

    let prev_time = Timestamp::now();

    // Deleting `vec/bad` makes current evaluation succeed while historical `once_at(prev_time)`
    // still encounters the zero-norm Cosine vector.
    db.write(Write {
        operation: Some(write::Operation::Delete(format!("{root}/vec/bad"))),
        ..Default::default()
    })
    .await
    .unwrap();

    let mut target = QueryTarget::new(
        QueryBuilder::from_collection(format!("{root}/vec").parse().unwrap())
            .find_nearest(crate::query::FindNearest::new(
                "emb".parse().unwrap(),
                vec![1.0, 0.0],
                crate::query::DistanceMeasure::Cosine,
                2,
            ))
            .build()
            .unwrap()
            .into(),
    );

    let (reset_read_time, msgs) = target.resume(&db, prev_time).await.unwrap();
    assert_eq!(msgs.len(), 2);
    assert!(matches!(
        &msgs[0],
        ResponseType::TargetChange(tc) if tc.target_change_type == TargetChangeType::Reset as i32
    ));
    assert!(matches!(
        &msgs[1],
        ResponseType::DocumentChange(dc)
            if dc.document.as_ref().is_some_and(|d| d.name.ends_with("/vec/good"))
    ));
    assert_eq!(target.last_reset_time, reset_read_time);
    assert_eq!(target.doctargets_by_name.len(), 1);

    assert!(QueryTarget::is_recoverable_historical_resume_error(
        &GenericDatabaseError::failed_precondition("zero norm"),
    ));
    assert!(!QueryTarget::is_recoverable_historical_resume_error(
        &crate::error::AbortReason::DatabaseCleared.into(),
    ));

    // Clearing the database causes `resume` to return Err(Aborted) without mutating
    // `last_reset_time` or `doctargets_by_name`.
    project.clear_database(&root).await;
    let err = target.resume(&db, prev_time).await.unwrap_err();
    assert!(matches!(err, GenericDatabaseError::Aborted(_)));
    assert_eq!(target.last_reset_time, reset_read_time);
    assert_eq!(target.doctargets_by_name.len(), 1);

    // Fatal historical-read abort also leaves `last_reset_time` and `doctargets_by_name` intact.
    let later_time = Timestamp {
        seconds: reset_read_time.seconds + 1,
        nanos:   0,
    };
    let direct_abort = target
        .handle_historical_resume_error(
            later_time,
            &[],
            crate::error::AbortReason::DatabaseCleared.into(),
        )
        .unwrap_err();
    assert!(matches!(direct_abort, GenericDatabaseError::Aborted(_)));
    assert_eq!(target.last_reset_time, reset_read_time);
    assert_eq!(target.doctargets_by_name.len(), 1);
}

#[tokio::test]
async fn query_listener_future_read_time_emits_add_no_change_remove_and_keeps_stream_open() {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let (req_tx, req_rx) = mpsc::channel(4);
    let mut resp_stream = project.listen(ReceiverStream::new(req_rx));

    let future = Timestamp {
        seconds: Timestamp::now().seconds + 60,
        nanos:   0,
    };
    req_tx
        .send(add_target_request(
            &root,
            target::TargetType::Query(ProtoQueryTarget {
                parent:     root.to_string(),
                query_type: Some(query_target::QueryType::StructuredQuery(StructuredQuery {
                    from: vec![CollectionSelector {
                        collection_id:   "col".to_string(),
                        all_descendants: false,
                    }],
                    ..Default::default()
                })),
            }),
            Some(target::ResumeType::ReadTime(future)),
        ))
        .await
        .unwrap();

    let frame1 = resp_stream.next().await.unwrap().unwrap();
    let frame2 = resp_stream.next().await.unwrap().unwrap();
    let frame3 = resp_stream.next().await.unwrap().unwrap();

    assert!(matches!(
        frame1.response_type,
        Some(ResponseType::TargetChange(ref tc))
            if tc.target_change_type == TargetChangeType::Add as i32 && tc.target_ids == vec![1]
    ));
    assert!(matches!(
        frame2.response_type,
        Some(ResponseType::TargetChange(ref tc))
            if tc.target_change_type == TargetChangeType::NoChange as i32
                && tc.target_ids.is_empty()
                && tc.read_time == Some(future)
                && !tc.resume_token.is_empty()
    ));
    assert!(matches!(
        frame3.response_type,
        Some(ResponseType::TargetChange(ref tc))
            if tc.target_change_type == TargetChangeType::Remove as i32
                && tc.target_ids == vec![1]
                && tc
                    .cause
                    .as_ref()
                    .is_some_and(|c| c.code == tonic::Code::InvalidArgument as i32)
    ));

    // Follow-up AddTarget on the same open stream succeeds.
    req_tx
        .send(add_collection_query_target_request(&root, "col"))
        .await
        .unwrap();

    let mut saw_current = false;
    while let Some(frame) = resp_stream.next().await {
        let frame = frame.unwrap();
        if let Some(ResponseType::TargetChange(tc)) = frame.response_type {
            if tc.target_change_type == TargetChangeType::Current as i32 {
                assert_eq!(tc.target_ids, vec![1]);
                assert!(tc.read_time.is_some());
                assert!(!tc.resume_token.is_empty());
                saw_current = true;
            } else if saw_current
                && tc.target_change_type == TargetChangeType::NoChange as i32
                && tc.target_ids.is_empty()
            {
                assert!(tc.read_time.is_some());
                assert!(!tc.resume_token.is_empty());
                break;
            }
        }
    }
    assert!(saw_current);
}
