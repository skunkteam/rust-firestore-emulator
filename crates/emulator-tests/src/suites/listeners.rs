use std::{collections::HashMap, time::Duration};

use googleapis::{
    fields,
    google::firestore::v1::{
        ListenRequest, StructuredQuery, Target, listen_request,
        listen_response::ResponseType,
        structured_query::{CollectionSelector, field_filter::Operator},
        target::{self, DocumentsTarget, QueryTarget, query_target},
        target_change::TargetChangeType,
    },
};
use googletest::prelude::*;
use rstest::rstest;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;

use crate::harness::{
    builders::{QuerySpec, WriteBatchSpec, doc_path, field_filter},
    env::{DATABASE_ROOT, TestEnv},
    matchers::{assert_doc_wire_eq, assert_status_code, short_ids},
};

#[gtest]
#[tokio::test]
async fn listen_document_target_tracks_add_modify_delete_resume_token_and_database_clear() {
    let mut db = TestEnv::new().build_db();

    // 1. Initial listen on missing document emits Add + DocumentDelete + Current/NoChange
    let (mut handle, init) = db.listen_doc("watch/doc1", None).await.unwrap();
    expect_eq!(init.added_targets, vec![1]);
    expect_eq!(init.saw_current, true);
    expect_eq!(init.deleted_docs, vec![doc_path("watch/doc1")]);
    assert!(!init.resume_token.is_empty());

    // 2. Create -> DocumentChange
    db.put("watch/doc1", fields!({ "n": 1i64 })).await.unwrap();
    let b1 = handle.next_batch().await.unwrap();
    expect_eq!(b1.changed_docs.len(), 1);
    assert_doc_wire_eq(&b1.changed_docs[0], "watch/doc1", &fields!({ "n": 1i64 }));

    // 3. Modify -> DocumentChange; capture resume_token
    db.put("watch/doc1", fields!({ "n": 2i64 })).await.unwrap();
    let b2 = handle.next_batch().await.unwrap();
    expect_eq!(b2.changed_docs.len(), 1);
    assert_doc_wire_eq(&b2.changed_docs[0], "watch/doc1", &fields!({ "n": 2i64 }));
    let token_at_2 = b2.resume_token.clone();

    // Resuming a new listener at `token_at_2` skips re-sending unchanged `n = 2`!
    let (resumed_handle, resumed_init) = db
        .listen_doc(
            "watch/doc1",
            Some(target::ResumeType::ResumeToken(token_at_2)),
        )
        .await
        .unwrap();
    expect_that!(resumed_init.changed_docs.is_empty(), eq(true));
    expect_that!(resumed_init.deleted_docs.is_empty(), eq(true));
    resumed_handle.close().await;

    // 4. clear_database resets active listener (emits DocumentDelete) and reconnects seamlessly!
    db.clear_default_db().await;
    let reset_batch = handle.next_batch().await.unwrap();
    expect_eq!(reset_batch.deleted_docs, vec![doc_path("watch/doc1")]);

    // Writing to the recreated `(default)` database still reaches the same listener!
    db.put("watch/doc1", fields!({ "n": 3i64 })).await.unwrap();
    let after_clear = handle.next_batch().await.unwrap();
    expect_eq!(after_clear.changed_docs.len(), 1);
    assert_doc_wire_eq(
        &after_clear.changed_docs[0],
        "watch/doc1",
        &fields!({ "n": 3i64 }),
    );

    // 5. Explicit DeleteDocument -> DocumentDelete
    db.delete("watch/doc1", None).await.unwrap();
    let del_batch = handle.next_batch().await.unwrap();
    expect_eq!(del_batch.deleted_docs, vec![doc_path("watch/doc1")]);

    handle.close().await;
}

#[gtest]
#[tokio::test]
async fn listen_query_target_handles_membership_resets_in_place_updates_and_32_rapid_writes() {
    let mut db = TestEnv::new().build_db();
    db.put("tasks/t1", fields!({ "done": false, "seq": 0i64 }))
        .await
        .unwrap();

    let (mut handle, init) = db
        .listen_query(QuerySpec::collection("tasks").where_filter(field_filter(
            "done",
            Operator::Equal,
            false,
        )))
        .await
        .unwrap();
    expect_eq!(init.was_reset, true);
    expect_eq!(short_ids(&init.changed_docs), vec!["t1"]);

    // 1. Over-16 rapid sequential writes without reading in between must NOT deadlock on the
    //    server's bounded `mpsc::channel(16)` thanks to `ListenHandle`'s background collector!
    for seq in 1..=32i64 {
        db.put("tasks/t1", fields!({ "done": false, "seq": seq }))
            .await
            .unwrap();
    }
    let mut last_seq = 0i64;
    for _ in 1..=32 {
        let batch = handle.next_batch().await.unwrap();
        expect_eq!(batch.was_reset, false); // In-place update (order_by is __name__ only & membership unchanged)
        expect_eq!(batch.changed_docs.len(), 1);
        last_seq = batch.changed_docs[0].fields["seq"].as_integer().unwrap();
    }
    expect_eq!(last_seq, 32);

    // 2. Document leaving query (`done = true`) triggers TargetChangeType::Reset with empty
    //    snapshot
    db.put("tasks/t1", fields!({ "done": true, "seq": 33i64 }))
        .await
        .unwrap();
    let left_batch = handle.next_batch().await.unwrap();
    expect_eq!(left_batch.was_reset, true);
    expect_that!(left_batch.changed_docs.is_empty(), eq(true));

    // 3. New matching document (`tasks/t2`) triggers Reset with `["t2"]`, and `clear_database`
    //    resets to `[]`
    db.put("tasks/t2", fields!({ "done": false, "seq": 1i64 }))
        .await
        .unwrap();
    let entered = handle.next_batch().await.unwrap();
    expect_eq!(entered.was_reset, true);
    expect_eq!(short_ids(&entered.changed_docs), vec!["t2"]);

    db.clear_default_db().await;
    let cleared = handle.next_batch().await.unwrap();
    expect_eq!(cleared.was_reset, true);
    expect_that!(cleared.changed_docs.is_empty(), eq(true));

    handle.close().await;
}

#[rstest]
#[case::remove_target(
    ListenRequest {
        database: DATABASE_ROOT.to_string(),
        labels: HashMap::new(),
        target_change: Some(listen_request::TargetChange::RemoveTarget(1)),
        request_options: None,
    },
    Code::Unimplemented
)]
#[case::wrong_target_id(
    ListenRequest {
        database: DATABASE_ROOT.to_string(),
        labels: HashMap::new(),
        target_change: Some(listen_request::TargetChange::AddTarget(Target {
            target_id: 2,
            once: false,
            expected_count: None,
            target_type: Some(target::TargetType::Documents(DocumentsTarget {
                documents: vec![doc_path("watch/d1")],
            })),
            resume_type: None,
        })),
        request_options: None,
    },
    Code::Unimplemented
)]
#[case::multi_doc_target(
    ListenRequest {
        database: DATABASE_ROOT.to_string(),
        labels: HashMap::new(),
        target_change: Some(listen_request::TargetChange::AddTarget(Target {
            target_id: 1,
            once: false,
            expected_count: None,
            target_type: Some(target::TargetType::Documents(DocumentsTarget {
                documents: vec![doc_path("watch/d1"), doc_path("watch/d2")],
            })),
            resume_type: None,
        })),
        request_options: None,
    },
    Code::Unimplemented
)]
#[case::missing_target_change(
    ListenRequest {
        database: DATABASE_ROOT.to_string(),
        labels: HashMap::new(),
        target_change: None,
        request_options: None,
    },
    Code::InvalidArgument
)]
#[case::invalid_database_root(
    ListenRequest {
        database: "not-a-database".to_string(),
        labels: HashMap::new(),
        target_change: Some(listen_request::TargetChange::AddTarget(Target {
            target_id: 1,
            once: false,
            expected_count: None,
            target_type: Some(target::TargetType::Documents(DocumentsTarget {
                documents: vec![doc_path("watch/d1")],
            })),
            resume_type: None,
        })),
        request_options: None,
    },
    Code::InvalidArgument
)]
#[tokio::test]
async fn listen_rejects_invalid_or_unimplemented_requests(
    #[case] req: ListenRequest,
    #[case] expected_code: Code,
) {
    let mut db = TestEnv::new().build_db();
    let mut handle = db.open_raw_listen().await.unwrap();
    handle.send(req).await;
    let first = handle
        .next_raw()
        .await
        .expect("listener emits error frame before closing");
    assert_status_code(first, expected_code);
}

#[gtest]
#[tokio::test]
async fn listen_rejects_second_target_on_same_stream_with_unimplemented() {
    let mut db = TestEnv::new().build_db();
    let (mut handle, _init) = db.listen_doc("watch/d1", None).await.unwrap();
    handle
        .send(ListenRequest {
            database: DATABASE_ROOT.to_string(),
            labels: HashMap::new(),
            target_change: Some(listen_request::TargetChange::AddTarget(Target {
                target_id: 1,
                once: false,
                expected_count: None,
                target_type: Some(target::TargetType::Documents(DocumentsTarget {
                    documents: vec![doc_path("watch/d2")],
                })),
                resume_type: None,
            })),
            request_options: None,
        })
        .await;
    let err_frame = handle.next_raw().await.expect("error frame");
    assert_status_code(err_frame, Code::Unimplemented);
}

#[gtest]
#[tokio::test]
async fn listen_rejects_mismatched_database_root_in_target_with_invalid_argument() {
    let mut db = TestEnv::new().build_db();
    let other_docs = "projects/other-project/databases/(default)/documents";

    // 1. DocumentsTarget referencing a different database root -> InvalidArgument (no panic)
    let mut doc_handle = db.open_raw_listen().await.unwrap();
    doc_handle
        .send(ListenRequest {
            database: DATABASE_ROOT.to_string(),
            labels: HashMap::new(),
            target_change: Some(listen_request::TargetChange::AddTarget(Target {
                target_id: 1,
                once: false,
                expected_count: None,
                target_type: Some(target::TargetType::Documents(DocumentsTarget {
                    documents: vec![format!("{other_docs}/watch/d1")],
                })),
                resume_type: None,
            })),
            request_options: None,
        })
        .await;
    let err = doc_handle.next_raw().await.expect("error frame");
    assert_status_code(err, Code::InvalidArgument);

    // 2. QueryTarget whose parent is rooted in another database -> InvalidArgument (no panic)
    let mut query_handle = db.open_raw_listen().await.unwrap();
    query_handle
        .send(ListenRequest {
            database: DATABASE_ROOT.to_string(),
            labels: HashMap::new(),
            target_change: Some(listen_request::TargetChange::AddTarget(Target {
                target_id: 1,
                once: false,
                expected_count: None,
                target_type: Some(target::TargetType::Query(QueryTarget {
                    parent:     other_docs.to_string(),
                    query_type: Some(query_target::QueryType::StructuredQuery(StructuredQuery {
                        from: vec![CollectionSelector {
                            collection_id:   "items".to_string(),
                            all_descendants: false,
                        }],
                        ..Default::default()
                    })),
                })),
                resume_type: None,
            })),
            request_options: None,
        })
        .await;
    let err = query_handle.next_raw().await.expect("error frame");
    assert_status_code(err, Code::InvalidArgument);
}

#[gtest]
#[tokio::test]
async fn listen_dropping_response_stream_terminates_idle_grpc_listener() {
    let mut db = TestEnv::new().build_db();
    let (req_tx, req_rx) = mpsc::channel(4);

    let mut resp_stream = db
        .raw_grpc()
        .listen(ReceiverStream::new(req_rx))
        .await
        .unwrap()
        .into_inner();
    req_tx
        .send(ListenRequest {
            database: DATABASE_ROOT.to_string(),
            labels: HashMap::new(),
            target_change: Some(listen_request::TargetChange::AddTarget(Target {
                target_id: 1,
                once: false,
                expected_count: None,
                target_type: Some(target::TargetType::Documents(DocumentsTarget {
                    documents: vec![doc_path("watch/idle")],
                })),
                resume_type: None,
            })),
            request_options: None,
        })
        .await
        .unwrap();

    while let Some(frame) = resp_stream.message().await.unwrap() {
        if let Some(ResponseType::TargetChange(tc)) = frame.response_type
            && tc.target_ids.is_empty()
        {
            break;
        }
    }

    drop(resp_stream);
    tokio::time::timeout(Duration::from_secs(2), req_tx.closed())
        .await
        .expect("gRPC Listen task must terminate when client drops response stream");
}

#[gtest]
#[tokio::test]
async fn listen_document_target_lag_reset_preserves_existing_document_instead_of_deleting() {
    let mut db = TestEnv::new().build_db();
    db.put("watch/doc1", fields!({ "n": 0i64 })).await.unwrap();

    // Use `raw_grpc().listen(...)` directly rather than `ListenHandle` (which spawns an eager
    // background reader) so HTTP/2 + server mpsc backpressure genuinely pauses `Listener::go`.
    let (req_tx, req_rx) = mpsc::channel(4);
    let mut raw_stream = db
        .raw_grpc()
        .listen(ReceiverStream::new(req_rx))
        .await
        .unwrap()
        .into_inner();
    req_tx
        .send(ListenRequest {
            database: DATABASE_ROOT.to_string(),
            labels: HashMap::new(),
            target_change: Some(listen_request::TargetChange::AddTarget(Target {
                target_id: 1,
                once: false,
                expected_count: None,
                target_type: Some(target::TargetType::Documents(DocumentsTarget {
                    documents: vec![doc_path("watch/doc1")],
                })),
                resume_type: None,
            })),
            request_options: None,
        })
        .await
        .unwrap();
    while let Some(frame) = raw_stream.message().await.unwrap() {
        if let Some(ResponseType::TargetChange(tc)) = frame.response_type
            && tc.target_change_type == TargetChangeType::NoChange as i32
            && tc.target_ids.is_empty()
        {
            break;
        }
    }

    // Fill server mpsc(16) + HTTP/2 stream window (>64 KiB) with padded updates so `Listener::go`
    // stalls before the >1024 unrelated writes overflow the broadcast channel
    // (`RecvError::Lagged`).
    let pad = "x".repeat(2048);
    for i in 1..=100i64 {
        db.put("watch/doc1", fields!({ "n": i, "pad": pad.as_str() }))
            .await
            .unwrap();
    }
    for i in 0..1150i64 {
        db.put(&format!("noise/d{i:04}"), fields!({ "x": i }))
            .await
            .unwrap();
    }
    db.put("watch/doc1", fields!({ "n": 999i64 }))
        .await
        .unwrap();

    let mut saw_reset = false;
    let mut saw_999 = false;
    loop {
        let frame = raw_stream
            .message()
            .await
            .unwrap()
            .expect("listen stream ended unexpectedly");
        match frame.response_type {
            Some(ResponseType::DocumentDelete(dd)) => {
                panic!("existing document must never be reported deleted during lag reset: {dd:?}");
            }
            Some(ResponseType::TargetChange(tc))
                if tc.target_change_type == TargetChangeType::Reset as i32 =>
            {
                saw_reset = true;
            }
            Some(ResponseType::DocumentChange(dc)) => {
                if let Some(doc) = dc.document
                    && let Some(val) = doc.fields.get("n")
                    && matches!(
                        val.value_type,
                        Some(
                            googleapis::google::firestore::v1::value::ValueType::IntegerValue(999)
                        )
                    )
                {
                    saw_999 = true;
                }
            }
            Some(ResponseType::TargetChange(tc))
                if saw_reset
                    && saw_999
                    && tc.target_change_type == TargetChangeType::NoChange as i32
                    && tc.target_ids.is_empty() =>
            {
                break;
            }
            _ => {}
        }
    }
    assert!(saw_reset);

    // Incremental updates continue cleanly after recovery.
    db.put("watch/doc1", fields!({ "n": 1000i64 }))
        .await
        .unwrap();
    let mut final_doc = None;
    while let Some(frame) = raw_stream.message().await.unwrap() {
        match frame.response_type {
            Some(ResponseType::TargetChange(tc))
                if tc.target_change_type == TargetChangeType::Reset as i32 =>
            {
                panic!("unexpected reset on post-recovery update");
            }
            Some(ResponseType::DocumentChange(dc)) => {
                final_doc = dc.document;
            }
            Some(ResponseType::TargetChange(tc))
                if tc.target_change_type == TargetChangeType::NoChange as i32
                    && tc.target_ids.is_empty() =>
            {
                break;
            }
            _ => {}
        }
    }
    let final_doc = final_doc.expect("missing post-recovery DocumentChange");
    assert_doc_wire_eq(&final_doc, "watch/doc1", &fields!({ "n": 1000i64 }));
    drop(req_tx);
}

#[gtest]
#[tokio::test]
async fn listen_query_target_lag_reset_recovers_cleanly_without_stale_deletions() {
    let mut db = TestEnv::new().build_db();
    db.put("lagq/fill", fields!({ "v": 0i64 })).await.unwrap();
    db.put("lagq/keep", fields!({ "v": 0i64 })).await.unwrap();

    let (parent, sq) = QuerySpec::collection("lagq").into_parts();
    let (req_tx, req_rx) = mpsc::channel(4);
    let mut raw_stream = db
        .raw_grpc()
        .listen(ReceiverStream::new(req_rx))
        .await
        .unwrap()
        .into_inner();
    req_tx
        .send(ListenRequest {
            database: DATABASE_ROOT.to_string(),
            labels: HashMap::new(),
            target_change: Some(listen_request::TargetChange::AddTarget(Target {
                target_id: 1,
                once: false,
                expected_count: None,
                target_type: Some(target::TargetType::Query(QueryTarget {
                    parent,
                    query_type: Some(query_target::QueryType::StructuredQuery(sq)),
                })),
                resume_type: None,
            })),
            request_options: None,
        })
        .await
        .unwrap();
    while let Some(frame) = raw_stream.message().await.unwrap() {
        if let Some(ResponseType::TargetChange(tc)) = frame.response_type
            && tc.target_change_type == TargetChangeType::NoChange as i32
            && tc.target_ids.is_empty()
        {
            break;
        }
    }

    // Park listener on HTTP/2 + mpsc backpressure, then create & delete a transient doc amidst
    // >1024 unrelated writes so BroadcastStream lags.
    let pad = "x".repeat(2048);
    for i in 1..=100i64 {
        db.put("lagq/fill", fields!({ "v": i, "pad": pad.as_str() }))
            .await
            .unwrap();
    }
    db.put("lagq/transient", fields!({ "v": 1i64 }))
        .await
        .unwrap();
    for i in 0..1150i64 {
        db.put(&format!("noise/n{i:04}"), fields!({ "x": i }))
            .await
            .unwrap();
    }
    db.delete("lagq/transient", None).await.unwrap();
    db.put("lagq/keep", fields!({ "v": 42i64 })).await.unwrap();

    let mut saw_reset = false;
    let mut keep_v: Option<i64> = None;
    let mut reset_ids = Vec::new();
    let mut in_reset = false;
    loop {
        let frame = raw_stream
            .message()
            .await
            .unwrap()
            .expect("listen stream ended unexpectedly");
        match frame.response_type {
            Some(ResponseType::TargetChange(tc)) => {
                if tc.target_change_type == TargetChangeType::Reset as i32 {
                    saw_reset = true;
                    in_reset = true;
                    reset_ids.clear();
                } else if tc.target_change_type == TargetChangeType::NoChange as i32
                    && tc.target_ids.is_empty()
                {
                    in_reset = false;
                    if saw_reset && keep_v == Some(42) {
                        break;
                    }
                }
            }
            Some(ResponseType::DocumentChange(dc)) => {
                if let Some(doc) = dc.document {
                    if in_reset {
                        reset_ids.push(doc.name.rsplit('/').next().unwrap_or_default().to_string());
                    }
                    if doc.name.ends_with("/lagq/keep") {
                        keep_v = doc.fields.get("v").and_then(|v| match v.value_type {
                            Some(
                                googleapis::google::firestore::v1::value::ValueType::IntegerValue(
                                    n,
                                ),
                            ) => Some(n),
                            _ => None,
                        });
                    }
                }
            }
            _ => {}
        }
    }
    assert!(saw_reset);
    assert_eq!(reset_ids, vec!["fill", "keep"]);

    // Subsequent incremental update on existing `lagq/keep` must not trigger a secondary reset.
    db.put("lagq/keep", fields!({ "v": 100i64 })).await.unwrap();
    let mut final_doc = None;
    while let Some(frame) = raw_stream.message().await.unwrap() {
        match frame.response_type {
            Some(ResponseType::TargetChange(tc))
                if tc.target_change_type == TargetChangeType::Reset as i32 =>
            {
                panic!("unexpected secondary reset after recovery");
            }
            Some(ResponseType::DocumentChange(dc)) => {
                final_doc = dc.document;
            }
            Some(ResponseType::TargetChange(tc))
                if tc.target_change_type == TargetChangeType::NoChange as i32
                    && tc.target_ids.is_empty() =>
            {
                break;
            }
            _ => {}
        }
    }
    let final_doc = final_doc.expect("missing post-recovery DocumentChange");
    assert_doc_wire_eq(&final_doc, "lagq/keep", &fields!({ "v": 100i64 }));
    drop(req_tx);
}

#[gtest]
#[tokio::test]
async fn listen_query_target_projects_incremental_updates_when_select_present() {
    let mut db = TestEnv::new().build_db();
    db.put("proj/d1", fields!({ "title": "v1", "secret": "s1" }))
        .await
        .unwrap();

    let (mut handle, init) = db
        .listen_query(QuerySpec::collection("proj").select(["title"]))
        .await
        .unwrap();
    expect_eq!(init.changed_docs.len(), 1);
    assert_doc_wire_eq(
        &init.changed_docs[0],
        "proj/d1",
        &fields!({ "title": "v1" }),
    );

    // Incremental update to existing document (unselected `secret` must not leak).
    db.put("proj/d1", fields!({ "title": "v2", "secret": "s2" }))
        .await
        .unwrap();
    let b1 = handle.next_batch().await.unwrap();
    assert!(!b1.was_reset);
    expect_eq!(b1.changed_docs.len(), 1);
    assert_doc_wire_eq(&b1.changed_docs[0], "proj/d1", &fields!({ "title": "v2" }));

    // Inserting a new matching document triggers a target reset whose documents must remain
    // projected.
    db.put("proj/d2", fields!({ "title": "new", "secret": "hidden" }))
        .await
        .unwrap();
    let b2 = handle.next_batch().await.unwrap();
    assert!(b2.was_reset);
    expect_eq!(b2.changed_docs.len(), 2);
    assert_doc_wire_eq(&b2.changed_docs[0], "proj/d1", &fields!({ "title": "v2" }));
    assert_doc_wire_eq(&b2.changed_docs[1], "proj/d2", &fields!({ "title": "new" }));
}

#[gtest]
#[tokio::test]
async fn listen_query_target_with_offset_resets_when_skipped_doc_mutates() {
    let mut db = TestEnv::new().build_db();
    db.put("off/a", fields!({ "v": 1i64 })).await.unwrap();
    db.put("off/b", fields!({ "v": 2i64 })).await.unwrap();
    db.put("off/c", fields!({ "v": 3i64 })).await.unwrap();

    // Unordered query with offset(1): `reset_on_update` is false, and initial snapshot skips
    // `off/a`.
    let (mut handle, init) = db
        .listen_query(QuerySpec::collection("off").offset(1))
        .await
        .unwrap();
    expect_eq!(short_ids(&init.changed_docs), vec!["b", "c"]);

    // Deleting the offset-skipped doc `off/a` must reset the window so `off/b` becomes skipped
    // and only `off/c` remains.
    db.delete("off/a", None).await.unwrap();
    let b1 = handle.next_batch().await.unwrap();
    assert!(
        b1.was_reset,
        "deleting offset-skipped doc must emit TargetChange::Reset"
    );
    expect_eq!(short_ids(&b1.changed_docs), vec!["c"]);

    // Filtered query with offset(1): toggling filter eligibility of the skipped doc also resets.
    db.put("off_flt/d1", fields!({ "active": true }))
        .await
        .unwrap();
    db.put("off_flt/d2", fields!({ "active": true }))
        .await
        .unwrap();
    db.put("off_flt/d3", fields!({ "active": true }))
        .await
        .unwrap();

    let (mut fhandle, finit) = db
        .listen_query(
            QuerySpec::collection("off_flt")
                .where_filter(field_filter("active", Operator::Equal, true))
                .offset(1),
        )
        .await
        .unwrap();
    expect_eq!(short_ids(&finit.changed_docs), vec!["d2", "d3"]);

    db.put("off_flt/d1", fields!({ "active": false }))
        .await
        .unwrap();
    let fb1 = fhandle.next_batch().await.unwrap();
    assert!(fb1.was_reset);
    expect_eq!(short_ids(&fb1.changed_docs), vec!["d3"]);
}

#[gtest]
#[tokio::test]
async fn listen_query_target_standard_multi_doc_batch_emits_deterministic_firestore_order() {
    let mut db = TestEnv::new().build_db();

    // 1. Single-collection multi-doc incremental updates with projection must arrive in exact
    //    deterministic Firestore document order across repeated batches (independent of HashMap
    //    iteration order) without triggering TargetChange::Reset.
    let ids: Vec<String> = (0..12).map(|i| format!("d{i:02}")).collect();
    for id in &ids {
        db.put(
            &format!("batch/{id}"),
            fields!({ "v": 0i64, "hidden": "init" }),
        )
        .await
        .unwrap();
    }

    let (mut handle, init) = db
        .listen_query(QuerySpec::collection("batch").select(["v"]))
        .await
        .unwrap();
    expect_eq!(short_ids(&init.changed_docs), ids);

    for round in 1..=3i64 {
        let mut batch = WriteBatchSpec::new().put("unrelated/noise", fields!({ "v": round }));
        for id in ids.iter().rev() {
            batch = batch.put(
                &format!("batch/{id}"),
                fields!({ "v": round, "hidden": "secret" }),
            );
        }
        db.commit_writes(batch).await.unwrap();

        let update = handle.next_batch().await.unwrap();
        assert!(
            !update.was_reset,
            "in-place multi-doc batch update must not emit TargetChange::Reset"
        );
        expect_eq!(short_ids(&update.changed_docs), ids);
        for (doc, id) in update.changed_docs.iter().zip(&ids) {
            assert_doc_wire_eq(doc, &format!("batch/{id}"), &fields!({ "v": round }));
        }
    }
    handle.close().await;

    // 2. Collection-group multi-doc incremental batch must use segment-wise `DocumentRef::Ord`
    //    (`parents/doc/grp/x` < `parents/doc-1/grp/x` because segment `"doc"` < `"doc-1"` even
    //    though `'/'` > `'-'` in raw ASCII).
    let cg_paths = ["grp/a", "grp/z", "parents/doc/grp/x", "parents/doc-1/grp/x"];
    for rel in cg_paths {
        db.put(rel, fields!({ "v": 0i64 })).await.unwrap();
    }
    let (mut cg_handle, cg_init) = db
        .listen_query(QuerySpec::collection_group("grp"))
        .await
        .unwrap();
    let expected_names: Vec<String> = cg_paths.iter().map(|p| doc_path(p)).collect();
    let init_names: Vec<String> = cg_init
        .changed_docs
        .iter()
        .map(|d| d.name.clone())
        .collect();
    expect_eq!(init_names, expected_names);

    let cg_batch = cg_paths.iter().rev().fold(WriteBatchSpec::new(), |b, rel| {
        b.put(rel, fields!({ "v": 1i64 }))
    });
    db.commit_writes(cg_batch).await.unwrap();
    let cg_update = cg_handle.next_batch().await.unwrap();
    assert!(!cg_update.was_reset);
    let update_names: Vec<String> = cg_update
        .changed_docs
        .iter()
        .map(|d| d.name.clone())
        .collect();
    expect_eq!(update_names, expected_names);
    cg_handle.close().await;
}

fn make_query_listen_request(
    spec: QuerySpec,
    resume_type: Option<target::ResumeType>,
) -> ListenRequest {
    let (parent, structured_query) = spec.into_parts();
    ListenRequest {
        database: DATABASE_ROOT.to_string(),
        labels: HashMap::new(),
        target_change: Some(listen_request::TargetChange::AddTarget(Target {
            target_id: 1,
            once: false,
            expected_count: None,
            target_type: Some(target::TargetType::Query(QueryTarget {
                parent,
                query_type: Some(query_target::QueryType::StructuredQuery(structured_query)),
            })),
            resume_type,
        })),
        request_options: None,
    }
}

async fn next_query_batch(
    handle: &mut crate::harness::stream::ListenHandle,
) -> crate::harness::stream::ListenBatch {
    tokio::time::timeout(Duration::from_secs(2), handle.next_batch())
        .await
        .expect("timed out waiting for Listen batch")
        .expect("unexpected Listen stream error")
}

async fn open_query_with_resume(
    db: &mut crate::harness::client::TestDb,
    spec: QuerySpec,
    resume_type: Option<target::ResumeType>,
) -> (
    crate::harness::stream::ListenHandle,
    crate::harness::stream::ListenBatch,
) {
    let mut handle = db.open_raw_listen().await.unwrap();
    handle
        .send(make_query_listen_request(spec, resume_type))
        .await;
    let batch = next_query_batch(&mut handle).await;
    (handle, batch)
}

#[rstest]
#[case::standard(TestEnv::new())]
#[case::enterprise(TestEnv::enterprise())]
#[tokio::test]
async fn listen_query_target_resume_type_rejects_invalid_tokens_and_read_times_non_fatally(
    #[case] env: TestEnv,
) {
    use googleapis::google::protobuf::Timestamp;

    let mut db = env.build_db();
    db.put("rt_err/d1", fields!({ "v": 1i64 })).await.unwrap();

    // 1. Non-empty malformed resume_token and invalid read_time values emit TargetChange(REMOVE)
    //    WITHOUT ADD, leaving the stream open to accept a follow-up valid AddTarget.
    for invalid_resume in [
        target::ResumeType::ResumeToken(b"garbage".to_vec()),
        target::ResumeType::ResumeToken(vec![0x00]),
        target::ResumeType::ReadTime(Timestamp {
            seconds: 0,
            nanos:   0,
        }),
        target::ResumeType::ReadTime(Timestamp {
            seconds: -1,
            nanos:   0,
        }),
        target::ResumeType::ReadTime(Timestamp {
            seconds: 1_700_000_000,
            nanos:   -1,
        }),
        target::ResumeType::ReadTime(Timestamp {
            seconds: 1_700_000_000,
            nanos:   1_000_000_000,
        }),
    ] {
        let mut handle = db.open_raw_listen().await.unwrap();
        handle
            .send(make_query_listen_request(
                QuerySpec::collection("rt_err"),
                Some(invalid_resume),
            ))
            .await;
        let frame = handle
            .next_raw()
            .await
            .expect("REMOVE frame")
            .expect("non-fatal TargetChange(REMOVE), not stream Err");
        let Some(ResponseType::TargetChange(tc)) = frame.response_type else {
            panic!("expected TargetChange, got {frame:?}");
        };
        assert_eq!(tc.target_change_type, TargetChangeType::Remove as i32);
        assert_eq!(tc.target_ids, vec![1]);
        assert_eq!(
            tc.cause.as_ref().map(|c| c.code),
            Some(Code::InvalidArgument as i32)
        );

        // Same stream accepts a subsequent valid AddTarget.
        handle
            .send(make_query_listen_request(
                QuerySpec::collection("rt_err"),
                None,
            ))
            .await;
        let recovered = next_query_batch(&mut handle).await;
        assert_eq!(recovered.added_targets, vec![1]);
        assert_eq!(short_ids(&recovered.changed_docs), vec!["d1"]);
        handle.close().await;
    }

    // 2. Future read_time emits ADD -> NO_CHANGE(read_time) -> REMOVE(code = 3) and keeps stream
    //    open.
    let now_ts = db
        .query(QuerySpec::collection("rt_err"))
        .await
        .unwrap()
        .read_time
        .unwrap();
    let future_ts = Timestamp {
        seconds: now_ts.seconds + 60,
        nanos:   0,
    };
    let mut future_handle = db.open_raw_listen().await.unwrap();
    future_handle
        .send(make_query_listen_request(
            QuerySpec::collection("rt_err"),
            Some(target::ResumeType::ReadTime(future_ts)),
        ))
        .await;
    let f1 = future_handle.next_raw().await.unwrap().unwrap();
    let f2 = future_handle.next_raw().await.unwrap().unwrap();
    let f3 = future_handle.next_raw().await.unwrap().unwrap();
    assert!(matches!(
        f1.response_type,
        Some(ResponseType::TargetChange(ref tc))
            if tc.target_change_type == TargetChangeType::Add as i32 && tc.target_ids == vec![1]
    ));
    assert!(matches!(
        f2.response_type,
        Some(ResponseType::TargetChange(ref tc))
            if tc.target_change_type == TargetChangeType::NoChange as i32
                && tc.target_ids.is_empty()
                && tc.read_time == Some(future_ts)
    ));
    assert!(matches!(
        f3.response_type,
        Some(ResponseType::TargetChange(ref tc))
            if tc.target_change_type == TargetChangeType::Remove as i32
                && tc.target_ids == vec![1]
                && tc.cause.as_ref().is_some_and(|c| c.code == Code::InvalidArgument as i32)
    ));
    future_handle
        .send(make_query_listen_request(
            QuerySpec::collection("rt_err"),
            None,
        ))
        .await;
    let after_future = next_query_batch(&mut future_handle).await;
    assert_eq!(short_ids(&after_future.changed_docs), vec!["d1"]);
    future_handle.close().await;

    // 3. Empty ResumeToken falls back to full initial snapshot (RESET + all docs).
    let (empty_handle, empty_batch) = open_query_with_resume(
        &mut db,
        QuerySpec::collection("rt_err"),
        Some(target::ResumeType::ResumeToken(Vec::new())),
    )
    .await;
    assert!(empty_batch.was_reset);
    assert_eq!(short_ids(&empty_batch.changed_docs), vec!["d1"]);
    empty_handle.close().await;
}

#[rstest]
#[case::standard(TestEnv::new(), false)]
#[case::enterprise(TestEnv::enterprise(), true)]
#[tokio::test]
async fn listen_query_target_resume_token_delivers_deltas_filters_and_subsequent_live_writes(
    #[case] env: TestEnv,
    #[case] enterprise: bool,
) {
    let mut db = env.build_db();
    db.put(
        "qres/d1",
        fields!({ "keep": true, "v": 1i64, "secret": "s1" }),
    )
    .await
    .unwrap();
    db.put(
        "qres/d2",
        fields!({ "keep": true, "v": 2i64, "secret": "s2" }),
    )
    .await
    .unwrap();

    let spec = || {
        QuerySpec::collection("qres")
            .where_filter(field_filter("keep", Operator::Equal, true))
            .select(["keep", "v"])
    };

    let (init_handle, init) = open_query_with_resume(&mut db, spec(), None).await;
    let mut init_ids = short_ids(&init.changed_docs);
    init_ids.sort();
    assert_eq!(init_ids, vec!["d1", "d2"]);
    let tok_initial = init.resume_token.clone();
    init_handle.close().await;

    // (a) No changes -> no RESET, no DocumentChange, ExistenceFilter(count = 2), and subsequent
    // live write on tracked `d1` delivers incremental DocumentChange without RESET.
    let (mut h_no_change, b_no_change) = open_query_with_resume(
        &mut db,
        spec(),
        Some(target::ResumeType::ResumeToken(tok_initial.clone())),
    )
    .await;
    assert_eq!(b_no_change.added_targets, vec![1]);
    assert!(!b_no_change.was_reset);
    assert!(b_no_change.changed_docs.is_empty());
    assert_eq!(b_no_change.existence_filter_count, Some(2));
    assert!(b_no_change.saw_current);

    db.put(
        "qres/d1",
        fields!({ "keep": true, "v": 10i64, "secret": "s1b" }),
    )
    .await
    .unwrap();
    let live_after_noop = next_query_batch(&mut h_no_change).await;
    assert!(!live_after_noop.was_reset);
    assert_eq!(short_ids(&live_after_noop.changed_docs), vec!["d1"]);
    assert_doc_wire_eq(
        &live_after_noop.changed_docs[0],
        "qres/d1",
        &fields!({ "keep": true, "v": 10i64 }),
    );
    let tok_after_d1 = live_after_noop.resume_token.clone();
    h_no_change.close().await;

    // (b) d2 updated while disconnected, d1 unchanged -> only projected d2 sent (no RESET), and
    //     subsequent live update on suppressed d1 works incrementally without RESET.
    db.put(
        "qres/d2",
        fields!({ "keep": true, "v": 20i64, "secret": "s2b" }),
    )
    .await
    .unwrap();
    let (mut h_upd, b_upd) = open_query_with_resume(
        &mut db,
        spec(),
        Some(target::ResumeType::ResumeToken(tok_after_d1)),
    )
    .await;
    assert!(!b_upd.was_reset);
    assert_eq!(short_ids(&b_upd.changed_docs), vec!["d2"]);
    assert_doc_wire_eq(
        &b_upd.changed_docs[0],
        "qres/d2",
        &fields!({ "keep": true, "v": 20i64 }),
    );
    assert_eq!(
        b_upd.existence_filter_count,
        if enterprise { None } else { Some(2) }
    );

    db.put(
        "qres/d1",
        fields!({ "keep": true, "v": 11i64, "secret": "s1c" }),
    )
    .await
    .unwrap();
    let live_d1 = next_query_batch(&mut h_upd).await;
    assert!(!live_d1.was_reset);
    assert_eq!(short_ids(&live_d1.changed_docs), vec!["d1"]);
    let tok_after_d2 = live_d1.resume_token.clone();
    h_upd.close().await;

    // (c) New matching d3 created while disconnected -> only d3 sent (no RESET).
    db.put(
        "qres/d3",
        fields!({ "keep": true, "v": 30i64, "secret": "s3" }),
    )
    .await
    .unwrap();
    let (h_create, b_create) = open_query_with_resume(
        &mut db,
        spec(),
        Some(target::ResumeType::ResumeToken(tok_after_d2)),
    )
    .await;
    assert!(!b_create.was_reset);
    assert_eq!(short_ids(&b_create.changed_docs), vec!["d3"]);
    assert_eq!(
        b_create.existence_filter_count,
        if enterprise { None } else { Some(3) }
    );
    let tok_three = b_create.resume_token.clone();
    h_create.close().await;

    // (d) d1 exits filter while disconnected -> Standard emits ExistenceFilter(count: 2) without
    //     RESET or removed_target_ids; Enterprise emits DocumentChange(removed_target_ids: [1]).
    db.put(
        "qres/d1",
        fields!({ "keep": false, "v": 11i64, "secret": "s1d" }),
    )
    .await
    .unwrap();
    let (h_exit, b_exit) = open_query_with_resume(
        &mut db,
        spec(),
        Some(target::ResumeType::ResumeToken(tok_three)),
    )
    .await;
    assert!(!b_exit.was_reset);
    assert!(b_exit.changed_docs.is_empty());
    if enterprise {
        assert_eq!(short_ids(&b_exit.removed_docs_via_change), vec!["d1"]);
        assert_eq!(b_exit.existence_filter_count, None);
    } else {
        assert!(b_exit.removed_docs_via_change.is_empty());
        assert_eq!(b_exit.existence_filter_count, Some(2));
    }
    let tok_two = b_exit.resume_token.clone();
    h_exit.close().await;

    // (e) d3 deleted while disconnected -> both editions emit ExistenceFilter(count: 1) without
    // RESET.
    db.delete("qres/d3", None).await.unwrap();
    let (h_del, b_del) = open_query_with_resume(
        &mut db,
        spec(),
        Some(target::ResumeType::ResumeToken(tok_two)),
    )
    .await;
    assert!(!b_del.was_reset);
    assert!(b_del.changed_docs.is_empty());
    assert!(b_del.removed_docs_via_change.is_empty());
    assert_eq!(b_del.existence_filter_count, Some(1));
    h_del.close().await;
}

#[rstest]
#[case::standard(TestEnv::new(), false)]
#[case::enterprise(TestEnv::enterprise(), true)]
#[tokio::test]
async fn listen_query_target_historical_read_time_limit_offset_and_find_nearest_resume(
    #[case] env: TestEnv,
    #[case] enterprise: bool,
) {
    use googleapis::google::{
        firestore::v1::structured_query::{FindNearest, find_nearest::DistanceMeasure},
        protobuf::{Int32Value, Timestamp},
    };

    let mut db = env.build_db();

    // 1. Historical ReadTime replay and suppression
    let t_before = db
        .query(QuerySpec::collection("hist"))
        .await
        .unwrap()
        .read_time
        .unwrap();
    let d1_doc = db.put("hist/d1", fields!({ "v": 1i64 })).await.unwrap();
    let t_after_d1 = d1_doc.update_time.unwrap();
    let d2_doc = db.put("hist/d2", fields!({ "v": 2i64 })).await.unwrap();
    let t_after_d2 = d2_doc.update_time.unwrap();
    db.delete("hist/d1", None).await.unwrap();

    // Before writes -> replays currently matching d2 without RESET.
    let (h_before, b_before) = open_query_with_resume(
        &mut db,
        QuerySpec::collection("hist"),
        Some(target::ResumeType::ReadTime(t_before)),
    )
    .await;
    assert!(!b_before.was_reset);
    assert_eq!(short_ids(&b_before.changed_docs), vec!["d2"]);
    h_before.close().await;

    // At t_after_d1 (d1 existed, d2 did not; d1 was later deleted) -> emits d2 +
    // ExistenceFilter(1).
    let (h_mid, b_mid) = open_query_with_resume(
        &mut db,
        QuerySpec::collection("hist"),
        Some(target::ResumeType::ReadTime(t_after_d1)),
    )
    .await;
    assert!(!b_mid.was_reset);
    assert_eq!(short_ids(&b_mid.changed_docs), vec!["d2"]);
    assert_eq!(b_mid.existence_filter_count, Some(1));
    h_mid.close().await;

    // At t_after_d2 (d2 unchanged, d1 deleted) -> suppresses d2, emits ExistenceFilter(1), and
    // subsequent live update to d2 arrives incrementally without RESET.
    let (mut h_late, b_late) = open_query_with_resume(
        &mut db,
        QuerySpec::collection("hist"),
        Some(target::ResumeType::ReadTime(t_after_d2)),
    )
    .await;
    assert!(!b_late.was_reset);
    assert!(b_late.changed_docs.is_empty());
    assert_eq!(b_late.existence_filter_count, Some(1));

    db.put("hist/d2", fields!({ "v": 200i64 })).await.unwrap();
    let live_hist = next_query_batch(&mut h_late).await;
    assert!(!live_hist.was_reset);
    assert_eq!(short_ids(&live_hist.changed_docs), vec!["d2"]);
    h_late.close().await;

    // 2. limit(2) resume unconditionally triggers TargetChange(RESET) with full current window on
    //    both non-evicting and evicting additions.
    db.put("lim/d1", fields!({ "v": 1i64 })).await.unwrap();
    db.put("lim/d2", fields!({ "v": 2i64 })).await.unwrap();
    let lim_spec = || QuerySpec::collection("lim").order_asc("v").limit(2);
    let (h_lim_init, b_lim_init) = open_query_with_resume(&mut db, lim_spec(), None).await;
    assert_eq!(short_ids(&b_lim_init.changed_docs), vec!["d1", "d2"]);
    let tok_lim = b_lim_init.resume_token.clone();
    h_lim_init.close().await;

    // Adding d3(v=3) keeps [d1, d2] in window and still emits TargetChange(RESET) with [d1, d2].
    db.put("lim/d3", fields!({ "v": 3i64 })).await.unwrap();
    let (h_lim_keep, b_lim_keep) = open_query_with_resume(
        &mut db,
        lim_spec(),
        Some(target::ResumeType::ResumeToken(tok_lim.clone())),
    )
    .await;
    assert!(b_lim_keep.was_reset);
    assert_eq!(short_ids(&b_lim_keep.changed_docs), vec!["d1", "d2"]);
    h_lim_keep.close().await;

    // Adding d0(v=0) evicts d2 -> TargetChange(RESET) with [d0, d1].
    db.put("lim/d0", fields!({ "v": 0i64 })).await.unwrap();
    let (h_lim_evict, b_lim_evict) = open_query_with_resume(
        &mut db,
        lim_spec(),
        Some(target::ResumeType::ResumeToken(tok_lim)),
    )
    .await;
    assert!(b_lim_evict.was_reset);
    assert_eq!(short_ids(&b_lim_evict.changed_docs), vec!["d0", "d1"]);
    h_lim_evict.close().await;

    // 3. offset(1) eviction resets cleanly when skipped doc is deleted while disconnected.
    db.put("off_res/a", fields!({ "v": 1i64 })).await.unwrap();
    db.put("off_res/b", fields!({ "v": 2i64 })).await.unwrap();
    db.put("off_res/c", fields!({ "v": 3i64 })).await.unwrap();
    let off_spec = || QuerySpec::collection("off_res").order_asc("v").offset(1);
    let (h_off_init, b_off_init) = open_query_with_resume(&mut db, off_spec(), None).await;
    assert_eq!(short_ids(&b_off_init.changed_docs), vec!["b", "c"]);
    let tok_off = b_off_init.resume_token.clone();
    h_off_init.close().await;

    db.delete("off_res/a", None).await.unwrap();
    let (h_off_res, b_off_res) = open_query_with_resume(
        &mut db,
        off_spec(),
        Some(target::ResumeType::ResumeToken(tok_off)),
    )
    .await;
    assert!(b_off_res.was_reset);
    assert_eq!(short_ids(&b_off_res.changed_docs), vec!["c"]);
    h_off_res.close().await;

    // 4. findNearest QueryTarget with resume_token & historical read_time
    use crate::harness::builders::vec_val;
    db.put("vec_res/v1", fields!({ "emb": vec_val([1.0, 0.0]) }))
        .await
        .unwrap();
    db.put("vec_res/v2", fields!({ "emb": vec_val([0.0, 1.0]) }))
        .await
        .unwrap();
    let vec_spec = || {
        QuerySpec::collection("vec_res").find_nearest(FindNearest {
            vector_field: Some(
                googleapis::google::firestore::v1::structured_query::FieldReference {
                    field_path: "emb".to_string(),
                },
            ),
            query_vector: Some(vec_val([1.0, 0.0])),
            distance_measure: DistanceMeasure::Euclidean as i32,
            limit: Some(Int32Value { value: 2 }),
            distance_result_field: "dist".to_string(),
            distance_threshold: None,
        })
    };
    let (h_vec_init, b_vec_init) = open_query_with_resume(&mut db, vec_spec(), None).await;
    assert_eq!(short_ids(&b_vec_init.changed_docs), vec!["v1", "v2"]);
    let tok_vec = b_vec_init.resume_token.clone();
    let rt_before_v3 = b_vec_init.read_time.unwrap_or(Timestamp {
        seconds: 0,
        nanos:   1,
    });
    h_vec_init.close().await;

    // No change -> 0 doc changes, ExistenceFilter(2), no RESET.
    let (h_vec_noop, b_vec_noop) = open_query_with_resume(
        &mut db,
        vec_spec(),
        Some(target::ResumeType::ResumeToken(tok_vec.clone())),
    )
    .await;
    assert!(!b_vec_noop.was_reset);
    assert!(b_vec_noop.changed_docs.is_empty());
    assert_eq!(b_vec_noop.existence_filter_count, Some(2));
    h_vec_noop.close().await;

    // Closer v3 added -> evicts v2 from top-2 without RESET.
    db.put("vec_res/v3", fields!({ "emb": vec_val([1.0, 0.1]) }))
        .await
        .unwrap();
    let (h_vec_delta, b_vec_delta) = open_query_with_resume(
        &mut db,
        vec_spec(),
        Some(target::ResumeType::ResumeToken(tok_vec)),
    )
    .await;
    assert!(!b_vec_delta.was_reset);
    assert_eq!(short_ids(&b_vec_delta.changed_docs), vec!["v3"]);
    assert!(b_vec_delta.changed_docs[0].fields.contains_key("dist"));
    if enterprise {
        assert_eq!(short_ids(&b_vec_delta.removed_docs_via_change), vec!["v2"]);
        assert_eq!(b_vec_delta.existence_filter_count, None);
    } else {
        assert_eq!(b_vec_delta.existence_filter_count, Some(2));
    }
    h_vec_delta.close().await;

    // Historical read_time replays v3 cleanly as well.
    let (h_vec_hist, b_vec_hist) = open_query_with_resume(
        &mut db,
        vec_spec(),
        Some(target::ResumeType::ReadTime(rt_before_v3)),
    )
    .await;
    assert!(!b_vec_hist.was_reset);
    assert_eq!(short_ids(&b_vec_hist.changed_docs), vec!["v3"]);
    h_vec_hist.close().await;
}
