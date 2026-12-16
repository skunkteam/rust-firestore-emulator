use std::sync::Arc;

use googleapis::{
    FieldMap,
    google::firestore::v1::{Document, Value, Write, write},
};
use tokio::sync::broadcast::error::RecvError;

use super::*;
use crate::{
    GenericDatabaseError,
    reference::{CollectionRef, DocumentRef},
};

#[tokio::test]
async fn clear_database_closes_events_and_suppresses_stale_inflight_emissions() {
    let project: &'static FirestoreProject =
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let mut proj_rx = project.subscribe_project_events();

    let db1 = project.database(&root).await;
    let mut db_rx = db1.subscribe();

    // Drain initial DatabaseCreated.
    assert!(matches!(
        proj_rx.try_recv().unwrap(),
        ProjectEvent::DatabaseCreated { .. }
    ));

    // Clear while `db1` still has an extra `Arc` held (simulating an in-flight RPC).
    project.clear_database(&root).await;

    // 1. DatabaseEvent channel closes immediately without waiting for `db1` Arc drop.
    assert!(matches!(db_rx.recv().await, Err(RecvError::Closed)));

    // 2. DatabaseCleared is emitted before any subsequent DatabaseCreated.
    assert!(matches!(
        proj_rx.try_recv().unwrap(),
        ProjectEvent::DatabaseCleared { .. }
    ));

    // 3. Stale writes/commits/config changes on cleared `db1` fail or emit no project events.
    let doc_ref: DocumentRef = "projects/p/databases/(default)/documents/c/d"
        .parse()
        .unwrap();
    let write_err = db1
        .write(Write {
            operation: Some(write::Operation::Update(Document {
                name: doc_ref.to_string(),
                fields: FieldMap::from([("k".to_string(), Value::integer(1))]),
                ..Default::default()
            })),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(matches!(write_err, GenericDatabaseError::Aborted(_)));

    db1.set_enterprise_edition(true);
    db1.set_optimistic_concurrency(true);
    assert!(proj_rx.try_recv().is_err());

    // 4. Recreating the database emits DatabaseCreated strictly after DatabaseCleared.
    let db2 = project.database(&root).await;
    assert!(!Arc::ptr_eq(&db1, &db2));
    assert!(matches!(
        proj_rx.try_recv().unwrap(),
        ProjectEvent::DatabaseCreated { .. }
    ));
}

#[tokio::test]
async fn database_for_listener_returns_err_default_edition_only_when_absent_and_mismatched() {
    for (default_enterprise, mismatched_req, expected_default) in [
        (
            false,
            DatabaseEdition::Enterprise,
            DatabaseEdition::Standard,
        ),
        (true, DatabaseEdition::Standard, DatabaseEdition::Enterprise),
    ] {
        let project: &'static FirestoreProject =
            Box::leak(Box::new(FirestoreProject::new(FirestoreConfig {
                default_enterprise,
                ..Default::default()
            })));
        let absent: RootRef = "projects/p/databases/absent".parse().unwrap();
        let overridden: RootRef = "projects/p/databases/overridden".parse().unwrap();
        let mut proj_rx = project.subscribe_project_events();

        // Absent DB with mismatched required edition returns Err(default_edition) without creating.
        assert_eq!(
            project
                .database_for_listener(&absent, Some(mismatched_req))
                .await
                .unwrap_err(),
            expected_default
        );
        assert!(project.get_existing_database(&absent).await.is_none());
        assert!(proj_rx.try_recv().is_err());

        // Absent DB with matching edition or None creates the DB.
        let created = project
            .database_for_listener(&absent, Some(expected_default))
            .await
            .unwrap();
        assert_eq!(created.settings().edition, expected_default);
        assert!(matches!(
            proj_rx.try_recv().unwrap(),
            ProjectEvent::DatabaseCreated { ref database, .. } if database == &absent
        ));

        // Existing DB returns Ok(db) even when its edition differs from required_edition.
        let db_overridden = project.database(&overridden).await;
        let _ev = proj_rx.try_recv().unwrap();
        db_overridden.set_enterprise_edition(!default_enterprise);
        let got = project
            .database_for_listener(&overridden, Some(expected_default))
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&got, &db_overridden));
    }
}

#[tokio::test]
async fn clear_database_and_database_creation_preserve_event_order() {
    let project: &'static FirestoreProject =
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let mut proj_rx = project.subscribe_project_events();

    drop(project.database(&root).await);
    assert!(matches!(
        proj_rx.try_recv().unwrap(),
        ProjectEvent::DatabaseCreated { .. }
    ));

    let mut exists = true;
    for _ in 0..32 {
        let root_a = root.clone();
        let root_b = root.clone();
        tokio::join!(project.clear_database(&root_a), async move {
            let _db = project.database(&root_b).await;
        });
        while let Ok(ev) = proj_rx.try_recv() {
            match ev {
                ProjectEvent::DatabaseCleared { .. } => {
                    assert!(exists, "DatabaseCleared emitted when DB was absent");
                    exists = false;
                }
                ProjectEvent::DatabaseCreated { .. } => {
                    assert!(!exists, "DatabaseCreated emitted while DB already existed");
                    exists = true;
                }
                _ => {}
            }
        }
    }
}

#[tokio::test]
async fn clear_database_emits_contention_database_cleared_and_suppresses_stale_emissions() {
    use std::task::Poll;

    use futures_util::poll;
    use tokio::sync::broadcast::error::TryRecvError;

    use crate::database::lock::{ContentionSseEvent, LockPriority, SessionKind};

    let project: &'static FirestoreProject =
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let db1 = project.database(&root).await;

    let mut sub = project.subscribe_contention_events();
    assert_eq!(project.contention_subscriber_count(), 1);

    let d1: DocumentRef = "projects/p/databases/(default)/documents/c/d"
        .parse()
        .unwrap();
    let holder = db1.locks.new_session(
        None,
        SessionKind::SingleWrite,
        LockPriority::NextSeq,
        false,
        false,
    );
    let held = holder.acquire_write(&d1).await.unwrap();
    let waiter = db1.locks.new_session(
        None,
        SessionKind::PointRead,
        LockPriority::NextSeq,
        false,
        false,
    );
    let mut wait_fut = Box::pin(waiter.acquire_read(&d1));
    assert!(matches!(poll!(&mut wait_fut), Poll::Pending));

    assert_eq!(
        sub.rx.try_recv().unwrap(),
        ContentionSseEvent::ContentionChanged {
            database: root.clone(),
        }
    );

    project.clear_database(&root).await;
    assert_eq!(
        sub.rx.try_recv().unwrap(),
        ContentionSseEvent::DatabaseCleared {
            database: root.clone(),
        }
    );

    // Waiter unblocked by DatabaseCleared; releasing/closing on cleared db1 must not emit stale
    // SSE.
    assert!(wait_fut.await.is_err());
    drop(held);
    holder.close();
    waiter.close();
    assert!(matches!(sub.rx.try_recv(), Err(TryRecvError::Empty)));

    // Snapshot on absent cleared DB returns empty without creating a DB.
    assert!(
        project
            .contention_snapshot(Some(&root))
            .await
            .databases
            .is_empty()
    );
    assert!(matches!(sub.rx.try_recv(), Err(TryRecvError::Empty)));

    drop(sub);
    assert_eq!(project.contention_subscriber_count(), 0);
}

async fn collect_export_bytes(
    project: &FirestoreProject,
    targets: Option<&[RootRef]>,
) -> std::result::Result<Vec<u8>, GenericDatabaseError> {
    let plan = project.prepare_export(targets).await?;
    let mut stream = plan.into_stream();
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        out.extend_from_slice(&chunk.expect("export stream should not fail"));
    }
    Ok(out)
}

fn bytes_stream(
    chunks: Vec<std::result::Result<Bytes, SnapshotError>>,
) -> impl Stream<Item = std::result::Result<Bytes, SnapshotError>> + Unpin {
    tokio_stream::iter(chunks)
}

#[tokio::test]
async fn concurrent_write_mvcc_point_in_time_export() {
    let project: &'static FirestoreProject =
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let unknown: RootRef = "projects/p/databases/missing".parse().unwrap();
    let col: CollectionRef = format!("{root}/c").parse().unwrap();

    let db = project.database(&root).await;
    db.create_doc(
        &col,
        "d1",
        FieldMap::from([("v".to_string(), Value::integer(1))]),
        None,
    )
    .await
    .unwrap();
    db.create_doc(
        &col,
        "d2",
        FieldMap::from([("v".to_string(), Value::integer(1))]),
        None,
    )
    .await
    .unwrap();

    // Explicit missing target fails with NotFound without lazy creation.
    let err = project
        .prepare_export(Some(std::slice::from_ref(&unknown)))
        .await
        .unwrap_err();
    assert!(matches!(err, GenericDatabaseError::NotFound(_)));
    assert_eq!(project.database_names().await, vec![root.clone()]);

    // Duplicate explicit targets deduplicate to single_target() == Some(&root).
    let plan = project
        .prepare_export(Some(&[root.clone(), root.clone()]))
        .await
        .unwrap();
    assert_eq!(plan.single_target(), Some(&root));

    // Mutate & delete after prepare_export while streaming; exported snapshot stays at snap
    // time.
    let mut stream = plan.into_stream();
    let d1: DocumentRef = format!("{root}/c/d1").parse().unwrap();
    let d2: DocumentRef = format!("{root}/c/d2").parse().unwrap();
    db.delete_doc(&d1, None).await.unwrap();
    db.update_doc(
        &d2,
        FieldMap::from([("v".to_string(), Value::integer(99))]),
        None,
        None,
        None,
    )
    .await
    .unwrap();
    db.create_doc(
        &col,
        "d3",
        FieldMap::from([("v".to_string(), Value::integer(3))]),
        None,
    )
    .await
    .unwrap();

    let mut exported = Vec::new();
    while let Some(chunk) = stream.next().await {
        exported.extend_from_slice(&chunk.unwrap());
    }

    let project2: &'static FirestoreProject =
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let summary = project2
        .import_snapshot(bytes_stream(vec![Ok(Bytes::from(exported))]))
        .await
        .unwrap();
    assert_eq!(summary.total_databases(), 1);
    assert_eq!(summary.total_documents(), 2);

    let db2 = project2.database(&root).await;
    assert_eq!(
        db2.get_doc(&d1, crate::read_consistency::ReadConsistency::Default)
            .await
            .unwrap()
            .unwrap()
            .fields["v"]
            .as_integer(),
        Some(1)
    );
    assert_eq!(
        db2.get_doc(&d2, crate::read_consistency::ReadConsistency::Default)
            .await
            .unwrap()
            .unwrap()
            .fields["v"]
            .as_integer(),
        Some(1)
    );
    let d3: DocumentRef = format!("{root}/c/d3").parse().unwrap();
    assert!(
        db2.get_doc(&d3, crate::read_consistency::ReadConsistency::Default)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn reconnecting_documents_listener_with_resume_token_while_writes_race_import() {
    use googleapis::google::firestore::v1::{
        ListenRequest, Target, listen_request,
        listen_response::ResponseType,
        target::{self, DocumentsTarget, ResumeType},
        target_change::TargetChangeType,
    };
    use tokio::sync::mpsc;
    use tokio_stream::wrappers::ReceiverStream;

    let project: &'static FirestoreProject =
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let col: CollectionRef = format!("{root}/c").parse().unwrap();
    let doc_ref: DocumentRef = format!("{root}/c/doc1").parse().unwrap();

    let db1 = project.database(&root).await;
    db1.create_doc(
        &col,
        "doc1",
        FieldMap::from([("v".to_string(), Value::integer(1))]),
        None,
    )
    .await
    .unwrap();
    let snapshot = collect_export_bytes(project, None).await.unwrap();

    // Capture pre-import resume_token from an initial DocumentsTarget listener.
    let (req_tx, req_rx) = mpsc::channel(4);
    let mut live_stream = project.listen(ReceiverStream::new(req_rx));
    req_tx
        .send(ListenRequest {
            database: root.to_string(),
            labels: Default::default(),
            target_change: Some(listen_request::TargetChange::AddTarget(Target {
                target_id: 1,
                once: false,
                expected_count: None,
                target_type: Some(target::TargetType::Documents(DocumentsTarget {
                    documents: vec![doc_ref.to_string()],
                })),
                resume_type: None,
            })),
            request_options: None,
        })
        .await
        .unwrap();

    let mut pre_import_token = Vec::new();
    while let Some(frame) = live_stream.next().await {
        if let Some(ResponseType::TargetChange(tc)) = frame.unwrap().response_type {
            if tc.target_change_type == TargetChangeType::Current as i32 {
                pre_import_token = tc.resume_token;
            } else if tc.target_change_type == TargetChangeType::NoChange as i32
                && tc.target_ids.is_empty()
            {
                break;
            }
        }
    }
    assert!(!pre_import_token.is_empty());

    // Start streaming import, then commit live writes on `db1` while decoder is mid-stream.
    let (chunk_tx, chunk_rx) = mpsc::channel::<std::result::Result<Bytes, SnapshotError>>(4);
    let split_at = snapshot.len() / 2;
    chunk_tx
        .send(Ok(Bytes::copy_from_slice(&snapshot[..split_at])))
        .await
        .unwrap();

    let import_handle =
        tokio::spawn(async move { project.import_snapshot(ReceiverStream::new(chunk_rx)).await });
    tokio::task::yield_now().await;

    // Live write commits on `db1` during decode with timestamp > `pre_import_token`.
    db1.update_doc(
        &doc_ref,
        FieldMap::from([("v".to_string(), Value::integer(99))]),
        None,
        None,
        None,
    )
    .await
    .unwrap();

    chunk_tx
        .send(Ok(Bytes::copy_from_slice(&snapshot[split_at..])))
        .await
        .unwrap();
    drop(chunk_tx);
    import_handle.await.unwrap().unwrap();

    // Active listener must eventually converge on restored value `1`.
    let mut saw_restored = false;
    while let Some(frame) = live_stream.next().await {
        match frame.unwrap().response_type {
            Some(ResponseType::DocumentChange(dc)) => {
                if dc.document.as_ref().and_then(|d| d.fields.get("v")) == Some(&Value::integer(1))
                {
                    saw_restored = true;
                }
            }
            Some(ResponseType::TargetChange(tc))
                if tc.target_change_type == TargetChangeType::NoChange as i32
                    && tc.target_ids.is_empty()
                    && saw_restored =>
            {
                break;
            }
            _ => {}
        }
    }
    assert!(saw_restored);
    drop(req_tx);

    // Reconnect a DocumentsTarget listener with the pre-import resume_token: because
    // `import_time` is stamped after `old_db.mark_cleared()`, it strictly exceeds the
    // pre-import token and delivers the restored `v = 1` document.
    let (req2_tx, req2_rx) = mpsc::channel(4);
    let mut reconnected = project.listen(ReceiverStream::new(req2_rx));
    req2_tx
        .send(ListenRequest {
            database: root.to_string(),
            labels: Default::default(),
            target_change: Some(listen_request::TargetChange::AddTarget(Target {
                target_id: 1,
                once: false,
                expected_count: None,
                target_type: Some(target::TargetType::Documents(DocumentsTarget {
                    documents: vec![doc_ref.to_string()],
                })),
                resume_type: Some(ResumeType::ResumeToken(pre_import_token)),
            })),
            request_options: None,
        })
        .await
        .unwrap();

    let mut got_v1 = false;
    while let Some(frame) = reconnected.next().await {
        match frame.unwrap().response_type {
            Some(ResponseType::DocumentChange(dc)) => {
                assert_eq!(
                    dc.document.as_ref().and_then(|d| d.fields.get("v")),
                    Some(&Value::integer(1))
                );
                got_v1 = true;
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
    assert!(got_v1);
    drop(req2_tx);
}

#[tokio::test]
async fn selective_overwrite_empty_db_zero_db_and_project_events() {
    let project: &'static FirestoreProject =
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let app: RootRef = "projects/p/databases/app".parse().unwrap();
    let audit: RootRef = "projects/p/databases/audit".parse().unwrap();
    let scratch: RootRef = "projects/p/databases/scratch".parse().unwrap();

    let db_app = project.database(&app).await;
    db_app
        .create_doc(
            &format!("{app}/users").parse().unwrap(),
            "u1",
            FieldMap::from([("role".to_string(), Value::string("admin"))]),
            None,
        )
        .await
        .unwrap();
    db_app
        .create_doc(
            &format!("{app}/rooms/r1/messages").parse().unwrap(),
            "m1",
            FieldMap::new(),
            None,
        )
        .await
        .unwrap();

    let db_audit = project.database(&audit).await;
    db_audit.set_config(true, true);

    let db_scratch = project.database(&scratch).await;
    db_scratch
        .create_doc(
            &format!("{scratch}/notes").parse().unwrap(),
            "n1",
            FieldMap::from([("v".to_string(), Value::integer(1))]),
            None,
        )
        .await
        .unwrap();

    let snapshot = collect_export_bytes(project, Some(&[app.clone(), audit.clone()]))
        .await
        .unwrap();

    // Mutate all three databases after checkpoint.
    db_app
        .delete_doc(&format!("{app}/users/u1").parse().unwrap(), None)
        .await
        .unwrap();
    db_app.set_config(true, true);
    db_audit
        .create_doc(
            &format!("{audit}/leaked").parse().unwrap(),
            "bad",
            FieldMap::from([("v".to_string(), Value::integer(1))]),
            None,
        )
        .await
        .unwrap();
    db_scratch
        .create_doc(
            &format!("{scratch}/notes").parse().unwrap(),
            "n2",
            FieldMap::from([("v".to_string(), Value::integer(2))]),
            None,
        )
        .await
        .unwrap();

    let mut proj_rx = project.subscribe_project_events();
    let summary = project
        .import_snapshot(bytes_stream(vec![Ok(Bytes::from(snapshot.clone()))]))
        .await
        .unwrap();

    assert_eq!(summary.total_databases(), 2);
    assert_eq!(summary.total_documents(), 2);
    assert_eq!(summary.import_id, Some(1));
    assert_eq!(
        summary.databases,
        vec![
            ImportedDatabase {
                name: app.clone(),
                settings: crate::DatabaseSettings::for_edition(DatabaseEdition::Standard),
                document_count: 2,
                replaced: true,
            },
            ImportedDatabase {
                name: audit.clone(),
                settings: crate::DatabaseSettings::for_edition(DatabaseEdition::Enterprise),
                document_count: 0,
                replaced: true,
            },
        ]
    );

    let ev1 = proj_rx.try_recv().unwrap();
    let ev2 = proj_rx.try_recv().unwrap();
    assert!(matches!(
        ev1,
        ProjectEvent::DatabaseReplaced {
            ref database,
            import_id: 1,
        } if database == &app
    ));
    assert!(matches!(
        ev2,
        ProjectEvent::DatabaseReplaced {
            ref database,
            import_id: 1,
        } if database == &audit
    ));
    assert!(proj_rx.try_recv().is_err());

    // `app` and `audit` restored; `scratch` untouched.
    let restored_app = project.database(&app).await;
    assert_eq!(
        restored_app.settings(),
        crate::DatabaseSettings::for_edition(DatabaseEdition::Standard)
    );
    assert!(
        restored_app
            .get_doc(
                &format!("{app}/users/u1").parse().unwrap(),
                crate::read_consistency::ReadConsistency::Default,
            )
            .await
            .unwrap()
            .is_some()
    );

    let restored_audit = project.database(&audit).await;
    assert_eq!(
        restored_audit.settings(),
        crate::DatabaseSettings::for_edition(DatabaseEdition::Enterprise)
    );
    assert!(
        restored_audit
            .list_collection_ids(&crate::reference::Ref::Root(audit.clone()), 0, "")
            .await
            .unwrap()
            .0
            .is_empty()
    );

    assert!(
        db_scratch
            .get_doc(
                &format!("{scratch}/notes/n2").parse().unwrap(),
                crate::read_consistency::ReadConsistency::Default,
            )
            .await
            .unwrap()
            .is_some()
    );

    // Fresh project receives `DatabaseCreated` and `replaced == false`.
    let project2: &'static FirestoreProject =
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let mut proj2_rx = project2.subscribe_project_events();
    let created_summary = project2
        .import_snapshot(bytes_stream(vec![Ok(Bytes::from(snapshot))]))
        .await
        .unwrap();
    assert_eq!(created_summary.import_id, Some(1));
    assert!(created_summary.databases.iter().all(|d| !d.replaced));
    assert!(matches!(
        proj2_rx.try_recv().unwrap(),
        ProjectEvent::DatabaseCreated {
            ref database,
            import_id: Some(1),
        } if database == &app
    ));
    assert!(matches!(
        proj2_rx.try_recv().unwrap(),
        ProjectEvent::DatabaseCreated {
            ref database,
            import_id: Some(1),
        } if database == &audit
    ));

    // Zero-database snapshot imports as a no-op without modifying live databases.
    let empty_project: &'static FirestoreProject =
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let empty_snap = collect_export_bytes(empty_project, None).await.unwrap();
    let noop_summary = project
        .import_snapshot(bytes_stream(vec![Ok(Bytes::from(empty_snap))]))
        .await
        .unwrap();
    assert_eq!(noop_summary.total_databases(), 0);
    assert_eq!(noop_summary.total_documents(), 0);
    assert_eq!(noop_summary.import_id, None);
    assert!(proj_rx.try_recv().is_err());
    assert_eq!(project.database_names().await.len(), 3);

    // Next non-empty import increments import_id monotonically (skipping the 0-DB no-op).
    let summary_next = project
        .import_snapshot(bytes_stream(vec![Ok(Bytes::from(
            collect_export_bytes(project, Some(std::slice::from_ref(&app)))
                .await
                .unwrap(),
        ))]))
        .await
        .unwrap();
    assert_eq!(summary_next.import_id, Some(2));
    assert!(matches!(
        proj_rx.try_recv().unwrap(),
        ProjectEvent::DatabaseReplaced {
            ref database,
            import_id: 2,
        } if database == &app
    ));
}

#[tokio::test]
async fn import_lock_rejects_overlaps_and_releases_on_errors_or_cancellation() {
    use tokio::sync::mpsc;
    use tokio_stream::wrappers::ReceiverStream;

    let project: &'static FirestoreProject =
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let col: CollectionRef = format!("{root}/c").parse().unwrap();
    let doc_ref: DocumentRef = format!("{root}/c/d1").parse().unwrap();

    let db = project.database(&root).await;
    db.create_doc(
        &col,
        "d1",
        FieldMap::from([("v".to_string(), Value::integer(1))]),
        None,
    )
    .await
    .unwrap();
    let valid_snapshot = collect_export_bytes(project, None).await.unwrap();

    // Update live state so any failed/cancelled import must leave `v = 2` untouched.
    db.update_doc(
        &doc_ref,
        FieldMap::from([("v".to_string(), Value::integer(2))]),
        None,
        None,
        None,
    )
    .await
    .unwrap();

    // 1. Overlapping import fails immediately with ImportInProgress until first completes.
    let (tx, rx) = mpsc::channel::<std::result::Result<Bytes, SnapshotError>>(4);
    let split_at = valid_snapshot.len() / 2;
    tx.send(Ok(Bytes::copy_from_slice(&valid_snapshot[..split_at])))
        .await
        .unwrap();

    let mut import_fut = Box::pin(project.import_snapshot(ReceiverStream::new(rx)));
    assert!(futures_util::poll!(&mut import_fut).is_pending());

    let overlap_err = project
        .import_snapshot(bytes_stream(vec![Ok(Bytes::from(valid_snapshot.clone()))]))
        .await
        .unwrap_err();
    assert!(matches!(overlap_err, SnapshotError::ImportInProgress));

    // 2. Cancelling (dropping) an in-progress import future releases `import_lock`.
    drop(import_fut);
    drop(tx);

    // 3. Stream error releases `import_lock` and leaves `v = 2` intact.
    let stream_err = project
        .import_snapshot(bytes_stream(vec![
            Ok(Bytes::copy_from_slice(&valid_snapshot[..split_at])),
            Err(SnapshotError::Stream("transport reset".to_string())),
        ]))
        .await
        .unwrap_err();
    assert!(matches!(stream_err, SnapshotError::Stream(_)));
    assert_eq!(
        db.get_doc(&doc_ref, crate::read_consistency::ReadConsistency::Default)
            .await
            .unwrap()
            .unwrap()
            .fields["v"]
            .as_integer(),
        Some(2)
    );

    // 4. Live task holding import_lock rejects overlapping import until completion, then releases
    //    cleanly so subsequent imports succeed.
    let (tx2, rx2) = mpsc::channel::<std::result::Result<Bytes, SnapshotError>>(4);
    tx2.send(Ok(Bytes::copy_from_slice(&valid_snapshot[..split_at])))
        .await
        .unwrap();
    let import_task =
        tokio::spawn(async move { project.import_snapshot(ReceiverStream::new(rx2)).await });
    tokio::task::yield_now().await;
    let overlap2 = project
        .import_snapshot(bytes_stream(vec![Ok(Bytes::from(valid_snapshot.clone()))]))
        .await
        .unwrap_err();
    assert!(matches!(overlap2, SnapshotError::ImportInProgress));
    tx2.send(Ok(Bytes::copy_from_slice(&valid_snapshot[split_at..])))
        .await
        .unwrap();
    drop(tx2);
    let summary = import_task.await.unwrap().unwrap();
    assert_eq!(summary.total_documents(), 1);
    let db_after = project.database(&root).await;
    assert_eq!(
        db_after
            .get_doc(&doc_ref, crate::read_consistency::ReadConsistency::Default)
            .await
            .unwrap()
            .unwrap()
            .fields["v"]
            .as_integer(),
        Some(1)
    );

    // 5. Subsequent import succeeds cleanly after previous import completed.
    let summary2 = project
        .import_snapshot(bytes_stream(vec![Ok(Bytes::from(valid_snapshot))]))
        .await
        .unwrap();
    assert_eq!(summary2.total_documents(), 1);
}

#[tokio::test]
async fn telemetry_clears_imports_and_config_snapshot_track_lifecycle_safely() {
    use std::time::Duration;

    use tokio::sync::mpsc;
    use tokio_stream::wrappers::ReceiverStream;

    let default_proj: &'static FirestoreProject =
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let default_snap = default_proj.telemetry_snapshot();
    assert!(!default_snap.config.default_enterprise);
    assert!(!default_snap.config.long_contention_timeout);
    assert_eq!(default_snap.config.write_timeout_ms, 2_000);
    assert_eq!(default_snap.config.read_timeout_ms, 5_000);
    assert_eq!(default_snap.config.transaction_idle_timeout_ms, 60_000);
    assert_eq!(default_snap.config.transaction_max_lifetime_ms, 270_000);

    let custom_proj: &'static FirestoreProject = Box::leak(Box::new(FirestoreProject::new(
        FirestoreConfig {
            default_enterprise: true,
            long_contention_timeout: true,
            ..Default::default()
        }
        .with_transaction_timeouts(Duration::from_secs(12), Duration::from_secs(90)),
    )));
    let custom_snap = custom_proj.telemetry_snapshot();
    assert!(custom_snap.config.default_enterprise);
    assert!(custom_snap.config.long_contention_timeout);
    assert_eq!(custom_snap.config.write_timeout_ms, 15_000);
    assert_eq!(custom_snap.config.read_timeout_ms, 16_000);
    assert_eq!(custom_snap.config.transaction_idle_timeout_ms, 12_000);
    assert_eq!(custom_snap.config.transaction_max_lifetime_ms, 90_000);

    let clamped_proj: &'static FirestoreProject = Box::leak(Box::new(FirestoreProject::new(
        FirestoreConfig::default()
            .with_transaction_timeouts(Duration::from_secs(120), Duration::from_secs(30)),
    )));
    let clamped_snap = clamped_proj.telemetry_snapshot();
    assert_eq!(clamped_snap.config.transaction_idle_timeout_ms, 30_000);
    assert_eq!(clamped_snap.config.transaction_max_lifetime_ms, 30_000);

    let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
    let col: CollectionRef = format!("{root}/c").parse().unwrap();

    // Clearing an unknown database does not increment database_clears_total.
    default_proj.clear_database(&root).await;
    assert_eq!(default_proj.telemetry_snapshot().database_clears_total, 0);

    let db = default_proj.database(&root).await;
    db.create_doc(
        &col,
        "d1",
        FieldMap::from([("v".to_string(), Value::integer(1))]),
        None,
    )
    .await
    .unwrap();
    let non_empty_snap = collect_export_bytes(default_proj, None).await.unwrap();

    default_proj.clear_database(&root).await;
    assert_eq!(default_proj.telemetry_snapshot().database_clears_total, 1);

    // Empty (0-DB) snapshot import does not increment imports_total.
    let empty_proj: &'static FirestoreProject =
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let empty_snap = collect_export_bytes(empty_proj, None).await.unwrap();
    default_proj
        .import_snapshot(bytes_stream(vec![Ok(Bytes::from(empty_snap))]))
        .await
        .unwrap();
    assert_eq!(default_proj.telemetry_snapshot().imports_total, 0);

    // Stream failure does not increment imports_total.
    let split_at = non_empty_snap.len() / 2;
    assert!(
        default_proj
            .import_snapshot(bytes_stream(vec![
                Ok(Bytes::copy_from_slice(&non_empty_snap[..split_at])),
                Err(SnapshotError::Stream("boom".to_string())),
            ]))
            .await
            .is_err()
    );
    assert_eq!(default_proj.telemetry_snapshot().imports_total, 0);

    // Cancelled mid-stream import does not increment imports_total.
    let (tx, rx) = mpsc::channel::<std::result::Result<Bytes, SnapshotError>>(4);
    tx.send(Ok(Bytes::copy_from_slice(&non_empty_snap[..split_at])))
        .await
        .unwrap();
    let mut import_fut = Box::pin(default_proj.import_snapshot(ReceiverStream::new(rx)));
    assert!(futures_util::poll!(&mut import_fut).is_pending());
    drop(import_fut);
    drop(tx);
    assert_eq!(default_proj.telemetry_snapshot().imports_total, 0);

    // Non-empty imports increment imports_total without touching database_clears_total.
    default_proj
        .import_snapshot(bytes_stream(vec![Ok(Bytes::from(non_empty_snap.clone()))]))
        .await
        .unwrap();
    default_proj
        .import_snapshot(bytes_stream(vec![Ok(Bytes::from(non_empty_snap))]))
        .await
        .unwrap();
    let final_snap = default_proj.telemetry_snapshot();
    assert_eq!(final_snap.imports_total, 2);
    assert_eq!(final_snap.database_clears_total, 1);
}

#[tokio::test(start_paused = true)]
async fn telemetry_contention_write_skew_and_expiry_survive_clears_and_imports() {
    use std::time::Duration;

    use googleapis::google::firestore::v1::{
        TransactionOptions, structured_query::CollectionSelector,
    };
    use tokio::time::advance;

    use crate::{
        SessionKind,
        database::{lock::LockPriority, query::QueryBuilder},
        read_consistency::ReadConsistency,
    };

    let project: &'static FirestoreProject =
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let std_root: RootRef = "projects/p/databases/std".parse().unwrap();
    let ent_root: RootRef = "projects/p/databases/ent".parse().unwrap();
    let db_std = project.database(&std_root).await;
    let db_ent = project.database(&ent_root).await;
    db_ent.set_config(true, true);

    let d_other: DocumentRef = format!("{std_root}/c/other").parse().unwrap();
    let d_wound: DocumentRef = format!("{std_root}/c/wound").parse().unwrap();
    let d_up: DocumentRef = format!("{std_root}/c/upgrade").parse().unwrap();
    let d_wb1: DocumentRef = format!("{std_root}/c/wb1").parse().unwrap();
    let d_wb2: DocumentRef = format!("{std_root}/c/wb2").parse().unwrap();
    let d_to: DocumentRef = format!("{std_root}/c/timeout").parse().unwrap();

    let upsert = |doc_ref: &DocumentRef, v: i64| Write {
        operation: Some(write::Operation::Update(Document {
            name: doc_ref.to_string(),
            fields: FieldMap::from([("v".to_string(), Value::integer(v))]),
            ..Default::default()
        })),
        ..Default::default()
    };

    // 1. Wound: older (seq=1) wounds younger (seq=2) on d_wound.
    let older = db_std
        .new_txn(TransactionOptions::READ_WRITE)
        .await
        .unwrap();
    drop(
        db_std
            .get_doc(&d_other, ReadConsistency::Transaction(older))
            .await
            .unwrap(),
    );
    let younger = db_std
        .new_txn(TransactionOptions::READ_WRITE)
        .await
        .unwrap();
    drop(
        db_std
            .get_doc(&d_wound, ReadConsistency::Transaction(younger))
            .await
            .unwrap(),
    );
    db_std
        .commit(vec![upsert(&d_wound, 1)], Some(older))
        .await
        .unwrap();
    assert_eq!(project.telemetry_snapshot().contention.wounds_total, 1);

    // 2. Upgrade abort: older t1 & younger t2 read d_up; t2 parks to upgrade; t1 commits -> t2
    //    wakes and aborts with UpgradeContention.
    let up_t1 = db_std
        .new_txn(TransactionOptions::READ_WRITE)
        .await
        .unwrap();
    let up_t2 = db_std
        .new_txn(TransactionOptions::READ_WRITE)
        .await
        .unwrap();
    drop(
        db_std
            .get_doc(&d_up, ReadConsistency::Transaction(up_t1))
            .await
            .unwrap(),
    );
    drop(
        db_std
            .get_doc(&d_up, ReadConsistency::Transaction(up_t2))
            .await
            .unwrap(),
    );
    let mut up_t2_commit = Box::pin(db_std.commit(vec![upsert(&d_up, 3)], Some(up_t2)));
    assert!(futures_util::poll!(&mut up_t2_commit).is_pending());
    db_std
        .commit(vec![upsert(&d_up, 2)], Some(up_t1))
        .await
        .unwrap();
    let up_err = up_t2_commit.await.unwrap_err();
    assert!(matches!(up_err, GenericDatabaseError::Aborted(_)));
    assert_eq!(
        project.telemetry_snapshot().contention.upgrade_aborts_total,
        1
    );

    // 3. WriteBatch retry: older txn wounds parked WriteBatch -> wounds_total += 1, retry += 1.
    let wb_older = db_std
        .new_txn(TransactionOptions::READ_WRITE)
        .await
        .unwrap();
    drop(
        db_std
            .get_doc(&d_other, ReadConsistency::Transaction(wb_older))
            .await
            .unwrap(),
    );
    let blocker = db_std.locks.new_session(
        None,
        SessionKind::SingleWrite,
        LockPriority::NextSeq,
        false,
        false,
    );
    let held_wb1 = blocker.acquire_write(&d_wb1).await.unwrap();
    let w1 = upsert(&d_wb1, 10);
    let w2 = upsert(&d_wb2, 20);
    let mut batch_fut = Box::pin(db_std.commit(vec![w1, w2], None));
    assert!(futures_util::poll!(&mut batch_fut).is_pending());
    // Wounding the parked WriteBatch frees its held write on d_wb2 and commits wb_older cleanly.
    db_std
        .commit(vec![upsert(&d_wb2, 21)], Some(wb_older))
        .await
        .unwrap();
    assert!(futures_util::poll!(&mut batch_fut).is_pending());
    drop(held_wb1);
    drop(blocker);
    batch_fut.await.unwrap();
    assert_eq!(project.telemetry_snapshot().contention.wounds_total, 2);
    assert_eq!(
        project
            .telemetry_snapshot()
            .contention
            .write_batch_retries_total,
        1
    );

    // 4. Write & Read timeouts: SingleWrite blocked past 2s and pessimistic RW read blocked past 5s
    //    -> timeouts_total == 2.
    let to_holder = db_std.locks.new_session(
        None,
        SessionKind::SingleWrite,
        LockPriority::NextSeq,
        false,
        false,
    );
    let held_to = to_holder.acquire_write(&d_to).await.unwrap();
    let db_to = Arc::clone(&db_std);
    let w_to = upsert(&d_to, 99);
    let timeout_task = tokio::spawn(async move { db_to.write(w_to).await });
    tokio::task::yield_now().await;
    advance(Duration::from_millis(2_500)).await;
    tokio::task::yield_now().await;
    assert!(matches!(
        timeout_task.await.unwrap(),
        Err(GenericDatabaseError::Aborted(_))
    ));
    assert_eq!(project.telemetry_snapshot().contention.timeouts_total, 1);

    let rto_txn = db_std
        .new_txn(TransactionOptions::READ_WRITE)
        .await
        .unwrap();
    let db_rto = Arc::clone(&db_std);
    let d_rto = d_to.clone();
    let read_timeout_task = tokio::spawn(async move {
        db_rto
            .get_doc(&d_rto, ReadConsistency::Transaction(rto_txn))
            .await
    });
    tokio::task::yield_now().await;
    advance(Duration::from_millis(5_500)).await;
    tokio::task::yield_now().await;
    assert!(matches!(
        read_timeout_task.await.unwrap(),
        Err(GenericDatabaseError::Aborted(_))
    ));
    drop(held_to);
    drop(to_holder);
    assert_eq!(project.telemetry_snapshot().contention.timeouts_total, 2);

    // 5. Enterprise optimistic write-skew aborts (doc read + query validation).
    let d_opt1: DocumentRef = format!("{ent_root}/qcol/o1").parse().unwrap();
    let d_opt2: DocumentRef = format!("{ent_root}/qcol/o2").parse().unwrap();
    let d_opt3: DocumentRef = format!("{ent_root}/qcol/o3").parse().unwrap();

    let opt_doc_txn = db_ent
        .new_txn(TransactionOptions::READ_WRITE)
        .await
        .unwrap();
    drop(
        db_ent
            .get_doc(&d_opt1, ReadConsistency::Transaction(opt_doc_txn))
            .await
            .unwrap(),
    );
    db_ent.write(upsert(&d_opt1, 1)).await.unwrap();
    let skew_doc_err = db_ent
        .commit(vec![upsert(&d_opt2, 2)], Some(opt_doc_txn))
        .await
        .unwrap_err();
    assert!(matches!(skew_doc_err, GenericDatabaseError::Aborted(_)));

    let opt_q_txn = db_ent
        .new_txn(TransactionOptions::READ_WRITE)
        .await
        .unwrap();
    let mut q = QueryBuilder::from(
        ent_root.clone().into(),
        vec![CollectionSelector {
            collection_id:   "qcol".to_string(),
            all_descendants: false,
        }],
    )
    .enterprise_edition(true)
    .consistency(ReadConsistency::Transaction(opt_q_txn))
    .build()
    .unwrap();
    drop(db_ent.run_query(&mut q).await.unwrap());
    db_ent.write(upsert(&d_opt3, 3)).await.unwrap();
    let skew_q_err = db_ent
        .commit(vec![upsert(&d_opt2, 4)], Some(opt_q_txn))
        .await
        .unwrap_err();
    assert!(matches!(skew_q_err, GenericDatabaseError::Aborted(_)));
    assert_eq!(
        project
            .telemetry_snapshot()
            .contention
            .optimistic_write_skew_aborts_total,
        2
    );

    // 6. Active-slot expiration via `reap_transactions_if_due()` and `with_write_state` entry
    //    points (retry, get_active, take_for_commit, rollback, RO). Because `with_write_state`
    //    always calls `reap_due_locked` upfront, advance past TTL between calls so each entry point
    //    drives its own expiration step independently.
    let exp_reap = db_std
        .new_txn(TransactionOptions::READ_WRITE)
        .await
        .unwrap();
    let exp_ro = db_std
        .new_txn(TransactionOptions {
            mode: Some(
                googleapis::google::firestore::v1::transaction_options::Mode::ReadOnly(
                    Default::default(),
                ),
            ),
        })
        .await
        .unwrap();
    advance(Duration::from_secs(61)).await;
    db_std.reap_transactions_if_due();
    let _ = (exp_reap, exp_ro);
    assert_eq!(
        project
            .telemetry_snapshot()
            .contention
            .expired_transactions_total,
        2
    );

    let exp_retry = db_ent
        .new_txn(TransactionOptions::READ_WRITE)
        .await
        .unwrap();
    advance(Duration::from_secs(61)).await;
    let retried_after_exp = db_ent
        .new_txn(TransactionOptions {
            mode: Some(
                googleapis::google::firestore::v1::transaction_options::Mode::ReadWrite(
                    googleapis::google::firestore::v1::transaction_options::ReadWrite {
                        retry_transaction: exp_retry.into(),
                        ..Default::default()
                    },
                ),
            ),
        })
        .await
        .unwrap();
    assert_eq!(
        project
            .telemetry_snapshot()
            .contention
            .expired_transactions_total,
        3
    );
    db_ent.rollback(retried_after_exp).await.unwrap();

    let exp_get = db_std
        .new_txn(TransactionOptions::READ_WRITE)
        .await
        .unwrap();
    advance(Duration::from_secs(61)).await;
    assert!(matches!(
        db_std
            .get_doc(&d_other, ReadConsistency::Transaction(exp_get))
            .await,
        Err(GenericDatabaseError::Aborted(_))
    ));
    assert_eq!(
        project
            .telemetry_snapshot()
            .contention
            .expired_transactions_total,
        4
    );

    let exp_commit = db_std
        .new_txn(TransactionOptions::READ_WRITE)
        .await
        .unwrap();
    advance(Duration::from_secs(61)).await;
    assert!(matches!(
        db_std.commit(vec![], Some(exp_commit)).await,
        Err(GenericDatabaseError::Aborted(_))
    ));
    assert_eq!(
        project
            .telemetry_snapshot()
            .contention
            .expired_transactions_total,
        5
    );

    let exp_rb = db_std
        .new_txn(TransactionOptions::READ_WRITE)
        .await
        .unwrap();
    advance(Duration::from_secs(61)).await;
    assert!(db_std.rollback(exp_rb).await.is_ok());
    assert_eq!(
        project
            .telemetry_snapshot()
            .contention
            .expired_transactions_total,
        6
    );

    // 7. Survives clear_contention_history, clear_database, and import_snapshot; cleared DB drops
    //    subsequent increments.
    let before_clears = project.telemetry_snapshot().contention;
    let export_bytes = collect_export_bytes(project, None).await.unwrap();
    project.clear_contention_history(None).await;
    assert_eq!(project.telemetry_snapshot().contention, before_clears);

    let db_std_handle = Arc::clone(&db_std);
    project.clear_database(&std_root).await;
    project.clear_database(&ent_root).await;
    // Stale upgrade abort on already-cleared DB does not increment telemetry.
    db_std_handle
        .locks
        .record_upgrade_abort(1, None, SessionKind::PessimisticTxn, Some(1), &d_up);
    assert_eq!(project.telemetry_snapshot().contention, before_clears);

    project
        .import_snapshot(bytes_stream(vec![Ok(Bytes::from(export_bytes))]))
        .await
        .unwrap();
    assert_eq!(project.telemetry_snapshot().contention, before_clears);
}

#[tokio::test]
async fn resolve_databases_for_usage_summary_handles_dedup_missing_and_empty() {
    let project: &'static FirestoreProject =
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let root_a: RootRef = "projects/p/databases/a".parse().unwrap();
    let root_b: RootRef = "projects/p/databases/b".parse().unwrap();
    let missing: RootRef = "projects/p/databases/missing".parse().unwrap();

    let _db_b = project.database(&root_b).await;
    let _db_a = project.database(&root_a).await;

    // Missing target rejects with NotFound without lazy creation.
    let err = project
        .resolve_databases_for_usage_summary(Some(std::slice::from_ref(&missing)))
        .await
        .unwrap_err();
    assert!(matches!(err, GenericDatabaseError::NotFound(_)));
    assert_eq!(project.database_names().await.len(), 2);

    // Duplicate targets deduplicate and sort; all_dbs stays sorted by RootRef.
    let (targets, all_dbs) = project
        .resolve_databases_for_usage_summary(Some(&[
            root_b.clone(),
            root_a.clone(),
            root_b.clone(),
        ]))
        .await
        .unwrap();
    assert_eq!(
        targets.iter().map(|d| d.name.clone()).collect::<Vec<_>>(),
        vec![root_a.clone(), root_b.clone()]
    );
    assert_eq!(
        all_dbs.iter().map(|d| d.name.clone()).collect::<Vec<_>>(),
        vec![root_a.clone(), root_b.clone()]
    );

    // Empty slice resolves zero target DBs while still returning all live DBs for reaping.
    let (empty_targets, all_after_empty) = project
        .resolve_databases_for_usage_summary(Some(&[]))
        .await
        .unwrap();
    assert!(empty_targets.is_empty());
    assert_eq!(
        all_after_empty
            .iter()
            .map(|d| d.name.clone())
            .collect::<Vec<_>>(),
        vec![root_a, root_b]
    );
}
