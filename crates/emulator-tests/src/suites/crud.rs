use googleapis::{
    doc, fields,
    google::firestore::v1::{
        BatchGetDocumentsRequest, CreateDocumentRequest, Document, GetDocumentRequest,
        UpdateDocumentRequest, Value, Write, write,
    },
    val,
};
use googletest::prelude::*;
use http::{Method, StatusCode};
use serde_json::json;
use tonic::Code;

use crate::harness::{
    builders::{WriteBatchSpec, doc_mask, doc_path, pre_exists},
    env::{DATABASE_ROOT, DOCUMENTS_ROOT, TestEnv},
    matchers::{assert_doc_wire_eq, assert_monotonic_timestamps, assert_status_code},
};

#[gtest]
#[tokio::test]
async fn create_get_update_delete_and_wire_types_roundtrip() {
    let mut db = TestEnv::new().build_db();

    // 1. CreateDocument on top-level and nested subcollection, preserving wire-exact 1 vs 1.0 &
    //    -0.0
    let initial = fields!({
        "int_one": 1i64,
        "float_one": 1.0f64,
        "neg_zero": -0.0f64,
        "nan_val": f64::NAN,
        "raw": b"wire-bytes",
        "nested": {
            "keep": "yes",
            "drop_me": 99i64,
        },
        "tags": [1i64, 1.0f64],
    });
    let created = db
        .create("users/alice", initial.clone())
        .await
        .expect("CreateDocument should succeed");
    assert_doc_wire_eq(&created, "users/alice", &initial);

    // Duplicate CreateDocument -> AlreadyExists
    assert_status_code(
        db.create("users/alice", fields!({ "int_one": 2i64 })).await,
        Code::AlreadyExists,
    );

    // GetDocument full and projected via DocumentMask
    let fetched = db.get("users/alice").await.expect("GetDocument");
    assert_doc_wire_eq(&fetched, "users/alice", &initial);

    let projected = db
        .get_masked("users/alice", ["int_one", "nested.keep", "nonexistent"])
        .await
        .expect("masked GetDocument");
    assert_doc_wire_eq(
        &projected,
        "users/alice",
        &fields!({
            "int_one": 1i64,
            "nested": { "keep": "yes" },
        }),
    );

    // UpdateDocument with nested update_mask (modifies nested.keep, deletes nested.drop_me, adds
    // new leaf)
    let updated = db
        .update(
            "users/alice",
            fields!({
                "nested": {
                    "keep": "updated",
                    "added": true,
                }
            }),
            Some(doc_mask(["nested.keep", "nested.drop_me", "nested.added"])),
            None,
            Some(doc_mask(["int_one", "nested"])),
        )
        .await
        .expect("masked UpdateDocument");
    assert_doc_wire_eq(
        &updated,
        "users/alice",
        &fields!({
            "int_one": 1i64,
            "nested": {
                "keep": "updated",
                "added": true,
            }
        }),
    );
    assert_monotonic_timestamps(
        &[created.update_time.unwrap(), updated.update_time.unwrap()],
        true,
    );

    // Subcollection child under a phantom parent (users/ghost never written)
    let sub_doc = db
        .create("users/ghost/posts/post_1", fields!({ "title": "hello" }))
        .await
        .expect("subcollection CreateDocument under phantom parent");
    assert_doc_wire_eq(
        &sub_doc,
        "users/ghost/posts/post_1",
        &fields!({ "title": "hello" }),
    );
    // Phantom parent itself is NotFound on GetDocument
    assert_status_code(db.get("users/ghost").await, Code::NotFound);

    // DeleteDocument on existing document + idempotent delete on missing document
    db.delete("users/alice", None)
        .await
        .expect("DeleteDocument existing");
    assert_status_code(db.get("users/alice").await, Code::NotFound);
    db.delete("users/alice", None)
        .await
        .expect("DeleteDocument missing is idempotent when no precondition is set");
}

#[gtest]
#[tokio::test]
async fn crud_rejects_malformed_paths_and_non_storable_values() {
    let mut db = TestEnv::new().build_db();

    // CreateDocument: non-empty document.name -> InvalidArgument
    let res = db
        .raw_grpc()
        .create_document(CreateDocumentRequest {
            parent: DOCUMENTS_ROOT.to_string(),
            collection_id: "users".to_string(),
            document_id: "bob".to_string(),
            document: Some(doc!("must-be-empty", { "a": 1i64 })),
            mask: None,
            request_options: None,
        })
        .await;
    assert_status_code(res, Code::InvalidArgument);

    // CreateDocument: collection path passed as `parent` -> InvalidArgument
    let res = db
        .raw_grpc()
        .create_document(CreateDocumentRequest {
            parent: format!("{DOCUMENTS_ROOT}/users"),
            collection_id: "posts".to_string(),
            document_id: "p1".to_string(),
            document: Some(doc! { "a": 1i64 }),
            mask: None,
            request_options: None,
        })
        .await;
    assert_status_code(res, Code::InvalidArgument);

    // CreateDocument: empty or slash-containing collection_id -> InvalidArgument
    let res = db
        .raw_grpc()
        .create_document(CreateDocumentRequest {
            parent: DOCUMENTS_ROOT.to_string(),
            collection_id: "users/nested".to_string(),
            document_id: "p1".to_string(),
            document: Some(doc! { "a": 1i64 }),
            mask: None,
            request_options: None,
        })
        .await;
    assert_status_code(res, Code::InvalidArgument);

    // GetDocument: collection path instead of document path -> InvalidArgument
    let res = db
        .raw_grpc()
        .get_document(GetDocumentRequest {
            name: format!("{DOCUMENTS_ROOT}/users"),
            mask: None,
            consistency_selector: None,
            request_options: None,
        })
        .await;
    assert_status_code(res, Code::InvalidArgument);

    // UpdateDocument: reserved `__id__` document ID and nested array value -> InvalidArgument
    assert_status_code(
        db.put("users/__reserved__", fields!({ "a": 1i64 })).await,
        Code::InvalidArgument,
    );
    let nested_arr = fields!({
        "matrix": [val!([1i64, 2i64])],
    });
    assert_status_code(
        db.put("users/matrix_doc", nested_arr).await,
        Code::InvalidArgument,
    );

    // UpdateDocument: missing `document` field -> InvalidArgument
    let res = db
        .raw_grpc()
        .update_document(UpdateDocumentRequest {
            document: None,
            update_mask: None,
            mask: None,
            current_document: None,
            request_options: None,
        })
        .await;
    assert_status_code(res, Code::InvalidArgument);
}

#[gtest]
#[tokio::test]
async fn batch_get_and_batch_write_handle_missing_stream_errors_and_partial_failures() {
    let mut db = TestEnv::new().build_db();

    db.put("items/a", fields!({ "n": 10i64 })).await.unwrap();
    db.put("items/c", fields!({ "n": 30i64 })).await.unwrap();

    // BatchGetDocuments preserves Found and Missing entries
    let batch = db
        .batch_get(["items/a", "items/b", "items/c"])
        .await
        .expect("BatchGetDocuments");
    expect_eq!(batch.items.len(), 3);
    expect_eq!(batch.found_docs().len(), 2);
    expect_eq!(batch.missing_names(), vec![doc_path("items/b").as_str()]);
    expect_that!(batch.read_time, some(anything()));

    // BatchGetDocuments with invalid document reference surfaces `error_in_stream` InvalidArgument
    let bad_stream = db
        .raw_grpc()
        .batch_get_documents(BatchGetDocumentsRequest {
            database: DATABASE_ROOT.to_string(),
            documents: vec![format!("{DOCUMENTS_ROOT}/items")], // odd segments (collection)
            mask: None,
            consistency_selector: None,
            request_options: None,
        })
        .await
        .expect("RPC envelope succeeds, error is delivered on first stream frame");
    let err = crate::harness::stream::collect_batch_get(bad_stream.into_inner()).await;
    assert_status_code(err, Code::InvalidArgument);

    // BatchWrite reports per-write google::rpc::Status for runtime failures without aborting
    // sibling writes.
    let bw = db
        .batch_write(
            WriteBatchSpec::new()
                // 0: valid create via Exists(false)
                .update_with(
                    "items/d",
                    fields!({ "n": 40i64 }),
                    None,
                    vec![],
                    Some(pre_exists(false)),
                )
                // 1: duplicate Exists(false) on existing `items/a` -> AlreadyExists
                .update_with(
                    "items/a",
                    fields!({ "n": 99i64 }),
                    None,
                    vec![],
                    Some(pre_exists(false)),
                )
                // 2: valid delete of `items/c`
                .delete("items/c", Some(pre_exists(true)))
                // 3: runtime precondition failure on missing doc -> NotFound
                .delete("items/missing", Some(pre_exists(true))),
        )
        .await
        .expect("BatchWrite returns per-entry statuses");

    expect_eq!(bw.status.len(), 4);
    expect_eq!(bw.write_results.len(), 4);
    expect_eq!(bw.status[0].code, Code::Ok as i32);
    expect_eq!(bw.status[1].code, Code::AlreadyExists as i32);
    expect_eq!(bw.status[2].code, Code::Ok as i32);
    expect_eq!(bw.status[3].code, Code::NotFound as i32);

    // Sibling writes 0 and 2 took effect while failed write 1 left `items/a` untouched
    assert_doc_wire_eq(
        &db.get("items/a").await.unwrap(),
        "items/a",
        &fields!({ "n": 10i64 }),
    );
    assert_doc_wire_eq(
        &db.get("items/d").await.unwrap(),
        "items/d",
        &fields!({ "n": 40i64 }),
    );
    assert_status_code(db.get("items/c").await, Code::NotFound);

    // Structural validation errors (reserved document segment `__bad__`) fail the entire
    // BatchWrite RPC with InvalidArgument without writing valid siblings.
    assert_status_code(
        db.batch_write(
            WriteBatchSpec::new()
                .put("items/unwritten", fields!({ "n": 1i64 }))
                .raw(Write {
                    update_mask: None,
                    update_transforms: vec![],
                    current_document: None,
                    operation: Some(write::Operation::Update(doc!(
                        "projects/test-project/databases/(default)/documents/items/__bad__",
                        { "n": 1i64 }
                    ))),
                }),
        )
        .await,
        Code::InvalidArgument,
    );
    assert_status_code(db.get("items/unwritten").await, Code::NotFound);
    let _unused = Value::null();
}

#[gtest]
#[tokio::test]
async fn create_document_rejects_slashes_in_document_id_and_foreign_database_roots() {
    let mut db = TestEnv::new().build_db();

    // CreateDocument: slash-containing `document_id` (even when total segment count is even) ->
    // InvalidArgument
    for bad_doc_id in ["alice/posts", "alice/posts/p1"] {
        let res = db
            .raw_grpc()
            .create_document(CreateDocumentRequest {
                parent: DOCUMENTS_ROOT.to_string(),
                collection_id: "users".to_string(),
                document_id: bad_doc_id.to_string(),
                document: Some(doc! { "a": 1i64 }),
                mask: None,
                request_options: None,
            })
            .await;
        assert_status_code(res, Code::InvalidArgument);
    }
    assert_status_code(db.get("users/alice/posts/p1").await, Code::NotFound);

    // Mismatched `database` vs document root in Commit, BatchWrite, and BatchGetDocuments ->
    // InvalidArgument (no panic / no cross-database leakage)
    let foreign_doc = "projects/other-project/databases/(default)/documents/c/d";
    assert_status_code(
        db.commit_writes(WriteBatchSpec::new().put(foreign_doc, fields!({ "x": 1i64 })))
            .await,
        Code::InvalidArgument,
    );

    assert_status_code(
        db.batch_write(
            WriteBatchSpec::new()
                .put("c/unwritten", fields!({ "x": 1i64 }))
                .put(foreign_doc, fields!({ "x": 1i64 })),
        )
        .await,
        Code::InvalidArgument,
    );
    assert_status_code(db.get("c/unwritten").await, Code::NotFound);

    let bg_stream = db
        .raw_grpc()
        .batch_get_documents(BatchGetDocumentsRequest {
            database: DATABASE_ROOT.to_string(),
            documents: vec![foreign_doc.to_string()],
            mask: None,
            consistency_selector: None,
            request_options: None,
        })
        .await
        .expect("RPC envelope succeeds, error delivered in stream");
    let bg_err = crate::harness::stream::collect_batch_get(bg_stream.into_inner()).await;
    assert_status_code(bg_err, Code::InvalidArgument);
}

#[gtest]
#[tokio::test]
async fn create_document_assigns_unique_auto_ids_over_grpc_and_http_rest() {
    let mut db = TestEnv::new().build_db();

    let assert_auto_id = |name: &str, expected_collection: &str| -> String {
        let prefix = format!("{DOCUMENTS_ROOT}/{expected_collection}/");
        let id = name
            .strip_prefix(&prefix)
            .unwrap_or_else(|| panic!("expected document under {prefix}, got {name}"));
        assert_eq!(id.len(), 20, "unexpected auto-ID length for {id:?}");
        assert!(
            id.bytes().all(|b| b.is_ascii_alphanumeric()),
            "expected [A-Za-z0-9] auto-ID, got {id:?}"
        );
        id.to_string()
    };

    // 1. gRPC CreateDocument with empty document_id: top-level (populated + empty + masked) and
    //    nested subcollection under a phantom parent.
    let grpc_top_1 = db
        .raw_grpc()
        .create_document(CreateDocumentRequest {
            parent: DOCUMENTS_ROOT.to_string(),
            collection_id: "items".to_string(),
            document_id: String::new(),
            document: Some(doc! { "title": "first", "secret": 42i64 }),
            mask: Some(doc_mask(["title"])),
            request_options: None,
        })
        .await
        .expect("gRPC auto-ID CreateDocument top-level")
        .into_inner();
    let id_1 = assert_auto_id(&grpc_top_1.name, "items");
    assert_doc_wire_eq(
        &grpc_top_1,
        &format!("items/{id_1}"),
        &fields!({ "title": "first" }),
    );
    expect_that!(grpc_top_1.create_time, some(anything()));
    expect_that!(grpc_top_1.update_time, some(anything()));

    let fetched_1 = db.get(&format!("items/{id_1}")).await.unwrap();
    assert_doc_wire_eq(
        &fetched_1,
        &format!("items/{id_1}"),
        &fields!({ "title": "first", "secret": 42i64 }),
    );

    let grpc_top_2 = db
        .raw_grpc()
        .create_document(CreateDocumentRequest {
            parent: DOCUMENTS_ROOT.to_string(),
            collection_id: "items".to_string(),
            document_id: String::new(),
            document: Some(Document::default()),
            mask: None,
            request_options: None,
        })
        .await
        .expect("gRPC auto-ID CreateDocument empty fields")
        .into_inner();
    let id_2 = assert_auto_id(&grpc_top_2.name, "items");
    expect_ne!(id_2, id_1);
    assert!(grpc_top_2.fields.is_empty());

    let grpc_omitted_doc = db
        .raw_grpc()
        .create_document(CreateDocumentRequest {
            parent: DOCUMENTS_ROOT.to_string(),
            collection_id: "items".to_string(),
            document_id: String::new(),
            document: None,
            mask: None,
            request_options: None,
        })
        .await
        .expect("gRPC auto-ID CreateDocument omitted document")
        .into_inner();
    let id_3 = assert_auto_id(&grpc_omitted_doc.name, "items");
    expect_ne!(id_3, id_1);
    expect_ne!(id_3, id_2);
    assert!(grpc_omitted_doc.fields.is_empty());
    expect_that!(grpc_omitted_doc.create_time, some(anything()));

    let grpc_sub = db
        .raw_grpc()
        .create_document(CreateDocumentRequest {
            parent: format!("{DOCUMENTS_ROOT}/items/phantom"),
            collection_id: "notes".to_string(),
            document_id: String::new(),
            document: Some(doc! { "body": "nested" }),
            mask: None,
            request_options: None,
        })
        .await
        .expect("gRPC auto-ID CreateDocument subcollection")
        .into_inner();
    let sub_id = assert_auto_id(&grpc_sub.name, "items/phantom/notes");
    assert_doc_wire_eq(
        &grpc_sub,
        &format!("items/phantom/notes/{sub_id}"),
        &fields!({ "body": "nested" }),
    );
    assert_doc_wire_eq(
        &db.get(&format!("items/phantom/notes/{sub_id}"))
            .await
            .unwrap(),
        &format!("items/phantom/notes/{sub_id}"),
        &fields!({ "body": "nested" }),
    );

    // 2. HTTP REST CreateDocument with omitted `?documentId` and empty `?documentId=` across
    //    top-level and subcollections, with/without mask and with empty `{}` vs populated fields.
    let (status, rest_omitted_bytes) = db
        .http_oneshot(
            Method::POST,
            &format!("/v1/{DOCUMENTS_ROOT}/items?mask.fieldPaths=title"),
            Some(&json!({
                "fields": {
                    "title": { "stringValue": "rest-omitted" },
                    "hidden": { "integerValue": "99" }
                }
            })),
        )
        .await;
    expect_eq!(status, StatusCode::OK);
    let rest_omitted: Document = serde_json::from_slice(&rest_omitted_bytes).unwrap();
    let rest_id_1 = assert_auto_id(&rest_omitted.name, "items");
    expect_ne!(rest_id_1, id_1);
    expect_ne!(rest_id_1, id_2);
    assert_doc_wire_eq(
        &rest_omitted,
        &format!("items/{rest_id_1}"),
        &fields!({ "title": "rest-omitted" }),
    );
    let fetched_rest_1 = db.get(&format!("items/{rest_id_1}")).await.unwrap();
    assert_doc_wire_eq(
        &fetched_rest_1,
        &format!("items/{rest_id_1}"),
        &fields!({ "title": "rest-omitted", "hidden": 99i64 }),
    );

    let (status, rest_empty_param_bytes) = db
        .http_oneshot(
            Method::POST,
            &format!("/v1/{DOCUMENTS_ROOT}/items/phantom/notes?documentId="),
            Some(&json!({})),
        )
        .await;
    expect_eq!(status, StatusCode::OK);
    let rest_empty_param: Document = serde_json::from_slice(&rest_empty_param_bytes).unwrap();
    let rest_sub_id = assert_auto_id(&rest_empty_param.name, "items/phantom/notes");
    expect_ne!(rest_sub_id, sub_id);
    assert!(rest_empty_param.fields.is_empty());
    let (get_status, get_bytes) = db
        .http_oneshot(
            Method::GET,
            &format!("/v1/{DOCUMENTS_ROOT}/items/phantom/notes/{rest_sub_id}"),
            None,
        )
        .await;
    expect_eq!(get_status, StatusCode::OK);
    let fetched_rest_sub: Document = serde_json::from_slice(&get_bytes).unwrap();
    expect_eq!(fetched_rest_sub.name, rest_empty_param.name);

    // 3. Explicit invalid IDs and non-empty document.name remain rejected.
    let over_1500 = "x".repeat(1501);
    for bad_id in [".", "..", "__reserved__", "a/b", over_1500.as_str()] {
        let grpc_err = db
            .raw_grpc()
            .create_document(CreateDocumentRequest {
                parent: DOCUMENTS_ROOT.to_string(),
                collection_id: "items".to_string(),
                document_id: bad_id.to_string(),
                document: Some(doc! { "a": 1i64 }),
                mask: None,
                request_options: None,
            })
            .await;
        assert_status_code(grpc_err, Code::InvalidArgument);

        let (rest_status, _) = db
            .http_oneshot(
                Method::POST,
                &format!("/v1/{DOCUMENTS_ROOT}/items?documentId={bad_id}"),
                Some(&json!({ "fields": {} })),
            )
            .await;
        expect_eq!(rest_status, StatusCode::BAD_REQUEST, "bad_id={bad_id:?}");
    }

    let (rest_name_status, _) = db
        .http_oneshot(
            Method::POST,
            &format!("/v1/{DOCUMENTS_ROOT}/items"),
            Some(&json!({ "name": format!("{DOCUMENTS_ROOT}/items/explicit"), "fields": {} })),
        )
        .await;
    expect_eq!(rest_name_status, StatusCode::BAD_REQUEST);
}
