use googleapis::{
    fields,
    google::{firestore::v1::Value, protobuf::Timestamp},
    val,
};
use googletest::prelude::*;
use rstest::rstest;
use tonic::Code;

use crate::harness::{
    builders::{
        WriteBatchSpec, doc_mask, pre_exists, pre_update_time, tf_append_missing, tf_increment,
        tf_maximum, tf_minimum, tf_remove_all, tf_server_timestamp,
    },
    env::TestEnv,
    matchers::{assert_doc_wire_eq, assert_status_code},
};

#[gtest]
#[tokio::test]
async fn preconditions_enforce_exists_and_update_time_guards() {
    let mut db = TestEnv::new().build_db();

    // Exists(false) creates missing document, then rejects duplicate with AlreadyExists
    // (verified in `test-suite/tests/1-get-set.test.ts`: `can only create once` -> `6
    // ALREADY_EXISTS`).
    let created = db
        .update(
            "guards/doc1",
            fields!({ "v": 1i64 }),
            None,
            Some(pre_exists(false)),
            None,
        )
        .await
        .expect("Exists(false) on missing doc succeeds");
    let t1 = created.update_time.expect("update_time set");

    assert_status_code(
        db.update(
            "guards/doc1",
            fields!({ "v": 2i64 }),
            None,
            Some(pre_exists(false)),
            None,
        )
        .await,
        Code::AlreadyExists,
    );

    // Exists(true) succeeds on existing document.
    let updated = db
        .update(
            "guards/doc1",
            fields!({ "v": 2i64 }),
            None,
            Some(pre_exists(true)),
            None,
        )
        .await
        .expect("Exists(true) on existing doc succeeds");
    let t2 = updated.update_time.expect("updated timestamp");

    // Exists(true) on missing document rejects with NotFound and leaves the document absent
    // (verified in `test-suite/tests/10-rust-oracle-edge-cases.test.ts`).
    assert_status_code(
        db.update(
            "guards/never_created",
            fields!({ "v": 1i64 }),
            None,
            Some(pre_exists(true)),
            None,
        )
        .await,
        Code::NotFound,
    );
    assert_status_code(db.get("guards/never_created").await, Code::NotFound);

    // UpdateTime mismatch -> FailedPrecondition; matching UpdateTime -> Ok.
    assert_status_code(
        db.update(
            "guards/doc1",
            fields!({ "v": 3i64 }),
            None,
            Some(pre_update_time(t1)),
            None,
        )
        .await,
        Code::FailedPrecondition,
    );
    assert_status_code(
        db.update(
            "guards/never_created",
            fields!({ "v": 3i64 }),
            None,
            Some(pre_update_time(Timestamp {
                seconds: 100,
                nanos:   0,
            })),
            None,
        )
        .await,
        Code::FailedPrecondition,
    );

    let updated_exact = db
        .update(
            "guards/doc1",
            fields!({ "v": 3i64 }),
            None,
            Some(pre_update_time(t2)),
            None,
        )
        .await
        .expect("matching UpdateTime precondition succeeds");
    assert_doc_wire_eq(&updated_exact, "guards/doc1", &fields!({ "v": 3i64 }));

    // Delete with stale UpdateTime fails with FailedPrecondition; matching UpdateTime deletes.
    assert_status_code(
        db.delete("guards/doc1", Some(pre_update_time(t2))).await,
        Code::FailedPrecondition,
    );
    db.delete(
        "guards/doc1",
        Some(pre_update_time(updated_exact.update_time.unwrap())),
    )
    .await
    .expect("DeleteDocument with matching UpdateTime succeeds");
    assert_status_code(db.get("guards/doc1").await, Code::NotFound);
}

#[gtest]
#[tokio::test]
async fn precondition_exists_true_on_missing_document_returns_not_found() {
    // Ground-truth Cloud Firestore behavior verified in
    // `test-suite/tests/10-rust-oracle-edge-cases.test.ts`:
    // `Exists(true)` on a missing document rejects with `5 NOT_FOUND` across UpdateDocument,
    // DeleteDocument, and Commit (both Update and Delete operations).
    let mut db = TestEnv::new().build_db();
    assert_status_code(
        db.update(
            "guards/missing",
            fields!({ "v": 1i64 }),
            None,
            Some(pre_exists(true)),
            None,
        )
        .await,
        Code::NotFound,
    );
    assert_status_code(
        db.delete("guards/missing", Some(pre_exists(true))).await,
        Code::NotFound,
    );
    assert_status_code(
        db.commit_writes(WriteBatchSpec::new().update_with(
            "guards/missing",
            fields!({ "v": 1i64 }),
            Some(vec!["v"]),
            vec![],
            Some(pre_exists(true)),
        ))
        .await,
        Code::NotFound,
    );
    assert_status_code(
        db.commit_writes(WriteBatchSpec::new().delete("guards/missing", Some(pre_exists(true))))
            .await,
        Code::NotFound,
    );
}

#[gtest]
#[tokio::test]
async fn server_timestamp_and_increment_transforms_follow_firestore_wire_rules() {
    // Verified in `test-suite/tests/1-get-set.test.ts` (`using serverTimestamp`, `increment`).
    let mut db = TestEnv::new().build_db();

    let (commit_time, results) = db
        .commit_writes(WriteBatchSpec::new().update_with(
            "stats/s1",
            fields!({ "label": "hits" }),
            Some(vec!["label"]),
            vec![
                tf_server_timestamp("touched_at"),
                tf_server_timestamp("nested.touched_at"),
                tf_increment("count", 5i64),
            ],
            None,
        ))
        .await
        .expect("Commit with ServerTimestamp + Increment");

    let commit_ts = commit_time.expect("commit_time returned");
    expect_eq!(results.len(), 1);
    expect_eq!(results[0].transform_results.len(), 3);
    expect_eq!(results[0].transform_results[0], Value::timestamp(commit_ts));
    expect_eq!(results[0].transform_results[1], Value::timestamp(commit_ts));
    expect_eq!(results[0].transform_results[2], val!(5i64));

    // Increment integer + integer, then integer + double -> promotes to double, plus i64::MAX
    // saturation
    db.commit_writes(WriteBatchSpec::new().update_with(
        "stats/s1",
        fields!({}),
        Some(vec![]),
        vec![
            tf_increment("count", 11i64),
            tf_increment("overflow_int", i64::MAX),
        ],
        None,
    ))
    .await
    .unwrap();

    db.commit_writes(WriteBatchSpec::new().update_with(
        "stats/s1",
        fields!({}),
        Some(vec![]),
        vec![
            tf_increment("count", -32.25f64),
            tf_increment("overflow_int", 100i64),
        ],
        None,
    ))
    .await
    .unwrap();

    let doc = db.get("stats/s1").await.unwrap();
    assert_doc_wire_eq(
        &doc,
        "stats/s1",
        &fields!({
            "label": "hits",
            "touched_at": commit_ts,
            "nested": { "touched_at": commit_ts },
            "count": -16.25f64,
            "overflow_int": i64::MAX,
        }),
    );
}

#[gtest]
#[tokio::test]
async fn array_union_and_remove_handle_signed_zero_nan_and_cross_type_numbers() {
    // Verified in `test-suite/tests/1-get-set.test.ts` lines 184-207 (`arrayUnion`, `arrayRemove`).
    let mut db = TestEnv::new().build_db();

    db.put(
        "arrays/a1",
        fields!({
            "items": [0.0f64, f64::NAN, { "nested": -0.0f64 }],
        }),
    )
    .await
    .unwrap();

    // AppendMissingElements treats -0.0 == 0.0, NaN == NaN, and 0i64 == 0.0 as already present,
    // preserving existing representations while appending genuinely new elements.
    db.commit_writes(WriteBatchSpec::new().update_with(
        "arrays/a1",
        fields!({}),
        Some(vec![]),
        vec![tf_append_missing(
            "items",
            vec![
                val!(-0.0f64),
                val!(0i64),
                val!(f64::NAN),
                val!({ "nested": 0.0f64 }),
                val!(42i64),
            ],
        )],
        None,
    ))
    .await
    .unwrap();

    let after_union = db.get("arrays/a1").await.unwrap();
    assert_doc_wire_eq(
        &after_union,
        "arrays/a1",
        &fields!({
            "items": [0.0f64, f64::NAN, { "nested": -0.0f64 }, 42i64],
        }),
    );

    // RemoveAllFromArray removes matching -0.0/0.0, NaN, and nested map equivalents, leaving [42].
    db.commit_writes(WriteBatchSpec::new().update_with(
        "arrays/a1",
        fields!({}),
        Some(vec![]),
        vec![tf_remove_all(
            "items",
            vec![val!(-0.0f64), val!(f64::NAN), val!({ "nested": 0i64 })],
        )],
        None,
    ))
    .await
    .unwrap();

    let after_remove = db.get("arrays/a1").await.unwrap();
    assert_doc_wire_eq(&after_remove, "arrays/a1", &fields!({ "items": [42i64] }));
}

#[rstest]
#[case::maximum(WriteBatchSpec::new().update_with("u/d1", fields!({}), Some(vec![]), vec![tf_maximum("x", 10i64)], None))]
#[case::minimum(WriteBatchSpec::new().update_with("u/d1", fields!({}), Some(vec![]), vec![tf_minimum("x", 10i64)], None))]
#[case::standalone_transform(WriteBatchSpec::new().standalone_transform("u/d1", vec![tf_increment("x", 1i64)]))]
#[tokio::test]
async fn unimplemented_transform_variants_return_unimplemented(#[case] spec: WriteBatchSpec) {
    let mut db = TestEnv::new().build_db();
    assert_status_code(db.commit_writes(spec).await, Code::Unimplemented);
    let _unused = doc_mask(["x"]);
}

#[gtest]
#[tokio::test]
async fn deleted_document_rejects_update_time_precondition_and_failed_commit_is_atomic() {
    let mut db = TestEnv::new().build_db();

    // 1. Create and delete `guards/repro`; passing the delete timestamp as `UpdateTime` must reject
    //    with FailedPrecondition because the document does not exist.
    db.put("guards/repro", fields!({ "v": 1i64 }))
        .await
        .unwrap();
    let (delete_commit_ts, _) = db
        .commit_writes(WriteBatchSpec::new().delete("guards/repro", None))
        .await
        .expect("delete commit succeeds");
    let t_del = delete_commit_ts.expect("delete commit_time set");

    assert_status_code(
        db.update(
            "guards/repro",
            fields!({ "v": 2i64 }),
            None,
            Some(pre_update_time(t_del)),
            None,
        )
        .await,
        Code::FailedPrecondition,
    );
    assert_status_code(
        db.delete("guards/repro", Some(pre_update_time(t_del)))
            .await,
        Code::FailedPrecondition,
    );
    assert_status_code(db.get("guards/repro").await, Code::NotFound);

    // 2. Atomic Commit rollback: if a later write in Commit fails precondition or transform
    //    evaluation, earlier writes in the same Commit must not persist.
    assert_status_code(
        db.commit_writes(
            WriteBatchSpec::new()
                .put("atomic/doc1", fields!({ "v": 1i64 }))
                .update_with(
                    "atomic/missing",
                    fields!({ "v": 2i64 }),
                    None,
                    vec![],
                    Some(pre_exists(true)),
                ),
        )
        .await,
        Code::NotFound,
    );
    assert_status_code(db.get("atomic/doc1").await, Code::NotFound);

    assert_status_code(
        db.commit_writes(
            WriteBatchSpec::new()
                .put("atomic/doc1", fields!({ "v": 1i64 }))
                .update_with(
                    "atomic/doc2",
                    fields!({}),
                    Some(vec![]),
                    vec![tf_maximum("m", 5i64)],
                    None,
                ),
        )
        .await,
        Code::Unimplemented,
    );
    assert_status_code(db.get("atomic/doc1").await, Code::NotFound);

    assert_status_code(
        db.commit_writes(
            WriteBatchSpec::new()
                .put("atomic/same", fields!({ "v": 1i64 }))
                .update_with(
                    "atomic/same",
                    fields!({ "v": 2i64 }),
                    None,
                    vec![],
                    Some(pre_exists(false)),
                ),
        )
        .await,
        Code::AlreadyExists,
    );
    assert_status_code(db.get("atomic/same").await, Code::NotFound);
}

#[gtest]
#[tokio::test]
async fn array_union_deduplicates_on_missing_or_non_array_and_increment_rejects_non_numeric() {
    let mut db = TestEnv::new().build_db();

    db.put("arrays/u1", fields!({ "scalar": "not-an-array" }))
        .await
        .unwrap();

    db.commit_writes(WriteBatchSpec::new().update_with(
        "arrays/u1",
        fields!({}),
        Some(vec![]),
        vec![
            tf_append_missing(
                "missing",
                vec![
                    val!(1i64),
                    val!(1i64),
                    val!(0i64),
                    val!(-0.0f64),
                    val!(f64::NAN),
                    val!(f64::NAN),
                ],
            ),
            tf_append_missing("scalar", vec![val!("x"), val!("x"), val!("y")]),
        ],
        None,
    ))
    .await
    .unwrap();

    let doc = db.get("arrays/u1").await.unwrap();
    assert_doc_wire_eq(
        &doc,
        "arrays/u1",
        &fields!({
            "missing": [1i64, 0i64, f64::NAN],
            "scalar": ["x", "y"],
        }),
    );

    // Non-numeric Increment operands must reject with InvalidArgument.
    for bad in [val!("bad"), val!(true), Value::null()] {
        assert_status_code(
            db.commit_writes(WriteBatchSpec::new().update_with(
                "arrays/u1",
                fields!({}),
                Some(vec![]),
                vec![tf_increment("cnt", bad)],
                None,
            ))
            .await,
            Code::InvalidArgument,
        );
    }
}

#[gtest]
#[tokio::test]
async fn batch_write_rejects_duplicate_documents_and_handles_empty_and_mixed_distinct_writes() {
    use googleapis::google::firestore::v1::Write;

    let mut db = TestEnv::new().build_db();

    // Seed an existing document to verify preconditions and non-mutation on rejected batches.
    db.put("bw/existing", fields!({ "v": 1i64 })).await.unwrap();

    // 1. Empty `writes` returns empty `status` and `write_results`.
    let empty_resp = db.batch_write(WriteBatchSpec::new()).await.unwrap();
    expect_eq!(empty_resp.status.len(), 0);
    expect_eq!(empty_resp.write_results.len(), 0);

    // 2. Duplicate document writes across all operation combinations reject the entire RPC with
    //    `InvalidArgument` without executing ANY write in the request (including distinct sibling
    //    `bw/sibling` or modifying `bw/existing`).
    let duplicate_specs = [
        // Update + Update (with valid sibling before duplicates)
        WriteBatchSpec::new()
            .put("bw/sibling", fields!({ "v": 99i64 }))
            .put("bw/existing", fields!({ "v": 2i64 }))
            .put("bw/existing", fields!({ "v": 3i64 })),
        // Update + Delete
        WriteBatchSpec::new()
            .put("bw/existing", fields!({ "v": 2i64 }))
            .delete("bw/existing", None)
            .put("bw/sibling", fields!({ "v": 99i64 })),
        // Delete + Update
        WriteBatchSpec::new()
            .delete("bw/existing", None)
            .put("bw/existing", fields!({ "v": 2i64 }))
            .put("bw/sibling", fields!({ "v": 99i64 })),
        // Delete + Delete
        WriteBatchSpec::new()
            .put("bw/sibling", fields!({ "v": 99i64 }))
            .delete("bw/existing", None)
            .delete("bw/existing", None),
        // Update + Transform
        WriteBatchSpec::new()
            .put("bw/sibling", fields!({ "v": 99i64 }))
            .put("bw/existing", fields!({ "v": 2i64 }))
            .standalone_transform("bw/existing", vec![tf_server_timestamp("ts")]),
        // Transform + Transform
        WriteBatchSpec::new()
            .put("bw/sibling", fields!({ "v": 99i64 }))
            .standalone_transform("bw/existing", vec![tf_server_timestamp("ts1")])
            .standalone_transform("bw/existing", vec![tf_server_timestamp("ts2")]),
        // Masked Update + Masked Update on disjoint fields still rejects same document
        WriteBatchSpec::new()
            .put("bw/sibling", fields!({ "v": 99i64 }))
            .update_with(
                "bw/existing",
                fields!({ "a": 1i64 }),
                Some(vec!["a"]),
                vec![],
                None,
            )
            .update_with(
                "bw/existing",
                fields!({ "b": 2i64 }),
                Some(vec!["b"]),
                vec![],
                None,
            ),
        // Missing operation + invalid path + duplicate document (malformed before & after)
        WriteBatchSpec::new()
            .raw(Write {
                update_mask: None,
                update_transforms: vec![],
                current_document: None,
                operation: None,
            })
            .put(
                "projects/test-project/databases/(default)/documents/bw/__bad__",
                fields!({ "v": 1i64 }),
            )
            .put("bw/sibling", fields!({ "v": 99i64 }))
            .put("bw/existing", fields!({ "v": 2i64 }))
            .delete("bw/existing", None),
        WriteBatchSpec::new()
            .put("bw/existing", fields!({ "v": 2i64 }))
            .delete("bw/existing", None)
            .put("bw/d1/sub", fields!({ "v": 1i64 }))
            .put("bw/sibling", fields!({ "v": 99i64 })),
        // Cross-database write before or after duplicate document still rejects duplicates
        WriteBatchSpec::new()
            .put(
                "projects/other-project/databases/(default)/documents/bw/foreign",
                fields!({ "v": 1i64 }),
            )
            .put("bw/existing", fields!({ "v": 2i64 }))
            .put("bw/existing", fields!({ "v": 3i64 }))
            .put("bw/sibling", fields!({ "v": 99i64 })),
        WriteBatchSpec::new()
            .put("bw/existing", fields!({ "v": 2i64 }))
            .put("bw/existing", fields!({ "v": 3i64 }))
            .put(
                "projects/other-project/databases/(default)/documents/bw/foreign",
                fields!({ "v": 1i64 }),
            ),
    ];

    for spec in duplicate_specs {
        assert_status_code(db.batch_write(spec).await, Code::InvalidArgument);
    }

    assert_status_code(db.get("bw/sibling").await, Code::NotFound);
    assert_doc_wire_eq(
        &db.get("bw/existing").await.unwrap(),
        "bw/existing",
        &fields!({ "v": 1i64 }),
    );

    // 3. Pass 2 pre-lock structural validation rejects cross-database, malformed/reserved paths,
    //    invalid precondition timestamps, missing ops, and standalone transforms at the request
    //    level before executing any write, without mutating sibling `bw/unwritten`.
    let invalid_structural_batches = [
        (
            WriteBatchSpec::new()
                .put("bw/unwritten", fields!({ "v": 1i64 }))
                .put(
                    "projects/other-project/databases/(default)/documents/bw/foreign",
                    fields!({ "v": 1i64 }),
                ),
            Code::InvalidArgument,
        ),
        (
            WriteBatchSpec::new()
                .put("bw/unwritten", fields!({ "v": 1i64 }))
                .put("bw/d1/sub", fields!({ "v": 1i64 })),
            Code::InvalidArgument,
        ),
        (
            WriteBatchSpec::new()
                .put("bw/unwritten", fields!({ "v": 1i64 }))
                .put(
                    "projects/test-project/databases/(default)/documents/bw/__bad__",
                    fields!({ "v": 1i64 }),
                ),
            Code::InvalidArgument,
        ),
        (
            WriteBatchSpec::new()
                .put("bw/unwritten", fields!({ "v": 1i64 }))
                .update_with(
                    "bw/bad_precond_ts",
                    fields!({ "v": 1i64 }),
                    None,
                    vec![],
                    Some(pre_update_time(Timestamp {
                        seconds: -62_135_596_801,
                        nanos:   0,
                    })),
                ),
            Code::InvalidArgument,
        ),
        (
            WriteBatchSpec::new()
                .put("bw/unwritten", fields!({ "v": 1i64 }))
                .put(
                    "bw/bad_field_ts",
                    fields!({
                        "ts": Timestamp {
                            seconds: -62_135_596_801,
                            nanos:   0,
                        }
                    }),
                ),
            Code::InvalidArgument,
        ),
        (
            WriteBatchSpec::new()
                .put("bw/unwritten", fields!({ "v": 1i64 }))
                .put("bw/bad_reserved_field", fields!({ "__reserved__": 1i64 })),
            Code::InvalidArgument,
        ),
        (
            WriteBatchSpec::new()
                .put("bw/unwritten", fields!({ "v": 1i64 }))
                .update_with(
                    "bw/bad_mask",
                    fields!({ "x": 1i64 }),
                    Some(vec!["emb.__type__"]),
                    vec![],
                    None,
                ),
            Code::InvalidArgument,
        ),
        (
            WriteBatchSpec::new()
                .put("bw/unwritten", fields!({ "v": 1i64 }))
                .raw(Write {
                    update_mask: None,
                    update_transforms: vec![],
                    current_document: None,
                    operation: None,
                }),
            Code::Unimplemented,
        ),
        (
            WriteBatchSpec::new()
                .put("bw/unwritten", fields!({ "v": 1i64 }))
                .standalone_transform("bw/standalone", vec![tf_server_timestamp("ts")]),
            Code::Unimplemented,
        ),
    ];
    for (spec, expected_code) in invalid_structural_batches {
        assert_status_code(db.batch_write(spec).await, expected_code);
    }
    assert_status_code(db.get("bw/unwritten").await, Code::NotFound);

    // 4. Valid distinct mixed writes succeed or fail independently on runtime preconditions without
    //    aborting siblings.
    db.put("bw/to_delete", fields!({ "v": 7i64 }))
        .await
        .unwrap();
    db.put("bw/stale", fields!({ "v": 2i64 })).await.unwrap();
    let mixed_resp = db
        .batch_write(
            WriteBatchSpec::new()
                .update_with(
                    "bw/created",
                    fields!({ "v": 10i64 }),
                    None,
                    vec![tf_increment("cnt", 1i64)],
                    Some(pre_exists(false)),
                )
                .update_with(
                    "bw/existing",
                    fields!({ "v": 20i64 }),
                    None,
                    vec![],
                    Some(pre_exists(false)),
                )
                .delete("bw/to_delete", Some(pre_exists(true)))
                .update_with(
                    "bw/missing",
                    fields!({ "v": 30i64 }),
                    None,
                    vec![],
                    Some(pre_exists(true)),
                )
                .delete(
                    "bw/stale",
                    Some(pre_update_time(Timestamp {
                        seconds: 100,
                        nanos:   0,
                    })),
                ),
        )
        .await
        .unwrap();

    expect_eq!(mixed_resp.status.len(), 5);
    expect_eq!(mixed_resp.write_results.len(), 5);
    expect_eq!(mixed_resp.status[0].code, Code::Ok as i32);
    expect_that!(mixed_resp.write_results[0].update_time, some(anything()));
    expect_eq!(mixed_resp.write_results[0].transform_results.len(), 1);
    expect_eq!(mixed_resp.status[1].code, Code::AlreadyExists as i32);
    expect_that!(mixed_resp.write_results[1].update_time, none());
    expect_eq!(mixed_resp.status[2].code, Code::Ok as i32);
    expect_that!(mixed_resp.write_results[2].update_time, none());
    expect_eq!(mixed_resp.status[3].code, Code::NotFound as i32);
    expect_that!(mixed_resp.write_results[3].update_time, none());
    expect_eq!(mixed_resp.status[4].code, Code::FailedPrecondition as i32);
    expect_that!(mixed_resp.write_results[4].update_time, none());

    assert_doc_wire_eq(
        &db.get("bw/created").await.unwrap(),
        "bw/created",
        &fields!({ "v": 10i64, "cnt": 1i64 }),
    );
    assert_doc_wire_eq(
        &db.get("bw/existing").await.unwrap(),
        "bw/existing",
        &fields!({ "v": 1i64 }),
    );
    assert_status_code(db.get("bw/to_delete").await, Code::NotFound);
    assert_status_code(db.get("bw/missing").await, Code::NotFound);
    assert_doc_wire_eq(
        &db.get("bw/stale").await.unwrap(),
        "bw/stale",
        &fields!({ "v": 2i64 }),
    );
}

/// The client SDKs send a `verify` for every document a transaction read but did not write.
#[gtest]
#[tokio::test]
async fn verify_checks_the_precondition_without_writing() {
    let mut db = TestEnv::new().build_db();
    let doc = db.put("c/a", fields!({ "v": 1i64 })).await.unwrap();
    let read_at = doc.update_time.unwrap();

    db.commit_writes(
        WriteBatchSpec::new()
            .verify("c/a", Some(pre_update_time(read_at)))
            .verify("c/missing", Some(pre_exists(false)))
            .put("c/b", fields!({ "v": 1i64 })),
    )
    .await
    .expect("both preconditions hold");
    expect_eq!(db.get("c/a").await.unwrap(), doc);
    assert_status_code(db.get("c/missing").await, Code::NotFound);

    // A document created earlier in the same commit is still stored.
    db.commit_writes(
        WriteBatchSpec::new()
            .put("c/new", fields!({ "v": 1i64 }))
            .verify("c/new", Some(pre_exists(true))),
    )
    .await
    .unwrap();
    db.get("c/new").await.expect("stored");

    db.put("c/a", fields!({ "v": 2i64 })).await.unwrap();
    assert_status_code(
        db.commit_writes(
            WriteBatchSpec::new()
                .put("c/skipped", fields!({ "v": 1i64 }))
                .verify("c/a", Some(pre_update_time(read_at))),
        )
        .await,
        Code::FailedPrecondition,
    );
    assert_status_code(db.get("c/skipped").await, Code::NotFound);
}
