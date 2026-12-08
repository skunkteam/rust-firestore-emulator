// Note: `tokio_test` is needed because the emulator spawns tasks (e.g. for timeouts), but the tests
// should still be synchronous.

use std::{fmt::Display, sync::Arc};

use googleapis::google::firestore::v1::{
    Cursor, Document, Precondition, TransactionOptions, Value, Write, precondition,
    structured_query::CollectionSelector, transaction_options, write,
};
use googletest::prelude::*;
use itertools::Itertools;
use tokio_test::{assert_ready, assert_ready_ok, task::spawn};

use crate::{
    FirestoreConfig, FirestoreDatabase, FirestoreProject, GenericDatabaseError,
    database::{
        lock::{LockPriority, SessionKind},
        transaction::TransactionId,
    },
    document::DocumentMeta,
    query::{
        Direction, DistanceMeasure, FindNearest, Query, QueryBuilder,
        filter::{FieldFilter, FieldOperator, Filter},
    },
    read_consistency::ReadConsistency,
    reference::{CollectionRef, RootRef},
};

fn fresh_database() -> Result<Arc<FirestoreDatabase>> {
    let database_ref: RootRef = "projects/my-project/databases/my-database".parse()?;
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    Ok(assert_ready!(
        spawn(project.database(&database_ref)).poll_until_idle()
    ))
}

fn start_rw_txn(database: &Arc<FirestoreDatabase>) -> TransactionId {
    assert_ready_ok!(
        spawn(database.new_txn(TransactionOptions {
            mode: Some(transaction_options::Mode::ReadWrite(
                transaction_options::ReadWrite::default(),
            )),
        }))
        .poll_until_idle()
    )
}

fn insert_docs<Id: Display, Fields: IntoIterator<Item = (&'static str, Value)>>(
    database: &Arc<FirestoreDatabase>,
    collection_id: &str,
    ids: impl IntoIterator<Item = Id>,
    contents: impl Fn(Id) -> Fields,
) -> Result<()> {
    for i in ids {
        let name = format!("{}/{collection_id}/document-{i}", database.name);
        let fields = contents(i)
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect();
        let write = Write {
            operation: Some(write::Operation::Update(Document {
                name,
                fields,
                ..Default::default()
            })),
            current_document: Some(Precondition {
                condition_type: Some(precondition::ConditionType::Exists(false)),
            }),
            ..Default::default()
        };
        assert_ready_ok!(spawn(database.write(write)).poll_until_idle());
    }
    Ok(())
}

fn check_matching_docs<'a, Id: Display>(
    database: &Arc<FirestoreDatabase>,
    collection_id: &str,
    docs: impl IntoIterator<Item = &'a Arc<DocumentMeta>> + 'a,
    expected_ids: impl IntoIterator<Item = Id>,
) {
    assert_that!(
        docs.into_iter()
            .map(|d| d.name.to_string())
            .sorted()
            .collect_vec(),
        container_eq(
            expected_ids
                .into_iter()
                .map(|i| format!("{}/{collection_id}/document-{i}", database.name))
                .collect_vec()
        )
    );
}

fn is_locked(db: &FirestoreDatabase) -> impl Fn(&Arc<DocumentMeta>) -> bool + '_ {
    move |meta| {
        let session = db.locks.new_session(
            None,
            SessionKind::SingleWrite,
            LockPriority::NextSeq,
            false,
            false,
        );
        spawn(session.acquire_write(&meta.name))
            .poll_until_idle()
            .is_pending()
    }
}

type Docs = Vec<Arc<DocumentMeta>>;

fn eval_query(
    database: &Arc<FirestoreDatabase>,
    collection_id: &str,
    query: &mut Query,
) -> Result<(Docs, Docs)> {
    let (_, result) = assert_ready_ok!(spawn(query.once(database)).poll_until_idle());
    let matched_docnames = result.iter().map(|m| m.version.name.clone()).collect_vec();

    let collection_ref = CollectionRef::new(database.name.clone(), collection_id);
    let collection =
        assert_ready!(spawn(database.get_collection(&collection_ref)).poll_until_idle());
    let docs = assert_ready!(spawn(collection.docs()).poll_until_idle());

    Ok(docs
        .into_iter()
        .partition(|d| matched_docnames.contains(&d.name)))
}

#[gtest]
#[tokio::test]
async fn correct_locking_in_txn_with_cursors() -> Result<()> {
    let database = fresh_database()?;
    let collection_id = "my-collection";
    insert_docs(&database, collection_id, 0..10, |i| {
        [
            ("value", Value::integer(i)),
            ("even", Value::boolean(i % 2 == 0)),
        ]
    })?;

    let txn_id = start_rw_txn(&database);

    let mut query = QueryBuilder::from(
        database.name.clone().into(),
        vec![CollectionSelector {
            all_descendants: false,
            collection_id:   collection_id.to_string(),
        }],
    )
    .consistency(ReadConsistency::Transaction(txn_id))
    .filter(Filter::Field(FieldFilter {
        field: "even".parse()?,
        op:    FieldOperator::Equal,
        value: Value::boolean(true),
    }))
    .order_by("value".parse()?, Direction::Ascending)
    .start_at(Cursor {
        before: true, // inclusive
        values: vec![Value::integer(2)],
    })
    .end_at(Cursor {
        before: true, // exclusive
        values: vec![Value::integer(8)],
    })
    .build()?;

    let (matched_docs, unmatched_docs) = eval_query(&database, collection_id, &mut query)?;

    check_matching_docs(&database, collection_id, &matched_docs, [2, 4, 6]);

    expect_that!(unmatched_docs, len(eq(7)));
    expect_that!(matched_docs, each(predicate(is_locked(&database))));
    expect_that!(unmatched_docs, each(not(predicate(is_locked(&database)))));

    Ok(())
}

#[gtest]
#[tokio::test]
async fn correct_locking_in_txn_with_offset_and_limit() -> Result<()> {
    let database = fresh_database()?;
    let collection_id = "my-collection";
    insert_docs(&database, collection_id, 0..10, |i| {
        [
            ("value", Value::integer(i)),
            ("even", Value::boolean(i % 2 == 0)),
        ]
    })?;

    let txn_id = start_rw_txn(&database);

    let mut query = QueryBuilder::from(
        database.name.clone().into(),
        vec![CollectionSelector {
            all_descendants: false,
            collection_id:   collection_id.to_string(),
        }],
    )
    .consistency(ReadConsistency::Transaction(txn_id))
    .filter(Filter::Field(FieldFilter {
        field: "even".parse()?,
        op:    FieldOperator::Equal,
        value: Value::boolean(true),
    }))
    .order_by("value".parse()?, Direction::Ascending)
    .offset(1)
    .limit(3)
    .build()?;

    let (matched_docs, unmatched_docs) = eval_query(&database, collection_id, &mut query)?;

    check_matching_docs(&database, collection_id, &matched_docs, [2, 4, 6]);

    expect_that!(unmatched_docs, len(eq(7)));
    expect_that!(matched_docs, each(predicate(is_locked(&database))));
    expect_that!(unmatched_docs, each(not(predicate(is_locked(&database)))));

    Ok(())
}

#[gtest]
#[tokio::test]
async fn query_builder_find_nearest_validates_and_executes() -> Result<()> {
    let database = fresh_database()?;
    let collection_id = "vec-collection";
    insert_docs(&database, collection_id, 0..3, |i| {
        [("emb", Value::vector([i as f64, 0.0]))]
    })?;

    let col_ref = CollectionRef::new(database.name.clone(), collection_id);
    let mut query = QueryBuilder::from_collection(col_ref.clone())
        .find_nearest(
            FindNearest::new(
                "emb".parse()?,
                vec![0.2, 0.0],
                DistanceMeasure::Euclidean,
                2,
            )
            .distance_result_field("dist".parse()?)
            .distance_threshold(1.0),
        )
        .build()?;
    assert!(query.has_find_nearest());

    let (_, matches) = assert_ready_ok!(spawn(query.once(&database)).poll_until_idle());
    let projected: Vec<_> = matches.iter().map(|m| query.project(m)).collect();
    expect_eq!(projected.len(), 2);
    expect_eq!(
        projected[0].name,
        format!("{}/{collection_id}/document-0", database.name)
    );
    expect_eq!(projected[0].fields["dist"].as_double(), Some(0.2));
    expect_eq!(
        projected[1].name,
        format!("{}/{collection_id}/document-1", database.name)
    );
    expect_eq!(projected[1].fields["dist"].as_double(), Some(0.8));

    // Invalid FindNearest constraints caught by Query::validate
    for bad_limit in [0, 1001] {
        assert_that!(
            QueryBuilder::from_collection(col_ref.clone())
                .find_nearest(FindNearest::new(
                    "emb".parse()?,
                    vec![1.0, 0.0],
                    DistanceMeasure::Euclidean,
                    bad_limit,
                ))
                .build(),
            err(eq(&GenericDatabaseError::invalid_argument(
                "find_nearest limit must be between 1 and 1000"
            )))
        );
    }

    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .find_nearest(FindNearest::new(
                "emb".parse()?,
                Vec::<f64>::new(),
                DistanceMeasure::Euclidean,
                2,
            ))
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "Cannot have a zero length vector."
        )))
    );

    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .enterprise_edition(false)
            .find_nearest(FindNearest::new(
                "emb".parse()?,
                vec![0.0, 0.0],
                DistanceMeasure::Cosine,
                2,
            ))
            .build(),
        err(eq(&GenericDatabaseError::failed_precondition(
            "Cannot compute cosine distance against a vector with a magnitude of zero."
        )))
    );

    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .enterprise_edition(true)
            .find_nearest(FindNearest::new(
                "emb".parse()?,
                vec![0.0, 0.0],
                DistanceMeasure::Cosine,
                2,
            ))
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "cosine_distance(...) result is NaN."
        )))
    );

    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .find_nearest(FindNearest::new(
                "emb".parse()?,
                vec![1.0, 0.0],
                DistanceMeasure::Euclidean,
                2,
            ))
            .limit(1)
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "A query limit cannot be used with FindNearest"
        )))
    );

    // Filter and cursor malformed vector operand checks
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .filter(Filter::Field(FieldFilter {
                field: "emb".parse()?,
                op:    FieldOperator::Equal,
                value: Value::vector([]),
            }))
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "Cannot have a zero length vector."
        )))
    );

    assert_that!(
        QueryBuilder::from_collection(col_ref)
            .order_by("emb".parse()?, Direction::Ascending)
            .start_at(Cursor {
                before: true,
                values: vec![Value::vector([])],
            })
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "Cannot have a zero length vector."
        )))
    );

    Ok(())
}

#[gtest]
#[tokio::test]
async fn implicit_order_by_matches_firestore_semantics() -> Result<()> {
    use crate::query::filter::{CompositeFilter, CompositeOperator};

    let database = fresh_database()?;
    let col = "implicit-order";
    // Insert documents with ties and distinct fields:
    // document-1: { a: 10, b: 30, tie: 5 }
    // document-2: { a: 10, b: 10, tie: 5 }
    // document-3: { a: 20, b: 5,  tie: 5 }
    for (id, a, b) in [(1, 10, 30), (2, 10, 10), (3, 20, 5)] {
        insert_docs(&database, col, [id], |_| {
            [
                ("a", Value::integer(a)),
                ("b", Value::integer(b)),
                ("tie", Value::integer(5)),
            ]
        })?;
    }

    let col_ref = CollectionRef::new(database.name.clone(), col);
    let ids_of = |mut q: Query| -> Result<Vec<String>> {
        let (_, matches) = assert_ready_ok!(spawn(q.once(&database)).poll_until_idle());
        Ok(matches
            .into_iter()
            .map(|m| m.version.name.document_id.to_string())
            .collect())
    };

    // 1. `orderBy('tie', 'desc')` on Standard Edition appends `__name__ DESC`: document-3, -2, -1
    let q_desc = QueryBuilder::from_collection(col_ref.clone())
        .order_by("tie".parse()?, Direction::Descending)
        .build()?;
    assert_eq!(
        ids_of(q_desc)?,
        vec!["document-3", "document-2", "document-1"]
    );

    // 2. Enterprise Edition `all_descendants` does NOT synthesize implicit `__name__` ordering
    //    (matching live Cloud Firestore): `order_by` remains unchanged, extra cursor values are
    //    rejected, and explicit `(tie DESC, __name__ ASC/DESC)` cursors obey their direction.
    let ent_from = vec![CollectionSelector {
        collection_id:   col.to_string(),
        all_descendants: true,
    }];
    let q_ent_no_order = QueryBuilder::from(database.name.clone().into(), ent_from.clone())
        .enterprise_edition(true)
        .build()?;
    assert!(q_ent_no_order.order_by().is_empty());

    let q_ent_desc = QueryBuilder::from(database.name.clone().into(), ent_from.clone())
        .enterprise_edition(true)
        .order_by("tie".parse()?, Direction::Descending)
        .build()?;
    assert_eq!(q_ent_desc.order_by().len(), 1);
    let mut ent_desc_ids = ids_of(q_ent_desc)?;
    ent_desc_ids.sort();
    assert_eq!(ent_desc_ids, vec!["document-1", "document-2", "document-3"]);

    let doc2_ref = format!("{}/{col}/document-2", database.name);
    assert_that!(
        QueryBuilder::from(database.name.clone().into(), ent_from.clone())
            .enterprise_edition(true)
            .order_by("tie".parse()?, Direction::Descending)
            .start_at(Cursor {
                values: vec![Value::integer(5), Value::reference(doc2_ref.clone())],
                before: true,
            })
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "Cursor has too many values."
        )))
    );
    assert_that!(
        QueryBuilder::from(database.name.clone().into(), ent_from.clone())
            .enterprise_edition(true)
            .start_at(Cursor {
                values: vec![Value::reference(doc2_ref.clone())],
                before: true,
            })
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "Cursor has too many values."
        )))
    );

    let q_ent_explicit_desc = QueryBuilder::from(database.name.clone().into(), ent_from.clone())
        .enterprise_edition(true)
        .order_by("tie".parse()?, Direction::Descending)
        .order_by("__name__".parse()?, Direction::Descending)
        .start_at(Cursor {
            values: vec![Value::integer(5), Value::reference(doc2_ref.clone())],
            before: true,
        })
        .build()?;
    assert_eq!(
        ids_of(q_ent_explicit_desc)?,
        vec!["document-2", "document-1"]
    );

    let q_ent_explicit_asc = QueryBuilder::from(database.name.clone().into(), ent_from)
        .enterprise_edition(true)
        .order_by("tie".parse()?, Direction::Descending)
        .order_by("__name__".parse()?, Direction::Ascending)
        .start_at(Cursor {
            values: vec![Value::integer(5), Value::reference(doc2_ref)],
            before: true,
        })
        .build()?;
    assert_eq!(
        ids_of(q_ent_explicit_asc)?,
        vec!["document-2", "document-3"]
    );

    // 3. `WHERE __name__ > ... AND a > 0` orders by `a ASC, __name__ ASC`, not `__name__` first
    let doc1_ref = format!("{}/{col}/document-1", database.name);
    let q_name_and_field = QueryBuilder::from_collection(col_ref.clone())
        .filter(Filter::Composite(CompositeFilter {
            op:      CompositeOperator::And,
            filters: vec![
                Filter::Field(FieldFilter {
                    field: "__name__".parse()?,
                    op:    FieldOperator::GreaterThan,
                    value: Value::reference(doc1_ref.clone()),
                }),
                Filter::Field(FieldFilter {
                    field: "a".parse()?,
                    op:    FieldOperator::GreaterThan,
                    value: Value::integer(0),
                }),
            ],
        }))
        .build()?;
    assert_eq!(ids_of(q_name_and_field)?, vec!["document-2", "document-3"]);

    // 4. `WHERE b > 0 AND a > 0` orders lexicographically (`a ASC, b ASC, __name__ ASC`)
    let q_lex = QueryBuilder::from_collection(col_ref.clone())
        .filter(Filter::Composite(CompositeFilter {
            op:      CompositeOperator::And,
            filters: vec![
                Filter::Field(FieldFilter {
                    field: "b".parse()?,
                    op:    FieldOperator::GreaterThan,
                    value: Value::integer(0),
                }),
                Filter::Field(FieldFilter {
                    field: "a".parse()?,
                    op:    FieldOperator::GreaterThan,
                    value: Value::integer(0),
                }),
            ],
        }))
        .build()?;
    assert_eq!(
        ids_of(q_lex)?,
        vec!["document-2", "document-1", "document-3"]
    );

    // 5. Duplicate inequality on same field (`a > 0 AND a < 30`) deduplicates `a`, while cursor
    //    length is validated against explicit `order_by`: omitting explicit `order_by` rejects a
    //    2-value cursor, and specifying explicit `(a, __name__)` succeeds.
    let dup_filter = Filter::Composite(CompositeFilter {
        op:      CompositeOperator::And,
        filters: vec![
            Filter::Field(FieldFilter {
                field: "a".parse()?,
                op:    FieldOperator::GreaterThan,
                value: Value::integer(0),
            }),
            Filter::Field(FieldFilter {
                field: "a".parse()?,
                op:    FieldOperator::LessThan,
                value: Value::integer(30),
            }),
        ],
    });
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .filter(dup_filter.clone())
            .start_at(Cursor {
                before: false,
                values: vec![Value::integer(10), Value::reference(doc1_ref.clone())],
            })
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "Cursor has too many values."
        )))
    );
    let q_dup_cursor = QueryBuilder::from_collection(col_ref.clone())
        .filter(dup_filter)
        .order_by("a".parse()?, Direction::Ascending)
        .order_by("__name__".parse()?, Direction::Ascending)
        .start_at(Cursor {
            before: false, // startAfter (10, document-1) -> document-2, document-3
            values: vec![Value::integer(10), Value::reference(doc1_ref)],
        })
        .build()?;
    assert_eq!(ids_of(q_dup_cursor)?, vec!["document-2", "document-3"]);

    // 6. Explicit `orderBy('a', 'desc')` + inequality `b > 0` appends `b DESC, __name__ DESC`
    let q_partial = QueryBuilder::from_collection(col_ref)
        .filter(Filter::Field(FieldFilter {
            field: "b".parse()?,
            op:    FieldOperator::GreaterThan,
            value: Value::integer(0),
        }))
        .order_by("a".parse()?, Direction::Descending)
        .build()?;
    assert_eq!(
        ids_of(q_partial)?,
        vec!["document-3", "document-1", "document-2"]
    );

    Ok(())
}

#[gtest]
fn query_operand_vector_validation() {
    use std::collections::HashMap;

    use googleapis::{VECTOR_MAP_TYPE_KEY, VECTOR_MAP_TYPE_SENTINEL, VECTOR_MAP_VALUE_KEY};

    use super::validate_query_operand_value;

    let zero_d = Value::vector([]);
    let over_2048 = Value::vector(std::iter::repeat_n(1.0, 2049));
    let non_double = Value::map(HashMap::from([
        (
            VECTOR_MAP_TYPE_KEY.to_string(),
            Value::string(VECTOR_MAP_TYPE_SENTINEL),
        ),
        (
            VECTOR_MAP_VALUE_KEY.to_string(),
            Value::array(vec![Value::integer(1)]),
        ),
    ]));
    let nan_vec = Value::vector([f64::NAN, 0.0]);

    for enterprise in [false, true] {
        assert_that!(
            validate_query_operand_value(&zero_d, enterprise),
            err(eq(&GenericDatabaseError::invalid_argument(
                "Cannot have a zero length vector."
            )))
        );
        assert_that!(
            validate_query_operand_value(&over_2048, enterprise),
            err(eq(&GenericDatabaseError::invalid_argument(
                "Vectors must be at most 2048 dimensions."
            )))
        );
        assert_that!(
            validate_query_operand_value(&non_double, enterprise),
            err(eq(&GenericDatabaseError::invalid_argument(
                "Vector must only contain values of type 'double'"
            )))
        );
        let nested_arr = Value::array(vec![zero_d.clone()]);
        assert_that!(
            validate_query_operand_value(&nested_arr, enterprise),
            err(eq(&GenericDatabaseError::invalid_argument(
                "Cannot have a zero length vector."
            )))
        );
        let nested_map = Value::map(HashMap::from([("v".to_string(), zero_d.clone())]));
        assert_that!(
            validate_query_operand_value(&nested_map, enterprise),
            err(eq(&GenericDatabaseError::invalid_argument(
                "Cannot have a zero length vector."
            )))
        );

        // Unset Value payloads and malformed ReferenceValues inside arrays and maps fail cleanly.
        assert_that!(
            validate_query_operand_value(&Value::default(), enterprise),
            err(eq(&GenericDatabaseError::invalid_argument(
                "Cannot convert firestore.v1.Value with type unset."
            )))
        );
        for bad_ref in [
            "projects/p/databases/d/documents/col",
            "projects/p/databases/d/documents/col/doc/sub",
            "projects/p/databases/d/documents/col/__custom__",
        ] {
            let arr_ref = Value::array(vec![Value::reference(bad_ref.to_string())]);
            assert_that!(
                validate_query_operand_value(&arr_ref, enterprise),
                err(matches_pattern!(GenericDatabaseError::InvalidArgument(_)))
            );
            let map_ref = Value::map(HashMap::from([(
                "r".to_string(),
                Value::reference(bad_ref.to_string()),
            )]));
            assert_that!(
                validate_query_operand_value(&map_ref, enterprise),
                err(matches_pattern!(GenericDatabaseError::InvalidArgument(_)))
            );
        }

        let docs_root_ref = Value::reference("projects/p/databases/d/documents".to_string());
        assert!(validate_query_operand_value(&docs_root_ref, enterprise).is_ok());

        let ds_ref = Value::reference(
            "projects/p/databases/(default)/documents/col/__id-9223372036854775808__".to_string(),
        );
        assert!(validate_query_operand_value(&ds_ref, enterprise).is_ok());

        use googleapis::google::{
            firestore::v1::{Pipeline, value::ValueType},
            protobuf::Timestamp,
            r#type::LatLng,
        };
        for bad_geo in [
            LatLng {
                latitude:  90.0001,
                longitude: 0.0,
            },
            LatLng {
                latitude:  -90.0001,
                longitude: 0.0,
            },
            LatLng {
                latitude:  0.0,
                longitude: 180.0001,
            },
            LatLng {
                latitude:  0.0,
                longitude: -180.0001,
            },
            LatLng {
                latitude:  f64::NAN,
                longitude: 0.0,
            },
            LatLng {
                latitude:  0.0,
                longitude: f64::INFINITY,
            },
        ] {
            assert_that!(
                validate_query_operand_value(&Value::from(bad_geo), enterprise),
                err(matches_pattern!(GenericDatabaseError::InvalidArgument(_)))
            );
        }
        assert!(
            validate_query_operand_value(
                &Value::from(LatLng {
                    latitude:  -90.0,
                    longitude: 180.0,
                }),
                enterprise,
            )
            .is_ok()
        );

        for bad_ts in [
            Timestamp {
                seconds: 0,
                nanos:   -1,
            },
            Timestamp {
                seconds: 0,
                nanos:   1_000_000_000,
            },
            Timestamp {
                seconds: -62_135_596_801,
                nanos:   0,
            },
            Timestamp {
                seconds: 253_402_300_800,
                nanos:   0,
            },
        ] {
            assert_that!(
                validate_query_operand_value(&Value::from(bad_ts), enterprise),
                err(matches_pattern!(GenericDatabaseError::InvalidArgument(_)))
            );
        }
        for ok_ts in [
            Timestamp {
                seconds: -62_135_596_800,
                nanos:   0,
            },
            Timestamp {
                seconds: 253_402_300_799,
                nanos:   999_999_999,
            },
        ] {
            assert!(validate_query_operand_value(&Value::from(ok_ts), enterprise).is_ok());
        }

        for unsupported_vt in [
            ValueType::FieldReferenceValue("a".to_string()),
            ValueType::VariableReferenceValue("a".to_string()),
            ValueType::FunctionValue(Box::default()),
            ValueType::PipelineValue(Pipeline::default()),
        ] {
            let unsupported = Value {
                value_type: Some(unsupported_vt),
            };
            assert_that!(
                validate_query_operand_value(&unsupported, enterprise),
                err(matches_pattern!(GenericDatabaseError::InvalidArgument(_)))
            );
        }
    }

    assert!(validate_query_operand_value(&nan_vec, false).is_ok());
    assert_that!(
        validate_query_operand_value(&nan_vec, true),
        err(eq(&GenericDatabaseError::invalid_argument(
            "Vector cannot contain NaN values."
        )))
    );
}

#[gtest]
fn dnf_summary_clamping_overflow_guard_and_conservatism() {
    use super::{
        DnfSummary,
        filter::{CompositeFilter, CompositeOperator, UnaryFilter, UnaryOperator},
    };

    let eq_filter = |n: i64| {
        Filter::Field(FieldFilter {
            field: "a".parse().unwrap(),
            op:    FieldOperator::Equal,
            value: Value::integer(n),
        })
    };
    let in_filter = |field: &str, vals: Vec<Value>| {
        Filter::Field(FieldFilter {
            field: field.parse().unwrap(),
            op:    FieldOperator::In,
            value: Value::array(vals),
        })
    };
    let ac_filter = |field: &str| {
        Filter::Field(FieldFilter {
            field: field.parse().unwrap(),
            op:    FieldOperator::ArrayContains,
            value: Value::string("x"),
        })
    };
    let aca_filter = |field: &str, vals: Vec<Value>| {
        Filter::Field(FieldFilter {
            field: field.parse().unwrap(),
            op:    FieldOperator::ArrayContainsAny,
            value: Value::array(vals),
        })
    };

    // Unary & empty AND
    assert_eq!(
        DnfSummary::from_filter(&Filter::Unary(UnaryFilter {
            field: "x".parse().unwrap(),
            op:    UnaryOperator::IsNull,
        })),
        DnfSummary {
            disjunctions: 1,
            max_array_contains: 0,
        }
    );
    assert_eq!(
        DnfSummary::from_filter(&Filter::Composite(CompositeFilter {
            op:      CompositeOperator::And,
            filters: vec![],
        })),
        DnfSummary {
            disjunctions: 1,
            max_array_contains: 0,
        }
    );

    // unique_value_count uses storage/wire equality (`1 != 1.0`, `0.0 != -0.0`, `NaN == NaN`)
    // and clamps > 31 to 31.
    assert_eq!(
        DnfSummary::from_filter(&in_filter(
            "a",
            vec![Value::integer(1), Value::double(1.0), Value::integer(2)]
        )),
        DnfSummary {
            disjunctions: 3,
            max_array_contains: 0,
        }
    );
    assert_eq!(
        DnfSummary::from_filter(&in_filter(
            "a",
            vec![Value::double(0.0), Value::double(-0.0)]
        )),
        DnfSummary {
            disjunctions: 2,
            max_array_contains: 0,
        }
    );
    assert_eq!(
        DnfSummary::from_filter(&in_filter("a", vec![Value::integer(1), Value::integer(1)])),
        DnfSummary {
            disjunctions: 1,
            max_array_contains: 0,
        }
    );
    assert_eq!(
        DnfSummary::from_filter(&in_filter(
            "a",
            vec![
                Value::double(f64::NAN),
                Value::double(f64::from_bits(0xfff8_0000_0000_0000))
            ]
        )),
        DnfSummary {
            disjunctions: 1,
            max_array_contains: 0,
        }
    );
    assert_eq!(
        DnfSummary::from_filter(&in_filter("a", (0..35).map(Value::integer).collect())),
        DnfSummary {
            disjunctions: 31,
            max_array_contains: 0,
        }
    );

    // 16 * 16 = 256 u8-overflow regression: saturates and clamps cleanly to 31.
    let sixteen_a = in_filter("a", (0..16).map(Value::integer).collect());
    let sixteen_b = in_filter("b", (0..16).map(Value::integer).collect());
    assert_eq!(
        DnfSummary::from_filter(&Filter::Composite(CompositeFilter {
            op:      CompositeOperator::And,
            filters: vec![sixteen_a, sixteen_b],
        })),
        DnfSummary {
            disjunctions: 31,
            max_array_contains: 0,
        }
    );

    // OR with 1 ArrayContains per branch stays at max_array_contains = 1; AND of 2 or 3 clamps to
    // 2.
    assert_eq!(
        DnfSummary::from_filter(&Filter::Composite(CompositeFilter {
            op:      CompositeOperator::Or,
            filters: vec![
                ac_filter("t1"),
                aca_filter("t2", vec![Value::integer(1), Value::integer(2)])
            ],
        })),
        DnfSummary {
            disjunctions: 3,
            max_array_contains: 1,
        }
    );
    assert_eq!(
        DnfSummary::from_filter(&Filter::Composite(CompositeFilter {
            op:      CompositeOperator::And,
            filters: vec![ac_filter("t1"), ac_filter("t2"), ac_filter("t3")],
        })),
        DnfSummary {
            disjunctions: 1,
            max_array_contains: 2,
        }
    );

    // OR sums disjunctions and clamps at 31; conservative same-field over-counts count branches.
    assert_eq!(
        DnfSummary::from_filter(&Filter::Composite(CompositeFilter {
            op:      CompositeOperator::Or,
            filters: (0..31).map(|_| eq_filter(1)).collect(),
        })),
        DnfSummary {
            disjunctions: 31,
            max_array_contains: 0,
        }
    );
    assert_eq!(
        DnfSummary::from_filter(&Filter::Composite(CompositeFilter {
            op:      CompositeOperator::And,
            filters: vec![
                in_filter("a", (1..=6).map(Value::integer).collect()),
                in_filter("a", (2..=7).map(Value::integer).collect()),
            ],
        })),
        DnfSummary {
            disjunctions: 31,
            max_array_contains: 0,
        }
    );
}

#[gtest]
#[tokio::test]
async fn query_builder_validation_and_escaped_dot_sorting() -> Result<()> {
    use crate::query::filter::{CompositeFilter, CompositeOperator, UnaryFilter, UnaryOperator};

    let database = fresh_database()?;
    let col_ref = CollectionRef::new(database.name.clone(), "escaped-dots");
    let valid_doc = format!("{}/escaped-dots/doc-1", database.name);
    let other_proj_doc = "projects/other/databases/my-database/documents/escaped-dots/doc-1";
    let other_db_doc = "projects/my-project/databases/other/documents/escaped-dots/doc-1";

    // Escaped dot sorting (`a.b` < `` `a.b` ``) in both regular implicit order_by and findNearest
    // tie-breaking.
    insert_docs(&database, "escaped-dots", [1, 2], |i| {
        if i == 1 {
            [
                (
                    "a",
                    Value::map(std::collections::HashMap::from([(
                        "b".to_string(),
                        Value::integer(20),
                    )])),
                ),
                ("a.b", Value::integer(1)),
                ("emb", Value::vector([1.0, 0.0])),
            ]
        } else {
            [
                (
                    "a",
                    Value::map(std::collections::HashMap::from([(
                        "b".to_string(),
                        Value::integer(10),
                    )])),
                ),
                ("a.b", Value::integer(99)),
                ("emb", Value::vector([1.0, 0.0])),
            ]
        }
    })?;

    let escaped_filter = Filter::Composite(CompositeFilter {
        op:      CompositeOperator::And,
        filters: vec![
            Filter::Field(FieldFilter {
                field: "`a.b`".parse()?,
                op:    FieldOperator::GreaterThan,
                value: Value::integer(0),
            }),
            Filter::Field(FieldFilter {
                field: "a.b".parse()?,
                op:    FieldOperator::GreaterThan,
                value: Value::integer(0),
            }),
        ],
    });
    let mut q_regular = QueryBuilder::from_collection(col_ref.clone())
        .filter(escaped_filter.clone())
        .build()?;
    let (_, regular_matches) = assert_ready_ok!(spawn(q_regular.once(&database)).poll_until_idle());
    assert_eq!(
        regular_matches
            .iter()
            .map(|m| m.version.name.document_id.as_str())
            .collect_vec(),
        vec!["document-2", "document-1"]
    );

    // Empty `order_by` Standard `find_nearest` safely skips `__name__`-last check and tie-breaks by
    // segment order (`a.b` before `` `a.b` ``).
    let mut q_vec = QueryBuilder::from_collection(col_ref.clone())
        .filter(escaped_filter)
        .find_nearest(FindNearest::new(
            "emb".parse()?,
            vec![1.0, 0.0],
            DistanceMeasure::Euclidean,
            5,
        ))
        .build()?;
    let (_, vec_matches) = assert_ready_ok!(spawn(q_vec.once(&database)).poll_until_idle());
    assert_eq!(
        vec_matches
            .iter()
            .map(|m| m.version.name.document_id.as_str())
            .collect_vec(),
        vec!["document-2", "document-1"]
    );

    // Explicit `orderBy('a', DESC)` rejects 2-value cursor without explicit `__name__`.
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .order_by("a.b".parse()?, Direction::Descending)
            .end_at(Cursor {
                before: true,
                values: vec![Value::integer(10), Value::reference(valid_doc.clone())],
            })
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "Cursor has too many values."
        )))
    );

    // Cursor `__name__` slot type & root validation across Standard and Enterprise.
    for enterprise in [false, true] {
        assert!(
            QueryBuilder::from_collection(col_ref.clone())
                .enterprise_edition(enterprise)
                .order_by("__name__".parse()?, Direction::Ascending)
                .start_at(Cursor {
                    before: true,
                    values: vec![Value::reference(database.name.to_string())],
                })
                .build()
                .is_ok()
        );
        assert_that!(
            QueryBuilder::from_collection(col_ref.clone())
                .enterprise_edition(enterprise)
                .order_by("__name__".parse()?, Direction::Ascending)
                .start_at(Cursor {
                    before: true,
                    values: vec![Value::string("not-a-ref")],
                })
                .build(),
            err(eq(&GenericDatabaseError::invalid_argument(
                "Cursor __key__ value is not a document reference."
            )))
        );
        for wrong_root in [other_proj_doc, other_db_doc] {
            assert_that!(
                QueryBuilder::from_collection(col_ref.clone())
                    .enterprise_edition(enterprise)
                    .order_by("__name__".parse()?, Direction::Ascending)
                    .start_at(Cursor {
                        before: true,
                        values: vec![Value::reference(wrong_root.to_string())],
                    })
                    .build(),
                err(eq(&GenericDatabaseError::invalid_argument(
                    "The cursor key is in a different database than the query"
                )))
            );
        }
    }

    // Standard duplicate `order_by` and `__name__`-not-last on both regular and `find_nearest`.
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .order_by("a".parse()?, Direction::Ascending)
            .order_by("a".parse()?, Direction::Descending)
            .build(),
        err(matches_pattern!(GenericDatabaseError::InvalidArgument(_)))
    );
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .order_by("a".parse()?, Direction::Ascending)
            .order_by("a".parse()?, Direction::Ascending)
            .find_nearest(FindNearest::new(
                "emb".parse()?,
                vec![1.0, 0.0],
                DistanceMeasure::Euclidean,
                2,
            ))
            .build(),
        err(matches_pattern!(GenericDatabaseError::InvalidArgument(_)))
    );
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .order_by("__name__".parse()?, Direction::Ascending)
            .order_by("a".parse()?, Direction::Ascending)
            .find_nearest(FindNearest::new(
                "emb".parse()?,
                vec![1.0, 0.0],
                DistanceMeasure::Euclidean,
                2,
            ))
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "order by clause cannot contain more fields after the key"
        )))
    );
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .filter(Filter::Field(FieldFilter {
                field: "a".parse()?,
                op:    FieldOperator::GreaterThan,
                value: Value::integer(0),
            }))
            .order_by("__name__".parse()?, Direction::Ascending)
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "order by clause cannot contain more fields after the key"
        )))
    );

    // Array caps (30 ok vs 31 err; 10 ok vs 11 err), non-array/empty, empty OR vs empty AND.
    for (op, cap) in [
        (FieldOperator::In, 30),
        (FieldOperator::ArrayContainsAny, 30),
        (FieldOperator::NotIn, 10),
    ] {
        assert_that!(
            QueryBuilder::from_collection(col_ref.clone())
                .filter(Filter::Field(FieldFilter {
                    field: "x".parse()?,
                    op,
                    value: Value::integer(1),
                }))
                .build(),
            err(matches_pattern!(GenericDatabaseError::InvalidArgument(_)))
        );
        assert_that!(
            QueryBuilder::from_collection(col_ref.clone())
                .filter(Filter::Field(FieldFilter {
                    field: "x".parse()?,
                    op,
                    value: Value::array(vec![]),
                }))
                .build(),
            err(matches_pattern!(GenericDatabaseError::InvalidArgument(_)))
        );
        assert!(
            QueryBuilder::from_collection(col_ref.clone())
                .filter(Filter::Field(FieldFilter {
                    field: "x".parse()?,
                    op,
                    value: Value::array((0..cap).map(Value::integer).collect()),
                }))
                .build()
                .is_ok()
        );
        assert_that!(
            QueryBuilder::from_collection(col_ref.clone())
                .filter(Filter::Field(FieldFilter {
                    field: "x".parse()?,
                    op,
                    value: Value::array((0..=cap).map(Value::integer).collect()),
                }))
                .build(),
            err(matches_pattern!(GenericDatabaseError::InvalidArgument(_)))
        );
    }

    assert!(
        QueryBuilder::from_collection(col_ref.clone())
            .filter(Filter::Composite(CompositeFilter {
                op:      CompositeOperator::And,
                filters: vec![],
            }))
            .build()
            .is_ok()
    );
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .filter(Filter::Composite(CompositeFilter {
                op:      CompositeOperator::Or,
                filters: vec![],
            }))
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "Composite filter must have at least one sub-filter."
        )))
    );

    // Negation exclusivity & NOT_IN disjunction exclusion.
    let neg_filters = [
        Filter::Field(FieldFilter {
            field: "a".parse()?,
            op:    FieldOperator::NotEqual,
            value: Value::integer(1),
        }),
        Filter::Field(FieldFilter {
            field: "b".parse()?,
            op:    FieldOperator::NotIn,
            value: Value::array(vec![Value::integer(1)]),
        }),
        Filter::Unary(UnaryFilter {
            field: "c".parse()?,
            op:    UnaryOperator::IsNotNan,
        }),
        Filter::Unary(UnaryFilter {
            field: "d".parse()?,
            op:    UnaryOperator::IsNotNull,
        }),
    ];
    for single in &neg_filters {
        assert!(
            QueryBuilder::from_collection(col_ref.clone())
                .filter(single.clone())
                .build()
                .is_ok()
        );
    }
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .filter(Filter::Composite(CompositeFilter {
                op:      CompositeOperator::And,
                filters: vec![neg_filters[0].clone(), neg_filters[2].clone()],
            }))
            .build(),
        err(matches_pattern!(GenericDatabaseError::InvalidArgument(_)))
    );
    for disj in [
        Filter::Composite(CompositeFilter {
            op:      CompositeOperator::Or,
            filters: vec![Filter::Field(FieldFilter {
                field: "a".parse()?,
                op:    FieldOperator::Equal,
                value: Value::integer(1),
            })],
        }),
        Filter::Field(FieldFilter {
            field: "a".parse()?,
            op:    FieldOperator::In,
            value: Value::array(vec![Value::integer(1)]),
        }),
        Filter::Field(FieldFilter {
            field: "a".parse()?,
            op:    FieldOperator::ArrayContainsAny,
            value: Value::array(vec![Value::integer(1)]),
        }),
    ] {
        assert_that!(
            QueryBuilder::from_collection(col_ref.clone())
                .filter(Filter::Composite(CompositeFilter {
                    op:      CompositeOperator::And,
                    filters: vec![neg_filters[1].clone(), disj],
                }))
                .build(),
            err(matches_pattern!(GenericDatabaseError::InvalidArgument(_)))
        );
    }

    // Standard `__name__` filter constraints and reserved path rejections.
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .filter(Filter::Field(FieldFilter {
                field: "__name__".parse()?,
                op:    FieldOperator::Equal,
                value: Value::reference(format!("{}/items/__id0__", database.name)),
            }))
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "Document ID of type long must be non-zero"
        )))
    );
    assert!(
        QueryBuilder::from_collection(col_ref.clone())
            .enterprise_edition(true)
            .filter(Filter::Field(FieldFilter {
                field: "__name__".parse()?,
                op:    FieldOperator::Equal,
                value: Value::reference(format!("{}/items/__id0__", database.name)),
            }))
            .build()
            .is_ok()
    );
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .filter(Filter::Field(FieldFilter {
                field: "__name__".parse()?,
                op:    FieldOperator::Equal,
                value: Value::reference(database.name.to_string()),
            }))
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "Key path is empty."
        )))
    );
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .filter(Filter::Unary(UnaryFilter {
                field: "__name__".parse()?,
                op:    UnaryOperator::IsNotNull,
            }))
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "__key__ filter value must be a Key"
        )))
    );
    for bad_op in [
        FieldOperator::ArrayContains,
        FieldOperator::ArrayContainsAny,
    ] {
        assert_that!(
            QueryBuilder::from_collection(col_ref.clone())
                .filter(Filter::Field(FieldFilter {
                    field: "__name__".parse()?,
                    op:    bad_op,
                    value: Value::array(vec![Value::reference(valid_doc.clone())]),
                }))
                .build(),
            err(eq(&GenericDatabaseError::invalid_argument(
                "the name __key__ is reserved"
            )))
        );
    }
    for wrong_root in [other_proj_doc, other_db_doc] {
        assert_that!(
            QueryBuilder::from_collection(col_ref.clone())
                .filter(Filter::Field(FieldFilter {
                    field: "__name__".parse()?,
                    op:    FieldOperator::Equal,
                    value: Value::reference(wrong_root.to_string()),
                }))
                .build(),
            err(eq(&GenericDatabaseError::invalid_argument(
                "__key__ filter reference must match the target project and database"
            )))
        );
        assert_that!(
            QueryBuilder::from_collection(col_ref.clone())
                .filter(Filter::Field(FieldFilter {
                    field: "__name__".parse()?,
                    op:    FieldOperator::In,
                    value: Value::array(vec![
                        Value::reference(valid_doc.clone()),
                        Value::reference(wrong_root.to_string()),
                    ]),
                }))
                .build(),
            err(eq(&GenericDatabaseError::invalid_argument(
                "__key__ filter reference must match the target project and database"
            )))
        );
    }
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .filter(Filter::Field(FieldFilter {
                field: "__name__".parse()?,
                op:    FieldOperator::NotIn,
                value: Value::array(vec![Value::string("bad")]),
            }))
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "__key__ filter value must be a Key"
        )))
    );

    // Reserved field paths on order_by, FieldFilter, and UnaryFilter.
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .order_by("__custom__".parse()?, Direction::Ascending)
            .build(),
        err(matches_pattern!(GenericDatabaseError::InvalidArgument(_)))
    );
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .filter(Filter::Unary(UnaryFilter {
                field: "a..b".parse()?,
                op:    UnaryOperator::IsNull,
            }))
            .build(),
        err(matches_pattern!(GenericDatabaseError::InvalidArgument(_)))
    );
    // Backtick-quoted `` `__name__` `` resolves to DocumentName in filters and order_by.
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .filter(Filter::Field(FieldFilter {
                field: "`__name__`".parse()?,
                op:    FieldOperator::Equal,
                value: Value::integer(1),
            }))
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "__key__ filter value must be a Key"
        )))
    );
    for enterprise in [false, true] {
        assert!(
            QueryBuilder::from_collection(col_ref.clone())
                .enterprise_edition(enterprise)
                .filter(Filter::Field(FieldFilter {
                    field: "`__name__`".parse()?,
                    op:    FieldOperator::Equal,
                    value: Value::reference(valid_doc.clone()),
                }))
                .order_by("`__name__`".parse()?, Direction::Ascending)
                .build()
                .is_ok()
        );
    }
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .order_by("__name__".parse()?, Direction::Ascending)
            .order_by("`__name__`".parse()?, Direction::Ascending)
            .build(),
        err(matches_pattern!(GenericDatabaseError::InvalidArgument(_)))
    );

    // Standard find_nearest enforces `__name__`-last after inequality synthesis, tie-breaks
    // synthesized inequalities with `last_dir`, and filters OR+inequality docs missing the field.
    assert_that!(
        QueryBuilder::from_collection(col_ref.clone())
            .filter(Filter::Field(FieldFilter {
                field: "a".parse()?,
                op:    FieldOperator::GreaterThan,
                value: Value::integer(0),
            }))
            .order_by("__name__".parse()?, Direction::Ascending)
            .find_nearest(FindNearest::new(
                "emb".parse()?,
                vec![1.0, 0.0],
                DistanceMeasure::Euclidean,
                5,
            ))
            .build(),
        err(eq(&GenericDatabaseError::invalid_argument(
            "order by clause cannot contain more fields after the key"
        )))
    );
    assert!(
        QueryBuilder::from_collection(col_ref)
            .enterprise_edition(true)
            .filter(Filter::Field(FieldFilter {
                field: "a".parse()?,
                op:    FieldOperator::GreaterThan,
                value: Value::integer(0),
            }))
            .order_by("__name__".parse()?, Direction::Ascending)
            .find_nearest(FindNearest::new(
                "emb".parse()?,
                vec![1.0, 0.0],
                DistanceMeasure::Euclidean,
                5,
            ))
            .build()
            .is_ok()
    );

    let fn_col = CollectionRef::new(database.name.clone(), "fn-std-ineq");
    insert_docs(&database, "fn-std-ineq", [1, 2, 3], |i| match i {
        1 => [
            ("a", Value::integer(10)),
            ("b", Value::integer(5)),
            ("emb", Value::vector([1.0, 0.0])),
        ],
        2 => [
            ("a", Value::integer(20)),
            ("b", Value::integer(5)),
            ("emb", Value::vector([1.0, 0.0])),
        ],
        _ => [
            // Missing `a` so only `b == 1` holds in `OR`.
            ("a_unused", Value::integer(0)),
            ("b", Value::integer(1)),
            ("emb", Value::vector([1.0, 0.0])),
        ],
    })?;
    let mut fn_desc_tie = QueryBuilder::from_collection(fn_col.clone())
        .filter(Filter::Field(FieldFilter {
            field: "a".parse()?,
            op:    FieldOperator::GreaterThan,
            value: Value::integer(0),
        }))
        .order_by("b".parse()?, Direction::Descending)
        .find_nearest(FindNearest::new(
            "emb".parse()?,
            vec![0.0, 0.0],
            DistanceMeasure::Euclidean,
            10,
        ))
        .build()?;
    let (_, desc_tie_matches) =
        assert_ready_ok!(spawn(fn_desc_tie.once(&database)).poll_until_idle());
    assert_eq!(
        desc_tie_matches
            .iter()
            .map(|m| m.version.name.document_id.as_str())
            .collect_vec(),
        vec!["document-2", "document-1"]
    );

    let or_ineq_filter = Filter::Composite(CompositeFilter {
        op:      CompositeOperator::Or,
        filters: vec![
            Filter::Field(FieldFilter {
                field: "a".parse()?,
                op:    FieldOperator::GreaterThan,
                value: Value::integer(0),
            }),
            Filter::Field(FieldFilter {
                field: "b".parse()?,
                op:    FieldOperator::Equal,
                value: Value::integer(1),
            }),
        ],
    });
    let mut fn_or_std = QueryBuilder::from_collection(fn_col.clone())
        .filter(or_ineq_filter.clone())
        .find_nearest(FindNearest::new(
            "emb".parse()?,
            vec![0.0, 0.0],
            DistanceMeasure::Euclidean,
            10,
        ))
        .build()?;
    let (_, std_or_matches) = assert_ready_ok!(spawn(fn_or_std.once(&database)).poll_until_idle());
    assert_eq!(
        std_or_matches
            .iter()
            .map(|m| m.version.name.document_id.as_str())
            .collect_vec(),
        vec!["document-1", "document-2"]
    );
    let mut fn_or_ent = QueryBuilder::from_collection(fn_col)
        .enterprise_edition(true)
        .filter(or_ineq_filter)
        .find_nearest(FindNearest::new(
            "emb".parse()?,
            vec![0.0, 0.0],
            DistanceMeasure::Euclidean,
            10,
        ))
        .build()?;
    let (_, ent_or_matches) = assert_ready_ok!(spawn(fn_or_ent.once(&database)).poll_until_idle());
    assert_eq!(
        ent_or_matches
            .iter()
            .map(|m| m.version.name.document_id.as_str())
            .collect_vec(),
        vec!["document-3", "document-1", "document-2"]
    );

    Ok(())
}

#[gtest]
fn collection_cache_guards_against_foreign_database_roots() -> Result<()> {
    use crate::document::StoredDocumentVersion;

    let root_a: RootRef = "projects/p/databases/db-a".parse()?;
    let root_b: RootRef = "projects/p/databases/db-b".parse()?;
    let col_a = CollectionRef::new(root_a, "items");
    let col_b = CollectionRef::new(root_b, "items");

    let make_doc = |col: CollectionRef| StoredDocumentVersion {
        name: crate::reference::DocumentRef::new(col, "doc-1"),
        create_time: Default::default(),
        update_time: Default::default(),
        fields: Default::default(),
    };
    let doc_a = make_doc(col_a.clone());
    let doc_b = make_doc(col_b);

    // Caching `true` for `db-a/items` must not bleed into `db-b/items`.
    let mut query_own_first = QueryBuilder::from_collection(col_a.clone()).build()?;
    assert!(query_own_first.includes_document(&doc_a)?);
    assert!(!query_own_first.includes_document(&doc_b)?);

    // Checking foreign `db-b/items` first must not poison `collection_cache` with `false` for
    // `db-a/items`.
    let mut query_foreign_first = QueryBuilder::from_collection(col_a).build()?;
    assert!(!query_foreign_first.includes_document(&doc_b)?);
    assert!(query_foreign_first.includes_document(&doc_a)?);

    Ok(())
}

#[tokio::test]
async fn enterprise_all_descendants_empty_order_by_is_deterministic_in_firestore_order()
-> Result<()> {
    use std::collections::HashMap;

    use googleapis::google::firestore::v1::{
        Document, TransactionOptions, Write, transaction_options, write,
    };

    use crate::{database::DocumentRef, query::QueryMatch};

    let database = fresh_database()?;
    database.set_config(true, true);

    // Seed multiple docs per parent and `-` vs `/` parent names (`doc/sub/...` < `doc-1/sub/...`).
    for (col_path, doc_id) in [
        ("parents/doc-1/sub", "d2"),
        ("parents/doc-1/sub", "d1"),
        ("parents/doc/sub", "d3"),
        ("parents/doc/sub", "d1"),
        ("parents/doc/sub", "d2"),
    ] {
        let doc_ref: DocumentRef = format!("{}/{col_path}/{doc_id}", database.name).parse()?;
        database
            .update_doc(
                &doc_ref,
                HashMap::from([("tag".to_string(), Value::string("keep"))]),
                None,
                None,
                None,
            )
            .await?;
    }

    let root_prefix = format!("{}/", database.name);
    let make_query = |consistency: ReadConsistency| -> Result<Query> {
        Ok(QueryBuilder::from(
            database.name.clone().into(),
            vec![CollectionSelector {
                collection_id:   "sub".to_string(),
                all_descendants: true,
            }],
        )
        .enterprise_edition(true)
        .filter(Filter::Field(FieldFilter {
            field: "tag".parse()?,
            op:    FieldOperator::Equal,
            value: Value::string("keep"),
        }))
        .consistency(consistency)
        .build()?)
    };

    // 1. Validate stays unsynthesized (`order_by` empty) while execution orders deterministically
    //    via `DocumentRef::Ord` (`doc/sub/...` before `doc-1/sub/...`, and `d1 < d2 < d3`).
    let mut q = make_query(ReadConsistency::Default)?;
    assert!(q.order_by().is_empty());
    let (_, matches) = q.once(&database).await?;
    let rel_paths = |ms: &[QueryMatch]| {
        ms.iter()
            .map(|m| {
                m.version
                    .name
                    .to_string()
                    .strip_prefix(&root_prefix)
                    .unwrap()
                    .to_string()
            })
            .collect_vec()
    };
    let expected = vec![
        "parents/doc/sub/d1",
        "parents/doc/sub/d2",
        "parents/doc/sub/d3",
        "parents/doc-1/sub/d1",
        "parents/doc-1/sub/d2",
    ];
    assert_eq!(rel_paths(&matches), expected);

    // 2. Under an optimistic transaction, concurrent non-matching inserts that force HashMap
    //    rehashing of `Collection::documents` must NOT permute result order or trigger a false
    //    `OptimisticWriteSkew` abort.
    let txn_id = database
        .new_txn(TransactionOptions {
            mode: Some(transaction_options::Mode::ReadWrite(
                transaction_options::ReadWrite::default(),
            )),
        })
        .await?;
    let mut txn_q = make_query(ReadConsistency::Transaction(txn_id))?;
    let (_, txn_matches) = txn_q.once(&database).await?;
    assert_eq!(rel_paths(&txn_matches), expected);

    for i in 0..64 {
        let noise_ref: DocumentRef =
            format!("{}/parents/doc/sub/noise-{i}", database.name).parse()?;
        database
            .update_doc(
                &noise_ref,
                HashMap::from([("tag".to_string(), Value::string("noise"))]),
                None,
                None,
                None,
            )
            .await?;
    }

    let other_ref: DocumentRef = format!("{}/other/out", database.name).parse()?;
    database
        .commit(
            vec![Write {
                operation: Some(write::Operation::Update(Document {
                    name: other_ref.to_string(),
                    fields: HashMap::from([("ok".to_string(), Value::boolean(true))]),
                    ..Default::default()
                })),
                ..Default::default()
            }],
            Some(txn_id),
        )
        .await?;

    Ok(())
}

#[gtest]
#[tokio::test]
async fn missing_docs_and_list_docs_default_do_not_block_on_held_write_locks() -> Result<()> {
    use googleapis::google::protobuf::Timestamp;

    use crate::{database::DocumentRef, reference::Ref};

    let database = fresh_database()?;
    let t_before = Timestamp::now();

    let existing_ref: DocumentRef = format!("{}/users/existing", database.name).parse()?;
    let phantom_a_ref: DocumentRef = format!("{}/users/phantom-a", database.name).parse()?;
    let child_a_ref: DocumentRef =
        format!("{}/users/phantom-a/sub/child", database.name).parse()?;
    let phantom_b_ref: DocumentRef = format!("{}/users/phantom-b", database.name).parse()?;
    let child_b_ref: DocumentRef =
        format!("{}/users/phantom-b/sub/child", database.name).parse()?;
    let phantom_c_ref: DocumentRef = format!("{}/users/phantom-c", database.name).parse()?;
    let child_c_ref: DocumentRef =
        format!("{}/users/phantom-c/sub/child", database.name).parse()?;

    let write_doc = |doc_ref: &DocumentRef, val: i64| {
        let name = doc_ref.to_string();
        assert_ready_ok!(
            spawn(database.write(Write {
                operation: Some(write::Operation::Update(Document {
                    name,
                    fields: [("v".to_string(), Value::integer(val))].into(),
                    ..Default::default()
                })),
                ..Default::default()
            }))
            .poll_until_idle()
        );
    };

    write_doc(&existing_ref, 1);
    write_doc(&child_a_ref, 2);
    let t_mid = Timestamp::now();

    write_doc(&child_b_ref, 3);
    write_doc(&child_c_ref, 4);
    let t_all = Timestamp::now();

    assert_ready_ok!(spawn(database.delete_doc(&child_c_ref, None)).poll_until_idle());

    // Directly acquire exclusive WriteLeases on the phantom ancestor, its child doc, and a
    // materialized sibling to verify MVCC paths never enter `LockTable` wait queues.
    let lock_session = database.locks.new_session(
        None,
        SessionKind::SingleWrite,
        LockPriority::NextSeq,
        false,
        false,
    );
    let lease_phantom =
        assert_ready_ok!(spawn(lock_session.acquire_write(&phantom_a_ref)).poll_until_idle());
    let lease_child =
        assert_ready_ok!(spawn(lock_session.acquire_write(&child_a_ref)).poll_until_idle());
    let lease_existing =
        assert_ready_ok!(spawn(lock_session.acquire_write(&existing_ref)).poll_until_idle());

    // Confirm a lock-acquiring `get_doc(Default)` blocks on the held write lock.
    {
        let mut blocked_read = spawn(database.get_doc(&phantom_a_ref, ReadConsistency::Default));
        assert!(blocked_read.poll_until_idle().is_pending());
    }

    // `Collection::has_doc_at` evaluates MVCC snapshots directly without touching `LockTable`.
    let sub_a_col = assert_ready!(
        spawn(database.get_collection(&child_a_ref.collection_ref)).poll_until_idle()
    );
    let sub_b_col = assert_ready!(
        spawn(database.get_collection(&child_b_ref.collection_ref)).poll_until_idle()
    );
    let sub_c_col = assert_ready!(
        spawn(database.get_collection(&child_c_ref.collection_ref)).poll_until_idle()
    );
    assert!(!assert_ready!(
        spawn(sub_a_col.has_doc_at(t_before)).poll_until_idle()
    ));
    assert!(assert_ready!(
        spawn(sub_a_col.has_doc_at(t_mid)).poll_until_idle()
    ));
    assert!(!assert_ready!(
        spawn(sub_b_col.has_doc_at(t_mid)).poll_until_idle()
    ));
    assert!(assert_ready!(
        spawn(sub_c_col.has_doc_at(t_all)).poll_until_idle()
    ));
    assert!(!assert_ready!(
        spawn(sub_c_col.has_doc_at(Timestamp::now())).poll_until_idle()
    ));

    // `Query::missing_docs` and `missing_docs_at` under `ReadConsistency::Default` complete
    // immediately without blocking on the held write locks.
    let users_col = CollectionRef::new(database.name.clone(), "users");
    let default_query = QueryBuilder::from_collection(users_col.clone()).build()?;
    let missing_default =
        assert_ready_ok!(spawn(default_query.missing_docs(&database)).poll_until_idle());
    assert_eq!(
        missing_default,
        vec![phantom_a_ref.to_string(), phantom_b_ref.to_string()]
    );

    let missing_after_a = assert_ready_ok!(
        spawn(default_query.missing_docs_at(&database, None, Some(&phantom_a_ref.to_string())))
            .poll_until_idle()
    );
    assert_eq!(missing_after_a, vec![phantom_b_ref.to_string()]);

    // `FirestoreDatabase::list_docs(..., show_missing: true)` under `ReadConsistency::Default`
    // completes immediately without blocking.
    let (listed_default, next_tok) = assert_ready_ok!(
        spawn(database.list_docs(
            Ref::Root(database.name.clone()),
            "users".to_string(),
            0,
            String::new(),
            String::new(),
            None,
            true,
            ReadConsistency::Default,
        ))
        .poll_until_idle()
    );
    assert_eq!(next_tok, "");
    assert_eq!(
        listed_default.iter().map(|d| d.name.as_str()).collect_vec(),
        vec![
            existing_ref.to_string(),
            phantom_a_ref.to_string(),
            phantom_b_ref.to_string(),
        ]
    );
    assert!(listed_default[0].create_time.is_some());
    assert!(listed_default[1].create_time.is_none());
    assert!(listed_default[2].create_time.is_none());

    // Historical `ReadTime` also completes lock-free and filters phantom ancestors by child MVCC
    // existence at the requested timestamp.
    let mid_query = QueryBuilder::from_collection(users_col)
        .consistency(ReadConsistency::ReadTime(t_mid))
        .build()?;
    assert_eq!(
        assert_ready_ok!(spawn(mid_query.missing_docs(&database)).poll_until_idle()),
        vec![phantom_a_ref.to_string()]
    );

    let (listed_all, _) = assert_ready_ok!(
        spawn(database.list_docs(
            Ref::Root(database.name.clone()),
            "users".to_string(),
            0,
            String::new(),
            String::new(),
            None,
            true,
            ReadConsistency::ReadTime(t_all),
        ))
        .poll_until_idle()
    );
    assert_eq!(
        listed_all.iter().map(|d| d.name.as_str()).collect_vec(),
        vec![
            existing_ref.to_string(),
            phantom_a_ref.to_string(),
            phantom_b_ref.to_string(),
            phantom_c_ref.to_string(),
        ]
    );

    drop((lease_phantom, lease_child, lease_existing));
    lock_session.close();

    let unblocked = assert_ready_ok!(
        spawn(database.get_doc(&phantom_a_ref, ReadConsistency::Default)).poll_until_idle()
    );
    assert!(unblocked.is_none());

    Ok(())
}

#[gtest]
#[tokio::test(start_paused = true)]
async fn missing_docs_at_respects_readonly_and_optimistic_mvcc_snapshots_and_rejects_inactive_txns()
-> Result<()> {
    use std::collections::HashMap;

    use googleapis::google::protobuf::Timestamp;

    use crate::database::DocumentRef;

    // 1. ReadOnly (implicit snapshot + explicit historical read_time) and multi-subcollection
    //    phantom ancestor deduplication.
    let db = fresh_database()?;
    let users_col = CollectionRef::new(db.name.clone(), "users");
    let alice_ref: DocumentRef = format!("{}/users/alice", db.name).parse()?;
    let p_multi_ref: DocumentRef = format!("{}/users/p_multi", db.name).parse()?;
    let p_multi_s1: DocumentRef = format!("{}/users/p_multi/sub1/c1", db.name).parse()?;
    let p_multi_s2: DocumentRef = format!("{}/users/p_multi/sub2/c2", db.name).parse()?;
    let p_del_ref: DocumentRef = format!("{}/users/p_del", db.name).parse()?;
    let p_del_sub: DocumentRef = format!("{}/users/p_del/sub/c1", db.name).parse()?;
    let p_after_ref: DocumentRef = format!("{}/users/p_after", db.name).parse()?;
    let p_after_sub: DocumentRef = format!("{}/users/p_after/sub/c1", db.name).parse()?;

    for doc_ref in [&alice_ref, &p_multi_s1, &p_multi_s2, &p_del_sub] {
        db.update_doc(
            doc_ref,
            HashMap::from([("v".to_string(), Value::integer(1))]),
            None,
            None,
            None,
        )
        .await?;
    }
    let t_past = Timestamp::now();

    let ro_implicit = db
        .new_txn(TransactionOptions {
            mode: Some(transaction_options::Mode::ReadOnly(
                transaction_options::ReadOnly::default(),
            )),
        })
        .await?;
    let ro_historical = db
        .new_txn(TransactionOptions {
            mode: Some(transaction_options::Mode::ReadOnly(
                transaction_options::ReadOnly {
                    consistency_selector: Some(
                        transaction_options::read_only::ConsistencySelector::ReadTime(t_past),
                    ),
                },
            )),
        })
        .await?;

    // Mutations after `t_past` and `ro_implicit` snapshot:
    // - Create subchild under `p_after` (must NOT be phantom at `t_past` / `ro_implicit`)
    // - Delete sole subchild under `p_del` (MUST STILL be phantom at `t_past` / `ro_implicit`)
    // - Materialize `p_multi` (MUST STILL be phantom at `t_past` / `ro_implicit`)
    db.update_doc(
        &p_after_sub,
        HashMap::from([("v".to_string(), Value::integer(2))]),
        None,
        None,
        None,
    )
    .await?;
    db.delete_doc(&p_del_sub, None).await?;
    db.update_doc(
        &p_multi_ref,
        HashMap::from([("materialized".to_string(), Value::boolean(true))]),
        None,
        None,
        None,
    )
    .await?;

    let expected_past = vec![p_del_ref.to_string(), p_multi_ref.to_string()];
    for ro_txn in [ro_implicit, ro_historical] {
        let q = QueryBuilder::from_collection(users_col.clone())
            .consistency(ReadConsistency::Transaction(ro_txn))
            .build()?;
        assert_eq!(q.missing_docs(&db).await?, expected_past);
        assert_eq!(
            q.missing_docs_at(&db, None, Some(&p_del_ref.to_string()))
                .await?,
            vec![p_multi_ref.to_string()]
        );
        db.rollback(ro_txn).await?;
    }

    // Default listing sees latest state (`p_after` only).
    let q_default = QueryBuilder::from_collection(users_col).build()?;
    assert_eq!(
        q_default.missing_docs(&db).await?,
        vec![p_after_ref.to_string()]
    );

    // 2. Enterprise Optimistic transaction: MVCC snapshot isolation + write-skew preservation on
    //    observed phantom ancestor.
    let ent_db = fresh_database()?;
    ent_db.set_config(true, true);
    let ent_users = CollectionRef::new(ent_db.name.clone(), "users");
    let ent_seed: DocumentRef = format!("{}/users/seed", ent_db.name).parse()?;
    let ent_p_keep: DocumentRef = format!("{}/users/p_keep", ent_db.name).parse()?;
    let ent_p_keep_s1: DocumentRef = format!("{}/users/p_keep/s1/d1", ent_db.name).parse()?;
    let ent_p_keep_s2: DocumentRef = format!("{}/users/p_keep/s2/d2", ent_db.name).parse()?;
    let ent_p_del: DocumentRef = format!("{}/users/p_del", ent_db.name).parse()?;
    let ent_p_del_sub: DocumentRef = format!("{}/users/p_del/sub/d1", ent_db.name).parse()?;
    let ent_p_after_sub: DocumentRef = format!("{}/users/p_after/sub/d1", ent_db.name).parse()?;

    for doc_ref in [&ent_seed, &ent_p_keep_s1, &ent_p_keep_s2, &ent_p_del_sub] {
        ent_db
            .update_doc(
                doc_ref,
                HashMap::from([("v".to_string(), Value::integer(1))]),
                None,
                None,
                None,
            )
            .await?;
    }

    let opt_txn = start_rw_txn(&ent_db);
    // Pin optimistic `read_time` before concurrent writes.
    let _unused = ent_db
        .get_doc(&ent_seed, ReadConsistency::Transaction(opt_txn))
        .await?;

    // Concurrent writes after `opt_txn` pinned its snapshot:
    ent_db
        .update_doc(
            &ent_p_after_sub,
            HashMap::from([("v".to_string(), Value::integer(2))]),
            None,
            None,
            None,
        )
        .await?;
    ent_db.delete_doc(&ent_p_del_sub, None).await?;

    let opt_q = QueryBuilder::from_collection(ent_users.clone())
        .enterprise_edition(true)
        .consistency(ReadConsistency::Transaction(opt_txn))
        .build()?;
    let opt_missing = opt_q.missing_docs(&ent_db).await?;
    assert_eq!(
        opt_missing,
        vec![ent_p_del.to_string(), ent_p_keep.to_string()]
    );

    // Concurrent materialization of observed phantom ancestor `p_keep` triggers optimistic
    // write-skew abort on commit.
    ent_db
        .update_doc(
            &ent_p_keep,
            HashMap::from([("materialized".to_string(), Value::boolean(true))]),
            None,
            None,
            None,
        )
        .await?;
    let summary_ref: DocumentRef = format!("{}/other/summary", ent_db.name).parse()?;
    let commit_err = ent_db
        .commit(
            vec![Write {
                operation: Some(write::Operation::Update(Document {
                    name: summary_ref.to_string(),
                    fields: HashMap::from([("ok".to_string(), Value::boolean(true))]),
                    ..Default::default()
                })),
                ..Default::default()
            }],
            Some(opt_txn),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(commit_err, GenericDatabaseError::Aborted(_)),
        "expected OptimisticWriteSkew Aborted after phantom ancestor materialization, got \
         {commit_err:?}"
    );

    // 3. Zero-subcollection database: expired and rolled-back `Transaction(id)` are rejected
    //    upfront instead of returning `Ok(vec![])`.
    let empty_db = fresh_database()?;
    let empty_users = CollectionRef::new(empty_db.name.clone(), "users");

    let rb_txn = start_rw_txn(&empty_db);
    empty_db.rollback(rb_txn).await?;
    let q_rb = QueryBuilder::from_collection(empty_users.clone())
        .consistency(ReadConsistency::Transaction(rb_txn))
        .build()?;
    assert!(matches!(
        q_rb.missing_docs(&empty_db).await,
        Err(GenericDatabaseError::InvalidArgument(_))
    ));

    let exp_ro = empty_db.new_txn(TransactionOptions::default()).await?;
    let exp_rw = start_rw_txn(&empty_db);
    let exp_rw_rb = start_rw_txn(&empty_db);
    tokio::time::advance(std::time::Duration::from_secs(61)).await;
    empty_db.rollback(exp_rw_rb).await?;

    for expired_txn in [exp_ro, exp_rw, exp_rw_rb] {
        let q_exp = QueryBuilder::from_collection(empty_users.clone())
            .consistency(ReadConsistency::Transaction(expired_txn))
            .build()?;
        assert!(
            matches!(
                q_exp.missing_docs(&empty_db).await,
                Err(GenericDatabaseError::Aborted(_))
            ),
            "expected Aborted for expired transaction with zero subcollections"
        );
    }

    Ok(())
}

#[gtest]
fn require_existing_fields_filters_missing_fields_and_preserves_explicit_nulls_in_prefilters()
-> Result<()> {
    use std::collections::HashMap;

    use crate::document::StoredDocumentVersion;

    let root: RootRef = "projects/p/databases/(default)".parse()?;
    let col = CollectionRef::new(root, "items");
    let make_doc = |id: &str, fields: HashMap<String, Value>| StoredDocumentVersion {
        name: crate::reference::DocumentRef::new(col.clone(), id),
        create_time: Default::default(),
        update_time: Default::default(),
        fields,
    };

    let mut q = QueryBuilder::from_collection(col.clone()).build()?;
    q.require_existing_fields(vec![
        "b".parse()?,
        "a".parse()?,
        "a".parse()?,
        "nested.x".parse()?,
    ]);

    let has_both_null = make_doc(
        "d1",
        HashMap::from([
            ("a".to_string(), Value::null()),
            ("b".to_string(), Value::integer(1)),
            (
                "nested".to_string(),
                Value::map(HashMap::from([("x".to_string(), Value::null())])),
            ),
        ]),
    );
    let missing_b = make_doc(
        "d2",
        HashMap::from([
            ("a".to_string(), Value::integer(1)),
            (
                "nested".to_string(),
                Value::map(HashMap::from([("x".to_string(), Value::integer(2))])),
            ),
        ]),
    );
    let non_map_nested = make_doc(
        "d3",
        HashMap::from([
            ("a".to_string(), Value::integer(1)),
            ("b".to_string(), Value::integer(2)),
            ("nested".to_string(), Value::integer(42)),
        ]),
    );

    assert!(q.matches_prefilters(&has_both_null));
    assert!(!q.matches_prefilters(&missing_b));
    assert!(!q.matches_prefilters(&non_map_nested));
    Ok(())
}

#[gtest]
#[tokio::test]
async fn standard_find_nearest_handles_non_finite_zero_norm_and_arc_sharing() -> Result<()> {
    use googleapis::google::{
        firestore::v1::{
            StructuredQuery,
            structured_query::{
                self, FieldReference as ProtoFieldRef,
                find_nearest::DistanceMeasure as ProtoMeasure,
            },
            value::ValueType,
        },
        protobuf::Int32Value,
    };

    let database = fresh_database()?;
    let col = "fn-std-edge";
    let col_ref = CollectionRef::new(database.name.clone(), col);

    // 1. Standard Edition omits `[0.0, f64::INFINITY]` and `[f64::INFINITY, 1.0]` without returning
    //    InvalidArgument.
    insert_docs(&database, col, ["inf", "inf_same", "ok"], |id| match id {
        "inf" => [("emb", Value::vector([0.0, f64::INFINITY]))],
        "inf_same" => [("emb", Value::vector([f64::INFINITY, 1.0]))],
        _ => [("emb", Value::vector([1.0, 0.0]))],
    })?;

    let mut cos_q = QueryBuilder::from_collection(col_ref.clone())
        .find_nearest(FindNearest::new(
            "emb".parse()?,
            vec![1.0, 0.0],
            DistanceMeasure::Cosine,
            5,
        ))
        .build()?;
    let (_, matches) = assert_ready_ok!(spawn(cos_q.once(&database)).poll_until_idle());
    assert_eq!(
        matches
            .iter()
            .map(|m| m.version.name.document_id.as_str())
            .collect_vec(),
        vec!["document-ok"]
    );

    // Standard Euclidean and DotProduct with `+Infinity` query omit non-finite candidates
    // (including `inf_same` which would produce `NaN` in Euclidean if not skipped).
    let mut euc_inf_q = QueryBuilder::from_collection(col_ref.clone())
        .find_nearest(
            FindNearest::new(
                "emb".parse()?,
                vec![f64::INFINITY, 1.0],
                DistanceMeasure::Euclidean,
                5,
            )
            .distance_threshold(f64::INFINITY),
        )
        .build()?;
    let (_, euc_m) = assert_ready_ok!(spawn(euc_inf_q.once(&database)).poll_until_idle());
    assert_eq!(
        euc_m
            .iter()
            .map(|item| item.version.name.document_id.as_str())
            .collect_vec(),
        vec!["document-ok"]
    );

    let mut dot_inf_q = QueryBuilder::from_collection(col_ref.clone())
        .find_nearest(FindNearest::new(
            "emb".parse()?,
            vec![f64::INFINITY, 1.0],
            DistanceMeasure::DotProduct,
            5,
        ))
        .build()?;
    let (_, dot_m) = assert_ready_ok!(spawn(dot_inf_q.once(&database)).poll_until_idle());
    assert_eq!(
        dot_m
            .iter()
            .map(|item| item.version.name.document_id.as_str())
            .collect_vec(),
        vec!["document-ok"]
    );

    // 2. Standard Cosine rejects `[0.0, 0.0]` and underflowing `[1e-200, 0.0]` candidates with
    //    FailedPrecondition.
    for (sub_col, bad_vec) in [
        ("fn-std-zero", [0.0, 0.0]),
        ("fn-std-underflow", [1e-200, 0.0]),
    ] {
        insert_docs(&database, sub_col, ["bad"], |_| {
            [("emb", Value::vector(bad_vec))]
        })?;
        let mut q =
            QueryBuilder::from_collection(CollectionRef::new(database.name.clone(), sub_col))
                .find_nearest(FindNearest::new(
                    "emb".parse()?,
                    vec![1.0, 0.0],
                    DistanceMeasure::Cosine,
                    5,
                ))
                .build()?;
        let res = assert_ready!(spawn(q.once(&database)).poll_until_idle());
        assert_that!(
            res,
            err(eq(&GenericDatabaseError::failed_precondition(
                "Cannot compute cosine distance against a vector with a magnitude of zero."
            )))
        );
    }

    // 3. Query::clone shares `FindNearest.query_vector` via `Arc::ptr_eq`, and
    //    `Query::from_structured` shares the decoded query vector's `Arc`.
    let cloned_cos = cos_q.clone();
    assert!(Arc::ptr_eq(
        &cos_q.find_nearest.as_ref().unwrap().query_vector,
        &cloned_cos.find_nearest.as_ref().unwrap().query_vector
    ));

    let query_vec_val = Value::vector([1.0, 2.0, 3.0]);
    let Some(ValueType::MapValue(map)) = query_vec_val.value_type.as_ref() else {
        panic!("expected MapValue");
    };
    let expected_arc = Arc::clone(map.as_vector_arc().unwrap());
    let structured_q = Query::from_structured(
        database.name.clone().into(),
        StructuredQuery {
            from: vec![CollectionSelector {
                collection_id:   col.to_string(),
                all_descendants: false,
            }],
            find_nearest: Some(structured_query::FindNearest {
                vector_field: Some(ProtoFieldRef {
                    field_path: "emb".to_string(),
                }),
                query_vector: Some(query_vec_val),
                distance_measure: ProtoMeasure::Cosine as i32,
                limit: Some(Int32Value { value: 3 }),
                distance_result_field: String::new(),
                distance_threshold: None,
            }),
            ..Default::default()
        },
        ReadConsistency::Default,
        false,
    )?;
    let structured_clone = structured_q.clone();
    assert!(Arc::ptr_eq(
        &expected_arc,
        &structured_q.find_nearest.as_ref().unwrap().query_vector
    ));
    assert!(Arc::ptr_eq(
        &structured_q.find_nearest.as_ref().unwrap().query_vector,
        &structured_clone.find_nearest.as_ref().unwrap().query_vector
    ));

    Ok(())
}

async fn seed_collection_doc(db: &Arc<FirestoreDatabase>, col: &str, val: Value) -> Result<()> {
    let doc_ref: crate::database::DocumentRef = format!("{}/{col}/document-1", db.name).parse()?;
    db.update_doc(
        &doc_ref,
        std::collections::HashMap::from([("v".to_string(), val)]),
        None,
        None,
        None,
    )
    .await?;
    Ok(())
}

#[gtest]
#[tokio::test]
async fn applicable_collections_direct_lookup_and_edge_cases() -> Result<()> {
    use crate::{database::DocumentRef, reference::Ref};

    let db = fresh_database()?;

    // Seed 120 unrelated collections to verify direct O(1) lookup does not scan or pollute
    // `collection_cache`.
    for i in 0..120 {
        seed_collection_doc(&db, &format!("extra-{i}"), Value::integer(i)).await?;
    }

    // Seed target top-level, sibling subcollections, nested subcollections, prefix collisions,
    // stack/heap boundary paths (255, 256, 257 bytes), and multi-byte UTF-8 paths.
    let long_255_doc = "d".repeat(255 - "long/".len() - "/sub".len());
    let long_256_doc = "e".repeat(256 - "long/".len() - "/sub".len());
    let long_257_doc = "f".repeat(257 - "long/".len() - "/sub".len());
    let long_255_col = format!("long/{long_255_doc}/sub");
    let long_256_col = format!("long/{long_256_doc}/sub");
    let long_257_col = format!("long/{long_257_doc}/sub");
    assert_eq!(long_255_col.len(), 255);
    assert_eq!(long_256_col.len(), 256);
    assert_eq!(long_257_col.len(), 257);

    let utf8_col = "üser/日本語/örders";
    let seeded_cols = [
        "target",
        "orders",
        "users/u1/orders",
        "users/u2/orders",
        "users/u1/orders/o1/items",
        "users/u1/orders2",
        "users/u12/orders",
        "users/u1/sub/d1/orders",
        "orgs/acme/users/u1/orders",
        long_255_col.as_str(),
        long_256_col.as_str(),
        long_257_col.as_str(),
        utf8_col,
    ];
    for col in seeded_cols {
        seed_collection_doc(&db, col, Value::string(col)).await?;
    }
    let total_collections = db.get_all_collections().await.len();
    assert_eq!(total_collections, 120 + seeded_cols.len());

    // 1. Single top-level collection lookup among 120+ collections leaves `collection_cache`
    //    unpolluted by unrelated collections.
    let mut top_q =
        QueryBuilder::from_collection(CollectionRef::new(db.name.clone(), "target")).build()?;
    let matched = top_q.applicable_collections(&db).await;
    assert_eq!(
        matched
            .iter()
            .map(|c| c.name.collection_id.as_str())
            .collect_vec(),
        vec!["target"]
    );
    assert!(top_q.collection_cache.is_empty());
    let (_, docs) = top_q.once(&db).await?;
    assert_eq!(docs.len(), 1);
    assert_eq!(
        docs[0].version.name.collection_ref.collection_id.as_str(),
        "target"
    );
    assert_eq!(top_q.collection_cache.len(), 1);

    // 2. Document-parent subcollection lookup matches only `users/u1/orders` (not root `orders`,
    //    `users/u2/orders`, `users/u12/orders`, `users/u1/orders2`, `users/u1/sub/d1/orders`, or
    //    `users/u1/orders/o1/items`).
    let u1_parent: Ref = format!("{}/users/u1", db.name).parse()?;
    let mut sub_q = QueryBuilder::from(
        u1_parent.clone(),
        vec![CollectionSelector {
            collection_id:   "orders".to_string(),
            all_descendants: false,
        }],
    )
    .build()?;
    let sub_matched = sub_q.applicable_collections(&db).await;
    assert_eq!(
        sub_matched
            .iter()
            .map(|c| c.name.collection_id.as_str())
            .collect_vec(),
        vec!["users/u1/orders"]
    );
    let (_, sub_docs) = sub_q.once(&db).await?;
    assert_eq!(sub_docs.len(), 1);
    assert_eq!(
        sub_docs[0]
            .version
            .name
            .collection_ref
            .collection_id
            .as_str(),
        "users/u1/orders"
    );

    // 3. Stack-buffer boundaries (255, 256), heap fallback (257), and multi-byte UTF-8 paths.
    for (parent_str, col_id, expected_col) in [
        (
            format!("{}/long/{long_255_doc}", db.name),
            "sub",
            long_255_col.as_str(),
        ),
        (
            format!("{}/long/{long_256_doc}", db.name),
            "sub",
            long_256_col.as_str(),
        ),
        (
            format!("{}/long/{long_257_doc}", db.name),
            "sub",
            long_257_col.as_str(),
        ),
        (format!("{}/üser/日本語", db.name), "örders", utf8_col),
    ] {
        let parent: Ref = parent_str.parse()?;
        let mut q = QueryBuilder::from(
            parent,
            vec![CollectionSelector {
                collection_id:   col_id.to_string(),
                all_descendants: false,
            }],
        )
        .build()?;
        let cols = q.applicable_collections(&db).await;
        assert_eq!(
            cols.iter()
                .map(|c| c.name.collection_id.as_str())
                .collect_vec(),
            vec![expected_col]
        );
    }

    // 4. Missing collections return empty and never lazily create collections in `db.collections`.
    let mut missing_root_q =
        QueryBuilder::from_collection(CollectionRef::new(db.name.clone(), "does-not-exist"))
            .build()?;
    assert!(missing_root_q.applicable_collections(&db).await.is_empty());
    let mut missing_sub_q = QueryBuilder::from(
        u1_parent.clone(),
        vec![CollectionSelector {
            collection_id:   "missing-sub".to_string(),
            all_descendants: false,
        }],
    )
    .build()?;
    assert!(missing_sub_q.applicable_collections(&db).await.is_empty());
    assert_eq!(db.get_all_collections().await.len(), total_collections);

    // 5. Empty `from` returns empty without scanning or populating `collection_cache`.
    let mut empty_from_q =
        QueryBuilder::from_collection(CollectionRef::new(db.name.clone(), "target")).build()?;
    empty_from_q.from.clear();
    assert!(empty_from_q.applicable_collections(&db).await.is_empty());
    assert!(empty_from_q.collection_cache.is_empty());

    // 6. Duplicate selectors in `from` return deduplicated collections and deduplicated query docs.
    let mut dup_q = QueryBuilder::from(
        db.name.clone().into(),
        vec![
            CollectionSelector {
                collection_id:   "target".to_string(),
                all_descendants: false,
            },
            CollectionSelector {
                collection_id:   "orders".to_string(),
                all_descendants: false,
            },
            CollectionSelector {
                collection_id:   "target".to_string(),
                all_descendants: false,
            },
        ],
    )
    .build()?;
    let dup_cols = dup_q.applicable_collections(&db).await;
    assert_eq!(
        dup_cols
            .iter()
            .map(|c| c.name.collection_id.as_str())
            .sorted()
            .collect_vec(),
        vec!["orders", "target"]
    );
    let (_, dup_docs) = dup_q.once(&db).await?;
    assert_eq!(dup_docs.len(), 2);

    // 7. Empty `collection_id` matches `includes_collection` semantics (`false` => none on valid
    //    collections; `true` => all collections under `parent`).
    let mut empty_id_exact = QueryBuilder::from(
        db.name.clone().into(),
        vec![CollectionSelector {
            collection_id:   String::new(),
            all_descendants: false,
        }],
    )
    .build()?;
    assert!(empty_id_exact.applicable_collections(&db).await.is_empty());

    let mut empty_id_sub_all = QueryBuilder::from(
        u1_parent.clone(),
        vec![CollectionSelector {
            collection_id:   String::new(),
            all_descendants: true,
        }],
    )
    .build()?;
    assert_eq!(
        empty_id_sub_all
            .applicable_collections(&db)
            .await
            .iter()
            .map(|c| c.name.collection_id.as_str())
            .sorted()
            .collect_vec(),
        vec![
            "users/u1/orders",
            "users/u1/orders/o1/items",
            "users/u1/orders2",
            "users/u1/sub/d1/orders",
        ]
    );

    // 8. `all_descendants: true` fallback matches nested subcollections across parents.
    let mut all_desc_q = QueryBuilder::from(
        db.name.clone().into(),
        vec![CollectionSelector {
            collection_id:   "orders".to_string(),
            all_descendants: true,
        }],
    )
    .build()?;
    assert_eq!(
        all_desc_q
            .applicable_collections(&db)
            .await
            .iter()
            .map(|c| c.name.collection_id.as_str())
            .sorted()
            .collect_vec(),
        vec![
            "orders",
            "orgs/acme/users/u1/orders",
            "users/u1/orders",
            "users/u1/sub/d1/orders",
            "users/u12/orders",
            "users/u2/orders",
        ]
    );

    // 9. Foreign database root returns empty for both direct and `all_descendants` queries without
    //    mutating `collection_cache`.
    let foreign_root: RootRef = "projects/other-project/databases/(default)".parse()?;
    for all_descendants in [false, true] {
        let mut foreign_q = QueryBuilder::from(
            foreign_root.clone().into(),
            vec![CollectionSelector {
                collection_id: "target".to_string(),
                all_descendants,
            }],
        )
        .build()?;
        assert!(foreign_q.applicable_collections(&db).await.is_empty());
        assert!(foreign_q.collection_cache.is_empty());
    }

    // Also verify foreign document parent returns empty.
    let foreign_doc: DocumentRef = format!("{foreign_root}/users/u1").parse()?;
    let mut foreign_doc_q = QueryBuilder::from(
        foreign_doc.into(),
        vec![CollectionSelector {
            collection_id:   "orders".to_string(),
            all_descendants: false,
        }],
    )
    .build()?;
    assert!(foreign_doc_q.applicable_collections(&db).await.is_empty());

    Ok(())
}

#[gtest]
#[tokio::test]
async fn applicable_collections_parity_with_includes_collection_filter() -> Result<()> {
    use std::collections::HashMap;

    use crate::{
        config::{DatabaseEdition, DatabaseSettings},
        database::collection::Collection,
        reference::Ref,
    };

    async fn assert_parity(db: &FirestoreDatabase, template: &Query) {
        let mut fast_q = template.clone();
        let mut ref_q = template.clone();

        let fast = fast_q.applicable_collections(db).await;
        let expected = db
            .collections
            .filter_values_cloned(|col| ref_q.includes_collection(&col.name))
            .await;

        let mut fast_names = fast.iter().map(|c| c.name.clone()).collect_vec();
        let mut expected_names = expected.iter().map(|c| c.name.clone()).collect_vec();
        fast_names.sort();
        expected_names.sort();

        // Check both exact set equality and absence of duplicate entries.
        let mut deduped = fast_names.clone();
        deduped.dedup();
        assert_eq!(
            fast_names.len(),
            deduped.len(),
            "duplicate collections returned for {template:?}"
        );
        assert_eq!(
            fast_names, expected_names,
            "parity mismatch for {template:?}"
        );
    }

    let db = fresh_database()?;
    for i in 0..105 {
        seed_collection_doc(&db, &format!("noise-{i}"), Value::integer(i)).await?;
    }
    let long_256_doc = "x".repeat(256 - "deep/".len() - "/leaf".len());
    let long_257_doc = "y".repeat(257 - "deep/".len() - "/leaf".len());
    let long_256_col = format!("deep/{long_256_doc}/leaf");
    let long_257_col = format!("deep/{long_257_doc}/leaf");
    for col in [
        "alpha",
        "beta",
        "orders",
        "users/u1/orders",
        "users/u2/orders",
        "users/u1/orders/o1/items",
        "users/u1/orders2",
        "users/u1/sub/d1/orders",
        "orgs/acme/users/u1/orders",
        long_256_col.as_str(),
        long_257_col.as_str(),
        "üser/日本語/örders",
    ] {
        seed_collection_doc(&db, col, Value::string(col)).await?;
    }

    let root_ref: Ref = db.name.clone().into();
    let u1_ref: Ref = format!("{}/users/u1", db.name).parse()?;
    let org_u1_ref: Ref = format!("{}/orgs/acme/users/u1", db.name).parse()?;
    let long_256_ref: Ref = format!("{}/deep/{long_256_doc}", db.name).parse()?;
    let long_257_ref: Ref = format!("{}/deep/{long_257_doc}", db.name).parse()?;
    let utf8_ref: Ref = format!("{}/üser/日本語", db.name).parse()?;
    let foreign_root: Ref = "projects/other/databases/(default)".parse()?;

    let sel = |id: &str, all_descendants: bool| CollectionSelector {
        collection_id: id.to_string(),
        all_descendants,
    };

    let cases: Vec<(Ref, Vec<CollectionSelector>)> = vec![
        (root_ref.clone(), vec![sel("alpha", false)]),
        (root_ref.clone(), vec![sel("missing", false)]),
        (
            root_ref.clone(),
            vec![sel("alpha", false), sel("beta", false)],
        ),
        (
            root_ref.clone(),
            vec![
                sel("alpha", false),
                sel("missing", false),
                sel("orders", false),
            ],
        ),
        (
            root_ref.clone(),
            vec![sel("alpha", false), sel("alpha", false)],
        ),
        (
            root_ref.clone(),
            vec![sel("alpha", false), sel("beta", false), sel("alpha", false)],
        ),
        (
            root_ref.clone(),
            vec![
                sel("alpha", false),
                sel("beta", false),
                sel("alpha", false),
                sel("missing-1", false),
                sel("orders", false),
                sel("beta", false),
                sel("missing-2", false),
                sel("noise-0", false),
            ],
        ),
        (
            root_ref.clone(),
            vec![
                sel("alpha", false),
                sel("beta", false),
                sel("orders", false),
                sel("alpha", false),
                sel("noise-0", false),
                sel("noise-1", false),
                sel("missing-1", false),
                sel("noise-2", false),
                sel("beta", false),
                sel("noise-3", false),
            ],
        ),
        (root_ref.clone(), vec![sel("", false)]),
        (root_ref.clone(), vec![sel("", false), sel("alpha", false)]),
        (root_ref.clone(), vec![sel("", true)]),
        (root_ref.clone(), vec![sel("users/u1/orders", false)]),
        (root_ref.clone(), vec![sel("orders", true)]),
        (root_ref.clone(), vec![sel("missing", true)]),
        (
            root_ref.clone(),
            vec![sel("alpha", false), sel("orders", true)],
        ),
        (u1_ref.clone(), vec![sel("orders", false)]),
        (u1_ref.clone(), vec![sel("missing", false)]),
        (
            u1_ref.clone(),
            vec![sel("orders", false), sel("orders", false)],
        ),
        (
            u1_ref.clone(),
            vec![sel("orders", false), sel("orders2", false)],
        ),
        (u1_ref.clone(), vec![sel("", false)]),
        (u1_ref.clone(), vec![sel("", true)]),
        (u1_ref.clone(), vec![sel("sub/d1/orders", false)]),
        (u1_ref.clone(), vec![sel("orders", true)]),
        (
            u1_ref.clone(),
            vec![sel("orders2", false), sel("orders", true)],
        ),
        (org_u1_ref, vec![sel("orders", false)]),
        (long_256_ref, vec![sel("leaf", false)]),
        (long_257_ref, vec![sel("leaf", false)]),
        (utf8_ref, vec![sel("örders", false)]),
        (foreign_root.clone(), vec![sel("alpha", false)]),
        (foreign_root, vec![sel("orders", true)]),
    ];

    for (parent, from) in cases {
        let query = QueryBuilder::from(parent, from).build()?;
        assert_parity(&db, &query).await;
    }

    // Empty `from` parity (mutated after validation).
    let mut empty_from = QueryBuilder::from(root_ref.clone(), vec![sel("alpha", false)]).build()?;
    empty_from.from.clear();
    assert_parity(&db, &empty_from).await;

    // `Ref::Collection` parent parity (mutated after validation).
    let mut col_parent_exact =
        QueryBuilder::from(root_ref.clone(), vec![sel("u1/orders", false)]).build()?;
    col_parent_exact.parent = Ref::Collection(CollectionRef::new(db.name.clone(), "users"));
    assert_parity(&db, &col_parent_exact).await;

    let mut col_parent_desc = QueryBuilder::from(root_ref, vec![sel("orders", true)]).build()?;
    col_parent_desc.parent = Ref::Collection(CollectionRef::new(db.name.clone(), "users"));
    assert_parity(&db, &col_parent_desc).await;

    // Synthetic empty-`collection_id` and trailing-slash collection keys parity.
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let synth_root: RootRef = "projects/p/databases/synth".parse()?;
    let synth_cols: HashMap<Box<str>, Arc<Collection>> = HashMap::from([
        (
            Box::from(""),
            Arc::new(Collection::new(CollectionRef::new(synth_root.clone(), ""))),
        ),
        (
            Box::from("users/u1/"),
            Arc::new(Collection::new(CollectionRef::new(
                synth_root.clone(),
                "users/u1/",
            ))),
        ),
    ]);
    let synth_db = FirestoreDatabase::new_with_config_and_collections(
        project,
        synth_root.clone(),
        DatabaseSettings::for_edition(DatabaseEdition::Standard),
        synth_cols,
    );
    let synth_root_q =
        QueryBuilder::from(synth_root.clone().into(), vec![sel("", false)]).build()?;
    assert_parity(&synth_db, &synth_root_q).await;
    let synth_doc_q = QueryBuilder::from(
        format!("{synth_root}/users/u1").parse()?,
        vec![sel("", false)],
    )
    .build()?;
    assert_parity(&synth_db, &synth_doc_q).await;

    Ok(())
}

#[gtest]
#[tokio::test]
async fn applicable_collections_multi_selector_dedup_and_small_db_fallback() -> Result<()> {
    use crate::{database::DocumentRef, reference::Ref};

    let sel = |id: &str| CollectionSelector {
        collection_id:   id.to_string(),
        all_descendants: false,
    };

    async fn assert_parity_sorted_ids(db: &FirestoreDatabase, template: &Query) -> Vec<String> {
        let mut fast_q = template.clone();
        let mut ref_q = template.clone();

        let fast = fast_q.applicable_collections(db).await;
        let expected = db
            .collections
            .filter_values_cloned(|col| ref_q.includes_collection(&col.name))
            .await;

        let mut fast_ids = fast
            .iter()
            .map(|c| c.name.collection_id.as_str().to_string())
            .collect_vec();
        let mut expected_ids = expected
            .iter()
            .map(|c| c.name.collection_id.as_str().to_string())
            .collect_vec();
        fast_ids.sort();
        expected_ids.sort();

        let mut deduped = fast_ids.clone();
        deduped.dedup();
        assert_eq!(
            fast_ids.len(),
            deduped.len(),
            "duplicate collections returned for {template:?}"
        );
        assert_eq!(fast_ids, expected_ids, "parity mismatch for {template:?}");
        fast_ids
    }

    // 1. Empty DB with many selectors (unique, duplicate, > 7 B, and > 256 B keys) under both root
    //    and document parents short-circuits without populating `collection_cache` or creating
    //    collections.
    let empty_db = fresh_database()?;
    let long_missing_id = "m".repeat(270);
    let many_selectors = (0..20)
        .map(|i| {
            if i == 19 {
                sel(&long_missing_id)
            } else {
                sel(&format!("missing-collection-{}", i % 7))
            }
        })
        .collect_vec();
    for parent in [
        Ref::from(empty_db.name.clone()),
        format!("{}/users/u1", empty_db.name).parse()?,
    ] {
        let mut q = QueryBuilder::from(parent, many_selectors.clone()).build()?;
        assert!(q.applicable_collections(&empty_db).await.is_empty());
        assert!(q.collection_cache.is_empty());
        assert_eq!(
            assert_parity_sorted_ids(&empty_db, &q).await,
            Vec::<String>::new()
        );
    }
    assert!(empty_db.get_all_collections().await.is_empty());

    // 2. `|from| > |collections|` fallback parity (root, subcollection document parent, foreign
    //    root/document parents, and defensive `Ref::Collection` parent, all with duplicate
    //    selectors).
    let small_db = fresh_database()?;
    for col in ["alpha", "users/u1/orders", "users/u1/items"] {
        seed_collection_doc(&small_db, col, Value::string(col)).await?;
    }
    assert_eq!(small_db.get_all_collections().await.len(), 3);

    let mut small_root_q = QueryBuilder::from(
        small_db.name.clone().into(),
        vec![
            sel("alpha"),
            sel("missing-long-name-1"),
            sel("alpha"),
            sel("missing-long-name-2"),
            sel("missing-long-name-3"),
        ],
    )
    .build()?;
    assert_eq!(
        assert_parity_sorted_ids(&small_db, &small_root_q).await,
        vec!["alpha"]
    );
    assert_eq!(small_root_q.once(&small_db).await?.1.len(), 1);

    let small_u1: Ref = format!("{}/users/u1", small_db.name).parse()?;
    let mut small_sub_q = QueryBuilder::from(
        small_u1,
        vec![
            sel("orders"),
            sel("items"),
            sel("orders"),
            sel("missing-subcollection"),
            sel("items"),
        ],
    )
    .build()?;
    assert_eq!(
        assert_parity_sorted_ids(&small_db, &small_sub_q).await,
        vec!["users/u1/items", "users/u1/orders"]
    );
    assert_eq!(small_sub_q.once(&small_db).await?.1.len(), 2);

    let foreign_root: RootRef = "projects/foreign/databases/(default)".parse()?;
    let foreign_doc: DocumentRef = format!("{foreign_root}/users/u1").parse()?;
    for foreign_parent in [Ref::from(foreign_root), Ref::from(foreign_doc)] {
        let mut foreign_q = QueryBuilder::from(
            foreign_parent,
            vec![
                sel("alpha"),
                sel("orders"),
                sel("items"),
                sel("alpha"),
                sel("missing"),
            ],
        )
        .build()?;
        assert!(foreign_q.applicable_collections(&small_db).await.is_empty());
        assert!(foreign_q.collection_cache.is_empty());
        assert!(
            assert_parity_sorted_ids(&small_db, &foreign_q)
                .await
                .is_empty()
        );
    }

    let mut small_col_parent_q = QueryBuilder::from(
        small_db.name.clone().into(),
        vec![
            sel("u1/orders"),
            sel("u1/items"),
            sel("u1/orders"),
            sel("u1/missing"),
            sel("u2/orders"),
        ],
    )
    .build()?;
    small_col_parent_q.parent = Ref::Collection(CollectionRef::new(small_db.name.clone(), "users"));
    assert_eq!(
        assert_parity_sorted_ids(&small_db, &small_col_parent_q).await,
        vec!["users/u1/items", "users/u1/orders"]
    );

    // 3. `<= 8` linear dedup and `> 8` HashSet dedup on the direct-lookup path (`|from| <= |cols|`)
    //    plus the exact `|from| == |cols|` vs `|from| > |cols|` boundary.
    let db = fresh_database()?;
    for i in 0..12 {
        seed_collection_doc(&db, &format!("root-col-{i:02}"), Value::integer(i)).await?;
    }
    for i in 0..11 {
        seed_collection_doc(&db, &format!("users/u1/sub-col-{i:02}"), Value::integer(i)).await?;
    }
    let long_257_doc = "z".repeat(257 - "long/".len() - "/leaf".len());
    let long_257_col = format!("long/{long_257_doc}/leaf");
    assert_eq!(long_257_col.len(), 257);
    seed_collection_doc(&db, &long_257_col, Value::integer(257)).await?;
    assert_eq!(db.get_all_collections().await.len(), 24);

    // 3a. Exactly 8 selectors (linear dedup branch) under root parent.
    let mut linear_root_q = QueryBuilder::from(
        db.name.clone().into(),
        vec![
            sel("root-col-00"),
            sel("root-col-01"),
            sel("root-col-00"),
            sel("missing-long-collection-a"),
            sel("root-col-02"),
            sel("root-col-01"),
            sel("missing-long-collection-b"),
            sel("root-col-03"),
        ],
    )
    .build()?;
    let linear_root_cols = linear_root_q.applicable_collections(&db).await;
    assert_eq!(linear_root_cols.len(), 4);
    assert!(linear_root_q.collection_cache.is_empty());
    assert_eq!(
        assert_parity_sorted_ids(&db, &linear_root_q).await,
        vec!["root-col-00", "root-col-01", "root-col-02", "root-col-03"]
    );
    assert_eq!(linear_root_q.once(&db).await?.1.len(), 4);

    // 3b. Exactly 8 selectors (linear dedup branch) under document parent.
    let u1_parent: Ref = format!("{}/users/u1", db.name).parse()?;
    let mut linear_sub_q = QueryBuilder::from(
        u1_parent.clone(),
        vec![
            sel("sub-col-00"),
            sel("sub-col-01"),
            sel("sub-col-00"),
            sel("missing-subcollection"),
            sel("sub-col-02"),
            sel("sub-col-01"),
            sel("sub-col-03"),
            sel("sub-col-02"),
        ],
    )
    .build()?;
    let linear_sub_cols = linear_sub_q.applicable_collections(&db).await;
    assert_eq!(linear_sub_cols.len(), 4);
    assert!(linear_sub_q.collection_cache.is_empty());
    assert_eq!(
        assert_parity_sorted_ids(&db, &linear_sub_q).await,
        vec![
            "users/u1/sub-col-00",
            "users/u1/sub-col-01",
            "users/u1/sub-col-02",
            "users/u1/sub-col-03",
        ]
    );
    assert_eq!(linear_sub_q.once(&db).await?.1.len(), 4);

    // 3c. Boundary 9 selectors (`> 8`, first HashSet dedup size) under root parent.
    let mut hash_9_q = QueryBuilder::from(
        db.name.clone().into(),
        vec![
            sel("root-col-00"),
            sel("root-col-01"),
            sel("root-col-02"),
            sel("root-col-00"),
            sel("missing-1"),
            sel("root-col-03"),
            sel("root-col-04"),
            sel("root-col-01"),
            sel("root-col-05"),
        ],
    )
    .build()?;
    let hash_9_cols = hash_9_q.applicable_collections(&db).await;
    assert_eq!(hash_9_cols.len(), 6);
    assert!(hash_9_q.collection_cache.is_empty());
    assert_eq!(
        assert_parity_sorted_ids(&db, &hash_9_q).await,
        vec![
            "root-col-00",
            "root-col-01",
            "root-col-02",
            "root-col-03",
            "root-col-04",
            "root-col-05",
        ]
    );
    assert_eq!(hash_9_q.once(&db).await?.1.len(), 6);

    // 3d. 12 selectors (`> 8` HashSet dedup) under root and document parents, including > 256 B
    // key.
    let mut hash_12_root_q = QueryBuilder::from(
        db.name.clone().into(),
        vec![
            sel("root-col-00"),
            sel("root-col-01"),
            sel("root-col-02"),
            sel("root-col-00"),
            sel(&long_257_col),
            sel(&long_257_col),
            sel(&long_missing_id),
            sel("root-col-04"),
            sel("root-col-05"),
            sel("root-col-04"),
            sel("missing-long-extra"),
            sel("root-col-06"),
        ],
    )
    .build()?;
    let hash_12_root_cols = hash_12_root_q.applicable_collections(&db).await;
    assert_eq!(hash_12_root_cols.len(), 7);
    assert!(hash_12_root_q.collection_cache.is_empty());
    let mut expected_hash_12_root = vec![
        long_257_col.clone(),
        "root-col-00".to_string(),
        "root-col-01".to_string(),
        "root-col-02".to_string(),
        "root-col-04".to_string(),
        "root-col-05".to_string(),
        "root-col-06".to_string(),
    ];
    expected_hash_12_root.sort();
    assert_eq!(
        assert_parity_sorted_ids(&db, &hash_12_root_q).await,
        expected_hash_12_root
    );
    assert_eq!(hash_12_root_q.once(&db).await?.1.len(), 7);

    let mut hash_12_sub_q = QueryBuilder::from(
        u1_parent,
        vec![
            sel("sub-col-00"),
            sel("sub-col-01"),
            sel("sub-col-02"),
            sel("sub-col-00"),
            sel("sub-col-03"),
            sel("missing-sub-1"),
            sel("sub-col-04"),
            sel("sub-col-05"),
            sel("sub-col-01"),
            sel("sub-col-06"),
            sel("missing-sub-2"),
            sel("sub-col-07"),
        ],
    )
    .build()?;
    let hash_12_sub_cols = hash_12_sub_q.applicable_collections(&db).await;
    assert_eq!(hash_12_sub_cols.len(), 8);
    assert!(hash_12_sub_q.collection_cache.is_empty());
    assert_eq!(
        assert_parity_sorted_ids(&db, &hash_12_sub_q).await,
        vec![
            "users/u1/sub-col-00",
            "users/u1/sub-col-01",
            "users/u1/sub-col-02",
            "users/u1/sub-col-03",
            "users/u1/sub-col-04",
            "users/u1/sub-col-05",
            "users/u1/sub-col-06",
            "users/u1/sub-col-07",
        ]
    );
    assert_eq!(hash_12_sub_q.once(&db).await?.1.len(), 8);

    // 3e. Exact boundary `|from| == |collections|` (24) uses the direct HashSet path
    // (`collection_cache` remains empty), while `|from| == |collections| + 1` (25) falls back to
    // scanning `map.values()` (populating `collection_cache`) with identical deduplicated results.
    let mut boundary_24_selectors = (0..12)
        .map(|i| sel(&format!("root-col-{i:02}")))
        .collect_vec();
    boundary_24_selectors.extend((0..6).map(|i| sel(&format!("root-col-{i:02}"))));
    boundary_24_selectors.extend((0..6).map(|i| sel(&format!("missing-boundary-{i}"))));
    assert_eq!(boundary_24_selectors.len(), 24);
    let mut eq_boundary_q =
        QueryBuilder::from(db.name.clone().into(), boundary_24_selectors.clone()).build()?;
    let eq_boundary_cols = eq_boundary_q.applicable_collections(&db).await;
    assert_eq!(eq_boundary_cols.len(), 12);
    assert!(eq_boundary_q.collection_cache.is_empty());
    let expected_12 = (0..12).map(|i| format!("root-col-{i:02}")).collect_vec();
    assert_eq!(
        assert_parity_sorted_ids(&db, &eq_boundary_q).await,
        expected_12
    );

    let mut boundary_25_selectors = boundary_24_selectors;
    boundary_25_selectors.push(sel("missing-boundary-extra"));
    assert_eq!(boundary_25_selectors.len(), 25);
    let mut gt_boundary_q =
        QueryBuilder::from(db.name.clone().into(), boundary_25_selectors).build()?;
    let gt_boundary_cols = gt_boundary_q.applicable_collections(&db).await;
    assert_eq!(gt_boundary_cols.len(), 12);
    assert_eq!(gt_boundary_q.collection_cache.len(), 24);
    assert_eq!(
        assert_parity_sorted_ids(&db, &gt_boundary_q).await,
        expected_12
    );

    Ok(())
}
