use std::{
    collections::HashMap,
    convert::Infallible,
    task::{Context, Poll},
};

use bytes::Bytes;
use googleapis::{
    VECTOR_MAP_TYPE_KEY, VECTOR_MAP_TYPE_SENTINEL, VECTOR_MAP_VALUE_KEY, fields,
    google::{
        firestore::v1::{
            CommitRequest, RunQueryRequest, Value, Write,
            firestore_client::FirestoreClient,
            structured_query::{
                CollectionSelector, FieldReference, find_nearest::DistanceMeasure as ProtoMeasure,
            },
        },
        protobuf::Int32Value,
    },
    val,
};
use googletest::prelude::*;
use http::Uri;
use prost::{
    Message as _,
    encoding::{WireType, encode_key, encode_varint, int32, string},
};
use tonic::Code;
use tower::Service;

use crate::harness::{
    builders::{
        WriteBatchSpec, doc_mask, doc_path, tf_append_missing, tf_increment, tf_remove_all,
        tf_server_timestamp, vec_val,
    },
    env::{DATABASE_ROOT, DOCUMENTS_ROOT, TestEnv},
    matchers::{assert_doc_wire_eq, assert_status_code},
    stream::collect_run_query,
};

fn raw_map(fields: HashMap<String, Value>) -> Value {
    Value::map(fields)
}

#[derive(Clone)]
struct InjectRawBody<S> {
    inner:  S,
    chunks: Vec<Bytes>,
}

impl<S> Service<http::Request<tonic::body::Body>> for InjectRawBody<S>
where
    S: Service<http::Request<tonic::body::Body>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<tonic::body::Body>) -> Self::Future {
        let (parts, _body) = req.into_parts();
        let body = tonic::body::Body::new(axum::body::Body::from_stream(tokio_stream::iter(
            self.chunks.clone().into_iter().map(Ok::<_, Infallible>),
        )));
        self.inner.call(http::Request::from_parts(parts, body))
    }
}

#[gtest]
#[tokio::test]
async fn write_mask_and_transform_validation_across_create_update_batch_write_and_commit() {
    let mut db = TestEnv::new().build_db();

    // 1. Valid vectors: 1D, 2048D, -0.0 bit preservation, +/-Infinity, VectorValue inside
    //    ArrayValue, and 4-underscore `"____"` field name.
    let neg_zero_and_inf = vec_val([-0.0, f64::NEG_INFINITY, f64::INFINITY]);
    let max_dim_vec = vec_val((0..2048).map(|i| i as f64));
    let nested_in_array = Value::array(vec![vec_val([1.0, 2.0]), vec_val([3.0, 4.0])]);

    let created = db
        .create(
            "valid/v1",
            fields!({
                "____": "allowed",
                "one_d": vec_val([42.0]),
                "max_d": max_dim_vec.clone(),
                "special": neg_zero_and_inf.clone(),
                "vec_arr": nested_in_array.clone(),
            }),
        )
        .await
        .expect("valid vector document must create cleanly");

    assert_doc_wire_eq(
        &created,
        "valid/v1",
        &fields!({
            "____": "allowed",
            "one_d": vec_val([42.0]),
            "max_d": max_dim_vec,
            "special": neg_zero_and_inf,
            "vec_arr": nested_in_array,
        }),
    );

    let fetched = db.get("valid/v1").await.unwrap();
    let special_coords = fetched.fields["special"]
        .as_vector_f64()
        .expect("valid vector");
    expect_eq!(special_coords[0].to_bits(), (-0.0_f64).to_bits());
    expect_eq!(special_coords[1], f64::NEG_INFINITY);
    expect_eq!(special_coords[2], f64::INFINITY);

    // 2. Atomic subpath overwrite (`embedding.nested = "replaced"`) replaces the vector atomically
    //    rather than mutating `__type__` or `value`.
    db.put("valid/subpath", fields!({ "emb": vec_val([1.0, 2.0]) }))
        .await
        .unwrap();
    let updated = db
        .update(
            "valid/subpath",
            fields!({ "emb": { "nested": "replaced" } }),
            Some(doc_mask(["emb.nested"])),
            None,
            None,
        )
        .await
        .unwrap();
    assert_doc_wire_eq(
        &updated,
        "valid/subpath",
        &fields!({ "emb": { "nested": "replaced" } }),
    );

    // 3. Invalid vector payloads rejected with InvalidArgument across CreateDocument &
    //    UpdateDocument.
    let invalid_vectors: Vec<(&str, Value)> = vec![
        (
            "0D",
            raw_map(HashMap::from([
                (
                    VECTOR_MAP_TYPE_KEY.to_string(),
                    Value::string(VECTOR_MAP_TYPE_SENTINEL),
                ),
                (VECTOR_MAP_VALUE_KEY.to_string(), Value::array(vec![])),
            ])),
        ),
        (
            "2049D",
            raw_map(HashMap::from([
                (
                    VECTOR_MAP_TYPE_KEY.to_string(),
                    Value::string(VECTOR_MAP_TYPE_SENTINEL),
                ),
                (
                    VECTOR_MAP_VALUE_KEY.to_string(),
                    Value::array((0..2049).map(|i| Value::double(i as f64)).collect()),
                ),
            ])),
        ),
        ("NaN", vec_val([1.0, f64::NAN])),
        (
            "non_double",
            raw_map(HashMap::from([
                (
                    VECTOR_MAP_TYPE_KEY.to_string(),
                    Value::string(VECTOR_MAP_TYPE_SENTINEL),
                ),
                (
                    VECTOR_MAP_VALUE_KEY.to_string(),
                    Value::array(vec![Value::integer(1)]),
                ),
            ])),
        ),
        (
            "missing_value",
            raw_map(HashMap::from([(
                VECTOR_MAP_TYPE_KEY.to_string(),
                Value::string(VECTOR_MAP_TYPE_SENTINEL),
            )])),
        ),
        (
            "non_array_value",
            raw_map(HashMap::from([
                (
                    VECTOR_MAP_TYPE_KEY.to_string(),
                    Value::string(VECTOR_MAP_TYPE_SENTINEL),
                ),
                (VECTOR_MAP_VALUE_KEY.to_string(), Value::string("bad")),
            ])),
        ),
        (
            "extraneous_key",
            raw_map(HashMap::from([
                (
                    VECTOR_MAP_TYPE_KEY.to_string(),
                    Value::string(VECTOR_MAP_TYPE_SENTINEL),
                ),
                (
                    VECTOR_MAP_VALUE_KEY.to_string(),
                    Value::array(vec![Value::double(1.0)]),
                ),
                ("extra".to_string(), Value::integer(1)),
            ])),
        ),
    ];

    for (label, bad_vec) in &invalid_vectors {
        let create_res = db
            .create(
                &format!("bad/{label}_create"),
                HashMap::from([("v".to_string(), bad_vec.clone())]),
            )
            .await;
        assert_status_code(create_res, Code::InvalidArgument);

        let put_res = db
            .put(
                &format!("bad/{label}_put"),
                HashMap::from([("v".to_string(), bad_vec.clone())]),
            )
            .await;
        assert_status_code(put_res, Code::InvalidArgument);
    }

    // Top-level `__type__: "__vector__"` directly on Document.fields is rejected (reserved key).
    let top_level_sentinel = HashMap::from([
        (
            VECTOR_MAP_TYPE_KEY.to_string(),
            Value::string(VECTOR_MAP_TYPE_SENTINEL),
        ),
        (
            VECTOR_MAP_VALUE_KEY.to_string(),
            Value::array(vec![Value::double(1.0)]),
        ),
    ]);
    assert_status_code(
        db.create("bad/top_sentinel", top_level_sentinel.clone())
            .await,
        Code::InvalidArgument,
    );
    assert_status_code(
        db.put("bad/top_sentinel", top_level_sentinel).await,
        Code::InvalidArgument,
    );

    // 4. Empty and reserved keys, masks, and transforms rejected with InvalidArgument.
    for bad_key in ["", "__custom__", "__name__"] {
        let fields = HashMap::from([(bad_key.to_string(), val!(1i64))]);
        assert_status_code(
            db.create("bad/key_create", fields.clone()).await,
            Code::InvalidArgument,
        );
        assert_status_code(db.put("bad/key_put", fields).await, Code::InvalidArgument);
    }

    for bad_path in ["", "__name__", "`__name__`", "emb.__type__", "__custom__"] {
        assert_status_code(
            db.update(
                "bad/mask",
                fields!({ "ok": 1i64 }),
                Some(doc_mask([bad_path])),
                None,
                None,
            )
            .await,
            Code::InvalidArgument,
        );
        assert_status_code(
            db.commit_writes(WriteBatchSpec::new().update_with(
                "bad/tf",
                fields!({}),
                Some(vec![]),
                vec![tf_server_timestamp(bad_path)],
                None,
            ))
            .await,
            Code::InvalidArgument,
        );
    }

    // Transform operands: invalid vector and nested array rejected on AppendMissing / RemoveAll /
    // Increment.
    assert_status_code(
        db.commit_writes(WriteBatchSpec::new().update_with(
            "bad/tf_op1",
            fields!({}),
            Some(vec![]),
            vec![tf_append_missing("arr", vec![vec_val([f64::NAN])])],
            None,
        ))
        .await,
        Code::InvalidArgument,
    );
    assert_status_code(
        db.commit_writes(WriteBatchSpec::new().update_with(
            "bad/tf_op2",
            fields!({}),
            Some(vec![]),
            vec![tf_remove_all("arr", vec![val!([1i64])])],
            None,
        ))
        .await,
        Code::InvalidArgument,
    );
    assert_status_code(
        db.commit_writes(WriteBatchSpec::new().update_with(
            "bad/tf_op3",
            fields!({}),
            Some(vec![]),
            vec![tf_increment("n", vec_val([f64::NAN]))],
            None,
        ))
        .await,
        Code::InvalidArgument,
    );

    // 5. Atomic Commit: a bad second write aborts the whole commit without persisting write 1.
    assert_status_code(
        db.commit_writes(
            WriteBatchSpec::new()
                .put("atomic/first", fields!({ "ok": true }))
                .update_with(
                    "atomic/second",
                    fields!({ "ok": true }),
                    Some(vec!["`__name__`"]),
                    vec![],
                    None,
                ),
        )
        .await,
        Code::InvalidArgument,
    );
    assert_status_code(db.get("atomic/first").await, Code::NotFound);

    // 6. Structural validation failures (`NaN` vector, reserved mask, `operation: None`) fail at
    //    top level in both `BatchWrite` and `Commit` without mutating sibling `batch/ok`.
    assert_status_code(
        db.batch_write(
            WriteBatchSpec::new()
                .put("batch/ok", fields!({ "v": vec_val([1.0, 2.0]) }))
                .put("batch/bad_vec", fields!({ "v": vec_val([f64::NAN]) })),
        )
        .await,
        Code::InvalidArgument,
    );
    assert_status_code(
        db.batch_write(
            WriteBatchSpec::new()
                .put("batch/ok", fields!({ "v": vec_val([1.0, 2.0]) }))
                .update_with(
                    "batch/bad_mask",
                    fields!({ "x": 1i64 }),
                    Some(vec!["emb.__type__"]),
                    vec![],
                    None,
                ),
        )
        .await,
        Code::InvalidArgument,
    );
    assert_status_code(
        db.batch_write(
            WriteBatchSpec::new()
                .put("batch/ok", fields!({ "v": vec_val([1.0, 2.0]) }))
                .raw(Write {
                    update_mask: None,
                    update_transforms: vec![],
                    current_document: None,
                    operation: None,
                }),
        )
        .await,
        Code::Unimplemented,
    );
    assert_status_code(db.get("batch/ok").await, Code::NotFound);

    assert_status_code(
        db.commit_writes(WriteBatchSpec::new().raw(Write {
            update_mask: None,
            update_transforms: vec![],
            current_document: None,
            operation: None,
        }))
        .await,
        Code::Unimplemented,
    );
}

#[gtest]
#[tokio::test]
async fn chunked_grpc_order2_commit_and_run_query_preserve_1536d_vectors_and_neg_zero() {
    fn encode_len_delimited(tag: u32, payload: &[u8], buf: &mut Vec<u8>) {
        encode_key(tag, WireType::LengthDelimited, buf);
        encode_varint(payload.len() as u64, buf);
        buf.extend_from_slice(payload);
    }

    fn encode_map_entry_bytes(tag: u32, key: &str, value_bytes: &[u8], buf: &mut Vec<u8>) {
        let key_str = key.to_string();
        let entry_len = string::encoded_len(1, &key_str)
            + prost::encoding::key_len(2)
            + prost::encoding::encoded_len_varint(value_bytes.len() as u64)
            + value_bytes.len();
        encode_key(tag, WireType::LengthDelimited, buf);
        encode_varint(entry_len as u64, buf);
        string::encode(1, &key_str, buf);
        encode_len_delimited(2, value_bytes, buf);
    }

    fn encode_order2_vector_value(coords: &[f64]) -> Vec<u8> {
        let mut map_bytes = Vec::new();
        let array_val = Value::array(coords.iter().copied().map(Value::double).collect());
        encode_map_entry_bytes(
            1,
            VECTOR_MAP_VALUE_KEY,
            &array_val.encode_to_vec(),
            &mut map_bytes,
        );
        encode_map_entry_bytes(
            1,
            VECTOR_MAP_TYPE_KEY,
            &Value::string(VECTOR_MAP_TYPE_SENTINEL).encode_to_vec(),
            &mut map_bytes,
        );
        let value_pos = map_bytes
            .windows(VECTOR_MAP_VALUE_KEY.len())
            .position(|w| w == VECTOR_MAP_VALUE_KEY.as_bytes())
            .expect("value key in Order-2 map");
        let type_pos = map_bytes
            .windows(VECTOR_MAP_TYPE_KEY.len())
            .position(|w| w == VECTOR_MAP_TYPE_KEY.as_bytes())
            .expect("__type__ key in Order-2 map");
        assert!(
            value_pos < type_pos,
            "expected Order-2 payload (value before __type__)"
        );
        assert!(
            map_bytes.len() > 16 * 1024,
            "1,536D vector must exceed 16 KiB frame size"
        );

        let mut value_bytes = Vec::new();
        encode_len_delimited(6, &map_bytes, &mut value_bytes);
        value_bytes
    }

    fn grpc_frame_chunks(proto_payload: &[u8], max_chunk_bytes: usize) -> Vec<Bytes> {
        let mut frame = Vec::with_capacity(5 + proto_payload.len());
        frame.push(0u8);
        frame.extend_from_slice(&(proto_payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(proto_payload);

        let chunks: Vec<Bytes> = frame
            .chunks(max_chunk_bytes)
            .map(Bytes::copy_from_slice)
            .collect();
        assert!(chunks.len() >= 2, "expected multi-chunk split");
        assert!(chunks.iter().all(|c| !c.is_empty() && c.len() <= 16 * 1024));
        chunks
    }

    let mut db = TestEnv::new().build_db();
    let coords: Vec<f64> = (0..1536)
        .map(|i| if i == 0 { -0.0 } else { (i as f64) * 0.25 })
        .collect();
    let other_coords = vec![1.0_f64; 1536];
    db.put(
        "order2/d2",
        fields!({ "emb": vec_val(other_coords.clone()), "tag": "second" }),
    )
    .await
    .unwrap();

    let order2_vec_bytes = encode_order2_vector_value(&coords);

    // 1. Unary `Commit` with Order-2 1,536D vector split across `<= 16 KiB` chunks.
    let mut doc_bytes = Vec::new();
    string::encode(1, &doc_path("order2/d1"), &mut doc_bytes);
    encode_map_entry_bytes(2, "emb", &order2_vec_bytes, &mut doc_bytes);
    encode_map_entry_bytes(
        2,
        "tag",
        &Value::string("first").encode_to_vec(),
        &mut doc_bytes,
    );

    let mut write_bytes = Vec::new();
    encode_len_delimited(1, &doc_bytes, &mut write_bytes);

    let mut commit_req_bytes = Vec::new();
    string::encode(1, &DATABASE_ROOT.to_string(), &mut commit_req_bytes);
    encode_len_delimited(2, &write_bytes, &mut commit_req_bytes);

    let commit_svc = InjectRawBody {
        inner:  emulator_grpc::service(db.project()),
        chunks: grpc_frame_chunks(&commit_req_bytes, 8 * 1024),
    };
    let mut commit_client =
        FirestoreClient::with_origin(commit_svc, Uri::from_static("http://localhost"));
    let commit_resp = commit_client
        .commit(CommitRequest::default())
        .await
        .expect("chunked Order-2 Commit succeeds")
        .into_inner();
    expect_eq!(commit_resp.write_results.len(), 1);

    let fetched = db
        .get("order2/d1")
        .await
        .expect("get Order-2 committed doc");
    let expected_d1_fields = fields!({ "emb": vec_val(coords.clone()), "tag": "first" });
    assert_doc_wire_eq(&fetched, "order2/d1", &expected_d1_fields);
    let got_coords = fetched.fields["emb"]
        .as_vector_f64()
        .expect("compacted vector");
    expect_eq!(got_coords.len(), 1536);
    expect_eq!(got_coords[0].to_bits(), (-0.0_f64).to_bits());

    // 2. `RunQuery` with Order-2 1,536D query vector split across `<= 16 KiB` chunks.
    let mut fn_bytes = Vec::new();
    encode_len_delimited(
        1,
        &FieldReference {
            field_path: "emb".to_string(),
        }
        .encode_to_vec(),
        &mut fn_bytes,
    );
    encode_len_delimited(2, &order2_vec_bytes, &mut fn_bytes);
    int32::encode(3, &(ProtoMeasure::Euclidean as i32), &mut fn_bytes);
    encode_len_delimited(4, &Int32Value { value: 2 }.encode_to_vec(), &mut fn_bytes);
    string::encode(5, &"dist".to_string(), &mut fn_bytes);

    let mut sq_bytes = Vec::new();
    encode_len_delimited(
        2,
        &CollectionSelector {
            collection_id:   "order2".to_string(),
            all_descendants: false,
        }
        .encode_to_vec(),
        &mut sq_bytes,
    );
    encode_len_delimited(9, &fn_bytes, &mut sq_bytes);

    let mut run_query_bytes = Vec::new();
    string::encode(1, &DOCUMENTS_ROOT.to_string(), &mut run_query_bytes);
    encode_len_delimited(2, &sq_bytes, &mut run_query_bytes);

    let query_svc = InjectRawBody {
        inner:  emulator_grpc::service(db.project()),
        chunks: grpc_frame_chunks(&run_query_bytes, 8 * 1024),
    };
    let mut query_client =
        FirestoreClient::with_origin(query_svc, Uri::from_static("http://localhost"));
    let query_stream = query_client
        .run_query(RunQueryRequest::default())
        .await
        .expect("chunked Order-2 RunQuery succeeds")
        .into_inner();
    let output = collect_run_query(query_stream)
        .await
        .expect("collect RunQuery stream");
    expect_eq!(output.documents.len(), 2);
    expect_eq!(output.documents[0].name, doc_path("order2/d1"));
    expect_eq!(output.documents[0].fields["dist"].as_double(), Some(0.0));
    let ret_coords = output.documents[0].fields["emb"]
        .as_vector_f64()
        .expect("returned vector compacted");
    expect_eq!(ret_coords[0].to_bits(), (-0.0_f64).to_bits());
    assert_doc_wire_eq(
        &output.documents[0],
        "order2/d1",
        &fields!({ "emb": vec_val(coords), "tag": "first", "dist": 0.0_f64 }),
    );
    expect_eq!(output.documents[1].name, doc_path("order2/d2"));
}
