use std::collections::HashMap;

use bytes::Bytes;
use emulator_database::reference::{CollectionRef, DocumentRef, RootRef};
use googleapis::{
    doc, fields,
    google::{
        firestore::v1::{
            BeginTransactionRequest, CommitRequest, Document, DocumentMask, ExecutePipelineRequest,
            GetDocumentRequest, ListenRequest, Pipeline, RunAggregationQueryRequest,
            RunQueryRequest, StructuredAggregationQuery, StructuredPipeline, StructuredQuery,
            TransactionOptions, Value, Write, execute_pipeline_request, get_document_request,
            listen_request,
            pipeline::Stage,
            run_aggregation_query_request, run_query_request,
            structured_aggregation_query::{self, Aggregation, aggregation},
            structured_query::{
                self, CollectionSelector, CompositeFilter, Direction, FieldFilter, FieldReference,
                Filter, FindNearest, Order, Projection, composite_filter, field_filter,
                filter::FilterType,
            },
            target::{self, DocumentsTarget, QueryTarget, query_target},
            transaction_options::{self, ReadWrite},
            value::ValueType,
            write,
        },
        protobuf::{Int32Value, Timestamp},
    },
};

use crate::{
    catalog::ScaleMode,
    wire::{RawRequest, encode_grpc_frame},
};

/// Fixed deterministic PRNG seed shared across all benchmark datasets.
pub const BENCH_SEED: u64 = 0x5EED_F12E_5702_E001;

/// Canonical database root string (`projects/bench/databases/(default)`) used across Suites 1–5.
pub const BENCH_ROOT: &str = "projects/bench/databases/(default)";

/// Canonical documents parent root string (`projects/bench/databases/(default)/documents`).
pub const BENCH_DOCS_ROOT: &str = "projects/bench/databases/(default)/documents";

pub const RPC_GET_DOCUMENT: &str = "/google.firestore.v1.Firestore/GetDocument";
pub const RPC_COMMIT: &str = "/google.firestore.v1.Firestore/Commit";
pub const RPC_RUN_QUERY: &str = "/google.firestore.v1.Firestore/RunQuery";
pub const RPC_RUN_AGGREGATION_QUERY: &str = "/google.firestore.v1.Firestore/RunAggregationQuery";
pub const RPC_EXECUTE_PIPELINE: &str = "/google.firestore.v1.Firestore/ExecutePipeline";
pub const RPC_BEGIN_TRANSACTION: &str = "/google.firestore.v1.Firestore/BeginTransaction";
pub const RPC_ROLLBACK: &str = "/google.firestore.v1.Firestore/Rollback";
pub const RPC_LISTEN: &str = "/google.firestore.v1.Firestore/Listen";

/// Deterministic SplitMix64 PRNG for repeatable benchmark data generation.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    /// Initializes a generator from `seed`.
    #[must_use]
    pub const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Advances the generator and returns the next 64-bit output.
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Returns a uniform `f64` in `[-1.0, 1.0)`.
    pub fn next_f64_signed(&mut self) -> f64 {
        let unit = ((self.next_u64() >> 11) as f64) * (1.0 / ((1u64 << 53) as f64));
        unit * 2.0 - 1.0
    }

    /// Generates an L2-normalized `f64` unit vector of length `dims` (panics if `dims == 0`).
    pub fn unit_vector(&mut self, dims: usize) -> Vec<f64> {
        assert!(dims > 0, "unit_vector requires dims > 0");
        let mut coords = Vec::with_capacity(dims);
        let mut norm_sq = 0.0_f64;
        for _ in 0..dims {
            let v = self.next_f64_signed();
            norm_sq += v * v;
            coords.push(v);
        }
        let norm = norm_sq.sqrt();
        if norm == 0.0 || !norm.is_finite() {
            coords.fill(0.0);
            coords[0] = 1.0;
            return coords;
        }
        for v in &mut coords {
            *v /= norm;
        }
        coords
    }

    /// Generates deterministic printable lowercase ASCII text of exact byte length `len`.
    pub fn ascii_string(&mut self, len: usize) -> String {
        let mut out = String::with_capacity(len);
        let mut remaining = len;
        while remaining > 0 {
            let mut word = self.next_u64();
            let chunk = remaining.min(8);
            for _ in 0..chunk {
                let ch = b'a' + ((word & 0xff) as u8 % 26);
                out.push(ch as char);
                word >>= 8;
            }
            remaining -= chunk;
        }
        out
    }

    /// Generates deterministic raw bytes of exact length `len`.
    pub fn random_bytes(&mut self, len: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            let word = self.next_u64().to_le_bytes();
            let take = (len - out.len()).min(8);
            out.extend_from_slice(&word[..take]);
        }
        out
    }
}

/// Keeps dynamic `DefaultAtom` string-cache entries alive across `clear_database` calls so DHAT
/// `residual_bytes` reflects real leaks rather than global atom table churn.
#[derive(Debug)]
pub struct InternedIds {
    pub root: RootRef,
    pub collections: Vec<CollectionRef>,
    pub documents: Vec<DocumentRef>,
}

/// Parses and retains [`RootRef`], [`CollectionRef`], and [`DocumentRef`] values for the entire
/// bounded ID vocabulary across Suites 1–5 without touching `project.database(root)`.
#[must_use]
pub fn pre_intern_ids(root: &RootRef) -> InternedIds {
    let mut collections = Vec::with_capacity(39);
    let mut documents = Vec::with_capacity(8_566);

    let mut intern_range = |col_path: String, count: usize, prefix: &str| {
        let col_ref: CollectionRef = format!("{root}/{col_path}")
            .parse()
            .expect("valid pre-intern collection path");
        for idx in 0..count {
            let doc_id = if prefix == "counter_" {
                format!("{prefix}{idx:02}")
            } else {
                format!("{prefix}{idx:04}")
            };
            let doc_ref: DocumentRef = format!("{col_ref}/{doc_id}")
                .parse()
                .expect("valid pre-intern document path");
            documents.push(doc_ref);
        }
        collections.push(col_ref);
    };

    // Suite 1 (`mvcc`)
    intern_range("col_mvcc_untouched".to_owned(), 100, "doc_");
    intern_range("col_mvcc_blobs".to_owned(), 10, "doc_");
    intern_range("col_mvcc_versions".to_owned(), 100, "doc_");

    // Suite 2 (`vectors`)
    intern_range("col_vec_update".to_owned(), 100, "doc_");
    intern_range("col_vec_1536".to_owned(), 1000, "doc_");
    intern_range("col_vec_768".to_owned(), 1000, "doc_");

    // Suite 3 (`queries`)
    intern_range("col_queries_flat".to_owned(), 2000, "doc_");
    intern_range("parents".to_owned(), 20, "doc_");
    for parent_idx in 0..20 {
        intern_range(format!("parents/doc_{parent_idx:04}/items"), 100, "doc_");
    }

    // Suite 4 (`listeners`)
    intern_range("col_listen_few".to_owned(), 20, "doc_");
    intern_range("col_listen_many".to_owned(), 2000, "doc_");

    // Suite 5 (`multi_service`)
    for svc_idx in 0..8 {
        intern_range(format!("tasks_svc_{svc_idx}"), 25, "doc_");
    }
    intern_range("col_counters".to_owned(), 16, "counter_");

    InternedIds {
        root: root.clone(),
        collections,
        documents,
    }
}

/// Parses [`BENCH_ROOT`] into a [`RootRef`].
#[must_use]
pub fn bench_root_ref() -> RootRef {
    BENCH_ROOT.parse().expect("BENCH_ROOT is a valid RootRef")
}

/// Formats `"projects/<project_id>/databases/<database_id>"` (without `/documents`) for RPC
/// `.database` fields.
#[must_use]
pub fn database_name(root: &RootRef) -> String {
    format!(
        "projects/{}/databases/{}",
        root.project_id, root.database_id
    )
}

/// Formats `"projects/<project_id>/databases/<database_id>/documents/<collection>/<doc_id>"`.
#[must_use]
pub fn doc_path(root: &RootRef, collection: &str, doc_id_str: &str) -> String {
    format!("{root}/{collection}/{doc_id_str}")
}

/// Formats canonical benchmark document IDs (`doc_0000`, ...).
#[must_use]
pub fn doc_id(idx: usize) -> String {
    format!("doc_{idx:04}")
}

/// Formats canonical Suite 5 counter document IDs (`counter_00`, ...).
#[must_use]
pub fn counter_id(idx: usize) -> String {
    format!("counter_{idx:02}")
}

/// Constructs a Firestore pipeline `FieldReferenceValue` expression.
#[must_use]
pub fn field_ref_value(field_path: &str) -> Value {
    Value {
        value_type: Some(ValueType::FieldReferenceValue(field_path.to_owned())),
    }
}

/// Constructs a Firestore pipeline `FunctionValue` expression.
#[must_use]
pub fn fn_value(name: &str, args: Vec<Value>) -> Value {
    Value {
        value_type: Some(ValueType::FunctionValue(
            googleapis::google::firestore::v1::Function {
                name: name.to_owned(),
                args,
                options: HashMap::new(),
            },
        )),
    }
}

/// Constructs a `StructuredQuery` field filter.
#[must_use]
pub fn field_filter(field_path: &str, op: field_filter::Operator, value: Value) -> Filter {
    Filter {
        filter_type: Some(FilterType::FieldFilter(FieldFilter {
            field: Some(FieldReference {
                field_path: field_path.to_owned(),
            }),
            op:    op as i32,
            value: Some(value),
        })),
    }
}

/// Constructs a `StructuredQuery` `AND` composite filter.
#[must_use]
pub fn and_filter(filters: Vec<Filter>) -> Filter {
    Filter {
        filter_type: Some(FilterType::CompositeFilter(CompositeFilter {
            op: composite_filter::Operator::And as i32,
            filters,
        })),
    }
}

/// Constructs an `Update` write for `CommitRequest`, optionally scoped by `update_mask`.
#[must_use]
pub fn update_write(
    doc_name: String,
    fields: HashMap<String, Value>,
    mask: Option<Vec<&str>>,
) -> Write {
    Write {
        update_mask: mask.map(|paths| DocumentMask {
            field_paths: paths.into_iter().map(str::to_owned).collect(),
        }),
        update_transforms: Vec::new(),
        current_document: None,
        operation: Some(write::Operation::Update(Document {
            name: doc_name,
            fields,
            create_time: None,
            update_time: None,
        })),
    }
}

/// Splits `writes` into batched `Commit` requests of at most `batch_size` writes each.
#[must_use]
pub fn batch_commit_requests(
    database: &str,
    writes: Vec<Write>,
    batch_size: usize,
) -> Vec<RawRequest> {
    assert!(batch_size > 0, "batch_size must be > 0");
    let mut requests = Vec::new();
    let mut iter = writes.into_iter().peekable();
    while iter.peek().is_some() {
        let chunk: Vec<Write> = iter.by_ref().take(batch_size).collect();
        let req = CommitRequest {
            database: database.to_owned(),
            writes: chunk,
            transaction: Vec::new(),
            request_options: None,
        };
        requests.push(RawRequest::new(RPC_COMMIT, &req));
    }
    requests
}

/// Allocates a fresh unshared `blob_len` `Bytes` buffer inside the call (`buf[rev % blob_len] ^=
/// 1`) and returns an encoded 5-byte gRPC `CommitRequest` frame for `mvcc/mutated_bytes_950k`.
#[must_use]
pub fn build_blob_commit_frame(doc_path: &str, rev: i64, blob_len: usize) -> Bytes {
    let mut buf = vec![0xA5u8; blob_len];
    if blob_len > 0 {
        let idx = usize::try_from(rev.rem_euclid(blob_len as i64)).unwrap_or(0);
        buf[idx] ^= 1;
    }
    let blob = Bytes::from(buf);
    let database = doc_path
        .split_once("/documents/")
        .map_or(BENCH_ROOT, |(db_root, _)| db_root)
        .to_owned();
    let doc = doc!(doc_path, {
        "rev": rev,
        "blob": blob,
    });
    let req = CommitRequest {
        database,
        writes: vec![Write {
            update_mask: None,
            update_transforms: Vec::new(),
            current_document: None,
            operation: Some(write::Operation::Update(doc)),
        }],
        transaction: Vec::new(),
        request_options: None,
    };
    encode_grpc_frame(&req)
}

/// Builds seed `Write` operations for Suite 1 `mvcc/partial_update_untouched`
/// (`col_mvcc_untouched`).
#[must_use]
pub fn build_mvcc_untouched_seed_writes(
    root: &RootRef,
    docs: usize,
    payload_bytes: usize,
    rng: &mut SplitMix64,
) -> Vec<Write> {
    (0..docs)
        .map(|idx| {
            let name = doc_path(root, "col_mvcc_untouched", &doc_id(idx));
            let body = rng.ascii_string(payload_bytes);
            let fields = fields!({
                "rev": 0i64,
                "body": body,
                "meta": {
                    "service": format!("svc_{}", idx % 8),
                    "region": "europe-west4",
                    "flags": { "encrypted": true, "compressed": true, "slot": idx as i64 },
                },
                "tags": ["mvcc", "untouched", format!("slot_{}", idx % 10)],
            });
            update_write(name, fields, None)
        })
        .collect()
}

/// Builds pre-encoded partial-update `CommitRequest` frames (`update_mask: ["rev"]`) for Suite 1
/// #1.
#[must_use]
pub fn build_mvcc_untouched_update_requests(
    root: &RootRef,
    docs: usize,
    updates: usize,
) -> Vec<RawRequest> {
    let db = database_name(root);
    let mut requests = Vec::with_capacity(docs * updates);
    for rev in 1..=updates {
        for idx in 0..docs {
            let name = doc_path(root, "col_mvcc_untouched", &doc_id(idx));
            let write = update_write(name, fields!({ "rev": rev as i64 }), Some(vec!["rev"]));
            let req = CommitRequest {
                database: db.clone(),
                writes: vec![write],
                transaction: Vec::new(),
                request_options: None,
            };
            requests.push(RawRequest::new(RPC_COMMIT, &req));
        }
    }
    requests
}

/// Builds initial `rev = 0` seed `Write` operations for Suite 1 #2 (`col_mvcc_blobs`).
#[must_use]
pub fn build_mvcc_blob_seed_writes(root: &RootRef, docs: usize, blob_len: usize) -> Vec<Write> {
    (0..docs)
        .map(|idx| {
            let name = doc_path(root, "col_mvcc_blobs", &doc_id(idx));
            let blob = Bytes::from(vec![0xA5u8; blob_len]);
            update_write(
                name,
                fields!({
                    "rev": 0i64,
                    "blob": blob,
                }),
                None,
            )
        })
        .collect()
}

/// Builds sequential `CommitRequest` batches seeding `revisions` (`1..=revisions`) across `docs`
/// documents in `col_mvcc_versions` for Suite 1 #3/#4.
#[must_use]
pub fn build_mvcc_versions_seed_batches(
    root: &RootRef,
    docs: usize,
    revisions: usize,
) -> Vec<RawRequest> {
    let db = database_name(root);
    let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0103);
    let pad = rng.ascii_string(256);
    let mut requests = Vec::with_capacity(revisions);
    for rev in 1..=revisions {
        let writes: Vec<Write> = (0..docs)
            .map(|idx| {
                let name = doc_path(root, "col_mvcc_versions", &doc_id(idx));
                update_write(
                    name,
                    fields!({
                        "rev": rev as i64,
                        "pad": pad.clone(),
                    }),
                    None,
                )
            })
            .collect();
        let req = CommitRequest {
            database: db.clone(),
            writes,
            transaction: Vec::new(),
            request_options: None,
        };
        requests.push(RawRequest::new(RPC_COMMIT, &req));
    }
    requests
}

/// Builds a pre-encoded `GetDocumentRequest` (latest when `read_time` is `None`).
#[must_use]
pub fn build_get_document_request(doc_name: String, read_time: Option<Timestamp>) -> RawRequest {
    let req = GetDocumentRequest {
        name: doc_name,
        mask: None,
        consistency_selector: read_time.map(get_document_request::ConsistencySelector::ReadTime),
        request_options: None,
    };
    RawRequest::new(RPC_GET_DOCUMENT, &req)
}

/// Builds Suite 2 document seed writes (`embedding`, `category`, `rev`, optional `pad`).
#[must_use]
pub fn build_vector_seed_writes(
    root: &RootRef,
    collection: &str,
    docs: usize,
    dims: usize,
    mode: ScaleMode,
    payload_bytes: usize,
    rng: &mut SplitMix64,
) -> Vec<Write> {
    let category_mod = if matches!(mode, ScaleMode::Smoke) {
        2
    } else {
        10
    };
    (0..docs)
        .map(|idx| {
            let name = doc_path(root, collection, &doc_id(idx));
            let embedding = Value::vector(rng.unit_vector(dims));
            let category = format!("c{}", idx % category_mod);
            let mut fields = fields!({
                "embedding": embedding,
                "category": category,
                "rev": 0i64,
            });
            if payload_bytes > 0 {
                fields.insert(
                    "pad".to_owned(),
                    Value::string(rng.ascii_string(payload_bytes)),
                );
            }
            update_write(name, fields, None)
        })
        .collect()
}

/// Builds pre-encoded partial-update `CommitRequest`s (`update_mask: ["rev"]`) for
/// `col_vec_update`.
#[must_use]
pub fn build_vector_partial_update_requests(
    root: &RootRef,
    docs: usize,
    updates: usize,
) -> Vec<RawRequest> {
    let db = database_name(root);
    let mut requests = Vec::with_capacity(docs * updates);
    for rev in 1..=updates {
        for idx in 0..docs {
            let name = doc_path(root, "col_vec_update", &doc_id(idx));
            let write = update_write(name, fields!({ "rev": rev as i64 }), Some(vec!["rev"]));
            let req = CommitRequest {
                database: db.clone(),
                writes: vec![write],
                transaction: Vec::new(),
                request_options: None,
            };
            requests.push(RawRequest::new(RPC_COMMIT, &req));
        }
    }
    requests
}

/// Builds a pre-encoded `RunQueryRequest` for Suite 2 `findNearest` scenarios (#6–#9).
#[must_use]
pub fn build_find_nearest_query_request(
    root: &RootRef,
    collection: &str,
    query_vec: Vec<f64>,
    measure: structured_query::find_nearest::DistanceMeasure,
    limit: i32,
    category_filter: Option<&str>,
) -> RawRequest {
    let r#where = category_filter.map(|cat| {
        field_filter(
            "category",
            field_filter::Operator::Equal,
            Value::string(cat),
        )
    });
    let req = RunQueryRequest {
        parent: root.to_string(),
        explain_options: None,
        query_type: Some(run_query_request::QueryType::StructuredQuery(
            StructuredQuery {
                select: None,
                from: vec![CollectionSelector {
                    collection_id:   collection.to_owned(),
                    all_descendants: false,
                }],
                r#where,
                order_by: Vec::new(),
                start_at: None,
                end_at: None,
                offset: 0,
                limit: None,
                find_nearest: Some(FindNearest {
                    vector_field: Some(FieldReference {
                        field_path: "embedding".to_owned(),
                    }),
                    query_vector: Some(Value::vector(query_vec)),
                    distance_measure: measure as i32,
                    limit: Some(Int32Value { value: limit }),
                    distance_result_field: "dist".to_owned(),
                    distance_threshold: None,
                }),
            },
        )),
        consistency_selector: None,
        request_options: None,
    };
    RawRequest::new(RPC_RUN_QUERY, &req)
}

/// Builds a pre-encoded `ExecutePipelineRequest` for Suite 2 #10 (`collection` -> `find_nearest`).
#[must_use]
pub fn build_find_nearest_pipeline_request(
    root: &RootRef,
    collection: &str,
    query_vec: Vec<f64>,
    limit: i64,
) -> RawRequest {
    let normalized_col = format!("/{}", collection.trim_start_matches('/'));
    let pipeline = StructuredPipeline {
        pipeline: Some(Pipeline {
            stages: vec![
                Stage {
                    name:    "collection".to_owned(),
                    args:    vec![Value::reference(normalized_col)],
                    options: HashMap::new(),
                },
                Stage {
                    name:    "find_nearest".to_owned(),
                    args:    vec![
                        field_ref_value("embedding"),
                        Value::vector(query_vec),
                        Value::string("cosine"),
                    ],
                    options: HashMap::from([
                        ("limit".to_owned(), Value::integer(limit)),
                        ("distance_field".to_owned(), field_ref_value("dist")),
                    ]),
                },
            ],
        }),
        options:  HashMap::new(),
    };
    let req = ExecutePipelineRequest {
        database: database_name(root),
        pipeline_type: Some(execute_pipeline_request::PipelineType::StructuredPipeline(
            pipeline,
        )),
        consistency_selector: None,
        auto_commit_transaction: false,
        request_options: None,
    };
    RawRequest::new(RPC_EXECUTE_PIPELINE, &req)
}

/// Builds Suite 3 flat document seed writes (`col_queries_flat`) for #11, #12, #14, #15, #16.
#[must_use]
pub fn build_queries_flat_seed_writes(
    root: &RootRef,
    docs: usize,
    payload_bytes: usize,
    mode: ScaleMode,
    rng: &mut SplitMix64,
) -> Vec<Write> {
    (0..docs)
        .map(|idx| {
            let name = doc_path(root, "col_queries_flat", &doc_id(idx));
            let (bucket, score) = if matches!(mode, ScaleMode::Smoke) {
                (3i64, 950i64 + idx as i64)
            } else {
                ((idx % 10) as i64, ((idx * 73) % 1000 + 1) as i64)
            };
            let fields = fields!({
                "bucket": bucket,
                "score": score,
                "tag": format!("tag_{:02}", idx % 20),
                "blob_text": rng.ascii_string(payload_bytes),
            });
            update_write(name, fields, None)
        })
        .collect()
}

/// Builds Suite 3 subcollection seed writes (`parents/doc_XXXX/items/doc_YYYY`) for #13.
#[must_use]
pub fn build_queries_subcollection_seed_writes(
    root: &RootRef,
    parents: usize,
    docs_per_parent: usize,
    mode: ScaleMode,
) -> Vec<Write> {
    let mut writes = Vec::with_capacity(parents * docs_per_parent);
    for parent_idx in 0..parents {
        let subcol = format!("parents/{}/items", doc_id(parent_idx));
        for doc_idx in 0..docs_per_parent {
            let name = doc_path(root, &subcol, &doc_id(doc_idx));
            let score = if matches!(mode, ScaleMode::Smoke) {
                950i64 + (parent_idx * docs_per_parent + doc_idx) as i64
            } else {
                (((parent_idx * 131 + doc_idx * 73) % 1000) + 1) as i64
            };
            let fields = fields!({
                "score": score,
                "tag": format!("p{parent_idx:02}_d{doc_idx:04}"),
            });
            writes.push(update_write(name, fields, None));
        }
    }
    writes
}

/// Builds a pre-encoded `RunQueryRequest` for Suite 3 #11 (full) and #12 (`bucket`, `score`
/// projection).
#[must_use]
pub fn build_structured_flat_query_request(
    root: &RootRef,
    limit: i32,
    projected: bool,
) -> RawRequest {
    let select = projected.then(|| Projection {
        fields: vec![
            FieldReference {
                field_path: "bucket".to_owned(),
            },
            FieldReference {
                field_path: "score".to_owned(),
            },
        ],
    });
    let filter = and_filter(vec![
        field_filter("bucket", field_filter::Operator::Equal, Value::integer(3)),
        field_filter(
            "score",
            field_filter::Operator::GreaterThanOrEqual,
            Value::integer(200),
        ),
    ]);
    let req = RunQueryRequest {
        parent: root.to_string(),
        explain_options: None,
        query_type: Some(run_query_request::QueryType::StructuredQuery(
            StructuredQuery {
                select,
                from: vec![CollectionSelector {
                    collection_id:   "col_queries_flat".to_owned(),
                    all_descendants: false,
                }],
                r#where: Some(filter),
                order_by: vec![Order {
                    field:     Some(FieldReference {
                        field_path: "score".to_owned(),
                    }),
                    direction: Direction::Descending as i32,
                }],
                start_at: None,
                end_at: None,
                offset: 0,
                limit: Some(Int32Value { value: limit }),
                find_nearest: None,
            },
        )),
        consistency_selector: None,
        request_options: None,
    };
    RawRequest::new(RPC_RUN_QUERY, &req)
}

/// Builds a pre-encoded `RunQueryRequest` for Suite 3 #13 (`all_descendants: true` on `items`).
#[must_use]
pub fn build_all_descendants_query_request(root: &RootRef, limit: i32) -> RawRequest {
    let req = RunQueryRequest {
        parent: root.to_string(),
        explain_options: None,
        query_type: Some(run_query_request::QueryType::StructuredQuery(
            StructuredQuery {
                select: None,
                from: vec![CollectionSelector {
                    collection_id:   "items".to_owned(),
                    all_descendants: true,
                }],
                r#where: Some(field_filter(
                    "score",
                    field_filter::Operator::GreaterThanOrEqual,
                    Value::integer(950),
                )),
                order_by: vec![Order {
                    field:     Some(FieldReference {
                        field_path: "score".to_owned(),
                    }),
                    direction: Direction::Descending as i32,
                }],
                start_at: None,
                end_at: None,
                offset: 0,
                limit: Some(Int32Value { value: limit }),
                find_nearest: None,
            },
        )),
        consistency_selector: None,
        request_options: None,
    };
    RawRequest::new(RPC_RUN_QUERY, &req)
}

/// Builds a pre-encoded unordered `RunAggregationQueryRequest` (`COUNT`, `SUM`, `AVG`) for #14/#15.
#[must_use]
pub fn build_aggregation_query_request(root: &RootRef) -> RawRequest {
    let req = RunAggregationQueryRequest {
        parent: root.to_string(),
        explain_options: None,
        query_type: Some(
            run_aggregation_query_request::QueryType::StructuredAggregationQuery(
                StructuredAggregationQuery {
                    aggregations: vec![
                        Aggregation {
                            alias:    "count".to_owned(),
                            operator: Some(aggregation::Operator::Count(aggregation::Count {
                                up_to: None,
                            })),
                        },
                        Aggregation {
                            alias:    "sum_score".to_owned(),
                            operator: Some(aggregation::Operator::Sum(aggregation::Sum {
                                field: Some(FieldReference {
                                    field_path: "score".to_owned(),
                                }),
                            })),
                        },
                        Aggregation {
                            alias:    "avg_score".to_owned(),
                            operator: Some(aggregation::Operator::Avg(aggregation::Avg {
                                field: Some(FieldReference {
                                    field_path: "score".to_owned(),
                                }),
                            })),
                        },
                    ],
                    query_type:   Some(structured_aggregation_query::QueryType::StructuredQuery(
                        StructuredQuery {
                            select: None,
                            from: vec![CollectionSelector {
                                collection_id:   "col_queries_flat".to_owned(),
                                all_descendants: false,
                            }],
                            r#where: Some(field_filter(
                                "bucket",
                                field_filter::Operator::Equal,
                                Value::integer(3),
                            )),
                            order_by: Vec::new(),
                            start_at: None,
                            end_at: None,
                            offset: 0,
                            limit: None,
                            find_nearest: None,
                        },
                    )),
                },
            ),
        ),
        consistency_selector: None,
        request_options: None,
    };
    RawRequest::new(RPC_RUN_AGGREGATION_QUERY, &req)
}

/// Builds a pre-encoded `ExecutePipelineRequest` for Suite 3 #16 (`collection` -> `where` -> `sort`
/// -> `limit`).
#[must_use]
pub fn build_queries_pipeline_request(root: &RootRef, limit: i64) -> RawRequest {
    let where_expr = fn_value(
        "and",
        vec![
            fn_value("equal", vec![field_ref_value("bucket"), Value::integer(3)]),
            fn_value(
                "greater_than_or_equal",
                vec![field_ref_value("score"), Value::integer(200)],
            ),
        ],
    );
    let sort_expr = Value::map(HashMap::from([
        ("expression".to_owned(), field_ref_value("score")),
        ("direction".to_owned(), Value::string("descending")),
    ]));
    let pipeline = StructuredPipeline {
        pipeline: Some(Pipeline {
            stages: vec![
                Stage {
                    name:    "collection".to_owned(),
                    args:    vec![Value::reference("/col_queries_flat".to_owned())],
                    options: HashMap::new(),
                },
                Stage {
                    name:    "where".to_owned(),
                    args:    vec![where_expr],
                    options: HashMap::new(),
                },
                Stage {
                    name:    "sort".to_owned(),
                    args:    vec![sort_expr],
                    options: HashMap::new(),
                },
                Stage {
                    name:    "limit".to_owned(),
                    args:    vec![Value::integer(limit)],
                    options: HashMap::new(),
                },
            ],
        }),
        options:  HashMap::new(),
    };
    let req = ExecutePipelineRequest {
        database: database_name(root),
        pipeline_type: Some(execute_pipeline_request::PipelineType::StructuredPipeline(
            pipeline,
        )),
        consistency_selector: None,
        auto_commit_transaction: false,
        request_options: None,
    };
    RawRequest::new(RPC_EXECUTE_PIPELINE, &req)
}

/// Builds Suite 4 seed writes (`epoch`, `active`, `rank`, `pad`).
#[must_use]
pub fn build_listeners_seed_writes(
    root: &RootRef,
    collection: &str,
    docs: usize,
    payload_bytes: usize,
    all_active: bool,
    rng: &mut SplitMix64,
) -> Vec<Write> {
    (0..docs)
        .map(|idx| {
            let name = doc_path(root, collection, &doc_id(idx));
            let active = all_active || idx % 10 == 0;
            let fields = fields!({
                "epoch": 0i64,
                "active": active,
                "rank": idx as i64,
                "pad": rng.ascii_string(payload_bytes),
            });
            update_write(name, fields, None)
        })
        .collect()
}

/// Builds an encoded `ListenRequest` frame subscribing to a single document (`target_id = 1`).
#[must_use]
pub fn build_listen_doc_frame(root: &RootRef, doc_name: String) -> Bytes {
    let req = ListenRequest {
        database: database_name(root),
        labels: HashMap::new(),
        target_change: Some(listen_request::TargetChange::AddTarget(
            googleapis::google::firestore::v1::Target {
                target_id: 1,
                once: false,
                expected_count: None,
                target_type: Some(target::TargetType::Documents(DocumentsTarget {
                    documents: vec![doc_name],
                })),
                resume_type: None,
            },
        )),
        request_options: None,
    };
    encode_grpc_frame(&req)
}

/// Builds an encoded `ListenRequest` frame subscribing to a `QueryTarget` (`target_id = 1`).
#[must_use]
pub fn build_listen_query_frame(
    root: &RootRef,
    collection: &str,
    filter: Option<Filter>,
    order_by: Option<(&str, Direction)>,
    limit: Option<i32>,
) -> Bytes {
    let orders = order_by
        .map(|(field, dir)| {
            vec![Order {
                field:     Some(FieldReference {
                    field_path: field.to_owned(),
                }),
                direction: dir as i32,
            }]
        })
        .unwrap_or_default();
    let req = ListenRequest {
        database: database_name(root),
        labels: HashMap::new(),
        target_change: Some(listen_request::TargetChange::AddTarget(
            googleapis::google::firestore::v1::Target {
                target_id: 1,
                once: false,
                expected_count: None,
                target_type: Some(target::TargetType::Query(QueryTarget {
                    parent:     root.to_string(),
                    query_type: Some(query_target::QueryType::StructuredQuery(StructuredQuery {
                        select: None,
                        from: vec![CollectionSelector {
                            collection_id:   collection.to_owned(),
                            all_descendants: false,
                        }],
                        r#where: filter,
                        order_by: orders,
                        start_at: None,
                        end_at: None,
                        offset: 0,
                        limit: limit.map(|value| Int32Value { value }),
                        find_nearest: None,
                    })),
                })),
                resume_type: None,
            },
        )),
        request_options: None,
    };
    encode_grpc_frame(&req)
}

/// Builds atomic `docs`-doc `CommitRequest` rounds updating `epoch` in `col_listen_few` for #17.
#[must_use]
pub fn build_listeners_few_round_commits(
    root: &RootRef,
    docs: usize,
    rounds: usize,
) -> Vec<RawRequest> {
    let db = database_name(root);
    (0..rounds)
        .map(|round| {
            let epoch = (round + 1) as i64;
            let writes = (0..docs)
                .map(|idx| {
                    let name = doc_path(root, "col_listen_few", &doc_id(idx));
                    update_write(name, fields!({ "epoch": epoch }), Some(vec!["epoch"]))
                })
                .collect();
            RawRequest::new(
                RPC_COMMIT,
                &CommitRequest {
                    database: db.clone(),
                    writes,
                    transaction: Vec::new(),
                    request_options: None,
                },
            )
        })
        .collect()
}

/// Builds `CommitRequest` rounds toggling `col_listen_many/doc_0001` `active` in/out for #18.
#[must_use]
pub fn build_listeners_enter_leave_round_commits(root: &RootRef, rounds: usize) -> Vec<RawRequest> {
    let db = database_name(root);
    let doc_name = doc_path(root, "col_listen_many", &doc_id(1));
    (0..rounds)
        .map(|round| {
            let active = round % 2 == 0;
            let write = update_write(
                doc_name.clone(),
                fields!({
                    "active": active,
                    "epoch": (round + 1) as i64,
                }),
                Some(vec!["active", "epoch"]),
            );
            RawRequest::new(
                RPC_COMMIT,
                &CommitRequest {
                    database: db.clone(),
                    writes: vec![write],
                    transaction: Vec::new(),
                    request_options: None,
                },
            )
        })
        .collect()
}

/// Builds `CommitRequest` rounds updating matched `col_listen_many/doc_0000` `rank` for #19.
#[must_use]
pub fn build_listeners_ordered_reset_round_commits(
    root: &RootRef,
    rounds: usize,
) -> Vec<RawRequest> {
    let db = database_name(root);
    let doc_name = doc_path(root, "col_listen_many", &doc_id(0));
    (0..rounds)
        .map(|round| {
            let step = (round + 1) as i64;
            let write = update_write(
                doc_name.clone(),
                fields!({
                    "rank": step,
                    "epoch": step,
                }),
                Some(vec!["rank", "epoch"]),
            );
            RawRequest::new(
                RPC_COMMIT,
                &CommitRequest {
                    database: db.clone(),
                    writes: vec![write],
                    transaction: Vec::new(),
                    request_options: None,
                },
            )
        })
        .collect()
}

/// Builds Suite 5 seed `CommitRequest` batches (`tasks_svc_0..services`, guaranteeing `>= 5` docs
/// per service collection, plus `col_counters/counter_00..counter_15`).
#[must_use]
pub fn build_suite5_seed_batches(
    root: &RootRef,
    services: usize,
    docs_per_service: usize,
    payload_bytes: usize,
    rng: &mut SplitMix64,
) -> Vec<RawRequest> {
    let db = database_name(root);
    let effective_docs = docs_per_service.max(5);
    let mut writes = Vec::with_capacity(services * effective_docs + 16);

    for svc_idx in 0..services {
        let col = format!("tasks_svc_{svc_idx}");
        for doc_idx in 0..effective_docs {
            let name = doc_path(root, &col, &doc_id(doc_idx));
            let status = if doc_idx % 2 == 0 { "created" } else { "done" };
            let fields = fields!({
                "status": status,
                "svc": svc_idx as i64,
                "seq": 0i64,
                "payload": rng.ascii_string(payload_bytes),
            });
            writes.push(update_write(name, fields, None));
        }
    }

    for counter_idx in 0..16 {
        let name = doc_path(root, "col_counters", &counter_id(counter_idx));
        let fields = fields!({
            "count": 0i64,
            "updated_by": -1i64,
        });
        writes.push(update_write(name, fields, None));
    }

    batch_commit_requests(&db, writes, 100)
}

/// Builds a `ListenRequest` frame for Suite 5 service `svc_idx` (`where status == "created"`).
#[must_use]
pub fn build_suite5_listen_frame(root: &RootRef, svc_idx: usize) -> Bytes {
    build_listen_query_frame(
        root,
        &format!("tasks_svc_{svc_idx}"),
        Some(field_filter(
            "status",
            field_filter::Operator::Equal,
            Value::string("created"),
        )),
        None,
        None,
    )
}

/// Builds an atomic 5-doc non-transactional `CommitRequest` on
/// `tasks_svc_{svc_idx}/doc_0000..doc_0004`.
#[must_use]
pub fn build_suite5_task_batch_commit(
    root: &RootRef,
    svc_idx: usize,
    doc0_status: &str,
    seq: i64,
) -> RawRequest {
    let col = format!("tasks_svc_{svc_idx}");
    let writes = (0..5)
        .map(|doc_idx| {
            let name = doc_path(root, &col, &doc_id(doc_idx));
            if doc_idx == 0 {
                update_write(
                    name,
                    fields!({
                        "status": doc0_status,
                        "seq": seq,
                    }),
                    Some(vec!["status", "seq"]),
                )
            } else {
                update_write(name, fields!({ "seq": seq }), Some(vec!["seq"]))
            }
        })
        .collect();
    RawRequest::new(
        RPC_COMMIT,
        &CommitRequest {
            database: database_name(root),
            writes,
            transaction: Vec::new(),
            request_options: None,
        },
    )
}

/// Builds a Suite 5 `read_time` `RunQueryRequest` on `tasks_svc_{svc_idx}` (`where status ==
/// "created"`).
#[must_use]
pub fn build_suite5_read_time_query(
    root: &RootRef,
    svc_idx: usize,
    read_time: Timestamp,
) -> RawRequest {
    let req = RunQueryRequest {
        parent: root.to_string(),
        explain_options: None,
        query_type: Some(run_query_request::QueryType::StructuredQuery(
            StructuredQuery {
                select: None,
                from: vec![CollectionSelector {
                    collection_id:   format!("tasks_svc_{svc_idx}"),
                    all_descendants: false,
                }],
                r#where: Some(field_filter(
                    "status",
                    field_filter::Operator::Equal,
                    Value::string("created"),
                )),
                order_by: Vec::new(),
                start_at: None,
                end_at: None,
                offset: 0,
                limit: None,
                find_nearest: None,
            },
        )),
        consistency_selector: Some(run_query_request::ConsistencySelector::ReadTime(read_time)),
        request_options: None,
    };
    RawRequest::new(RPC_RUN_QUERY, &req)
}

/// Builds a non-transactional `GetDocumentRequest` on `col_counters/counter_{counter_idx:02}`.
#[must_use]
pub fn build_suite5_point_get_counter(root: &RootRef, counter_idx: usize) -> RawRequest {
    build_get_document_request(
        doc_path(root, "col_counters", &counter_id(counter_idx)),
        None,
    )
}

/// Builds a `BeginTransactionRequest` for a ReadWrite transaction (optionally retrying
/// `retry_transaction`).
#[must_use]
pub fn build_begin_rw_txn_request(root: &RootRef, retry_transaction: Vec<u8>) -> RawRequest {
    let req = BeginTransactionRequest {
        database: database_name(root),
        options: Some(TransactionOptions {
            mode: Some(transaction_options::Mode::ReadWrite(ReadWrite {
                retry_transaction,
                ..Default::default()
            })),
        }),
        request_options: None,
    };
    RawRequest::new(RPC_BEGIN_TRANSACTION, &req)
}

/// Builds a transactional `GetDocumentRequest` on `col_counters/counter_{counter_idx:02}`.
#[must_use]
pub fn build_get_counter_in_txn_request(
    root: &RootRef,
    counter_idx: usize,
    txn_id: Vec<u8>,
) -> RawRequest {
    let req = GetDocumentRequest {
        name: doc_path(root, "col_counters", &counter_id(counter_idx)),
        mask: None,
        consistency_selector: Some(get_document_request::ConsistencySelector::Transaction(
            txn_id,
        )),
        request_options: None,
    };
    RawRequest::new(RPC_GET_DOCUMENT, &req)
}

/// Builds a transactional `CommitRequest` updating `col_counters/counter_{counter_idx:02}`.
#[must_use]
pub fn build_commit_counter_in_txn_request(
    root: &RootRef,
    counter_idx: usize,
    count: i64,
    worker_idx: usize,
    txn_id: Vec<u8>,
) -> RawRequest {
    let name = doc_path(root, "col_counters", &counter_id(counter_idx));
    let write = update_write(
        name,
        fields!({
            "count": count,
            "updated_by": worker_idx as i64,
        }),
        None,
    );
    let req = CommitRequest {
        database: database_name(root),
        writes: vec![write],
        transaction: txn_id,
        request_options: None,
    };
    RawRequest::new(RPC_COMMIT, &req)
}
