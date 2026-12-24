//! Deterministic workload generators, pre-interned IDs, and pre-encoded gRPC fixtures.
//!
//! All collection names, document IDs, `SplitMix64` payloads, and protobuf RPC builders used by
//! Suites 1–5 live here so `pre_intern_ids` and suite workloads stay synchronized against
//! [`crate::catalog::ScenarioScale`].

use std::collections::HashMap;

use bytes::Bytes;
use emulator_database::reference::{CollectionRef, DocumentRef, RootRef};
use googleapis::{
    FieldMap, doc, fields,
    google::{
        firestore::v1::{
            BatchGetDocumentsRequest, BeginTransactionRequest, CommitRequest, Document,
            DocumentMask, ExecutePipelineRequest, GetDocumentRequest, ListenRequest, Pipeline,
            RunAggregationQueryRequest, RunQueryRequest, StructuredAggregationQuery,
            StructuredPipeline, StructuredQuery, TransactionOptions, Value, Write,
            execute_pipeline_request, get_document_request, listen_request,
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
    catalog::{SUITE5_COUNTER_COUNT, SUITE5_MIN_TASK_DOCS, ScaleMode, ScenarioKey, ScenarioScale},
    wire::{RawRequest, encode_grpc_frame},
};

/// Fixed deterministic PRNG seed shared across all benchmark datasets.
pub(crate) const BENCH_SEED: u64 = 0x5EED_F12E_5702_E001;

/// Canonical database root string (`projects/bench/databases/(default)`) used across Suites 1–5.
const BENCH_ROOT: &str = "projects/bench/databases/(default)";

pub(crate) const RPC_GET_DOCUMENT: &str = "/google.firestore.v1.Firestore/GetDocument";
pub(crate) const RPC_BATCH_GET_DOCUMENTS: &str = "/google.firestore.v1.Firestore/BatchGetDocuments";
pub(crate) const RPC_COMMIT: &str = "/google.firestore.v1.Firestore/Commit";
pub(crate) const RPC_RUN_QUERY: &str = "/google.firestore.v1.Firestore/RunQuery";
pub(crate) const RPC_RUN_AGGREGATION_QUERY: &str =
    "/google.firestore.v1.Firestore/RunAggregationQuery";
pub(crate) const RPC_EXECUTE_PIPELINE: &str = "/google.firestore.v1.Firestore/ExecutePipeline";
pub(crate) const RPC_BEGIN_TRANSACTION: &str = "/google.firestore.v1.Firestore/BeginTransaction";

pub(crate) const COL_MVCC_UNTOUCHED: &str = "col_mvcc_untouched";
pub(crate) const COL_MVCC_BLOBS: &str = "col_mvcc_blobs";
pub(crate) const COL_MVCC_VERSIONS: &str = "col_mvcc_versions";
pub(crate) const COL_MVCC_NESTED_MAPS: &str = "col_mvcc_nested_maps";
pub(crate) const COL_MVCC_NESTED_SUBFIELDS: &str = "col_mvcc_nested_subfields";
pub(crate) const COL_MVCC_SET_OVERWRITE: &str = "col_mvcc_set_overwrite";
pub(crate) const COL_MVCC_SINGLE_VERSION: &str = "col_mvcc_single_version";
pub(crate) const COL_VEC_UPDATE: &str = "col_vec_update";
pub(crate) const COL_VEC_1536: &str = "col_vec_1536";
pub(crate) const COL_VEC_768: &str = "col_vec_768";
pub(crate) const COL_QUERIES_FLAT: &str = "col_queries_flat";
pub(crate) const COL_QUERIES_HIGH_TARGET: &str = "col_queries_high_target";
pub(crate) const COL_QUERIES_PARENTS: &str = "parents";
pub(crate) const COL_QUERIES_ITEMS: &str = "items";
pub(crate) const COL_INBOXES: &str = "inboxes";
pub(crate) const COL_SUBSCRIBERS: &str = "subscribers";
pub(crate) const COL_INBOX_DOCS: &str = "documents";
pub(crate) const COL_LISTEN_FEW: &str = "col_listen_few";
pub(crate) const COL_LISTEN_MANY: &str = "col_listen_many";
pub(crate) const COL_COUNTERS: &str = "col_counters";

/// Deterministic fill byte used across Suite 1 blob payloads (`mvcc/mutated_bytes_950k`).
pub(crate) const BLOB_FILL_BYTE: u8 = 0xA5;

/// Base score assigned to Suite 3 documents in `Smoke` mode.
pub(crate) const SMOKE_QUERY_BASE_SCORE: i64 = 950;

/// Deterministic SplitMix64 PRNG for repeatable benchmark data generation.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    /// Initializes a generator from `seed`.
    #[must_use]
    pub(crate) const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Advances the generator and returns the next 64-bit output.
    pub(crate) fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Returns a uniform `f64` in `[-1.0, 1.0)`.
    pub(crate) fn next_f64_signed(&mut self) -> f64 {
        let unit = ((self.next_u64() >> 11) as f64) * (1.0 / ((1u64 << 53) as f64));
        unit * 2.0 - 1.0
    }

    /// Generates an L2-normalized `f64` unit vector of length `dims`.
    ///
    /// # Panics
    ///
    /// Panics if `dims == 0`.
    pub(crate) fn unit_vector(&mut self, dims: usize) -> Vec<f64> {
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
    pub(crate) fn ascii_string(&mut self, len: usize) -> String {
        let mut out = String::with_capacity(len);
        let mut remaining = len;
        while remaining > 0 {
            let mut word = self.next_u64();
            let chunk = remaining.min(8);
            for _ in 0..chunk {
                let offset = u8::try_from((word & 0xff) % 26).unwrap_or(0);
                out.push((b'a' + offset) as char);
                word >>= 8;
            }
            remaining -= chunk;
        }
        out
    }
}

/// Keeps dynamic `DefaultAtom` string-cache entries alive across `clear_database` calls so DHAT
/// `residual_bytes` reflects real leaks rather than global atom table churn.
#[derive(Debug)]
pub struct InternedIds {
    root: RootRef,
    collections: Vec<CollectionRef>,
    documents: Vec<DocumentRef>,
}

impl InternedIds {
    /// Returns the pre-interned database [`RootRef`].
    #[must_use]
    pub fn root(&self) -> &RootRef {
        &self.root
    }

    /// Returns all pre-interned [`CollectionRef`] handles.
    #[must_use]
    pub fn collections(&self) -> &[CollectionRef] {
        &self.collections
    }

    /// Returns all pre-interned [`DocumentRef`] handles.
    #[must_use]
    pub fn documents(&self) -> &[DocumentRef] {
        &self.documents
    }
}

fn balanced_mvcc_write_docs(key: ScenarioKey) -> usize {
    match key.descriptor().scale(ScaleMode::Balanced) {
        ScenarioScale::MvccWrite { docs, .. } => docs,
        _ => unreachable!(),
    }
}

/// Parses and retains [`RootRef`], [`CollectionRef`], and [`DocumentRef`] values for the entire
/// bounded ID vocabulary across Suites 1–5 without touching `project.database(root)`.
///
/// Counts are derived directly from `Balanced`-mode [`ScenarioScale`] definitions in
/// [`crate::catalog`].
///
/// # Panics
///
/// Panics if `root` combined with the fixed static collection/document paths fails reference
/// parsing (impossible for valid `RootRef` values).
#[must_use]
pub fn pre_intern_ids(root: &RootRef) -> InternedIds {
    let mvcc_untouched_docs = balanced_mvcc_write_docs(ScenarioKey::MvccPartialUpdateUntouched);
    let mvcc_blobs_docs = balanced_mvcc_write_docs(ScenarioKey::MvccMutatedBytes950k);
    let mvcc_versions_docs = [
        ScenarioKey::MvccPointGetLatest,
        ScenarioKey::MvccPointGetReadTime,
        ScenarioKey::MvccBatchGetSingle,
    ]
    .into_iter()
    .map(|key| match key.descriptor().scale(ScaleMode::Balanced) {
        ScenarioScale::MvccPointGet { docs, .. } => docs,
        _ => unreachable!(),
    })
    .max()
    .unwrap_or(0);
    let mvcc_nested_maps_docs = balanced_mvcc_write_docs(ScenarioKey::MvccPartialUpdateNestedMaps);
    let mvcc_nested_subfields_docs =
        balanced_mvcc_write_docs(ScenarioKey::MvccPartialUpdateNestedSubfields);
    let mvcc_set_overwrite_docs =
        balanced_mvcc_write_docs(ScenarioKey::MvccSetOverwritePartialChange);
    let mvcc_single_version_docs = match ScenarioKey::MvccSingleVersionNestedMaps
        .descriptor()
        .scale(ScaleMode::Balanced)
    {
        ScenarioScale::MvccInsert { docs, .. } => docs,
        _ => unreachable!(),
    };

    let vec_update_docs = match ScenarioKey::VectorsStoragePartialUpdate
        .descriptor()
        .scale(ScaleMode::Balanced)
    {
        ScenarioScale::VectorWrite { docs, .. } => docs,
        _ => unreachable!(),
    };
    let vec_1536_docs = [
        ScenarioKey::VectorsFindNearestCosineStandard,
        ScenarioKey::VectorsFindNearestCosineEnterprise,
        ScenarioKey::VectorsFindNearestDotProduct,
        ScenarioKey::VectorsFindNearestPipeline,
    ]
    .into_iter()
    .map(|key| match key.descriptor().scale(ScaleMode::Balanced) {
        ScenarioScale::VectorSearch { docs, .. } => docs,
        _ => unreachable!(),
    })
    .max()
    .unwrap_or(0);
    let vec_768_docs = match ScenarioKey::VectorsFindNearestEuclideanPrefilter
        .descriptor()
        .scale(ScaleMode::Balanced)
    {
        ScenarioScale::VectorSearch { docs, .. } => docs,
        _ => unreachable!(),
    };

    let queries_flat_docs = [
        ScenarioKey::QueriesStructuredFull,
        ScenarioKey::QueriesStructuredProjected,
        ScenarioKey::QueriesPipelineFilterSortLimit,
        ScenarioKey::QueriesAggregationStandard,
        ScenarioKey::QueriesAggregationEnterprise,
    ]
    .into_iter()
    .map(|key| match key.descriptor().scale(ScaleMode::Balanced) {
        ScenarioScale::FlatQuery { docs, .. } | ScenarioScale::Aggregation { docs, .. } => docs,
        _ => unreachable!(),
    })
    .max()
    .unwrap_or(0);
    let (query_parents, query_items_per_parent) = match ScenarioKey::QueriesAllDescendants
        .descriptor()
        .scale(ScaleMode::Balanced)
    {
        ScenarioScale::AllDescendantsQuery {
            parents,
            items_per_parent,
            ..
        } => (parents, items_per_parent),
        _ => unreachable!(),
    };
    let (high_col_target_docs, high_col_extra_collections) =
        match ScenarioKey::QueriesHighCollectionCount
            .descriptor()
            .scale(ScaleMode::Balanced)
        {
            ScenarioScale::HighCollectionCountQuery {
                target_docs,
                extra_collections,
                ..
            } => (target_docs, extra_collections),
            _ => unreachable!(),
        };

    let listen_few_docs = match ScenarioKey::ListenersManyListenersFewDocs
        .descriptor()
        .scale(ScaleMode::Balanced)
    {
        ScenarioScale::ListenerFanOut { docs, .. } => docs,
        _ => unreachable!(),
    };
    let listen_many_docs = [
        ScenarioKey::ListenersFewListenersManyDocsEnterLeave,
        ScenarioKey::ListenersFewListenersManyDocsOrderedReset,
    ]
    .into_iter()
    .map(|key| match key.descriptor().scale(ScaleMode::Balanced) {
        ScenarioScale::ListenerEnterLeave { docs, .. }
        | ScenarioScale::ListenerOrderedReset { docs, .. } => docs,
        _ => unreachable!(),
    })
    .max()
    .unwrap_or(0);
    let (listen_cross_svc_services, listen_cross_svc_docs) =
        match ScenarioKey::ListenersCrossServiceFanOut
            .descriptor()
            .scale(ScaleMode::Balanced)
        {
            ScenarioScale::ListenerCrossServiceFanOut {
                services,
                docs_per_service,
                ..
            } => (services, docs_per_service),
            _ => unreachable!(),
        };

    let (suite5_services, suite5_docs_per_service, suite5_counters) = [
        ScenarioKey::MultiServiceSimulatedStackStandard,
        ScenarioKey::MultiServiceSimulatedStackEnterprise,
    ]
    .into_iter()
    .fold(
        (0usize, 0usize, 0usize),
        |(svcs, docs, cnts), key| match key.descriptor().scale(ScaleMode::Balanced) {
            ScenarioScale::MultiService {
                services,
                docs_per_service,
                counters,
                ..
            } => (
                svcs.max(services),
                docs.max(docs_per_service.max(SUITE5_MIN_TASK_DOCS)),
                cnts.max(counters).max(SUITE5_COUNTER_COUNT),
            ),
            _ => unreachable!(),
        },
    );

    let total_collections = 13
        + 1
        + query_parents
        + 1
        + high_col_extra_collections
        + listen_cross_svc_services
        + suite5_services
        + 1;
    let total_documents = mvcc_untouched_docs
        + mvcc_blobs_docs
        + mvcc_versions_docs
        + mvcc_nested_maps_docs
        + mvcc_nested_subfields_docs
        + mvcc_set_overwrite_docs
        + mvcc_single_version_docs
        + vec_update_docs
        + vec_1536_docs
        + vec_768_docs
        + queries_flat_docs
        + query_parents
        + (query_parents * query_items_per_parent)
        + high_col_target_docs
        + high_col_extra_collections
        + listen_few_docs
        + listen_many_docs
        + (listen_cross_svc_services * listen_cross_svc_docs)
        + (suite5_services * suite5_docs_per_service)
        + suite5_counters;

    let mut collections = Vec::with_capacity(total_collections);
    let mut documents = Vec::with_capacity(total_documents);

    let mut intern_range = |col_path: &str, count: usize, format_id: fn(usize) -> String| {
        let col_ref: CollectionRef = format!("{root}/{col_path}")
            .parse()
            .expect("valid pre-intern collection path");
        for idx in 0..count {
            let id = format_id(idx);
            let doc_ref: DocumentRef = format!("{col_ref}/{id}")
                .parse()
                .expect("valid pre-intern document path");
            documents.push(doc_ref);
        }
        collections.push(col_ref);
    };

    // Suite 1 (`mvcc`)
    intern_range(COL_MVCC_UNTOUCHED, mvcc_untouched_docs, doc_id);
    intern_range(COL_MVCC_BLOBS, mvcc_blobs_docs, doc_id);
    intern_range(COL_MVCC_VERSIONS, mvcc_versions_docs, doc_id);
    intern_range(COL_MVCC_NESTED_MAPS, mvcc_nested_maps_docs, doc_id);
    intern_range(
        COL_MVCC_NESTED_SUBFIELDS,
        mvcc_nested_subfields_docs,
        doc_id,
    );
    intern_range(COL_MVCC_SET_OVERWRITE, mvcc_set_overwrite_docs, doc_id);
    intern_range(COL_MVCC_SINGLE_VERSION, mvcc_single_version_docs, doc_id);

    // Suite 2 (`vectors`)
    intern_range(COL_VEC_UPDATE, vec_update_docs, doc_id);
    intern_range(COL_VEC_1536, vec_1536_docs, doc_id);
    intern_range(COL_VEC_768, vec_768_docs, doc_id);

    // Suite 3 (`queries`)
    intern_range(COL_QUERIES_FLAT, queries_flat_docs, doc_id);
    intern_range(COL_QUERIES_PARENTS, query_parents, doc_id);
    for parent_idx in 0..query_parents {
        let subcol = format!(
            "{COL_QUERIES_PARENTS}/{}/{COL_QUERIES_ITEMS}",
            doc_id(parent_idx)
        );
        intern_range(&subcol, query_items_per_parent, doc_id);
    }
    intern_range(COL_QUERIES_HIGH_TARGET, high_col_target_docs, doc_id);
    for inbox_idx in 0..high_col_extra_collections {
        let subcol = inbox_documents_collection(inbox_idx);
        intern_range(&subcol, 1, doc_id);
    }

    // Suite 4 (`listeners`)
    intern_range(COL_LISTEN_FEW, listen_few_docs, doc_id);
    intern_range(COL_LISTEN_MANY, listen_many_docs, doc_id);
    for svc_idx in 0..listen_cross_svc_services {
        let col = listen_service_collection(svc_idx);
        intern_range(&col, listen_cross_svc_docs, doc_id);
    }

    // Suite 5 (`multi_service`)
    for svc_idx in 0..suite5_services {
        let col = task_collection(svc_idx);
        intern_range(&col, suite5_docs_per_service, doc_id);
    }
    intern_range(COL_COUNTERS, suite5_counters, counter_id);

    InternedIds {
        root: root.clone(),
        collections,
        documents,
    }
}

/// Parses the canonical benchmark root (`projects/bench/databases/(default)`) into a [`RootRef`].
///
/// # Panics
///
/// Panics if the static `BENCH_ROOT` constant fails parsing (unreachable for valid constants).
#[must_use]
pub fn bench_root_ref() -> RootRef {
    BENCH_ROOT.parse().expect("BENCH_ROOT is a valid RootRef")
}

/// Formats `"projects/<project_id>/databases/<database_id>"` (without `/documents`) for RPC
/// `.database` fields.
#[must_use]
pub(crate) fn database_name(root: &RootRef) -> String {
    format!(
        "projects/{}/databases/{}",
        root.project_id, root.database_id
    )
}

/// Formats `"projects/<project_id>/databases/<database_id>/documents/<collection>/<doc_id>"`.
#[must_use]
pub(crate) fn doc_path(root: &RootRef, collection: &str, doc_id_str: &str) -> String {
    format!("{root}/{collection}/{doc_id_str}")
}

/// Formats canonical benchmark document IDs (`doc_0000`, ...).
#[must_use]
pub(crate) fn doc_id(idx: usize) -> String {
    format!("doc_{idx:04}")
}

/// Formats canonical Suite 5 counter document IDs (`counter_00`, ...).
#[must_use]
pub(crate) fn counter_id(idx: usize) -> String {
    format!("counter_{idx:02}")
}

/// Formats canonical Suite 5 service task collection names (`tasks_svc_0`, ...).
#[must_use]
pub(crate) fn task_collection(svc_idx: usize) -> String {
    format!("tasks_svc_{svc_idx}")
}

/// Formats canonical Suite 4 cross-service collection names (`col_listen_svc_00`, ...).
#[must_use]
pub(crate) fn listen_service_collection(svc_idx: usize) -> String {
    format!("col_listen_svc_{svc_idx:02}")
}

/// Formats nested Suite 3 inbox document subcollection paths
/// (`inboxes/doc_XXXX/subscribers/doc_0000/documents`).
#[must_use]
pub(crate) fn inbox_documents_collection(inbox_idx: usize) -> String {
    format!(
        "{COL_INBOXES}/{}/{COL_SUBSCRIBERS}/{}/{COL_INBOX_DOCS}",
        doc_id(inbox_idx),
        doc_id(0),
    )
}

fn to_i64(value: usize) -> i64 {
    i64::try_from(value).expect("benchmark count fits in i64")
}

/// Constructs a Firestore pipeline `FieldReferenceValue` expression.
#[must_use]
pub(crate) fn field_ref_value(field_path: &str) -> Value {
    Value {
        value_type: Some(ValueType::FieldReferenceValue(field_path.to_owned())),
    }
}

/// Constructs a Firestore pipeline `FunctionValue` expression.
#[must_use]
pub(crate) fn fn_value(name: &str, args: Vec<Value>) -> Value {
    Value {
        value_type: Some(ValueType::FunctionValue(Box::new(
            googleapis::google::firestore::v1::Function {
                name: name.to_owned(),
                args,
                options: HashMap::new(),
            },
        ))),
    }
}

/// Constructs a `StructuredQuery` field filter.
#[must_use]
pub(crate) fn field_filter(field_path: &str, op: field_filter::Operator, value: Value) -> Filter {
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
pub(crate) fn and_filter(filters: Vec<Filter>) -> Filter {
    Filter {
        filter_type: Some(FilterType::CompositeFilter(CompositeFilter {
            op: composite_filter::Operator::And as i32,
            filters,
        })),
    }
}

/// Constructs an `Update` write for `CommitRequest`, optionally scoped by `update_mask`.
#[must_use]
pub(crate) fn update_write(
    doc_name: String,
    fields: impl Into<FieldMap>,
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
            fields: fields.into(),
            create_time: None,
            update_time: None,
        })),
    }
}

#[must_use]
pub(crate) fn commit_request(
    database: String,
    writes: Vec<Write>,
    transaction: Vec<u8>,
) -> RawRequest {
    let req = CommitRequest {
        database,
        writes,
        transaction,
        request_options: None,
    };
    RawRequest::new(RPC_COMMIT, &req)
}

#[must_use]
fn structured_query(
    collection_id: &str,
    all_descendants: bool,
    select: Option<Projection>,
    r#where: Option<Filter>,
    order_by: Vec<Order>,
    limit: Option<i32>,
    find_nearest: Option<FindNearest>,
) -> StructuredQuery {
    StructuredQuery {
        select,
        from: vec![CollectionSelector {
            collection_id: collection_id.to_owned(),
            all_descendants,
        }],
        r#where,
        order_by,
        start_at: None,
        end_at: None,
        offset: 0,
        limit: limit.map(|value| Int32Value { value }),
        find_nearest,
    }
}

#[must_use]
fn execute_pipeline_request(root: &RootRef, stages: Vec<Stage>) -> RawRequest {
    let pipeline = StructuredPipeline {
        pipeline: Some(Pipeline { stages }),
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

/// Splits `writes` into batched `Commit` requests of at most `batch_size` writes each.
///
/// # Panics
///
/// Panics if `batch_size == 0`.
#[must_use]
pub(crate) fn batch_commit_requests(
    database: &str,
    writes: Vec<Write>,
    batch_size: usize,
) -> Vec<RawRequest> {
    assert!(batch_size > 0, "batch_size must be > 0");
    let mut requests = Vec::new();
    let mut iter = writes.into_iter().peekable();
    while iter.peek().is_some() {
        let chunk: Vec<Write> = iter.by_ref().take(batch_size).collect();
        requests.push(commit_request(database.to_owned(), chunk, Vec::new()));
    }
    requests
}

/// Allocates a fresh unshared `blob_len` `Bytes` buffer inside the call (`buf[rev % blob_len] ^=
/// 1`) and returns an encoded 5-byte gRPC `CommitRequest` frame for `mvcc/mutated_bytes_950k`.
#[must_use]
pub(crate) fn build_blob_commit_frame(doc_path: &str, rev: usize, blob_len: usize) -> Bytes {
    let mut buf = vec![BLOB_FILL_BYTE; blob_len];
    if blob_len > 0 {
        buf[rev % blob_len] ^= 1;
    }
    let blob = Bytes::from(buf);
    let database = doc_path
        .split_once("/documents/")
        .map_or(BENCH_ROOT, |(db_root, _)| db_root)
        .to_owned();
    let doc = doc!(doc_path, {
        "rev": to_i64(rev),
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
pub(crate) fn build_mvcc_untouched_seed_writes(
    root: &RootRef,
    docs: usize,
    payload_bytes: usize,
    rng: &mut SplitMix64,
) -> Vec<Write> {
    (0..docs)
        .map(|idx| {
            let name = doc_path(root, COL_MVCC_UNTOUCHED, &doc_id(idx));
            let body = rng.ascii_string(payload_bytes);
            let fields = fields!({
                "rev": 0i64,
                "body": body,
                "meta": {
                    "service": format!("svc_{}", idx % 8),
                    "region": "europe-west4",
                    "flags": { "encrypted": true, "compressed": true, "slot": to_i64(idx) },
                },
                "tags": ["mvcc", "untouched", format!("slot_{}", idx % 10)],
            });
            update_write(name, fields, None)
        })
        .collect()
}

/// Builds pre-encoded partial-update `CommitRequest` frames (`update_mask: ["rev"]`) across
/// `collection`.
#[must_use]
pub(crate) fn build_rev_partial_update_requests(
    root: &RootRef,
    collection: &str,
    docs: usize,
    updates: usize,
) -> Vec<RawRequest> {
    let db = database_name(root);
    let mut requests = Vec::with_capacity(docs * updates);
    for rev in 1..=updates {
        for idx in 0..docs {
            let name = doc_path(root, collection, &doc_id(idx));
            let write = update_write(name, fields!({ "rev": to_i64(rev) }), Some(vec!["rev"]));
            requests.push(commit_request(db.clone(), vec![write], Vec::new()));
        }
    }
    requests
}

/// Builds initial `rev = 0` seed `Write` operations for Suite 1 #2 (`col_mvcc_blobs`).
#[must_use]
pub(crate) fn build_mvcc_blob_seed_writes(
    root: &RootRef,
    docs: usize,
    blob_len: usize,
) -> Vec<Write> {
    (0..docs)
        .map(|idx| {
            let name = doc_path(root, COL_MVCC_BLOBS, &doc_id(idx));
            let blob = Bytes::from(vec![BLOB_FILL_BYTE; blob_len]);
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
/// documents in `col_mvcc_versions` for Suite 1 #3/#4/#23.
#[must_use]
pub(crate) fn build_mvcc_versions_seed_batches(
    root: &RootRef,
    docs: usize,
    revisions: usize,
    pad_bytes: usize,
) -> Vec<RawRequest> {
    let db = database_name(root);
    let mut rng = SplitMix64::new(BENCH_SEED ^ 0x0103);
    let pad = rng.ascii_string(pad_bytes);
    let mut requests = Vec::with_capacity(revisions);
    for rev in 1..=revisions {
        let writes: Vec<Write> = (0..docs)
            .map(|idx| {
                let name = doc_path(root, COL_MVCC_VERSIONS, &doc_id(idx));
                update_write(
                    name,
                    fields!({
                        "rev": to_i64(rev),
                        "pad": pad.clone(),
                    }),
                    None,
                )
            })
            .collect();
        requests.push(commit_request(db.clone(), writes, Vec::new()));
    }
    requests
}

/// Builds seed `Write` operations for Suite 1 `mvcc/partial_update_nested_maps`
/// (`col_mvcc_nested_maps`), modeling short-string nested-map task documents (~636 B logical:
/// 10 top-level fields containing 5 nested maps across 2 levels).
#[must_use]
pub(crate) fn build_mvcc_nested_maps_seed_writes(
    root: &RootRef,
    docs: usize,
    payload_bytes: usize,
    rng: &mut SplitMix64,
) -> Vec<Write> {
    build_mvcc_nested_maps_seed_writes_in(root, COL_MVCC_NESTED_MAPS, docs, payload_bytes, rng)
}

/// Builds short-string nested-map task document `Write` operations inside `collection` (~636 B
/// logical: 10 top-level fields containing 5 nested maps across 2 levels).
#[must_use]
pub(crate) fn build_mvcc_nested_maps_seed_writes_in(
    root: &RootRef,
    collection: &str,
    docs: usize,
    payload_bytes: usize,
    rng: &mut SplitMix64,
) -> Vec<Write> {
    (0..docs)
        .map(|idx| {
            let name = doc_path(root, collection, &doc_id(idx));
            let task_id = rng.ascii_string(payload_bytes);
            let correlation_id = rng.ascii_string(payload_bytes);
            let trace_id = rng.ascii_string(payload_bytes);
            let span_id = rng.ascii_string(16);
            let parent_span = rng.ascii_string(16);
            let actor = rng.ascii_string(payload_bytes);
            let entity_type = rng.ascii_string(24);
            let entity_key = rng.ascii_string(payload_bytes);
            let action = rng.ascii_string(16);
            let source = rng.ascii_string(24);
            let checksum = rng.ascii_string(payload_bytes);
            let origin = rng.ascii_string(24);
            let label_0 = rng.ascii_string(16);
            let label_1 = rng.ascii_string(16);
            let label_2 = rng.ascii_string(16);
            let fields = fields!({
                "rev": 0i64,
                "status": "pending",
                "task_id": task_id,
                "correlation_id": correlation_id,
                "error": Value::null(),
                "created_at": Value::timestamp(Timestamp {
                    seconds: 1_700_000_000 + to_i64(idx),
                    nanos: 0,
                }),
                "routing": {
                    "service": format!("svc_{:02}", idx % 35),
                    "queue": "tasks",
                    "tenant": format!("tenant_{}", idx % 8),
                    "region": "europe-west4",
                },
                "trace": {
                    "trace_id": trace_id,
                    "span_id": span_id,
                    "parent_span": parent_span,
                    "baggage": {
                        "env": "local",
                        "actor": actor,
                    },
                },
                "payload": {
                    "entity_type": entity_type,
                    "entity_key": entity_key,
                    "action": action,
                    "source": source,
                    "attempt": 1i64,
                    "metadata": {
                        "schema": "v1",
                        "checksum": checksum,
                        "origin": origin,
                    },
                },
                "labels": [label_0, label_1, label_2],
            });
            update_write(name, fields, None)
        })
        .collect()
}

/// Builds seed `Write` operations for Suite 1 `mvcc/partial_update_nested_subfields`
/// (`col_mvcc_nested_subfields`) with nested `state.{code, retry_count, log, meta}` and
/// 3-level `counters.jobs.{default, other}`.
#[must_use]
pub(crate) fn build_mvcc_nested_subfields_seed_writes(
    root: &RootRef,
    docs: usize,
    payload_bytes: usize,
    rng: &mut SplitMix64,
) -> Vec<Write> {
    (0..docs)
        .map(|idx| {
            let name = doc_path(root, COL_MVCC_NESTED_SUBFIELDS, &doc_id(idx));
            let task_id = rng.ascii_string(32);
            let log = rng.ascii_string(payload_bytes);
            let fields = fields!({
                "rev": 0i64,
                "task_id": task_id,
                "state": {
                    "code": "queued",
                    "retry_count": 0i64,
                    "log": log,
                    "meta": {
                        "worker": format!("worker_{}", idx % 8),
                        "region": "europe-west4",
                    },
                },
                "counters": {
                    "jobs": {
                        "default": {
                            "runs": 0i64,
                            "ok": 0i64,
                        },
                        "other": {
                            "runs": 0i64,
                            "ok": 0i64,
                        },
                    },
                },
            });
            update_write(name, fields, None)
        })
        .collect()
}

/// Builds pre-encoded dotted partial-update `CommitRequest` frames
/// (`update_mask: ["state.code", "state.retry_count", "counters.jobs.default.runs"]`) across
/// `col_mvcc_nested_subfields`.
#[must_use]
pub(crate) fn build_nested_subfields_partial_update_requests(
    root: &RootRef,
    docs: usize,
    updates: usize,
) -> Vec<RawRequest> {
    let db = database_name(root);
    let mut requests = Vec::with_capacity(docs * updates);
    for rev in 1..=updates {
        let code = format!("step_{}", rev % 4);
        let rev_i64 = to_i64(rev);
        for idx in 0..docs {
            let name = doc_path(root, COL_MVCC_NESTED_SUBFIELDS, &doc_id(idx));
            let write = update_write(
                name,
                fields!({
                    "state": {
                        "code": code.clone(),
                        "retry_count": rev_i64,
                    },
                    "counters": {
                        "jobs": {
                            "default": {
                                "runs": rev_i64,
                            },
                        },
                    },
                }),
                Some(vec![
                    "state.code",
                    "state.retry_count",
                    "counters.jobs.default.runs",
                ]),
            );
            requests.push(commit_request(db.clone(), vec![write], Vec::new()));
        }
    }
    requests
}

/// Builds initial seed `Write`s and full-document `set()` overwrite `CommitRequest`s
/// (`update_mask: None`) for Suite 1 `mvcc/set_overwrite_partial_change`
/// (`col_mvcc_set_overwrite`), mutating only `rev` and `state.code` across rounds while
/// repeating identical `state.log`, `state.meta`, `routing`, and `metadata` subtrees.
#[must_use]
pub(crate) fn build_mvcc_set_overwrite_workload(
    root: &RootRef,
    docs: usize,
    updates: usize,
    payload_bytes: usize,
    rng: &mut SplitMix64,
) -> (Vec<Write>, Vec<RawRequest>) {
    struct DocTemplate {
        name:     String,
        log:      String,
        meta:     Value,
        routing:  Value,
        metadata: Value,
    }

    let make_fields = |tpl: &DocTemplate, rev: i64, code: String| {
        fields!({
            "rev": rev,
            "state": {
                "code": code,
                "log": tpl.log.clone(),
                "meta": tpl.meta.clone(),
            },
            "routing": tpl.routing.clone(),
            "metadata": tpl.metadata.clone(),
        })
    };

    let templates: Vec<DocTemplate> = (0..docs)
        .map(|idx| DocTemplate {
            name:     doc_path(root, COL_MVCC_SET_OVERWRITE, &doc_id(idx)),
            log:      rng.ascii_string(payload_bytes),
            meta:     Value::map(fields!({
                "worker": format!("worker_{}", idx % 8),
                "region": "europe-west4",
            })),
            routing:  Value::map(fields!({
                "service": format!("svc_{:02}", idx % 35),
                "queue": "tasks",
            })),
            metadata: Value::map(fields!({
                "schema": "v1",
                "tenant": format!("tenant_{}", idx % 8),
            })),
        })
        .collect();

    let seed_writes = templates
        .iter()
        .map(|tpl| {
            let fields = make_fields(tpl, 0, "queued".to_owned());
            update_write(tpl.name.clone(), fields, None)
        })
        .collect();

    let db = database_name(root);
    let mut requests = Vec::with_capacity(docs * updates);
    for rev in 1..=updates {
        let code = format!("step_{}", rev % 4);
        let rev_i64 = to_i64(rev);
        for tpl in &templates {
            let fields = make_fields(tpl, rev_i64, code.clone());
            let write = update_write(tpl.name.clone(), fields, None);
            requests.push(commit_request(db.clone(), vec![write], Vec::new()));
        }
    }

    (seed_writes, requests)
}

/// Builds pre-encoded partial-update `CommitRequest` frames (`update_mask: ["rev", "status"]`)
/// across `col_mvcc_nested_maps`.
#[must_use]
pub(crate) fn build_nested_maps_partial_update_requests(
    root: &RootRef,
    docs: usize,
    updates: usize,
) -> Vec<RawRequest> {
    let db = database_name(root);
    let mut requests = Vec::with_capacity(docs * updates);
    for rev in 1..=updates {
        let status = format!("step_{}", rev % 4);
        for idx in 0..docs {
            let name = doc_path(root, COL_MVCC_NESTED_MAPS, &doc_id(idx));
            let write = update_write(
                name,
                fields!({
                    "rev": to_i64(rev),
                    "status": status.clone(),
                }),
                Some(vec!["rev", "status"]),
            );
            requests.push(commit_request(db.clone(), vec![write], Vec::new()));
        }
    }
    requests
}

/// Builds a pre-encoded `GetDocumentRequest` (latest when `read_time` is `None`).
#[must_use]
pub(crate) fn build_get_document_request(
    doc_name: String,
    read_time: Option<Timestamp>,
) -> RawRequest {
    let req = GetDocumentRequest {
        name: doc_name,
        mask: None,
        consistency_selector: read_time.map(get_document_request::ConsistencySelector::ReadTime),
        request_options: None,
    };
    RawRequest::new(RPC_GET_DOCUMENT, &req)
}

/// Builds a pre-encoded unfiltered `RunQueryRequest` scanning `collection`.
#[must_use]
pub(crate) fn build_collection_scan_request(root: &RootRef, collection: &str) -> RawRequest {
    let req = RunQueryRequest {
        parent: root.to_string(),
        explain_options: None,
        query_type: Some(run_query_request::QueryType::StructuredQuery(
            structured_query(collection, false, None, None, Vec::new(), None, None),
        )),
        consistency_selector: None,
        request_options: None,
    };
    RawRequest::new(RPC_RUN_QUERY, &req)
}

/// Builds a pre-encoded `BatchGetDocumentsRequest` for `documents`.
#[must_use]
pub(crate) fn build_batch_get_documents_request(
    root: &RootRef,
    documents: Vec<String>,
) -> RawRequest {
    let req = BatchGetDocumentsRequest {
        database: database_name(root),
        documents,
        mask: None,
        consistency_selector: None,
        request_options: None,
    };
    RawRequest::new(RPC_BATCH_GET_DOCUMENTS, &req)
}

/// Builds Suite 2 document seed writes (`embedding`, `category`, `rev`, optional `pad`).
#[must_use]
pub(crate) fn build_vector_seed_writes(
    root: &RootRef,
    collection: &str,
    docs: usize,
    dims: usize,
    category_mod: usize,
    payload_bytes: usize,
    rng: &mut SplitMix64,
) -> Vec<Write> {
    let effective_mod = category_mod.max(1);
    (0..docs)
        .map(|idx| {
            let name = doc_path(root, collection, &doc_id(idx));
            let embedding = Value::vector(rng.unit_vector(dims));
            let category = format!("c{}", idx % effective_mod);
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

/// Builds a pre-encoded `RunQueryRequest` for Suite 2 `findNearest` scenarios (#6–#9).
#[must_use]
pub(crate) fn build_find_nearest_query_request(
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
    let find_nearest = FindNearest {
        vector_field: Some(FieldReference {
            field_path: "embedding".to_owned(),
        }),
        query_vector: Some(Value::vector(query_vec)),
        distance_measure: measure as i32,
        limit: Some(Int32Value { value: limit }),
        distance_result_field: "dist".to_owned(),
        distance_threshold: None,
    };
    let req = RunQueryRequest {
        parent: root.to_string(),
        explain_options: None,
        query_type: Some(run_query_request::QueryType::StructuredQuery(
            structured_query(
                collection,
                false,
                None,
                r#where,
                Vec::new(),
                None,
                Some(find_nearest),
            ),
        )),
        consistency_selector: None,
        request_options: None,
    };
    RawRequest::new(RPC_RUN_QUERY, &req)
}

/// Builds a pre-encoded `ExecutePipelineRequest` for Suite 2 #10 (`collection` -> `find_nearest`).
#[must_use]
pub(crate) fn build_find_nearest_pipeline_request(
    root: &RootRef,
    collection: &str,
    query_vec: Vec<f64>,
    limit: i64,
) -> RawRequest {
    let normalized_col = format!("/{}", collection.trim_start_matches('/'));
    execute_pipeline_request(
        root,
        vec![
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
    )
}

/// Builds Suite 3 flat document seed writes in `collection`.
#[must_use]
pub(crate) fn build_queries_flat_seed_writes(
    root: &RootRef,
    collection: &str,
    docs: usize,
    payload_bytes: usize,
    mode: ScaleMode,
    rng: &mut SplitMix64,
) -> Vec<Write> {
    (0..docs)
        .map(|idx| {
            let name = doc_path(root, collection, &doc_id(idx));
            let (bucket, score) = if matches!(mode, ScaleMode::Smoke) {
                (3i64, SMOKE_QUERY_BASE_SCORE + to_i64(idx))
            } else {
                (to_i64(idx % 10), to_i64((idx * 73) % 1000 + 1))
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

/// Builds Suite 3 seed writes for `QueriesHighCollectionCount`: `target_docs` flat documents in
/// `col_queries_high_target` plus `extra_collections` 1-doc nested subcollections under
/// `inboxes/doc_XXXX/subscribers/doc_0000/documents/doc_0000`.
#[must_use]
pub(crate) fn build_high_collection_count_seed_writes(
    root: &RootRef,
    target_docs: usize,
    extra_collections: usize,
    payload_bytes: usize,
    mode: ScaleMode,
    rng: &mut SplitMix64,
) -> Vec<Write> {
    let mut writes = build_queries_flat_seed_writes(
        root,
        COL_QUERIES_HIGH_TARGET,
        target_docs,
        payload_bytes,
        mode,
        rng,
    );
    writes.reserve(extra_collections);
    for idx in 0..extra_collections {
        let subcol = inbox_documents_collection(idx);
        let name = doc_path(root, &subcol, &doc_id(0));
        let fields = fields!({
            "delivered": true,
            "seq": to_i64(idx),
        });
        writes.push(update_write(name, fields, None));
    }
    writes
}

/// Builds Suite 3 subcollection seed writes (`parents/doc_XXXX/items/doc_YYYY`) for #13.
#[must_use]
pub(crate) fn build_queries_subcollection_seed_writes(
    root: &RootRef,
    parents: usize,
    docs_per_parent: usize,
    mode: ScaleMode,
) -> Vec<Write> {
    let mut writes = Vec::with_capacity(parents * docs_per_parent);
    for parent_idx in 0..parents {
        let subcol = format!(
            "{COL_QUERIES_PARENTS}/{}/{COL_QUERIES_ITEMS}",
            doc_id(parent_idx)
        );
        for doc_idx in 0..docs_per_parent {
            let name = doc_path(root, &subcol, &doc_id(doc_idx));
            let score = if matches!(mode, ScaleMode::Smoke) {
                SMOKE_QUERY_BASE_SCORE + to_i64(parent_idx * docs_per_parent + doc_idx)
            } else {
                to_i64(((parent_idx * 131 + doc_idx * 73) % 1000) + 1)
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

/// Builds a pre-encoded `RunQueryRequest` for Suite 3 flat queries (full or `bucket`, `score`
/// projection) against `collection`.
#[must_use]
pub(crate) fn build_structured_flat_query_request(
    root: &RootRef,
    collection: &str,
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
    let order_by = vec![Order {
        field:     Some(FieldReference {
            field_path: "score".to_owned(),
        }),
        direction: Direction::Descending as i32,
    }];
    let req = RunQueryRequest {
        parent: root.to_string(),
        explain_options: None,
        query_type: Some(run_query_request::QueryType::StructuredQuery(
            structured_query(
                collection,
                false,
                select,
                Some(filter),
                order_by,
                Some(limit),
                None,
            ),
        )),
        consistency_selector: None,
        request_options: None,
    };
    RawRequest::new(RPC_RUN_QUERY, &req)
}

/// Builds a pre-encoded `RunQueryRequest` for Suite 3 #13 (`all_descendants: true` on `items`).
#[must_use]
pub(crate) fn build_all_descendants_query_request(root: &RootRef, limit: i32) -> RawRequest {
    let filter = field_filter(
        "score",
        field_filter::Operator::GreaterThanOrEqual,
        Value::integer(SMOKE_QUERY_BASE_SCORE),
    );
    let order_by = vec![Order {
        field:     Some(FieldReference {
            field_path: "score".to_owned(),
        }),
        direction: Direction::Descending as i32,
    }];
    let req = RunQueryRequest {
        parent: root.to_string(),
        explain_options: None,
        query_type: Some(run_query_request::QueryType::StructuredQuery(
            structured_query(
                COL_QUERIES_ITEMS,
                true,
                None,
                Some(filter),
                order_by,
                Some(limit),
                None,
            ),
        )),
        consistency_selector: None,
        request_options: None,
    };
    RawRequest::new(RPC_RUN_QUERY, &req)
}

/// Builds a pre-encoded unordered `RunAggregationQueryRequest` (`COUNT`, `SUM`, `AVG`) for #14/#15.
#[must_use]
pub(crate) fn build_aggregation_query_request(root: &RootRef) -> RawRequest {
    let inner = structured_query(
        COL_QUERIES_FLAT,
        false,
        None,
        Some(field_filter(
            "bucket",
            field_filter::Operator::Equal,
            Value::integer(3),
        )),
        Vec::new(),
        None,
        None,
    );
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
                        inner,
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
pub(crate) fn build_queries_pipeline_request(root: &RootRef, limit: i64) -> RawRequest {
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
    execute_pipeline_request(
        root,
        vec![
            Stage {
                name:    "collection".to_owned(),
                args:    vec![Value::reference(format!("/{COL_QUERIES_FLAT}"))],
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
    )
}

/// Builds Suite 4 seed writes (`epoch`, `active`, `rank`, `pad`).
#[must_use]
pub(crate) fn build_listeners_seed_writes(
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
                "rank": to_i64(idx),
                "pad": rng.ascii_string(payload_bytes),
            });
            update_write(name, fields, None)
        })
        .collect()
}

/// Builds an encoded `ListenRequest` frame subscribing to a single document (`target_id = 1`).
#[must_use]
pub(crate) fn build_listen_doc_frame(root: &RootRef, doc_name: String) -> Bytes {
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
pub(crate) fn build_listen_query_frame(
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
                    query_type: Some(query_target::QueryType::StructuredQuery(structured_query(
                        collection, false, None, filter, orders, limit, None,
                    ))),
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
pub(crate) fn build_listeners_few_round_commits(
    root: &RootRef,
    docs: usize,
    rounds: usize,
) -> Vec<RawRequest> {
    let db = database_name(root);
    (0..rounds)
        .map(|round| {
            let epoch = to_i64(round + 1);
            let writes = (0..docs)
                .map(|idx| {
                    let name = doc_path(root, COL_LISTEN_FEW, &doc_id(idx));
                    update_write(name, fields!({ "epoch": epoch }), Some(vec!["epoch"]))
                })
                .collect();
            commit_request(db.clone(), writes, Vec::new())
        })
        .collect()
}

/// Builds `CommitRequest` rounds toggling `col_listen_many/doc_0001` `active` in/out for #18.
#[must_use]
pub(crate) fn build_listeners_enter_leave_round_commits(
    root: &RootRef,
    rounds: usize,
) -> Vec<RawRequest> {
    let db = database_name(root);
    let doc_name = doc_path(root, COL_LISTEN_MANY, &doc_id(1));
    (0..rounds)
        .map(|round| {
            let active = round % 2 == 0;
            let write = update_write(
                doc_name.clone(),
                fields!({
                    "active": active,
                    "epoch": to_i64(round + 1),
                }),
                Some(vec!["active", "epoch"]),
            );
            commit_request(db.clone(), vec![write], Vec::new())
        })
        .collect()
}

/// Builds `CommitRequest` rounds updating matched `col_listen_many/doc_0000` `rank` for #19.
#[must_use]
pub(crate) fn build_listeners_ordered_reset_round_commits(
    root: &RootRef,
    rounds: usize,
) -> Vec<RawRequest> {
    let db = database_name(root);
    let doc_name = doc_path(root, COL_LISTEN_MANY, &doc_id(0));
    (0..rounds)
        .map(|round| {
            let step = to_i64(round + 1);
            let write = update_write(
                doc_name.clone(),
                fields!({
                    "rank": step,
                    "epoch": step,
                }),
                Some(vec!["rank", "epoch"]),
            );
            commit_request(db.clone(), vec![write], Vec::new())
        })
        .collect()
}

/// Builds `rounds * services` single-doc `CommitRequest`s (round `r`, service `s`) updating
/// `col_listen_svc_{s:02}/doc_0000` `epoch` to `r + 1` with `update_mask: ["epoch"]`.
#[must_use]
pub(crate) fn build_listeners_cross_service_round_commits(
    root: &RootRef,
    services: usize,
    rounds: usize,
) -> Vec<RawRequest> {
    let db = database_name(root);
    let mut requests = Vec::with_capacity(rounds * services);
    for round in 0..rounds {
        let epoch = to_i64(round + 1);
        for svc_idx in 0..services {
            let name = doc_path(root, &listen_service_collection(svc_idx), &doc_id(0));
            let write = update_write(name, fields!({ "epoch": epoch }), Some(vec!["epoch"]));
            requests.push(commit_request(db.clone(), vec![write], Vec::new()));
        }
    }
    requests
}

/// Builds one atomic multi-service barrier `CommitRequest` updating
/// `col_listen_svc_{s:02}/doc_0000` `epoch` to `epoch` across `0..services` with
/// `update_mask: ["epoch"]` so all service listeners drain the final round's cross-service
/// broadcast tail before timing or DHAT capture ends.
#[must_use]
pub(crate) fn build_listeners_cross_service_barrier_commit(
    root: &RootRef,
    services: usize,
    epoch: usize,
) -> RawRequest {
    let db = database_name(root);
    let epoch_val = to_i64(epoch);
    let writes = (0..services)
        .map(|svc_idx| {
            let name = doc_path(root, &listen_service_collection(svc_idx), &doc_id(0));
            update_write(name, fields!({ "epoch": epoch_val }), Some(vec!["epoch"]))
        })
        .collect();
    commit_request(db, writes, Vec::new())
}

/// Builds Suite 5 seed `CommitRequest` batches (`tasks_svc_0..services`, guaranteeing
/// `>= SUITE5_MIN_TASK_DOCS` docs per service collection, plus `col_counters/counter_00..`).
#[must_use]
pub(crate) fn build_suite5_seed_batches(
    root: &RootRef,
    services: usize,
    docs_per_service: usize,
    payload_bytes: usize,
    counters: usize,
    rng: &mut SplitMix64,
) -> Vec<RawRequest> {
    let db = database_name(root);
    let effective_docs = docs_per_service.max(SUITE5_MIN_TASK_DOCS);
    let mut writes = Vec::with_capacity(services * effective_docs + counters);

    for svc_idx in 0..services {
        let col = task_collection(svc_idx);
        for doc_idx in 0..effective_docs {
            let name = doc_path(root, &col, &doc_id(doc_idx));
            let status = if doc_idx % 2 == 0 { "created" } else { "done" };
            let fields = fields!({
                "status": status,
                "svc": to_i64(svc_idx),
                "seq": 0i64,
                "payload": rng.ascii_string(payload_bytes),
            });
            writes.push(update_write(name, fields, None));
        }
    }

    for counter_idx in 0..counters {
        let name = doc_path(root, COL_COUNTERS, &counter_id(counter_idx));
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
pub(crate) fn build_suite5_listen_frame(root: &RootRef, svc_idx: usize) -> Bytes {
    build_listen_query_frame(
        root,
        &task_collection(svc_idx),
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
pub(crate) fn build_suite5_task_batch_commit(
    root: &RootRef,
    svc_idx: usize,
    doc0_status: &str,
    seq: i64,
) -> RawRequest {
    let col = task_collection(svc_idx);
    let writes = (0..SUITE5_MIN_TASK_DOCS)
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
    commit_request(database_name(root), writes, Vec::new())
}

/// Builds a Suite 5 `read_time` `RunQueryRequest` on `tasks_svc_{svc_idx}` (`where status ==
/// "created"`).
#[must_use]
pub(crate) fn build_suite5_read_time_query(
    root: &RootRef,
    svc_idx: usize,
    read_time: Timestamp,
) -> RawRequest {
    let col = task_collection(svc_idx);
    let req = RunQueryRequest {
        parent: root.to_string(),
        explain_options: None,
        query_type: Some(run_query_request::QueryType::StructuredQuery(
            structured_query(
                &col,
                false,
                None,
                Some(field_filter(
                    "status",
                    field_filter::Operator::Equal,
                    Value::string("created"),
                )),
                Vec::new(),
                None,
                None,
            ),
        )),
        consistency_selector: Some(run_query_request::ConsistencySelector::ReadTime(read_time)),
        request_options: None,
    };
    RawRequest::new(RPC_RUN_QUERY, &req)
}

/// Builds a non-transactional `GetDocumentRequest` on `col_counters/counter_{counter_idx:02}`.
#[must_use]
pub(crate) fn build_suite5_point_get_counter(root: &RootRef, counter_idx: usize) -> RawRequest {
    build_get_document_request(doc_path(root, COL_COUNTERS, &counter_id(counter_idx)), None)
}

/// Builds a `BeginTransactionRequest` for a ReadWrite transaction (optionally retrying
/// `retry_transaction`).
#[must_use]
pub(crate) fn build_begin_rw_txn_request(root: &RootRef, retry_transaction: Vec<u8>) -> RawRequest {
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
pub(crate) fn build_get_counter_in_txn_request(
    root: &RootRef,
    counter_idx: usize,
    txn_id: Vec<u8>,
) -> RawRequest {
    let req = GetDocumentRequest {
        name: doc_path(root, COL_COUNTERS, &counter_id(counter_idx)),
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
pub(crate) fn build_commit_counter_in_txn_request(
    root: &RootRef,
    counter_idx: usize,
    count: i64,
    worker_idx: usize,
    txn_id: Vec<u8>,
) -> RawRequest {
    let name = doc_path(root, COL_COUNTERS, &counter_id(counter_idx));
    let write = update_write(
        name,
        fields!({
            "count": count,
            "updated_by": to_i64(worker_idx),
        }),
        None,
    );
    commit_request(database_name(root), vec![write], txn_id)
}
