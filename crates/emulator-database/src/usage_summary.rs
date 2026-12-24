use std::{
    collections::{BTreeMap, HashMap, hash_map::Entry},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use googleapis::{
    FieldMap,
    google::firestore::v1::{Value, value::ValueType},
};
use serde::{Deserialize, Serialize};

use crate::{
    FirestoreDatabase, FirestoreProject, GenericDatabaseError,
    config::DatabaseSettings,
    database::{
        collection::Collection,
        document::{DocumentMeta, DocumentVersion},
    },
    error::Result,
    reference::RootRef,
    telemetry::ProjectTelemetrySnapshot,
};

const VERSION_CANCEL_CHECK_INTERVAL: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectUsageSummary {
    pub live_databases: Vec<DatabaseUsageSummary>,
    pub telemetry:      ProjectTelemetrySnapshot,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseUsageSummary {
    pub name: RootRef,
    pub settings: DatabaseSettings,
    pub active_transactions: usize,
    pub active_pessimistic_transactions: usize,
    pub active_listeners: usize,
    pub contended_documents: usize,
    pub collection_template_count: u64,
    pub collection_instances: u64,
    pub live_documents: u64,
    pub deleted_tombstone_documents: u64,
    pub empty_document_shells: u64,
    pub total_versions: u64,
    pub stored_versions: u64,
    pub deleted_tombstones: u64,
    pub max_versions_per_document: u64,
    pub version_depth_histogram: VersionDepthHistogram,
    pub live_payload: PayloadBreakdown,
    pub all_versions_payload: PayloadBreakdown,
    pub adjacent_version_comparisons: AdjacentVersionComparisons,
    pub collections: Vec<CollectionTemplateUsage>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CollectionTemplateUsage {
    pub path_template: String,
    pub collection_instances: u64,
    pub live_documents: u64,
    pub deleted_tombstone_documents: u64,
    pub empty_document_shells: u64,
    pub total_versions: u64,
    pub stored_versions: u64,
    pub deleted_tombstones: u64,
    pub max_versions_per_document: u64,
    pub version_depth_histogram: VersionDepthHistogram,
    pub live_payload: PayloadBreakdown,
    pub all_versions_payload: PayloadBreakdown,
    pub adjacent_version_comparisons: AdjacentVersionComparisons,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionDepthHistogram {
    #[serde(rename = "0")]
    pub zero: u64,
    #[serde(rename = "1")]
    pub one: u64,
    #[serde(rename = "2-4")]
    pub two_to_four: u64,
    #[serde(rename = "5-16")]
    pub five_to_sixteen: u64,
    #[serde(rename = "17-64")]
    pub seventeen_to_sixty_four: u64,
    #[serde(rename = "65-256")]
    pub sixty_five_to_256: u64,
    #[serde(rename = "257-1024")]
    pub two_fifty_seven_to_1024: u64,
    #[serde(rename = "1025+")]
    pub one_thousand_twenty_five_plus: u64,
}

impl VersionDepthHistogram {
    fn record(&mut self, versions: usize) {
        let slot = match versions {
            0 => &mut self.zero,
            1 => &mut self.one,
            2..=4 => &mut self.two_to_four,
            5..=16 => &mut self.five_to_sixteen,
            17..=64 => &mut self.seventeen_to_sixty_four,
            65..=256 => &mut self.sixty_five_to_256,
            257..=1024 => &mut self.two_fifty_seven_to_1024,
            _ => &mut self.one_thousand_twenty_five_plus,
        };
        *slot = slot.saturating_add(1);
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PayloadBreakdown {
    pub field_key_bytes: u64,
    pub total_logical_bytes: u64,
    pub unique_bytes_blobs: u64,
    pub unique_bytes_backing_bytes: u64,
    pub unique_vectors: u64,
    pub unique_vector_backing_bytes: u64,
    pub by_value_type: ValueTypeBreakdown,
    pub vector_dimensions: BTreeMap<usize, u64>,
}

impl PayloadBreakdown {
    fn add_field_key_bytes(&mut self, bytes: u64) {
        self.field_key_bytes = self.field_key_bytes.saturating_add(bytes);
        self.total_logical_bytes = self.total_logical_bytes.saturating_add(bytes);
    }

    fn record_value_type(&mut self, bucket: ValueBucket, logical_bytes: u64) {
        self.by_value_type.record(bucket, logical_bytes);
        self.total_logical_bytes = self.total_logical_bytes.saturating_add(logical_bytes);
    }

    fn record_vector_dims(&mut self, dims: usize) {
        let entry = self.vector_dimensions.entry(dims).or_insert(0);
        *entry = entry.saturating_add(1);
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValueTypeMetrics {
    pub count: u64,
    pub logical_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValueTypeBreakdown {
    pub null: ValueTypeMetrics,
    pub boolean: ValueTypeMetrics,
    pub integer: ValueTypeMetrics,
    pub double: ValueTypeMetrics,
    pub timestamp: ValueTypeMetrics,
    pub string: ValueTypeMetrics,
    pub bytes: ValueTypeMetrics,
    pub reference: ValueTypeMetrics,
    pub geo_point: ValueTypeMetrics,
    pub array: ValueTypeMetrics,
    pub map: ValueTypeMetrics,
    pub vector: ValueTypeMetrics,
    pub other: ValueTypeMetrics,
}

impl ValueTypeBreakdown {
    fn record(&mut self, bucket: ValueBucket, logical_bytes: u64) {
        let slot = match bucket {
            ValueBucket::Null => &mut self.null,
            ValueBucket::Boolean => &mut self.boolean,
            ValueBucket::Integer => &mut self.integer,
            ValueBucket::Double => &mut self.double,
            ValueBucket::Timestamp => &mut self.timestamp,
            ValueBucket::String => &mut self.string,
            ValueBucket::Bytes => &mut self.bytes,
            ValueBucket::Reference => &mut self.reference,
            ValueBucket::GeoPoint => &mut self.geo_point,
            ValueBucket::Array => &mut self.array,
            ValueBucket::Map => &mut self.map,
            ValueBucket::Vector => &mut self.vector,
            ValueBucket::Other => &mut self.other,
        };
        slot.count = slot.count.saturating_add(1);
        slot.logical_bytes = slot.logical_bytes.saturating_add(logical_bytes);
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdjacentVersionComparisons {
    pub compared_transitions: u64,
    pub compared_fields: u64,
    pub unchanged_fields: u64,
    pub compared_logical_bytes: u64,
    pub unchanged_logical_bytes: u64,
    pub compared_deep_cloned_logical_bytes: u64,
    pub unchanged_deep_cloned_logical_bytes: u64,
}

impl AdjacentVersionComparisons {
    fn record_field(&mut self, entry_bytes: u64, deep_cloned_bytes: u64, unchanged: bool) {
        self.compared_fields = self.compared_fields.saturating_add(1);
        self.compared_logical_bytes = self.compared_logical_bytes.saturating_add(entry_bytes);
        self.compared_deep_cloned_logical_bytes = self
            .compared_deep_cloned_logical_bytes
            .saturating_add(deep_cloned_bytes);
        if unchanged {
            self.unchanged_fields = self.unchanged_fields.saturating_add(1);
            self.unchanged_logical_bytes = self.unchanged_logical_bytes.saturating_add(entry_bytes);
            self.unchanged_deep_cloned_logical_bytes = self
                .unchanged_deep_cloned_logical_bytes
                .saturating_add(deep_cloned_bytes);
        }
    }
}

#[derive(Clone, Copy)]
enum ValueBucket {
    Null,
    Boolean,
    Integer,
    Double,
    Timestamp,
    String,
    Bytes,
    Reference,
    GeoPoint,
    Array,
    Map,
    Vector,
    Other,
}

pub(crate) fn structural_collection_template(collection_id: &str) -> String {
    let mut out = String::with_capacity(collection_id.len());
    for (idx, seg) in collection_id.split('/').enumerate() {
        if idx > 0 {
            out.push('/');
        }
        if idx % 2 == 1 {
            out.push_str("{doc}");
        } else {
            out.push_str(seg);
        }
    }
    out
}

struct CancelOnDrop {
    flag:     Arc<AtomicBool>,
    disarmed: bool,
}

impl CancelOnDrop {
    fn new(flag: Arc<AtomicBool>) -> Self {
        Self {
            flag,
            disarmed: false,
        }
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if !self.disarmed {
            self.flag.store(true, Ordering::Release);
        }
    }
}

fn cancelled_err() -> GenericDatabaseError {
    GenericDatabaseError::Cancelled("Usage summary scan cancelled by client".to_owned())
}

pub(crate) async fn collect_project_usage_summary(
    project: &FirestoreProject,
    targets: Option<&[RootRef]>,
) -> Result<ProjectUsageSummary> {
    // 0. Validate explicit `?database=` targets before contending on the single-flight scan lock so
    //    `GET` and `HEAD` report `404 Not Found` consistently before `409 Conflict`.
    if let Some(roots) = targets {
        project.validate_existing_databases(roots).await?;
    }

    // 1. Single-flight guard: reject overlapping scans immediately without queueing.
    let permit = project
        .usage_summary_semaphore
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            GenericDatabaseError::aborted("A usage summary scan is already in progress")
        })?;

    // 2. Single databases read lock resolving targets and all live databases.
    let (target_dbs, all_dbs) = project.resolve_databases_for_usage_summary(targets).await?;

    // 3. Reap due transactions unconditionally across all live databases.
    for db in all_dbs {
        db.reap_transactions_if_due();
    }

    // 4. Skip spawn_blocking when zero target databases remain.
    if target_dbs.is_empty() {
        drop(permit);
        let telemetry = project.telemetry_snapshot();
        return Ok(ProjectUsageSummary {
            live_databases: Vec::new(),
            telemetry,
        });
    }

    // 5. Arm cancellation guard and run the scan on a single blocking worker.
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut cancel_guard = CancelOnDrop::new(Arc::clone(&cancelled));
    let worker_cancelled = Arc::clone(&cancelled);
    #[cfg(test)]
    let doc_hook = project.usage_summary_doc_hook();

    let join_res = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        scan_databases_blocking(
            target_dbs,
            &worker_cancelled,
            #[cfg(test)]
            doc_hook.as_deref(),
        )
    })
    .await;
    cancel_guard.disarm();

    let live_databases = join_res.map_err(|err| {
        GenericDatabaseError::internal(format!("usage summary blocking scan failed: {err}"))
    })??;
    let telemetry = project.telemetry_snapshot();
    Ok(ProjectUsageSummary {
        live_databases,
        telemetry,
    })
}

fn record_unique_span(
    seen: &mut HashMap<(usize, usize), bool>,
    key: (usize, usize),
    byte_len: u64,
    is_live: bool,
    (all_count, all_bytes): (&mut u64, &mut u64),
    (live_count, live_bytes): (&mut u64, &mut u64),
) {
    match seen.entry(key) {
        Entry::Vacant(e) => {
            e.insert(is_live);
            *all_count = all_count.saturating_add(1);
            *all_bytes = all_bytes.saturating_add(byte_len);
            if is_live {
                *live_count = live_count.saturating_add(1);
                *live_bytes = live_bytes.saturating_add(byte_len);
            }
        }
        Entry::Occupied(mut e) => {
            if is_live && !*e.get() {
                *e.get_mut() = true;
                *live_count = live_count.saturating_add(1);
                *live_bytes = live_bytes.saturating_add(byte_len);
            }
        }
    }
}

struct ScanPayloadContext<'a> {
    col_all: &'a mut PayloadBreakdown,
    col_live: &'a mut PayloadBreakdown,
    db_all: &'a mut PayloadBreakdown,
    db_live: &'a mut PayloadBreakdown,
    bytes_seen_template: &'a mut HashMap<(usize, usize), bool>,
    vectors_seen_template: &'a mut HashMap<(usize, usize), bool>,
    bytes_seen_db: &'a mut HashMap<(usize, usize), bool>,
    vectors_seen_db: &'a mut HashMap<(usize, usize), bool>,
    is_live: bool,
}

impl ScanPayloadContext<'_> {
    fn add_field_key_bytes(&mut self, bytes: u64) {
        self.col_all.add_field_key_bytes(bytes);
        self.db_all.add_field_key_bytes(bytes);
        if self.is_live {
            self.col_live.add_field_key_bytes(bytes);
            self.db_live.add_field_key_bytes(bytes);
        }
    }

    fn record_value_type(&mut self, bucket: ValueBucket, logical_bytes: u64) {
        self.col_all.record_value_type(bucket, logical_bytes);
        self.db_all.record_value_type(bucket, logical_bytes);
        if self.is_live {
            self.col_live.record_value_type(bucket, logical_bytes);
            self.db_live.record_value_type(bucket, logical_bytes);
        }
    }

    fn record_vector_dims(&mut self, dims: usize) {
        self.col_all.record_vector_dims(dims);
        self.db_all.record_vector_dims(dims);
        if self.is_live {
            self.col_live.record_vector_dims(dims);
            self.db_live.record_vector_dims(dims);
        }
    }

    fn record_bytes_span(&mut self, ptr: usize, len: usize) {
        let key = (ptr, len);
        let byte_len = len as u64;
        record_unique_span(
            self.bytes_seen_template,
            key,
            byte_len,
            self.is_live,
            (
                &mut self.col_all.unique_bytes_blobs,
                &mut self.col_all.unique_bytes_backing_bytes,
            ),
            (
                &mut self.col_live.unique_bytes_blobs,
                &mut self.col_live.unique_bytes_backing_bytes,
            ),
        );
        record_unique_span(
            self.bytes_seen_db,
            key,
            byte_len,
            self.is_live,
            (
                &mut self.db_all.unique_bytes_blobs,
                &mut self.db_all.unique_bytes_backing_bytes,
            ),
            (
                &mut self.db_live.unique_bytes_blobs,
                &mut self.db_live.unique_bytes_backing_bytes,
            ),
        );
    }

    fn record_vector_span(&mut self, ptr: usize, dims: usize) {
        let key = (ptr, dims);
        let byte_len = (dims as u64).saturating_mul(8);
        record_unique_span(
            self.vectors_seen_template,
            key,
            byte_len,
            self.is_live,
            (
                &mut self.col_all.unique_vectors,
                &mut self.col_all.unique_vector_backing_bytes,
            ),
            (
                &mut self.col_live.unique_vectors,
                &mut self.col_live.unique_vector_backing_bytes,
            ),
        );
        record_unique_span(
            self.vectors_seen_db,
            key,
            byte_len,
            self.is_live,
            (
                &mut self.db_all.unique_vectors,
                &mut self.db_all.unique_vector_backing_bytes,
            ),
            (
                &mut self.db_live.unique_vectors,
                &mut self.db_live.unique_vector_backing_bytes,
            ),
        );
    }
}

#[derive(Clone, Copy)]
enum PairState<'v> {
    Unshared,
    SharedAncestor,
    Paired(&'v Value),
}

impl PairState<'_> {
    fn leaf_deep_cloned(self, logical: u64) -> u64 {
        match self {
            Self::SharedAncestor => 0,
            Self::Unshared | Self::Paired(_) => logical,
        }
    }
}

fn push_uniform_map_children<'v>(
    fields: &'v FieldMap,
    child_state: PairState<'v>,
    val_stack: &mut Vec<(&'v Value, PairState<'v>)>,
) -> u64 {
    let mut key_bytes: u64 = 0;
    for (child_k, child_v) in fields {
        key_bytes = key_bytes.saturating_add(child_k.len() as u64);
        val_stack.push((child_v, child_state));
    }
    key_bytes
}

fn walk_value_iterative<'v>(
    root: &'v Value,
    initial_state: PairState<'v>,
    val_stack: &mut Vec<(&'v Value, PairState<'v>)>,
    ctx: &mut ScanPayloadContext<'_>,
) -> (u64, u64) {
    val_stack.clear();
    val_stack.push((root, initial_state));
    let mut val_logical_bytes: u64 = 0;
    let mut val_deep_cloned_bytes: u64 = 0;

    while let Some((v, state)) = val_stack.pop() {
        let (bucket, logical, deep_cloned) = match &v.value_type {
            None => (ValueBucket::Other, 0, 0),
            Some(ValueType::NullValue(_)) => (ValueBucket::Null, 0, 0),
            Some(ValueType::BooleanValue(_)) => {
                (ValueBucket::Boolean, 1, state.leaf_deep_cloned(1))
            }
            Some(ValueType::IntegerValue(_)) => {
                (ValueBucket::Integer, 8, state.leaf_deep_cloned(8))
            }
            Some(ValueType::DoubleValue(_)) => (ValueBucket::Double, 8, state.leaf_deep_cloned(8)),
            Some(ValueType::TimestampValue(_)) => {
                (ValueBucket::Timestamp, 12, state.leaf_deep_cloned(12))
            }
            Some(ValueType::GeoPointValue(_)) => {
                (ValueBucket::GeoPoint, 16, state.leaf_deep_cloned(16))
            }
            Some(ValueType::StringValue(s)) => {
                let len = s.len() as u64;
                (ValueBucket::String, len, state.leaf_deep_cloned(len))
            }
            Some(ValueType::BytesValue(b)) => {
                let len = b.len();
                if len > 0 {
                    ctx.record_bytes_span(b.as_ptr() as usize, len);
                }
                (ValueBucket::Bytes, len as u64, 0)
            }
            Some(ValueType::ReferenceValue(r)) => {
                let len = r.len() as u64;
                (ValueBucket::Reference, len, state.leaf_deep_cloned(len))
            }
            Some(ValueType::ArrayValue(arr)) => {
                match state {
                    PairState::SharedAncestor => {
                        for elem in &arr.values {
                            val_stack.push((elem, PairState::SharedAncestor));
                        }
                    }
                    PairState::Paired(prev_val) => match prev_val.as_array() {
                        Some(prev_arr) if prev_arr.len() == arr.values.len() => {
                            for (elem, prev_elem) in arr.values.iter().zip(prev_arr) {
                                val_stack.push((elem, PairState::Paired(prev_elem)));
                            }
                        }
                        _ => {
                            for elem in &arr.values {
                                val_stack.push((elem, PairState::Unshared));
                            }
                        }
                    },
                    PairState::Unshared => {
                        for elem in &arr.values {
                            val_stack.push((elem, PairState::Unshared));
                        }
                    }
                }
                (ValueBucket::Array, 0, 0)
            }
            Some(ValueType::MapValue(map)) => {
                if let Some(coords) = map.as_vector_arc() {
                    let dims = coords.len();
                    let bytes = (dims as u64).saturating_mul(8);
                    ctx.record_vector_dims(dims);
                    ctx.record_vector_span(coords.as_ptr() as usize, dims);
                    (ValueBucket::Vector, bytes, 0)
                } else if let Some(fields) = map.as_fields() {
                    let (key_bytes, deep_key_bytes) = match state {
                        PairState::SharedAncestor => {
                            let kb = push_uniform_map_children(
                                fields,
                                PairState::SharedAncestor,
                                val_stack,
                            );
                            (kb, 0)
                        }
                        PairState::Paired(prev_val) => match prev_val.as_map() {
                            Some(prev_fields) if fields.ptr_eq(prev_fields) => {
                                let kb = push_uniform_map_children(
                                    fields,
                                    PairState::SharedAncestor,
                                    val_stack,
                                );
                                (kb, 0)
                            }
                            Some(prev_fields) => {
                                let mut kb: u64 = 0;
                                let mut deep_kb: u64 = 0;
                                for child_e in fields.iter_entries() {
                                    let child_len = child_e.key().len() as u64;
                                    kb = kb.saturating_add(child_len);
                                    let child_state = match prev_fields.get_entry(child_e.key()) {
                                        Some(prev_e) if Arc::ptr_eq(child_e, prev_e) => {
                                            PairState::SharedAncestor
                                        }
                                        Some(prev_e) => {
                                            deep_kb = deep_kb.saturating_add(child_len);
                                            PairState::Paired(prev_e.value())
                                        }
                                        None => {
                                            deep_kb = deep_kb.saturating_add(child_len);
                                            PairState::Unshared
                                        }
                                    };
                                    val_stack.push((child_e.value(), child_state));
                                }
                                (kb, deep_kb)
                            }
                            None => {
                                let kb = push_uniform_map_children(
                                    fields,
                                    PairState::Unshared,
                                    val_stack,
                                );
                                (kb, kb)
                            }
                        },
                        PairState::Unshared => {
                            let kb =
                                push_uniform_map_children(fields, PairState::Unshared, val_stack);
                            (kb, kb)
                        }
                    };
                    (ValueBucket::Map, key_bytes, deep_key_bytes)
                } else {
                    (ValueBucket::Other, 0, 0)
                }
            }
            Some(
                ValueType::FieldReferenceValue(_)
                | ValueType::VariableReferenceValue(_)
                | ValueType::FunctionValue(_)
                | ValueType::PipelineValue(_),
            ) => (ValueBucket::Other, 0, 0),
        };
        ctx.record_value_type(bucket, logical);
        val_logical_bytes = val_logical_bytes.saturating_add(logical);
        val_deep_cloned_bytes = val_deep_cloned_bytes.saturating_add(deep_cloned);
    }

    (val_logical_bytes, val_deep_cloned_bytes)
}

fn scan_databases_blocking(
    target_dbs: Vec<Arc<FirestoreDatabase>>,
    cancelled: &AtomicBool,
    #[cfg(test)] doc_hook: Option<&(dyn Fn() + Send + Sync)>,
) -> Result<Vec<DatabaseUsageSummary>> {
    let mut live_databases = Vec::with_capacity(target_dbs.len());
    let mut docs_scratch: Vec<Arc<DocumentMeta>> = Vec::new();
    let mut versions_scratch: Vec<DocumentVersion> = Vec::new();
    let mut bytes_seen_template: HashMap<(usize, usize), bool> = HashMap::new();
    let mut vectors_seen_template: HashMap<(usize, usize), bool> = HashMap::new();
    let mut bytes_seen_db: HashMap<(usize, usize), bool> = HashMap::new();
    let mut vectors_seen_db: HashMap<(usize, usize), bool> = HashMap::new();

    for db in target_dbs {
        if cancelled.load(Ordering::Acquire) {
            return Err(cancelled_err());
        }
        if db.is_cleared() {
            drop(db);
            continue;
        }

        let name = db.name.clone();
        let settings = db.settings();
        let (active_transactions, active_pessimistic_transactions) = db.active_transaction_counts();
        let active_listeners = db.active_listener_count();
        let contended_documents = db.contended_doc_count();

        let cols = db.snapshot_collections_blocking();
        let mut grouped_cols: BTreeMap<String, Vec<Arc<Collection>>> = BTreeMap::new();
        for col in cols {
            let template = structural_collection_template(&col.name.collection_id);
            grouped_cols.entry(template).or_default().push(col);
        }

        bytes_seen_db.clear();
        vectors_seen_db.clear();

        let collection_template_count = grouped_cols.len() as u64;
        let mut db_collection_instances: u64 = 0;
        let mut db_live_documents: u64 = 0;
        let mut db_deleted_tombstone_documents: u64 = 0;
        let mut db_empty_document_shells: u64 = 0;
        let mut db_total_versions: u64 = 0;
        let mut db_stored_versions: u64 = 0;
        let mut db_deleted_tombstones: u64 = 0;
        let mut db_max_versions_per_document: u64 = 0;
        let mut db_histogram = VersionDepthHistogram::default();
        let mut db_live_payload = PayloadBreakdown::default();
        let mut db_all_versions_payload = PayloadBreakdown::default();
        let mut db_comparisons = AdjacentVersionComparisons::default();
        let mut collections_summary = Vec::with_capacity(grouped_cols.len());
        let mut db_was_cleared = false;

        'templates: for (path_template, template_cols) in grouped_cols {
            bytes_seen_template.clear();
            vectors_seen_template.clear();

            let mut col_instances: u64 = 0;
            let mut col_live_documents: u64 = 0;
            let mut col_deleted_tombstone_documents: u64 = 0;
            let mut col_empty_document_shells: u64 = 0;
            let mut col_total_versions: u64 = 0;
            let mut col_stored_versions: u64 = 0;
            let mut col_deleted_tombstones: u64 = 0;
            let mut col_max_versions_per_document: u64 = 0;
            let mut col_histogram = VersionDepthHistogram::default();
            let mut col_live_payload = PayloadBreakdown::default();
            let mut col_all_versions_payload = PayloadBreakdown::default();
            let mut col_comparisons = AdjacentVersionComparisons::default();

            for col in template_cols {
                if cancelled.load(Ordering::Acquire) {
                    return Err(cancelled_err());
                }
                if db.is_cleared() {
                    db_was_cleared = true;
                    break 'templates;
                }

                col_instances = col_instances.saturating_add(1);
                db_collection_instances = db_collection_instances.saturating_add(1);
                col.copy_docs_into_blocking(&mut docs_scratch);

                for doc in &docs_scratch {
                    if cancelled.load(Ordering::Acquire) {
                        return Err(cancelled_err());
                    }
                    if db.is_cleared() {
                        db_was_cleared = true;
                        break 'templates;
                    }
                    #[cfg(test)]
                    if let Some(hook) = doc_hook {
                        hook();
                    }

                    doc.read_latest_uncontended(|contents| {
                        contents.copy_versions_into(&mut versions_scratch);
                    });

                    // Declare traversal stacks inside `for doc` so invariant `&Value` borrows
                    // drop before the next document clears `versions_scratch`.
                    let mut val_stack: Vec<(&Value, PairState<'_>)> = Vec::new();
                    let mut eq_stack: Vec<(&Value, &Value)> = Vec::new();

                    let version_count = versions_scratch.len();
                    let version_count_u64 = version_count as u64;
                    col_histogram.record(version_count);
                    db_histogram.record(version_count);
                    col_max_versions_per_document =
                        col_max_versions_per_document.max(version_count_u64);
                    db_max_versions_per_document =
                        db_max_versions_per_document.max(version_count_u64);
                    col_total_versions = col_total_versions.saturating_add(version_count_u64);
                    db_total_versions = db_total_versions.saturating_add(version_count_u64);

                    match versions_scratch.last() {
                        None => {
                            col_empty_document_shells = col_empty_document_shells.saturating_add(1);
                            db_empty_document_shells = db_empty_document_shells.saturating_add(1);
                        }
                        Some(DocumentVersion::Stored(_)) => {
                            col_live_documents = col_live_documents.saturating_add(1);
                            db_live_documents = db_live_documents.saturating_add(1);
                        }
                        Some(DocumentVersion::Deleted(_)) => {
                            col_deleted_tombstone_documents =
                                col_deleted_tombstone_documents.saturating_add(1);
                            db_deleted_tombstone_documents =
                                db_deleted_tombstone_documents.saturating_add(1);
                        }
                    }

                    for (i, version) in versions_scratch.iter().enumerate() {
                        if i > 0 && i.is_multiple_of(VERSION_CANCEL_CHECK_INTERVAL) {
                            if cancelled.load(Ordering::Acquire) {
                                return Err(cancelled_err());
                            }
                            if db.is_cleared() {
                                db_was_cleared = true;
                                break 'templates;
                            }
                        }
                        let is_live = i + 1 == version_count;
                        match version {
                            DocumentVersion::Deleted(_) => {
                                col_deleted_tombstones = col_deleted_tombstones.saturating_add(1);
                                db_deleted_tombstones = db_deleted_tombstones.saturating_add(1);
                            }
                            DocumentVersion::Stored(curr) => {
                                col_stored_versions = col_stored_versions.saturating_add(1);
                                db_stored_versions = db_stored_versions.saturating_add(1);

                                let prev_stored = i
                                    .checked_sub(1)
                                    .and_then(|prev_idx| versions_scratch.get(prev_idx))
                                    .and_then(DocumentVersion::stored_document);
                                if prev_stored.is_some() {
                                    col_comparisons.compared_transitions =
                                        col_comparisons.compared_transitions.saturating_add(1);
                                    db_comparisons.compared_transitions =
                                        db_comparisons.compared_transitions.saturating_add(1);
                                }

                                let mut ctx = ScanPayloadContext {
                                    col_all: &mut col_all_versions_payload,
                                    col_live: &mut col_live_payload,
                                    db_all: &mut db_all_versions_payload,
                                    db_live: &mut db_live_payload,
                                    bytes_seen_template: &mut bytes_seen_template,
                                    vectors_seen_template: &mut vectors_seen_template,
                                    bytes_seen_db: &mut bytes_seen_db,
                                    vectors_seen_db: &mut vectors_seen_db,
                                    is_live,
                                };

                                let same_root_map = prev_stored
                                    .is_some_and(|prev| curr.fields.ptr_eq(&prev.fields));
                                for curr_e in curr.fields.iter_entries() {
                                    let key = curr_e.key();
                                    let val = curr_e.value();
                                    let key_bytes = key.len() as u64;
                                    ctx.add_field_key_bytes(key_bytes);

                                    let (initial_state, top_key_deep_bytes, unchanged) =
                                        match prev_stored {
                                            None => (PairState::Unshared, 0, false),
                                            Some(_) if same_root_map => {
                                                (PairState::SharedAncestor, 0, true)
                                            }
                                            Some(prev) => match prev.fields.get_entry(key) {
                                                Some(prev_e) if Arc::ptr_eq(curr_e, prev_e) => {
                                                    (PairState::SharedAncestor, 0, true)
                                                }
                                                Some(prev_e) => (
                                                    PairState::Paired(prev_e.value()),
                                                    key_bytes,
                                                    val.storage_eq_with_stack(
                                                        prev_e.value(),
                                                        &mut eq_stack,
                                                    ),
                                                ),
                                                None => (PairState::Unshared, key_bytes, false),
                                            },
                                        };

                                    let (val_logical_bytes, val_deep_cloned_bytes) =
                                        walk_value_iterative(
                                            val,
                                            initial_state,
                                            &mut val_stack,
                                            &mut ctx,
                                        );

                                    if prev_stored.is_some() {
                                        let entry_bytes =
                                            key_bytes.saturating_add(val_logical_bytes);
                                        let deep_cloned_bytes = top_key_deep_bytes
                                            .saturating_add(val_deep_cloned_bytes);
                                        col_comparisons.record_field(
                                            entry_bytes,
                                            deep_cloned_bytes,
                                            unchanged,
                                        );
                                        db_comparisons.record_field(
                                            entry_bytes,
                                            deep_cloned_bytes,
                                            unchanged,
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }

            collections_summary.push(CollectionTemplateUsage {
                path_template,
                collection_instances: col_instances,
                live_documents: col_live_documents,
                deleted_tombstone_documents: col_deleted_tombstone_documents,
                empty_document_shells: col_empty_document_shells,
                total_versions: col_total_versions,
                stored_versions: col_stored_versions,
                deleted_tombstones: col_deleted_tombstones,
                max_versions_per_document: col_max_versions_per_document,
                version_depth_histogram: col_histogram,
                live_payload: col_live_payload,
                all_versions_payload: col_all_versions_payload,
                adjacent_version_comparisons: col_comparisons,
            });
        }

        docs_scratch.clear();
        versions_scratch.clear();

        if db_was_cleared || db.is_cleared() {
            drop(db);
            continue;
        }

        live_databases.push(DatabaseUsageSummary {
            name,
            settings,
            active_transactions,
            active_pessimistic_transactions,
            active_listeners,
            contended_documents,
            collection_template_count,
            collection_instances: db_collection_instances,
            live_documents: db_live_documents,
            deleted_tombstone_documents: db_deleted_tombstone_documents,
            empty_document_shells: db_empty_document_shells,
            total_versions: db_total_versions,
            stored_versions: db_stored_versions,
            deleted_tombstones: db_deleted_tombstones,
            max_versions_per_document: db_max_versions_per_document,
            version_depth_histogram: db_histogram,
            live_payload: db_live_payload,
            all_versions_payload: db_all_versions_payload,
            adjacent_version_comparisons: db_comparisons,
            collections: collections_summary,
        });
    }

    Ok(live_databases)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{Arc, Barrier, Condvar, Mutex, atomic::AtomicUsize},
        time::Duration,
    };

    use bytes::Bytes;
    use googleapis::{
        FieldMap,
        google::{
            firestore::v1::{MapValue, Value, value::ValueType},
            protobuf::Timestamp,
            r#type::LatLng,
        },
    };
    use tokio::time::advance;

    use super::*;
    use crate::{
        FirestoreConfig, FirestoreProject,
        config::{DatabaseConcurrencyMode, DatabaseEdition},
        database::{
            collection::Collection,
            document::{DocumentMeta, StoredDocumentVersion},
            reference::{CollectionRef, DocumentRef},
        },
    };

    fn test_project() -> &'static FirestoreProject {
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())))
    }

    fn make_deep_nested_map(depth: usize, leaf: Value) -> Value {
        let mut cur = leaf;
        for level in (0..depth).rev() {
            let key = format!("k{level}");
            cur = Value {
                value_type: Some(ValueType::MapValue(MapValue::from(FieldMap::from([(
                    key, cur,
                )])))),
            };
        }
        cur
    }

    fn make_vector_value(coords: &[f64]) -> Value {
        let values = coords.iter().copied().map(Value::double).collect();
        Value::map(FieldMap::from([
            ("__type__".to_string(), Value::string("__vector__")),
            ("value".to_string(), Value::array(values)),
        ]))
    }

    /// Appends a stored version directly via [`DocumentContents::maybe_add_version`], bypassing
    /// `stage_stored_version` deduplication so tests can exercise unshared adjacent versions.
    async fn append_unshared_version(
        db: &Arc<FirestoreDatabase>,
        doc_ref: &DocumentRef,
        fields: FieldMap,
    ) {
        let meta = db.get_doc_meta(doc_ref).await.unwrap();
        let session = db.locks.new_session(
            None,
            crate::SessionKind::SingleWrite,
            crate::database::lock::LockPriority::NextSeq,
            false,
            false,
        );
        let lease = session.acquire_write(doc_ref).await.unwrap();
        let seal = session
            .seal_for_commit(BTreeMap::from([(doc_ref.clone(), lease)]))
            .unwrap();
        DocumentMeta::apply_sealed_commit(
            seal,
            BTreeMap::from([(doc_ref.clone(), Some(meta))]),
            |commit_ts, map| {
                let contents = map.get_mut(doc_ref).unwrap().as_deref_mut().unwrap();
                let create_time = contents
                    .latest_version()
                    .and_then(DocumentVersion::create_time)
                    .unwrap_or(commit_ts);
                let version = DocumentVersion::Stored(Arc::new(StoredDocumentVersion {
                    name: doc_ref.clone(),
                    create_time,
                    update_time: commit_ts,
                    fields,
                }));
                contents.maybe_add_version(&version)?;
                Ok(())
            },
        )
        .unwrap();
    }

    fn assert_adjacent_invariants(
        adj: AdjacentVersionComparisons,
        expected_changed_top_level_logical_bytes: u64,
        expected_unshared_bytes_in_changed_top_level_fields: u64,
    ) {
        assert!(adj.unchanged_deep_cloned_logical_bytes <= adj.compared_deep_cloned_logical_bytes);
        assert!(adj.compared_deep_cloned_logical_bytes <= adj.compared_logical_bytes);
        assert!(adj.unchanged_deep_cloned_logical_bytes <= adj.unchanged_logical_bytes);
        assert_eq!(
            adj.compared_logical_bytes - adj.unchanged_logical_bytes,
            expected_changed_top_level_logical_bytes
        );
        assert_eq!(
            adj.compared_deep_cloned_logical_bytes - adj.unchanged_deep_cloned_logical_bytes,
            expected_unshared_bytes_in_changed_top_level_fields
        );
    }

    #[test]
    fn structural_collection_template_replaces_odd_segments() {
        assert_eq!(structural_collection_template("users"), "users");
        assert_eq!(
            structural_collection_template("users/alice/orders"),
            "users/{doc}/orders"
        );
        assert_eq!(
            structural_collection_template("users/alice/orders/o1/items"),
            "users/{doc}/orders/{doc}/items"
        );
    }

    #[test]
    fn version_depth_histogram_records_all_buckets_and_serializes_keys() {
        let mut hist = VersionDepthHistogram::default();
        for count in [0, 1, 2, 4, 5, 16, 17, 64, 65, 256, 257, 1024, 1025, 5000] {
            hist.record(count);
        }
        assert_eq!(hist.zero, 1);
        assert_eq!(hist.one, 1);
        assert_eq!(hist.two_to_four, 2);
        assert_eq!(hist.five_to_sixteen, 2);
        assert_eq!(hist.seventeen_to_sixty_four, 2);
        assert_eq!(hist.sixty_five_to_256, 2);
        assert_eq!(hist.two_fifty_seven_to_1024, 2);
        assert_eq!(hist.one_thousand_twenty_five_plus, 2);

        let json = serde_json::to_value(hist).unwrap();
        assert_eq!(json["0"], 1);
        assert_eq!(json["1"], 1);
        assert_eq!(json["2-4"], 2);
        assert_eq!(json["5-16"], 2);
        assert_eq!(json["17-64"], 2);
        assert_eq!(json["65-256"], 2);
        assert_eq!(json["257-1024"], 2);
        assert_eq!(json["1025+"], 2);
    }

    #[tokio::test]
    async fn payload_buckets_vector_isolation_and_malformed_vector_fallthrough() {
        let project = test_project();
        let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
        let db = project.database(&root).await;

        let doc_ref: DocumentRef = format!("{root}/mixed/d1").parse().unwrap();

        let vec_val = make_vector_value(&[1.0, 2.0, 3.0]);
        assert!(matches!(
            vec_val.value_type,
            Some(ValueType::MapValue(ref m)) if m.is_vector()
        ));

        // Malformed vector (contains NaN) falls back to regular map traversal.
        let malformed_vec = make_vector_value(&[1.0, f64::NAN]);
        assert!(matches!(
            malformed_vec.value_type,
            Some(ValueType::MapValue(ref m)) if !m.is_vector() && m.as_fields().is_some()
        ));

        let fields = FieldMap::from([
            ("f_null".to_string(), Value::null()),
            ("f_bool".to_string(), Value::boolean(true)),
            ("f_int".to_string(), Value::integer(42)),
            ("f_dbl".to_string(), Value::double(3.5)),
            (
                "f_ts".to_string(),
                Value::timestamp(Timestamp {
                    seconds: 100,
                    nanos:   5,
                }),
            ),
            ("f_str".to_string(), Value::string("hello")),
            (
                "f_bytes".to_string(),
                Value::bytes(Bytes::from_static(b"abcd")),
            ),
            ("f_empty_bytes".to_string(), Value::bytes(Bytes::new())),
            (
                "f_ref".to_string(),
                Value::reference(format!("{root}/other/x")),
            ),
            (
                "f_geo".to_string(),
                Value {
                    value_type: Some(ValueType::GeoPointValue(LatLng {
                        latitude:  1.0,
                        longitude: 2.0,
                    })),
                },
            ),
            (
                "f_arr".to_string(),
                Value::array(vec![Value::integer(10), Value::string("xy")]),
            ),
            (
                "f_map".to_string(),
                Value::map(FieldMap::from([("nk".to_string(), Value::boolean(false))])),
            ),
            ("f_vec".to_string(), vec_val),
            ("f_malformed_vec".to_string(), malformed_vec),
            ("f_unset".to_string(), Value { value_type: None }),
            (
                "f_expr".to_string(),
                Value {
                    value_type: Some(ValueType::FieldReferenceValue("a".to_string())),
                },
            ),
        ]);

        let expected_field_key_bytes: u64 = fields.keys().map(|k| k.len() as u64).sum();

        let live_meta = db.get_doc_meta(&doc_ref).await.unwrap();
        let ts = Timestamp {
            seconds: 100,
            nanos:   0,
        };
        let (_, ver) = crate::database::document::stage_stored_version(&doc_ref, None, fields, ts);
        let ver = ver.unwrap();
        // Use `apply_sealed_commit` to append `ver` cleanly without validation rejecting `other`
        // test variants.
        let session = db.locks.new_session(
            None,
            crate::SessionKind::SingleWrite,
            crate::database::lock::LockPriority::NextSeq,
            false,
            false,
        );
        let lease = session.acquire_write(&doc_ref).await.unwrap();
        let seal = session
            .seal_for_commit(BTreeMap::from([(doc_ref.clone(), lease)]))
            .unwrap();
        DocumentMeta::apply_sealed_commit(
            seal,
            BTreeMap::from([(doc_ref.clone(), Some(live_meta))]),
            |_, map| {
                let contents = map.get_mut(&doc_ref).unwrap().as_deref_mut().unwrap();
                contents.maybe_add_version(&ver)?;
                Ok(())
            },
        )
        .unwrap();

        let summary = project.usage_summary(None).await.unwrap();
        assert_eq!(summary.live_databases.len(), 1);
        let db_sum = &summary.live_databases[0];
        let payload = &db_sum.live_payload;
        assert_eq!(payload, &db_sum.all_versions_payload);

        assert_eq!(payload.field_key_bytes, expected_field_key_bytes);
        let vt = &payload.by_value_type;
        assert_eq!(
            vt.null,
            ValueTypeMetrics {
                count: 1,
                logical_bytes: 0,
            }
        );
        assert_eq!(
            vt.boolean,
            ValueTypeMetrics {
                count: 2,
                logical_bytes: 2,
            }
        );
        assert_eq!(
            vt.integer,
            ValueTypeMetrics {
                count: 2,
                logical_bytes: 16,
            }
        );
        assert_eq!(
            vt.double,
            ValueTypeMetrics {
                count: 3,
                logical_bytes: 24,
            }
        );
        assert_eq!(
            vt.timestamp,
            ValueTypeMetrics {
                count: 1,
                logical_bytes: 12,
            }
        );
        assert_eq!(
            vt.string,
            ValueTypeMetrics {
                count: 3,
                logical_bytes: 17,
            }
        );
        assert_eq!(
            vt.bytes,
            ValueTypeMetrics {
                count: 2,
                logical_bytes: 4,
            }
        );
        let ref_str = format!("{root}/other/x");
        assert_eq!(
            vt.reference,
            ValueTypeMetrics {
                count: 1,
                logical_bytes: ref_str.len() as u64,
            }
        );
        assert_eq!(
            vt.geo_point,
            ValueTypeMetrics {
                count: 1,
                logical_bytes: 16,
            }
        );
        assert_eq!(
            vt.array,
            ValueTypeMetrics {
                count: 2,
                logical_bytes: 0,
            }
        );
        assert_eq!(
            vt.map,
            ValueTypeMetrics {
                count: 2,
                logical_bytes: ("nk".len() + "__type__".len() + "value".len()) as u64,
            }
        );
        assert_eq!(
            vt.vector,
            ValueTypeMetrics {
                count: 1,
                logical_bytes: 24,
            }
        );
        assert_eq!(
            vt.other,
            ValueTypeMetrics {
                count: 2,
                logical_bytes: 0,
            }
        );

        let sum_buckets = vt.null.logical_bytes
            + vt.boolean.logical_bytes
            + vt.integer.logical_bytes
            + vt.double.logical_bytes
            + vt.timestamp.logical_bytes
            + vt.string.logical_bytes
            + vt.bytes.logical_bytes
            + vt.reference.logical_bytes
            + vt.geo_point.logical_bytes
            + vt.array.logical_bytes
            + vt.map.logical_bytes
            + vt.vector.logical_bytes
            + vt.other.logical_bytes;
        assert_eq!(
            payload.total_logical_bytes,
            payload.field_key_bytes + sum_buckets
        );

        // Empty Bytes slice excluded from uniqueBytesBlobs; non-empty counted once.
        assert_eq!(payload.unique_bytes_blobs, 1);
        assert_eq!(payload.unique_bytes_backing_bytes, 4);
        assert_eq!(payload.unique_vectors, 1);
        assert_eq!(payload.unique_vector_backing_bytes, 24);
        assert_eq!(payload.vector_dimensions, BTreeMap::from([(3, 1)]));

        // Verify empty vectorDimensions still serializes as `{}`.
        let empty_payload_json = serde_json::to_value(PayloadBreakdown::default()).unwrap();
        assert_eq!(
            empty_payload_json["vectorDimensions"],
            serde_json::json!({})
        );
    }

    #[tokio::test]
    async fn pointer_span_dedup_historical_to_live_distinct_and_cross_template() {
        let project = test_project();
        let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
        let db = project.database(&root).await;

        let shared_hist_only = Bytes::from(vec![1u8; 500]);
        let shared_hist_to_live = Bytes::from(vec![2u8; 700]);
        let distinct_a = Bytes::from(vec![3u8; 300]);
        let distinct_b = Bytes::from(vec![3u8; 300]); // distinct heap allocation!

        let vec_hist_only = make_vector_value(&[1.0, 2.0]); // 16 bytes
        let vec_hist_to_live = make_vector_value(&[3.0, 4.0, 5.0]); // 24 bytes
        let vec_distinct_a = make_vector_value(&[9.0]); // 8 bytes
        let vec_distinct_b = make_vector_value(&[9.0]); // 8 bytes (distinct Arc)

        let d1: DocumentRef = format!("{root}/t1/d1").parse().unwrap();
        let d2: DocumentRef = format!("{root}/t2/d2").parse().unwrap();

        // v1 in t1/d1 (historical): holds hist_only + hist_to_live + distinct_a + empty bytes
        db.update_doc(
            &d1,
            FieldMap::from([
                ("b_hist".to_string(), Value::bytes(shared_hist_only)),
                (
                    "b_live".to_string(),
                    Value::bytes(shared_hist_to_live.clone()),
                ),
                ("b_dist".to_string(), Value::bytes(distinct_a)),
                ("b_empty".to_string(), Value::bytes(Bytes::new())),
                ("v_hist".to_string(), vec_hist_only),
                ("v_live".to_string(), vec_hist_to_live.clone()),
                ("v_dist".to_string(), vec_distinct_a),
            ]),
            None,
            None,
            None,
        )
        .await
        .unwrap();

        // v2 in t1/d1 (live): bypasses `set()` dedup via `maybe_add_version` so distinct_b /
        // vec_distinct_b stay distinct allocations (`4` unique spans).
        append_unshared_version(
            &db,
            &d1,
            FieldMap::from([
                (
                    "b_live".to_string(),
                    Value::bytes(shared_hist_to_live.clone()),
                ),
                ("b_dist".to_string(), Value::bytes(distinct_b)),
                ("v_live".to_string(), vec_hist_to_live.clone()),
                ("v_dist".to_string(), vec_distinct_b),
            ]),
        )
        .await;

        // v1 in t2/d2 (live): shares shared_hist_to_live and vec_hist_to_live across templates!
        db.update_doc(
            &d2,
            FieldMap::from([
                ("b_live".to_string(), Value::bytes(shared_hist_to_live)),
                ("v_live".to_string(), vec_hist_to_live),
            ]),
            None,
            None,
            None,
        )
        .await
        .unwrap();

        let summary = project.usage_summary(None).await.unwrap();
        let db_sum = &summary.live_databases[0];
        assert_eq!(db_sum.collections.len(), 2);
        let t1 = &db_sum.collections[0];
        let t2 = &db_sum.collections[1];
        assert_eq!(t1.path_template, "t1");
        assert_eq!(t2.path_template, "t2");

        // Template t1:
        // all_versions bytes: shared_hist_only(500) + shared_hist_to_live(700) + distinct_a(300) +
        // distinct_b(300) = 4 blobs, 1800 bytes
        assert_eq!(t1.all_versions_payload.unique_bytes_blobs, 4);
        assert_eq!(t1.all_versions_payload.unique_bytes_backing_bytes, 1800);
        // live bytes in t1: shared_hist_to_live(700) + distinct_b(300) = 2 blobs, 1000 bytes
        assert_eq!(t1.live_payload.unique_bytes_blobs, 2);
        assert_eq!(t1.live_payload.unique_bytes_backing_bytes, 1000);
        // all_versions vectors in t1: vec_hist_only(16) + vec_hist_to_live(24) + vec_distinct_a(8)
        // + vec_distinct_b(8) = 4 vectors, 56 bytes
        assert_eq!(t1.all_versions_payload.unique_vectors, 4);
        assert_eq!(t1.all_versions_payload.unique_vector_backing_bytes, 56);
        // live vectors in t1: vec_hist_to_live(24) + vec_distinct_b(8) = 2 vectors, 32 bytes
        assert_eq!(t1.live_payload.unique_vectors, 2);
        assert_eq!(t1.live_payload.unique_vector_backing_bytes, 32);

        // Template t2: 1 blob (700B), 1 vector (24B)
        assert_eq!(t2.live_payload.unique_bytes_blobs, 1);
        assert_eq!(t2.live_payload.unique_bytes_backing_bytes, 700);
        assert_eq!(t2.live_payload.unique_vectors, 1);
        assert_eq!(t2.live_payload.unique_vector_backing_bytes, 24);

        // Database-wide dedup counts shared spans across t1 and t2 once!
        assert_eq!(db_sum.all_versions_payload.unique_bytes_blobs, 4);
        assert_eq!(db_sum.all_versions_payload.unique_bytes_backing_bytes, 1800);
        assert_eq!(db_sum.live_payload.unique_bytes_blobs, 2);
        assert_eq!(db_sum.live_payload.unique_bytes_backing_bytes, 1000);
        assert_eq!(db_sum.all_versions_payload.unique_vectors, 4);
        assert_eq!(db_sum.all_versions_payload.unique_vector_backing_bytes, 56);
        assert_eq!(db_sum.live_payload.unique_vectors, 2);
        assert_eq!(db_sum.live_payload.unique_vector_backing_bytes, 32);
    }

    #[tokio::test]
    async fn adjacent_comparisons_deep_cloned_headroom_deep_nesting_and_tombstones() {
        let project = test_project();
        let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
        let db = project.database(&root).await;

        let blob = Bytes::from(vec![9u8; 512]);
        let arr_blob = Bytes::from(vec![8u8; 128]);
        let vec_map = make_vector_value(&[1.0, 2.0, 3.0, 4.0]); // 32B
        let arr_vec = make_vector_value(&[5.0, 6.0]); // 16B
        // Build fresh `FieldMap` / `ArrayValue` trees per version so `PairState::Paired` walks
        // `nested` and all 550 levels of `deep` rather than short-circuiting on `ptr_eq`.
        let make_unchanged_nested = || {
            Value::map(FieldMap::from([
                ("txt".to_string(), Value::string("hello")), // 3 + 5 = 8B deep-cloned
                ("blob".to_string(), Value::bytes(blob.clone())), // 4 + 512 (4B key deep-cloned)
                ("vec".to_string(), vec_map.clone()),        // 3 + 32 (3B key deep-cloned)
                (
                    "arr".to_string(),
                    Value::array(vec![Value::bytes(arr_blob.clone()), arr_vec.clone()]), /* 3B key + 128 + 16 */
                ),
            ]))
        };
        // Nested map key bytes = 3+4+3+3 = 13; txt = 5 -> nested deep-cloned = 18;
        // nested refcounted = 512 + 32 + 128 + 16 = 688;
        // top key "nested" = 6 -> entry_bytes = 6 + 18 + 688 = 712, deep_cloned = 24.

        let d_comp: DocumentRef = format!("{root}/comp/d1").parse().unwrap();

        db.update_doc(
            &d_comp,
            FieldMap::from([
                ("nested".to_string(), make_unchanged_nested()),
                (
                    "deep".to_string(),
                    make_deep_nested_map(550, Value::string("leaf")),
                ),
                ("removed".to_string(), Value::string("gone")),
                ("mutated".to_string(), Value::string("aaa")),
            ]),
            None,
            None,
            None,
        )
        .await
        .unwrap();

        // Append v2 via `maybe_add_version` (unshared) to exercise 550-level `PairState::Paired`.
        append_unshared_version(
            &db,
            &d_comp,
            FieldMap::from([
                ("nested".to_string(), make_unchanged_nested()),
                (
                    "deep".to_string(),
                    make_deep_nested_map(550, Value::string("leaf")),
                ),
                ("added".to_string(), Value::string("here!")), // 5 + 5 = 10B
                ("mutated".to_string(), Value::string("bbbb")), // 7 + 4 = 11B
            ]),
        )
        .await;

        // Tombstone-crossing doc: Stored -> Deleted -> Stored => 0 comparedTransitions!
        let d_tomb: DocumentRef = format!("{root}/tomb/d1").parse().unwrap();
        db.update_doc(
            &d_tomb,
            FieldMap::from([("x".to_string(), Value::integer(1))]),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        db.delete_doc(&d_tomb, None).await.unwrap();
        db.update_doc(
            &d_tomb,
            FieldMap::from([("x".to_string(), Value::integer(1))]),
            None,
            None,
            None,
        )
        .await
        .unwrap();

        let summary = project.usage_summary(None).await.unwrap();
        let db_sum = &summary.live_databases[0];
        let comp_col = db_sum
            .collections
            .iter()
            .find(|c| c.path_template == "comp")
            .unwrap();
        let tomb_col = db_sum
            .collections
            .iter()
            .find(|c| c.path_template == "tomb")
            .unwrap();

        assert_eq!(
            tomb_col.adjacent_version_comparisons.compared_transitions,
            0
        );
        assert_eq!(tomb_col.stored_versions, 2);
        assert_eq!(tomb_col.deleted_tombstones, 1);
        assert_eq!(tomb_col.total_versions, 3);
        assert_eq!(tomb_col.live_documents, 1);

        let adj = comp_col.adjacent_version_comparisons;
        assert_eq!(adj.compared_transitions, 1);
        assert_eq!(adj.compared_fields, 4);
        assert_eq!(adj.unchanged_fields, 2);
        let changed_bytes = ("added".len() + "here!".len() + "mutated".len() + "bbbb".len()) as u64;
        assert_eq!(
            adj.compared_logical_bytes - adj.unchanged_logical_bytes,
            changed_bytes
        );
        assert_eq!(
            adj.compared_deep_cloned_logical_bytes - adj.unchanged_deep_cloned_logical_bytes,
            changed_bytes
        );
        // Deep nested map (550 levels) + nested refcounted-excluding field:
        // deep field = 4 ("deep") + sum(k0..k549 key lengths) + 4 ("leaf")
        let deep_keys_bytes: u64 = (0..550).map(|lvl| format!("k{lvl}").len() as u64).sum();
        let expected_deep_entry = 4 + deep_keys_bytes + 4;
        assert_eq!(
            adj.unchanged_deep_cloned_logical_bytes,
            24 + expected_deep_entry
        );
        assert_eq!(adj.unchanged_logical_bytes, 712 + expected_deep_entry);
    }

    #[tokio::test]
    async fn subcollection_folding_empty_shells_tombstone_docs_and_ordering() {
        let project = test_project();
        let root_b: RootRef = "projects/b/databases/d2".parse().unwrap();
        let root_a_z: RootRef = "projects/a/databases/z".parse().unwrap();
        let root_a_a: RootRef = "projects/a/databases/a".parse().unwrap();

        // Create databases out of order.
        let _db_b = project.database(&root_b).await;
        let _db_az = project.database(&root_a_z).await;
        let db_aa = project.database(&root_a_a).await;

        // Empty collection (via get_doc_meta + failed precondition -> creates empty document shell)
        let shell_doc: DocumentRef = format!("{root_a_a}/shells/secret_shell_id")
            .parse()
            .unwrap();
        let err = db_aa
            .update_doc(
                &shell_doc,
                HashMap::from([("v".to_string(), Value::integer(1))]),
                None,
                Some(googleapis::google::firestore::v1::Precondition {
                    condition_type: Some(
                        googleapis::google::firestore::v1::precondition::ConditionType::Exists(
                            true,
                        ),
                    ),
                }),
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, GenericDatabaseError::NotFound(_)));

        // Deleted tombstone doc.
        let del_doc: DocumentRef = format!("{root_a_a}/tomb_only/secret_del_id")
            .parse()
            .unwrap();
        db_aa
            .update_doc(
                &del_doc,
                HashMap::from([("secret".to_string(), Value::string("super_secret_val"))]),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        db_aa.delete_doc(&del_doc, None).await.unwrap();

        // Nested subcollections folding into `users/{doc}/orders`.
        for (uid, oid) in [("alice_secret", "order_991"), ("bob_secret", "order_992")] {
            let order_doc: DocumentRef = format!("{root_a_a}/users/{uid}/orders/{oid}")
                .parse()
                .unwrap();
            db_aa
                .update_doc(
                    &order_doc,
                    HashMap::from([("secret_field".to_string(), Value::string("secret_payload"))]),
                    None,
                    None,
                    None,
                )
                .await
                .unwrap();
        }

        let summary = project.usage_summary(None).await.unwrap();
        let names: Vec<RootRef> = summary
            .live_databases
            .iter()
            .map(|d| d.name.clone())
            .collect();
        assert_eq!(names, vec![root_a_a.clone(), root_a_z, root_b]);

        let aa = &summary.live_databases[0];
        assert_eq!(aa.settings.edition, DatabaseEdition::Standard);
        assert_eq!(
            aa.settings.concurrency_mode,
            DatabaseConcurrencyMode::Pessimistic
        );
        assert_eq!(aa.empty_document_shells, 1);
        assert_eq!(aa.deleted_tombstone_documents, 1);
        assert_eq!(aa.live_documents, 2);
        assert_eq!(aa.version_depth_histogram.zero, 1);
        assert_eq!(aa.version_depth_histogram.one, 2);
        assert_eq!(aa.version_depth_histogram.two_to_four, 1);

        let templates: Vec<&str> = aa
            .collections
            .iter()
            .map(|c| c.path_template.as_str())
            .collect();
        assert_eq!(templates, vec!["shells", "tomb_only", "users/{doc}/orders"]);
        let orders = &aa.collections[2];
        assert_eq!(orders.collection_instances, 2);
        assert_eq!(orders.live_documents, 2);

        let raw_json = serde_json::to_string(&summary).unwrap();
        for forbidden in [
            "secret_shell_id",
            "secret_del_id",
            "alice_secret",
            "bob_secret",
            "order_991",
            "order_992",
            "super_secret_val",
            "secret_payload",
        ] {
            assert!(
                !raw_json.contains(forbidden),
                "summary JSON leaked {forbidden}"
            );
        }
    }

    #[tokio::test]
    async fn empty_collection_counts_toward_collection_instances() {
        let project = test_project();
        let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
        let col_ref: CollectionRef = format!("{root}/empty_col").parse().unwrap();
        let empty_col = Arc::new(Collection::from_docs(col_ref, HashMap::new()));
        let db = FirestoreDatabase::new_with_config_and_collections(
            project,
            root.clone(),
            DatabaseSettings::for_edition(DatabaseEdition::Standard),
            HashMap::from([("empty_col".into(), empty_col)]),
        );
        let result = tokio::task::spawn_blocking(move || {
            scan_databases_blocking(vec![db], &AtomicBool::new(false), None)
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].collection_template_count, 1);
        assert_eq!(result[0].collection_instances, 1);
        assert_eq!(result[0].live_documents, 0);
        assert_eq!(result[0].collections.len(), 1);
        assert_eq!(result[0].collections[0].path_template, "empty_col");
        assert_eq!(result[0].collections[0].collection_instances, 1);
    }

    #[tokio::test]
    async fn pre_mid_and_post_scan_cleared_database_is_dropped_and_omitted() {
        let project = test_project();
        let root_a: RootRef = "projects/p/databases/a".parse().unwrap();
        let root_b: RootRef = "projects/p/databases/b".parse().unwrap();
        let root_c: RootRef = "projects/p/databases/c".parse().unwrap();

        let db_a = project.database(&root_a).await;
        let db_b = project.database(&root_b).await;
        let db_c = project.database(&root_c).await;

        db_a.update_doc(
            &format!("{root_a}/col/d1").parse().unwrap(),
            HashMap::from([("v".to_string(), Value::integer(1))]),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        db_b.update_doc(
            &format!("{root_b}/col1/d1").parse().unwrap(),
            HashMap::from([("v".to_string(), Value::integer(2))]),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        db_b.update_doc(
            &format!("{root_b}/col2/d2").parse().unwrap(),
            HashMap::from([("v".to_string(), Value::integer(3))]),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        db_c.update_doc(
            &format!("{root_c}/col/d1").parse().unwrap(),
            HashMap::from([("v".to_string(), Value::integer(4))]),
            None,
            None,
            None,
        )
        .await
        .unwrap();

        // 1. Pre-scan clear omits db_a while keeping db_b and db_c.
        db_a.mark_cleared();
        let pre_res = tokio::task::spawn_blocking({
            let db_a = Arc::clone(&db_a);
            let db_b = Arc::clone(&db_b);
            let db_c = Arc::clone(&db_c);
            move || scan_databases_blocking(vec![db_a, db_b, db_c], &AtomicBool::new(false), None)
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            pre_res.iter().map(|d| d.name.clone()).collect::<Vec<_>>(),
            vec![root_b.clone(), root_c.clone()]
        );

        // 2. Mid-scan clear (on first doc of db_b -> caught before col2 of db_b) omits db_b, keeps
        //    db_c.
        let db_b_mid = Arc::clone(&db_b);
        let calls = AtomicUsize::new(0);
        let mid_hook = move || {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                db_b_mid.mark_cleared();
            }
        };
        let mid_res = tokio::task::spawn_blocking({
            let db_c = Arc::clone(&db_c);
            move || {
                scan_databases_blocking(vec![db_b, db_c], &AtomicBool::new(false), Some(&mid_hook))
            }
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            mid_res.iter().map(|d| d.name.clone()).collect::<Vec<_>>(),
            vec![root_c.clone()]
        );

        // 3. Post-scan clear (triggered on the only doc of db_c, caught right before push) omits
        //    db_c.
        let db_c_post = Arc::clone(&db_c);
        let post_hook = move || {
            db_c_post.mark_cleared();
        };
        let post_res = tokio::task::spawn_blocking(move || {
            scan_databases_blocking(vec![db_c], &AtomicBool::new(false), Some(&post_hook))
        })
        .await
        .unwrap()
        .unwrap();
        assert!(post_res.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn empty_target_slice_skips_worker_and_reaps_all_live_databases() {
        let project = test_project();
        let root_a: RootRef = "projects/p/databases/a".parse().unwrap();
        let root_b: RootRef = "projects/p/databases/b".parse().unwrap();
        let _db_a = project.database(&root_a).await;
        let db_b = project.database(&root_b).await;

        let _txn = db_b
            .new_txn(googleapis::google::firestore::v1::TransactionOptions::READ_WRITE)
            .await
            .unwrap();
        advance(Duration::from_secs(61)).await;

        let summary = project.usage_summary(Some(&[])).await.unwrap();
        assert!(summary.live_databases.is_empty());
        assert_eq!(summary.telemetry.contention.expired_transactions_total, 1);
    }

    #[tokio::test]
    async fn permit_contention_and_deterministic_cancel_release_permit() {
        let project = test_project();
        let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
        let db = project.database(&root).await;

        // 1. Explicit permit guard triggers Aborted until dropped.
        let guard = project.try_acquire_usage_summary_permit().unwrap();
        let err = project.usage_summary(None).await.unwrap_err();
        assert!(matches!(err, GenericDatabaseError::Aborted(_)));
        drop(guard);
        assert!(project.usage_summary(None).await.is_ok());

        // 2. Two-document deterministic per-document cancellation barrier.
        for id in ["d1", "d2"] {
            db.update_doc(
                &format!("{root}/c/{id}").parse().unwrap(),
                HashMap::from([("v".to_string(), Value::integer(1))]),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        }

        let started_barrier = Arc::new(Barrier::new(2));
        let resume_pair = Arc::new((Mutex::new(false), Condvar::new()));
        let hook_calls = Arc::new(AtomicUsize::new(0));
        {
            let started_barrier = Arc::clone(&started_barrier);
            let resume_pair = Arc::clone(&resume_pair);
            let hook_calls = Arc::clone(&hook_calls);
            project.set_usage_summary_doc_hook(Some(Arc::new(move || {
                if hook_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    started_barrier.wait();
                    let (lock, cvar) = &*resume_pair;
                    let mut go = lock.lock().unwrap();
                    while !*go {
                        go = cvar.wait(go).unwrap();
                    }
                }
            })));
        }

        let scan_task = tokio::spawn(async move { project.usage_summary(None).await });
        tokio::task::spawn_blocking({
            let started_barrier = Arc::clone(&started_barrier);
            move || started_barrier.wait()
        })
        .await
        .unwrap();

        // While worker is paused inside doc 1, concurrent scan rejects with Aborted.
        assert!(matches!(
            project.usage_summary(None).await,
            Err(GenericDatabaseError::Aborted(_))
        ));

        // Abort the in-flight client future (triggers CancelOnDrop) before waking the barrier.
        scan_task.abort();
        drop(scan_task.await);
        {
            let (lock, cvar) = &*resume_pair;
            *lock.lock().unwrap() = true;
            cvar.notify_all();
        }
        project.set_usage_summary_doc_hook(None);

        // Wait boundedly for blocking worker exit & permit release, then confirm next scan passes.
        let mut recovered = false;
        for _ in 0..200 {
            match project.usage_summary(None).await {
                Ok(summary) => {
                    assert_eq!(summary.live_databases[0].live_documents, 2);
                    recovered = true;
                    break;
                }
                Err(GenericDatabaseError::Aborted(_)) => {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err(other) => panic!("unexpected error after cancellation: {other:?}"),
            }
        }
        assert!(
            recovered,
            "usage summary permit did not release after cancellation"
        );
        assert_eq!(hook_calls.load(Ordering::SeqCst), 1);

        // 3. 256-version mid-document cancellation checkpoint (single document with 300 versions).
        let root_v: RootRef = "projects/p/databases/many-versions".parse().unwrap();
        let db_v = project.database(&root_v).await;
        let doc_v: DocumentRef = format!("{root_v}/c/heavy").parse().unwrap();
        let meta_v = db_v.get_doc_meta(&doc_v).await.unwrap();
        let session = db_v.locks.new_session(
            None,
            crate::SessionKind::SingleWrite,
            crate::database::lock::LockPriority::NextSeq,
            false,
            false,
        );
        let lease = session.acquire_write(&doc_v).await.unwrap();
        let seal = session
            .seal_for_commit(BTreeMap::from([(doc_v.clone(), lease)]))
            .unwrap();
        DocumentMeta::apply_sealed_commit(
            seal,
            BTreeMap::from([(doc_v.clone(), Some(meta_v))]),
            |base_ts, map| {
                let contents = map.get_mut(&doc_v).unwrap().as_deref_mut().unwrap();
                for idx in 0..300i64 {
                    let ts = Timestamp {
                        seconds: base_ts.seconds + idx + 1,
                        nanos:   0,
                    };
                    let (_, ver) = crate::database::document::stage_stored_version(
                        &doc_v,
                        contents.latest_version(),
                        FieldMap::from([("v".to_string(), Value::integer(idx))]),
                        ts,
                    );
                    contents.maybe_add_version(&ver.unwrap())?;
                }
                Ok(())
            },
        )
        .unwrap();

        // Direct blocking-worker check verifying the 256-version checkpoint returns Cancelled.
        let direct_cancel = Arc::new(AtomicBool::new(false));
        let direct_hook = {
            let direct_cancel = Arc::clone(&direct_cancel);
            move || {
                direct_cancel.store(true, Ordering::Release);
            }
        };
        let direct_err = tokio::task::spawn_blocking({
            let db_v = Arc::clone(&db_v);
            let direct_cancel = Arc::clone(&direct_cancel);
            move || scan_databases_blocking(vec![db_v], &direct_cancel, Some(&direct_hook))
        })
        .await
        .unwrap()
        .unwrap_err();
        assert!(matches!(direct_err, GenericDatabaseError::Cancelled(_)));

        // End-to-end async cancellation on the 300-version doc releases permit cleanly.
        let v_started = Arc::new(Barrier::new(2));
        let v_resume = Arc::new((Mutex::new(false), Condvar::new()));
        let v_calls = Arc::new(AtomicUsize::new(0));
        {
            let v_started = Arc::clone(&v_started);
            let v_resume = Arc::clone(&v_resume);
            let v_calls = Arc::clone(&v_calls);
            project.set_usage_summary_doc_hook(Some(Arc::new(move || {
                if v_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    v_started.wait();
                    let (lock, cvar) = &*v_resume;
                    let mut go = lock.lock().unwrap();
                    while !*go {
                        go = cvar.wait(go).unwrap();
                    }
                }
            })));
        }

        let target_v = vec![root_v.clone()];
        let v_task = tokio::spawn(async move { project.usage_summary(Some(&target_v)).await });
        tokio::task::spawn_blocking({
            let v_started = Arc::clone(&v_started);
            move || v_started.wait()
        })
        .await
        .unwrap();
        v_task.abort();
        drop(v_task.await);
        {
            let (lock, cvar) = &*v_resume;
            *lock.lock().unwrap() = true;
            cvar.notify_all();
        }
        project.set_usage_summary_doc_hook(None);

        let mut v_recovered = false;
        for _ in 0..200 {
            match project
                .usage_summary(Some(std::slice::from_ref(&root_v)))
                .await
            {
                Ok(summary) => {
                    assert_eq!(summary.live_databases[0].stored_versions, 300);
                    v_recovered = true;
                    break;
                }
                Err(GenericDatabaseError::Aborted(_)) => {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err(other) => panic!("unexpected error after version cancel: {other:?}"),
            }
        }
        assert!(v_recovered);
    }

    #[tokio::test]
    async fn set_dedup_collapses_identical_blobs_and_vectors_to_three_spans() {
        let project = test_project();
        let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
        let db = project.database(&root).await;

        let shared_hist_only = Bytes::from(vec![1u8; 500]);
        let shared_hist_to_live = Bytes::from(vec![2u8; 700]);
        let distinct_a = Bytes::from(vec![3u8; 300]);
        let distinct_b = Bytes::from(vec![3u8; 300]); // distinct allocation, identical bytes

        let vec_hist_only = make_vector_value(&[1.0, 2.0]); // 16 bytes
        let vec_hist_to_live = make_vector_value(&[3.0, 4.0, 5.0]); // 24 bytes
        let vec_distinct_a = make_vector_value(&[9.0]); // 8 bytes
        let vec_distinct_b = make_vector_value(&[9.0]); // distinct Arc, identical coords

        let d1: DocumentRef = format!("{root}/t1/d1").parse().unwrap();
        db.update_doc(
            &d1,
            FieldMap::from([
                ("b_hist".to_string(), Value::bytes(shared_hist_only)),
                (
                    "b_live".to_string(),
                    Value::bytes(shared_hist_to_live.clone()),
                ),
                ("b_dist".to_string(), Value::bytes(distinct_a)),
                ("v_hist".to_string(), vec_hist_only),
                ("v_live".to_string(), vec_hist_to_live.clone()),
                ("v_dist".to_string(), vec_distinct_a),
            ]),
            None,
            None,
            None,
        )
        .await
        .unwrap();

        // Full `set()` overwrite deduplicates identical `b_dist` and `v_dist` back to v1's spans.
        db.update_doc(
            &d1,
            FieldMap::from([
                ("b_live".to_string(), Value::bytes(shared_hist_to_live)),
                ("b_dist".to_string(), Value::bytes(distinct_b)),
                ("v_live".to_string(), vec_hist_to_live),
                ("v_dist".to_string(), vec_distinct_b),
            ]),
            None,
            None,
            None,
        )
        .await
        .unwrap();

        let summary = project.usage_summary(None).await.unwrap();
        let t1 = &summary.live_databases[0].collections[0];
        assert_eq!(t1.all_versions_payload.unique_bytes_blobs, 3);
        assert_eq!(t1.all_versions_payload.unique_bytes_backing_bytes, 1500);
        assert_eq!(t1.live_payload.unique_bytes_blobs, 2);
        assert_eq!(t1.live_payload.unique_bytes_backing_bytes, 1000);
        assert_eq!(t1.all_versions_payload.unique_vectors, 3);
        assert_eq!(t1.all_versions_payload.unique_vector_backing_bytes, 48);
        assert_eq!(t1.live_payload.unique_vectors, 2);
        assert_eq!(t1.live_payload.unique_vector_backing_bytes, 32);
        assert_eq!(t1.adjacent_version_comparisons.unchanged_fields, 4);
        assert_eq!(
            t1.adjacent_version_comparisons
                .unchanged_deep_cloned_logical_bytes,
            0
        );
    }

    #[tokio::test]
    async fn pair_state_shared_ancestor_mutated_nested_map_unshared_and_mathematical_invariants() {
        let project = test_project();
        let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
        let db = project.database(&root).await;

        // 1. 550-level SharedAncestor via `update_doc(..., None)` (`dedup_against` depth >= 64
        //    fallback swaps handle so unchanged deep tree reports 0 deep-cloned bytes).
        let deep_map = make_deep_nested_map(550, Value::string("leaf"));
        let deep_keys_bytes: u64 = (0..550).map(|lvl| format!("k{lvl}").len() as u64).sum();
        let expected_deep_entry = 4 + deep_keys_bytes + 4;
        let d_deep: DocumentRef = format!("{root}/deep_shared/d1").parse().unwrap();
        db.update_doc(
            &d_deep,
            FieldMap::from([
                ("deep".to_string(), deep_map.clone()),
                ("keep".to_string(), Value::string("stay")),
                ("rev".to_string(), Value::integer(0)),
            ]),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        db.update_doc(
            &d_deep,
            FieldMap::from([
                ("deep".to_string(), deep_map),
                ("keep".to_string(), Value::string("stay")),
                ("rev".to_string(), Value::integer(1)),
            ]),
            None,
            None,
            None,
        )
        .await
        .unwrap();

        // 2. Mutated nested map via partial update (`update_mask: ["state.code"]`) + equal-length
        //    array containing a shared map + untouched top-level field: only changed keys/leaves
        //    contribute to `compared_deep_cloned_logical_bytes`, while `unchanged_deep_cloned` ==
        // 0.
        let shared_arr_map =
            Value::map(FieldMap::from([("inner".to_string(), Value::integer(42))]));
        let d_nested: DocumentRef = format!("{root}/mutated_nested/d1").parse().unwrap();
        db.update_doc(
            &d_nested,
            FieldMap::from([
                ("top_keep".to_string(), Value::string("unchanged-top-str")),
                (
                    "state".to_string(),
                    Value::map(FieldMap::from([
                        ("code".to_string(), Value::string("queued")),
                        ("log".to_string(), Value::string("x".repeat(200))),
                        ("blob".to_string(), Value::bytes(Bytes::from(vec![7u8; 64]))),
                        ("vec".to_string(), make_vector_value(&[1.0, 2.0])),
                        (
                            "meta".to_string(),
                            Value::map(FieldMap::from([(
                                "region".to_string(),
                                Value::string("eu"),
                            )])),
                        ),
                    ])),
                ),
                (
                    "arr".to_string(),
                    Value::array(vec![shared_arr_map.clone(), Value::integer(1)]),
                ),
            ]),
            None,
            None,
            None,
        )
        .await
        .unwrap();

        db.update_doc(
            &d_nested,
            FieldMap::from([
                (
                    "state".to_string(),
                    Value::map(FieldMap::from([(
                        "code".to_string(),
                        Value::string("done"),
                    )])),
                ),
                (
                    "arr".to_string(),
                    Value::array(vec![shared_arr_map, Value::integer(2)]),
                ),
            ]),
            Some(googleapis::google::firestore::v1::DocumentMask {
                field_paths: vec!["state.code".to_string(), "arr".to_string()],
            }),
            None,
            None,
        )
        .await
        .unwrap();

        // 3. Unshared identical fields via `maybe_add_version` report `> 0` deep-cloned bytes,
        //    whereas a shared partial update reports `0`.
        let d_unshared: DocumentRef = format!("{root}/unshared_identical/d1").parse().unwrap();
        db.update_doc(
            &d_unshared,
            FieldMap::from([
                ("keep".to_string(), Value::string("identical-payload")),
                ("cnt".to_string(), Value::integer(1)),
            ]),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        append_unshared_version(
            &db,
            &d_unshared,
            FieldMap::from([
                ("keep".to_string(), Value::string("identical-payload")),
                ("cnt".to_string(), Value::integer(2)),
            ]),
        )
        .await;

        let summary = project.usage_summary(None).await.unwrap();
        let db_sum = &summary.live_databases[0];
        let find_col = |name: &str| {
            db_sum
                .collections
                .iter()
                .find(|c| c.path_template == name)
                .unwrap()
                .adjacent_version_comparisons
        };

        let deep_adj = find_col("deep_shared");
        assert_eq!(deep_adj.unchanged_fields, 2);
        assert_eq!(deep_adj.unchanged_deep_cloned_logical_bytes, 0);
        let rev_bytes = ("rev".len() + 8) as u64;
        assert_eq!(deep_adj.compared_deep_cloned_logical_bytes, rev_bytes);
        assert_eq!(
            deep_adj.unchanged_logical_bytes,
            expected_deep_entry + ("keep".len() + "stay".len()) as u64
        );
        assert_adjacent_invariants(deep_adj, rev_bytes, rev_bytes);

        let nested_adj = find_col("mutated_nested");
        assert_eq!(nested_adj.unchanged_fields, 1);
        assert_eq!(nested_adj.unchanged_deep_cloned_logical_bytes, 0);
        let state_full_bytes = ("state".len()
            + "code".len()
            + "done".len()
            + "log".len()
            + 200
            + "blob".len()
            + 64
            + "vec".len()
            + 16
            + "meta".len()
            + "region".len()
            + "eu".len()) as u64;
        let arr_full_bytes = ("arr".len() + "inner".len() + 8 + 8) as u64;
        let expected_changed_logical = state_full_bytes + arr_full_bytes;
        // Unshared bytes in changed top-level fields:
        // - `state`: `"state"` (5) + `"code"` (4) + `"done"` (4) = 13 (log/blob/vec/meta are
        //   SharedAncestor)
        // - `arr`: `"arr"` (3) + element 0 (`shared_arr_map` has `ptr_eq` FieldMap -> 0!) + element
        //   1 (8) = 11
        let expected_changed_unshared =
            ("state".len() + "code".len() + "done".len() + "arr".len() + 8) as u64;
        assert_eq!(
            nested_adj.compared_deep_cloned_logical_bytes,
            expected_changed_unshared
        );
        assert_adjacent_invariants(
            nested_adj,
            expected_changed_logical,
            expected_changed_unshared,
        );

        let unshared_adj = find_col("unshared_identical");
        assert_eq!(unshared_adj.unchanged_fields, 1);
        let keep_bytes = ("keep".len() + "identical-payload".len()) as u64;
        let cnt_bytes = ("cnt".len() + 8) as u64;
        assert_eq!(unshared_adj.unchanged_deep_cloned_logical_bytes, keep_bytes);
        assert!(unshared_adj.unchanged_deep_cloned_logical_bytes > 0);
        assert_adjacent_invariants(unshared_adj, cnt_bytes, cnt_bytes);
    }

    #[tokio::test]
    async fn pair_state_unequal_length_array_transitions_fall_back_to_unshared() {
        let project = test_project();
        let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
        let db = project.database(&root).await;

        // 1. Growing `[1]` -> `[1, "extra"]`: trailing element must not be dropped by `.zip()`.
        let d_grow: DocumentRef = format!("{root}/arr_grow/d1").parse().unwrap();
        db.update_doc(
            &d_grow,
            FieldMap::from([("arr".to_string(), Value::array(vec![Value::integer(1)]))]),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        db.update_doc(
            &d_grow,
            FieldMap::from([(
                "arr".to_string(),
                Value::array(vec![Value::integer(1), Value::string("extra")]),
            )]),
            None,
            None,
            None,
        )
        .await
        .unwrap();

        // 2. Shrinking `[shared_map, 1]` -> `[shared_map]`: element `[0]` must fall back to
        //    `PairState::Unshared` rather than pairing as `SharedAncestor`.
        let shared_map = Value::map(FieldMap::from([("inner".to_string(), Value::integer(42))]));
        let d_shrink: DocumentRef = format!("{root}/arr_shrink/d1").parse().unwrap();
        db.update_doc(
            &d_shrink,
            FieldMap::from([(
                "arr".to_string(),
                Value::array(vec![shared_map.clone(), Value::integer(1)]),
            )]),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        db.update_doc(
            &d_shrink,
            FieldMap::from([("arr".to_string(), Value::array(vec![shared_map]))]),
            None,
            None,
            None,
        )
        .await
        .unwrap();

        let summary = project.usage_summary(None).await.unwrap();
        let db_sum = &summary.live_databases[0];
        let find_col = |name: &str| {
            db_sum
                .collections
                .iter()
                .find(|c| c.path_template == name)
                .unwrap()
        };

        let grow_col = find_col("arr_grow");
        let grow_expected_bytes = ("arr".len() + 8 + "extra".len()) as u64;
        assert_eq!(grow_col.live_payload.field_key_bytes, "arr".len() as u64);
        assert_eq!(
            grow_col.live_payload.by_value_type.array,
            ValueTypeMetrics {
                count: 1,
                logical_bytes: 0,
            }
        );
        assert_eq!(
            grow_col.live_payload.by_value_type.integer,
            ValueTypeMetrics {
                count: 1,
                logical_bytes: 8,
            }
        );
        assert_eq!(
            grow_col.live_payload.by_value_type.string,
            ValueTypeMetrics {
                count: 1,
                logical_bytes: "extra".len() as u64,
            }
        );
        assert_eq!(
            grow_col.live_payload.total_logical_bytes,
            grow_expected_bytes
        );

        let grow_adj = grow_col.adjacent_version_comparisons;
        assert_eq!(grow_adj.compared_transitions, 1);
        assert_eq!(grow_adj.compared_fields, 1);
        assert_eq!(grow_adj.unchanged_fields, 0);
        assert_eq!(grow_adj.compared_logical_bytes, grow_expected_bytes);
        assert_eq!(grow_adj.unchanged_logical_bytes, 0);
        assert_eq!(
            grow_adj.compared_deep_cloned_logical_bytes,
            grow_expected_bytes
        );
        assert_eq!(grow_adj.unchanged_deep_cloned_logical_bytes, 0);
        assert_adjacent_invariants(grow_adj, grow_expected_bytes, grow_expected_bytes);

        let shrink_col = find_col("arr_shrink");
        let shrink_expected_bytes = ("arr".len() + "inner".len() + 8) as u64;
        assert_eq!(
            shrink_col.live_payload.total_logical_bytes,
            shrink_expected_bytes
        );
        let shrink_adj = shrink_col.adjacent_version_comparisons;
        assert_eq!(shrink_adj.compared_transitions, 1);
        assert_eq!(shrink_adj.compared_fields, 1);
        assert_eq!(shrink_adj.unchanged_fields, 0);
        assert_eq!(shrink_adj.compared_logical_bytes, shrink_expected_bytes);
        assert_eq!(shrink_adj.unchanged_logical_bytes, 0);
        assert_eq!(
            shrink_adj.compared_deep_cloned_logical_bytes,
            shrink_expected_bytes
        );
        assert_eq!(shrink_adj.unchanged_deep_cloned_logical_bytes, 0);
        assert_adjacent_invariants(shrink_adj, shrink_expected_bytes, shrink_expected_bytes);
    }

    #[tokio::test]
    async fn pair_state_edge_branches_preserve_invariants() {
        let project = test_project();
        let root: RootRef = "projects/p/databases/(default)".parse().unwrap();
        let db = project.database(&root).await;

        // (a) `same_root_map` via `append_unshared_version` with `prev.fields.clone()`.
        let d_same: DocumentRef = format!("{root}/same_root/d1").parse().unwrap();
        db.update_doc(
            &d_same,
            FieldMap::from([
                ("a".to_string(), Value::string("hello")),
                ("b".to_string(), Value::integer(7)),
            ]),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        let prev_fields = db
            .peek_doc_meta(&d_same)
            .await
            .unwrap()
            .unwrap()
            .read_latest_uncontended(|c| c.current_version().unwrap().fields.clone());
        append_unshared_version(&db, &d_same, prev_fields).await;

        // (b) Representation-only transitions (`1i64 -> 1.0f64`, `-0.0 -> +0.0`, distinct NaN bits)
        //     must report `unchanged_fields == 0` via `storage_eq_with_stack`.
        let d_repr: DocumentRef = format!("{root}/repr_only/d1").parse().unwrap();
        db.update_doc(
            &d_repr,
            FieldMap::from([
                ("num".to_string(), Value::integer(1)),
                ("zero".to_string(), Value::double(-0.0)),
                (
                    "nan".to_string(),
                    Value::double(f64::from_bits(0x7ff8_0000_0000_0001)),
                ),
            ]),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        append_unshared_version(
            &db,
            &d_repr,
            FieldMap::from([
                ("num".to_string(), Value::double(1.0)),
                ("zero".to_string(), Value::double(0.0)),
                (
                    "nan".to_string(),
                    Value::double(f64::from_bits(0x7ff8_0000_0000_0002)),
                ),
            ]),
        )
        .await;

        // (c) Distinct top-level `FieldEntry` wrapping a `ptr_eq` nested `FieldMap`:
        //     counts `top_key.len()` (not 0, and not nested map bytes) as deep-cloned.
        let d_wrap: DocumentRef = format!("{root}/distinct_entry_shared_map/d1")
            .parse()
            .unwrap();
        let shared_nested = Value::map(FieldMap::from([(
            "inner".to_string(),
            Value::string("payload"),
        )]));
        db.update_doc(
            &d_wrap,
            FieldMap::from([("top".to_string(), shared_nested.clone())]),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        append_unshared_version(
            &db,
            &d_wrap,
            FieldMap::from([("top".to_string(), shared_nested)]),
        )
        .await;

        // (d) Newly added key inside a `Paired` nested map.
        let d_add: DocumentRef = format!("{root}/nested_add_key/d1").parse().unwrap();
        db.update_doc(
            &d_add,
            FieldMap::from([(
                "box".to_string(),
                Value::map(FieldMap::from([("keep".to_string(), Value::integer(1))])),
            )]),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        db.update_doc(
            &d_add,
            FieldMap::from([(
                "box".to_string(),
                Value::map(FieldMap::from([("added".to_string(), Value::string("hi"))])),
            )]),
            Some(googleapis::google::firestore::v1::DocumentMask {
                field_paths: vec!["box.added".to_string()],
            }),
            None,
            None,
        )
        .await
        .unwrap();

        // (e) Non-map -> map replacement.
        let d_repl: DocumentRef = format!("{root}/non_map_to_map/d1").parse().unwrap();
        db.update_doc(
            &d_repl,
            FieldMap::from([("slot".to_string(), Value::integer(9))]),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        db.update_doc(
            &d_repl,
            FieldMap::from([(
                "slot".to_string(),
                Value::map(FieldMap::from([("k".to_string(), Value::string("abc"))])),
            )]),
            None,
            None,
            None,
        )
        .await
        .unwrap();

        let summary = project.usage_summary(None).await.unwrap();
        let db_sum = &summary.live_databases[0];
        let find_adj = |name: &str| {
            db_sum
                .collections
                .iter()
                .find(|c| c.path_template == name)
                .unwrap()
                .adjacent_version_comparisons
        };

        // (a) same_root_map
        let same_adj = find_adj("same_root");
        let same_bytes = ("a".len() + "hello".len() + "b".len() + 8) as u64;
        assert_eq!(same_adj.compared_transitions, 1);
        assert_eq!(same_adj.compared_fields, 2);
        assert_eq!(same_adj.unchanged_fields, 2);
        assert_eq!(same_adj.unchanged_logical_bytes, same_bytes);
        assert_eq!(same_adj.compared_deep_cloned_logical_bytes, 0);
        assert_eq!(same_adj.unchanged_deep_cloned_logical_bytes, 0);
        assert_adjacent_invariants(same_adj, 0, 0);

        // (b) representation-only transitions
        let repr_adj = find_adj("repr_only");
        let repr_bytes = ("num".len() + 8 + "zero".len() + 8 + "nan".len() + 8) as u64;
        assert_eq!(repr_adj.compared_transitions, 1);
        assert_eq!(repr_adj.compared_fields, 3);
        assert_eq!(repr_adj.unchanged_fields, 0);
        assert_eq!(repr_adj.compared_logical_bytes, repr_bytes);
        assert_eq!(repr_adj.unchanged_logical_bytes, 0);
        assert_eq!(repr_adj.compared_deep_cloned_logical_bytes, repr_bytes);
        assert_eq!(repr_adj.unchanged_deep_cloned_logical_bytes, 0);
        assert_adjacent_invariants(repr_adj, repr_bytes, repr_bytes);

        // (c) distinct top-level FieldEntry wrapping ptr_eq nested FieldMap
        let wrap_adj = find_adj("distinct_entry_shared_map");
        let wrap_total = ("top".len() + "inner".len() + "payload".len()) as u64;
        let wrap_deep = "top".len() as u64;
        assert_eq!(wrap_adj.compared_transitions, 1);
        assert_eq!(wrap_adj.compared_fields, 1);
        assert_eq!(wrap_adj.unchanged_fields, 1);
        assert_eq!(wrap_adj.compared_logical_bytes, wrap_total);
        assert_eq!(wrap_adj.unchanged_logical_bytes, wrap_total);
        assert_eq!(wrap_adj.compared_deep_cloned_logical_bytes, wrap_deep);
        assert_eq!(wrap_adj.unchanged_deep_cloned_logical_bytes, wrap_deep);
        assert_adjacent_invariants(wrap_adj, 0, 0);

        // (d) newly added key inside a Paired nested map
        let add_adj = find_adj("nested_add_key");
        let add_logical = ("box".len() + "keep".len() + 8 + "added".len() + "hi".len()) as u64;
        let add_deep = ("box".len() + "added".len() + "hi".len()) as u64;
        assert_eq!(add_adj.compared_transitions, 1);
        assert_eq!(add_adj.compared_fields, 1);
        assert_eq!(add_adj.unchanged_fields, 0);
        assert_eq!(add_adj.compared_logical_bytes, add_logical);
        assert_eq!(add_adj.unchanged_logical_bytes, 0);
        assert_eq!(add_adj.compared_deep_cloned_logical_bytes, add_deep);
        assert_eq!(add_adj.unchanged_deep_cloned_logical_bytes, 0);
        assert_adjacent_invariants(add_adj, add_logical, add_deep);

        // (e) non-map -> map replacement
        let repl_adj = find_adj("non_map_to_map");
        let repl_bytes = ("slot".len() + "k".len() + "abc".len()) as u64;
        assert_eq!(repl_adj.compared_transitions, 1);
        assert_eq!(repl_adj.compared_fields, 1);
        assert_eq!(repl_adj.unchanged_fields, 0);
        assert_eq!(repl_adj.compared_logical_bytes, repl_bytes);
        assert_eq!(repl_adj.unchanged_logical_bytes, 0);
        assert_eq!(repl_adj.compared_deep_cloned_logical_bytes, repl_bytes);
        assert_eq!(repl_adj.unchanged_deep_cloned_logical_bytes, 0);
        assert_adjacent_invariants(repl_adj, repl_bytes, repl_bytes);
    }
}
