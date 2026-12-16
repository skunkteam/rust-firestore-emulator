//! Canonical benchmark scenario catalog, scale specifications, and Criterion path mapping.
//!
//! All 28 benchmark scenarios across the five workload suites are registered once in [`SCENARIOS`],
//! with strongly typed scale geometry provided by [`ScenarioScale`] so workload generators,
//! suite runners, snapshot provenance, and human-readable denominators share one source of truth.

use std::{fmt, path::PathBuf};

use clap::ValueEnum;
use serde::{Deserialize, Serialize};

/// Minimum number of task documents per service required by Suite 5's 5-doc batch commit.
pub const SUITE5_MIN_TASK_DOCS: usize = 5;

/// Fixed number of contention counter documents in Suite 5 (`counter_00..counter_15`).
pub const SUITE5_COUNTER_COUNT: usize = 16;

/// Emulator database edition targeted by a benchmark scenario.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Edition {
    /// Standard Edition (pessimistic Wound-Wait concurrency).
    Standard,
    /// Enterprise Edition (optimistic concurrency and pipeline execution).
    Enterprise,
}

impl Edition {
    /// Returns the lowercase canonical string for this edition.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Enterprise => "enterprise",
        }
    }

    /// Returns `true` when this edition is Enterprise.
    #[must_use]
    pub const fn is_enterprise(self) -> bool {
        matches!(self, Self::Enterprise)
    }
}

impl fmt::Display for Edition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Workload scale mode shared across latency, memory, and smoke targets.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScaleMode {
    /// Full local PR benchmark scale (`<= 60s` per suite).
    Balanced,
    /// Reduced iteration scale (`<= 15s` per suite).
    Quick,
    /// Minimal invariant-verification scale executed in CI (`< 1s` total).
    Smoke,
}

impl ScaleMode {
    /// Selects [`ScaleMode::Quick`] when `quick` is `true`, otherwise [`ScaleMode::Balanced`].
    #[must_use]
    pub const fn from_quick(quick: bool) -> Self {
        if quick { Self::Quick } else { Self::Balanced }
    }

    /// Resolves [`ScaleMode::Quick`] or [`ScaleMode::Balanced`] from the `BENCH_QUICK`
    /// environment variable.
    ///
    /// # Errors
    ///
    /// Returns an error if `BENCH_QUICK` is non-UTF-8 or holds an unrecognized value.
    pub fn from_bench_quick_env() -> Result<Self, String> {
        crate::bench_quick_from_env().map(Self::from_quick)
    }

    /// Returns `true` when running in Quick scale mode.
    #[must_use]
    pub const fn is_quick(self) -> bool {
        matches!(self, Self::Quick)
    }

    /// Returns the lowercase canonical string for this scale mode.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Balanced => "balanced",
            Self::Quick => "quick",
            Self::Smoke => "smoke",
        }
    }
}

/// DHAT profiling window scope for a scenario.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DhatScope {
    /// Profiles seeding + workload + `clear_database` delta (`Scope: total`).
    Retention,
    /// Profiles only the post-seed workload window (`Scope: delta`).
    Peak,
}

impl DhatScope {
    /// Returns the comparison table scope label (`"total"` or `"delta"`).
    #[must_use]
    pub const fn table_label(self) -> &'static str {
        match self {
            Self::Retention => "total",
            Self::Peak => "delta",
        }
    }

    /// Returns the lowercase canonical string for this DHAT scope.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Retention => "retention",
            Self::Peak => "peak",
        }
    }
}

/// Criterion sampling strategy used for a scenario.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SamplingStrategy {
    /// Standard Criterion `b.iter(...)` timing loop over a pre-seeded database.
    Iter,
    /// Custom `b.iter_custom` loop isolating mutating runs from seed/teardown with `Flat` sampling.
    IterCustomFlat,
}

/// Workload suite filter used by CLI and reporting APIs.
#[derive(
    Copy, Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize, ValueEnum,
)]
#[serde(rename_all = "snake_case")]
#[value(rename_all = "snake_case")]
pub enum SuiteFilter {
    /// Suite 1: MVCC revision storage, copy amplification, and point reads.
    Mvcc,
    /// Suite 2: `VectorValue` updates, `findNearest` searches, and vector pipelines.
    Vectors,
    /// Suite 3: structured queries, projections, descendants, aggregations, and pipelines.
    Queries,
    /// Suite 4: asymmetric `onSnapshot` document and query listeners.
    Listeners,
    /// Suite 5: multi-service stack mixing listeners, transactions, commits, and reads.
    MultiService,
}

impl SuiteFilter {
    /// All suites in canonical catalog order.
    pub const ALL: [Self; 5] = [
        Self::Mvcc,
        Self::Vectors,
        Self::Queries,
        Self::Listeners,
        Self::MultiService,
    ];

    /// Returns the lowercase canonical suite name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Mvcc => "mvcc",
            Self::Vectors => "vectors",
            Self::Queries => "queries",
            Self::Listeners => "listeners",
            Self::MultiService => "multi_service",
        }
    }
}

impl fmt::Display for SuiteFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Canonical identifiers for all 28 benchmark scenarios in inventory order.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScenarioKey {
    /// `mvcc/partial_update_untouched/standard`
    MvccPartialUpdateUntouched,
    /// `mvcc/mutated_bytes_950k/standard`
    MvccMutatedBytes950k,
    /// `mvcc/point_get_latest/standard`
    MvccPointGetLatest,
    /// `mvcc/point_get_read_time/standard`
    MvccPointGetReadTime,
    /// `mvcc/partial_update_nested_maps/standard`
    MvccPartialUpdateNestedMaps,
    /// `mvcc/batch_get_single/standard`
    MvccBatchGetSingle,
    /// `mvcc/partial_update_nested_subfields/standard`
    MvccPartialUpdateNestedSubfields,
    /// `mvcc/set_overwrite_partial_change/standard`
    MvccSetOverwritePartialChange,
    /// `mvcc/single_version_nested_maps/standard`
    MvccSingleVersionNestedMaps,
    /// `vectors/storage_partial_update/standard`
    VectorsStoragePartialUpdate,
    /// `vectors/find_nearest_cosine/standard`
    VectorsFindNearestCosineStandard,
    /// `vectors/find_nearest_cosine/enterprise`
    VectorsFindNearestCosineEnterprise,
    /// `vectors/find_nearest_euclidean_prefilter/standard`
    VectorsFindNearestEuclideanPrefilter,
    /// `vectors/find_nearest_dot_product/standard`
    VectorsFindNearestDotProduct,
    /// `vectors/find_nearest_pipeline/enterprise`
    VectorsFindNearestPipeline,
    /// `queries/structured_full/standard`
    QueriesStructuredFull,
    /// `queries/structured_projected/standard`
    QueriesStructuredProjected,
    /// `queries/all_descendants_query/standard`
    QueriesAllDescendants,
    /// `queries/aggregation_count_sum_avg/standard`
    QueriesAggregationStandard,
    /// `queries/aggregation_count_sum_avg/enterprise`
    QueriesAggregationEnterprise,
    /// `queries/pipeline_filter_sort_limit/enterprise`
    QueriesPipelineFilterSortLimit,
    /// `queries/high_collection_count/standard`
    QueriesHighCollectionCount,
    /// `listeners/many_listeners_few_docs/standard`
    ListenersManyListenersFewDocs,
    /// `listeners/few_listeners_many_docs_enter_leave/standard`
    ListenersFewListenersManyDocsEnterLeave,
    /// `listeners/few_listeners_many_docs_ordered_reset/standard`
    ListenersFewListenersManyDocsOrderedReset,
    /// `listeners/cross_service_fanout/standard`
    ListenersCrossServiceFanOut,
    /// `multi_service/simulated_stack/standard`
    MultiServiceSimulatedStackStandard,
    /// `multi_service/simulated_stack/enterprise`
    MultiServiceSimulatedStackEnterprise,
}

impl ScenarioKey {
    /// Returns the canonical [`ScenarioDescriptor`] for this scenario key.
    #[must_use]
    pub const fn descriptor(self) -> &'static ScenarioDescriptor {
        match self {
            Self::MvccPartialUpdateUntouched => &SCENARIOS[0],
            Self::MvccMutatedBytes950k => &SCENARIOS[1],
            Self::MvccPointGetLatest => &SCENARIOS[2],
            Self::MvccPointGetReadTime => &SCENARIOS[3],
            Self::MvccPartialUpdateNestedMaps => &SCENARIOS[4],
            Self::MvccBatchGetSingle => &SCENARIOS[5],
            Self::MvccPartialUpdateNestedSubfields => &SCENARIOS[6],
            Self::MvccSetOverwritePartialChange => &SCENARIOS[7],
            Self::MvccSingleVersionNestedMaps => &SCENARIOS[8],
            Self::VectorsStoragePartialUpdate => &SCENARIOS[9],
            Self::VectorsFindNearestCosineStandard => &SCENARIOS[10],
            Self::VectorsFindNearestCosineEnterprise => &SCENARIOS[11],
            Self::VectorsFindNearestEuclideanPrefilter => &SCENARIOS[12],
            Self::VectorsFindNearestDotProduct => &SCENARIOS[13],
            Self::VectorsFindNearestPipeline => &SCENARIOS[14],
            Self::QueriesStructuredFull => &SCENARIOS[15],
            Self::QueriesStructuredProjected => &SCENARIOS[16],
            Self::QueriesAllDescendants => &SCENARIOS[17],
            Self::QueriesAggregationStandard => &SCENARIOS[18],
            Self::QueriesAggregationEnterprise => &SCENARIOS[19],
            Self::QueriesPipelineFilterSortLimit => &SCENARIOS[20],
            Self::QueriesHighCollectionCount => &SCENARIOS[21],
            Self::ListenersManyListenersFewDocs => &SCENARIOS[22],
            Self::ListenersFewListenersManyDocsEnterLeave => &SCENARIOS[23],
            Self::ListenersFewListenersManyDocsOrderedReset => &SCENARIOS[24],
            Self::ListenersCrossServiceFanOut => &SCENARIOS[25],
            Self::MultiServiceSimulatedStackStandard => &SCENARIOS[26],
            Self::MultiServiceSimulatedStackEnterprise => &SCENARIOS[27],
        }
    }

    const fn eq(self, other: Self) -> bool {
        (self as usize) == (other as usize)
    }
}

/// Strongly typed active-scale workload parameters for a benchmark scenario.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ScenarioScale {
    /// Suite 1 write/update workloads (`mvcc/partial_update_untouched`, `mvcc/mutated_bytes_950k`,
    /// `mvcc/partial_update_nested_maps`, `mvcc/partial_update_nested_subfields`,
    /// `mvcc/set_overwrite_partial_change`).
    MvccWrite {
        /// Number of documents seeded and updated.
        docs: usize,
        /// Number of update rounds per document.
        updates: usize,
        /// Payload string or blob byte length per document.
        payload_bytes: usize,
    },
    /// Suite 1 single-version batched insert workload (`mvcc/single_version_nested_maps`).
    MvccInsert {
        /// Number of documents inserted during the measured run.
        docs: usize,
        /// Short-string payload byte length per generated field.
        payload_bytes: usize,
    },
    /// Suite 1 versioned point-get workloads (`mvcc/point_get_latest`, `mvcc/point_get_read_time`,
    /// `mvcc/batch_get_single`).
    MvccPointGet {
        /// Number of seeded documents.
        docs:      usize,
        /// Number of MVCC revisions seeded per document.
        revisions: usize,
        /// Byte length of the padding string on each revision.
        pad_bytes: usize,
    },
    /// Suite 2 vector partial-update workload (`vectors/storage_partial_update`).
    VectorWrite {
        /// Number of seeded and updated vector documents.
        docs: usize,
        /// Number of partial-update rounds per document.
        updates: usize,
        /// Vector dimensionality.
        dims: usize,
        /// Modulo divisor controlling distinct `category` values (`c0..c{N-1}`).
        category_mod: usize,
    },
    /// Suite 2 `findNearest` query and pipeline workloads (`vectors/find_nearest_*`).
    VectorSearch {
        /// Number of seeded vector documents.
        docs: usize,
        /// Vector dimensionality.
        dims: usize,
        /// Top-k result limit.
        limit: usize,
        /// Optional `pad` field byte length per document (used for Smoke pipeline chunking).
        payload_bytes: usize,
        /// Modulo divisor controlling distinct `category` values (`c0..c{N-1}`).
        category_mod: usize,
    },
    /// Suite 3 flat collection query and pipeline workloads (`structured_*`, `pipeline_*`).
    FlatQuery {
        /// Number of flat documents seeded in `col_queries_flat`.
        docs: usize,
        /// Query or pipeline `limit`.
        limit: usize,
        /// Byte length of each document's `blob_text` field.
        payload_bytes: usize,
    },
    /// Suite 3 collection-group scan workload (`queries/all_descendants_query`).
    AllDescendantsQuery {
        /// Number of parent documents (`parents/doc_XXXX`).
        parents: usize,
        /// Number of child documents per parent subcollection (`items`).
        items_per_parent: usize,
        /// Query `limit`.
        limit: usize,
    },
    /// Suite 3 unordered aggregation workload (`queries/aggregation_count_sum_avg/*`).
    Aggregation {
        /// Number of flat documents seeded in `col_queries_flat`.
        docs: usize,
        /// Byte length of each document's `blob_text` field.
        payload_bytes: usize,
    },
    /// Suite 3 high-collection-cardinality query workload (`queries/high_collection_count`).
    HighCollectionCountQuery {
        /// Number of flat target documents seeded in `col_queries_high_target`.
        target_docs: usize,
        /// Number of extra 1-doc nested subcollections seeded alongside the target collection.
        extra_collections: usize,
        /// Query `limit`.
        limit: usize,
        /// Byte length of each target document's `blob_text` field.
        payload_bytes: usize,
    },
    /// Suite 4 fan-out listener workload (`listeners/many_listeners_few_docs`).
    ListenerFanOut {
        /// Total active listen streams (`doc_streams + query_streams`).
        streams: usize,
        /// Number of `DocumentTarget` listen streams.
        doc_streams: usize,
        /// Number of `QueryTarget` listen streams.
        query_streams: usize,
        /// Number of documents seeded in `col_listen_few`.
        docs: usize,
        /// Number of atomic commit rounds.
        rounds: usize,
        /// Byte length of each document's `pad` field.
        payload_bytes: usize,
    },
    /// Suite 4 enter/leave listener reset workload
    /// (`listeners/few_listeners_many_docs_enter_leave`).
    ListenerEnterLeave {
        /// Number of active `QueryTarget` listen streams.
        streams: usize,
        /// Number of documents seeded in `col_listen_many`.
        docs: usize,
        /// Number of membership toggle rounds triggering query resets.
        rounds: usize,
        /// Byte length of each document's `pad` field.
        payload_bytes: usize,
    },
    /// Suite 4 ordered-query listener reset workload
    /// (`listeners/few_listeners_many_docs_ordered_reset`).
    ListenerOrderedReset {
        /// Number of active `QueryTarget` listen streams.
        streams: usize,
        /// Number of documents seeded in `col_listen_many`.
        docs: usize,
        /// Number of matched-document update rounds triggering query resets.
        rounds: usize,
        /// Query `limit`.
        limit: usize,
        /// Byte length of each document's `pad` field.
        payload_bytes: usize,
    },
    /// Suite 4 cross-service listener fan-out workload (`listeners/cross_service_fanout`).
    ListenerCrossServiceFanOut {
        /// Number of independent service collections and active `QueryTarget` listen streams.
        services: usize,
        /// Number of seeded documents per service collection.
        docs_per_service: usize,
        /// Number of cross-service commit rounds.
        rounds: usize,
        /// Byte length of each document's `pad` field.
        payload_bytes: usize,
    },
    /// Suite 5 multi-service mixed workload (`multi_service/simulated_stack/*`).
    MultiService {
        /// Number of concurrent services, active listeners, and worker tasks.
        services: usize,
        /// Number of seeded task documents per service (`tasks_svc_i`).
        docs_per_service: usize,
        /// Number of operations executed by each worker.
        ops_per_worker: usize,
        /// Byte length of each task document's `payload` field.
        payload_bytes: usize,
        /// Number of contention counter documents in `col_counters`.
        counters: usize,
    },
}

/// Structured active-scale parameters persisted in baseline snapshots for provenance validation.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ScenarioParams {
    /// Target database edition.
    pub edition: Edition,
    /// DHAT profiling scope (`Retention` or `Peak`).
    pub dhat_scope: DhatScope,
    /// Whether Quick scale was active.
    pub quick_mode: bool,
    /// Active document count for the scenario, if applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub docs: Option<usize>,
    /// Active update rounds, MVCC revisions, parent collections, listener rounds, or total
    /// collection count (target + extra collections for `queries/high_collection_count`), if
    /// applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updates_or_rounds: Option<usize>,
    /// Active vector dimensions or payload/blob byte size, if applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dims_or_bytes: Option<usize>,
    /// Active query or pipeline result limit, if applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
    /// Active listener or service stream count, if applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub streams: Option<usize>,
    /// Active concurrent worker count, if applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workers: Option<usize>,
    /// Active operation count per worker, if applicable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ops_per_worker: Option<usize>,
}

/// Static catalog entry describing a canonical benchmark scenario.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ScenarioDescriptor {
    /// Enum variant identifying this scenario.
    pub key: ScenarioKey,
    /// Three-segment canonical ID (`<suite>/<scenario>/<edition>`).
    pub canonical_id: &'static str,
    /// Workload suite grouping.
    pub suite: SuiteFilter,
    /// Scenario name segment without suite or edition.
    pub scenario_name: &'static str,
    /// Emulator edition targeted by this scenario.
    pub edition: Edition,
    /// DHAT memory profiling window scope.
    pub dhat_scope: DhatScope,
    /// Criterion latency sampling strategy.
    pub sampling: SamplingStrategy,
}

impl ScenarioDescriptor {
    /// Returns the filesystem-safe scenario ID with `/` replaced by `__`.
    #[must_use]
    pub fn sanitized_id(&self) -> String {
        self.canonical_id.replace('/', "__")
    }

    /// Returns the Criterion benchmark group name (matches the suite name).
    #[must_use]
    pub const fn criterion_group(&self) -> &'static str {
        self.suite.as_str()
    }

    /// Returns the Criterion benchmark ID (`<scenario_name>__<edition>`).
    #[must_use]
    pub fn criterion_id(&self) -> String {
        format!("{}__{}", self.scenario_name, self.edition.as_str())
    }

    /// Returns the relative path to Criterion's `estimates.json` under `CRITERION_HOME`.
    #[must_use]
    pub fn estimates_rel_path(&self) -> PathBuf {
        PathBuf::from(self.criterion_group())
            .join(self.criterion_id())
            .join("new")
            .join("estimates.json")
    }

    /// Returns the strongly typed active-scale workload configuration for `mode`.
    #[must_use]
    pub const fn scale(&self, mode: ScaleMode) -> ScenarioScale {
        match self.key {
            ScenarioKey::MvccPartialUpdateUntouched => {
                let (docs, updates) = match mode {
                    ScaleMode::Balanced => (100, 100),
                    ScaleMode::Quick => (20, 20),
                    ScaleMode::Smoke => (2, 2),
                };
                ScenarioScale::MvccWrite {
                    docs,
                    updates,
                    payload_bytes: 16 * 1024,
                }
            }
            ScenarioKey::MvccMutatedBytes950k => {
                let (docs, updates, payload_bytes) = match mode {
                    ScaleMode::Balanced => (10, 10, 950 * 1024),
                    ScaleMode::Quick => (4, 4, 950 * 1024),
                    ScaleMode::Smoke => (2, 2, 64 * 1024),
                };
                ScenarioScale::MvccWrite {
                    docs,
                    updates,
                    payload_bytes,
                }
            }
            ScenarioKey::MvccPointGetLatest
            | ScenarioKey::MvccPointGetReadTime
            | ScenarioKey::MvccBatchGetSingle => {
                let (docs, revisions) = match mode {
                    ScaleMode::Balanced => (100, 50),
                    ScaleMode::Quick => (20, 10),
                    ScaleMode::Smoke => (2, 2),
                };
                ScenarioScale::MvccPointGet {
                    docs,
                    revisions,
                    pad_bytes: 256,
                }
            }
            ScenarioKey::MvccPartialUpdateNestedMaps => {
                let (docs, updates) = match mode {
                    ScaleMode::Balanced => (250, 16),
                    ScaleMode::Quick => (50, 8),
                    ScaleMode::Smoke => (2, 2),
                };
                ScenarioScale::MvccWrite {
                    docs,
                    updates,
                    payload_bytes: 32,
                }
            }
            ScenarioKey::MvccPartialUpdateNestedSubfields => {
                let (docs, updates) = match mode {
                    ScaleMode::Balanced => (100, 50),
                    ScaleMode::Quick => (20, 10),
                    ScaleMode::Smoke => (2, 2),
                };
                ScenarioScale::MvccWrite {
                    docs,
                    updates,
                    payload_bytes: 16 * 1024,
                }
            }
            ScenarioKey::MvccSetOverwritePartialChange => {
                let (docs, updates) = match mode {
                    ScaleMode::Balanced => (50, 20),
                    ScaleMode::Quick => (10, 10),
                    ScaleMode::Smoke => (2, 2),
                };
                ScenarioScale::MvccWrite {
                    docs,
                    updates,
                    payload_bytes: 16 * 1024,
                }
            }
            ScenarioKey::MvccSingleVersionNestedMaps => {
                let docs = match mode {
                    ScaleMode::Balanced => 1000,
                    ScaleMode::Quick => 250,
                    ScaleMode::Smoke => 4,
                };
                ScenarioScale::MvccInsert {
                    docs,
                    payload_bytes: 32,
                }
            }
            ScenarioKey::VectorsStoragePartialUpdate => {
                let (docs, updates, dims, category_mod) = match mode {
                    ScaleMode::Balanced => (100, 20, 1536, 10),
                    ScaleMode::Quick => (20, 10, 1536, 10),
                    ScaleMode::Smoke => (2, 2, 16, 2),
                };
                ScenarioScale::VectorWrite {
                    docs,
                    updates,
                    dims,
                    category_mod,
                }
            }
            ScenarioKey::VectorsFindNearestCosineStandard
            | ScenarioKey::VectorsFindNearestCosineEnterprise
            | ScenarioKey::VectorsFindNearestDotProduct => {
                let (docs, dims, category_mod) = match mode {
                    ScaleMode::Balanced => (1000, 1536, 10),
                    ScaleMode::Quick => (250, 1536, 10),
                    ScaleMode::Smoke => (4, 16, 2),
                };
                ScenarioScale::VectorSearch {
                    docs,
                    dims,
                    limit: 20,
                    payload_bytes: 0,
                    category_mod,
                }
            }
            ScenarioKey::VectorsFindNearestEuclideanPrefilter => {
                let (docs, dims, category_mod) = match mode {
                    ScaleMode::Balanced => (1000, 768, 10),
                    ScaleMode::Quick => (250, 768, 10),
                    ScaleMode::Smoke => (4, 16, 2),
                };
                ScenarioScale::VectorSearch {
                    docs,
                    dims,
                    limit: 20,
                    payload_bytes: 0,
                    category_mod,
                }
            }
            ScenarioKey::VectorsFindNearestPipeline => {
                let (docs, dims, limit, payload_bytes, category_mod) = match mode {
                    ScaleMode::Balanced => (1000, 1536, 200, 0, 10),
                    ScaleMode::Quick => (250, 1536, 50, 0, 10),
                    ScaleMode::Smoke => (4, 16, 4, 320 * 1024, 2),
                };
                ScenarioScale::VectorSearch {
                    docs,
                    dims,
                    limit,
                    payload_bytes,
                    category_mod,
                }
            }
            ScenarioKey::QueriesStructuredFull
            | ScenarioKey::QueriesStructuredProjected
            | ScenarioKey::QueriesPipelineFilterSortLimit => {
                let docs = match mode {
                    ScaleMode::Balanced => 2000,
                    ScaleMode::Quick => 400,
                    ScaleMode::Smoke => 4,
                };
                ScenarioScale::FlatQuery {
                    docs,
                    limit: 50,
                    payload_bytes: 2048,
                }
            }
            ScenarioKey::QueriesAllDescendants => {
                let (parents, items_per_parent) = match mode {
                    ScaleMode::Balanced => (20, 100),
                    ScaleMode::Quick => (10, 40),
                    ScaleMode::Smoke => (2, 2),
                };
                ScenarioScale::AllDescendantsQuery {
                    parents,
                    items_per_parent,
                    limit: 50,
                }
            }
            ScenarioKey::QueriesAggregationStandard | ScenarioKey::QueriesAggregationEnterprise => {
                let docs = match mode {
                    ScaleMode::Balanced => 2000,
                    ScaleMode::Quick => 400,
                    ScaleMode::Smoke => 4,
                };
                ScenarioScale::Aggregation {
                    docs,
                    payload_bytes: 2048,
                }
            }
            ScenarioKey::QueriesHighCollectionCount => {
                let (target_docs, extra_collections) = match mode {
                    ScaleMode::Balanced => (200, 640),
                    ScaleMode::Quick => (40, 128),
                    ScaleMode::Smoke => (4, 4),
                };
                ScenarioScale::HighCollectionCountQuery {
                    target_docs,
                    extra_collections,
                    limit: 50,
                    payload_bytes: 512,
                }
            }
            ScenarioKey::ListenersManyListenersFewDocs => {
                let (streams, docs, rounds) = match mode {
                    ScaleMode::Balanced => (50, 20, 20),
                    ScaleMode::Quick => (16, 10, 5),
                    ScaleMode::Smoke => (2, 2, 2),
                };
                let doc_streams = streams / 2;
                let query_streams = streams - doc_streams;
                ScenarioScale::ListenerFanOut {
                    streams,
                    doc_streams,
                    query_streams,
                    docs,
                    rounds,
                    payload_bytes: 1024,
                }
            }
            ScenarioKey::ListenersFewListenersManyDocsEnterLeave => {
                let (streams, docs, rounds) = match mode {
                    ScaleMode::Balanced => (4, 2000, 10),
                    ScaleMode::Quick => (2, 400, 4),
                    ScaleMode::Smoke => (2, 4, 2),
                };
                ScenarioScale::ListenerEnterLeave {
                    streams,
                    docs,
                    rounds,
                    payload_bytes: 1024,
                }
            }
            ScenarioKey::ListenersFewListenersManyDocsOrderedReset => {
                let (streams, docs, rounds) = match mode {
                    ScaleMode::Balanced => (4, 2000, 10),
                    ScaleMode::Quick => (2, 400, 4),
                    ScaleMode::Smoke => (2, 4, 2),
                };
                ScenarioScale::ListenerOrderedReset {
                    streams,
                    docs,
                    rounds,
                    limit: 50,
                    payload_bytes: 1024,
                }
            }
            ScenarioKey::ListenersCrossServiceFanOut => {
                let (services, docs_per_service, rounds) = match mode {
                    ScaleMode::Balanced => (36, 10, 5),
                    ScaleMode::Quick => (12, 5, 3),
                    ScaleMode::Smoke => (4, 2, 2),
                };
                ScenarioScale::ListenerCrossServiceFanOut {
                    services,
                    docs_per_service,
                    rounds,
                    payload_bytes: 512,
                }
            }
            ScenarioKey::MultiServiceSimulatedStackStandard
            | ScenarioKey::MultiServiceSimulatedStackEnterprise => {
                let (services, ops_per_worker, docs_per_service) = match mode {
                    ScaleMode::Balanced => (8, 100, 25),
                    ScaleMode::Quick => (4, 50, 25),
                    ScaleMode::Smoke => (2, 4, SUITE5_MIN_TASK_DOCS),
                };
                ScenarioScale::MultiService {
                    services,
                    docs_per_service,
                    ops_per_worker,
                    payload_bytes: 16 * 1024,
                    counters: SUITE5_COUNTER_COUNT,
                }
            }
        }
    }

    /// Returns active-scale provenance parameters for `mode`.
    #[must_use]
    pub const fn params(&self, mode: ScaleMode) -> ScenarioParams {
        let mut params = ScenarioParams {
            edition: self.edition,
            dhat_scope: self.dhat_scope,
            quick_mode: mode.is_quick(),
            docs: None,
            updates_or_rounds: None,
            dims_or_bytes: None,
            limit: None,
            streams: None,
            workers: None,
            ops_per_worker: None,
        };

        match self.scale(mode) {
            ScenarioScale::MvccWrite {
                docs,
                updates,
                payload_bytes,
            } => {
                params.docs = Some(docs);
                params.updates_or_rounds = Some(updates);
                params.dims_or_bytes = Some(payload_bytes);
            }
            ScenarioScale::MvccInsert {
                docs,
                payload_bytes,
            } => {
                params.docs = Some(docs);
                params.dims_or_bytes = Some(payload_bytes);
            }
            ScenarioScale::MvccPointGet {
                docs, revisions, ..
            } => {
                params.docs = Some(docs);
                params.updates_or_rounds = Some(revisions);
            }
            ScenarioScale::VectorWrite {
                docs,
                updates,
                dims,
                ..
            } => {
                params.docs = Some(docs);
                params.updates_or_rounds = Some(updates);
                params.dims_or_bytes = Some(dims);
            }
            ScenarioScale::VectorSearch {
                docs, dims, limit, ..
            } => {
                params.docs = Some(docs);
                params.dims_or_bytes = Some(dims);
                params.limit = Some(limit);
            }
            ScenarioScale::FlatQuery { docs, limit, .. } => {
                params.docs = Some(docs);
                params.limit = Some(limit);
            }
            ScenarioScale::AllDescendantsQuery {
                parents,
                items_per_parent,
                limit,
            } => {
                params.docs = Some(parents * items_per_parent);
                params.updates_or_rounds = Some(parents);
                params.limit = Some(limit);
            }
            ScenarioScale::Aggregation { docs, .. } => {
                params.docs = Some(docs);
            }
            ScenarioScale::HighCollectionCountQuery {
                target_docs,
                extra_collections,
                limit,
                ..
            } => {
                params.docs = Some(target_docs + extra_collections);
                params.updates_or_rounds = Some(extra_collections + 1);
                params.limit = Some(limit);
            }
            ScenarioScale::ListenerFanOut {
                streams,
                docs,
                rounds,
                ..
            }
            | ScenarioScale::ListenerEnterLeave {
                streams,
                docs,
                rounds,
                ..
            } => {
                params.streams = Some(streams);
                params.docs = Some(docs);
                params.updates_or_rounds = Some(rounds);
            }
            ScenarioScale::ListenerCrossServiceFanOut {
                services,
                docs_per_service,
                rounds,
                ..
            } => {
                params.streams = Some(services);
                params.docs = Some(services * docs_per_service);
                params.updates_or_rounds = Some(rounds);
            }
            ScenarioScale::ListenerOrderedReset {
                streams,
                docs,
                rounds,
                limit,
                ..
            } => {
                params.streams = Some(streams);
                params.docs = Some(docs);
                params.updates_or_rounds = Some(rounds);
                params.limit = Some(limit);
            }
            ScenarioScale::MultiService {
                services,
                docs_per_service,
                ops_per_worker,
                ..
            } => {
                params.streams = Some(services);
                params.workers = Some(services);
                params.ops_per_worker = Some(ops_per_worker);
                params.docs = Some(services * docs_per_service);
            }
        }

        params
    }

    /// Returns the human-readable unit denominator reflecting active scale counts for `mode`.
    #[must_use]
    pub fn denominator(&self, mode: ScaleMode) -> String {
        match self.scale(mode) {
            ScenarioScale::MvccWrite { docs, updates, .. }
            | ScenarioScale::VectorWrite { docs, updates, .. } => {
                format!("per {docs}×{updates} run")
            }
            ScenarioScale::MvccInsert { docs, .. } => format!("per {docs}-doc insert"),
            ScenarioScale::MvccPointGet { .. } => "per RPC".to_owned(),
            ScenarioScale::VectorSearch { .. } | ScenarioScale::FlatQuery { .. }
                if matches!(
                    self.key,
                    ScenarioKey::VectorsFindNearestPipeline
                        | ScenarioKey::QueriesPipelineFilterSortLimit
                ) =>
            {
                "per pipeline".to_owned()
            }
            ScenarioScale::VectorSearch { .. }
            | ScenarioScale::FlatQuery { .. }
            | ScenarioScale::AllDescendantsQuery { .. }
            | ScenarioScale::Aggregation { .. }
            | ScenarioScale::HighCollectionCountQuery { .. } => "per query".to_owned(),
            ScenarioScale::ListenerFanOut { rounds, .. }
            | ScenarioScale::ListenerCrossServiceFanOut { rounds, .. } => {
                format!("per {rounds}-round fan-out")
            }
            ScenarioScale::ListenerEnterLeave { rounds, .. }
            | ScenarioScale::ListenerOrderedReset { rounds, .. } => {
                format!("per {rounds}-round reset")
            }
            ScenarioScale::MultiService {
                services,
                ops_per_worker,
                ..
            } => {
                let total_ops = services * ops_per_worker;
                format!("per {total_ops}-op run")
            }
        }
    }
}

/// Canonical registry of all 28 scenarios in inventory order.
pub const SCENARIOS: [ScenarioDescriptor; 28] = [
    ScenarioDescriptor {
        key: ScenarioKey::MvccPartialUpdateUntouched,
        canonical_id: "mvcc/partial_update_untouched/standard",
        suite: SuiteFilter::Mvcc,
        scenario_name: "partial_update_untouched",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Retention,
        sampling: SamplingStrategy::IterCustomFlat,
    },
    ScenarioDescriptor {
        key: ScenarioKey::MvccMutatedBytes950k,
        canonical_id: "mvcc/mutated_bytes_950k/standard",
        suite: SuiteFilter::Mvcc,
        scenario_name: "mutated_bytes_950k",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Retention,
        sampling: SamplingStrategy::IterCustomFlat,
    },
    ScenarioDescriptor {
        key: ScenarioKey::MvccPointGetLatest,
        canonical_id: "mvcc/point_get_latest/standard",
        suite: SuiteFilter::Mvcc,
        scenario_name: "point_get_latest",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::Iter,
    },
    ScenarioDescriptor {
        key: ScenarioKey::MvccPointGetReadTime,
        canonical_id: "mvcc/point_get_read_time/standard",
        suite: SuiteFilter::Mvcc,
        scenario_name: "point_get_read_time",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::Iter,
    },
    ScenarioDescriptor {
        key: ScenarioKey::MvccPartialUpdateNestedMaps,
        canonical_id: "mvcc/partial_update_nested_maps/standard",
        suite: SuiteFilter::Mvcc,
        scenario_name: "partial_update_nested_maps",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Retention,
        sampling: SamplingStrategy::IterCustomFlat,
    },
    ScenarioDescriptor {
        key: ScenarioKey::MvccBatchGetSingle,
        canonical_id: "mvcc/batch_get_single/standard",
        suite: SuiteFilter::Mvcc,
        scenario_name: "batch_get_single",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::Iter,
    },
    ScenarioDescriptor {
        key: ScenarioKey::MvccPartialUpdateNestedSubfields,
        canonical_id: "mvcc/partial_update_nested_subfields/standard",
        suite: SuiteFilter::Mvcc,
        scenario_name: "partial_update_nested_subfields",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Retention,
        sampling: SamplingStrategy::IterCustomFlat,
    },
    ScenarioDescriptor {
        key: ScenarioKey::MvccSetOverwritePartialChange,
        canonical_id: "mvcc/set_overwrite_partial_change/standard",
        suite: SuiteFilter::Mvcc,
        scenario_name: "set_overwrite_partial_change",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Retention,
        sampling: SamplingStrategy::IterCustomFlat,
    },
    ScenarioDescriptor {
        key: ScenarioKey::MvccSingleVersionNestedMaps,
        canonical_id: "mvcc/single_version_nested_maps/standard",
        suite: SuiteFilter::Mvcc,
        scenario_name: "single_version_nested_maps",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Retention,
        sampling: SamplingStrategy::IterCustomFlat,
    },
    ScenarioDescriptor {
        key: ScenarioKey::VectorsStoragePartialUpdate,
        canonical_id: "vectors/storage_partial_update/standard",
        suite: SuiteFilter::Vectors,
        scenario_name: "storage_partial_update",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Retention,
        sampling: SamplingStrategy::IterCustomFlat,
    },
    ScenarioDescriptor {
        key: ScenarioKey::VectorsFindNearestCosineStandard,
        canonical_id: "vectors/find_nearest_cosine/standard",
        suite: SuiteFilter::Vectors,
        scenario_name: "find_nearest_cosine",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::Iter,
    },
    ScenarioDescriptor {
        key: ScenarioKey::VectorsFindNearestCosineEnterprise,
        canonical_id: "vectors/find_nearest_cosine/enterprise",
        suite: SuiteFilter::Vectors,
        scenario_name: "find_nearest_cosine",
        edition: Edition::Enterprise,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::Iter,
    },
    ScenarioDescriptor {
        key: ScenarioKey::VectorsFindNearestEuclideanPrefilter,
        canonical_id: "vectors/find_nearest_euclidean_prefilter/standard",
        suite: SuiteFilter::Vectors,
        scenario_name: "find_nearest_euclidean_prefilter",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::Iter,
    },
    ScenarioDescriptor {
        key: ScenarioKey::VectorsFindNearestDotProduct,
        canonical_id: "vectors/find_nearest_dot_product/standard",
        suite: SuiteFilter::Vectors,
        scenario_name: "find_nearest_dot_product",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::Iter,
    },
    ScenarioDescriptor {
        key: ScenarioKey::VectorsFindNearestPipeline,
        canonical_id: "vectors/find_nearest_pipeline/enterprise",
        suite: SuiteFilter::Vectors,
        scenario_name: "find_nearest_pipeline",
        edition: Edition::Enterprise,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::Iter,
    },
    ScenarioDescriptor {
        key: ScenarioKey::QueriesStructuredFull,
        canonical_id: "queries/structured_full/standard",
        suite: SuiteFilter::Queries,
        scenario_name: "structured_full",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::Iter,
    },
    ScenarioDescriptor {
        key: ScenarioKey::QueriesStructuredProjected,
        canonical_id: "queries/structured_projected/standard",
        suite: SuiteFilter::Queries,
        scenario_name: "structured_projected",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::Iter,
    },
    ScenarioDescriptor {
        key: ScenarioKey::QueriesAllDescendants,
        canonical_id: "queries/all_descendants_query/standard",
        suite: SuiteFilter::Queries,
        scenario_name: "all_descendants_query",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::Iter,
    },
    ScenarioDescriptor {
        key: ScenarioKey::QueriesAggregationStandard,
        canonical_id: "queries/aggregation_count_sum_avg/standard",
        suite: SuiteFilter::Queries,
        scenario_name: "aggregation_count_sum_avg",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::Iter,
    },
    ScenarioDescriptor {
        key: ScenarioKey::QueriesAggregationEnterprise,
        canonical_id: "queries/aggregation_count_sum_avg/enterprise",
        suite: SuiteFilter::Queries,
        scenario_name: "aggregation_count_sum_avg",
        edition: Edition::Enterprise,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::Iter,
    },
    ScenarioDescriptor {
        key: ScenarioKey::QueriesPipelineFilterSortLimit,
        canonical_id: "queries/pipeline_filter_sort_limit/enterprise",
        suite: SuiteFilter::Queries,
        scenario_name: "pipeline_filter_sort_limit",
        edition: Edition::Enterprise,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::Iter,
    },
    ScenarioDescriptor {
        key: ScenarioKey::QueriesHighCollectionCount,
        canonical_id: "queries/high_collection_count/standard",
        suite: SuiteFilter::Queries,
        scenario_name: "high_collection_count",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::Iter,
    },
    ScenarioDescriptor {
        key: ScenarioKey::ListenersManyListenersFewDocs,
        canonical_id: "listeners/many_listeners_few_docs/standard",
        suite: SuiteFilter::Listeners,
        scenario_name: "many_listeners_few_docs",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::IterCustomFlat,
    },
    ScenarioDescriptor {
        key: ScenarioKey::ListenersFewListenersManyDocsEnterLeave,
        canonical_id: "listeners/few_listeners_many_docs_enter_leave/standard",
        suite: SuiteFilter::Listeners,
        scenario_name: "few_listeners_many_docs_enter_leave",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::IterCustomFlat,
    },
    ScenarioDescriptor {
        key: ScenarioKey::ListenersFewListenersManyDocsOrderedReset,
        canonical_id: "listeners/few_listeners_many_docs_ordered_reset/standard",
        suite: SuiteFilter::Listeners,
        scenario_name: "few_listeners_many_docs_ordered_reset",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::IterCustomFlat,
    },
    ScenarioDescriptor {
        key: ScenarioKey::ListenersCrossServiceFanOut,
        canonical_id: "listeners/cross_service_fanout/standard",
        suite: SuiteFilter::Listeners,
        scenario_name: "cross_service_fanout",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Peak,
        sampling: SamplingStrategy::IterCustomFlat,
    },
    ScenarioDescriptor {
        key: ScenarioKey::MultiServiceSimulatedStackStandard,
        canonical_id: "multi_service/simulated_stack/standard",
        suite: SuiteFilter::MultiService,
        scenario_name: "simulated_stack",
        edition: Edition::Standard,
        dhat_scope: DhatScope::Retention,
        sampling: SamplingStrategy::IterCustomFlat,
    },
    ScenarioDescriptor {
        key: ScenarioKey::MultiServiceSimulatedStackEnterprise,
        canonical_id: "multi_service/simulated_stack/enterprise",
        suite: SuiteFilter::MultiService,
        scenario_name: "simulated_stack",
        edition: Edition::Enterprise,
        dhat_scope: DhatScope::Retention,
        sampling: SamplingStrategy::IterCustomFlat,
    },
];

const _: () = {
    let mut idx = 0;
    while idx < SCENARIOS.len() {
        let entry = &SCENARIOS[idx];
        assert!(ScenarioKey::eq(entry.key, entry.key.descriptor().key));
        idx += 1;
    }
};

/// Returns all canonical scenario descriptors in inventory order.
#[must_use]
pub fn all_scenarios() -> &'static [ScenarioDescriptor] {
    &SCENARIOS
}

/// Returns scenario descriptors matching `suite` (or all scenarios when `None`).
#[must_use]
pub fn scenarios_for_suite(suite: Option<SuiteFilter>) -> Vec<&'static ScenarioDescriptor> {
    SCENARIOS
        .iter()
        .filter(|desc| suite.is_none_or(|filter| desc.suite == filter))
        .collect()
}

/// Finds a scenario descriptor by its exact 3-segment canonical ID
/// (`<suite>/<scenario>/<edition>`).
#[must_use]
pub fn find_scenario(canonical_id: &str) -> Option<&'static ScenarioDescriptor> {
    SCENARIOS
        .iter()
        .find(|desc| desc.canonical_id == canonical_id)
}

/// Finds a scenario descriptor by canonical ID or returns an actionable user error.
///
/// # Errors
///
/// Returns an error naming `canonical_id` and directing the caller to `just bench-list` when
/// `canonical_id` does not match any entry in [`SCENARIOS`].
pub fn require_scenario(canonical_id: &str) -> Result<&'static ScenarioDescriptor, String> {
    find_scenario(canonical_id).ok_or_else(|| {
        format!(
            "unknown scenario ID '{canonical_id}'; run `just bench-list` to list all {} canonical \
             IDs",
            SCENARIOS.len()
        )
    })
}
