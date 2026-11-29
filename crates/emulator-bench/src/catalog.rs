use std::{fmt, path::PathBuf};

use clap::ValueEnum;
use serde::{Deserialize, Serialize};

/// Emulator database edition targeted by a benchmark scenario.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Edition {
    Standard,
    Enterprise,
}

impl Edition {
    /// Returns the lowercase canonical string for this edition.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Enterprise => "enterprise",
        }
    }

    /// Returns `true` when this edition is Enterprise.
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
    Balanced,
    Quick,
    Smoke,
}

impl ScaleMode {
    /// Returns `true` when running in Quick scale mode.
    pub const fn is_quick(self) -> bool {
        matches!(self, Self::Quick)
    }

    /// Returns the lowercase canonical string for this scale mode.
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
    Retention,
    Peak,
}

impl DhatScope {
    /// Returns the comparison table scope label (`"total"` or `"delta"`).
    pub const fn table_label(self) -> &'static str {
        match self {
            Self::Retention => "total",
            Self::Peak => "delta",
        }
    }

    /// Returns the lowercase canonical string for this DHAT scope.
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
    Iter,
    IterCustomFlat,
}

/// Workload suite filter used by CLI and reporting APIs.
#[derive(
    Copy, Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize, ValueEnum,
)]
#[serde(rename_all = "snake_case")]
#[value(rename_all = "snake_case")]
pub enum SuiteFilter {
    Mvcc,
    Vectors,
    Queries,
    Listeners,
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

/// Canonical identifiers for all 21 benchmark scenarios in inventory order.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScenarioKey {
    MvccPartialUpdateUntouched,
    MvccMutatedBytes950k,
    MvccPointGetLatest,
    MvccPointGetReadTime,
    VectorsStoragePartialUpdate,
    VectorsFindNearestCosineStandard,
    VectorsFindNearestCosineEnterprise,
    VectorsFindNearestEuclideanPrefilter,
    VectorsFindNearestDotProduct,
    VectorsFindNearestPipeline,
    QueriesStructuredFull,
    QueriesStructuredProjected,
    QueriesAllDescendants,
    QueriesAggregationStandard,
    QueriesAggregationEnterprise,
    QueriesPipelineFilterSortLimit,
    ListenersManyListenersFewDocs,
    ListenersFewListenersManyDocsEnterLeave,
    ListenersFewListenersManyDocsOrderedReset,
    MultiServiceSimulatedStackStandard,
    MultiServiceSimulatedStackEnterprise,
}

/// Structured active-scale parameters persisted in baseline snapshots for provenance validation.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ScenarioParams {
    pub edition: Edition,
    pub dhat_scope: DhatScope,
    pub quick_mode: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub docs: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updates_or_rounds: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dims_or_bytes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub streams: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workers: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ops_per_worker: Option<usize>,
}

/// Static catalog entry describing a canonical benchmark scenario.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ScenarioDescriptor {
    pub key: ScenarioKey,
    pub canonical_id: &'static str,
    pub suite: SuiteFilter,
    pub scenario_name: &'static str,
    pub edition: Edition,
    pub dhat_scope: DhatScope,
    pub sampling: SamplingStrategy,
}

impl ScenarioDescriptor {
    /// Returns the filesystem-safe scenario ID with `/` replaced by `__`.
    pub fn sanitized_id(&self) -> String {
        self.canonical_id.replace('/', "__")
    }

    /// Returns the Criterion benchmark group name (matches the suite name).
    pub const fn criterion_group(&self) -> &'static str {
        self.suite.as_str()
    }

    /// Returns the Criterion benchmark ID (`<scenario_name>__<edition>`).
    pub fn criterion_id(&self) -> String {
        format!("{}__{}", self.scenario_name, self.edition.as_str())
    }

    /// Returns the relative path to Criterion's `estimates.json` under `CRITERION_HOME`.
    pub fn estimates_rel_path(&self) -> PathBuf {
        PathBuf::from(self.criterion_group())
            .join(self.criterion_id())
            .join("new")
            .join("estimates.json")
    }

    /// Returns active-scale parameters for `mode`.
    pub const fn params(&self, mode: ScaleMode) -> ScenarioParams {
        let quick_mode = mode.is_quick();
        let mut params = ScenarioParams {
            edition: self.edition,
            dhat_scope: self.dhat_scope,
            quick_mode,
            docs: None,
            updates_or_rounds: None,
            dims_or_bytes: None,
            limit: None,
            streams: None,
            workers: None,
            ops_per_worker: None,
        };

        match self.key {
            ScenarioKey::MvccPartialUpdateUntouched => {
                let (docs, updates) = match mode {
                    ScaleMode::Balanced => (100, 100),
                    ScaleMode::Quick => (20, 20),
                    ScaleMode::Smoke => (2, 2),
                };
                params.docs = Some(docs);
                params.updates_or_rounds = Some(updates);
                params.dims_or_bytes = Some(16 * 1024);
            }
            ScenarioKey::MvccMutatedBytes950k => {
                let (docs, updates, bytes) = match mode {
                    ScaleMode::Balanced => (10, 10, 950 * 1024),
                    ScaleMode::Quick => (4, 4, 950 * 1024),
                    ScaleMode::Smoke => (2, 2, 64 * 1024),
                };
                params.docs = Some(docs);
                params.updates_or_rounds = Some(updates);
                params.dims_or_bytes = Some(bytes);
            }
            ScenarioKey::MvccPointGetLatest | ScenarioKey::MvccPointGetReadTime => {
                let (docs, revs) = match mode {
                    ScaleMode::Balanced => (100, 50),
                    ScaleMode::Quick => (20, 10),
                    ScaleMode::Smoke => (2, 2),
                };
                params.docs = Some(docs);
                params.updates_or_rounds = Some(revs);
            }
            ScenarioKey::VectorsStoragePartialUpdate => {
                let (docs, updates, dims) = match mode {
                    ScaleMode::Balanced => (100, 20, 1536),
                    ScaleMode::Quick => (20, 10, 1536),
                    ScaleMode::Smoke => (2, 2, 16),
                };
                params.docs = Some(docs);
                params.updates_or_rounds = Some(updates);
                params.dims_or_bytes = Some(dims);
            }
            ScenarioKey::VectorsFindNearestCosineStandard
            | ScenarioKey::VectorsFindNearestCosineEnterprise
            | ScenarioKey::VectorsFindNearestDotProduct => {
                let (docs, dims) = match mode {
                    ScaleMode::Balanced => (1000, 1536),
                    ScaleMode::Quick => (250, 1536),
                    ScaleMode::Smoke => (4, 16),
                };
                params.docs = Some(docs);
                params.dims_or_bytes = Some(dims);
                params.limit = Some(20);
            }
            ScenarioKey::VectorsFindNearestEuclideanPrefilter => {
                let (docs, dims) = match mode {
                    ScaleMode::Balanced => (1000, 768),
                    ScaleMode::Quick => (250, 768),
                    ScaleMode::Smoke => (4, 16),
                };
                params.docs = Some(docs);
                params.dims_or_bytes = Some(dims);
                params.limit = Some(20);
            }
            ScenarioKey::VectorsFindNearestPipeline => {
                let (docs, dims, limit) = match mode {
                    ScaleMode::Balanced => (1000, 1536, 200),
                    ScaleMode::Quick => (250, 1536, 50),
                    ScaleMode::Smoke => (4, 16, 4),
                };
                params.docs = Some(docs);
                params.dims_or_bytes = Some(dims);
                params.limit = Some(limit);
            }
            ScenarioKey::QueriesStructuredFull
            | ScenarioKey::QueriesStructuredProjected
            | ScenarioKey::QueriesPipelineFilterSortLimit => {
                let docs = match mode {
                    ScaleMode::Balanced => 2000,
                    ScaleMode::Quick => 400,
                    ScaleMode::Smoke => 4,
                };
                params.docs = Some(docs);
                params.limit = Some(50);
            }
            ScenarioKey::QueriesAllDescendants => {
                let (parents, items_per_parent) = match mode {
                    ScaleMode::Balanced => (20, 100),
                    ScaleMode::Quick => (10, 40),
                    ScaleMode::Smoke => (2, 2),
                };
                params.docs = Some(parents * items_per_parent);
                params.updates_or_rounds = Some(parents);
                params.limit = Some(50);
            }
            ScenarioKey::QueriesAggregationStandard | ScenarioKey::QueriesAggregationEnterprise => {
                let docs = match mode {
                    ScaleMode::Balanced => 2000,
                    ScaleMode::Quick => 400,
                    ScaleMode::Smoke => 4,
                };
                params.docs = Some(docs);
            }
            ScenarioKey::ListenersManyListenersFewDocs => {
                let (streams, docs, rounds) = match mode {
                    ScaleMode::Balanced => (50, 20, 20),
                    ScaleMode::Quick => (16, 10, 5),
                    ScaleMode::Smoke => (2, 2, 2),
                };
                params.streams = Some(streams);
                params.docs = Some(docs);
                params.updates_or_rounds = Some(rounds);
            }
            ScenarioKey::ListenersFewListenersManyDocsEnterLeave => {
                let (streams, docs, rounds) = match mode {
                    ScaleMode::Balanced => (4, 2000, 10),
                    ScaleMode::Quick => (2, 400, 4),
                    ScaleMode::Smoke => (2, 4, 2),
                };
                params.streams = Some(streams);
                params.docs = Some(docs);
                params.updates_or_rounds = Some(rounds);
            }
            ScenarioKey::ListenersFewListenersManyDocsOrderedReset => {
                let (streams, docs, rounds) = match mode {
                    ScaleMode::Balanced => (4, 2000, 10),
                    ScaleMode::Quick => (2, 400, 4),
                    ScaleMode::Smoke => (2, 4, 2),
                };
                params.streams = Some(streams);
                params.docs = Some(docs);
                params.updates_or_rounds = Some(rounds);
                params.limit = Some(50);
            }
            ScenarioKey::MultiServiceSimulatedStackStandard
            | ScenarioKey::MultiServiceSimulatedStackEnterprise => {
                let (services, ops_per_worker, tasks_per_service) = match mode {
                    ScaleMode::Balanced => (8, 100, 25),
                    ScaleMode::Quick => (4, 50, 25),
                    ScaleMode::Smoke => (2, 4, 5),
                };
                params.streams = Some(services);
                params.workers = Some(services);
                params.ops_per_worker = Some(ops_per_worker);
                params.docs = Some(services * tasks_per_service);
            }
        }

        params
    }

    /// Returns the human-readable unit denominator reflecting active scale counts for `mode`.
    pub fn denominator(&self, mode: ScaleMode) -> String {
        let p = self.params(mode);
        match self.key {
            ScenarioKey::MvccPartialUpdateUntouched
            | ScenarioKey::MvccMutatedBytes950k
            | ScenarioKey::VectorsStoragePartialUpdate => format!(
                "per {}×{} run",
                p.docs.unwrap_or_default(),
                p.updates_or_rounds.unwrap_or_default()
            ),
            ScenarioKey::MvccPointGetLatest | ScenarioKey::MvccPointGetReadTime => {
                "per RPC".to_owned()
            }
            ScenarioKey::VectorsFindNearestCosineStandard
            | ScenarioKey::VectorsFindNearestCosineEnterprise
            | ScenarioKey::VectorsFindNearestEuclideanPrefilter
            | ScenarioKey::VectorsFindNearestDotProduct
            | ScenarioKey::QueriesStructuredFull
            | ScenarioKey::QueriesStructuredProjected
            | ScenarioKey::QueriesAllDescendants
            | ScenarioKey::QueriesAggregationStandard
            | ScenarioKey::QueriesAggregationEnterprise => "per query".to_owned(),
            ScenarioKey::VectorsFindNearestPipeline
            | ScenarioKey::QueriesPipelineFilterSortLimit => "per pipeline".to_owned(),
            ScenarioKey::ListenersManyListenersFewDocs => {
                format!(
                    "per {}-round fan-out",
                    p.updates_or_rounds.unwrap_or_default()
                )
            }
            ScenarioKey::ListenersFewListenersManyDocsEnterLeave
            | ScenarioKey::ListenersFewListenersManyDocsOrderedReset => {
                format!(
                    "per {}-round reset",
                    p.updates_or_rounds.unwrap_or_default()
                )
            }
            ScenarioKey::MultiServiceSimulatedStackStandard
            | ScenarioKey::MultiServiceSimulatedStackEnterprise => {
                let total_ops =
                    p.workers.unwrap_or_default() * p.ops_per_worker.unwrap_or_default();
                format!("per {total_ops}-op run")
            }
        }
    }
}

/// Canonical registry of all 21 scenarios in inventory order.
pub const SCENARIOS: [ScenarioDescriptor; 21] = [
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

/// Returns all 21 canonical scenario descriptors in inventory order.
pub fn all_scenarios() -> &'static [ScenarioDescriptor] {
    &SCENARIOS
}

/// Returns scenario descriptors matching `suite` (or all 21 scenarios when `None`).
pub fn scenarios_for_suite(suite: Option<SuiteFilter>) -> Vec<&'static ScenarioDescriptor> {
    SCENARIOS
        .iter()
        .filter(|desc| suite.is_none_or(|filter| desc.suite == filter))
        .collect()
}

/// Finds a scenario descriptor by its exact 3-segment canonical ID
/// (`<suite>/<scenario>/<edition>`).
pub fn find_scenario(canonical_id: &str) -> Option<&'static ScenarioDescriptor> {
    SCENARIOS
        .iter()
        .find(|desc| desc.canonical_id == canonical_id)
}
