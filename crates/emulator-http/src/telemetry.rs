use std::{fmt, sync::Arc};

use emulator_database::{
    DatabaseUsageSummary,
    telemetry::{ContentionTotalsSnapshot, ProjectConfigSnapshot},
};
use googleapis::google::protobuf::Timestamp;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcOutcomeCounts {
    pub ok: u64,
    pub error: u64,
    pub cancelled: u64,
    pub in_flight: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrpcRpcSnapshot {
    pub get_document: RpcOutcomeCounts,
    pub batch_get_documents: RpcOutcomeCounts,
    pub commit: RpcOutcomeCounts,
    pub create_document: RpcOutcomeCounts,
    pub list_documents: RpcOutcomeCounts,
    pub update_document: RpcOutcomeCounts,
    pub delete_document: RpcOutcomeCounts,
    pub begin_transaction: RpcOutcomeCounts,
    pub rollback: RpcOutcomeCounts,
    pub run_query: RpcOutcomeCounts,
    pub execute_pipeline: RpcOutcomeCounts,
    pub run_aggregation_query: RpcOutcomeCounts,
    pub partition_query: RpcOutcomeCounts,
    pub write: RpcOutcomeCounts,
    pub listen: RpcOutcomeCounts,
    pub list_collection_ids: RpcOutcomeCounts,
    pub batch_write: RpcOutcomeCounts,
    pub other: RpcOutcomeCounts,
}

#[derive(Clone)]
pub(crate) struct GrpcRpcSnapshotProvider(Arc<dyn Fn() -> GrpcRpcSnapshot + Send + Sync>);

impl GrpcRpcSnapshotProvider {
    pub(crate) fn new(provider: impl Fn() -> GrpcRpcSnapshot + Send + Sync + 'static) -> Self {
        Self(Arc::new(provider))
    }

    pub(crate) fn get(&self) -> GrpcRpcSnapshot {
        (self.0)()
    }
}

impl Default for GrpcRpcSnapshotProvider {
    fn default() -> Self {
        Self::new(GrpcRpcSnapshot::default)
    }
}

impl fmt::Debug for GrpcRpcSnapshotProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("GrpcRpcSnapshotProvider")
            .field(&"<callback>")
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RpcMetricsSnapshot {
    pub(crate) grpc: GrpcRpcSnapshot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CumulativeUsageSummary {
    pub(crate) database_clears_total: u64,
    pub(crate) imports_total: u64,
    pub(crate) contention: ContentionTotalsSnapshot,
    pub(crate) rpcs: RpcMetricsSnapshot,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct UsageSummaryMetadata {
    pub(crate) schema_version: u32,
    pub(crate) emulator_version: String,
    pub(crate) generated_at: Timestamp,
    pub(crate) uptime_ms: u64,
    pub(crate) summary_generation_ms: u64,
    pub(crate) contains_resource_names: bool,
    pub(crate) config: ProjectConfigSnapshot,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct UsageSummaryResponse {
    pub(crate) metadata: UsageSummaryMetadata,
    pub(crate) live_databases: Vec<DatabaseUsageSummary>,
    pub(crate) cumulative_since_boot: CumulativeUsageSummary,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn grpc_rpc_snapshot_serializes_all_18_camel_case_keys_and_default_provider_zeros() {
        let provider = GrpcRpcSnapshotProvider::default();
        assert_eq!(provider.get(), GrpcRpcSnapshot::default());
        assert_eq!(
            format!("{provider:?}"),
            "GrpcRpcSnapshotProvider(\"<callback>\")"
        );

        let val = serde_json::to_value(provider.get()).unwrap();
        let expected_keys = [
            "getDocument",
            "batchGetDocuments",
            "commit",
            "createDocument",
            "listDocuments",
            "updateDocument",
            "deleteDocument",
            "beginTransaction",
            "rollback",
            "runQuery",
            "executePipeline",
            "runAggregationQuery",
            "partitionQuery",
            "write",
            "listen",
            "listCollectionIds",
            "batchWrite",
            "other",
        ];
        let obj = val.as_object().unwrap();
        assert_eq!(obj.len(), 18);
        for key in expected_keys {
            assert_eq!(
                obj.get(key),
                Some(&json!({ "ok": 0, "error": 0, "cancelled": 0, "inFlight": 0 })),
                "missing or mismatched key {key}"
            );
        }
    }

    #[test]
    fn usage_summary_response_envelope_roundtrips_camel_case_json() {
        let response = UsageSummaryResponse {
            metadata: UsageSummaryMetadata {
                schema_version: 1,
                emulator_version: "1.1.0".to_owned(),
                generated_at: Timestamp {
                    seconds: 1_764_517_512,
                    nanos:   123_000_000,
                },
                uptime_ms: 4200,
                summary_generation_ms: 17,
                contains_resource_names: true,
                config: ProjectConfigSnapshot {
                    default_enterprise: false,
                    long_contention_timeout: true,
                    write_timeout_ms: 15_000,
                    read_timeout_ms: 16_000,
                    transaction_idle_timeout_ms: 60_000,
                    transaction_max_lifetime_ms: 270_000,
                },
            },
            live_databases: Vec::new(),
            cumulative_since_boot: CumulativeUsageSummary {
                database_clears_total: 2,
                imports_total: 1,
                contention: ContentionTotalsSnapshot {
                    wounds_total: 3,
                    timeouts_total: 1,
                    upgrade_aborts_total: 0,
                    write_batch_retries_total: 2,
                    optimistic_write_skew_aborts_total: 4,
                    expired_transactions_total: 5,
                },
                rpcs: RpcMetricsSnapshot {
                    grpc: GrpcRpcSnapshot {
                        commit: RpcOutcomeCounts {
                            ok: 10,
                            error: 1,
                            cancelled: 2,
                            in_flight: 3,
                        },
                        ..GrpcRpcSnapshot::default()
                    },
                },
            },
        };

        let json_val = serde_json::to_value(&response).unwrap();
        assert_eq!(json_val["metadata"]["schemaVersion"], 1);
        assert_eq!(json_val["metadata"]["containsResourceNames"], true);
        assert_eq!(json_val["metadata"]["summaryGenerationMs"], 17);
        assert_eq!(json_val["liveDatabases"], json!([]));
        assert_eq!(json_val["cumulativeSinceBoot"]["databaseClearsTotal"], 2);
        assert_eq!(json_val["cumulativeSinceBoot"]["importsTotal"], 1);
        assert_eq!(
            json_val["cumulativeSinceBoot"]["rpcs"]["grpc"]["commit"],
            json!({ "ok": 10, "error": 1, "cancelled": 2, "inFlight": 3 })
        );

        let decoded: UsageSummaryResponse = serde_json::from_value(json_val).unwrap();
        assert_eq!(decoded, response);
    }
}
