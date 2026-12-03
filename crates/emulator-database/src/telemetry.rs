use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use serde::{Deserialize, Serialize};

pub(crate) fn duration_to_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[derive(Debug, Default)]
pub(crate) struct ProjectTelemetry {
    database_clears_total: AtomicU64,
    imports_total: AtomicU64,
    wounds_total: AtomicU64,
    timeouts_total: AtomicU64,
    upgrade_aborts_total: AtomicU64,
    write_batch_retries_total: AtomicU64,
    optimistic_write_skew_aborts_total: AtomicU64,
    expired_transactions_total: AtomicU64,
}

impl ProjectTelemetry {
    pub(crate) fn record_database_clear(&self) {
        self.database_clears_total.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_import(&self) {
        self.imports_total.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_wounds(&self, count: u64) {
        if count > 0 {
            self.wounds_total.fetch_add(count, Ordering::Relaxed);
        }
    }

    pub(crate) fn record_timeout(&self) {
        self.timeouts_total.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_upgrade_abort(&self) {
        self.upgrade_aborts_total.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_write_batch_retry(&self) {
        self.write_batch_retries_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_optimistic_write_skew_abort(&self) {
        self.optimistic_write_skew_aborts_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_expired_transaction(&self) {
        self.expired_transactions_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(
        &self,
        uptime: Duration,
        config: ProjectConfigSnapshot,
    ) -> ProjectTelemetrySnapshot {
        ProjectTelemetrySnapshot {
            uptime_ms: duration_to_ms(uptime),
            config,
            database_clears_total: self.database_clears_total.load(Ordering::Relaxed),
            imports_total: self.imports_total.load(Ordering::Relaxed),
            contention: ContentionTotalsSnapshot {
                wounds_total: self.wounds_total.load(Ordering::Relaxed),
                timeouts_total: self.timeouts_total.load(Ordering::Relaxed),
                upgrade_aborts_total: self.upgrade_aborts_total.load(Ordering::Relaxed),
                write_batch_retries_total: self.write_batch_retries_total.load(Ordering::Relaxed),
                optimistic_write_skew_aborts_total: self
                    .optimistic_write_skew_aborts_total
                    .load(Ordering::Relaxed),
                expired_transactions_total: self.expired_transactions_total.load(Ordering::Relaxed),
            },
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContentionTotalsSnapshot {
    pub wounds_total: u64,
    pub timeouts_total: u64,
    pub upgrade_aborts_total: u64,
    pub write_batch_retries_total: u64,
    pub optimistic_write_skew_aborts_total: u64,
    pub expired_transactions_total: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectConfigSnapshot {
    pub default_enterprise: bool,
    pub long_contention_timeout: bool,
    pub write_timeout_ms: u64,
    pub read_timeout_ms: u64,
    pub transaction_idle_timeout_ms: u64,
    pub transaction_max_lifetime_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectTelemetrySnapshot {
    pub uptime_ms: u64,
    pub config: ProjectConfigSnapshot,
    pub database_clears_total: u64,
    pub imports_total: u64,
    pub contention: ContentionTotalsSnapshot,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn telemetry_records_and_snapshots_saturating_uptime() {
        let telemetry = ProjectTelemetry::default();
        telemetry.record_database_clear();
        telemetry.record_import();
        telemetry.record_wounds(0);
        telemetry.record_wounds(3);
        telemetry.record_timeout();
        telemetry.record_upgrade_abort();
        telemetry.record_write_batch_retry();
        telemetry.record_optimistic_write_skew_abort();
        telemetry.record_expired_transaction();

        let config = ProjectConfigSnapshot {
            default_enterprise: false,
            long_contention_timeout: true,
            write_timeout_ms: 15_000,
            read_timeout_ms: 16_000,
            transaction_idle_timeout_ms: 60_000,
            transaction_max_lifetime_ms: 270_000,
        };
        let snap = telemetry.snapshot(Duration::MAX, config);
        assert_eq!(snap.uptime_ms, u64::MAX);
        assert_eq!(snap.database_clears_total, 1);
        assert_eq!(snap.imports_total, 1);
        assert_eq!(
            snap.contention,
            ContentionTotalsSnapshot {
                wounds_total: 3,
                timeouts_total: 1,
                upgrade_aborts_total: 1,
                write_batch_retries_total: 1,
                optimistic_write_skew_aborts_total: 1,
                expired_transactions_total: 1,
            }
        );

        let val = serde_json::to_value(snap).unwrap();
        assert_eq!(val["uptimeMs"], u64::MAX);
        assert_eq!(val["config"]["longContentionTimeout"], true);
        assert_eq!(val["contention"]["optimisticWriteSkewAbortsTotal"], 1);
    }
}
