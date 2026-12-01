use crate::{Error, metric::validate_metric_name};
use std::fmt::Write as _;

/// Prometheus semantic type of a delivery health observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HealthMetricKind {
    /// Process-lifetime cumulative observation.
    Counter,
    /// Point-in-time observation that may decrease.
    Gauge,
}

impl HealthMetricKind {
    /// Prometheus text-format type name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
        }
    }
}

/// A typed health sample with an unprefixed metric name and its help text.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HealthMetric {
    /// Name suffix, excluding the caller-provided prefix and separator.
    pub suffix: &'static str,
    /// Human-readable description of the observation.
    pub help: &'static str,
    /// Counter or gauge semantics.
    pub kind: HealthMetricKind,
    /// Absolute integer observation, before any exposition conversion.
    pub value: u64,
}

impl HealthMetric {
    const fn new(
        suffix: &'static str,
        help: &'static str,
        kind: HealthMetricKind,
        value: u64,
    ) -> Self {
        Self {
            suffix,
            help,
            kind,
            value,
        }
    }
}

/// Point-in-time observations of delivery health. Counters are process-local;
/// concurrent updates may be reflected at slightly different instants.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HealthSnapshot {
    /// HTTP requests attempted, including replay and retries.
    pub attempts_total: u64,
    /// HTTP requests that did not receive a successful acknowledgement.
    pub failures_total: u64,
    /// Admitted batches lost or corrupt spool frames discarded.
    pub dropped_batches_total: u64,
    /// Payloads rejected by admission or worker closure.
    pub rejected_payloads_total: u64,
    /// Admitted payloads not yet acknowledged, spooled or dropped.
    pub outstanding_payloads: usize,
    /// Accounted bytes reserved by those payloads (not process RSS).
    pub outstanding_bytes: usize,
    /// Successfully acknowledged HTTP requests.
    pub sent_batches_total: u64,
    /// Samples in acknowledged requests, including replay.
    pub sent_samples_total: u64,
    /// Compressed body bytes acknowledged by the server.
    pub sent_compressed_bytes_total: u64,
    /// Uncompressed sample bytes in acknowledged requests.
    pub sent_uncompressed_bytes_total: u64,
    /// Successfully acknowledged requests containing persisted data.
    pub replayed_batches_total: u64,
    /// Samples compressed by this worker for live delivery.
    pub encoded_samples_total: u64,
    /// Compressed bytes produced for live delivery.
    pub encoded_compressed_bytes_total: u64,
    /// Uncompressed bytes encoded for live delivery.
    pub encoded_uncompressed_bytes_total: u64,
    /// Cumulative elapsed time for successful and failed HTTP attempts.
    pub request_duration_microseconds_total: u64,
    /// Elapsed time of the most recently completed HTTP attempt.
    pub last_request_duration_microseconds: u64,
    /// Encoded batches awaiting acknowledgement in RAM.
    pub pending_batches: usize,
    /// Bytes of published spool files awaiting acknowledgement.
    pub spool_bytes: u64,
    /// Age of the oldest encoded RAM or persisted batch; zero when empty.
    pub oldest_pending_age_seconds: u64,
    /// Unix seconds of the most recent acknowledgement, or zero before one.
    pub last_success_unixtime: u64,
}

impl HealthSnapshot {
    /// Enumerate every health observation with its name, type, and units
    /// defined by the suffix and help text. No allocation or text parsing.
    #[must_use]
    pub const fn metrics(&self) -> [HealthMetric; 20] {
        use HealthMetricKind::{Counter, Gauge};
        // Every supported Rust target has pointers no wider than u64.
        const {
            assert!(usize::BITS <= u64::BITS);
        }
        [
            HealthMetric::new(
                "attempts_total",
                "HTTP requests attempted, including replay and retries.",
                Counter,
                self.attempts_total,
            ),
            HealthMetric::new(
                "failures_total",
                "HTTP requests that did not receive a successful acknowledgement.",
                Counter,
                self.failures_total,
            ),
            HealthMetric::new(
                "dropped_batches_total",
                "Admitted batches lost or corrupt spool frames discarded.",
                Counter,
                self.dropped_batches_total,
            ),
            HealthMetric::new(
                "rejected_payloads_total",
                "Payloads rejected by admission or worker closure.",
                Counter,
                self.rejected_payloads_total,
            ),
            HealthMetric::new(
                "outstanding_payloads",
                "Admitted payloads not yet acknowledged, spooled or dropped.",
                Gauge,
                self.outstanding_payloads as u64,
            ),
            HealthMetric::new(
                "outstanding_bytes",
                "Accounted bytes reserved by those payloads (not process RSS).",
                Gauge,
                self.outstanding_bytes as u64,
            ),
            HealthMetric::new(
                "sent_batches_total",
                "Successfully acknowledged HTTP requests.",
                Counter,
                self.sent_batches_total,
            ),
            HealthMetric::new(
                "sent_samples_total",
                "Samples in acknowledged requests, including replay.",
                Counter,
                self.sent_samples_total,
            ),
            HealthMetric::new(
                "sent_compressed_bytes_total",
                "Compressed body bytes acknowledged by the server.",
                Counter,
                self.sent_compressed_bytes_total,
            ),
            HealthMetric::new(
                "sent_uncompressed_bytes_total",
                "Uncompressed sample bytes in acknowledged requests.",
                Counter,
                self.sent_uncompressed_bytes_total,
            ),
            HealthMetric::new(
                "replayed_batches_total",
                "Successfully acknowledged requests containing persisted data.",
                Counter,
                self.replayed_batches_total,
            ),
            HealthMetric::new(
                "encoded_samples_total",
                "Samples compressed by this worker for live delivery.",
                Counter,
                self.encoded_samples_total,
            ),
            HealthMetric::new(
                "encoded_compressed_bytes_total",
                "Compressed bytes produced for live delivery.",
                Counter,
                self.encoded_compressed_bytes_total,
            ),
            HealthMetric::new(
                "encoded_uncompressed_bytes_total",
                "Uncompressed bytes encoded for live delivery.",
                Counter,
                self.encoded_uncompressed_bytes_total,
            ),
            HealthMetric::new(
                "request_duration_microseconds_total",
                "Cumulative elapsed time for successful and failed HTTP attempts.",
                Counter,
                self.request_duration_microseconds_total,
            ),
            HealthMetric::new(
                "last_request_duration_microseconds",
                "Elapsed time of the most recently completed HTTP attempt.",
                Gauge,
                self.last_request_duration_microseconds,
            ),
            HealthMetric::new(
                "pending_batches",
                "Encoded batches awaiting acknowledgement in RAM.",
                Gauge,
                self.pending_batches as u64,
            ),
            HealthMetric::new(
                "spool_bytes",
                "Bytes of published spool files awaiting acknowledgement.",
                Gauge,
                self.spool_bytes,
            ),
            HealthMetric::new(
                "oldest_pending_age_seconds",
                "Age of the oldest encoded RAM or persisted batch; zero when empty.",
                Gauge,
                self.oldest_pending_age_seconds,
            ),
            HealthMetric::new(
                "last_success_unixtime",
                "Unix seconds of the most recent acknowledgement, or zero before one.",
                Gauge,
                self.last_success_unixtime,
            ),
        ]
    }

    /// Encode this snapshot as standard Prometheus text with HELP and TYPE.
    ///
    /// # Errors
    /// Returns an error if the prefix is not a valid Prometheus metric identifier
    /// or if output formatting fails.
    pub fn prometheus_text(&self, prefix: &str) -> Result<String, Error> {
        validate_metric_name(prefix)?;
        let mut output = String::new();
        for metric in self.metrics() {
            let suffix = metric.suffix;
            writeln!(
                output,
                "# HELP {prefix}_{suffix} {}\n# TYPE {prefix}_{suffix} {}\n{prefix}_{suffix} {}",
                metric.help,
                metric.kind.as_str(),
                metric.value
            )
            .map_err(|error| Error::State(format!("format delivery health: {error}")))?;
        }
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn typed_health_and_text_share_one_metric_contract() -> Result<(), Error> {
        let snapshot = HealthSnapshot {
            attempts_total: u64::MAX,
            outstanding_payloads: 17,
            request_duration_microseconds_total: 123,
            ..HealthSnapshot::default()
        };
        let metrics = snapshot.metrics();
        let text = snapshot.prometheus_text("delivery")?;
        assert_eq!(metrics.len(), 20);
        assert_eq!(text.lines().count(), 60);
        let mut names = HashSet::new();
        for metric in metrics {
            assert!(names.insert(metric.suffix));
            assert_eq!(
                metric.kind == HealthMetricKind::Counter,
                metric.suffix.ends_with("_total")
            );
            assert!(text.contains(&format!(
                "# TYPE delivery_{} {}\n",
                metric.suffix,
                metric.kind.as_str()
            )));
            assert!(text.contains(&format!("delivery_{} {}\n", metric.suffix, metric.value)));
        }
        assert!(text.contains("delivery_attempts_total 18446744073709551615\n"));
        assert!(text.contains("delivery_outstanding_payloads 17\n"));
        assert!(snapshot.prometheus_text("invalid prefix").is_err());
        Ok(())
    }
}
