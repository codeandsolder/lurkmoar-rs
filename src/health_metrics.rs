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
    #[must_use = "the returned health metadata is intended for exposition"]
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

// A single declaration keeps the public snapshot fields, help text, metric
// names and semantic types synchronized as the health contract evolves.
macro_rules! health_snapshot {
    ($($kind:ident $field:ident: $ty:ident => $help:literal),+ $(,)?) => {
        /// Point-in-time observations of delivery health. Counters are process-local;
        /// concurrent updates may be reflected at slightly different instants.
        #[derive(Debug, Clone, Default, PartialEq, Eq)]
        pub struct HealthSnapshot {
            $(
                #[doc = $help]
                pub $field: $ty,
            )+
        }

        impl HealthSnapshot {
            /// Number of observations in the complete health contract.
            pub const METRIC_COUNT: usize = [$(stringify!($field)),+].len();

            /// Enumerate every health observation with its name, type, and units
            /// defined by the suffix and help text. No allocation or text parsing.
            #[must_use = "the returned health metadata is intended for exposition"]
            pub const fn metrics(&self) -> [HealthMetric; Self::METRIC_COUNT] {
                // All supported Rust pointer widths fit in u64.
                const { assert!(usize::BITS <= u64::BITS); }
                [
                    $(HealthMetric::new(stringify!($field), $help, HealthMetricKind::$kind,
                        // The public fields are either u64 or usize; this is
                        // lossless for every supported target.
                        health_snapshot!(@value self.$field, $ty)),)+
                ]
            }
        }
    };
    (@value $value:expr, u64) => { $value };
    (@value $value:expr, usize) => { $value as u64 };
}

health_snapshot! {
    Counter attempts_total: u64 => "HTTP requests attempted, including replay and retries.",
    Counter failures_total: u64 => "HTTP requests that did not receive a successful acknowledgement.",
    Counter dropped_batches_total: u64 => "Admitted batches lost or corrupt spool frames discarded.",
    Counter rejected_payloads_total: u64 => "Payloads rejected by admission or worker closure.",
    Gauge outstanding_payloads: usize => "Admitted payloads not yet acknowledged, spooled or dropped.",
    Gauge outstanding_bytes: usize => "Accounted bytes reserved by those payloads (not process RSS).",
    Counter sent_batches_total: u64 => "Successfully acknowledged HTTP requests.",
    Counter sent_samples_total: u64 => "Samples in acknowledged requests, including replay.",
    Counter sent_compressed_bytes_total: u64 => "Compressed body bytes acknowledged by the server.",
    Counter sent_uncompressed_bytes_total: u64 => "Uncompressed sample bytes in acknowledged requests.",
    Counter replayed_batches_total: u64 => "Successfully acknowledged requests containing persisted data.",
    Counter encoded_samples_total: u64 => "Samples compressed by this worker for live delivery.",
    Counter encoded_compressed_bytes_total: u64 => "Compressed bytes produced for live delivery.",
    Counter encoded_uncompressed_bytes_total: u64 => "Uncompressed bytes encoded for live delivery.",
    Counter request_duration_microseconds_total: u64 => "Cumulative elapsed time for successful and failed HTTP attempts.",
    Gauge last_request_duration_microseconds: u64 => "Elapsed time of the most recently completed HTTP attempt.",
    Gauge pending_batches: usize => "Encoded batches awaiting acknowledgement in RAM.",
    Gauge spool_bytes: u64 => "Bytes of published spool files awaiting acknowledgement.",
    Gauge oldest_pending_age_seconds: u64 => "Age of the oldest encoded RAM or persisted batch; zero when empty.",
    Gauge last_success_unixtime: u64 => "Unix seconds of the most recent acknowledgement, or zero before one.",
}

impl HealthSnapshot {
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
