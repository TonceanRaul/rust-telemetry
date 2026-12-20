//! CloudWatch Embedded Metric Format (EMF): every report tick, print ONE JSON line to stdout that
//! CloudWatch turns into metrics. No agent or sidecar is needed, and the line is ordinary JSON with
//! the values at the top level, so a CloudWatch Logs metric filter can read it as well.
//!
//! The numbers come from the same Prometheus recorder that serves /metrics, so the two never
//! disagree. Counters are sent as per-interval deltas (CloudWatch sums them per period); gauges are
//! sent as their current value.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use metrics_exporter_prometheus::PrometheusHandle;
use serde_json::{json, Map, Value};

pub const NAMESPACE: &str = "RustTelemetry";

/// (CloudWatch name, Prometheus name, unit, is_counter)
const METRICS: &[(&str, &str, &str, bool)] = &[
    ("ConsumerLag", "telemetry_consumer_lag_total", "Count", false),
    ("RowsWritten", "telemetry_rows_written_total", "Count", true),
    ("FilesWritten", "telemetry_files_written_total", "Count", true),
    ("BytesWritten", "telemetry_bytes_written_total", "Bytes", true),
    (
        "MalformedRecords",
        "telemetry_records_total{result=\"malformed\"}",
        "Count",
        true,
    ),
    ("UploadRetries", "telemetry_upload_retries_total", "Count", true),
    ("BackpressurePaused", "telemetry_consumer_paused", "None", false),
];

pub struct Emf {
    handle: PrometheusHandle,
    source: String,
    previous: HashMap<&'static str, f64>,
}

impl Emf {
    pub fn new(handle: PrometheusHandle, source: &str) -> Self {
        Self {
            handle,
            source: source.to_string(),
            previous: HashMap::new(),
        }
    }

    /// Build the EMF line for this interval and print it.
    pub fn report(&mut self) {
        let values = parse(&self.handle.render());
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        println!("{}", self.line(&values, now_ms));
    }

    fn line(&mut self, values: &HashMap<String, f64>, now_ms: u64) -> Value {
        let mut root = Map::new();
        let mut defs = Vec::new();
        for &(name, prom, unit, is_counter) in METRICS {
            let total = sum(values, prom);
            let value = if is_counter {
                let prev = self.previous.insert(name, total).unwrap_or(0.0);
                (total - prev).max(0.0)
            } else {
                total
            };
            root.insert(name.into(), json!(value));
            defs.push(json!({ "Name": name, "Unit": unit }));
        }
        root.insert("Source".into(), json!(self.source));
        root.insert("event".into(), json!("sink_stats"));
        root.insert(
            "_aws".into(),
            json!({
                "Timestamp": now_ms,
                "CloudWatchMetrics": [{ "Namespace": NAMESPACE, "Dimensions": [["Source"]], "Metrics": defs }]
            }),
        );
        Value::Object(root)
    }
}

/// Parse Prometheus text format into "name{labels}" → value (labels kept verbatim).
fn parse(text: &str) -> HashMap<String, f64> {
    text.lines()
        .filter(|l| !l.starts_with('#') && !l.trim().is_empty())
        .filter_map(|l| {
            let (key, val) = l.rsplit_once(' ')?;
            Some((key.to_string(), val.parse().ok()?))
        })
        .collect()
}

/// `prom` is either a bare metric name (sum over all its label sets) or `name{k="v"}` (series
/// containing that label pair).
fn sum(values: &HashMap<String, f64>, prom: &str) -> f64 {
    let (name, label) = match prom.split_once('{') {
        Some((n, rest)) => (n, Some(rest.trim_end_matches('}'))),
        None => (prom, None),
    };
    values
        .iter()
        .filter(|(k, _)| {
            let base = k.split('{').next().unwrap_or(k);
            base == name && label.is_none_or(|lbl| k.contains(lbl))
        })
        .map(|(_, v)| v)
        .sum::<f64>()
        + 0.0 // an empty f64 sum is -0.0; normalise so idle gauges read 0, not -0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_become_deltas_and_gauges_stay_absolute() {
        let text = "# TYPE x counter\n\
            telemetry_rows_written_total{kind=\"valid\"} 100\n\
            telemetry_rows_written_total{kind=\"error\"} 5\n\
            telemetry_records_total{result=\"ok\"} 100\n\
            telemetry_records_total{result=\"malformed\"} 5\n\
            telemetry_consumer_lag_total 42\n";
        let handle = metrics_exporter_prometheus::PrometheusBuilder::new()
            .build_recorder()
            .handle();
        let mut emf = Emf::new(handle, "ecs");

        let first = emf.line(&parse(text), 1);
        assert_eq!(first["RowsWritten"], 105.0);
        assert_eq!(first["MalformedRecords"], 5.0);
        assert_eq!(first["ConsumerLag"], 42.0);
        assert_eq!(first["Source"], "ecs");
        assert_eq!(first["_aws"]["CloudWatchMetrics"][0]["Namespace"], NAMESPACE);

        let text2 = text
            .replace("} 100\n", "} 160\n")
            .replace("lag_total 42", "lag_total 7");
        let second = emf.line(&parse(&text2), 2);
        assert_eq!(second["RowsWritten"], 60.0, "delta since previous report");
        assert_eq!(second["ConsumerLag"], 7.0, "gauge is not a delta");
    }
}
