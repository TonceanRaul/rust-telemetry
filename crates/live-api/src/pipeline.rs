//! Backpressure view for the web app.
//!
//! Every 2 s, samples the sink's Prometheus metrics and demo state (over the private network) and
//! keeps the last 10 minutes, so anyone opening the page sees what just happened. Also relays the
//! "slow down storage" button to the sink's control API, with a cooldown, because the button is
//! public: the worst a visitor can do is make the sink fall behind for two minutes, during which
//! backpressure keeps memory bounded and no data is lost.

use std::collections::VecDeque;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::{json, Value};
use tracing::{info, warn};

use crate::state::Fleet;

const SAMPLE_EVERY: Duration = Duration::from_secs(2);
const KEEP_SAMPLES: usize = 300; // 10 minutes
pub const DEMO_SECS: u64 = 120;
/// From the start of one demo to the earliest next one: the demo itself plus 3 minutes of recovery.
const DEMO_SPACING: Duration = Duration::from_secs(DEMO_SECS + 180);

#[derive(Debug, Clone, Copy, Serialize, PartialEq)]
pub struct Sample {
    pub t_ms: i64,
    /// Events arriving in Kafka (live-api reads every event as it arrives).
    pub arriving_per_sec: f64,
    /// Events the sink took from Kafka.
    pub read_per_sec: Option<f64>,
    /// Rows the sink wrote to storage.
    pub written_per_sec: Option<f64>,
    /// Events not yet committed (includes read-but-not-yet-uploaded ones).
    pub lag: f64,
    /// Events still waiting in Kafka, not yet read by the sink: the backpressure backlog.
    pub unread: f64,
    pub paused: bool,
    pub inflight: f64,
    pub waiting: f64,
    pub memory_mb: Option<f64>,
    pub demo: bool,
}

/// Counter values from one scrape, to turn the next scrape into rates.
#[derive(Debug, Clone, Copy)]
struct Counters {
    at: Instant,
    read: f64,
    written: f64,
}

#[derive(Default)]
pub struct View {
    samples: VecDeque<Sample>,
    last: Option<Counters>,
    /// The sink's /state answer (demo + queue limits), or None when unreachable.
    sink_state: Option<Value>,
    error: Option<String>,
    last_demo_start: Option<Instant>,
}

pub type SharedView = Arc<RwLock<View>>;

#[derive(Clone)]
pub struct SinkUrls {
    pub metrics: String,
    pub control: String,
}

pub fn spawn_sampler(urls: SinkUrls, fleet: Arc<RwLock<Fleet>>, view: SharedView) {
    let http = client();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(SAMPLE_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            let arriving = fleet
                .read()
                .expect("fleet lock")
                .stats(crate::now_ms(), 60_000)
                .events_per_sec;
            let metrics = get_text(&http, &urls.metrics).await;
            let state = get_json(&http, &format!("{}/state", urls.control)).await;
            let mut v = view.write().expect("view lock");
            match metrics {
                Ok(text) => {
                    v.record(&text, arriving, Instant::now(), crate::now_ms());
                    v.error = None;
                }
                Err(e) => {
                    v.last = None;
                    v.error = Some(format!("sink metrics unreachable: {e}"));
                }
            }
            v.sink_state = state.ok();
        }
    });
}

impl View {
    fn record(&mut self, text: &str, arriving: f64, at: Instant, t_ms: i64) {
        let now = Counters {
            at,
            read: sum(text, "telemetry_records_total"),
            written: sum(text, "telemetry_rows_written_total"),
        };
        let rate = |prev: f64, cur: f64, secs: f64| {
            // A negative delta means the sink restarted (counters reset): no rate this time.
            (cur >= prev && secs > 0.0).then(|| round1((cur - prev) / secs))
        };
        let (read_per_sec, written_per_sec) = match self.last {
            Some(p) => {
                let secs = at.duration_since(p.at).as_secs_f64();
                (rate(p.read, now.read, secs), rate(p.written, now.written, secs))
            }
            None => (None, None),
        };
        self.last = Some(now);
        let g = |name: &str| gauge(text, name).unwrap_or(0.0);
        let sample = Sample {
            t_ms,
            arriving_per_sec: round1(arriving),
            read_per_sec,
            written_per_sec,
            lag: g("telemetry_consumer_lag_total"),
            unread: g("telemetry_consumer_unread_total"),
            paused: g("telemetry_consumer_paused") >= 1.0,
            inflight: g("telemetry_inflight_uploads"),
            waiting: g("telemetry_sealed_batches"),
            memory_mb: gauge(text, "telemetry_process_resident_bytes").map(|b| round1(b / 1_048_576.0)),
            demo: g("telemetry_demo_slow_storage") >= 1.0,
        };
        if self.samples.len() == KEEP_SAMPLES {
            self.samples.pop_front();
        }
        self.samples.push_back(sample);
    }

    /// Seconds until the button may be pressed again (0 = now).
    fn next_allowed_in(&self, now: Instant) -> u64 {
        self.last_demo_start
            .map_or(0, |s| (s + DEMO_SPACING).saturating_duration_since(now).as_secs())
    }

    pub fn to_json(&self, now: Instant) -> Value {
        let state = self.sink_state.as_ref();
        let field = |k: &str| state.and_then(|s| s.get(k)).cloned().unwrap_or(Value::Null);
        json!({
            "available": self.error.is_none() && !self.samples.is_empty(),
            "error": self.error,
            "sample_every_secs": SAMPLE_EVERY.as_secs(),
            "samples": self.samples,
            "limits": { "max_inflight": field("max_inflight"), "max_waiting": field("max_sealed") },
            "demo": {
                "controllable": state.is_some(),
                "active": field("active"),
                "remaining_secs": field("remaining_secs"),
                "duration_secs": DEMO_SECS,
                "upload_delay_ms": field("demo_upload_delay_ms"),
                "batch_records": field("demo_batch_records"),
                "next_allowed_in_secs": self.next_allowed_in(now),
            },
        })
    }
}

/// Outcome of a button press, as (HTTP status, body).
pub async fn start_demo(urls: &SinkUrls, view: &SharedView) -> (u16, Value) {
    let now = Instant::now();
    {
        let mut v = view.write().expect("view lock");
        if v.sink_state.as_ref().and_then(|s| s.get("active")) == Some(&Value::Bool(true)) {
            return (409, json!({ "error": "A slowdown is already running." }));
        }
        let wait = v.next_allowed_in(now);
        if wait > 0 {
            return (
                429,
                json!({ "error": "Cooling down after the last slowdown.", "retry_after_secs": wait }),
            );
        }
        // Reserve the slot before the network call, so two quick presses start only one demo.
        v.last_demo_start = Some(now);
    }
    let url = format!("{}/slow-storage?secs={DEMO_SECS}", urls.control);
    match client().post(&url).send().await.and_then(|r| r.error_for_status()) {
        Ok(r) => {
            let state = r.json::<Value>().await.unwrap_or(Value::Null);
            info!(secs = DEMO_SECS, "slow-storage demo started from the web app");
            view.write().expect("view lock").sink_state = Some(state);
            (202, json!({ "started": true, "duration_secs": DEMO_SECS }))
        }
        Err(e) => {
            warn!(error = %e, "could not reach the sink control API");
            view.write().expect("view lock").last_demo_start = None;
            (
                503,
                json!({ "error": "The sink is not reachable right now (is the fleet running?)." }),
            )
        }
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_millis(1500))
        .build()
        .expect("http client")
}

async fn get_text(http: &reqwest::Client, url: &str) -> reqwest::Result<String> {
    http.get(url).send().await?.error_for_status()?.text().await
}

async fn get_json(http: &reqwest::Client, url: &str) -> reqwest::Result<Value> {
    http.get(url).send().await?.error_for_status()?.json().await
}

/// Value of an unlabelled metric in Prometheus text format.
fn gauge(text: &str, name: &str) -> Option<f64> {
    text.lines()
        .find(|l| l.strip_prefix(name).is_some_and(|rest| rest.starts_with(' ')))
        .and_then(|l| l.rsplit(' ').next()?.parse().ok())
}

/// Sum of a metric over all its label sets (`name{...} v` and `name v`).
fn sum(text: &str, name: &str) -> f64 {
    text.lines()
        .filter(|l| {
            l.strip_prefix(name)
                .is_some_and(|rest| rest.starts_with('{') || rest.starts_with(' '))
        })
        .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
        .sum()
}

fn round1(x: f64) -> f64 {
    (x * 10.0).round() / 10.0
}

#[cfg(test)]
mod tests {
    use super::*;

    const SCRAPE: &str = "\
# TYPE telemetry_records_total counter
telemetry_records_total{result=\"ok\"} 1000
telemetry_records_total{result=\"malformed\"} 10
telemetry_rows_written_total{kind=\"valid\"} 900
telemetry_consumer_lag_total 5000
telemetry_consumer_lag_total_extra 1
telemetry_consumer_paused 1
telemetry_inflight_uploads 4
telemetry_sealed_batches 4
telemetry_process_resident_bytes 33554432
";

    #[test]
    fn parses_gauges_and_sums_labelled_counters() {
        assert_eq!(gauge(SCRAPE, "telemetry_consumer_lag_total"), Some(5000.0));
        assert_eq!(gauge(SCRAPE, "telemetry_missing"), None);
        assert_eq!(sum(SCRAPE, "telemetry_records_total"), 1010.0);
    }

    #[test]
    fn rates_come_from_consecutive_scrapes() {
        let mut v = View::default();
        let t0 = Instant::now();
        v.record(SCRAPE, 500.0, t0, 0);
        let later = SCRAPE
            .replace("result=\"ok\"} 1000", "result=\"ok\"} 2000")
            .replace("kind=\"valid\"} 900", "kind=\"valid\"} 1300");
        v.record(&later, 500.0, t0 + Duration::from_secs(2), 2000);
        let s = v.samples.back().unwrap();
        assert_eq!((s.read_per_sec, s.written_per_sec), (Some(500.0), Some(200.0)));
        assert!(s.paused);
        assert_eq!(s.memory_mb, Some(32.0));
    }

    #[test]
    fn the_button_has_a_cooldown() {
        let mut v = View::default();
        let t0 = Instant::now();
        assert_eq!(v.next_allowed_in(t0), 0);
        v.last_demo_start = Some(t0);
        assert_eq!(v.next_allowed_in(t0), DEMO_SPACING.as_secs());
        assert_eq!(v.next_allowed_in(t0 + DEMO_SPACING), 0);
    }
}
