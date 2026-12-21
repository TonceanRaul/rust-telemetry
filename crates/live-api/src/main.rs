//! live-api: the web map's backend.
//!
//! A second, independent consumer group on the telemetry topic (the sink is the first one): it
//! starts at the newest offset, keeps only the latest reading per vehicle in memory, and serves it
//! as JSON. Nothing is persisted; the data lake (via the sink) is the durable copy.
//!
//!   GET /api/vehicles   latest position and state of every vehicle seen in the last STALE_SECS
//!   GET /api/stats      fleet totals: statuses, low batteries, hot motors, events/s
//!   GET /api/health     liveness
//!   GET /api/pipeline   the sink's backpressure state over the last 10 minutes (pipeline.rs)
//!   POST /api/demo/slow-storage   slow the sink's uploads down for 2 minutes (with a cooldown)

mod pipeline;
mod state;

use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use clap::Parser;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::Message;
use serde_json::json;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

use pipeline::{SharedView, SinkUrls};
use state::Fleet;

#[derive(Parser, Debug)]
#[command(
    name = "live-api",
    version,
    about = "Latest vehicle state from Kafka, as JSON over HTTP"
)]
struct Args {
    #[arg(long, env = "KAFKA_BROKERS", default_value = "localhost:19092")]
    brokers: String,
    #[arg(long, env = "TOPIC", default_value = telemetry_model::DEFAULT_TOPIC)]
    topic: String,
    /// Separate from the sink's group, so both receive every event independently.
    #[arg(long, env = "GROUP_ID", default_value = "live-api")]
    group_id: String,
    #[arg(long, env = "LISTEN_ADDR", default_value = "0.0.0.0:8080")]
    listen: SocketAddr,
    /// Vehicles silent for longer than this disappear from the map.
    #[arg(long, env = "STALE_SECS", default_value_t = 60)]
    stale_secs: i64,
    /// Exit (so ECS starts a fresh task) when Kafka has returned only errors for this long. A
    /// client stuck on a failed DNS lookup, e.g. after a deploy replaced the broker, never
    /// recovers on its own; a quiet topic returns no errors, so it never triggers this.
    #[arg(long, env = "KAFKA_STALL_SECS", default_value_t = 60)]
    kafka_stall_secs: u64,
    /// The sink's Prometheus endpoint, e.g. http://sink.telemetry.internal:9100/metrics.
    /// With SINK_CONTROL_URL, enables the backpressure view; unset = disabled.
    #[arg(long, env = "SINK_METRICS_URL")]
    sink_metrics_url: Option<String>,
    /// The sink's demo control API, e.g. http://sink.telemetry.internal:9101.
    #[arg(long, env = "SINK_CONTROL_URL")]
    sink_control_url: Option<String>,
}

#[derive(Clone)]
struct App {
    fleet: Arc<RwLock<Fleet>>,
    stale_ms: i64,
    view: SharedView,
    sink: Option<SinkUrls>,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let args = Args::parse();
    let app = App {
        fleet: Arc::default(),
        stale_ms: args.stale_secs * 1000,
        view: SharedView::default(),
        sink: match (args.sink_metrics_url.clone(), args.sink_control_url.clone()) {
            (Some(metrics), Some(control)) => Some(SinkUrls { metrics, control }),
            _ => None,
        },
    };
    if let Some(urls) = app.sink.clone() {
        pipeline::spawn_sampler(urls, app.fleet.clone(), app.view.clone());
    }

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &args.brokers)
        .set("group.id", &args.group_id)
        // A live view only cares about now: start at the end of the topic, never replay history.
        .set("auto.offset.reset", "latest")
        .set("enable.auto.commit", "true")
        .set("topic.metadata.refresh.interval.ms", "10000")
        .create()
        .context("creating Kafka consumer")?;
    consumer.subscribe(&[args.topic.as_str()])?;
    let stall_limit = Duration::from_secs(args.kafka_stall_secs);
    let mut consumer_task = tokio::spawn(consume(consumer, app.fleet.clone(), stall_limit));

    let rate_fleet = app.fleet.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        loop {
            tick.tick().await;
            rate_fleet.write().expect("fleet lock").tick_rate(now_ms());
        }
    });

    let router = Router::new()
        .route("/api/vehicles", get(vehicles))
        .route("/api/stats", get(stats))
        .route("/api/health", get(|| async { "ok" }))
        .route("/api/pipeline", get(pipeline_view))
        .route("/api/demo/slow-storage", post(slow_storage))
        .with_state(app);

    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    info!(listen = %args.listen, topic = %args.topic, group = %args.group_id, "live-api started");
    let server = axum::serve(listener, router).with_graceful_shutdown(shutdown_signal());
    tokio::select! {
        served = server => served?,
        // consume() only returns when Kafka is unreachable: exit non-zero so ECS replaces the task.
        stalled = &mut consumer_task => {
            let reason = match stalled {
                Ok(e) => e,
                Err(join) => anyhow::anyhow!("consumer task failed: {join}"),
            };
            error!(error = %reason, "kafka unreachable, exiting so the task is replaced");
            return Err(reason);
        }
    }
    info!("live-api stopped");
    Ok(())
}

/// Runs until Kafka has returned nothing but errors for `stall_limit`, then returns why.
async fn consume(consumer: StreamConsumer, fleet: Arc<RwLock<Fleet>>, stall_limit: Duration) -> anyhow::Error {
    let mut stall = StallDetector::new(stall_limit);
    loop {
        match consumer.recv().await {
            Ok(m) => {
                stall.ok();
                if let Some(payload) = m.payload() {
                    fleet.write().expect("fleet lock").apply(payload, now_ms());
                }
            }
            Err(e) => {
                warn!(error = %e, "kafka error");
                if stall.error(Instant::now()) {
                    return anyhow::anyhow!("only Kafka errors for {stall_limit:?}, last: {e}");
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

/// Tracks an unbroken run of errors: any successful receive resets it.
struct StallDetector {
    limit: Duration,
    first_error: Option<Instant>,
}

impl StallDetector {
    fn new(limit: Duration) -> Self {
        Self {
            limit,
            first_error: None,
        }
    }

    fn ok(&mut self) {
        self.first_error = None;
    }

    /// Records an error at `now`; true once errors have lasted `limit` with no success between.
    fn error(&mut self, now: Instant) -> bool {
        let since = *self.first_error.get_or_insert(now);
        now.duration_since(since) >= self.limit
    }
}

/// Short public cache: CloudFront serves one copy per second to every viewer, so the number of
/// browsers watching does not change the load on this service.
const CACHE_1S: [(header::HeaderName, &str); 1] = [(header::CACHE_CONTROL, "public, max-age=1")];

async fn vehicles(State(app): State<App>) -> impl IntoResponse {
    let now = now_ms();
    let list = app.fleet.read().expect("fleet lock").vehicles(now, app.stale_ms);
    (CACHE_1S, Json(json!({ "now_ms": now, "vehicles": list })))
}

async fn stats(State(app): State<App>) -> impl IntoResponse {
    let s = app.fleet.read().expect("fleet lock").stats(now_ms(), app.stale_ms);
    (CACHE_1S, Json(s))
}

async fn pipeline_view(State(app): State<App>) -> impl IntoResponse {
    let body = match app.sink {
        Some(_) => app.view.read().expect("view lock").to_json(std::time::Instant::now()),
        None => json!({ "available": false, "error": "backpressure view not configured" }),
    };
    (CACHE_1S, Json(body))
}

async fn slow_storage(State(app): State<App>) -> impl IntoResponse {
    let (status, body) = match &app.sink {
        Some(urls) => pipeline::start_demo(urls, &app.view).await,
        None => (503, json!({ "error": "backpressure demo not configured" })),
    };
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, [(header::CACHE_CONTROL, "no-store")], Json(body))
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    if std::env::var("LOG_FORMAT").as_deref() == Ok("json") {
        tracing_subscriber::fmt().json().with_env_filter(filter).init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("installing SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stall_needs_an_unbroken_run_of_errors() {
        let t0 = Instant::now();
        let mut d = StallDetector::new(Duration::from_secs(60));
        assert!(!d.error(t0));
        assert!(!d.error(t0 + Duration::from_secs(59)));
        d.ok(); // one success resets the run
        assert!(!d.error(t0 + Duration::from_secs(61)));
        assert!(!d.error(t0 + Duration::from_secs(120)));
        assert!(d.error(t0 + Duration::from_secs(121)));
    }
}
