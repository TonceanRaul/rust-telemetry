//! live-api: the web map's backend.
//!
//! A second, independent consumer group on the telemetry topic (the sink is the first one): it
//! starts at the newest offset, keeps only the latest reading per vehicle in memory, and serves it
//! as JSON. Nothing is persisted; the data lake (via the sink) is the durable copy.
//!
//!   GET /api/vehicles   latest position and state of every vehicle seen in the last STALE_SECS
//!   GET /api/stats      fleet totals: statuses, low batteries, hot motors, events/s
//!   GET /api/health     liveness

mod state;

use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use clap::Parser;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::Message;
use serde_json::json;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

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
}

#[derive(Clone)]
struct App {
    fleet: Arc<RwLock<Fleet>>,
    stale_ms: i64,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let args = Args::parse();
    let app = App {
        fleet: Arc::default(),
        stale_ms: args.stale_secs * 1000,
    };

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
    tokio::spawn(consume(consumer, app.fleet.clone()));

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
        .with_state(app);

    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    info!(listen = %args.listen, topic = %args.topic, group = %args.group_id, "live-api started");
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    info!("live-api stopped");
    Ok(())
}

async fn consume(consumer: StreamConsumer, fleet: Arc<RwLock<Fleet>>) {
    loop {
        match consumer.recv().await {
            Ok(m) => {
                if let Some(payload) = m.payload() {
                    fleet.write().expect("fleet lock").apply(payload, now_ms());
                }
            }
            Err(e) => {
                warn!(error = %e, "kafka error");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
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
