//! Demo control: how the web app's "slow down storage" button reaches the sink.
//!
//! A tiny HTTP API on CONTROL_ADDR, reachable only on the private network (in AWS only live-api
//! may connect, enforced by security groups). While a demo runs, every upload waits
//! `upload_delay` and batches hold only `batch_records`, so uploads fall behind consumption and
//! backpressure engages. A demo always ends by itself after at most `max_secs`.
//!
//!   GET  /state                  demo state + the sink's queue limits (for the web diagram)
//!   POST /slow-storage?secs=N    start a demo for N seconds (capped at max_secs)

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use axum::extract::{Query, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use tracing::info;

#[derive(Debug, Clone)]
pub struct DemoConfig {
    pub upload_delay: Duration,
    pub batch_records: usize,
    pub max_secs: u64,
    /// The sink's normal limits, reported so the web app can draw the queue.
    pub max_inflight: usize,
    pub max_sealed: usize,
}

#[derive(Clone)]
pub struct Control {
    until: Arc<Mutex<Option<Instant>>>,
    pub config: Arc<DemoConfig>,
}

impl Control {
    pub fn new(config: DemoConfig) -> Self {
        Self {
            until: Arc::default(),
            config: Arc::new(config),
        }
    }

    /// True while a demo is running at `now`.
    pub fn active(&self, now: Instant) -> bool {
        self.until.lock().expect("control lock").is_some_and(|u| now < u)
    }

    /// Starts (or restarts) a demo lasting `secs`, capped at `max_secs`. Returns its length.
    pub fn start(&self, secs: u64, now: Instant) -> Duration {
        let length = Duration::from_secs(secs.clamp(1, self.config.max_secs));
        *self.until.lock().expect("control lock") = Some(now + length);
        length
    }

    pub fn state(&self, now: Instant) -> Value {
        let remaining = self
            .until
            .lock()
            .expect("control lock")
            .map_or(0, |u| u.saturating_duration_since(now).as_secs());
        let c = &self.config;
        json!({
            "active": remaining > 0,
            "remaining_secs": remaining,
            "demo_upload_delay_ms": c.upload_delay.as_millis() as u64,
            "demo_batch_records": c.batch_records,
            "max_secs": c.max_secs,
            "max_inflight": c.max_inflight,
            "max_sealed": c.max_sealed,
        })
    }
}

pub async fn serve(addr: SocketAddr, control: Control) -> Result<()> {
    let app = Router::new()
        .route(
            "/state",
            get(|State(c): State<Control>| async move { Json(c.state(Instant::now())) }),
        )
        .route("/slow-storage", post(start))
        .with_state(control);
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("binding control API on {addr}"))?;
    info!(%addr, "demo control API listening");
    axum::serve(listener, app).await.context("control API")
}

async fn start(State(c): State<Control>, Query(q): Query<HashMap<String, String>>) -> Json<Value> {
    let secs = q.get("secs").and_then(|s| s.parse().ok()).unwrap_or(c.config.max_secs);
    let now = Instant::now();
    let length = c.start(secs, now);
    info!(secs = length.as_secs(), "demo: slow storage requested");
    Json(c.state(now))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn control() -> Control {
        Control::new(DemoConfig {
            upload_delay: Duration::from_secs(3),
            batch_records: 500,
            max_secs: 120,
            max_inflight: 4,
            max_sealed: 4,
        })
    }

    #[test]
    fn a_demo_always_ends_by_itself() {
        let c = control();
        let t0 = Instant::now();
        assert!(!c.active(t0));
        assert_eq!(c.start(10_000, t0), Duration::from_secs(120), "capped at max_secs");
        assert!(c.active(t0 + Duration::from_secs(119)));
        assert!(!c.active(t0 + Duration::from_secs(120)));
        assert_eq!(c.state(t0 + Duration::from_secs(200))["active"], false);
    }
}
