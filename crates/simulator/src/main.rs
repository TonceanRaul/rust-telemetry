//! Publishes simulated scooter telemetry to Kafka at a controlled rate, with optional fault
//! injection (malformed, late and duplicate events, traffic bursts) to exercise the sink.

mod fleet;

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use clap::Parser;
use rand::{rngs::StdRng, Rng, SeedableRng};
use rdkafka::config::ClientConfig;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::util::Timeout;
use telemetry_model::{VehicleTelemetry, DEFAULT_TOPIC};
use tokio::time::MissedTickBehavior;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "simulator",
    version,
    about = "Simulated scooter fleet publishing telemetry to Kafka"
)]
struct Args {
    #[arg(long, env = "KAFKA_BROKERS", default_value = "localhost:19092")]
    brokers: String,
    #[arg(long, env = "TOPIC", default_value = DEFAULT_TOPIC)]
    topic: String,
    /// Number of vehicles in the fleet.
    #[arg(long, env = "VEHICLES", default_value_t = 500)]
    vehicles: usize,
    /// Total events per second across the fleet (outside bursts).
    #[arg(long, env = "RATE", default_value_t = 1000)]
    rate: u32,
    /// Start a traffic burst every N seconds (0 = never).
    #[arg(long, env = "BURST_EVERY_SECS", default_value_t = 0)]
    burst_every_secs: u64,
    /// How long each burst lasts.
    #[arg(long, env = "BURST_SECS", default_value_t = 10)]
    burst_secs: u64,
    /// Rate multiplier during a burst.
    #[arg(long, env = "BURST_MULTIPLIER", default_value_t = 10)]
    burst_multiplier: u32,
    /// % of events sent as garbage (bad JSON, out-of-range values, unknown schema version).
    #[arg(long, env = "MALFORMED_PCT", default_value_t = 0.0)]
    malformed_pct: f64,
    /// % of events whose event time is 5 min to 3 h in the past (late arrivals).
    #[arg(long, env = "LATE_PCT", default_value_t = 0.0)]
    late_pct: f64,
    /// % of events sent twice (as a retrying device would).
    #[arg(long, env = "DUPLICATE_PCT", default_value_t = 0.0)]
    duplicate_pct: f64,
    /// Stop after this many events (default: run forever).
    #[arg(long, env = "MAX_EVENTS")]
    max_events: Option<u64>,
}

#[derive(Default)]
struct Counts {
    sent: u64,
    malformed: u64,
    late: u64,
    duplicates: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();
    let args = Args::parse();

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &args.brokers)
        // Idempotence + acks=all: broker-side retries can't create duplicates or reorder per key.
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .set("linger.ms", "20")
        .set("compression.type", "lz4")
        .set("queue.buffering.max.messages", "200000")
        .create()
        .context("creating Kafka producer")?;

    let mut rng = StdRng::from_entropy();
    let mut fleet = fleet::Fleet::new(args.vehicles, now_ms(), &mut rng);
    info!(?args, "simulator started");

    let start = Instant::now();
    let mut tick = tokio::time::interval(Duration::from_millis(10));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut budget = 0.0f64;
    let mut counts = Counts::default();
    let mut last_report = (Instant::now(), 0u64);
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    'outer: loop {
        tokio::select! {
            _ = &mut shutdown => break,
            _ = tick.tick() => {}
        }
        let secs = start.elapsed().as_secs();
        let bursting = args.burst_every_secs > 0
            && secs >= args.burst_every_secs
            && secs % args.burst_every_secs < args.burst_secs;
        let mult = if bursting { args.burst_multiplier.max(1) } else { 1 };
        budget += f64::from(args.rate) * f64::from(mult) / 100.0;

        while budget >= 1.0 {
            budget -= 1.0;
            let mut ev = fleet.next_event(now_ms(), &mut rng);
            let payload = inject_faults(&mut ev, &args, &mut rng, &mut counts);
            send(&producer, &args.topic, &ev.vehicle_id, &payload).await?;
            if rng.gen_bool(pct(args.duplicate_pct)) {
                send(&producer, &args.topic, &ev.vehicle_id, &payload).await?;
                counts.duplicates += 1;
            }
            counts.sent += 1;
            if args.max_events.is_some_and(|m| counts.sent >= m) {
                break 'outer;
            }
        }

        if last_report.0.elapsed() >= Duration::from_secs(5) {
            let rate = (counts.sent - last_report.1) as f64 / last_report.0.elapsed().as_secs_f64();
            info!(
                sent = counts.sent,
                rate_per_sec = rate.round(),
                bursting,
                malformed = counts.malformed,
                late = counts.late,
                duplicates = counts.duplicates,
                "progress"
            );
            last_report = (Instant::now(), counts.sent);
        }
    }

    info!(sent = counts.sent, "flushing producer");
    producer.flush(Timeout::After(Duration::from_secs(15)))?;
    Ok(())
}

/// Possibly corrupt the event; returns the bytes to publish.
fn inject_faults(ev: &mut VehicleTelemetry, args: &Args, rng: &mut impl Rng, c: &mut Counts) -> Vec<u8> {
    if rng.gen_bool(pct(args.late_pct)) {
        ev.ts_ms -= rng.gen_range(5 * 60_000..3 * 3_600_000);
        c.late += 1;
    }
    if rng.gen_bool(pct(args.malformed_pct)) {
        c.malformed += 1;
        return match rng.gen_range(0..4) {
            0 => br#"{"vehicle_id": "scooter-9999", "battery_pct": "#.to_vec(), // truncated JSON
            1 => {
                let mut bad = ev.clone();
                bad.battery_pct = 250.0; // out of range
                serde_json::to_vec(&bad).expect("serializable")
            }
            2 => {
                let mut bad = ev.clone();
                bad.schema_version = 99; // unknown schema version
                serde_json::to_vec(&bad).expect("serializable")
            }
            _ => vec![0x00, 0x9f, 0x92, 0x96, 0xff], // binary garbage, not UTF-8
        };
    }
    serde_json::to_vec(ev).expect("serializable")
}

/// Enqueue a message; if librdkafka's local queue is full, wait and retry (producer backpressure).
async fn send(producer: &FutureProducer, topic: &str, key: &str, payload: &[u8]) -> Result<()> {
    let mut record = FutureRecord::to(topic).key(key).payload(payload);
    loop {
        match producer.send_result(record) {
            Ok(_delivery) => return Ok(()),
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), r)) => {
                record = r;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err((e, _)) => return Err(e).context("enqueueing message"),
        }
    }
}

fn pct(p: f64) -> f64 {
    (p / 100.0).clamp(0.0, 1.0)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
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
