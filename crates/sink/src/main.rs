//! Telemetry sink: Kafka → batched Parquet → object storage (local folder or S3).
//!
//!   sink run      consume as a consumer group, commit offsets only after durable writes
//!   sink replay   re-read a time range into replays/<id>/ without touching the live group

mod batch;
mod control;
mod emf;
mod kafka;
mod pipeline;
mod storage;
mod writer;

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use clap::{Args, Parser, Subcommand};
use metrics::{counter, gauge};
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::{Message, Offset, TopicPartitionList};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::{interval, Instant, MissedTickBehavior};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use kafka::SinkContext;
use pipeline::{Completion, Limits, Pipeline, SharedPartitions};

type KafkaConsumer = StreamConsumer<SinkContext>;

#[derive(Parser)]
#[command(name = "sink", version, about = "Kafka → Parquet → object storage, at-least-once")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Consume continuously as part of a consumer group.
    Run(RunArgs),
    /// Re-process a time range into replays/<id>/ (does not touch the live group's offsets).
    Replay(ReplayArgs),
}

#[derive(Args, Clone, Debug)]
struct Common {
    #[arg(long, env = "KAFKA_BROKERS", default_value = "localhost:19092")]
    brokers: String,
    #[arg(long, env = "TOPIC", default_value = telemetry_model::DEFAULT_TOPIC)]
    topic: String,
    /// file:///path, s3://bucket/prefix or memory://
    #[arg(long, env = "OUTPUT_URL", default_value = "file:///data/lake")]
    output_url: String,
    #[arg(long, env = "MAX_BATCH_RECORDS", default_value_t = 50_000)]
    max_batch_records: usize,
    #[arg(long, env = "MAX_BATCH_BYTES", default_value_t = 32 * 1024 * 1024)]
    max_batch_bytes: usize,
    #[arg(long, env = "MAX_BATCH_AGE_SECS", default_value_t = 60)]
    max_batch_age_secs: u64,
    /// Concurrent uploads.
    #[arg(long, env = "MAX_INFLIGHT_UPLOADS", default_value_t = 4)]
    max_inflight_uploads: usize,
    /// Sealed batches allowed to wait for an upload slot before consumption is paused.
    #[arg(long, env = "MAX_SEALED_BATCHES", default_value_t = 4)]
    max_sealed_batches: usize,
    #[arg(long, env = "METRICS_ADDR", default_value = "0.0.0.0:9100")]
    metrics_addr: SocketAddr,
    /// Tag for this Kafka cluster, prefixed to every file name so two clusters writing to the same
    /// lake (whose offsets both start at 0) can never overwrite each other's files. [a-z0-9-] only.
    #[arg(long, env = "SOURCE_ID", default_value = "local", value_parser = parse_source_id)]
    source_id: String,
    /// Also print a CloudWatch Embedded Metric Format line every 10 s (enabled on ECS).
    #[arg(long, env = "EMF_METRICS", default_value_t = false)]
    emf_metrics: bool,
    /// Testing only: make every upload wait this long first (a deliberately slow store), to
    /// trigger backpressure. See crates/sink/tests/backpressure.rs.
    #[arg(long, env = "UPLOAD_DELAY_MS", default_value_t = 0)]
    upload_delay_ms: u64,
}

#[derive(Args, Debug)]
struct RunArgs {
    #[command(flatten)]
    common: Common,
    #[arg(long, env = "GROUP_ID", default_value = "telemetry-sink")]
    group_id: String,
    /// On shutdown, how long to wait for in-flight uploads before giving up (data is then re-read).
    #[arg(long, env = "DRAIN_TIMEOUT_SECS", default_value_t = 30)]
    drain_timeout_secs: u64,
    /// Demo control API (see control.rs), e.g. 0.0.0.0:9101. Unset = disabled.
    #[arg(long, env = "CONTROL_ADDR")]
    control_addr: Option<SocketAddr>,
    /// During a slow-storage demo: delay per upload.
    #[arg(long, env = "DEMO_UPLOAD_DELAY_MS", default_value_t = 3000)]
    demo_upload_delay_ms: u64,
    /// During a slow-storage demo: records per batch (small, so batches seal often).
    #[arg(long, env = "DEMO_BATCH_RECORDS", default_value_t = 500)]
    demo_batch_records: usize,
    /// Longest demo allowed.
    #[arg(long, env = "DEMO_MAX_SECS", default_value_t = 300)]
    demo_max_secs: u64,
}

#[derive(Args, Debug)]
struct ReplayArgs {
    #[command(flatten)]
    common: Common,
    /// Start time: RFC 3339 (2026-12-20T14:00:00Z) or epoch milliseconds.
    #[arg(long)]
    from: String,
    /// End time (exclusive). Default: the end of the topic when the replay starts.
    #[arg(long)]
    to: Option<String>,
    /// Output goes to replays/<id>/. Default: current UTC timestamp.
    #[arg(long)]
    id: Option<String>,
}

impl Common {
    fn limits(&self) -> Limits {
        Limits {
            max_records: self.max_batch_records.max(1),
            max_bytes: self.max_batch_bytes.max(1),
            max_age: Duration::from_secs(self.max_batch_age_secs.max(1)),
            max_inflight: self.max_inflight_uploads.max(1),
            max_sealed: self.max_sealed_batches.max(1),
        }
    }

    fn open_store(&self) -> Result<(Arc<storage::Store>, object_store::path::Path)> {
        let delay = Duration::from_millis(self.upload_delay_ms);
        if !delay.is_zero() {
            warn!(
                delay_ms = self.upload_delay_ms,
                "UPLOAD_DELAY_MS set: every upload is slowed down (testing only)"
            );
        }
        storage::open(&self.output_url, delay)
    }

    fn kafka_config(&self) -> ClientConfig {
        let mut c = ClientConfig::new();
        c.set("bootstrap.servers", &self.brokers)
            // We decide when offsets are committed: only after the data is durably written.
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            // Cap librdkafka's prefetch buffer so memory stays bounded while paused.
            .set("queued.max.messages.kbytes", "65536")
            // Notice newly created topics/partitions within seconds instead of the 5-minute
            // default (matters when the sink starts before the topic exists, e.g. on ECS).
            .set("topic.metadata.refresh.interval.ms", "10000");
        c
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let cli = Cli::parse();
    let common = match &cli.cmd {
        Cmd::Run(a) => &a.common,
        Cmd::Replay(a) => &a.common,
    };
    // Same as PrometheusBuilder::install(), but keeps a handle so the EMF reporter can read the
    // current values too.
    let (recorder, exporter) = PrometheusBuilder::new()
        .with_http_listener(common.metrics_addr)
        .set_buckets_for_metric(
            Matcher::Full("telemetry_flush_seconds".into()),
            &[0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0],
        )?
        .build()
        .context("starting Prometheus endpoint")?;
    let metrics_handle = recorder.handle();
    metrics::set_global_recorder(recorder).context("installing metrics recorder")?;
    tokio::spawn(exporter);
    let emf = common
        .emf_metrics
        .then(|| emf::Emf::new(metrics_handle, &common.source_id));

    match cli.cmd {
        Cmd::Run(a) => run(a, emf).await,
        Cmd::Replay(a) => replay(a).await,
    }
}

async fn run(a: RunArgs, mut emf: Option<emf::Emf>) -> Result<()> {
    let c = &a.common;
    let (store, prefix) = c.open_store()?;
    let parts = SharedPartitions::default();
    let paused = Arc::new(AtomicBool::new(false));
    let consumer: Arc<KafkaConsumer> = Arc::new(
        c.kafka_config()
            .set("group.id", &a.group_id)
            .set("auto.offset.reset", "earliest")
            .create_with_context(SinkContext {
                parts: parts.clone(),
                paused: paused.clone(),
            })
            .context("creating Kafka consumer")?,
    );
    consumer.subscribe(&[c.topic.as_str()])?;
    info!(topic = %c.topic, group = %a.group_id, output = %c.output_url, limits = ?c.limits(), "sink started");

    let limits = c.limits();
    let control = a.control_addr.map(|addr| {
        let ctl = control::Control::new(control::DemoConfig {
            upload_delay: Duration::from_millis(a.demo_upload_delay_ms),
            batch_records: a.demo_batch_records.max(1),
            max_secs: a.demo_max_secs.max(1),
            max_inflight: limits.max_inflight,
            max_sealed: limits.max_sealed,
        });
        let server = ctl.clone();
        tokio::spawn(async move {
            if let Err(e) = control::serve(addr, server).await {
                warn!(error = %e, "demo control API stopped");
            }
        });
        ctl
    });
    let normal = Demo {
        upload_delay: Duration::from_millis(c.upload_delay_ms),
        batch_records: limits.max_records,
    };
    let mut demo_on = false;
    gauge!("telemetry_demo_slow_storage").set(0.0);

    let (mut pipe, mut done_rx) = Pipeline::new(parts, limits, store.clone(), prefix, &c.source_id);
    let mut seal_tick = interval(Duration::from_secs(1));
    seal_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut report_tick = interval(Duration::from_secs(10));
    report_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    // Lag and memory every 2 s: the web app's backpressure view plots them live.
    let mut lag_tick = interval(Duration::from_secs(2));
    lag_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown => {
                info!("shutdown requested: flushing open batches");
                break;
            }
            Some(done) = done_rx.recv() => {
                let commits = pipe.on_completion(done)?;
                commit(&consumer, &c.topic, &commits, CommitMode::Async);
            }
            _ = seal_tick.tick() => {
                pipe.seal_expired();
                // Turn a slow-storage demo on or off (it always ends by itself; see control.rs).
                let want = control.as_ref().is_some_and(|ctl| ctl.active(std::time::Instant::now()));
                if want != demo_on {
                    demo_on = want;
                    let mode = match (&control, want) {
                        (Some(ctl), true) => Demo {
                            upload_delay: ctl.config.upload_delay,
                            batch_records: ctl.config.batch_records,
                        },
                        _ => normal,
                    };
                    storage::set_upload_delay(&store, mode.upload_delay);
                    pipe.set_max_records(mode.batch_records);
                    gauge!("telemetry_demo_slow_storage").set(if want { 1.0 } else { 0.0 });
                    info!(on = want, delay_ms = mode.upload_delay.as_millis() as u64, batch_records = mode.batch_records, "demo: slow storage");
                }
            }
            _ = lag_tick.tick() => {
                report_lag(consumer.clone(), c.topic.clone());
                report_memory();
            }
            _ = report_tick.tick() => {
                pipe.log_stats();
                // Lag is refreshed in the background, so this line carries the previous tick's lag.
                if let Some(e) = emf.as_mut() { e.report(); }
            }
            msg = consumer.recv() => match msg {
                Ok(m) => pipe.on_message(m.partition(), m.offset(), m.timestamp().to_millis(), m.key(), m.payload()),
                Err(e) => {
                    counter!("telemetry_kafka_errors_total").increment(1);
                    warn!(error = %e, "kafka error");
                }
            },
        }
        pipe.dispatch();
        apply_backpressure(&consumer, &pipe, &paused)?;
    }

    pipe.seal_all();
    let timeout = Duration::from_secs(a.drain_timeout_secs);
    drain(&mut pipe, &mut done_rx, timeout, |commits| {
        commit(&consumer, &c.topic, commits, CommitMode::Sync)
    })
    .await?;
    pipe.log_stats();
    if let Some(e) = emf.as_mut() {
        e.report();
    }
    info!("sink stopped cleanly");
    Ok(())
}

async fn replay(a: ReplayArgs) -> Result<()> {
    let c = &a.common;
    let id =
        a.id.clone()
            .unwrap_or_else(|| Utc::now().format("%Y%m%dT%H%M%SZ").to_string());
    let from_ms = parse_time(&a.from)?;
    let to_ms = a.to.as_deref().map(parse_time).transpose()?;
    let (store, base) = c.open_store()?;
    let prefix = base.child("replays").child(id.as_str());
    let parts = SharedPartitions::default();
    let paused = Arc::new(AtomicBool::new(false));
    let consumer: Arc<KafkaConsumer> = Arc::new(
        c.kafka_config()
            .set("group.id", format!("telemetry-replay-{id}"))
            .create_with_context(SinkContext {
                parts: parts.clone(),
                paused: paused.clone(),
            })
            .context("creating Kafka consumer")?,
    );

    let plan = {
        let (consumer, topic) = (consumer.clone(), c.topic.clone());
        tokio::task::spawn_blocking(move || plan_replay(&consumer, &topic, from_ms, to_ms)).await??
    };
    if plan.is_empty() {
        info!("nothing to replay in that time range");
        return Ok(());
    }
    let mut tpl = TopicPartitionList::new();
    let mut stop: HashMap<i32, i64> = HashMap::new();
    for (p, start, end) in &plan {
        tpl.add_partition_offset(&c.topic, *p, Offset::Offset(*start))?;
        stop.insert(*p, *end);
    }
    // assign() (not subscribe): we read exact offsets and never join or commit for the live group.
    consumer.assign(&tpl)?;
    let total: i64 = plan.iter().map(|(_, s, e)| e - s).sum();
    info!(replay_id = %id, partitions = plan.len(), offsets = total, output = %prefix, "replay started");

    let (mut pipe, mut done_rx) = Pipeline::new(parts, c.limits(), store, prefix.clone(), &c.source_id);
    let mut remaining: HashSet<i32> = stop.keys().copied().collect();
    let mut seal_tick = interval(Duration::from_secs(1));
    let mut report_tick = interval(Duration::from_secs(10));
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    while !remaining.is_empty() {
        tokio::select! {
            biased;
            _ = &mut shutdown => {
                warn!("replay interrupted; output is partial");
                break;
            }
            Some(done) = done_rx.recv() => { pipe.on_completion(done)?; }
            _ = seal_tick.tick() => {
                pipe.seal_expired();
                // Handles offset gaps (e.g. transaction markers) where the last offset never arrives.
                check_positions(&consumer, &c.topic, &stop, &mut remaining);
            }
            _ = report_tick.tick() => pipe.log_stats(),
            msg = consumer.recv() => match msg {
                Ok(m) => {
                    let p = m.partition();
                    let end = stop.get(&p).copied().unwrap_or(i64::MIN);
                    if m.offset() < end {
                        pipe.on_message(p, m.offset(), m.timestamp().to_millis(), m.key(), m.payload());
                    }
                    if m.offset() + 1 >= end {
                        remaining.remove(&p);
                        pause_partition(&consumer, &c.topic, p);
                    }
                }
                Err(e) => warn!(error = %e, "kafka error"),
            },
        }
        pipe.dispatch();
        apply_backpressure(&consumer, &pipe, &paused)?;
    }

    pipe.seal_all();
    drain(&mut pipe, &mut done_rx, Duration::from_secs(300), |_| {}).await?;
    pipe.log_stats();
    info!(replay_id = %id, output = %prefix, "replay complete");
    Ok(())
}

/// For each partition: (partition, first offset at/after `from`, stop offset exclusive).
fn plan_replay(
    consumer: &KafkaConsumer,
    topic: &str,
    from_ms: i64,
    to_ms: Option<i64>,
) -> Result<Vec<(i32, i64, i64)>> {
    let t = Duration::from_secs(10);
    let md = consumer.fetch_metadata(Some(topic), t)?;
    let partitions: Vec<i32> = md
        .topics()
        .iter()
        .find(|x| x.name() == topic)
        .map(|x| x.partitions().iter().map(|p| p.id()).collect())
        .unwrap_or_default();
    if partitions.is_empty() {
        bail!("topic '{topic}' not found or has no partitions");
    }
    let lookup = |ts: i64| -> Result<HashMap<i32, Offset>> {
        let mut q = TopicPartitionList::new();
        for p in &partitions {
            q.add_partition_offset(topic, *p, Offset::Offset(ts))?;
        }
        let r = consumer.offsets_for_times(q, t)?;
        Ok(r.elements().iter().map(|e| (e.partition(), e.offset())).collect())
    };
    let starts = lookup(from_ms)?;
    let ends = to_ms.map(lookup).transpose()?;

    let mut plan = Vec::new();
    for p in &partitions {
        let (_low, high) = consumer.fetch_watermarks(topic, *p, t)?;
        let stop = match ends.as_ref().and_then(|e| e.get(p)) {
            Some(Offset::Offset(o)) => (*o).min(high),
            _ => high,
        };
        if let Some(Offset::Offset(start)) = starts.get(p) {
            if *start < stop {
                plan.push((*p, *start, stop));
            }
        }
    }
    Ok(plan)
}

async fn drain(
    pipe: &mut Pipeline,
    done_rx: &mut UnboundedReceiver<Completion>,
    timeout: Duration,
    mut on_commit: impl FnMut(&[(i32, i64)]),
) -> Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        pipe.dispatch();
        if pipe.is_drained() {
            return Ok(());
        }
        match tokio::time::timeout_at(deadline, done_rx.recv()).await {
            Ok(Some(done)) => on_commit(&pipe.on_completion(done)?),
            Ok(None) => return Ok(()),
            Err(_) => {
                warn!("drain timed out; unwritten data will be re-read on next start (at-least-once)");
                return Ok(());
            }
        }
    }
}

fn commit(consumer: &KafkaConsumer, topic: &str, offsets: &[(i32, i64)], mode: CommitMode) {
    if offsets.is_empty() {
        return;
    }
    let mut tpl = TopicPartitionList::new();
    for (p, o) in offsets {
        if let Err(e) = tpl.add_partition_offset(topic, *p, Offset::Offset(*o)) {
            warn!(error = %e, partition = p, "bad commit offset");
        }
    }
    match consumer.commit(&tpl, mode) {
        Ok(()) => counter!("telemetry_commits_total").increment(1),
        // Not fatal: the data is written; at worst it is re-read and overwritten after a restart.
        Err(e) => warn!(error = %e, "offset commit failed"),
    }
}

fn apply_backpressure(consumer: &KafkaConsumer, pipe: &Pipeline, paused: &AtomicBool) -> Result<()> {
    let want = pipe.should_pause();
    if want == paused.load(Ordering::SeqCst) {
        return Ok(());
    }
    // Set the flag first so partitions assigned by a concurrent rebalance also start paused.
    paused.store(want, Ordering::SeqCst);
    let assignment = consumer.assignment()?;
    if want {
        // Pause instead of blocking: we keep polling, so Kafka keeps us in the group.
        consumer.pause(&assignment)?;
        counter!("telemetry_backpressure_pauses_total").increment(1);
        info!("backpressure: upload queue full, pausing consumption");
    } else {
        consumer.resume(&assignment)?;
        info!("backpressure released: resuming consumption");
    }
    gauge!("telemetry_consumer_paused").set(if want { 1.0 } else { 0.0 });
    Ok(())
}

fn pause_partition(consumer: &KafkaConsumer, topic: &str, partition: i32) {
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition(topic, partition);
    let _ = consumer.pause(&tpl);
}

fn check_positions(consumer: &KafkaConsumer, topic: &str, stop: &HashMap<i32, i64>, remaining: &mut HashSet<i32>) {
    let Ok(pos) = consumer.position() else { return };
    for e in pos.elements_for_topic(topic) {
        if let (Offset::Offset(o), Some(end)) = (e.offset(), stop.get(&e.partition())) {
            if o >= *end && remaining.remove(&e.partition()) {
                pause_partition(consumer, topic, e.partition());
            }
        }
    }
}

/// Upload delay and batch size: the normal values, or a slow-storage demo's.
#[derive(Clone, Copy)]
struct Demo {
    upload_delay: Duration,
    batch_records: usize,
}

/// Resident memory of this process (Linux), so "memory stays flat under backpressure" is visible.
fn report_memory() {
    #[cfg(target_os = "linux")]
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        let kib = status
            .lines()
            .find_map(|l| l.strip_prefix("VmRSS:"))
            .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<f64>().ok());
        if let Some(kib) = kib {
            gauge!("telemetry_process_resident_bytes").set(kib * 1024.0);
        }
    }
}

/// Consumer lag = newest offset in Kafka − last committed offset. The key scaling signal.
/// Also "unread" = newest offset − the sink's read position: what is still waiting in Kafka. Lag
/// also counts events already read but not yet uploaded (a batch can stay open for
/// MAX_BATCH_AGE_SECS), so unread is the clearer picture of backpressure.
fn report_lag(consumer: Arc<KafkaConsumer>, topic: String) {
    tokio::task::spawn_blocking(move || {
        let t = Duration::from_secs(5);
        let Ok(committed) = consumer.committed(t) else { return };
        let positions: HashMap<i32, i64> = consumer
            .position()
            .map(|tpl| {
                tpl.elements_for_topic(&topic)
                    .iter()
                    .filter_map(|e| match e.offset() {
                        Offset::Offset(o) => Some((e.partition(), o)),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default();
        let (mut total, mut unread_total) = (0i64, 0i64);
        for e in committed.elements_for_topic(&topic) {
            let Ok((low, high)) = consumer.fetch_watermarks(&topic, e.partition(), t) else {
                continue;
            };
            let pos = match e.offset() {
                Offset::Offset(o) => o,
                _ => low,
            };
            let lag = (high - pos).max(0);
            gauge!("telemetry_consumer_lag", "partition" => e.partition().to_string()).set(lag as f64);
            total += lag;
            // Nothing read yet in this partition: everything since the commit is unread.
            let read = positions.get(&e.partition()).copied().unwrap_or(pos).max(pos);
            unread_total += (high - read).max(0);
        }
        gauge!("telemetry_consumer_lag_total").set(total as f64);
        gauge!("telemetry_consumer_unread_total").set(unread_total as f64);
    });
}

fn parse_source_id(s: &str) -> Result<String, String> {
    let ok = !s.is_empty()
        && s.len() <= 32
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
    if ok {
        Ok(s.to_string())
    } else {
        Err(format!("'{s}' must be 1-32 chars of a-z, 0-9 or '-'"))
    }
}

fn parse_time(s: &str) -> Result<i64> {
    if let Ok(ms) = s.parse::<i64>() {
        return Ok(ms);
    }
    let t = DateTime::parse_from_rfc3339(s)
        .with_context(|| format!("'{s}' is not RFC 3339 (e.g. 2026-12-20T14:00:00Z) or epoch millis"))?;
    Ok(t.timestamp_millis())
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
