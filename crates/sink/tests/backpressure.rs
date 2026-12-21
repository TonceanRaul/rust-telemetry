//! Backpressure, end to end: a real Kafka broker (Docker, via Testcontainers), the real `sink`
//! binary, and a deliberately slow store (UPLOAD_DELAY_MS), so uploads cannot keep up.
//!
//! It checks that the sink
//!   1. pauses consumption when its upload queue is full, and resumes when it drains;
//!   2. never has more than MAX_INFLIGHT_UPLOADS uploads running, and keeps the waiting queue
//!      bounded (memory stays bounded however far behind it falls);
//!   3. still writes every offset exactly once (no gaps, no overlaps, every row present);
//!   4. commits every offset by the end.
//!
//! Needs Docker, so it is ignored by a plain `cargo test`. Run it with:
//!   cargo test -p sink --test backpressure -- --ignored --nocapture

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parquet::file::reader::{FileReader, SerializedFileReader};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{Offset, TopicPartitionList};
use telemetry_model::{VehicleStatus, VehicleTelemetry, SCHEMA_VERSION};
use testcontainers_modules::kafka::apache;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

const TOPIC: &str = "it.backpressure";
const GROUP: &str = "it-backpressure";
const PARTITIONS: i32 = 3;
const RECORDS: i64 = 3_000;
const BATCH_RECORDS: usize = 100;
const UPLOAD_DELAY_MS: u64 = 400;
const MAX_INFLIGHT: usize = 2;
const MAX_SEALED: usize = 2;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker; run with: cargo test -p sink --test backpressure -- --ignored"]
async fn slow_store_pauses_consumption_without_losing_or_duplicating_data() {
    let kafka = apache::Kafka::default()
        .start()
        .await
        .expect("starting Kafka container");
    let port = kafka.get_host_port_ipv4(apache::KAFKA_PORT).await.expect("Kafka port");
    let brokers = format!("127.0.0.1:{port}");

    create_topic(&brokers).await;
    // The whole backlog exists before the sink starts, so it reads far faster than it can upload.
    produce(&brokers).await;
    let high = high_watermarks(&brokers);
    assert_eq!(high.values().sum::<i64>(), RECORDS, "all records produced");

    let lake = std::env::temp_dir().join(format!("sink-it-{}-{}", std::process::id(), now_ms()));
    fs::create_dir_all(&lake).unwrap();
    let log_path = lake.with_extension("log");
    let log = fs::File::create(&log_path).unwrap();
    let metrics_addr = free_local_addr();
    let mut sink = Command::new(env!("CARGO_BIN_EXE_sink"))
        .arg("run")
        .env("KAFKA_BROKERS", &brokers)
        .env("TOPIC", TOPIC)
        .env("GROUP_ID", GROUP)
        .env("OUTPUT_URL", format!("file://{}", lake.display()))
        .env("SOURCE_ID", "it")
        .env("MAX_BATCH_RECORDS", BATCH_RECORDS.to_string())
        .env("MAX_BATCH_AGE_SECS", "1")
        .env("MAX_INFLIGHT_UPLOADS", MAX_INFLIGHT.to_string())
        .env("MAX_SEALED_BATCHES", MAX_SEALED.to_string())
        .env("UPLOAD_DELAY_MS", UPLOAD_DELAY_MS.to_string())
        .env("METRICS_ADDR", metrics_addr.to_string())
        .env("LOG_FORMAT", "json")
        .env("RUST_LOG", "info")
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .stdin(Stdio::null())
        .spawn()
        .expect("starting the sink binary");

    // Watch the sink's own gauges until every offset is in storage.
    let (mut max_inflight, mut max_sealed, mut saw_paused) = (0.0_f64, 0.0_f64, false);
    let deadline = Instant::now() + Duration::from_secs(120);
    let coverage = loop {
        if let Some(text) = scrape(metrics_addr) {
            max_inflight = max_inflight.max(gauge(&text, "telemetry_inflight_uploads").unwrap_or(0.0));
            max_sealed = max_sealed.max(gauge(&text, "telemetry_sealed_batches").unwrap_or(0.0));
            saw_paused |= gauge(&text, "telemetry_consumer_paused") == Some(1.0);
        }
        let c = Coverage::read(&lake);
        if c.rows == RECORDS {
            break c;
        }
        assert!(
            sink.try_wait().unwrap().is_none(),
            "sink exited early\n{}",
            tail(&log_path)
        );
        assert!(
            Instant::now() < deadline,
            "timed out with {} of {RECORDS} rows written\n{}",
            c.rows,
            tail(&log_path)
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    // Graceful stop: SIGTERM makes the sink finish uploads and commit synchronously.
    let status = Command::new("kill")
        .args(["-TERM", &sink.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
    let exit = wait_for_exit(&mut sink, Duration::from_secs(60));
    let logs = fs::read_to_string(&log_path).unwrap();
    assert!(exit, "sink did not exit cleanly after SIGTERM\n{}", tail(&log_path));

    // 1. Backpressure engaged and released.
    assert!(
        logs.contains("backpressure: upload queue full, pausing consumption"),
        "never paused\n{}",
        tail(&log_path)
    );
    assert!(
        logs.contains("backpressure released: resuming consumption"),
        "never resumed"
    );
    assert!(saw_paused, "telemetry_consumer_paused gauge never reported 1");

    // 2. Bounded work: uploads never exceed the limit; the waiting queue may also take the
    //    age-sealed open batch of each partition while paused, but nothing beyond that.
    assert!(
        max_inflight <= MAX_INFLIGHT as f64,
        "{max_inflight} uploads at once (limit {MAX_INFLIGHT})"
    );
    assert!(max_inflight >= 1.0, "metrics were never scraped");
    let sealed_bound = (MAX_SEALED + PARTITIONS as usize) as f64;
    assert!(
        max_sealed <= sealed_bound,
        "{max_sealed} batches waited (bound {sealed_bound})"
    );

    // 3. Exactly once in storage: per partition, the files' offset ranges tile 0..high.
    for (p, end) in &high {
        let ranges = coverage.ranges.get(p).cloned().unwrap_or_default();
        let mut next = 0;
        for (first, last) in &ranges {
            assert_eq!(
                *first, next,
                "partition {p}: gap or overlap at offset {next}: {ranges:?}"
            );
            next = last + 1;
        }
        assert_eq!(next, *end, "partition {p}: files end at {next}, topic at {end}");
    }
    assert_eq!(coverage.rows, RECORDS, "every row written once");

    // 4. Everything committed.
    let committed = committed_offsets(&brokers);
    assert_eq!(
        committed, high,
        "committed offsets should equal the end of each partition"
    );

    eprintln!(
        "ok: {} files, max {max_inflight} uploads in flight, max {max_sealed} batches waiting",
        coverage.files
    );
    let _ = fs::remove_dir_all(&lake);
    let _ = fs::remove_file(&log_path);
}

/// Offset ranges and row counts of the Parquet files the sink wrote.
struct Coverage {
    /// partition → sorted, de-duplicated (first, last) offset ranges (one batch can span two
    /// hour folders, giving two files with the same range).
    ranges: BTreeMap<i32, Vec<(i64, i64)>>,
    rows: i64,
    files: usize,
}

impl Coverage {
    fn read(lake: &Path) -> Self {
        let mut stems: BTreeMap<i32, BTreeSet<(i64, i64)>> = BTreeMap::new();
        let (mut rows, mut files) = (0, 0);
        for f in walk(&lake.join("vehicles")) {
            if f.extension().is_none_or(|e| e != "parquet") {
                continue;
            }
            // A file still being written may be incomplete: count it on the next poll.
            let Ok(reader) = fs::File::open(&f)
                .map_err(|_| ())
                .and_then(|h| SerializedFileReader::new(h).map_err(|_| ()))
            else {
                continue;
            };
            rows += reader.metadata().file_metadata().num_rows();
            files += 1;
            // <source>-p<partition>-<first>-<last>.parquet
            let stem = f.file_stem().unwrap().to_string_lossy().into_owned();
            let parts: Vec<&str> = stem.rsplitn(4, '-').collect();
            let (last, first, p) = (parts[0], parts[1], parts[2]);
            stems
                .entry(p.trim_start_matches('p').parse().unwrap())
                .or_default()
                .insert((first.parse().unwrap(), last.parse().unwrap()));
        }
        Coverage {
            ranges: stems.into_iter().map(|(p, s)| (p, s.into_iter().collect())).collect(),
            rows,
            files,
        }
    }
}

fn walk(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let Ok(entries) = fs::read_dir(dir) else { return out };
    for e in entries.flatten() {
        let p = e.path();
        if p.is_dir() {
            out.extend(walk(&p));
        } else {
            out.push(p);
        }
    }
    out
}

async fn create_topic(brokers: &str) {
    let admin: AdminClient<DefaultClientContext> =
        ClientConfig::new().set("bootstrap.servers", brokers).create().unwrap();
    let topic = NewTopic::new(TOPIC, PARTITIONS, TopicReplication::Fixed(1));
    let results = admin.create_topics(&[topic], &AdminOptions::new()).await.unwrap();
    for r in results {
        r.expect("creating topic");
    }
}

async fn produce(brokers: &str) {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("linger.ms", "5")
        .create()
        .unwrap();
    let now = now_ms();
    let mut pending = Vec::new();
    for i in 0..RECORDS {
        let ev = VehicleTelemetry {
            schema_version: SCHEMA_VERSION,
            event_id: format!("it-{i}"),
            vehicle_id: format!("scooter-{:04}", i % 50),
            ts_ms: now,
            lat: 44.43,
            lon: 26.10,
            speed_kmh: 12.0,
            battery_pct: 80.0,
            motor_temp_c: 35.0,
            odometer_km: 100.0,
            status: VehicleStatus::Riding,
        };
        let payload = serde_json::to_vec(&ev).unwrap();
        let key = ev.vehicle_id.clone();
        let record = FutureRecord::to(TOPIC)
            .partition((i % PARTITIONS as i64) as i32)
            .key(&key)
            .payload(&payload);
        pending.push(producer.send_result(record).map_err(|(e, _)| e).expect("enqueue"));
    }
    for d in pending {
        d.await.expect("delivery cancelled").expect("delivery failed");
    }
}

fn high_watermarks(brokers: &str) -> BTreeMap<i32, i64> {
    let c: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", "it-watermarks")
        .create()
        .unwrap();
    (0..PARTITIONS)
        .map(|p| (p, c.fetch_watermarks(TOPIC, p, Duration::from_secs(10)).unwrap().1))
        .collect()
}

fn committed_offsets(brokers: &str) -> BTreeMap<i32, i64> {
    let c: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", GROUP)
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    for p in 0..PARTITIONS {
        tpl.add_partition(TOPIC, p);
    }
    c.committed_offsets(tpl, Duration::from_secs(10))
        .unwrap()
        .elements()
        .iter()
        .map(|e| {
            let Offset::Offset(o) = e.offset() else {
                panic!("partition {} has no commit: {:?}", e.partition(), e.offset());
            };
            (e.partition(), o)
        })
        .collect()
}

fn wait_for_exit(child: &mut std::process::Child, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            return status.success();
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let _ = child.kill();
    false
}

/// One GET of the sink's Prometheus endpoint.
fn scrape(addr: SocketAddr) -> Option<String> {
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_millis(200)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(1))).ok()?;
    write!(
        s,
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .ok()?;
    let mut body = String::new();
    s.read_to_string(&mut body).ok()?;
    Some(body)
}

/// Value of an unlabelled gauge in Prometheus text format.
fn gauge(text: &str, name: &str) -> Option<f64> {
    text.lines()
        .find(|l| l.strip_prefix(name).is_some_and(|rest| rest.starts_with(' ')))
        .and_then(|l| l.rsplit(' ').next()?.parse().ok())
}

fn free_local_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap()
}

fn tail(log: &Path) -> String {
    let text = fs::read_to_string(log).unwrap_or_default();
    let lines: Vec<&str> = text.lines().collect();
    format!(
        "--- sink log (last 40 lines) ---\n{}",
        lines[lines.len().saturating_sub(40)..].join("\n")
    )
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64
}
