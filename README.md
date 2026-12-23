# Rust Telemetry Pipeline

[![ci](https://github.com/TonceanRaul/rust-telemetry/actions/workflows/ci.yml/badge.svg)](https://github.com/TonceanRaul/rust-telemetry/actions/workflows/ci.yml)

A Kafka consumer written in Rust that batches vehicle telemetry into **Parquet** and writes it to
**object storage** (a local folder or Amazon S3), partitioned by event time. It provides
**backpressure**, **at-least-once delivery** (effectively exactly-once at the file level) and
**replay** from Kafka offsets.

**Fleet Live web app:** a live map of the scooters (second Kafka consumer group, Rust `live-api`) and
a history view of the data lake (Athena), on CloudFront. Open it after `./deploy/fleet.ps1 up`; the
URL is the `SiteUrl` output of the stack.

```mermaid
flowchart LR
    SIM["simulator<br/>500 scooters<br/>+ fault injection"] -->|JSON, key=vehicle_id| K[("Kafka<br/>telemetry.vehicles<br/>6 partitions")]
    K --> SINK
    subgraph SINK["sink (Rust)"]
        direction LR
        B["per-partition<br/>batches"] --> Q["sealed queue<br/>(bounded)"] --> U["uploads<br/>(N in flight)"]
    end
    U -->|Parquet + zstd| S3[("s3://…/vehicles/dt=…/hour=…/<br/>s3://…/errors/dt=…/")]
    U -. "commit offsets only after<br/>a durable write, in order" .-> K
    S3 --> Q2["Athena / DuckDB / Spark"]
```

## What it guarantees and how

| Property | Mechanism |
|---|---|
| **No data loss** (at-least-once) | Auto-commit is off. Offsets are committed **only after** every batch up to that offset is written. Uploads may finish out of order; the commit never skips an unfinished batch ([pipeline.rs](crates/sink/src/pipeline.rs)) |
| **No duplicate files after a crash** | Each file is named after its Kafka offset range (`p003-<first>-<last>.parquet`). Re-processing after a crash **overwrites** the same object instead of adding a copy |
| **Bounded memory and backpressure** | At most `MAX_INFLIGHT_UPLOADS` uploads and `MAX_SEALED_BATCHES` waiting batches. When the queue is full the consumer **pauses** its partitions but keeps polling, so the group doesn't kick it out (blocking instead would trigger `max.poll.interval.ms`). Proven against real Kafka in CI ([tests/backpressure.rs](crates/sink/tests/backpressure.rs)) |
| **Safe rebalances** | On revoke, the rebalance callback synchronously drops uncommitted state; the new owner re-reads it. Each partition assignment has an *epoch*, so uploads from a stale epoch are never committed ([kafka.rs](crates/sink/src/kafka.rs)) |
| **Poison messages don't stall a partition** | Invalid JSON, out-of-range values or an unknown `schema_version` go to `errors/…jsonl` together with the raw bytes and the reason, committed in the same cycle |
| **Correct time partitions** | `dt=`/`hour=` come from **event time**, so late events land in the hour they happened |
| **Replay** | `sink replay --from … --to …` maps timestamps to offsets (`offsets_for_times`) and re-reads into `replays/<id>/` with `assign()`, never touching the live group's offsets |
| **Graceful shutdown** | On SIGTERM: seal everything, finish uploads, commit synchronously, exit |

## Verified results (local run, 6 partitions, 1,000 events/s)

- **Crash test.** The sink was `SIGKILL`ed mid-stream and restarted. It then re-read about 33k uncommitted records and caught up in roughly 4 s. **Every one of 129,419 offsets** across all 6 partitions is present in storage **exactly once** (no gaps, no overlaps).
- **Faults are routed, not dropped.** Malformed events land in `errors/` and late events land in earlier hour partitions. The simulator's intentional duplicates are visible (`count(*)` vs `count(distinct event_id)`) and can be removed with `event_id`.
- **Backpressure (automated, runs in CI).** A real Kafka broker in Docker (Testcontainers), the real `sink` binary, and a store that delays every upload by 400 ms. With a 3,000-record backlog the sink pauses and resumes, never exceeds 2 uploads in flight or 2 waiting batches, writes 30 files whose offset ranges tile every partition with no gaps or overlaps, and commits every offset. Run it locally with `cargo test -p sink --test backpressure -- --ignored` (needs Docker).
- **Replay in AWS.** `fleet.ps1 replay` re-processed a 5-minute window (150,722 offsets) on ECS into `replays/demo-1/`: 150,401 rows plus 321 rejected messages. Saved query 09 then matched it against the live lake on partition + offset + event id: **150,401 = 150,401, with 0 rows only in the replay and 0 only in the live lake**.
- **Replay.** One minute of history (57,777 offsets) was re-processed into `replays/demo-1min/`: 57,657 valid rows and 120 errors, which accounts for every offset.

## Run it locally

Requirements: Docker. No local Rust toolchain is needed, because everything builds in a Linux container.

```bash
docker compose up -d --build          # Kafka + topic + simulator + sink
docker compose logs -f sink           # progress every 10 s
# Output appears under ./data/lake after MAX_BATCH_AGE_SECS (30 s locally)
curl localhost:19100/metrics          # Prometheus metrics
docker compose down                   # stop (add -v to also wipe Kafka data)
```

Query the output with [DuckDB](https://duckdb.org):

```sql
SELECT status, count(*), avg(speed_kmh), avg(battery_pct)
FROM read_parquet('data/lake/vehicles/**/*.parquet', hive_partitioning = true)
GROUP BY ALL;
```

### Demos

```bash
# Crash safety: kill without warning, restart, then check every offset is stored
docker compose kill -s SIGKILL sink && docker compose start sink

# Scale out: 3 sinks share the 6 partitions (watch the rebalance in the logs)
docker compose up -d --scale sink=3

# Traffic burst: 10x the rate for 10 s every 60 s
BURST_EVERY_SECS=60 docker compose up -d simulator   # or edit docker-compose.yml

# Backpressure: small batches + a store that takes 3 s per upload, so writing can't keep up.
# The sink pauses/resumes every few seconds; lag grows, memory stays flat (docker stats).
UPLOAD_DELAY_MS=3000 MAX_BATCH_RECORDS=200 docker compose up -d sink
docker compose logs -f sink | grep backpressure
curl -s localhost:19100/metrics | grep -E 'consumer_paused|consumer_lag_total|sealed_batches|inflight'

# Replay a time window into replays/<id>/
docker compose run --rm --no-deps sink sink replay --from 2026-12-20T16:27:00Z --to 2026-12-20T16:28:00Z --id demo
```

## Configuration (env vars)

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BROKERS` | `localhost:19092` | Bootstrap servers |
| `TOPIC` | `telemetry.vehicles` | Source topic |
| `OUTPUT_URL` | `file:///data/lake` | `file://…`, `s3://bucket/prefix` or `memory://` |
| `GROUP_ID` | `telemetry-sink` | Consumer group (`run` mode) |
| `MAX_BATCH_RECORDS` / `MAX_BATCH_BYTES` / `MAX_BATCH_AGE_SECS` | 50000 / 32 MiB / 60 | A batch is sealed when **any** limit is reached |
| `MAX_INFLIGHT_UPLOADS` | 4 | Concurrent uploads |
| `MAX_SEALED_BATCHES` | 4 | Waiting batches before consumption pauses |
| `METRICS_ADDR` | `0.0.0.0:9100` | Prometheus endpoint |
| `UPLOAD_DELAY_MS` | 0 | **Testing only**: delay every upload (a deliberately slow store) to trigger backpressure |
| `CONTROL_ADDR` | unset | Demo control API for the web app's slow-storage button (e.g. `0.0.0.0:9101`); unset = off |
| `DEMO_UPLOAD_DELAY_MS` / `DEMO_BATCH_RECORDS` / `DEMO_MAX_SECS` | 3000 / 500 / 300 | Upload delay, batch size and longest allowed run during a demo |
| `LOG_FORMAT` | text | `json` for structured logs (CloudWatch) |

Simulator: `VEHICLES`, `RATE`, `BURST_EVERY_SECS`, `BURST_SECS`, `BURST_MULTIPLIER`, `MALFORMED_PCT`, `LATE_PCT`, `DUPLICATE_PCT`, `MAX_EVENTS`.

## Metrics

`telemetry_records_total{result}`, `telemetry_rows_written_total{kind}`, `telemetry_files_written_total`,
`telemetry_bytes_written_total`, `telemetry_flush_seconds` (histogram), `telemetry_inflight_uploads`,
`telemetry_sealed_batches`, `telemetry_consumer_paused`, `telemetry_backpressure_pauses_total`,
`telemetry_consumer_lag{partition}` / `telemetry_consumer_lag_total`, `telemetry_commits_total`,
`telemetry_upload_retries_total`, `telemetry_partition_resets_total`, `telemetry_batches_discarded_total`.

With `EMF_METRICS=true` (set on ECS) the sink also prints one CloudWatch **Embedded Metric Format**
line every 10 s, so CloudWatch gets the key numbers without an agent or sidecar (see
[emf.rs](crates/sink/src/emf.rs)).

## Project layout

```
crates/
  telemetry-model/   event schema + validation (shared contract)
  simulator/         scooter fleet model, rate control, fault injection
  live-api/          second consumer group: latest state per vehicle, JSON over HTTP (axum)
  sink/
    pipeline.rs      batching, ordered commits, backpressure (Kafka-agnostic, unit-tested)
    writer.rs        Arrow → Parquet (zstd), Hive-style paths, retrying uploads
    kafka.rs         rebalance handling
    storage.rs       file:// | s3:// | memory://
    emf.rs           CloudWatch metrics as log lines (Embedded Metric Format)
    main.rs          run / replay modes, lag reporting, graceful shutdown
```

## Design decisions and trade-offs

- **At-least-once, not exactly-once.** Kafka transactions don't cover S3, so exactly-once end to end would require a transactional table format (Iceberg). Deterministic file names already remove duplicates caused by the sink itself; duplicates sent by producers are removed by `event_id` downstream.
- **Drop on revoke instead of flush on revoke.** This is simpler and always correct, at the cost of re-reading up to one batch window after a rebalance. Flushing on revoke within a deadline (with cooperative-sticky assignment) is the upgrade path.
- **Partition by event time, not arrival time.** Queries by "when it happened" are correct. The cost is that late data can add small files to old partitions; a compaction job is the usual answer.
- **Small-files trade-off.** Larger and older batches mean fewer, better files but higher latency and more memory. All three are configurable.

## AWS (infrastructure as code)

The AWS side is a CDK app in [infra/](infra/) (TypeScript, checked by **cdk-nag** on every synth). No account ID is committed: CDK takes it from the credentials it runs with.

| Building block | What it creates |
|---|---|
| [Lake](infra/lib/lake.ts) | S3 bucket: Block Public Access, ACLs disabled, SSE-S3, **TLS-only (≥1.2) bucket policy**, versioning, lifecycle rules (errors 30 d, replays 14 d, vehicles → Glacier IR at 90 d, old versions 7 d). Retained on `cdk destroy` unless `-c retainData=false` |
| [Catalog](infra/lib/catalog.ts) | Glue database `telemetry` with the tables `vehicles` (Parquet) and `errors` (JSON). **Partition projection**, so no crawler is needed |
| [Analytics](infra/lib/analytics.ts) | Athena workgroup with enforced settings, a **1 GB per-query scan limit** and managed results; the [example queries](deploy/athena/02-example-queries.sql) are saved in it |
| [SinkIdentity](infra/lib/sink-identity.ts) | Role `rt-sink`: **`s3:PutObject` on three prefixes only** (no read, list or delete). Trusted by one human role ARN and by ECS tasks of this account only (confused-deputy conditions); sessions last at most 1 hour |
| [Runtime](infra/lib/runtime.ts) | VPC (2 AZs, public subnets, **no NAT gateway**, free S3 gateway endpoint), an ECS Fargate cluster and 3 services: **Kafka** (single KRaft broker, private DNS `kafka.telemetry.internal` via Cloud Map, plus a topic-init container), **simulator**, and **sink** (task role `rt-sink`). Kafka accepts connections only from the sink and simulator security groups; nothing accepts inbound internet traffic. Logs are kept 7 days |
| [Monitoring](infra/lib/monitoring.ts) | CloudWatch **dashboard** (throughput, lag, S3 output, errors, ECS CPU/memory, alarm status, recent sink warnings) and **alarms** on consumer lag and S3 upload retries, notifying by e-mail through SNS. The address lives in SSM Parameter Store and is resolved at deploy time, so it is not in the repo or the template |
| [Compaction](infra/lib/compaction.ts) | Hourly EventBridge rule → Lambda → Athena `MERGE` into the **Iceberg** table `vehicles_compacted`. Reads the raw files, never deletes them. Alarm after two failed hours |
| [Web](infra/lib/web.ts) | **Fleet Live**: CloudFront in front of a private S3 bucket (Origin Access Control) and an HTTP API. `/api/*` goes through a **VPC link + Cloud Map** to the `live-api` Fargate task (no load balancer, so $0 idle); `/api/history/*` goes to a Lambda that runs **fixed** Athena queries (no SQL from the browser). Stage throttling, API access logs, CSP and security headers; CloudFront caches live data 1 s and history 5 min |
| [CiStack](infra/lib/ci-stack.ts) | Separate stack, deployed by hand: GitHub **OIDC provider** and the deploy role. The role trusts only jobs in this repo's `production` environment, and can only assume the CDK bootstrap roles |

### Running it on AWS

The task counts are not in the CDK template: `fleet.ps1` alone starts and stops the services, so
they cost nothing until started, and a deploy (CI included) never starts or stops a running fleet:

```powershell
./deploy/fleet.ps1 up       # Kafka first (waits for its health check), then sink + simulator
./deploy/fleet.ps1 status
./deploy/fleet.ps1 down     # simulator off, sink drains and commits on SIGTERM, then Kafka off
```

**Replay in AWS.** `fleet.ps1 replay` runs the sink's replay mode as a one-off ECS task, reusing the
sink's task definition, role, subnets and security group. It reads an exact offset range with
`assign()`, never touching the live group's offsets, and writes to `replays/<id>/` (deleted after
14 days). Athena sees the output as table `replays`, partitioned by `replay_id` (an injected
projection, so every query names its replay). Saved query **09 Replay check** compares a replay
with the live lake row by row (partition + offset + event id):

```powershell
./deploy/fleet.ps1 replay -LastMinutes 10
./deploy/fleet.ps1 replay -From 2026-12-21T21:23:00Z -To 2026-12-21T21:28:00Z -Id demo-1
```

The window must still be in Kafka: retention is 24 h, and on Fargate Kafka's storage is emptied
whenever its task restarts (see the trade-offs below).

Cost-driven trade-offs, chosen on purpose:

- **No NAT gateway** (about $35/month by itself). Tasks get public IPs only to pull images; security groups block all inbound traffic.
- **Kafka on Fargate instead of MSK** (MSK needs at least 2 brokers, about $75+/month). Kafka's storage is ephemeral, so a restart empties the topic. That's acceptable here because the lake in S3 is the durable copy. MSK or a stateful broker on EBS would be the production choice.
- **Graviton (ARM64) everywhere.** All four tasks run on ARM, about 20% cheaper per vCPU-hour than x86 on Fargate. The image is built natively on GitHub's ARM runner (`ubuntu-24.04-arm`), because building it on an x86 PC means QEMU emulation and a much slower librdkafka compile. Deploy through CI; a local `cdk deploy` still works but is slow.

```powershell
cd infra; npm ci
$env:AWS_PROFILE="rust-telemetry"
npx cdk diff; npx cdk deploy
../deploy/run-sink-s3.ps1     # run the local pipeline writing to S3 as rt-sink
```

Verified after deploy: CloudFormation drift **IN_SYNC**. As `rt-sink`, writing to an allowed prefix succeeds, while writing at the root, reading, listing and deleting are all **AccessDenied**.

### Monitoring

Metrics come from the sink as Embedded Metric Format log lines (namespace `RustTelemetry`, dimension
`Source=ecs`): `ConsumerLag`, `RowsWritten`, `FilesWritten`, `BytesWritten`, `MalformedRecords`,
`UploadRetries`, `BackpressurePaused`. Alarms treat missing data as OK, because the fleet is normally
stopped. Verified: all 7 metrics extracted from the plain `awslogs` driver, and a test alarm reached
the e-mail subscriber.

### CI/CD (GitHub Actions + OIDC)

[ci.yml](.github/workflows/ci.yml) runs on every push and pull request:

1. **Rust:** `cargo fmt --check`, `clippy -D warnings`, `cargo test`.
2. **Infra:** typecheck and `cdk synth` with cdk-nag, without any AWS credentials.
3. **Deploy** (pushes to `main` only): GitHub issues a short-lived OIDC token, AWS exchanges it for
   1-hour credentials of `github-rust-telemetry-deploy`, and `cdk deploy` builds the image, pushes
   it to ECR and updates the stack. **No AWS keys are stored in GitHub.**

Two locks protect the deploy: the AWS trust policy accepts only the `production` environment of this
repo, and the GitHub environment accepts only the `main` branch. The trust uses GitHub's **immutable
subject** (`repo:owner@<id>/name@<id>`), so a re-created repo with the same name cannot deploy. The
role ARN is a GitHub secret so it is masked in the public logs. Actions are pinned to commit SHAs.

Trade-off: the CDK bootstrap's CloudFormation execution role has administrator rights by default,
so whoever can merge to `main` can change anything in this account through CloudFormation. A real
team would add required reviewers on the environment and bootstrap with a narrower execution policy.

### Web app (Fleet Live)

```
simulator ─▶ Kafka ─┬─▶ sink ─▶ S3 (Parquet) ─▶ Athena ─▶ Lambda ──┐  /api/history/{view}
                    └─▶ live-api ─────────────────────────────────┤  /api/vehicles, /api/stats
                                                                  ▼
browser ◀─ CloudFront (+ S3 site) ◀────── API Gateway (VPC link) ◀┘
```

- **Live map** ([web/](web/), TypeScript + Leaflet): polls every 2 s. `live-api` is a second,
  independent consumer group starting at the newest offset; it keeps only the latest reading per
  vehicle (late and duplicate readings are ignored), so it needs no storage.
- **History**: four fixed queries (summary, readings by hour, status mix, hottest motors) over the
  last 7 days of partitions; each scans a few MB. Cost is bounded by the workgroup's 1 GiB limit,
  API throttling (20 req/s) and caching in CloudFront and the Lambda.
- **Backpressure** tab: the sink's state live, sampled every 2 s and kept for 10 minutes. It shows
  FLOWING or PAUSED, the waiting queue and upload slots, lag, memory, and events arriving vs written.
  Its **"Slow down storage for 2 minutes"** button lets anyone watch backpressure happen. It goes
  `POST /api/demo/slow-storage` → live-api → the sink's control API (`CONTROL_ADDR`, port 9101; the
  security group admits only live-api). For 2 minutes every upload waits 3 s and batches hold 500
  records, so the queue fills and the sink alternates between pausing and resuming. The backlog in
  Kafka climbs while memory stays bounded; afterwards the sink catches up. The demo always ends by itself, and live-api allows one every 5 minutes. A public
  button is safe here: the worst case is a pipeline that falls behind for a while, with no data lost.
- When the fleet is stopped the map shows a banner (API Gateway has no instance to route to) and the
  History tab keeps working from S3.
- Local development: `cd web; $env:API_ORIGIN="<SiteUrl>"; npm run dev` (proxies `/api` to AWS).

### Compaction (Iceberg)

The sink favours freshness: 6 partitions sealed about every 60 s make roughly 1,400 files of 80 KB per
hour, and Athena spends most of a query opening them. Once an hour, a [Lambda](infra/lambda/compaction/index.mjs)
merges each finished hour into `telemetry.vehicles_compacted`, as one or two files of about 100 MB.

- **When:** 4 hours after the hour ends, because readings can arrive about 3 hours late. Hours from the
  last 24 h are checked again for files that came even later.
- **Exactly one row per event:** `MERGE` matches on `event_id`, so a re-run adds nothing and the
  duplicates of at-least-once delivery disappear.
- **Atomic:** Iceberg readers see an hour before or after a commit, never a half-written one.
- **Verified every time:** the job compares distinct events in the raw hour with the rows in the table and
  fails (alarm by e-mail) on any difference. Saved query **10 Compaction check** shows the same per hour.
- **Raw files stay.** The job's role cannot delete anything.

## Roadmap

- [x] **AWS data lake**: S3, Glue, Athena and a least-privilege sink role, all in CDK with cdk-nag
- [x] **ECS Fargate**: Kafka, simulator and sink in AWS (task role, so credentials refresh automatically)
- [x] **Monitoring**: CloudWatch dashboard, lag and upload-retry alarms with e-mail (EMF, no agent)
- [x] **CI/CD**: GitHub Actions with fmt, clippy, tests, cdk-nag and OIDC deploys (no stored keys)
- [x] **Web app**: live map (second consumer group) and lake history (Athena), on CloudFront
- [ ] Kafka on AWS (MSK Serverless with IAM auth, or self-managed on EC2 to save cost)
- [x] **Graviton**: ARM64 images built natively in CI, about 20% cheaper on Fargate
- [x] **Backpressure, proven**: integration test with Testcontainers (real Kafka) and a throttled store, in CI
- [x] **Compaction**: hourly job merges the small files into an Apache Iceberg table
- [x] **Dependencies**: rdkafka 0.40, arrow/parquet 60, object_store 0.14
