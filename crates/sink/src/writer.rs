//! Turns a sealed batch into objects and uploads them.
//!
//! Layout (Hive-style partitions, which Athena/Glue/DuckDB/Spark understand natively):
//!   <prefix>/vehicles/dt=YYYY-MM-DD/hour=HH/<source>-p<partition>-<firstOffset>-<lastOffset>.parquet
//!   <prefix>/errors/dt=YYYY-MM-DD/<source>-p<partition>-<firstOffset>-<lastOffset>.jsonl
//!
//! dt/hour come from EVENT time, so late events land in the hour they happened.
//! File names come from the source tag + Kafka offset range, so re-processing the same range after
//! a crash overwrites the same object instead of creating a duplicate file, while two different Kafka
//! clusters (e.g. local and ECS, whose offsets both start at 0) can never overwrite each other.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use arrow_array::{
    ArrayRef, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use chrono::{DateTime, Utc};
use metrics::counter;
use object_store::{path::Path, ObjectStore, ObjectStoreExt, PutPayload};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use tracing::warn;

use crate::batch::{Row, SealedBatch};

const MAX_ATTEMPTS: u32 = 6;

#[derive(Debug, Default, Clone)]
pub struct FlushStats {
    pub files: usize,
    pub bytes: usize,
    pub rows: usize,
    pub errors: usize,
}

pub struct Object {
    pub path: Path,
    pub bytes: Vec<u8>,
}

pub fn schema() -> SchemaRef {
    let ts = || DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()));
    Arc::new(Schema::new(vec![
        Field::new("event_id", DataType::Utf8, false),
        Field::new("vehicle_id", DataType::Utf8, false),
        Field::new("event_time", ts(), false),
        Field::new("lat", DataType::Float64, false),
        Field::new("lon", DataType::Float64, false),
        Field::new("speed_kmh", DataType::Float32, false),
        Field::new("battery_pct", DataType::Float32, false),
        Field::new("motor_temp_c", DataType::Float32, false),
        Field::new("odometer_km", DataType::Float64, false),
        Field::new("status", DataType::Utf8, false),
        Field::new("schema_version", DataType::Int32, false),
        Field::new("kafka_partition", DataType::Int32, false),
        Field::new("kafka_offset", DataType::Int64, false),
        Field::new("kafka_time", ts(), true),
        Field::new("ingest_time", ts(), false),
    ]))
}

/// Encode + upload. Upload failures are retried with backoff; if they still fail the error is
/// returned and the caller must NOT commit (the process restarts and re-reads the range).
pub async fn flush(
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    source: Arc<str>,
    batch: SealedBatch,
) -> Result<FlushStats> {
    let mut stats = FlushStats {
        rows: batch.rows.len(),
        errors: batch.errors.len(),
        ..Default::default()
    };
    let ingest_ms = now_ms();
    // Parquet encoding is CPU-bound: keep it off the async worker threads.
    let objects = tokio::task::spawn_blocking(move || encode(&prefix, &source, &batch, ingest_ms))
        .await
        .context("encoder task panicked")??;
    for obj in objects {
        stats.files += 1;
        stats.bytes += obj.bytes.len();
        put_with_retry(store.as_ref(), &obj.path, obj.bytes).await?;
    }
    Ok(stats)
}

pub fn encode(prefix: &Path, source: &str, b: &SealedBatch, ingest_ms: i64) -> Result<Vec<Object>> {
    let stem = format!(
        "{source}-p{:03}-{:020}-{:020}",
        b.partition, b.first_offset, b.last_offset
    );
    let mut out = Vec::new();

    let mut by_hour: BTreeMap<(String, String), Vec<&Row>> = BTreeMap::new();
    for r in &b.rows {
        let t = utc(r.ev.ts_ms);
        by_hour
            .entry((t.format("%Y-%m-%d").to_string(), t.format("%H").to_string()))
            .or_default()
            .push(r);
    }
    for ((day, hour), rows) in by_hour {
        let batch = to_record_batch(&rows, b.partition, ingest_ms)?;
        out.push(Object {
            path: prefix
                .clone()
                .join("vehicles")
                .join(format!("dt={day}"))
                .join(format!("hour={hour}"))
                .join(format!("{stem}.parquet")),
            bytes: to_parquet(&batch)?,
        });
    }

    let mut errors_by_day: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    for e in &b.errors {
        let day = utc(e.kafka_ts_ms.unwrap_or(ingest_ms)).format("%Y-%m-%d").to_string();
        let line = serde_json::json!({
            "kafka_partition": b.partition,
            "kafka_offset": e.offset,
            "kafka_time_ms": e.kafka_ts_ms,
            "key": e.key,
            "error": e.error,
            "raw": e.raw,
            "ingest_time_ms": ingest_ms,
        });
        let buf = errors_by_day.entry(day).or_default();
        serde_json::to_writer(&mut *buf, &line)?;
        buf.push(b'\n');
    }
    for (day, bytes) in errors_by_day {
        out.push(Object {
            path: prefix
                .clone()
                .join("errors")
                .join(format!("dt={day}"))
                .join(format!("{stem}.jsonl")),
            bytes,
        });
    }
    Ok(out)
}

fn to_record_batch(rows: &[&Row], partition: i32, ingest_ms: i64) -> Result<RecordBatch> {
    let n = rows.len();
    let ts = |v: Vec<Option<i64>>| TimestampMillisecondArray::from(v).with_timezone("UTC");
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.ev.event_id.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.ev.vehicle_id.as_str()),
        )),
        Arc::new(ts(rows.iter().map(|r| Some(r.ev.ts_ms)).collect())),
        Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.ev.lat))),
        Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.ev.lon))),
        Arc::new(Float32Array::from_iter_values(rows.iter().map(|r| r.ev.speed_kmh))),
        Arc::new(Float32Array::from_iter_values(rows.iter().map(|r| r.ev.battery_pct))),
        Arc::new(Float32Array::from_iter_values(rows.iter().map(|r| r.ev.motor_temp_c))),
        Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.ev.odometer_km))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.ev.status.as_str()))),
        Arc::new(Int32Array::from_iter_values(
            rows.iter().map(|r| i32::from(r.ev.schema_version)),
        )),
        Arc::new(Int32Array::from(vec![partition; n])),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.offset))),
        Arc::new(ts(rows.iter().map(|r| r.kafka_ts_ms).collect())),
        Arc::new(ts(vec![Some(ingest_ms); n])),
    ];
    Ok(RecordBatch::try_new(schema(), cols)?)
}

fn to_parquet(batch: &RecordBatch) -> Result<Vec<u8>> {
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .build();
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))?;
    w.write(batch)?;
    w.close()?;
    Ok(buf)
}

async fn put_with_retry(store: &dyn ObjectStore, path: &Path, bytes: Vec<u8>) -> Result<()> {
    let payload = PutPayload::from(bytes); // cheap to clone: reference-counted buffer
    let mut delay = Duration::from_millis(200);
    let mut attempt = 1;
    loop {
        match store.put(path, payload.clone()).await {
            Ok(_) => return Ok(()),
            Err(e) if attempt < MAX_ATTEMPTS => {
                counter!("telemetry_upload_retries_total").increment(1);
                warn!(%path, attempt, error = %e, "upload failed, retrying");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(10));
                attempt += 1;
            }
            Err(e) => return Err(e).with_context(|| format!("uploading {path} failed after {attempt} attempts")),
        }
    }
}

fn utc(ms: i64) -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp_millis(ms).unwrap_or_default()
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::ErrorRow;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use telemetry_model::{VehicleStatus, VehicleTelemetry, SCHEMA_VERSION};

    pub fn row(offset: i64, ts_ms: i64) -> Row {
        Row {
            ev: VehicleTelemetry {
                schema_version: SCHEMA_VERSION,
                event_id: format!("e{offset}"),
                vehicle_id: "scooter-0001".into(),
                ts_ms,
                lat: 44.4,
                lon: 26.1,
                speed_kmh: 10.0,
                battery_pct: 50.0,
                motor_temp_c: 30.0,
                odometer_km: 1.0,
                status: VehicleStatus::Riding,
            },
            offset,
            kafka_ts_ms: Some(ts_ms),
        }
    }

    #[test]
    fn splits_by_event_hour_and_names_files_by_offset_range() {
        let h14 = 1_766_239_200_000; // 2025-12-20T14:00:00Z
        let batch = SealedBatch {
            partition: 3,
            epoch: 1,
            seq: 1,
            first_offset: 100,
            last_offset: 103,
            rows: vec![row(100, h14 + 1), row(101, h14 - 1), row(102, h14 + 2)], // 101 is late
            errors: vec![ErrorRow {
                offset: 103,
                kafka_ts_ms: Some(h14),
                key: None,
                error: "invalid json".into(),
                raw: "{".into(),
            }],
        };
        let objs = encode(&Path::from("lake"), "test", &batch, h14).unwrap();
        let paths: Vec<String> = objs.iter().map(|o| o.path.to_string()).collect();
        let stem = "test-p003-00000000000000000100-00000000000000000103";
        assert_eq!(
            paths,
            vec![
                format!("lake/vehicles/dt=2025-12-20/hour=13/{stem}.parquet"),
                format!("lake/vehicles/dt=2025-12-20/hour=14/{stem}.parquet"),
                format!("lake/errors/dt=2025-12-20/{stem}.jsonl"),
            ]
        );
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(objs[1].bytes.clone()))
            .unwrap()
            .build()
            .unwrap();
        let rows: usize = reader.map(|b| b.unwrap().num_rows()).sum();
        assert_eq!(rows, 2);
    }
}
