//! In-memory batch types. A batch always covers a contiguous offset range of ONE Kafka partition,
//! which is what lets us name output files after that range and commit it as a unit.

use std::time::Instant;

use telemetry_model::VehicleTelemetry;

/// A valid event plus where it came from in Kafka (kept in the output for lineage and dedup).
#[derive(Debug)]
pub struct Row {
    pub ev: VehicleTelemetry,
    pub offset: i64,
    pub kafka_ts_ms: Option<i64>,
}

/// A message we could not accept. Stored, never dropped: losing it silently would break
/// at-least-once, and blocking on it would stall the partition ("poison pill").
#[derive(Debug)]
pub struct ErrorRow {
    pub offset: i64,
    pub kafka_ts_ms: Option<i64>,
    pub key: Option<String>,
    pub error: String,
    pub raw: String,
}

/// The batch currently being filled for a partition.
#[derive(Debug)]
pub struct OpenBatch {
    pub first_offset: i64,
    pub last_offset: i64,
    pub rows: Vec<Row>,
    pub errors: Vec<ErrorRow>,
    /// Approximate size: sum of raw payload sizes.
    pub bytes: usize,
    pub opened_at: Instant,
}

impl OpenBatch {
    pub fn new(first_offset: i64) -> Self {
        Self {
            first_offset,
            last_offset: first_offset,
            rows: Vec::new(),
            errors: Vec::new(),
            bytes: 0,
            opened_at: Instant::now(),
        }
    }

    pub fn len(&self) -> usize {
        self.rows.len() + self.errors.len()
    }
}

/// A closed batch waiting for (or undergoing) upload.
#[derive(Debug)]
pub struct SealedBatch {
    pub partition: i32,
    /// Assignment generation of the partition when the batch was sealed; stale batches are discarded.
    pub epoch: u64,
    pub seq: u64,
    pub first_offset: i64,
    pub last_offset: i64,
    pub rows: Vec<Row>,
    pub errors: Vec<ErrorRow>,
}
