//! The batching / upload / commit state machine. Kafka-agnostic, so it is unit-testable.
//!
//! Flow per partition:   open batch --(full or old)--> sealed queue --(upload slot)--> in flight
//!                                                                               |
//!   commit offset  <--  all earlier batches of this partition done  <-----------+
//!
//! Guarantees
//! * At-least-once: an offset is committed only after every batch at or below it is durably written.
//!   Uploads may finish out of order; commits never jump past an unfinished batch.
//! * Bounded memory: at most `max_inflight` uploads and `max_sealed` waiting batches. When the
//!   sealed queue is full the caller pauses Kafka partitions (backpressure) instead of buffering.
//! * Rebalance/rewind safety: each partition assignment has an epoch. Work from an older epoch is
//!   discarded and never committed; the new owner re-reads from the last committed offset.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use metrics::{counter, gauge, histogram};
use object_store::{path::Path, ObjectStore};
use telemetry_model::VehicleTelemetry;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::batch::{ErrorRow, OpenBatch, Row, SealedBatch};
use crate::writer::{self, FlushStats};

const MAX_RAW_ERROR_BYTES: usize = 4096;

#[derive(Debug, Clone)]
pub struct Limits {
    pub max_records: usize,
    pub max_bytes: usize,
    pub max_age: Duration,
    pub max_inflight: usize,
    pub max_sealed: usize,
}

#[derive(Debug)]
struct Pending {
    seq: u64,
    next_offset: i64,
    done: bool,
}

#[derive(Debug)]
pub struct PartitionState {
    epoch: u64,
    next_expected: i64,
    open: Option<OpenBatch>,
    /// Sealed batches of this partition (waiting or uploading), in offset order.
    pending: VecDeque<Pending>,
}

impl PartitionState {
    fn new(epoch: u64, first_offset: i64) -> Self {
        Self {
            epoch,
            next_expected: first_offset,
            open: None,
            pending: VecDeque::new(),
        }
    }

    pub fn unflushed_records(&self) -> usize {
        self.open.as_ref().map_or(0, OpenBatch::len)
    }
}

/// Shared with the Kafka rebalance callback, which removes revoked partitions synchronously.
pub type SharedPartitions = Arc<Mutex<HashMap<i32, PartitionState>>>;

#[derive(Debug)]
pub struct Completion {
    partition: i32,
    epoch: u64,
    seq: u64,
    result: anyhow::Result<FlushStats>,
}

#[derive(Debug, Default)]
pub struct Stats {
    pub records: u64,
    pub malformed: u64,
    pub files: u64,
    pub bytes: u64,
    pub discarded_batches: u64,
}

pub struct Pipeline {
    parts: SharedPartitions,
    limits: Limits,
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    /// Tag of this Kafka source, part of every file name (see writer.rs).
    source: Arc<str>,
    sealed: VecDeque<SealedBatch>,
    inflight: usize,
    next_seq: u64,
    next_epoch: u64,
    done_tx: mpsc::UnboundedSender<Completion>,
    pub stats: Stats,
}

impl Pipeline {
    pub fn new(
        parts: SharedPartitions,
        limits: Limits,
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        source: &str,
    ) -> (Self, mpsc::UnboundedReceiver<Completion>) {
        let (done_tx, done_rx) = mpsc::unbounded_channel();
        let p = Self {
            parts,
            limits,
            store,
            prefix,
            source: Arc::from(source),
            sealed: VecDeque::new(),
            inflight: 0,
            next_seq: 0,
            next_epoch: 0,
            done_tx,
            stats: Stats::default(),
        };
        (p, done_rx)
    }

    pub fn on_message(
        &mut self,
        partition: i32,
        offset: i64,
        kafka_ts_ms: Option<i64>,
        key: Option<&[u8]>,
        payload: Option<&[u8]>,
    ) {
        let parsed = parse(payload, writer::now_ms());
        let mut parts = self.parts.lock().expect("partition map poisoned");
        let st = match parts.entry(partition) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(v) => {
                self.next_epoch += 1;
                v.insert(PartitionState::new(self.next_epoch, offset))
            }
        };
        if offset < st.next_expected {
            // We were moved back (e.g. reassigned after a rebalance we observed late). Everything
            // not yet committed for this partition is unreliable: start a fresh epoch.
            warn!(
                partition,
                offset,
                expected = st.next_expected,
                "offset rewind; discarding uncommitted state"
            );
            counter!("telemetry_partition_resets_total").increment(1);
            self.next_epoch += 1;
            *st = PartitionState::new(self.next_epoch, offset);
        }
        st.next_expected = offset + 1;

        let b = st.open.get_or_insert_with(|| OpenBatch::new(offset));
        b.last_offset = offset;
        b.bytes += payload.map_or(0, <[u8]>::len);
        match parsed {
            Ok(ev) => {
                self.stats.records += 1;
                counter!("telemetry_records_total", "result" => "ok").increment(1);
                b.rows.push(Row {
                    ev,
                    offset,
                    kafka_ts_ms,
                });
            }
            Err(error) => {
                self.stats.malformed += 1;
                counter!("telemetry_records_total", "result" => "malformed").increment(1);
                b.errors.push(ErrorRow {
                    offset,
                    kafka_ts_ms,
                    key: key.map(|k| String::from_utf8_lossy(k).into_owned()),
                    error,
                    raw: lossy_truncated(payload.unwrap_or_default()),
                });
            }
        }
        if b.len() >= self.limits.max_records || b.bytes >= self.limits.max_bytes {
            seal(partition, st, &mut self.next_seq, &mut self.sealed, "size");
        }
    }

    /// Seal batches that have been open longer than `max_age` (bounds end-to-end latency).
    pub fn seal_expired(&mut self) {
        let max_age = self.limits.max_age;
        let mut parts = self.parts.lock().expect("partition map poisoned");
        for (p, st) in parts.iter_mut() {
            if st.open.as_ref().is_some_and(|b| b.opened_at.elapsed() >= max_age) {
                seal(*p, st, &mut self.next_seq, &mut self.sealed, "age");
            }
        }
    }

    pub fn seal_all(&mut self) {
        let mut parts = self.parts.lock().expect("partition map poisoned");
        for (p, st) in parts.iter_mut() {
            seal(*p, st, &mut self.next_seq, &mut self.sealed, "drain");
        }
    }

    /// Start uploads while there are free slots. Must be called after every state change.
    pub fn dispatch(&mut self) {
        while self.inflight < self.limits.max_inflight {
            let Some(batch) = self.sealed.pop_front() else { break };
            let current = self
                .parts
                .lock()
                .expect("partition map poisoned")
                .get(&batch.partition)
                .is_some_and(|s| s.epoch == batch.epoch);
            if !current {
                self.stats.discarded_batches += 1;
                counter!("telemetry_batches_discarded_total").increment(1);
                debug!(
                    partition = batch.partition,
                    seq = batch.seq,
                    "dropping batch from a revoked/reset partition"
                );
                continue;
            }
            self.inflight += 1;
            let (store, prefix, source, tx) = (
                self.store.clone(),
                self.prefix.clone(),
                self.source.clone(),
                self.done_tx.clone(),
            );
            tokio::spawn(async move {
                let (partition, epoch, seq) = (batch.partition, batch.epoch, batch.seq);
                let started = Instant::now();
                let result = writer::flush(store, prefix, source, batch).await;
                histogram!("telemetry_flush_seconds").record(started.elapsed().as_secs_f64());
                let _ = tx.send(Completion {
                    partition,
                    epoch,
                    seq,
                    result,
                });
            });
        }
        gauge!("telemetry_inflight_uploads").set(self.inflight as f64);
        gauge!("telemetry_sealed_batches").set(self.sealed.len() as f64);
    }

    /// Record a finished upload. Returns the offsets that are now safe to commit, as
    /// (partition, next offset to read). Errors are fatal: the caller must stop WITHOUT committing.
    pub fn on_completion(&mut self, c: Completion) -> anyhow::Result<Vec<(i32, i64)>> {
        self.inflight -= 1;
        let stats = c
            .result
            .with_context(|| format!("writing batch {} of partition {} failed", c.seq, c.partition))?;
        self.stats.files += stats.files as u64;
        self.stats.bytes += stats.bytes as u64;
        counter!("telemetry_files_written_total").increment(stats.files as u64);
        counter!("telemetry_bytes_written_total").increment(stats.bytes as u64);
        counter!("telemetry_rows_written_total", "kind" => "valid").increment(stats.rows as u64);
        counter!("telemetry_rows_written_total", "kind" => "error").increment(stats.errors as u64);
        counter!("telemetry_batches_flushed_total").increment(1);

        let mut parts = self.parts.lock().expect("partition map poisoned");
        let Some(st) = parts.get_mut(&c.partition).filter(|s| s.epoch == c.epoch) else {
            debug!(
                partition = c.partition,
                seq = c.seq,
                "upload finished for a partition we no longer own"
            );
            return Ok(Vec::new());
        };
        if let Some(p) = st.pending.iter_mut().find(|p| p.seq == c.seq) {
            p.done = true;
        }
        let mut commit = None;
        while st.pending.front().is_some_and(|p| p.done) {
            commit = st.pending.pop_front().map(|p| p.next_offset);
        }
        Ok(commit.map(|o| vec![(c.partition, o)]).unwrap_or_default())
    }

    /// Changes the batch size for records that arrive from now on (slow-storage demo).
    pub fn set_max_records(&mut self, max_records: usize) {
        self.limits.max_records = max_records.max(1);
    }

    /// True when the sealed queue is full: the caller should pause consumption.
    pub fn should_pause(&self) -> bool {
        self.sealed.len() >= self.limits.max_sealed
    }

    pub fn is_drained(&self) -> bool {
        self.sealed.is_empty() && self.inflight == 0
    }

    pub fn log_stats(&self) {
        info!(
            records = self.stats.records,
            malformed = self.stats.malformed,
            files = self.stats.files,
            mib_written = format!("{:.1}", self.stats.bytes as f64 / 1_048_576.0),
            inflight = self.inflight,
            sealed_waiting = self.sealed.len(),
            discarded_batches = self.stats.discarded_batches,
            "progress"
        );
    }
}

fn seal(
    partition: i32,
    st: &mut PartitionState,
    next_seq: &mut u64,
    sealed: &mut VecDeque<SealedBatch>,
    reason: &'static str,
) {
    let Some(b) = st.open.take() else { return };
    *next_seq += 1;
    st.pending.push_back(Pending {
        seq: *next_seq,
        next_offset: b.last_offset + 1,
        done: false,
    });
    counter!("telemetry_batches_sealed_total", "reason" => reason).increment(1);
    sealed.push_back(SealedBatch {
        partition,
        epoch: st.epoch,
        seq: *next_seq,
        first_offset: b.first_offset,
        last_offset: b.last_offset,
        rows: b.rows,
        errors: b.errors,
    });
}

fn parse(payload: Option<&[u8]>, now_ms: i64) -> Result<VehicleTelemetry, String> {
    let p = payload.ok_or_else(|| "empty payload (tombstone)".to_string())?;
    let ev: VehicleTelemetry = serde_json::from_slice(p).map_err(|e| format!("invalid json: {e}"))?;
    ev.validate(now_ms)?;
    Ok(ev)
}

fn lossy_truncated(b: &[u8]) -> String {
    String::from_utf8_lossy(&b[..b.len().min(MAX_RAW_ERROR_BYTES)]).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use telemetry_model::{VehicleStatus, SCHEMA_VERSION};

    fn limits(max_records: usize) -> Limits {
        Limits {
            max_records,
            max_bytes: usize::MAX,
            max_age: Duration::from_secs(3600),
            max_inflight: 8,
            max_sealed: 2,
        }
    }

    fn payload(i: i64) -> Vec<u8> {
        serde_json::to_vec(&VehicleTelemetry {
            schema_version: SCHEMA_VERSION,
            event_id: format!("e{i}"),
            vehicle_id: "scooter-0001".into(),
            ts_ms: writer::now_ms(),
            lat: 44.4,
            lon: 26.1,
            speed_kmh: 10.0,
            battery_pct: 50.0,
            motor_temp_c: 30.0,
            odometer_km: 1.0,
            status: VehicleStatus::Idle,
        })
        .unwrap()
    }

    fn pipeline(max_records: usize) -> (Pipeline, mpsc::UnboundedReceiver<Completion>, SharedPartitions) {
        let parts = SharedPartitions::default();
        let (p, rx) = Pipeline::new(
            parts.clone(),
            limits(max_records),
            Arc::new(InMemory::new()),
            Path::default(),
            "test",
        );
        (p, rx, parts)
    }

    fn ok(partition: i32, epoch: u64, seq: u64) -> Completion {
        Completion {
            partition,
            epoch,
            seq,
            result: Ok(FlushStats::default()),
        }
    }

    #[test]
    fn commits_never_skip_an_unfinished_batch() {
        let (mut p, _rx, _) = pipeline(2);
        for off in 0..6 {
            p.on_message(0, off, None, None, Some(&payload(off)));
        }
        assert_eq!(p.sealed.len(), 3); // offsets 0-1, 2-3, 4-5 → seq 1, 2, 3
        assert!(p.should_pause(), "3 sealed >= max_sealed 2 → backpressure");
        p.inflight = 3; // pretend all three are uploading

        assert_eq!(p.on_completion(ok(0, 1, 3)).unwrap(), vec![]); // last finished first
        assert_eq!(p.on_completion(ok(0, 1, 1)).unwrap(), vec![(0, 2)]); // only batch 1 is contiguous
        assert_eq!(p.on_completion(ok(0, 1, 2)).unwrap(), vec![(0, 6)]); // now everything
    }

    #[test]
    fn revoked_partition_work_is_never_committed() {
        let (mut p, _rx, parts) = pipeline(2);
        p.on_message(0, 0, None, None, Some(&payload(0)));
        p.on_message(0, 1, None, None, Some(&payload(1)));
        p.inflight = 1;
        parts.lock().unwrap().remove(&0); // what the rebalance callback does on revoke
        assert_eq!(p.on_completion(ok(0, 1, 1)).unwrap(), vec![]);
    }

    #[test]
    fn rewind_starts_a_new_epoch() {
        let (mut p, _rx, _) = pipeline(2);
        p.on_message(0, 10, None, None, Some(&payload(10)));
        p.on_message(0, 11, None, None, Some(&payload(11))); // sealed (epoch 1)
        p.on_message(0, 10, None, None, Some(&payload(10))); // rewind → epoch 2
        p.inflight = 1;
        assert_eq!(
            p.on_completion(ok(0, 1, 1)).unwrap(),
            vec![],
            "old epoch must not commit"
        );
    }

    #[test]
    fn malformed_records_go_to_errors_not_dropped() {
        let (mut p, _rx, _) = pipeline(3);
        p.on_message(0, 0, None, None, Some(b"{not json"));
        p.on_message(0, 1, None, None, None);
        p.on_message(0, 2, None, None, Some(&payload(2)));
        let b = p.sealed.pop_front().unwrap();
        assert_eq!((b.rows.len(), b.errors.len()), (1, 2));
        assert_eq!((b.first_offset, b.last_offset), (0, 2));
    }

    #[tokio::test]
    async fn end_to_end_upload_then_commit() {
        let (mut p, mut rx, _) = pipeline(5);
        for off in 0..5 {
            p.on_message(2, off, Some(writer::now_ms()), None, Some(&payload(off)));
        }
        p.dispatch();
        let commits = p.on_completion(rx.recv().await.unwrap()).unwrap();
        assert_eq!(commits, vec![(2, 5)]);
        assert!(p.is_drained());
        assert_eq!(p.stats.files, 1);
    }
}
