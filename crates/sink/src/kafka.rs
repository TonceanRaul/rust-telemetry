//! Kafka consumer context: reacts to consumer-group rebalances.
//!
//! On revoke we drop all un-committed state for the lost partitions *synchronously, inside the
//! callback*, before Kafka hands them to another consumer. Those records were never committed, so
//! the new owner re-reads them: at-least-once is preserved without flushing during the rebalance.
//! (Trade-off: a little re-work after each rebalance. Flush-on-revoke with a deadline is the
//! upgrade path if rebalances become frequent.)

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext, Rebalance};
use rdkafka::{ClientContext, TopicPartitionList};
use tracing::{info, warn};

use crate::pipeline::SharedPartitions;

pub struct SinkContext {
    pub parts: SharedPartitions,
    /// Whether we are currently applying backpressure; newly assigned partitions start paused too.
    pub paused: Arc<AtomicBool>,
}

impl ClientContext for SinkContext {}

impl ConsumerContext for SinkContext {
    fn pre_rebalance(&self, _consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        match rebalance {
            Rebalance::Revoke(tpl) => {
                let mut parts = self.parts.lock().expect("partition map poisoned");
                let dropped: usize = tpl
                    .elements()
                    .iter()
                    .filter_map(|e| parts.remove(&e.partition()))
                    .map(|st| st.unflushed_records())
                    .sum();
                info!(partitions = ?ids(tpl), dropped_unflushed = dropped, "partitions revoked");
            }
            Rebalance::Assign(_) => {}
            Rebalance::Error(e) => warn!(error = %e, "rebalance error"),
        }
    }

    fn post_rebalance(&self, consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if let Rebalance::Assign(tpl) = rebalance {
            info!(partitions = ?ids(tpl), "partitions assigned");
            if self.paused.load(Ordering::SeqCst) {
                if let Err(e) = consumer.pause(tpl) {
                    warn!(error = %e, "could not pause newly assigned partitions");
                }
            }
        }
    }
}

fn ids(tpl: &TopicPartitionList) -> Vec<i32> {
    tpl.elements().iter().map(|e| e.partition()).collect()
}
