//! Bounded in-memory queue between the HTTP ingest layer and the writer worker.
//!
//! # Design
//!
//! ```text
//! HTTP handler  ──send()──►  [flume bounded channel]  ──recv()──►  writer worker
//!   (producer)                   capacity = N                        (consumer)
//! ```
//!
//! The channel is **bounded**: if the writer falls behind and the channel fills
//! up, `send()` returns `QueueError::Full` instead of growing memory forever.
//! This is backpressure — the HTTP layer can then return a 503 to the client
//! rather than accepting work it can't process.
//!
//! The writer holds **`Vec<LogRecord>`** per `(tenant, job)` buffer until flush to Parquet.
//! A flush is forced when the **set of label keys** changes (schema shape); differing label
//! **values** for the same keys do not flush. That keeps schema materialization cheap (build
//! Arrow once per flush) but anything not yet written is **lost on crash** while it sits in
//! memory after dequeue.
//!
//! TODO: If stronger durability is required, introduce a **WAL** (append-only spool + replay)
//! before or alongside this buffer; keep `Vec<LogRecord>` as the hot path for batching.

use crate::model::LogRecord;
use crate::writer;
use hashbrown::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use thiserror::Error;

// -----------------------------------------------------------------------------
// Public types
// -----------------------------------------------------------------------------

/// Thin newtype around the flume sender so callers don't depend on flume directly.
///
/// `Clone` is cheap — flume senders are reference-counted handles to the same channel.
#[derive(Clone)]
pub struct LogSender(flume::Sender<LogRecord>);

/// Errors that can occur when sending to the queue.
#[derive(Debug, Error)]
pub enum QueueError {
    #[error("ingest queue is full (backpressure)")]
    Full,
}

// -----------------------------------------------------------------------------
// Channel constructor
// -----------------------------------------------------------------------------

/// Create a bounded ingest queue with the given capacity.
///
/// Returns a `(LogSender, Receiver)` pair. The sender goes to the HTTP layer;
/// the receiver goes to `run_writer`.
///
/// # Why bounded?
/// An unbounded queue hides backpressure — producers can outrun consumers and
/// exhaust memory silently. A bounded queue makes that visible as an error.
pub fn create(capacity: usize) -> (LogSender, flume::Receiver<LogRecord>) {
    let (tx, rx) = flume::bounded(capacity);
    (LogSender(tx), rx)
}

// -----------------------------------------------------------------------------
// LogSender impl
// -----------------------------------------------------------------------------

impl LogSender {
    /// Try to push a single `LogRecord` onto the queue without blocking.
    ///
    /// Returns `QueueError::Full` immediately if the channel is at capacity
    /// rather than blocking the async task.
    pub fn try_send(&self, record: LogRecord) -> Result<(), QueueError> {
        self.0.try_send(record).map_err(|_| QueueError::Full)
    }
}

/// Hash the sorted, deduplicated label **keys** for batching. Values are ignored so streams
/// that share the same label names (different values) can share a Parquet batch and schema.
fn fingerprint_label_keys(labels: &[(String, String)]) -> u64 {
    let mut keys: Vec<&str> = labels.iter().map(|(k, _)| k.as_str()).collect();
    keys.sort();
    keys.dedup();
    let mut h = DefaultHasher::new();
    keys.len().hash(&mut h);
    for k in keys {
        k.hash(&mut h);
    }
    h.finish()
}

// -----------------------------------------------------------------------------
// Writer worker
// -----------------------------------------------------------------------------

/// Drain the queue and process records in batches.
///
/// This is an `async fn` meant to be spawned as a monoio task in `main`.
/// It runs until the channel is closed (i.e. all senders are dropped, which
/// happens on graceful shutdown).
///
/// `batch_size` controls the maximum number of records collected before
/// handing them off to the write function. Larger batches = fewer Parquet
/// files but more latency; smaller batches = lower latency but more files.
pub async fn run_writer(rx: flume::Receiver<LogRecord>, batch_size: usize) {
    tracing::debug!(batch_size, "Writer worker started");

    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct Key {
        tenant: String,
        job: String,
    }

    /// In-memory batch before Parquet. See module-level note: no WAL yet — crash drops dequeued rows.
    #[derive(Debug)]
    struct Buffer {
        label_fingerprint: Option<u64>,
        // TODO(WAL): optional append-after-dequeue spool if we need durability beyond Vec buffering.
        records: Vec<LogRecord>,
    }

    impl Buffer {
        fn new(capacity: usize) -> Self {
            Self {
                label_fingerprint: None,
                records: Vec::with_capacity(capacity),
            }
        }
    }

    let mut buffers: HashMap<Key, Buffer> = HashMap::new();

    loop {
        // Block until at least one record arrives (or channel closes).
        match rx.recv_async().await {
            Err(_) => {
                // All senders dropped — channel is closed. Flush remaining records.
                for (_key, buf) in buffers.drain() {
                    if !buf.records.is_empty() {
                        flush_batch(&buf.records).await;
                    }
                }
                tracing::debug!("Writer worker shutting down, channel closed");
                break;
            }
            Ok(record) => {
                // Process this record plus whatever else is already queued without blocking.
                let mut pending = Vec::with_capacity(batch_size);
                pending.push(record);
                while pending.len() < batch_size {
                    match rx.try_recv() {
                        Ok(r) => pending.push(r),
                        Err(_) => break,
                    }
                }

                for mut r in pending {
                    // Sort label pairs for stable hashing and downstream column order.
                    r.labels.sort_by(|(ka, va), (kb, vb)| ka.cmp(kb).then_with(|| va.cmp(vb)));
                    let fp = fingerprint_label_keys(&r.labels);

                    let key = Key {
                        tenant: r.tenant.clone(),
                        job: r.job.clone(),
                    };

                    let buf = buffers.entry(key).or_insert_with(|| Buffer::new(batch_size));

                    if let Some(prev_fp) = buf.label_fingerprint {
                        if prev_fp != fp && !buf.records.is_empty() {
                            flush_batch(&buf.records).await;
                            buf.records.clear();
                        }
                    }
                    buf.label_fingerprint = Some(fp);
                    buf.records.push(r);
                    if buf.records.len() >= batch_size {
                        flush_batch(&buf.records).await;
                        buf.records.clear();
                    }
                }
            }
        }
    }
}

/// Root directory for Parquet output. Override with `HUGI_DATA_DIR`.
fn data_root() -> PathBuf {
    std::env::var("HUGI_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("data"))
}

/// Process one batch of records: write a Parquet file under `data/` (or `HUGI_DATA_DIR`).
async fn flush_batch(batch: &[LogRecord]) {
    let root = data_root();
    let count = batch.len();
    let first_ts = batch.first().map(|r| r.ts_nanos).unwrap_or(0);
    let last_ts = batch.last().map(|r| r.ts_nanos).unwrap_or(0);

    match writer::write_log_batch(batch, &root) {
        Ok(path) => {
            tracing::debug!(
                count,
                first_ts,
                last_ts,
                path = %path.display(),
                "Wrote Parquet batch",
            );
        }
        Err(e) => {
            tracing::error!(
                count,
                first_ts,
                last_ts,
                error = %e,
                "Failed to write Parquet batch",
            );
        }
    }
}

// -----------------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_label_keys_matches_for_different_values_same_keys() {
        let a = vec![
            ("cluster".to_string(), "k3d".to_string()),
            ("job".to_string(), "j".to_string()),
        ];
        let b = vec![
            ("cluster".to_string(), "minikube".to_string()),
            ("job".to_string(), "j".to_string()),
        ];
        assert_eq!(fingerprint_label_keys(&a), fingerprint_label_keys(&b));
    }

    #[test]
    fn fingerprint_label_keys_differs_when_key_set_differs() {
        let a = vec![
            ("cluster".to_string(), "k3d".to_string()),
            ("job".to_string(), "j".to_string()),
        ];
        let b = vec![
            ("app".to_string(), "api".to_string()),
            ("job".to_string(), "j".to_string()),
        ];
        assert_ne!(fingerprint_label_keys(&a), fingerprint_label_keys(&b));
    }

    #[test]
    fn fingerprint_label_keys_is_order_invariant() {
        let a = vec![
            ("a".to_string(), "1".to_string()),
            ("b".to_string(), "2".to_string()),
        ];
        let b = vec![
            ("b".to_string(), "2".to_string()),
            ("a".to_string(), "1".to_string()),
        ];
        assert_eq!(fingerprint_label_keys(&a), fingerprint_label_keys(&b));
    }

    fn make_record(ts_nanos: i64, line: &str) -> LogRecord {
        LogRecord {
            ts_nanos,
            tenant: "test".to_string(),
            job: "test".to_string(),
            line: line.to_string(),
            labels: vec![("job".to_string(), "test".to_string())],
        }
    }

    // -------------------------------------------------------------------------
    // create() — channel construction
    // -------------------------------------------------------------------------

    #[test]
    fn create_returns_empty_channel() {
        let (_tx, rx) = create(10);
        assert_eq!(rx.len(), 0);
    }

    #[test]
    fn create_respects_capacity() {
        // A bounded channel of capacity N should accept exactly N sends before
        // try_send reports Full.
        let capacity = 3;
        let (tx, _rx) = create(capacity);
        for i in 0..capacity {
            tx.try_send(make_record(i as i64, "line"))
                .expect("send within capacity should succeed");
        }
        // One more must fail.
        assert!(
            tx.try_send(make_record(99, "overflow")).is_err(),
            "send beyond capacity should fail"
        );
    }

    // -------------------------------------------------------------------------
    // LogSender::try_send
    // -------------------------------------------------------------------------

    #[test]
    fn try_send_succeeds_when_queue_has_space() {
        let (tx, rx) = create(10);
        let record = make_record(1_000_000, "hello");
        assert!(tx.try_send(record).is_ok());
        assert_eq!(rx.len(), 1);
    }

    #[test]
    fn try_send_returns_full_when_queue_is_at_capacity() {
        let (tx, _rx) = create(1);
        tx.try_send(make_record(1, "first")).unwrap();

        let err = tx.try_send(make_record(2, "second")).unwrap_err();
        assert!(
            matches!(err, QueueError::Full),
            "expected QueueError::Full, got {:?}",
            err
        );
    }

    #[test]
    fn try_send_preserves_record_fields() {
        let (tx, rx) = create(10);
        let record = LogRecord {
            ts_nanos: 1700000000000000000,
            tenant: "test".to_string(),
            job: "api".to_string(),
            line: "exact line".to_string(),
            labels: vec![
                ("job".to_string(), "api".to_string()),
                ("env".to_string(), "prod".to_string()),
            ],
        };
        tx.try_send(record).unwrap();
        let received = rx.try_recv().unwrap();
        assert_eq!(received.ts_nanos, 1700000000000000000_i64);
        assert_eq!(received.line, "exact line");
        assert!(received.labels.contains(&("job".to_string(), "api".to_string())));
        assert!(received.labels.contains(&("env".to_string(), "prod".to_string())));
    }

    #[test]
    fn sender_clone_shares_the_same_channel() {
        let (tx, rx) = create(10);
        let tx2 = tx.clone();

        tx.try_send(make_record(1, "from tx")).unwrap();
        tx2.try_send(make_record(2, "from tx2")).unwrap();

        // Both records must be visible on the single receiver.
        assert_eq!(rx.len(), 2);
    }

    #[test]
    fn channel_closes_when_all_senders_dropped() {
        let (tx, rx) = create(10);
        let tx2 = tx.clone();

        drop(tx);
        drop(tx2);

        // recv on a closed, empty channel returns an error immediately.
        assert!(rx.try_recv().is_err(), "expected closed channel error");
    }

    // -------------------------------------------------------------------------
    // run_writer — async writer loop
    // -------------------------------------------------------------------------

    #[monoio::test]
    async fn writer_drains_all_records_before_shutdown() {
        let (tx, rx) = create(100);

        for i in 0..10 {
            tx.try_send(make_record(i, "line")).unwrap();
        }

        // Drop the sender to signal shutdown to the writer.
        drop(tx);

        // run_writer must return cleanly after draining all records.
        run_writer(rx, 5).await;
        // If we reach here without hanging, the test passes.
    }

    #[monoio::test]
    async fn writer_exits_immediately_on_empty_closed_channel() {
        let (tx, rx) = create(10);
        drop(tx); // close immediately with nothing queued
        run_writer(rx, 10).await;
        // Must not block.
    }

    #[monoio::test]
    async fn writer_processes_records_in_batches() {
        // Send exactly batch_size * 2 records and verify the writer processes
        // them all without hanging.
        let batch_size = 4;
        let (tx, rx) = create(100);

        for i in 0..(batch_size * 2) {
            tx.try_send(make_record(i as i64, "line")).unwrap();
        }
        drop(tx);

        run_writer(rx, batch_size).await;
    }
}
