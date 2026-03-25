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
//! The writer currently just logs batches. Parquet writing will replace that.

use crate::model::LogRecord;
use crate::writer;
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
    tracing::info!(batch_size, "Writer worker started");

    let mut batch: Vec<LogRecord> = Vec::with_capacity(batch_size);

    loop {
        // Block until at least one record arrives (or channel closes).
        match rx.recv_async().await {
            Err(_) => {
                // All senders dropped — channel is closed. Flush remaining records.
                if !batch.is_empty() {
                    flush_batch(&batch).await;
                }
                tracing::info!("Writer worker shutting down, channel closed");
                break;
            }
            Ok(record) => {
                batch.push(record);

                // Drain whatever else is already queued without blocking.
                // `try_recv` returns immediately — no await needed.
                while batch.len() < batch_size {
                    match rx.try_recv() {
                        Ok(r) => batch.push(r),
                        Err(_) => break, // nothing more queued right now
                    }
                }

                if batch.len() >= batch_size {
                    flush_batch(&batch).await;
                    batch.clear();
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
            tracing::info!(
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
