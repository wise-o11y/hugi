//! Parquet output: `LogRecord` batches → Arrow `RecordBatch` → Parquet files.

mod parquet_batch;

pub use parquet_batch::write_log_batch;
