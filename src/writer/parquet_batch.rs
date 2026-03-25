//! Build a fixed schema Parquet file from a slice of `LogRecord`.
//!
//! Schema matches README: `timestamp`, `line`, `labels_keys`, `labels_values`.

use crate::model::LogRecord;
use arrow::array::builder::{ListBuilder, StringBuilder};
use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::{Datelike, TimeZone, Timelike, Utc};
use parquet::arrow::arrow_writer::ArrowWriter;
use parquet::file::properties::WriterProperties;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::{fs, io};

static FILE_SEQ: AtomicU64 = AtomicU64::new(0);

// Build the schema from the labels in the batch
fn log_schema() -> Schema {
    Schema::new(vec![
        Field::new("timestamp", DataType::Int64, false),
        Field::new("tenant", DataType::Utf8, false),
        Field::new("job", DataType::Utf8, false),
        Field::new("line", DataType::Utf8, false),
    ])
}

/// Partition directory and file name from the first record's timestamp (UTC hour bucket).
fn parquet_path_for_batch(batch: &[LogRecord], data_root: &Path) -> PathBuf {
    let ts = batch
        .first()
        .map(|r| r.ts_nanos)
        .unwrap_or_else(|| Utc::now().timestamp_nanos_opt().unwrap_or(0));

    let secs = ts.div_euclid(1_000_000_000);
    let nsec = (ts.rem_euclid(1_000_000_000)) as u32;
    let dt = Utc.timestamp_opt(secs, nsec).single().unwrap_or_else(Utc::now);

    let y = dt.year();
    let mo = dt.month();
    let d = dt.day();
    let h = dt.hour();

    let dir = data_root
        .join(format!("{y}"))
        .join(format!("{mo:02}"))
        .join(format!("{d:02}"))
        .join(format!("{h:02}"));

    let seq = FILE_SEQ.fetch_add(1, Ordering::Relaxed);
    let stamp = dt.format("%Y-%m-%dT%H-%M-%SZ");
    dir.join(format!("hugi-{stamp}-{seq:04}.parquet"))
}

/// Write one Parquet file containing exactly `batch.len()` rows. Creates parent dirs.
pub fn write_log_batch(batch: &[LogRecord], data_root: &Path) -> io::Result<PathBuf> {
    if batch.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cannot write empty batch",
        ));
    }

    let base_schema = Arc::new(log_schema());
    let batch_fields = batch[0].labels.iter()
    .map(|(k, _)| Field::new(k, DataType::Utf8, true)).collect::<Vec<Field>>();
    let batch_schema = Schema::new(batch_fields);
    let schema = Schema::try_merge(vec![base_schema, batch_schema.into()]).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

    let mut ts_col = Vec::with_capacity(batch.len());
    let mut line_col = Vec::with_capacity(batch.len());

    let mut keys_list = ListBuilder::new(StringBuilder::new());
    let mut vals_list = ListBuilder::new(StringBuilder::new());

    for r in batch {
        ts_col.push(r.ts_nanos);
        line_col.push(r.line.clone());

        {
            let kb = keys_list.values();
            for (k, _) in &r.labels {
                kb.append_value(k);
            }
            keys_list.append(true);
        }
        {
            let vb = vals_list.values();
            for (_, v) in &r.labels {
                vb.append_value(v);
            }
            vals_list.append(true);
        }
    }

    let ts_arr = arrow::array::Int64Array::from(ts_col);
    let line_arr = arrow::array::StringArray::from(line_col);
    let keys_arr = keys_list.finish();
    let vals_arr = vals_list.finish();

    let batch_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(ts_arr) as ArrayRef,
            Arc::new(line_arr) as ArrayRef,
            Arc::new(keys_arr) as ArrayRef,
            Arc::new(vals_arr) as ArrayRef,
        ],
    )
    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

    let path = parquet_path_for_batch(batch, data_root);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    let file = fs::File::create(&path)?;
    let props = WriterProperties::builder()
        .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
        .build();

    let mut writer = ArrowWriter::try_new(file, schema, Some(props))
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;
    writer
        .write(&batch_rb)
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;
    writer
        .close()
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;

    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn writes_round_trip_minimal_batch() {
        let tmp = std::env::temp_dir().join(format!(
            "hugi-parquet-test-{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&tmp);

        let records = vec![
            LogRecord {
                ts_nanos: 1_700_000_000_000_000_000,
                line: "hello".into(),
                labels: vec![
                    ("job".into(), "api".into()),
                    ("env".into(), "dev".into()),
                ],
            },
            LogRecord {
                ts_nanos: 1_700_000_000_001_000_000,
                line: "world".into(),
                labels: vec![],
            },
        ];

        let path = write_log_batch(&records, &tmp).expect("write");
        assert!(path.exists());
        assert!(path.to_string_lossy().ends_with(".parquet"));

        let file = fs::File::open(&path).unwrap();
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        let batches: Vec<_> = reader.map(|r| r.unwrap()).collect();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 2);
    }
}
