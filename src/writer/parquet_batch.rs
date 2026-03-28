//! Build a Parquet file from a slice of `LogRecord`.
//!
//! Schema: fixed prefix `timestamp`, `tenant`, `job` (ordering / partition keys), then one
//! nullable UTF-8 column per distinct label key in the batch (excluding `tenant` and `job`,
//! which are already first-class fields), then `line`. No list-encoded labels.

use crate::model::LogRecord;
use arrow::array::builder::StringBuilder;
use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::{Datelike, TimeZone, Timelike, Utc};
use hashbrown::HashSet;
use parquet::arrow::arrow_writer::ArrowWriter;
use parquet::file::properties::WriterProperties;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use std::{fs, io};

static FILE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Reserved label keys that map to first-class columns (ordering columns after `timestamp`).
const ORDERING_LABEL_KEYS: [&str; 2] = ["tenant", "job"];

fn base_schema_prefix() -> Schema {
    Schema::new(vec![
        Field::new("timestamp", DataType::Int64, false),
        Field::new("tenant", DataType::Utf8, false),
        Field::new("job", DataType::Utf8, false),
    ])
}

fn line_field() -> Field {
    Field::new("line", DataType::Utf8, false)
}

/// Arrow-safe column name for a Loki label key (keep readable, avoid empty names).
fn label_to_column_name(key: &str) -> String {
    if key.is_empty() {
        return "label_empty".to_string();
    }
    let mut s: String = key
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if s
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_digit())
    {
        s.insert(0, 'k');
    }
    s
}

/// Distinct label keys in this batch, excluding those represented by `tenant` / `job` columns.
fn indexed_label_keys(batch: &[LogRecord]) -> Vec<String> {
    let mut seen = HashSet::new();
    for r in batch {
        for (k, _) in &r.labels {
            if ORDERING_LABEL_KEYS.iter().any(|&reserved| reserved == k) {
                continue;
            }
            seen.insert(k.clone());
        }
    }
    let mut keys: Vec<String> = seen.into_iter().collect();
    keys.sort();
    keys
}

fn schema_for_labels(label_keys: &[String]) -> Schema {
    let fields: Vec<Field> = label_keys
        .iter()
        .map(|k| Field::new(label_to_column_name(k), DataType::Utf8, true))
        .collect();
    Schema::new(fields)
}

fn build_merged_schema(label_keys: &[String]) -> io::Result<Arc<Schema>> {
    let merged = Schema::try_merge([
        base_schema_prefix(),
        schema_for_labels(label_keys),
        Schema::new(vec![line_field()]),
    ])
    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    Ok(Arc::new(merged))
}

fn label_lookup<'a>(labels: &'a [(String, String)], key: &str) -> Option<&'a str> {
    labels
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
}

fn sanitize_path_component(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            '/' | '\\' | '\0' => '_',
            _ => c,
        })
        .collect()
}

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

    let tenant = batch
        .first()
        .map(|r| sanitize_path_component(&r.tenant))
        .unwrap_or_else(|| "unknown-tenant".to_string());
    let job = batch
        .first()
        .map(|r| sanitize_path_component(&r.job))
        .unwrap_or_else(|| "unknown-job".to_string());

    let dir = data_root
        .join(tenant)
        .join(job)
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
    let count = batch.len();
    let first_ts = batch.first().map(|r| r.ts_nanos).unwrap_or(0);
    let last_ts = batch.last().map(|r| r.ts_nanos).unwrap_or(0);

    let label_keys = indexed_label_keys(batch);
    let schema = build_merged_schema(&label_keys)?;

    let mut ts_col = Vec::with_capacity(batch.len());
    let mut tenant_col = Vec::with_capacity(batch.len());
    let mut job_col = Vec::with_capacity(batch.len());
    let mut line_col = Vec::with_capacity(batch.len());

    let mut label_builders: Vec<StringBuilder> = label_keys
        .iter()
        .map(|_| StringBuilder::with_capacity(batch.len(), batch.len() * 8))
        .collect();

    for r in batch {
        ts_col.push(r.ts_nanos);
        tenant_col.push(r.tenant.clone());
        job_col.push(r.job.clone());
        line_col.push(r.line.clone());

        for (builder, key) in label_builders.iter_mut().zip(&label_keys) {
            match label_lookup(&r.labels, key) {
                Some(v) => builder.append_value(v),
                None => builder.append_null(),
            }
        }
    }

    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(arrow::array::Int64Array::from(ts_col)) as ArrayRef,
        Arc::new(arrow::array::StringArray::from(tenant_col)) as ArrayRef,
        Arc::new(arrow::array::StringArray::from(job_col)) as ArrayRef,
    ];

    for mut b in label_builders {
        columns.push(Arc::new(b.finish()) as ArrayRef);
    }

    columns.push(Arc::new(arrow::array::StringArray::from(line_col)) as ArrayRef);

    let batch_rb = RecordBatch::try_new(Arc::clone(&schema), columns)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

    let path = parquet_path_for_batch(batch, data_root);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    let start_time = Instant::now();
    tracing::debug!(
        count,
        first_ts,
        last_ts,
        path = %path.display(),
        "Cutting new Parquet file"
    );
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
        .map_err(|e| {
            tracing::error!(path = %path.display(), error = %e, "Failed to flush/close Parquet file");
            io::Error::new(io::ErrorKind::Other, e.to_string())
        })?;

    let duration = start_time.elapsed();
    tracing::info!(count, path = %path.display(), duration = ?duration, "Flushed/closed Parquet file");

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
                tenant: "t1".into(),
                job: "api".into(),
                line: "hello".into(),
                labels: vec![
                    ("job".into(), "api".into()),
                    ("env".into(), "dev".into()),
                ],
            },
            LogRecord {
                ts_nanos: 1_700_000_000_001_000_000,
                tenant: "t1".into(),
                job: "api".into(),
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
        let batch_schema = batches[0].schema();
        let names: Vec<_> = batch_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(
            names,
            vec!["timestamp", "tenant", "job", "env", "line"],
            "ordering: timestamp, tenant, job, indexed labels, line"
        );
    }
}
