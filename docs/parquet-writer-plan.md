# Parquet Writer — Implementation Plan

This document is your step-by-step guide to implementing Phase 3: writing
`LogRecord`s to Parquet files partitioned by tenant and job. Read the whole
thing before writing any code.

---

## Background: what we have today

After the queue work, the data flow is:

```
HTTP POST /loki/api/v1/push
  → parse JSON into PushRequest
  → PushRequest::into_log_records() → Vec<LogRecord>
  → LogSender::try_send() per record
  → flume bounded channel
  → queue::run_writer() — currently just logs batches, does nothing
```

`LogRecord` today (`src/model.rs`):

```rust
pub struct LogRecord {
    pub ts_nanos: i64,
    pub line:     String,
    pub labels:   Vec<(String, String)>,  // e.g. [("job","api"),("env","prod")]
}
```

`queue::run_writer` (`src/ingest/queue.rs`) collects records into batches and
calls `flush_batch`, which is a stub that only logs. That stub is what you are
replacing.

---

## Target file layout

```
data/
  tenant=<org_id>/
    job=<job_name>/
      YYYY/MM/DD/HH/
        hugi-<timestamp>-<seq>.parquet
```

Example with two tenants:

```
data/
  tenant=acme/
    job=api/
      2026/03/16/14/
        hugi-2026-03-16T14-00-00Z-0001.parquet
    job=worker/
      2026/03/16/14/
        hugi-2026-03-16T14-00-00Z-0001.parquet
  tenant=globex/
    job=frontend/
      2026/03/16/15/
        hugi-2026-03-16T15-00-00Z-0001.parquet
```

`tenant` and `job` are encoded in the path — they are **not** columns inside
the Parquet file.

---

## Target Parquet schema (per file)

All label columns except `tenant` and `job` become real Parquet columns.
Their names come from the label keys of the records written to that file.

```
timestamp   Int64   NOT NULL   — nanosecond Unix epoch
line        Utf8    NOT NULL   — the raw log line
<label_k1>  Utf8    NULLABLE   — e.g. "env", "region", "instance"
<label_k2>  Utf8    NULLABLE
...
```

Label columns are **nullable** so that records which lack a particular label
can be written with `null` rather than failing. Column names are sorted
alphabetically. `timestamp` and `line` always come first.

Example: a file in `tenant=acme/job=api/` whose records carry labels
`env` and `region` has schema:

```
timestamp  Int64   NOT NULL
line       Utf8    NOT NULL
env        Utf8    NULLABLE
region     Utf8    NULLABLE
```

A later record that adds label `host` triggers **schema evolution**: the writer
adds a `host` column (nullable), backfills all previously written in-memory
rows with `null` for that column, then continues.

---

## New code structure

Create a new top-level module `src/writer/` alongside `src/ingest/`:

```
src/
  writer/
    mod.rs           — declares sub-modules, re-exports WriterManager
    schema.rs        — schema construction and evolution (pure, no I/O)
    file_path.rs     — Parquet file path generation (pure, no I/O)
    hourly.rs        — HourlyWriter: owns one ArrowWriter, handles rotation
    manager.rs       — WriterManager: HashMap of HourlyWriters, dispatch
```

Register it in `src/main.rs`:

```rust
mod writer;
```

---

## New dependencies

Add to `Cargo.toml`:

```toml
arrow   = { version = "53", default-features = false, features = ["prettyprint"] }
parquet = { version = "53", default-features = false, features = ["arrow", "zstd"] }
chrono  = { version = "0.4", features = ["std"], default-features = false }
```

- `arrow` provides `RecordBatch`, `Schema`, `ArrayRef`, and the concrete array
  types (`Int64Array`, `StringArray`, `NullArray`).
- `parquet` provides `ArrowWriter` (writes `RecordBatch`es to a file) and
  `WriterProperties` (compression, row group size).
- `chrono` provides `DateTime<Utc>` for hour-boundary detection and path
  formatting.

---

## Step 1 — Add `tenant_id` to `LogRecord` and extract it from the HTTP header

**File:** `src/model.rs`  
**File:** `src/ingest/http.rs`

### 1a. Extend `LogRecord`

Add a `tenant_id` field:

```rust
pub struct LogRecord {
    pub tenant_id: String,      // ← new
    pub ts_nanos:  i64,
    pub line:      String,
    pub labels:    Vec<(String, String)>,
}
```

### 1b. Thread `tenant_id` through `into_log_records`

`into_log_records` needs to accept the tenant ID and stamp it onto every
record it produces. Change its signature:

```rust
pub fn into_log_records(self, tenant_id: String) -> Vec<LogRecord>
```

Inside the method, pass `tenant_id: tenant_id.clone()` (or move on the last
iteration) when constructing each `LogRecord`.

### 1c. Extract the header in `handle_push_request`

Loki sends the tenant in `X-Scope-OrgID`. Read it before consuming the
request body. Default to `"fake"` when absent (Loki's own single-tenant
default):

```rust
let tenant_id = req
    .headers()
    .get("x-scope-orgid")
    .and_then(|v| v.to_str().ok())
    .unwrap_or("fake")
    .to_string();
```

Pass `tenant_id` to `into_log_records`.

### What to test

- `into_log_records` stamps the correct `tenant_id` on every record.
- Missing header defaults to `"fake"`.
- Explicit header value is preserved exactly.

---

## Step 2 — `src/writer/schema.rs`

This module is **pure** (no I/O, no file system). It deals only with Arrow
`Schema` objects and label key sets.

### 2a. `label_columns(keys: &[&str]) -> Vec<Field>`

Given a sorted slice of label key names (already stripped of `tenant` and
`job`), return a `Vec<arrow::datatypes::Field>` where each field is:

```rust
Field::new(key, DataType::Utf8, /*nullable=*/ true)
```

### 2b. `build_schema(label_keys: &[&str]) -> SchemaRef`

Build the full schema for a file. Always starts with the two fixed columns,
then appends the label columns from `label_columns`:

```rust
pub fn build_schema(label_keys: &[&str]) -> SchemaRef {
    let mut fields = vec![
        Field::new("timestamp", DataType::Int64, false),
        Field::new("line",      DataType::Utf8,  false),
    ];
    fields.extend(label_columns(label_keys));
    Arc::new(Schema::new(fields))
}
```

### 2c. `evolve_schema(current: &SchemaRef, new_keys: &[&str]) -> Option<SchemaRef>`

Compare the label columns in `current` with `new_keys`. If `new_keys`
introduces any column names not already in the schema, return `Some` with a
new `SchemaRef` that is `current` plus the new nullable columns appended.
Return `None` if no evolution is needed.

```rust
pub fn evolve_schema(current: &SchemaRef, new_keys: &[&str]) -> Option<SchemaRef> {
    // Collect existing label column names (skip "timestamp" and "line").
    // Find keys in new_keys that are not yet present.
    // If none: return None.
    // Otherwise: clone the field list, append new Field entries, return Some(Arc::new(...)).
}
```

### 2d. `extract_partition_keys(labels: &[(String, String)]) -> (String, Vec<(String, String)>)`

Given a record's label vec, pull out `job` (return it separately) and return
the remaining labels sorted by key. If `job` is absent, use `"unknown"`.

```rust
pub fn extract_partition_keys(
    labels: &[(String, String)],
) -> (String, Vec<(String, String)>) {
    // job = labels.iter().find(|(k,_)| k == "job").map(|(_,v)| v.clone())
    //         .unwrap_or_else(|| "unknown".to_string());
    // rest = labels filtered to exclude "job", sorted by key
    // return (job, rest)
}
```

### What to test

All functions here are pure — test them exhaustively without any async or I/O:

- `build_schema` with zero label keys produces exactly two fields.
- `build_schema` with `["env", "region"]` produces four fields in the right order.
- `evolve_schema` returns `None` when no new keys appear.
- `evolve_schema` returns `Some` with the new column appended when a new key appears.
- `evolve_schema` preserves the order of existing columns.
- `extract_partition_keys` returns `"unknown"` when `job` is absent.
- `extract_partition_keys` removes `job` from the remaining labels.
- `extract_partition_keys` returns remaining labels sorted alphabetically.

---

## Step 3 — `src/writer/file_path.rs`

Also **pure**. Generates the file system path for a new Parquet file.

### 3a. `parquet_path`

```rust
pub fn parquet_path(
    base_dir: &str,
    tenant_id: &str,
    job: &str,
    hour: &DateTime<Utc>,
    seq: u32,
) -> PathBuf
```

Should produce:

```
<base_dir>/tenant=<tenant_id>/job=<job>/YYYY/MM/DD/HH/hugi-<ISO8601>-<seq04d>.parquet
```

Where `<ISO8601>` is the hour formatted as `YYYY-MM-DDTHH-00-00Z` (replace
`:` with `-` so the name is filesystem-safe) and `<seq04d>` is zero-padded
to 4 digits (e.g. `0001`).

Example output:

```
data/tenant=acme/job=api/2026/03/16/14/hugi-2026-03-16T14-00-00Z-0001.parquet
```

### 3b. `hour_of(ts_nanos: i64) -> DateTime<Utc>`

Convert a nanosecond timestamp to a `DateTime<Utc>` truncated to the hour
boundary (minutes, seconds, nanoseconds zeroed). Use `chrono`:

```rust
pub fn hour_of(ts_nanos: i64) -> DateTime<Utc> {
    let dt = DateTime::from_timestamp_nanos(ts_nanos);  // chrono 0.4.38+
    dt.with_minute(0).unwrap()
       .with_second(0).unwrap()
       .with_nanosecond(0).unwrap()
}
```

### What to test

- Path segments are in the correct Hive format.
- Sequence number is zero-padded to 4 digits.
- `hour_of` zeroes out sub-hour components.
- `hour_of` preserves the correct date and hour.
- Two timestamps in the same hour return the same `DateTime`.
- Two timestamps in different hours return different `DateTime`s.

---

## Step 4 — `src/writer/hourly.rs`

This is where Arrow arrays are built and Parquet files are written.

### The `HourlyWriter` struct

```rust
pub struct HourlyWriter {
    schema:      SchemaRef,
    writer:      ArrowWriter<std::fs::File>,
    current_hour: DateTime<Utc>,
    rows_written: usize,
    seq:          u32,
    base_dir:     String,
    tenant_id:    String,
    job:          String,
    rotation_rows: usize,
}
```

### `HourlyWriter::new`

- Takes `base_dir`, `tenant_id`, `job`, `initial_hour`, `schema`, `rotation_rows`.
- Calls `file_path::parquet_path(...)` with `seq = 1`.
- Creates the directory with `std::fs::create_dir_all`.
- Opens a `std::fs::File` in write mode.
- Constructs `WriterProperties` with zstd compression:

```rust
let props = WriterProperties::builder()
    .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
    .build();
let writer = ArrowWriter::try_new(file, schema.clone(), Some(props))?;
```

### `HourlyWriter::write`

This is the core method. It takes a batch of records that all share the same
`(tenant_id, job)` but may have varying label sets:

```rust
pub fn write(&mut self, records: &[LogRecord]) -> Result<(), WriterError>
```

Steps inside `write`:

**a) Collect all label keys from this batch**

Iterate the records, collect every label key (excluding `job`), deduplicate,
sort. This is the set of label columns this batch needs.

**b) Evolve the schema if necessary**

Call `schema::evolve_schema(&self.schema, &batch_keys)`. If it returns
`Some(new_schema)`, you have a schema mismatch. At this point:

- Close the current `ArrowWriter` (call `.close()`).
- Increment `self.seq`.
- Open a new file with the evolved schema.
- Update `self.schema`.
- Reset `self.rows_written = 0`.

**c) Check for hour rotation**

Compare the hour of the first record's `ts_nanos` against `self.current_hour`
using `file_path::hour_of`. If they differ:

- Close the current writer.
- Increment `self.seq` (or reset to 1 — your call, resetting is cleaner).
- Update `self.current_hour`.
- Open a new file.
- Reset `self.rows_written = 0`.

**d) Check for row-count rotation**

If `self.rows_written + records.len() > self.rotation_rows`:
- Close the current writer, increment seq, open a new file, reset counter.

**e) Build the `RecordBatch`**

Convert `records` into columnar Arrow arrays matching `self.schema`:

```rust
// Column 0: timestamp
let timestamps: Int64Array = records.iter().map(|r| r.ts_nanos).collect();

// Column 1: line
let lines: StringArray = records.iter().map(|r| r.line.as_str()).collect();

// Columns 2..N: one StringArray per label column in schema order
// For each label column name, find the matching value in each record's labels.
// If not found, push null (use StringArray builder with append_option).

let batch = RecordBatch::try_new(self.schema.clone(), columns)?;
```

**f) Write the batch**

```rust
self.writer.write(&batch)?;
self.rows_written += records.len();
```

### `HourlyWriter::close`

Calls `self.writer.close()` to flush and finalise the Parquet footer. Call
this during graceful shutdown.

### What to test

Testing `HourlyWriter` requires temporary directories. Use the `tempfile`
crate (add it as a `[dev-dependency]`):

```toml
[dev-dependencies]
tempfile = "3"
```

Tests to write:

- Writing a batch creates a valid Parquet file on disk (open it back with
  `ParquetRecordBatchReaderBuilder` and count rows).
- Writing records with a new label key triggers schema evolution and opens a
  new file.
- Writing records past `rotation_rows` opens a new file.
- Writing records in a new hour opens a new file in the correct subdirectory.
- `close()` produces a file that can be opened without error.
- Label values are correctly placed in the right column (not shifted).
- A record missing a label column writes `null` for that column.

---

## Step 5 — `src/writer/manager.rs`

The `WriterManager` owns one `HourlyWriter` per `(tenant_id, job)` pair and
routes incoming batches to the right writer.

### The `WriterManager` struct

```rust
pub struct WriterManager {
    writers:      HashMap<(String, String), HourlyWriter>,
    base_dir:     String,
    rotation_rows: usize,
}
```

### `WriterManager::new`

```rust
pub fn new(base_dir: impl Into<String>, rotation_rows: usize) -> Self
```

### `WriterManager::write_batch`

```rust
pub fn write_batch(&mut self, records: Vec<LogRecord>) -> Result<(), WriterError>
```

Steps:

**a) Group records by `(tenant_id, job)`**

Use a `HashMap<(String, String), Vec<LogRecord>>`. For each record:
- Call `schema::extract_partition_keys(&record.labels)` to get `(job, rest_labels)`.
- Key = `(record.tenant_id.clone(), job)`.
- Push record (with labels replaced by `rest_labels`) into the group.

**b) For each group, get or create a `HourlyWriter`**

```rust
let writer = self.writers.entry(key.clone()).or_insert_with(|| {
    // derive initial schema from the first record's label keys
    // call HourlyWriter::new(...)
});
writer.write(&group)?;
```

**c) Propagate errors**

If any writer fails, return the error. The queue's `run_writer` will log it
and continue (do not crash the process on a single write failure).

### `WriterManager::close_all`

Iterate `self.writers`, call `.close()` on each. Used during graceful shutdown.

### What to test

- Records from two different tenants go into separate writers.
- Records from two different jobs (same tenant) go into separate writers.
- Records from the same `(tenant, job)` are routed to the same writer.
- `job` is stripped from labels before being passed to the writer.
- `write_batch` on an empty vec is a no-op (no panic, no file created).

---

## Step 6 — Wire `WriterManager` into `queue::run_writer`

**File:** `src/ingest/queue.rs`  
**File:** `src/main.rs`

### 6a. Replace the `flush_batch` stub

Change `run_writer`'s signature to accept a `WriterManager`:

```rust
pub async fn run_writer(
    rx: flume::Receiver<LogRecord>,
    batch_size: usize,
    mut manager: WriterManager,
)
```

Replace the call to the stub `flush_batch` with:

```rust
if let Err(e) = manager.write_batch(batch.clone()) {
    tracing::error!(err = %e, "Failed to write batch to Parquet");
}
batch.clear();
```

On channel close (shutdown path), flush the remaining batch then call
`manager.close_all()`:

```rust
if !batch.is_empty() {
    let _ = manager.write_batch(batch);
}
manager.close_all();
```

### 6b. Construct `WriterManager` in `main.rs`

```rust
let manager = WriterManager::new("data", 500_000);
monoio::spawn(queue::run_writer(receiver, 500, manager));
```

The `"data"` directory will be created by `HourlyWriter::new` via
`create_dir_all` — no need to pre-create it.

### What to test

The existing `queue.rs` async tests (`writer_drains_all_records_before_shutdown`,
etc.) will need updating because `run_writer`'s signature changed. Pass a
`WriterManager` pointing at a `tempdir()`. After the writer exits, verify
that Parquet files exist and contain the expected rows.

---

## Verification without a reader

Once implemented, verify output with DuckDB (no Rust code needed):

```bash
# List files
find data/ -name "*.parquet"

# Read all files, union schemas automatically
duckdb -c "SELECT * FROM read_parquet('data/**/*.parquet', union_by_name=true) LIMIT 20"

# Filter by partition path (Hive pruning)
duckdb -c "SELECT * FROM read_parquet('data/tenant=acme/job=api/**/*.parquet') WHERE timestamp > 1700000000000000000"

# Check schema of a specific file
duckdb -c "DESCRIBE SELECT * FROM 'data/tenant=acme/job=api/2026/03/16/14/hugi-2026-03-16T14-00-00Z-0001.parquet'"
```

---

## Summary checklist

- [ ] Step 1: Add `tenant_id` to `LogRecord`, extract `X-Scope-OrgID` header
- [ ] Step 2: `src/writer/schema.rs` — `build_schema`, `evolve_schema`, `extract_partition_keys`
- [ ] Step 3: `src/writer/file_path.rs` — `parquet_path`, `hour_of`
- [ ] Step 4: `src/writer/hourly.rs` — `HourlyWriter` with rotation and schema evolution
- [ ] Step 5: `src/writer/manager.rs` — `WriterManager` dispatch
- [ ] Step 6: Wire into `queue::run_writer`, update `main.rs`
