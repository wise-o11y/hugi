# Hugi – A High-Performance Loki-Compatible Log Ingestor

**Hugi** is a high-performance, Loki-compatible log ingestor written in Rust, designed for **very low-latency ingestion** and **fast Parquet-based storage**.
The name comes from Norse mythology: *Hugi* is the embodiment of **thought**, and “no one can run faster than thought.”

> **Status:** Hugi is very much a **work in progress**. It is **not suitable for production** yet: behavior, APIs, durability guarantees, and on-disk formats are still evolving. Use it for learning, experiments, and early feedback—not for critical workloads.

***

## 1. Goals and Non‑Goals

### 1.1 Primary Goals

- **Loki-compatible ingest API**
  Accept the Loki HTTP Push API (JSON over HTTP/1.1, `/loki/api/v1/push`). [github](https://github.com/rust-lang/log)
- **Rust + io_uring performance**
  Use `monoio`’s thread-per-core runtime with io_uring for network and file I/O. [github](https://github.com/bytedance/monoio/blob/master/README.md?plain=1)
- **JSON → Parquet pipeline**
  Ingest Loki-style JSON payloads and write them as Parquet files with a log-friendly schema. [arrow.apache](https://arrow.apache.org/rust/parquet/arrow/index.html)
- **Low ingest latency**
  Minimal delay between HTTP receipt and log being durably queued, targeting sub-10ms p99 under load.
- **Simple, inspectable storage layout**
  Time-partitioned Parquet files on disk that can be queried later via Arrow tools.

### 1.2 Non‑Goals (MVP)

- No complex query API (Grafana/Kusto/LogQL-style querying is out of scope initially).
- No multi-tenant auth or ACLs.
- No clustering/replication; single-node MVP only.

***

## 2. High-Level Architecture

### 2.1 Components

1. **HTTP Ingestion Service (Hugi Ingest)**
   - Runs on `monoio` runtime, uses io_uring/epoll depending on platform. [docs](https://docs.rs/monoio/latest/monoio/)
   - Accepts POST requests on `/loki/api/v1/push` with JSON payload. [github](https://github.com/rust-lang/log)
   - Parses Loki “streams” JSON into internal log records.

2. **In-Memory Ingestion Queue**
   - Bounded, lock-free channel for backpressure.
   - Stores batches of parsed log records.

3. **Writer Worker(s)**
   - One or more async tasks consuming from the queue.
   - Aggregate records into batches, convert to Arrow `RecordBatch`, and write to Parquet files via `parquet::arrow::ArrowWriter` or async writer. [arrow.apache](https://arrow.apache.org/rust/parquet/arrow/arrow_writer/struct.ArrowWriter.html)

4. **Storage Layer**
   - Local filesystem directories, partitioned by time (e.g. `year/month/day/hour`).
   - Each partition contains one or more Parquet “chunks” created by the writer workers.

### 2.2 Data Flow

1. Client sends Loki Push API JSON to `/loki/api/v1/push`.
2. Hugi Ingest parses HTTP, decodes JSON payload, normalizes into internal log representation.
3. Parsed records are pushed into the bounded queue.
4. Writer Worker drains the queue, batches records, converts to Arrow `RecordBatch`, and appends to Parquet file(s).
5. Writer rotates files based on time/size thresholds.

***

## 3. External Interfaces

### 3.1 HTTP Ingest API

- **Endpoint**: `POST /loki/api/v1/push`
- **Content-Type**: `application/json`
- **Body format (Loki-style)**: [github](https://github.com/rust-lang/log)

```json
{
  "streams": [
    {
      "stream": { "job": "app", "level": "info" },
      "values": [
        ["1728451789000000000", "log line 1"],
        ["1728451790000000000", "log line 2"]
      ]
    }
  ]
}
```

- **Response**:
  - `204 No Content` on success.
  - `400 Bad Request` for invalid JSON or malformed structure.

***

## 4. Internal Data Model

### 4.1 In-Memory Log Record

A single log entry after parsing:

```rust
struct LogRecord {
    ts_nanos: i64,            // timestamp in nanoseconds
    line: String,             // log line
    labels: Vec<(String,String)>, // flattened labels map
}
```

### 4.2 Arrow / Parquet Schema

Arrow schema (logical):

- `timestamp` – `Int64` (nanoseconds since epoch).
- `line` – `Utf8`.
- `labels_keys` – `List<Utf8>`.
- `labels_values` – `List<Utf8>`.

This maps naturally to columnar Parquet data via `parquet::arrow::arrow_writer::ArrowWriter` or async writer. [docs](https://docs.rs/parquet/latest/parquet/arrow/index.html)

***

## 5. Storage Layout

### 5.1 Directory Structure

Example layout:

```text
data/
  2026/
    02/
      09/
        14/
          hugi-2026-02-09T14-00-00Z-0001.parquet
          hugi-2026-02-09T14-00-00Z-0002.parquet
        15/
          ...
```

Partitioning by hour balances file size and query scopes for later analysis.

### 5.2 File Rotation Policy

- Rotate based on **time window** (e.g. every 5 minutes or every 100k–500k rows) to create reasonably sized row groups. [docs](https://docs.rs/parquet/latest/parquet/arrow/index.html)
- Optional size limit (e.g. 256MB) to avoid huge files.

***

## 6. Performance Design

### 6.1 Runtime (monoio)

- `monoio` is a thread-per-core async runtime using io_uring/epoll/kqueue, optimized for server workloads. [github](https://github.com/bytedance/monoio)
- Tasks do not need `Send`/`Sync` if kept on the same core, simplifying data structures and reducing overhead. [github](https://github.com/bytedance/monoio/blob/master/README.md?plain=1)
- Hugi will run a single runtime instance, optionally configured to use all cores.

### 6.2 Ingestion

- Use `monoio::net::TcpListener` and `TcpStream` with `AsyncReadRent` / `AsyncWriteRentExt` for efficient I/O. [github](https://github.com/bytedance/monoio/blob/master/README.md?plain=1)
- Implement a minimal HTTP/1.1 parser or use a small HTTP crate compatible with monoio.
- Use a high-performance JSON library (`simd-json`, `sonic-rs`) to parse the Loki payload.

### 6.3 Queue and Backpressure

- Bounded MPSC-like queue between ingestion and writer worker.
- If queue is full:
  - Option A: Apply backpressure (ingest handler `await`s until there is capacity).
  - Option B: Drop oldest / newest entries based on a policy and expose metrics.

### 6.4 Parquet Writer Tuning

- Use Arrow `RecordBatch` conversion and `ArrowWriter` or async writer for Parquet. [arrow.apache](https://arrow.apache.org/rust/parquet/arrow/index.html)
- Choose:
  - Compression: `zstd` at low level (1–3).
  - Row group size: 100k–500k rows for a balance between memory and compression.
  - Disable statistics initially for faster writes if needed.

***

## 7. Implementation Roadmap

### Phase 1 – Skeleton & HTTP Ingestion

**Objective**: Accept Loki JSON and parse into `LogRecord` structs.

Steps:
1. Initialize Rust project: `hugi`.
2. Set up `monoio` runtime with a basic TCP echo or HTTP handler demo (based on README examples). [github](https://github.com/bytedance/monoio/blob/master/README.md?plain=1)
3. Implement simple HTTP/1.1 handling (parse method, path, headers, body).
4. Define `LogRecord` and Loki `PushRequest`/`Stream` types with `serde`.
5. Parse JSON body into `PushRequest` and flatten into `Vec<LogRecord>`.
6. For now, just print the parsed logs / count them and respond `204`.

### Phase 2 – Queue + Single Writer

**Objective**: Decouple ingest and writing via an in-memory queue.

Steps:
1. Add bounded channel between HTTP handler and writer worker.
2. On each request, push parsed `LogRecord`s into the queue.
3. Spawn a single `writer_worker` task that:
   - Drains queue into a small batch (e.g. up to 10k records or 1s).
   - For now, writes them as newline-delimited JSON or plain text to disk.
4. Ensure graceful shutdown (flush queue on SIGINT).

### Phase 3 – Arrow + Parquet

**Objective**: Replace ad-hoc file writes with proper Parquet.

Steps:
1. Define Arrow schema and conversion from `Vec<LogRecord>` to `RecordBatch`.
2. Integrate `parquet::arrow::arrow_writer::ArrowWriter` or async writer API. [arrow.apache](https://arrow.apache.org/rust/parquet/arrow/arrow_writer/struct.ArrowWriter.html)
3. Implement time-partitioned path selection for output files.
4. Implement row-group-like batching: accumulate logs until threshold then write.
5. Verify output with external tool (e.g. Arrow/Parquet tools).

### Phase 4 – Performance Tuning

**Objective**: Make Hugi “thought-fast”.

Steps:
1. Load test with synthetic Loki traffic (e.g. `wrk` + small Rust client).
2. Measure p50/p95/p99 ingest latency and throughput.
3. Optimize:
   - JSON parsing (zero-copy where possible).
   - Reduce allocations (reuse buffers).
   - Tune batch sizes and row group sizes.
4. Configure monoio to use all cores, and profile impact. [github](https://github.com/bytedance/monoio/blob/master/README.md?plain=1)

### Phase 5 – Quality, Metrics, and Polish

**Objective**: Make the MVP something you can be proud of.

Steps:
1. Add basic metrics endpoint (e.g. `/metrics` text format) with:
   - Logs per second.
   - Queue depth.
   - Parquet write latency.
2. Add configuration file / env vars for:
   - Data directory.
   - Batch sizes and intervals.
   - Compression settings.
3. Add integration tests:
   - Send Loki payload, assert Parquet file exists and readable via Arrow.
4. Write documentation and examples in README.

***

## 8. Self‑Paced Learning Plan

### Rust & Monoio

- Week 1:
  - Read monoio README + docs. [docs](https://docs.rs/monoio/latest/monoio/)
  - Build a small TCP echo server and simple HTTP handler.

### Parquet & Arrow

- Week 2–3:
  - Read `parquet::arrow` docs and example writers. [arrow.apache](https://arrow.apache.org/rust/parquet/arrow/index.html)
  - Build a tiny CLI: generate fake logs, write them as Arrow `RecordBatch` → Parquet.

### System Integration

- Week 4:
  - Combine HTTP ingest + queue + Parquet writer.
  - Add simple benchmarks and tuning exercises.

***

## 9. Definition of Done (MVP)

Hugi MVP is “done” when:

- It accepts valid Loki Push API JSON and returns `204`.
- It writes logs to time-partitioned Parquet files.
- Under a realistic test load, ingest latency stays low and no data is lost (unless policy says so).
- The codebase is small, clean, and documented enough that you can confidently show it as a portfolio project.

