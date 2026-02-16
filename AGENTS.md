# AGENTS.md – AI Agent Guide for Hugi

This guide is for AI coding agents assisting with **Hugi**: a high-performance, Loki-compatible log ingestor in Rust, writing logs to Parquet. Focus on actionable, project-specific advice to maximize productivity and learning.

---

## 1. Project Architecture & Data Flow

- **Components:**
  - `src/main.rs`: Entry point, sets up monoio runtime, TCP listener, and tracing.
  - `src/ingest/http.rs`: HTTP/1.1 server logic, handles `/loki/api/v1/push` (Loki Push API), parses JSON payloads.
  - `src/model.rs`: Data model for Loki payloads (`PushRequest`, `Stream`) and internal `LogRecord`.
  - Planned: In-memory queue, writer worker, Arrow/Parquet integration.
- **Data Flow:**
  1. HTTP POST to `/loki/api/v1/push` (JSON body)
  2. Parse to `PushRequest` → flatten to `Vec<LogRecord>`
  3. (Planned) Push to bounded queue → batch → write as Parquet
- **Storage:**
  - Parquet files partitioned by time (e.g. `data/YYYY/MM/DD/HH/hugi-...parquet`)

## 2. Developer Workflows

- **Build:** `cargo build` (Rust 2021+)
- **Run:** `cargo run` (server listens on `0.0.0.0:8084` by default)
- **Test:** `cargo test` (unit tests in `src/ingest/http.rs`)
- **Debug:** Set `RUST_LOG` and `RUST_LOG_FORMAT` env vars for tracing (supports `json`, `compact`, `pretty`)
- **Manual test:** Use `curl` or HTTP client to POST Loki JSON to `/loki/api/v1/push`

## 3. Project-Specific Conventions

- **Async Runtime:** Uses `monoio` (thread-per-core, io_uring/epoll). Avoid Tokio patterns; tasks/data can be non-Send if local.
- **HTTP:** Minimal HTTP/1.1 via `monoio_http`. No full-featured frameworks.
- **JSON:** Use `serde` for deserialization. Consider high-perf crates (`simd-json`, `sonic-rs`) for future optimization.
- **Data Model:**
  - External: `PushRequest`/`Stream` (matches Loki JSON)
  - Internal: `LogRecord` (owned Strings, labels as Vec<(String, String)>)
- **Error Handling:** Prefer `Result`, custom error types (`thiserror`/`anyhow` style)
- **Teaching Focus:** When suggesting code, explain Rust concepts (ownership, lifetimes, async, error handling) in context.
- **File Rotation:** Partition Parquet files by hour; rotate on time/row count/size.

## 4. Integration Points & Patterns

- **HTTP API:** Only `/loki/api/v1/push` (POST, JSON) is supported for ingest.
- **Planned:**
  - Bounded queue between HTTP and writer worker (backpressure, batch processing)
  - Arrow/Parquet writer for log storage
  - Metrics endpoint (`/metrics`) for observability
- **Testing:** Unit tests in HTTP handler; integration tests should POST Loki payload and verify Parquet output.

## 5. Examples & References

- **Example LogRecord:**
  ```rust
  struct LogRecord {
      ts_nanos: i64,
      line: String,
      labels: Vec<(String, String)>,
  }
  ```
- **Example Directory Layout:**
  ```text
  data/2026/02/09/14/hugi-2026-02-09T14-00-00Z-0001.parquet
  ```
- **Key Files:**
  - `src/main.rs`, `src/ingest/http.rs`, `src/model.rs`
  - `README.md` (architecture, roadmap)

## 6. Agent Interaction Guidelines

- **Explain before code:** Start with context and reasoning.
- **Small, focused steps:** Propose minimal, actionable changes.
- **Ask clarifying questions** if user requests are vague.
- **Highlight Rust/async/Parquet concepts** as they arise.
- **Point to further reading** only when central to the task.
- **Don’t over-optimize or jump ahead** of current phase.
- **Use user’s code and errors** to refine advice.

---

For more, see `README.md` and comments in each module. Update this file as the project evolves.
