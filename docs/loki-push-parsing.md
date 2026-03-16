# Loki Push API – Implementation guide

This doc describes how to implement request parsing for `POST /loki/api/v1/push` in Hugi: optional gzip, and switching between JSON and Protobuf formats.

---

## 1. Overview

- **Endpoint:** `POST /loki/api/v1/push`
- **Formats:** JSON (optionally gzip) or Protobuf; chosen via `Content-Type`.
- **Goal:** Read body → decompress if gzip → parse (JSON or proto) → produce `Vec<LogRecord>` → return 204 or 400.

---

## 2. Flow (high level)

```
Request
  → Read headers (Content-Type, Content-Encoding)can 
  → Read body (async: Fixed or Stream)
  → If Content-Encoding: gzip → decompress
  → If Content-Type is JSON → parse_json(&raw) → PushRequest → into_log_records()
  → Else if Content-Type is proto → parse_proto(&raw) → convert to Vec<LogRecord>
  → On success: 204; on error: 400
```

---

## 3. Making body reading async

You need the handler to be async so you can consume the body. Two options:

**Option A – Make `handle_request` async**  
Connection loop awaits it:

```rust
// In handle_connection loop:
let resp = handle_request(req).await;
codec.send(resp).await?;
```

Then `handle_request` can do `req.into_body()` and collect bytes inside the same async fn.

**Option B – Read body in the connection loop, then call sync parser**  
Before calling `handle_request`, read the body (async), then call a sync function that takes `(headers, body: Bytes)` and returns `Response<Payload>`.

For a single push endpoint, Option A is usually simpler.

---

## 4. Reading the body

After `req.into_body()`, match on the payload and collect bytes:

```rust
use monoio_http::common::body::BodyExt; // for .bytes() if available, or use next_data

let body = req.into_body();
let bytes = match body {
    Payload::None => Bytes::new(),
    Payload::Fixed(mut p) => {
        p.next().await.transpose().ok().flatten().unwrap_or(Bytes::new())
    }
    Payload::Stream(mut s) => {
        let mut buf = BytesMut::new();
        while let Some(chunk) = s.next().await {
            let chunk = chunk.map_err(|e| /* ... */)?;
            buf.extend_from_slice(&chunk);
        }
        buf.freeze()
    }
};
```

(Adjust to match the actual monoio-http `Payload` API: e.g. `BodyExt::bytes()` if it exists, or the exact `next()`/`next_data()` return types.)

---

## 5. Decompressing gzip

Check the `Content-Encoding` header (e.g. `req.headers().get("Content-Encoding")`). If it’s `gzip` or `x-gzip`, decompress before parsing:

```rust
use flate2::read::GzDecoder;
use std::io::Read;

fn decompress_gzip(input: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    let mut decoder = GzDecoder::new(input);
    let mut out = Vec::new();
    decoder.read_to_end(&mut out)?;
    Ok(out)
}
```

Then:

```rust
let raw = match req.headers().get("Content-Encoding") {
    Some(v) if v.as_bytes().eq_ignore_ascii_case(b"gzip") => decompress_gzip(&bytes)?,
    _ => bytes.to_vec(), // or use bytes as-is
};
```

Return 400 on decompression error.

---

## 6. Choosing format and parsing

Use `Content-Type` to decide JSON vs proto:

```rust
let content_type = req.headers()
    .get("Content-Type")
    .and_then(|v| v.to_str().ok())
    .unwrap_or("");

let records = if content_type.contains("application/json") {
    let push: PushRequest = serde_json::from_slice(&raw)
        .map_err(|e| /* 400 */)?;
    push.into_log_records()
} else if content_type.contains("protobuf") || content_type == "application/x-protobuf" {
    parse_loki_push_proto(&raw)?
} else {
    return Err(/* 400: unsupported content type */);
};
```

- **JSON:** You already have `PushRequest`; implement `into_log_records()` (timestamp string → `i64`, labels map → `Vec<(String,String)>`).
- **Proto:** Use Loki’s push proto schema; decode with `prost` (or similar) into a Rust struct, then map that struct to `Vec<LogRecord>` so the rest of the pipeline stays format-agnostic.

---

## 7. Response

- **Success:** `Response::builder().status(StatusCode::NO_CONTENT).body(Payload::None).unwrap()` (204).
- **Error (bad JSON, bad proto, bad gzip, unsupported type):** `StatusCode::BAD_REQUEST` with optional body (e.g. plain text or JSON `{"error": "..."}`).

---

## 8. Dependencies (Cargo.toml)

```toml
flate2 = "1.0"           # gzip decompress
prost = "0.12"           # protobuf decode (and optionally prost-build for .proto)
```

For proto you need the Loki push `.proto` definition (e.g. from Grafana Loki repo) and generated or hand-written Rust types that match it.

---

## 9. Suggested module layout

- **`src/ingest/http.rs`** – Read body (async), decompress, call parser, build 204/400 response.
- **`src/ingest/parse.rs`** (optional) – `parse_loki_push(content_type, content_encoding, body) -> Result<Vec<LogRecord>, ParseError>`; contains JSON vs proto branching and gzip handling.
- **`src/model.rs`** – `PushRequest`, `Stream`, `LogRecord`, and `into_log_records()`; add proto→`LogRecord` conversion here or in `parse.rs`.

---

## 10. Testing

- **Unit:** Build `Request` with `Payload::Fixed(FixedPayload::new(/* JSON bytes */))`, set `Content-Type: application/json`, call the handler (or parser), assert 204 and optionally that records are correct; repeat with gzip body and with invalid JSON (expect 400).
- **Integration:** Send real `POST /loki/api/v1/push` with JSON (and optionally gzip) over TCP, assert 204 and that no error is logged.

Once this is in place, you can plug `Vec<LogRecord>` into your queue/writer in a later phase.
