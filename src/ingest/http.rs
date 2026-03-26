//! HTTP ingestion skeleton for Hugi.
//!
//! This module will eventually host:
//! - A minimal HTTP/1.1 parser for requests.
//! - Handling of `POST /loki/api/v1/push`.
//! - JSON parsing of Loki Push API payloads into internal types.

use crate::ingest::queue::{LogSender, QueueError};
use crate::model;
use bytes::{Bytes, BytesMut};
use http;
use monoio::io::{sink::Sink, stream::Stream};
use monoio::net::TcpStream;
use monoio_http::common::{error::HttpError, request::Request, response::Response};
use monoio_http::h1::codec::decoder::FillPayload;
use monoio_http::h1::codec::ServerCodec;
use monoio_http::h1::payload::{FixedPayload, Payload};

/// Handle a single TCP connection.
///
/// Uses monoio-http's **Stream** (decoder) + **Sink** (encoder) pattern: there is no
/// standalone `ResponseEncoder`. You give the write half to `GenericEncoder`, then
/// send full `Response` values with `encoder.send(resp).await`; the encoder
/// serializes and writes them.
///
/// `sender` is a cheap-to-clone handle to the ingest queue. Each request
/// handler gets its own clone so it can push records independently.
pub async fn handle_connection(stream: TcpStream, sender: LogSender) -> Result<(), HttpError> {
    let mut codec = ServerCodec::new(stream);

    loop {
        let item = codec.next().await;
        match item {
            None => return Ok(()),
            Some(Err(e)) => return Err(e.into()),
            Some(Ok(req)) => {
                if let Err(e) = codec.fill_payload().await {
                    tracing::error!(err = %e, "Failed to fill request body");
                    let _ = codec
                        .send(bad_request(
                            "Failed to read body",
                            http::StatusCode::BAD_REQUEST,
                        ))
                        .await;
                    Sink::<Response<Payload>>::flush(&mut codec).await.ok();
                    continue;
                }
                // Clone the sender for this request — O(1), just bumps a refcount.
                let resp: Response<Payload> = handle_request(req, sender.clone()).await;
                codec.send(resp).await?;
                Sink::<Response<Payload>>::flush(&mut codec).await?;
            }
        }
    }
}

/// Build a response for the given request.
///
/// Made `pub(crate)` so tests can call it without going through the network.
pub(crate) async fn handle_request(req: Request, sender: LogSender) -> Response<Payload> {
    use http::Method;

    match (req.method(), req.uri().path()) {
        (&Method::GET, "/") => ok(Bytes::from_static(b"Welcome to Hugi!")),
        (&Method::POST, "/ping") => ok(Bytes::from_static(b"Pong!")),
        (&Method::POST, "/loki/api/v1/push") => {
            tracing::debug!("Matched POST /loki/api/v1/push, handling push request");
            handle_push_request(req, sender).await
        }
        _ => not_found(),
    }
}

async fn handle_push_request(req: Request, sender: LogSender) -> Response<Payload> {
    tracing::debug!("handle_push_request: entered");
    let tenant = req.headers().get("x-scope-orgid")
        .and_then(|v| v.to_str().ok()).unwrap_or("fake").to_string();
    let body = req.into_body();

    let bytes = read_body_bytes(body).await.unwrap_or_default();
    tracing::debug!(body_len = bytes.len(), "Parsing Loki push body");
    let push_req = match serde_json::from_slice::<model::PushRequest>(&bytes) {
        Ok(mut req) => {
            req.tenant = &tenant;
            req
        }
        Err(e) => {
            tracing::error!("Failed to parse JSON: {}", e);
            return bad_request("Invalid JSON payload", http::StatusCode::BAD_REQUEST);
        }
    };

    let records = push_req.into_log_records();
    tracing::debug!(count = records.len(), "Converted push request to LogRecords");

    // Push each record onto the queue. If the queue is full, return 503 so the
    // client knows to back off rather than silently dropping records.
    let mut dropped = 0usize;
    for record in records {
        if let Err(QueueError::Full) = sender.try_send(record) {
            dropped += 1;
        }
    }

    if dropped > 0 {
        tracing::warn!(dropped, "Queue full — dropped records");
        return bad_request("Queue full, try again later", http::StatusCode::SERVICE_UNAVAILABLE);
    }

    let resp_body = Bytes::new().into();
    let payload = Payload::Fixed(FixedPayload::new(resp_body));
    http::Response::builder()
        .status(http::StatusCode::NO_CONTENT)
        .body(payload)
        .unwrap()
}

async fn read_body_bytes(body: Payload) -> Result<Bytes, HttpError> {
    match body {
        Payload::None => Ok(Bytes::new()),
        Payload::Fixed(mut p) => match p.next().await {
            Some(Ok(bytes)) => Ok(bytes),
            Some(Err(e)) => Err(e.into()),
            None => Ok(Bytes::new()),
        },
        Payload::Stream(mut s) => {
            use bytes::BufMut;
            let mut buf = BytesMut::with_capacity(1_024);
            while let Some(item) = s.next().await {
                match item {
                    Ok(bytes) => buf.put(bytes),
                    Err(e) => return Err(e.into()),
                }
            }
            Ok(buf.freeze())
        }
    }
}

/// Response with a fixed body. Accepts anything that converts to `Bytes` so you
/// can pass static bytes, `String`, `Vec<u8>`, or `Bytes` for dynamic content.
fn ok(body: impl Into<Bytes>) -> Response<Payload> {
    let body = body.into();
    let payload = Payload::Fixed(FixedPayload::new(body));
    http::Response::builder()
        .status(http::StatusCode::OK)
        .header("Content-Type", "text/plain; charset=utf-8")
        .body(payload)
        .unwrap()
}

fn bad_request(body: impl Into<Bytes>, code: http::StatusCode) -> Response<Payload> {
    let body = body.into();
    let payload = Payload::Fixed(FixedPayload::new(body));
    http::Response::builder()
        .status(code)
        .header("Content-Type", "text/plain; charset=utf-8")
        .body(payload)
        .unwrap()
}

fn not_found() -> Response<Payload> {
    let payload = Payload::Fixed(FixedPayload::new(Bytes::from_static(b"not found\n")));
    http::Response::builder()
        .status(http::StatusCode::NOT_FOUND)
        .header("Content-Type", "text/plain; charset=utf-8")
        .body(payload)
        .unwrap()
}

// -----------------------------------------------------------------------------
// Unit tests
// -----------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::queue;
    use crate::model::{PushRequest, Stream, StreamLabels};
    use http::Method;

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /// Build an HTTP request with an optional fixed body.
    fn request(method: Method, path: &str, body: Option<impl Into<Bytes>>) -> Request {
        let payload = match body {
            Some(bytes) => Payload::Fixed(FixedPayload::new(bytes.into())),
            None => Payload::None,
        };
        http::Request::builder()
            .method(method)
            .uri(path)
            .body(payload)
            .unwrap()
    }

    /// Build a minimal valid Loki JSON body with one stream and one log line.
    fn loki_body(ts: &str, line: &str, job: &str) -> Vec<u8> {
        let mut stream = StreamLabels::new();
        stream.insert("job".to_string(), job.to_string());
        let push_req = PushRequest {
            tenant: "my-tenant",
            streams: vec![Stream {
                stream,
                values: vec![(ts.to_string(), line.to_string())],
            }],
        };
        serde_json::to_vec(&push_req).unwrap()
    }

    /// Create a queue with ample capacity for tests that don't test backpressure.
    fn test_queue() -> (LogSender, flume::Receiver<crate::model::LogRecord>) {
        queue::create(1_000)
    }

    // -------------------------------------------------------------------------
    // Routing tests
    // -------------------------------------------------------------------------

    #[monoio::test]
    async fn get_root_returns_200() {
        let (sender, _rx) = test_queue();
        let req = request(Method::GET, "/", None::<Bytes>);
        let res = handle_request(req, sender).await;
        assert_eq!(res.status(), http::StatusCode::OK);
    }

    #[monoio::test]
    async fn post_ping_returns_200() {
        let (sender, _rx) = test_queue();
        let req = request(Method::POST, "/ping", None::<Bytes>);
        let res = handle_request(req, sender).await;
        assert_eq!(res.status(), http::StatusCode::OK);
    }

    #[monoio::test]
    async fn unknown_path_returns_404() {
        let (sender, _rx) = test_queue();
        let req = request(Method::GET, "/unknown", None::<Bytes>);
        let res = handle_request(req, sender).await;
        assert_eq!(res.status(), http::StatusCode::NOT_FOUND);
    }

    #[monoio::test]
    async fn wrong_method_on_root_returns_404() {
        let (sender, _rx) = test_queue();
        let req = request(Method::POST, "/", None::<Bytes>);
        let res = handle_request(req, sender).await;
        assert_eq!(res.status(), http::StatusCode::NOT_FOUND);
    }

    // -------------------------------------------------------------------------
    // Loki push endpoint — HTTP response codes
    // -------------------------------------------------------------------------

    #[monoio::test]
    async fn valid_loki_push_returns_204() {
        let (sender, _rx) = test_queue();
        let body = loki_body("1700000000000000000", "hello world", "test");
        let req = request(Method::POST, "/loki/api/v1/push", Some(body));
        let res = handle_request(req, sender).await;
        assert_eq!(res.status(), http::StatusCode::NO_CONTENT);
    }

    #[monoio::test]
    async fn invalid_json_returns_400() {
        let (sender, _rx) = test_queue();
        let req = request(
            Method::POST,
            "/loki/api/v1/push",
            Some(b"not json at all".as_ref()),
        );
        let res = handle_request(req, sender).await;
        assert_eq!(res.status(), http::StatusCode::BAD_REQUEST);
    }

    #[monoio::test]
    async fn empty_body_returns_400() {
        let (sender, _rx) = test_queue();
        let req = request(Method::POST, "/loki/api/v1/push", None::<Bytes>);
        let res = handle_request(req, sender).await;
        assert_eq!(res.status(), http::StatusCode::BAD_REQUEST);
    }

    #[monoio::test]
    async fn empty_streams_array_returns_204() {
        // A syntactically valid payload with zero streams is accepted — there's
        // nothing to enqueue, but the request itself is well-formed.
        let (sender, _rx) = test_queue();
        let body = serde_json::to_vec(&PushRequest { tenant: "my-tenant", streams: vec![] }).unwrap();
        let req = request(Method::POST, "/loki/api/v1/push", Some(body));
        let res = handle_request(req, sender).await;
        assert_eq!(res.status(), http::StatusCode::NO_CONTENT);
    }

    // -------------------------------------------------------------------------
    // Loki push endpoint — records actually reach the queue
    // -------------------------------------------------------------------------

    #[monoio::test]
    async fn push_enqueues_one_record_per_log_line() {
        let (sender, rx) = test_queue();

        let mut stream = StreamLabels::new();
        stream.insert("job".to_string(), "svc".to_string());
        let push_req = PushRequest {
            tenant: "my-tenant",
            streams: vec![Stream {
                stream,
                values: vec![
                    ("1000000000000000000".to_string(), "line one".to_string()),
                    ("2000000000000000000".to_string(), "line two".to_string()),
                    ("3000000000000000000".to_string(), "line three".to_string()),
                ],
            }],
        };
        let body = serde_json::to_vec(&push_req).unwrap();
        let req = request(Method::POST, "/loki/api/v1/push", Some(body));
        let res = handle_request(req, sender).await;

        assert_eq!(res.status(), http::StatusCode::NO_CONTENT);
        // Exactly 3 records must be in the channel — one per value.
        assert_eq!(rx.len(), 3);
    }

    #[monoio::test]
    async fn push_enqueued_records_have_correct_fields() {
        let (sender, rx) = test_queue();
        let body = loki_body("1700000000000000000", "my log line", "my-job");
        let req = request(Method::POST, "/loki/api/v1/push", Some(body));
        handle_request(req, sender).await;

        let record = rx.try_recv().expect("expected one record in queue");
        assert_eq!(record.ts_nanos, 1700000000000000000_i64);
        assert_eq!(record.line, "my log line");
        assert_eq!(record.labels, vec![("job".to_string(), "my-job".to_string())]);
    }

    async fn push_enqueued_records_have_correct_tenant() {
        let (sender, rx) = test_queue();
        let body = loki_body("1700000000000000000", "my log line", "my-job");
        let req = request(Method::POST, "/loki/api/v1/push", Some(body));
        handle_request(req, sender).await;

        let record = rx.try_recv().expect("expected one record in queue");
        assert_eq!(record.tenant, "my-tenant");
        assert_eq!(record.job, "my-job");
    }

    #[monoio::test]
    async fn push_multiple_streams_all_records_enqueued() {
        let (sender, rx) = test_queue();

        let mut fe = StreamLabels::new();
        fe.insert("job".to_string(), "frontend".to_string());
        let mut be = StreamLabels::new();
        be.insert("job".to_string(), "backend".to_string());
        let push_req = PushRequest {
            tenant: "my-tenant",
            streams: vec![
                Stream {
                    stream: fe,
                    values: vec![("1000000000000000000".to_string(), "fe".to_string())],
                },
                Stream {
                    stream: be,
                    values: vec![
                        ("2000000000000000000".to_string(), "be1".to_string()),
                        ("3000000000000000000".to_string(), "be2".to_string()),
                    ],
                },
            ],
        };
        let body = serde_json::to_vec(&push_req).unwrap();
        let req = request(Method::POST, "/loki/api/v1/push", Some(body));
        let res = handle_request(req, sender).await;

        assert_eq!(res.status(), http::StatusCode::NO_CONTENT);
        // 1 from frontend + 2 from backend = 3 total
        assert_eq!(rx.len(), 3);
    }

    #[monoio::test]
    async fn invalid_json_enqueues_nothing() {
        let (sender, rx) = test_queue();
        let req = request(
            Method::POST,
            "/loki/api/v1/push",
            Some(b"garbage".as_ref()),
        );
        handle_request(req, sender).await;
        assert_eq!(rx.len(), 0);
    }

    // -------------------------------------------------------------------------
    // Backpressure: full queue returns 503
    // -------------------------------------------------------------------------

    #[monoio::test]
    async fn full_queue_returns_503() {
        // Create a queue with capacity 1 and fill it before the request.
        let (sender, _rx) = queue::create(1);
        let body_prefill = loki_body("1000000000000000000", "filler", "job");
        let req_prefill = request(Method::POST, "/loki/api/v1/push", Some(body_prefill));
        let res_prefill = handle_request(req_prefill, sender.clone()).await;
        assert_eq!(res_prefill.status(), http::StatusCode::NO_CONTENT);

        // Now the queue is full. The next push must be rejected.
        let body = loki_body("2000000000000000000", "overflow", "job");
        let req = request(Method::POST, "/loki/api/v1/push", Some(body));
        let res = handle_request(req, sender).await;
        assert_eq!(res.status(), http::StatusCode::SERVICE_UNAVAILABLE);
    }

    #[monoio::test]
    async fn full_queue_enqueues_nothing_on_overflow() {
        // With capacity 1 already occupied, a second push must not partially
        // enqueue — the queue must stay at exactly 1 record.
        let (sender, rx) = queue::create(1);

        let body1 = loki_body("1000000000000000000", "first", "job");
        handle_request(
            request(Method::POST, "/loki/api/v1/push", Some(body1)),
            sender.clone(),
        )
        .await;
        assert_eq!(rx.len(), 1);

        let body2 = loki_body("2000000000000000000", "second", "job");
        handle_request(
            request(Method::POST, "/loki/api/v1/push", Some(body2)),
            sender,
        )
        .await;
        // Must still be 1 — overflow was rejected in full, not partially.
        assert_eq!(rx.len(), 1);
    }

    // -------------------------------------------------------------------------
    // Integration-style test: real TCP socket
    // -------------------------------------------------------------------------

    #[monoio::test_all(timer_enabled = true)]
    async fn legacy_get_root_over_tcp_returns_200_and_welcome_body() {
        use monoio::io::{AsyncReadRent, AsyncWriteRentExt};
        use monoio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (sender, _rx) = test_queue();

        monoio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let _ = handle_connection(stream, sender).await;
        });

        let mut stream = monoio::net::TcpStream::connect(addr).await.unwrap();
        let req = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        let (res, _) = stream.write_all(req).await;
        res.unwrap();

        let buf = vec![0u8; 1024];
        let (res, buf) = stream.read(buf).await;
        let n = res.unwrap();
        let response = std::str::from_utf8(&buf[..n]).unwrap();

        assert!(
            response.starts_with("HTTP/1.1 200 OK"),
            "status line: {}",
            response
        );
        assert!(
            response.contains("Welcome to Hugi!"),
            "body not found: {}",
            response
        );
    }
}
