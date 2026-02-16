//! HTTP ingestion skeleton for Hugi.
//!
//! This module will eventually host:
//! - A minimal HTTP/1.1 parser for requests.
//! - Handling of `POST /loki/api/v1/push`.
//! - JSON parsing of Loki Push API payloads into internal types.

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
/// Uses monoio-http’s **Stream** (decoder) + **Sink** (encoder) pattern: there is no
/// standalone `ResponseEncoder`. You give the write half to `GenericEncoder`, then
/// send full `Response` values with `encoder.send(resp).await`; the encoder
/// serializes and writes them.
pub async fn handle_connection(stream: TcpStream) -> Result<(), HttpError> {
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
                let resp: Response<Payload> = handle_request(req).await;
                codec.send(resp).await?;
                Sink::<Response<Payload>>::flush(&mut codec).await?;
            }
        }
    }
}

/// Build a response for the given request.
///
/// TODO: check method/path; for `POST /loki/api/v1/push` read body, parse JSON,
/// convert to `LogRecord`s, then return 204 or 400.
///
/// Made `pub(crate)` so tests can call it without going through the network.
pub(crate) async fn handle_request(req: Request) -> Response<Payload> {
    use http::Method;

    match (req.method(), req.uri().path()) {
        (&Method::GET, "/") => ok(Bytes::from_static(b"Welcome to Hugi!")),
        (&Method::POST, "/ping") => ok(Bytes::from_static(b"Pong!")),
        (&Method::POST, "/loki/api/v1/push") => {
            tracing::info!("Matched POST /loki/api/v1/push, handling push request");
            handle_push_request(req).await
        }
        _ => not_found(),
    }
}

async fn handle_push_request(req: Request) -> Response<Payload> {
    tracing::info!("handle_push_request: entered");
    let body = req.into_body();

    let bytes = read_body_bytes(body).await.unwrap_or_default();
    tracing::info!(body_len = bytes.len(), "Parsing Loki push body");
    let push_req = match serde_json::from_slice::<model::PushRequest>(&bytes) {
        Ok(req) => req,
        Err(e) => {
            tracing::error!("Failed to parse JSON: {}", e);
            return bad_request("Invalid JSON payload", http::StatusCode::BAD_REQUEST);
        }
    };

    // for now, just log the parsed request and return 204. Later, we'll convert
    // the `PushRequest` into `LogRecord`s and send them to the queue.
    tracing::info!("Received Loki PushRequest: {:?}", push_req);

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
    use crate::model::PushRequest;
    use hashbrown::HashMap;
    use http::Method;

    /// Build a request with no body for testing. Same idea as building
    /// *http.Request in Go tests.
    fn request(method: Method, path: &str, body: Option<impl Into<Bytes>>) -> Request {
        let payload = match body {
            Some(bytes) => {
                let resp_body = bytes.into();
                Payload::Fixed(FixedPayload::new(resp_body))
            }
            None => Payload::None,
        };
        http::Request::builder()
            .method(method)
            .uri(path)
            .body(payload)
            .unwrap()
    }

    #[monoio::test]
    async fn get_root_returns_ok() {
        let req = request(Method::GET, "/", None::<Bytes>);
        let res = handle_request(req).await;
        assert_eq!(res.status(), http::StatusCode::OK);
    }

    #[monoio::test]
    async fn post_ping_returns_ok() {
        let req = request(Method::POST, "/ping", None::<Bytes>);
        let res = handle_request(req).await;
        assert_eq!(res.status(), http::StatusCode::OK);
    }

    #[monoio::test]
    async fn unknown_path_returns_not_found() {
        let req = request(Method::GET, "/unknown", None::<Bytes>);
        let res = handle_request(req).await;
        assert_eq!(res.status(), http::StatusCode::NOT_FOUND);
    }

    #[monoio::test]
    async fn wrong_method_on_root_returns_not_found() {
        let req = request(Method::POST, "/", None::<Bytes>);
        let res = handle_request(req).await;
        assert_eq!(res.status(), http::StatusCode::NOT_FOUND);
    }

    #[monoio::test]
    async fn loki_endpoint_respond_ok() {
        let push_req = PushRequest {
            streams: vec![model::Stream {
                stream: HashMap::from([
                    ("job".to_string(), "test".to_string()),
                    ("instance".to_string(), "localhost".to_string()),
                ]),
                values: vec![
                    ("timestamp".to_string(), "1234567890".to_string()),
                    ("line".to_string(), "This is a log line".to_string()),
                ],
            }],
        };
        let body = serde_json::to_vec(&push_req).unwrap();

        let req = request(Method::POST, "/loki/api/v1/push", Some(body));
        let res = handle_request(req);

        assert_eq!(res.await.status(), http::StatusCode::NO_CONTENT);
    }

    // -------------------------------------------------------------------------
    // Integration-style test
    // -------------------------------------------------------------------------

    #[monoio::test_all(timer_enabled = true)]
    async fn get_root_over_tcp_returns_200_and_welcome_body() {
        use monoio::io::{AsyncReadRent, AsyncWriteRentExt};
        use monoio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        monoio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let _ = handle_connection(stream).await;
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
