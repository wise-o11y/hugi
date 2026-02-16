//! HTTP ingestion skeleton for Hugi.
//!
//! This module will eventually host:
//! - A minimal HTTP/1.1 parser for requests.
//! - Handling of `POST /loki/api/v1/push`.
//! - JSON parsing of Loki Push API payloads into internal types.

use std::time::Duration;

use bytes::Bytes;
use monoio::io::{sink::Sink, stream::Stream};
use monoio::net::TcpStream;
use monoio_http::common::{error::HttpError, request::Request, response::Response};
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
                let resp: Response<Payload> = handle_request(req);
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
pub(crate) fn handle_request(req: Request) -> Response<Payload> {
    use http::Method;

    match (req.method(), req.uri().path()) {
        (&Method::GET, "/") => ok(Bytes::from_static(b"Welcome to Hugi!")),
        (&Method::POST, "/ping") => ok(Bytes::from_static(b"Pong!")),
        (&Method::POST, "/loki/api/v1/push") => ok(Bytes::from_static(b"")),
        _ => not_found(),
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
    use http::Method;

    /// Build a request with no body for testing. Same idea as building
    /// *http.Request in Go tests.
    fn request(method: Method, path: &str) -> Request {
        http::Request::builder()
            .method(method)
            .uri(path)
            .body(Payload::None)
            .unwrap()
    }

    #[test]
    fn get_root_returns_ok() {
        let req = request(Method::GET, "/");
        let res = handle_request(req);
        assert_eq!(res.status(), http::StatusCode::OK);
    }

    #[test]
    fn post_ping_returns_ok() {
        let req = request(Method::POST, "/ping");
        let res = handle_request(req);
        assert_eq!(res.status(), http::StatusCode::OK);
    }

    #[test]
    fn unknown_path_returns_not_found() {
        let req = request(Method::GET, "/unknown");
        let res = handle_request(req);
        assert_eq!(res.status(), http::StatusCode::NOT_FOUND);
    }

    #[test]
    fn wrong_method_on_root_returns_not_found() {
        let req = request(Method::POST, "/");
        let res = handle_request(req);
        assert_eq!(res.status(), http::StatusCode::NOT_FOUND);
    }

    #[test]
    fn loki_endpoint_respond_ok() {
        let req = request(Method::POST, "/loki/api/v1/push");
        let res = handle_request(req);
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

        assert!(response.starts_with("HTTP/1.1 200 OK"), "status line: {}", response);
        assert!(
            response.contains("Welcome to Hugi!"),
            "body not found: {}",
            response
        );
    }
}