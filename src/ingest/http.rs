//! HTTP ingestion skeleton for Hugi.
//!
//! This module will eventually host:
//! - A minimal HTTP/1.1 parser for requests.
//! - Handling of `POST /loki/api/v1/push`.
//! - JSON parsing of Loki Push API payloads into internal types.

use monoio::net::TcpStream;

/// Handle a single TCP connection.
///
/// Concept: **ownership & borrowing with async I/O**
/// We take ownership of `stream` so this task "owns" the socket.
/// Inside the function, we'll later borrow buffers mutably while reading/writing.
pub async fn handle_connection(_stream: TcpStream) {
    // TODO:
    // 1. Read bytes from the stream into a buffer.
    // 2. Parse a minimal HTTP/1.1 request (method, path, headers, body).
    // 3. If path is `/loki/api/v1/push`, parse JSON body into Loki types.
    // 4. For now, just validate JSON and return a 204 or 400.
    //
    // Leave unimplemented for now so you can fill this in as you learn monoio:
    // unimplemented!("HTTP handling not implemented yet");
}

