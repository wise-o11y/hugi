//! Hugi – Loki-compatible log ingestor (skeleton).
//!
//! Phase 1 goal: monoio-based HTTP server that accepts Loki Push API
//! requests and validates JSON.

use crate::ingest::http::handle_connection;
use monoio::net::TcpListener;

mod ingest;
mod model;

/// Entry point for the Hugi binary.
///
/// Concept: **async main with monoio runtime**
/// We use the `#[monoio::main]` macro instead of the standard `fn main()`
/// so the function can `await` async I/O operations.
#[monoio::main(timer_enabled = true)]
async fn main() {
    // TODO: for now, just print a message so we can confirm the binary runs.
    // Later in Phase 1, this will:
    // - bind a TCP listener
    // - accept connections
    // - hand off to an HTTP handler in `ingest::http`.
    let listener = TcpListener::bind("0.0.0.0:8084").unwrap();
    println!("Starting server on port 8084...");

    let ctrl_c = monoio::utils::CtrlC::new().unwrap();
    let mut ctrl_c = std::pin::pin!(ctrl_c);

    loop {
        monoio::select! {
             acc_result = listener.accept() => {
                let (stream, _) = acc_result.unwrap();
                monoio::spawn(async move {
                    if let Err(e) = handle_connection(stream).await {
                        eprintln!("Error handling connection: {:?}", e);
                    }
                });
            }

            _ = &mut ctrl_c => {
                println!("Ctrl-C received, stopping server.");
                break;
            }
        }
    }
}
