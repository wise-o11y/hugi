//! Hugi – Loki-compatible log ingestor (skeleton).
//!
//! Phase 1 goal: monoio-based HTTP server that accepts Loki Push API
//! requests and validates JSON.

mod ingest;
mod model;

/// Entry point for the Hugi binary.
///
/// Concept: **async main with monoio runtime**
/// We use the `#[monoio::main]` macro instead of the standard `fn main()`
/// so the function can `await` async I/O operations.
#[monoio::main]
async fn main() {
    // TODO: for now, just print a message so we can confirm the binary runs.
    // Later in Phase 1, this will:
    // - bind a TCP listener
    // - accept connections
    // - hand off to an HTTP handler in `ingest::http`.
    println!("Hugi skeleton starting up (no HTTP server yet)...");
}

