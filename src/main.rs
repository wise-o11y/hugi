//! Hugi – Loki-compatible log ingestor (skeleton).
//!
//! Phase 1 goal: monoio-based HTTP server that accepts Loki Push API
//! requests and validates JSON.

use crate::config::{Cli, HugiConfig};
use crate::ingest::http::handle_connection;
use crate::ingest::queue;
use clap::Parser;
use monoio::net::TcpListener;
use tracing::info;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{fmt, EnvFilter};

mod config;
mod ingest;
mod model;
mod writer;

fn init_tracing() {
    // Default `info`: startup and warnings; use `RUST_LOG=hugi=debug` for per-request / writer detail.
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    match std::env::var("RUST_LOG_FORMAT").as_deref() {
        Ok("json") => {
            tracing_subscriber::registry()
                .with(filter)
                .with(fmt::layer().json())
                .init();
        }
        Ok("compact") => {
            tracing_subscriber::registry()
                .with(filter)
                .with(fmt::layer().compact())
                .init();
        }
        Ok("pretty") => {
            tracing_subscriber::registry()
                .with(filter)
                .with(fmt::layer().pretty())
                .init();
        }
        _ => {
            // by default use json
            tracing_subscriber::registry()
                .with(filter)
                .with(fmt::layer().json())
                .init();
        }
    };
}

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

    init_tracing();

    let cli = Cli::parse();
    let cfg = HugiConfig::load(&cli).unwrap_or_else(|e| {
        eprintln!("configuration error: {e}");
        std::process::exit(1);
    });

    info!(
        ingest_queue_capacity = cfg.ingest.queue_capacity,
        writer_batch_size = cfg.writer.batch_size,
        "Loaded configuration",
    );

    // Create the bounded ingest queue. The sender goes to every HTTP connection;
    // the receiver goes to the writer worker.
    let (sender, receiver) = queue::create(cfg.ingest.queue_capacity);

    // Spawn the writer worker. It runs until all senders are dropped (shutdown).
    monoio::spawn(queue::run_writer(receiver, cfg.writer.batch_size));

    let listener = TcpListener::bind("0.0.0.0:8084").unwrap();
    info!(address = "0.0.0.0:8084", "Starting server on port 8084...");

    let ctrl_c = monoio::utils::CtrlC::new().unwrap();
    let mut ctrl_c = std::pin::pin!(ctrl_c);

    loop {
        monoio::select! {
             acc_result = listener.accept() => {
                let (stream, _) = acc_result.unwrap();
                // Clone the sender for this connection — O(1) refcount bump.
                let sender = sender.clone();
                monoio::spawn(async move {
                    if let Err(e) = handle_connection(stream, sender).await {
                        eprintln!("Error handling connection: {:?}", e);
                    }
                });
            }

            _ = &mut ctrl_c => {
                info!("Ctrl-C received, stopping server.");
                break;
            }
        }
    }
}
