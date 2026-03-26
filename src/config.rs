//! Layered configuration: optional `hugi.toml`, environment (`HUGI_*`), then CLI flags.
//!
//! Precedence (low → high): built-in defaults < `./hugi.toml` < optional `--config` file <
//! environment < CLI overrides.

use clap::Parser;
use config::{Config, Environment, File};
use serde::Deserialize;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(name = "hugi", version, about = "Loki-compatible log ingestor → Parquet")]
pub struct Cli {
    /// Extra TOML config file (merged after optional `./hugi.toml`; later wins on keys).
    #[arg(long, env = "HUGI_CONFIG_FILE")]
    pub config: Option<PathBuf>,

    /// Bounded ingest channel capacity (records queued before the writer).
    #[arg(long)]
    pub ingest_queue_capacity: Option<usize>,

    /// Writer batch size (rows per Parquet flush, per tenant/job stream).
    #[arg(long)]
    pub writer_batch_size: Option<usize>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HugiConfig {
    #[serde(default)]
    pub ingest: IngestConfig,
    #[serde(default)]
    pub writer: WriterConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct IngestConfig {
    #[serde(default = "default_queue_capacity")]
    pub queue_capacity: usize,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WriterConfig {
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
}

fn default_queue_capacity() -> usize {
    10_000
}

fn default_batch_size() -> usize {
    500
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            queue_capacity: default_queue_capacity(),
        }
    }
}

impl Default for WriterConfig {
    fn default() -> Self {
        Self {
            batch_size: default_batch_size(),
        }
    }
}

impl HugiConfig {
    pub fn load(cli: &Cli) -> Result<Self, config::ConfigError> {
        let mut builder = Config::builder()
            .set_default("ingest.queue_capacity", default_queue_capacity() as i64)?
            .set_default("writer.batch_size", default_batch_size() as i64)?;

        // Optional repo-local file (not required).
        builder = builder.add_source(File::with_name("hugi").required(false));

        if let Some(path) = &cli.config {
            builder = builder.add_source(File::from(path.as_path()));
        }

        // config-rs: if `prefix_separator` is unset, it defaults to the same as `separator`.
        // With separator "__", only vars like `HUGI__WRITER__BATCH_SIZE` would match — not
        // `HUGI_WRITER__BATCH_SIZE`. Force `HUGI_` as the prefix boundary, `__` for nesting.
        builder = builder.add_source(
            Environment::with_prefix("HUGI")
                .prefix_separator("_")
                .separator("__")
                .try_parsing(true),
        );

        let built = builder.build()?;
        let mut cfg: HugiConfig = built.try_deserialize()?;

        if let Some(v) = cli.ingest_queue_capacity {
            cfg.ingest.queue_capacity = v;
        }
        if let Some(v) = cli.writer_batch_size {
            cfg.writer.batch_size = v;
        }

        if cfg.ingest.queue_capacity == 0 {
            return Err(config::ConfigError::Message(
                "ingest.queue_capacity must be > 0".into(),
            ));
        }
        if cfg.writer.batch_size == 0 {
            return Err(config::ConfigError::Message(
                "writer.batch_size must be > 0".into(),
            ));
        }

        Ok(cfg)
    }
}
