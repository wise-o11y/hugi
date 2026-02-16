//! Core data model for Hugi.
//!
//! This is where we define:
//! - Loki Push API payload structs (for JSON deserialization).
//! - Internal `LogRecord` representation used by the rest of the system.

use hashbrown::HashMap;
use serde::{Deserialize, Serialize};

/// Internal representation of a single log entry after parsing.
///
/// Concept: **owned data vs borrowed data**
/// For now we use owned `String`s so records can safely outlive the
/// HTTP request buffers they were parsed from.
#[derive(Debug, Clone)]
pub struct LogRecord {
    pub ts_nanos: i64,
    pub line: String,
    pub labels: Vec<(String, String)>,
}

/// Loki Push API payload root.
///
/// This matches the external JSON shape and is used only at the
/// ingestion boundary.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PushRequest {
    pub streams: Vec<Stream>,
}

/// A single Loki stream (labels + values).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Stream {
    pub stream: HashMap<String, String>,
    pub values: Vec<(String, String)>,
}

impl PushRequest {
    /// Convert the external Loki representation into a flat list of `LogRecord`s.
    ///
    /// TODO: implement this conversion yourself as an exercise in ownership
    /// and iteration over nested structures.
    pub fn into_log_records(self) -> Vec<LogRecord> {
        // TODO:
        // - Iterate over `self.streams`.
        // - For each `Stream`, clone/convert labels into `Vec<(String, String)>`.
        // - For each `(ts_str, line)` in `values`, parse `ts_str` into `i64`
        //   nanoseconds and construct a `LogRecord`.
        //
        // For now, return an empty Vec so the type compiles.
        Vec::new()
    }
}
