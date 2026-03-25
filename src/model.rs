//! Core data model for Hugi.
//!
//! This is where we define:
//! - Loki Push API payload structs (for JSON deserialization).
//! - Internal `LogRecord` representation used by the rest of the system.

use hashbrown::HashMap;
use serde::{Deserialize, Serialize};

/// Loki stream label set (`stream` JSON object). `hashbrown` on the ingest hot path (monoio: one writer / core).
pub type StreamLabels = HashMap<String, String>;

/// Internal representation of a single log entry after parsing.
///
/// Concept: **owned data vs borrowed data**
/// For now we use owned `String`s so records can safely outlive the
/// HTTP request buffers they were parsed from.
#[derive(Debug, Clone)]
pub struct LogRecord {
    pub ts_nanos: i64,
    pub tenant: String,
    pub job: String,
    pub line: String,
    pub labels: Vec<(String, String)>,
}

fn default_empty_tenant() -> &'static str {
    ""
}

/// Loki Push API payload root.
///
/// This matches the external JSON shape and is used only at the
/// ingestion boundary.
///
/// Real Loki clients (Promtail, Grafana Agent, xk6-loki, etc.) send only
/// `streams` in the body; the tenant is taken from `X-Scope-Orgid`. Serde must
/// not require `tenant` in JSON — see `http::handle_push_request`, which fills
/// it from that header after parse.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PushRequest<'a> {
    #[serde(borrow, default = "default_empty_tenant")]
    pub tenant: &'a str,
    pub streams: Vec<Stream>,
}

/// A single Loki stream (labels + values).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Stream {
    pub stream: StreamLabels,
    pub values: Vec<(String, String)>,
}

impl<'a> PushRequest<'a> {
    /// Convert the external Loki representation into a flat list of `LogRecord`s.
    ///
    /// Each `Stream` carries a label set and N `(timestamp, line)` pairs. We
    /// flatten that into N `LogRecord`s, each with its own copy of the labels.
    pub fn into_log_records(self) -> Vec<LogRecord> {
        let mut records = Vec::new();

        // `self` is consumed here, so we can move strings out without cloning.
        for stream in self.streams {
            // Trim keys so buggy clients (e.g. xk6-loki JSON) cannot smuggle leading
            // spaces; Loki label names must not contain surrounding whitespace.
            let labels: Vec<(String, String)> = stream
                .stream
                .into_iter()
                .map(|(k, v)| (k.trim().to_string(), v))
                .collect();

            for (ts_str, line) in stream.values {
                // Loki timestamps are nanosecond Unix epoch as a decimal string.
                // `.parse()` returns a Result; fall back to 0 on malformed input.
                let ts_nanos: i64 = ts_str.parse().unwrap_or(0);

                records.push(LogRecord {
                    ts_nanos,
                    tenant: self.tenant.to_string().clone(),
                    job: labels.iter().find(|(k, _)| k == "job").map(|(_, v)| v.clone()).unwrap_or_default(),
                    line,                   // moved out of the tuple — no clone needed
                    labels: labels.clone(), // each record needs its own copy
                });
            }
        }

        records
    }
}

// -----------------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // Convenience: build a Stream with one label pair and any number of values.
    fn stream(label_k: &str, label_v: &str, values: Vec<(&str, &str)>) -> Stream {
        let mut map = StreamLabels::new();
        map.insert(label_k.to_string(), label_v.to_string());
        Stream {
            stream: map,
            values: values
                .into_iter()
                .map(|(ts, line)| (ts.to_string(), line.to_string()))
                .collect(),
        }
    }

    #[test]
    fn push_request_deserializes_without_tenant_like_loki_clients() {
        let json = r#"{"streams":[]}"#;
        let req: PushRequest<'_> = serde_json::from_str(json).unwrap();
        assert_eq!(req.tenant, "");
        assert!(req.streams.is_empty());
    }

    #[test]
    fn empty_push_request_yields_no_records() {
        let req = PushRequest {
            tenant: "t1",
            streams: vec![],
        };
        assert!(req.into_log_records().is_empty());
    }

    #[test]
    fn stream_with_no_values_yields_no_records() {
        let req = PushRequest {
            tenant: "t1",
            streams: vec![stream("job", "test", vec![])],
        };
        assert!(req.into_log_records().is_empty());
    }

    #[test]
    fn single_stream_single_value_parses_correctly() {
        let req = PushRequest {
            tenant: "t1",
            streams: vec![stream(
                "job",
                "test",
                vec![("1700000000000000000", "hello")],
            )],
        };
        let records = req.into_log_records();

        assert_eq!(records.len(), 1);
        assert_eq!(records[0].ts_nanos, 1700000000000000000_i64);
        assert_eq!(records[0].line, "hello");
        assert_eq!(
            records[0].labels,
            vec![("job".to_string(), "test".to_string())]
        );
    }

    #[test]
    fn single_stream_multiple_values_all_share_same_labels() {
        let req = PushRequest {
            tenant: "t1",
            streams: vec![stream(
                "app",
                "api",
                vec![
                    ("1000000000000000000", "line one"),
                    ("2000000000000000000", "line two"),
                    ("3000000000000000000", "line three"),
                ],
            )],
        };
        let records = req.into_log_records();

        assert_eq!(records.len(), 3);
        assert_eq!(records[0].ts_nanos, 1000000000000000000_i64);
        assert_eq!(records[1].ts_nanos, 2000000000000000000_i64);
        assert_eq!(records[2].ts_nanos, 3000000000000000000_i64);
        assert_eq!(records[0].line, "line one");
        assert_eq!(records[1].line, "line two");
        assert_eq!(records[2].line, "line three");

        // Each record carries an independent copy of the same labels.
        let expected = vec![("app".to_string(), "api".to_string())];
        assert_eq!(records[0].labels, expected);
        assert_eq!(records[1].labels, expected);
        assert_eq!(records[2].labels, expected);
    }

    #[test]
    fn multiple_streams_are_flattened_into_one_vec() {
        let req = PushRequest {
            tenant: "t1",
            streams: vec![
                stream("job", "frontend", vec![("1000000000000000000", "fe log")]),
                stream("job", "backend", vec![("2000000000000000000", "be log")]),
            ],
        };
        let records = req.into_log_records();

        assert_eq!(records.len(), 2);

        // Records come out in stream order.
        assert_eq!(records[0].line, "fe log");
        assert_eq!(
            records[0].labels,
            vec![("job".to_string(), "frontend".to_string())]
        );

        assert_eq!(records[1].line, "be log");
        assert_eq!(
            records[1].labels,
            vec![("job".to_string(), "backend".to_string())]
        );
    }

    #[test]
    fn malformed_timestamp_falls_back_to_zero() {
        let req = PushRequest {
            tenant: "t1",
            streams: vec![stream("job", "test", vec![("not-a-number", "some log")])],
        };
        let records = req.into_log_records();

        assert_eq!(records.len(), 1);
        assert_eq!(records[0].ts_nanos, 0);
        assert_eq!(records[0].line, "some log");
    }

    #[test]
    fn stream_with_no_labels_produces_records_with_empty_label_vec() {
        let req = PushRequest {
            tenant: "t1",
            streams: vec![Stream {
                stream: StreamLabels::new(),
                values: vec![("1000000000000000000".to_string(), "bare log".to_string())],
            }],
        };
        let records = req.into_log_records();

        assert_eq!(records.len(), 1);
        assert!(records[0].labels.is_empty());
    }

    #[test]
    fn label_keys_are_trimmed() {
        let mut map = StreamLabels::new();
        map.insert(" job".to_string(), "my-job".to_string());
        map.insert("env ".to_string(), "dev".to_string());
        let req = PushRequest {
            tenant: "t1",
            streams: vec![Stream {
                stream: map,
                values: vec![("1700000000000000000".to_string(), "hello".to_string())],
            }],
        };
        let records = req.into_log_records();

        assert_eq!(records.len(), 1);
        assert_eq!(records[0].job, "my-job");
        assert!(records[0].labels.contains(&("job".to_string(), "my-job".to_string())));
        assert!(records[0].labels.contains(&("env".to_string(), "dev".to_string())));
    }
}
