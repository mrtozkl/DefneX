//! Decode only after the compressed object has passed size and digest checks.
use std::{collections::BTreeMap, io::Read};

use flate2::bufread::GzDecoder;
use replicator_core::{ReplicatorError, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::pack::MAX_BYTES;

// Explicit ID fields also reject duplicate JSON keys. Preserve the other
// columns for an exact comparison with the locked PostgreSQL rows.
#[derive(Deserialize, Serialize)]
struct Audit {
    event_id: i64,
    payload: String,
    #[serde(flatten)]
    fields: BTreeMap<String, Value>,
}

#[derive(Deserialize, Serialize)]
struct Run {
    run_id: i64,
    pipeline_id: String,
    #[serde(flatten)]
    fields: BTreeMap<String, Value>,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
enum Envelope {
    Audit {
        format: String,
        record: Audit,
    },
    Runs {
        format: String,
        record: Run,
        events: Vec<Value>,
    },
}

fn invalid() -> ReplicatorError {
    ReplicatorError::fatal("Archive does not match the expected gzip JSONL batch")
}

pub(super) fn decode(
    bytes: Vec<u8>,
    kind: &str,
    expected_count: i64,
) -> Result<BTreeMap<i64, Value>> {
    if !(1..=10_000).contains(&expected_count) || !matches!(kind, "audit" | "runs") {
        return Err(invalid());
    }
    // Read one byte beyond the writer's budget (including line endings).
    // bufread leaves trailing bytes and additional gzip members detectable.
    let mut decoder = GzDecoder::new(bytes.as_slice());
    let mut raw = Vec::new();
    decoder
        .by_ref()
        .take((MAX_BYTES + 1) as u64)
        .read_to_end(&mut raw)
        .map_err(|_| invalid())?;
    if raw.len() > MAX_BYTES || !decoder.get_ref().is_empty() || raw.contains(&b'\r') {
        return Err(invalid());
    }

    let mut records = BTreeMap::new();
    let lines = raw.strip_suffix(b"\n").ok_or_else(invalid)?;
    for line in lines.split(|b| *b == b'\n') {
        if records.len() >= expected_count as usize {
            return Err(invalid());
        }
        let envelope: Envelope = serde_json::from_slice(line).map_err(|_| invalid())?;
        let (format, id) = match &envelope {
            Envelope::Audit { format, record } if kind == "audit" => (format, record.event_id),
            Envelope::Runs {
                format,
                record,
                events,
            } if kind == "runs" => {
                if events.is_empty()
                    || events.iter().any(|event| {
                        event["run_id"].as_i64() != Some(record.run_id)
                            || event["job_id"].as_str() != Some(record.pipeline_id.as_str())
                    })
                {
                    return Err(invalid());
                }
                (format, record.run_id)
            }
            _ => return Err(invalid()),
        };
        if format != "defnex.logs.v1" || id <= 0 {
            return Err(invalid());
        }
        let value = serde_json::to_value(envelope).map_err(|_| invalid())?;
        if records.insert(id, value).is_some() {
            return Err(invalid());
        }
    }
    if records.len() != expected_count as usize {
        return Err(invalid());
    }
    Ok(records)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{write::GzEncoder, Compression};
    use std::io::Write;

    const AUDIT: &str = r#"{"format":"defnex.logs.v1","kind":"audit","record":{"event_id":5,"payload":"işlem\nok","archived_at":"2026-01-01"}}"#;
    const RUN: &str = r#"{"format":"defnex.logs.v1","kind":"runs","record":{"run_id":9,"pipeline_id":"orders","takeover_of":null},"events":[{"run_id":9,"job_id":"orders","phase":1},{"run_id":9,"job_id":"orders","phase":6}]}"#;

    fn gzip(raw: &[u8]) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(raw).unwrap();
        encoder.finish().unwrap()
    }

    #[test]
    fn retains_full_rows_and_ordered_worker_events() {
        for (kind, id, line) in [("audit", 5, AUDIT), ("runs", 9, RUN)] {
            let decoded = decode(gzip(format!("{line}\n").as_bytes()), kind, 1).unwrap();
            assert_eq!(decoded[&id], serde_json::from_str::<Value>(line).unwrap());
        }
        let other = AUDIT.replace(":5", ":2");
        let bytes = gzip(format!("{AUDIT}\n{other}\n").as_bytes());
        let decoded = decode(bytes, "audit", 2).unwrap();
        assert_eq!(decoded.keys().copied().collect::<Vec<_>>(), [2, 5]);
    }

    #[test]
    fn rejects_bad_metadata_ids_or_events_without_echoing_data() {
        let bytes = gzip(format!("{AUDIT}\n").as_bytes());
        for (kind, count) in [("runs", 1), ("unknown", 1), ("audit", 0), ("audit", 2)] {
            assert!(decode(bytes.clone(), kind, count).is_err());
        }
        assert!(decode(gzip(format!("{AUDIT}\n{AUDIT}\n").as_bytes()), "audit", 2).is_err());
        for bad in [
            AUDIT.replace("v1", "v2"),
            AUDIT.replace("event_id", "run_id"),
            AUDIT.replace(":5", ":0"),
            AUDIT.replace(":5", ":\"5\""),
            AUDIT.replace(":5", ":4,\"event_id\":5"),
            AUDIT.replace("\"kind\"", "\"extra\":null,\"kind\""),
        ] {
            let err = decode(gzip(format!("{bad}\n").as_bytes()), "audit", 1).unwrap_err();
            assert!(!err.message.contains("işlem"));
        }
        for bad in [
            RUN.replacen(":9", ":8", 1),
            RUN.replace("events", "logs"),
            RUN.replace("job_id", "job"),
        ] {
            assert!(decode(gzip(format!("{bad}\n").as_bytes()), "runs", 1).is_err());
        }
    }

    #[test]
    fn rejects_incomplete_or_extra_json_and_gzip_data() {
        assert!(decode(gzip(b"\xff\n"), "audit", 1).is_err());
        for suffix in ["", "\r\n", "\n\n", " {}\n", "\ninvalid\n"] {
            assert!(decode(gzip(format!("{AUDIT}{suffix}").as_bytes()), "audit", 1).is_err());
        }
        let bytes = gzip(format!("{AUDIT}\n").as_bytes());
        let mut corrupt = bytes.clone();
        let crc = corrupt.len() - 8;
        corrupt[crc] ^= 1;
        for bad in [
            corrupt,
            bytes[..bytes.len() - 1].to_vec(),
            [bytes.as_slice(), b"x"].concat(),
            [bytes.as_slice(), &gzip(b"")].concat(),
        ] {
            assert!(decode(bad, "audit", 1).is_err());
        }
    }

    #[test]
    fn decompressed_limit_includes_final_newline() {
        let mut raw = AUDIT.as_bytes().to_vec();
        raw.resize(MAX_BYTES - 1, b' ');
        raw.push(b'\n');
        assert!(decode(gzip(&raw), "audit", 1).is_ok());
        raw[MAX_BYTES - 1] = b' ';
        raw.push(b'\n');
        assert!(decode(gzip(&raw), "audit", 1).is_err());
    }
}
