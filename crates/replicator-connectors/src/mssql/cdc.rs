use std::cmp::Ordering;
use std::collections::BTreeMap;

use async_trait::async_trait;
use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use tiberius::{ColumnData, Row};

use replicator_core::{
    CanonicalValue, CdcEvent, ChangeOp, EngineKind, EntityRef, RecordKey, ReplicatorError, Result,
    SourcePosition,
};

/// A single row returned from `cdc.fn_cdc_get_all_changes_<capture_instance>`.
#[derive(Debug, Clone, PartialEq)]
pub struct MssqlCdcRow {
    pub capture_instance: String,
    pub entity: EntityRef,
    pub start_lsn: Vec<u8>,
    pub seqval: Vec<u8>,
    pub operation: i32,
    pub update_mask: Option<Vec<u8>>,
    pub columns: BTreeMap<String, CanonicalValue>,
    pub key_columns: Vec<String>,
    pub event_time_micros: Option<i64>,
}

/// Stream of MSSQL CDC row batches for live polling or deterministic test harnesses.
#[async_trait]
pub trait MssqlCdcRowStream: Send + Sync {
    async fn next_rows(
        &mut self,
        checkpoint: Option<&SourcePosition>,
    ) -> Result<Option<Vec<MssqlCdcRow>>>;
}

/// Compares two MSSQL `binary(10)` LSN / seqval values lexicographically (big-endian unsigned).
pub fn compare_lsn(a: &[u8], b: &[u8]) -> Ordering {
    if a.len() == b.len() {
        return a.cmp(b);
    }
    let max_len = a.len().max(b.len());
    let mut pa = vec![0u8; max_len];
    let mut pb = vec![0u8; max_len];
    pa[max_len - a.len()..].copy_from_slice(a);
    pb[max_len - b.len()..].copy_from_slice(b);
    pa.cmp(&pb)
}

/// Formats a `binary(10)` LSN slice as `0x...` lowercase hex.
pub fn format_lsn_hex(lsn: &[u8]) -> String {
    let mut out = String::with_capacity(2 + lsn.len() * 2);
    out.push_str("0x");
    for &b in lsn {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// Parses a `0x...` hex LSN string into a 10-byte big-endian `Vec<u8>`.
pub fn parse_lsn_hex(s: &str) -> Result<Vec<u8>> {
    let trimmed = s.trim();
    let hex = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if !hex.len().is_multiple_of(2) || hex.is_empty() || hex.len() > 20 {
        return Err(ReplicatorError::protocol(format!(
            "invalid MSSQL LSN hex string '{trimmed}'"
        )));
    }
    let mut raw = Vec::with_capacity(hex.len() / 2);
    for pair in hex.as_bytes().as_chunks::<2>().0 {
        let hi = (pair[0] as char)
            .to_digit(16)
            .ok_or_else(|| ReplicatorError::protocol(format!("invalid hex in LSN '{trimmed}'")))?;
        let lo = (pair[1] as char)
            .to_digit(16)
            .ok_or_else(|| ReplicatorError::protocol(format!("invalid hex in LSN '{trimmed}'")))?;
        raw.push(((hi << 4) | lo) as u8);
    }
    if raw.len() < 10 {
        let mut padded = vec![0u8; 10];
        padded[10 - raw.len()..].copy_from_slice(&raw);
        Ok(padded)
    } else {
        Ok(raw)
    }
}

/// Decodes raw MSSQL CDC rows across one or more capture instances into canonical `CdcEvent`s.
pub struct MssqlCdcDecoder;

impl MssqlCdcDecoder {
    pub fn decode_rows(
        mut rows: Vec<MssqlCdcRow>,
        checkpoint: Option<&SourcePosition>,
        seq_in_stream: &mut u64,
    ) -> Result<Vec<CdcEvent>> {
        let cp = match checkpoint {
            Some(SourcePosition::MssqlLsn { start_lsn, seqval }) => {
                Some((start_lsn.as_slice(), seqval.as_slice()))
            }
            Some(other) => {
                return Err(ReplicatorError::config(format!(
                    "MssqlCdcDecoder expected MssqlLsn checkpoint, got {}",
                    other.engine()
                )));
            }
            None => None,
        };

        // Global merge-sort across all capture instances by (start_lsn, seqval, capture_instance, operation)
        rows.sort_by(|a, b| {
            compare_lsn(&a.start_lsn, &b.start_lsn)
                .then_with(|| compare_lsn(&a.seqval, &b.seqval))
                .then_with(|| a.capture_instance.cmp(&b.capture_instance))
                .then_with(|| a.operation.cmp(&b.operation))
        });

        let mut events = Vec::with_capacity(rows.len());
        let mut idx = 0usize;
        while idx < rows.len() {
            let row = &rows[idx];
            let pos_cmp_passes = match cp {
                Some((cp_lsn, cp_seq)) => {
                    matches!(
                        compare_lsn(&row.start_lsn, cp_lsn)
                            .then_with(|| compare_lsn(&row.seqval, cp_seq)),
                        Ordering::Greater
                    )
                }
                None => true,
            };

            match row.operation {
                1 => {
                    // Delete
                    if pos_cmp_passes {
                        let key = build_mssql_key(&row.key_columns, &row.columns);
                        *seq_in_stream += 1;
                        events.push(
                            CdcEvent {
                                seq_in_stream: *seq_in_stream,
                                engine: EngineKind::Mssql,
                                entity: row.entity.clone(),
                                key,
                                op: ChangeOp::Delete {
                                    before: Some(row.columns.clone()),
                                },
                                position: SourcePosition::MssqlLsn {
                                    start_lsn: row.start_lsn.clone(),
                                    seqval: row.seqval.clone(),
                                },
                                event_time_micros: row.event_time_micros,
                                approx_bytes: 0,
                            }
                            .with_computed_size(),
                        );
                    }
                    idx += 1;
                }
                2 => {
                    // Insert
                    if pos_cmp_passes {
                        let key = build_mssql_key(&row.key_columns, &row.columns);
                        *seq_in_stream += 1;
                        events.push(
                            CdcEvent {
                                seq_in_stream: *seq_in_stream,
                                engine: EngineKind::Mssql,
                                entity: row.entity.clone(),
                                key,
                                op: ChangeOp::Insert {
                                    after: row.columns.clone(),
                                },
                                position: SourcePosition::MssqlLsn {
                                    start_lsn: row.start_lsn.clone(),
                                    seqval: row.seqval.clone(),
                                },
                                event_time_micros: row.event_time_micros,
                                approx_bytes: 0,
                            }
                            .with_computed_size(),
                        );
                    }
                    idx += 1;
                }
                3 => {
                    // Before-update; pair with following 4 (after-update) if present
                    let has_paired_after = idx + 1 < rows.len()
                        && rows[idx + 1].operation == 4
                        && rows[idx + 1].capture_instance == row.capture_instance
                        && compare_lsn(&rows[idx + 1].start_lsn, &row.start_lsn) == Ordering::Equal
                        && compare_lsn(&rows[idx + 1].seqval, &row.seqval) == Ordering::Equal;

                    if has_paired_after {
                        let after_row = &rows[idx + 1];
                        if pos_cmp_passes {
                            let key = build_mssql_key(&after_row.key_columns, &after_row.columns);
                            *seq_in_stream += 1;
                            events.push(
                                CdcEvent {
                                    seq_in_stream: *seq_in_stream,
                                    engine: EngineKind::Mssql,
                                    entity: after_row.entity.clone(),
                                    key,
                                    op: ChangeOp::Update {
                                        before: Some(row.columns.clone()),
                                        after: after_row.columns.clone(),
                                        unset_fields: Vec::new(),
                                        is_partial_diff: false,
                                    },
                                    position: SourcePosition::MssqlLsn {
                                        start_lsn: after_row.start_lsn.clone(),
                                        seqval: after_row.seqval.clone(),
                                    },
                                    event_time_micros: after_row
                                        .event_time_micros
                                        .or(row.event_time_micros),
                                    approx_bytes: 0,
                                }
                                .with_computed_size(),
                            );
                        }
                        idx += 2;
                    } else {
                        // Orphaned before-image (should not occur in complete windows)
                        idx += 1;
                    }
                }
                4 => {
                    // Standalone after-update (without 'all update old' before-image)
                    if pos_cmp_passes {
                        let key = build_mssql_key(&row.key_columns, &row.columns);
                        *seq_in_stream += 1;
                        events.push(
                            CdcEvent {
                                seq_in_stream: *seq_in_stream,
                                engine: EngineKind::Mssql,
                                entity: row.entity.clone(),
                                key,
                                op: ChangeOp::Update {
                                    before: None,
                                    after: row.columns.clone(),
                                    unset_fields: Vec::new(),
                                    is_partial_diff: false,
                                },
                                position: SourcePosition::MssqlLsn {
                                    start_lsn: row.start_lsn.clone(),
                                    seqval: row.seqval.clone(),
                                },
                                event_time_micros: row.event_time_micros,
                                approx_bytes: 0,
                            }
                            .with_computed_size(),
                        );
                    }
                    idx += 1;
                }
                other => {
                    return Err(ReplicatorError::protocol(format!(
                        "unexpected MSSQL CDC __$operation value: {other}"
                    )));
                }
            }
        }

        Ok(events)
    }
}

fn build_mssql_key(
    key_columns: &[String],
    columns: &BTreeMap<String, CanonicalValue>,
) -> RecordKey {
    let mut fields = BTreeMap::new();
    for kc in key_columns {
        if let Some((_, v)) = columns.iter().find(|(col, _)| col.eq_ignore_ascii_case(kc)) {
            fields.insert(kc.clone(), v.clone());
        }
    }
    if fields.is_empty() {
        if let Some((k, v)) = columns.iter().find(|(c, _)| c.eq_ignore_ascii_case("id")) {
            fields.insert(k.clone(), v.clone());
        }
    }
    RecordKey::from_fields(fields)
}

/// Converts a `tiberius::Row` from `cdc.fn_cdc_get_all_changes_*` into an `MssqlCdcRow`.
pub fn tiberius_row_to_cdc_row(
    row: &Row,
    capture_instance: &str,
    entity: &EntityRef,
    key_columns: &[String],
) -> Result<MssqlCdcRow> {
    let mut start_lsn = None;
    let mut seqval = None;
    let mut operation = None;
    let mut update_mask = None;
    let mut columns = BTreeMap::new();

    for (col, data) in row.cells() {
        let name = col.name();
        match name {
            "__$start_lsn" => {
                if let ColumnData::Binary(Some(b)) = data {
                    start_lsn = Some(b.to_vec());
                }
            }
            "__$seqval" => {
                if let ColumnData::Binary(Some(b)) = data {
                    seqval = Some(b.to_vec());
                }
            }
            "__$operation" => {
                operation = match data {
                    ColumnData::I32(Some(v)) => Some(*v),
                    ColumnData::I16(Some(v)) => Some(*v as i32),
                    ColumnData::U8(Some(v)) => Some(*v as i32),
                    ColumnData::I64(Some(v)) => Some(*v as i32),
                    _ => None,
                };
            }
            "__$update_mask" => {
                if let ColumnData::Binary(Some(b)) = data {
                    update_mask = Some(b.to_vec());
                }
            }
            "__$command_id" => {}
            _ => {
                columns.insert(name.to_string(), column_data_to_canonical(data));
            }
        }
    }

    let start_lsn = start_lsn.ok_or_else(|| {
        ReplicatorError::protocol(format!(
            "MSSQL CDC row for '{capture_instance}' missing __$start_lsn"
        ))
    })?;
    let seqval = seqval.ok_or_else(|| {
        ReplicatorError::protocol(format!(
            "MSSQL CDC row for '{capture_instance}' missing __$seqval"
        ))
    })?;
    let operation = operation.ok_or_else(|| {
        ReplicatorError::protocol(format!(
            "MSSQL CDC row for '{capture_instance}' missing __$operation"
        ))
    })?;

    Ok(MssqlCdcRow {
        capture_instance: capture_instance.to_string(),
        entity: entity.clone(),
        start_lsn,
        seqval,
        operation,
        update_mask,
        columns,
        key_columns: key_columns.to_vec(),
        event_time_micros: None,
    })
}

/// Converts a `tiberius::ColumnData` to `CanonicalValue`.
pub fn column_data_to_canonical(data: &ColumnData<'_>) -> CanonicalValue {
    match data {
        ColumnData::U8(Some(v)) => CanonicalValue::Int64(i64::from(*v)),
        ColumnData::I16(Some(v)) => CanonicalValue::Int64(i64::from(*v)),
        ColumnData::I32(Some(v)) => CanonicalValue::Int64(i64::from(*v)),
        ColumnData::I64(Some(v)) => CanonicalValue::Int64(*v),
        ColumnData::F32(Some(v)) => CanonicalValue::Float64(f64::from(*v)),
        ColumnData::F64(Some(v)) => CanonicalValue::Float64(*v),
        ColumnData::Bit(Some(b)) => CanonicalValue::Bool(*b),
        ColumnData::String(Some(s)) => CanonicalValue::String(s.to_string()),
        ColumnData::Guid(Some(u)) => CanonicalValue::String(u.to_string()),
        ColumnData::Binary(Some(b)) => CanonicalValue::Bytes(b.to_vec()),
        ColumnData::Numeric(Some(n)) => CanonicalValue::Decimal(n.to_string()),
        ColumnData::Xml(Some(x)) => CanonicalValue::String(x.to_string()),
        ColumnData::DateTime(Some(dt)) => {
            let base = NaiveDate::from_ymd_opt(1900, 1, 1).unwrap();
            let date = base + chrono::Duration::days(i64::from(dt.days()));
            let total_nanos = (u64::from(dt.seconds_fragments()) * 1_000_000_000) / 300;
            let secs = (total_nanos / 1_000_000_000) as u32;
            let nanos = (total_nanos % 1_000_000_000) as u32;
            let time =
                NaiveTime::from_num_seconds_from_midnight_opt(secs, nanos).unwrap_or_default();
            let ndt = NaiveDateTime::new(date, time);
            CanonicalValue::TimestampMicros {
                micros_utc: ndt.and_utc().timestamp_micros(),
                tz_offset_secs: None,
            }
        }
        ColumnData::SmallDateTime(Some(dt)) => {
            let base = NaiveDate::from_ymd_opt(1900, 1, 1).unwrap();
            let date = base + chrono::Duration::days(i64::from(dt.days()));
            let secs = u32::from(dt.seconds_fragments()) * 60;
            let time = NaiveTime::from_num_seconds_from_midnight_opt(secs, 0).unwrap_or_default();
            let ndt = NaiveDateTime::new(date, time);
            CanonicalValue::TimestampMicros {
                micros_utc: ndt.and_utc().timestamp_micros(),
                tz_offset_secs: None,
            }
        }
        ColumnData::Date(Some(d)) => {
            let date = NaiveDate::from_num_days_from_ce_opt(d.days() as i32 + 1)
                .unwrap_or_else(|| NaiveDate::from_ymd_opt(1970, 1, 1).unwrap());
            CanonicalValue::Date(format!(
                "{:04}-{:02}-{:02}",
                date.year(),
                date.month(),
                date.day()
            ))
        }
        ColumnData::Time(Some(t)) => {
            let scale = t.scale().min(9);
            let nanos = t.increments() as u128 * 10u128.pow(9 - u32::from(scale));
            let secs = (nanos / 1_000_000_000) as u32;
            let sub_nanos = (nanos % 1_000_000_000) as u32;
            let nt =
                NaiveTime::from_num_seconds_from_midnight_opt(secs, sub_nanos).unwrap_or_default();
            CanonicalValue::String(format!(
                "{:02}:{:02}:{:02}.{:06}",
                nt.hour(),
                nt.minute(),
                nt.second(),
                nt.nanosecond() / 1000
            ))
        }
        ColumnData::DateTime2(Some(dt2)) => {
            let ndt = tds_datetime2_to_naive(dt2);
            CanonicalValue::TimestampMicros {
                micros_utc: ndt.and_utc().timestamp_micros(),
                tz_offset_secs: None,
            }
        }
        ColumnData::DateTimeOffset(Some(dto)) => {
            let ndt = tds_datetime2_to_naive(&dto.datetime2());
            CanonicalValue::TimestampMicros {
                micros_utc: ndt.and_utc().timestamp_micros(),
                tz_offset_secs: Some(i32::from(dto.offset()) * 60),
            }
        }
        _ => CanonicalValue::Null,
    }
}

fn tds_datetime2_to_naive(dt2: &tiberius::time::DateTime2) -> NaiveDateTime {
    let date = NaiveDate::from_num_days_from_ce_opt(dt2.date().days() as i32 + 1)
        .unwrap_or_else(|| NaiveDate::from_ymd_opt(1970, 1, 1).unwrap());
    let t = dt2.time();
    let scale = t.scale().min(9);
    let nanos = t.increments() as u128 * 10u128.pow(9 - u32::from(scale));
    let secs = (nanos / 1_000_000_000) as u32;
    let sub_nanos = (nanos % 1_000_000_000) as u32;
    let time = NaiveTime::from_num_seconds_from_midnight_opt(secs, sub_nanos).unwrap_or_default();
    NaiveDateTime::new(date, time)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mssql_lsn_hex_and_compare_work() {
        let a = parse_lsn_hex("0x00000027000001a80001").unwrap();
        let b = parse_lsn_hex("0x00000027000001a80005").unwrap();
        assert_eq!(a.len(), 10);
        assert_eq!(compare_lsn(&a, &b), Ordering::Less);
        assert_eq!(format_lsn_hex(&a), "0x00000027000001a80001");
    }

    #[test]
    fn mssql_cdc_decoder_pairs_updates_merges_and_filters_checkpoint() {
        let lsn1 = parse_lsn_hex("0x00000001000000010001").unwrap();
        let seq1 = parse_lsn_hex("0x00000001000000010001").unwrap();
        let seq2 = parse_lsn_hex("0x00000001000000010002").unwrap();

        let rows = vec![
            MssqlCdcRow {
                capture_instance: "dbo_orders".to_string(),
                entity: EntityRef::new(Some("dbo"), "orders"),
                start_lsn: lsn1.clone(),
                seqval: seq2.clone(),
                operation: 4, // out of order input to test global merge-sort!
                update_mask: None,
                columns: BTreeMap::from([
                    ("id".to_string(), CanonicalValue::Int64(10)),
                    (
                        "status".to_string(),
                        CanonicalValue::String("paid".to_string()),
                    ),
                ]),
                key_columns: vec!["id".to_string()],
                event_time_micros: None,
            },
            MssqlCdcRow {
                capture_instance: "dbo_orders".to_string(),
                entity: EntityRef::new(Some("dbo"), "orders"),
                start_lsn: lsn1.clone(),
                seqval: seq1.clone(),
                operation: 2,
                update_mask: None,
                columns: BTreeMap::from([
                    ("id".to_string(), CanonicalValue::Int64(10)),
                    (
                        "status".to_string(),
                        CanonicalValue::String("new".to_string()),
                    ),
                ]),
                key_columns: vec!["id".to_string()],
                event_time_micros: None,
            },
            MssqlCdcRow {
                capture_instance: "dbo_orders".to_string(),
                entity: EntityRef::new(Some("dbo"), "orders"),
                start_lsn: lsn1.clone(),
                seqval: seq2.clone(),
                operation: 3,
                update_mask: None,
                columns: BTreeMap::from([
                    ("id".to_string(), CanonicalValue::Int64(10)),
                    (
                        "status".to_string(),
                        CanonicalValue::String("new".to_string()),
                    ),
                ]),
                key_columns: vec!["id".to_string()],
                event_time_micros: None,
            },
        ];

        let mut seq = 0;
        let cp = SourcePosition::MssqlLsn {
            start_lsn: lsn1.clone(),
            seqval: seq1.clone(),
        };
        let events = MssqlCdcDecoder::decode_rows(rows, Some(&cp), &mut seq).unwrap();
        assert_eq!(events.len(), 1);
        match &events[0].op {
            ChangeOp::Update {
                before: Some(b),
                after,
                ..
            } => {
                assert_eq!(
                    b.get("status"),
                    Some(&CanonicalValue::String("new".to_string()))
                );
                assert_eq!(
                    after.get("status"),
                    Some(&CanonicalValue::String("paid".to_string()))
                );
            }
            other => panic!("expected paired Update, got {other:?}"),
        }
    }
}
