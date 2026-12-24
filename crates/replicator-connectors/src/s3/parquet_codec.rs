use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::{BooleanBuilder, Float64Builder, Int64Builder, StringBuilder};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use replicator_core::{
    CanonicalValue, CdcEvent, ChangeOp, EngineKind, EntityRef, MappedChangeOp, MappedRecord,
    RecordKey, ReplicatorError, Result, SourcePosition,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColKind {
    Bool,
    Int64,
    Float64,
    Utf8,
}

/// Encode a slice of `MappedRecord`s into a Snappy-compressed Apache Parquet byte buffer.
pub fn encode_records_to_parquet(records: &[&MappedRecord], batch_seq: u64) -> Result<Vec<u8>> {
    if records.is_empty() {
        return Err(ReplicatorError::fatal(
            "cannot encode empty batch to parquet",
        ));
    }

    let mut col_kinds: BTreeMap<String, ColKind> = BTreeMap::new();
    let mut rows: Vec<(&str, BTreeMap<String, CanonicalValue>)> = Vec::with_capacity(records.len());

    for rec in records {
        let (op_str, map) = match &rec.op {
            MappedChangeOp::Insert { after } => ("INSERT", after.clone()),
            MappedChangeOp::Update { after, .. } => ("UPDATE", after.clone()),
            MappedChangeOp::Delete { .. } => ("DELETE", rec.key.fields.clone()),
        };
        for (k, v) in &map {
            let kind = infer_col_kind(v);
            col_kinds
                .entry(k.clone())
                .and_modify(|existing| *existing = widen_kind(*existing, kind))
                .or_insert(kind);
        }
        rows.push((op_str, map));
    }

    let mut fields: Vec<Field> = col_kinds
        .iter()
        .map(|(name, kind)| Field::new(name, to_arrow_type(*kind), true))
        .collect();
    fields.push(Field::new("_cdc_op", DataType::Utf8, false));
    fields.push(Field::new("_cdc_batch_seq", DataType::Int64, false));

    let schema = Arc::new(Schema::new(fields));
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());

    for (name, kind) in &col_kinds {
        match kind {
            ColKind::Bool => {
                let mut b = BooleanBuilder::with_capacity(rows.len());
                for (_, map) in &rows {
                    match map.get(name) {
                        Some(CanonicalValue::Bool(v)) => b.append_value(*v),
                        _ => b.append_null(),
                    }
                }
                arrays.push(Arc::new(b.finish()));
            }
            ColKind::Int64 => {
                let mut b = Int64Builder::with_capacity(rows.len());
                for (_, map) in &rows {
                    match map.get(name) {
                        Some(CanonicalValue::Int64(v)) => b.append_value(*v),
                        Some(CanonicalValue::UInt64(v)) => b.append_value(*v as i64),
                        _ => b.append_null(),
                    }
                }
                arrays.push(Arc::new(b.finish()));
            }
            ColKind::Float64 => {
                let mut b = Float64Builder::with_capacity(rows.len());
                for (_, map) in &rows {
                    match map.get(name) {
                        Some(CanonicalValue::Float64(v)) => b.append_value(*v),
                        Some(CanonicalValue::Int64(v)) => b.append_value(*v as f64),
                        Some(CanonicalValue::UInt64(v)) => b.append_value(*v as f64),
                        _ => b.append_null(),
                    }
                }
                arrays.push(Arc::new(b.finish()));
            }
            ColKind::Utf8 => {
                let mut b = StringBuilder::with_capacity(rows.len(), rows.len() * 16);
                for (_, map) in &rows {
                    match map.get(name) {
                        Some(CanonicalValue::Null) | None => b.append_null(),
                        Some(v) => b.append_value(canonical_to_utf8(v)),
                    }
                }
                arrays.push(Arc::new(b.finish()));
            }
        }
    }

    let mut op_builder = StringBuilder::with_capacity(rows.len(), rows.len() * 8);
    let mut seq_builder = Int64Builder::with_capacity(rows.len());
    for (op_str, _) in &rows {
        op_builder.append_value(op_str);
        seq_builder.append_value(batch_seq as i64);
    }
    arrays.push(Arc::new(op_builder.finish()));
    arrays.push(Arc::new(seq_builder.finish()));

    let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)
        .map_err(|e| ReplicatorError::fatal(format!("failed to build Arrow RecordBatch: {e}")))?;

    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let mut buf = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props))
            .map_err(|e| ReplicatorError::fatal(format!("failed to create Parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| ReplicatorError::fatal(format!("failed to write Parquet batch: {e}")))?;
        writer
            .close()
            .map_err(|e| ReplicatorError::fatal(format!("failed to close Parquet writer: {e}")))?;
    }
    Ok(buf)
}

/// Decode a Parquet byte buffer into `CdcEvent`s.
pub fn decode_parquet_to_events(
    bucket: &str,
    key: &str,
    default_entity: &str,
    bytes: &[u8],
    seq: &mut u64,
) -> Result<Vec<CdcEvent>> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(bytes))
        .map_err(|e| ReplicatorError::fatal(format!("invalid Parquet file '{key}': {e}")))?
        .build()
        .map_err(|e| ReplicatorError::fatal(format!("failed to build Parquet reader: {e}")))?;

    let entity = infer_entity_from_key(key, default_entity);
    let mut out = Vec::new();

    for batch_res in reader {
        let batch =
            batch_res.map_err(|e| ReplicatorError::fatal(format!("Parquet read error: {e}")))?;
        let schema = batch.schema();

        for row_idx in 0..batch.num_rows() {
            let mut fields = BTreeMap::new();
            let mut op_str = "INSERT".to_string();

            for (col_idx, field) in schema.fields().iter().enumerate() {
                let col = batch.column(col_idx);
                if col.is_null(row_idx) {
                    continue;
                }
                let val = extract_arrow_cell(col.as_ref(), row_idx);
                if field.name() == "_cdc_op" {
                    if let CanonicalValue::String(s) = val {
                        op_str = s.to_ascii_uppercase();
                    }
                    continue;
                }
                if field.name() == "_cdc_batch_seq" {
                    continue;
                }
                fields.insert(field.name().clone(), val);
            }

            let rec_key = derive_record_key(&fields, key, out.len());
            *seq += 1;
            let op = match op_str.as_str() {
                "UPDATE" => ChangeOp::Update {
                    before: None,
                    after: fields,
                    unset_fields: Vec::new(),
                    is_partial_diff: false,
                },
                "DELETE" => ChangeOp::Delete {
                    before: Some(fields),
                },
                _ => ChangeOp::Insert { after: fields },
            };

            out.push(CdcEvent {
                seq_in_stream: *seq,
                engine: EngineKind::S3,
                position: SourcePosition::S3Object {
                    bucket: bucket.to_string(),
                    last_key: key.to_string(),
                    last_seq: *seq,
                    record_offset: Some(out.len() as u64 + 1),
                },
                entity: entity.clone(),
                key: rec_key,
                op,
                event_time_micros: Some(chrono::Utc::now().timestamp_micros()),
                approx_bytes: 128,
            });
        }
    }

    super::source::mark_object_complete(&mut out);
    Ok(out)
}

fn infer_col_kind(v: &CanonicalValue) -> ColKind {
    match v {
        CanonicalValue::Bool(_) => ColKind::Bool,
        CanonicalValue::Int64(_) | CanonicalValue::UInt64(_) => ColKind::Int64,
        CanonicalValue::Float64(_) => ColKind::Float64,
        _ => ColKind::Utf8,
    }
}

fn widen_kind(a: ColKind, b: ColKind) -> ColKind {
    if a == b {
        a
    } else if matches!(
        (a, b),
        (ColKind::Int64, ColKind::Float64) | (ColKind::Float64, ColKind::Int64)
    ) {
        ColKind::Float64
    } else {
        ColKind::Utf8
    }
}

fn to_arrow_type(kind: ColKind) -> DataType {
    match kind {
        ColKind::Bool => DataType::Boolean,
        ColKind::Int64 => DataType::Int64,
        ColKind::Float64 => DataType::Float64,
        ColKind::Utf8 => DataType::Utf8,
    }
}

fn canonical_to_utf8(v: &CanonicalValue) -> String {
    match v {
        CanonicalValue::Bool(b) => b.to_string(),
        CanonicalValue::Int64(i) => i.to_string(),
        CanonicalValue::UInt64(u) => u.to_string(),
        CanonicalValue::Float64(f) => f.to_string(),
        CanonicalValue::Decimal(s) | CanonicalValue::String(s) | CanonicalValue::Date(s) => {
            s.clone()
        }
        CanonicalValue::TimestampMicros { micros_utc, .. } => micros_utc.to_string(),
        CanonicalValue::Bytes(b) => hex::encode(b),
        _ => serde_json::to_string(&crate::s3::target::canonical_to_json(v)).unwrap_or_default(),
    }
}

fn extract_arrow_cell(col: &dyn Array, row: usize) -> CanonicalValue {
    if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() {
        CanonicalValue::Bool(a.value(row))
    } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        CanonicalValue::Int64(a.value(row))
    } else if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
        CanonicalValue::Float64(a.value(row))
    } else if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        CanonicalValue::String(a.value(row).to_string())
    } else {
        CanonicalValue::Null
    }
}

fn infer_entity_from_key(key: &str, default_entity: &str) -> EntityRef {
    let parts: Vec<&str> = key.trim_matches('/').split('/').collect();
    if parts.len() >= 3 {
        let table = parts[parts.len() - 2];
        let ns = parts[parts.len() - 3];
        if !table.is_empty() && table != "data" {
            return EntityRef::new(Some(ns), table);
        }
    }
    EntityRef::new(None::<String>, default_entity)
}

fn derive_record_key(
    fields: &BTreeMap<String, CanonicalValue>,
    key: &str,
    row_idx: usize,
) -> RecordKey {
    for candidate in ["id", "ID", "_id", "key"] {
        if let Some(val) = fields.get(candidate) {
            return RecordKey::from_fields(BTreeMap::from([(candidate.to_string(), val.clone())]));
        }
    }
    RecordKey::from_fields(BTreeMap::from([(
        "_parquet_row".to_string(),
        CanonicalValue::String(format!("{key}:{row_idx}")),
    )]))
}

#[cfg(test)]
mod tests {
    use replicator_core::MappingDirection;

    use super::*;

    #[test]
    fn parquet_roundtrip_encodes_snappy_parquet_and_decodes_events() {
        let mut after = BTreeMap::new();
        after.insert("id".to_string(), CanonicalValue::Int64(101));
        after.insert("amount".to_string(), CanonicalValue::Float64(42.5));
        after.insert("active".to_string(), CanonicalValue::Bool(true));
        after.insert(
            "customer".to_string(),
            CanonicalValue::String("Defne".to_string()),
        );

        let rec = MappedRecord {
            direction: MappingDirection::R2R,
            target_entity: EntityRef::new(Some("analytics"), "orders"),
            key: RecordKey::from_fields(BTreeMap::from([(
                "id".to_string(),
                CanonicalValue::Int64(101),
            )])),
            key_columns: vec!["id".to_string()],
            document_id: "id=101".to_string(),
            op: MappedChangeOp::Insert { after },
            position: SourcePosition::PostgresLsn {
                commit_lsn: 55,
                op_seq_in_tx: 0,
                slot: "s".to_string(),
            },
            event_time_micros: Some(0),
        };

        let bytes = encode_records_to_parquet(&[&rec, &rec], 9).unwrap();
        assert_eq!(&bytes[..4], b"PAR1");
        assert_eq!(&bytes[bytes.len() - 4..], b"PAR1");

        let mut seq = 40;
        let events = decode_parquet_to_events(
            "lake",
            "warehouse/analytics/orders/batch_0009.parquet",
            "orders",
            &bytes,
            &mut seq,
        )
        .unwrap();

        assert_eq!(events.len(), 2);
        assert!(matches!(
            events[0].position,
            SourcePosition::S3Object {
                last_seq: 41,
                record_offset: Some(1),
                ..
            }
        ));
        assert!(matches!(
            events[1].position,
            SourcePosition::S3Object {
                last_seq: 42,
                record_offset: None,
                ..
            }
        ));
        let ChangeOp::Insert { after } = &events[0].op else {
            panic!("expected insert");
        };
        assert_eq!(after.get("id"), Some(&CanonicalValue::Int64(101)));
        assert_eq!(after.get("amount"), Some(&CanonicalValue::Float64(42.5)));
        assert_eq!(after.get("active"), Some(&CanonicalValue::Bool(true)));
        assert_eq!(
            after.get("customer"),
            Some(&CanonicalValue::String("Defne".to_string()))
        );
    }
}
