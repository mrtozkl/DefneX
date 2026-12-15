use std::collections::BTreeMap;
use std::str::FromStr;

use async_trait::async_trait;
use bson::{Bson, Document};
use replicator_core::{
    CanonicalValue, CdcEvent, ChangeOp, EngineKind, EntityRef, RecordKey, ReplicatorError,
    Result, SourcePosition,
};

/// Stream abstraction over MongoDB oplog BSON documents (live tailable cursor or deterministic harness).
#[async_trait]
pub trait OplogStream: Send {
    async fn next_doc(&mut self) -> Result<Option<Document>>;
}

/// Decodes a single MongoDB `local.oplog.rs` entry into one or more canonical `CdcEvent`s.
///
/// Supports:
/// - `op = "i"` (insert)
/// - `op = "u"` (full replacement, `$v: 2` `diff.u`/`diff.d`/`s*` subdiffs, and `$set`/`$unset`)
/// - `op = "d"` (delete)
/// - `op = "c"` (`o.applyOps` multi-doc transactions, sharing outer `(ts, t)` with incrementing `op_index`)
/// - `op = "n"` (no-op heartbeat, yields empty vec)
pub fn decode_oplog_doc(
    doc: &Document,
    seq_start: u64,
    filter_db: Option<&str>,
    filter_collections: &[String],
) -> Result<Vec<CdcEvent>> {
    let ts = match doc.get("ts") {
        Some(Bson::Timestamp(ts)) => *ts,
        Some(other) => {
            return Err(ReplicatorError::protocol(format!(
                "mongodb oplog 'ts' expected BSON Timestamp, got {other:?}"
            )));
        }
        None => {
            return Err(ReplicatorError::protocol(
                "mongodb oplog entry missing 'ts' field",
            ));
        }
    };

    let term = match doc.get("t") {
        Some(Bson::Int64(v)) => Some(*v),
        Some(Bson::Int32(v)) => Some(*v as i64),
        Some(Bson::Null) | None => None,
        Some(_) => None,
    };

    let event_time_micros = match doc.get("wall") {
        Some(Bson::DateTime(dt)) => Some(dt.timestamp_millis().saturating_mul(1000)),
        _ => Some((ts.time as i64).saturating_mul(1_000_000)),
    };

    let mut events = Vec::new();
    let mut next_op_index: u32 = 0;
    let mut next_seq = seq_start;

    decode_entry_recursive(
        doc,
        ts.time,
        ts.increment,
        term,
        event_time_micros,
        filter_db,
        filter_collections,
        &mut next_op_index,
        &mut next_seq,
        &mut events,
    )?;

    Ok(events)
}

#[allow(clippy::too_many_arguments)]
fn decode_entry_recursive(
    doc: &Document,
    ts_seconds: u32,
    ts_increment: u32,
    term: Option<i64>,
    event_time_micros: Option<i64>,
    filter_db: Option<&str>,
    filter_collections: &[String],
    next_op_index: &mut u32,
    next_seq: &mut u64,
    out: &mut Vec<CdcEvent>,
) -> Result<()> {
    let op = doc
        .get_str("op")
        .map_err(|e| ReplicatorError::protocol(format!("mongodb oplog missing 'op': {e}")))?;

    if op == "n" {
        return Ok(());
    }

    if op == "c" {
        let o_doc = doc
            .get_document("o")
            .map_err(|e| ReplicatorError::protocol(format!("mongodb 'c' oplog missing 'o': {e}")))?;
        if let Ok(apply_ops) = o_doc.get_array("applyOps") {
            for inner in apply_ops {
                if let Bson::Document(inner_doc) = inner {
                    decode_entry_recursive(
                        inner_doc,
                        ts_seconds,
                        ts_increment,
                        term,
                        event_time_micros,
                        filter_db,
                        filter_collections,
                        next_op_index,
                        next_seq,
                        out,
                    )?;
                }
            }
        }
        return Ok(());
    }

    let ns = doc
        .get_str("ns")
        .map_err(|e| ReplicatorError::protocol(format!("mongodb '{op}' oplog missing 'ns': {e}")))?;

    let op_index = *next_op_index;
    *next_op_index = next_op_index.saturating_add(1);

    let Some((db_name, coll_name)) = ns.split_once('.') else {
        return Ok(());
    };
    if coll_name.is_empty() {
        return Ok(());
    }
    if !namespace_matches(db_name, coll_name, ns, filter_db, filter_collections) {
        return Ok(());
    }

    let o_doc = doc
        .get_document("o")
        .map_err(|e| ReplicatorError::protocol(format!("mongodb '{op}' oplog missing 'o': {e}")))?;

    let (key, change_op) = match op {
        "i" => {
            let id_bson = o_doc.get("_id").ok_or_else(|| {
                ReplicatorError::protocol("mongodb 'i' oplog 'o' document missing '_id'")
            })?;
            let key = record_key_from_bson_id(id_bson);
            let after = bson_doc_to_map(o_doc);
            (key, ChangeOp::Insert { after })
        }
        "d" => {
            let id_bson = o_doc.get("_id").ok_or_else(|| {
                ReplicatorError::protocol("mongodb 'd' oplog 'o' document missing '_id'")
            })?;
            let key = record_key_from_bson_id(id_bson);
            (key, ChangeOp::Delete { before: None })
        }
        "u" => {
            let id_bson = doc
                .get_document("o2")
                .ok()
                .and_then(|o2| o2.get("_id"))
                .or_else(|| o_doc.get("_id"))
                .ok_or_else(|| {
                    ReplicatorError::protocol(
                        "mongodb 'u' oplog missing '_id' in both 'o2' and 'o'",
                    )
                })?;
            let key = record_key_from_bson_id(id_bson);
            let change_op = decode_update_doc(o_doc)?;
            (key, change_op)
        }
        other => {
            tracing::debug!(op = other, ns = ns, "ignoring unsupported mongodb oplog op");
            return Ok(());
        }
    };

    let position = SourcePosition::MongoOplog {
        ts_seconds,
        ts_increment,
        op_index,
        term,
    };

    let seq = *next_seq;
    *next_seq = next_seq.saturating_add(1);

    let ev = CdcEvent {
        seq_in_stream: seq,
        engine: EngineKind::MongoDb,
        entity: EntityRef::new(Some(db_name), coll_name),
        key,
        op: change_op,
        position,
        event_time_micros,
        approx_bytes: 0,
    }
    .with_computed_size();

    out.push(ev);
    Ok(())
}

fn namespace_matches(
    db: &str,
    coll: &str,
    full_ns: &str,
    filter_db: Option<&str>,
    filter_collections: &[String],
) -> bool {
    if let Some(target_db) = filter_db {
        if db != target_db {
            return false;
        }
    } else if matches!(db, "admin" | "local" | "config") {
        return false;
    }

    if coll.starts_with("system.")
        && !filter_collections
            .iter()
            .any(|c| c == coll || c == full_ns)
    {
        return false;
    }

    if filter_collections.is_empty() {
        return true;
    }

    filter_collections
        .iter()
        .any(|c| c == coll || c == full_ns)
}

fn decode_update_doc(o_doc: &Document) -> Result<ChangeOp> {
    // 1. MongoDB $v: 2 diff format: { "$v": 2, "diff": { "u": {...}, "i": {...}, "d": {...}, "s<field>": {...} } }
    if let Ok(diff_doc) = o_doc.get_document("diff") {
        let mut after = BTreeMap::new();
        let mut unset_fields = Vec::new();
        decode_v2_diff(diff_doc, None, &mut after, &mut unset_fields)?;
        return Ok(ChangeOp::Update {
            before: None,
            after,
            unset_fields,
            is_partial_diff: true,
        });
    }

    // 2. Operator update format ($set / $unset / etc.)
    let has_operator = o_doc.keys().any(|k| k.starts_with('$'));
    if has_operator {
        let mut after = BTreeMap::new();
        let mut unset_fields = Vec::new();

        if let Ok(set_doc) = o_doc.get_document("$set") {
            for (k, v) in set_doc {
                insert_dot_path(&mut after, k, bson_to_canonical(v));
            }
        }
        if let Ok(unset_doc) = o_doc.get_document("$unset") {
            for k in unset_doc.keys() {
                unset_fields.push(k.clone());
            }
        }
        // Fallback: if non-$v/$set/$unset fields exist alongside $v: 1, treat them cautiously
        for (k, v) in o_doc {
            if !k.starts_with('$') {
                after.insert(k.clone(), bson_to_canonical(v));
            }
        }

        return Ok(ChangeOp::Update {
            before: None,
            after,
            unset_fields,
            is_partial_diff: true,
        });
    }

    // 3. Full document replacement
    Ok(ChangeOp::Update {
        before: None,
        after: bson_doc_to_map(o_doc),
        unset_fields: Vec::new(),
        is_partial_diff: false,
    })
}

fn decode_v2_diff(
    diff: &Document,
    prefix: Option<&str>,
    after: &mut BTreeMap<String, CanonicalValue>,
    unset_fields: &mut Vec<String>,
) -> Result<()> {
    // Handle array subdiff marker ("a": true): map changed elements by index if present.
    let is_array_diff = diff.get_bool("a").unwrap_or(false);
    if is_array_diff {
        for (k, v) in diff {
            if k == "a" || k == "l" {
                continue;
            }
            if let Some(idx_str) = k.strip_prefix('u').or_else(|| k.strip_prefix('i')) {
                if !idx_str.is_empty() && idx_str.chars().all(|c| c.is_ascii_digit()) {
                    after.insert(idx_str.to_string(), bson_to_canonical(v));
                }
            }
        }
        return Ok(());
    }

    if let Ok(u_doc) = diff.get_document("u") {
        for (k, v) in u_doc {
            after.insert(k.clone(), bson_to_canonical(v));
        }
    }
    if let Ok(i_doc) = diff.get_document("i") {
        for (k, v) in i_doc {
            after.insert(k.clone(), bson_to_canonical(v));
        }
    }
    if let Ok(d_doc) = diff.get_document("d") {
        for k in d_doc.keys() {
            let full_path = match prefix {
                Some(p) if !p.is_empty() => format!("{p}.{k}"),
                _ => k.clone(),
            };
            unset_fields.push(full_path);
        }
    }

    for (k, v) in diff {
        if matches!(k.as_str(), "u" | "i" | "d" | "a" | "l") {
            continue;
        }
        if let Some(sub_field) = k.strip_prefix('s') {
            if let Bson::Document(sub_diff) = v {
                let sub_prefix = match prefix {
                    Some(p) if !p.is_empty() => format!("{p}.{sub_field}"),
                    _ => sub_field.to_string(),
                };
                let mut sub_after = BTreeMap::new();
                decode_v2_diff(sub_diff, Some(&sub_prefix), &mut sub_after, unset_fields)?;
                if !sub_after.is_empty() {
                    merge_nested_map(after, sub_field, sub_after);
                }
            }
        }
    }

    Ok(())
}

fn merge_nested_map(
    target: &mut BTreeMap<String, CanonicalValue>,
    field: &str,
    sub_map: BTreeMap<String, CanonicalValue>,
) {
    match target.get_mut(field) {
        Some(CanonicalValue::Document(existing)) => {
            for (k, v) in sub_map {
                existing.insert(k, v);
            }
        }
        _ => {
            target.insert(field.to_string(), CanonicalValue::Document(sub_map));
        }
    }
}

fn insert_dot_path(
    root: &mut BTreeMap<String, CanonicalValue>,
    path: &str,
    value: CanonicalValue,
) {
    let parts: Vec<&str> = path.split('.').filter(|p| !p.is_empty()).collect();
    if parts.len() <= 1 {
        root.insert(path.to_string(), value);
        return;
    }

    let mut current = root;
    for part in &parts[..parts.len() - 1] {
        if !matches!(current.get(*part), Some(CanonicalValue::Document(_))) {
            current.insert(
                (*part).to_string(),
                CanonicalValue::Document(BTreeMap::new()),
            );
        }
        let Some(CanonicalValue::Document(inner)) = current.get_mut(*part) else {
            unreachable!();
        };
        current = inner;
    }
    current.insert(parts[parts.len() - 1].to_string(), value);
}

pub(crate) fn record_key_from_bson_id(id: &Bson) -> RecordKey {
    let canonical = bson_to_canonical(id);
    let doc_id = match &canonical {
        CanonicalValue::String(s) => s.clone(),
        CanonicalValue::Int64(i) => i.to_string(),
        CanonicalValue::UInt64(u) => u.to_string(),
        CanonicalValue::Document(map) => {
            RecordKey::from_fields(map.clone()).to_canonical_doc_id()
        }
        other => other.to_scalar_string(),
    };
    let mut fields = BTreeMap::new();
    fields.insert("_id".to_string(), canonical);
    RecordKey::new(fields, Some(doc_id))
}

pub fn bson_doc_to_map(doc: &Document) -> BTreeMap<String, CanonicalValue> {
    let mut map = BTreeMap::new();
    for (k, v) in doc {
        map.insert(k.clone(), bson_to_canonical(v));
    }
    map
}

pub fn map_to_bson_doc(map: &BTreeMap<String, CanonicalValue>) -> Document {
    let mut doc = Document::new();
    for (k, v) in map {
        doc.insert(k.clone(), canonical_to_bson(v));
    }
    doc
}

/// Converts a `bson::Bson` value into a `CanonicalValue`.
///
/// - `Bson::ObjectId` -> lowercase 24-hex `CanonicalValue::String`
/// - `Bson::DateTime` -> `CanonicalValue::TimestampMicros`
/// - `Bson::Timestamp` -> `CanonicalValue::TimestampMicros`
/// - `Bson::Decimal128` -> `CanonicalValue::Decimal`
/// - `Bson::Binary` -> `CanonicalValue::Bytes`
pub fn bson_to_canonical(val: &Bson) -> CanonicalValue {
    match val {
        Bson::Null | Bson::Undefined | Bson::MinKey | Bson::MaxKey => CanonicalValue::Null,
        Bson::Boolean(b) => CanonicalValue::Bool(*b),
        Bson::Int32(i) => CanonicalValue::Int64(*i as i64),
        Bson::Int64(i) => CanonicalValue::Int64(*i),
        Bson::Double(f) => CanonicalValue::Float64(*f),
        Bson::Decimal128(d) => CanonicalValue::Decimal(d.to_string()),
        Bson::String(s) | Bson::Symbol(s) | Bson::JavaScriptCode(s) => {
            CanonicalValue::String(s.clone())
        }
        Bson::ObjectId(oid) => CanonicalValue::String(oid.to_hex()),
        Bson::Binary(bin) => CanonicalValue::Bytes(bin.bytes.clone()),
        Bson::DateTime(dt) => CanonicalValue::TimestampMicros {
            micros_utc: dt.timestamp_millis().saturating_mul(1000),
            tz_offset_secs: Some(0),
        },
        Bson::Timestamp(ts) => CanonicalValue::TimestampMicros {
            micros_utc: (ts.time as i64).saturating_mul(1_000_000),
            tz_offset_secs: Some(0),
        },
        Bson::RegularExpression(regex) => {
            CanonicalValue::String(format!("/{}/{}", regex.pattern, regex.options))
        }
        Bson::JavaScriptCodeWithScope(js) => CanonicalValue::String(js.code.clone()),
        Bson::DbPointer(dbp) => CanonicalValue::String(format!("{dbp:?}")),
        Bson::Array(arr) => CanonicalValue::Array(arr.iter().map(bson_to_canonical).collect()),
        Bson::Document(doc) => CanonicalValue::Document(bson_doc_to_map(doc)),
    }
}

/// Converts a `CanonicalValue` into a `bson::Bson` value.
pub fn canonical_to_bson(val: &CanonicalValue) -> Bson {
    match val {
        CanonicalValue::Null => Bson::Null,
        CanonicalValue::Bool(b) => Bson::Boolean(*b),
        CanonicalValue::Int64(i) => Bson::Int64(*i),
        CanonicalValue::UInt64(u) => match i64::try_from(*u) {
            Ok(i) => Bson::Int64(i),
            Err(_) => Bson::String(u.to_string()),
        },
        CanonicalValue::Float64(f) => Bson::Double(*f),
        CanonicalValue::Decimal(s) => bson::Decimal128::from_str(s)
            .map(Bson::Decimal128)
            .unwrap_or_else(|_| Bson::String(s.clone())),
        CanonicalValue::String(s) => Bson::String(s.clone()),
        CanonicalValue::Bytes(b) => Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: b.clone(),
        }),
        CanonicalValue::Date(d) => Bson::String(d.clone()),
        CanonicalValue::TimestampMicros { micros_utc, .. } => {
            Bson::DateTime(bson::DateTime::from_millis(micros_utc.div_euclid(1000)))
        }
        CanonicalValue::Array(arr) => Bson::Array(arr.iter().map(canonical_to_bson).collect()),
        CanonicalValue::Document(map) => Bson::Document(map_to_bson_doc(map)),
    }
}
