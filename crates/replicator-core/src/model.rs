use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::{ReplicatorError, Result};

/// Supported database engines.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EngineKind {
    #[serde(rename = "postgres", alias = "postgresql", alias = "pg")]
    Postgres,
    #[serde(rename = "mongodb", alias = "mongo_db", alias = "mongo")]
    MongoDb,
    #[serde(rename = "mssql", alias = "sqlserver", alias = "sql_server")]
    Mssql,
    #[serde(rename = "oracle")]
    Oracle,
    #[serde(rename = "couchbase", alias = "cb")]
    Couchbase,
    #[serde(rename = "s3", alias = "aws_s3")]
    S3,
    #[serde(rename = "iceberg", alias = "polaris", alias = "apache_iceberg")]
    Iceberg,
    #[serde(rename = "kafka", alias = "apache_kafka")]
    Kafka,
}

/// High-level data model classification for cross-model schema mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DataModel {
    Relational,
    Document,
}

impl EngineKind {
    pub fn data_model(self) -> DataModel {
        match self {
            EngineKind::Postgres | EngineKind::Mssql | EngineKind::Oracle | EngineKind::Iceberg => {
                DataModel::Relational
            }
            EngineKind::MongoDb | EngineKind::Couchbase | EngineKind::S3 | EngineKind::Kafka => {
                DataModel::Document
            }
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            EngineKind::Postgres => "postgres",
            EngineKind::MongoDb => "mongodb",
            EngineKind::Mssql => "mssql",
            EngineKind::Oracle => "oracle",
            EngineKind::Couchbase => "couchbase",
            EngineKind::S3 => "s3",
            EngineKind::Iceberg => "iceberg",
            EngineKind::Kafka => "kafka",
        }
    }
}

impl fmt::Display for EngineKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for EngineKind {
    type Err = ReplicatorError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "postgres" | "postgresql" | "pg" => Ok(EngineKind::Postgres),
            "mongodb" | "mongo_db" | "mongo" => Ok(EngineKind::MongoDb),
            "mssql" | "sqlserver" | "sql_server" => Ok(EngineKind::Mssql),
            "oracle" => Ok(EngineKind::Oracle),
            "couchbase" | "cb" => Ok(EngineKind::Couchbase),
            "s3" | "aws_s3" => Ok(EngineKind::S3),
            "iceberg" | "polaris" | "apache_iceberg" => Ok(EngineKind::Iceberg),
            "kafka" | "apache_kafka" => Ok(EngineKind::Kafka),
            other => Err(ReplicatorError::config(format!(
                "unsupported engine '{other}'"
            ))),
        }
    }
}

/// SQL dialect for identifier quoting helpers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlDialect {
    Postgres,
    Oracle,
    Mssql,
}

/// Quote a PostgreSQL identifier (`"ident"`, escaping embedded `"` as `""`).
pub fn quote_pg_ident(ident: &str) -> String {
    let mut out = String::with_capacity(ident.len() + 2);
    out.push('"');
    for ch in ident.chars() {
        if ch == '"' {
            out.push_str("\"\"");
        } else {
            out.push(ch);
        }
    }
    out.push('"');
    out
}

/// Quote an Oracle identifier (`"ident"`, escaping embedded `"` as `""`).
pub fn quote_oracle_ident(ident: &str) -> String {
    quote_pg_ident(ident)
}

/// Quote an MSSQL identifier (`[ident]`, escaping embedded `]` as `]]`).
pub fn quote_mssql_ident(ident: &str) -> String {
    let mut out = String::with_capacity(ident.len() + 2);
    out.push('[');
    for ch in ident.chars() {
        if ch == ']' {
            out.push_str("]]");
        } else {
            out.push(ch);
        }
    }
    out.push(']');
    out
}

/// Quote an identifier for a given SQL dialect.
pub fn quote_ident(dialect: SqlDialect, ident: &str) -> String {
    match dialect {
        SqlDialect::Postgres => quote_pg_ident(ident),
        SqlDialect::Oracle => quote_oracle_ident(ident),
        SqlDialect::Mssql => quote_mssql_ident(ident),
    }
}

/// Quote an optionally schema-qualified table identifier (`"schema"."table"` or `[schema].[table]`).
pub fn quote_qualified_ident(dialect: SqlDialect, namespace: Option<&str>, name: &str) -> String {
    match namespace.map(str::trim).filter(|ns| !ns.is_empty()) {
        Some(ns) => format!(
            "{}.{}",
            quote_ident(dialect, ns),
            quote_ident(dialect, name)
        ),
        None => quote_ident(dialect, name),
    }
}

/// Canonical representation of field/column values across relational and document engines.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value")]
pub enum CanonicalValue {
    Null,
    Bool(bool),
    Int64(i64),
    UInt64(u64),
    Float64(f64),
    /// Exact string representation preserving Oracle `NUMBER(p,s)`, PG `NUMERIC`, MSSQL `DECIMAL`.
    Decimal(String),
    /// UTF-8 string (including canonicalized BSON `ObjectId` as 24-char lowercase hex).
    String(String),
    Bytes(Vec<u8>),
    /// ISO-8601 `YYYY-MM-DD`.
    Date(String),
    TimestampMicros {
        micros_utc: i64,
        tz_offset_secs: Option<i32>,
    },
    Array(Vec<CanonicalValue>),
    Document(BTreeMap<String, CanonicalValue>),
}

impl CanonicalValue {
    pub fn is_null(&self) -> bool {
        matches!(self, CanonicalValue::Null)
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            CanonicalValue::String(s) | CanonicalValue::Decimal(s) | CanonicalValue::Date(s) => {
                Some(s.as_str())
            }
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            CanonicalValue::Int64(v) => Some(*v),
            CanonicalValue::UInt64(v) => i64::try_from(*v).ok(),
            CanonicalValue::Bool(b) => Some(if *b { 1 } else { 0 }),
            CanonicalValue::String(s) | CanonicalValue::Decimal(s) => s.trim().parse::<i64>().ok(),
            _ => None,
        }
    }

    pub fn to_scalar_string(&self) -> String {
        match self {
            CanonicalValue::Null => "null".to_string(),
            CanonicalValue::Bool(b) => b.to_string(),
            CanonicalValue::Int64(i) => i.to_string(),
            CanonicalValue::UInt64(u) => u.to_string(),
            CanonicalValue::Float64(f) => f.to_string(),
            CanonicalValue::Decimal(d) => d.clone(),
            CanonicalValue::String(s) => s.clone(),
            CanonicalValue::Bytes(bytes) => encode_hex(bytes),
            CanonicalValue::Date(d) => d.clone(),
            CanonicalValue::TimestampMicros {
                micros_utc,
                tz_offset_secs,
            } => match tz_offset_secs {
                Some(off) => format!("{micros_utc}@{off}"),
                None => micros_utc.to_string(),
            },
            CanonicalValue::Array(_) | CanonicalValue::Document(_) => {
                serde_json::to_string(&self.to_json_value()).unwrap_or_default()
            }
        }
    }

    pub fn to_json_value(&self) -> serde_json::Value {
        match self {
            CanonicalValue::Null => serde_json::Value::Null,
            CanonicalValue::Bool(b) => serde_json::Value::Bool(*b),
            CanonicalValue::Int64(i) => serde_json::Value::Number((*i).into()),
            CanonicalValue::UInt64(u) => serde_json::Value::Number((*u).into()),
            CanonicalValue::Float64(f) => serde_json::Number::from_f64(*f)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null),
            CanonicalValue::Decimal(d) => serde_json::Value::String(d.clone()),
            CanonicalValue::String(s) => serde_json::Value::String(s.clone()),
            CanonicalValue::Bytes(b) => serde_json::Value::String(encode_hex(b)),
            CanonicalValue::Date(d) => serde_json::Value::String(d.clone()),
            CanonicalValue::TimestampMicros {
                micros_utc,
                tz_offset_secs,
            } => serde_json::Value::String(format_timestamp_iso(*micros_utc, *tz_offset_secs)),
            CanonicalValue::Array(items) => {
                serde_json::Value::Array(items.iter().map(CanonicalValue::to_json_value).collect())
            }
            CanonicalValue::Document(map) => {
                let mut obj = serde_json::Map::with_capacity(map.len());
                for (k, v) in map {
                    obj.insert(k.clone(), v.to_json_value());
                }
                serde_json::Value::Object(obj)
            }
        }
    }

    pub fn from_json_value(value: &serde_json::Value) -> Self {
        match value {
            serde_json::Value::Null => CanonicalValue::Null,
            serde_json::Value::Bool(b) => CanonicalValue::Bool(*b),
            serde_json::Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    CanonicalValue::Int64(i)
                } else if let Some(u) = n.as_u64() {
                    CanonicalValue::UInt64(u)
                } else if let Some(f) = n.as_f64() {
                    CanonicalValue::Float64(f)
                } else {
                    CanonicalValue::Decimal(n.to_string())
                }
            }
            serde_json::Value::String(s) => CanonicalValue::String(s.clone()),
            serde_json::Value::Array(arr) => {
                CanonicalValue::Array(arr.iter().map(CanonicalValue::from_json_value).collect())
            }
            serde_json::Value::Object(obj) => {
                let mut map = BTreeMap::new();
                for (k, v) in obj {
                    map.insert(k.clone(), CanonicalValue::from_json_value(v));
                }
                CanonicalValue::Document(map)
            }
        }
    }

    pub fn approx_bytes(&self) -> usize {
        match self {
            CanonicalValue::Null => 8,
            CanonicalValue::Bool(_) => 8,
            CanonicalValue::Int64(_) | CanonicalValue::UInt64(_) | CanonicalValue::Float64(_) => 16,
            CanonicalValue::Decimal(s) | CanonicalValue::String(s) | CanonicalValue::Date(s) => {
                24 + s.len()
            }
            CanonicalValue::Bytes(b) => 24 + b.len(),
            CanonicalValue::TimestampMicros { .. } => 24,
            CanonicalValue::Array(arr) => {
                24 + arr.iter().map(CanonicalValue::approx_bytes).sum::<usize>()
            }
            CanonicalValue::Document(map) => {
                24 + map
                    .iter()
                    .map(|(k, v)| 24 + k.len() + v.approx_bytes())
                    .sum::<usize>()
            }
        }
    }
}

/// Identifies a table or collection across relational and document databases.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EntityRef {
    pub namespace: Option<String>,
    pub name: String,
}

impl EntityRef {
    pub fn new(namespace: Option<impl Into<String>>, name: impl Into<String>) -> Self {
        Self {
            namespace: namespace.map(Into::into).filter(|s| !s.is_empty()),
            name: name.into(),
        }
    }

    pub fn qualified_name(&self) -> String {
        match &self.namespace {
            Some(ns) if !ns.is_empty() => format!("{ns}.{}", self.name),
            _ => self.name.clone(),
        }
    }
}

impl fmt::Display for EntityRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.qualified_name())
    }
}

/// Primary key or document identifier for a replicated record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct RecordKey {
    pub fields: BTreeMap<String, CanonicalValue>,
    pub document_id: Option<String>,
}

impl RecordKey {
    pub fn new(fields: BTreeMap<String, CanonicalValue>, document_id: Option<String>) -> Self {
        Self {
            fields,
            document_id,
        }
    }

    pub fn from_fields(fields: BTreeMap<String, CanonicalValue>) -> Self {
        Self {
            fields,
            document_id: None,
        }
    }

    pub fn from_document_id(document_id: impl Into<String>) -> Self {
        Self {
            fields: BTreeMap::new(),
            document_id: Some(document_id.into()),
        }
    }

    /// Returns a collision-free deterministic document ID for the record key.
    ///
    /// - If `document_id` is `Some`, returns it directly.
    /// - If `fields.len() == 1`, returns the percent-encoded scalar representation of the sole value
    ///   (preserving unescaped ASCII alphanumerics and `-_:.`).
    /// - If `fields.len() > 1`, joins sorted `url_encode(k)=url_encode(v)` entries with `&` so
    ///   composite keys with arbitrary embedded delimiters (`=`, `&`, `|`, `/`, `%`) never collide.
    pub fn to_canonical_doc_id(&self) -> String {
        if let Some(doc_id) = &self.document_id {
            return doc_id.clone();
        }
        if self.fields.len() == 1 {
            let val = self.fields.values().next().expect("checked len == 1");
            return percent_encode_key_part(&val.to_scalar_string());
        }
        if self.fields.is_empty() {
            return String::new();
        }
        let mut out = String::new();
        for (idx, (k, v)) in self.fields.iter().enumerate() {
            if idx > 0 {
                out.push('&');
            }
            out.push_str(&percent_encode_key_part(k));
            out.push('=');
            out.push_str(&percent_encode_key_part(&v.to_scalar_string()));
        }
        out
    }

    /// Resolves key values for the requested primary key columns (case-insensitive fallback).
    pub fn to_pk_map(&self, pk_cols: &[String]) -> Result<BTreeMap<String, CanonicalValue>> {
        if pk_cols.is_empty() {
            return Ok(self.fields.clone());
        }
        let mut out = BTreeMap::new();
        for col in pk_cols {
            if let Some(val) = self.fields.get(col) {
                out.insert(col.clone(), val.clone());
                continue;
            }
            if let Some((_, val)) = self
                .fields
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(col))
            {
                out.insert(col.clone(), val.clone());
                continue;
            }
            if pk_cols.len() == 1 && self.fields.is_empty() {
                if let Some(doc_id) = &self.document_id {
                    out.insert(col.clone(), CanonicalValue::String(doc_id.clone()));
                    continue;
                }
            }
            return Err(ReplicatorError::mapping(format!(
                "missing primary key column '{col}' in RecordKey"
            )));
        }
        Ok(out)
    }

    pub fn approx_bytes(&self) -> usize {
        let fields_bytes: usize = self
            .fields
            .iter()
            .map(|(k, v)| 24 + k.len() + v.approx_bytes())
            .sum();
        let doc_id_bytes = self.document_id.as_ref().map_or(0, |s| 24 + s.len());
        32 + fields_bytes + doc_id_bytes
    }
}

/// Canonical change operation emitted by CDC sources.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op")]
pub enum ChangeOp {
    Insert {
        after: BTreeMap<String, CanonicalValue>,
    },
    Update {
        before: Option<BTreeMap<String, CanonicalValue>>,
        after: BTreeMap<String, CanonicalValue>,
        #[serde(default)]
        unset_fields: Vec<String>,
        #[serde(default)]
        is_partial_diff: bool,
    },
    Delete {
        before: Option<BTreeMap<String, CanonicalValue>>,
    },
}

impl ChangeOp {
    pub fn approx_bytes(&self) -> usize {
        fn map_bytes(map: &BTreeMap<String, CanonicalValue>) -> usize {
            map.iter()
                .map(|(k, v)| 24 + k.len() + v.approx_bytes())
                .sum()
        }
        match self {
            ChangeOp::Insert { after } => 24 + map_bytes(after),
            ChangeOp::Update {
                before,
                after,
                unset_fields,
                ..
            } => {
                32 + before.as_ref().map_or(0, map_bytes)
                    + map_bytes(after)
                    + unset_fields.iter().map(|s| 24 + s.len()).sum::<usize>()
            }
            ChangeOp::Delete { before } => 24 + before.as_ref().map_or(0, map_bytes),
        }
    }
}

/// Per-vBucket DCP cursor state for Couchbase.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VBucketCursor {
    pub vbucket_uuid: u64,
    pub seqno: u64,
    pub snapshot_start: u64,
    pub snapshot_end: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergCursor {
    pub snapshot_id: i64,
    pub record_offset: u64,
}

/// Engine-specific durable resume cursor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "engine")]
pub enum SourcePosition {
    PostgresLsn {
        commit_lsn: u64,
        op_seq_in_tx: u32,
        slot: String,
    },
    MongoOplog {
        ts_seconds: u32,
        ts_increment: u32,
        op_index: u32,
        term: Option<i64>,
    },
    MssqlLsn {
        start_lsn: Vec<u8>,
        seqval: Vec<u8>,
    },
    OracleScn {
        commit_scn: u64,
        min_active_scn: u64,
        rs_id: String,
        ssn: u64,
    },
    CouchbaseDcp {
        #[serde(deserialize_with = "deserialize_vbuckets_map")]
        vbuckets: BTreeMap<u16, VBucketCursor>,
    },
    S3Object {
        bucket: String,
        last_key: String,
        last_seq: u64,
        /// Number of committed rows in an unfinished object. Omitted at object boundaries.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        record_offset: Option<u64>,
    },
    IcebergSnapshot {
        namespace: String,
        table: String,
        snapshot_id: i64,
        record_offset: u64,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        other_tables: BTreeMap<String, IcebergCursor>,
    },
    KafkaOffset {
        topic: String,
        #[serde(deserialize_with = "deserialize_kafka_offsets")]
        offsets: BTreeMap<i32, i64>,
    },
}

// Internally tagged enums buffer JSON map keys as strings before decoding the variant.
fn deserialize_kafka_offsets<'de, D>(
    deserializer: D,
) -> std::result::Result<BTreeMap<i32, i64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize, PartialEq, Eq, PartialOrd, Ord)]
    #[serde(untagged)]
    enum Partition {
        Number(i32),
        Text(String),
    }

    let raw = BTreeMap::<Partition, i64>::deserialize(deserializer)?;
    raw.into_iter()
        .map(|(key, offset)| {
            let partition = match key {
                Partition::Number(n) => n,
                Partition::Text(s) => s.parse().map_err(serde::de::Error::custom)?,
            };
            Ok((partition, offset))
        })
        .collect()
}

fn deserialize_vbuckets_map<'de, D>(
    deserializer: D,
) -> std::result::Result<BTreeMap<u16, VBucketCursor>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(PartialEq, Eq, PartialOrd, Ord)]
    struct VBucketKey(u16);

    impl<'de> serde::Deserialize<'de> for VBucketKey {
        fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            struct KeyVisitor;
            impl<'de> serde::de::Visitor<'de> for KeyVisitor {
                type Value = VBucketKey;

                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("a u16 vBucket ID or stringified integer")
                }

                fn visit_str<E>(self, v: &str) -> std::result::Result<Self::Value, E>
                where
                    E: serde::de::Error,
                {
                    v.parse::<u16>().map(VBucketKey).map_err(E::custom)
                }

                fn visit_u64<E>(self, v: u64) -> std::result::Result<Self::Value, E>
                where
                    E: serde::de::Error,
                {
                    u16::try_from(v).map(VBucketKey).map_err(E::custom)
                }

                fn visit_i64<E>(self, v: i64) -> std::result::Result<Self::Value, E>
                where
                    E: serde::de::Error,
                {
                    u16::try_from(v).map(VBucketKey).map_err(E::custom)
                }
            }

            deserializer.deserialize_any(KeyVisitor)
        }
    }

    let raw: BTreeMap<VBucketKey, VBucketCursor> = serde::Deserialize::deserialize(deserializer)?;
    let mut out = BTreeMap::new();
    for (k, v) in raw {
        out.insert(k.0, v);
    }
    Ok(out)
}

impl SourcePosition {
    pub fn engine(&self) -> EngineKind {
        match self {
            SourcePosition::PostgresLsn { .. } => EngineKind::Postgres,
            SourcePosition::MongoOplog { .. } => EngineKind::MongoDb,
            SourcePosition::MssqlLsn { .. } => EngineKind::Mssql,
            SourcePosition::OracleScn { .. } => EngineKind::Oracle,
            SourcePosition::CouchbaseDcp { .. } => EngineKind::Couchbase,
            SourcePosition::S3Object { .. } => EngineKind::S3,
            SourcePosition::IcebergSnapshot { .. } => EngineKind::Iceberg,
            SourcePosition::KafkaOffset { .. } => EngineKind::Kafka,
        }
    }

    /// Monotonically advances `self` to reflect the high-watermark across `self` and `next`.
    pub fn merge_watermark(&mut self, next: &SourcePosition) -> Result<()> {
        match (self, next) {
            (
                SourcePosition::PostgresLsn {
                    commit_lsn,
                    op_seq_in_tx,
                    slot,
                },
                SourcePosition::PostgresLsn {
                    commit_lsn: next_lsn,
                    op_seq_in_tx: next_op,
                    slot: next_slot,
                },
            ) => {
                if (*next_lsn, *next_op) >= (*commit_lsn, *op_seq_in_tx) {
                    *commit_lsn = *next_lsn;
                    *op_seq_in_tx = *next_op;
                    if !next_slot.is_empty() {
                        *slot = next_slot.clone();
                    }
                }
                Ok(())
            }
            (
                SourcePosition::MongoOplog {
                    ts_seconds,
                    ts_increment,
                    op_index,
                    term,
                },
                SourcePosition::MongoOplog {
                    ts_seconds: next_sec,
                    ts_increment: next_inc,
                    op_index: next_idx,
                    term: next_term,
                },
            ) => {
                if (*next_sec, *next_inc, *next_idx) >= (*ts_seconds, *ts_increment, *op_index) {
                    *ts_seconds = *next_sec;
                    *ts_increment = *next_inc;
                    *op_index = *next_idx;
                    if next_term.is_some() {
                        *term = *next_term;
                    }
                }
                Ok(())
            }
            (
                SourcePosition::MssqlLsn { start_lsn, seqval },
                SourcePosition::MssqlLsn {
                    start_lsn: next_lsn,
                    seqval: next_seq,
                },
            ) => {
                if (next_lsn.as_slice(), next_seq.as_slice())
                    >= (start_lsn.as_slice(), seqval.as_slice())
                {
                    *start_lsn = next_lsn.clone();
                    *seqval = next_seq.clone();
                }
                Ok(())
            }
            (
                SourcePosition::OracleScn {
                    commit_scn,
                    min_active_scn,
                    rs_id,
                    ssn,
                },
                SourcePosition::OracleScn {
                    commit_scn: next_commit,
                    min_active_scn: next_min_active,
                    rs_id: next_rs_id,
                    ssn: next_ssn,
                },
            ) => {
                if (*next_commit, next_rs_id.as_str(), *next_ssn)
                    >= (*commit_scn, rs_id.as_str(), *ssn)
                {
                    *commit_scn = *next_commit;
                    *rs_id = next_rs_id.clone();
                    *ssn = *next_ssn;
                }
                // Preserve `min_active_scn` from the latest event so open transactions
                // remain safely covered on restart.
                *min_active_scn = *next_min_active;
                Ok(())
            }
            (
                SourcePosition::CouchbaseDcp { vbuckets },
                SourcePosition::CouchbaseDcp {
                    vbuckets: next_vbuckets,
                },
            ) => {
                for (&vb, next_cur) in next_vbuckets {
                    match vbuckets.get_mut(&vb) {
                        Some(existing) => {
                            if next_cur.seqno >= existing.seqno {
                                *existing = next_cur.clone();
                            }
                        }
                        None => {
                            vbuckets.insert(vb, next_cur.clone());
                        }
                    }
                }
                Ok(())
            }
            (
                SourcePosition::S3Object {
                    bucket,
                    last_key,
                    last_seq,
                    record_offset,
                },
                SourcePosition::S3Object {
                    bucket: next_bucket,
                    last_key: next_key,
                    last_seq: next_seq,
                    record_offset: next_offset,
                },
            ) => {
                if next_key.as_str() > last_key.as_str()
                    || (next_key == last_key && *next_seq >= *last_seq)
                {
                    *bucket = next_bucket.clone();
                    *last_key = next_key.clone();
                    *last_seq = *next_seq;
                    *record_offset = *next_offset;
                }
                Ok(())
            }
            (
                SourcePosition::IcebergSnapshot {
                    namespace,
                    table,
                    snapshot_id,
                    record_offset,
                    other_tables,
                },
                SourcePosition::IcebergSnapshot {
                    namespace: next_ns,
                    table: next_tbl,
                    snapshot_id: next_snap,
                    record_offset: next_off,
                    other_tables: next_tables,
                },
            ) => {
                if namespace != next_ns {
                    return Err(ReplicatorError::checkpoint("Iceberg namespace changed"));
                }
                other_tables.extend(next_tables.clone());
                if table != next_tbl {
                    let previous = std::mem::replace(table, next_tbl.clone());
                    other_tables.insert(
                        previous,
                        IcebergCursor {
                            snapshot_id: *snapshot_id,
                            record_offset: *record_offset,
                        },
                    );
                    let saved = other_tables.remove(next_tbl);
                    *snapshot_id = *next_snap;
                    *record_offset = saved
                        .filter(|c| c.snapshot_id == *next_snap)
                        .map_or(*next_off, |c| c.record_offset.max(*next_off));
                } else if snapshot_id != next_snap {
                    // Snapshot IDs are opaque. The reader emits them in catalog order.
                    *snapshot_id = *next_snap;
                    *record_offset = *next_off;
                } else {
                    *record_offset = (*record_offset).max(*next_off);
                }
                Ok(())
            }
            (
                SourcePosition::KafkaOffset { topic, offsets },
                SourcePosition::KafkaOffset {
                    topic: next_topic,
                    offsets: next_offsets,
                },
            ) => {
                if !next_topic.is_empty() {
                    *topic = next_topic.clone();
                }
                for (part, next_off) in next_offsets {
                    let cur = offsets.entry(*part).or_insert(*next_off);
                    if *next_off > *cur {
                        *cur = *next_off;
                    }
                }
                Ok(())
            }
            (left, right) => Err(ReplicatorError::fatal(format!(
                "cannot merge mismatched SourcePosition variants: {} vs {}",
                left.engine(),
                right.engine()
            ))),
        }
    }

    /// Formats a `PostgresLsn` as `X/YYYYYYYY`, returning `None` for other variants.
    pub fn format_pg_lsn_str(&self) -> Option<String> {
        match self {
            SourcePosition::PostgresLsn { commit_lsn, .. } => Some(format_pg_lsn(*commit_lsn)),
            _ => None,
        }
    }
}

/// Formats a 64-bit PostgreSQL LSN as `X/YYYYYYYY`.
pub fn format_pg_lsn(lsn: u64) -> String {
    format!("{:X}/{:08X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

/// Parses a PostgreSQL LSN formatted as `X/YYYYYYYY`.
pub fn parse_pg_lsn(s: &str) -> Result<u64> {
    let trimmed = s.trim();
    let (hi_str, lo_str) = trimmed.split_once('/').ok_or_else(|| {
        ReplicatorError::protocol(format!(
            "invalid PostgreSQL LSN '{trimmed}', expected X/YYYYYYYY"
        ))
    })?;
    let hi = u64::from_str_radix(hi_str, 16).map_err(|e| {
        ReplicatorError::protocol(format!("invalid PostgreSQL LSN high part '{hi_str}': {e}"))
    })?;
    let lo = u64::from_str_radix(lo_str, 16).map_err(|e| {
        ReplicatorError::protocol(format!("invalid PostgreSQL LSN low part '{lo_str}': {e}"))
    })?;
    if lo > u32::MAX as u64 || hi > u32::MAX as u64 {
        return Err(ReplicatorError::protocol(format!(
            "PostgreSQL LSN component out of 32-bit range: '{trimmed}'"
        )));
    }
    Ok((hi << 32) | lo)
}

/// A single normalized CDC event produced by a `CdcSourceReader`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CdcEvent {
    pub seq_in_stream: u64,
    pub engine: EngineKind,
    pub entity: EntityRef,
    pub key: RecordKey,
    pub op: ChangeOp,
    pub position: SourcePosition,
    pub event_time_micros: Option<i64>,
    pub approx_bytes: usize,
}

impl CdcEvent {
    pub fn compute_approx_bytes(&self) -> usize {
        Self::estimate_size(&self.entity, &self.key, &self.op)
    }

    pub fn estimate_size(entity: &EntityRef, key: &RecordKey, op: &ChangeOp) -> usize {
        96 + entity.namespace.as_ref().map_or(0, String::len)
            + entity.name.len()
            + key.approx_bytes()
            + op.approx_bytes()
    }

    pub fn with_computed_size(mut self) -> Self {
        self.approx_bytes = self.compute_approx_bytes();
        self
    }
}

/// Accumulated mini-batch of canonical CDC events before schema mapping.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplicationBatch {
    pub batch_seq: u64,
    pub events: Vec<CdcEvent>,
    pub high_watermark: SourcePosition,
    pub byte_size_estimate: usize,
}

fn percent_encode_key_part(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.as_bytes() {
        let is_unreserved =
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b':' | b'.');
        if is_unreserved {
            out.push(*byte as char);
        } else {
            out.push('%');
            out.push(hex_upper(byte >> 4));
            out.push(hex_upper(byte & 0x0F));
        }
    }
    out
}

fn hex_upper(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        10..=15 => (b'A' + (nibble - 10)) as char,
        _ => unreachable!(),
    }
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        let hi = b >> 4;
        let lo = b & 0x0F;
        out.push(if hi < 10 {
            (b'0' + hi) as char
        } else {
            (b'a' + hi - 10) as char
        });
        out.push(if lo < 10 {
            (b'0' + lo) as char
        } else {
            (b'a' + lo - 10) as char
        });
    }
    out
}

fn format_timestamp_iso(micros_utc: i64, tz_offset_secs: Option<i32>) -> String {
    let secs = micros_utc.div_euclid(1_000_000);
    let nanos = (micros_utc.rem_euclid(1_000_000) as u32) * 1_000;
    let Some(dt_utc) = chrono::DateTime::from_timestamp(secs, nanos) else {
        return micros_utc.to_string();
    };
    match tz_offset_secs {
        Some(offset_secs) => {
            if let Some(offset) = chrono::FixedOffset::east_opt(offset_secs) {
                dt_utc.with_timezone(&offset).to_rfc3339()
            } else {
                dt_utc.to_rfc3339()
            }
        }
        None => dt_utc.to_rfc3339(),
    }
}
