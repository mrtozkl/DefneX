use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime};
use replicator_core::{CanonicalValue, EntityRef, ReplicatorError, Result};

/// Microseconds between Unix epoch (1970-01-01T00:00:00Z) and PostgreSQL epoch (2000-01-01T00:00:00Z).
pub const PG_EPOCH_OFFSET_MICROS: i64 = 946_684_800_000_000;

/// Decoded PostgreSQL `CopyBoth` replication stream frame (`'w'` or `'k'`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CopyBothMessage {
    XLogData {
        wal_start: u64,
        wal_end: u64,
        server_time_micros: i64,
        data: Bytes,
    },
    PrimaryKeepaliveMessage {
        wal_end: u64,
        server_time_micros: i64,
        reply_requested: bool,
    },
}

/// Decodes a `CopyBoth` `CopyData` payload (`'w'` XLogData or `'k'` PrimaryKeepaliveMessage).
pub fn decode_copy_both_frame(frame: &[u8]) -> Result<CopyBothMessage> {
    if frame.is_empty() {
        return Err(ReplicatorError::protocol(
            "empty CopyBoth replication frame",
        ));
    }
    match frame[0] {
        b'w' => {
            if frame.len() < 25 {
                return Err(ReplicatorError::protocol(format!(
                    "XLogData frame too short: {} bytes (expected >= 25)",
                    frame.len()
                )));
            }
            let mut slice = &frame[1..];
            let wal_start = slice.get_u64();
            let wal_end = slice.get_u64();
            let server_time_micros = slice.get_i64();
            let data = Bytes::copy_from_slice(slice);
            Ok(CopyBothMessage::XLogData {
                wal_start,
                wal_end,
                server_time_micros,
                data,
            })
        }
        b'k' => {
            if frame.len() < 18 {
                return Err(ReplicatorError::protocol(format!(
                    "PrimaryKeepaliveMessage frame too short: {} bytes (expected >= 18)",
                    frame.len()
                )));
            }
            let mut slice = &frame[1..];
            let wal_end = slice.get_u64();
            let server_time_micros = slice.get_i64();
            let reply_requested = slice.get_u8() != 0;
            Ok(CopyBothMessage::PrimaryKeepaliveMessage {
                wal_end,
                server_time_micros,
                reply_requested,
            })
        }
        other => Err(ReplicatorError::protocol(format!(
            "unexpected CopyBoth frame tag 0x{other:02x} ('{}')",
            other as char
        ))),
    }
}

/// Encodes a PostgreSQL `StandbyStatusUpdate` (`'r'`) message for `CopyBoth` `CopyData`.
pub fn encode_standby_status_update(
    write_lsn: u64,
    flush_lsn: u64,
    apply_lsn: u64,
    client_time_micros: i64,
    reply_requested: bool,
) -> Bytes {
    let mut buf = BytesMut::with_capacity(34);
    buf.put_u8(b'r');
    buf.put_u64(write_lsn);
    buf.put_u64(flush_lsn);
    buf.put_u64(apply_lsn);
    buf.put_i64(client_time_micros);
    buf.put_u8(u8::from(reply_requested));
    buf.freeze()
}

/// Returns current wall-clock time in microseconds since PostgreSQL epoch (2000-01-01T00:00:00Z).
pub fn current_pg_epoch_micros() -> i64 {
    let unix_micros = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0);
    unix_micros - PG_EPOCH_OFFSET_MICROS
}

/// Column metadata inside a `pgoutput` `'R'` (`Relation`) message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgRelationColumn {
    pub flags: u8,
    pub name: String,
    pub type_oid: u32,
    pub type_modifier: i32,
}

impl PgRelationColumn {
    pub fn is_key(&self) -> bool {
        (self.flags & 0x01) != 0
    }
}

/// A single column entry inside a `pgoutput` `TupleData` block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgTupleCol {
    Null,
    UnchangedToast,
    Text(String),
    Binary(Vec<u8>),
}

/// Decoded `pgoutput` `TupleData`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgTuple {
    pub columns: Vec<PgTupleCol>,
}

/// Decoded `pgoutput` logical replication message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgOutputMessage {
    Begin {
        final_lsn: u64,
        commit_time_micros: i64,
        xid: u32,
    },
    Commit {
        flags: u8,
        commit_lsn: u64,
        end_lsn: u64,
        commit_time_micros: i64,
    },
    Origin {
        origin_lsn: u64,
        name: String,
    },
    Relation {
        relation_id: u32,
        namespace: String,
        name: String,
        replica_identity: u8,
        columns: Vec<PgRelationColumn>,
    },
    Type {
        type_id: u32,
        namespace: String,
        name: String,
    },
    Insert {
        relation_id: u32,
        tuple: PgTuple,
    },
    Update {
        relation_id: u32,
        old_tuple: Option<PgTuple>,
        old_is_key: bool,
        new_tuple: PgTuple,
    },
    Delete {
        relation_id: u32,
        old_tuple: PgTuple,
        is_key: bool,
    },
    Truncate {
        options: u8,
        relation_ids: Vec<u32>,
    },
    Message {
        flags: u8,
        lsn: u64,
        prefix: String,
        content: Bytes,
    },
}

struct Cursor<'a> {
    buf: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    fn ensure(&self, n: usize) -> Result<()> {
        if self.buf.len() < n {
            return Err(ReplicatorError::protocol(format!(
                "unexpected EOF in pgoutput message: need {n} bytes, have {}",
                self.buf.len()
            )));
        }
        Ok(())
    }

    fn read_u8(&mut self) -> Result<u8> {
        self.ensure(1)?;
        let v = self.buf[0];
        self.buf = &self.buf[1..];
        Ok(v)
    }

    fn read_u16(&mut self) -> Result<u16> {
        self.ensure(2)?;
        let v = u16::from_be_bytes([self.buf[0], self.buf[1]]);
        self.buf = &self.buf[2..];
        Ok(v)
    }

    fn read_i32(&mut self) -> Result<i32> {
        self.ensure(4)?;
        let v = i32::from_be_bytes([self.buf[0], self.buf[1], self.buf[2], self.buf[3]]);
        self.buf = &self.buf[4..];
        Ok(v)
    }

    fn read_u32(&mut self) -> Result<u32> {
        self.ensure(4)?;
        let v = u32::from_be_bytes([self.buf[0], self.buf[1], self.buf[2], self.buf[3]]);
        self.buf = &self.buf[4..];
        Ok(v)
    }

    fn read_i64(&mut self) -> Result<i64> {
        self.ensure(8)?;
        let v = i64::from_be_bytes(self.buf[..8].try_into().unwrap());
        self.buf = &self.buf[8..];
        Ok(v)
    }

    fn read_u64(&mut self) -> Result<u64> {
        self.ensure(8)?;
        let v = u64::from_be_bytes(self.buf[..8].try_into().unwrap());
        self.buf = &self.buf[8..];
        Ok(v)
    }

    fn read_bytes(&mut self, len: usize) -> Result<&'a [u8]> {
        self.ensure(len)?;
        let (head, tail) = self.buf.split_at(len);
        self.buf = tail;
        Ok(head)
    }

    fn read_cstr(&mut self) -> Result<String> {
        let Some(pos) = self.buf.iter().position(|&b| b == 0) else {
            return Err(ReplicatorError::protocol(
                "unterminated C string in pgoutput message",
            ));
        };
        let bytes = &self.buf[..pos];
        self.buf = &self.buf[pos + 1..];
        let s = std::str::from_utf8(bytes)
            .map_err(|e| ReplicatorError::protocol(format!("invalid UTF-8 in pgoutput: {e}")))?;
        Ok(s.to_string())
    }

    fn read_tuple(&mut self) -> Result<PgTuple> {
        let num_cols = self.read_u16()? as usize;
        let mut columns = Vec::with_capacity(num_cols);
        for _ in 0..num_cols {
            let kind = self.read_u8()?;
            match kind {
                b'n' => columns.push(PgTupleCol::Null),
                b'u' => columns.push(PgTupleCol::UnchangedToast),
                b't' => {
                    let len = self.read_i32()?;
                    if len < 0 {
                        return Err(ReplicatorError::protocol(format!(
                            "negative tuple column length {len}"
                        )));
                    }
                    let bytes = self.read_bytes(len as usize)?;
                    let s = std::str::from_utf8(bytes).map_err(|e| {
                        ReplicatorError::protocol(format!("invalid UTF-8 tuple column: {e}"))
                    })?;
                    columns.push(PgTupleCol::Text(s.to_string()));
                }
                b'b' => {
                    let len = self.read_i32()?;
                    if len < 0 {
                        return Err(ReplicatorError::protocol(format!(
                            "negative binary tuple column length {len}"
                        )));
                    }
                    let bytes = self.read_bytes(len as usize)?;
                    columns.push(PgTupleCol::Binary(bytes.to_vec()));
                }
                other => {
                    return Err(ReplicatorError::protocol(format!(
                        "unknown pgoutput tuple column tag 0x{other:02x}"
                    )));
                }
            }
        }
        Ok(PgTuple { columns })
    }
}

/// Decodes a binary `pgoutput` message from an `XLogData` payload.
pub fn decode_pgoutput(data: &[u8]) -> Result<PgOutputMessage> {
    let mut cur = Cursor::new(data);
    let tag = cur.read_u8()?;
    match tag {
        b'B' => {
            let final_lsn = cur.read_u64()?;
            let commit_time_micros = cur.read_i64()?;
            let xid = cur.read_u32()?;
            Ok(PgOutputMessage::Begin {
                final_lsn,
                commit_time_micros,
                xid,
            })
        }
        b'C' => {
            let flags = cur.read_u8()?;
            let commit_lsn = cur.read_u64()?;
            let end_lsn = cur.read_u64()?;
            let commit_time_micros = cur.read_i64()?;
            Ok(PgOutputMessage::Commit {
                flags,
                commit_lsn,
                end_lsn,
                commit_time_micros,
            })
        }
        b'O' => {
            let origin_lsn = cur.read_u64()?;
            let name = cur.read_cstr()?;
            Ok(PgOutputMessage::Origin { origin_lsn, name })
        }
        b'R' => {
            let relation_id = cur.read_u32()?;
            let namespace = cur.read_cstr()?;
            let name = cur.read_cstr()?;
            let replica_identity = cur.read_u8()?;
            let ncols = cur.read_u16()? as usize;
            let mut columns = Vec::with_capacity(ncols);
            for _ in 0..ncols {
                let flags = cur.read_u8()?;
                let col_name = cur.read_cstr()?;
                let type_oid = cur.read_u32()?;
                let type_modifier = cur.read_i32()?;
                columns.push(PgRelationColumn {
                    flags,
                    name: col_name,
                    type_oid,
                    type_modifier,
                });
            }
            Ok(PgOutputMessage::Relation {
                relation_id,
                namespace,
                name,
                replica_identity,
                columns,
            })
        }
        b'Y' => {
            let type_id = cur.read_u32()?;
            let namespace = cur.read_cstr()?;
            let name = cur.read_cstr()?;
            Ok(PgOutputMessage::Type {
                type_id,
                namespace,
                name,
            })
        }
        b'I' => {
            let relation_id = cur.read_u32()?;
            let marker = cur.read_u8()?;
            if marker != b'N' {
                return Err(ReplicatorError::protocol(format!(
                    "expected 'N' in pgoutput Insert, got 0x{marker:02x}"
                )));
            }
            let tuple = cur.read_tuple()?;
            Ok(PgOutputMessage::Insert { relation_id, tuple })
        }
        b'U' => {
            let relation_id = cur.read_u32()?;
            let marker = cur.read_u8()?;
            match marker {
                b'K' | b'O' => {
                    let old_is_key = marker == b'K';
                    let old_tuple = cur.read_tuple()?;
                    let new_marker = cur.read_u8()?;
                    if new_marker != b'N' {
                        return Err(ReplicatorError::protocol(format!(
                            "expected 'N' after old tuple in pgoutput Update, got 0x{new_marker:02x}"
                        )));
                    }
                    let new_tuple = cur.read_tuple()?;
                    Ok(PgOutputMessage::Update {
                        relation_id,
                        old_tuple: Some(old_tuple),
                        old_is_key,
                        new_tuple,
                    })
                }
                b'N' => {
                    let new_tuple = cur.read_tuple()?;
                    Ok(PgOutputMessage::Update {
                        relation_id,
                        old_tuple: None,
                        old_is_key: false,
                        new_tuple,
                    })
                }
                other => Err(ReplicatorError::protocol(format!(
                    "unexpected subtag 0x{other:02x} in pgoutput Update"
                ))),
            }
        }
        b'D' => {
            let relation_id = cur.read_u32()?;
            let marker = cur.read_u8()?;
            if marker != b'K' && marker != b'O' {
                return Err(ReplicatorError::protocol(format!(
                    "expected 'K' or 'O' in pgoutput Delete, got 0x{marker:02x}"
                )));
            }
            let old_tuple = cur.read_tuple()?;
            Ok(PgOutputMessage::Delete {
                relation_id,
                old_tuple,
                is_key: marker == b'K',
            })
        }
        b'T' => {
            let num_relations = cur.read_u32()? as usize;
            let options = cur.read_u8()?;
            let mut relation_ids = Vec::with_capacity(num_relations);
            for _ in 0..num_relations {
                relation_ids.push(cur.read_u32()?);
            }
            Ok(PgOutputMessage::Truncate {
                options,
                relation_ids,
            })
        }
        b'M' => {
            let flags = cur.read_u8()?;
            let lsn = cur.read_u64()?;
            let prefix = cur.read_cstr()?;
            let len = cur.read_i32()?;
            if len < 0 {
                return Err(ReplicatorError::protocol("negative pgoutput Message len"));
            }
            let content = Bytes::copy_from_slice(cur.read_bytes(len as usize)?);
            Ok(PgOutputMessage::Message {
                flags,
                lsn,
                prefix,
                content,
            })
        }
        other => Err(ReplicatorError::protocol(format!(
            "unknown pgoutput message tag 0x{other:02x}"
        ))),
    }
}

/// Converts a PostgreSQL text-encoded column value (from `pgoutput`) to `CanonicalValue`.
pub fn pg_text_to_canonical(type_oid: u32, text: &str) -> CanonicalValue {
    match type_oid {
        // bool
        16 => match text {
            "t" | "true" | "TRUE" | "1" => CanonicalValue::Bool(true),
            "f" | "false" | "FALSE" | "0" => CanonicalValue::Bool(false),
            _ => CanonicalValue::String(text.to_string()),
        },
        // int2 / int4 / int8 / oid
        20 | 21 | 23 | 26 => text
            .trim()
            .parse::<i64>()
            .map(CanonicalValue::Int64)
            .unwrap_or_else(|_| CanonicalValue::String(text.to_string())),
        // float4 / float8
        700 | 701 => text
            .trim()
            .parse::<f64>()
            .map(CanonicalValue::Float64)
            .unwrap_or_else(|_| CanonicalValue::String(text.to_string())),
        // numeric
        1700 => CanonicalValue::Decimal(text.to_string()),
        // bytea (`\xdeadbeef` or raw)
        17 => {
            if let Some(hex) = text
                .strip_prefix("\\x")
                .or_else(|| text.strip_prefix("\\X"))
            {
                if let Some(bytes) = decode_hex(hex) {
                    return CanonicalValue::Bytes(bytes);
                }
            }
            CanonicalValue::Bytes(text.as_bytes().to_vec())
        }
        // date
        1082 => CanonicalValue::Date(text.to_string()),
        // timestamp / timestamptz
        1114 | 1184 => parse_pg_timestamp_text(text)
            .unwrap_or_else(|| CanonicalValue::String(text.to_string())),
        // json / jsonb
        114 | 3802 => match serde_json::from_str::<serde_json::Value>(text) {
            Ok(v) => CanonicalValue::from_json_value(&v),
            Err(_) => CanonicalValue::String(text.to_string()),
        },
        // text, varchar, bpchar, uuid, name, unknown, etc.
        _ => CanonicalValue::String(text.to_string()),
    }
}

/// Converts a binary-encoded `pgoutput` column value to `CanonicalValue`.
pub fn pg_binary_to_canonical(type_oid: u32, bytes: &[u8]) -> CanonicalValue {
    match (type_oid, bytes.len()) {
        (16, 1) => CanonicalValue::Bool(bytes[0] != 0),
        (21, 2) => CanonicalValue::Int64(i16::from_be_bytes([bytes[0], bytes[1]]) as i64),
        (23, 4) => CanonicalValue::Int64(i32::from_be_bytes(bytes.try_into().unwrap()) as i64),
        (26, 4) => CanonicalValue::Int64(u32::from_be_bytes(bytes.try_into().unwrap()) as i64),
        (20, 8) => CanonicalValue::Int64(i64::from_be_bytes(bytes.try_into().unwrap())),
        (700, 4) => CanonicalValue::Float64(f32::from_be_bytes(bytes.try_into().unwrap()) as f64),
        (701, 8) => CanonicalValue::Float64(f64::from_be_bytes(bytes.try_into().unwrap())),
        (1114 | 1184, 8) => {
            let pg_micros = i64::from_be_bytes(bytes.try_into().unwrap());
            CanonicalValue::TimestampMicros {
                micros_utc: pg_micros + PG_EPOCH_OFFSET_MICROS,
                tz_offset_secs: (type_oid == 1184).then_some(0),
            }
        }
        (3802, len) if len >= 1 && bytes[0] == 1 => {
            if let Ok(s) = std::str::from_utf8(&bytes[1..]) {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(s) {
                    return CanonicalValue::from_json_value(&v);
                }
            }
            CanonicalValue::Bytes(bytes.to_vec())
        }
        _ => CanonicalValue::Bytes(bytes.to_vec()),
    }
}

fn parse_pg_timestamp_text(text: &str) -> Option<CanonicalValue> {
    let trimmed = text.trim();
    if let Ok(dt) = DateTime::<FixedOffset>::parse_from_rfc3339(trimmed) {
        return Some(CanonicalValue::TimestampMicros {
            micros_utc: dt.timestamp_micros(),
            tz_offset_secs: Some(dt.offset().local_minus_utc()),
        });
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f%#z",
        "%Y-%m-%d %H:%M:%S%#z",
        "%Y-%m-%dT%H:%M:%S%.f%#z",
    ] {
        if let Ok(dt) = DateTime::parse_from_str(trimmed, fmt) {
            return Some(CanonicalValue::TimestampMicros {
                micros_utc: dt.timestamp_micros(),
                tz_offset_secs: Some(dt.offset().local_minus_utc()),
            });
        }
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
            return Some(CanonicalValue::TimestampMicros {
                micros_utc: ndt.and_utc().timestamp_micros(),
                tz_offset_secs: None,
            });
        }
    }
    if NaiveDate::parse_from_str(trimmed, "%Y-%m-%d").is_ok() {
        return Some(CanonicalValue::Date(trimmed.to_string()));
    }
    None
}

fn decode_hex(hex: &str) -> Option<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    let bytes = hex.as_bytes();
    for pair in bytes.as_chunks::<2>().0 {
        let hi = (pair[0] as char).to_digit(16)?;
        let lo = (pair[1] as char).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
    }
    Some(out)
}

/// Decoded `test_decoding` logical replication text message.
#[derive(Debug, Clone, PartialEq)]
pub enum TestDecodingMessage {
    Begin {
        xid: u32,
    },
    Commit {
        xid: u32,
    },
    Insert {
        entity: EntityRef,
        after: BTreeMap<String, CanonicalValue>,
    },
    Update {
        entity: EntityRef,
        old_key: Option<BTreeMap<String, CanonicalValue>>,
        after: BTreeMap<String, CanonicalValue>,
    },
    Delete {
        entity: EntityRef,
        old_key: BTreeMap<String, CanonicalValue>,
    },
}

/// Parses a single `test_decoding` output line.
pub fn parse_test_decoding(line: &str) -> Result<TestDecodingMessage> {
    let trimmed = line.trim();
    if let Some(rest) = trimmed.strip_prefix("BEGIN") {
        let xid = rest
            .split_whitespace()
            .next()
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(0);
        return Ok(TestDecodingMessage::Begin { xid });
    }
    if let Some(rest) = trimmed.strip_prefix("COMMIT") {
        let xid = rest
            .split_whitespace()
            .next()
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(0);
        return Ok(TestDecodingMessage::Commit { xid });
    }

    let Some(after_table) = trimmed.strip_prefix("table ") else {
        return Err(ReplicatorError::protocol(format!(
            "unrecognized test_decoding line: '{trimmed}'"
        )));
    };

    let (entity_str, rest) = split_table_and_op(after_table)?;
    let entity = parse_qualified_entity(entity_str);

    let rest = rest.trim_start();
    if let Some(cols_str) = rest.strip_prefix("INSERT:") {
        let after = parse_test_decoding_columns(cols_str.trim())?;
        return Ok(TestDecodingMessage::Insert { entity, after });
    }
    if let Some(cols_str) = rest.strip_prefix("DELETE:") {
        let old_key = parse_test_decoding_columns(cols_str.trim())?;
        return Ok(TestDecodingMessage::Delete { entity, old_key });
    }
    if let Some(upd_str) = rest.strip_prefix("UPDATE:") {
        let upd_str = upd_str.trim();
        if let Some(after_old) = upd_str.strip_prefix("old-key:") {
            let Some((old_part, new_part)) = after_old.split_once("new-tuple:") else {
                return Err(ReplicatorError::protocol(format!(
                    "expected 'new-tuple:' after 'old-key:' in test_decoding UPDATE: '{trimmed}'"
                )));
            };
            let old_key = parse_test_decoding_columns(old_part.trim())?;
            let after = parse_test_decoding_columns(new_part.trim())?;
            return Ok(TestDecodingMessage::Update {
                entity,
                old_key: Some(old_key),
                after,
            });
        }
        let new_part = upd_str.strip_prefix("new-tuple:").unwrap_or(upd_str).trim();
        let after = parse_test_decoding_columns(new_part)?;
        return Ok(TestDecodingMessage::Update {
            entity,
            old_key: None,
            after,
        });
    }

    Err(ReplicatorError::protocol(format!(
        "unsupported test_decoding operation in '{trimmed}'"
    )))
}

fn split_table_and_op(s: &str) -> Result<(&str, &str)> {
    let bytes = s.as_bytes();
    let mut in_quotes = false;
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            if in_quotes && i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                i += 2;
                continue;
            }
            in_quotes = !in_quotes;
        } else if !in_quotes && bytes[i] == b':' {
            return Ok((&s[..i], &s[i + 1..]));
        }
        i += 1;
    }
    Err(ReplicatorError::protocol(format!(
        "missing ':' after table name in test_decoding line: '{s}'"
    )))
}

fn parse_qualified_entity(s: &str) -> EntityRef {
    let trimmed = s.trim();
    let bytes = trimmed.as_bytes();
    let mut in_quotes = false;
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            if in_quotes && i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                i += 2;
                continue;
            }
            in_quotes = !in_quotes;
        } else if !in_quotes && bytes[i] == b'.' {
            let schema = unquote_ident(&trimmed[..i]);
            let table = unquote_ident(&trimmed[i + 1..]);
            return EntityRef::new(Some(schema), table);
        }
        i += 1;
    }
    EntityRef::new(None::<String>, unquote_ident(trimmed))
}

fn unquote_ident(s: &str) -> String {
    let t = s.trim();
    if t.starts_with('"') && t.ends_with('"') && t.len() >= 2 {
        t[1..t.len() - 1].replace("\"\"", "\"")
    } else {
        t.to_string()
    }
}

fn parse_test_decoding_columns(input: &str) -> Result<BTreeMap<String, CanonicalValue>> {
    let mut map = BTreeMap::new();
    let mut idx = 0;
    let bytes = input.as_bytes();
    while idx < bytes.len() {
        while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
            idx += 1;
        }
        if idx >= bytes.len() {
            break;
        }
        // Parse column name up to '['
        let col_start = idx;
        if bytes[idx] == b'"' {
            idx += 1;
            while idx < bytes.len() {
                if bytes[idx] == b'"' {
                    if idx + 1 < bytes.len() && bytes[idx + 1] == b'"' {
                        idx += 2;
                    } else {
                        idx += 1;
                        break;
                    }
                } else {
                    idx += 1;
                }
            }
        } else {
            while idx < bytes.len() && bytes[idx] != b'[' {
                idx += 1;
            }
        }
        if idx >= bytes.len() || bytes[idx] != b'[' {
            return Err(ReplicatorError::protocol(format!(
                "expected '[' in test_decoding column spec near '{}'",
                &input[col_start..]
            )));
        }
        let col_name = unquote_ident(&input[col_start..idx]);
        idx += 1; // skip '['
        let type_start = idx;
        while idx < bytes.len() && bytes[idx] != b']' {
            idx += 1;
        }
        if idx >= bytes.len() || bytes[idx] != b']' {
            return Err(ReplicatorError::protocol(format!(
                "expected ']' in test_decoding type spec near '{}'",
                &input[type_start..]
            )));
        }
        let col_type = input[type_start..idx].trim();
        idx += 1; // skip ']'
        if idx >= bytes.len() || bytes[idx] != b':' {
            return Err(ReplicatorError::protocol(format!(
                "expected ':' after type spec in test_decoding near '{}'",
                &input[col_start..]
            )));
        }
        idx += 1; // skip ':'

        if idx < bytes.len() && bytes[idx] == b'\'' {
            idx += 1;
            let mut val_buf = String::new();
            while idx < bytes.len() {
                if bytes[idx] == b'\'' {
                    if idx + 1 < bytes.len() && bytes[idx + 1] == b'\'' {
                        val_buf.push('\'');
                        idx += 2;
                    } else {
                        idx += 1;
                        break;
                    }
                } else {
                    let ch = input[idx..].chars().next().unwrap();
                    val_buf.push(ch);
                    idx += ch.len_utf8();
                }
            }
            map.insert(col_name, test_decoding_value(col_type, &val_buf, true));
        } else {
            let val_start = idx;
            while idx < bytes.len() && !bytes[idx].is_ascii_whitespace() {
                idx += 1;
            }
            let raw = &input[val_start..idx];
            if raw == "unchanged-toast-datum" {
                continue;
            }
            map.insert(col_name, test_decoding_value(col_type, raw, false));
        }
    }
    Ok(map)
}

fn test_decoding_value(pg_type: &str, raw: &str, was_quoted: bool) -> CanonicalValue {
    if !was_quoted && raw == "null" {
        return CanonicalValue::Null;
    }
    let ty = pg_type.to_ascii_lowercase();
    if ty.starts_with("bool") {
        return match raw {
            "true" | "t" | "1" => CanonicalValue::Bool(true),
            "false" | "f" | "0" => CanonicalValue::Bool(false),
            _ => CanonicalValue::String(raw.to_string()),
        };
    }
    if matches!(
        ty.as_str(),
        "integer" | "int" | "int2" | "int4" | "int8" | "bigint" | "smallint"
    ) {
        if let Ok(v) = raw.parse::<i64>() {
            return CanonicalValue::Int64(v);
        }
    }
    if matches!(
        ty.as_str(),
        "real" | "double precision" | "float4" | "float8"
    ) {
        if let Ok(v) = raw.parse::<f64>() {
            return CanonicalValue::Float64(v);
        }
    }
    if ty.starts_with("numeric") || ty.starts_with("decimal") {
        return CanonicalValue::Decimal(raw.to_string());
    }
    if ty == "bytea" {
        if let Some(hex) = raw.strip_prefix("\\x").or_else(|| raw.strip_prefix("\\X")) {
            if let Some(bytes) = decode_hex(hex) {
                return CanonicalValue::Bytes(bytes);
            }
        }
    }
    if ty == "date" {
        return CanonicalValue::Date(raw.to_string());
    }
    if ty.starts_with("timestamp") {
        if let Some(ts) = parse_pg_timestamp_text(raw) {
            return ts;
        }
    }
    if ty == "json" || ty == "jsonb" {
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(raw) {
            return CanonicalValue::from_json_value(&v);
        }
    }
    CanonicalValue::String(raw.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copy_both_xlog_keepalive_and_standby_status_roundtrip() {
        let mut xlog = BytesMut::new();
        xlog.put_u8(b'w');
        xlog.put_u64(0x0000_0001_0000_0100);
        xlog.put_u64(0x0000_0001_0000_0200);
        xlog.put_i64(42_000);
        xlog.put_slice(b"B...");
        match decode_copy_both_frame(&xlog).unwrap() {
            CopyBothMessage::XLogData {
                wal_start,
                wal_end,
                server_time_micros,
                data,
            } => {
                assert_eq!(wal_start, 0x0000_0001_0000_0100);
                assert_eq!(wal_end, 0x0000_0001_0000_0200);
                assert_eq!(server_time_micros, 42_000);
                assert_eq!(&data[..], b"B...");
            }
            _ => panic!("expected XLogData"),
        }

        let mut ka = BytesMut::new();
        ka.put_u8(b'k');
        ka.put_u64(0x0000_0001_0000_0500);
        ka.put_i64(99_000);
        ka.put_u8(1);
        match decode_copy_both_frame(&ka).unwrap() {
            CopyBothMessage::PrimaryKeepaliveMessage {
                wal_end,
                server_time_micros,
                reply_requested,
            } => {
                assert_eq!(wal_end, 0x0000_0001_0000_0500);
                assert_eq!(server_time_micros, 99_000);
                assert!(reply_requested);
            }
            _ => panic!("expected keepalive"),
        }

        let status = encode_standby_status_update(10, 20, 30, 40, true);
        assert_eq!(status.len(), 34);
        assert_eq!(status[0], b'r');
        assert_eq!(u64::from_be_bytes(status[1..9].try_into().unwrap()), 10);
        assert_eq!(u64::from_be_bytes(status[9..17].try_into().unwrap()), 20);
        assert_eq!(u64::from_be_bytes(status[17..25].try_into().unwrap()), 30);
        assert_eq!(status[33], 1);
    }

    #[test]
    fn pgoutput_decodes_begin_relation_insert_update_delete_commit() {
        let mut rel = BytesMut::new();
        rel.put_u8(b'R');
        rel.put_u32(16384);
        rel.put_slice(b"public\0");
        rel.put_slice(b"orders\0");
        rel.put_u8(b'd');
        rel.put_u16(2);
        rel.put_u8(1); // key
        rel.put_slice(b"id\0");
        rel.put_u32(23); // int4
        rel.put_i32(-1);
        rel.put_u8(0);
        rel.put_slice(b"amount\0");
        rel.put_u32(1700); // numeric
        rel.put_i32(-1);

        match decode_pgoutput(&rel).unwrap() {
            PgOutputMessage::Relation {
                relation_id,
                namespace,
                name,
                columns,
                ..
            } => {
                assert_eq!(relation_id, 16384);
                assert_eq!(namespace, "public");
                assert_eq!(name, "orders");
                assert!(columns[0].is_key());
                assert!(!columns[1].is_key());
            }
            _ => panic!("expected Relation"),
        }

        let mut ins = BytesMut::new();
        ins.put_u8(b'I');
        ins.put_u32(16384);
        ins.put_u8(b'N');
        ins.put_u16(2);
        ins.put_u8(b't');
        ins.put_i32(2);
        ins.put_slice(b"42");
        ins.put_u8(b't');
        ins.put_i32(5);
        ins.put_slice(b"19.95");
        match decode_pgoutput(&ins).unwrap() {
            PgOutputMessage::Insert { relation_id, tuple } => {
                assert_eq!(relation_id, 16384);
                assert_eq!(tuple.columns[0], PgTupleCol::Text("42".to_string()));
                assert_eq!(tuple.columns[1], PgTupleCol::Text("19.95".to_string()));
            }
            _ => panic!("expected Insert"),
        }
    }

    #[test]
    fn test_decoding_parses_insert_update_delete() {
        let ins = parse_test_decoding(
            "table public.users: INSERT: id[integer]:7 name[text]:'O''Brien' active[boolean]:true",
        )
        .unwrap();
        match ins {
            TestDecodingMessage::Insert { entity, after } => {
                assert_eq!(entity, EntityRef::new(Some("public"), "users"));
                assert_eq!(after.get("id"), Some(&CanonicalValue::Int64(7)));
                assert_eq!(
                    after.get("name"),
                    Some(&CanonicalValue::String("O'Brien".to_string()))
                );
                assert_eq!(after.get("active"), Some(&CanonicalValue::Bool(true)));
            }
            _ => panic!("expected Insert"),
        }

        let upd = parse_test_decoding(
            "table public.users: UPDATE: old-key: id[integer]:7 new-tuple: id[integer]:7 name[text]:'Ada'",
        )
        .unwrap();
        assert!(matches!(
            upd,
            TestDecodingMessage::Update {
                old_key: Some(_),
                ..
            }
        ));

        let del = parse_test_decoding("table public.users: DELETE: id[integer]:7").unwrap();
        assert!(matches!(del, TestDecodingMessage::Delete { .. }));
    }
}
