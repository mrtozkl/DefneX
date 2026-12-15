use std::collections::BTreeMap;

use async_trait::async_trait;
use replicator_core::{
    CanonicalValue, CdcEvent, ChangeOp, EngineKind, EntityRef, RecordKey, ReplicatorError,
    Result, SourcePosition, VBucketCursor,
};
use serde_json::Value as JsonValue;

pub const MAGIC_REQUEST: u8 = 0x80;
pub const MAGIC_RESPONSE: u8 = 0x81;

pub const DATATYPE_RAW: u8 = 0x00;
pub const DATATYPE_JSON: u8 = 0x01;
pub const DATATYPE_SNAPPY: u8 = 0x02;
pub const DATATYPE_XATTR: u8 = 0x04;

pub const STATUS_OK: u16 = 0x0000;
pub const STATUS_KEY_ENOENT: u16 = 0x0001;
pub const STATUS_NOT_MY_VBUCKET: u16 = 0x0007;
pub const STATUS_ROLLBACK: u16 = 0x0023;
pub const STATUS_AUTH_CONTINUE: u16 = 0x0021;

pub const HELLO_FEATURE_DATATYPE: u16 = 0x0001;
pub const HELLO_FEATURE_TLS: u16 = 0x0002;
pub const HELLO_FEATURE_TCP_NODELAY: u16 = 0x0003;
pub const HELLO_FEATURE_XATTR: u16 = 0x0006;
pub const HELLO_FEATURE_XERROR: u16 = 0x0007;
pub const HELLO_FEATURE_SELECT_BUCKET: u16 = 0x0008;
pub const HELLO_FEATURE_SNAPPY: u16 = 0x000a;
pub const HELLO_FEATURE_JSON: u16 = 0x000b;
pub const HELLO_FEATURE_DUPLEX: u16 = 0x000c;
pub const HELLO_FEATURE_COLLECTIONS: u16 = 0x0012;

/// Memcached Binary Extended / Couchbase DCP opcodes.
#[allow(non_snake_case)]
pub mod DcpOpcode {
    pub const NOT_MY_VBUCKET: u8 = 0x07;
    pub const HELLO: u8 = 0x1f;
    pub const SASL_LIST_MECHS: u8 = 0x20;
    pub const SASL_AUTH: u8 = 0x21;
    pub const SASL_STEP: u8 = 0x22;
    pub const DCP_ROLLBACK: u8 = 0x23;
    pub const DCP_OPEN_CONNECTION: u8 = 0x50;
    pub const DCP_ADD_STREAM: u8 = 0x51;
    pub const DCP_CLOSE_STREAM: u8 = 0x52;
    pub const DCP_STREAM_REQ: u8 = 0x53;
    pub const DCP_GET_FAILOVER_LOG: u8 = 0x54;
    pub const DCP_STREAM_END: u8 = 0x55;
    pub const DCP_SNAPSHOT_MARKER: u8 = 0x56;
    pub const DCP_MUTATION: u8 = 0x57;
    pub const DCP_DELETION: u8 = 0x58;
    pub const DCP_EXPIRATION: u8 = 0x59;
    pub const DCP_SET_VBUCKET_STATE: u8 = 0x5b;
    pub const DCP_NOOP: u8 = 0x5c;
    pub const DCP_BUFFER_ACK: u8 = 0x5d;
    pub const DCP_CONTROL: u8 = 0x5e;
    pub const DCP_SYSTEM_EVENT: u8 = 0x5f;
    pub const SELECT_BUCKET: u8 = 0x89;
    pub const GET_CLUSTER_CONFIG: u8 = 0xb5;
}

/// 24-byte Memcached Binary Extended header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DcpHeader {
    pub magic: u8,
    pub opcode: u8,
    pub key_len: u16,
    pub extras_len: u8,
    pub datatype: u8,
    pub vbucket_or_status: u16,
    pub body_len: u32,
    pub opaque: u32,
    pub cas: u64,
}

impl DcpHeader {
    pub const LEN: usize = 24;

    pub fn encode(&self) -> [u8; 24] {
        let mut buf = [0u8; 24];
        buf[0] = self.magic;
        buf[1] = self.opcode;
        buf[2..4].copy_from_slice(&self.key_len.to_be_bytes());
        buf[4] = self.extras_len;
        buf[5] = self.datatype;
        buf[6..8].copy_from_slice(&self.vbucket_or_status.to_be_bytes());
        buf[8..12].copy_from_slice(&self.body_len.to_be_bytes());
        buf[12..16].copy_from_slice(&self.opaque.to_be_bytes());
        buf[16..24].copy_from_slice(&self.cas.to_be_bytes());
        buf
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < Self::LEN {
            return Err(ReplicatorError::protocol(format!(
                "DCP header truncated: expected 24 bytes, got {}",
                bytes.len()
            )));
        }
        let magic = bytes[0];
        if !matches!(magic, MAGIC_REQUEST | MAGIC_RESPONSE | 0x18 | 0x08) {
            return Err(ReplicatorError::protocol(format!(
                "invalid Memcached/DCP magic byte: 0x{magic:02x}"
            )));
        }
        Ok(Self {
            magic,
            opcode: bytes[1],
            key_len: u16::from_be_bytes([bytes[2], bytes[3]]),
            extras_len: bytes[4],
            datatype: bytes[5],
            vbucket_or_status: u16::from_be_bytes([bytes[6], bytes[7]]),
            body_len: u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]),
            opaque: u32::from_be_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]),
            cas: u64::from_be_bytes([
                bytes[16], bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22],
                bytes[23],
            ]),
        })
    }
}

/// Complete Memcached Binary Extended packet (24-byte header + body).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DcpRawPacket {
    pub header: DcpHeader,
    pub body: Vec<u8>,
}

impl DcpRawPacket {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        magic: u8,
        opcode: u8,
        datatype: u8,
        vbucket_or_status: u16,
        opaque: u32,
        cas: u64,
        extras: &[u8],
        key: &[u8],
        value: &[u8],
    ) -> Result<Self> {
        let extras_len = u8::try_from(extras.len()).map_err(|_| {
            ReplicatorError::protocol(format!("DCP extras too large: {}", extras.len()))
        })?;
        let key_len = u16::try_from(key.len()).map_err(|_| {
            ReplicatorError::protocol(format!("DCP key too large: {}", key.len()))
        })?;
        let total_body = extras.len() + key.len() + value.len();
        let body_len = u32::try_from(total_body).map_err(|_| {
            ReplicatorError::protocol(format!("DCP body too large: {total_body}"))
        })?;

        let mut body = Vec::with_capacity(total_body);
        body.extend_from_slice(extras);
        body.extend_from_slice(key);
        body.extend_from_slice(value);

        Ok(Self {
            header: DcpHeader {
                magic,
                opcode,
                key_len,
                extras_len,
                datatype,
                vbucket_or_status,
                body_len,
                opaque,
                cas,
            },
            body,
        })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(DcpHeader::LEN + self.body.len());
        let mut hdr = self.header;
        hdr.body_len = self.body.len() as u32;
        out.extend_from_slice(&hdr.encode());
        out.extend_from_slice(&self.body);
        out
    }

    pub fn decode(frame: &[u8]) -> Result<Self> {
        let header = DcpHeader::decode(frame)?;
        let expected_len = DcpHeader::LEN + header.body_len as usize;
        if frame.len() < expected_len {
            return Err(ReplicatorError::protocol(format!(
                "DCP frame truncated: expected {expected_len} bytes, got {}",
                frame.len()
            )));
        }
        let body = frame[DcpHeader::LEN..expected_len].to_vec();
        let pkt = Self { header, body };
        pkt.validate_lengths()?;
        Ok(pkt)
    }

    pub fn validate_lengths(&self) -> Result<()> {
        let needed = self.header.extras_len as usize + self.header.key_len as usize;
        if needed > self.body.len() {
            return Err(ReplicatorError::protocol(format!(
                "DCP packet body_len ({}) smaller than extras_len ({}) + key_len ({})",
                self.body.len(),
                self.header.extras_len,
                self.header.key_len
            )));
        }
        Ok(())
    }

    pub fn extras(&self) -> Result<&[u8]> {
        self.validate_lengths()?;
        Ok(&self.body[..self.header.extras_len as usize])
    }

    pub fn key(&self) -> Result<&[u8]> {
        self.validate_lengths()?;
        let start = self.header.extras_len as usize;
        let end = start + self.header.key_len as usize;
        Ok(&self.body[start..end])
    }

    pub fn value(&self) -> Result<&[u8]> {
        self.validate_lengths()?;
        let start = self.header.extras_len as usize + self.header.key_len as usize;
        Ok(&self.body[start..])
    }
}

/// Stream abstraction over Couchbase DCP raw packets (live TCP/TLS or deterministic harness).
#[async_trait]
pub trait DcpPacketStream: Send {
    async fn next_packet(&mut self) -> Result<Option<DcpRawPacket>>;
}

/// Decodes Couchbase 7+ unsigned LEB128 collection ID prefix from a raw DCP key.
pub fn decode_leb128_collection_id(key: &[u8]) -> Result<(u32, &[u8])> {
    let mut cid: u32 = 0;
    let mut shift: u32 = 0;
    for (idx, &byte) in key.iter().enumerate() {
        if idx >= 5 {
            return Err(ReplicatorError::protocol(
                "LEB128 collection ID exceeded 5 bytes",
            ));
        }
        let low = (byte & 0x7f) as u32;
        cid |= low
            .checked_shl(shift)
            .ok_or_else(|| ReplicatorError::protocol("LEB128 collection ID overflow"))?;
        if (byte & 0x80) == 0 {
            return Ok((cid, &key[idx + 1..]));
        }
        shift += 7;
    }
    Err(ReplicatorError::protocol(
        "unterminated LEB128 collection ID prefix in DCP key",
    ))
}

/// Strips the Couchbase XATTR header (`total_xattr_len: u32 BE` + xattr bytes) and returns the document body.
pub fn decode_xattr_body(payload: &[u8]) -> Result<&[u8]> {
    if payload.len() < 4 {
        return Err(ReplicatorError::protocol(
            "XATTR payload shorter than 4-byte length prefix",
        ));
    }
    let xattr_len = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
    let body_start = 4usize
        .checked_add(xattr_len)
        .ok_or_else(|| ReplicatorError::protocol("XATTR length overflow"))?;
    if body_start > payload.len() {
        return Err(ReplicatorError::protocol(format!(
            "XATTR length ({xattr_len}) exceeds payload size ({})",
            payload.len()
        )));
    }
    Ok(&payload[body_start..])
}

/// Applies Snappy decompression (`0x02`) and XATTR body extraction (`0x04`) according to Memcached `datatype`.
pub fn extract_document_body(datatype: u8, raw_value: &[u8]) -> Result<Vec<u8>> {
    let decompressed: Vec<u8>;
    let payload: &[u8] = if (datatype & DATATYPE_SNAPPY) != 0 {
        decompressed = snap::raw::Decoder::new()
            .decompress_vec(raw_value)
            .map_err(|e| ReplicatorError::protocol(format!("Snappy decompression failed: {e}")))?;
        &decompressed
    } else {
        raw_value
    };

    if (datatype & DATATYPE_XATTR) != 0 {
        Ok(decode_xattr_body(payload)?.to_vec())
    } else {
        Ok(payload.to_vec())
    }
}

/// Parsed `vBucketServerMap` and node service ports from Couchbase `GET_CLUSTER_CONFIG` (`0xb5`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VBucketMap {
    pub rev: Option<i64>,
    pub server_list: Vec<String>,
    pub tls_server_list: Vec<String>,
    pub vbucket_map: Vec<Vec<i32>>,
}

impl VBucketMap {
    pub fn from_cluster_config_json(bytes: &[u8]) -> Result<Self> {
        let root: JsonValue = serde_json::from_slice(bytes).map_err(|e| {
            ReplicatorError::protocol(format!("invalid Couchbase cluster config JSON: {e}"))
        })?;

        let rev = root.get("rev").and_then(JsonValue::as_i64);
        let vsm = root.get("vBucketServerMap").ok_or_else(|| {
            ReplicatorError::protocol("cluster config JSON missing 'vBucketServerMap'")
        })?;

        let server_list: Vec<String> = vsm
            .get("serverList")
            .and_then(JsonValue::as_array)
            .ok_or_else(|| {
                ReplicatorError::protocol("vBucketServerMap missing 'serverList'")
            })?
            .iter()
            .filter_map(|v| v.as_str().map(ToString::to_string))
            .collect();

        let vbucket_map: Vec<Vec<i32>> = vsm
            .get("vBucketMap")
            .and_then(JsonValue::as_array)
            .ok_or_else(|| {
                ReplicatorError::protocol("vBucketServerMap missing 'vBucketMap'")
            })?
            .iter()
            .map(|row| {
                row.as_array()
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|n| n.as_i64().map(|x| x as i32))
                            .collect()
                    })
                    .unwrap_or_default()
            })
            .collect();

        let mut tls_server_list = Vec::with_capacity(server_list.len());
        if let Some(nodes_ext) = root.get("nodesExt").and_then(JsonValue::as_array) {
            for (idx, node) in nodes_ext.iter().enumerate() {
                let host = node
                    .get("hostname")
                    .and_then(JsonValue::as_str)
                    .map(ToString::to_string)
                    .or_else(|| {
                        server_list
                            .get(idx)
                            .and_then(|s| s.rsplit_once(':').map(|(h, _)| h.to_string()))
                    })
                    .unwrap_or_else(|| "127.0.0.1".to_string());
                let kv_ssl = node
                    .get("services")
                    .and_then(|s| s.get("kvSSL"))
                    .and_then(JsonValue::as_u64)
                    .unwrap_or(11207);
                tls_server_list.push(format!("{host}:{kv_ssl}"));
            }
        }
        if tls_server_list.len() < server_list.len() {
            for srv in server_list.iter().skip(tls_server_list.len()) {
                let host = srv.rsplit_once(':').map(|(h, _)| h).unwrap_or(srv);
                tls_server_list.push(format!("{host}:11207"));
            }
        }

        Ok(Self {
            rev,
            server_list,
            tls_server_list,
            vbucket_map,
        })
    }

    pub fn num_vbuckets(&self) -> usize {
        self.vbucket_map.len()
    }

    pub fn active_node_for_vbucket(&self, vbucket: u16) -> Option<usize> {
        let row = self.vbucket_map.get(vbucket as usize)?;
        let active = *row.first()?;
        if active >= 0 {
            Some(active as usize)
        } else {
            None
        }
    }

    pub fn node_endpoint(&self, node_idx: usize, tls: bool) -> Option<&str> {
        if tls {
            self.tls_server_list.get(node_idx).map(String::as_str)
        } else {
            self.server_list.get(node_idx).map(String::as_str)
        }
    }

    pub fn vbuckets_for_node(&self, node_idx: usize) -> Vec<u16> {
        self.vbucket_map
            .iter()
            .enumerate()
            .filter_map(|(vb, row)| {
                if row.first().copied() == Some(node_idx as i32) {
                    u16::try_from(vb).ok()
                } else {
                    None
                }
            })
            .collect()
    }
}

/// Decoded action emitted by `DcpStreamDecoder`.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum DcpAction {
    Event(CdcEvent),
    Noop {
        opaque: u32,
    },
    SnapshotMarker {
        vbucket: u16,
        start_seqno: u64,
        end_seqno: u64,
        flags: u32,
    },
    FailoverLog {
        vbucket: u16,
        entries: Vec<(u64, u64)>,
    },
    Rollback {
        vbucket: u16,
        rollback_seqno: u64,
    },
    NotMyVBucket {
        vbucket: u16,
    },
    StreamEnd {
        vbucket: u16,
        flags: u32,
    },
    Ignored,
}

/// Pure stateful DCP packet decoder usable by both live TCP streams and deterministic harnesses.
pub struct DcpStreamDecoder {
    bucket: String,
    scope: String,
    default_collection: String,
    enable_collections: bool,
    collection_names: BTreeMap<u32, String>,
    cursors: BTreeMap<u16, VBucketCursor>,
    resume_floor_seqnos: BTreeMap<u16, u64>,
    pending_stream_reqs: BTreeMap<u32, u16>,
    next_seq: u64,
}

impl DcpStreamDecoder {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        bucket: impl Into<String>,
        scope: Option<String>,
        default_collection: Option<String>,
        enable_collections: bool,
        initial_cursors: BTreeMap<u16, VBucketCursor>,
    ) -> Self {
        let resume_floor_seqnos = initial_cursors
            .iter()
            .map(|(&vb, cur)| (vb, cur.seqno))
            .collect();
        Self {
            bucket: bucket.into(),
            scope: scope
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "_default".to_string()),
            default_collection: default_collection
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "_default".to_string()),
            enable_collections,
            collection_names: BTreeMap::from([(0, "_default".to_string())]),
            cursors: initial_cursors,
            resume_floor_seqnos,
            pending_stream_reqs: BTreeMap::new(),
            next_seq: 1,
        }
    }

    pub fn register_opaque_vbucket(&mut self, opaque: u32, vbucket: u16) {
        self.pending_stream_reqs.insert(opaque, vbucket);
    }

    pub fn register_collection(&mut self, collection_id: u32, name: impl Into<String>) {
        self.collection_names.insert(collection_id, name.into());
    }

    pub fn cursors(&self) -> &BTreeMap<u16, VBucketCursor> {
        &self.cursors
    }

    pub fn cursor_mut(&mut self, vbucket: u16) -> &mut VBucketCursor {
        self.cursors.entry(vbucket).or_insert(VBucketCursor {
            vbucket_uuid: 0,
            seqno: 0,
            snapshot_start: 0,
            snapshot_end: 0,
        })
    }

    pub fn should_emit_seqno(&self, vbucket: u16, seqno: u64) -> bool {
        let floor = self.resume_floor_seqnos.get(&vbucket).copied().unwrap_or(0);
        seqno > floor
    }

    pub fn handle_rollback(&mut self, vbucket: u16, rollback_seqno: u64, new_uuid: Option<u64>) {
        let cur = self.cursor_mut(vbucket);
        cur.seqno = rollback_seqno;
        if cur.snapshot_start > rollback_seqno {
            cur.snapshot_start = rollback_seqno;
        }
        if cur.snapshot_end > rollback_seqno {
            cur.snapshot_end = rollback_seqno;
        }
        if let Some(uuid) = new_uuid {
            cur.vbucket_uuid = uuid;
        }
        self.resume_floor_seqnos.insert(vbucket, rollback_seqno);
    }

    pub fn decode_packet(&mut self, packet: &DcpRawPacket) -> Result<DcpAction> {
        packet.validate_lengths()?;

        // Check response status codes for NOT_MY_VBUCKET (0x07) and ROLLBACK (0x23)
        if packet.header.magic == MAGIC_RESPONSE {
            if packet.header.vbucket_or_status == STATUS_NOT_MY_VBUCKET {
                let vbucket = self
                    .pending_stream_reqs
                    .get(&packet.header.opaque)
                    .copied()
                    .unwrap_or(0);
                return Ok(DcpAction::NotMyVBucket { vbucket });
            }
            if packet.header.vbucket_or_status == STATUS_ROLLBACK {
                let vbucket = self
                    .pending_stream_reqs
                    .get(&packet.header.opaque)
                    .copied()
                    .unwrap_or(0);
                let rollback_seqno = parse_rollback_seqno(packet)?;
                self.handle_rollback(vbucket, rollback_seqno, None);
                return Ok(DcpAction::Rollback {
                    vbucket,
                    rollback_seqno,
                });
            }
        }

        match packet.header.opcode {
            DcpOpcode::NOT_MY_VBUCKET => Ok(DcpAction::NotMyVBucket {
                vbucket: packet.header.vbucket_or_status,
            }),
            DcpOpcode::DCP_ROLLBACK => {
                let vbucket = packet.header.vbucket_or_status;
                let rollback_seqno = parse_rollback_seqno(packet)?;
                self.handle_rollback(vbucket, rollback_seqno, None);
                Ok(DcpAction::Rollback {
                    vbucket,
                    rollback_seqno,
                })
            }
            DcpOpcode::DCP_NOOP => Ok(DcpAction::Noop {
                opaque: packet.header.opaque,
            }),
            DcpOpcode::DCP_SNAPSHOT_MARKER => {
                let vbucket = packet.header.vbucket_or_status;
                let extras = packet.extras()?;
                if extras.len() < 20 {
                    return Err(ReplicatorError::protocol(format!(
                        "DCP_SNAPSHOT_MARKER extras too short: {} bytes",
                        extras.len()
                    )));
                }
                let start_seqno = u64::from_be_bytes(extras[0..8].try_into().unwrap());
                let end_seqno = u64::from_be_bytes(extras[8..16].try_into().unwrap());
                let flags = u32::from_be_bytes(extras[16..20].try_into().unwrap());
                let cur = self.cursor_mut(vbucket);
                cur.snapshot_start = start_seqno;
                cur.snapshot_end = end_seqno;
                Ok(DcpAction::SnapshotMarker {
                    vbucket,
                    start_seqno,
                    end_seqno,
                    flags,
                })
            }
            DcpOpcode::DCP_GET_FAILOVER_LOG if packet.header.magic == MAGIC_RESPONSE => {
                let val = packet.value()?;
                if !val.len().is_multiple_of(16) {
                    return Err(ReplicatorError::protocol(format!(
                        "DCP_GET_FAILOVER_LOG response length {} not multiple of 16",
                        val.len()
                    )));
                }
                let (chunks, _) = val.as_chunks::<16>();
                let mut entries = Vec::with_capacity(chunks.len());
                for chunk in chunks {
                    let uuid = u64::from_be_bytes(chunk[0..8].try_into().unwrap());
                    let seqno = u64::from_be_bytes(chunk[8..16].try_into().unwrap());
                    entries.push((uuid, seqno));
                }
                let vbucket = self
                    .pending_stream_reqs
                    .get(&packet.header.opaque)
                    .copied()
                    .unwrap_or(0);
                if let Some(&(uuid, _)) = entries.first() {
                    self.cursor_mut(vbucket).vbucket_uuid = uuid;
                }
                Ok(DcpAction::FailoverLog { vbucket, entries })
            }
            DcpOpcode::DCP_STREAM_END => {
                let vbucket = packet.header.vbucket_or_status;
                let extras = packet.extras()?;
                let flags = if extras.len() >= 4 {
                    u32::from_be_bytes(extras[0..4].try_into().unwrap())
                } else {
                    0
                };
                Ok(DcpAction::StreamEnd { vbucket, flags })
            }
            DcpOpcode::DCP_MUTATION => {
                let vbucket = packet.header.vbucket_or_status;
                let extras = packet.extras()?;
                if extras.len() < 16 {
                    return Err(ReplicatorError::protocol(format!(
                        "DCP_MUTATION extras too short: {} bytes",
                        extras.len()
                    )));
                }
                let by_seqno = u64::from_be_bytes(extras[0..8].try_into().unwrap());
                let rev_seqno = u64::from_be_bytes(extras[8..16].try_into().unwrap());

                let (collection_name, doc_key) = self.decode_key(packet.key()?)?;
                let body_bytes = extract_document_body(packet.header.datatype, packet.value()?)?;
                let doc_map = parse_couchbase_body(&body_bytes);

                let cur = self.cursor_mut(vbucket);
                cur.seqno = by_seqno;
                let cursor_snapshot = cur.clone();

                let mut vbuckets = BTreeMap::new();
                vbuckets.insert(vbucket, cursor_snapshot);

                let op = if rev_seqno <= 1 {
                    ChangeOp::Insert { after: doc_map }
                } else {
                    ChangeOp::Update {
                        before: None,
                        after: doc_map,
                        unset_fields: Vec::new(),
                        is_partial_diff: false,
                    }
                };

                let seq = self.next_seq;
                self.next_seq = self.next_seq.saturating_add(1);

                let event = CdcEvent {
                    seq_in_stream: seq,
                    engine: EngineKind::Couchbase,
                    entity: EntityRef::new(
                        Some(format!("{}.{}", self.bucket, self.scope)),
                        collection_name,
                    ),
                    key: RecordKey::from_document_id(doc_key),
                    op,
                    position: SourcePosition::CouchbaseDcp { vbuckets },
                    event_time_micros: None,
                    approx_bytes: 0,
                }
                .with_computed_size();

                Ok(DcpAction::Event(event))
            }
            DcpOpcode::DCP_DELETION | DcpOpcode::DCP_EXPIRATION => {
                let vbucket = packet.header.vbucket_or_status;
                let extras = packet.extras()?;
                if extras.len() < 8 {
                    return Err(ReplicatorError::protocol(format!(
                        "DCP_DELETION/EXPIRATION extras too short: {} bytes",
                        extras.len()
                    )));
                }
                let by_seqno = u64::from_be_bytes(extras[0..8].try_into().unwrap());
                let (collection_name, doc_key) = self.decode_key(packet.key()?)?;

                let cur = self.cursor_mut(vbucket);
                cur.seqno = by_seqno;
                let cursor_snapshot = cur.clone();

                let mut vbuckets = BTreeMap::new();
                vbuckets.insert(vbucket, cursor_snapshot);

                let seq = self.next_seq;
                self.next_seq = self.next_seq.saturating_add(1);

                let event = CdcEvent {
                    seq_in_stream: seq,
                    engine: EngineKind::Couchbase,
                    entity: EntityRef::new(
                        Some(format!("{}.{}", self.bucket, self.scope)),
                        collection_name,
                    ),
                    key: RecordKey::from_document_id(doc_key),
                    op: ChangeOp::Delete { before: None },
                    position: SourcePosition::CouchbaseDcp { vbuckets },
                    event_time_micros: None,
                    approx_bytes: 0,
                }
                .with_computed_size();

                Ok(DcpAction::Event(event))
            }
            DcpOpcode::DCP_SYSTEM_EVENT => {
                // System events (e.g. collection create = 0) carry by_seqno in extras[0..8]
                let vbucket = packet.header.vbucket_or_status;
                let extras = packet.extras()?;
                if extras.len() >= 12 {
                    let by_seqno = u64::from_be_bytes(extras[0..8].try_into().unwrap());
                    let event_type = u32::from_be_bytes(extras[8..12].try_into().unwrap());
                    self.cursor_mut(vbucket).seqno = by_seqno;
                    if event_type == 0 {
                        if let Ok(JsonValue::Object(obj)) =
                            serde_json::from_slice::<JsonValue>(packet.value()?)
                        {
                            if let (Some(cid_hex), Some(name)) = (
                                obj.get("cid").and_then(JsonValue::as_str),
                                obj.get("name").and_then(JsonValue::as_str),
                            ) {
                                if let Ok(cid) = u32::from_str_radix(cid_hex.trim_start_matches("0x"), 16) {
                                    self.collection_names.insert(cid, name.to_string());
                                }
                            }
                        }
                    }
                }
                Ok(DcpAction::Ignored)
            }
            _ => Ok(DcpAction::Ignored),
        }
    }

    fn decode_key(&self, raw_key: &[u8]) -> Result<(String, String)> {
        if self.enable_collections {
            let (cid, key_bytes) = decode_leb128_collection_id(raw_key)?;
            let coll_name = self
                .collection_names
                .get(&cid)
                .cloned()
                .unwrap_or_else(|| {
                    if cid == 0 {
                        self.default_collection.clone()
                    } else {
                        format!("cid_{cid}")
                    }
                });
            let key_str = String::from_utf8_lossy(key_bytes).into_owned();
            Ok((coll_name, key_str))
        } else {
            let key_str = String::from_utf8_lossy(raw_key).into_owned();
            Ok((self.default_collection.clone(), key_str))
        }
    }
}

fn parse_rollback_seqno(packet: &DcpRawPacket) -> Result<u64> {
    let val = packet.value()?;
    if val.len() >= 8 {
        return Ok(u64::from_be_bytes(val[0..8].try_into().unwrap()));
    }
    let extras = packet.extras()?;
    if extras.len() >= 8 {
        return Ok(u64::from_be_bytes(extras[0..8].try_into().unwrap()));
    }
    Err(ReplicatorError::protocol(
        "DCP_ROLLBACK packet missing 8-byte rollback seqno",
    ))
}

fn parse_couchbase_body(body: &[u8]) -> BTreeMap<String, CanonicalValue> {
    if body.is_empty() {
        return BTreeMap::new();
    }
    if let Ok(json) = serde_json::from_slice::<JsonValue>(body) {
        match CanonicalValue::from_json_value(&json) {
            CanonicalValue::Document(map) => map,
            other => {
                let mut map = BTreeMap::new();
                map.insert("value".to_string(), other);
                map
            }
        }
    } else {
        let mut map = BTreeMap::new();
        map.insert("_raw".to_string(), CanonicalValue::Bytes(body.to_vec()));
        map
    }
}

// --- Protocol Request Builders ---

pub fn build_hello_packet(opaque: u32, agent: &str, features: &[u16]) -> Result<DcpRawPacket> {
    let mut value = Vec::with_capacity(features.len() * 2);
    for &f in features {
        value.extend_from_slice(&f.to_be_bytes());
    }
    DcpRawPacket::new(
        MAGIC_REQUEST,
        DcpOpcode::HELLO,
        DATATYPE_RAW,
        0,
        opaque,
        0,
        &[],
        agent.as_bytes(),
        &value,
    )
}

pub fn build_sasl_list_mechs_packet(opaque: u32) -> Result<DcpRawPacket> {
    DcpRawPacket::new(
        MAGIC_REQUEST,
        DcpOpcode::SASL_LIST_MECHS,
        DATATYPE_RAW,
        0,
        opaque,
        0,
        &[],
        &[],
        &[],
    )
}

pub fn build_sasl_plain_auth_packet(
    opaque: u32,
    username: &str,
    password: &str,
) -> Result<DcpRawPacket> {
    let mut payload = Vec::with_capacity(2 + username.len() + password.len());
    payload.push(0);
    payload.extend_from_slice(username.as_bytes());
    payload.push(0);
    payload.extend_from_slice(password.as_bytes());
    DcpRawPacket::new(
        MAGIC_REQUEST,
        DcpOpcode::SASL_AUTH,
        DATATYPE_RAW,
        0,
        opaque,
        0,
        &[],
        b"PLAIN",
        &payload,
    )
}

pub fn build_select_bucket_packet(opaque: u32, bucket: &str) -> Result<DcpRawPacket> {
    DcpRawPacket::new(
        MAGIC_REQUEST,
        DcpOpcode::SELECT_BUCKET,
        DATATYPE_RAW,
        0,
        opaque,
        0,
        &[],
        bucket.as_bytes(),
        &[],
    )
}

pub fn build_get_cluster_config_packet(opaque: u32) -> Result<DcpRawPacket> {
    DcpRawPacket::new(
        MAGIC_REQUEST,
        DcpOpcode::GET_CLUSTER_CONFIG,
        DATATYPE_RAW,
        0,
        opaque,
        0,
        &[],
        &[],
        &[],
    )
}

pub fn build_dcp_open_connection_packet(
    opaque: u32,
    name: &str,
    flags: u32,
    value: &[u8],
) -> Result<DcpRawPacket> {
    let mut extras = [0u8; 8];
    extras[0..4].copy_from_slice(&0u32.to_be_bytes());
    extras[4..8].copy_from_slice(&flags.to_be_bytes());
    DcpRawPacket::new(
        MAGIC_REQUEST,
        DcpOpcode::DCP_OPEN_CONNECTION,
        DATATYPE_RAW,
        0,
        opaque,
        0,
        &extras,
        name.as_bytes(),
        value,
    )
}

pub fn build_dcp_control_packet(opaque: u32, key: &str, value: &str) -> Result<DcpRawPacket> {
    DcpRawPacket::new(
        MAGIC_REQUEST,
        DcpOpcode::DCP_CONTROL,
        DATATYPE_RAW,
        0,
        opaque,
        0,
        &[],
        key.as_bytes(),
        value.as_bytes(),
    )
}

pub fn build_dcp_get_failover_log_packet(opaque: u32, vbucket: u16) -> Result<DcpRawPacket> {
    DcpRawPacket::new(
        MAGIC_REQUEST,
        DcpOpcode::DCP_GET_FAILOVER_LOG,
        DATATYPE_RAW,
        vbucket,
        opaque,
        0,
        &[],
        &[],
        &[],
    )
}

#[allow(clippy::too_many_arguments)]
pub fn build_dcp_stream_req_packet(
    opaque: u32,
    vbucket: u16,
    flags: u32,
    start_seqno: u64,
    end_seqno: u64,
    vbucket_uuid: u64,
    snap_start_seqno: u64,
    snap_end_seqno: u64,
) -> Result<DcpRawPacket> {
    let mut extras = [0u8; 48];
    extras[0..4].copy_from_slice(&flags.to_be_bytes());
    extras[4..8].copy_from_slice(&0u32.to_be_bytes());
    extras[8..16].copy_from_slice(&start_seqno.to_be_bytes());
    extras[16..24].copy_from_slice(&end_seqno.to_be_bytes());
    extras[24..32].copy_from_slice(&vbucket_uuid.to_be_bytes());
    extras[32..40].copy_from_slice(&snap_start_seqno.to_be_bytes());
    extras[40..48].copy_from_slice(&snap_end_seqno.to_be_bytes());
    DcpRawPacket::new(
        MAGIC_REQUEST,
        DcpOpcode::DCP_STREAM_REQ,
        DATATYPE_RAW,
        vbucket,
        opaque,
        0,
        &extras,
        &[],
        &[],
    )
}

pub fn build_dcp_buffer_ack_packet(opaque: u32, buffer_bytes: u32) -> Result<DcpRawPacket> {
    let extras = buffer_bytes.to_be_bytes();
    DcpRawPacket::new(
        MAGIC_REQUEST,
        DcpOpcode::DCP_BUFFER_ACK,
        DATATYPE_RAW,
        0,
        opaque,
        0,
        &extras,
        &[],
        &[],
    )
}

pub fn build_dcp_noop_response(opaque: u32) -> Result<DcpRawPacket> {
    DcpRawPacket::new(
        MAGIC_RESPONSE,
        DcpOpcode::DCP_NOOP,
        DATATYPE_RAW,
        STATUS_OK,
        opaque,
        0,
        &[],
        &[],
        &[],
    )
}
