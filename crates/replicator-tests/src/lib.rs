use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bson::{doc, Bson, Document, Timestamp};
use bytes::{BufMut, Bytes, BytesMut};
use replicator_connectors::couchbase::dcp::{
    DcpOpcode, DcpPacketStream, DcpRawPacket, DATATYPE_JSON, DATATYPE_RAW, DATATYPE_SNAPPY,
    DATATYPE_XATTR, MAGIC_REQUEST, MAGIC_RESPONSE, STATUS_OK, STATUS_ROLLBACK,
};
use replicator_connectors::couchbase::CouchbaseDcpSource;
use replicator_connectors::mongodb::{MongoOplogSource, OplogStream};
use replicator_connectors::mssql::{MssqlCdcRow, MssqlCdcRowStream, MssqlCdcSource};
use replicator_connectors::oracle::{LogMinerRow, OracleLogMinerRowStream, OracleLogMinerSource};
use replicator_connectors::postgres::{FrameStream, PostgresWalSource};
use replicator_core::{
    BatchApplyOutcome, CanonicalValue, CdcSourceReader, CouchbaseSourceConfig, EngineKind,
    EntityRef, MappedBatch, MappedChangeOp, MappingDirection, MongoSourceConfig, MssqlSourceConfig,
    OracleSourceConfig, PostgresSourceConfig, ReplicatorError, Result, SchemaMapper,
    SourcePosition, TableMappingConfig, TargetWriter, TlsConfig,
};
use tokio::net::TcpStream;

// ============================================================================
// Live Environment Probing & Coverage Reporter
// ============================================================================

pub const ENV_LIVE_POSTGRES: &str = "REPLICATOR_LIVE_POSTGRES_URL";
pub const ENV_LIVE_MONGODB: &str = "REPLICATOR_LIVE_MONGODB_URI";
pub const ENV_LIVE_MSSQL: &str = "REPLICATOR_LIVE_MSSQL_CONN";
pub const ENV_LIVE_ORACLE: &str = "REPLICATOR_LIVE_ORACLE_DSN";
pub const ENV_LIVE_COUCHBASE: &str = "REPLICATOR_LIVE_COUCHBASE_CONN";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoverageMode {
    Live,
    Harness,
}

impl CoverageMode {
    pub fn as_str(self) -> &'static str {
        match self {
            CoverageMode::Live => "LIVE",
            CoverageMode::Harness => "HARNESS",
        }
    }
}

#[derive(Debug, Clone)]
pub struct CoverageEntry {
    pub test: String,
    pub source: EngineKind,
    pub target: EngineKind,
    pub direction: MappingDirection,
    pub mode: CoverageMode,
}

pub fn report_coverage(
    test: &str,
    source: EngineKind,
    target: EngineKind,
    mode: CoverageMode,
) -> CoverageEntry {
    let direction = MappingDirection::from_engines(source, target);
    println!(
        "[COVERAGE] test={test} source={source} target={target} direction={direction:?} mode={}",
        mode.as_str()
    );
    CoverageEntry {
        test: test.to_string(),
        source,
        target,
        direction,
        mode,
    }
}

pub fn print_coverage_summary(suite: &str, entries: &[CoverageEntry]) {
    let live_count = entries
        .iter()
        .filter(|e| e.mode == CoverageMode::Live)
        .count();
    let harness_count = entries
        .iter()
        .filter(|e| e.mode == CoverageMode::Harness)
        .count();
    let r2r = entries
        .iter()
        .filter(|e| e.direction == MappingDirection::R2R)
        .count();
    let d2d = entries
        .iter()
        .filter(|e| e.direction == MappingDirection::D2D)
        .count();
    let r2d = entries
        .iter()
        .filter(|e| e.direction == MappingDirection::R2D)
        .count();
    let d2r = entries
        .iter()
        .filter(|e| e.direction == MappingDirection::D2R)
        .count();
    println!(
        "[COVERAGE_SUMMARY] suite={suite} total={} live={live_count} harness={harness_count} R2R={r2r} D2D={d2d} R2D={r2d} D2R={d2r}",
        entries.len()
    );
}

#[derive(Debug, Clone)]
pub struct LiveProbeResult {
    pub engine: EngineKind,
    pub env_var: &'static str,
    pub configured_value: Option<String>,
    pub reachable: bool,
    pub detail: String,
}

pub fn live_env_var_for(engine: EngineKind) -> &'static str {
    match engine {
        EngineKind::Postgres => ENV_LIVE_POSTGRES,
        EngineKind::MongoDb => ENV_LIVE_MONGODB,
        EngineKind::Mssql => ENV_LIVE_MSSQL,
        EngineKind::Oracle => ENV_LIVE_ORACLE,
        EngineKind::Couchbase => ENV_LIVE_COUCHBASE,
        EngineKind::S3 => "REPLICATOR_LIVE_S3_ENDPOINT",
        EngineKind::Iceberg => "REPLICATOR_LIVE_POLARIS_URI",
        EngineKind::Kafka => "REPLICATOR_LIVE_KAFKA_BROKERS",
    }
}

pub async fn probe_live_endpoint(engine: EngineKind) -> LiveProbeResult {
    let env_var = live_env_var_for(engine);
    let configured = std::env::var(env_var)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let Some(conn_str) = configured.clone() else {
        return LiveProbeResult {
            engine,
            env_var,
            configured_value: None,
            reachable: false,
            detail: format!("{env_var} is not set"),
        };
    };

    let addr = extract_host_port(engine, &conn_str);
    let Some(host_port) = addr else {
        return LiveProbeResult {
            engine,
            env_var,
            configured_value: Some(conn_str),
            reachable: false,
            detail: "unable to extract host:port from connection string".to_string(),
        };
    };

    let probe_fut = async {
        if let Ok(sock) = host_port.parse::<SocketAddr>() {
            TcpStream::connect(sock).await
        } else {
            TcpStream::connect(host_port.as_str()).await
        }
    };

    match tokio::time::timeout(Duration::from_millis(500), probe_fut).await {
        Ok(Ok(_stream)) => LiveProbeResult {
            engine,
            env_var,
            configured_value: Some(conn_str),
            reachable: true,
            detail: format!("TCP endpoint {host_port} reachable"),
        },
        Ok(Err(e)) => LiveProbeResult {
            engine,
            env_var,
            configured_value: Some(conn_str),
            reachable: false,
            detail: format!("TCP connect to {host_port} failed: {e}"),
        },
        Err(_) => LiveProbeResult {
            engine,
            env_var,
            configured_value: Some(conn_str),
            reachable: false,
            detail: format!("TCP connect to {host_port} timed out"),
        },
    }
}

pub async fn probe_all_live_endpoints() -> Vec<LiveProbeResult> {
    let engines = [
        EngineKind::Postgres,
        EngineKind::MongoDb,
        EngineKind::Mssql,
        EngineKind::Oracle,
        EngineKind::Couchbase,
    ];
    let mut results = Vec::with_capacity(engines.len());
    for engine in engines {
        results.push(probe_live_endpoint(engine).await);
    }
    results
}

fn extract_host_port(engine: EngineKind, raw: &str) -> Option<String> {
    let default_port = match engine {
        EngineKind::Postgres => 5432,
        EngineKind::MongoDb => 27017,
        EngineKind::Mssql => 1433,
        EngineKind::Oracle => 1521,
        EngineKind::Couchbase => 11210,
        EngineKind::S3 => 9000,
        EngineKind::Iceberg => 8181,
        EngineKind::Kafka => 9092,
    };

    // Strip URL scheme if present (postgres://, mongodb://, couchbase://, oracle://, etc.)
    let without_scheme = raw.split_once("://").map(|(_, rest)| rest).unwrap_or(raw);

    // Handle key=value style (e.g., "host=localhost port=5432 ...")
    if without_scheme.contains("host=") || without_scheme.contains("Server=") {
        let mut host = None;
        let mut port = None;
        for token in without_scheme.split([' ', ';']) {
            if let Some((k, v)) = token.split_once('=') {
                let kl = k.trim().to_ascii_lowercase();
                let vt = v.trim();
                if kl == "host" || kl == "server" {
                    if let Some((h, p)) = vt.split_once(',') {
                        host = Some(h.to_string());
                        port = p.parse::<u16>().ok();
                    } else {
                        host = Some(vt.to_string());
                    }
                } else if kl == "port" {
                    port = vt.parse::<u16>().ok();
                }
            }
        }
        if let Some(h) = host {
            return Some(if h.contains(':') {
                h
            } else {
                format!("{h}:{}", port.unwrap_or(default_port))
            });
        }
    }

    // URL authority part: [user:pass@]host[:port][/path][?query]
    let authority = without_scheme
        .split(['/', '?'])
        .next()
        .unwrap_or(without_scheme);
    let host_part = authority
        .rsplit_once('@')
        .map(|(_, h)| h)
        .unwrap_or(authority)
        .split(',')
        .next()
        .unwrap_or("")
        .trim();

    if host_part.is_empty() {
        return None;
    }
    if host_part.contains(':') {
        Some(host_part.to_string())
    } else {
        Some(format!("{host_part}:{default_port}"))
    }
}

// ============================================================================
// PostgreSQL Real `pgoutput` / `CopyBoth` Frame Builders & Stream
// ============================================================================

pub mod pg_frames {
    use super::*;

    #[derive(Debug, Clone)]
    pub struct PgRelColSpec {
        pub is_key: bool,
        pub name: String,
        pub type_oid: u32,
        pub type_modifier: i32,
    }

    impl PgRelColSpec {
        pub fn key(name: impl Into<String>, type_oid: u32) -> Self {
            Self {
                is_key: true,
                name: name.into(),
                type_oid,
                type_modifier: -1,
            }
        }

        pub fn col(name: impl Into<String>, type_oid: u32) -> Self {
            Self {
                is_key: false,
                name: name.into(),
                type_oid,
                type_modifier: -1,
            }
        }
    }

    #[derive(Debug, Clone)]
    pub enum PgColVal {
        Null,
        UnchangedToast,
        Text(String),
        Binary(Vec<u8>),
    }

    pub fn wrap_xlog_data(
        wal_start: u64,
        wal_end: u64,
        server_time_micros: i64,
        payload: &[u8],
    ) -> Bytes {
        let mut buf = BytesMut::with_capacity(25 + payload.len());
        buf.put_u8(b'w');
        buf.put_u64(wal_start);
        buf.put_u64(wal_end);
        buf.put_i64(server_time_micros);
        buf.put_slice(payload);
        buf.freeze()
    }

    pub fn keepalive_frame(wal_end: u64, server_time_micros: i64, reply_requested: bool) -> Bytes {
        let mut buf = BytesMut::with_capacity(18);
        buf.put_u8(b'k');
        buf.put_u64(wal_end);
        buf.put_i64(server_time_micros);
        buf.put_u8(u8::from(reply_requested));
        buf.freeze()
    }

    pub fn pgoutput_begin(final_lsn: u64, commit_time_micros: i64, xid: u32) -> Vec<u8> {
        let mut buf = BytesMut::with_capacity(21);
        buf.put_u8(b'B');
        buf.put_u64(final_lsn);
        buf.put_i64(commit_time_micros);
        buf.put_u32(xid);
        buf.to_vec()
    }

    pub fn pgoutput_commit(
        flags: u8,
        commit_lsn: u64,
        end_lsn: u64,
        commit_time_micros: i64,
    ) -> Vec<u8> {
        let mut buf = BytesMut::with_capacity(26);
        buf.put_u8(b'C');
        buf.put_u8(flags);
        buf.put_u64(commit_lsn);
        buf.put_u64(end_lsn);
        buf.put_i64(commit_time_micros);
        buf.to_vec()
    }

    pub fn pgoutput_relation(
        relation_id: u32,
        namespace: &str,
        name: &str,
        replica_identity: u8,
        columns: &[PgRelColSpec],
    ) -> Vec<u8> {
        let mut buf = BytesMut::new();
        buf.put_u8(b'R');
        buf.put_u32(relation_id);
        buf.put_slice(namespace.as_bytes());
        buf.put_u8(0);
        buf.put_slice(name.as_bytes());
        buf.put_u8(0);
        buf.put_u8(replica_identity);
        buf.put_u16(columns.len() as u16);
        for col in columns {
            buf.put_u8(if col.is_key { 0x01 } else { 0x00 });
            buf.put_slice(col.name.as_bytes());
            buf.put_u8(0);
            buf.put_u32(col.type_oid);
            buf.put_i32(col.type_modifier);
        }
        buf.to_vec()
    }

    fn write_tuple(buf: &mut BytesMut, cols: &[PgColVal]) {
        buf.put_u16(cols.len() as u16);
        for col in cols {
            match col {
                PgColVal::Null => buf.put_u8(b'n'),
                PgColVal::UnchangedToast => buf.put_u8(b'u'),
                PgColVal::Text(s) => {
                    buf.put_u8(b't');
                    buf.put_i32(s.len() as i32);
                    buf.put_slice(s.as_bytes());
                }
                PgColVal::Binary(b) => {
                    buf.put_u8(b'b');
                    buf.put_i32(b.len() as i32);
                    buf.put_slice(b);
                }
            }
        }
    }

    pub fn pgoutput_insert(relation_id: u32, cols: &[PgColVal]) -> Vec<u8> {
        let mut buf = BytesMut::new();
        buf.put_u8(b'I');
        buf.put_u32(relation_id);
        buf.put_u8(b'N');
        write_tuple(&mut buf, cols);
        buf.to_vec()
    }

    pub fn pgoutput_update(
        relation_id: u32,
        old_tuple: Option<(bool, &[PgColVal])>,
        new_cols: &[PgColVal],
    ) -> Vec<u8> {
        let mut buf = BytesMut::new();
        buf.put_u8(b'U');
        buf.put_u32(relation_id);
        if let Some((is_key, old_cols)) = old_tuple {
            buf.put_u8(if is_key { b'K' } else { b'O' });
            write_tuple(&mut buf, old_cols);
        }
        buf.put_u8(b'N');
        write_tuple(&mut buf, new_cols);
        buf.to_vec()
    }

    pub fn pgoutput_delete(relation_id: u32, is_key: bool, old_cols: &[PgColVal]) -> Vec<u8> {
        let mut buf = BytesMut::new();
        buf.put_u8(b'D');
        buf.put_u32(relation_id);
        buf.put_u8(if is_key { b'K' } else { b'O' });
        write_tuple(&mut buf, old_cols);
        buf.to_vec()
    }

    pub fn pgoutput_truncate(options: u8, relation_ids: &[u32]) -> Vec<u8> {
        let mut buf = BytesMut::new();
        buf.put_u8(b'T');
        buf.put_u32(relation_ids.len() as u32);
        buf.put_u8(options);
        for &rid in relation_ids {
            buf.put_u32(rid);
        }
        buf.to_vec()
    }

    pub struct VecFrameStream {
        frames: std::collections::VecDeque<Result<Bytes>>,
    }

    impl VecFrameStream {
        pub fn from_bytes(frames: Vec<Bytes>) -> Self {
            Self {
                frames: frames.into_iter().map(Ok).collect(),
            }
        }

        pub fn from_results(frames: Vec<Result<Bytes>>) -> Self {
            Self {
                frames: frames.into(),
            }
        }
    }

    #[async_trait]
    impl FrameStream for VecFrameStream {
        async fn next_frame(&mut self) -> Result<Option<Bytes>> {
            match self.frames.pop_front() {
                Some(Ok(b)) => Ok(Some(b)),
                Some(Err(e)) => Err(e),
                None => Ok(None),
            }
        }
    }

    pub fn default_pg_source_config() -> PostgresSourceConfig {
        PostgresSourceConfig {
            connection_string: Some("host=localhost dbname=app user=rep".to_string()),
            host: None,
            port: None,
            database: None,
            username: None,
            password: None,
            slot_name: "rep_slot".to_string(),
            publication_name: "rep_pub".to_string(),
            create_slot_if_missing: false,
            use_test_decoding: false,
            start_lsn: None,
            status_interval_ms: 5000,
            tls: TlsConfig::default(),
        }
    }

    pub fn make_pg_source(frames: Vec<Bytes>, mapper: Arc<SchemaMapper>) -> PostgresWalSource {
        PostgresWalSource::from_frame_stream(
            default_pg_source_config(),
            Box::new(VecFrameStream::from_bytes(frames)),
            mapper,
        )
    }
}

// ============================================================================
// MongoDB Real BSON Oplog Builders & Stream
// ============================================================================

pub mod mongo_oplogs {
    use super::*;

    pub fn insert_oplog(ts_sec: u32, ts_inc: u32, term: i64, ns: &str, doc: Document) -> Document {
        doc! {
            "ts": Timestamp { time: ts_sec, increment: ts_inc },
            "t": term,
            "op": "i",
            "ns": ns,
            "o": doc,
        }
    }

    pub fn update_replace_oplog(
        ts_sec: u32,
        ts_inc: u32,
        term: i64,
        ns: &str,
        id: Bson,
        replacement: Document,
    ) -> Document {
        doc! {
            "ts": Timestamp { time: ts_sec, increment: ts_inc },
            "t": term,
            "op": "u",
            "ns": ns,
            "o2": { "_id": id },
            "o": replacement,
        }
    }

    pub fn update_v2_diff_oplog(
        ts_sec: u32,
        ts_inc: u32,
        term: i64,
        ns: &str,
        id: Bson,
        diff: Document,
    ) -> Document {
        doc! {
            "ts": Timestamp { time: ts_sec, increment: ts_inc },
            "t": term,
            "op": "u",
            "ns": ns,
            "o2": { "_id": id },
            "o": { "$v": 2_i32, "diff": diff },
        }
    }

    pub fn update_operator_oplog(
        ts_sec: u32,
        ts_inc: u32,
        term: i64,
        ns: &str,
        id: Bson,
        set_doc: Option<Document>,
        unset_doc: Option<Document>,
    ) -> Document {
        let mut o = doc! { "$v": 1_i32 };
        if let Some(s) = set_doc {
            o.insert("$set", s);
        }
        if let Some(u) = unset_doc {
            o.insert("$unset", u);
        }
        doc! {
            "ts": Timestamp { time: ts_sec, increment: ts_inc },
            "t": term,
            "op": "u",
            "ns": ns,
            "o2": { "_id": id },
            "o": o,
        }
    }

    pub fn delete_oplog(ts_sec: u32, ts_inc: u32, term: i64, ns: &str, id: Bson) -> Document {
        doc! {
            "ts": Timestamp { time: ts_sec, increment: ts_inc },
            "t": term,
            "op": "d",
            "ns": ns,
            "o": { "_id": id },
        }
    }

    pub fn apply_ops_oplog(
        ts_sec: u32,
        ts_inc: u32,
        term: i64,
        inner_ops: Vec<Document>,
    ) -> Document {
        let arr: Vec<Bson> = inner_ops.into_iter().map(Bson::Document).collect();
        doc! {
            "ts": Timestamp { time: ts_sec, increment: ts_inc },
            "t": term,
            "op": "c",
            "ns": "admin.$cmd",
            "o": { "applyOps": arr },
        }
    }

    pub fn noop_oplog(ts_sec: u32, ts_inc: u32) -> Document {
        doc! {
            "ts": Timestamp { time: ts_sec, increment: ts_inc },
            "op": "n",
            "ns": "",
            "o": { "msg": "periodic noop" },
        }
    }

    pub struct VecOplogStream {
        docs: std::collections::VecDeque<Result<Document>>,
    }

    impl VecOplogStream {
        pub fn from_docs(docs: Vec<Document>) -> Self {
            Self {
                docs: docs.into_iter().map(Ok).collect(),
            }
        }
    }

    #[async_trait]
    impl OplogStream for VecOplogStream {
        async fn next_doc(&mut self) -> Result<Option<Document>> {
            match self.docs.pop_front() {
                Some(Ok(d)) => Ok(Some(d)),
                Some(Err(e)) => Err(e),
                None => Ok(None),
            }
        }
    }

    pub fn default_mongo_source_config(db: Option<String>) -> MongoSourceConfig {
        MongoSourceConfig {
            uri: "mongodb://localhost:27017".to_string(),
            database: db,
            collections: Vec::new(),
            batch_size: Some(500),
            poll_interval_ms: 10,
            tls: TlsConfig::default(),
        }
    }

    pub fn make_mongo_source(
        docs: Vec<Document>,
        db: Option<String>,
        collections: Vec<String>,
        mapper: Arc<SchemaMapper>,
    ) -> MongoOplogSource {
        let mut cfg = default_mongo_source_config(db);
        cfg.collections = collections;
        MongoOplogSource::from_oplog_stream(cfg, Box::new(VecOplogStream::from_docs(docs)), mapper)
    }
}

// ============================================================================
// MSSQL Real CDC Row Builders & Stream
// ============================================================================

pub mod mssql_rows {
    use super::*;

    pub fn lsn10(v1: u32, v2: u32, v3: u16) -> Vec<u8> {
        let mut out = Vec::with_capacity(10);
        out.extend_from_slice(&v1.to_be_bytes());
        out.extend_from_slice(&v2.to_be_bytes());
        out.extend_from_slice(&v3.to_be_bytes());
        out
    }

    pub fn insert_row(
        capture_instance: &str,
        entity: EntityRef,
        start_lsn: Vec<u8>,
        seqval: Vec<u8>,
        key_columns: Vec<String>,
        columns: BTreeMap<String, CanonicalValue>,
    ) -> MssqlCdcRow {
        MssqlCdcRow {
            capture_instance: capture_instance.to_string(),
            entity,
            start_lsn,
            seqval,
            operation: 2,
            update_mask: None,
            columns,
            key_columns,
            event_time_micros: None,
        }
    }

    pub fn delete_row(
        capture_instance: &str,
        entity: EntityRef,
        start_lsn: Vec<u8>,
        seqval: Vec<u8>,
        key_columns: Vec<String>,
        columns: BTreeMap<String, CanonicalValue>,
    ) -> MssqlCdcRow {
        MssqlCdcRow {
            capture_instance: capture_instance.to_string(),
            entity,
            start_lsn,
            seqval,
            operation: 1,
            update_mask: None,
            columns,
            key_columns,
            event_time_micros: None,
        }
    }

    pub fn update_pair(
        capture_instance: &str,
        entity: EntityRef,
        start_lsn: Vec<u8>,
        seqval: Vec<u8>,
        key_columns: Vec<String>,
        before: BTreeMap<String, CanonicalValue>,
        after: BTreeMap<String, CanonicalValue>,
    ) -> [MssqlCdcRow; 2] {
        let old_row = MssqlCdcRow {
            capture_instance: capture_instance.to_string(),
            entity: entity.clone(),
            start_lsn: start_lsn.clone(),
            seqval: seqval.clone(),
            operation: 3,
            update_mask: None,
            columns: before,
            key_columns: key_columns.clone(),
            event_time_micros: None,
        };
        let new_row = MssqlCdcRow {
            capture_instance: capture_instance.to_string(),
            entity,
            start_lsn,
            seqval,
            operation: 4,
            update_mask: None,
            columns: after,
            key_columns,
            event_time_micros: None,
        };
        [old_row, new_row]
    }

    pub fn standalone_update_row(
        capture_instance: &str,
        entity: EntityRef,
        start_lsn: Vec<u8>,
        seqval: Vec<u8>,
        key_columns: Vec<String>,
        columns: BTreeMap<String, CanonicalValue>,
    ) -> MssqlCdcRow {
        MssqlCdcRow {
            capture_instance: capture_instance.to_string(),
            entity,
            start_lsn,
            seqval,
            operation: 4,
            update_mask: None,
            columns,
            key_columns,
            event_time_micros: None,
        }
    }

    pub struct VecMssqlRowStream {
        batches: std::collections::VecDeque<Vec<MssqlCdcRow>>,
    }

    impl VecMssqlRowStream {
        pub fn new(batches: Vec<Vec<MssqlCdcRow>>) -> Self {
            Self {
                batches: batches.into(),
            }
        }
    }

    #[async_trait]
    impl MssqlCdcRowStream for VecMssqlRowStream {
        async fn next_rows(
            &mut self,
            _checkpoint: Option<&SourcePosition>,
        ) -> Result<Option<Vec<MssqlCdcRow>>> {
            Ok(self.batches.pop_front())
        }
    }

    pub fn default_mssql_source_config(capture_instances: Vec<String>) -> MssqlSourceConfig {
        MssqlSourceConfig {
            host: "127.0.0.1".to_string(),
            port: 1433,
            database: "app".to_string(),
            username: "sa".to_string(),
            password: "secret".to_string(),
            capture_instances,
            poll_interval_ms: 10,
            trust_server_certificate: true,
            tls: TlsConfig::default(),
        }
    }

    pub fn make_mssql_source(
        batches: Vec<Vec<MssqlCdcRow>>,
        capture_instances: Vec<String>,
        mapper: Arc<SchemaMapper>,
    ) -> MssqlCdcSource {
        MssqlCdcSource::from_row_stream(
            default_mssql_source_config(capture_instances),
            Box::new(VecMssqlRowStream::new(batches)),
            mapper,
        )
    }
}

// ============================================================================
// Oracle Real LogMiner Row Builders & Stream
// ============================================================================

pub mod oracle_rows {
    use super::*;

    #[allow(clippy::too_many_arguments)]
    pub fn dml_row(
        scn: u64,
        xid: &str,
        operation_code: i32,
        operation: &str,
        seg_owner: Option<&str>,
        table_name: Option<&str>,
        sql_redo: &str,
        csf: u8,
        rs_id: &str,
        ssn: u64,
    ) -> LogMinerRow {
        LogMinerRow {
            scn,
            commit_scn: None,
            timestamp_micros: None,
            xid: xid.to_string(),
            operation_code,
            operation: operation.to_string(),
            seg_owner: seg_owner.map(ToString::to_string),
            table_name: table_name.map(ToString::to_string),
            sql_redo: Some(sql_redo.to_string()),
            sql_undo: None,
            csf,
            rs_id: rs_id.to_string(),
            ssn,
        }
    }

    pub fn commit_row(scn: u64, commit_scn: u64, xid: &str, rs_id: &str, ssn: u64) -> LogMinerRow {
        LogMinerRow {
            scn,
            commit_scn: Some(commit_scn),
            timestamp_micros: None,
            xid: xid.to_string(),
            operation_code: 7,
            operation: "COMMIT".to_string(),
            seg_owner: None,
            table_name: None,
            sql_redo: None,
            sql_undo: None,
            csf: 0,
            rs_id: rs_id.to_string(),
            ssn,
        }
    }

    pub fn rollback_row(scn: u64, xid: &str, rs_id: &str, ssn: u64) -> LogMinerRow {
        LogMinerRow {
            scn,
            commit_scn: None,
            timestamp_micros: None,
            xid: xid.to_string(),
            operation_code: 36,
            operation: "ROLLBACK".to_string(),
            seg_owner: None,
            table_name: None,
            sql_redo: None,
            sql_undo: None,
            csf: 0,
            rs_id: rs_id.to_string(),
            ssn,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn split_csf_rows(
        scn: u64,
        xid: &str,
        operation_code: i32,
        operation: &str,
        seg_owner: Option<&str>,
        table_name: Option<&str>,
        full_sql_redo: &str,
        chunk_size: usize,
        rs_id: &str,
        ssn: u64,
    ) -> Vec<LogMinerRow> {
        let chars: Vec<char> = full_sql_redo.chars().collect();
        let chunks: Vec<String> = chars
            .chunks(chunk_size.max(1))
            .map(|c| c.iter().collect())
            .collect();
        let total = chunks.len();
        chunks
            .into_iter()
            .enumerate()
            .map(|(i, part)| {
                let csf = if i + 1 < total { 1 } else { 0 };
                dml_row(
                    scn,
                    xid,
                    operation_code,
                    operation,
                    seg_owner,
                    table_name,
                    &part,
                    csf,
                    rs_id,
                    ssn,
                )
            })
            .collect()
    }

    pub struct VecOracleRowStream {
        batches: std::collections::VecDeque<Vec<LogMinerRow>>,
    }

    impl VecOracleRowStream {
        pub fn new(batches: Vec<Vec<LogMinerRow>>) -> Self {
            Self {
                batches: batches.into(),
            }
        }
    }

    #[async_trait]
    impl OracleLogMinerRowStream for VecOracleRowStream {
        async fn next_rows(&mut self, _start_scn: u64) -> Result<Option<Vec<LogMinerRow>>> {
            Ok(self.batches.pop_front())
        }
    }

    pub fn default_oracle_source_config() -> OracleSourceConfig {
        OracleSourceConfig {
            host: "127.0.0.1".to_string(),
            port: 1521,
            service_name: "FREEPDB1".to_string(),
            username: "c##cdc".to_string(),
            password: "secret".to_string(),
            schemas: Vec::new(),
            tables: Vec::new(),
            start_scn: None,
            committed_data_only: false,
            poll_interval_ms: 10,
            dictionary_mode: "DICT_FROM_ONLINE_CATALOG".to_string(),
            tls: TlsConfig::default(),
        }
    }

    pub fn make_oracle_source(
        batches: Vec<Vec<LogMinerRow>>,
        mapper: Arc<SchemaMapper>,
    ) -> OracleLogMinerSource {
        OracleLogMinerSource::from_row_stream(
            default_oracle_source_config(),
            Box::new(VecOracleRowStream::new(batches)),
            mapper,
        )
    }
}

// ============================================================================
// Couchbase Real 24-Byte Binary DCP Packet Builders & Stream
// ============================================================================

pub mod couchbase_dcp {
    use super::*;

    pub fn encode_leb128(mut cid: u32) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let mut byte = (cid & 0x7f) as u8;
            cid >>= 7;
            if cid != 0 {
                byte |= 0x80;
            }
            out.push(byte);
            if cid == 0 {
                break;
            }
        }
        out
    }

    pub fn key_with_collection(cid: u32, doc_key: &str) -> Vec<u8> {
        let mut out = encode_leb128(cid);
        out.extend_from_slice(doc_key.as_bytes());
        out
    }

    pub fn encode_xattr_payload(xattrs: &[(&str, &[u8])], doc_body: &[u8]) -> Vec<u8> {
        let mut xattr_bytes = Vec::new();
        for (k, v) in xattrs {
            let pair_len = k.len() + 1 + v.len() + 1;
            xattr_bytes.extend_from_slice(&(pair_len as u32).to_be_bytes());
            xattr_bytes.extend_from_slice(k.as_bytes());
            xattr_bytes.push(0);
            xattr_bytes.extend_from_slice(v);
            xattr_bytes.push(0);
        }
        let mut out = Vec::with_capacity(4 + xattr_bytes.len() + doc_body.len());
        out.extend_from_slice(&(xattr_bytes.len() as u32).to_be_bytes());
        out.extend_from_slice(&xattr_bytes);
        out.extend_from_slice(doc_body);
        out
    }

    pub fn compress_snappy(data: &[u8]) -> Vec<u8> {
        snap::raw::Encoder::new()
            .compress_vec(data)
            .expect("snappy compress")
    }

    pub fn snapshot_marker_pkt(
        vbucket: u16,
        start_seqno: u64,
        end_seqno: u64,
        flags: u32,
    ) -> DcpRawPacket {
        let mut extras = [0u8; 20];
        extras[0..8].copy_from_slice(&start_seqno.to_be_bytes());
        extras[8..16].copy_from_slice(&end_seqno.to_be_bytes());
        extras[16..20].copy_from_slice(&flags.to_be_bytes());
        DcpRawPacket::new(
            MAGIC_REQUEST,
            DcpOpcode::DCP_SNAPSHOT_MARKER,
            DATATYPE_RAW,
            vbucket,
            1,
            0,
            &extras,
            &[],
            &[],
        )
        .expect("snapshot marker")
    }

    pub fn mutation_pkt(
        vbucket: u16,
        by_seqno: u64,
        rev_seqno: u64,
        datatype: u8,
        raw_key: &[u8],
        raw_value: &[u8],
    ) -> DcpRawPacket {
        let mut extras = [0u8; 31];
        extras[0..8].copy_from_slice(&by_seqno.to_be_bytes());
        extras[8..16].copy_from_slice(&rev_seqno.to_be_bytes());
        DcpRawPacket::new(
            MAGIC_REQUEST,
            DcpOpcode::DCP_MUTATION,
            datatype,
            vbucket,
            2,
            by_seqno,
            &extras,
            raw_key,
            raw_value,
        )
        .expect("mutation pkt")
    }

    pub fn deletion_pkt(vbucket: u16, by_seqno: u64, raw_key: &[u8]) -> DcpRawPacket {
        let mut extras = [0u8; 18];
        extras[0..8].copy_from_slice(&by_seqno.to_be_bytes());
        DcpRawPacket::new(
            MAGIC_REQUEST,
            DcpOpcode::DCP_DELETION,
            DATATYPE_RAW,
            vbucket,
            3,
            by_seqno,
            &extras,
            raw_key,
            &[],
        )
        .expect("deletion pkt")
    }

    pub fn expiration_pkt(vbucket: u16, by_seqno: u64, raw_key: &[u8]) -> DcpRawPacket {
        let mut extras = [0u8; 16];
        extras[0..8].copy_from_slice(&by_seqno.to_be_bytes());
        DcpRawPacket::new(
            MAGIC_REQUEST,
            DcpOpcode::DCP_EXPIRATION,
            DATATYPE_RAW,
            vbucket,
            4,
            by_seqno,
            &extras,
            raw_key,
            &[],
        )
        .expect("expiration pkt")
    }

    pub fn rollback_response_pkt(opaque: u32, rollback_seqno: u64) -> DcpRawPacket {
        DcpRawPacket::new(
            MAGIC_RESPONSE,
            DcpOpcode::DCP_STREAM_REQ,
            DATATYPE_RAW,
            STATUS_ROLLBACK,
            opaque,
            0,
            &[],
            &[],
            &rollback_seqno.to_be_bytes(),
        )
        .expect("rollback resp pkt")
    }

    pub fn failover_log_response_pkt(opaque: u32, entries: &[(u64, u64)]) -> DcpRawPacket {
        let mut val = Vec::with_capacity(entries.len() * 16);
        for &(uuid, seqno) in entries {
            val.extend_from_slice(&uuid.to_be_bytes());
            val.extend_from_slice(&seqno.to_be_bytes());
        }
        DcpRawPacket::new(
            MAGIC_RESPONSE,
            DcpOpcode::DCP_GET_FAILOVER_LOG,
            DATATYPE_RAW,
            STATUS_OK,
            opaque,
            0,
            &[],
            &[],
            &val,
        )
        .expect("failover log resp pkt")
    }

    pub fn system_event_collection_create_pkt(
        vbucket: u16,
        by_seqno: u64,
        cid: u32,
        name: &str,
    ) -> DcpRawPacket {
        let mut extras = [0u8; 14];
        extras[0..8].copy_from_slice(&by_seqno.to_be_bytes());
        extras[8..12].copy_from_slice(&0u32.to_be_bytes()); // CreateCollection = 0
        let val = serde_json::json!({
            "cid": format!("0x{cid:x}"),
            "name": name,
        })
        .to_string();
        DcpRawPacket::new(
            MAGIC_REQUEST,
            DcpOpcode::DCP_SYSTEM_EVENT,
            DATATYPE_JSON,
            vbucket,
            5,
            by_seqno,
            &extras,
            name.as_bytes(),
            val.as_bytes(),
        )
        .expect("system event pkt")
    }

    #[allow(clippy::too_many_arguments)]
    pub fn json_mutation_pkt(
        vbucket: u16,
        by_seqno: u64,
        rev_seqno: u64,
        cid: Option<u32>,
        doc_key: &str,
        json_val: &serde_json::Value,
        use_snappy: bool,
        use_xattr: bool,
    ) -> DcpRawPacket {
        let key = match cid {
            Some(c) => key_with_collection(c, doc_key),
            None => doc_key.as_bytes().to_vec(),
        };
        let raw_json = serde_json::to_vec(json_val).expect("json bytes");
        let mut datatype = DATATYPE_JSON;
        let payload = if use_xattr {
            datatype |= DATATYPE_XATTR;
            encode_xattr_payload(&[("_sync", b"{\"rev\":\"1\"}")], &raw_json)
        } else {
            raw_json
        };
        let final_val = if use_snappy {
            datatype |= DATATYPE_SNAPPY;
            compress_snappy(&payload)
        } else {
            payload
        };
        mutation_pkt(vbucket, by_seqno, rev_seqno, datatype, &key, &final_val)
    }

    pub struct VecDcpPacketStream {
        packets: std::collections::VecDeque<Result<DcpRawPacket>>,
    }

    impl VecDcpPacketStream {
        pub fn from_packets(packets: Vec<DcpRawPacket>) -> Self {
            Self {
                packets: packets.into_iter().map(Ok).collect(),
            }
        }
    }

    #[async_trait]
    impl DcpPacketStream for VecDcpPacketStream {
        async fn next_packet(&mut self) -> Result<Option<DcpRawPacket>> {
            match self.packets.pop_front() {
                Some(Ok(p)) => Ok(Some(p)),
                Some(Err(e)) => Err(e),
                None => Ok(None),
            }
        }
    }

    pub fn default_cb_source_config(
        bucket: &str,
        scope: Option<&str>,
        collections: Vec<String>,
        enable_collections: bool,
    ) -> CouchbaseSourceConfig {
        CouchbaseSourceConfig {
            hosts: vec!["127.0.0.1:11210".to_string()],
            bucket: bucket.to_string(),
            username: "Administrator".to_string(),
            password: "password".to_string(),
            scope: scope.map(ToString::to_string),
            collections,
            enable_collections,
            enable_compression: true,
            dcp_connection_name: Some("test-dcp".to_string()),
            buffer_ack_bytes: 1024 * 1024,
            tls: TlsConfig::default(),
        }
    }

    pub fn make_cb_source(
        packets: Vec<DcpRawPacket>,
        bucket: &str,
        scope: Option<&str>,
        collections: Vec<String>,
        enable_collections: bool,
        mapper: Arc<SchemaMapper>,
    ) -> CouchbaseDcpSource {
        CouchbaseDcpSource::from_packet_stream(
            default_cb_source_config(bucket, scope, collections, enable_collections),
            Box::new(VecDcpPacketStream::from_packets(packets)),
            mapper,
        )
    }
}

// ============================================================================
// Recording TargetWriter for All 5 Engines + Fault Injection
// ============================================================================

type EntityRecords = BTreeMap<String, BTreeMap<String, CanonicalValue>>;

#[derive(Debug)]
pub struct RecordingTargetWriter {
    engine: EngineKind,
    default_namespace: Option<String>,
    state: Mutex<BTreeMap<(Option<String>, String), EntityRecords>>,
    applied_batches: Mutex<Vec<MappedBatch>>,
    ensured_schemas: Mutex<Vec<TableMappingConfig>>,
    failures_remaining: AtomicUsize,
    fail_fatal: AtomicBool,
    timeline: Option<Arc<Mutex<Vec<String>>>>,
}

impl RecordingTargetWriter {
    pub fn new(engine: EngineKind) -> Self {
        Self {
            engine,
            default_namespace: None,
            state: Mutex::new(BTreeMap::new()),
            applied_batches: Mutex::new(Vec::new()),
            ensured_schemas: Mutex::new(Vec::new()),
            failures_remaining: AtomicUsize::new(0),
            fail_fatal: AtomicBool::new(false),
            timeline: None,
        }
    }

    pub fn with_default_namespace(mut self, ns: impl Into<String>) -> Self {
        self.default_namespace = Some(ns.into());
        self
    }

    pub fn with_timeline(mut self, timeline: Arc<Mutex<Vec<String>>>) -> Self {
        self.timeline = Some(timeline);
        self
    }

    pub fn inject_transient_failures(&self, count: usize) {
        self.failures_remaining.store(count, Ordering::SeqCst);
    }

    pub fn set_fail_fatal(&self, fail: bool) {
        self.fail_fatal.store(fail, Ordering::SeqCst);
    }

    pub fn applied_batches(&self) -> Vec<MappedBatch> {
        self.applied_batches.lock().unwrap().clone()
    }

    pub fn ensured_schemas(&self) -> Vec<TableMappingConfig> {
        self.ensured_schemas.lock().unwrap().clone()
    }

    pub fn records_for(&self, entity: &EntityRef) -> EntityRecords {
        let key = (
            entity
                .namespace
                .clone()
                .or_else(|| self.default_namespace.clone()),
            entity.name.clone(),
        );
        self.state
            .lock()
            .unwrap()
            .get(&key)
            .cloned()
            .unwrap_or_default()
    }

    pub fn get_record(
        &self,
        entity: &EntityRef,
        record_key: &str,
    ) -> Option<BTreeMap<String, CanonicalValue>> {
        let key = (
            entity
                .namespace
                .clone()
                .or_else(|| self.default_namespace.clone()),
            entity.name.clone(),
        );
        self.state
            .lock()
            .unwrap()
            .get(&key)
            .and_then(|m| m.get(record_key).cloned())
    }

    pub fn total_record_count(&self) -> usize {
        self.state.lock().unwrap().values().map(|m| m.len()).sum()
    }
}

#[async_trait]
impl TargetWriter for RecordingTargetWriter {
    fn engine(&self) -> EngineKind {
        self.engine
    }

    async fn ensure_target_schema(&self, mapping: &TableMappingConfig) -> Result<()> {
        self.ensured_schemas.lock().unwrap().push(mapping.clone());
        Ok(())
    }

    async fn apply_batch(&self, batch: &MappedBatch) -> Result<BatchApplyOutcome> {
        if let Some(tl) = &self.timeline {
            tl.lock().unwrap().push("apply".to_string());
        }

        if self.fail_fatal.load(Ordering::SeqCst) {
            return Err(ReplicatorError::fatal(format!(
                "injected fatal target error on {}",
                self.engine
            )));
        }

        loop {
            let n = self.failures_remaining.load(Ordering::SeqCst);
            if n == 0 {
                break;
            }
            if self
                .failures_remaining
                .compare_exchange(n, n - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return Err(ReplicatorError::transient(format!(
                    "injected transient target error on {}",
                    self.engine
                )));
            }
        }

        let mut state = self.state.lock().unwrap();
        let mut upserts = 0usize;
        let mut deletes = 0usize;
        let is_document = self.engine.data_model() == replicator_core::DataModel::Document;

        for rec in &batch.records {
            let entity_key = (
                rec.target_entity
                    .namespace
                    .clone()
                    .or_else(|| self.default_namespace.clone()),
                rec.target_entity.name.clone(),
            );
            let table = state.entry(entity_key).or_default();
            let row_key = rec.document_id.clone();

            match &rec.op {
                MappedChangeOp::Insert { after } => {
                    let mut row = after.clone();
                    if is_document && self.engine == EngineKind::MongoDb {
                        row.entry("_id".to_string())
                            .or_insert_with(|| CanonicalValue::String(row_key.clone()));
                    }
                    table.insert(row_key, row);
                    upserts += 1;
                }
                MappedChangeOp::Update {
                    after,
                    unset_fields,
                    is_partial_diff,
                    ..
                } => {
                    if *is_partial_diff {
                        let existing = table.entry(row_key.clone()).or_default();
                        if is_document {
                            if self.engine == EngineKind::MongoDb {
                                existing
                                    .entry("_id".to_string())
                                    .or_insert_with(|| CanonicalValue::String(row_key.clone()));
                            }
                            apply_doc_partial_merge(existing, after);
                            for path in unset_fields {
                                remove_doc_dot_path(existing, path);
                            }
                        } else {
                            // Relational partial update: merge non-unset columns, set unset columns to Null
                            for (pk_k, pk_v) in &rec.key.fields {
                                existing.entry(pk_k.clone()).or_insert_with(|| pk_v.clone());
                            }
                            for (k, v) in after {
                                existing.insert(k.clone(), v.clone());
                            }
                            for field in unset_fields {
                                existing
                                    .entry(field.clone())
                                    .or_insert(CanonicalValue::Null);
                                if !after.contains_key(field) {
                                    existing.insert(field.clone(), CanonicalValue::Null);
                                }
                            }
                        }
                    } else if is_document {
                        let mut row = after.clone();
                        if self.engine == EngineKind::MongoDb {
                            row.entry("_id".to_string())
                                .or_insert_with(|| CanonicalValue::String(row_key.clone()));
                        }
                        table.insert(row_key, row);
                    } else {
                        // Relational full update (`ON CONFLICT DO UPDATE` / `MERGE`) updates columns
                        // present in `after` while preserving existing non-updated columns.
                        let existing = table.entry(row_key).or_default();
                        for (pk_k, pk_v) in &rec.key.fields {
                            existing.entry(pk_k.clone()).or_insert_with(|| pk_v.clone());
                        }
                        for (k, v) in after {
                            existing.insert(k.clone(), v.clone());
                        }
                    }
                    upserts += 1;
                }
                MappedChangeOp::Delete { .. } => {
                    table.remove(&row_key);
                    deletes += 1;
                }
            }
        }

        self.applied_batches.lock().unwrap().push(batch.clone());

        Ok(BatchApplyOutcome {
            applied_events: batch.records.len(),
            upserts,
            deletes,
        })
    }
}

pub fn lookup_ci<'a>(
    map: &'a BTreeMap<String, CanonicalValue>,
    key: &str,
) -> Option<&'a CanonicalValue> {
    map.get(key).or_else(|| {
        map.iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v)
    })
}

fn apply_doc_partial_merge(
    target: &mut BTreeMap<String, CanonicalValue>,
    patch: &BTreeMap<String, CanonicalValue>,
) {
    for (k, v) in patch {
        match (target.get_mut(k), v) {
            (
                Some(CanonicalValue::Document(existing_inner)),
                CanonicalValue::Document(patch_inner),
            ) => {
                apply_doc_partial_merge(existing_inner, patch_inner);
            }
            _ => {
                target.insert(k.clone(), v.clone());
            }
        }
    }
}

fn remove_doc_dot_path(target: &mut BTreeMap<String, CanonicalValue>, path: &str) {
    let parts: Vec<&str> = path.split('.').filter(|p| !p.is_empty()).collect();
    if parts.is_empty() {
        return;
    }
    if parts.len() == 1 {
        target.remove(parts[0]);
        return;
    }
    let mut cur = target;
    for part in &parts[..parts.len() - 1] {
        match cur.get_mut(*part) {
            Some(CanonicalValue::Document(inner)) => cur = inner,
            _ => return,
        }
    }
    cur.remove(parts[parts.len() - 1]);
}

// ============================================================================
// Matrix Source Harness Builder (Real Protocol Streams for All 5 Source Engines)
// ============================================================================

/// Builds a `CdcSourceReader` backed by real native protocol frames/oplogs/rows/packets
/// for the requested `source_engine`, emitting:
/// - Insert id=1 (`name="Alice"`, `tier="gold"` / `legacy="old"`, nested `profile.city="NYC"` for doc sources or `profile.city` / `amount` for rel sources)
/// - Insert id=2 (`name="Bob"`, `tier="silver"`, `legacy="dropme"`)
/// - Update id=1 (name -> `"Alice-Updated"`, partial diff + `unset_fields: ["legacy"]` for Mongo)
/// - Delete id=2
pub fn build_canonical_harness_source(
    source_engine: EngineKind,
    mapper: Arc<SchemaMapper>,
) -> Box<dyn CdcSourceReader> {
    match source_engine {
        EngineKind::Postgres => {
            use pg_frames::*;
            let cols = vec![
                PgRelColSpec::key("id", 23),
                PgRelColSpec::col("name", 25),
                PgRelColSpec::col("tier", 25),
                PgRelColSpec::col("profile.city", 25),
                PgRelColSpec::col("amount", 1700),
            ];
            let frames = vec![
                wrap_xlog_data(
                    100,
                    100,
                    1_000,
                    &pgoutput_relation(1001, "public", "items", b'd', &cols),
                ),
                wrap_xlog_data(100, 100, 1_000, &pgoutput_begin(100, 1_000, 1)),
                wrap_xlog_data(
                    100,
                    100,
                    1_000,
                    &pgoutput_insert(
                        1001,
                        &[
                            PgColVal::Text("1".into()),
                            PgColVal::Text("Alice".into()),
                            PgColVal::Text("gold".into()),
                            PgColVal::Text("NYC".into()),
                            PgColVal::Text("42.50".into()),
                        ],
                    ),
                ),
                wrap_xlog_data(
                    100,
                    100,
                    1_000,
                    &pgoutput_insert(
                        1001,
                        &[
                            PgColVal::Text("2".into()),
                            PgColVal::Text("Bob".into()),
                            PgColVal::Text("silver".into()),
                            PgColVal::Text("LA".into()),
                            PgColVal::Text("10.00".into()),
                        ],
                    ),
                ),
                wrap_xlog_data(100, 100, 1_000, &pgoutput_commit(0, 100, 110, 1_000)),
                wrap_xlog_data(200, 200, 2_000, &pgoutput_begin(200, 2_000, 2)),
                wrap_xlog_data(
                    200,
                    200,
                    2_000,
                    &pgoutput_update(
                        1001,
                        Some((true, &[PgColVal::Text("1".into())])),
                        &[
                            PgColVal::Text("1".into()),
                            PgColVal::Text("Alice-Updated".into()),
                            PgColVal::Text("platinum".into()),
                            PgColVal::Text("Boston".into()),
                            PgColVal::Text("99.95".into()),
                        ],
                    ),
                ),
                wrap_xlog_data(
                    200,
                    200,
                    2_000,
                    &pgoutput_delete(1001, true, &[PgColVal::Text("2".into())]),
                ),
                wrap_xlog_data(200, 200, 2_000, &pgoutput_commit(0, 200, 210, 2_000)),
            ];
            Box::new(make_pg_source(frames, mapper))
        }
        EngineKind::Mssql => {
            use mssql_rows::*;
            let entity = EntityRef::new(Some("dbo"), "items");
            let pk = vec!["id".to_string()];
            let lsn1 = lsn10(1, 1, 1);
            let lsn2 = lsn10(1, 2, 1);
            let rows = vec![
                insert_row(
                    "dbo_items",
                    entity.clone(),
                    lsn1.clone(),
                    lsn10(0, 0, 1),
                    pk.clone(),
                    BTreeMap::from([
                        ("id".to_string(), CanonicalValue::Int64(1)),
                        (
                            "name".to_string(),
                            CanonicalValue::String("Alice".to_string()),
                        ),
                        (
                            "tier".to_string(),
                            CanonicalValue::String("gold".to_string()),
                        ),
                        (
                            "profile.city".to_string(),
                            CanonicalValue::String("NYC".to_string()),
                        ),
                        (
                            "amount".to_string(),
                            CanonicalValue::Decimal("42.50".to_string()),
                        ),
                    ]),
                ),
                insert_row(
                    "dbo_items",
                    entity.clone(),
                    lsn1.clone(),
                    lsn10(0, 0, 2),
                    pk.clone(),
                    BTreeMap::from([
                        ("id".to_string(), CanonicalValue::Int64(2)),
                        (
                            "name".to_string(),
                            CanonicalValue::String("Bob".to_string()),
                        ),
                        (
                            "tier".to_string(),
                            CanonicalValue::String("silver".to_string()),
                        ),
                        (
                            "profile.city".to_string(),
                            CanonicalValue::String("LA".to_string()),
                        ),
                        (
                            "amount".to_string(),
                            CanonicalValue::Decimal("10.00".to_string()),
                        ),
                    ]),
                ),
            ];
            let [upd_old, upd_new] = update_pair(
                "dbo_items",
                entity.clone(),
                lsn2.clone(),
                lsn10(0, 0, 1),
                pk.clone(),
                BTreeMap::from([
                    ("id".to_string(), CanonicalValue::Int64(1)),
                    (
                        "name".to_string(),
                        CanonicalValue::String("Alice".to_string()),
                    ),
                    (
                        "tier".to_string(),
                        CanonicalValue::String("gold".to_string()),
                    ),
                    (
                        "profile.city".to_string(),
                        CanonicalValue::String("NYC".to_string()),
                    ),
                    (
                        "amount".to_string(),
                        CanonicalValue::Decimal("42.50".to_string()),
                    ),
                ]),
                BTreeMap::from([
                    ("id".to_string(), CanonicalValue::Int64(1)),
                    (
                        "name".to_string(),
                        CanonicalValue::String("Alice-Updated".to_string()),
                    ),
                    (
                        "tier".to_string(),
                        CanonicalValue::String("platinum".to_string()),
                    ),
                    (
                        "profile.city".to_string(),
                        CanonicalValue::String("Boston".to_string()),
                    ),
                    (
                        "amount".to_string(),
                        CanonicalValue::Decimal("99.95".to_string()),
                    ),
                ]),
            );
            let del = delete_row(
                "dbo_items",
                entity,
                lsn2,
                lsn10(0, 0, 2),
                pk,
                BTreeMap::from([("id".to_string(), CanonicalValue::Int64(2))]),
            );
            Box::new(make_mssql_source(
                vec![rows, vec![upd_old, upd_new, del]],
                vec!["dbo_items".to_string()],
                mapper,
            ))
        }
        EngineKind::Oracle => {
            use oracle_rows::*;
            let rows = vec![
                dml_row(
                    100,
                    "X1",
                    1,
                    "INSERT",
                    Some("HR"),
                    Some("ITEMS"),
                    r#"insert into "HR"."ITEMS"("ID","NAME","TIER","AMOUNT") values (1,'Alice','gold',42.50);"#,
                    0,
                    "0x01",
                    1,
                ),
                dml_row(
                    101,
                    "X1",
                    1,
                    "INSERT",
                    Some("HR"),
                    Some("ITEMS"),
                    r#"insert into "HR"."ITEMS"("ID","NAME","TIER","AMOUNT") values (2,'Bob','silver',10.00);"#,
                    0,
                    "0x01",
                    2,
                ),
                commit_row(102, 102, "X1", "0x01", 3),
                dml_row(
                    110,
                    "X2",
                    3,
                    "UPDATE",
                    Some("HR"),
                    Some("ITEMS"),
                    r#"update "HR"."ITEMS" set "NAME" = 'Alice-Updated', "TIER" = 'platinum', "AMOUNT" = 99.95 where "ID" = 1;"#,
                    0,
                    "0x02",
                    1,
                ),
                dml_row(
                    111,
                    "X2",
                    2,
                    "DELETE",
                    Some("HR"),
                    Some("ITEMS"),
                    r#"delete from "HR"."ITEMS" where "ID" = 2;"#,
                    0,
                    "0x02",
                    2,
                ),
                commit_row(112, 112, "X2", "0x02", 3),
            ];
            Box::new(make_oracle_source(vec![rows], mapper))
        }
        EngineKind::MongoDb => {
            use mongo_oplogs::*;
            let docs = vec![
                insert_oplog(
                    1_700_000_001,
                    1,
                    1,
                    "app.items",
                    doc! {
                        "_id": "1",
                        "name": "Alice",
                        "tier": "gold",
                        "legacy": "old",
                        "profile": { "city": "NYC" }
                    },
                ),
                insert_oplog(
                    1_700_000_001,
                    2,
                    1,
                    "app.items",
                    doc! {
                        "_id": "2",
                        "name": "Bob",
                        "tier": "silver",
                        "legacy": "dropme",
                        "profile": { "city": "LA" }
                    },
                ),
                update_v2_diff_oplog(
                    1_700_000_002,
                    1,
                    1,
                    "app.items",
                    Bson::String("1".to_string()),
                    doc! {
                        "u": { "name": "Alice-Updated", "tier": "platinum" },
                        "d": { "legacy": true },
                        "sprofile": { "u": { "city": "Boston" } }
                    },
                ),
                delete_oplog(
                    1_700_000_002,
                    2,
                    1,
                    "app.items",
                    Bson::String("2".to_string()),
                ),
            ];
            Box::new(make_mongo_source(
                docs,
                Some("app".to_string()),
                vec![],
                mapper,
            ))
        }
        EngineKind::Couchbase => {
            use couchbase_dcp::*;
            let pkts = vec![
                snapshot_marker_pkt(0, 1, 10, 1),
                json_mutation_pkt(
                    0,
                    1,
                    1,
                    None,
                    "1",
                    &serde_json::json!({
                        "name": "Alice",
                        "tier": "gold",
                        "profile": { "city": "NYC" }
                    }),
                    false,
                    false,
                ),
                json_mutation_pkt(
                    0,
                    2,
                    1,
                    None,
                    "2",
                    &serde_json::json!({
                        "name": "Bob",
                        "tier": "silver",
                        "profile": { "city": "LA" }
                    }),
                    false,
                    false,
                ),
                json_mutation_pkt(
                    0,
                    3,
                    2,
                    None,
                    "1",
                    &serde_json::json!({
                        "name": "Alice-Updated",
                        "tier": "platinum",
                        "profile": { "city": "Boston" }
                    }),
                    false,
                    false,
                ),
                deletion_pkt(0, 4, b"2"),
            ];
            Box::new(make_cb_source(
                pkts,
                "app",
                Some("_default"),
                vec!["items".to_string()],
                false,
                mapper,
            ))
        }
        EngineKind::S3 | EngineKind::Iceberg | EngineKind::Kafka => {
            unreachable!("S3, Iceberg, and Kafka use live/mock endpoint harnesses")
        }
    }
}
