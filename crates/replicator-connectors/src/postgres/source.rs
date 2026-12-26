use std::collections::{BTreeMap, HashMap};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use postgres_protocol::authentication::md5_hash;
use postgres_protocol::authentication::sasl::{ChannelBinding, ScramSha256, SCRAM_SHA_256};
use postgres_protocol::message::{backend, frontend};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, Mutex};
use tokio_postgres::fallible_iterator::FallibleIterator;
use tokio_util::sync::CancellationToken;
use tracing::{debug, trace, warn};

use replicator_core::{
    format_pg_lsn, parse_pg_lsn, AckHandle, CanonicalValue, CdcEvent, CdcSourceReader, ChangeOp,
    EngineKind, EntityRef, ErrorKind, PostgresSourceConfig, RecordKey, ReplicatorError, Result,
    SchemaMapper, SourcePosition, SourceStream, TlsConfig,
};

use super::protocol::{
    current_pg_epoch_micros, decode_copy_both_frame, decode_pgoutput, encode_standby_status_update,
    parse_test_decoding, pg_binary_to_canonical, pg_text_to_canonical, CopyBothMessage,
    PgOutputMessage, PgRelationColumn, PgTuple, PgTupleCol, TestDecodingMessage,
    PG_EPOCH_OFFSET_MICROS,
};

mod safety;
mod snapshot;
use replicator_core::traits::RelationSignature;
mod spool;
use replicator_core::{EngineConfig, SourceTransaction};

/// Stream of PostgreSQL `CopyBoth` replication frames (`'w'` XLogData / `'k'` keepalive).
#[async_trait]
pub trait FrameStream: Send + Sync {
    async fn next_frame(&mut self) -> Result<Option<Bytes>>;
}

/// PostgreSQL WAL logical replication source (`pgoutput` binary and `test_decoding`).
pub struct PostgresWalSource {
    config: PostgresSourceConfig,
    mapper: Arc<SchemaMapper>,
    injected_stream: Option<Box<dyn FrameStream>>,
    last_acked_lsn: Arc<AtomicU64>,
    passwords: Option<Arc<dyn super::PasswordProvider>>,
    prepared: Option<ReplicationSession>,
    system_id: Option<u64>,
    scanned: bool,
}

impl PostgresWalSource {
    pub fn from_live(config: PostgresSourceConfig, mapper: Arc<SchemaMapper>) -> Self {
        Self {
            config,
            mapper,
            injected_stream: None,
            last_acked_lsn: Arc::new(AtomicU64::new(0)),
            passwords: None,
            prepared: None,
            system_id: None,
            scanned: false,
        }
    }

    pub fn from_frame_stream(
        config: PostgresSourceConfig,
        stream: Box<dyn FrameStream>,
        mapper: Arc<SchemaMapper>,
    ) -> Self {
        Self {
            config,
            mapper,
            injected_stream: Some(stream),
            last_acked_lsn: Arc::new(AtomicU64::new(0)),
            passwords: None,
            prepared: None,
            system_id: None,
            scanned: false,
        }
    }

    pub fn with_password_provider(
        mut self,
        provider: Arc<dyn super::PasswordProvider>,
    ) -> Result<Self> {
        if self.injected_stream.is_some()
            || self
                .config
                .connection_string
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
        {
            return Err(ReplicatorError::config(
                "password rotation requires separate PostgreSQL fields",
            ));
        }
        self.passwords = Some(provider);
        Ok(self)
    }

    async fn prepare(&mut self, password: String) -> bool {
        let mut config = self.config.clone();
        config.password = Some(password);
        let Ok(Ok(session)) =
            tokio::time::timeout(super::REAUTH_TIMEOUT, ReplicationSession::open(&config)).await
        else {
            return false;
        };
        if self.system_id.is_some_and(|id| id != session.system_id) {
            return false;
        }
        self.config = config;
        self.prepared = Some(session);
        true
    }

    /// Returns the highest PostgreSQL `commit_lsn` acknowledged via `AckHandle`.
    pub fn last_acked_lsn(&self) -> u64 {
        self.last_acked_lsn.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl CdcSourceReader for PostgresWalSource {
    fn snapshot_identity(&self) -> Result<String> {
        let cfg = &self.config;
        let pg = cfg
            .effective_connection_string()?
            .parse::<tokio_postgres::Config>()
            .map_err(|_| ReplicatorError::config("invalid snapshot source"))?;
        Ok(format!(
            "{:?}",
            (
                pg.get_hosts(),
                pg.get_ports(),
                pg.get_dbname(),
                pg.get_user(),
                &cfg.slot_name,
                &cfg.publication_name,
                cfg.use_test_decoding
            )
        ))
    }
    async fn wait_for_reconnect(&mut self) {
        let Some(provider) = self.passwords.clone() else {
            return std::future::pending().await;
        };
        loop {
            let password =
                super::changed_password(provider.as_ref(), self.config.password.as_deref()).await;
            if self.prepare(password).await {
                return;
            }
            provider.record(false);
        }
    }

    fn engine(&self) -> EngineKind {
        EngineKind::Postgres
    }

    async fn start_snapshot(
        &mut self,
        mappings: &[replicator_core::TableMappingConfig],
        capacity: usize,
        cancel: CancellationToken,
    ) -> Result<Option<SourceStream>> {
        Ok(self
            .open_snapshot(
                replicator_core::SnapshotMode::InitialOnly,
                mappings,
                capacity,
                cancel,
            )
            .await?
            .map(|(stream, _)| stream))
    }

    async fn open_snapshot(
        &mut self,
        mode: replicator_core::SnapshotMode,
        mappings: &[replicator_core::TableMappingConfig],
        capacity: usize,
        cancel: CancellationToken,
    ) -> Result<Option<(SourceStream, Option<SourcePosition>)>> {
        if self.injected_stream.is_some() {
            return Ok(None);
        }
        let snapshot = snapshot::open(&self.config, mode, mappings, capacity, cancel).await?;
        self.scanned = true;
        Ok(Some(snapshot))
    }

    async fn start(
        &mut self,
        resume_from: Option<SourcePosition>,
        channel_capacity: usize,
        cancel: CancellationToken,
    ) -> Result<SourceStream> {
        self.stream(
            resume_from,
            channel_capacity,
            cancel,
            None,
            |events, _, _| events,
        )
        .await
    }

    async fn start_transactions(
        &mut self,
        resume_from: Option<SourcePosition>,
        config: &EngineConfig,
        cancel: CancellationToken,
    ) -> Result<SourceStream<SourceTransaction>> {
        if self.config.use_test_decoding {
            return Err(ReplicatorError::config(
                "preserving transactions requires pgoutput",
            ));
        }
        // Backpressure is per transaction here, regardless of the row channel capacity.
        self.stream(
            resume_from,
            1,
            cancel,
            Some(config.clone()),
            |events, spill, signatures| {
                std::iter::once(match spill {
                    Some(file) => SourceTransaction::Spilled(Box::new(file), signatures),
                    None => SourceTransaction::Memory(events, signatures),
                })
            },
        )
        .await
    }
}

impl PostgresWalSource {
    async fn stream<T, I>(
        &mut self,
        resume_from: Option<SourcePosition>,
        channel_capacity: usize,
        cancel: CancellationToken,
        limits: Option<EngineConfig>,
        emit: fn(Vec<CdcEvent>, Option<spool::Committed>, Vec<RelationSignature>) -> I,
    ) -> Result<SourceStream<T>>
    where
        T: Send + 'static,
        I: IntoIterator<Item = T> + 'static,
        I::IntoIter: Send,
    {
        let _ = &self.mapper;
        let checkpoint = match resume_from {
            Some(SourcePosition::PostgresLsn {
                commit_lsn,
                op_seq_in_tx,
                slot,
            }) => {
                if slot != self.config.slot_name {
                    return Err(ReplicatorError::checkpoint(
                        "checkpoint belongs to another PostgreSQL slot",
                    ));
                }
                Some((commit_lsn, op_seq_in_tx))
            }
            Some(other) => {
                return Err(ReplicatorError::config(format!(
                    "PostgresWalSource expected PostgresLsn resume position, got {}",
                    other.engine()
                )));
            }
            None => None,
        };

        if let Some((lsn, _)) = checkpoint {
            self.last_acked_lsn.store(lsn, Ordering::SeqCst);
        }

        let (mut stream, live_writer): (Box<dyn FrameStream>, Option<Arc<Mutex<PgStreamWriter>>>) =
            if let Some(injected) = self.injected_stream.take() {
                (injected, None)
            } else {
                let start_lsn = match checkpoint {
                    Some((lsn, _)) => Some(format_pg_lsn(lsn)),
                    None => self.config.start_lsn.clone(),
                };
                // Never interrupt a consistent scan. Check once before opening
                // the WAL sender, in case the scan outlived a password.
                if std::mem::take(&mut self.scanned) {
                    if let Some(provider) = self.passwords.clone() {
                        match tokio::time::timeout(super::REAUTH_TIMEOUT, provider.password()).await
                        {
                            Ok(Ok(p)) if Some(&p) == self.config.password.as_ref() => {}
                            Ok(Ok(p)) if !p.is_empty() => {
                                if !self.prepare(p).await {
                                    provider.record(false);
                                }
                            }
                            _ => provider.record(false),
                        }
                    }
                }
                let replacing = self.prepared.is_some();
                let session = match self.prepared.take() {
                    Some(session) => session,
                    None => ReplicationSession::open(&self.config).await?,
                };
                self.system_id = Some(session.system_id);
                let start = LivePgReplicationStream::connect(
                    session,
                    &self.config,
                    start_lsn.as_deref(),
                    checkpoint.is_none() && !replacing,
                    replacing,
                );
                let (live_stream, writer) = if replacing {
                    let result = tokio::select! {
                        _ = cancel.cancelled() => return Err(ReplicatorError::cancelled("source handover cancelled")),
                        result = tokio::time::timeout(super::REAUTH_TIMEOUT, start) => result,
                    };
                    let ok = matches!(result, Ok(Ok(_)));
                    if let Some(provider) = &self.passwords {
                        provider.record(ok);
                    }
                    result.ok().and_then(Result::ok).ok_or_else(|| {
                        ReplicatorError::checkpoint(
                            "PostgreSQL slot handover failed. Resume the job from its checkpoint",
                        )
                    })?
                } else {
                    start.await?
                };
                (Box::new(live_stream), Some(writer))
            };

        let ack_handle: Arc<dyn AckHandle> = Arc::new(PostgresAckHandle {
            applied_lsn: Arc::clone(&self.last_acked_lsn),
            writer: live_writer.clone(),
        });

        let (tx, rx) = mpsc::channel(channel_capacity.max(1));
        let slot_name = self.config.slot_name.clone();
        let use_test_decoding = self.config.use_test_decoding;
        let applied_lsn_ref = Arc::clone(&self.last_acked_lsn);
        let status_interval = Duration::from_millis(self.config.status_interval_ms.max(100));

        tokio::spawn(async move {
            let mut state = PgDecodeState::new(slot_name, use_test_decoding, checkpoint);
            if let Some(config) = limits {
                state.max_tx_bytes = Some(config.max_batch_bytes);
                state.spool_limit = config.transaction_spool_bytes;
                state.spool_dir = config.transaction_spool_dir;
            }
            let mut keepalive_timer = tokio::time::interval(status_interval);
            keepalive_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

            loop {
                tokio::select! {
                    biased;
                    _ = tx.closed() => break,
                    _ = cancel.cancelled() => {
                        debug!("PostgresWalSource cancelled");
                        break;
                    }
                    frame_res = stream.next_frame() => {
                        match frame_res {
                            Ok(Some(frame)) => {
                                match decode_copy_both_frame(&frame) {
                                    Ok(CopyBothMessage::PrimaryKeepaliveMessage { wal_end, reply_requested, .. }) => {
                                        if reply_requested {
                                            if let Some(writer) = &live_writer {
                                                let applied = applied_lsn_ref.load(Ordering::SeqCst);
                                                let write_lsn = wal_end.max(applied);
                                                if let Err(e) = send_standby_status(writer, write_lsn, applied, applied, false).await {
                                                    warn!("failed to send standby keepalive reply: {e}");
                                                }
                                            }
                                        }
                                    }
                                    Ok(CopyBothMessage::XLogData { wal_start, data, .. }) => {
                                        match state.process_xlog_data(wal_start, &data) {
                                            Ok(events) => {
                                                let completed = state.completed.take();
                                                if events.is_empty() && completed.is_none() { continue; }
                                                let (spill,release) = completed.unzip();
                                                let signatures=std::mem::take(&mut state.touched).into_values().collect();
                                                for ev in emit(events,spill,signatures) {
                                                    if tx.send(Ok(ev)).await.is_err() {
                                                        return;
                                                    }
                                                }
                                                if let Some(mut release) = release {
                                                    // One spill file at a time per source. Keep the WAL sender alive
                                                    // without advancing the confirmed position during target writes.
                                                    loop {
                                                        tokio::select! {
                                                            _ = cancel.cancelled() => return,
                                                            _ = tx.closed() => return,
                                                            _ = &mut release => break,
                                                            _ = keepalive_timer.tick(), if live_writer.is_some() => {
                                                                if let Some(writer) = &live_writer {
                                                                    let applied = applied_lsn_ref.load(Ordering::SeqCst);
                                                                    let _ = send_standby_status(writer, applied, applied, applied, false).await;
                                                                }
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                            Err(e) => {
                                                let _ = tx.send(Err(e)).await;
                                                return;
                                            }
                                        }
                                    }
                                    Err(e) => {
                                        let _ = tx.send(Err(e)).await;
                                        return;
                                    }
                                }
                            }
                            Ok(None) => {
                                if state.max_tx_bytes.is_some() && state.active_xid.is_some() {
                                    let _ = tx.send(Err(ReplicatorError::protocol("pgoutput ended before COMMIT"))).await;
                                }
                                trace!("PostgresWalSource stream reached EOF");
                                break;
                            }
                            Err(e) => {
                                let _ = tx.send(Err(e)).await;
                                return;
                            }
                        }
                    }
                    _ = keepalive_timer.tick(), if live_writer.is_some() => {
                        if let Some(writer) = &live_writer {
                            let applied = applied_lsn_ref.load(Ordering::SeqCst);
                            if applied > 0 {
                                let _ = send_standby_status(writer, applied, applied, applied, false).await;
                            }
                        }
                    }
                }
            }
        });

        Ok(SourceStream {
            events: rx,
            ack: ack_handle,
        })
    }
}

struct PostgresAckHandle {
    applied_lsn: Arc<AtomicU64>,
    writer: Option<Arc<Mutex<PgStreamWriter>>>,
}

#[async_trait]
impl AckHandle for PostgresAckHandle {
    async fn acknowledge(&self, position: &SourcePosition) -> Result<()> {
        let SourcePosition::PostgresLsn { commit_lsn, .. } = position else {
            return Err(ReplicatorError::fatal(format!(
                "PostgresAckHandle received non-Postgres position: {}",
                position.engine()
            )));
        };

        let mut prev = self.applied_lsn.load(Ordering::SeqCst);
        let new_lsn = loop {
            if *commit_lsn <= prev {
                break prev;
            }
            match self.applied_lsn.compare_exchange_weak(
                prev,
                *commit_lsn,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break *commit_lsn,
                Err(actual) => prev = actual,
            }
        };

        if let Some(writer) = &self.writer {
            send_standby_status(writer, new_lsn, new_lsn, new_lsn, false).await?;
        }
        Ok(())
    }
}

async fn send_standby_status(
    writer: &Arc<Mutex<PgStreamWriter>>,
    write_lsn: u64,
    flush_lsn: u64,
    apply_lsn: u64,
    reply_requested: bool,
) -> Result<()> {
    let payload = encode_standby_status_update(
        write_lsn,
        flush_lsn,
        apply_lsn,
        current_pg_epoch_micros(),
        reply_requested,
    );
    let copy_data = frontend::CopyData::new(payload)
        .map_err(|e| ReplicatorError::protocol(format!("CopyData length overflow: {e}")))?;
    let mut out = BytesMut::with_capacity(48);
    copy_data.write(&mut out);

    let mut guard = writer.lock().await;
    guard.write_all(&out).await.map_err(ReplicatorError::from)?;
    guard.flush().await.map_err(ReplicatorError::from)?;
    Ok(())
}

#[derive(Debug, Clone)]
struct RelationMeta {
    replica_identity: u8,
    signature: RelationSignature,
    entity: EntityRef,
    columns: Vec<PgRelationColumn>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct PendingTxOp {
    entity: EntityRef,
    key: RecordKey,
    op: ChangeOp,
}

#[derive(Default)]
struct PendingTx {
    count: u32,
    spool: Option<spool::Spool>,
    bytes: usize,
    final_lsn: u64,
    commit_time_micros: i64,
    ops: Vec<PendingTxOp>,
}

struct PgDecodeState {
    touched: BTreeMap<u32, RelationSignature>,
    spool_limit: u64,
    spool_dir: Option<std::path::PathBuf>,
    completed: Option<(spool::Committed, tokio::sync::oneshot::Receiver<()>)>,
    max_tx_bytes: Option<usize>,
    slot_name: String,
    use_test_decoding: bool,
    checkpoint: Option<(u64, u32)>,
    relations: HashMap<u32, RelationMeta>,
    open_txs: HashMap<u32, PendingTx>,
    tx_stack: Vec<u32>,
    active_xid: Option<u32>,
    synthetic_xid_seq: u32,
    seq_in_stream: u64,
}

impl PgDecodeState {
    fn new(slot_name: String, use_test_decoding: bool, checkpoint: Option<(u64, u32)>) -> Self {
        Self {
            slot_name,
            use_test_decoding,
            checkpoint,
            touched: BTreeMap::new(),
            relations: HashMap::new(),
            max_tx_bytes: None,
            spool_limit: 0,
            spool_dir: None,
            completed: None,
            open_txs: HashMap::new(),
            tx_stack: Vec::new(),
            active_xid: None,
            synthetic_xid_seq: 0,
            seq_in_stream: 0,
        }
    }

    fn begin_tx(&mut self, xid: u32, final_lsn: u64, commit_time_micros: i64) {
        self.open_txs.insert(
            xid,
            PendingTx {
                count: 0,
                spool: None,
                bytes: 0,
                final_lsn,
                commit_time_micros,
                ops: Vec::new(),
            },
        );
        self.tx_stack.retain(|&id| id != xid);
        self.tx_stack.push(xid);
        self.active_xid = Some(xid);
    }

    fn take_tx_for_commit(&mut self, xid_hint: Option<u32>, commit_lsn: u64) -> PendingTx {
        let target_xid = xid_hint
            .filter(|id| self.open_txs.contains_key(id))
            .or_else(|| {
                if commit_lsn != 0 {
                    self.tx_stack.iter().rev().copied().find(|id| {
                        self.open_txs
                            .get(id)
                            .is_some_and(|tx| tx.final_lsn == commit_lsn)
                    })
                } else {
                    None
                }
            })
            .or_else(|| self.active_xid.filter(|id| self.open_txs.contains_key(id)))
            .or_else(|| self.tx_stack.last().copied());

        if let Some(xid) = target_xid {
            self.tx_stack.retain(|&id| id != xid);
            if self.active_xid == Some(xid) {
                self.active_xid = self.tx_stack.last().copied();
            }
            self.open_txs.remove(&xid).unwrap_or_default()
        } else {
            PendingTx::default()
        }
    }

    fn process_xlog_data(&mut self, wal_start: u64, data: &[u8]) -> Result<Vec<CdcEvent>> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        if self.max_tx_bytes.is_some() {
            return self.process_pgoutput(wal_start, decode_pgoutput(data)?);
        }
        let is_pgoutput_tag = matches!(
            data[0],
            b'B' | b'C' | b'R' | b'I' | b'U' | b'D' | b'T' | b'O' | b'Y' | b'M'
        );
        if self.use_test_decoding && !is_pgoutput_tag {
            let line = std::str::from_utf8(data).map_err(|e| {
                ReplicatorError::protocol(format!("invalid UTF-8 in test_decoding frame: {e}"))
            })?;
            return self.process_test_decoding(wal_start, line);
        }

        if is_pgoutput_tag {
            match decode_pgoutput(data) {
                Ok(msg) => return self.process_pgoutput(wal_start, msg),
                Err(err) => {
                    if self.use_test_decoding {
                        if let Ok(line) = std::str::from_utf8(data) {
                            return self.process_test_decoding(wal_start, line);
                        }
                    }
                    return Err(err);
                }
            }
        }

        if let Ok(line) = std::str::from_utf8(data) {
            return self.process_test_decoding(wal_start, line);
        }

        Err(ReplicatorError::protocol(format!(
            "unrecognized PostgreSQL replication payload starting with 0x{:02x}",
            data[0]
        )))
    }

    fn process_pgoutput(&mut self, wal_start: u64, msg: PgOutputMessage) -> Result<Vec<CdcEvent>> {
        match msg {
            PgOutputMessage::Begin {
                final_lsn,
                commit_time_micros,
                xid,
            } => {
                if self.max_tx_bytes.is_some() && self.active_xid.is_some() {
                    return Err(ReplicatorError::protocol("nested pgoutput BEGIN"));
                }
                self.touched.clear();
                self.begin_tx(xid, final_lsn, commit_time_micros);
                Ok(Vec::new())
            }
            PgOutputMessage::Relation {
                relation_id,
                namespace,
                name,
                columns,
                replica_identity,
            } => {
                let ns = if namespace.is_empty() {
                    None
                } else {
                    Some(namespace)
                };
                let entity = EntityRef::new(ns, name);
                let signature =
                    safety::signature(relation_id, &entity, replica_identity, &columns)?;
                if self.max_tx_bytes.is_some() {
                    safety::check_relation(&entity, replica_identity, &columns)?;
                    if self
                        .relations
                        .get(&relation_id)
                        .is_some_and(|old| old.signature != signature)
                    {
                        return Err(ReplicatorError::fatal(format!(
                            "pgoutput schema changed for {entity}. Reconcile before resuming"
                        )));
                    }
                }
                self.relations.insert(
                    relation_id,
                    RelationMeta {
                        replica_identity,
                        signature,
                        entity,
                        columns,
                    },
                );
                Ok(Vec::new())
            }
            PgOutputMessage::Insert { relation_id, tuple } => {
                let rel = self.relations.get(&relation_id).ok_or_else(|| {
                    ReplicatorError::protocol(format!(
                        "pgoutput Insert references unknown relation_id {relation_id}"
                    ))
                })?;
                if self.max_tx_bytes.is_some() {
                    self.touched
                        .entry(relation_id)
                        .or_insert_with(|| rel.signature.clone());
                    safety::check_tuple(rel, &tuple, false)?;
                }
                let after = tuple_to_map(&rel.columns, &tuple, None);
                let key = extract_pg_key(&rel.columns, &after, None);
                let pending = PendingTxOp {
                    entity: rel.entity.clone(),
                    key,
                    op: ChangeOp::Insert { after },
                };
                self.push_tx_op(wal_start, pending)?;
                Ok(Vec::new())
            }
            PgOutputMessage::Update {
                relation_id,
                old_tuple,
                new_tuple,
                old_is_key,
            } => {
                let rel = self.relations.get(&relation_id).ok_or_else(|| {
                    ReplicatorError::protocol(format!(
                        "pgoutput Update references unknown relation_id {relation_id}"
                    ))
                })?;
                if self.max_tx_bytes.is_some() {
                    self.touched
                        .entry(relation_id)
                        .or_insert_with(|| rel.signature.clone());
                    safety::check_tuple(rel, &new_tuple, false)?;
                }
                let before = old_tuple
                    .as_ref()
                    .map(|t| safety::old_row(rel, t, old_is_key))
                    .transpose()?;
                let after = tuple_to_map(&rel.columns, &new_tuple, before.as_ref());
                if let Some(before) = &before {
                    if old_is_key || rel.replica_identity != b'f' {
                        safety::check_key_change(rel, before, &after)?;
                    }
                }
                if self.max_tx_bytes.is_some() && after.len() != rel.columns.len() {
                    return Err(ReplicatorError::fatal(
                        "cannot reconstruct unchanged TOAST value in transaction mode",
                    ));
                }
                let key = extract_pg_key(&rel.columns, &after, before.as_ref());
                let pending = PendingTxOp {
                    entity: rel.entity.clone(),
                    key,
                    op: ChangeOp::Update {
                        before,
                        after,
                        unset_fields: Vec::new(),
                        is_partial_diff: false,
                    },
                };
                self.push_tx_op(wal_start, pending)?;
                Ok(Vec::new())
            }
            PgOutputMessage::Delete {
                relation_id,
                old_tuple,
                is_key,
            } => {
                let rel = self.relations.get(&relation_id).ok_or_else(|| {
                    ReplicatorError::protocol(format!(
                        "pgoutput Delete references unknown relation_id {relation_id}"
                    ))
                })?;
                if self.max_tx_bytes.is_some() {
                    self.touched
                        .entry(relation_id)
                        .or_insert_with(|| rel.signature.clone());
                }
                let before = safety::old_row(rel, &old_tuple, is_key)?;
                let key = extract_pg_key(&rel.columns, &before, Some(&before));
                let pending = PendingTxOp {
                    entity: rel.entity.clone(),
                    key,
                    op: ChangeOp::Delete {
                        before: Some(before),
                    },
                };
                self.push_tx_op(wal_start, pending)?;
                Ok(Vec::new())
            }
            PgOutputMessage::Commit {
                commit_lsn,
                end_lsn,
                commit_time_micros,
                ..
            } => {
                let mut tx = self.take_tx_for_commit(None, commit_lsn);
                if self.max_tx_bytes.is_some() {
                    if commit_lsn == 0 || tx.final_lsn != commit_lsn {
                        return Err(ReplicatorError::protocol(
                            "pgoutput COMMIT does not match BEGIN",
                        ));
                    }
                    if self.checkpoint.is_some_and(|(lsn, seq)| {
                        lsn == commit_lsn && seq.saturating_add(1) < tx.count
                    }) {
                        return Err(ReplicatorError::checkpoint(
                            "checkpoint is inside a transaction. Reconcile the target before enabling preserve_transactions",
                        ));
                    }
                }
                let effective_lsn = if commit_lsn != 0 {
                    commit_lsn
                } else if tx.final_lsn != 0 {
                    tx.final_lsn
                } else if end_lsn != 0 {
                    end_lsn
                } else {
                    wal_start
                };
                let effective_time = if commit_time_micros != 0 {
                    commit_time_micros
                } else {
                    tx.commit_time_micros
                };
                let unix_micros = (effective_time != 0)
                    .then_some(effective_time.saturating_add(PG_EPOCH_OFFSET_MICROS));

                if let Some(mut file) = tx.spool {
                    if self.checkpoint.is_some_and(|(lsn, _)| effective_lsn <= lsn) {
                        return Ok(Vec::new());
                    }
                    file.push(&mut tx.ops)?;
                    let (release, wait) = tokio::sync::oneshot::channel();
                    self.completed = Some((
                        spool::Committed {
                            spool: file,
                            slot: self.slot_name.clone(),
                            lsn: effective_lsn,
                            count: tx.count,
                            time: unix_micros,
                            prior_seq: self.seq_in_stream,
                            _release: release,
                        },
                        wait,
                    ));
                    self.seq_in_stream += u64::from(tx.count);
                    return Ok(Vec::new());
                }
                Ok(self.finalize_tx_events(effective_lsn, unix_micros, tx.ops))
            }
            PgOutputMessage::Truncate { relation_ids, .. } => {
                // Row-level operations cannot represent TRUNCATE. Fail before COMMIT
                // releases any buffered rows or a later event advances the checkpoint.
                let relations = relation_ids
                    .iter()
                    .take(8)
                    .map(|id| match self.relations.get(id) {
                        Some(rel) => format!("{} ({id})", rel.entity),
                        None => format!("relation_id {id}"),
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                Err(ReplicatorError::fatal(format!(
                    "Unsupported pgoutput TRUNCATE at WAL {} on slot '{}' affecting {} relations [{}]. \
                     Reconcile the target and establish a new consistent snapshot before resuming.",
                    format_pg_lsn(wal_start),
                    self.slot_name,
                    relation_ids.len(),
                    relations,
                )))
            }
            PgOutputMessage::Origin { .. }
            | PgOutputMessage::Type { .. }
            | PgOutputMessage::Message { .. } => Ok(Vec::new()),
        }
    }

    fn process_test_decoding(&mut self, wal_start: u64, line: &str) -> Result<Vec<CdcEvent>> {
        let mut out = Vec::new();
        for raw_line in line.lines() {
            let trimmed = raw_line.trim();
            if trimmed.is_empty() {
                continue;
            }
            match parse_test_decoding(trimmed)? {
                TestDecodingMessage::Begin { xid } => {
                    self.begin_tx(xid, wal_start, 0);
                }
                TestDecodingMessage::Commit { xid } => {
                    let tx = self.take_tx_for_commit(Some(xid), wal_start);
                    let effective_lsn = if wal_start != 0 {
                        wal_start
                    } else {
                        tx.final_lsn
                    };
                    out.extend(self.finalize_tx_events(effective_lsn, None, tx.ops));
                }
                TestDecodingMessage::Insert { entity, after } => {
                    let key = infer_test_decoding_key(&after, None);
                    self.push_tx_op(
                        wal_start,
                        PendingTxOp {
                            entity,
                            key,
                            op: ChangeOp::Insert { after },
                        },
                    )?;
                }
                TestDecodingMessage::Update {
                    entity,
                    old_key,
                    after,
                } => {
                    let key = infer_test_decoding_key(&after, old_key.as_ref());
                    self.push_tx_op(
                        wal_start,
                        PendingTxOp {
                            entity,
                            key,
                            op: ChangeOp::Update {
                                before: old_key,
                                after,
                                unset_fields: Vec::new(),
                                is_partial_diff: false,
                            },
                        },
                    )?;
                }
                TestDecodingMessage::Delete { entity, old_key } => {
                    let key = RecordKey::from_fields(old_key.clone());
                    self.push_tx_op(
                        wal_start,
                        PendingTxOp {
                            entity,
                            key,
                            op: ChangeOp::Delete {
                                before: Some(old_key),
                            },
                        },
                    )?;
                }
            }
        }
        Ok(out)
    }

    fn push_tx_op(&mut self, wal_start: u64, op: PendingTxOp) -> Result<()> {
        let xid = match self.active_xid {
            Some(id) if self.open_txs.contains_key(&id) => id,
            _ if self.max_tx_bytes.is_some() => {
                return Err(ReplicatorError::protocol("pgoutput change without BEGIN"));
            }
            _ => {
                self.synthetic_xid_seq = self.synthetic_xid_seq.wrapping_add(1);
                let id = self.synthetic_xid_seq;
                self.begin_tx(id, wal_start, 0);
                id
            }
        };
        if let Some(tx) = self.open_txs.get_mut(&xid) {
            if let Some(limit) = self.max_tx_bytes {
                let size = CdcEvent::estimate_size(&op.entity, &op.key, &op.op);
                if size > limit || tx.count == u32::MAX {
                    return Err(ReplicatorError::fatal(format!(
                        "PostgreSQL transaction {xid} exceeds engine.max_batch_bytes ({limit}) for one row or the operation limit"
                    )));
                }
                if tx.bytes > limit - size {
                    if self.spool_limit == 0 {
                        return Err(ReplicatorError::fatal(format!(
                            "PostgreSQL transaction {xid} exceeds engine.max_batch_bytes ({limit})"
                        )));
                    }
                    if tx.spool.is_none() {
                        tx.spool = Some(spool::Spool::new(
                            self.spool_dir.as_deref(),
                            self.spool_limit,
                        )?);
                    }
                    if let Some(file) = &mut tx.spool {
                        file.push(&mut tx.ops)?;
                    }
                    tx.bytes = 0;
                }
                tx.bytes += size;
                tx.count += 1;
            }
            tx.ops.push(op);
        }
        Ok(())
    }

    fn finalize_tx_events(
        &mut self,
        commit_lsn: u64,
        event_time_micros: Option<i64>,
        ops: Vec<PendingTxOp>,
    ) -> Vec<CdcEvent> {
        let mut events = Vec::with_capacity(ops.len());
        for (idx, pending) in ops.into_iter().enumerate() {
            let op_seq_in_tx = idx as u32;
            if let Some((cp_lsn, cp_seq)) = self.checkpoint {
                if (commit_lsn, op_seq_in_tx) <= (cp_lsn, cp_seq) {
                    continue;
                }
            }
            self.seq_in_stream += 1;
            let ev = CdcEvent {
                seq_in_stream: self.seq_in_stream,
                engine: EngineKind::Postgres,
                entity: pending.entity,
                key: pending.key,
                op: pending.op,
                position: SourcePosition::PostgresLsn {
                    commit_lsn,
                    op_seq_in_tx,
                    slot: self.slot_name.clone(),
                },
                event_time_micros,
                approx_bytes: 0,
            }
            .with_computed_size();
            events.push(ev);
        }
        events
    }
}

fn tuple_to_map(
    columns: &[PgRelationColumn],
    tuple: &PgTuple,
    fallback_old: Option<&BTreeMap<String, CanonicalValue>>,
) -> BTreeMap<String, CanonicalValue> {
    let mut map = BTreeMap::new();
    for (col_meta, col_val) in columns.iter().zip(tuple.columns.iter()) {
        match col_val {
            PgTupleCol::Null => {
                map.insert(col_meta.name.clone(), CanonicalValue::Null);
            }
            PgTupleCol::UnchangedToast => {
                if let Some(old) = fallback_old.and_then(|m| m.get(&col_meta.name)) {
                    map.insert(col_meta.name.clone(), old.clone());
                }
            }
            PgTupleCol::Text(s) => {
                map.insert(
                    col_meta.name.clone(),
                    pg_text_to_canonical(col_meta.type_oid, s),
                );
            }
            PgTupleCol::Binary(b) => {
                map.insert(
                    col_meta.name.clone(),
                    pg_binary_to_canonical(col_meta.type_oid, b),
                );
            }
        }
    }
    map
}

fn extract_pg_key(
    columns: &[PgRelationColumn],
    primary_row: &BTreeMap<String, CanonicalValue>,
    old_row: Option<&BTreeMap<String, CanonicalValue>>,
) -> RecordKey {
    let mut key_fields = BTreeMap::new();
    for col in columns.iter().filter(|c| c.is_key()) {
        if let Some(v) = old_row
            .and_then(|m| m.get(&col.name))
            .or_else(|| primary_row.get(&col.name))
        {
            key_fields.insert(col.name.clone(), v.clone());
        }
    }
    if key_fields.is_empty() {
        if let Some(v) = old_row
            .and_then(|m| m.get("id"))
            .or_else(|| primary_row.get("id"))
        {
            key_fields.insert("id".to_string(), v.clone());
        } else if let Some(old) = old_row {
            key_fields = old.clone();
        }
    }
    RecordKey::from_fields(key_fields)
}

fn infer_test_decoding_key(
    after: &BTreeMap<String, CanonicalValue>,
    old_key: Option<&BTreeMap<String, CanonicalValue>>,
) -> RecordKey {
    if let Some(old) = old_key {
        if !old.is_empty() {
            return RecordKey::from_fields(old.clone());
        }
    }
    if let Some(v) = after.get("id") {
        let mut fields = BTreeMap::new();
        fields.insert("id".to_string(), v.clone());
        return RecordKey::from_fields(fields);
    }
    if let Some((k, v)) = after.iter().next() {
        let mut fields = BTreeMap::new();
        fields.insert(k.clone(), v.clone());
        return RecordKey::from_fields(fields);
    }
    RecordKey::default()
}

enum PgTransport {
    Plain(TcpStream),
    Tls(Box<tokio_native_tls::TlsStream<TcpStream>>),
}

impl AsyncRead for PgTransport {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match &mut *self {
            PgTransport::Plain(s) => Pin::new(s).poll_read(cx, buf),
            PgTransport::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for PgTransport {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match &mut *self {
            PgTransport::Plain(s) => Pin::new(s).poll_write(cx, buf),
            PgTransport::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut *self {
            PgTransport::Plain(s) => Pin::new(s).poll_flush(cx),
            PgTransport::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut *self {
            PgTransport::Plain(s) => Pin::new(s).poll_shutdown(cx),
            PgTransport::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

type PgStreamReader = tokio::io::ReadHalf<PgTransport>;
type PgStreamWriter = tokio::io::WriteHalf<PgTransport>;

struct ReplicationSession {
    transport: PgTransport,
    read_buf: BytesMut,
    system_id: u64,
}

impl ReplicationSession {
    async fn open(config: &PostgresSourceConfig) -> Result<Self> {
        let (mut transport, mut read_buf) = LivePgReplicationStream::session(config).await?;
        let system_id = pg_identify_system(&mut transport, &mut read_buf).await?;
        Ok(Self {
            transport,
            read_buf,
            system_id,
        })
    }
}

struct LivePgReplicationStream {
    reader: PgStreamReader,
    read_buf: BytesMut,
    copy_done: bool,
}

impl LivePgReplicationStream {
    async fn session(config: &PostgresSourceConfig) -> Result<(PgTransport, BytesMut)> {
        let conn_str = config.effective_connection_string()?;
        let pg_cfg: tokio_postgres::Config = conn_str.parse().map_err(|e| {
            ReplicatorError::config(format!("invalid PostgreSQL source connection string: {e}"))
        })?;

        let host = match pg_cfg.get_hosts().first() {
            Some(tokio_postgres::config::Host::Tcp(s)) => Some(s.clone()),
            _ => None,
        }
        .or_else(|| config.host.clone())
        .unwrap_or_else(|| "localhost".to_string());
        let port = pg_cfg
            .get_ports()
            .first()
            .copied()
            .or(config.port)
            .unwrap_or(5432);
        let user = pg_cfg
            .get_user()
            .map(ToString::to_string)
            .or_else(|| config.username.clone())
            .unwrap_or_else(|| "postgres".to_string());
        let dbname = pg_cfg
            .get_dbname()
            .map(ToString::to_string)
            .or_else(|| config.database.clone())
            .unwrap_or_else(|| user.clone());
        let password_bytes: Vec<u8> = pg_cfg
            .get_password()
            .map(|p| p.to_vec())
            .or_else(|| config.password.as_ref().map(|p| p.as_bytes().to_vec()))
            .unwrap_or_default();

        let mut tcp = TcpStream::connect((host.as_str(), port))
            .await
            .map_err(ReplicatorError::from)?;
        tcp.set_nodelay(true).map_err(ReplicatorError::from)?;

        let use_tls = config.tls.enabled
            || matches!(
                pg_cfg.get_ssl_mode(),
                tokio_postgres::config::SslMode::Require
            );

        let mut transport = if use_tls {
            let mut ssl_req = BytesMut::with_capacity(8);
            frontend::ssl_request(&mut ssl_req);
            tcp.write_all(&ssl_req)
                .await
                .map_err(ReplicatorError::from)?;
            tcp.flush().await.map_err(ReplicatorError::from)?;

            let mut resp = [0u8; 1];
            tcp.read_exact(&mut resp)
                .await
                .map_err(ReplicatorError::from)?;
            if resp[0] == b'S' {
                let connector = build_native_tls_connector(&config.tls)?;
                let tls_stream = connector.connect(&host, tcp).await.map_err(|e| {
                    ReplicatorError::transient(format!("PG TLS handshake failed: {e}"))
                })?;
                PgTransport::Tls(Box::new(tls_stream))
            } else if config.tls.enabled {
                return Err(ReplicatorError::fatal(
                    "PostgreSQL server rejected TLS SSLRequest while tls.enabled = true",
                ));
            } else {
                PgTransport::Plain(tcp)
            }
        } else {
            PgTransport::Plain(tcp)
        };

        let mut read_buf = BytesMut::with_capacity(8192);
        pg_startup_and_auth(
            &mut transport,
            &mut read_buf,
            &user,
            &dbname,
            &password_bytes,
        )
        .await?;

        Ok((transport, read_buf))
    }

    async fn connect(
        session: ReplicationSession,
        config: &PostgresSourceConfig,
        start_lsn: Option<&str>,
        allow_create_slot: bool,
        replacing: bool,
    ) -> Result<(Self, Arc<Mutex<PgStreamWriter>>)> {
        let ReplicationSession {
            mut transport,
            mut read_buf,
            ..
        } = session;

        // CREATE_REPLICATION_SLOT if missing
        let plugin = if config.use_test_decoding {
            "test_decoding"
        } else {
            "pgoutput"
        };
        if allow_create_slot && config.create_slot_if_missing {
            pg_create_slot_if_missing(&mut transport, &mut read_buf, &config.slot_name, plugin)
                .await?;
        }

        // START_REPLICATION
        let effective_start = match start_lsn {
            Some(lsn) if !lsn.trim().is_empty() => {
                // Validate LSN format
                let _ = parse_pg_lsn(lsn)?;
                lsn.trim().to_string()
            }
            // PostgreSQL clamps this to the slot's confirmed_flush_lsn. Starting at
            // the current server tip would skip retained changes before our first ACK.
            _ => "0/0".to_owned(),
        };

        let slot_q = quote_pg_ident_str(&config.slot_name);
        let start_cmd = if config.use_test_decoding {
            format!("START_REPLICATION SLOT {slot_q} LOGICAL {effective_start}")
        } else {
            let pub_escaped = config.publication_name.replace('\'', "''");
            format!(
                "START_REPLICATION SLOT {slot_q} LOGICAL {effective_start} (proto_version '1', publication_names '{pub_escaped}')"
            )
        };

        let mut cmd_buf = BytesMut::new();
        frontend::query(&start_cmd, &mut cmd_buf)
            .map_err(|e| ReplicatorError::protocol(format!("PG START_REPLICATION encode: {e}")))?;
        'start: loop {
            transport.write_all(&cmd_buf).await?;
            transport.flush().await?;
            loop {
                let raw = read_raw_pg_frame(&mut transport, &mut read_buf).await?;
                match raw.tag {
                    b'W' | b'H' => break 'start,
                    b'N' | b'S' => continue,
                    // Backend teardown can lag the previous reader dropping its
                    // socket. Only retry object_in_use, within the handover timeout.
                    b'E' if replacing && raw.payload.split(|b| *b == 0).any(|v| v == b"C55006") => {
                        while read_raw_pg_frame(&mut transport, &mut read_buf).await?.tag != b'Z' {}
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue 'start;
                    }
                    b'E' => return Err(parse_pg_error_payload(&raw.payload)),
                    other => {
                        return Err(ReplicatorError::protocol(format!(
                        "expected CopyBothResponse ('W') after START_REPLICATION, got 0x{other:02x}"
                    )))
                    }
                }
            }
        }

        let (reader, writer) = tokio::io::split(transport);
        Ok((
            Self {
                reader,
                read_buf,
                copy_done: false,
            },
            Arc::new(Mutex::new(writer)),
        ))
    }
}

#[async_trait]
impl FrameStream for LivePgReplicationStream {
    async fn next_frame(&mut self) -> Result<Option<Bytes>> {
        if self.copy_done {
            return Ok(None);
        }
        loop {
            while let Some(msg) = parse_pg_msg_with_copy_both(&mut self.read_buf)? {
                match msg {
                    RawOrParsedPgMsg::Parsed(backend::Message::CopyData(body)) => {
                        return Ok(Some(body.into_bytes()));
                    }
                    RawOrParsedPgMsg::Parsed(backend::Message::CopyDone) => {
                        self.copy_done = true;
                        return Ok(None);
                    }
                    RawOrParsedPgMsg::Parsed(backend::Message::ErrorResponse(err)) => {
                        return Err(pg_error_from_body(&err));
                    }
                    RawOrParsedPgMsg::Parsed(backend::Message::NoticeResponse(_))
                    | RawOrParsedPgMsg::Parsed(backend::Message::ParameterStatus(_))
                    | RawOrParsedPgMsg::Parsed(backend::Message::CommandComplete(_)) => continue,
                    RawOrParsedPgMsg::Parsed(backend::Message::ReadyForQuery(_)) => {
                        self.copy_done = true;
                        return Ok(None);
                    }
                    RawOrParsedPgMsg::Parsed(_) | RawOrParsedPgMsg::CopyBothResponse => continue,
                }
            }

            let n = self
                .reader
                .read_buf(&mut self.read_buf)
                .await
                .map_err(ReplicatorError::from)?;
            if n == 0 {
                return Ok(None);
            }
        }
    }
}

pub(crate) fn build_native_tls_connector(
    tls: &TlsConfig,
) -> Result<tokio_native_tls::TlsConnector> {
    let mut builder = native_tls::TlsConnector::builder();
    if tls.danger_accept_invalid_certs {
        builder.danger_accept_invalid_certs(true);
        builder.danger_accept_invalid_hostnames(true);
    }
    if let Some(ca_path) = &tls.ca_cert_path {
        let pem = std::fs::read(ca_path).map_err(|e| {
            ReplicatorError::config(format!(
                "failed to read TLS CA cert '{}': {e}",
                ca_path.display()
            ))
        })?;
        let cert = native_tls::Certificate::from_pem(&pem)
            .or_else(|_| native_tls::Certificate::from_der(&pem))
            .map_err(|e| ReplicatorError::config(format!("invalid TLS CA certificate: {e}")))?;
        builder.add_root_certificate(cert);
    }
    let connector = builder
        .build()
        .map_err(|e| ReplicatorError::config(format!("failed to build TLS connector: {e}")))?;
    Ok(tokio_native_tls::TlsConnector::from(connector))
}

struct RawPgFrame {
    tag: u8,
    payload: Bytes,
}

enum RawOrParsedPgMsg {
    Parsed(backend::Message),
    CopyBothResponse,
}

fn parse_pg_msg_with_copy_both(buf: &mut BytesMut) -> Result<Option<RawOrParsedPgMsg>> {
    if buf.len() < 5 {
        return Ok(None);
    }
    if buf[0] == b'W' {
        let len = i32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]);
        if len < 4 {
            return Err(ReplicatorError::protocol("invalid CopyBothResponse length"));
        }
        let total = len as usize + 1;
        if buf.len() < total {
            return Ok(None);
        }
        let _ = buf.split_to(total);
        return Ok(Some(RawOrParsedPgMsg::CopyBothResponse));
    }
    match backend::Message::parse(buf) {
        Ok(Some(m)) => Ok(Some(RawOrParsedPgMsg::Parsed(m))),
        Ok(None) => Ok(None),
        Err(e) => Err(ReplicatorError::protocol(format!(
            "PG wire decode error: {e}"
        ))),
    }
}

async fn read_raw_pg_frame(
    transport: &mut PgTransport,
    read_buf: &mut BytesMut,
) -> Result<RawPgFrame> {
    loop {
        if read_buf.len() >= 5 {
            let tag = read_buf[0];
            let len = i32::from_be_bytes([read_buf[1], read_buf[2], read_buf[3], read_buf[4]]);
            if len < 4 {
                return Err(ReplicatorError::protocol("invalid PG frame length"));
            }
            let total = len as usize + 1;
            if read_buf.len() >= total {
                let frame = read_buf.split_to(total).freeze();
                return Ok(RawPgFrame {
                    tag,
                    payload: frame.slice(5..),
                });
            }
        }
        let n = transport
            .read_buf(read_buf)
            .await
            .map_err(ReplicatorError::from)?;
        if n == 0 {
            return Err(ReplicatorError::transient(
                "PostgreSQL connection closed unexpectedly during handshake",
            ));
        }
    }
}

async fn read_pg_backend_message(
    transport: &mut PgTransport,
    read_buf: &mut BytesMut,
) -> Result<backend::Message> {
    loop {
        match backend::Message::parse(read_buf) {
            Ok(Some(msg)) => return Ok(msg),
            Ok(None) => {
                let n = transport
                    .read_buf(read_buf)
                    .await
                    .map_err(ReplicatorError::from)?;
                if n == 0 {
                    return Err(ReplicatorError::transient(
                        "PostgreSQL connection closed unexpectedly",
                    ));
                }
            }
            Err(e) => {
                return Err(ReplicatorError::protocol(format!(
                    "PG backend message parse error: {e}"
                )));
            }
        }
    }
}

async fn pg_startup_and_auth(
    transport: &mut PgTransport,
    read_buf: &mut BytesMut,
    user: &str,
    dbname: &str,
    password: &[u8],
) -> Result<()> {
    let mut out = BytesMut::new();
    frontend::startup_message(
        [
            ("user", user),
            ("database", dbname),
            ("replication", "database"),
        ],
        &mut out,
    )
    .map_err(|e| ReplicatorError::protocol(format!("PG startup encode error: {e}")))?;
    transport
        .write_all(&out)
        .await
        .map_err(ReplicatorError::from)?;
    transport.flush().await.map_err(ReplicatorError::from)?;

    let mut scram: Option<ScramSha256> = None;

    loop {
        match read_pg_backend_message(transport, read_buf).await? {
            backend::Message::AuthenticationOk => {}
            backend::Message::AuthenticationCleartextPassword => {
                out.clear();
                frontend::password_message(password, &mut out)
                    .map_err(|e| ReplicatorError::protocol(e.to_string()))?;
                transport
                    .write_all(&out)
                    .await
                    .map_err(ReplicatorError::from)?;
                transport.flush().await.map_err(ReplicatorError::from)?;
            }
            backend::Message::AuthenticationMd5Password(body) => {
                let hashed = md5_hash(user.as_bytes(), password, body.salt());
                out.clear();
                frontend::password_message(hashed.as_bytes(), &mut out)
                    .map_err(|e| ReplicatorError::protocol(e.to_string()))?;
                transport
                    .write_all(&out)
                    .await
                    .map_err(ReplicatorError::from)?;
                transport.flush().await.map_err(ReplicatorError::from)?;
            }
            backend::Message::AuthenticationSasl(body) => {
                let mut mechs = body.mechanisms();
                let mut has_scram = false;
                while let Some(m) = mechs
                    .next()
                    .map_err(|e| ReplicatorError::protocol(format!("SASL mech parse: {e}")))?
                {
                    if m == SCRAM_SHA_256 {
                        has_scram = true;
                        break;
                    }
                }
                if !has_scram {
                    return Err(ReplicatorError::fatal(
                        "PostgreSQL server offered SASL without SCRAM-SHA-256",
                    ));
                }
                let s = ScramSha256::new(password, ChannelBinding::unsupported());
                out.clear();
                frontend::sasl_initial_response(SCRAM_SHA_256, s.message(), &mut out)
                    .map_err(|e| ReplicatorError::protocol(e.to_string()))?;
                scram = Some(s);
                transport
                    .write_all(&out)
                    .await
                    .map_err(ReplicatorError::from)?;
                transport.flush().await.map_err(ReplicatorError::from)?;
            }
            backend::Message::AuthenticationSaslContinue(body) => {
                let s = scram.as_mut().ok_or_else(|| {
                    ReplicatorError::protocol("unexpected AuthenticationSaslContinue")
                })?;
                s.update(body.data())
                    .map_err(|e| ReplicatorError::fatal(format!("SCRAM update failed: {e}")))?;
                out.clear();
                frontend::sasl_response(s.message(), &mut out)
                    .map_err(|e| ReplicatorError::protocol(e.to_string()))?;
                transport
                    .write_all(&out)
                    .await
                    .map_err(ReplicatorError::from)?;
                transport.flush().await.map_err(ReplicatorError::from)?;
            }
            backend::Message::AuthenticationSaslFinal(body) => {
                let s = scram.as_mut().ok_or_else(|| {
                    ReplicatorError::protocol("unexpected AuthenticationSaslFinal")
                })?;
                s.finish(body.data()).map_err(|e| {
                    ReplicatorError::fatal(format!("SCRAM verification failed: {e}"))
                })?;
            }
            backend::Message::ParameterStatus(_)
            | backend::Message::BackendKeyData(_)
            | backend::Message::NoticeResponse(_) => {}
            backend::Message::ReadyForQuery(_) => return Ok(()),
            backend::Message::ErrorResponse(err) => return Err(pg_error_from_body(&err)),
            _ => {}
        }
    }
}

async fn pg_identify_system(transport: &mut PgTransport, read_buf: &mut BytesMut) -> Result<u64> {
    let mut out = BytesMut::new();
    frontend::query("IDENTIFY_SYSTEM", &mut out)
        .map_err(|e| ReplicatorError::protocol(e.to_string()))?;
    transport
        .write_all(&out)
        .await
        .map_err(ReplicatorError::from)?;
    transport.flush().await.map_err(ReplicatorError::from)?;

    let mut id = None;
    loop {
        match read_pg_backend_message(transport, read_buf).await? {
            backend::Message::DataRow(row) => {
                // IDENTIFY_SYSTEM returns systemid in its first field.
                if let Some(Some(range)) = row.ranges().next()? {
                    id = std::str::from_utf8(&row.buffer()[range])
                        .ok()
                        .and_then(|s| s.parse().ok());
                }
            }
            backend::Message::ReadyForQuery(_) => {
                return id.ok_or_else(|| {
                    ReplicatorError::protocol("missing PostgreSQL system identifier")
                });
            }
            backend::Message::ErrorResponse(err) => return Err(pg_error_from_body(&err)),
            _ => {}
        }
    }
}

async fn pg_create_slot_if_missing(
    transport: &mut PgTransport,
    read_buf: &mut BytesMut,
    slot_name: &str,
    plugin: &str,
) -> Result<()> {
    let sql = format!(
        "CREATE_REPLICATION_SLOT {} LOGICAL {}",
        quote_pg_ident_str(slot_name),
        plugin
    );
    let mut out = BytesMut::new();
    frontend::query(&sql, &mut out).map_err(|e| ReplicatorError::protocol(e.to_string()))?;
    transport
        .write_all(&out)
        .await
        .map_err(ReplicatorError::from)?;
    transport.flush().await.map_err(ReplicatorError::from)?;

    let mut pending_err: Option<ReplicatorError> = None;
    loop {
        match read_pg_backend_message(transport, read_buf).await? {
            backend::Message::ReadyForQuery(_) => {
                return match pending_err {
                    Some(e) => Err(e),
                    None => Ok(()),
                };
            }
            backend::Message::ErrorResponse(err) => {
                let (code, msg) = extract_pg_error_code_and_msg(&err);
                if code.as_deref() == Some("42710") {
                    debug!("PostgreSQL replication slot '{slot_name}' already exists");
                } else {
                    pending_err = Some(ReplicatorError::fatal(format!(
                        "PostgreSQL CREATE_REPLICATION_SLOT failed ({}): {msg}",
                        code.unwrap_or_default()
                    )));
                }
            }
            _ => {}
        }
    }
}

fn quote_pg_ident_str(ident: &str) -> String {
    replicator_core::quote_pg_ident(ident)
}

fn extract_pg_error_code_and_msg(body: &backend::ErrorResponseBody) -> (Option<String>, String) {
    let mut code = None;
    let mut msg = String::new();
    let mut fields = body.fields();
    while let Ok(Some(f)) = fields.next() {
        let val = String::from_utf8_lossy(f.value_bytes()).to_string();
        match f.type_() {
            b'C' => code = Some(val),
            b'M' => msg = val,
            _ => {}
        }
    }
    (code, msg)
}

fn pg_error_from_body(body: &backend::ErrorResponseBody) -> ReplicatorError {
    let (code, msg) = extract_pg_error_code_and_msg(body);
    let kind = match code.as_deref() {
        Some("57P01" | "57P02" | "57P03" | "08000" | "08003" | "08006" | "40001" | "40P01") => {
            ErrorKind::Transient
        }
        _ => ErrorKind::Fatal,
    };
    ReplicatorError::new(
        kind,
        format!("PostgreSQL error ({}): {msg}", code.unwrap_or_default()),
    )
}

fn parse_pg_error_payload(payload: &[u8]) -> ReplicatorError {
    let mut msg = String::new();
    let mut code = String::new();
    let mut i = 0;
    while i < payload.len() {
        let t = payload[i];
        i += 1;
        if t == 0 {
            break;
        }
        if let Some(end) = payload[i..].iter().position(|&b| b == 0) {
            let val = String::from_utf8_lossy(&payload[i..i + end]).to_string();
            match t {
                b'C' => code = val,
                b'M' => msg = val,
                _ => {}
            }
            i += end + 1;
        } else {
            break;
        }
    }
    ReplicatorError::fatal(format!("PostgreSQL error ({code}): {msg}"))
}
