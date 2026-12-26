use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use native_tls::{Certificate, TlsConnector as NativeTlsConnector};
use replicator_core::{
    CdcEvent, CdcSourceReader, CouchbaseSourceConfig, EngineKind, NoopAckHandle, ReplicatorError,
    Result, SchemaMapper, SourcePosition, SourceStream, TlsConfig, VBucketCursor,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, Mutex};
use tokio_native_tls::{TlsConnector, TlsStream};
use tokio_util::sync::CancellationToken;

use super::dcp::{
    build_dcp_buffer_ack_packet, build_dcp_control_packet, build_dcp_get_failover_log_packet,
    build_dcp_noop_response, build_dcp_open_connection_packet, build_dcp_stream_req_packet,
    build_get_cluster_config_packet, build_hello_packet, build_sasl_list_mechs_packet,
    build_sasl_plain_auth_packet, build_select_bucket_packet, DcpAction, DcpHeader, DcpOpcode,
    DcpPacketStream, DcpRawPacket, DcpStreamDecoder, VBucketMap, HELLO_FEATURE_COLLECTIONS,
    HELLO_FEATURE_DATATYPE, HELLO_FEATURE_DUPLEX, HELLO_FEATURE_JSON, HELLO_FEATURE_SELECT_BUCKET,
    HELLO_FEATURE_SNAPPY, HELLO_FEATURE_XATTR, HELLO_FEATURE_XERROR, MAGIC_RESPONSE, STATUS_OK,
};

mod snapshot;

/// Native Couchbase DCP CDC source reader.
///
/// Supports both live Couchbase KV/DCP binary protocol connections (multi-node vBucket routing,
/// `NOT_MY_VBUCKET` config refresh, `DCP_ROLLBACK` failover recovery, Snappy + XATTR + LEB128
/// collection IDs) and deterministic `DcpPacketStream` harnesses sharing `DcpStreamDecoder`.
pub struct CouchbaseDcpSource {
    config: CouchbaseSourceConfig,
    mapper: Arc<SchemaMapper>,
    injected_stream: Mutex<Option<Box<dyn DcpPacketStream>>>,
}

impl CouchbaseDcpSource {
    pub fn from_live(config: CouchbaseSourceConfig, mapper: Arc<SchemaMapper>) -> Self {
        Self {
            config,
            mapper,
            injected_stream: Mutex::new(None),
        }
    }

    pub fn from_packet_stream(
        config: CouchbaseSourceConfig,
        stream: Box<dyn DcpPacketStream>,
        mapper: Arc<SchemaMapper>,
    ) -> Self {
        Self {
            config,
            mapper,
            injected_stream: Mutex::new(Some(stream)),
        }
    }
}

#[async_trait]
impl CdcSourceReader for CouchbaseDcpSource {
    fn snapshot_identity(&self) -> Result<String> {
        let cfg = &self.config;
        Ok(serde_json::to_string(&(
            "couchbase",
            &cfg.hosts,
            &cfg.bucket,
            &cfg.username,
            &cfg.scope,
            &cfg.collections,
            cfg.enable_collections,
        ))?)
    }

    fn engine(&self) -> EngineKind {
        EngineKind::Couchbase
    }

    async fn open_snapshot(
        &mut self,
        _mode: replicator_core::SnapshotMode,
        _mappings: &[replicator_core::TableMappingConfig],
        capacity: usize,
        cancel: CancellationToken,
    ) -> Result<Option<(SourceStream, Option<SourcePosition>)>> {
        if self.injected_stream.lock().await.is_some() {
            return Ok(None);
        }
        snapshot::open(self.config.clone(), capacity, cancel)
            .await
            .map(Some)
    }

    async fn start(
        &mut self,
        resume_from: Option<SourcePosition>,
        channel_capacity: usize,
        cancel: CancellationToken,
    ) -> Result<SourceStream> {
        let initial_cursors = match &resume_from {
            Some(SourcePosition::CouchbaseDcp { vbuckets }) => vbuckets.clone(),
            Some(other) => {
                return Err(ReplicatorError::fatal(format!(
                    "CouchbaseDcpSource expected CouchbaseDcp checkpoint, got {}",
                    other.engine()
                )));
            }
            None => BTreeMap::new(),
        };

        let (tx, rx) = mpsc::channel::<Result<CdcEvent>>(channel_capacity.max(1));
        let _mapper = Arc::clone(&self.mapper);

        if let Some(mut stream) = self.injected_stream.lock().await.take() {
            let cfg = self.config.clone();
            tokio::spawn(async move {
                let mut decoder = DcpStreamDecoder::new(
                    &cfg.bucket,
                    cfg.scope.clone(),
                    cfg.collections.first().cloned(),
                    cfg.enable_collections,
                    initial_cursors,
                );
                let mut next_seq: u64 = 1;

                loop {
                    let pkt = tokio::select! {
                        _ = cancel.cancelled() => break,
                        res = stream.next_packet() => res,
                    };

                    match pkt {
                        Ok(Some(packet)) => match decoder.decode_packet(&packet) {
                            Ok(DcpAction::Event(mut ev)) => {
                                if !event_passes_resume_and_filter(&decoder, &cfg, &ev) {
                                    continue;
                                }
                                ev.seq_in_stream = next_seq;
                                next_seq = next_seq.saturating_add(1);
                                ev.approx_bytes = ev.compute_approx_bytes();

                                tokio::select! {
                                    _ = cancel.cancelled() => return,
                                    send_res = tx.send(Ok(ev)) => {
                                        if send_res.is_err() {
                                            return;
                                        }
                                    }
                                }
                            }
                            Ok(_) => {}
                            Err(err) => {
                                let _ = tx.send(Err(err)).await;
                                break;
                            }
                        },
                        Ok(None) => break,
                        Err(err) => {
                            let _ = tx.send(Err(err)).await;
                            break;
                        }
                    }
                }
            });

            return Ok(SourceStream {
                events: rx,
                ack: Arc::new(NoopAckHandle),
            });
        }

        // Live Couchbase DCP multi-node bootstrap
        let cfg = self.config.clone();
        let vb_map = topology(&cfg).await?;
        let seq_counter = Arc::new(AtomicU64::new(1));
        for node_idx in 0..vb_map.server_list.len() {
            let vbuckets = vb_map.vbuckets_for_node(node_idx);
            if vbuckets.is_empty() {
                continue;
            }
            let Some(endpoint) = vb_map.node_endpoint(node_idx, cfg.tls.enabled) else {
                continue;
            };
            let endpoint = endpoint.to_string();
            let node_cfg = cfg.clone();
            let node_tx = tx.clone();
            let node_cancel = cancel.clone();
            let node_cursors = initial_cursors.clone();
            let node_seq = Arc::clone(&seq_counter);

            tokio::spawn(async move {
                if let Err(err) = run_node_dcp_loop(
                    &endpoint,
                    vbuckets,
                    node_cfg,
                    node_cursors,
                    node_seq,
                    node_tx.clone(),
                    node_cancel,
                )
                .await
                {
                    let _ = node_tx.send(Err(err)).await;
                }
            });
        }

        Ok(SourceStream {
            events: rx,
            ack: Arc::new(NoopAckHandle),
        })
    }
}

#[async_trait]
trait DcpPacketIo: Send {
    async fn write_packet(&mut self, packet: &DcpRawPacket) -> Result<()>;
    async fn read_packet(&mut self) -> Result<DcpRawPacket>;
}

struct NodeLoopCtx<'a> {
    endpoint: &'a str,
    cfg: &'a CouchbaseSourceConfig,
    seq_counter: &'a AtomicU64,
    tx: &'a mpsc::Sender<Result<CdcEvent>>,
    cancel: &'a CancellationToken,
    ack_threshold: u32,
}

async fn topology(cfg: &CouchbaseSourceConfig) -> Result<VBucketMap> {
    cfg.validate()?;
    let default_port = if cfg.tls.enabled { 11207 } else { 11210 };
    let bootstrap_endpoint = normalize_endpoint(&cfg.hosts[0], default_port);

    let mut bootstrap = DcpTransport::connect(&bootstrap_endpoint, &cfg.tls).await?;
    let mut opaque_counter = 1u32;
    bootstrap_handshake(&mut bootstrap, cfg, &mut opaque_counter).await?;

    let cluster_config_pkt = build_get_cluster_config_packet(next_opaque(&mut opaque_counter))?;
    bootstrap.write_packet(&cluster_config_pkt).await?;
    let config_resp = bootstrap.read_packet().await?;
    if config_resp.header.vbucket_or_status != STATUS_OK {
        return Err(ReplicatorError::protocol(format!(
            "GET_CLUSTER_CONFIG failed with status 0x{:04x}",
            config_resp.header.vbucket_or_status
        )));
    }
    let host = bootstrap_endpoint
        .rsplit_once(':')
        .map_or(bootstrap_endpoint.as_str(), |(h, _)| h);
    let config = std::str::from_utf8(config_resp.value()?)
        .map_err(|_| ReplicatorError::protocol("invalid cluster configuration encoding"))?;
    let vb_map = VBucketMap::from_cluster_config_json(config.replace("$HOST", host).as_bytes())?;
    drop(bootstrap);

    Ok(vb_map)
}

async fn open_dcp(endpoint: &str, cfg: &CouchbaseSourceConfig) -> Result<(DcpTransport, u32)> {
    let mut conn = DcpTransport::connect(endpoint, &cfg.tls).await?;
    let mut opaque_counter = 1u32;
    bootstrap_handshake(&mut conn, cfg, &mut opaque_counter).await?;

    let dcp_name = cfg
        .dcp_connection_name
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("rust-db-replicator");
    // Producer flag (0x01) + Include XATTR (0x04)
    let open_flags = 0x01 | 0x04;
    let open_pkt = build_dcp_open_connection_packet(
        next_opaque(&mut opaque_counter),
        dcp_name,
        open_flags,
        &[],
    )?;
    conn.write_packet(&open_pkt).await?;
    let open_resp = conn.read_packet().await?;
    if open_resp.header.vbucket_or_status != STATUS_OK {
        return Err(ReplicatorError::protocol(format!(
            "DCP_OPEN_CONNECTION failed with status 0x{:04x}",
            open_resp.header.vbucket_or_status
        )));
    }

    let buf_size_str = cfg.buffer_ack_bytes.max(65536).to_string();
    let controls = [
        ("enable_noop", "true"),
        ("set_noop_interval", "20"),
        ("connection_buffer_size", buf_size_str.as_str()),
    ];
    for (k, v) in controls {
        let ctrl_pkt = build_dcp_control_packet(next_opaque(&mut opaque_counter), k, v)?;
        conn.write_packet(&ctrl_pkt).await?;
        let ctrl_resp = conn.read_packet().await?;
        if ctrl_resp.header.vbucket_or_status != STATUS_OK {
            tracing::debug!(
                key = k,
                status = ctrl_resp.header.vbucket_or_status,
                "DCP_CONTROL non-OK status"
            );
        }
    }

    Ok((conn, opaque_counter))
}

async fn run_node_dcp_loop(
    endpoint: &str,
    vbuckets: Vec<u16>,
    cfg: CouchbaseSourceConfig,
    initial_cursors: BTreeMap<u16, VBucketCursor>,
    seq_counter: Arc<AtomicU64>,
    tx: mpsc::Sender<Result<CdcEvent>>,
    cancel: CancellationToken,
) -> Result<()> {
    let (mut conn, mut opaque_counter) = open_dcp(endpoint, &cfg).await?;
    let mut decoder = DcpStreamDecoder::new(
        &cfg.bucket,
        cfg.scope.clone(),
        cfg.collections.first().cloned(),
        cfg.enable_collections,
        initial_cursors,
    );

    let ack_threshold = (cfg.buffer_ack_bytes / 2).max(16 * 1024);
    let mut unacked_bytes: u32 = 0;
    let mut pending_rollbacks: VecDeque<(u16, u64)> = VecDeque::new();
    let ctx = NodeLoopCtx {
        endpoint,
        cfg: &cfg,
        seq_counter: &seq_counter,
        tx: &tx,
        cancel: &cancel,
        ack_threshold,
    };

    // Phase 1: Fetch all missing vBucket failover logs BEFORE opening any DCP stream
    // so no DCP_STREAM_REQ traffic can interleave with initial failover log lookups.
    for &vb in &vbuckets {
        let needs_uuid = decoder.cursor_mut(vb).vbucket_uuid == 0;
        if needs_uuid {
            let uuid = await_failover_log(
                &mut conn,
                &mut decoder,
                &mut opaque_counter,
                vb,
                &ctx,
                &mut unacked_bytes,
                &mut pending_rollbacks,
            )
            .await?;
            if let Some(u) = uuid {
                decoder.cursor_mut(vb).vbucket_uuid = u;
            }
        }
    }

    // Phase 2: Issue DCP_STREAM_REQ for all assigned vBuckets on this node.
    for &vb in &vbuckets {
        send_vbucket_stream_req(&mut conn, &mut decoder, &mut opaque_counter, vb).await?;
    }

    loop {
        while let Some((rb_vb, rollback_seqno)) = pending_rollbacks.pop_front() {
            recover_vbucket_rollback(
                &mut conn,
                &mut decoder,
                &mut opaque_counter,
                rb_vb,
                rollback_seqno,
                &ctx,
                &mut unacked_bytes,
                &mut pending_rollbacks,
            )
            .await?;
        }

        let packet = tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            res = conn.read_packet() => res?,
        };

        let keep_running = handle_incoming_packet(
            &mut conn,
            &mut decoder,
            &mut opaque_counter,
            &packet,
            &ctx,
            &mut unacked_bytes,
            &mut pending_rollbacks,
        )
        .await?;
        if !keep_running {
            return Ok(());
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn recover_vbucket_rollback<T: DcpPacketIo>(
    conn: &mut T,
    decoder: &mut DcpStreamDecoder,
    opaque_counter: &mut u32,
    vbucket: u16,
    rollback_seqno: u64,
    ctx: &NodeLoopCtx<'_>,
    unacked_bytes: &mut u32,
    pending_rollbacks: &mut VecDeque<(u16, u64)>,
) -> Result<()> {
    tracing::warn!(
        vbucket = vbucket,
        rollback_seqno = rollback_seqno,
        "DCP_ROLLBACK received; fetching failover log and re-opening stream"
    );
    let uuid = await_failover_log(
        conn,
        decoder,
        opaque_counter,
        vbucket,
        ctx,
        unacked_bytes,
        pending_rollbacks,
    )
    .await?;
    decoder.handle_rollback(vbucket, rollback_seqno, uuid);
    send_vbucket_stream_req(conn, decoder, opaque_counter, vbucket).await
}

/// Sends `DCP_GET_FAILOVER_LOG` for `vbucket` and reads packets until its matching response arrives,
/// dispatching any interleaved DCP stream events/noops/markers rather than dropping them.
async fn await_failover_log<T: DcpPacketIo>(
    conn: &mut T,
    decoder: &mut DcpStreamDecoder,
    opaque_counter: &mut u32,
    vbucket: u16,
    ctx: &NodeLoopCtx<'_>,
    unacked_bytes: &mut u32,
    pending_rollbacks: &mut VecDeque<(u16, u64)>,
) -> Result<Option<u64>> {
    let flog_opaque = next_opaque(opaque_counter);
    decoder.register_opaque_vbucket(flog_opaque, vbucket);
    let flog_req = build_dcp_get_failover_log_packet(flog_opaque, vbucket)?;
    conn.write_packet(&flog_req).await?;

    loop {
        let packet = tokio::select! {
            _ = ctx.cancel.cancelled() => {
                return Err(ReplicatorError::cancelled("cancelled while awaiting DCP failover log"));
            }
            res = conn.read_packet() => res?,
        };

        if packet.header.magic == MAGIC_RESPONSE
            && packet.header.opcode == DcpOpcode::DCP_GET_FAILOVER_LOG
            && packet.header.opaque == flog_opaque
        {
            if packet.header.vbucket_or_status != STATUS_OK {
                return Err(ReplicatorError::protocol(format!(
                    "DCP_GET_FAILOVER_LOG for vb {vbucket} failed with status 0x{:04x}",
                    packet.header.vbucket_or_status
                )));
            }
            if let DcpAction::FailoverLog { entries, .. } = decoder.decode_packet(&packet)? {
                return Ok(entries.first().map(|e| e.0));
            }
            return Ok(None);
        }

        let keep_running = handle_incoming_packet(
            conn,
            decoder,
            opaque_counter,
            &packet,
            ctx,
            unacked_bytes,
            pending_rollbacks,
        )
        .await?;
        if !keep_running {
            return Err(ReplicatorError::cancelled(
                "DCP channel closed while awaiting failover log",
            ));
        }
    }
}

async fn handle_incoming_packet<T: DcpPacketIo>(
    conn: &mut T,
    decoder: &mut DcpStreamDecoder,
    opaque_counter: &mut u32,
    packet: &DcpRawPacket,
    ctx: &NodeLoopCtx<'_>,
    unacked_bytes: &mut u32,
    pending_rollbacks: &mut VecDeque<(u16, u64)>,
) -> Result<bool> {
    if packet.header.magic == MAGIC_RESPONSE
        && packet.header.opcode == DcpOpcode::DCP_STREAM_REQ
        && !matches!(
            packet.header.vbucket_or_status,
            STATUS_OK | super::dcp::STATUS_NOT_MY_VBUCKET | super::dcp::STATUS_ROLLBACK
        )
    {
        return Err(ReplicatorError::checkpoint(format!(
            "DCP stream rejected, status {:#x}",
            packet.header.vbucket_or_status
        )));
    }
    let pkt_bytes = (DcpHeader::LEN + packet.body.len()) as u32;
    match decoder.decode_packet(packet)? {
        DcpAction::Event(mut ev) => {
            *unacked_bytes = unacked_bytes.saturating_add(pkt_bytes);
            if event_passes_resume_and_filter(decoder, ctx.cfg, &ev) {
                ev.seq_in_stream = ctx.seq_counter.fetch_add(1, Ordering::Relaxed);
                ev.approx_bytes = ev.compute_approx_bytes();
                tokio::select! {
                    _ = ctx.cancel.cancelled() => return Ok(false),
                    send_res = ctx.tx.send(Ok(ev)) => {
                        if send_res.is_err() {
                            return Ok(false);
                        }
                    }
                }
            }
        }
        DcpAction::Noop { opaque } => {
            let resp = build_dcp_noop_response(opaque)?;
            conn.write_packet(&resp).await?;
        }
        DcpAction::SnapshotMarker { .. } => {
            *unacked_bytes = unacked_bytes.saturating_add(pkt_bytes);
        }
        DcpAction::Rollback {
            vbucket,
            rollback_seqno,
        } => {
            pending_rollbacks.push_back((vbucket, rollback_seqno));
        }
        DcpAction::NotMyVBucket { vbucket } => {
            tracing::warn!(
                vbucket = vbucket,
                endpoint = ctx.endpoint,
                "NOT_MY_VBUCKET received; refreshing cluster config"
            );
            let cfg_pkt = build_get_cluster_config_packet(next_opaque(opaque_counter))?;
            conn.write_packet(&cfg_pkt).await?;
            let _ = conn.read_packet().await?;
            return Err(ReplicatorError::transient(format!(
                "vbucket {vbucket} moved from node {}; topology refresh required",
                ctx.endpoint
            )));
        }
        DcpAction::StreamEnd { vbucket, flags } => {
            return Err(ReplicatorError::transient(format!(
                "DCP stream ended for vBucket {vbucket} (flags {flags})"
            )))
        }
        DcpAction::FailoverLog { .. } | DcpAction::Ignored => {}
    }

    if *unacked_bytes >= ctx.ack_threshold {
        let ack_pkt = build_dcp_buffer_ack_packet(next_opaque(opaque_counter), *unacked_bytes)?;
        conn.write_packet(&ack_pkt).await?;
        *unacked_bytes = 0;
    }

    Ok(true)
}

async fn send_vbucket_stream_req<T: DcpPacketIo>(
    conn: &mut T,
    decoder: &mut DcpStreamDecoder,
    opaque_counter: &mut u32,
    vbucket: u16,
) -> Result<()> {
    let cur = decoder.cursor_mut(vbucket).clone();
    let stream_opaque = next_opaque(opaque_counter);
    decoder.register_opaque_vbucket(stream_opaque, vbucket);
    let stream_req = build_dcp_stream_req_packet(
        stream_opaque,
        vbucket,
        0,
        cur.seqno,
        u64::MAX,
        cur.vbucket_uuid,
        cur.snapshot_start,
        cur.snapshot_end,
    )?;
    conn.write_packet(&stream_req).await?;
    Ok(())
}

async fn bootstrap_handshake<T: DcpPacketIo>(
    conn: &mut T,
    cfg: &CouchbaseSourceConfig,
    opaque_counter: &mut u32,
) -> Result<()> {
    let mut features = vec![
        HELLO_FEATURE_DATATYPE,
        HELLO_FEATURE_XATTR,
        HELLO_FEATURE_XERROR,
        HELLO_FEATURE_SELECT_BUCKET,
        HELLO_FEATURE_JSON,
        HELLO_FEATURE_DUPLEX,
    ];
    if cfg.enable_compression {
        features.push(HELLO_FEATURE_SNAPPY);
    }
    if cfg.enable_collections {
        features.push(HELLO_FEATURE_COLLECTIONS);
    }

    let hello_pkt = build_hello_packet(
        next_opaque(opaque_counter),
        "rust-db-replicator/0.1",
        &features,
    )?;
    conn.write_packet(&hello_pkt).await?;
    let _hello_resp = conn.read_packet().await?;

    let mechs_pkt = build_sasl_list_mechs_packet(next_opaque(opaque_counter))?;
    conn.write_packet(&mechs_pkt).await?;
    let _mechs_resp = conn.read_packet().await?;

    let auth_pkt =
        build_sasl_plain_auth_packet(next_opaque(opaque_counter), &cfg.username, &cfg.password)?;
    conn.write_packet(&auth_pkt).await?;
    let auth_resp = conn.read_packet().await?;
    if auth_resp.header.vbucket_or_status != STATUS_OK {
        return Err(ReplicatorError::fatal(format!(
            "Couchbase DCP SASL PLAIN auth failed with status 0x{:04x}",
            auth_resp.header.vbucket_or_status
        )));
    }

    let select_pkt = build_select_bucket_packet(next_opaque(opaque_counter), &cfg.bucket)?;
    conn.write_packet(&select_pkt).await?;
    let select_resp = conn.read_packet().await?;
    if select_resp.header.vbucket_or_status != STATUS_OK {
        return Err(ReplicatorError::fatal(format!(
            "Couchbase SELECT_BUCKET '{}' failed with status 0x{:04x}",
            cfg.bucket, select_resp.header.vbucket_or_status
        )));
    }
    Ok(())
}

fn event_passes_resume_and_filter(
    decoder: &DcpStreamDecoder,
    cfg: &CouchbaseSourceConfig,
    ev: &CdcEvent,
) -> bool {
    if let SourcePosition::CouchbaseDcp { vbuckets } = &ev.position {
        for (&vb, cur) in vbuckets {
            if !decoder.should_emit_seqno(vb, cur.seqno) {
                return false;
            }
        }
    }
    cfg.collections.is_empty() || cfg.collections.iter().any(|c| c == &ev.entity.name)
}

fn next_opaque(counter: &mut u32) -> u32 {
    let val = *counter;
    *counter = counter.wrapping_add(1).max(1);
    val
}

fn normalize_endpoint(host: &str, default_port: u16) -> String {
    let trimmed = host.trim();
    if trimmed.contains(':') {
        trimmed.to_string()
    } else {
        format!("{trimmed}:{default_port}")
    }
}

enum DcpTransport {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl DcpTransport {
    async fn connect(endpoint: &str, tls: &TlsConfig) -> Result<Self> {
        let tcp = TcpStream::connect(endpoint).await.map_err(|e| {
            ReplicatorError::transient(format!("DCP TCP connect to '{endpoint}' failed: {e}"))
        })?;
        let _ = tcp.set_nodelay(true);

        if !tls.enabled {
            return Ok(Self::Plain(tcp));
        }

        let mut builder = NativeTlsConnector::builder();
        if tls.danger_accept_invalid_certs {
            builder.danger_accept_invalid_certs(true);
            builder.danger_accept_invalid_hostnames(true);
        }
        if let Some(ca_path) = &tls.ca_cert_path {
            let pem = std::fs::read(ca_path).map_err(|e| {
                ReplicatorError::config(format!(
                    "failed to read Couchbase CA cert '{}': {e}",
                    ca_path.display()
                ))
            })?;
            let cert = Certificate::from_pem(&pem).map_err(|e| {
                ReplicatorError::config(format!("invalid PEM CA cert for Couchbase: {e}"))
            })?;
            builder.add_root_certificate(cert);
        }
        let native_connector = builder.build().map_err(|e| {
            ReplicatorError::config(format!("failed to build Couchbase TLS connector: {e}"))
        })?;
        let connector = TlsConnector::from(native_connector);
        let domain = endpoint
            .rsplit_once(':')
            .map(|(h, _)| h)
            .unwrap_or(endpoint);
        let tls_stream = connector.connect(domain, tcp).await.map_err(|e| {
            ReplicatorError::transient(format!("DCP TLS handshake to '{endpoint}' failed: {e}"))
        })?;
        Ok(Self::Tls(Box::new(tls_stream)))
    }
}

#[async_trait]
impl DcpPacketIo for DcpTransport {
    async fn write_packet(&mut self, packet: &DcpRawPacket) -> Result<()> {
        let bytes = packet.encode();
        match self {
            Self::Plain(s) => {
                s.write_all(&bytes).await?;
                s.flush().await?;
            }
            Self::Tls(s) => {
                s.write_all(&bytes).await?;
                s.flush().await?;
            }
        }
        Ok(())
    }

    async fn read_packet(&mut self) -> Result<DcpRawPacket> {
        let mut hdr_buf = [0u8; DcpHeader::LEN];
        match self {
            Self::Plain(s) => {
                s.read_exact(&mut hdr_buf).await?;
            }
            Self::Tls(s) => {
                s.read_exact(&mut hdr_buf).await?;
            }
        }
        let header = DcpHeader::decode(&hdr_buf)?;
        let mut body = vec![0u8; header.body_len as usize];
        if !body.is_empty() {
            match self {
                Self::Plain(s) => {
                    s.read_exact(&mut body).await?;
                }
                Self::Tls(s) => {
                    s.read_exact(&mut body).await?;
                }
            }
        }
        let pkt = DcpRawPacket { header, body };
        pkt.validate_lengths()?;
        Ok(pkt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::couchbase::dcp::{DATATYPE_JSON, DATATYPE_RAW, MAGIC_REQUEST};

    struct MockPacketIo {
        inbound: VecDeque<DcpRawPacket>,
        outbound: Vec<DcpRawPacket>,
    }

    #[async_trait]
    impl DcpPacketIo for MockPacketIo {
        async fn write_packet(&mut self, packet: &DcpRawPacket) -> Result<()> {
            self.outbound.push(packet.clone());
            Ok(())
        }

        async fn read_packet(&mut self) -> Result<DcpRawPacket> {
            self.inbound
                .pop_front()
                .ok_or_else(|| ReplicatorError::transient("mock stream exhausted"))
        }
    }

    fn make_mutation_packet(vbucket: u16, seqno: u64, key: &str, json_body: &[u8]) -> DcpRawPacket {
        let mut extras = [0u8; 30];
        extras[0..8].copy_from_slice(&seqno.to_be_bytes());
        extras[8..16].copy_from_slice(&1u64.to_be_bytes());
        DcpRawPacket::new(
            MAGIC_REQUEST,
            DcpOpcode::DCP_MUTATION,
            DATATYPE_JSON,
            vbucket,
            0,
            0,
            &extras,
            key.as_bytes(),
            json_body,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn await_failover_log_preserves_interleaved_events_and_noops() {
        let interleaved_event = make_mutation_packet(0, 10, "doc-1", br#"{"name":"Ada"}"#);
        let interleaved_noop = DcpRawPacket::new(
            MAGIC_REQUEST,
            DcpOpcode::DCP_NOOP,
            DATATYPE_RAW,
            0,
            99,
            0,
            &[],
            &[],
            &[],
        )
        .unwrap();

        let expected_uuid: u64 = 0x1122_3344_5566_7788;
        let mut flog_val = Vec::with_capacity(16);
        flog_val.extend_from_slice(&expected_uuid.to_be_bytes());
        flog_val.extend_from_slice(&5u64.to_be_bytes());
        let flog_resp = DcpRawPacket::new(
            MAGIC_RESPONSE,
            DcpOpcode::DCP_GET_FAILOVER_LOG,
            DATATYPE_RAW,
            STATUS_OK,
            42,
            0,
            &[],
            &[],
            &flog_val,
        )
        .unwrap();

        let mut io = MockPacketIo {
            inbound: VecDeque::from([interleaved_event, interleaved_noop, flog_resp]),
            outbound: Vec::new(),
        };
        let cfg = CouchbaseSourceConfig {
            hosts: vec!["127.0.0.1:11210".to_string()],
            bucket: "app".to_string(),
            username: "admin".to_string(),
            password: "pass".to_string(),
            scope: None,
            collections: vec![],
            enable_collections: false,
            enable_compression: false,
            dcp_connection_name: None,
            buffer_ack_bytes: 1024 * 1024,
            tls: TlsConfig::default(),
        };
        let mut decoder = DcpStreamDecoder::new("app", None, None, false, BTreeMap::new());
        let mut opaque_counter = 42u32;
        let seq_counter = AtomicU64::new(1);
        let (tx, mut rx) = mpsc::channel(16);
        let cancel = CancellationToken::new();
        let mut unacked_bytes = 0u32;
        let mut pending_rollbacks = VecDeque::new();
        let ctx = NodeLoopCtx {
            endpoint: "127.0.0.1:11210",
            cfg: &cfg,
            seq_counter: &seq_counter,
            tx: &tx,
            cancel: &cancel,
            ack_threshold: 1024 * 1024,
        };

        let uuid = await_failover_log(
            &mut io,
            &mut decoder,
            &mut opaque_counter,
            3,
            &ctx,
            &mut unacked_bytes,
            &mut pending_rollbacks,
        )
        .await
        .unwrap();

        assert_eq!(uuid, Some(expected_uuid));

        // Interleaved mutation on vb 0 MUST be forwarded rather than dropped
        let forwarded = rx.try_recv().unwrap().unwrap();
        assert_eq!(forwarded.key.to_canonical_doc_id(), "doc-1");

        // Outbound should contain both the DCP_GET_FAILOVER_LOG request and the NOOP response
        assert_eq!(io.outbound.len(), 2);
        assert_eq!(
            io.outbound[0].header.opcode,
            DcpOpcode::DCP_GET_FAILOVER_LOG
        );
        assert_eq!(io.outbound[1].header.opcode, DcpOpcode::DCP_NOOP);
        assert_eq!(io.outbound[1].header.magic, MAGIC_RESPONSE);
        assert_eq!(io.outbound[1].header.opaque, 99);
    }
}
