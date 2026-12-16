use super::*;

type Cursors = BTreeMap<u16, VBucketCursor>;

async fn bounds(endpoint: &str, cfg: &CouchbaseSourceConfig, vbs: &[u16]) -> Result<Cursors> {
    let mut conn = DcpTransport::connect(endpoint, &cfg.tls).await?;
    let mut opaque = 1;
    bootstrap_handshake(&mut conn, cfg, &mut opaque).await?;
    // Read UUID and visible high sequence number for the active vBuckets.
    let stat = DcpRawPacket::new(0x80, 0x10, 0, 0, opaque, 0, &[], b"vbucket-seqno", &[])?;
    conn.write_packet(&stat).await?;
    let mut fields = BTreeMap::new();
    loop {
        let row = conn.read_packet().await?;
        if row.header.vbucket_or_status != STATUS_OK || row.header.opaque != opaque {
            return Err(ReplicatorError::protocol(format!(
                "DCP vbucket-seqno unavailable on {endpoint}"
            )));
        }
        let key = row.key()?;
        if key.is_empty() {
            break;
        }
        let name = String::from_utf8_lossy(key);
        if let Ok(n) = String::from_utf8_lossy(row.value()?).parse::<u64>() {
            fields.insert(name.into_owned(), n);
        }
    }
    let mut out = Cursors::new();
    for &vb in vbs {
        let get = |key: &str| {
            fields
                .get(&format!("vb_{vb}:{key}"))
                .copied()
                .ok_or_else(|| ReplicatorError::protocol(format!("missing {key} for vBucket {vb}")))
        };
        let seqno = get("max_visible_seqno")?;
        let uuid = get("uuid")?;
        if uuid == 0 {
            return Err(ReplicatorError::checkpoint("missing active vBucket UUID"));
        }
        out.insert(
            vb,
            VBucketCursor {
                vbucket_uuid: uuid,
                seqno,
                snapshot_start: seqno,
                snapshot_end: seqno,
            },
        );
    }
    Ok(out)
}

fn stable(old: &Cursors, current: &Cursors) -> Result<()> {
    for (vb, cur) in old {
        if !current
            .get(vb)
            .is_some_and(|v| v.vbucket_uuid == cur.vbucket_uuid && v.seqno >= cur.seqno)
        {
            return Err(ReplicatorError::checkpoint(format!(
                "vBucket {vb} changed history during initial copy"
            )));
        }
    }
    Ok(())
}

async fn prepare(cfg: &CouchbaseSourceConfig) -> Result<(Vec<(String, Cursors)>, Cursors)> {
    let map = topology(cfg).await?;
    let mut nodes = Vec::new();
    let mut all = Cursors::new();
    for index in 0..map.server_list.len() {
        let vbs = map.vbuckets_for_node(index);
        if vbs.is_empty() {
            continue;
        }
        let endpoint = map
            .node_endpoint(index, cfg.tls.enabled)
            .ok_or_else(|| ReplicatorError::config("no active DCP endpoint"))?;
        let ends = bounds(endpoint, cfg, &vbs).await?;
        all.extend(ends.clone());
        nodes.push((endpoint.to_owned(), ends));
    }
    if all.is_empty() || all.len() != map.num_vbuckets() {
        return Err(ReplicatorError::checkpoint("incomplete active vBucket map"));
    }
    Ok((nodes, all))
}

async fn scan_node(
    endpoint: &str,
    cfg: &CouchbaseSourceConfig,
    ends: &Cursors,
    tx: &mpsc::Sender<Result<CdcEvent>>,
    seq: &mut u64,
) -> Result<()> {
    let (mut conn, mut opaque) = open_dcp(endpoint, cfg).await?;
    let mut decoder = DcpStreamDecoder::new(
        &cfg.bucket,
        cfg.scope.clone(),
        cfg.collections.first().cloned(),
        cfg.enable_collections,
        Cursors::new(),
    );
    let mut pending = std::collections::BTreeSet::new();
    for (&vb, cur) in ends {
        if cur.seqno == 0 {
            continue;
        }
        decoder.cursor_mut(vb).vbucket_uuid = cur.vbucket_uuid;
        let tag = next_opaque(&mut opaque);
        decoder.register_opaque_vbucket(tag, vb);
        conn.write_packet(&build_dcp_stream_req_packet(
            tag,
            vb,
            0,
            0,
            cur.seqno,
            cur.vbucket_uuid,
            0,
            0,
        )?)
        .await?;
        pending.insert(vb);
    }
    let mut bytes = 0u32;
    while !pending.is_empty() {
        let packet = conn.read_packet().await?;
        if packet.header.magic == MAGIC_RESPONSE {
            if packet.header.vbucket_or_status != STATUS_OK {
                return Err(ReplicatorError::checkpoint(format!(
                    "DCP initial stream rejected, status {:#x}",
                    packet.header.vbucket_or_status
                )));
            }
            continue;
        }
        let vb = packet.header.vbucket_or_status;
        if packet.header.opcode != DcpOpcode::DCP_NOOP {
            bytes = bytes.saturating_add((DcpHeader::LEN + packet.body.len()) as u32);
        }
        match decoder.decode_packet(&packet)? {
            DcpAction::Event(mut event) => {
                let cur = ends
                    .get(&vb)
                    .ok_or_else(|| ReplicatorError::protocol("unexpected initial vBucket"))?;
                // A server can extend the last DCP snapshot past our requested end.
                if decoder.cursor_mut(vb).seqno <= cur.seqno
                    && event_passes_resume_and_filter(&decoder, cfg, &event)
                {
                    *seq += 1;
                    event.seq_in_stream = *seq;
                    if tx.send(Ok(event)).await.is_err() {
                        return Ok(());
                    }
                }
            }
            DcpAction::StreamEnd { vbucket, flags } => {
                if flags != 0 || !pending.remove(&vbucket) {
                    return Err(ReplicatorError::checkpoint(format!(
                        "incomplete DCP stream for vBucket {vbucket} (flags {flags})"
                    )));
                }
            }
            DcpAction::Noop { opaque } => {
                conn.write_packet(&build_dcp_noop_response(opaque)?).await?
            }
            DcpAction::Rollback { .. } | DcpAction::NotMyVBucket { .. } => {
                return Err(ReplicatorError::checkpoint(
                    "vBucket moved or rolled back during initial copy",
                ))
            }
            _ => {}
        }
        if bytes >= cfg.buffer_ack_bytes.max(65536) / 2 {
            conn.write_packet(&build_dcp_buffer_ack_packet(
                next_opaque(&mut opaque),
                bytes,
            )?)
            .await?;
            bytes = 0;
        }
    }
    Ok(())
}

pub(super) async fn open(
    cfg: CouchbaseSourceConfig,
    capacity: usize,
    cancel: CancellationToken,
) -> Result<(SourceStream, Option<SourcePosition>)> {
    if cfg.scope.as_deref().is_some_and(|v| v != "_default")
        || cfg.collections.iter().any(|v| v != "_default")
    {
        return Err(ReplicatorError::config(
            "Couchbase initial copy currently requires the default scope and collection",
        ));
    }
    let (nodes, all) = tokio::select! {
        biased;
        _ = cancel.cancelled()=>return Err(ReplicatorError::cancelled("Couchbase initial copy cancelled")),
        result = prepare(&cfg)=>result?,
    };
    let (tx, rx) = mpsc::channel(capacity.max(1));
    let position = SourcePosition::CouchbaseDcp {
        vbuckets: all.clone(),
    };
    tokio::spawn(async move {
        let scan = async {
            let mut seq = 0;
            for (endpoint, ends) in nodes {
                scan_node(&endpoint, &cfg, &ends, &tx, &mut seq).await?;
            }
            let (_, current) = prepare(&cfg).await?;
            stable(&all, &current)
        };
        tokio::select! {
            _ = cancel.cancelled()=>(),
            _ = tx.closed()=>(),
            result = scan=>if let Err(e)=result {let _=tx.send(Err(e)).await;},
        }
    });
    Ok((
        SourceStream {
            events: rx,
            ack: Arc::new(NoopAckHandle),
        },
        Some(position),
    ))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failover_and_lost_buckets_abort_snapshot() {
        let old = Cursors::from([(
            0,
            VBucketCursor {
                vbucket_uuid: 11,
                seqno: 0,
                snapshot_start: 0,
                snapshot_end: 0,
            },
        )]);
        assert!(stable(&old, &old).is_ok());
        let mut changed = old.clone();
        changed.get_mut(&0).unwrap().vbucket_uuid = 42;
        assert!(stable(&old, &changed).is_err());
        assert!(stable(&old, &Cursors::new()).is_err());
        let mut advanced = old.clone();
        advanced.get_mut(&0).unwrap().seqno = 4;
        assert!(stable(&advanced, &old).is_err());
    }

    #[tokio::test]
    #[ignore = "requires a disposable orders bucket on the local defnex-test-cb33 container"]
    async fn couchbase_live_handoff() {
        let cfg = CouchbaseSourceConfig {
            hosts: vec!["127.0.0.1:11210".into()],
            bucket: "orders".into(),
            username: "Administrator".into(),
            password: std::env::var("DEFNEX_TEST_CB_PASSWORD").unwrap(),
            scope: None,
            collections: vec![],
            enable_collections: true,
            enable_compression: true,
            dcp_connection_name: Some("defnex-test-scan".into()),
            buffer_ack_bytes: 1048576,
            tls: Default::default(),
        };
        let mut empty = cfg.clone();
        empty.bucket = "empty_orders".into();
        let (mut stream, position) = open(empty, 1, CancellationToken::new()).await.unwrap();
        assert!(stream.events.recv().await.is_none());
        assert!(
            matches!(position,Some(SourcePosition::CouchbaseDcp{vbuckets}) if vbuckets.len()==1024)
        );
        let mut reader = CouchbaseDcpSource::from_live(
            cfg.clone(),
            Arc::new(SchemaMapper::new(
                EngineKind::Couchbase,
                EngineKind::MongoDb,
                vec![],
            )),
        );
        let token = CancellationToken::new();
        let (mut scan, boundary) = reader
            .open_snapshot(
                replicator_core::SnapshotMode::InitialAndCdc,
                &[],
                1,
                token.clone(),
            )
            .await
            .unwrap()
            .unwrap();
        let mut ids = vec![];
        while let Some(event) =
            tokio::time::timeout(std::time::Duration::from_secs(25), scan.events.recv())
                .await
                .unwrap()
        {
            ids.push(event.unwrap().key.to_canonical_doc_id());
        }
        assert!(ids.iter().any(|k| k == "laurel"), "{ids:?}");
        assert!(
            matches!(&boundary,Some(SourcePosition::CouchbaseDcp{vbuckets}) if vbuckets.len()==1024)
        );
        let append = || {
            let key = format!("next-{}", chrono::Utc::now().timestamp_micros());
            assert!(std::process::Command::new("docker")
                .args([
                    "exec",
                    "defnex-test-cb33",
                    "/opt/couchbase/bin/cbc",
                    "create",
                    "-U",
                    "couchbase://127.0.0.1/orders",
                    "-u",
                    "Administrator",
                    "-P",
                    &cfg.password,
                    "-V",
                    "{}",
                    &key
                ])
                .status()
                .unwrap()
                .success());
            key
        };
        let key = append();
        let mut cursor = boundary.unwrap();
        let mut live = reader
            .start(Some(cursor.clone()), 1, token.clone())
            .await
            .unwrap();
        let event = tokio::time::timeout(std::time::Duration::from_secs(20), live.events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(event.key.to_canonical_doc_id(), key);
        cursor.merge_watermark(&event.position).unwrap();
        let next_key = append();
        let expected = tokio::time::timeout(std::time::Duration::from_secs(20), live.events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(expected.key.to_canonical_doc_id(), next_key);
        token.cancel();
        drop(live);
        let restart = CancellationToken::new();
        let mut resumed = reader
            .start(Some(cursor.clone()), 1, restart.clone())
            .await
            .unwrap();
        let got = tokio::time::timeout(std::time::Duration::from_secs(20), resumed.events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!((&got.key, &got.op), (&expected.key, &expected.op));
        let mut uninterrupted = cursor.clone();
        uninterrupted.merge_watermark(&expected.position).unwrap();
        cursor.merge_watermark(&got.position).unwrap();
        assert_eq!(cursor, uninterrupted);
        restart.cancel();
        assert!(reader
            .open_snapshot(replicator_core::SnapshotMode::InitialAndCdc, &[], 1, token)
            .await
            .is_err());
    }
}
