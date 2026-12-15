use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use replicator_core::{
    CanonicalValue, CdcEvent, CdcSourceReader, ChangeOp, EngineKind, EntityRef, NoopAckHandle,
    RecordKey, ReplicatorError, Result, S3SourceConfig, S3TargetConfig, SchemaMapper,
    SourcePosition, SourceStream,
};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::s3::target::{json_to_canonical_map, S3TargetWriter};

/// Incremental S3 / S3-compatible object storage source reader.
pub struct S3SourceReader {
    config: S3SourceConfig,
    _mapper: Arc<SchemaMapper>,
}

impl S3SourceReader {
    pub fn from_live(config: S3SourceConfig, mapper: Arc<SchemaMapper>) -> Self {
        Self {
            config,
            _mapper: mapper,
        }
    }

    fn as_s3_client_config(&self) -> S3TargetConfig {
        S3TargetConfig {
            bucket: self.config.bucket.clone(),
            prefix: self.config.prefix.clone(),
            region: self.config.region.clone(),
            endpoint: self.config.endpoint.clone(),
            access_key_id: self.config.access_key_id.clone(),
            secret_access_key: self.config.secret_access_key.clone(),
            session_token: self.config.session_token.clone(),
            path_style: self.config.path_style,
            format: "jsonl".to_string(),
            tls: self.config.tls.clone(),
        }
    }
}

#[async_trait]
impl CdcSourceReader for S3SourceReader {
    fn engine(&self) -> EngineKind {
        EngineKind::S3
    }

    async fn start(
        &mut self,
        resume_from: Option<SourcePosition>,
        channel_capacity: usize,
        cancel: CancellationToken,
    ) -> Result<SourceStream> {
        self.read(resume_from, channel_capacity, cancel, false)
            .await
    }

    async fn start_snapshot(
        &mut self,
        _mappings: &[replicator_core::TableMappingConfig],
        capacity: usize,
        cancel: CancellationToken,
    ) -> Result<Option<SourceStream>> {
        self.read(None, capacity, cancel, true).await.map(Some)
    }
}

impl S3SourceReader {
    async fn read(
        &self,
        resume_from: Option<SourcePosition>,
        channel_capacity: usize,
        cancel: CancellationToken,
        initial: bool,
    ) -> Result<SourceStream> {
        self.config.validate()?;
        let s3 = S3TargetWriter::connect(self.as_s3_client_config()).await?;
        let (tx, rx) = mpsc::channel(channel_capacity.max(1));

        let bucket = self.config.bucket.clone();
        let prefix = self.config.prefix.clone();
        let (mut last_key, mut seq, mut partial) = match resume_from {
            Some(SourcePosition::S3Object {
                bucket: saved,
                last_key,
                last_seq,
                record_offset,
            }) if saved == bucket
                && last_key.starts_with(prefix.as_deref().unwrap_or("").trim()) =>
            {
                match record_offset {
                    Some(offset) => {
                        let base = last_seq.checked_sub(offset).ok_or_else(|| {
                            ReplicatorError::checkpoint("S3 row offset exceeds stream sequence")
                        })?;
                        (None, base, Some((last_key, offset)))
                    }
                    None => (Some(last_key), last_seq, None),
                }
            }
            Some(_) => {
                return Err(ReplicatorError::checkpoint(
                    "checkpoint does not match the configured S3 bucket and prefix",
                ))
            }
            None => (None, 0, None),
        };

        let poll_interval = Duration::from_millis(self.config.poll_interval_ms.max(50));
        let default_entity = self
            .config
            .target_entity
            .clone()
            .unwrap_or_else(|| "s3_objects".to_string());

        tokio::spawn(async move {
            loop {
                if cancel.is_cancelled() {
                    break;
                }

                // Reopen a partial object before listing keys strictly after it.
                let (keys, skip, more) = if let Some((key, offset)) = partial.take() {
                    (vec![key], offset, true)
                } else {
                    match s3.list_page(prefix.as_deref(), last_key.as_deref()).await {
                        Ok((keys, more)) => (keys, 0, more),
                        Err(err) => {
                            let _ = tx.send(Err(err)).await;
                            return;
                        }
                    }
                };
                let mut advanced = false;
                for key in keys {
                    if cancel.is_cancelled() || tx.is_closed() {
                        return;
                    }
                    if last_key.as_ref().is_some_and(|prev| &key <= prev) {
                        continue;
                    }
                    let events = s3.get_object(&key).await.and_then(|bytes| {
                        parse_s3_object_events(&bucket, &key, &default_entity, &bytes, &mut seq)
                    });
                    let events = match events {
                        Ok(events) if skip == 0 || skip < events.len() as u64 => events,
                        Ok(_) => {
                            let _ = tx.send(Err(ReplicatorError::checkpoint(format!(
                                "unfinished S3 object '{key}' no longer has rows after offset {skip}"
                            )))).await;
                            return;
                        }
                        Err(err) => {
                            let _ = tx.send(Err(err)).await;
                            return;
                        }
                    };
                    for ev in events.into_iter().skip(skip as usize) {
                        if tx.send(Ok(ev)).await.is_err() {
                            return;
                        }
                    }
                    last_key = Some(key);
                    advanced = true;
                }
                if more {
                    if !advanced {
                        let _ = tx
                            .send(Err(ReplicatorError::protocol("S3 listing did not advance")))
                            .await;
                        return;
                    }
                    continue;
                }
                if initial {
                    return;
                }

                tokio::select! {
                    _ = tx.closed() => break,
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(poll_interval) => {}
                }
            }
        });

        Ok(SourceStream {
            events: rx,
            ack: Arc::new(NoopAckHandle),
        })
    }
}

pub fn parse_s3_object_events(
    bucket: &str,
    key: &str,
    default_entity: &str,
    bytes: &[u8],
    seq: &mut u64,
) -> Result<Vec<CdcEvent>> {
    if bytes.starts_with(b"PAR1") || key.ends_with(".parquet") {
        return crate::s3::parquet_codec::decode_parquet_to_events(
            bucket,
            key,
            default_entity,
            bytes,
            seq,
        );
    }
    let text = std::str::from_utf8(bytes)
        .map_err(|e| ReplicatorError::protocol(format!("invalid UTF-8 in '{key}': {e}")))?;
    let mut out = Vec::new();
    let entity = infer_entity_from_key(key, default_entity);

    for (line_idx, raw_line) in text.lines().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let mut obj =
            serde_json::from_str::<serde_json::Map<String, Value>>(line).map_err(|e| {
                ReplicatorError::protocol(format!(
                    "invalid JSONL in '{key}' at line {}: {e}",
                    line_idx + 1
                ))
            })?;

        let op_str = obj
            .remove("_cdc_op")
            .and_then(|v| v.as_str().map(str::to_ascii_uppercase))
            .unwrap_or_else(|| "INSERT".to_string());
        obj.remove("_cdc_batch_seq");

        let mut fields = json_to_canonical_map(&obj);
        let rec_key = derive_record_key(&fields, key, line_idx);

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
            _ => {
                if fields.is_empty() {
                    fields.insert("_raw".to_string(), CanonicalValue::String(line.to_string()));
                }
                ChangeOp::Insert { after: fields }
            }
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
            approx_bytes: line.len(),
        });
    }

    mark_object_complete(&mut out);
    Ok(out)
}

pub(super) fn mark_object_complete(events: &mut [CdcEvent]) {
    if let Some(CdcEvent {
        position: SourcePosition::S3Object { record_offset, .. },
        ..
    }) = events.last_mut()
    {
        *record_offset = None;
    }
}

fn infer_entity_from_key(key: &str, default_entity: &str) -> EntityRef {
    let parts: Vec<&str> = key.trim_matches('/').split('/').collect();
    if parts.len() >= 3 {
        let table = parts[parts.len() - 2];
        let ns = parts[parts.len() - 3];
        if !table.is_empty() {
            return EntityRef::new(Some(ns), table);
        }
    }
    EntityRef::new(None::<String>, default_entity)
}

fn derive_record_key(
    fields: &BTreeMap<String, CanonicalValue>,
    key: &str,
    line_idx: usize,
) -> RecordKey {
    for candidate in ["id", "ID", "_id", "key"] {
        if let Some(val) = fields.get(candidate) {
            return RecordKey::from_fields(BTreeMap::from([(candidate.to_string(), val.clone())]));
        }
    }
    RecordKey::from_fields(BTreeMap::from([(
        "_s3_line".to_string(),
        CanonicalValue::String(format!("{key}:{line_idx}")),
    )]))
}

#[cfg(test)]
mod tests {
    use replicator_core::TlsConfig;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn rejects_corrupt_objects_and_preserves_legacy_cursor_encoding() {
        for bytes in [
            b"PAR1broken".as_slice(),
            b"{\"id\":1}\nnot-json",
            b"[]",
            b"\xff",
        ] {
            assert!(parse_s3_object_events("lake", "orders", "orders", bytes, &mut 0).is_err());
        }
        let old = r#"{"engine":"S3Object","bucket":"lake","last_key":"first","last_seq":5}"#;
        let pos: SourcePosition = serde_json::from_str(old).unwrap();
        assert_eq!(serde_json::to_string(&pos).unwrap(), old);
    }

    #[tokio::test]
    async fn s3_source_lists_downloads_and_resumes_after_checkpoint() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first = req.lines().next().unwrap_or("");

                    let (ctype, body) = if first.contains("list-type=2")
                        && first.contains("start-after=")
                    {
                        (
                            "application/xml",
                            "<ListBucketResult><Contents><Key>cdc/public/orders/batch_0002.jsonl</Key></Contents></ListBucketResult>",
                        )
                    } else if first.contains("list-type=2") {
                        (
                            "application/xml",
                            "<ListBucketResult><Contents><Key>cdc/public/orders/batch_0001.jsonl</Key></Contents><Contents><Key>cdc/public/orders/batch_0002.jsonl</Key></Contents></ListBucketResult>",
                        )
                    } else if first.contains("batch_0001.jsonl") {
                        (
                            "application/x-ndjson",
                            "{\"id\":1}\n\n{\"id\":3,\"_cdc_op\":\"DELETE\"}\n",
                        )
                    } else {
                        (
                            "application/x-ndjson",
                            "{\"id\":2,\"total\":25.0,\"_cdc_op\":\"UPDATE\"}\n",
                        )
                    };

                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let cfg = S3SourceConfig {
            bucket: "lake".to_string(),
            prefix: Some("cdc".to_string()),
            region: "us-east-1".to_string(),
            endpoint: Some(format!("http://{addr}")),
            access_key_id: "AKIA".to_string(),
            secret_access_key: "SECRET".to_string(),
            session_token: None,
            path_style: true,
            poll_interval_ms: 50,
            target_entity: Some("orders".to_string()),
            tls: TlsConfig::default(),
        };
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::S3,
            EngineKind::Postgres,
            vec![],
        ));
        let mut reader = S3SourceReader::from_live(cfg, mapper);

        let key = "cdc/public/orders/batch_0001.jsonl";
        let first = parse_s3_object_events(
            "lake",
            key,
            "orders",
            b"{\"id\":1}\n\n{\"id\":3,\"_cdc_op\":\"DELETE\"}\n",
            &mut 40,
        )
        .unwrap();
        let position: SourcePosition =
            serde_json::from_slice(&serde_json::to_vec(&first[0].position).unwrap()).unwrap();
        let token = CancellationToken::new();
        let mut resumed = reader
            .start(Some(position.clone()), 1, token.clone())
            .await
            .unwrap();
        let mut watermark = position;
        for expected in [42, 43] {
            let event = tokio::time::timeout(Duration::from_secs(3), resumed.events.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(event.seq_in_stream, expected);
            if expected == 42 {
                assert!(matches!(event.op, ChangeOp::Delete { .. }));
            } else {
                assert!(matches!(event.op, ChangeOp::Update { .. }));
            }
            watermark.merge_watermark(&event.position).unwrap();
            assert!(matches!(
                watermark,
                SourcePosition::S3Object {
                    record_offset: None,
                    ..
                }
            ));
        }
        token.cancel();

        let cancel = CancellationToken::new();
        let mut stream = reader
            .start(
                Some(SourcePosition::S3Object {
                    bucket: "lake".to_string(),
                    last_key: "cdc/public/orders/batch_0001.jsonl".to_string(),
                    last_seq: 1,
                    record_offset: None,
                }),
                16,
                cancel.clone(),
            )
            .await
            .unwrap();

        let ev = tokio::time::timeout(Duration::from_secs(3), stream.events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        cancel.cancel();

        assert_eq!(ev.entity.name, "orders");
        assert!(matches!(ev.op, ChangeOp::Update { .. }));
        match ev.position {
            SourcePosition::S3Object { last_key, .. } => {
                assert_eq!(last_key, "cdc/public/orders/batch_0002.jsonl");
            }
            _ => panic!("expected S3Object position"),
        }
        let mut scan = reader
            .start_snapshot(&[], 1, CancellationToken::new())
            .await
            .unwrap()
            .unwrap();
        for seq in 1..=3 {
            assert_eq!(
                scan.events.recv().await.unwrap().unwrap().seq_in_stream,
                seq
            );
        }
        assert!(
            tokio::time::timeout(Duration::from_secs(2), scan.events.recv())
                .await
                .unwrap()
                .is_none()
        );
        let mut replay = reader
            .start(
                Some(SourcePosition::S3Object {
                    bucket: "lake".into(),
                    last_key: key.into(),
                    last_seq: 5,
                    record_offset: Some(0),
                }),
                1,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let first = replay.events.recv().await.unwrap().unwrap();
        assert_eq!(first.seq_in_stream, 6);
        assert!(matches!(first.op, ChangeOp::Insert { .. }));
    }
}
