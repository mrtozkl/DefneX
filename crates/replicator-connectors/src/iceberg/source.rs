use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use replicator_core::{
    CdcSourceReader, EngineKind, EntityRef, IcebergCursor, IcebergSourceConfig, NoopAckHandle,
    ReplicatorError, Result, SchemaMapper, SourcePosition, SourceStream,
};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::iceberg::polaris::{IcebergSnapshotMeta, PolarisCatalogClient};
use crate::s3::source::parse_s3_object_events;
use crate::s3::target::S3TargetWriter;

/// Incremental Apache Iceberg / Polaris Catalog snapshot source reader.
pub struct IcebergPolarisSource {
    config: IcebergSourceConfig,
    _mapper: Arc<SchemaMapper>,
}

impl IcebergPolarisSource {
    pub fn from_live(config: IcebergSourceConfig, mapper: Arc<SchemaMapper>) -> Self {
        Self {
            config,
            _mapper: mapper,
        }
    }
}

#[async_trait]
impl CdcSourceReader for IcebergPolarisSource {
    fn engine(&self) -> EngineKind {
        EngineKind::Iceberg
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

impl IcebergPolarisSource {
    async fn read(
        &self,
        resume_from: Option<SourcePosition>,
        channel_capacity: usize,
        cancel: CancellationToken,
        initial: bool,
    ) -> Result<SourceStream> {
        self.config.validate()?;
        let catalog = PolarisCatalogClient::new(
            self.config.catalog.clone(),
            self.config.tls.danger_accept_invalid_certs
                || self.config.s3.tls.danger_accept_invalid_certs,
        )?;
        let s3 = S3TargetWriter::connect(self.config.s3.clone()).await?;
        let (tx, rx) = mpsc::channel(channel_capacity.max(1));

        let namespace = self.config.namespace.clone();
        let tables = self.config.tables.clone();
        let mut resume = match resume_from {
            Some(SourcePosition::IcebergSnapshot {
                namespace: saved,
                table,
                snapshot_id,
                record_offset,
                mut other_tables,
            }) if saved == namespace
                && tables.contains(&table)
                && other_tables.keys().all(|name| tables.contains(name)) =>
            {
                other_tables.insert(
                    table,
                    IcebergCursor {
                        snapshot_id,
                        record_offset,
                    },
                );
                other_tables
            }
            Some(_) => {
                return Err(ReplicatorError::checkpoint(
                    "checkpoint does not match the configured Iceberg namespace and tables",
                ))
            }
            None => BTreeMap::new(),
        };
        let bucket = self.config.s3.bucket.clone();
        let prefix = self.config.s3.prefix.clone().unwrap_or_default();
        let poll_interval = Duration::from_millis(self.config.poll_interval_ms.max(50));

        tokio::spawn(async move {
            let mut seq = 0u64;
            let mut completed = HashMap::new();
            let result: Result<()> = async {
                loop {
                    for table in &tables {
                        if cancel.is_cancelled() || tx.is_closed() {
                            return Ok(());
                        }
                        let snapshots = catalog.load_table_snapshots(&namespace, table).await?;
                        let saved = resume.remove(table);
                        let previous = saved
                            .as_ref()
                            .map(|c| c.snapshot_id)
                            .or_else(|| completed.get(table).copied());
                        let start = snapshot_start(&snapshots, previous, saved.is_some())?;
                        let mut skip = saved.map_or(0, |c| c.record_offset);
                        for snap in &snapshots[start..] {
                            if cancel.is_cancelled() || tx.is_closed() {
                                return Ok(());
                            }
                            let manifest_key = match &snap.manifest_list {
                                Some(uri) => object_key(uri, &bucket)?,
                                None => format!(
                                    "{}/{namespace}/{table}/metadata/snap_{}.json",
                                    prefix.trim_matches('/'),
                                    snap.snapshot_id
                                )
                                .trim_start_matches('/')
                                .to_string(),
                            };
                            let manifest = s3.get_object(&manifest_key).await?;
                            let data_key = manifest_data_key(&manifest, &bucket, &manifest_key)?;
                            let bytes = s3.get_object(&data_key).await?;
                            let events = parse_s3_object_events(
                                &bucket, &data_key, table, &bytes, &mut seq,
                            )?;
                            if skip > events.len() as u64 {
                                return Err(ReplicatorError::checkpoint(format!(
                                    "Iceberg offset {skip} exceeds row count in '{data_key}'"
                                )));
                            }
                            for (idx, mut event) in
                                events.into_iter().enumerate().skip(skip as usize)
                            {
                                event.engine = EngineKind::Iceberg;
                                event.entity =
                                    EntityRef::new(Some(namespace.clone()), table.clone());
                                event.position = SourcePosition::IcebergSnapshot {
                                    namespace: namespace.clone(),
                                    table: table.clone(),
                                    snapshot_id: snap.snapshot_id,
                                    record_offset: idx as u64 + 1,
                                    other_tables: BTreeMap::new(),
                                };
                                if tx.send(Ok(event)).await.is_err() {
                                    return Ok(());
                                }
                            }
                            skip = 0;
                            completed.insert(table.clone(), snap.snapshot_id);
                        }
                    }
                    if initial {
                        return Ok(());
                    }
                    tokio::select! {
                        _ = tx.closed() => return Ok(()),
                        _ = cancel.cancelled() => return Ok(()),
                        _ = tokio::time::sleep(poll_interval) => {}
                    }
                }
            }
            .await;
            if let Err(err) = result {
                let _ = tx.send(Err(err)).await;
            }
        });

        Ok(SourceStream {
            events: rx,
            ack: Arc::new(NoopAckHandle),
        })
    }
}

// A persisted cursor may be mid-snapshot. During polling, completed snapshots are skipped.
fn snapshot_start(
    snapshots: &[IcebergSnapshotMeta],
    previous: Option<i64>,
    resume: bool,
) -> Result<usize> {
    let Some(id) = previous else { return Ok(0) };
    snapshots
        .iter()
        .position(|s| s.snapshot_id == id)
        .map(|index| index + usize::from(!resume))
        .ok_or_else(|| {
            ReplicatorError::checkpoint(format!(
                "Iceberg snapshot {id} is missing from the catalog"
            ))
        })
}

fn manifest_data_key(bytes: &[u8], bucket: &str, key: &str) -> Result<String> {
    let doc: Value = serde_json::from_slice(bytes).map_err(|err| {
        ReplicatorError::protocol(format!("invalid Iceberg manifest '{key}': {err}"))
    })?;
    let uri = doc
        .get("data_file")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            ReplicatorError::protocol(format!("missing data_file in Iceberg manifest '{key}'"))
        })?;
    object_key(uri, bucket)
}

fn object_key(uri: &str, expected_bucket: &str) -> Result<String> {
    let key = if let Some(rest) = uri.strip_prefix("s3://") {
        rest.split_once('/')
            .filter(|(bucket, _)| *bucket == expected_bucket)
            .map(|(_, key)| key)
            .ok_or_else(|| ReplicatorError::protocol("unexpected bucket in Iceberg object URI"))?
    } else {
        uri.trim_start_matches('/')
    };
    if key.trim().is_empty() {
        return Err(ReplicatorError::protocol("empty Iceberg object key"));
    }
    Ok(key.to_string())
}

#[cfg(test)]
mod tests {
    use replicator_core::{PolarisCatalogConfig, S3TargetConfig, TlsConfig};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn iceberg_cursor_tracks_each_table_in_catalog_order() {
        let cursor = |table: &str, snapshot_id, record_offset| SourcePosition::IcebergSnapshot {
            namespace: "analytics".into(),
            table: table.into(),
            snapshot_id,
            record_offset,
            other_tables: BTreeMap::new(),
        };
        let mut pos = cursor("orders", 900, 5);
        let old = r#"{"engine":"IcebergSnapshot","namespace":"analytics","table":"orders","snapshot_id":900,"record_offset":5}"#;
        assert_eq!(serde_json::to_string(&pos).unwrap(), old);
        assert_eq!(serde_json::from_str::<SourcePosition>(old).unwrap(), pos);
        pos.merge_watermark(&cursor("orders", 12, 1)).unwrap();
        assert_eq!(pos, cursor("orders", 12, 1));
        pos.merge_watermark(&cursor("items", 5, 4)).unwrap();
        let bytes = serde_json::to_vec(&pos).unwrap();
        let mut restored: SourcePosition = serde_json::from_slice(&bytes).unwrap();
        restored.merge_watermark(&cursor("orders", 12, 2)).unwrap();
        let SourcePosition::IcebergSnapshot {
            table,
            snapshot_id,
            record_offset,
            other_tables,
            ..
        } = restored
        else {
            panic!("expected Iceberg cursor");
        };
        assert_eq!(
            (table.as_str(), snapshot_id, record_offset),
            ("orders", 12, 2)
        );
        assert_eq!(
            other_tables["items"],
            IcebergCursor {
                snapshot_id: 5,
                record_offset: 4
            }
        );
    }

    #[test]
    fn iceberg_rejects_missing_history_and_unreadable_manifests() {
        assert!(snapshot_start(&[], Some(1), true).is_err());
        assert!(manifest_data_key(b"{}", "lake", "manifest").is_err());
        assert!(manifest_data_key(b"invalid", "lake", "manifest").is_err());
        assert!(object_key("s3://elsewhere/orders", "lake").is_err());
    }

    #[tokio::test]
    async fn iceberg_polaris_source_reads_new_snapshot_after_resume() {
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

                    let body = if first.starts_with("POST /v1/oauth/tokens") {
                        r#"{"access_token":"tok-src"}"#.to_string()
                    } else if first.starts_with("GET /v1/wh/namespaces/analytics/tables/orders") {
                        r#"{"metadata":{"current-snapshot-id":200,"snapshots":[{"snapshot-id":100,"manifest-list":"s3://lake/wh/analytics/orders/metadata/snap_100.json"},{"snapshot-id":200,"manifest-list":"s3://lake/wh/analytics/orders/metadata/snap_200.json"}]}}"#.to_string()
                    } else if first.contains("snap_100.json") {
                        r#"{"data_file":"s3://lake/wh/analytics/orders/data/batch_1.jsonl"}"#
                            .to_string()
                    } else if first.contains("batch_1.jsonl") {
                        "{\"id\":1}\n{\"id\":2}\n".to_string()
                    } else if first.contains("snap_200.json") {
                        r#"{"snapshot_id":200,"data_file":"s3://lake/wh/analytics/orders/data/batch_2.jsonl"}"#.to_string()
                    } else if first.contains("batch_2.jsonl") {
                        "{\"id\":42,\"amount\":12.5,\"_cdc_op\":\"INSERT\"}\n".to_string()
                    } else {
                        "{}".to_string()
                    };

                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let base = format!("http://{addr}");
        let cfg = IcebergSourceConfig {
            catalog: PolarisCatalogConfig {
                catalog_uri: base.clone(),
                warehouse: "wh".to_string(),
                prefix: None,
                oauth_token_url: None,
                client_id: Some("cid".to_string()),
                client_secret: Some("csec".to_string()),
                bearer_token: None,
                scope: "PRINCIPAL_ROLE:ALL".to_string(),
            },
            namespace: "analytics".to_string(),
            tables: vec!["orders".to_string()],
            poll_interval_ms: 50,
            s3: S3TargetConfig {
                bucket: "lake".to_string(),
                prefix: Some("wh".to_string()),
                region: "us-east-1".to_string(),
                endpoint: Some(base),
                access_key_id: "AKIA".to_string(),
                secret_access_key: "SECRET".to_string(),
                session_token: None,
                path_style: true,
                format: "jsonl".to_string(),
                tls: TlsConfig::default(),
            },
            tls: TlsConfig::default(),
        };

        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::Iceberg,
            EngineKind::Postgres,
            vec![],
        ));
        let mut reader = IcebergPolarisSource::from_live(cfg, mapper);
        let cancel = CancellationToken::new();

        let mut stream = reader
            .start(
                Some(SourcePosition::IcebergSnapshot {
                    namespace: "analytics".to_string(),
                    table: "orders".to_string(),
                    snapshot_id: 100,
                    record_offset: 1,
                    other_tables: BTreeMap::new(),
                }),
                16,
                cancel.clone(),
            )
            .await
            .unwrap();

        let tail = tokio::time::timeout(Duration::from_secs(3), stream.events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(
            tail.position,
            SourcePosition::IcebergSnapshot {
                snapshot_id: 100,
                record_offset: 2,
                ..
            }
        ));
        let ev = tokio::time::timeout(Duration::from_secs(3), stream.events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(ev.entity.name, "orders");
        match ev.position {
            SourcePosition::IcebergSnapshot {
                snapshot_id,
                record_offset,
                ..
            } => assert_eq!((snapshot_id, record_offset), (200, 1)),
            _ => panic!("expected IcebergSnapshot position"),
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(160), stream.events.recv())
                .await
                .is_err()
        );
        cancel.cancel();
        let token = CancellationToken::new();
        let mut next = reader
            .start(Some(tail.position), 1, token.clone())
            .await
            .unwrap();
        let first = tokio::time::timeout(Duration::from_secs(3), next.events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(first.position, ev.position);
        token.cancel();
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
    }
}
