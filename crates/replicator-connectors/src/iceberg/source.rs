use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use replicator_core::{
    CdcEvent, CdcSourceReader, ChangeOp, EngineKind, EntityRef, IcebergSourceConfig, NoopAckHandle,
    RecordKey, Result, SchemaMapper, SourcePosition, SourceStream,
};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::iceberg::polaris::PolarisCatalogClient;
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
        self.config.validate()?;
        let catalog = PolarisCatalogClient::new(
            self.config.catalog.clone(),
            self.config.tls.danger_accept_invalid_certs
                || self.config.s3.tls.danger_accept_invalid_certs,
        )?;
        let s3 = S3TargetWriter::connect(self.config.s3.clone()).await?;
        let (tx, rx) = mpsc::channel(channel_capacity.max(1));

        let mut last_snapshots: HashMap<String, i64> = HashMap::new();
        if let Some(SourcePosition::IcebergSnapshot {
            table, snapshot_id, ..
        }) = resume_from
        {
            last_snapshots.insert(table, snapshot_id);
        }

        let namespace = self.config.namespace.clone();
        let tables = self.config.tables.clone();
        let s3_prefix = self.config.s3.prefix.clone();
        let bucket = self.config.s3.bucket.clone();
        let poll_interval = Duration::from_millis(self.config.poll_interval_ms.max(50));

        tokio::spawn(async move {
            let mut seq = 0u64;
            loop {
                if cancel.is_cancelled() {
                    break;
                }

                for table in &tables {
                    if cancel.is_cancelled() {
                        break;
                    }
                    let snapshots = match catalog.load_table_snapshots(&namespace, table).await {
                        Ok(s) => s,
                        Err(err) => {
                            let _ = tx.send(Err(err)).await;
                            return;
                        }
                    };

                    let prev_snap = last_snapshots.get(table).copied();
                    let mut start_emitting = prev_snap.is_none();

                    for snap in snapshots {
                        if !start_emitting {
                            if Some(snap.snapshot_id) == prev_snap {
                                start_emitting = true;
                            }
                            continue;
                        }

                        let manifest_key = snap
                            .manifest_list
                            .as_deref()
                            .map(|uri| strip_s3_uri(uri, &bucket))
                            .unwrap_or_else(|| match s3_prefix
                                .as_deref()
                                .map(|p| p.trim_matches('/'))
                                .filter(|p| !p.is_empty())
                            {
                                Some(p) => {
                                    format!("{p}/{namespace}/{table}/metadata/snap_{}.json", snap.snapshot_id)
                                }
                                None => {
                                    format!("{namespace}/{table}/metadata/snap_{}.json", snap.snapshot_id)
                                }
                            });

                        let manifest_bytes = match s3.get_object(&manifest_key).await {
                            Ok(b) => b,
                            Err(err) => {
                                let _ = tx.send(Err(err)).await;
                                return;
                            }
                        };

                        let data_key = serde_json::from_slice::<Value>(&manifest_bytes)
                            .ok()
                            .and_then(|v| v.get("data_file").and_then(|d| d.as_str()).map(String::from))
                            .map(|uri| strip_s3_uri(&uri, &bucket));

                        if let Some(dk) = data_key {
                            let data_bytes = match s3.get_object(&dk).await {
                                Ok(b) => b,
                                Err(err) => {
                                    let _ = tx.send(Err(err)).await;
                                    return;
                                }
                            };
                            let mut parsed = match parse_s3_object_events(&bucket, &dk, table, &data_bytes, &mut seq) {
                                Ok(events) => events,
                                Err(err) => {
                                    let _ = tx.send(Err(err)).await;
                                    return;
                                }
                            };
                            for (idx, ev) in parsed.drain(..).enumerate() {
                                let iceberg_ev = CdcEvent {
                                    seq_in_stream: ev.seq_in_stream,
                                    engine: EngineKind::Iceberg,
                                    position: SourcePosition::IcebergSnapshot {
                                        namespace: namespace.clone(),
                                        table: table.clone(),
                                        snapshot_id: snap.snapshot_id,
                                        record_offset: (idx + 1) as u64,
                                    },
                                    entity: EntityRef::new(Some(namespace.clone()), table.clone()),
                                    key: ev.key,
                                    op: normalize_iceberg_op(ev.op),
                                    event_time_micros: ev.event_time_micros,
                                    approx_bytes: ev.approx_bytes,
                                };
                                if tx.send(Ok(iceberg_ev)).await.is_err() {
                                    return;
                                }
                            }
                        }

                        last_snapshots.insert(table.clone(), snap.snapshot_id);
                    }
                }

                tokio::select! {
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

fn normalize_iceberg_op(op: ChangeOp) -> ChangeOp {
    op
}

fn strip_s3_uri(uri: &str, expected_bucket: &str) -> String {
    if let Some(rest) = uri.strip_prefix("s3://") {
        if let Some((b, key)) = rest.split_once('/') {
            if b == expected_bucket || !key.is_empty() {
                return key.to_string();
            }
        }
    }
    uri.trim_start_matches('/').to_string()
}

#[allow(dead_code)]
fn _unused_key_helper(_k: RecordKey, _m: BTreeMap<String, String>) {}

#[cfg(test)]
mod tests {
    use replicator_core::{PolarisCatalogConfig, S3TargetConfig, TlsConfig};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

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
        match ev.position {
            SourcePosition::IcebergSnapshot { snapshot_id, .. } => assert_eq!(snapshot_id, 200),
            _ => panic!("expected IcebergSnapshot position"),
        }
    }
}
