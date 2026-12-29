use std::collections::BTreeMap;

use async_trait::async_trait;
use chrono::Utc;
use replicator_core::{
    BatchApplyOutcome, CanonicalValue, EngineKind, IcebergTargetConfig, MappedBatch,
    MappedChangeOp, ReplicatorError, Result, TableMappingConfig, TargetWriter,
};
use serde_json::{json, Value};

use crate::iceberg::polaris::{IcebergField, PolarisCatalogClient};
use crate::s3::target::{canonical_map_to_json, S3TargetWriter};

/// Apache Iceberg table target writer backed by Apache Polaris REST Catalog and S3 storage.
pub struct IcebergTargetWriter {
    config: IcebergTargetConfig,
    catalog: PolarisCatalogClient,
    s3: S3TargetWriter,
}

impl IcebergTargetWriter {
    pub async fn connect(config: IcebergTargetConfig) -> Result<Self> {
        config.validate()?;
        let catalog = PolarisCatalogClient::new(
            config.catalog.clone(),
            config.s3.tls.danger_accept_invalid_certs,
        )?;
        let s3 = S3TargetWriter::connect(config.s3.clone()).await?;
        Ok(Self {
            config,
            catalog,
            s3,
        })
    }

    fn effective_namespace<'a>(&'a self, ns: Option<&'a str>) -> &'a str {
        ns.filter(|s| !s.trim().is_empty())
            .or_else(|| {
                self.config
                    .default_namespace
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or("default")
    }
}

#[async_trait]
impl TargetWriter for IcebergTargetWriter {
    fn engine(&self) -> EngineKind {
        EngineKind::Iceberg
    }

    async fn ensure_target_schema(&self, mapping: &TableMappingConfig) -> Result<()> {
        let ns = self.effective_namespace(mapping.target_namespace.as_deref());
        let mut fields = Vec::new();
        let mut next_id = 1u32;

        for key_col in &mapping.key_columns {
            fields.push(IcebergField {
                id: next_id,
                name: key_col.clone(),
                field_type: "string".to_string(),
                required: true,
            });
            next_id += 1;
        }
        fields.push(IcebergField {
            id: next_id,
            name: "_cdc_op".to_string(),
            field_type: "string".to_string(),
            required: true,
        });
        fields.push(IcebergField {
            id: next_id + 1,
            name: "_cdc_batch_seq".to_string(),
            field_type: "long".to_string(),
            required: true,
        });

        let _ = self
            .catalog
            .load_or_create_table(
                ns,
                &mapping.target_name,
                &fields,
                self.config.auto_create_target,
            )
            .await?;
        Ok(())
    }

    async fn apply_batch(&self, batch: &MappedBatch) -> Result<BatchApplyOutcome> {
        if batch.records.is_empty() {
            return Ok(BatchApplyOutcome::default());
        }

        let is_parquet = self.config.s3.format.eq_ignore_ascii_case("parquet");
        let mut grouped: BTreeMap<
            (String, String),
            (
                Vec<IcebergField>,
                Vec<&replicator_core::MappedRecord>,
                Vec<String>,
            ),
        > = BTreeMap::new();
        let mut upserts = 0usize;
        let mut deletes = 0usize;

        for rec in &batch.records {
            let ns = self
                .effective_namespace(rec.target_entity.namespace.as_deref())
                .to_string();
            let tbl = rec.target_entity.name.clone();

            let (row_map, inferred) = match &rec.op {
                MappedChangeOp::Insert { after } => {
                    upserts += 1;
                    let mut m = canonical_map_to_json(after);
                    m.insert("_cdc_op".to_string(), json!("INSERT"));
                    m.insert("_cdc_batch_seq".to_string(), json!(batch.batch_seq));
                    (m, infer_iceberg_fields(after))
                }
                MappedChangeOp::Update { after, .. } => {
                    upserts += 1;
                    let mut m = canonical_map_to_json(after);
                    m.insert("_cdc_op".to_string(), json!("UPDATE"));
                    m.insert("_cdc_batch_seq".to_string(), json!(batch.batch_seq));
                    (m, infer_iceberg_fields(after))
                }
                MappedChangeOp::Delete { .. } => {
                    deletes += 1;
                    let mut m = canonical_map_to_json(&rec.key.fields);
                    m.insert("_cdc_op".to_string(), json!("DELETE"));
                    m.insert("_cdc_batch_seq".to_string(), json!(batch.batch_seq));
                    (m, infer_iceberg_fields(&rec.key.fields))
                }
            };

            let line = serde_json::to_string(&Value::Object(row_map))?;
            let entry = grouped
                .entry((ns, tbl))
                .or_insert_with(|| (inferred, Vec::new(), Vec::new()));
            entry.1.push(rec);
            entry.2.push(line);
        }

        let base_prefix = self
            .config
            .s3
            .prefix
            .as_deref()
            .map(|p| p.trim_matches('/'))
            .filter(|p| !p.is_empty());

        for (index, ((ns, tbl), (fields, recs, lines))) in grouped.into_iter().enumerate() {
            let result: Result<()> = async {
                let table_info = self
                    .catalog
                    .load_or_create_table(&ns, &tbl, &fields, self.config.auto_create_target)
                    .await?;

                let (data_key, data_bytes, content_type) = if is_parquet {
                    let dk = match base_prefix {
                        Some(p) => {
                            format!("{p}/{ns}/{tbl}/data/batch_{:020}.parquet", batch.batch_seq)
                        }
                        None => format!("{ns}/{tbl}/data/batch_{:020}.parquet", batch.batch_seq),
                    };
                    let bytes = crate::s3::parquet_codec::encode_records_to_parquet(
                        &recs,
                        batch.batch_seq,
                    )?;
                    (dk, bytes, "application/vnd.apache.parquet")
                } else {
                    let dk = match base_prefix {
                        Some(p) => {
                            format!("{p}/{ns}/{tbl}/data/batch_{:020}.jsonl", batch.batch_seq)
                        }
                        None => format!("{ns}/{tbl}/data/batch_{:020}.jsonl", batch.batch_seq),
                    };
                    (
                        dk,
                        format!("{}\n", lines.join("\n")).into_bytes(),
                        "application/x-ndjson",
                    )
                };

                let data_uri = self
                    .s3
                    .put_object(&data_key, data_bytes, content_type)
                    .await?;

                let now_ms = Utc::now().timestamp_millis();
                let snapshot_id = (now_ms.max(1) as u64 ^ batch.batch_seq) as i64;
                let manifest_key = match base_prefix {
                    Some(p) => format!("{p}/{ns}/{tbl}/metadata/snap_{snapshot_id}.json"),
                    None => format!("{ns}/{tbl}/metadata/snap_{snapshot_id}.json"),
                };
                let manifest_doc = serde_json::to_vec(&json!({
                    "format-version": 2,
                    "snapshot-id": snapshot_id,
                    "parent-snapshot-id": table_info.current_snapshot_id,
                    "timestamp-ms": now_ms,
                    "data_file": data_uri,
                    "file-format": if is_parquet { "PARQUET" } else { "JSONL" },
                    "record_count": lines.len(),
                    "batch_seq": batch.batch_seq,
                    "schemas": [{ "schema-id": 0, "type": "struct", "fields": fields }],
                }))?;
                let manifest_uri = self
                    .s3
                    .put_object(&manifest_key, manifest_doc, "application/json")
                    .await?;

                self.catalog
                    .commit_snapshot(
                        &ns,
                        &tbl,
                        snapshot_id,
                        table_info.current_snapshot_id,
                        &manifest_uri,
                        lines.len(),
                        now_ms,
                    )
                    .await
            }
            .await;
            if let Err(err) = result {
                if index != 0 {
                    return Err(ReplicatorError::checkpoint(
                        "Iceberg batch partially committed. Review all table snapshots before resuming",
                    ).with_source(err));
                }
                return Err(err);
            }
        }

        Ok(BatchApplyOutcome {
            applied_events: batch.records.len(),
            upserts,
            deletes,
        })
    }
}

fn infer_iceberg_fields(fields: &BTreeMap<String, CanonicalValue>) -> Vec<IcebergField> {
    let mut out = Vec::new();
    let mut id = 1u32;
    for (name, val) in fields {
        let field_type = match val {
            CanonicalValue::Bool(_) => "boolean",
            CanonicalValue::Int64(_) | CanonicalValue::UInt64(_) => "long",
            CanonicalValue::Float64(_) => "double",
            CanonicalValue::TimestampMicros { .. } => "timestamptz",
            CanonicalValue::Date(_) => "date",
            CanonicalValue::Bytes(_) => "binary",
            _ => "string",
        };
        out.push(IcebergField {
            id,
            name: name.clone(),
            field_type: field_type.to_string(),
            required: false,
        });
        id += 1;
    }
    out.push(IcebergField {
        id,
        name: "_cdc_op".to_string(),
        field_type: "string".to_string(),
        required: true,
    });
    out.push(IcebergField {
        id: id + 1,
        name: "_cdc_batch_seq".to_string(),
        field_type: "long".to_string(),
        required: true,
    });
    out
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use replicator_core::{
        EntityRef, MappedRecord, MappingDirection, PolarisCatalogConfig, RecordKey, S3TargetConfig,
        TlsConfig,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn iceberg_polaris_and_s3_end_to_end_apply_batch() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::<String>::new()));
        let reqs_clone = Arc::clone(&requests);

        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let reqs = Arc::clone(&reqs_clone);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16384];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req_str.lines().next().unwrap_or("").to_string();
                    reqs.lock().unwrap().push(first_line.clone());

                    let (status, body) = if first_line.starts_with("POST /v1/oauth/tokens") {
                        ("200 OK", r#"{"access_token":"tok-123"}"#)
                    } else if first_line
                        .starts_with("POST /v1/wh/namespaces/analytics/tables/unconfirmed ")
                    {
                        return; // Commit request received, response lost.
                    } else if first_line
                        .starts_with("POST /v1/wh/namespaces/analytics/tables/pending ")
                    {
                        ("202 Accepted", "{}")
                    } else if first_line
                        .starts_with("GET /v1/wh/namespaces/analytics/tables/unavailable ")
                    {
                        ("503 Service Unavailable", "{}")
                    } else if first_line.starts_with("GET /v1/wh/namespaces/analytics") {
                        ("404 Not Found", r#"{"error":{"message":"not found"}}"#)
                    } else if first_line
                        .starts_with("POST /v1/wh/namespaces/analytics/tables/orders")
                    {
                        ("200 OK", r#"{"metadata":{"current-snapshot-id":42}}"#)
                    } else if first_line.starts_with("POST /v1/wh/namespaces/analytics/tables") {
                        (
                            "200 OK",
                            r#"{"metadata":{"location":"s3://lake/analytics/orders"}}"#,
                        )
                    } else if first_line.starts_with("POST /v1/wh/namespaces") {
                        ("201 Created", r#"{"namespace":["analytics"]}"#)
                    } else if first_line.starts_with("PUT ") {
                        ("200 OK", "")
                    } else {
                        ("200 OK", "{}")
                    };

                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let base = format!("http://{addr}");
        let cfg = IcebergTargetConfig {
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
            default_namespace: Some("analytics".to_string()),
            auto_create_target: true,
            s3: S3TargetConfig {
                bucket: "lake".to_string(),
                prefix: Some("warehouse".to_string()),
                region: "us-east-1".to_string(),
                endpoint: Some(base),
                access_key_id: "AKIA".to_string(),
                secret_access_key: "SECRET".to_string(),
                session_token: None,
                path_style: true,
                format: "jsonl".to_string(),
                tls: TlsConfig::default(),
            },
        };

        let writer = IcebergTargetWriter::connect(cfg).await.unwrap();
        let mut after = BTreeMap::new();
        after.insert("id".to_string(), CanonicalValue::Int64(1));
        after.insert("amount".to_string(), CanonicalValue::Float64(99.5));

        let pos = replicator_core::SourcePosition::PostgresLsn {
            commit_lsn: 100,
            op_seq_in_tx: 0,
            slot: "slot".to_string(),
        };
        let batch = MappedBatch {
            batch_seq: 7,
            high_watermark: pos.clone(),
            byte_size_estimate: 64,
            records: vec![MappedRecord {
                direction: MappingDirection::R2R,
                target_entity: EntityRef::new(Some("analytics"), "orders"),
                key: RecordKey::from_fields(BTreeMap::from([(
                    "id".to_string(),
                    CanonicalValue::Int64(1),
                )])),
                key_columns: vec!["id".to_string()],
                document_id: "id=1".to_string(),
                op: MappedChangeOp::Insert { after },
                position: pos,
                event_time_micros: Some(0),
            }],
        };

        let outcome = writer.apply_batch(&batch).await.unwrap();
        assert_eq!(outcome.applied_events, 1);
        assert_eq!(outcome.upserts, 1);

        let mut multi = batch.clone();
        let mut second = multi.records[0].clone();
        second.target_entity.name = "unavailable".to_string();
        multi.records.push(second);
        let partial = writer.apply_batch(&multi).await.unwrap_err();
        assert_eq!(partial.kind(), replicator_core::ErrorKind::Checkpoint);
        assert!(partial.message.contains("partially committed"));
        let mut pending = batch.clone();
        pending.records[0].target_entity.name = "pending".to_string();
        let accepted = writer.apply_batch(&pending).await.unwrap_err();
        assert_eq!(accepted.kind(), replicator_core::ErrorKind::Checkpoint);
        assert!(accepted.message.contains("HTTP 202"));

        let mut lost = batch.clone();
        lost.records[0].target_entity.name = "unconfirmed".to_string();
        let unknown = writer.apply_batch(&lost).await.unwrap_err();
        assert_eq!(unknown.kind(), replicator_core::ErrorKind::Checkpoint);
        assert!(unknown.message.contains("outcome unknown"));
        let recorded = requests.lock().unwrap();
        assert_eq!(
            recorded
                .iter()
                .filter(|r| r.starts_with("POST /v1/wh/namespaces/analytics/tables/unconfirmed "))
                .count(),
            1
        );
        assert!(recorded
            .iter()
            .any(|r| r.starts_with("POST /v1/oauth/tokens")));
        assert!(recorded
            .iter()
            .any(|r| r.starts_with("POST /v1/wh/namespaces/analytics/tables ")));
        assert!(recorded
            .iter()
            .any(|r| r.contains("/data/batch_00000000000000000007.jsonl")));
        assert!(recorded
            .iter()
            .any(|r| r.starts_with("POST /v1/wh/namespaces/analytics/tables/orders ")));
    }
}
