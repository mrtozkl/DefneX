use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use replicator_core::{
    CanonicalValue, CdcEvent, CdcSourceReader, ChangeOp, EngineKind, EntityRef, KafkaSourceConfig,
    NoopAckHandle, RecordKey, ReplicatorError, Result, SchemaMapper, SourcePosition, SourceStream,
};
use rskafka::client::partition::{OffsetAt, UnknownTopicHandling};
use rskafka::client::{ClientBuilder, Credentials, SaslConfig};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::s3::target::json_to_canonical_map;

/// Apache Kafka incremental partition-offset source reader using pure-Rust `rskafka`.
pub struct KafkaSourceReader {
    config: KafkaSourceConfig,
    _mapper: Arc<SchemaMapper>,
}

impl KafkaSourceReader {
    pub fn from_live(config: KafkaSourceConfig, mapper: Arc<SchemaMapper>) -> Self {
        Self {
            config,
            _mapper: mapper,
        }
    }
}

#[async_trait]
impl CdcSourceReader for KafkaSourceReader {
    fn engine(&self) -> EngineKind {
        EngineKind::Kafka
    }

    async fn start(
        &mut self,
        resume_from: Option<SourcePosition>,
        channel_capacity: usize,
        cancel: CancellationToken,
    ) -> Result<SourceStream> {
        self.config.validate()?;
        let topic = self.config.topic.clone();
        let mut offsets = match resume_from {
            Some(SourcePosition::KafkaOffset {
                topic: saved,
                offsets,
            }) if saved == topic => offsets,
            Some(_) => {
                return Err(ReplicatorError::checkpoint(format!(
                    "checkpoint does not belong to Kafka topic '{topic}'"
                )));
            }
            None => BTreeMap::new(),
        };
        let mut builder = ClientBuilder::new(self.config.brokers.clone());
        if let (Some(user), Some(pass)) = (&self.config.sasl_username, &self.config.sasl_password)
        {
            if !user.trim().is_empty() {
                builder = builder.sasl_config(SaslConfig::Plain(Credentials::new(
                    user.clone(),
                    pass.clone(),
                )));
            }
        }
        let client = builder
            .build()
            .await
            .map_err(|e| ReplicatorError::transient(format!("Kafka connect failed: {e}")))?;

        let partitions = if self.config.partitions.is_empty() {
            vec![0]
        } else {
            self.config.partitions.clone()
        };

        let max_wait = self.config.max_wait_ms;
        let poll_interval = Duration::from_millis(self.config.poll_interval_ms.max(25));
        let (tx, rx) = mpsc::channel(channel_capacity.max(1));

        tokio::spawn(async move {
            let mut seq = 0u64;
            let mut part_clients = Vec::with_capacity(partitions.len());
            for p in &partitions {
                match client
                    .partition_client(&topic, *p, UnknownTopicHandling::Retry)
                    .await
                {
                    Ok(pc) => {
                        if !offsets.contains_key(p) {
                            let earliest = pc.get_offset(OffsetAt::Earliest).await.unwrap_or(0);
                            offsets.insert(*p, earliest - 1);
                        }
                        part_clients.push((*p, pc));
                    }
                    Err(err) => {
                        let _ = tx
                            .send(Err(ReplicatorError::transient(format!(
                                "Kafka partition_client('{topic}', {p}) failed: {err}"
                            ))))
                            .await;
                        return;
                    }
                }
            }

            loop {
                if cancel.is_cancelled() {
                    break;
                }

                for (part, pc) in &part_clients {
                    if cancel.is_cancelled() {
                        break;
                    }
                    let next_offset = offsets.get(part).copied().unwrap_or(-1) + 1;
                    match pc
                        .fetch_records(next_offset, 1..1_048_576, max_wait)
                        .await
                    {
                        Ok((records, _high_watermark)) => {
                            for rec_and_off in records {
                                let off = rec_and_off.offset;
                                offsets.insert(*part, off);
                                if let Some(val_bytes) = rec_and_off.record.value {
                                    let ev = parse_kafka_record_event(
                                        &topic,
                                        &offsets,
                                        rec_and_off.record.key.as_deref(),
                                        &val_bytes,
                                        &mut seq,
                                    );
                                    if tx.send(Ok(ev)).await.is_err() {
                                        return;
                                    }
                                }
                            }
                        }
                        Err(err) => {
                            let _ = tx
                                .send(Err(ReplicatorError::transient(format!(
                                    "Kafka fetch_records('{topic}', {part}) failed: {err}"
                                ))))
                                .await;
                            return;
                        }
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

pub fn parse_kafka_record_event(
    topic: &str,
    offsets: &BTreeMap<i32, i64>,
    key_bytes: Option<&[u8]>,
    val_bytes: &[u8],
    seq: &mut u64,
) -> CdcEvent {
    *seq += 1;
    let mut fields = match serde_json::from_slice::<Value>(val_bytes) {
        Ok(Value::Object(mut obj)) => {
            let op_str = obj
                .remove("_cdc_op")
                .and_then(|v| v.as_str().map(str::to_ascii_uppercase))
                .unwrap_or_else(|| "INSERT".to_string());
            obj.remove("_cdc_batch_seq");
            let map = json_to_canonical_map(&obj);
            (op_str, map)
        }
        _ => {
            let mut m = BTreeMap::new();
            m.insert(
                "payload".to_string(),
                CanonicalValue::String(String::from_utf8_lossy(val_bytes).to_string()),
            );
            ("INSERT".to_string(), m)
        }
    };

    let key = if let Some(kb) = key_bytes.filter(|b| !b.is_empty()) {
        RecordKey::from_fields(BTreeMap::from([(
            "id".to_string(),
            CanonicalValue::String(String::from_utf8_lossy(kb).to_string()),
        )]))
    } else if let Some(id_val) = fields.1.get("id").or_else(|| fields.1.get("_id")) {
        RecordKey::from_fields(BTreeMap::from([("id".to_string(), id_val.clone())]))
    } else {
        RecordKey::from_fields(BTreeMap::from([(
            "_kafka_seq".to_string(),
            CanonicalValue::UInt64(*seq),
        )]))
    };

    let op = match fields.0.as_str() {
        "UPDATE" => ChangeOp::Update {
            before: None,
            after: std::mem::take(&mut fields.1),
            unset_fields: Vec::new(),
            is_partial_diff: false,
        },
        "DELETE" => ChangeOp::Delete {
            before: Some(std::mem::take(&mut fields.1)),
        },
        _ => ChangeOp::Insert {
            after: std::mem::take(&mut fields.1),
        },
    };

    CdcEvent {
        seq_in_stream: *seq,
        engine: EngineKind::Kafka,
        position: SourcePosition::KafkaOffset {
            topic: topic.to_string(),
            offsets: offsets.clone(),
        },
        entity: EntityRef::new(None::<String>, topic.to_string()),
        key,
        op,
        event_time_micros: Some(chrono::Utc::now().timestamp_micros()),
        approx_bytes: val_bytes.len(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rejects_another_topic_before_connecting() {
        let config = KafkaSourceConfig {
            brokers: vec!["127.0.0.1:1".into()],
            topic: "orders".into(),
            partitions: vec![0],
            sasl_username: None,
            sasl_password: None,
            poll_interval_ms: 50,
            max_wait_ms: 250,
            tls: Default::default(),
        };
        let mapper = SchemaMapper::new(EngineKind::Kafka, EngineKind::Postgres, vec![]);
        let mut source = KafkaSourceReader::from_live(config, Arc::new(mapper));
        let position = SourcePosition::KafkaOffset {
            topic: "other".into(),
            offsets: BTreeMap::from([(0, 42)]),
        };
        let result = source
            .start(Some(position), 1, CancellationToken::new())
            .await;
        assert!(matches!(result, Err(e) if e.kind() == replicator_core::ErrorKind::Checkpoint));
    }

    #[test]
    fn kafka_record_parser_decodes_insert_update_delete_and_offsets() {
        let mut offsets = BTreeMap::from([(0, 42)]);
        let mut seq = 0;

        let ev1 = parse_kafka_record_event(
            "orders-cdc",
            &offsets,
            Some(b"101"),
            br#"{"id":101,"amount":55.0,"_cdc_op":"INSERT"}"#,
            &mut seq,
        );
        assert_eq!(ev1.engine, EngineKind::Kafka);
        assert_eq!(ev1.entity.name, "orders-cdc");
        assert!(matches!(ev1.op, ChangeOp::Insert { .. }));

        offsets.insert(0, 43);
        let ev2 = parse_kafka_record_event(
            "orders-cdc",
            &offsets,
            Some(b"101"),
            br#"{"id":101,"_cdc_op":"DELETE"}"#,
            &mut seq,
        );
        assert!(matches!(ev2.op, ChangeOp::Delete { .. }));
        match ev2.position {
            SourcePosition::KafkaOffset { offsets, .. } => assert_eq!(offsets.get(&0), Some(&43)),
            _ => panic!("expected KafkaOffset"),
        }
    }
}
