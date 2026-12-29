use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use replicator_core::{
    BatchApplyOutcome, EngineKind, KafkaTargetConfig, MappedBatch, MappedChangeOp, ReplicatorError,
    Result, TargetWriter,
};
use rskafka::client::partition::{Compression, UnknownTopicHandling};
use rskafka::client::Client;
use rskafka::record::Record;
use serde_json::{json, Value};

use crate::s3::target::canonical_map_to_json;

/// Apache Kafka producer target writer using pure-Rust `rskafka`.
pub struct KafkaTargetWriter {
    config: KafkaTargetConfig,
    client: Arc<Client>,
}

impl KafkaTargetWriter {
    pub async fn connect(config: KafkaTargetConfig) -> Result<Self> {
        config.validate()?;
        let client = super::security::producer(
            &config.brokers,
            &config.tls,
            config.sasl_username.as_deref(),
            config.sasl_password.as_deref(),
        )
        .await?;

        Ok(Self {
            config,
            client: Arc::new(client),
        })
    }
}

#[async_trait]
impl TargetWriter for KafkaTargetWriter {
    fn engine(&self) -> EngineKind {
        EngineKind::Kafka
    }

    async fn apply_batch(&self, batch: &MappedBatch) -> Result<BatchApplyOutcome> {
        if batch.records.is_empty() {
            return Ok(BatchApplyOutcome::default());
        }

        let mut per_topic: BTreeMap<String, Vec<Record>> = BTreeMap::new();
        let mut upserts = 0usize;
        let mut deletes = 0usize;

        for rec in &batch.records {
            let topic = self
                .config
                .topic
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(&rec.target_entity.name)
                .to_string();

            let payload_val = match &rec.op {
                MappedChangeOp::Insert { after } => {
                    upserts += 1;
                    let mut m = canonical_map_to_json(after);
                    m.insert("_cdc_op".to_string(), json!("INSERT"));
                    m.insert("_cdc_batch_seq".to_string(), json!(batch.batch_seq));
                    Value::Object(m)
                }
                MappedChangeOp::Update { after, .. } => {
                    upserts += 1;
                    let mut m = canonical_map_to_json(after);
                    m.insert("_cdc_op".to_string(), json!("UPDATE"));
                    m.insert("_cdc_batch_seq".to_string(), json!(batch.batch_seq));
                    Value::Object(m)
                }
                MappedChangeOp::Delete { .. } => {
                    deletes += 1;
                    let mut m = canonical_map_to_json(&rec.key.fields);
                    m.insert("_cdc_op".to_string(), json!("DELETE"));
                    m.insert("_cdc_batch_seq".to_string(), json!(batch.batch_seq));
                    Value::Object(m)
                }
            };

            let value_bytes = serde_json::to_vec(&payload_val)?;
            per_topic.entry(topic).or_default().push(Record {
                key: Some(rec.document_id.as_bytes().to_vec()),
                value: Some(value_bytes),
                headers: BTreeMap::new(),
                timestamp: Utc::now(),
            });
        }

        let compression = if self.config.compression.eq_ignore_ascii_case("none") {
            Compression::NoCompression
        } else {
            Compression::Snappy
        };

        // Resolve all topics before the first send. A lookup failure cannot
        // leave an already published prefix of a multi-topic batch.
        let mut ready = Vec::with_capacity(per_topic.len());
        for (topic, records) in per_topic {
            let part_client = self
                .client
                .partition_client(&topic, 0, UnknownTopicHandling::Error)
                .await
                .map_err(|e| {
                    ReplicatorError::transient(format!(
                        "Kafka partition_client('{topic}', 0) failed: {e}"
                    ))
                })?;

            ready.push((part_client, records));
        }

        for (partition, records) in ready {
            let count = records.len();
            let offsets = partition.produce(records, compression).await.map_err(|e| {
                ReplicatorError::checkpoint(
                    "Kafka delivery outcome unknown. Review topic offsets before resuming",
                )
                .with_source(e)
            })?;
            if offsets.len() != count {
                return Err(ReplicatorError::checkpoint(
                    "Kafka returned an incomplete set of offsets",
                ));
            }
        }

        Ok(BatchApplyOutcome {
            applied_events: batch.records.len(),
            upserts,
            deletes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use replicator_core::{
        CanonicalValue, EntityRef, MappedRecord, MappingDirection, RecordKey, SourcePosition,
    };
    use rskafka::client::partition::OffsetAt;

    #[tokio::test]
    #[ignore = "needs a disposable Kafka broker with automatic topic creation disabled"]
    async fn kafka_live_producer_checks_topics_before_sending() {
        let broker = std::env::var("DEFNEX_TEST_KAFKA").unwrap();
        let topic = format!("defnex-produce-{}", Utc::now().timestamp_micros());
        let client = rskafka::client::ClientBuilder::new(vec![broker.clone()])
            .build()
            .await
            .unwrap();
        client
            .controller_client()
            .unwrap()
            .create_topic(&topic, 1, 1, 10000)
            .await
            .unwrap();
        let partition = client
            .partition_client(&topic, 0, UnknownTopicHandling::Retry)
            .await
            .unwrap();
        let target = KafkaTargetWriter::connect(KafkaTargetConfig {
            brokers: vec![broker],
            topic: None,
            compression: "none".into(),
            tls: Default::default(),
            sasl_username: None,
            sasl_password: None,
        })
        .await
        .unwrap();
        let position = SourcePosition::PostgresLsn {
            commit_lsn: 7,
            op_seq_in_tx: 0,
            slot: "orders".into(),
        };
        let fields = BTreeMap::from([("id".into(), CanonicalValue::Int64(7))]);
        let row = MappedRecord {
            direction: MappingDirection::R2D,
            target_entity: EntityRef::new(None::<String>, topic.clone()),
            key: RecordKey::from_fields(fields.clone()),
            key_columns: vec!["id".into()],
            document_id: "7".into(),
            op: MappedChangeOp::Insert { after: fields },
            position: position.clone(),
            event_time_micros: None,
        };
        let mut missing = row.clone();
        missing.target_entity.name = format!("{topic}-missing");
        let mut batch = MappedBatch {
            batch_seq: 1,
            records: vec![row, missing],
            high_watermark: position,
            byte_size_estimate: 20,
        };
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            target.apply_batch(&batch),
        )
        .await
        .unwrap();
        assert_eq!(
            result.unwrap_err().kind(),
            replicator_core::ErrorKind::Transient
        );
        assert_eq!(partition.get_offset(OffsetAt::Latest).await.unwrap(), 0);
        batch.records.pop();
        assert_eq!(target.apply_batch(&batch).await.unwrap().applied_events, 1);
        assert_eq!(partition.get_offset(OffsetAt::Latest).await.unwrap(), 1);
    }
}
