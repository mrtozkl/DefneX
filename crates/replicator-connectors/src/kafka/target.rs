use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use replicator_core::{
    BatchApplyOutcome, EngineKind, KafkaTargetConfig, MappedBatch, MappedChangeOp, ReplicatorError,
    Result, TargetWriter,
};
use rskafka::client::partition::{Compression, UnknownTopicHandling};
use rskafka::client::{Client, ClientBuilder, Credentials, SaslConfig};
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
        let mut builder = ClientBuilder::new(config.brokers.clone());
        if let (Some(user), Some(pass)) = (&config.sasl_username, &config.sasl_password) {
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

        for (topic, records) in per_topic {
            let part_client = self
                .client
                .partition_client(&topic, 0, UnknownTopicHandling::Retry)
                .await
                .map_err(|e| {
                    ReplicatorError::transient(format!(
                        "Kafka partition_client('{topic}', 0) failed: {e}"
                    ))
                })?;

            part_client
                .produce(records, compression)
                .await
                .map_err(|e| {
                    ReplicatorError::transient(format!("Kafka produce to '{topic}' failed: {e}"))
                })?;
        }

        Ok(BatchApplyOutcome {
            applied_events: batch.records.len(),
            upserts,
            deletes,
        })
    }
}
