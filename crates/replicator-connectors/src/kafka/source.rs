use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use replicator_core::{
    CanonicalValue, CdcEvent, CdcSourceReader, ChangeOp, EngineKind, EntityRef, KafkaSourceConfig,
    NoopAckHandle, RecordKey, ReplicatorError, Result, SchemaMapper, SnapshotMode, SourcePosition,
    SourceStream, TableMappingConfig,
};
use rskafka::client::partition::{OffsetAt, PartitionClient, UnknownTopicHandling};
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
    fn snapshot_identity(&self) -> Result<String> {
        let cfg = &self.config;
        Ok(serde_json::to_string(&(
            "kafka",
            &cfg.brokers,
            &cfg.topic,
            &cfg.partitions,
            &cfg.sasl_username,
        ))?)
    }

    fn engine(&self) -> EngineKind {
        EngineKind::Kafka
    }

    async fn start(
        &mut self,
        resume_from: Option<SourcePosition>,
        channel_capacity: usize,
        cancel: CancellationToken,
    ) -> Result<SourceStream> {
        self.open(resume_from, false, channel_capacity, cancel)
            .await
            .map(|v| v.0)
    }

    async fn open_snapshot(
        &mut self,
        _mode: SnapshotMode,
        _mappings: &[TableMappingConfig],
        capacity: usize,
        cancel: CancellationToken,
    ) -> Result<Option<(SourceStream, Option<SourcePosition>)>> {
        self.open(None, true, capacity, cancel).await.map(Some)
    }
}

struct Partition {
    id: i32,
    client: PartitionClient,
    empty_reads: u8,
}

fn start_offset(saved: Option<i64>, earliest: i64, end: i64, id: i32) -> Result<i64> {
    if earliest < 0 || end < earliest {
        return Err(ReplicatorError::protocol(format!(
            "invalid Kafka offset range {earliest}..{end} for partition {id}"
        )));
    }
    let last = saved.unwrap_or(earliest - 1);
    if last < earliest - 1 || last >= end {
        return Err(ReplicatorError::checkpoint(format!(
            "Kafka partition {id} cannot resume after offset {last}, retained range is {earliest}..{end}"
        )));
    }
    Ok(last)
}

impl KafkaSourceReader {
    async fn open(
        &self,
        resume: Option<SourcePosition>,
        snapshot: bool,
        capacity: usize,
        cancel: CancellationToken,
    ) -> Result<(SourceStream, Option<SourcePosition>)> {
        self.config.validate()?;
        let topic = self.config.topic.clone();
        let resuming = resume.is_some();
        let mut offsets = match resume {
            Some(SourcePosition::KafkaOffset {
                topic: saved,
                offsets,
            }) if saved == topic => offsets,
            Some(_) => {
                return Err(ReplicatorError::checkpoint(format!(
                    "checkpoint does not belong to Kafka topic '{topic}'"
                )))
            }
            None => BTreeMap::new(),
        };
        let ids = if self.config.partitions.is_empty() {
            vec![0]
        } else {
            self.config.partitions.clone()
        };
        if ids.iter().any(|&id| id < 0)
            || ids.iter().collect::<std::collections::BTreeSet<_>>().len() != ids.len()
        {
            return Err(ReplicatorError::config(
                "Kafka partitions must be unique and non-negative",
            ));
        }
        if resuming
            && (offsets.len() != ids.len() || ids.iter().any(|id| !offsets.contains_key(id)))
        {
            return Err(ReplicatorError::checkpoint(
                "Kafka partition assignment changed. Reconcile offsets before changing workers",
            ));
        }
        let prepare = async {
            let client = super::security::connect(
                &self.config.brokers,
                &self.config.tls,
                self.config.sasl_username.as_deref(),
                self.config.sasl_password.as_deref(),
            )
            .await?;
            let mut parts = Vec::new();
            let mut ends = BTreeMap::new();
            for id in ids {
                let error = |e| {
                    ReplicatorError::transient(format!(
                        "Kafka metadata for '{topic}' partition {id}: {e}"
                    ))
                };
                let pc = client
                    .partition_client(&topic, id, UnknownTopicHandling::Error)
                    .await
                    .map_err(error)?;
                let first = pc.get_offset(OffsetAt::Earliest).await.map_err(error)?;
                let end = pc.get_offset(OffsetAt::Latest).await.map_err(error)?;
                offsets.insert(id, start_offset(offsets.get(&id).copied(), first, end, id)?);
                ends.insert(id, end - 1);
                parts.push(Partition {
                    id,
                    client: pc,
                    empty_reads: 0,
                });
            }
            Ok::<_, ReplicatorError>((parts, ends))
        };
        let (mut parts, ends) = tokio::select! {
            _ = cancel.cancelled() => return Err(ReplicatorError::cancelled("Kafka startup cancelled")),
            result = prepare => result?,
        };
        let boundary = snapshot.then(|| SourcePosition::KafkaOffset {
            topic: topic.clone(),
            offsets: ends.clone(),
        });
        let final_position = boundary.clone();
        let max_wait = self.config.max_wait_ms;
        let poll_interval = Duration::from_millis(self.config.poll_interval_ms.max(25));
        let (tx, rx) = mpsc::channel(capacity.max(1));
        tokio::spawn(async move {
            let read = async {
                let mut seq = 0;
                loop {
                    let mut active = false;
                    for part in &mut parts {
                        let id = part.id;
                        if snapshot && offsets[&id] >= ends[&id] {
                            continue;
                        }
                        active = true;
                        let next = offsets[&id] + 1;
                        let (records, _) = part
                            .client
                            .fetch_records(next, 1..1_048_576, max_wait)
                            .await
                            .map_err(|err| {
                                ReplicatorError::transient(format!(
                                    "Kafka fetch_records('{topic}', {id}) failed: {err}"
                                ))
                            })?;
                        if snapshot && records.is_empty() {
                            part.empty_reads += 1;
                            if part.empty_reads >= 3 {
                                return Err(ReplicatorError::transient(format!("Kafka partition {id} stalled before snapshot end at offset {next}")));
                            }
                            tokio::time::sleep(poll_interval).await;
                            continue;
                        }
                        part.empty_reads = 0;
                        for item in records {
                            if snapshot && item.offset > ends[&id] {
                                // A compacted gap can span the captured end.
                                offsets.insert(id, ends[&id]);
                                break;
                            }
                            offsets.insert(id, item.offset);
                            let Some(value) = item.record.value else {
                                continue;
                            };
                            // Only clean EOF publishes this boundary, including empty
                            // partitions and trailing tombstones.
                            let position = final_position.clone().unwrap_or_else(|| {
                                SourcePosition::KafkaOffset {
                                    topic: topic.clone(),
                                    offsets: offsets.clone(),
                                }
                            });
                            let event = decode_record(
                                &topic,
                                position,
                                Some((id, item.offset)),
                                item.record.key.as_deref(),
                                &value,
                                &mut seq,
                            );
                            if tx.send(Ok(event)).await.is_err() {
                                return Ok(());
                            }
                        }
                    }
                    if !active {
                        return Ok(());
                    }
                    if !snapshot {
                        tokio::time::sleep(poll_interval).await;
                    }
                }
            };
            tokio::select! {
                _ = cancel.cancelled() => (),
                _ = tx.closed() => (),
                result = read => if let Err(err) = result { let _ = tx.send(Err(err)).await; },
            }
        });
        Ok((
            SourceStream {
                events: rx,
                ack: Arc::new(NoopAckHandle),
            },
            boundary,
        ))
    }
}

pub fn parse_kafka_record_event(
    topic: &str,
    offsets: &BTreeMap<i32, i64>,
    key_bytes: Option<&[u8]>,
    val_bytes: &[u8],
    seq: &mut u64,
) -> CdcEvent {
    decode_record(
        topic,
        SourcePosition::KafkaOffset {
            topic: topic.to_string(),
            offsets: offsets.clone(),
        },
        None,
        key_bytes,
        val_bytes,
        seq,
    )
}

fn decode_record(
    topic: &str,
    position: SourcePosition,
    origin: Option<(i32, i64)>,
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
    } else if let Some((partition, offset)) = origin {
        RecordKey::from_fields(BTreeMap::from([
            (
                "_kafka_topic".into(),
                CanonicalValue::String(topic.to_string()),
            ),
            (
                "_kafka_partition".into(),
                CanonicalValue::Int64(partition.into()),
            ),
            ("_kafka_offset".into(), CanonicalValue::Int64(offset)),
        ]))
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
        position,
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

    #[test]
    fn validates_retained_offsets_before_fetch() {
        assert_eq!(start_offset(None, 0, 0, 0).unwrap(), -1);
        assert_eq!(start_offset(None, 10, 15, 1).unwrap(), 9);
        assert_eq!(start_offset(Some(14), 10, 15, 1).unwrap(), 14);
        assert!(start_offset(Some(8), 10, 15, 1).is_err());
        assert!(start_offset(Some(15), 10, 15, 1).is_err());
        assert!(start_offset(None, 9, 2, 1).is_err());
    }

    #[tokio::test]
    #[ignore = "requires DEFNEX_TEST_KAFKA on a disposable broker"]
    async fn kafka_live_snapshot_and_resume() {
        use rskafka::client::partition::Compression;
        use rskafka::client::ClientBuilder;
        use rskafka::record::Record;
        let broker = std::env::var("DEFNEX_TEST_KAFKA").unwrap();
        let topic = format!("defnex-scan-{}", chrono::Utc::now().timestamp_micros());
        let client = ClientBuilder::new(vec![broker.clone()])
            .build()
            .await
            .unwrap();
        client
            .controller_client()
            .unwrap()
            .create_topic(&topic, 3, 1, 10000)
            .await
            .unwrap();
        let p0 = client
            .partition_client(&topic, 0, UnknownTopicHandling::Retry)
            .await
            .unwrap();
        let p1 = client
            .partition_client(&topic, 1, UnknownTopicHandling::Retry)
            .await
            .unwrap();
        let record = |value: Option<&str>| Record {
            key: None,
            value: value.map(|s| s.as_bytes().to_vec()),
            headers: Default::default(),
            timestamp: chrono::Utc::now(),
        };
        let cfg = KafkaSourceConfig {
            brokers: vec![broker],
            topic: topic.clone(),
            partitions: vec![0, 1, 2],
            sasl_username: None,
            sasl_password: None,
            poll_interval_ms: 25,
            max_wait_ms: 100,
            tls: Default::default(),
        };
        let mapper = SchemaMapper::new(EngineKind::Kafka, EngineKind::Postgres, vec![]);
        let mut source = KafkaSourceReader::from_live(cfg, Arc::new(mapper));
        let token = CancellationToken::new();
        let (mut empty, initial) = source
            .open_snapshot(SnapshotMode::InitialOnly, &[], 1, token.clone())
            .await
            .unwrap()
            .unwrap();
        assert!(empty.events.recv().await.is_none());
        assert_eq!(
            initial,
            Some(SourcePosition::KafkaOffset {
                topic: topic.clone(),
                offsets: BTreeMap::from([(0, -1), (1, -1), (2, -1)])
            })
        );
        p0.produce(
            vec![record(Some("one")), record(None)],
            Compression::NoCompression,
        )
        .await
        .unwrap();
        p1.produce(vec![record(Some("two"))], Compression::NoCompression)
            .await
            .unwrap();
        // Two independently checkpointed readers divide one topic. Reordering
        // the configured list does not change the assignment.
        for (index, expected) in [(0, vec![0, 2]), (1, vec![1])] {
            let assignment = replicator_core::JobSourceOptions {
                partitions: vec![2, 0, 1],
                partition_workers: Some(2),
                partition_index: Some(index),
                ..Default::default()
            };
            let mut cfg = source.config.clone();
            cfg.partitions = assignment.assigned_partitions().unwrap();
            let mut worker = KafkaSourceReader::from_live(cfg, source._mapper.clone());
            let (mut rows, cut) = worker
                .open_snapshot(SnapshotMode::InitialOnly, &[], 2, token.clone())
                .await
                .unwrap()
                .unwrap();
            assert!(rows.events.recv().await.unwrap().is_ok());
            assert!(rows.events.recv().await.is_none());
            let Some(SourcePosition::KafkaOffset { ref offsets, .. }) = cut else {
                panic!("missing partition boundary")
            };
            assert_eq!(offsets.keys().copied().collect::<Vec<_>>(), expected);
            assert!(source.start(cut, 1, token.clone()).await.is_err());
        }
        let (mut scan, boundary) = source
            .open_snapshot(SnapshotMode::InitialAndCdc, &[], 1, token.clone())
            .await
            .unwrap()
            .unwrap();
        p1.produce(
            vec![record(Some("three")), record(Some("four"))],
            Compression::NoCompression,
        )
        .await
        .unwrap();
        let first = scan.events.recv().await.unwrap().unwrap();
        let second = scan.events.recv().await.unwrap().unwrap();
        assert_ne!(first.key, second.key);
        assert!(scan.events.recv().await.is_none());
        assert_eq!(
            boundary,
            Some(SourcePosition::KafkaOffset {
                topic: topic.clone(),
                offsets: BTreeMap::from([(0, 1), (1, 0), (2, -1)])
            })
        );
        assert_eq!(Some(second.position), boundary);
        let mut live = source.start(boundary, 1, token.clone()).await.unwrap();
        async fn receive(stream: &mut SourceStream) -> CdcEvent {
            tokio::time::timeout(Duration::from_secs(5), stream.events.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
        }
        let third = receive(&mut live).await;
        let fourth = receive(&mut live).await;
        assert_ne!(first.key, third.key);
        assert_ne!(second.key, third.key);
        assert_eq!(
            fourth.position,
            SourcePosition::KafkaOffset {
                topic,
                offsets: BTreeMap::from([(0, 1), (1, 2), (2, -1)])
            }
        );
        drop(live);
        let mut restarted = source
            .start(Some(third.position), 1, token.clone())
            .await
            .unwrap();
        let replay = receive(&mut restarted).await;
        assert_eq!(
            (replay.position, replay.key, replay.op),
            (fourth.position, fourth.key, fourth.op)
        );
        token.cancel();
    }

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
