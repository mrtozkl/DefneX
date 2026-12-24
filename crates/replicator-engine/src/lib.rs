pub mod batcher;
pub mod checkpoint;
pub mod dlq;
pub mod metrics;
pub mod pipeline;

pub use batcher::BatchAccumulator;
pub use checkpoint::{compute_checkpoint_crc32, FileCheckpointStore, InMemoryCheckpointStore};
pub use metrics::{MetricsRegistry, PipelineMetrics};
pub use pipeline::{PipelineRunOptions, PipelineRunner, PipelineStats, PipelineStopReason};

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use replicator_core::{
        AckHandle, BatchApplyOutcome, CanonicalValue, CdcEvent, CdcSourceReader, ChangeOp,
        CheckpointRecord, CheckpointStore, EngineConfig, EngineKind, EntityRef, ErrorKind,
        MappedBatch, RecordKey, ReplicatorError, Result, SchemaMapper, SourcePosition,
        SourceStream, TargetWriter, VBucketCursor, CHECKPOINT_SCHEMA_VERSION,
    };
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    use super::*;

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(prefix: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(1);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let pid = std::process::id();
            let path = std::env::temp_dir().join(format!("{prefix}_{pid}_{n}"));
            fs::create_dir_all(&path).expect("create temp dir");
            Self { path }
        }

        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn make_pg_event(seq: u64, commit_lsn: u64, op_seq: u32, payload: &str) -> CdcEvent {
        CdcEvent {
            seq_in_stream: seq,
            engine: EngineKind::Postgres,
            entity: EntityRef::new(Some("public"), "items"),
            key: RecordKey::from_fields(BTreeMap::from([(
                "id".to_string(),
                CanonicalValue::Int64(seq as i64),
            )])),
            op: ChangeOp::Insert {
                after: BTreeMap::from([
                    ("id".to_string(), CanonicalValue::Int64(seq as i64)),
                    (
                        "payload".to_string(),
                        CanonicalValue::String(payload.to_string()),
                    ),
                ]),
            },
            position: SourcePosition::PostgresLsn {
                commit_lsn,
                op_seq_in_tx: op_seq,
                slot: "slot1".to_string(),
            },
            event_time_micros: Some(1_700_000_000_000_000 + seq as i64),
            approx_bytes: 0,
        }
        .with_computed_size()
    }

    fn make_checkpoint(batch_seq: u64, commit_lsn: u64, events_applied: u64) -> CheckpointRecord {
        let mut rec = CheckpointRecord {
            schema_version: CHECKPOINT_SCHEMA_VERSION,
            pipeline_id: "test-pipe".to_string(),
            batch_seq,
            position: SourcePosition::PostgresLsn {
                commit_lsn,
                op_seq_in_tx: 0,
                slot: "slot1".to_string(),
            },
            events_applied,
            updated_at_epoch_ms: 1_700_000_000_000,
            crc32: 0,
        };
        rec.crc32 = compute_checkpoint_crc32(&rec);
        rec
    }

    #[test]
    fn batch_accumulator_flushes_by_count_bytes_and_merges_watermarks() {
        let mut acc = BatchAccumulator::new(3, 10_000, None);
        assert!(acc.is_empty());
        assert_eq!(acc.len(), 0);
        assert_eq!(acc.byte_size_estimate(), 0);
        assert!(acc.flush().is_none());

        assert!(acc.push(make_pg_event(1, 100, 0, "a")).is_none());
        assert_eq!(acc.len(), 1);
        assert!(!acc.is_empty());
        assert!(acc.byte_size_estimate() > 0);

        assert!(acc.push(make_pg_event(2, 120, 1, "b")).is_none());
        let batch1 = acc
            .push(make_pg_event(3, 110, 9, "c"))
            .expect("3rd event triggers count flush");
        assert_eq!(batch1.batch_seq, 1);
        assert_eq!(batch1.events.len(), 3);
        assert_eq!(
            batch1.high_watermark,
            SourcePosition::PostgresLsn {
                commit_lsn: 120,
                op_seq_in_tx: 1,
                slot: "slot1".to_string(),
            }
        );
        assert!(acc.is_empty());
        assert_eq!(acc.byte_size_estimate(), 0);

        // Byte-size trigger
        let big_event = make_pg_event(4, 200, 0, &"x".repeat(512));
        let mut byte_acc = BatchAccumulator::new(100, 400, None);
        let batch_big = byte_acc
            .push(big_event)
            .expect("oversized event triggers byte-limit flush");
        assert_eq!(batch_big.batch_seq, 1);
        assert_eq!(batch_big.events.len(), 1);
        assert!(byte_acc.is_empty());

        // Partial manual flush & Couchbase per-vBucket watermark preservation
        let mut initial_vb = BTreeMap::new();
        initial_vb.insert(
            0,
            VBucketCursor {
                vbucket_uuid: 11,
                seqno: 5,
                snapshot_start: 1,
                snapshot_end: 10,
            },
        );
        let mut cb_acc = BatchAccumulator::new(
            10,
            1024 * 1024,
            Some(SourcePosition::CouchbaseDcp {
                vbuckets: initial_vb,
            }),
        );
        let mut vb7 = BTreeMap::new();
        vb7.insert(
            7,
            VBucketCursor {
                vbucket_uuid: 22,
                seqno: 99,
                snapshot_start: 90,
                snapshot_end: 100,
            },
        );
        let cb_ev = CdcEvent {
            seq_in_stream: 1,
            engine: EngineKind::Couchbase,
            entity: EntityRef::new(Some("bucket._default"), "docs"),
            key: RecordKey::from_document_id("d1"),
            op: ChangeOp::Delete { before: None },
            position: SourcePosition::CouchbaseDcp { vbuckets: vb7 },
            event_time_micros: None,
            approx_bytes: 64,
        };
        assert!(cb_acc.push(cb_ev).is_none());
        let cb_batch = cb_acc.flush().expect("partial flush");
        match cb_batch.high_watermark {
            SourcePosition::CouchbaseDcp { vbuckets } => {
                assert_eq!(vbuckets.get(&0).unwrap().seqno, 5);
                assert_eq!(vbuckets.get(&7).unwrap().seqno, 99);
            }
            other => panic!("unexpected watermark: {other:?}"),
        }
    }

    #[tokio::test]
    async fn newer_checkpoint_cannot_be_replaced_by_older_backup() {
        let dir = TempDir::new("version");
        let path = dir.path().join("orders.json");
        let store = FileCheckpointStore::new(&path);
        store.save(&make_checkpoint(1, 100, 1)).await.unwrap();
        store.save(&make_checkpoint(2, 200, 2)).await.unwrap();
        let newer = br#"{"schema_version":2,"position":{"engine":"FutureCursor"}}"#;
        fs::write(&path, newer).unwrap();
        let reopened = FileCheckpointStore::new(&path);
        assert!(reopened.load().await.is_err());
        assert!(reopened.save(&make_checkpoint(3, 300, 3)).await.is_err());
        assert_eq!(fs::read(path).unwrap(), newer);
    }

    #[tokio::test]
    async fn file_checkpoint_store_atomic_bak_recovery_reset_and_fencing() {
        let dir = TempDir::new("cp_test");
        let cp_path = dir.path().join("state").join("checkpoint.json");
        let store = FileCheckpointStore::new(&cp_path);

        assert!(store.load().await.unwrap().is_none());

        // Save batch 1 and batch 2 (triggers zero-gap .bak rotation)
        let rec1 = make_checkpoint(1, 1000, 10);
        store.save(&rec1).await.unwrap();
        assert_eq!(store.load().await.unwrap(), Some(rec1.clone()));

        let rec2 = make_checkpoint(2, 2000, 20);
        store.save(&rec2).await.unwrap();
        assert_eq!(store.load().await.unwrap(), Some(rec2.clone()));

        // Monotonic fencing rejects <= 2
        let regressive = make_checkpoint(2, 2500, 25);
        let err = store.save(&regressive).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Checkpoint);

        let older = make_checkpoint(1, 900, 5);
        let err = store.save(&older).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Checkpoint);

        // Fresh store instance also enforces disk fencing even without prior load()
        let fresh_store = FileCheckpointStore::new(&cp_path);
        let err = fresh_store.save(&regressive).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Checkpoint);

        // Corrupt primary -> recovers rec1 from .bak
        fs::write(&cp_path, b"{corrupt primary json!!!").unwrap();
        let recovered = FileCheckpointStore::new(&cp_path).load().await.unwrap();
        assert_eq!(recovered, Some(rec1.clone()));

        // Saving seq 3 after recovery must NOT overwrite valid .bak with corrupt primary,
        // and replaces corrupt primary cleanly.
        let rec3 = make_checkpoint(3, 3000, 30);
        FileCheckpointStore::new(&cp_path)
            .save(&rec3)
            .await
            .unwrap();
        assert_eq!(
            FileCheckpointStore::new(&cp_path).load().await.unwrap(),
            Some(rec3)
        );

        // Corrupt both primary and .bak -> CheckpointCorruption
        let mut bak_os = cp_path.as_os_str().to_os_string();
        bak_os.push(".bak");
        let bak_path = PathBuf::from(bak_os);
        fs::write(&cp_path, b"bad primary").unwrap();
        fs::write(&bak_path, b"bad backup").unwrap();
        let err = FileCheckpointStore::new(&cp_path).load().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::CheckpointCorruption);

        // Create stray .tmp.* and .bak.tmp files and verify reset() cleans everything
        let mut bak_tmp_os = cp_path.as_os_str().to_os_string();
        bak_tmp_os.push(".bak.tmp");
        let bak_tmp_path = PathBuf::from(bak_tmp_os);
        let mut stray_tmp_os = cp_path.as_os_str().to_os_string();
        stray_tmp_os.push(".tmp.9999.42");
        let stray_tmp_path = PathBuf::from(stray_tmp_os);

        fs::write(&bak_tmp_path, b"stale").unwrap();
        fs::write(&stray_tmp_path, b"stale").unwrap();

        store.reset().await.unwrap();
        assert!(!cp_path.exists());
        assert!(!bak_path.exists());
        assert_eq!(
            fs::symlink_metadata(&bak_tmp_path).unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
        assert!(!stray_tmp_path.exists());
        assert!(store.load().await.unwrap().is_none());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn checkpoint_reset_handles_windows_sharing_violations() {
        use std::os::windows::fs::OpenOptionsExt;

        let dir = TempDir::new("cp_sharing");
        let path = dir.path().join("orders.json");
        let store = FileCheckpointStore::new(&path);
        let first = make_checkpoint(1, 100, 1);
        let second = make_checkpoint(2, 200, 2);
        store.save(&first).await.unwrap();
        store.save(&second).await.unwrap();

        let tmp = dir.path().join("orders.json.bak.tmp");
        fs::write(&tmp, b"stale").unwrap();
        let handle = fs::OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(&tmp)
            .unwrap();
        let err = store.reset().await.unwrap_err();
        assert!(err.message.contains("orders.json.bak.tmp"));
        assert_eq!(store.load().await.unwrap(), Some(second));
        assert!(dir.path().join("orders.json.bak").exists());

        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(30));
            drop(handle);
        });
        store.reset().await.unwrap();
        release.join().unwrap();
        assert!(!tmp.exists());
        assert_eq!(store.load().await.unwrap(), None);
        store.save(&first).await.unwrap();
        assert_eq!(store.load().await.unwrap(), Some(first));
    }

    #[tokio::test]
    async fn in_memory_checkpoint_store_fencing_and_reset() {
        let store = InMemoryCheckpointStore::new();
        assert!(store.load().await.unwrap().is_none());

        let rec1 = make_checkpoint(1, 50, 5);
        store.save(&rec1).await.unwrap();
        assert_eq!(store.load().await.unwrap().unwrap().batch_seq, 1);

        let err = store.save(&make_checkpoint(1, 60, 6)).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Checkpoint);

        store.reset().await.unwrap();
        assert!(store.load().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn kafka_checkpoint_round_trips_partition_offsets_on_disk() {
        let dir = TempDir::new("kafka-offsets");
        let path = dir.path().join("checkpoint.json");
        let mut record = make_checkpoint(7, 0, 32);
        record.position = SourcePosition::KafkaOffset {
            topic: "orders".into(),
            offsets: BTreeMap::from([(0, -1), (2, 41), (10, 9_000_000_000)]),
        };
        record.crc32 = compute_checkpoint_crc32(&record);
        FileCheckpointStore::new(&path).save(&record).await.unwrap();
        let restored = FileCheckpointStore::new(&path).load().await.unwrap();
        assert_eq!(restored, Some(record));
    }

    struct ScriptedSource {
        events: Vec<Result<CdcEvent>>,
        seen_resume: Arc<Mutex<Vec<Option<SourcePosition>>>>,
        acked: Arc<Mutex<Vec<SourcePosition>>>,
        timeline: Arc<Mutex<Vec<String>>>,
        keep_open_after_events: bool,
    }

    impl ScriptedSource {
        fn new(events: Vec<Result<CdcEvent>>, timeline: Arc<Mutex<Vec<String>>>) -> Self {
            Self {
                events,
                seen_resume: Arc::new(Mutex::new(Vec::new())),
                acked: Arc::new(Mutex::new(Vec::new())),
                timeline,
                keep_open_after_events: false,
            }
        }
    }

    struct RecordingAck {
        acked: Arc<Mutex<Vec<SourcePosition>>>,
        timeline: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl AckHandle for RecordingAck {
        async fn acknowledge(&self, position: &SourcePosition) -> Result<()> {
            self.timeline.lock().unwrap().push("ack".to_string());
            self.acked.lock().unwrap().push(position.clone());
            Ok(())
        }
    }

    #[async_trait]
    impl CdcSourceReader for ScriptedSource {
        fn engine(&self) -> EngineKind {
            EngineKind::Postgres
        }

        async fn start(
            &mut self,
            resume_from: Option<SourcePosition>,
            channel_capacity: usize,
            _cancel: CancellationToken,
        ) -> Result<SourceStream> {
            self.seen_resume.lock().unwrap().push(resume_from.clone());
            let (tx, rx) = mpsc::channel(channel_capacity.max(1));
            let items: Vec<Result<CdcEvent>> = self
                .events
                .iter()
                .filter(|item| match (&resume_from, item) {
                    (
                        Some(SourcePosition::PostgresLsn {
                            commit_lsn: r_lsn,
                            op_seq_in_tx: r_op,
                            ..
                        }),
                        Ok(ev),
                    ) => match ev.position {
                        SourcePosition::PostgresLsn {
                            commit_lsn,
                            op_seq_in_tx,
                            ..
                        } => (commit_lsn, op_seq_in_tx) > (*r_lsn, *r_op),
                        _ => true,
                    },
                    _ => true,
                })
                .map(|r| match r {
                    Ok(ev) => Ok(ev.clone()),
                    Err(err) => Err(ReplicatorError::new(err.kind(), err.message.clone())),
                })
                .collect();

            let keep_open = self.keep_open_after_events;
            tokio::spawn(async move {
                for item in items {
                    if tx.send(item).await.is_err() {
                        return;
                    }
                }
                if keep_open {
                    tx.closed().await;
                }
            });

            Ok(SourceStream {
                events: rx,
                ack: Arc::new(RecordingAck {
                    acked: Arc::clone(&self.acked),
                    timeline: Arc::clone(&self.timeline),
                }),
            })
        }
    }

    struct ScriptedTarget {
        applied_seqs: Arc<Mutex<Vec<u64>>>,
        failures_remaining: AtomicUsize,
        fail_fatal: bool,
        timeline: Arc<Mutex<Vec<String>>>,
    }

    impl ScriptedTarget {
        fn new(timeline: Arc<Mutex<Vec<String>>>) -> Self {
            Self {
                applied_seqs: Arc::new(Mutex::new(Vec::new())),
                failures_remaining: AtomicUsize::new(0),
                fail_fatal: false,
                timeline,
            }
        }
    }

    #[async_trait]
    impl TargetWriter for ScriptedTarget {
        fn engine(&self) -> EngineKind {
            EngineKind::Postgres
        }

        async fn apply_batch(&self, batch: &MappedBatch) -> Result<BatchApplyOutcome> {
            self.timeline.lock().unwrap().push("apply".to_string());
            if self.fail_fatal {
                return Err(ReplicatorError::fatal("constraint violation"));
            }
            loop {
                let n = self.failures_remaining.load(Ordering::SeqCst);
                if n == 0 {
                    break;
                }
                if self
                    .failures_remaining
                    .compare_exchange(n, n - 1, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    return Err(ReplicatorError::transient("temporary target deadlock"));
                }
            }

            for rec in &batch.records {
                if let Some(CanonicalValue::Int64(id)) = rec.key.fields.get("id") {
                    self.applied_seqs.lock().unwrap().push(*id as u64);
                }
            }
            Ok(BatchApplyOutcome {
                applied_events: batch.records.len(),
                upserts: batch.records.len(),
                deletes: 0,
            })
        }
    }

    struct TimelineCheckpointStore {
        inner: Arc<dyn CheckpointStore>,
        timeline: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl CheckpointStore for TimelineCheckpointStore {
        async fn load(&self) -> Result<Option<CheckpointRecord>> {
            self.inner.load().await
        }

        async fn save(&self, record: &CheckpointRecord) -> Result<()> {
            self.timeline.lock().unwrap().push("checkpoint".to_string());
            self.inner.save(record).await
        }

        async fn reset(&self) -> Result<()> {
            self.inner.reset().await
        }
    }

    fn test_engine_config(batch_size: usize) -> EngineConfig {
        EngineConfig {
            batch_size,
            batch_timeout_ms: 50,
            channel_capacity: 64,
            max_batch_bytes: 1024 * 1024,
            flush_on_shutdown: true,
            max_retries: 3,
            retry_initial_ms: 1,
            retry_max_ms: 5,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn handover_replays_only_the_uncommitted_tail_and_preserves_batch_limits() {
        // A one-row channel makes it possible to request a reconnect precisely
        // when the third row is buffered but the second batch is incomplete.
        struct Handover {
            inner: ScriptedSource,
            ready: Option<tokio::sync::oneshot::Receiver<()>>,
        }
        #[async_trait]
        impl CdcSourceReader for Handover {
            fn engine(&self) -> EngineKind {
                EngineKind::Postgres
            }

            async fn wait_for_reconnect(&mut self) {
                match self.ready.take() {
                    Some(ready) => ready.await.unwrap(),
                    None => std::future::pending().await,
                }
            }

            async fn start(
                &mut self,
                resume: Option<SourcePosition>,
                capacity: usize,
                cancel: CancellationToken,
            ) -> Result<SourceStream> {
                if resume.is_some() {
                    return self.inner.start(resume, capacity, cancel).await;
                }
                let (tx, events) = mpsc::channel(1);
                let (signal, ready) = tokio::sync::oneshot::channel();
                self.ready = Some(ready);
                tokio::spawn(async move {
                    for seq in 1..=3 {
                        tx.send(Ok(make_pg_event(seq, 100, seq as u32 - 1, "value")))
                            .await
                            .unwrap();
                    }
                    drop(tx.reserve().await.unwrap());
                    signal.send(()).unwrap();
                    tx.closed().await;
                });
                Ok(SourceStream {
                    events,
                    ack: Arc::new(RecordingAck {
                        acked: self.inner.acked.clone(),
                        timeline: self.inner.timeline.clone(),
                    }),
                })
            }
        }
        let timeline = Arc::new(Mutex::new(Vec::new()));
        let mut source = Handover {
            inner: ScriptedSource::new(
                (1..=5)
                    .map(|n| Ok(make_pg_event(n, 100, n as u32 - 1, "value")))
                    .collect(),
                timeline.clone(),
            ),
            ready: None,
        };
        let target = ScriptedTarget::new(timeline);
        let store = Arc::new(InMemoryCheckpointStore::new());
        let mapper = SchemaMapper::new(EngineKind::Postgres, EngineKind::Postgres, vec![]);
        let mut cfg = test_engine_config(2);
        cfg.batch_timeout_ms = 60_000;
        let runner = PipelineRunner::new(cfg, "rotate", Arc::new(mapper), store.clone());
        let options = PipelineRunOptions {
            max_batches: Some(2),
            ..Default::default()
        };
        let stats = tokio::time::timeout(
            Duration::from_secs(3),
            runner.run(&mut source, &target, CancellationToken::new(), options),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(stats.stop_reason, PipelineStopReason::MaxBatchesReached);
        assert_eq!((stats.events_applied, stats.batches_committed), (4, 2));
        assert_eq!(*target.applied_seqs.lock().unwrap(), vec![1, 2, 3, 4]);
        assert_eq!(
            *source.inner.seen_resume.lock().unwrap(),
            vec![Some(make_pg_event(2, 100, 1, "value").position)]
        );
        let saved = store.load().await.unwrap().unwrap();
        assert_eq!((saved.batch_seq, saved.events_applied), (2, 4));
        assert_eq!(saved.position, make_pg_event(4, 100, 3, "value").position);
        assert_eq!(source.inner.acked.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn lost_ownership_blocks_retry_even_with_dlq_enabled() {
        struct LostOnRetry(AtomicU64);
        #[async_trait]
        impl CheckpointStore for LostOnRetry {
            async fn verify_ownership(&self) -> Result<()> {
                if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                    Ok(())
                } else {
                    Err(ReplicatorError::checkpoint("lost owner"))
                }
            }
            async fn load(&self) -> Result<Option<CheckpointRecord>> {
                Ok(None)
            }
            async fn save(&self, _: &CheckpointRecord) -> Result<()> {
                panic!("a stale worker cannot advance the cursor")
            }
            async fn reset(&self) -> Result<()> {
                unreachable!()
            }
        }
        let dir = TempDir::new("lost-owner");
        let path = dir.path().join("dlq.jsonl");
        let mut cfg = test_engine_config(1);
        cfg.dlq.enabled = true;
        cfg.dlq.path = Some(path.clone());
        let mapper = SchemaMapper::new(EngineKind::Postgres, EngineKind::Postgres, vec![]);
        let store = Arc::new(LostOnRetry(AtomicU64::new(0)));
        let runner = PipelineRunner::new(cfg, "stale", Arc::new(mapper), store).with_dlq_key(
            Arc::new(replicator_core::protected::RecordKey::ephemeral().unwrap()),
        );
        let timeline = Arc::new(Mutex::new(Vec::new()));
        let mut source =
            ScriptedSource::new(vec![Ok(make_pg_event(1, 10, 0, "a"))], timeline.clone());
        let target = ScriptedTarget::new(timeline);
        target.failures_remaining.store(1, Ordering::SeqCst);
        let error = runner
            .run(
                &mut source,
                &target,
                CancellationToken::new(),
                Default::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Checkpoint);
        assert!(source.acked.lock().unwrap().is_empty());
        assert!(target.applied_seqs.lock().unwrap().is_empty());
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn pipeline_enforces_fencing_retries_transient_and_flushes_eof_tail() {
        let dir = TempDir::new("pipe_fence");
        let cp_path = dir.path().join("cp.json");
        let timeline = Arc::new(Mutex::new(Vec::new()));

        let file_store = Arc::new(FileCheckpointStore::new(&cp_path));
        let store: Arc<dyn CheckpointStore> = Arc::new(TimelineCheckpointStore {
            inner: file_store.clone(),
            timeline: Arc::clone(&timeline),
        });
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::Postgres,
            EngineKind::Postgres,
            vec![],
        ));
        let reg = MetricsRegistry::new();
        let metrics = reg.register("pipe-1", "postgres", "postgres");
        let runner =
            PipelineRunner::new(test_engine_config(2), "pipe-1", mapper, Arc::clone(&store))
                .with_metrics(metrics.clone());

        let events = vec![
            Ok(make_pg_event(1, 10, 0, "e1")),
            Ok(make_pg_event(2, 20, 0, "e2")),
            Ok(make_pg_event(3, 30, 0, "e3")), // partial tail batch on EOF
        ];
        let mut source = ScriptedSource::new(events, Arc::clone(&timeline));
        let target = ScriptedTarget::new(Arc::clone(&timeline));
        target.failures_remaining.store(2, Ordering::SeqCst);

        let stats = runner
            .run(
                &mut source,
                &target,
                CancellationToken::new(),
                PipelineRunOptions::default(),
            )
            .await
            .unwrap();

        assert_eq!(stats.stop_reason, PipelineStopReason::SourceEof);
        assert_eq!(stats.batches_committed, 2);
        assert_eq!(stats.events_applied, 3);
        assert_eq!(*target.applied_seqs.lock().unwrap(), vec![1, 2, 3]);
        assert_eq!(
            file_store.load().await.unwrap().unwrap().position,
            SourcePosition::PostgresLsn {
                commit_lsn: 30,
                op_seq_in_tx: 0,
                slot: "slot1".to_string(),
            }
        );

        assert_eq!(metrics.retries.load(Ordering::Relaxed), 2);
        let bytes: usize = source
            .events
            .iter()
            .map(|e| e.as_ref().unwrap().approx_bytes)
            .sum();
        assert_eq!(metrics.applied_bytes.load(Ordering::Relaxed), bytes as u64);
        let rendered = reg.render_prometheus();
        for name in [
            "checkpoint_age_seconds",
            "last_write_timestamp_seconds",
            "replication_lag_seconds",
        ] {
            assert!(rendered.contains(&format!("defnex_{name}{{pipeline_id=\"pipe-1\"")));
        }

        // Verify strict ordering: batch 1 retried apply 3x, then checkpoint, then ack; batch 2 apply, checkpoint, ack
        let tl = timeline.lock().unwrap().clone();
        assert_eq!(
            tl,
            vec![
                "apply",
                "apply",
                "apply",
                "checkpoint",
                "ack",
                "apply",
                "checkpoint",
                "ack"
            ]
        );
    }

    #[tokio::test]
    async fn pipeline_fatal_target_failure_does_not_advance_checkpoint() {
        let timeline = Arc::new(Mutex::new(Vec::new()));
        let mem_store = Arc::new(InMemoryCheckpointStore::new());
        let pre = make_checkpoint(1, 100, 2);
        mem_store.save(&pre).await.unwrap();

        let store: Arc<dyn CheckpointStore> = Arc::new(TimelineCheckpointStore {
            inner: mem_store.clone(),
            timeline: Arc::clone(&timeline),
        });
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::Postgres,
            EngineKind::Postgres,
            vec![],
        ));
        let runner = PipelineRunner::new(test_engine_config(2), &pre.pipeline_id, mapper, store);

        let mut source = ScriptedSource::new(
            vec![
                Ok(make_pg_event(3, 200, 0, "e3")),
                Ok(make_pg_event(4, 300, 0, "e4")),
            ],
            Arc::clone(&timeline),
        );
        let mut target = ScriptedTarget::new(Arc::clone(&timeline));
        target.fail_fatal = true;

        let err = runner
            .run(
                &mut source,
                &target,
                CancellationToken::new(),
                PipelineRunOptions::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Fatal);

        // Checkpoint remained at pre (batch_seq = 1), ack was never called
        assert_eq!(mem_store.load().await.unwrap(), Some(pre));
        assert!(source.acked.lock().unwrap().is_empty());
        assert_eq!(*timeline.lock().unwrap(), vec!["apply"]);
    }

    #[tokio::test]
    async fn pipeline_propagates_source_error_instead_of_eof() {
        let timeline = Arc::new(Mutex::new(Vec::new()));
        let store: Arc<dyn CheckpointStore> = Arc::new(InMemoryCheckpointStore::new());
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::Postgres,
            EngineKind::Postgres,
            vec![],
        ));
        let runner = PipelineRunner::new(
            test_engine_config(5),
            "pipe-src-err",
            mapper,
            Arc::clone(&store),
        );

        let mut source = ScriptedSource::new(
            vec![
                Ok(make_pg_event(1, 10, 0, "e1")),
                Err(ReplicatorError::protocol("corrupt WAL frame")),
            ],
            Arc::clone(&timeline),
        );
        let target = ScriptedTarget::new(Arc::clone(&timeline));

        let err = runner
            .run(
                &mut source,
                &target,
                CancellationToken::new(),
                PipelineRunOptions::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Protocol);
        assert!(store.load().await.unwrap().is_none());
        assert!(target.applied_seqs.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn pipeline_stop_and_restart_resumes_from_checkpoint_without_skipping() {
        let dir = TempDir::new("pipe_resume");
        let cp_path = dir.path().join("resume_cp.json");
        let store: Arc<dyn CheckpointStore> = Arc::new(FileCheckpointStore::new(&cp_path));
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::Postgres,
            EngineKind::Postgres,
            vec![],
        ));
        let runner = PipelineRunner::new(
            test_engine_config(2),
            "pipe-resume",
            mapper,
            Arc::clone(&store),
        );

        let all_events = vec![
            make_pg_event(1, 10, 0, "e1"),
            make_pg_event(2, 10, 1, "e2"),
            make_pg_event(3, 10, 2, "e3"),
            make_pg_event(4, 20, 0, "e4"),
            make_pg_event(5, 20, 1, "e5"),
        ];
        let timeline = Arc::new(Mutex::new(Vec::new()));
        let target = ScriptedTarget::new(Arc::clone(&timeline));

        // Run 1: stop after 1 batch (2 events: seq 1, 2)
        let mut src1 = ScriptedSource::new(
            all_events.iter().cloned().map(Ok).collect(),
            Arc::clone(&timeline),
        );
        let stats1 = runner
            .run(
                &mut src1,
                &target,
                CancellationToken::new(),
                PipelineRunOptions {
                    max_batches: Some(1),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(stats1.stop_reason, PipelineStopReason::MaxBatchesReached);
        assert_eq!(stats1.batches_committed, 1);
        assert_eq!(stats1.events_applied, 2);

        // Run 2: resume from checkpoint -> receives seq 3, 4, 5 (including same-LSN op 2!)
        let mut src2 = ScriptedSource::new(
            all_events.into_iter().map(Ok).collect(),
            Arc::clone(&timeline),
        );
        let stats2 = runner
            .run(
                &mut src2,
                &target,
                CancellationToken::new(),
                PipelineRunOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(stats2.stop_reason, PipelineStopReason::SourceEof);
        assert_eq!(stats2.batches_committed, 2);
        assert_eq!(stats2.events_applied, 3);
        assert_eq!(*target.applied_seqs.lock().unwrap(), vec![1, 2, 3, 4, 5]);
        assert_eq!(
            src2.seen_resume.lock().unwrap()[0],
            Some(SourcePosition::PostgresLsn {
                commit_lsn: 10,
                op_seq_in_tx: 1,
                slot: "slot1".to_string(),
            })
        );
    }

    #[tokio::test]
    async fn pipeline_cancellation_respects_flush_on_shutdown_flag() {
        for flush_on_shutdown in [true, false] {
            let timeline = Arc::new(Mutex::new(Vec::new()));
            let store: Arc<dyn CheckpointStore> = Arc::new(InMemoryCheckpointStore::new());
            let mapper = Arc::new(SchemaMapper::new(
                EngineKind::Postgres,
                EngineKind::Postgres,
                vec![],
            ));
            let mut cfg = test_engine_config(10);
            cfg.batch_timeout_ms = 5_000;
            cfg.flush_on_shutdown = flush_on_shutdown;

            let runner = PipelineRunner::new(cfg, "pipe-cancel", mapper, Arc::clone(&store));
            let mut source = ScriptedSource::new(
                vec![
                    Ok(make_pg_event(1, 10, 0, "e1")),
                    Ok(make_pg_event(2, 20, 0, "e2")),
                ],
                Arc::clone(&timeline),
            );
            source.keep_open_after_events = true;
            let target = ScriptedTarget::new(Arc::clone(&timeline));

            let cancel = CancellationToken::new();
            let cancel_trigger = cancel.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(30)).await;
                cancel_trigger.cancel();
            });

            let stats = runner
                .run(&mut source, &target, cancel, PipelineRunOptions::default())
                .await
                .unwrap();

            assert_eq!(stats.stop_reason, PipelineStopReason::Cancelled);
            if flush_on_shutdown {
                assert_eq!(stats.batches_committed, 1);
                assert_eq!(stats.events_applied, 2);
                assert_eq!(*target.applied_seqs.lock().unwrap(), vec![1, 2]);
                assert!(store.load().await.unwrap().is_some());
            } else {
                assert_eq!(stats.batches_committed, 0);
                assert_eq!(stats.events_applied, 0);
                assert!(target.applied_seqs.lock().unwrap().is_empty());
                assert!(store.load().await.unwrap().is_none());
            }
        }
    }

    #[tokio::test]
    async fn pipeline_batch_timeout_flushes_partial_batch_when_stream_pauses() {
        let timeline = Arc::new(Mutex::new(Vec::new()));
        let store: Arc<dyn CheckpointStore> = Arc::new(InMemoryCheckpointStore::new());
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::Postgres,
            EngineKind::Postgres,
            vec![],
        ));
        let mut cfg = test_engine_config(100);
        cfg.batch_timeout_ms = 25;
        cfg.flush_on_shutdown = false;

        let runner = PipelineRunner::new(cfg, "pipe-timeout", mapper, Arc::clone(&store));
        let mut source = ScriptedSource::new(
            vec![
                Ok(make_pg_event(1, 10, 0, "e1")),
                Ok(make_pg_event(2, 20, 0, "e2")),
            ],
            Arc::clone(&timeline),
        );
        source.keep_open_after_events = true;
        let target = ScriptedTarget::new(Arc::clone(&timeline));

        let cancel = CancellationToken::new();
        let cancel_trigger = cancel.clone();
        let store_c = Arc::clone(&store);
        tokio::spawn(async move {
            for _ in 0..50 {
                if store_c.load().await.unwrap().is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            cancel_trigger.cancel();
        });

        let stats = runner
            .run(&mut source, &target, cancel, PipelineRunOptions::default())
            .await
            .unwrap();

        assert_eq!(stats.stop_reason, PipelineStopReason::Cancelled);
        assert_eq!(stats.batches_committed, 1);
        assert_eq!(stats.events_applied, 2);
        assert_eq!(*target.applied_seqs.lock().unwrap(), vec![1, 2]);
        assert!(store.load().await.unwrap().is_some());
    }

    #[tokio::test]
    async fn pipeline_dlq_never_acknowledges_cancelled_or_unpersisted_batches() {
        struct CancelOnRetry(CancellationToken);
        #[async_trait]
        impl TargetWriter for CancelOnRetry {
            fn engine(&self) -> EngineKind {
                EngineKind::Postgres
            }
            async fn apply_batch(&self, _: &MappedBatch) -> Result<BatchApplyOutcome> {
                self.0.cancel();
                Err(ReplicatorError::transient("retry"))
            }
        }

        let dir = TempDir::new("dlq-stop");
        let path = dir.path().join("queue");
        let mut cfg = test_engine_config(1);
        cfg.dlq.enabled = true;
        cfg.dlq.path = Some(path.clone());
        let store = Arc::new(InMemoryCheckpointStore::new());
        let mapper = SchemaMapper::new(EngineKind::Postgres, EngineKind::Postgres, vec![]);
        let runner = PipelineRunner::new(cfg, "dlq-stop", Arc::new(mapper), store.clone())
            .with_dlq_key(Arc::new(
                replicator_core::protected::RecordKey::ephemeral().unwrap(),
            ));
        let timeline = Arc::new(Mutex::new(Vec::new()));
        let mut source =
            ScriptedSource::new(vec![Ok(make_pg_event(1, 100, 0, "a"))], timeline.clone());
        let cancel = CancellationToken::new();
        let target = CancelOnRetry(cancel.clone());
        let stats = runner
            .run(&mut source, &target, cancel, Default::default())
            .await
            .unwrap();
        assert_eq!(stats.stop_reason, PipelineStopReason::Cancelled);
        assert_eq!(stats.batches_committed, 0);
        assert!(!path.exists());
        assert!(store.load().await.unwrap().is_none());
        assert!(source.acked.lock().unwrap().is_empty());

        // A legacy plaintext file at the new directory path must stop the job.
        fs::write(&path, b"legacy").unwrap();
        let mut target = ScriptedTarget::new(timeline);
        target.fail_fatal = true;
        let result = runner
            .run(
                &mut source,
                &target,
                CancellationToken::new(),
                Default::default(),
            )
            .await;
        assert!(result.is_err());
        assert!(store.load().await.unwrap().is_none());
        assert!(source.acked.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn pipeline_dlq_captures_fatal_batch_and_advances_checkpoint() {
        let dir = TempDir::new("dlq");
        let dlq_path = dir.path().join("dlq.jsonl");

        struct FailOnceFatalTarget {
            calls: AtomicUsize,
            applied: Mutex<Vec<u64>>,
        }
        #[async_trait]
        impl TargetWriter for FailOnceFatalTarget {
            fn engine(&self) -> EngineKind {
                EngineKind::Postgres
            }
            async fn apply_batch(&self, batch: &MappedBatch) -> Result<BatchApplyOutcome> {
                let n = self.calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    return Err(ReplicatorError::fatal("poison record constraint violation"));
                }
                for r in &batch.records {
                    if let replicator_core::MappedChangeOp::Insert { after } = &r.op {
                        if let Some(CanonicalValue::Int64(id)) = after.get("id") {
                            self.applied.lock().unwrap().push(*id as u64);
                        }
                    }
                }
                Ok(BatchApplyOutcome {
                    applied_events: batch.records.len(),
                    upserts: batch.records.len(),
                    deletes: 0,
                })
            }
        }

        let mut source = ScriptedSource::new(
            vec![
                Ok(make_pg_event(1, 100, 0, "a")),
                Ok(make_pg_event(2, 200, 0, "b")),
                Ok(make_pg_event(3, 300, 0, "c")),
                Ok(make_pg_event(4, 400, 0, "d")),
            ],
            Arc::new(Mutex::new(Vec::new())),
        );
        let target = FailOnceFatalTarget {
            calls: AtomicUsize::new(0),
            applied: Mutex::new(Vec::new()),
        };
        let store = Arc::new(InMemoryCheckpointStore::new());
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::Postgres,
            EngineKind::Postgres,
            vec![],
        ));
        let reg = MetricsRegistry::new();
        let metrics = reg.register("dlq-pipe", "postgres", "postgres");

        let cfg = EngineConfig {
            batch_size: 2,
            dlq: replicator_core::DlqConfig {
                enabled: true,
                path: Some(dlq_path.clone()),
            },
            ..Default::default()
        };
        let runner = PipelineRunner::new(
            cfg,
            "dlq-pipe",
            mapper,
            Arc::clone(&store) as Arc<dyn CheckpointStore>,
        )
        .with_dlq_key(Arc::new(
            replicator_core::protected::RecordKey::ephemeral().unwrap(),
        ))
        .with_metrics(metrics.clone());

        let stats = runner
            .run(
                &mut source,
                &target,
                CancellationToken::new(),
                PipelineRunOptions::default(),
            )
            .await
            .unwrap();

        assert_eq!(stats.batches_committed, 2);
        assert_eq!(*target.applied.lock().unwrap(), vec![3, 4]);
        assert_eq!(stats.events_applied, 2);
        assert_eq!(metrics.events_applied.load(Ordering::Relaxed), 2);
        let applied_bytes: usize = source
            .events
            .iter()
            .skip(2)
            .map(|e| e.as_ref().unwrap().approx_bytes)
            .sum();
        assert_eq!(
            metrics.applied_bytes.load(Ordering::Relaxed),
            applied_bytes as u64
        );
        assert_eq!(store.load().await.unwrap().unwrap().events_applied, 2);
        assert_eq!(source.acked.lock().unwrap().len(), 2);
        let entry = fs::read_dir(&dlq_path)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let bytes = fs::read(entry).unwrap();
        let content = String::from_utf8_lossy(&bytes);
        assert!(!content.contains("poison record constraint violation"));
        assert!(!content.contains("PostgresLsn"));
        assert!(reg.render_prometheus().contains("defnex_dlq_records_total{pipeline_id=\"dlq-pipe\",source=\"postgres\",target=\"postgres\"} 2"));
    }

    #[tokio::test]
    async fn pipeline_checks_checkpoint_and_snapshot_mode_before_streaming() {
        let timeline = Arc::new(Mutex::new(Vec::new()));
        let mut source = ScriptedSource::new(vec![], timeline.clone());
        let target = ScriptedTarget::new(timeline);
        let store = Arc::new(InMemoryCheckpointStore::new());
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::Postgres,
            EngineKind::Postgres,
            vec![],
        ));
        let mut cfg = test_engine_config(1);
        cfg.snapshot_mode = replicator_core::SnapshotMode::InitialOnly;
        let runner = PipelineRunner::new(cfg.clone(), "test-pipe", mapper.clone(), store.clone());
        let err = runner
            .run(
                &mut source,
                &target,
                CancellationToken::new(),
                Default::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Config);
        store.save(&make_checkpoint(1, 100, 1)).await.unwrap();
        let stats = runner
            .run(
                &mut source,
                &target,
                CancellationToken::new(),
                Default::default(),
            )
            .await
            .unwrap();
        assert_eq!(stats.batches_committed, 0);
        assert_eq!(
            stats.last_position,
            Some(make_checkpoint(1, 100, 1).position)
        );

        let other = PipelineRunner::new(cfg, "other", mapper, store.clone());
        let err = other
            .run(
                &mut source,
                &target,
                CancellationToken::new(),
                Default::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Checkpoint);
        let mut foreign = make_checkpoint(2, 200, 2);
        foreign.position = SourcePosition::KafkaOffset {
            topic: "orders".into(),
            offsets: BTreeMap::new(),
        };
        store.save(&foreign).await.unwrap();
        let err = runner
            .run(
                &mut source,
                &target,
                CancellationToken::new(),
                Default::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Checkpoint);
        assert!(source.seen_resume.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn explicit_snapshot_boundary_survives_empty_or_partial_partition_activity() {
        struct Scan(bool);
        #[async_trait]
        impl CdcSourceReader for Scan {
            fn engine(&self) -> EngineKind {
                EngineKind::Postgres
            }
            async fn open_snapshot(
                &mut self,
                _: replicator_core::SnapshotMode,
                _: &[replicator_core::TableMappingConfig],
                _: usize,
                _: CancellationToken,
            ) -> Result<Option<(SourceStream, Option<SourcePosition>)>> {
                let (tx, events) = mpsc::channel(1);
                if self.0 {
                    tx.send(Ok(make_pg_event(1, 900, 0, "snapshot")))
                        .await
                        .unwrap();
                }
                Ok(Some((
                    SourceStream {
                        events,
                        ack: Arc::new(replicator_core::NoopAckHandle),
                    },
                    Some(make_checkpoint(0, 1000, 0).position),
                )))
            }
            async fn start(
                &mut self,
                resume: Option<SourcePosition>,
                _: usize,
                _: CancellationToken,
            ) -> Result<SourceStream> {
                assert_eq!(resume, Some(make_checkpoint(0, 1000, 0).position));
                Ok(SourceStream {
                    events: mpsc::channel(1).1,
                    ack: Arc::new(replicator_core::NoopAckHandle),
                })
            }
        }
        for has_row in [false, true] {
            let store = Arc::new(InMemoryCheckpointStore::new());
            let mapper = Arc::new(SchemaMapper::new(
                EngineKind::Postgres,
                EngineKind::Postgres,
                vec![],
            ));
            let cfg = EngineConfig {
                snapshot_mode: replicator_core::SnapshotMode::InitialAndCdc,
                ..Default::default()
            };
            let runner = PipelineRunner::new(cfg, "empty", mapper, store.clone());
            let target = ScriptedTarget::new(Default::default());
            let stats = runner
                .run(
                    &mut Scan(has_row),
                    &target,
                    CancellationToken::new(),
                    Default::default(),
                )
                .await
                .unwrap();
            assert_eq!(stats.events_applied, u64::from(has_row));
            assert_eq!(
                store.load().await.unwrap().unwrap().position,
                make_checkpoint(0, 1000, 0).position
            );
        }
    }

    #[tokio::test]
    async fn pipeline_initial_snapshot_hands_off_to_cdc_and_calls_schema_evolution() {
        struct SnapshotAndCdcSource {
            interrupt: bool,
        }
        #[async_trait]
        impl CdcSourceReader for SnapshotAndCdcSource {
            fn engine(&self) -> EngineKind {
                EngineKind::Postgres
            }
            async fn start_snapshot(
                &mut self,
                _mappings: &[replicator_core::TableMappingConfig],
                cap: usize,
                _cancel: CancellationToken,
            ) -> Result<Option<SourceStream>> {
                let (tx, rx) = mpsc::channel(cap);
                tx.send(Ok(make_pg_event(10, 1000, 0, "snap")))
                    .await
                    .unwrap();
                if self.interrupt {
                    tx.send(Err(ReplicatorError::transient("scan interrupted")))
                        .await
                        .unwrap();
                }
                Ok(Some(SourceStream {
                    events: rx,
                    ack: Arc::new(replicator_core::NoopAckHandle),
                }))
            }
            async fn start(
                &mut self,
                resume_from: Option<SourcePosition>,
                cap: usize,
                _cancel: CancellationToken,
            ) -> Result<SourceStream> {
                assert_eq!(
                    resume_from,
                    Some(make_pg_event(10, 1000, 0, "snap").position)
                );
                let (tx, rx) = mpsc::channel(cap);
                tx.send(Ok(make_pg_event(20, 2000, 0, "cdc")))
                    .await
                    .unwrap();
                Ok(SourceStream {
                    events: rx,
                    ack: Arc::new(replicator_core::NoopAckHandle),
                })
            }
        }

        struct EvolutionTarget {
            evolved_cols: Mutex<Vec<String>>,
            applied: Mutex<Vec<u64>>,
        }
        #[async_trait]
        impl TargetWriter for EvolutionTarget {
            fn engine(&self) -> EngineKind {
                EngineKind::Postgres
            }
            async fn ensure_columns(
                &self,
                _entity: &EntityRef,
                columns: &[(String, CanonicalValue)],
            ) -> Result<()> {
                let mut g = self.evolved_cols.lock().unwrap();
                for (c, _) in columns {
                    g.push(c.clone());
                }
                Ok(())
            }
            async fn apply_batch(&self, batch: &MappedBatch) -> Result<BatchApplyOutcome> {
                for r in &batch.records {
                    if let replicator_core::MappedChangeOp::Insert { after } = &r.op {
                        if let Some(CanonicalValue::Int64(id)) = after.get("id") {
                            self.applied.lock().unwrap().push(*id as u64);
                        }
                    }
                }
                Ok(BatchApplyOutcome {
                    applied_events: batch.records.len(),
                    upserts: batch.records.len(),
                    deletes: 0,
                })
            }
        }

        let mapping = replicator_core::TableMappingConfig {
            source_namespace: Some("public".to_string()),
            source_name: "items".to_string(),
            target_namespace: Some("public".to_string()),
            target_name: "items".to_string(),
            key_columns: vec!["id".to_string()],
            schema_evolution: true,
            ..Default::default()
        };
        let mut source = SnapshotAndCdcSource { interrupt: true };
        let target = EvolutionTarget {
            evolved_cols: Mutex::new(Vec::new()),
            applied: Mutex::new(Vec::new()),
        };
        let store = Arc::new(InMemoryCheckpointStore::new());
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::Postgres,
            EngineKind::Postgres,
            vec![mapping.clone()],
        ));
        let cfg = EngineConfig {
            batch_size: 1,
            snapshot_mode: replicator_core::SnapshotMode::InitialAndCdc,
            ..Default::default()
        };
        let runner = PipelineRunner::new(cfg, "snap-pipe", mapper, store.clone());
        let err = runner
            .run(
                &mut source,
                &target,
                CancellationToken::new(),
                Default::default(),
            )
            .await
            .unwrap_err();
        assert!(err.is_transient());
        assert!(store.load().await.unwrap().is_none());
        assert_eq!(*target.applied.lock().unwrap(), vec![10]);
        target.applied.lock().unwrap().clear();
        source.interrupt = false;
        let stats = runner
            .run(
                &mut source,
                &target,
                CancellationToken::new(),
                PipelineRunOptions {
                    mappings_for_schema: vec![mapping],
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        assert_eq!(stats.events_applied, 2);
        assert_eq!(*target.applied.lock().unwrap(), vec![10, 20]);
        assert!(!target.evolved_cols.lock().unwrap().is_empty());
    }
}
