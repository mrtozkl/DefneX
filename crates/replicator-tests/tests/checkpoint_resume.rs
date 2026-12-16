use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bson::doc;
use replicator_connectors::couchbase::dcp::{DcpPacketStream, DcpRawPacket};
use replicator_connectors::couchbase::CouchbaseDcpSource;
use replicator_connectors::mssql::MssqlCdcRow;
use replicator_connectors::oracle::{LogMinerRow, OracleLogMinerRowStream, OracleLogMinerSource};
use replicator_core::{
    AckHandle, CanonicalValue, CdcEvent, CdcSourceReader, ChangeOp, CheckpointRecord,
    CheckpointStore, EngineConfig, EngineKind, EntityRef, ErrorKind, RecordKey, ReplicatorError,
    Result, SchemaMapper, SourcePosition, SourceStream, VBucketCursor, CHECKPOINT_SCHEMA_VERSION,
};
use replicator_engine::{
    compute_checkpoint_crc32, BatchAccumulator, FileCheckpointStore, InMemoryCheckpointStore,
    PipelineRunOptions, PipelineRunner, PipelineStopReason,
};
use replicator_tests::{
    couchbase_dcp, mongo_oplogs, mssql_rows, oracle_rows, pg_frames, RecordingTargetWriter,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

struct TestTempDir {
    path: PathBuf,
}

impl TestTempDir {
    fn new(prefix: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(1);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("{prefix}_{}_{n}", std::process::id()));
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TestTempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn engine_cfg(batch_size: usize) -> EngineConfig {
    EngineConfig {
        batch_size,
        batch_timeout_ms: 40,
        channel_capacity: 64,
        max_batch_bytes: 1024 * 1024,
        flush_on_shutdown: true,
        max_retries: 3,
        retry_initial_ms: 1,
        retry_max_ms: 5,
        ..Default::default()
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

struct PausedSource {
    events: Vec<CdcEvent>,
    timeline: Arc<Mutex<Vec<String>>>,
}

struct RecordingAck(Arc<Mutex<Vec<String>>>);

#[async_trait]
impl AckHandle for RecordingAck {
    async fn acknowledge(&self, _position: &SourcePosition) -> Result<()> {
        self.0.lock().unwrap().push("ack".to_string());
        Ok(())
    }
}

#[async_trait]
impl CdcSourceReader for PausedSource {
    fn engine(&self) -> EngineKind {
        EngineKind::Postgres
    }

    async fn start(
        &mut self,
        _resume_from: Option<SourcePosition>,
        channel_capacity: usize,
        _cancel: CancellationToken,
    ) -> Result<SourceStream> {
        let (tx, rx) = mpsc::channel(channel_capacity.max(1));
        let events = self.events.clone();
        tokio::spawn(async move {
            for ev in events {
                if tx.send(Ok(ev)).await.is_err() {
                    return;
                }
            }
            // Hold channel open until dropped/cancelled to exercise timeout & shutdown flush
            tx.closed().await;
        });
        Ok(SourceStream {
            events: rx,
            ack: Arc::new(RecordingAck(Arc::clone(&self.timeline))),
        })
    }
}

fn pg_event(seq: u64, lsn: u64, op_seq: u32, payload: &str) -> CdcEvent {
    CdcEvent {
        seq_in_stream: seq,
        engine: EngineKind::Postgres,
        entity: EntityRef::new(Some("public"), "events"),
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
            commit_lsn: lsn,
            op_seq_in_tx: op_seq,
            slot: "s1".to_string(),
        },
        event_time_micros: None,
        approx_bytes: 0,
    }
    .with_computed_size()
}

#[tokio::test]
async fn mini_batch_sizing_timeout_eof_tail_and_shutdown_flush() {
    // 1. BatchAccumulator count + max_batch_bytes triggers
    let mut acc = BatchAccumulator::new(3, 10_000, None);
    assert!(acc.push(pg_event(1, 10, 0, "a")).is_none());
    assert!(acc.push(pg_event(2, 20, 0, "b")).is_none());
    let b1 = acc.push(pg_event(3, 30, 0, "c")).expect("count trigger");
    assert_eq!(b1.batch_seq, 1);
    assert_eq!(b1.events.len(), 3);

    let mut byte_acc = BatchAccumulator::new(100, 400, None);
    let b2 = byte_acc
        .push(pg_event(4, 40, 0, &"x".repeat(500)))
        .expect("byte trigger");
    assert_eq!(b2.batch_seq, 1);
    assert_eq!(b2.events.len(), 1);

    // 2. Timeout flush while stream stays open
    let dir = TestTempDir::new("cp_timeout");
    let timeline = Arc::new(Mutex::new(Vec::new()));
    let cp_store: Arc<dyn CheckpointStore> = Arc::new(TimelineCheckpointStore {
        inner: Arc::new(FileCheckpointStore::new(dir.path().join("timeout.json"))),
        timeline: Arc::clone(&timeline),
    });
    let mapper = Arc::new(SchemaMapper::new(
        EngineKind::Postgres,
        EngineKind::Postgres,
        vec![],
    ));
    let mut cfg = engine_cfg(100);
    cfg.batch_timeout_ms = 25;
    cfg.flush_on_shutdown = false;

    let runner = PipelineRunner::new(
        cfg,
        "timeout-pipe",
        Arc::clone(&mapper),
        Arc::clone(&cp_store),
    );
    let mut src = PausedSource {
        events: vec![pg_event(1, 10, 0, "a"), pg_event(2, 20, 0, "b")],
        timeline: Arc::clone(&timeline),
    };
    let target =
        RecordingTargetWriter::new(EngineKind::Postgres).with_timeline(Arc::clone(&timeline));

    let cancel = CancellationToken::new();
    let cancel_bg = cancel.clone();
    let cp_probe = Arc::clone(&cp_store);
    tokio::spawn(async move {
        for _ in 0..50 {
            if cp_probe.load().await.unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        cancel_bg.cancel();
    });

    let stats = runner
        .run(&mut src, &target, cancel, PipelineRunOptions::default())
        .await
        .unwrap();
    assert_eq!(stats.stop_reason, PipelineStopReason::Cancelled);
    assert_eq!(stats.batches_committed, 1);
    assert_eq!(stats.events_applied, 2);
    assert_eq!(
        *timeline.lock().unwrap(),
        vec!["apply", "checkpoint", "ack"]
    );

    // 3. Cancellation flush_on_shutdown = true vs false
    for flush_flag in [true, false] {
        let store: Arc<dyn CheckpointStore> = Arc::new(InMemoryCheckpointStore::new());
        let mut c_cfg = engine_cfg(50);
        c_cfg.batch_timeout_ms = 5_000;
        c_cfg.flush_on_shutdown = flush_flag;
        let c_runner = PipelineRunner::new(
            c_cfg,
            "shutdown-pipe",
            Arc::clone(&mapper),
            Arc::clone(&store),
        );
        let mut c_src = PausedSource {
            events: vec![pg_event(1, 10, 0, "a")],
            timeline: Arc::new(Mutex::new(Vec::new())),
        };
        let c_target = RecordingTargetWriter::new(EngineKind::Postgres);
        let c_cancel = CancellationToken::new();
        let c_trigger = c_cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            c_trigger.cancel();
        });
        let s = c_runner
            .run(
                &mut c_src,
                &c_target,
                c_cancel,
                PipelineRunOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(s.stop_reason, PipelineStopReason::Cancelled);
        if flush_flag {
            assert_eq!(s.events_applied, 1);
            assert!(store.load().await.unwrap().is_some());
        } else {
            assert_eq!(s.events_applied, 0);
            assert!(store.load().await.unwrap().is_none());
        }
    }

    // 4. Clean EOF tail flush (5 events with batch_size=2 -> 2+2+1)
    let eof_store: Arc<dyn CheckpointStore> =
        Arc::new(FileCheckpointStore::new(dir.path().join("eof_tail.json")));
    let frames = {
        use pg_frames::*;
        let cols = vec![PgRelColSpec::key("id", 23), PgRelColSpec::col("v", 25)];
        let mut f = vec![
            wrap_xlog_data(
                10,
                10,
                100,
                &pgoutput_relation(1, "public", "t", b'd', &cols),
            ),
            wrap_xlog_data(10, 10, 100, &pgoutput_begin(10, 100, 1)),
        ];
        for i in 1..=5 {
            f.push(wrap_xlog_data(
                10,
                10,
                100,
                &pgoutput_insert(
                    1,
                    &[
                        PgColVal::Text(i.to_string()),
                        PgColVal::Text(format!("v{i}")),
                    ],
                ),
            ));
        }
        f.push(wrap_xlog_data(
            10,
            10,
            100,
            &pgoutput_commit(0, 10, 20, 100),
        ));
        f
    };
    let mut pg_src = pg_frames::make_pg_source(frames, Arc::clone(&mapper));
    let pg_target = RecordingTargetWriter::new(EngineKind::Postgres);
    let eof_runner = PipelineRunner::new(engine_cfg(2), "eof-tail", mapper, Arc::clone(&eof_store));
    let eof_stats = eof_runner
        .run(
            &mut pg_src,
            &pg_target,
            CancellationToken::new(),
            PipelineRunOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(eof_stats.stop_reason, PipelineStopReason::SourceEof);
    assert_eq!(eof_stats.batches_committed, 3);
    assert_eq!(eof_stats.events_applied, 5);
    assert_eq!(pg_target.total_record_count(), 5);
}

#[tokio::test]
async fn transient_retry_and_fatal_target_fencing_preserve_checkpoint() {
    use pg_frames::*;

    let dir = TestTempDir::new("cp_fencing");
    let cp_path = dir.path().join("fence.json");
    let file_store = Arc::new(FileCheckpointStore::new(&cp_path));
    let timeline = Arc::new(Mutex::new(Vec::new()));
    let store: Arc<dyn CheckpointStore> = Arc::new(TimelineCheckpointStore {
        inner: file_store.clone(),
        timeline: Arc::clone(&timeline),
    });

    let mapper = Arc::new(SchemaMapper::new(
        EngineKind::Postgres,
        EngineKind::Postgres,
        vec![],
    ));

    let cols = vec![PgRelColSpec::key("id", 23), PgRelColSpec::col("v", 25)];
    let make_frames = |start_id: i64, count: i64, lsn: u64| {
        let mut f = vec![
            wrap_xlog_data(
                lsn,
                lsn,
                100,
                &pgoutput_relation(1, "public", "t", b'd', &cols),
            ),
            wrap_xlog_data(lsn, lsn, 100, &pgoutput_begin(lsn, 100, 1)),
        ];
        for i in start_id..(start_id + count) {
            f.push(wrap_xlog_data(
                lsn,
                lsn,
                100,
                &pgoutput_insert(
                    1,
                    &[PgColVal::Text(i.to_string()), PgColVal::Text("ok".into())],
                ),
            ));
        }
        f.push(wrap_xlog_data(
            lsn,
            lsn,
            100,
            &pgoutput_commit(0, lsn, lsn + 10, 100),
        ));
        f
    };

    // Phase 1: 2 transient failures before batch 1 succeeds, then batch 2 tail succeeds
    let target =
        RecordingTargetWriter::new(EngineKind::Postgres).with_timeline(Arc::clone(&timeline));
    target.inject_transient_failures(2);
    let mut src1 = make_pg_source(make_frames(1, 3, 100), Arc::clone(&mapper));
    let runner = PipelineRunner::new(
        engine_cfg(2),
        "fence-pipe",
        Arc::clone(&mapper),
        Arc::clone(&store),
    );

    let stats = runner
        .run(
            &mut src1,
            &target,
            CancellationToken::new(),
            PipelineRunOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(stats.batches_committed, 2);
    assert_eq!(stats.events_applied, 3);
    assert_eq!(
        *timeline.lock().unwrap(),
        vec![
            "apply",
            "apply",
            "apply",
            "checkpoint",
            "apply",
            "checkpoint"
        ]
    );
    let cp_after_ok = file_store.load().await.unwrap().unwrap();
    assert_eq!(cp_after_ok.batch_seq, 2);
    assert_eq!(cp_after_ok.events_applied, 3);

    // Phase 2: Fatal target failure MUST NOT advance checkpoint or corrupt prior state
    timeline.lock().unwrap().clear();
    target.set_fail_fatal(true);
    let mut src2 = make_pg_source(make_frames(4, 2, 200), Arc::clone(&mapper));
    let err = runner
        .run(
            &mut src2,
            &target,
            CancellationToken::new(),
            PipelineRunOptions::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Fatal);
    assert_eq!(*timeline.lock().unwrap(), vec!["apply"]);
    assert_eq!(file_store.load().await.unwrap().unwrap(), cp_after_ok);
    assert_eq!(target.total_record_count(), 3);
}

#[tokio::test]
async fn resume_exact_zero_skipped_across_all_five_source_position_types() {
    let dir = TestTempDir::new("cp_resume_all5");

    // ------------------------------------------------------------------------
    // 1. PostgresLsn (same commit_lsn multi-op tx: op_seq_in_tx 0, 1, 2, 3)
    // ------------------------------------------------------------------------
    {
        use pg_frames::*;
        let cp_store: Arc<dyn CheckpointStore> =
            Arc::new(FileCheckpointStore::new(dir.path().join("pg.json")));
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::Postgres,
            EngineKind::Postgres,
            vec![],
        ));
        let cols = vec![PgRelColSpec::key("id", 23), PgRelColSpec::col("v", 25)];
        let frames = vec![
            wrap_xlog_data(
                100,
                100,
                100,
                &pgoutput_relation(1, "public", "t", b'd', &cols),
            ),
            wrap_xlog_data(100, 100, 100, &pgoutput_begin(100, 100, 1)),
            wrap_xlog_data(
                100,
                100,
                100,
                &pgoutput_insert(1, &[PgColVal::Text("1".into()), PgColVal::Text("a".into())]),
            ),
            wrap_xlog_data(
                100,
                100,
                100,
                &pgoutput_insert(1, &[PgColVal::Text("2".into()), PgColVal::Text("b".into())]),
            ),
            wrap_xlog_data(
                100,
                100,
                100,
                &pgoutput_insert(1, &[PgColVal::Text("3".into()), PgColVal::Text("c".into())]),
            ),
            wrap_xlog_data(
                100,
                100,
                100,
                &pgoutput_insert(1, &[PgColVal::Text("4".into()), PgColVal::Text("d".into())]),
            ),
            wrap_xlog_data(100, 100, 100, &pgoutput_commit(0, 100, 110, 100)),
        ];
        let target = RecordingTargetWriter::new(EngineKind::Postgres);
        let runner = PipelineRunner::new(
            engine_cfg(2),
            "resume-pg",
            Arc::clone(&mapper),
            Arc::clone(&cp_store),
        );

        let mut src1 = make_pg_source(frames.clone(), Arc::clone(&mapper));
        let s1 = runner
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
        assert_eq!(s1.stop_reason, PipelineStopReason::MaxBatchesReached);
        assert_eq!(s1.events_applied, 2);

        let mut src2 = make_pg_source(frames, Arc::clone(&mapper));
        let s2 = runner
            .run(
                &mut src2,
                &target,
                CancellationToken::new(),
                PipelineRunOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(s2.stop_reason, PipelineStopReason::SourceEof);
        assert_eq!(s2.events_applied, 2);
        assert_eq!(target.total_record_count(), 4);
    }

    // ------------------------------------------------------------------------
    // 2. MongoOplog (same-ts applyOps op_index 0, 1, 2 + subsequent oplog)
    // ------------------------------------------------------------------------
    {
        use mongo_oplogs::*;
        let cp_store: Arc<dyn CheckpointStore> =
            Arc::new(FileCheckpointStore::new(dir.path().join("mongo.json")));
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::MongoDb,
            EngineKind::MongoDb,
            vec![],
        ));
        let docs = vec![
            apply_ops_oplog(
                1_700_000_010,
                1,
                1,
                vec![
                    doc! { "op": "i", "ns": "app.docs", "o": { "_id": "1", "v": "a" } },
                    doc! { "op": "i", "ns": "app.docs", "o": { "_id": "2", "v": "b" } },
                    doc! { "op": "i", "ns": "app.docs", "o": { "_id": "3", "v": "c" } },
                ],
            ),
            insert_oplog(
                1_700_000_011,
                1,
                1,
                "app.docs",
                doc! { "_id": "4", "v": "d" },
            ),
        ];
        let target = RecordingTargetWriter::new(EngineKind::MongoDb);
        let runner = PipelineRunner::new(
            engine_cfg(2),
            "resume-mongo",
            Arc::clone(&mapper),
            Arc::clone(&cp_store),
        );

        let mut src1 = make_mongo_source(
            docs.clone(),
            Some("app".into()),
            vec![],
            Arc::clone(&mapper),
        );
        let s1 = runner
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
        assert_eq!(s1.events_applied, 2);

        let mut src2 = make_mongo_source(docs, Some("app".into()), vec![], Arc::clone(&mapper));
        let s2 = runner
            .run(
                &mut src2,
                &target,
                CancellationToken::new(),
                PipelineRunOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(s2.events_applied, 2);
        assert_eq!(target.total_record_count(), 4);
    }

    // ------------------------------------------------------------------------
    // 3. MssqlLsn (same start_lsn, incrementing seqval 1, 2, 3, 4)
    // ------------------------------------------------------------------------
    {
        use mssql_rows::*;
        let cp_store: Arc<dyn CheckpointStore> =
            Arc::new(FileCheckpointStore::new(dir.path().join("mssql.json")));
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::Mssql,
            EngineKind::Mssql,
            vec![],
        ));
        let lsn = lsn10(1, 1, 1);
        let entity = EntityRef::new(Some("dbo"), "items");
        let rows: Vec<MssqlCdcRow> = (1..=4)
            .map(|i| {
                insert_row(
                    "dbo_items",
                    entity.clone(),
                    lsn.clone(),
                    lsn10(0, 0, i as u16),
                    vec!["id".into()],
                    BTreeMap::from([("id".into(), CanonicalValue::Int64(i))]),
                )
            })
            .collect();

        let target = RecordingTargetWriter::new(EngineKind::Mssql);
        let runner = PipelineRunner::new(
            engine_cfg(2),
            "resume-mssql",
            Arc::clone(&mapper),
            Arc::clone(&cp_store),
        );

        let mut src1 = make_mssql_source(
            vec![rows.clone()],
            vec!["dbo_items".into()],
            Arc::clone(&mapper),
        );
        let s1 = runner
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
        assert_eq!(s1.events_applied, 2);

        let mut src2 = make_mssql_source(vec![rows], vec!["dbo_items".into()], Arc::clone(&mapper));
        let s2 = runner
            .run(
                &mut src2,
                &target,
                CancellationToken::new(),
                PipelineRunOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(s2.events_applied, 2);
        assert_eq!(target.total_record_count(), 4);
    }

    // ------------------------------------------------------------------------
    // 4. OracleScn (same commit_scn multi-ssn + open earlier tx min_active_scn)
    // ------------------------------------------------------------------------
    {
        use oracle_rows::*;
        let cp_store: Arc<dyn CheckpointStore> =
            Arc::new(FileCheckpointStore::new(dir.path().join("oracle.json")));
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::Oracle,
            EngineKind::Oracle,
            vec![],
        ));

        // TX_LONG opens at SCN 90 and commits at SCN 120; TX_FAST commits 3 inserts at SCN 110
        let all_rows = vec![
            dml_row(
                90,
                "TX_LONG",
                1,
                "INSERT",
                Some("HR"),
                Some("EMP"),
                r#"insert into "HR"."EMP"("ID","NAME") values (4,'LongTx');"#,
                0,
                "0x01",
                1,
            ),
            dml_row(
                100,
                "TX_FAST",
                1,
                "INSERT",
                Some("HR"),
                Some("EMP"),
                r#"insert into "HR"."EMP"("ID","NAME") values (1,'E1');"#,
                0,
                "0x02",
                1,
            ),
            dml_row(
                101,
                "TX_FAST",
                1,
                "INSERT",
                Some("HR"),
                Some("EMP"),
                r#"insert into "HR"."EMP"("ID","NAME") values (2,'E2');"#,
                0,
                "0x02",
                2,
            ),
            dml_row(
                102,
                "TX_FAST",
                1,
                "INSERT",
                Some("HR"),
                Some("EMP"),
                r#"insert into "HR"."EMP"("ID","NAME") values (3,'E3');"#,
                0,
                "0x02",
                3,
            ),
            commit_row(110, 110, "TX_FAST", "0x03", 1),
            commit_row(120, 120, "TX_LONG", "0x04", 1),
        ];

        struct ScnFilteringOracleStream {
            rows: Vec<LogMinerRow>,
            served: bool,
            seen_start_scns: Arc<Mutex<Vec<u64>>>,
        }
        #[async_trait]
        impl OracleLogMinerRowStream for ScnFilteringOracleStream {
            async fn next_rows(&mut self, start_scn: u64) -> Result<Option<Vec<LogMinerRow>>> {
                if self.served {
                    return Ok(None);
                }
                self.served = true;
                self.seen_start_scns.lock().unwrap().push(start_scn);
                Ok(Some(
                    self.rows
                        .iter()
                        .filter(|r| r.scn >= start_scn)
                        .cloned()
                        .collect(),
                ))
            }
        }

        let seen_scns = Arc::new(Mutex::new(Vec::new()));
        let target = RecordingTargetWriter::new(EngineKind::Oracle);
        let runner = PipelineRunner::new(
            engine_cfg(2),
            "resume-oracle",
            Arc::clone(&mapper),
            Arc::clone(&cp_store),
        );

        let mut src1 = OracleLogMinerSource::from_row_stream(
            default_oracle_source_config(),
            Box::new(ScnFilteringOracleStream {
                rows: all_rows.clone(),
                served: false,
                seen_start_scns: Arc::clone(&seen_scns),
            }),
            Arc::clone(&mapper),
        );
        let s1 = runner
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
        assert_eq!(s1.events_applied, 2);

        // Checkpoint must carry min_active_scn == 90 so TX_LONG is re-read on restart!
        let cp1 = cp_store.load().await.unwrap().unwrap();
        assert_eq!(
            cp1.position,
            SourcePosition::OracleScn {
                commit_scn: 110,
                min_active_scn: 90,
                rs_id: "0x02".to_string(),
                ssn: 2,
            }
        );

        let mut src2 = OracleLogMinerSource::from_row_stream(
            default_oracle_source_config(),
            Box::new(ScnFilteringOracleStream {
                rows: all_rows,
                served: false,
                seen_start_scns: Arc::clone(&seen_scns),
            }),
            Arc::clone(&mapper),
        );
        let s2 = runner
            .run(
                &mut src2,
                &target,
                CancellationToken::new(),
                PipelineRunOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(s2.events_applied, 2);
        assert_eq!(target.total_record_count(), 4);
        assert_eq!(seen_scns.lock().unwrap().as_slice(), &[0, 90]);
    }

    // ------------------------------------------------------------------------
    // 5. CouchbaseDcp (multi-vBucket vb=0, vb=1 independent seqno cursors)
    // ------------------------------------------------------------------------
    {
        use couchbase_dcp::*;
        let cp_store: Arc<dyn CheckpointStore> =
            Arc::new(FileCheckpointStore::new(dir.path().join("cb.json")));
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::Couchbase,
            EngineKind::Couchbase,
            vec![],
        ));

        let all_packets = vec![
            snapshot_marker_pkt(0, 1, 10, 1),
            snapshot_marker_pkt(1, 1, 10, 1),
            json_mutation_pkt(
                0,
                1,
                1,
                None,
                "vb0-1",
                &serde_json::json!({"v": 1}),
                false,
                false,
            ),
            json_mutation_pkt(
                1,
                1,
                1,
                None,
                "vb1-1",
                &serde_json::json!({"v": 2}),
                false,
                false,
            ),
            json_mutation_pkt(
                0,
                2,
                1,
                None,
                "vb0-2",
                &serde_json::json!({"v": 3}),
                false,
                false,
            ),
            json_mutation_pkt(
                1,
                2,
                1,
                None,
                "vb1-2",
                &serde_json::json!({"v": 4}),
                false,
                false,
            ),
        ];

        struct ResumingDcpStream(VecDeque<DcpRawPacket>);
        #[async_trait]
        impl DcpPacketStream for ResumingDcpStream {
            async fn next_packet(&mut self) -> Result<Option<DcpRawPacket>> {
                Ok(self.0.pop_front())
            }
        }

        let target = RecordingTargetWriter::new(EngineKind::Couchbase);
        let runner = PipelineRunner::new(
            engine_cfg(2),
            "resume-cb",
            Arc::clone(&mapper),
            Arc::clone(&cp_store),
        );

        let mut src1 = CouchbaseDcpSource::from_packet_stream(
            default_cb_source_config("b", Some("_default"), vec!["c".into()], false),
            Box::new(ResumingDcpStream(all_packets.clone().into())),
            Arc::clone(&mapper),
        );
        let s1 = runner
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
        assert_eq!(s1.events_applied, 2);

        let cp1 = cp_store.load().await.unwrap().unwrap();
        match &cp1.position {
            SourcePosition::CouchbaseDcp { vbuckets } => {
                assert_eq!(vbuckets.get(&0).unwrap().seqno, 1);
                assert_eq!(vbuckets.get(&1).unwrap().seqno, 1);
            }
            other => panic!("expected CouchbaseDcp, got {other:?}"),
        }

        let mut src2 = CouchbaseDcpSource::from_packet_stream(
            default_cb_source_config("b", Some("_default"), vec!["c".into()], false),
            Box::new(ResumingDcpStream(all_packets.into())),
            Arc::clone(&mapper),
        );
        let s2 = runner
            .run(
                &mut src2,
                &target,
                CancellationToken::new(),
                PipelineRunOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(s2.events_applied, 2);
        assert_eq!(target.total_record_count(), 4);
    }
}

#[tokio::test]
async fn file_checkpoint_bak_recovery_reset_cleanup_and_batch_seq_fencing() {
    let dir = TestTempDir::new("cp_bak_reset");
    let cp_path = dir.path().join("state").join("checkpoint.json");
    let store = FileCheckpointStore::new(&cp_path);

    let mk = |batch_seq: u64, seqno: u64| {
        let mut rec = CheckpointRecord {
            schema_version: CHECKPOINT_SCHEMA_VERSION,
            pipeline_id: "cp-test".to_string(),
            batch_seq,
            position: SourcePosition::CouchbaseDcp {
                vbuckets: BTreeMap::from([(
                    0,
                    VBucketCursor {
                        vbucket_uuid: 1,
                        seqno,
                        snapshot_start: 1,
                        snapshot_end: 100,
                    },
                )]),
            },
            events_applied: batch_seq * 10,
            updated_at_epoch_ms: 1_700_000_000_000,
            crc32: 0,
        };
        rec.crc32 = compute_checkpoint_crc32(&rec);
        rec
    };

    let r1 = mk(1, 10);
    let r2 = mk(2, 20);
    store.save(&r1).await.unwrap();
    store.save(&r2).await.unwrap();

    // Monotonic batch_seq regression rejection (equal & lower)
    assert_eq!(
        store.save(&mk(2, 25)).await.unwrap_err().kind(),
        ErrorKind::Checkpoint
    );
    assert_eq!(
        FileCheckpointStore::new(&cp_path)
            .save(&mk(1, 5))
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Checkpoint
    );

    // Corrupt primary -> recovers r1 from .bak
    fs::write(&cp_path, b"corrupt-primary").unwrap();
    let recovered = FileCheckpointStore::new(&cp_path).load().await.unwrap();
    assert_eq!(recovered, Some(r1));

    // Save batch 3 repairs primary cleanly
    let r3 = mk(3, 30);
    FileCheckpointStore::new(&cp_path).save(&r3).await.unwrap();
    assert_eq!(
        FileCheckpointStore::new(&cp_path).load().await.unwrap(),
        Some(r3)
    );

    // Corrupt both primary & .bak -> CheckpointCorruption
    let mut bak_os = cp_path.as_os_str().to_os_string();
    bak_os.push(".bak");
    let bak_path = PathBuf::from(bak_os);
    fs::write(&cp_path, b"bad1").unwrap();
    fs::write(&bak_path, b"bad2").unwrap();
    assert_eq!(
        FileCheckpointStore::new(&cp_path)
            .load()
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::CheckpointCorruption
    );

    // Create stray .bak.tmp and .tmp.* files and verify reset() cleans all of them
    let mut bak_tmp_os = cp_path.as_os_str().to_os_string();
    bak_tmp_os.push(".bak.tmp");
    let bak_tmp_path = PathBuf::from(bak_tmp_os);

    let mut stray_tmp_os = cp_path.as_os_str().to_os_string();
    stray_tmp_os.push(".tmp.1234.99");
    let stray_tmp_path = PathBuf::from(stray_tmp_os);

    fs::write(&bak_tmp_path, b"stale").unwrap();
    fs::write(&stray_tmp_path, b"stale").unwrap();

    store.reset().await.unwrap();
    assert!(!cp_path.exists());
    assert!(!bak_path.exists());
    // A Windows existence probe may transiently report the old name. Require
    // a real not-found result, not a permission or sharing error.
    assert_eq!(
        fs::symlink_metadata(&bak_tmp_path).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    assert_eq!(
        fs::File::open(&bak_tmp_path).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    assert!(!stray_tmp_path.exists());
    assert!(store.load().await.unwrap().is_none());

    // Sanity check unused ReplicatorError import avoided if not needed
    let _ = ReplicatorError::checkpoint("ok");
}
