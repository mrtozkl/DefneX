use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bson::doc;
use replicator_connectors::couchbase::dcp::{
    DcpAction, DcpPacketStream, DcpRawPacket, DcpStreamDecoder, MAGIC_RESPONSE, STATUS_ROLLBACK,
};
use replicator_connectors::couchbase::CouchbaseDcpSource;
use replicator_connectors::oracle::{
    LogMinerRow, OracleLogMinerRowStream, OracleLogMinerSource, ParsedSqlRedo, SqlRedoParser,
};
use replicator_core::{
    CanonicalValue, CdcEvent, CdcSourceReader, ChangeOp, CheckpointRecord, CheckpointStore,
    EngineConfig, EngineKind, EntityRef, ErrorKind, MappedChangeOp, NoopAckHandle, RecordKey,
    ReplicatorError, Result, SchemaMapper, SourcePosition, SourceStream, TableMappingConfig,
    VBucketCursor, CHECKPOINT_SCHEMA_VERSION,
};
use replicator_engine::{
    compute_checkpoint_crc32, BatchAccumulator, FileCheckpointStore, InMemoryCheckpointStore,
    PipelineRunOptions, PipelineRunner, PipelineStopReason,
};
use replicator_tests::{
    couchbase_dcp, mongo_oplogs, oracle_rows, pg_frames, RecordingTargetWriter,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(1);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("challenger_{prefix}_{}_{n}", std::process::id()));
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn fast_cfg(batch_size: usize) -> EngineConfig {
    EngineConfig {
        batch_size,
        batch_timeout_ms: 40,
        channel_capacity: 64,
        max_batch_bytes: 1024 * 1024,
        flush_on_shutdown: true,
        max_retries: 2,
        retry_initial_ms: 1,
        retry_max_ms: 5,
        ..Default::default()
    }
}

// ============================================================================
// 1. Cross-Model & SQL/Key Edge Cases
// ============================================================================

#[test]
fn composite_record_key_collision_resistance_with_delimiters() {
    let keys = vec![
        // Single-field keys containing delimiters
        RecordKey::from_fields(BTreeMap::from([(
            "k".into(),
            CanonicalValue::String("a=1&b=2%3|4/5".into()),
        )])),
        RecordKey::from_fields(BTreeMap::from([(
            "k".into(),
            CanonicalValue::String("a%3D1%26b%3D2".into()),
        )])),
        // Composite keys trying to collide on =, &, %, |
        RecordKey::from_fields(BTreeMap::from([
            ("a".into(), CanonicalValue::String("1&b=2".into())),
            ("c".into(), CanonicalValue::String("3".into())),
        ])),
        RecordKey::from_fields(BTreeMap::from([
            ("a".into(), CanonicalValue::String("1".into())),
            ("b".into(), CanonicalValue::String("2&c=3".into())),
        ])),
        RecordKey::from_fields(BTreeMap::from([
            ("a".into(), CanonicalValue::String("1%26b%3D2".into())),
            ("c".into(), CanonicalValue::String("3".into())),
        ])),
        RecordKey::from_fields(BTreeMap::from([
            ("a".into(), CanonicalValue::String("1|2".into())),
            ("b".into(), CanonicalValue::String("3=4%5".into())),
        ])),
        RecordKey::from_fields(BTreeMap::from([
            ("a".into(), CanonicalValue::String("1".into())),
            ("b".into(), CanonicalValue::String("2|b=3=4%5".into())),
        ])),
        RecordKey::from_fields(BTreeMap::from([
            ("a=1".into(), CanonicalValue::String("2".into())),
            ("b".into(), CanonicalValue::String("3".into())),
        ])),
        RecordKey::from_fields(BTreeMap::from([
            ("a".into(), CanonicalValue::String("1=2".into())),
            ("b".into(), CanonicalValue::String("3".into())),
        ])),
    ];

    let mut seen = HashSet::new();
    for (idx, rk) in keys.iter().enumerate() {
        let id = rk.to_canonical_doc_id();
        assert!(!id.is_empty(), "key {idx} produced empty doc id");
        assert!(
            seen.insert(id.clone()),
            "collision detected for key {idx}: '{id}'"
        );
    }
}

#[tokio::test]
async fn pk_only_r2r_rows_and_partial_unset_vs_explicit_null() {
    // 1. PK-only relational rows (zero non-PK columns) across Insert, Update, Delete
    let mapper_r2r = Arc::new(SchemaMapper::new(
        EngineKind::Postgres,
        EngineKind::Mssql,
        vec![TableMappingConfig {
            source_namespace: Some("public".into()),
            source_name: "tag_links".into(),
            target_namespace: Some("dbo".into()),
            target_name: "tag_links".into(),
            key_columns: vec!["user_id".into(), "tag_id".into()],
            ..Default::default()
        }],
    ));

    let pk_only_key = RecordKey::from_fields(BTreeMap::from([
        ("user_id".into(), CanonicalValue::Int64(10)),
        ("tag_id".into(), CanonicalValue::Int64(20)),
    ]));
    let pk_only_row = BTreeMap::from([
        ("user_id".into(), CanonicalValue::Int64(10)),
        ("tag_id".into(), CanonicalValue::Int64(20)),
    ]);

    let ev_ins = CdcEvent {
        seq_in_stream: 1,
        engine: EngineKind::Postgres,
        entity: EntityRef::new(Some("public"), "tag_links"),
        key: pk_only_key.clone(),
        op: ChangeOp::Insert {
            after: pk_only_row.clone(),
        },
        position: SourcePosition::PostgresLsn {
            commit_lsn: 100,
            op_seq_in_tx: 0,
            slot: "s".into(),
        },
        event_time_micros: None,
        approx_bytes: 64,
    };
    let ev_upd = CdcEvent {
        seq_in_stream: 2,
        op: ChangeOp::Update {
            before: Some(pk_only_row.clone()),
            after: pk_only_row.clone(),
            unset_fields: vec![],
            is_partial_diff: false,
        },
        ..ev_ins.clone()
    };
    let ev_del = CdcEvent {
        seq_in_stream: 3,
        op: ChangeOp::Delete {
            before: Some(pk_only_row),
        },
        ..ev_ins.clone()
    };

    let m_ins = mapper_r2r.map_event(&ev_ins).unwrap();
    let m_upd = mapper_r2r.map_event(&ev_upd).unwrap();
    let m_del = mapper_r2r.map_event(&ev_del).unwrap();
    assert_eq!(m_ins.key_columns, vec!["user_id", "tag_id"]);
    assert!(matches!(m_ins.op, MappedChangeOp::Insert { ref after } if after.len() == 2));
    assert!(matches!(m_upd.op, MappedChangeOp::Update { ref after, .. } if after.len() == 2));
    assert!(matches!(m_del.op, MappedChangeOp::Delete { .. }));

    // 2. Partial updates with unset_fields vs explicit Null across D2D, D2R, R2R
    let partial_doc_event = CdcEvent {
        seq_in_stream: 10,
        engine: EngineKind::MongoDb,
        entity: EntityRef::new(Some("app"), "items"),
        key: RecordKey::from_document_id("doc-1"),
        op: ChangeOp::Update {
            before: None,
            after: BTreeMap::from([("explicit_null".into(), CanonicalValue::Null)]),
            unset_fields: vec!["removed_field".into()],
            is_partial_diff: true,
        },
        position: SourcePosition::MongoOplog {
            ts_seconds: 100,
            ts_increment: 1,
            op_index: 0,
            term: None,
        },
        event_time_micros: None,
        approx_bytes: 64,
    };

    // D2D: unset_fields preserved separately from explicit Null in after
    let d2d_mapper = SchemaMapper::new(EngineKind::MongoDb, EngineKind::Couchbase, vec![]);
    let d2d_rec = d2d_mapper.map_event(&partial_doc_event).unwrap();
    match d2d_rec.op {
        MappedChangeOp::Update {
            after,
            unset_fields,
            is_partial_diff,
            ..
        } => {
            assert!(is_partial_diff);
            assert_eq!(after.get("explicit_null"), Some(&CanonicalValue::Null));
            assert!(!after.contains_key("removed_field"));
            assert_eq!(unset_fields, vec!["removed_field".to_string()]);
        }
        other => panic!("expected D2D Update, got {other:?}"),
    }

    // D2R: both explicit_null and unset removed_field map to Null in relational after
    let d2r_mapper = SchemaMapper::new(
        EngineKind::MongoDb,
        EngineKind::Postgres,
        vec![TableMappingConfig {
            source_namespace: Some("app".into()),
            source_name: "items".into(),
            target_namespace: Some("public".into()),
            target_name: "items".into(),
            doc_id_column: Some("doc_id".into()),
            ..Default::default()
        }],
    );
    let d2r_rec = d2r_mapper.map_event(&partial_doc_event).unwrap();
    match d2r_rec.op {
        MappedChangeOp::Update {
            after,
            unset_fields,
            is_partial_diff,
            ..
        } => {
            assert!(is_partial_diff);
            assert_eq!(after.get("explicit_null"), Some(&CanonicalValue::Null));
            assert_eq!(after.get("removed_field"), Some(&CanonicalValue::Null));
            assert_eq!(unset_fields, vec!["removed_field".to_string()]);
        }
        other => panic!("expected D2R Update, got {other:?}"),
    }

    // R2R: partial diff with unset_fields sets unset column to Null while keeping explicit Null
    let r2r_partial_ev = CdcEvent {
        seq_in_stream: 11,
        engine: EngineKind::Postgres,
        entity: EntityRef::new(Some("public"), "tag_links"),
        key: RecordKey::from_fields(BTreeMap::from([("id".into(), CanonicalValue::Int64(1))])),
        op: ChangeOp::Update {
            before: None,
            after: BTreeMap::from([("explicit_null".into(), CanonicalValue::Null)]),
            unset_fields: vec!["removed_col".into()],
            is_partial_diff: true,
        },
        position: SourcePosition::PostgresLsn {
            commit_lsn: 200,
            op_seq_in_tx: 0,
            slot: "s".into(),
        },
        event_time_micros: None,
        approx_bytes: 64,
    };
    let r2r_rec = mapper_r2r.map_event(&r2r_partial_ev).unwrap();
    match r2r_rec.op {
        MappedChangeOp::Update {
            after,
            unset_fields,
            is_partial_diff,
            ..
        } => {
            assert!(is_partial_diff);
            assert_eq!(after.get("explicit_null"), Some(&CanonicalValue::Null));
            assert_eq!(after.get("removed_col"), Some(&CanonicalValue::Null));
            assert_eq!(unset_fields, vec!["removed_col".to_string()]);
        }
        other => panic!("expected R2R Update, got {other:?}"),
    }
}

#[test]
fn d2r_unset_fields_with_mapped_columns_and_drop_unmapped_false() {
    // When mapped_columns is set and drop_unmapped_columns = false,
    // regular fields outside mapped_columns ARE kept in after (mapping.rs:559),
    // so unset_fields outside mapped_columns should behave consistently.
    let mapper = SchemaMapper::new(
        EngineKind::MongoDb,
        EngineKind::Postgres,
        vec![TableMappingConfig {
            source_namespace: Some("app".into()),
            source_name: "items".into(),
            target_namespace: Some("public".into()),
            target_name: "items".into(),
            doc_id_column: Some("doc_id".into()),
            mapped_columns: vec!["doc_id".into(), "name".into()],
            drop_unmapped_columns: false,
            ..Default::default()
        }],
    );

    let ev = CdcEvent {
        seq_in_stream: 1,
        engine: EngineKind::MongoDb,
        entity: EntityRef::new(Some("app"), "items"),
        key: RecordKey::from_document_id("d1"),
        op: ChangeOp::Update {
            before: None,
            after: BTreeMap::from([
                ("name".into(), CanonicalValue::String("Ada".into())),
                ("extra".into(), CanonicalValue::String("kept".into())),
            ]),
            unset_fields: vec!["legacy".into()],
            is_partial_diff: true,
        },
        position: SourcePosition::MongoOplog {
            ts_seconds: 100,
            ts_increment: 1,
            op_index: 0,
            term: None,
        },
        event_time_micros: None,
        approx_bytes: 64,
    };

    let mapped = mapper.map_event(&ev).unwrap();
    match mapped.op {
        MappedChangeOp::Update { after, .. } => {
            assert_eq!(
                after.get("extra"),
                Some(&CanonicalValue::String("kept".into()))
            );
            assert_eq!(
                after.get("legacy"),
                Some(&CanonicalValue::Null),
                "unset_fields with drop_unmapped_columns=false should not silently skip 'legacy'"
            );
        }
        other => panic!("expected Update, got {other:?}"),
    }
}

#[test]
fn oracle_uppercase_columns_vs_pg_lowercase_key_and_mapped_columns_normalization() {
    // SPEC.md §4.2: "Relational column lookups normalize identifiers case-insensitively when
    // exact-case matches are absent (handling Oracle uppercase catalog names vs PostgreSQL/TOML
    // lowercase names cleanly)"
    let mapper = SchemaMapper::new(
        EngineKind::Oracle,
        EngineKind::Postgres,
        vec![TableMappingConfig {
            source_namespace: Some("HR".into()),
            source_name: "CUSTOMERS".into(),
            target_namespace: Some("public".into()),
            target_name: "customers".into(),
            key_columns: vec!["id".into()],
            mapped_columns: vec!["id".into(), "full_name".into()],
            drop_unmapped_columns: true,
            ..Default::default()
        }],
    );

    let ev = CdcEvent {
        seq_in_stream: 1,
        engine: EngineKind::Oracle,
        entity: EntityRef::new(Some("HR"), "CUSTOMERS"),
        key: RecordKey::from_fields(BTreeMap::from([("ID".into(), CanonicalValue::Int64(1))])),
        op: ChangeOp::Insert {
            after: BTreeMap::from([
                ("ID".into(), CanonicalValue::Int64(1)),
                ("FULL_NAME".into(), CanonicalValue::String("Ada".into())),
            ]),
        },
        position: SourcePosition::OracleScn {
            commit_scn: 100,
            min_active_scn: 100,
            rs_id: "0x01".into(),
            ssn: 1,
        },
        event_time_micros: None,
        approx_bytes: 64,
    };

    let mapped = mapper.map_event(&ev).unwrap();
    // Postgres target quotes identifiers as "col", so if key_columns is ["id"] and mapped_columns
    // is ["id", "full_name"], the emitted after/key.fields MUST match the target column casing
    // ("id", "full_name"), otherwise PostgresTargetWriter emits:
    // INSERT INTO "public"."customers" ("FULL_NAME", "ID") ... ON CONFLICT ("id") ...
    match &mapped.op {
        MappedChangeOp::Insert { after } => {
            assert!(
                after.contains_key("id"),
                "expected normalized lowercase 'id' matching key_columns/mapped_columns, got keys {:?}",
                after.keys().collect::<Vec<_>>()
            );
            assert!(
                after.contains_key("full_name"),
                "expected normalized lowercase 'full_name' matching mapped_columns, got keys {:?}",
                after.keys().collect::<Vec<_>>()
            );
        }
        other => panic!("expected Insert, got {other:?}"),
    }
}

// ============================================================================
// 2. Protocol Decoder & Resume Corner Cases
// ============================================================================

#[tokio::test]
async fn pgoutput_sequential_out_of_begin_order_commit_and_resume() {
    use pg_frames::*;

    let dir = TempDirGuard::new("pg_seq_resume");
    let cp_store: Arc<dyn CheckpointStore> =
        Arc::new(FileCheckpointStore::new(dir.path().join("pg.json")));
    let mapper = Arc::new(SchemaMapper::new(
        EngineKind::Postgres,
        EngineKind::Postgres,
        vec![],
    ));

    let cols = vec![PgRelColSpec::key("id", 23), PgRelColSpec::col("v", 25)];
    // T2 commits first at LSN 200 (2 ops), T1 commits second at LSN 300 (2 ops)
    let frames = vec![
        wrap_xlog_data(
            100,
            100,
            1000,
            &pgoutput_relation(1, "public", "t", b'd', &cols),
        ),
        wrap_xlog_data(200, 200, 2000, &pgoutput_begin(200, 2000, 2)),
        wrap_xlog_data(
            200,
            200,
            2000,
            &pgoutput_insert(
                1,
                &[PgColVal::Text("20".into()), PgColVal::Text("t2-a".into())],
            ),
        ),
        wrap_xlog_data(
            200,
            200,
            2000,
            &pgoutput_insert(
                1,
                &[PgColVal::Text("21".into()), PgColVal::Text("t2-b".into())],
            ),
        ),
        wrap_xlog_data(200, 200, 2000, &pgoutput_commit(0, 200, 220, 2000)),
        wrap_xlog_data(300, 300, 3000, &pgoutput_begin(300, 3000, 1)),
        wrap_xlog_data(
            300,
            300,
            3000,
            &pgoutput_insert(
                1,
                &[PgColVal::Text("10".into()), PgColVal::Text("t1-a".into())],
            ),
        ),
        wrap_xlog_data(
            300,
            300,
            3000,
            &pgoutput_insert(
                1,
                &[PgColVal::Text("11".into()), PgColVal::Text("t1-b".into())],
            ),
        ),
        wrap_xlog_data(300, 300, 3000, &pgoutput_commit(0, 300, 320, 3000)),
    ];

    let target = RecordingTargetWriter::new(EngineKind::Postgres);
    let runner = PipelineRunner::new(
        fast_cfg(3),
        "pg-seq-multi-tx",
        Arc::clone(&mapper),
        Arc::clone(&cp_store),
    );

    // Stop after batch 1 (3 events: LSN 200 ops 0,1 + LSN 300 op 0)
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
    assert_eq!(s1.events_applied, 3);

    // Resume from checkpoint -> should emit ONLY LSN 300 op 1 (id=11)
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
    assert_eq!(s2.events_applied, 1);
    assert_eq!(target.total_record_count(), 4);
}

#[tokio::test]
async fn pgoutput_interleaved_begin_does_not_silently_drop_first_tx() {
    use pg_frames::*;

    let mapper = Arc::new(SchemaMapper::new(
        EngineKind::Postgres,
        EngineKind::Postgres,
        vec![],
    ));
    let cols = vec![PgRelColSpec::key("id", 23), PgRelColSpec::col("v", 25)];

    // T1 begins & inserts before T2 begins & inserts & commits; T1 then commits.
    // Even without interleaved DML after T2's Begin (which pgoutput v1 lacks xid for),
    // PgDecodeState must not silently overwrite/drop T1's buffered ops when T2 begins.
    let frames = vec![
        wrap_xlog_data(
            100,
            100,
            1000,
            &pgoutput_relation(1, "public", "t", b'd', &cols),
        ),
        wrap_xlog_data(100, 100, 1000, &pgoutput_begin(100, 1000, 1)),
        wrap_xlog_data(
            100,
            100,
            1000,
            &pgoutput_insert(
                1,
                &[PgColVal::Text("1".into()), PgColVal::Text("t1".into())],
            ),
        ),
        wrap_xlog_data(200, 200, 2000, &pgoutput_begin(200, 2000, 2)),
        wrap_xlog_data(
            200,
            200,
            2000,
            &pgoutput_insert(
                1,
                &[PgColVal::Text("2".into()), PgColVal::Text("t2".into())],
            ),
        ),
        wrap_xlog_data(200, 200, 2000, &pgoutput_commit(0, 200, 210, 2000)),
        wrap_xlog_data(300, 300, 3000, &pgoutput_commit(0, 300, 310, 3000)),
    ];

    let mut src = make_pg_source(frames, mapper);
    let mut stream = src.start(None, 32, CancellationToken::new()).await.unwrap();
    let mut events = Vec::new();
    while let Some(res) = stream.events.recv().await {
        match res {
            Ok(ev) => events.push(ev),
            Err(e) => panic!("unexpected error on interleaved begin: {e}"),
        }
    }
    assert_eq!(
        events.len(),
        2,
        "interleaved Begin must not silently drop T1's insert; got {} events",
        events.len()
    );
}

#[tokio::test]
async fn oracle_sql_redo_edge_cases_csf_mid_token_and_uncommitted_xid() {
    use oracle_rows::*;

    // 1. Escaped single quotes '', IS NULL in WHERE, HEXTORAW (non-empty and empty)
    let ins = SqlRedoParser::parse(
        r#"insert into "HR"."EMP"("ID","NAME","RAW_DATA","EMPTY_RAW","NOTE") values (10,'O''Connor''s ''test''',HEXTORAW('cafe01'),HEXTORAW(''),NULL);"#,
    )
    .unwrap();
    match ins {
        ParsedSqlRedo::Insert { values, .. } => {
            assert_eq!(
                values.get("NAME"),
                Some(&CanonicalValue::String("O'Connor's 'test'".into()))
            );
            assert_eq!(
                values.get("RAW_DATA"),
                Some(&CanonicalValue::Bytes(vec![0xca, 0xfe, 0x01]))
            );
            assert_eq!(
                values.get("EMPTY_RAW"),
                Some(&CanonicalValue::Bytes(vec![]))
            );
            assert_eq!(values.get("NOTE"), Some(&CanonicalValue::Null));
        }
        other => panic!("expected Insert, got {other:?}"),
    }

    let del = SqlRedoParser::parse(
        r#"delete from "HR"."EMP" where "ID" = 10 and "NAME" = 'O''Connor' and "NOTE" IS NULL and ROWID = 'AAAR3qAAEAAAACHAAA';"#,
    )
    .unwrap();
    match del {
        ParsedSqlRedo::Delete { where_values, .. } => {
            assert_eq!(where_values.get("ID"), Some(&CanonicalValue::Int64(10)));
            assert_eq!(
                where_values.get("NAME"),
                Some(&CanonicalValue::String("O'Connor".into()))
            );
            assert_eq!(where_values.get("NOTE"), Some(&CanonicalValue::Null));
            assert!(!where_values.contains_key("ROWID"));
        }
        other => panic!("expected Delete, got {other:?}"),
    }

    // 2. CSF=1 split mid-token (split inside HEXTORAW and inside escaped quote '') + uncommitted XID never emitted
    let sql = r#"insert into "HR"."EMP"("ID","NAME","RAW_DATA") values (77,'It''s ''split''',HEXTORAW('deadbeef'));"#;
    // Split with chunk size 13 so tokens like HEXTORAW, 'It''s ''split''', values are cut mid-token
    let mut csf_rows = split_csf_rows(
        200,
        "TX_COMMITTED",
        1,
        "INSERT",
        Some("HR"),
        Some("EMP"),
        sql,
        13,
        "0x0010",
        1,
    );
    // Uncommitted XID that never receives COMMIT or ROLLBACK
    let mut rows = vec![dml_row(
        190,
        "TX_UNCOMMITTED",
        1,
        "INSERT",
        Some("HR"),
        Some("EMP"),
        r#"insert into "HR"."EMP"("ID","NAME") values (999,'Ghost');"#,
        0,
        "0x0001",
        1,
    )];
    rows.append(&mut csf_rows);
    rows.push(commit_row(210, 210, "TX_COMMITTED", "0x0011", 1));

    let mapper = Arc::new(SchemaMapper::new(
        EngineKind::Oracle,
        EngineKind::Oracle,
        vec![],
    ));
    let mut src = make_oracle_source(vec![rows], mapper);
    let mut stream = src.start(None, 32, CancellationToken::new()).await.unwrap();
    let mut events = Vec::new();
    while let Some(res) = stream.events.recv().await {
        events.push(res.unwrap());
    }
    assert_eq!(events.len(), 1, "uncommitted XID must never be emitted");
    match &events[0].op {
        ChangeOp::Insert { after } => {
            assert_eq!(
                after.get("NAME"),
                Some(&CanonicalValue::String("It's 'split'".into()))
            );
            assert_eq!(
                after.get("RAW_DATA"),
                Some(&CanonicalValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef]))
            );
        }
        other => panic!("expected Insert, got {other:?}"),
    }
}

#[tokio::test]
async fn oracle_csf_split_across_poll_batches() {
    use oracle_rows::*;

    let sql = r#"insert into "HR"."EMP"("ID","NAME") values (5,'SplitAcrossPolls');"#;
    let csf_parts = split_csf_rows(
        100,
        "TX1",
        1,
        "INSERT",
        Some("HR"),
        Some("EMP"),
        sql,
        30,
        "0x0001",
        1,
    );
    assert!(csf_parts.len() >= 2);
    let first_half = vec![csf_parts[0].clone()];
    let mut second_half = csf_parts[1..].to_vec();
    second_half.push(commit_row(105, 105, "TX1", "0x0002", 1));

    struct TwoPollOracleStream {
        batches: VecDeque<Vec<LogMinerRow>>,
    }
    #[async_trait]
    impl OracleLogMinerRowStream for TwoPollOracleStream {
        async fn next_rows(&mut self, start_scn: u64) -> Result<Option<Vec<LogMinerRow>>> {
            let Some(rows) = self.batches.pop_front() else {
                return Ok(None);
            };
            Ok(Some(
                rows.into_iter().filter(|r| r.scn >= start_scn).collect(),
            ))
        }
    }

    let mapper = Arc::new(SchemaMapper::new(
        EngineKind::Oracle,
        EngineKind::Oracle,
        vec![],
    ));
    let mut src = OracleLogMinerSource::from_row_stream(
        default_oracle_source_config(),
        Box::new(TwoPollOracleStream {
            batches: VecDeque::from([first_half, second_half]),
        }),
        mapper,
    );
    let mut stream = src.start(None, 32, CancellationToken::new()).await.unwrap();
    let mut events = Vec::new();
    while let Some(res) = stream.events.recv().await {
        events.push(res.unwrap());
    }
    assert_eq!(
        events.len(),
        1,
        "CSF=1 statement split across poll batches must not be lost by SCN advancement"
    );
}

#[tokio::test]
async fn couchbase_dcp_multi_vbucket_watermark_expiration_rollback_snappy_xattr_leb128() {
    use couchbase_dcp::*;

    // 1. Multi-vBucket watermark merge: advancing vb=2 must preserve vb=0 and vb=1
    let mut wm = SourcePosition::CouchbaseDcp {
        vbuckets: BTreeMap::from([
            (
                0,
                VBucketCursor {
                    vbucket_uuid: 100,
                    seqno: 10,
                    snapshot_start: 1,
                    snapshot_end: 20,
                },
            ),
            (
                1,
                VBucketCursor {
                    vbucket_uuid: 200,
                    seqno: 25,
                    snapshot_start: 1,
                    snapshot_end: 30,
                },
            ),
        ]),
    };
    let next = SourcePosition::CouchbaseDcp {
        vbuckets: BTreeMap::from([(
            2,
            VBucketCursor {
                vbucket_uuid: 300,
                seqno: 7,
                snapshot_start: 1,
                snapshot_end: 10,
            },
        )]),
    };
    wm.merge_watermark(&next).unwrap();
    match &wm {
        SourcePosition::CouchbaseDcp { vbuckets } => {
            assert_eq!(vbuckets.get(&0).unwrap().seqno, 10);
            assert_eq!(vbuckets.get(&1).unwrap().seqno, 25);
            assert_eq!(vbuckets.get(&2).unwrap().seqno, 7);
        }
        _ => panic!("expected CouchbaseDcp"),
    }

    // 2. LEB128 multi-byte collection ID (16385 -> 3 LEB128 bytes), Snappy + XATTR,
    //    DCP_EXPIRATION (0x59), and DCP_ROLLBACK (0x23)
    let cid: u32 = 16_385;
    let mut dec = DcpStreamDecoder::new(
        "shop",
        Some("prod".into()),
        None,
        true,
        BTreeMap::from([(
            5,
            VBucketCursor {
                vbucket_uuid: 0xABCD,
                seqno: 10,
                snapshot_start: 1,
                snapshot_end: 20,
            },
        )]),
    );
    dec.register_collection(cid, "carts");
    dec.register_opaque_vbucket(42, 5);

    // Rollback (MAGIC_RESPONSE + STATUS_ROLLBACK 0x23) resets vb=5 floor to 4
    let rb = rollback_response_pkt(42, 4);
    assert_eq!(rb.header.magic, MAGIC_RESPONSE);
    assert_eq!(rb.header.vbucket_or_status, STATUS_ROLLBACK);
    assert!(matches!(
        dec.decode_packet(&rb).unwrap(),
        DcpAction::Rollback {
            vbucket: 5,
            rollback_seqno: 4
        }
    ));
    assert!(!dec.should_emit_seqno(5, 4));
    assert!(dec.should_emit_seqno(5, 5));

    // Snappy + XATTR + LEB128(16385) mutation on vb=5 seqno=5
    let mut_pkt = json_mutation_pkt(
        5,
        5,
        1,
        Some(cid),
        "cart::99",
        &serde_json::json!({ "items": 3, "currency": "USD" }),
        true,
        true,
    );
    match dec.decode_packet(&mut_pkt).unwrap() {
        DcpAction::Event(ev) => {
            assert_eq!(ev.entity, EntityRef::new(Some("shop.prod"), "carts"));
            assert_eq!(ev.key.to_canonical_doc_id(), "cart::99");
            assert!(matches!(ev.op, ChangeOp::Insert { .. }));
        }
        other => panic!("expected Event, got {other:?}"),
    }

    // DCP_EXPIRATION (0x59) with LEB128 collection ID
    let exp_pkt = expiration_pkt(5, 6, &key_with_collection(cid, "cart::99"));
    assert_eq!(exp_pkt.header.opcode, 0x59);
    match dec.decode_packet(&exp_pkt).unwrap() {
        DcpAction::Event(ev) => {
            assert_eq!(ev.entity, EntityRef::new(Some("shop.prod"), "carts"));
            assert_eq!(ev.key.to_canonical_doc_id(), "cart::99");
            assert!(matches!(ev.op, ChangeOp::Delete { before: None }));
        }
        other => panic!("expected expiration Delete Event, got {other:?}"),
    }

    // 3. Multi-vBucket pipeline checkpoint stop/resume with DCP_EXPIRATION
    let dir = TempDirGuard::new("cb_multi_vb");
    let cp_store: Arc<dyn CheckpointStore> =
        Arc::new(FileCheckpointStore::new(dir.path().join("cb.json")));
    let mapper = Arc::new(SchemaMapper::new(
        EngineKind::Couchbase,
        EngineKind::Couchbase,
        vec![],
    ));
    let packets = vec![
        system_event_collection_create_pkt(0, 1, cid, "carts"),
        json_mutation_pkt(
            0,
            2,
            1,
            Some(cid),
            "k1",
            &serde_json::json!({"v": 1}),
            true,
            true,
        ),
        json_mutation_pkt(
            1,
            1,
            1,
            Some(cid),
            "k2",
            &serde_json::json!({"v": 2}),
            true,
            false,
        ),
        expiration_pkt(0, 3, &key_with_collection(cid, "k1")),
        json_mutation_pkt(
            2,
            1,
            1,
            Some(cid),
            "k3",
            &serde_json::json!({"v": 3}),
            false,
            true,
        ),
    ];

    struct VecDcp(VecDeque<DcpRawPacket>);
    #[async_trait]
    impl DcpPacketStream for VecDcp {
        async fn next_packet(&mut self) -> Result<Option<DcpRawPacket>> {
            Ok(self.0.pop_front())
        }
    }

    let target = RecordingTargetWriter::new(EngineKind::Couchbase);
    let runner = PipelineRunner::new(
        fast_cfg(2),
        "cb-multi-vb",
        Arc::clone(&mapper),
        Arc::clone(&cp_store),
    );

    let mut src1 = CouchbaseDcpSource::from_packet_stream(
        default_cb_source_config("shop", Some("prod"), vec!["carts".into()], true),
        Box::new(VecDcp(packets.clone().into())),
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

    let mut src2 = CouchbaseDcpSource::from_packet_stream(
        default_cb_source_config("shop", Some("prod"), vec!["carts".into()], true),
        Box::new(VecDcp(packets.into())),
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

    let cp_final = cp_store.load().await.unwrap().unwrap();
    match &cp_final.position {
        SourcePosition::CouchbaseDcp { vbuckets } => {
            assert_eq!(vbuckets.get(&0).unwrap().seqno, 3);
            assert_eq!(vbuckets.get(&1).unwrap().seqno, 1);
            assert_eq!(vbuckets.get(&2).unwrap().seqno, 1);
        }
        other => panic!("expected CouchbaseDcp, got {other:?}"),
    }
    let entity = EntityRef::new(Some("shop.prod"), "carts");
    assert!(target.get_record(&entity, "k1").is_none());
    assert!(target.get_record(&entity, "k2").is_some());
    assert!(target.get_record(&entity, "k3").is_some());
}

#[tokio::test]
async fn mongodb_apply_ops_mid_transaction_stop_and_resume_with_mixed_collections() {
    use mongo_oplogs::*;

    let dir = TempDirGuard::new("mongo_apply_ops");
    let cp_store: Arc<dyn CheckpointStore> =
        Arc::new(FileCheckpointStore::new(dir.path().join("mongo.json")));
    let mapper = Arc::new(SchemaMapper::new(
        EngineKind::MongoDb,
        EngineKind::MongoDb,
        vec![],
    ));

    // Single applyOps transaction containing 5 ops (with an ignored collection in the middle)
    let docs = vec![apply_ops_oplog(
        1_700_000_500,
        7,
        3,
        vec![
            doc! { "op": "i", "ns": "shop.orders", "o": { "_id": "a1", "step": 1 } },
            doc! { "op": "i", "ns": "shop.audit", "o": { "_id": "ignored", "step": 0 } },
            doc! { "op": "i", "ns": "shop.orders", "o": { "_id": "a2", "step": 2 } },
            doc! { "op": "u", "ns": "shop.orders", "o2": { "_id": "a1" }, "o": { "$v": 2_i32, "diff": { "u": { "step": 10 } } } },
            doc! { "op": "i", "ns": "shop.orders", "o": { "_id": "a3", "step": 3 } },
            doc! { "op": "d", "ns": "shop.orders", "o": { "_id": "a2" } },
        ],
    )];

    let target = RecordingTargetWriter::new(EngineKind::MongoDb);
    let runner = PipelineRunner::new(
        fast_cfg(2),
        "mongo-mid-applyops",
        Arc::clone(&mapper),
        Arc::clone(&cp_store),
    );

    // Run batch 1 (2 events: a1 insert, a2 insert) and stop mid-applyOps
    let mut src1 = make_mongo_source(
        docs.clone(),
        Some("shop".into()),
        vec!["orders".into()],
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
    assert_eq!(s1.stop_reason, PipelineStopReason::MaxBatchesReached);
    assert_eq!(s1.events_applied, 2);

    // Resume from checkpoint -> must emit remaining 3 events (u a1, i a3, d a2) without skipping!
    let mut src2 = make_mongo_source(
        docs,
        Some("shop".into()),
        vec!["orders".into()],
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
    assert_eq!(s2.stop_reason, PipelineStopReason::SourceEof);
    assert_eq!(s2.events_applied, 3);
    assert_eq!(target.total_record_count(), 2); // a1 (updated), a3; a2 deleted

    let entity = EntityRef::new(Some("shop"), "orders");
    assert_eq!(
        target.get_record(&entity, "a1").unwrap().get("step"),
        Some(&CanonicalValue::Int64(10))
    );
    assert!(target.get_record(&entity, "a2").is_none());
    assert!(target.get_record(&entity, "a3").is_some());
}

// ============================================================================
// 3. Checkpoint & Engine Stress/Boundary Probes
// ============================================================================

#[tokio::test]
async fn file_checkpoint_rapid_saves_truncated_primary_bak_fallback_and_reset() {
    let dir = TempDirGuard::new("cp_stress");
    let cp_path = dir.path().join("state").join("cp.json");
    let store = Arc::new(FileCheckpointStore::new(&cp_path));

    let mk = |seq: u64| -> CheckpointRecord {
        let mut rec = CheckpointRecord {
            schema_version: CHECKPOINT_SCHEMA_VERSION,
            pipeline_id: "stress".into(),
            batch_seq: seq,
            position: SourcePosition::PostgresLsn {
                commit_lsn: seq * 100,
                op_seq_in_tx: 0,
                slot: "s".into(),
            },
            events_applied: seq * 5,
            updated_at_epoch_ms: 1_700_000_000_000,
            crc32: 0,
        };
        rec.crc32 = compute_checkpoint_crc32(&rec);
        rec
    };

    // Rapid sequential saves 1..=20
    for seq in 1..=20 {
        store.save(&mk(seq)).await.unwrap();
    }
    assert_eq!(store.load().await.unwrap().unwrap().batch_seq, 20);

    // Concurrent save race on same Arc<FileCheckpointStore>: monotonic fencing ensures only valid orderings succeed
    let mut handles = Vec::new();
    for seq in 21..=25 {
        let s = Arc::clone(&store);
        let rec = mk(seq);
        handles.push(tokio::spawn(async move { s.save(&rec).await }));
    }
    for h in handles {
        let _ = h.await.unwrap();
    }
    let committed_before_trunc = store.load().await.unwrap().unwrap().batch_seq;
    assert!(committed_before_trunc >= 21);

    // Truncate primary checkpoint to 0 bytes -> fresh FileCheckpointStore recovers from .bak
    fs::write(&cp_path, b"").unwrap();
    let fresh_load = FileCheckpointStore::new(&cp_path)
        .load()
        .await
        .unwrap()
        .unwrap();
    assert!(
        fresh_load.batch_seq < committed_before_trunc,
        "recovered .bak should hold previous committed checkpoint"
    );

    // Saving a higher batch_seq while primary is truncated repairs primary without corrupting .bak
    let next_seq = committed_before_trunc + 1;
    FileCheckpointStore::new(&cp_path)
        .save(&mk(next_seq))
        .await
        .unwrap();
    assert_eq!(
        FileCheckpointStore::new(&cp_path)
            .load()
            .await
            .unwrap()
            .unwrap()
            .batch_seq,
        next_seq
    );

    // A stale Windows directory entry is harmless only when direct metadata
    // lookup confirms NotFound. Access and sharing failures are test failures.
    FileCheckpointStore::new(&cp_path).reset().await.unwrap();
    assert!(!cp_path.exists());
    assert!(!cp_path.with_file_name("cp.json.bak").exists());
    let scratch = cp_path.with_file_name("cp.json.bak.tmp");
    assert_eq!(
        fs::symlink_metadata(&scratch).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    assert_eq!(
        fs::File::open(&scratch).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    assert!(FileCheckpointStore::new(&cp_path)
        .load()
        .await
        .unwrap()
        .is_none());
    let entries: Vec<String> = fs::read_dir(cp_path.parent().unwrap())
        .unwrap()
        .map(|e| e.unwrap())
        .filter(|e| !matches!(fs::symlink_metadata(e.path()), Err(err) if err.kind()==std::io::ErrorKind::NotFound))
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        entries.is_empty(),
        "reset() left residual checkpoint files: {entries:?}"
    );
}

#[tokio::test]
async fn engine_oversized_event_batch_size_one_and_source_error_mid_batch() {
    let make_ev = |seq: u64, payload_len: usize| -> CdcEvent {
        CdcEvent {
            seq_in_stream: seq,
            engine: EngineKind::Postgres,
            entity: EntityRef::new(Some("public"), "t"),
            key: RecordKey::from_fields(BTreeMap::from([(
                "id".into(),
                CanonicalValue::Int64(seq as i64),
            )])),
            op: ChangeOp::Insert {
                after: BTreeMap::from([
                    ("id".into(), CanonicalValue::Int64(seq as i64)),
                    (
                        "data".into(),
                        CanonicalValue::String("x".repeat(payload_len)),
                    ),
                ]),
            },
            position: SourcePosition::PostgresLsn {
                commit_lsn: seq * 10,
                op_seq_in_tx: 0,
                slot: "s".into(),
            },
            event_time_micros: None,
            approx_bytes: 0,
        }
        .with_computed_size()
    };

    // 1. Single oversized event (approx_bytes > max_batch_bytes) flushes cleanly
    let mut acc = BatchAccumulator::new(10, 128, None);
    let oversized = make_ev(1, 1024);
    assert!(oversized.approx_bytes > 128);
    let batch = acc
        .push(oversized)
        .expect("oversized event must flush immediately");
    assert_eq!(batch.events.len(), 1);
    assert!(batch.byte_size_estimate > 128);
    assert!(acc.is_empty());

    // 2. batch_size = 1 commits each event as its own mini-batch
    struct VecResultSource(Vec<Result<CdcEvent>>);
    #[async_trait]
    impl CdcSourceReader for VecResultSource {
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
            let items = std::mem::take(&mut self.0);
            tokio::spawn(async move {
                for item in items {
                    if tx.send(item).await.is_err() {
                        break;
                    }
                }
            });
            Ok(SourceStream {
                events: rx,
                ack: Arc::new(NoopAckHandle),
            })
        }
    }

    let mapper = Arc::new(SchemaMapper::new(
        EngineKind::Postgres,
        EngineKind::Postgres,
        vec![],
    ));
    let cp1: Arc<dyn CheckpointStore> = Arc::new(InMemoryCheckpointStore::new());
    let target1 = RecordingTargetWriter::new(EngineKind::Postgres);
    let mut src1 = VecResultSource(vec![
        Ok(make_ev(1, 8)),
        Ok(make_ev(2, 8)),
        Ok(make_ev(3, 8)),
    ]);
    let runner1 = PipelineRunner::new(fast_cfg(1), "bs1", Arc::clone(&mapper), Arc::clone(&cp1));
    let stats1 = runner1
        .run(
            &mut src1,
            &target1,
            CancellationToken::new(),
            PipelineRunOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(stats1.batches_committed, 3);
    assert_eq!(stats1.events_applied, 3);
    assert_eq!(cp1.load().await.unwrap().unwrap().batch_seq, 3);

    // 3. Source error mid-batch (batch_size = 5, 2 events emitted, then Err):
    //    partial batch MUST NOT be applied or checkpointed!
    let cp2: Arc<dyn CheckpointStore> = Arc::new(InMemoryCheckpointStore::new());
    let target2 = RecordingTargetWriter::new(EngineKind::Postgres);
    let mut src2 = VecResultSource(vec![
        Ok(make_ev(1, 8)),
        Ok(make_ev(2, 8)),
        Err(ReplicatorError::transient("mid-batch stream failure")),
    ]);
    let runner2 = PipelineRunner::new(fast_cfg(5), "err-mid-batch", mapper, Arc::clone(&cp2));
    let err = runner2
        .run(
            &mut src2,
            &target2,
            CancellationToken::new(),
            PipelineRunOptions::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Transient);
    assert_eq!(
        target2.total_record_count(),
        0,
        "partial batch must NOT be applied to target on source error"
    );
    assert!(
        cp2.load().await.unwrap().is_none(),
        "checkpoint must NOT be saved on source error mid-batch"
    );
}
