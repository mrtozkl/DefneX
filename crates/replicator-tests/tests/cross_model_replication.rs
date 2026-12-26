use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bson::{doc, oid::ObjectId, Bson};
use replicator_core::{
    CanonicalValue, CheckpointStore, EngineConfig, EngineKind, EntityRef, SchemaMapper,
    TableMappingConfig,
};
use replicator_engine::{
    FileCheckpointStore, PipelineRunOptions, PipelineRunner, PipelineStopReason,
};
use replicator_tests::{
    build_canonical_harness_source, couchbase_dcp, lookup_ci, mongo_oplogs, mssql_rows,
    oracle_rows, pg_frames, print_coverage_summary, report_coverage, CoverageMode,
    RecordingTargetWriter,
};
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

fn fast_engine_config(batch_size: usize) -> EngineConfig {
    EngineConfig {
        batch_size,
        batch_timeout_ms: 50,
        channel_capacity: 128,
        max_batch_bytes: 1024 * 1024,
        flush_on_shutdown: true,
        max_retries: 2,
        retry_initial_ms: 1,
        retry_max_ms: 5,
        ..Default::default()
    }
}

#[tokio::test]
async fn r2r_oracle_to_postgres_insert_update_delete_with_renames() {
    use oracle_rows::*;

    let dir = TestTempDir::new("xmodel_r2r");
    let cp_store: Arc<dyn CheckpointStore> =
        Arc::new(FileCheckpointStore::new(dir.path().join("cp.json")));

    let mut renames = BTreeMap::new();
    renames.insert("ID".to_string(), "customer_id".to_string());
    renames.insert("FULL_NAME".to_string(), "full_name".to_string());
    renames.insert("TIER".to_string(), "tier".to_string());

    let rule = TableMappingConfig {
        source_namespace: Some("HR".to_string()),
        source_name: "CUSTOMERS".to_string(),
        target_namespace: Some("public".to_string()),
        target_name: "customers".to_string(),
        key_columns: vec!["customer_id".to_string()],
        column_renames: renames,
        ..Default::default()
    };

    let mapper = Arc::new(SchemaMapper::new(
        EngineKind::Oracle,
        EngineKind::Postgres,
        vec![rule.clone()],
    ));
    let rows = vec![
        dml_row(
            100,
            "TX1",
            1,
            "INSERT",
            Some("HR"),
            Some("CUSTOMERS"),
            r#"insert into "HR"."CUSTOMERS"("ID","FULL_NAME","TIER") values (1,'Ada Lovelace','gold');"#,
            0,
            "0x01",
            1,
        ),
        dml_row(
            101,
            "TX1",
            1,
            "INSERT",
            Some("HR"),
            Some("CUSTOMERS"),
            r#"insert into "HR"."CUSTOMERS"("ID","FULL_NAME","TIER") values (2,'Alan Turing','silver');"#,
            0,
            "0x01",
            2,
        ),
        commit_row(102, 102, "TX1", "0x01", 3),
        dml_row(
            105,
            "TX2",
            3,
            "UPDATE",
            Some("HR"),
            Some("CUSTOMERS"),
            r#"update "HR"."CUSTOMERS" set "TIER" = 'platinum' where "ID" = 1;"#,
            0,
            "0x02",
            1,
        ),
        dml_row(
            106,
            "TX2",
            2,
            "DELETE",
            Some("HR"),
            Some("CUSTOMERS"),
            r#"delete from "HR"."CUSTOMERS" where "ID" = 2;"#,
            0,
            "0x02",
            2,
        ),
        commit_row(107, 107, "TX2", "0x02", 3),
    ];

    let mut source = make_oracle_source(vec![rows], Arc::clone(&mapper));
    let target = RecordingTargetWriter::new(EngineKind::Postgres);
    let runner = PipelineRunner::new(
        fast_engine_config(2),
        "r2r-oracle-pg",
        mapper,
        Arc::clone(&cp_store),
    );

    let stats = runner
        .run(
            &mut source,
            &target,
            CancellationToken::new(),
            PipelineRunOptions {
                ensure_target_schema: true,
                mappings_for_schema: vec![rule],
                ..Default::default()
            },
        )
        .await
        .unwrap();

    assert_eq!(stats.stop_reason, PipelineStopReason::SourceEof);
    assert_eq!(stats.events_applied, 4);
    assert_eq!(target.ensured_schemas().len(), 1);

    let target_entity = EntityRef::new(Some("public"), "customers");
    let rec1 = target.get_record(&target_entity, "1").expect("customer 1");
    assert_eq!(
        rec1.get("full_name"),
        Some(&CanonicalValue::String("Ada Lovelace".into()))
    );
    assert_eq!(
        rec1.get("tier"),
        Some(&CanonicalValue::String("platinum".into()))
    );
    assert!(target.get_record(&target_entity, "2").is_none());

    report_coverage(
        "r2r_oracle_to_postgres_insert_update_delete_with_renames",
        EngineKind::Oracle,
        EngineKind::Postgres,
        CoverageMode::Harness,
    );
}

#[tokio::test]
async fn d2d_mongodb_to_couchbase_partial_diff_unset_and_delete() {
    use mongo_oplogs::*;

    let dir = TestTempDir::new("xmodel_d2d");
    let cp_store: Arc<dyn CheckpointStore> =
        Arc::new(FileCheckpointStore::new(dir.path().join("cp.json")));

    let rule = TableMappingConfig {
        source_namespace: Some("app".to_string()),
        source_name: "users".to_string(),
        target_namespace: Some("cb_bucket._default".to_string()),
        target_name: "users".to_string(),
        ..Default::default()
    };
    let mapper = Arc::new(SchemaMapper::new(
        EngineKind::MongoDb,
        EngineKind::Couchbase,
        vec![rule],
    ));

    let oid = ObjectId::parse_str("65f1a2b3c4d5e6f708192a3b").unwrap();
    let docs = vec![
        insert_oplog(
            1_700_000_001,
            1,
            1,
            "app.users",
            doc! {
                "_id": oid,
                "name": "Grace",
                "legacy": "v1",
                "profile": { "city": "NYC", "old_zip": "10001" }
            },
        ),
        insert_oplog(
            1_700_000_001,
            2,
            1,
            "app.users",
            doc! { "_id": "u-del", "name": "Temp" },
        ),
        update_v2_diff_oplog(
            1_700_000_002,
            1,
            1,
            "app.users",
            Bson::ObjectId(oid),
            doc! {
                "u": { "name": "Grace Hopper" },
                "d": { "legacy": true },
                "sprofile": { "u": { "city": "Arlington" }, "d": { "old_zip": true } }
            },
        ),
        delete_oplog(
            1_700_000_002,
            2,
            1,
            "app.users",
            Bson::String("u-del".into()),
        ),
    ];

    let mut source = make_mongo_source(docs, Some("app".into()), vec![], Arc::clone(&mapper));
    let target = RecordingTargetWriter::new(EngineKind::Couchbase);
    let runner = PipelineRunner::new(
        fast_engine_config(2),
        "d2d-mongo-cb",
        mapper,
        Arc::clone(&cp_store),
    );

    let stats = runner
        .run(
            &mut source,
            &target,
            CancellationToken::new(),
            PipelineRunOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(stats.events_applied, 4);

    let target_entity = EntityRef::new(Some("cb_bucket._default"), "users");
    let doc1 = target
        .get_record(&target_entity, "65f1a2b3c4d5e6f708192a3b")
        .expect("updated doc");
    assert_eq!(
        doc1.get("name"),
        Some(&CanonicalValue::String("Grace Hopper".into()))
    );
    assert!(!doc1.contains_key("legacy"), "unset field must be removed");
    match doc1.get("profile") {
        Some(CanonicalValue::Document(p)) => {
            assert_eq!(
                p.get("city"),
                Some(&CanonicalValue::String("Arlington".into()))
            );
            assert!(
                !p.contains_key("old_zip"),
                "nested unset field must be removed"
            );
        }
        other => panic!("expected nested profile doc, got {other:?}"),
    }
    assert!(target.get_record(&target_entity, "u-del").is_none());

    report_coverage(
        "d2d_mongodb_to_couchbase_partial_diff_unset_and_delete",
        EngineKind::MongoDb,
        EngineKind::Couchbase,
        CoverageMode::Harness,
    );
}

#[tokio::test]
async fn r2d_postgres_to_mongodb_unflattens_dot_paths_and_embeds_meta() {
    use pg_frames::*;

    let dir = TestTempDir::new("xmodel_r2d");
    let cp_store: Arc<dyn CheckpointStore> =
        Arc::new(FileCheckpointStore::new(dir.path().join("cp.json")));

    let rule = TableMappingConfig {
        source_namespace: Some("public".into()),
        source_name: "orders".into(),
        target_namespace: Some("analytics".into()),
        target_name: "orders".into(),
        unflatten_dot_paths: true,
        unflatten_separator: Some(".".into()),
        embed_cdc_meta: true,
        ..Default::default()
    };
    let mapper = Arc::new(SchemaMapper::new(
        EngineKind::Postgres,
        EngineKind::MongoDb,
        vec![rule],
    ));

    let cols = vec![
        PgRelColSpec::key("order_id", 23),
        PgRelColSpec::col("shipping.city", 25),
        PgRelColSpec::col("shipping.country", 25),
        PgRelColSpec::col("total", 1700),
    ];
    let frames = vec![
        wrap_xlog_data(
            10,
            10,
            1000,
            &pgoutput_relation(1, "public", "orders", b'd', &cols),
        ),
        wrap_xlog_data(10, 10, 1000, &pgoutput_begin(10, 1000, 1)),
        wrap_xlog_data(
            10,
            10,
            1000,
            &pgoutput_insert(
                1,
                &[
                    PgColVal::Text("100".into()),
                    PgColVal::Text("Istanbul".into()),
                    PgColVal::Text("TR".into()),
                    PgColVal::Text("150.00".into()),
                ],
            ),
        ),
        wrap_xlog_data(
            10,
            10,
            1000,
            &pgoutput_insert(
                1,
                &[
                    PgColVal::Text("101".into()),
                    PgColVal::Text("Ankara".into()),
                    PgColVal::Text("TR".into()),
                    PgColVal::Text("80.00".into()),
                ],
            ),
        ),
        wrap_xlog_data(10, 10, 1000, &pgoutput_commit(0, 10, 20, 1000)),
        wrap_xlog_data(30, 30, 2000, &pgoutput_begin(30, 2000, 2)),
        wrap_xlog_data(
            30,
            30,
            2000,
            &pgoutput_update(
                1,
                Some((true, &[PgColVal::Text("100".into())])),
                &[
                    PgColVal::Text("100".into()),
                    PgColVal::Text("Izmir".into()),
                    PgColVal::Text("TR".into()),
                    PgColVal::Text("175.50".into()),
                ],
            ),
        ),
        wrap_xlog_data(
            30,
            30,
            2000,
            &pgoutput_delete(1, true, &[PgColVal::Text("101".into())]),
        ),
        wrap_xlog_data(30, 30, 2000, &pgoutput_commit(0, 30, 40, 2000)),
    ];

    let mut source = make_pg_source(frames, Arc::clone(&mapper));
    let target = RecordingTargetWriter::new(EngineKind::MongoDb);
    let runner = PipelineRunner::new(
        fast_engine_config(2),
        "r2d-pg-mongo",
        mapper,
        Arc::clone(&cp_store),
    );

    let stats = runner
        .run(
            &mut source,
            &target,
            CancellationToken::new(),
            PipelineRunOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(stats.events_applied, 4);

    let target_entity = EntityRef::new(Some("analytics"), "orders");
    let doc100 = target.get_record(&target_entity, "100").expect("doc 100");
    assert_eq!(
        doc100.get("_id"),
        Some(&CanonicalValue::String("100".into()))
    );
    assert!(doc100.contains_key("_cdc_meta"));
    match doc100.get("shipping") {
        Some(CanonicalValue::Document(s)) => {
            assert_eq!(s.get("city"), Some(&CanonicalValue::String("Izmir".into())));
        }
        other => panic!("expected nested shipping doc, got {other:?}"),
    }
    assert!(target.get_record(&target_entity, "101").is_none());

    report_coverage(
        "r2d_postgres_to_mongodb_unflattens_dot_paths_and_embeds_meta",
        EngineKind::Postgres,
        EngineKind::MongoDb,
        CoverageMode::Harness,
    );
}

#[tokio::test]
async fn d2r_couchbase_and_mongo_to_relational_flatten_overflow_unset_null_and_delete() {
    use couchbase_dcp::*;
    use mongo_oplogs::*;

    let dir = TestTempDir::new("xmodel_d2r");
    let cp_store: Arc<dyn CheckpointStore> = Arc::new(FileCheckpointStore::new(
        dir.path().join("cp_mongo_pg.json"),
    ));

    // Part A: MongoDB -> PostgreSQL with flattening, overflow JSON, partial diff + unset->NULL
    let rule_pg = TableMappingConfig {
        source_namespace: Some("app".into()),
        source_name: "profiles".into(),
        target_namespace: Some("public".into()),
        target_name: "profiles".into(),
        doc_id_column: Some("doc_id".into()),
        flatten_separator: Some("_".into()),
        max_flatten_depth: Some(2),
        mapped_columns: vec![
            "doc_id".into(),
            "name".into(),
            "addr_city".into(),
            "legacy".into(),
        ],
        overflow_json_column: Some("extra_json".into()),
        ..Default::default()
    };
    let mapper_pg = Arc::new(SchemaMapper::new(
        EngineKind::MongoDb,
        EngineKind::Postgres,
        vec![rule_pg],
    ));

    let docs = vec![
        insert_oplog(
            100,
            1,
            1,
            "app.profiles",
            doc! {
                "_id": "p-1",
                "name": "Ada",
                "legacy": "old-flag",
                "addr": { "city": "London", "geo": { "lat": 51.5 } },
                "notes": "vip"
            },
        ),
        insert_oplog(
            100,
            2,
            1,
            "app.profiles",
            doc! { "_id": "p-2", "name": "DeleteMe", "legacy": "x" },
        ),
        update_v2_diff_oplog(
            101,
            1,
            1,
            "app.profiles",
            Bson::String("p-1".into()),
            doc! {
                "u": { "name": "Ada Byron" },
                "d": { "legacy": true },
                "saddr": { "u": { "city": "Cambridge" } }
            },
        ),
        delete_oplog(101, 2, 1, "app.profiles", Bson::String("p-2".into())),
    ];

    let mut mongo_src = make_mongo_source(docs, Some("app".into()), vec![], Arc::clone(&mapper_pg));
    let pg_target = RecordingTargetWriter::new(EngineKind::Postgres);
    let runner = PipelineRunner::new(fast_engine_config(2), "d2r-mongo-pg", mapper_pg, cp_store);
    let stats = runner
        .run(
            &mut mongo_src,
            &pg_target,
            CancellationToken::new(),
            PipelineRunOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(stats.events_applied, 4);

    let pg_entity = EntityRef::new(Some("public"), "profiles");
    let row1 = pg_target.get_record(&pg_entity, "p-1").expect("row p-1");
    assert_eq!(
        row1.get("name"),
        Some(&CanonicalValue::String("Ada Byron".into()))
    );
    assert_eq!(
        row1.get("addr_city"),
        Some(&CanonicalValue::String("Cambridge".into()))
    );
    assert_eq!(
        row1.get("legacy"),
        Some(&CanonicalValue::Null),
        "unset_fields on D2R partial diff must set relational column to Null"
    );
    assert!(row1.contains_key("extra_json"));
    assert!(pg_target.get_record(&pg_entity, "p-2").is_none());
    report_coverage(
        "d2r_mongo_to_postgres",
        EngineKind::MongoDb,
        EngineKind::Postgres,
        CoverageMode::Harness,
    );

    // Part B: Couchbase -> MSSQL with Snappy+XATTR+LEB128 + expiration delete
    let cp_cb: Arc<dyn CheckpointStore> = Arc::new(FileCheckpointStore::new(
        dir.path().join("cp_cb_mssql.json"),
    ));
    let rule_mssql = TableMappingConfig {
        source_namespace: Some("cb._default".into()),
        source_name: "orders".into(),
        target_namespace: Some("dbo".into()),
        target_name: "orders".into(),
        doc_id_column: Some("doc_id".into()),
        ..Default::default()
    };
    let mapper_mssql = Arc::new(SchemaMapper::new(
        EngineKind::Couchbase,
        EngineKind::Mssql,
        vec![rule_mssql],
    ));

    let packets = vec![
        system_event_collection_create_pkt(0, 1, 9, "orders"),
        snapshot_marker_pkt(0, 1, 10, 1),
        json_mutation_pkt(
            0,
            2,
            1,
            Some(9),
            "ord-1",
            &serde_json::json!({ "status": "created", "total": 50 }),
            true,
            true,
        ),
        json_mutation_pkt(
            0,
            3,
            1,
            Some(9),
            "ord-2",
            &serde_json::json!({ "status": "temp", "total": 10 }),
            false,
            false,
        ),
        json_mutation_pkt(
            0,
            4,
            2,
            Some(9),
            "ord-1",
            &serde_json::json!({ "status": "settled", "total": 55 }),
            true,
            false,
        ),
        expiration_pkt(0, 5, &key_with_collection(9, "ord-2")),
    ];

    let mut cb_src = make_cb_source(
        packets,
        "cb",
        Some("_default"),
        vec!["orders".into()],
        true,
        Arc::clone(&mapper_mssql),
    );
    let mssql_target = RecordingTargetWriter::new(EngineKind::Mssql);
    let runner_cb = PipelineRunner::new(fast_engine_config(2), "d2r-cb-mssql", mapper_mssql, cp_cb);
    let stats_cb = runner_cb
        .run(
            &mut cb_src,
            &mssql_target,
            CancellationToken::new(),
            PipelineRunOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(stats_cb.events_applied, 4);

    let mssql_entity = EntityRef::new(Some("dbo"), "orders");
    let mrow1 = mssql_target
        .get_record(&mssql_entity, "ord-1")
        .expect("ord-1");
    assert_eq!(
        mrow1.get("status"),
        Some(&CanonicalValue::String("settled".into()))
    );
    assert!(mssql_target.get_record(&mssql_entity, "ord-2").is_none());
    report_coverage(
        "d2r_couchbase_to_mssql",
        EngineKind::Couchbase,
        EngineKind::Mssql,
        CoverageMode::Harness,
    );

    // Part C: MSSQL -> Oracle (R2R sanity check)
    let cp_orcl: Arc<dyn CheckpointStore> = Arc::new(FileCheckpointStore::new(
        dir.path().join("cp_mssql_orcl.json"),
    ));
    let mapper_orcl = Arc::new(SchemaMapper::new(
        EngineKind::Mssql,
        EngineKind::Oracle,
        vec![],
    ));
    let mut mssql_src = mssql_rows::make_mssql_source(
        vec![vec![mssql_rows::insert_row(
            "dbo_t",
            EntityRef::new(Some("dbo"), "t"),
            mssql_rows::lsn10(1, 1, 1),
            mssql_rows::lsn10(0, 0, 1),
            vec!["id".into()],
            BTreeMap::from([
                ("id".into(), CanonicalValue::Int64(1)),
                ("v".into(), CanonicalValue::String("ok".into())),
            ]),
        )]],
        vec!["dbo_t".into()],
        Arc::clone(&mapper_orcl),
    );
    let orcl_target = RecordingTargetWriter::new(EngineKind::Oracle);
    let runner_orcl = PipelineRunner::new(
        fast_engine_config(1),
        "r2r-mssql-orcl",
        mapper_orcl,
        cp_orcl,
    );
    let stats_orcl = runner_orcl
        .run(
            &mut mssql_src,
            &orcl_target,
            CancellationToken::new(),
            PipelineRunOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(stats_orcl.events_applied, 1);
    report_coverage(
        "r2r_mssql_to_oracle",
        EngineKind::Mssql,
        EngineKind::Oracle,
        CoverageMode::Harness,
    );
}

#[tokio::test]
async fn full_25_engine_pair_matrix_insert_update_delete_end_to_end() {
    let engines = [
        EngineKind::Postgres,
        EngineKind::MongoDb,
        EngineKind::Mssql,
        EngineKind::Oracle,
        EngineKind::Couchbase,
    ];
    let dir = TestTempDir::new("xmodel_matrix");
    let mut coverage_entries = Vec::with_capacity(25);

    for src_engine in engines {
        for dst_engine in engines {
            let mapping = TableMappingConfig {
                source_namespace: None,
                source_name: "*".to_string(),
                target_namespace: Some("target_ns".to_string()),
                target_name: "items".to_string(),
                doc_id_column: Some("id".to_string()),
                unflatten_dot_paths: true,
                unflatten_separator: Some(".".to_string()),
                ..Default::default()
            };
            let mapper = Arc::new(SchemaMapper::new(src_engine, dst_engine, vec![mapping]));
            let mut source = build_canonical_harness_source(src_engine, Arc::clone(&mapper));
            let target = RecordingTargetWriter::new(dst_engine);

            let cp_file = dir
                .path()
                .join(format!("{src_engine}_to_{dst_engine}.json"));
            let cp_store: Arc<dyn CheckpointStore> = Arc::new(FileCheckpointStore::new(&cp_file));
            let runner = PipelineRunner::new(
                fast_engine_config(2),
                format!("matrix-{src_engine}-to-{dst_engine}"),
                mapper,
                Arc::clone(&cp_store),
            );

            let stats = runner
                .run(
                    source.as_mut(),
                    &target,
                    CancellationToken::new(),
                    PipelineRunOptions::default(),
                )
                .await
                .unwrap_or_else(|e| panic!("pipeline {src_engine}->{dst_engine} failed: {e}"));

            assert_eq!(stats.stop_reason, PipelineStopReason::SourceEof);
            assert_eq!(
                stats.events_applied, 4,
                "{src_engine}->{dst_engine} expected 4 events (2 ins, 1 upd, 1 del)"
            );

            let target_entity = EntityRef::new(Some("target_ns"), "items");
            let recs = target.records_for(&target_entity);
            assert_eq!(
                recs.len(),
                1,
                "{src_engine}->{dst_engine} expected 1 surviving record after delete of id=2"
            );
            let surviving = recs.get("1").expect("record '1' must exist");
            assert_eq!(
                lookup_ci(surviving, "name"),
                Some(&CanonicalValue::String("Alice-Updated".into())),
                "{src_engine}->{dst_engine} update mismatch"
            );
            assert_eq!(
                lookup_ci(surviving, "tier"),
                Some(&CanonicalValue::String("platinum".into())),
                "{src_engine}->{dst_engine} tier mismatch"
            );

            let cp = cp_store
                .load()
                .await
                .unwrap()
                .expect("checkpoint persisted");
            assert_eq!(cp.events_applied, 4);
            assert_eq!(cp.position.engine(), src_engine);

            coverage_entries.push(report_coverage(
                "full_25_engine_pair_matrix",
                src_engine,
                dst_engine,
                CoverageMode::Harness,
            ));
        }
    }

    assert_eq!(coverage_entries.len(), 25);
    print_coverage_summary("cross_model_matrix_25", &coverage_entries);
}
