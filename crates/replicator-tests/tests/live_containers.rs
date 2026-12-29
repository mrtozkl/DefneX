use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use replicator_connectors::ConnectorRegistry;
use replicator_core::{
    CanonicalValue, CheckpointStore, CouchbaseTargetConfig, EngineConfig, EngineKind, EntityRef,
    MongoTargetConfig, MssqlTargetConfig, OracleTargetConfig, PostgresTargetConfig, SchemaMapper,
    TableMappingConfig, TargetConfig, TargetWriter, TlsConfig,
};
use replicator_engine::{
    FileCheckpointStore, PipelineRunOptions, PipelineRunner, PipelineStopReason,
};
use replicator_tests::{
    build_canonical_harness_source, lookup_ci, print_coverage_summary, probe_all_live_endpoints,
    report_coverage, CoverageEntry, CoverageMode, LiveProbeResult, RecordingTargetWriter,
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

fn build_live_target_config(probe: &LiveProbeResult) -> Option<TargetConfig> {
    let raw = probe.configured_value.as_deref()?;
    match probe.engine {
        EngineKind::Postgres => Some(TargetConfig::Postgres(PostgresTargetConfig {
            connection_string: Some(raw.to_string()),
            host: None,
            port: None,
            database: None,
            username: None,
            password: None,
            default_schema: Some("public".to_string()),
            auto_create_target: true,
            max_params_per_stmt: 16_000,
            tls: TlsConfig::default(),
        })),
        EngineKind::MongoDb => Some(TargetConfig::MongoDb(MongoTargetConfig {
            uri: raw.to_string(),
            database: "replicator_live_test".to_string(),
            ordered_writes: true,
            auto_create_target: true,
            tls: TlsConfig::default(),
        })),
        EngineKind::Mssql => {
            let (host, port, database, username, password) =
                parse_kv_dsn(raw, 1433, "master", "sa");
            Some(TargetConfig::Mssql(MssqlTargetConfig {
                host,
                port,
                database,
                username,
                password,
                default_schema: Some("dbo".to_string()),
                trust_server_certificate: true,
                auto_create_target: true,
                max_params_per_stmt: 1800,
                tls: TlsConfig::default(),
            }))
        }
        EngineKind::Oracle => {
            let (host, port, service_name, username, password) =
                parse_oracle_dsn(raw, 1521, "FREEPDB1", "system");
            Some(TargetConfig::Oracle(OracleTargetConfig {
                host,
                port,
                service_name,
                username,
                password,
                default_schema: None,
                auto_create_target: true,
                tls: TlsConfig::default(),
            }))
        }
        EngineKind::Couchbase => {
            let (conn, bucket, user, pass) = parse_couchbase_dsn(raw);
            Some(TargetConfig::Couchbase(CouchbaseTargetConfig {
                connection_string: conn,
                bucket,
                username: user,
                password: pass,
                scope: Some("_default".to_string()),
                collection: Some("_default".to_string()),
                max_concurrency: 8,
                tls: TlsConfig::default(),
            }))
        }
        EngineKind::S3 | EngineKind::Iceberg | EngineKind::Kafka => None,
    }
}

fn parse_kv_dsn(
    raw: &str,
    default_port: u16,
    default_db: &str,
    default_user: &str,
) -> (String, u16, String, String, String) {
    let mut host = "127.0.0.1".to_string();
    let mut port = default_port;
    let mut db = default_db.to_string();
    let mut user = default_user.to_string();
    let mut pass = String::new();
    for part in raw.split([';', ' ']) {
        if let Some((k, v)) = part.split_once('=') {
            match k.trim().to_ascii_lowercase().as_str() {
                "host" | "server" => {
                    if let Some((h, p)) = v.trim().split_once(',') {
                        host = h.to_string();
                        if let Ok(pn) = p.parse() {
                            port = pn;
                        }
                    } else {
                        host = v.trim().to_string();
                    }
                }
                "port" => {
                    if let Ok(pn) = v.trim().parse() {
                        port = pn;
                    }
                }
                "database" | "dbname" | "initial catalog" => db = v.trim().to_string(),
                "user" | "uid" | "user id" | "username" => user = v.trim().to_string(),
                "password" | "pwd" => pass = v.trim().to_string(),
                _ => {}
            }
        }
    }
    (host, port, db, user, pass)
}

fn parse_oracle_dsn(
    raw: &str,
    default_port: u16,
    default_service: &str,
    default_user: &str,
) -> (String, u16, String, String, String) {
    let trimmed = raw.trim().strip_prefix("oracle://").unwrap_or(raw.trim());
    let (creds, host_part) = trimmed
        .rsplit_once('@')
        .map(|(c, h)| (Some(c), h))
        .unwrap_or((None, trimmed));
    let (user, pass) = match creds {
        Some(c) => c
            .split_once(':')
            .map(|(u, p)| (u.to_string(), p.to_string()))
            .unwrap_or_else(|| (c.to_string(), String::new())),
        None => (default_user.to_string(), String::new()),
    };
    let (hp, service) = host_part
        .split_once('/')
        .map(|(h, s)| (h, s.to_string()))
        .unwrap_or((host_part, default_service.to_string()));
    let (host, port) = hp
        .split_once(':')
        .map(|(h, p)| (h.to_string(), p.parse().unwrap_or(default_port)))
        .unwrap_or_else(|| (hp.to_string(), default_port));
    (host, port, service, user, pass)
}

fn parse_couchbase_dsn(raw: &str) -> (String, String, String, String) {
    let trimmed = raw.trim();
    let without_scheme = trimmed
        .strip_prefix("couchbase://")
        .or_else(|| trimmed.strip_prefix("couchbases://"))
        .unwrap_or(trimmed);
    let (creds, rest) = without_scheme
        .rsplit_once('@')
        .map(|(c, r)| (Some(c), r))
        .unwrap_or((None, without_scheme));
    let (user, pass) = match creds {
        Some(c) => c
            .split_once(':')
            .map(|(u, p)| (u.to_string(), p.to_string()))
            .unwrap_or_else(|| (c.to_string(), String::new())),
        None => ("Administrator".to_string(), "password".to_string()),
    };
    let (host, bucket) = rest
        .split_once('/')
        .map(|(h, b)| (h, b.to_string()))
        .unwrap_or((rest, "default".to_string()));
    (format!("couchbase://{host}"), bucket, user, pass)
}

#[tokio::test]
async fn probe_live_databases_and_run_end_to_end_with_clean_harness_fallback() {
    let probes = probe_all_live_endpoints().await;
    let probe_map: HashMap<EngineKind, LiveProbeResult> =
        probes.iter().map(|p| (p.engine, p.clone())).collect();

    for probe in &probes {
        println!(
            "[PROBE] engine={} env_var={} reachable={} detail={}",
            probe.engine, probe.env_var, probe.reachable, probe.detail
        );
    }

    let pairs = [
        (
            EngineKind::Postgres,
            EngineKind::Oracle,
            "live_or_harness_r2r_pg_oracle",
        ),
        (
            EngineKind::MongoDb,
            EngineKind::Couchbase,
            "live_or_harness_d2d_mongo_cb",
        ),
        (
            EngineKind::Mssql,
            EngineKind::MongoDb,
            "live_or_harness_r2d_mssql_mongo",
        ),
        (
            EngineKind::Oracle,
            EngineKind::Postgres,
            "live_or_harness_r2r_oracle_pg",
        ),
        (
            EngineKind::Couchbase,
            EngineKind::Mssql,
            "live_or_harness_d2r_cb_mssql",
        ),
    ];

    let dir = TestTempDir::new("live_containers");
    let mut coverage: Vec<CoverageEntry> = Vec::with_capacity(pairs.len());

    for (src_engine, dst_engine, test_name) in pairs {
        let mapping = TableMappingConfig {
            source_namespace: None,
            source_name: "*".to_string(),
            target_namespace: Some("repl_test".to_string()),
            target_name: "items".to_string(),
            doc_id_column: Some("id".to_string()),
            key_columns: vec!["id".to_string()],
            mapped_columns: vec!["id".into(), "name".into(), "tier".into(), "amount".into()],
            unflatten_dot_paths: true,
            ..Default::default()
        };
        let mapper = Arc::new(SchemaMapper::new(
            src_engine,
            dst_engine,
            vec![mapping.clone()],
        ));
        let mut source = build_canonical_harness_source(src_engine, Arc::clone(&mapper));

        let target_probe = probe_map.get(&dst_engine).expect("probe exists");
        let live_writer: Option<Box<dyn TargetWriter>> = if target_probe.reachable {
            if let Some(target_cfg) = build_live_target_config(target_probe) {
                ConnectorRegistry::create_target(&target_cfg).await.ok()
            } else {
                None
            }
        } else {
            None
        };

        let cp_store: Arc<dyn CheckpointStore> = Arc::new(FileCheckpointStore::new(
            dir.path().join(format!("{test_name}.json")),
        ));
        let runner = PipelineRunner::new(
            EngineConfig {
                batch_size: 2,
                batch_timeout_ms: 50,
                channel_capacity: 64,
                max_batch_bytes: 1024 * 1024,
                flush_on_shutdown: true,
                max_retries: 2,
                retry_initial_ms: 5,
                retry_max_ms: 20,
                ..Default::default()
            },
            test_name,
            mapper,
            Arc::clone(&cp_store),
        );

        let mode = if let Some(writer) = live_writer.as_ref() {
            let stats = runner
                .run(
                    source.as_mut(),
                    writer.as_ref(),
                    CancellationToken::new(),
                    PipelineRunOptions {
                        ensure_target_schema: true,
                        mappings_for_schema: vec![mapping],
                        ..Default::default()
                    },
                )
                .await
                .expect("live target pipeline run");
            assert_eq!(stats.stop_reason, PipelineStopReason::SourceEof);
            assert_eq!(stats.events_applied, 4);
            CoverageMode::Live
        } else {
            let harness_writer = RecordingTargetWriter::new(dst_engine);
            let stats = runner
                .run(
                    source.as_mut(),
                    &harness_writer,
                    CancellationToken::new(),
                    PipelineRunOptions::default(),
                )
                .await
                .expect("harness target pipeline run");
            assert_eq!(stats.stop_reason, PipelineStopReason::SourceEof);
            assert_eq!(stats.events_applied, 4);

            let entity = EntityRef::new(Some("repl_test"), "items");
            let rec = harness_writer
                .get_record(&entity, "1")
                .expect("updated record 1");
            assert_eq!(
                lookup_ci(&rec, "name"),
                Some(&CanonicalValue::String("Alice-Updated".into()))
            );
            assert!(harness_writer.get_record(&entity, "2").is_none());
            CoverageMode::Harness
        };

        coverage.push(report_coverage(test_name, src_engine, dst_engine, mode));
    }

    print_coverage_summary("live_containers", &coverage);
    assert_eq!(coverage.len(), 5);
}

#[tokio::test]
async fn live_s3_parquet_roundtrip_when_configured() {
    let Ok(endpoint) = std::env::var("REPLICATOR_LIVE_S3_ENDPOINT") else {
        println!("[COVERAGE] test=live_s3_parquet_roundtrip source=s3 target=s3 mode=HARNESS (REPLICATOR_LIVE_S3_ENDPOINT not set)");
        return;
    };
    let bucket =
        std::env::var("REPLICATOR_LIVE_S3_BUCKET").unwrap_or_else(|_| "defnex-lake".to_string());

    let s3_cfg = replicator_core::S3TargetConfig {
        bucket: bucket.clone(),
        prefix: Some("live-test".to_string()),
        region: "us-east-1".to_string(),
        endpoint: Some(endpoint.clone()),
        access_key_id: "defnexadmin".to_string(),
        secret_access_key: "defnexminiosecret".to_string(),
        session_token: None,
        path_style: true,
        format: "parquet".to_string(),
        tls: TlsConfig::default(),
    };
    let writer = replicator_connectors::S3TargetWriter::connect(s3_cfg.clone())
        .await
        .expect("connect S3TargetWriter");

    let mut after = std::collections::BTreeMap::new();
    after.insert("id".to_string(), CanonicalValue::Int64(777));
    after.insert(
        "name".to_string(),
        CanonicalValue::String("DefneX-Parquet".to_string()),
    );
    after.insert("amount".to_string(), CanonicalValue::Float64(123.45));

    let pos = replicator_core::SourcePosition::PostgresLsn {
        commit_lsn: 500,
        op_seq_in_tx: 0,
        slot: "live_slot".to_string(),
    };
    let mut batch = replicator_core::MappedBatch {
        batch_seq: 1,
        high_watermark: pos.clone(),
        byte_size_estimate: 128,
        records: vec![replicator_core::MappedRecord {
            direction: replicator_core::MappingDirection::R2D,
            target_entity: EntityRef::new(Some("public"), "orders"),
            key: replicator_core::RecordKey::from_fields(std::collections::BTreeMap::from([(
                "id".to_string(),
                CanonicalValue::Int64(777),
            )])),
            key_columns: vec!["id".to_string()],
            document_id: "id=777".to_string(),
            op: replicator_core::MappedChangeOp::Insert { after },
            position: pos,
            event_time_micros: Some(0),
        }],
    };

    let mut second = batch.records[0].clone();
    second.document_id = "id=778".into();
    second
        .key
        .fields
        .insert("id".into(), CanonicalValue::Int64(778));
    if let replicator_core::MappedChangeOp::Insert { after } = &mut second.op {
        after.insert("id".into(), CanonicalValue::Int64(778));
    }
    batch.records.push(second);
    let outcome = writer
        .apply_batch(&batch)
        .await
        .expect("write live parquet batch to S3");
    assert_eq!(
        writer
            .apply_batch(&batch)
            .await
            .expect("matching replay")
            .applied_events,
        2
    );
    assert_eq!(outcome.applied_events, 2);

    let keys = writer
        .list_objects(Some("live-test"), None)
        .await
        .expect("list live S3 objects");
    assert!(
        keys.iter()
            .any(|k| k.ends_with("batch_00000000000000000001.parquet")),
        "expected parquet object in S3 listing, got {keys:?}"
    );

    let downloaded = writer
        .get_object("live-test/public/orders/batch_00000000000000000001.parquet")
        .await
        .expect("download parquet object from S3");
    assert_eq!(&downloaded[..4], b"PAR1");

    let mut seq = 0;
    let decoded = replicator_connectors::s3::parquet_codec::decode_parquet_to_events(
        &bucket,
        "live-test/public/orders/batch_00000000000000000001.parquet",
        "orders",
        &downloaded,
        &mut seq,
    )
    .expect("decode live parquet from S3");
    assert_eq!(decoded.len(), 2);

    let config = replicator_core::S3SourceConfig {
        bucket,
        prefix: Some("live-test/public/orders/batch_00000000000000000001.parquet".into()),
        region: s3_cfg.region,
        endpoint: s3_cfg.endpoint,
        access_key_id: s3_cfg.access_key_id,
        secret_access_key: s3_cfg.secret_access_key,
        session_token: None,
        path_style: true,
        poll_interval_ms: 50,
        target_entity: None,
        tls: TlsConfig::default(),
    };
    let dir = TestTempDir::new("s3-resume");
    let mapper = Arc::new(SchemaMapper::new(
        EngineKind::S3,
        EngineKind::MongoDb,
        vec![],
    ));
    let target = RecordingTargetWriter::new(EngineKind::MongoDb);
    for expected in [777, 778] {
        let store = Arc::new(FileCheckpointStore::new(dir.path().join("checkpoint.json")));
        let runner = PipelineRunner::new(
            EngineConfig {
                batch_size: 1,
                ..Default::default()
            },
            "s3-resume",
            mapper.clone(),
            store,
        );
        let mut source =
            replicator_connectors::S3SourceReader::from_live(config.clone(), mapper.clone());
        let options = PipelineRunOptions {
            max_batches: Some(1),
            ..Default::default()
        };
        let stats = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            runner.run(&mut source, &target, CancellationToken::new(), options),
        )
        .await
        .expect("S3 reader did not resume")
        .unwrap();
        assert_eq!(stats.events_applied, 1);
        let batches = target.applied_batches();
        let record = &batches.last().unwrap().records[0];
        assert_eq!(record.document_id, expected.to_string());
    }
    println!("[COVERAGE] test=live_s3_parquet_roundtrip source=s3 target=s3 mode=LIVE endpoint={endpoint}");
}
