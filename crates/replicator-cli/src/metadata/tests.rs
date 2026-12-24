use super::*;
use replicator_core::PipelineConfig;
use replicator_engine::{PipelineMetrics, PipelineStats, PipelineStopReason};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

const CURSOR: &[u8] = include_bytes!("../../tests/fixtures/orders-v1.json");

fn pipeline(dir: &std::path::Path) -> PipelineConfig {
    let mut cfg = PipelineConfig::from_toml_str_unresolved(
        r#"
pipeline_id = "orders"
[checkpoint]
path = "orders.json"
[source]
engine = "postgres"
database = "a"
slot_name = "orders_slot"
publication_name = "orders_pub"
[target]
engine = "postgres"
database = "b"
[[mappings]]
source_name = "orders"
target_name = "sales"
key_columns = ["id"]
"#,
    )
    .unwrap();
    cfg.checkpoint.path = dir.join("orders.json");
    cfg
}

async fn live_sessions(db: &MetadataConfig, client: &Client) {
    use super::security::{Registry, Revoke};
    let a = Registry::new(Some(db.clone()));
    let b = Registry::new(Some(db.clone()));
    let id = "9".repeat(64);
    a.add(id.clone(), "local", "test", 120).await.unwrap();
    assert!(b.active(&id).await.unwrap());
    assert_eq!(b.list().await.unwrap().len(), 1);
    assert_eq!(
        b.revoke(&Revoke::Session { id: id.clone() }).await.unwrap(),
        1
    );
    assert!(!a.active(&id).await.unwrap());
    a.add(id.clone(), "local", "test", 120).await.unwrap();
    assert_eq!(
        b.revoke(&Revoke::User {
            provider: "local".into(),
            username: "test".into()
        })
        .await
        .unwrap(),
        1
    );
    assert!(!a.active(&id).await.unwrap());
    let (x, y) = tokio::join!(a.admit("ip", 1), b.admit("ip", 1));
    assert_ne!(x.unwrap(), y.unwrap());
    client
        .batch_execute("UPDATE defnex.login_windows SET until_at=now()-interval '1 minute'")
        .await
        .unwrap();
    assert!(b.admit("ip", 1).await.unwrap());
}

async fn live_fence(client: &Client, cfg: &PipelineConfig, run: &Run) {
    use replicator_connectors::postgres::PostgresTargetWriter;
    use replicator_core::{
        CanonicalValue, EntityRef, MappedBatch, MappedChangeOp, MappedRecord, MappingDirection,
        RecordKey, TargetConfig, TargetWriter,
    };
    let job = cfg.pipeline_id.as_str();
    assert_eq!(run.store.fencing_token(job), run.id());
    assert_eq!(run.store.fencing_token("other"), None);
    client
        .batch_execute(include_str!(
            "../../../../deployment/postgres/worker-epochs.sql"
        ))
        .await
        .unwrap();
    client
        .batch_execute("CREATE TABLE defnex.fenced_write(id bigint PRIMARY KEY)")
        .await
        .unwrap();
    let TargetConfig::Postgres(mut target) = cfg.target.clone() else {
        panic!()
    };
    let env = |name: &str| std::env::var(format!("DEFNEX_METADATA_{name}")).ok();
    target.database = Some(env("DATABASE").unwrap_or_else(|| "defnex".into()));
    target.username = Some(env("USER").unwrap_or_else(|| "defnex".into()));
    target.password = env("PASSWORD");
    target.host = env("HOST");
    target.port = env("PORT").map(|p| p.parse().unwrap());
    target.tls.enabled = env("TLS").as_deref() != Some("false");
    target.tls.ca_cert_path = env("CA_FILE").map(Into::into);
    let writer = PostgresTargetWriter::connect(target.clone()).await.unwrap();
    writer.claim_fence(job, run.store.clone()).await.unwrap();
    let other = PostgresTargetWriter::connect(target).await.unwrap();
    assert!(other.claim_fence(job, run.store.clone()).await.is_err());
    let position = run.store.load().await.unwrap().unwrap().position;
    let batch = |id| {
        let key = RecordKey::from_fields([("id".into(), CanonicalValue::Int64(id))].into());
        MappedBatch {
            batch_seq: 1,
            high_watermark: position.clone(),
            byte_size_estimate: 64,
            records: vec![MappedRecord {
                direction: MappingDirection::R2R,
                target_entity: EntityRef::new(Some("defnex"), "fenced_write"),
                key_columns: vec!["id".into()],
                document_id: id.to_string(),
                op: MappedChangeOp::Insert {
                    after: key.fields.clone(),
                },
                key,
                position: position.clone(),
                event_time_micros: None,
            }],
        }
    };
    writer.apply_batch(&batch(1)).await.unwrap();
    // Hold the write open while advancing the target epoch. The metadata
    // session remains healthy, so only the in-transaction check can stop it.
    client
        .batch_execute("BEGIN; LOCK TABLE defnex.fenced_write IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();
    let takeover = async {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let blocked = client.query_one(
                    "SELECT EXISTS(SELECT FROM pg_locks WHERE relation='defnex.fenced_write'::regclass AND NOT granted)",
                    &[],
                ).await.unwrap().get::<_,bool>(0);
                if blocked {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        client
            .execute(
                "UPDATE defnex_control.worker_epochs SET epoch=epoch+1 WHERE pipeline_id=$1",
                &[&job],
            )
            .await
            .unwrap();
        client.batch_execute("COMMIT").await.unwrap();
    };
    let pending = batch(2);
    let (result, ()) = tokio::join!(writer.apply_batch(&pending), takeover);
    assert!(result.unwrap_err().message.contains("stale worker"));
    let atomic = writer
        .apply_atomic(replicator_core::AtomicWrite {
            chunks: Box::new(std::iter::once(Ok(batch(3)))),
            position: &position,
            signatures: &[],
            receipt_pipeline: None,
            owner: run.store.as_ref(),
            cancel: None,
        })
        .await;
    assert!(atomic.unwrap_err().message.contains("stale worker"));
    assert_eq!(
        client
            .query_one("SELECT count(*) FROM defnex.fenced_write", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        1
    );
    client
        .batch_execute("DROP TABLE defnex.fenced_write")
        .await
        .unwrap();
}

#[tokio::test]
async fn fence_requires_management_and_preprovisioned_postgres() {
    use replicator_core::{EngineKind::*, TargetConfig};
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = pipeline(dir.path());
    cfg.engine.preserve_transactions = true;
    for source in [Postgres, Mssql, Oracle] {
        for target in [Postgres, Mssql, Oracle] {
            cfg.engine
                .validate_transaction_pair(source, target)
                .unwrap();
        }
    }
    cfg.engine.target_fencing = true;
    cfg.validate().unwrap();
    assert!(cfg.engine.validate_transaction_pair(Oracle, Mssql).is_err());
    assert!(Run::start(None, &cfg, Arc::default(), None).await.is_err());
    if let TargetConfig::Postgres(pg) = &mut cfg.target {
        pg.auto_create_target = true;
    }
    assert!(cfg.validate().is_err());
}

#[tokio::test]
async fn local_backend_still_reads_existing_checkpoints() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = pipeline(dir.path());
    std::fs::write(&cfg.checkpoint.path, CURSOR).unwrap();
    let run = Run::start(None, &cfg, Arc::default(), None).await.unwrap();
    let cp = run.store.load().await.unwrap().unwrap();
    assert_eq!(cp.batch_seq, 17);
    assert!(sequence(u64::MAX).is_err());
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database with an empty DefneX schema"]
async fn live_metadata_postgres() {
    assert_eq!(std::env::var("DEFNEX_TEST_METADATA").as_deref(), Ok("1"));
    let dir = tempfile::tempdir().unwrap();
    let cfg = pipeline(dir.path());
    let job = cfg.pipeline_id.as_str();
    let db = MetadataConfig::from_env().unwrap().unwrap();
    let client = db.connect().await.unwrap();
    let empty: bool = client
        .query_one("SELECT to_regnamespace('defnex') IS NULL", &[])
        .await
        .unwrap()
        .get(0);
    assert!(empty, "use a fresh, disposable metadata database");
    let (a, b) = tokio::join!(db.migrate(), db.migrate());
    a.unwrap();
    b.unwrap();
    live_sessions(&db, &client).await;
    let is_admin: bool = client
        .query_one(
            "SELECT rolsuper FROM pg_roles WHERE rolname=current_user",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(!is_admin);
    let metrics = Arc::new(PipelineMetrics::default());
    let start = || Run::start(Some(&db), &cfg, metrics.clone(), None);
    std::fs::write(&cfg.checkpoint.path, CURSOR).unwrap();
    assert!(start()
        .await
        .err()
        .unwrap()
        .message
        .contains("metadata import"));
    assert!(db.import("other", CURSOR).await.is_err());
    assert!(db.import(job, b"bad").await.is_err());
    db.import(job, CURSOR).await.unwrap();
    assert!(db.import(job, CURSOR).await.is_err());
    test_workspace(&db, &client, dir.path()).await;
    let run = start().await.unwrap();
    assert!(start()
        .await
        .err()
        .unwrap()
        .message
        .contains("already owned"));
    assert!(db.reset(job).await.is_err());
    run.store.verify_ownership().await.unwrap();
    live_fence(&client, &cfg, &run).await;
    assert!(db.statuses(&[job.into()]).await.unwrap()[job].external);
    let mut cp = run.store.load().await.unwrap().unwrap();
    assert_eq!(cp.batch_seq, 17);
    assert!(run.store.save(&cp).await.is_err());
    cp.batch_seq += 1;
    cp.crc32 = compute_checkpoint_crc32(&cp);
    run.store.save(&cp).await.unwrap();
    assert_eq!(db.inspect(job).await.unwrap(), Some(cp.clone()));
    assert_eq!(std::fs::read(&cfg.checkpoint.path).unwrap(), CURSOR);
    metrics.record_batch_success(4, 4, 0, Duration::from_millis(10));
    run.supervise(CancellationToken::new(), async {
        Ok(PipelineStats {
            batches_committed: 1,
            events_applied: 4,
            last_position: None,
            stop_reason: PipelineStopReason::SourceEof,
        })
    })
    .await
    .unwrap();
    let history: serde_json::Value = serde_json::from_str(&db.history(job).await.unwrap()).unwrap();
    assert_eq!(history[0]["events_applied"], 4);
    assert_eq!(history[0]["state"], "stopped");
    let resumed = start().await.unwrap();
    assert_eq!(resumed.store.load().await.unwrap(), Some(cp));
    let terminated: bool = client.query_one(
        "SELECT pg_terminate_backend(backend_pid,5000) FROM defnex.pipeline_runs WHERE pipeline_id=$1 AND finished_at IS NULL", &[&job]
    ).await.unwrap().get(0);
    assert!(terminated);
    assert!(resumed.store.verify_ownership().await.is_err());
    let cancel = CancellationToken::new();
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        resumed.supervise(cancel.clone(), std::future::pending()),
    )
    .await
    .unwrap();
    assert!(result.is_err() && cancel.is_cancelled());
    assert!(db.history(job).await.unwrap().contains("interrupted"));
    let restarted = start().await.unwrap();
    assert_eq!(restarted.store.load().await.unwrap().unwrap().batch_seq, 18);
    drop(restarted);
    db.reset(job).await.unwrap();
    assert!(db.inspect(job).await.unwrap().is_none());
    let run = start().await.unwrap();
    assert!(run.store.load().await.unwrap().is_none());
    client
        .execute(
            "INSERT INTO defnex.checkpoints(pipeline_id,batch_seq,payload) VALUES ($1,19,'bad')",
            &[&job],
        )
        .await
        .unwrap();
    assert!(run.store.load().await.is_err());
    drop(run);
    assert!(start().await.is_err());
    logs::test_logs(&db).await;
    crate::reconcile::tests::live_keys(&db).await;
    super::archive_tests::live(&db).await;
    super::retention::tests::live(&db).await;
    client
        .execute(
            "INSERT INTO defnex.schema_migrations(version) VALUES (999)",
            &[],
        )
        .await
        .unwrap();
    assert!(db.migrate().await.is_err());
}

async fn live_operations(db: &MetadataConfig, client: &Client) {
    use super::operations::{Schedule, Table};
    let mut s = Schedule {
        job_id: "orders".into(),
        workspace_version: 1,
        revision: 0,
        next_ms: Some(chrono::Utc::now().timestamp_millis() + 60_000),
        every_minutes: 15,
    };
    assert!(db.save_schedule(&s).await.unwrap());
    assert!(!db.save_schedule(&s).await.unwrap());
    assert!(db.claim_due().await.unwrap().is_none());
    client
        .batch_execute("UPDATE defnex.job_schedules SET next_run=now()-interval '2 hours'")
        .await
        .unwrap();
    let (a, b) = tokio::join!(db.claim_due(), db.claim_due());
    let claims: Vec<_> = [a.unwrap(), b.unwrap()].into_iter().flatten().collect();
    assert_eq!(claims, vec![("orders".to_owned(), 1, 2)]);
    db.record_launch("orders", 2, true).await.unwrap();
    assert_eq!(db.schedules().await.unwrap()[0]["outcome"], "started");
    assert!(db.claim_due().await.unwrap().is_none());
    s.revision = 2;
    s.every_minutes = 0;
    assert!(db.save_schedule(&s).await.unwrap());
    client
        .batch_execute("UPDATE defnex.job_schedules SET next_run=now()-interval '1 second'")
        .await
        .unwrap();
    assert!(db.claim_due().await.unwrap().is_some());
    assert!(db.schedules().await.unwrap()[0]["next_run"].is_null());
    let mut t = Table {
        workspace_version: 1,
        database_id: "a".into(),
        schema: "public".into(),
        table: "orders".into(),
        revision: Some(0),
    };
    let cols = serde_json::json!([{"name":"id","data_type":"bigint","key_position":1}]);
    assert_eq!(
        db.baseline(&t, &cols).await.unwrap().unwrap()["columns"],
        cols
    );
    assert!(db.baseline(&t, &cols).await.unwrap().is_none());
    t.revision = None;
    assert_eq!(
        db.baseline(&t, &cols).await.unwrap().unwrap()["revision"],
        1
    );
}

async fn test_workspace(db: &MetadataConfig, client: &Client, dir: &std::path::Path) {
    use crate::settings::masked_central;
    use workspace::Change;
    let file = dir.join("seed.toml");
    let secrets = dir.join("tenant.env");
    let source = include_str!("../../tests/fixtures/workspace-c60018a.toml")
        .replace("${DEFNEX_DB_A_PASSWORD}", "secret-one")
        .replace("${DEFNEX_DB_B_PASSWORD}", "secret-two");
    std::fs::write(&file, source).unwrap();
    let (first, concurrent) =
        tokio::join!(db.bootstrap(&file, &secrets), db.bootstrap(&file, &secrets));
    let first = first.unwrap();
    assert_eq!(first.version, 1);
    assert_eq!(concurrent.unwrap().version, 1);
    std::fs::write(&file, "no longer valid").unwrap();
    assert_eq!(db.bootstrap(&file, &secrets).await.unwrap().version, 1);
    let row = client.query_one(
        "SELECT (SELECT count(*) FROM defnex.connections), (SELECT count(*) FROM defnex.workspace_jobs),
         (SELECT count(*) FROM defnex.mappings)", &[]
    ).await.unwrap();
    assert_eq!(
        (
            row.get::<_, i64>(0),
            row.get::<_, i64>(1),
            row.get::<_, i64>(2)
        ),
        (2, 1, 1)
    );
    live_operations(db, client).await;
    let mut edited = masked_central(&first.raw);
    edited.jobs[0].engine.batch_size = 123;
    edited.databases.get_mut("a").unwrap().password = Some("secret-three".into());
    let cfg = first.pipeline("orders", &secrets).await.unwrap();
    let before = db.inspect("orders").await.unwrap();
    let run = Run::start(Some(db), &cfg, Arc::default(), Some(1))
        .await
        .unwrap();
    let save = || db.publish(1, Change::Save(edited.clone()), &secrets, "local:tester");
    assert!(save().await.err().unwrap().message.contains("owned"));
    let primary = run.id().unwrap();
    drop(run);
    let standby = tokio::time::timeout(
        Duration::from_secs(8),
        Run::standby(db, &cfg, Arc::default(), 1),
    )
    .await
    .unwrap()
    .unwrap();
    let active = standby.id().unwrap();
    assert!(active > primary);
    let workers: serde_json::Value = serde_json::from_str(&db.workers().await.unwrap()).unwrap();
    assert_eq!(workers[0]["takeover_of"], primary);
    assert!(db.stop_run("orders", primary).await.is_err());
    db.stop_run("orders", active).await.unwrap();
    let token = CancellationToken::new();
    let stop = standby.supervise(token.clone(), async {
        token.cancelled().await;
        Err(ReplicatorError::cancelled("stop request"))
    });
    assert!(tokio::time::timeout(Duration::from_secs(10), stop)
        .await
        .unwrap()
        .unwrap_err()
        .is_cancelled());
    assert!(Run::standby(db, &cfg, Arc::default(), 1).await.is_err());
    let logs: Vec<serde_json::Value> =
        serde_json::from_str(&db.logs(Some("orders")).await.unwrap()).unwrap();
    let entries = logs
        .iter()
        .filter(|e| e["run_id"] == active)
        .collect::<Vec<_>>();
    assert!(entries
        .iter()
        .any(|e| e["event"] == "takeover" && e["takeover_of"] == primary));
    assert!(entries.iter().any(|e| e["event"] == "stop_requested"));
    assert!(entries.iter().all(|e| e["workspace_version"] == 1));
    let (a, b) = tokio::join!(save(), save());
    let (second, conflict) = match (a, b) {
        (Ok(v), Err(e)) | (Err(e), Ok(v)) => (v, e),
        _ => panic!("exactly one edit should succeed"),
    };
    assert!(conflict.message.contains("Workspace changed"));
    assert_eq!(second.version, 2);
    assert_eq!(
        second
            .pipeline("orders", &secrets)
            .await
            .unwrap()
            .engine
            .batch_size,
        123
    );
    assert!(Run::start(Some(db), &cfg, Arc::default(), Some(1))
        .await
        .is_err());
    assert!(db
        .publish(2, Change::Rollback(1), &dir.join("missing.env"), "cli")
        .await
        .is_err());
    let restored = db
        .publish(2, Change::Rollback(1), &secrets, "cli")
        .await
        .unwrap();
    assert_eq!(restored.version, 3);
    assert_eq!(
        serde_json::to_value(restored.raw).unwrap(),
        serde_json::to_value(first.raw).unwrap()
    );
    let history: serde_json::Value = serde_json::from_str(&db.versions().await.unwrap()).unwrap();
    assert_eq!(history[0]["rollback_from"], 1);
    assert_eq!(history[1]["actor"], "local:tester");
    assert_eq!(history.as_array().unwrap().len(), 3);
    let leaked: bool=client.query_one(
        "SELECT EXISTS (SELECT FROM defnex.workspace_versions WHERE workspace::text LIKE '%secret-%')", &[]
    ).await.unwrap().get(0);
    assert!(!leaked);
    assert_eq!(db.inspect("orders").await.unwrap(), before);
}
