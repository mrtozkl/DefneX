//! PostgreSQL is optional. A configured store never falls back to a local cursor.
mod archive;
#[cfg(test)]
mod archive_tests;
pub(crate) mod backup;
mod catalog_guard;
mod config;
mod delivery;
pub(crate) mod governance;
pub(crate) mod logs;
pub(crate) mod operations;
pub(crate) mod pool;
pub(crate) mod retention;
mod run;
pub(crate) mod security;
pub(crate) mod siem;
#[cfg(test)]
mod tests;
pub(crate) mod workspace;

use std::future::Future;
use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use clap::Subcommand;
use replicator_core::{CheckpointRecord, CheckpointStore, ReplicatorError, Result};
use replicator_engine::checkpoint::{compute_checkpoint_crc32, validate_checkpoint_bytes};
use tokio_postgres::{Client, Error};

pub(crate) use config::MetadataConfig;
pub(crate) use run::Run;

const VERSION: i32 = 12;
const TIMEOUT: Duration = Duration::from_secs(10);

// Never expose PostgreSQL detail strings, which can include the failed row.
async fn sql<T>(query: impl Future<Output = std::result::Result<T, Error>>) -> Result<T> {
    sql_with_timeout(TIMEOUT, query).await
}

async fn sql_with_timeout<T>(
    limit: Duration,
    query: impl Future<Output = std::result::Result<T, Error>>,
) -> Result<T> {
    tokio::time::timeout(limit, query)
        .await
        .map_err(|_| ReplicatorError::checkpoint("metadata PostgreSQL timeout"))?
        .map_err(|e| {
            let code = e
                .code()
                .map_or("connection or protocol failure", |c| c.code());
            ReplicatorError::checkpoint(format!("metadata PostgreSQL operation failed ({code})"))
        })
}

impl MetadataConfig {
    pub(crate) async fn initialize() -> Result<Option<Self>> {
        let Some(cfg) = Self::from_env()? else {
            return Ok(None);
        };
        cfg.migrate().await?;
        Ok(Some(cfg))
    }

    pub(crate) async fn migrate(&self) -> Result<()> {
        let mut client = self.connect().await?;
        let tx = sql(client.transaction()).await?;
        sql(tx.batch_execute(
            "SELECT pg_advisory_xact_lock(160370001::bigint);
             CREATE SCHEMA IF NOT EXISTS defnex;
             CREATE TABLE IF NOT EXISTS defnex.schema_migrations (
                 version integer PRIMARY KEY,
                 applied_at timestamptz NOT NULL DEFAULT now()
             )",
        ))
        .await?;
        let version: i32 = sql(tx.query_one(
            "SELECT COALESCE(MAX(version),0) FROM defnex.schema_migrations",
            &[],
        ))
        .await?
        .get(0);
        if !(0..=VERSION).contains(&version) {
            return Err(ReplicatorError::config(
                "unsupported DefneX metadata schema version",
            ));
        }
        if version == 0 {
            sql(tx.batch_execute(include_str!("metadata/001.sql"))).await?;
        }
        if version < 2 {
            sql(tx.batch_execute(include_str!("metadata/002.sql"))).await?;
            sql(tx.batch_execute(include_str!("metadata/logs.sql"))).await?;
            sql(tx.execute(
                "INSERT INTO defnex.schema_migrations (version) VALUES (2)",
                &[],
            ))
            .await?;
        }
        if version < 3 {
            // Existing history can be large. Allow index builds to outlast the
            // ordinary query budget without waiting indefinitely for writers.
            sql(tx
                .batch_execute("SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='14min'"))
            .await?;
            sql_with_timeout(
                Duration::from_secs(900),
                tx.batch_execute(include_str!("metadata/003.sql")),
            )
            .await?;
            sql(tx.batch_execute(include_str!("metadata/retention.sql"))).await?;
            sql(tx.execute(
                "INSERT INTO defnex.schema_migrations (version) VALUES (3)",
                &[],
            ))
            .await?;
        }
        if version < 4 {
            sql(tx.batch_execute(include_str!("metadata/004.sql"))).await?;
            sql(tx.execute(
                "INSERT INTO defnex.schema_migrations (version) VALUES (4)",
                &[],
            ))
            .await?;
        }
        if version < 5 {
            sql(tx
                .batch_execute("SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='14min'"))
            .await?;
            sql_with_timeout(
                Duration::from_secs(900),
                tx.batch_execute(include_str!("metadata/005.sql")),
            )
            .await?;
            sql(tx.execute(
                "INSERT INTO defnex.schema_migrations(version) VALUES (5)",
                &[],
            ))
            .await?;
        }
        if version < 6 {
            sql(tx.batch_execute(include_str!("metadata/006.sql"))).await?;
            sql(tx.execute(
                "INSERT INTO defnex.schema_migrations(version) VALUES (6)",
                &[],
            ))
            .await?;
        }
        if version < 7 {
            sql(tx.batch_execute(include_str!("metadata/007.sql"))).await?;
            sql(tx.execute(
                "INSERT INTO defnex.schema_migrations(version) VALUES (7)",
                &[],
            ))
            .await?;
        }
        if version < 8 {
            sql(tx.batch_execute(include_str!("metadata/008.sql"))).await?;
            sql(tx.execute(
                "INSERT INTO defnex.schema_migrations(version) VALUES (8)",
                &[],
            ))
            .await?;
        }
        if version < 9 {
            sql(tx.batch_execute(include_str!("metadata/009.sql"))).await?;
            sql(tx.execute(
                "INSERT INTO defnex.schema_migrations(version) VALUES (9)",
                &[],
            ))
            .await?;
        }
        if version < 10 {
            sql(tx.batch_execute(include_str!("metadata/010.sql"))).await?;
            sql(tx.execute(
                "INSERT INTO defnex.schema_migrations(version) VALUES (10)",
                &[],
            ))
            .await?;
        }
        if version < 11 {
            sql(tx.batch_execute(include_str!("metadata/011.sql"))).await?;
            sql(tx.execute(
                "INSERT INTO defnex.schema_migrations(version) VALUES (11)",
                &[],
            ))
            .await?;
        }
        if version < 12 {
            sql(tx.batch_execute(include_str!("metadata/012.sql"))).await?;
            sql(tx.execute(
                "INSERT INTO defnex.schema_migrations (version) VALUES (12)",
                &[],
            ))
            .await?;
        }
        sql(tx.commit()).await?;
        self.check().await
    }

    pub(crate) async fn check(&self) -> Result<()> {
        let client = self.connect().await?;
        let ready: bool = sql(client.query_one(
            "SELECT max(version) = $1 AND NOT pg_is_in_recovery()
             AND to_regclass('defnex.governance_policy') IS NOT NULL
             AND to_regclass('defnex.pending_approvals') IS NOT NULL
             AND to_regclass('defnex.pending_deliveries') IS NOT NULL
             AND to_regclass('defnex.catalog_contracts') IS NOT NULL
             AND to_regclass('defnex.reconcile_reports') IS NOT NULL
             AND to_regclass('defnex.job_schedules') IS NOT NULL
             AND to_regclass('defnex.schema_baselines') IS NOT NULL
             AND to_regclass('defnex.siem_state') IS NOT NULL
             AND to_regclass('defnex.siem_outbox') IS NOT NULL
             AND to_regclass('defnex.ui_sessions') IS NOT NULL
             AND to_regclass('defnex.login_windows') IS NOT NULL
             AND to_regclass('defnex.checkpoints') IS NOT NULL
             AND to_regclass('defnex.pipelines') IS NOT NULL
             AND to_regclass('defnex.pipeline_runs') IS NOT NULL
             AND to_regclass('defnex.run_status') IS NOT NULL
             AND to_regclass('defnex.current_workspace') IS NOT NULL
             AND to_regclass('defnex.audit_events') IS NOT NULL
             AND to_regclass('defnex.worker_logs') IS NOT NULL
             AND to_regclass('defnex.retention_policy') IS NOT NULL
             AND to_regclass('defnex.audit_events_archive') IS NOT NULL
             AND to_regclass('defnex.pipeline_runs_archive') IS NOT NULL
             AND to_regclass('defnex.worker_logs_archive') IS NOT NULL
             AND to_regclass('defnex.s3_archive_batches') IS NOT NULL
             AND to_regclass('defnex.s3_archive_items') IS NOT NULL
             AND to_regclass('defnex.s3_archive_schedule') IS NOT NULL
             AND to_regclass('defnex.cleanup_policy') IS NOT NULL
             AND to_regclass('defnex.archive_holds') IS NOT NULL
             AND to_regclass('defnex.cleanup_candidates') IS NOT NULL
             AND to_regclass('defnex.backup_jobs') IS NOT NULL
             AND to_regclass('defnex.backup_agent') IS NOT NULL
             FROM defnex.schema_migrations",
            &[&VERSION],
        ))
        .await?
        .get::<_, Option<bool>>(0)
        .unwrap_or(false);
        if !ready {
            return Err(ReplicatorError::checkpoint("metadata schema is not ready"));
        }
        Ok(())
    }

    pub(crate) async fn inspect(&self, job: &str) -> Result<Option<CheckpointRecord>> {
        read_cursor(&self.connect().await?, job).await
    }

    #[cfg(test)]
    pub(crate) async fn reset(&self, job: &str) -> Result<()> {
        self.reset_reviewed(job, "cli", None).await.map(|_| ())
    }

    pub(crate) async fn reset_reviewed(
        &self,
        job: &str,
        actor: &str,
        id: Option<&str>,
    ) -> Result<governance::Decision<()>> {
        let mut store = PgStore::acquire(self, job).await?;
        store.ensure_resolved().await?;
        store.load().await?;
        let tx = sql(store.client.transaction()).await?;
        // Bind a review to the exact cursor, owner and configuration.
        let revision:String=sql(tx.query_one(
            "SELECT jsonb_build_array((SELECT max(version) FROM defnex.workspace_versions),
              (SELECT max(run_id) FROM defnex.pipeline_runs WHERE pipeline_id=$1),
              (SELECT encode(sha256(convert_to(payload,'UTF8')),'hex') FROM defnex.checkpoints WHERE pipeline_id=$1))::text",
            &[&job])).await?.get(0);
        if let Some(pending) = governance::review(&tx, "reset", job, &revision, actor, id).await? {
            sql(tx.commit()).await?;
            return Ok(governance::Decision::Pending(pending));
        }
        sql(tx.execute(
            "DELETE FROM defnex.checkpoints WHERE pipeline_id=$1",
            &[&job],
        ))
        .await?;
        sql(tx.commit()).await?;
        Ok(governance::Decision::Applied(()))
    }

    async fn import(&self, job: &str, bytes: &[u8]) -> Result<()> {
        let record = validate_checkpoint_bytes(bytes, "import")?;
        if record.pipeline_id != job {
            return Err(ReplicatorError::checkpoint(
                "checkpoint belongs to a different pipeline",
            ));
        }
        let mut store = PgStore::acquire(self, job).await?;
        let tx = sql(store.client.transaction()).await?;
        let inserted = sql(tx.execute(
            "INSERT INTO defnex.pipelines (pipeline_id) VALUES ($1) ON CONFLICT DO NOTHING",
            &[&job],
        ))
        .await?;
        if inserted != 1 {
            return Err(ReplicatorError::checkpoint(
                "cannot import into an existing pipeline",
            ));
        }
        sql(tx.execute(
            "INSERT INTO defnex.checkpoints (pipeline_id,batch_seq,payload) VALUES ($1,$2,$3)",
            &[
                &job,
                &sequence(record.batch_seq)?,
                &serde_json::to_string(&record)?,
            ],
        ))
        .await?;
        sql(tx.commit()).await
    }
}

fn sequence(n: u64) -> Result<i64> {
    i64::try_from(n).map_err(|_| ReplicatorError::checkpoint("metadata counter exceeds bigint"))
}

async fn read_cursor(client: &Client, job: &str) -> Result<Option<CheckpointRecord>> {
    let Some(row) = sql(client.query_opt(
        "SELECT batch_seq, payload FROM defnex.checkpoints WHERE pipeline_id=$1",
        &[&job],
    ))
    .await?
    else {
        return Ok(None);
    };
    let payload: &str = row.get(1);
    let record = validate_checkpoint_bytes(payload.as_bytes(), "metadata PostgreSQL")?;
    if record.pipeline_id != job || sequence(record.batch_seq)? != row.get::<_, i64>(0) {
        return Err(ReplicatorError::checkpoint_corruption(
            "metadata checkpoint identity mismatch",
        ));
    }
    Ok(Some(record))
}

// One dedicated session per pipeline. Never transparently reconnect a lost owner.
pub(crate) struct PgStore {
    run_id: Option<i64>,
    guarded: bool,
    catalog: Option<catalog_guard::Guard>,
    client: Client,
    job: String,
}

async fn try_lock_job(client: &Client, job: &str) -> Result<bool> {
    Ok(sql(client.query_one(
        "SELECT pg_try_advisory_lock(160370001,hashtext($1))",
        &[&job],
    ))
    .await?
    .get(0))
}

async fn lock_job(client: &Client, job: &str) -> Result<()> {
    if !try_lock_job(client, job).await? {
        return Err(ReplicatorError::checkpoint(format!(
            "pipeline '{job}' is already owned by another session"
        )));
    }
    Ok(())
}

impl PgStore {
    pub(crate) async fn acquire(cfg: &MetadataConfig, job: &str) -> Result<Self> {
        let client = cfg.connect().await?;
        lock_job(&client, job).await?;
        Ok(Self {
            client,
            job: job.to_owned(),
            run_id: None,
            guarded: false,
            catalog: None,
        })
    }
}

#[async_trait]
impl CheckpointStore for PgStore {
    fn fencing_token(&self, pipeline: &str) -> Option<i64> {
        self.run_id.filter(|_| pipeline == self.job)
    }

    async fn load(&self) -> Result<Option<CheckpointRecord>> {
        read_cursor(&self.client, &self.job).await
    }

    async fn verify_ownership(&self) -> Result<()> {
        let held: bool = sql(self.client.query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory' AND granted
             AND pid=pg_backend_pid() AND classid=160370001 AND objid=hashtext($1)::oid AND objsubid=2)",
            &[&self.job]
        )).await?.get(0);
        if !held {
            return Err(ReplicatorError::checkpoint("metadata pipeline lock lost"));
        }
        Ok(())
    }

    async fn verify_catalog(&self) -> Result<()> {
        self.catalog
            .as_ref()
            .ok_or_else(|| ReplicatorError::config("missing catalog guard"))?
            .check(&self.client)
            .await
    }
    async fn reserve_write(&self, record: &CheckpointRecord) -> Result<()> {
        self.reserve(record).await
    }

    async fn save(&self, record: &CheckpointRecord) -> Result<()> {
        if self.guarded {
            return self.commit_delivery(record).await;
        }
        if record.pipeline_id != self.job
            || record.schema_version != replicator_core::CHECKPOINT_SCHEMA_VERSION
        {
            return Err(ReplicatorError::checkpoint(
                "metadata checkpoint identity or version mismatch",
            ));
        }
        let mut record = record.clone();
        record.crc32 = compute_checkpoint_crc32(&record);
        let written = sql(self.client.execute(
            "INSERT INTO defnex.checkpoints AS cp (pipeline_id,batch_seq,payload) VALUES ($1,$2,$3)
             ON CONFLICT (pipeline_id) DO UPDATE
             SET batch_seq=excluded.batch_seq, payload=excluded.payload, saved_at=now()
             WHERE cp.batch_seq < excluded.batch_seq",
            &[
                &self.job,
                &sequence(record.batch_seq)?,
                &serde_json::to_string(&record)?,
            ],
        ))
        .await?;
        if written != 1 {
            return Err(ReplicatorError::checkpoint(
                "metadata checkpoint sequence did not advance",
            ));
        }
        Ok(())
    }

    async fn reset(&self) -> Result<()> {
        Err(ReplicatorError::config(
            "Reset managed checkpoints through the authorized console",
        ))
    }
}

#[derive(Debug, Subcommand)]
pub(crate) enum Action {
    /// Verify or forward protected audit events to an HTTPS collector.
    Siem {
        #[command(subcommand)]
        command: siem::Command,
    },
    /// Create, verify or restore a management PostgreSQL backup.
    Backup {
        #[command(subcommand)]
        command: backup::Command,
    },
    /// Inspect or configure scheduled PostgreSQL log archiving.
    Retention {
        #[command(subcommand)]
        command: retention::Command,
    },
    /// Inspect or explicitly resolve an ambiguous destination write.
    Delivery(delivery::Args),
    /// Review the active schema contract. Pass --approve with the reviewed digest to replace it.
    CatalogReview(catalog_guard::Review),
    /// Compare a bounded key range periodically or approve a reviewed repair.
    ReconcileWindow(crate::reconcile::window::Window),
    /// Compare a PostgreSQL job. Use --online to keep replication running.
    Reconcile {
        /// Lock both tables against writes and compare all mapped values by primary key.
        #[arg(long)]
        content: bool,
        /// Compare live read-only snapshots, without taking the worker lock.
        #[arg(long, conflicts_with = "content")]
        online: bool,
        /// Externally coordinated historical source snapshot (keep the exporter open).
        #[arg(long,requires_all=["online","at_lsn"])]
        source_snapshot: Option<String>,
        /// Require this source commit LSN in the target's transactional receipt.
        #[arg(long, requires = "source_snapshot")]
        at_lsn: Option<String>,
        /// Require WAL evidence that the imported source snapshot ends at the receipt.
        #[arg(long, requires = "at_lsn")]
        verify_source_anchor: bool,
        /// Optional exported target snapshot at the same receipt.
        #[arg(long, requires = "source_snapshot")]
        target_snapshot: Option<String>,
        #[arg(long)]
        job: String,
        #[arg(long, default_value = "secrets.env")]
        secrets: PathBuf,
    },
    /// Latest worker state per pipeline.
    Workers,
    /// List archived workspace versions, newest first.
    Versions,
    /// Import a workspace as a new version. The first import expects version 0.
    WorkspaceImport {
        #[arg(long)]
        path: PathBuf,
        #[arg(long, default_value_t = 0)]
        expected_version: i64,
        #[arg(long, default_value = "secrets.env")]
        secrets: PathBuf,
    },
    /// Restore a workspace version as a new revision without touching checkpoints.
    Rollback {
        #[arg(long)]
        version: i64,
        #[arg(long)]
        expected_version: i64,
        #[arg(long, default_value = "secrets.env")]
        secrets: PathBuf,
    },
    /// Show recent worker events, optionally filtered by job.
    Logs {
        #[arg(long)]
        job: Option<String>,
        /// Show archived worker events.
        #[arg(long)]
        archive: bool,
    },
    /// Apply migrations and check the metadata database.
    Init,
    /// Read the central checkpoint for a job as JSON.
    Checkpoint {
        #[arg(long)]
        job: String,
    },
    /// Import a verified local checkpoint before the first central run. Never replaces an existing pipeline.
    Import {
        #[arg(long)]
        job: String,
        #[arg(long)]
        path: PathBuf,
    },
    /// Show the last 50 runs of this job.
    History {
        #[arg(long)]
        job: String,
        /// Show archived runs.
        #[arg(long)]
        archive: bool,
    },
}

pub(crate) async fn execute(action: Action) -> Result<()> {
    // Restore must work after losing the source. Never initialize or migrate
    // a restore target, or mutate a source as a side effect of taking a dump.
    if let Action::Backup { command } = action {
        return backup::execute(command).await;
    }
    let cfg = MetadataConfig::initialize().await?.ok_or_else(|| {
        ReplicatorError::config("configure DEFNEX_METADATA_HOST and DEFNEX_METADATA_PASSWORD")
    })?;
    match action {
        Action::Backup { .. } => unreachable!(),
        Action::Siem { command } => siem::execute(&cfg, command).await?,
        Action::Retention { command } => retention::execute(&cfg, command).await?,
        Action::Workers => println!("{}", cfg.workers().await?),
        // Keep native driver futures off the smaller Windows main thread stack.
        Action::CatalogReview(args) => {
            tokio::spawn(Box::pin(
                async move { catalog_guard::review(&cfg, args).await },
            ))
            .await
            .map_err(|_| ReplicatorError::fatal("catalog review task failed"))??
        }
        Action::Delivery(args) => delivery::execute(&cfg, args).await?,
        Action::ReconcileWindow(args) => crate::reconcile::window::run(&cfg, args).await?,
        Action::Reconcile {
            job,
            secrets,
            content,
            online,
            source_snapshot,
            target_snapshot,
            at_lsn,
            verify_source_anchor,
        } => {
            if online {
                let snapshot = cfg.workspace().await?;
                let pipeline = snapshot.pipeline(&job, &secrets).await?;
                let before = cfg.inspect(&job).await?;
                let mut report = crate::reconcile::online(
                    &pipeline,
                    source_snapshot.as_deref(),
                    target_snapshot.as_deref(),
                    at_lsn.as_deref(),
                    verify_source_anchor,
                )
                .await?;
                let after = cfg.inspect(&job).await?;
                report["checkpoint_before"] = serde_json::json!(before.map(|cp| cp.position));
                report["checkpoint_after"] = serde_json::json!(after.map(|cp| cp.position));
                report["workspace_version"] = serde_json::json!(snapshot.version);
                println!("{}", serde_json::to_string_pretty(&report)?);
                return if report["matched"] == true {
                    Ok(())
                } else {
                    Err(ReplicatorError::fatal(
                        "online comparison reported differences",
                    ))
                };
            }
            let owner = PgStore::acquire(&cfg, &job).await?;
            let snapshot = cfg.workspace().await?;
            let pipeline = snapshot.pipeline(&job, &secrets).await?;
            let checkpoint = if content && pipeline.engine.transaction_receipts {
                owner.load().await?
            } else {
                None
            };
            let mut report = crate::reconcile::run(&pipeline, content, checkpoint.as_ref()).await?;
            owner.verify_ownership().await?;
            report["workspace_version"] = serde_json::json!(snapshot.version);
            println!("{}", serde_json::to_string_pretty(&report)?);
            if report["matched"] != true {
                return Err(ReplicatorError::fatal(
                    "reconciliation detected differences",
                ));
            }
        }
        Action::Versions => println!("{}", cfg.versions().await?),
        Action::Logs { job, archive } => {
            let events = if archive {
                cfg.archived_logs(job.as_deref()).await?
            } else {
                cfg.logs(job.as_deref()).await?
            };
            println!("{events}");
        }
        Action::WorkspaceImport {
            path,
            expected_version,
            secrets,
        } => {
            let ws = workspace::read_import(&path, &secrets)?;
            let snapshot = cfg
                .publish(
                    expected_version,
                    workspace::Change::Import(ws),
                    &secrets,
                    "cli",
                )
                .await?;
            println!("Published workspace version {}", snapshot.version);
        }
        Action::Rollback {
            version,
            expected_version,
            secrets,
        } => {
            let snapshot = cfg
                .publish(
                    expected_version,
                    workspace::Change::Rollback(version),
                    &secrets,
                    "cli",
                )
                .await?;
            println!(
                "Restored workspace version {version} as {}",
                snapshot.version
            );
        }
        Action::Init => println!("DefneX metadata schema {VERSION} ready"),
        Action::Checkpoint { job } => println!(
            "{}",
            serde_json::to_string_pretty(&cfg.inspect(&job).await?)?
        ),
        Action::Import { job, path } => {
            cfg.import(&job, &std::fs::read(path)?).await?;
            println!("Imported checkpoint for '{job}'");
        }
        Action::History { job, archive } => {
            let runs = if archive {
                cfg.archived_history(&job).await?
            } else {
                cfg.history(&job).await?
            };
            println!("{runs}");
        }
    }
    Ok(())
}
