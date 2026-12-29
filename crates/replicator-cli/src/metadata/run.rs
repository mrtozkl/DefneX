use std::collections::HashMap;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;

use replicator_core::PipelineConfig;
use replicator_engine::{FileCheckpointStore, PipelineMetrics, PipelineStats};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::ui::JobRuntimeStatus;

pub(crate) struct Run {
    pub(crate) store: Arc<dyn CheckpointStore>,
    owner: Option<Owner>,
}

struct Owner {
    store: Arc<PgStore>,
    id: i64,
    metrics: Arc<PipelineMetrics>,
    baseline: [u64; 4],
}

fn counters(metrics: &PipelineMetrics) -> [u64; 4] {
    [
        metrics.batches_committed.load(Relaxed),
        metrics.events_applied.load(Relaxed),
        metrics.batch_errors.load(Relaxed),
        metrics.dlq_records.load(Relaxed),
    ]
}

// Only retry the read-only watch. An ownership change or a write with an unknown
// outcome must never be retried by reconnecting to a different PostgreSQL session.
async fn poll_standby(client: &Client, job: &str) -> Result<tokio_postgres::Row> {
    let params: &[&(dyn tokio_postgres::types::ToSql + Sync)] = &[&job];
    let query = client.query_opt(
        "SELECT r.run_id, s.effective_state, r.stop_requested, r.workspace_version
         FROM defnex.pipeline_runs r JOIN defnex.run_status s USING (run_id)
         WHERE r.pipeline_id=$1 ORDER BY r.run_id DESC LIMIT 1",
        params,
    );
    match tokio::time::timeout(TIMEOUT, query).await {
        Ok(Ok(Some(row))) => Ok(row),
        Ok(Ok(None)) => Err(ReplicatorError::config(
            "start a primary worker before its standby",
        )),
        Ok(Err(err))
            if !err.is_closed()
                && !matches!(
                    err.code().map(|c| c.code()),
                    Some("57P01" | "57P02" | "57P03" | "08000" | "08003" | "08006")
                ) =>
        {
            Err(ReplicatorError::checkpoint("standby metadata query failed"))
        }
        _ => Err(ReplicatorError::transient(
            "standby metadata connection lost",
        )),
    }
}

async fn reconnect_standby(
    db: &MetadataConfig,
    job: &str,
) -> Result<(Client, tokio_postgres::Row)> {
    tracing::warn!("standby lost metadata connection, retrying the same run");
    tokio::time::timeout(Duration::from_secs(180), async {
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let attempt = async {
                let client = db.connect().await?;
                let row = poll_standby(&client, job).await?;
                Ok::<_, ReplicatorError>((client, row))
            };
            match attempt.await {
                Err(err) if err.is_transient() => continue,
                result => return result,
            }
        }
    })
    .await
    .map_err(|_| ReplicatorError::checkpoint("standby disarmed: metadata reconnect timed out"))?
}

impl Run {
    pub(crate) fn bind_rotation(&self, plan: &crate::rotation::Plan) {
        if let Some(guard) = self.owner.as_ref().and_then(|o| o.store.catalog.as_ref()) {
            let _ = guard.rotation.set(plan.clone());
        }
    }
    pub(crate) fn id(&self) -> Option<i64> {
        self.owner.as_ref().map(|owner| owner.id)
    }

    pub(crate) async fn start(
        metadata: Option<&MetadataConfig>,
        cfg: &PipelineConfig,
        metrics: Arc<PipelineMetrics>,
        expected_version: Option<i64>,
    ) -> Result<Self> {
        Self::acquire(metadata, cfg, metrics, expected_version, None).await
    }

    pub(crate) async fn standby(
        db: &MetadataConfig,
        cfg: &PipelineConfig,
        metrics: Arc<PipelineMetrics>,
        version: i64,
    ) -> Result<Self> {
        if cfg.engine.snapshot_mode == replicator_core::SnapshotMode::InitialOnly {
            return Err(ReplicatorError::config(
                "standby requires continuous replication",
            ));
        }
        let mut client = db.connect().await?;
        let mut watching = None;
        loop {
            let row = match poll_standby(&client, &cfg.pipeline_id).await {
                Err(err) if watching.is_some() && err.is_transient() => {
                    let (next, row) = reconnect_standby(db, &cfg.pipeline_id).await?;
                    client = next;
                    row
                }
                result => result?,
            };
            let id: i64 = row.get(0);
            if watching.is_some_and(|prev| prev != id)
                || row.get::<_, bool>(2)
                || row.get::<_, Option<i64>>(3) != Some(version)
            {
                return Err(ReplicatorError::checkpoint(
                    "standby disarmed: owner, version or stop request changed",
                ));
            }
            match row.get::<_, &str>(1) {
                "running" | "starting" => {
                    if watching.is_none() {
                        tracing::info!(
                            run_id = id,
                            "standby waiting for loss of the primary session"
                        );
                        watching = Some(id);
                    }
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
                "interrupted" => {
                    return Self::acquire(Some(db), cfg, metrics, Some(version), Some(id)).await
                }
                _ => {
                    return Err(ReplicatorError::checkpoint(
                        "standby requires an active or interrupted run",
                    ))
                }
            }
        }
    }

    async fn acquire(
        metadata: Option<&MetadataConfig>,
        cfg: &PipelineConfig,
        metrics: Arc<PipelineMetrics>,
        expected_version: Option<i64>,
        takeover: Option<i64>,
    ) -> Result<Self> {
        let Some(metadata) = metadata else {
            if cfg.engine.target_fencing || cfg.engine.delivery_guard || cfg.engine.catalog_guard {
                return Err(ReplicatorError::config(
                    "guarded runs require PostgreSQL metadata",
                ));
            }
            return Ok(Self {
                store: Arc::new(FileCheckpointStore::new(&cfg.checkpoint.path)),
                owner: None,
            });
        };
        let store = PgStore::acquire(metadata, &cfg.pipeline_id).await?;
        Self::start_owned(store, cfg, metrics, expected_version, takeover).await
    }

    pub(super) async fn start_owned(
        mut store: PgStore,
        cfg: &PipelineConfig,
        metrics: Arc<PipelineMetrics>,
        expected_version: Option<i64>,
        takeover: Option<i64>,
    ) -> Result<Self> {
        let job = &cfg.pipeline_id;
        let fields = super::governance::required_masks(&store.client).await?;
        super::governance::enforce(&cfg.mappings, &fields)?;
        store.ensure_resolved().await?;
        store.guarded = cfg.engine.delivery_guard;
        if cfg.engine.catalog_guard {
            store.catalog = Some(super::catalog_guard::Guard::new(
                cfg,
                expected_version.ok_or_else(|| {
                    ReplicatorError::config("catalog_guard requires a central workspace")
                })?,
            ));
        }
        if let Some(version) = expected_version {
            super::workspace::check_version(&store.client, version).await?;
        }
        if let Some(cursor) = store.load().await? {
            crate::upgrade::verify_source(cfg, &cursor)?;
        } else if takeover.is_some() {
            return Err(ReplicatorError::checkpoint(
                "standby requires a verified checkpoint",
            ));
        }
        let tx = sql(store.client.transaction()).await?;
        if let Some(id) = takeover {
            // Recheck under the same session lock as a normal start. A stale
            // standby must not replace a newer run or override an explicit stop.
            if sql(tx.query_opt(
                "SELECT run_id FROM defnex.pipeline_runs WHERE pipeline_id=$1 AND run_id=$2
                 AND finished_at IS NULL AND NOT stop_requested AND workspace_version=$3 FOR UPDATE",
                &[job,&id,&expected_version]
            )).await?.is_none() {
                return Err(ReplicatorError::checkpoint("primary run changed before takeover"));
            }
        }
        let inserted = sql(tx.execute(
            "INSERT INTO defnex.pipelines (pipeline_id) VALUES ($1) ON CONFLICT DO NOTHING",
            &[job],
        ))
        .await?;
        if inserted == 1 {
            // Don't silently restart from a new position when enabling PostgreSQL.
            let path = &cfg.checkpoint.path;
            if path.try_exists()? || crate::settings::sibling(path, ".bak").try_exists()? {
                return Err(ReplicatorError::checkpoint(format!(
                    "local checkpoint exists for '{job}'. Stop all workers and use defnex metadata import before starting this pipeline"
                )));
            }
        }
        sql(tx.execute(
            "UPDATE defnex.pipeline_runs SET state='interrupted',finished_at=heartbeat_at
             WHERE pipeline_id=$1 AND finished_at IS NULL",
            &[job],
        ))
        .await?;
        let id = sql(tx.query_one(
            "INSERT INTO defnex.pipeline_runs (pipeline_id,source_engine,target_engine,state,workspace_version,takeover_of)
             VALUES ($1,$2,$3,'starting',$4,$5) RETURNING run_id",
            &[
                job,
                &cfg.source_engine().to_string(),
                &cfg.target_engine().to_string(),
                &expected_version,
                &takeover,
            ],
        ))
        .await?
        .get(0);
        sql(tx.commit()).await?;
        store.run_id = Some(id);
        let store = Arc::new(store);
        Ok(Self {
            store: store.clone(),
            owner: Some(Owner {
                store,
                id,
                baseline: counters(&metrics),
                metrics,
            }),
        })
    }

    pub(crate) async fn supervise(
        self,
        cancel: CancellationToken,
        work: impl Future<Output = Result<PipelineStats>>,
    ) -> Result<PipelineStats> {
        let Some(owner) = self.owner else {
            return work.await;
        };
        let result = tokio::select! {
            biased;
            failure = owner.heartbeat(&cancel) => {
                cancel.cancel();
                return Err(failure);
            }
            result = work => result,
        };
        let (state, error_kind) = match &result {
            Err(err) if !err.is_cancelled() => ("error", Some(err.kind().to_string())),
            _ => ("stopped", None),
        };
        if let Err(e) = owner.update(state, true, error_kind).await {
            if result.is_ok() {
                return Err(e);
            }
            tracing::warn!(error = %e, "could not finalize metadata run");
        }
        result
    }
}

impl Owner {
    async fn heartbeat(&self, cancel: &CancellationToken) -> ReplicatorError {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let state = if self.metrics.up.load(Relaxed) == 1 {
                "running"
            } else {
                "starting"
            };
            match self.update(state, false, None).await {
                Ok(true) => cancel.cancel(),
                Ok(false) => (),
                Err(e) => return e,
            }
        }
    }

    async fn update(
        &self,
        state: &str,
        finished: bool,
        error_kind: Option<String>,
    ) -> Result<bool> {
        let mut counts = counters(&self.metrics);
        for (n, base) in counts.iter_mut().zip(self.baseline) {
            *n = n.saturating_sub(base);
        }
        let updated = sql(self.store.client.query_opt(
            "UPDATE defnex.pipeline_runs SET state=$2, heartbeat_at=now(),
             finished_at=CASE WHEN $3 THEN now() END, batches_committed=$4,
             events_applied=$5, batch_errors=$6, dlq_records=$7, error_kind=$8,
             running_at=COALESCE(running_at,CASE WHEN $2='running' OR $4::bigint>0 OR $6::bigint>0 THEN now() END),
             batch_error_at=COALESCE(batch_error_at,CASE WHEN $6::bigint>0 THEN now() END),
             dlq_at=COALESCE(dlq_at,CASE WHEN $7::bigint>0 THEN now() END)
             WHERE run_id=$1 AND backend_pid=pg_backend_pid() AND finished_at IS NULL
             RETURNING stop_requested",
            &[
                &self.id,
                &state,
                &finished,
                &sequence(counts[0])?,
                &sequence(counts[1])?,
                &sequence(counts[2])?,
                &sequence(counts[3])?,
                &error_kind,
            ],
        ))
        .await?;
        updated
            .map(|row| row.get(0))
            .ok_or_else(|| ReplicatorError::checkpoint("metadata run ownership lost"))
    }
}

impl MetadataConfig {
    pub(crate) async fn workers(&self) -> Result<String> {
        let client = self.connect().await?;
        Ok(sql(client.query_one(
            "SELECT COALESCE(jsonb_agg(w ORDER BY job_id),'[]')::text
             FROM (SELECT DISTINCT ON (r.pipeline_id) r.pipeline_id AS job_id,run_id,
              r.workspace_version,r.takeover_of,r.started_at,r.heartbeat_at,r.finished_at,
              r.events_applied,r.batches_committed,r.stop_requested,s.effective_state AS state
              FROM defnex.pipeline_runs r JOIN defnex.run_status s USING (run_id)
              ORDER BY r.pipeline_id, run_id DESC) w",
            &[],
        ))
        .await?
        .get(0))
    }

    pub(crate) async fn stop_run(&self, job: &str, id: i64) -> Result<()> {
        let client = self.connect().await?;
        let changed = sql(client.execute(
            "UPDATE defnex.pipeline_runs r SET stop_requested=true,
             stop_requested_at=COALESCE(r.stop_requested_at,clock_timestamp()) FROM defnex.run_status s
             WHERE r.run_id=$1 AND r.pipeline_id=$2 AND r.run_id=s.run_id
             AND r.finished_at IS NULL AND s.effective_state IN ('starting','running')",
            &[&id, &job],
        ))
        .await?;
        if changed != 1 {
            return Err(ReplicatorError::checkpoint("worker is no longer active"));
        }
        Ok(())
    }

    pub(crate) async fn history(&self, job: &str) -> Result<String> {
        self.history_rows(job, false).await
    }

    pub(crate) async fn archived_history(&self, job: &str) -> Result<String> {
        self.history_rows(job, true).await
    }

    async fn history_rows(&self, job: &str, archived: bool) -> Result<String> {
        let client = self.connect().await?;
        // Archived runs are terminal. Do not reevaluate ownership with a recycled backend PID.
        let (table, state) = if archived {
            ("defnex.pipeline_runs_archive r", "r.state")
        } else {
            (
                "defnex.run_status s JOIN defnex.pipeline_runs r USING(run_id)",
                "s.effective_state",
            )
        };
        Ok(sql(client.query_one(
            &format!("SELECT COALESCE(jsonb_agg(h ORDER BY run_id DESC),'[]')::text FROM
             (SELECT run_id,r.pipeline_id,r.source_engine,r.target_engine,r.started_at,r.heartbeat_at,
              r.finished_at,{state} AS state,r.batches_committed,r.events_applied,
              r.batch_errors,r.dlq_records,r.workspace_version,r.error_kind,r.takeover_of,r.stop_requested
              FROM {table}
              WHERE r.pipeline_id=$1 ORDER BY run_id DESC LIMIT 50) h"),
            &[&job]
        )).await?.get(0))
    }

    pub(crate) async fn statuses(
        &self,
        jobs: &[String],
    ) -> Result<HashMap<String, JobRuntimeStatus>> {
        let client = self.connect().await?;
        let rows = sql(client.query(
            "SELECT j.id, r.effective_state, r.batches_committed, r.events_applied, r.batch_errors, r.dlq_records, r.run_id
             FROM unnest($1::text[]) AS j(id) CROSS JOIN LATERAL
             (SELECT * FROM defnex.run_status WHERE pipeline_id=j.id ORDER BY run_id DESC LIMIT 1) r",
            &[&jobs]
        )).await?;
        let mut statuses = HashMap::new();
        for row in rows {
            let id: String = row.get(0);
            let mut status = JobRuntimeStatus::idle(&id);
            status.state = row.get(1);
            if status.state == "interrupted" {
                status.state = "error".into();
                status.last_error = Some("Worker lost its metadata session".into());
            }
            status.external = matches!(status.state.as_str(), "running" | "starting");
            status.batches_committed = row.get::<_, i64>(2) as u64;
            status.events_applied = row.get::<_, i64>(3) as u64;
            status.batch_errors = row.get::<_, i64>(4) as u64;
            status.dlq_records = row.get::<_, i64>(5) as u64;
            status.run_id = Some(row.get(6));
            statuses.insert(id, status);
        }
        Ok(statuses)
    }
}
