//! The latest committed workspace is authoritative. Raw snapshots contain secret references.
use std::path::Path;

use replicator_core::{PipelineConfig, WorkspaceConfig};
use tokio_postgres::GenericClient;

use super::governance::{self, Decision};
use super::{lock_job, sql, Client, MetadataConfig, ReplicatorError, Result};
use crate::settings;

#[derive(Default)]
pub(crate) struct Snapshot {
    pub(crate) version: i64,
    pub(crate) raw: WorkspaceConfig,
}

pub(crate) enum Change {
    Import(WorkspaceConfig),
    Save(WorkspaceConfig),
    Rollback(i64),
}

pub(crate) fn read_import(path: &Path, secrets: &Path) -> Result<WorkspaceConfig> {
    if settings::path_key(path)? == settings::path_key(secrets)? {
        return Err(ReplicatorError::config(
            "workspace and secret paths must differ",
        ));
    }
    let content = std::fs::read_to_string(path)?;
    WorkspaceConfig::from_toml_str_unresolved(&content)
        .map_err(|_| ReplicatorError::config("invalid workspace file"))
}

fn stale() -> ReplicatorError {
    ReplicatorError::checkpoint("Workspace changed. Reload the current version before saving.")
}

pub(super) async fn check_version(client: &Client, expected: i64) -> Result<()> {
    let current: i64 = sql(client.query_one(
        "SELECT COALESCE(max(version),0) FROM defnex.workspace_versions",
        &[],
    ))
    .await?
    .get(0);
    if current != expected {
        return Err(stale());
    }
    Ok(())
}

async fn fetch(client: &impl GenericClient, version: Option<i64>) -> Result<Snapshot> {
    let row = if let Some(v) = version {
        sql(client.query_opt(
            "SELECT version,workspace::text FROM defnex.workspace_versions WHERE version=$1",
            &[&v],
        ))
        .await?
    } else {
        sql(client.query_opt(
            "SELECT version,workspace::text FROM defnex.current_workspace",
            &[],
        ))
        .await?
    };
    let Some(row) = row else {
        return if version.is_none() {
            Ok(Snapshot::default())
        } else {
            Err(ReplicatorError::config("Workspace version does not exist."))
        };
    };
    let raw: WorkspaceConfig = serde_json::from_str(row.get(1))
        .map_err(|_| ReplicatorError::config("invalid stored workspace"))?;
    settings::validate_central(&raw)?;
    raw.validate()?;
    Ok(Snapshot {
        version: row.get(0),
        raw,
    })
}

impl Snapshot {
    pub(crate) async fn pipeline(&self, job: &str, secrets: &Path) -> Result<PipelineConfig> {
        let mut ws = self.raw.clone();
        ws.jobs.retain(|j| j.job_id == job);
        let selected = ws
            .jobs
            .first()
            .ok_or_else(|| ReplicatorError::config("unknown workspace job"))?;
        ws.databases
            .retain(|id, _| *id == selected.source_db_id || *id == selected.target_db_id);
        settings::resolve_central(&mut ws, secrets).await?;
        ws.build_pipeline_config(job)
    }
}

// Include both the job definition and its referenced connections. A credential
// rotation must lock a worker even if no mapping changed.
fn changed_jobs<'a>(
    before: &'a WorkspaceConfig,
    after: &'a WorkspaceConfig,
) -> Result<Vec<&'a str>> {
    let mut changed = Vec::new();
    for job in &before.jobs {
        let same = match after.jobs.iter().find(|j| j.job_id == job.job_id) {
            Some(next) => {
                let inputs = |ws: &WorkspaceConfig, job: &replicator_core::JobDefinition| {
                    serde_json::to_value((
                        job,
                        ws.databases.get(&job.source_db_id),
                        ws.databases.get(&job.target_db_id),
                    ))
                };
                inputs(before, job)? == inputs(after, next)?
            }
            None => false,
        };
        if !same {
            changed.push(job.job_id.as_str());
        }
    }
    for job in &after.jobs {
        if !before.jobs.iter().any(|j| j.job_id == job.job_id) {
            changed.push(job.job_id.as_str());
        }
    }
    Ok(changed)
}

impl MetadataConfig {
    pub(crate) async fn workspace(&self) -> Result<Snapshot> {
        fetch(&self.connect().await?, None).await
    }

    // Existing installations start with a one-time copy. A stale or missing
    // ConfigMap can never silently replace a published workspace.
    pub(crate) async fn bootstrap(&self, path: &Path, secrets: &Path) -> Result<Snapshot> {
        let current = self.workspace().await?;
        if current.version != 0 {
            return Ok(current);
        }
        if !path.try_exists()? {
            if settings::sibling(path, ".defnex.bak").try_exists()? {
                return Err(ReplicatorError::config(
                    "workspace missing, inspect .defnex.bak before continuing",
                ));
            }
            return Ok(current);
        }
        let incoming = read_import(path, secrets)?;
        self.publish(0, Change::Import(incoming), secrets, "bootstrap")
            .await
    }

    pub(crate) async fn versions(&self) -> Result<String> {
        let client = self.connect().await?;
        Ok(sql(client.query_one(
            "SELECT COALESCE(jsonb_agg(v ORDER BY version DESC),'[]')::text
             FROM (SELECT version,created_at,actor,rollback_from,
               (SELECT count(*) FROM jsonb_object_keys(workspace->'databases')) AS connections,
               jsonb_array_length(workspace->'jobs') AS pipelines
               FROM defnex.workspace_versions ORDER BY version DESC LIMIT 100) v",
            &[],
        ))
        .await?
        .get(0))
    }

    pub(crate) async fn publish(
        &self,
        expected: i64,
        change: Change,
        secrets: &Path,
        actor: &str,
    ) -> Result<Snapshot> {
        match self
            .publish_reviewed(expected, change, secrets, actor, None)
            .await?
        {
            Decision::Applied(s) => Ok(s),
            Decision::Pending(_) => Err(ReplicatorError::config("Second approval required")),
        }
    }

    pub(crate) async fn publish_reviewed(
        &self,
        expected: i64,
        change: Change,
        secrets: &Path,
        actor: &str,
        id: Option<&str>,
    ) -> Result<Decision<Snapshot>> {
        let mut client = self.connect().await?;
        let tx = sql(client.transaction()).await?;
        sql(tx.batch_execute("SELECT pg_advisory_xact_lock(160370002::bigint)")).await?;
        let before = fetch(&tx, None).await?;
        if before.version != expected {
            if actor == "bootstrap" && expected == 0 {
                return Ok(Decision::Applied(before));
            }
            return Err(stale());
        }
        let version = expected
            .checked_add(1)
            .ok_or_else(|| ReplicatorError::config("workspace version exhausted"))?;
        let (incoming, from) = match change {
            Change::Save(mut ws) => {
                settings::merge_central(&mut ws, &before.raw)?;
                (ws, None)
            }
            Change::Import(ws) => (ws, None),
            Change::Rollback(v) => {
                let previous = fetch(&tx, Some(v)).await?;
                let mut check = previous.raw.clone();
                settings::resolve_central(&mut check, secrets).await?;
                check.validate()?;
                (previous.raw, Some(v))
            }
        };
        incoming.validate()?;
        let fields = governance::required_masks(&tx).await?;
        for job in &incoming.jobs {
            governance::enforce(&job.mappings, &fields)?;
        }
        if let Some(version) = from {
            if let Some(pending) = governance::review(
                &tx,
                "rollback",
                &version.to_string(),
                &expected.to_string(),
                actor,
                id,
            )
            .await?
            {
                sql(tx.commit()).await?;
                return Ok(Decision::Pending(pending));
            }
        }
        for id in changed_jobs(&before.raw, &incoming)? {
            lock_job(tx.client(), id).await?;
        }
        let raw = if from.is_some() {
            incoming
        } else {
            // New credentials are staged under unused names before publication.
            // Failure can leave an unused name, never a broken older snapshot.
            let text = settings::prepare_central(secrets, &incoming, &before.raw, &before.raw)?;
            WorkspaceConfig::from_toml_str_unresolved(&text)
                .map_err(|_| ReplicatorError::config("invalid prepared workspace"))?
        };
        settings::validate_central(&raw)?;
        raw.validate()?;
        let payload = serde_json::to_string(&raw)?;
        sql(tx.execute(
            "INSERT INTO defnex.workspace_versions (version,actor,rollback_from,workspace)
             VALUES ($1,$2,$3,$4::text::jsonb)",
            &[&version, &actor, &from, &payload],
        ))
        .await?;
        sql(tx.commit()).await?;
        Ok(Decision::Applied(Snapshot { version, raw }))
    }
}
