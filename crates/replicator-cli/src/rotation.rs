//! Re-read only the password bindings of the pinned, managed job. Neither
//! a workspace edit nor a provider response may change its endpoint or role.
mod dynamic;
use dynamic::{Reader, Reload, Writer};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::{metadata::workspace::Snapshot, settings};
use replicator_connectors::{
    postgres::PasswordProvider, ConnectorRegistry, PostgresTargetWriter, PostgresWalSource,
};
use replicator_core::{
    CdcSourceReader, DatabaseDefinition, EngineKind, PipelineConfig, ReplicatorError, Result,
    SchemaMapper, SourceConfig, TargetConfig, TargetWriter, WorkspaceConfig,
};
use replicator_engine::PipelineMetrics;

const INTERVAL: &str = "DEFNEX_PG_PASSWORD_REFRESH_SECONDS";

fn interval(seconds: &str) -> Result<Option<Duration>> {
    match seconds.parse::<u64>() {
        Ok(0) => Ok(None),
        Ok(n @ 1..=86400) => Ok(Some(Duration::from_secs(n))),
        _ => Err(ReplicatorError::config(format!(
            "{INTERVAL} must be 0 through 86400"
        ))),
    }
}

struct Binding {
    raw: DatabaseDefinition,
    secrets: PathBuf,
    username: Option<String>,
    period: Duration,
    pipeline: String,
    source: bool,
    metrics: Arc<PipelineMetrics>,
}

#[async_trait::async_trait]
impl PasswordProvider for Binding {
    fn interval(&self) -> Duration {
        self.period
    }

    async fn password(&self) -> Result<String> {
        let mut ws = WorkspaceConfig::default();
        ws.databases.insert("binding".into(), self.raw.clone());
        settings::resolve_central(&mut ws, &self.secrets).await?;
        let db = &ws.databases["binding"];
        if db.username != self.username {
            return Err(ReplicatorError::config(
                "PostgreSQL role changed during refresh",
            ));
        }
        db.password
            .clone()
            .filter(|p| !p.is_empty() && !p.contains('\0'))
            .ok_or_else(|| ReplicatorError::config("missing PostgreSQL password"))
    }

    fn record(&self, success: bool) {
        let side = if self.source { "source" } else { "target" };
        self.metrics.record_password_refresh(self.source, success);
        if success {
            tracing::info!(pipeline_id = %self.pipeline, side, "PostgreSQL password rotation completed");
        } else {
            // Provider bodies and database errors can contain secrets.
            tracing::warn!(pipeline_id = %self.pipeline, side, "PostgreSQL password refresh failed");
        }
    }
}

#[derive(Default, Clone)]
pub(crate) struct Plan {
    reader: Option<Arc<Reload>>,
    writer: Option<Arc<Reload>>,
    source: Option<Arc<dyn PasswordProvider>>,
    target: Option<Arc<dyn PasswordProvider>>,
}

impl Plan {
    pub(crate) fn new(
        snapshot: Option<&Snapshot>,
        cfg: &PipelineConfig,
        secrets: &Path,
        metrics: &Arc<PipelineMetrics>,
    ) -> Result<Self> {
        let Some(snapshot) = snapshot else {
            return Ok(Self::default());
        };
        let raw = std::env::var_os("DEFNEX_PASSWORD_REFRESH_SECONDS")
            .or_else(|| std::env::var_os(INTERVAL))
            .unwrap_or_else(|| "0".into());
        let Some(period) = interval(&raw.to_string_lossy())? else {
            return Ok(Self::default());
        };
        let job = snapshot
            .raw
            .jobs
            .iter()
            .find(|j| j.job_id == cfg.pipeline_id)
            .ok_or_else(|| ReplicatorError::config("unknown rotation job"))?;
        let binding = |id: &str,
                       username: &Option<String>,
                       source: bool|
         -> Option<Arc<dyn PasswordProvider>> {
            let db = snapshot.raw.databases.get(id)?;
            if db.engine != EngineKind::Postgres
                || db
                    .connection_string
                    .as_deref()
                    .is_some_and(|v| !v.trim().is_empty())
                || db.password.as_deref().is_none_or(str::is_empty)
            {
                return None;
            }
            Some(Arc::new(Binding {
                raw: DatabaseDefinition {
                    username: db.username.clone(),
                    password: db.password.clone(),
                    ..DatabaseDefinition::default()
                },
                username: username.clone(),
                secrets: secrets.to_path_buf(),
                period,
                source,
                pipeline: cfg.pipeline_id.clone(),
                metrics: metrics.clone(),
            }))
        };
        let reload = |id: &str, source: bool| {
            let raw = snapshot.raw.databases.get(id)?;
            if raw.engine == EngineKind::Postgres {
                return None;
            }
            Some(Arc::new(Reload {
                raw: raw.clone(),
                job: job.clone(),
                secrets: secrets.to_path_buf(),
                period,
                metrics: metrics.clone(),
                source,
            }))
        };
        Ok(Self {
            reader: reload(&job.source_db_id, true),
            writer: reload(&job.target_db_id, false),
            source: match &cfg.source {
                SourceConfig::Postgres(pg) => binding(&job.source_db_id, &pg.username, true),
                _ => None,
            },
            target: match &cfg.target {
                TargetConfig::Postgres(pg) => binding(&job.target_db_id, &pg.username, false),
                _ => None,
            },
        })
    }

    // A standby may have waited for hours since resolving its startup config.
    pub(crate) async fn refresh_standby(&self, cfg: &mut PipelineConfig) -> Result<()> {
        if let Some(reload) = &self.reader {
            cfg.source = reload.source_config(&cfg.source).await?;
        }
        if let Some(reload) = &self.writer {
            cfg.target = reload.target_config(&cfg.target).await?;
        }
        if let (Some(binding), SourceConfig::Postgres(pg)) = (&self.source, &mut cfg.source) {
            pg.password = Some(binding.password().await?);
        }
        if let (Some(binding), TargetConfig::Postgres(pg)) = (&self.target, &mut cfg.target) {
            pg.password = Some(binding.password().await?);
        }
        Ok(())
    }

    pub(crate) fn source(
        &self,
        cfg: &SourceConfig,
        mapper: Arc<SchemaMapper>,
    ) -> Result<Box<dyn CdcSourceReader>> {
        match (&self.source, cfg) {
            (Some(binding), SourceConfig::Postgres(pg)) => Ok(Box::new(
                PostgresWalSource::from_live(pg.clone(), mapper)
                    .with_password_provider(binding.clone())?,
            )),
            _ => {
                let inner = ConnectorRegistry::create_source(cfg, mapper.clone())?;
                match &self.reader {
                    Some(binding) => Ok(Box::new(Reader::new(
                        inner,
                        cfg.clone(),
                        mapper,
                        binding.clone(),
                    ))),
                    None => Ok(inner),
                }
            }
        }
    }

    pub(crate) async fn target(&self, cfg: &TargetConfig) -> Result<Box<dyn TargetWriter>> {
        match (&self.target, cfg) {
            (Some(binding), TargetConfig::Postgres(pg)) => Ok(Box::new(
                PostgresTargetWriter::connect(pg.clone())
                    .await?
                    .with_password_provider(binding.clone())?,
            )),
            _ => {
                let inner = ConnectorRegistry::create_target(cfg).await?;
                match &self.writer {
                    Some(binding) => Ok(Box::new(Writer::new(inner, cfg.clone(), binding.clone()))),
                    None => Ok(inner),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn refresh_reads_only_the_pinned_identity_and_rejects_role_changes() {
        let dir = tempfile::tempdir().unwrap();
        let secrets = dir.path().join("secrets.env");
        let binding = Binding {
            raw: DatabaseDefinition {
                username: Some("${PG_ROLE}".into()),
                password: Some("${PG_PASSWORD}".into()),
                ..Default::default()
            },
            username: Some("writer".into()),
            secrets: secrets.clone(),
            period: Duration::from_secs(1),
            pipeline: "demo".into(),
            source: false,
            metrics: Arc::new(PipelineMetrics::default()),
        };
        for password in ["original", "replacement"] {
            std::fs::write(&secrets, format!("PG_ROLE=writer\nPG_PASSWORD={password}")).unwrap();
            assert_eq!(binding.password().await.unwrap(), password);
        }
        std::fs::write(&secrets, "PG_ROLE=other\nPG_PASSWORD=private").unwrap();
        let message = binding.password().await.unwrap_err().to_string();
        assert!(!message.contains("private") && !message.contains("other"));
        std::fs::write(&secrets, "PG_ROLE=writer\nPG_PASSWORD=").unwrap();
        assert!(binding.password().await.is_err());
    }

    #[test]
    fn refresh_can_be_disabled_and_must_be_bounded() {
        assert!(interval("0").unwrap().is_none());
        assert_eq!(interval("60").unwrap(), Some(Duration::from_secs(60)));
        for value in ["", "86401", "-1", "2.5", "foo"] {
            assert!(interval(value).is_err());
        }
    }
}
