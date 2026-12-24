//! Reload only the pinned job's credential references. The stream resumes at
//! the durable checkpoint. Writers swap under an exclusive transaction lock.
use super::*;
use replicator_core::{
    workspace, AtomicWrite, BatchApplyOutcome, CanonicalValue, EngineConfig, EntityRef,
    JobDefinition, MappedBatch, SnapshotMode, SourcePosition, SourceStream, SourceTransaction,
    TableMappingConfig,
};
use serde_json::Value;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

pub(super) struct Reload {
    pub raw: DatabaseDefinition,
    pub job: JobDefinition,
    pub secrets: PathBuf,
    pub period: Duration,
    pub metrics: Arc<PipelineMetrics>,
    pub source: bool,
}

fn rejected() -> ReplicatorError {
    ReplicatorError::config("Refusing missing credentials or a change of connection identity")
}

fn identity(mut config: Value) -> Result<Value> {
    for path in [
        "/password",
        "/sasl_password",
        "/secret_access_key",
        "/access_key_id",
        "/s3/secret_access_key",
        "/s3/access_key_id",
        "/catalog/client_secret",
    ] {
        if let Some(v) = config.pointer_mut(path).filter(|v| !v.is_null()) {
            if !v
                .as_str()
                .is_some_and(|s| !s.is_empty() && !s.contains('\0'))
            {
                return Err(rejected());
            }
            *v = Value::Bool(true);
        }
    }
    // Only the password segment may change, including for a replica set URI.
    if let Some(uri) = config.get_mut("uri") {
        let s = uri.as_str().ok_or_else(rejected)?;
        let (scheme, body) = s.split_once("://").ok_or_else(rejected)?;
        if !matches!(scheme, "mongodb" | "mongodb+srv") {
            return Err(rejected());
        }
        if let Some((auth, rest)) = body.split_once('@') {
            let (user, pw) = auth.split_once(':').ok_or_else(rejected)?;
            if user.is_empty()
                || pw.is_empty()
                || auth.contains(['/', '?', '#', '\\', '\0'])
                || rest.contains('@')
            {
                return Err(rejected());
            }
            *uri = Value::String(format!("{scheme}://{user}@{rest}"));
        }
    }
    Ok(config)
}

fn pinned<T: serde::Serialize>(old: &T, new: T) -> Result<T> {
    if identity(serde_json::to_value(old)?)? != identity(serde_json::to_value(&new)?)? {
        return Err(rejected());
    }
    Ok(new)
}

impl Reload {
    async fn db(&self) -> Result<DatabaseDefinition> {
        let mut ws = WorkspaceConfig::default();
        ws.databases.insert("binding".into(), self.raw.clone());
        settings::resolve_central(&mut ws, &self.secrets).await?;
        ws.databases.remove("binding").ok_or_else(rejected)
    }
    pub async fn source_config(&self, old: &SourceConfig) -> Result<SourceConfig> {
        pinned(
            old,
            workspace::build_source_config(&self.db().await?, &self.job)?,
        )
    }
    pub async fn target_config(&self, old: &TargetConfig) -> Result<TargetConfig> {
        pinned(
            old,
            workspace::build_target_config(&self.db().await?, &self.job)?,
        )
    }
    fn record(&self, ok: bool) {
        self.metrics.record_password_refresh(self.source, ok);
        let side = if self.source { "source" } else { "target" };
        if ok {
            tracing::info!(pipeline_id=%self.job.job_id,side,"connector credentials replaced");
        } else {
            tracing::warn!(pipeline_id=%self.job.job_id,side,"connector credentials refresh failed");
        }
    }
}

pub(super) struct Reader {
    inner: Box<dyn CdcSourceReader>,
    cfg: SourceConfig,
    mapper: Arc<SchemaMapper>,
    binding: Arc<Reload>,
    pending: Option<(Box<dyn CdcSourceReader>, SourceConfig)>,
    session: Option<tokio_util::sync::DropGuard>,
}
impl Reader {
    pub fn new(
        inner: Box<dyn CdcSourceReader>,
        cfg: SourceConfig,
        mapper: Arc<SchemaMapper>,
        binding: Arc<Reload>,
    ) -> Self {
        Self {
            inner,
            cfg,
            mapper,
            binding,
            pending: None,
            session: None,
        }
    }
    fn new_session(&mut self, parent: &CancellationToken) -> CancellationToken {
        // Some drivers continue polling even after their receiver has closed.
        // Retire the old reader without cancelling the worker or its lease.
        let child = parent.child_token();
        self.session = Some(child.clone().drop_guard());
        child
    }
    async fn refresh(&mut self) -> Result<bool> {
        let new = self.binding.source_config(&self.cfg).await?;
        if serde_json::to_value(&new)? == serde_json::to_value(&self.cfg)? {
            return Ok(false);
        }
        self.pending = Some((
            ConnectorRegistry::create_source(&new, self.mapper.clone())?,
            new,
        ));
        Ok(true)
    }
}

#[async_trait::async_trait]
impl CdcSourceReader for Reader {
    fn engine(&self) -> EngineKind {
        self.inner.engine()
    }
    fn snapshot_identity(&self) -> Result<String> {
        self.inner.snapshot_identity()
    }
    async fn wait_for_reconnect(&mut self) {
        loop {
            tokio::time::sleep(self.binding.period).await;
            match self.refresh().await {
                Ok(true) => return,
                Ok(false) => {}
                Err(_) => self.binding.record(false),
            }
        }
    }
    async fn start(
        &mut self,
        pos: Option<SourcePosition>,
        capacity: usize,
        cancel: CancellationToken,
    ) -> Result<SourceStream> {
        let cancel = self.new_session(&cancel);
        if let Some((mut next, cfg)) = self.pending.take() {
            match next.start(pos.clone(), capacity, cancel.clone()).await {
                Ok(stream) => {
                    self.inner = next;
                    self.cfg = cfg;
                    self.binding.record(true);
                    return Ok(stream);
                }
                Err(_) => self.binding.record(false),
            }
        }
        self.inner.start(pos, capacity, cancel).await
    }
    async fn start_transactions(
        &mut self,
        pos: Option<SourcePosition>,
        config: &EngineConfig,
        cancel: CancellationToken,
    ) -> Result<SourceStream<SourceTransaction>> {
        let cancel = self.new_session(&cancel);
        if let Some((mut next, cfg)) = self.pending.take() {
            match next
                .start_transactions(pos.clone(), config, cancel.clone())
                .await
            {
                Ok(stream) => {
                    self.inner = next;
                    self.cfg = cfg;
                    self.binding.record(true);
                    return Ok(stream);
                }
                Err(_) => self.binding.record(false),
            }
        }
        self.inner.start_transactions(pos, config, cancel).await
    }
    async fn start_snapshot(
        &mut self,
        m: &[TableMappingConfig],
        cap: usize,
        c: CancellationToken,
    ) -> Result<Option<SourceStream>> {
        self.inner.start_snapshot(m, cap, c).await
    }
    async fn open_snapshot(
        &mut self,
        mode: SnapshotMode,
        m: &[TableMappingConfig],
        cap: usize,
        c: CancellationToken,
    ) -> Result<Option<(SourceStream, Option<SourcePosition>)>> {
        self.inner.open_snapshot(mode, m, cap, c).await
    }
}

pub(super) struct Writer {
    inner: RwLock<Box<dyn TargetWriter>>,
    cfg: TargetConfig,
    binding: Arc<Reload>,
}
impl Writer {
    pub fn new(inner: Box<dyn TargetWriter>, cfg: TargetConfig, binding: Arc<Reload>) -> Self {
        Self {
            inner: RwLock::new(inner),
            cfg,
            binding,
        }
    }
    async fn refresh(&self, current: &mut TargetConfig) -> Result<bool> {
        let new = self.binding.target_config(current).await?;
        if serde_json::to_value(&new)? == serde_json::to_value(&current)? {
            return Ok(false);
        }
        let next = ConnectorRegistry::create_target(&new).await?;
        *self.inner.write().await = next;
        *current = new;
        Ok(true)
    }
}

#[async_trait::async_trait]
impl TargetWriter for Writer {
    fn engine(&self) -> EngineKind {
        self.cfg.engine()
    }
    async fn maintain_connection(&self) {
        let mut current = self.cfg.clone();
        loop {
            tokio::time::sleep(self.binding.period).await;
            match self.refresh(&mut current).await {
                Ok(true) => self.binding.record(true),
                Ok(false) => {}
                Err(_) => self.binding.record(false),
            }
        }
    }
    async fn claim_fence(
        &self,
        id: &str,
        owner: Arc<dyn replicator_core::CheckpointStore>,
    ) -> Result<()> {
        self.inner.read().await.claim_fence(id, owner).await
    }
    async fn apply_receipted(
        &self,
        b: &MappedBatch,
        id: &str,
        owner: &dyn replicator_core::CheckpointStore,
    ) -> Result<BatchApplyOutcome> {
        self.inner.read().await.apply_receipted(b, id, owner).await
    }
    async fn ensure_target_schema(&self, m: &TableMappingConfig) -> Result<()> {
        self.inner.read().await.ensure_target_schema(m).await
    }
    async fn ensure_columns(&self, e: &EntityRef, c: &[(String, CanonicalValue)]) -> Result<()> {
        self.inner.read().await.ensure_columns(e, c).await
    }
    async fn apply_batch(&self, b: &MappedBatch) -> Result<BatchApplyOutcome> {
        self.inner.read().await.apply_batch(b).await
    }
    async fn apply_atomic(&self, w: AtomicWrite<'_>) -> Result<BatchApplyOutcome> {
        self.inner.read().await.apply_atomic(w).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn only_credentials_can_change() {
        let old = json!({"uri":"mongodb://service:old@a,b/db?tls=true"});
        assert!(pinned(&old, json!({"uri":"mongodb://service:new@a,b/db?tls=true"})).is_ok());
        for bad in [
            "mongodb://root:new@a,b/db?tls=true",
            "mongodb://service:new@c/db?tls=true",
            "mongodb://service:new@a,b/db?tls=false",
            "mongodb://service:@a,b/db?tls=true",
        ] {
            assert!(pinned(&old, json!({"uri":bad})).is_err());
        }
        for field in ["password", "sasl_password", "secret_access_key"] {
            let old = json!({(field):"one","username":"worker"});
            assert!(pinned(&old, json!({(field):"two","username":"worker"})).is_ok());
            assert!(pinned(&old, json!({(field):"two","username":"admin"})).is_err());
        }
        let s3 = json!({"catalog":{"client_secret":"one"},"s3":{"access_key_id":"A","secret_access_key":"X","bucket":"dest"}});
        let mut new = json!({"catalog":{"client_secret":"two"},"s3":{"access_key_id":"B","secret_access_key":"Y","bucket":"dest"}});
        assert!(pinned(&s3, new.clone()).is_ok());
        new["s3"]["bucket"] = json!("elsewhere");
        assert!(pinned(&s3, new).is_err());
    }
}
