use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[path = "backup_ui.rs"]
mod backup_ui;
#[path = "operations_ui.rs"]
mod operations_ui;
#[path = "retention_ui.rs"]
mod retention_ui;
#[path = "synthetic_jobs.rs"]
mod synthetic_jobs;
use crate::access::{Permission, Permissions, JOB_CHECKPOINT, JOB_RESET, JOB_START, JOB_STOP};
use crate::audit::Context as AuditContext;
use crate::auth::{
    login_handler, logout_handler, require_auth_middleware, session_handler, AuthConfig,
};
use crate::metadata::governance::{Decision, Pending};
use crate::metadata::workspace::Change;
use crate::metadata::{MetadataConfig, Run};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{middleware, Json, Router};
use replicator_connectors::synthetic::{Protocol, Provider, Request as SyntheticRequest};
use replicator_core::{
    parse_env_file, CheckpointStore, DatabaseDefinition, EngineConfig, EngineKind, JobDefinition,
    JobSourceOptions, JobTargetOptions, MappingDirection, ReplicatorError, Result, SchemaMapper,
    SourcePosition, TableMappingConfig, TargetConfig, WorkspaceConfig,
};
use replicator_engine::{
    FileCheckpointStore, MetricsRegistry, PipelineMetrics, PipelineRunOptions, PipelineRunner,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::{Mutex, RwLock};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Serialize)]
pub struct JobRuntimeStatus {
    pub job_id: String,
    pub external: bool,
    pub run_id: Option<i64>,
    pub state: String,
    pub batches_committed: u64,
    pub events_applied: u64,
    pub batch_errors: u64,
    pub dlq_records: u64,
    pub last_batch_ms: Option<f64>,
    pub last_position: Option<SourcePosition>,
    pub last_error: Option<String>,
}

impl JobRuntimeStatus {
    pub(crate) fn idle(job_id: impl Into<String>) -> Self {
        Self {
            job_id: job_id.into(),
            external: false,
            run_id: None,
            state: "idle".to_string(),
            batches_committed: 0,
            events_applied: 0,
            batch_errors: 0,
            dlq_records: 0,
            last_batch_ms: None,
            last_position: None,
            last_error: None,
        }
    }
}

struct Worker {
    status: JobRuntimeStatus,
    cancel: Option<CancellationToken>,
    metrics: Arc<PipelineMetrics>,
    baseline: [u64; 4],
}

impl Worker {
    fn counters(m: &PipelineMetrics) -> [u64; 4] {
        use std::sync::atomic::Ordering::Relaxed;
        [
            m.batches_committed.load(Relaxed),
            m.events_applied.load(Relaxed),
            m.batch_errors.load(Relaxed),
            m.dlq_records.load(Relaxed),
        ]
    }

    fn new(id: &str, cancel: CancellationToken, metrics: Arc<PipelineMetrics>) -> Self {
        let mut status = JobRuntimeStatus::idle(id);
        status.state = "starting".into();
        Self {
            status,
            cancel: Some(cancel),
            baseline: Self::counters(&metrics),
            metrics,
        }
    }

    fn snapshot(&self) -> JobRuntimeStatus {
        let mut status = self.status.clone();
        let mut counts = Self::counters(&self.metrics);
        for (current, base) in counts.iter_mut().zip(self.baseline) {
            *current = current.saturating_sub(base);
        }
        [
            status.batches_committed,
            status.events_applied,
            status.batch_errors,
            status.dlq_records,
        ] = counts;
        if status.batches_committed > 0 {
            status.last_batch_ms = Some(
                self.metrics
                    .last_batch_duration_ns
                    .load(std::sync::atomic::Ordering::Relaxed) as f64
                    / 1e6,
            );
        }
        status
    }
}

pub struct UiState {
    pub(crate) metadata: Option<MetadataConfig>,
    pub config_path: PathBuf,
    pub secrets_path: PathBuf,
    pub k8s_namespace: String,
    pub k8s_image: String,
    pub metrics_port: u16,
    pub metrics: Arc<MetricsRegistry>,
    retention_metrics: Arc<RwLock<String>>,
    workers: Mutex<HashMap<String, Worker>>,
    synthetic_jobs: Mutex<BTreeMap<u64, synthetic_jobs::Job>>,
    pub config_lock: Arc<RwLock<()>>,
    pub auth: Arc<AuthConfig>,
}

impl UiState {
    async fn workspace(&self) -> Result<(WorkspaceConfig, Option<i64>)> {
        if let Some(db) = &self.metadata {
            let snapshot = db.workspace().await?;
            return Ok((snapshot.raw, Some(snapshot.version)));
        }
        Ok((
            load_workspace_for_edit(&self.config_path, &self.secrets_path)?,
            None,
        ))
    }

    async fn definitions(&self) -> Result<WorkspaceConfig> {
        Ok(self.workspace().await?.0)
    }

    fn masked(&self, ws: &WorkspaceConfig) -> WorkspaceConfig {
        if self.metadata.is_some() {
            crate::settings::masked_central(ws)
        } else {
            ws.masked()
        }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn new(
        config_path: PathBuf,
        secrets_path: PathBuf,
        k8s_namespace: String,
        k8s_image: String,
        metrics_port: u16,
    ) -> Self {
        Self::with_auth(
            config_path,
            secrets_path,
            k8s_namespace,
            k8s_image,
            metrics_port,
            AuthConfig::disabled(),
        )
    }

    pub fn with_auth(
        config_path: PathBuf,
        secrets_path: PathBuf,
        k8s_namespace: String,
        k8s_image: String,
        metrics_port: u16,
        auth: AuthConfig,
    ) -> Self {
        Self {
            config_path,
            secrets_path,
            k8s_namespace,
            k8s_image,
            metrics_port,
            metrics: Arc::new(MetricsRegistry::new()),
            retention_metrics: Arc::default(),
            metadata: None,
            workers: Mutex::new(HashMap::new()),
            synthetic_jobs: Mutex::default(),
            config_lock: Arc::new(RwLock::new(())),
            auth: Arc::new(auth),
        }
    }
}

pub fn build_router(state: Arc<UiState>) -> Router {
    let auth = Arc::clone(&state.auth);
    Router::new()
        .route("/", get(index_handler))
        .route("/login", get(login_page).with_state(auth.clone()))
        .route("/healthz", get(healthz_handler))
        .route("/readyz", get(readyz_handler))
        .route("/metrics", get(metrics_handler))
        .route(
            "/api/auth/session",
            get(session_handler).with_state(Arc::clone(&auth)),
        )
        .route(
            "/api/auth/login",
            post(login_handler).with_state(Arc::clone(&auth)),
        )
        .route(
            "/api/auth/oidc/start",
            get(crate::auth::oidc::start).with_state(Arc::clone(&auth)),
        )
        .route(
            "/api/auth/oidc/callback",
            get(crate::auth::oidc::callback).with_state(Arc::clone(&auth)),
        )
        .route(
            "/api/auth/logout",
            post(logout_handler).with_state(auth.clone()),
        )
        .route(
            "/api/auth/sessions",
            get(crate::auth::sessions::list).with_state(auth.clone()),
        )
        .route(
            "/api/auth/sessions/revoke",
            post(crate::auth::sessions::revoke).with_state(auth.clone()),
        )
        .route("/api/audit", get(audit_handler))
        .route("/api/logs", get(logs_handler))
        .route(
            "/api/retention",
            get(retention_ui::status).put(retention_ui::save),
        )
        .route("/api/retention/preview", post(retention_ui::preview))
        .route("/api/backups", get(backup_ui::status))
        .route("/api/backups/run", post(backup_ui::run))
        .route("/api/backups/verify", post(backup_ui::verify))
        .route("/api/backups/restore", post(backup_ui::restore))
        .route("/api/retention/archive", post(retention_ui::archive))
        .route("/api/retention/export", post(retention_ui::export))
        .route(
            "/api/retention/cleanup",
            put(retention_ui::configure_cleanup),
        )
        .route(
            "/api/retention/cleanup/preview",
            post(retention_ui::preview_cleanup),
        )
        .route(
            "/api/retention/cleanup/run",
            post(retention_ui::run_cleanup),
        )
        .route("/api/retention/holds", post(retention_ui::hold))
        .route("/api/retention/holds/release", post(retention_ui::release))
        .route("/api/workers", get(workers_handler))
        .route("/api/jobs/{id}/history", get(history_handler))
        .route("/api/workspace/versions", get(versions_handler))
        .route("/api/workspace/rollback", post(rollback_handler))
        .route(
            "/api/workspace",
            get(get_workspace_handler).put(put_workspace_handler),
        )
        .route("/api/catalog", post(catalog_handler))
        .route(
            "/api/schedules",
            get(operations_ui::schedules).put(operations_ui::save_schedule),
        )
        .route("/api/schema/compare", post(operations_ui::schema))
        .route("/api/synthetic", post(synthetic_handler))
        .route(
            "/api/synthetic/providers",
            get(llm_providers_handler).post(synthetic_jobs::add_provider),
        )
        .route(
            "/api/synthetic/providers/test",
            post(synthetic_jobs::test_provider),
        )
        .route(
            "/api/synthetic/jobs",
            post(synthetic_jobs::start).get(synthetic_jobs::list),
        )
        .route("/api/synthetic/jobs/{id}", get(synthetic_jobs::result))
        .route(
            "/api/synthetic/jobs/{id}/{action}",
            post(synthetic_jobs::control),
        )
        .route("/api/validate", post(validate_workspace_handler))
        .route("/api/status", get(status_handler))
        .route(JOB_START, post(job_start_handler))
        .route(JOB_STOP, post(job_stop_handler))
        .route(JOB_CHECKPOINT, get(job_checkpoint_inspect_handler))
        .route(JOB_RESET, post(job_checkpoint_reset_handler))
        .route("/api/export/k8s", get(export_k8s_handler))
        .with_state(state)
        .layer(middleware::from_fn_with_state(
            auth,
            require_auth_middleware,
        ))
}

pub async fn serve_metrics_only(
    registry: Arc<MetricsRegistry>,
    bind_addr: SocketAddr,
) -> Result<()> {
    let ready = registry.clone();
    let app = Router::new()
        .route("/healthz", get(healthz_handler))
        .route(
            "/readyz",
            get(move || async move { readiness(ready.any_up()) }),
        )
        .route(
            "/metrics",
            get(move || {
                let reg = Arc::clone(&registry);
                async move {
                    (
                        StatusCode::OK,
                        [(
                            header::CONTENT_TYPE,
                            "text/plain; version=0.0.4; charset=utf-8",
                        )],
                        reg.render_prometheus(),
                    )
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind(bind_addr)
        .await
        .map_err(|e| {
            ReplicatorError::config(format!("failed to bind metrics server to {bind_addr}: {e}"))
        })?;
    tracing::info!(%bind_addr, "Defnex Prometheus /metrics server listening");
    axum::serve(listener, app)
        .await
        .map_err(|e| ReplicatorError::config(format!("metrics server error: {e}")))?;
    Ok(())
}

pub async fn serve_ui(
    state: Arc<UiState>,
    bind_addr: SocketAddr,
    auto_start: bool,
    require_existing: bool,
) -> Result<()> {
    state.auth.require_login()?;
    if let Some(db) = &state.metadata {
        let snapshot = db
            .bootstrap(&state.config_path, &state.secrets_path)
            .await?;
        if require_existing {
            if snapshot.version == 0 {
                return Err(ReplicatorError::config(
                    "a saved central workspace is required",
                ));
            }
            let mut check = snapshot.raw.clone();
            crate::settings::resolve_central(&mut check, &state.secrets_path).await?;
            check.validate()?;
        }
        for job in snapshot.raw.jobs.iter().filter(|j| auto_start && j.enabled) {
            if let Err(err) = spawn_job(Arc::clone(&state), &job.job_id).await {
                tracing::warn!(job_id = %job.job_id, error = %err, "auto-start job failed");
            }
        }
    } else if require_existing || state.config_path.try_exists()? {
        if auto_start || require_existing {
            let ws = load_resolved_workspace(&state.config_path, &state.secrets_path)?;
            for job in ws.jobs.iter().filter(|j| auto_start && j.enabled) {
                if let Err(err) = spawn_job(Arc::clone(&state), &job.job_id).await {
                    tracing::warn!(job_id = %job.job_id, error = %err, "auto-start job failed");
                }
            }
        } else {
            read_workspace(&state.config_path)?;
        }
    }

    let app = build_router(state.clone());
    let listener = tokio::net::TcpListener::bind(bind_addr)
        .await
        .map_err(|e| {
            ReplicatorError::config(format!("failed to bind UI server to {bind_addr}: {e}"))
        })?;
    tracing::info!(%bind_addr, "Defnex Control UI & /metrics listening");
    let scheduler = state
        .metadata
        .as_ref()
        .map(|_| tokio::spawn(operations_ui::scheduler(state.clone())));
    let maintenance = state.metadata.clone().map(|db| {
        let metrics = state.retention_metrics.clone();
        tokio::spawn(async move {
            db.retention_loop(&metrics).await;
        })
    });
    let result = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async {
        if let Err(e) = crate::shutdown_signal().await {
            tracing::error!(error = %e, "cannot listen for shutdown");
        }
    })
    .await;
    if let Some(task) = scheduler {
        task.abort();
        let _ = task.await;
    }
    if let Some(task) = maintenance {
        task.abort();
        let _ = task.await;
    }
    result.map_err(|e| ReplicatorError::config(format!("UI server error: {e}")))?;
    let drain = async {
        loop {
            let workers = state.workers.lock().await;
            let mut running = false;
            for token in workers.values().filter_map(|w| w.cancel.as_ref()) {
                token.cancel();
                running = true;
            }
            if !running {
                break;
            }
            drop(workers);
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    };
    if tokio::time::timeout(std::time::Duration::from_secs(25), drain)
        .await
        .is_err()
    {
        tracing::warn!("timed out waiting for workers to stop");
    }
    Ok(())
}

async fn login_page(State(auth): State<Arc<AuthConfig>>) -> Html<String> {
    Html(include_str!("login.html").replace(
        "/* sso */false",
        if auth.oidc.is_some() { "true" } else { "false" },
    ))
}

async fn index_handler() -> Html<&'static str> {
    static PAGE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    Html(
        PAGE.get_or_init(|| {
            include_str!("ui.html")
                .replace("/* styles */", include_str!("ui.css"))
                .replace("/* console */", include_str!("ui.js"))
                .replace("/* mapping */", include_str!("mapping.js"))
                .replace("/* synthetic */", include_str!("synthetic.js"))
        })
        .as_str(),
    )
}

async fn healthz_handler() -> Json<serde_json::Value> {
    Json(json!({ "status": "ok", "service": "defnex" }))
}

fn readiness(ready: bool) -> Response {
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, Json(json!({ "ready": ready, "service": "defnex" }))).into_response()
}

async fn readyz_handler(State(state): State<Arc<UiState>>) -> Response {
    match &state.metadata {
        Some(cfg) => readiness(cfg.check().await.is_ok()),
        None => readiness(true),
    }
}

#[derive(Deserialize)]
struct LogQuery {
    #[serde(default)]
    archive: bool,
}

async fn audit_handler(
    State(state): State<Arc<UiState>>,
    Query(q): Query<LogQuery>,
    axum::Extension(audit): axum::Extension<AuditContext>,
) -> Response {
    if q.archive {
        audit.target("scope", "archive");
        return match &state.metadata {
            Some(db) => stored_json(db.archived_audit_snapshot().await),
            None => central_required(),
        };
    }
    if let Some(db) = &state.metadata {
        return stored_json(db.audit_snapshot().await);
    }
    stored_json(Ok(state.auth.access.recent.snapshot()))
}

fn stored_json(data: Result<String>) -> Response {
    let text = match data {
        Ok(text) => text,
        Err(e) => return api_error(StatusCode::SERVICE_UNAVAILABLE, e.to_string()),
    };
    (
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        text,
    )
        .into_response()
}

fn central_required() -> Response {
    api_error(
        StatusCode::NOT_FOUND,
        "Management PostgreSQL is not enabled.",
    )
}

async fn logs_handler(
    State(state): State<Arc<UiState>>,
    Query(q): Query<LogQuery>,
    axum::Extension(audit): axum::Extension<AuditContext>,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    if q.archive {
        audit.target("scope", "archive");
        return stored_json(db.archived_logs(None).await);
    }
    stored_json(db.logs(None).await)
}

async fn workers_handler(
    State(state): State<Arc<UiState>>,
    axum::Extension(scope): axum::Extension<crate::access::scopes::Visibility>,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    let workers = db.workers().await;
    if !scope.restricted() {
        return stored_json(workers);
    }
    let Some(mut rows) = workers
        .ok()
        .and_then(|s| serde_json::from_str::<Vec<serde_json::Value>>(&s).ok())
    else {
        return api_error(StatusCode::SERVICE_UNAVAILABLE, "Cannot read workers.");
    };
    rows.retain(|r| r["job_id"].as_str().is_some_and(|id| scope.permits(id)));
    Json(rows).into_response()
}

async fn history_handler(
    State(state): State<Arc<UiState>>,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<LogQuery>,
    axum::Extension(audit): axum::Extension<AuditContext>,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    if q.archive {
        audit.target("scope", "archive");
        return stored_json(db.archived_history(&id).await);
    }
    stored_json(db.history(&id).await)
}

async fn versions_handler(State(state): State<Arc<UiState>>) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    stored_json(db.versions().await)
}

async fn metrics_handler(State(state): State<Arc<UiState>>) -> Response {
    let mut metrics = state.metrics.render_prometheus();
    metrics.push_str(&state.retention_metrics.read().await);
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        metrics,
    )
        .into_response()
}

fn api_error(status: StatusCode, msg: impl Into<String>) -> Response {
    (status, Json(json!({ "error": msg.into() }))).into_response()
}

fn load_secrets_map(secrets_path: &Path) -> Result<BTreeMap<String, String>> {
    Ok(parse_env_file(
        &crate::settings::read_optional(secrets_path)?.unwrap_or_default(),
    ))
}

fn lookup_secret(secrets_map: &BTreeMap<String, String>, key: &str) -> Option<String> {
    secrets_map
        .get(key)
        .cloned()
        .or_else(|| std::env::var(key).ok())
}

fn default_workspace_config() -> WorkspaceConfig {
    let mut databases = BTreeMap::new();
    databases.insert(
        "oracle-prod".to_string(),
        DatabaseDefinition {
            engine: EngineKind::Oracle,
            host: Some("oracle-src.db.svc.cluster.local".to_string()),
            port: Some(1521),
            service_name: Some("ORCLPDB1".to_string()),
            username: Some("cdc_user".to_string()),
            password: Some("${DEFNEX_DB_ORACLE_PROD_PASSWORD}".to_string()),
            ..Default::default()
        },
    );
    databases.insert(
        "pg-analytics".to_string(),
        DatabaseDefinition {
            engine: EngineKind::Postgres,
            host: Some("postgres-dst.db.svc.cluster.local".to_string()),
            port: Some(5432),
            database: Some("analytics".to_string()),
            username: Some("postgres".to_string()),
            password: Some("${DEFNEX_DB_PG_ANALYTICS_PASSWORD}".to_string()),
            ..Default::default()
        },
    );

    let jobs = vec![JobDefinition {
        job_id: "orders-sync".to_string(),
        enabled: true,
        source_db_id: "oracle-prod".to_string(),
        target_db_id: "pg-analytics".to_string(),
        checkpoint_path: PathBuf::from("/var/lib/defnex/orders-sync-cp.json"),
        engine: EngineConfig::default(),
        mappings: vec![TableMappingConfig {
            source_namespace: Some("APP".to_string()),
            source_name: "ORDERS".to_string(),
            target_namespace: Some("public".to_string()),
            target_name: "orders".to_string(),
            key_columns: vec!["ID".to_string()],
            ..Default::default()
        }],
        source_options: JobSourceOptions {
            schemas: vec!["APP".to_string()],
            tables: vec!["ORDERS".to_string()],
            ..Default::default()
        },
        target_options: JobTargetOptions {
            default_schema: Some("public".to_string()),
            auto_create_target: true,
            ..Default::default()
        },
    }];

    WorkspaceConfig { databases, jobs }
}

fn load_workspace_for_edit(config_path: &Path, secrets_path: &Path) -> Result<WorkspaceConfig> {
    if !config_path.try_exists()? {
        if crate::settings::sibling(config_path, ".defnex.bak").try_exists()? {
            return Err(ReplicatorError::config(
                "workspace missing, inspect the .defnex.bak copy before continuing",
            ));
        }
        return Ok(default_workspace_config());
    }
    let mut ws = read_workspace(config_path)?;
    let secrets = load_secrets_map(secrets_path)?;
    let _ = ws.resolve_secrets_with(&|k| lookup_secret(&secrets, k));
    Ok(ws)
}

fn read_workspace(config_path: &Path) -> Result<WorkspaceConfig> {
    let content = std::fs::read_to_string(config_path).map_err(|e| {
        ReplicatorError::config(format!(
            "failed to read workspace '{}': {e}",
            config_path.display()
        ))
    })?;
    WorkspaceConfig::from_toml_str_unresolved(&content)
}

fn load_resolved_workspace(config_path: &Path, secrets_path: &Path) -> Result<WorkspaceConfig> {
    let secrets = load_secrets_map(secrets_path)?;
    WorkspaceConfig::from_toml_file_with_lookup(config_path, &|k| lookup_secret(&secrets, k))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogRequest {
    database_id: String,
    schema: Option<String>,
    table: Option<String>,
}

// Resolve only the selected saved connection so unrelated missing secrets cannot block discovery.
pub(crate) async fn saved_database(
    metadata: Option<&MetadataConfig>,
    config: &Path,
    secrets: &Path,
    id: &str,
) -> std::result::Result<DatabaseDefinition, (StatusCode, &'static str)> {
    let missing = (StatusCode::NOT_FOUND, "Save the connection first.");
    if let Some(db) = metadata {
        let mut ws = db
            .workspace()
            .await
            .map_err(|_| {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Cannot read central workspace.",
                )
            })?
            .raw;
        ws.databases.retain(|key, _| key == id);
        ws.jobs.clear();
        crate::settings::resolve_central(&mut ws, secrets)
            .await
            .map_err(|_| {
                (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "Check the saved credentials.",
                )
            })?;
        return ws.databases.remove(id).ok_or(missing);
    }
    if !config.exists() {
        return Err(missing);
    }
    let mut ws = read_workspace(config).map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Cannot read saved connections.",
        )
    })?;
    ws.databases.retain(|key, _| key == id);
    let secrets = load_secrets_map(secrets).map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Cannot read saved secrets.",
        )
    })?;
    ws.resolve_secrets_with(&|k| lookup_secret(&secrets, k))
        .map_err(|_| {
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                "Check the saved credentials.",
            )
        })?;
    ws.databases.remove(id).ok_or(missing)
}

async fn selected_database(
    state: &UiState,
    id: &str,
) -> std::result::Result<DatabaseDefinition, Response> {
    let _guard = state.config_lock.read().await;
    saved_database(
        state.metadata.as_ref(),
        &state.config_path,
        &state.secrets_path,
        id,
    )
    .await
    .map_err(|(status, msg)| api_error(status, msg))
}

fn llm_providers(config: &Path) -> Result<BTreeMap<String, Provider>> {
    let path = config.with_file_name("llms.toml");
    let raw = crate::settings::read_optional(&path)?.unwrap_or_default();
    let mut profiles: BTreeMap<String, Provider> = toml::from_str(&raw)
        .map_err(|_| ReplicatorError::config("Invalid llms.toml. Check the provider settings."))?;
    for (name, protocol, base_url) in [
        ("ollama", Protocol::Ollama, "http://127.0.0.1:11434"),
        ("vllm", Protocol::Vllm, "http://127.0.0.1:8000/v1"),
    ] {
        profiles.entry(name.into()).or_insert_with(|| Provider {
            protocol,
            base_url: base_url.into(),
            model: None,
            api_key_env: None,
            api_key: None,
        });
    }
    Ok(profiles)
}

async fn llm_providers_handler(State(state): State<Arc<UiState>>) -> Response {
    match llm_providers(&state.config_path) {
        Ok(list) => ([(header::CACHE_CONTROL, "no-store")], Json(list)).into_response(),
        Err(_) => api_error(StatusCode::BAD_REQUEST, "Cannot load llms.toml."),
    }
}

pub(crate) fn selected_llm(
    config: &Path,
    secrets: &Path,
    input: &mut SyntheticRequest,
) -> Result<Option<Provider>> {
    if input.model.is_some() && input.llm.is_none() {
        input.llm = Some("ollama".into());
    }
    let Some(id) = input.llm.as_ref() else {
        return Ok(None);
    };
    resolved_provider(config, secrets, id).map(Some)
}

fn resolved_provider(config: &Path, secrets: &Path, id: &str) -> Result<Provider> {
    let mut provider = llm_providers(config)?
        .remove(id)
        .ok_or_else(|| ReplicatorError::config("Unknown LLM profile."))?;
    if let Some(key) = &provider.api_key_env {
        let map = load_secrets_map(secrets)
            .map_err(|_| ReplicatorError::config("Cannot read LLM credentials."))?;
        provider.api_key = Some(
            lookup_secret(&map, key)
                .filter(|k| !k.trim().is_empty())
                .ok_or_else(|| {
                    ReplicatorError::config("Missing API key for the selected LLM profile.")
                })?,
        );
    }
    Ok(provider)
}

fn synthetic_allowed(
    audit: &AuditContext,
    permissions: &Permissions,
    input: &SyntheticRequest,
) -> bool {
    audit.target("database_id", &input.database_id);
    audit.target("schema", &input.schema);
    audit.target("table", &input.table);
    let mut allowed = true;
    if let Some(output) = &input.output_schema {
        audit.target("output_schema", output);
        audit.require(Permission::SyntheticWrite);
        allowed &= permissions.allows(Permission::SyntheticWrite);
    }
    if input.llm.is_some() || input.model.is_some() {
        audit.target("profile", input.llm.as_deref().unwrap_or("ollama"));
        audit.require(Permission::ProviderRead);
        allowed &= permissions.allows(Permission::ProviderRead);
    }
    allowed
}

async fn synthetic_handler(
    State(state): State<Arc<UiState>>,
    axum::Extension(permissions): axum::Extension<Permissions>,
    axum::Extension(audit): axum::Extension<AuditContext>,
    headers: axum::http::HeaderMap,
    Json(mut input): Json<SyntheticRequest>,
) -> Response {
    if !synthetic_allowed(&audit, &permissions, &input) {
        return api_error(StatusCode::FORBIDDEN, "insufficient permissions");
    }
    let db = match selected_database(&state, &input.database_id).await {
        Ok(db) => db,
        Err(response) => return response,
    };
    let provider = match selected_llm(&state.config_path, &state.secrets_path, &mut input) {
        Ok(provider) => provider,
        Err(e) => return api_error(StatusCode::BAD_REQUEST, e.message),
    };
    match replicator_connectors::synthetic::run(&db, input, provider.as_ref()).await {
        Ok(dataset) => dataset_response(dataset, headers),
        Err(e) => api_error(StatusCode::UNPROCESSABLE_ENTITY, e.message),
    }
}
fn dataset_response(
    dataset: replicator_connectors::synthetic::Dataset,
    headers: axum::http::HeaderMap,
) -> Response {
    use tokio::io::AsyncReadExt;
    // The console reads only the first JSON line. Standard API clients
    // and CLI callers receive a single ordinary JSON document.
    let framed = headers
        .get(header::ACCEPT)
        .is_some_and(|v| v == "application/x-ndjson");
    let mut prefix = Vec::new();
    if framed {
        let Ok(mut bytes) = dataset.preview() else {
            return api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Cannot serialize preview.",
            );
        };
        bytes.push(b'\n');
        prefix = bytes;
    }
    let Ok(stream) = dataset.into_json() else {
        return api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Cannot serialize dataset.",
        );
    };
    let len = prefix.len();
    let body = axum::body::Body::from_stream(tokio_util::io::ReaderStream::new(
        std::io::Cursor::new(prefix).chain(stream),
    ));
    let mime = if framed {
        "application/x-ndjson"
    } else {
        "application/json"
    };
    let mut response = (
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::CONTENT_TYPE, mime),
        ],
        body,
    )
        .into_response();
    if framed {
        response.headers_mut().insert("x-preview-bytes", len.into());
    }
    response
}

async fn catalog_handler(
    State(state): State<Arc<UiState>>,
    axum::Extension(audit): axum::Extension<AuditContext>,
    Json(input): Json<CatalogRequest>,
) -> Response {
    audit.target("database_id", &input.database_id);
    if let Some(schema) = &input.schema {
        audit.target("schema", schema);
    }
    if let Some(table) = &input.table {
        audit.target("table", table);
    }
    if input.table.is_some() && input.schema.is_none() {
        return api_error(StatusCode::BAD_REQUEST, "Choose a schema first.");
    }
    let db = match selected_database(&state, &input.database_id).await {
        Ok(db) => db,
        Err(response) => return response,
    };
    if !matches!(
        db.engine,
        EngineKind::Postgres | EngineKind::Oracle | EngineKind::Mssql | EngineKind::MongoDb
    ) {
        return api_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Enter names manually for this connection.",
        );
    }
    let lookup = replicator_connectors::catalog::browse(
        &db,
        input.schema.as_deref(),
        input.table.as_deref(),
    );
    match tokio::time::timeout(std::time::Duration::from_secs(12), lookup).await {
        Ok(Ok(items)) => (
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({"items":items})),
        )
            .into_response(),
        Ok(Err(_)) => api_error(
            StatusCode::BAD_GATEWAY,
            "Catalog unavailable. Check the connection and metadata permissions.",
        ),
        Err(_) => api_error(StatusCode::GATEWAY_TIMEOUT, "Catalog request timed out."),
    }
}

async fn get_workspace_handler(
    State(state): State<Arc<UiState>>,
    axum::Extension(scope): axum::Extension<crate::access::scopes::Visibility>,
    axum::Extension(permissions): axum::Extension<Permissions>,
    axum::Extension(audit): axum::Extension<AuditContext>,
) -> Response {
    let _guard = state.config_lock.read().await;
    match state.workspace().await {
        Ok((mut ws, version)) => {
            scope.filter(&mut ws);
            let saved = version.map_or_else(|| state.config_path.exists(), |v| v > 0);
            audit.workspace_read(&ws);
            if !permissions.allows(Permission::WorkspaceSave) {
                if permissions.allows(Permission::WorkspaceValidate) {
                    audit.require(Permission::WorkspaceValidate);
                    audit.target("view", "masked configuration");
                    return Json(
                        json!({"workspace":state.masked(&ws),"saved":saved,"version":version}),
                    )
                    .into_response();
                }
                audit.target("view", "summary");
                let databases: std::collections::BTreeMap<_, _> = ws
                    .databases
                    .iter()
                    .map(|(id, db)| (id, json!({"engine":db.engine})))
                    .collect();
                let jobs:Vec<_>=ws.jobs.iter().map(|job|{
                    let mappings:Vec<_>=job.mappings.iter().map(|m|json!({
                        "source_namespace":m.source_namespace,"source_name":m.source_name,
                        "target_namespace":m.target_namespace,"target_name":m.target_name
                    })).collect();
                    json!({"job_id":job.job_id,"source_db_id":job.source_db_id,"target_db_id":job.target_db_id,"mappings":mappings})
                }).collect();
                return Json(json!({"workspace":{"databases":databases,"jobs":jobs},"saved":saved,"version":version})).into_response();
            }
            audit.require(Permission::WorkspaceSave);
            audit.target("view", "masked configuration and secret names");
            let Ok(secrets) = load_secrets_map(&state.secrets_path) else {
                return api_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Cannot read saved secrets.",
                );
            };
            let secret_keys: Vec<String> = secrets.keys().cloned().collect();
            Json(json!({
                "workspace": state.masked(&ws),
                "saved": saved,
                "version": version,
                "config_path": if version.is_some() { "PostgreSQL".to_string() } else { state.config_path.display().to_string() },
                "secrets_path": state.secrets_path,
                "secret_keys": secret_keys,
            }))
            .into_response()
        }
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn put_workspace_handler(
    State(state): State<Arc<UiState>>,
    axum::Extension(audit): axum::Extension<AuditContext>,
    headers: HeaderMap,
    Json(mut incoming): Json<WorkspaceConfig>,
) -> Response {
    if state.metadata.is_some() {
        return publish_workspace(state, audit, headers, Change::Save(incoming)).await;
    }
    let _guard = state.config_lock.write().await;
    let first_save = !state.config_path.exists();

    let existing = match load_workspace_for_edit(&state.config_path, &state.secrets_path) {
        Ok(ws) => ws,
        Err(err) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    };
    {
        incoming.merge_masked_secrets(&existing);
        let workers = state.workers.lock().await;
        for (id, worker) in workers.iter().filter(|(_, w)| w.cancel.is_some()) {
            let config = |ws: &WorkspaceConfig| {
                serde_json::to_value(ws.build_pipeline_config(id).ok()?).ok()
            };
            let before = config(&existing);
            if before.is_none() || before != config(&incoming) {
                return api_error(
                    StatusCode::CONFLICT,
                    format!(
                        "Stop '{}' before changing its configuration",
                        worker.status.job_id
                    ),
                );
            }
        }
    }

    if let Err(e) = incoming.validate() {
        return api_error(StatusCode::BAD_REQUEST, e.to_string());
    }

    if let Err(e) = crate::settings::save_workspace(
        &state.config_path,
        &state.secrets_path,
        &incoming,
        &existing,
    ) {
        return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }

    if first_save {
        audit.saved(&WorkspaceConfig::default(), &incoming);
    } else {
        audit.saved(&existing, &incoming);
    }
    state
        .workers
        .lock()
        .await
        .retain(|id, _| incoming.jobs.iter().any(|j| &j.job_id == id));
    Json(json!({
        "saved": true,
        "workspace": incoming.masked(),
    }))
    .into_response()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Restore {
    version: i64,
}

fn pending_response(pending: Pending, audit: &AuditContext) -> Response {
    audit.target("approval_requested", &pending.id);
    (
        StatusCode::ACCEPTED,
        Json(json!({"pending_approval":pending})),
    )
        .into_response()
}

fn approval_id<'a>(headers: &'a HeaderMap, audit: &AuditContext) -> Option<&'a str> {
    let id = headers.get("x-defnex-approval")?.to_str().unwrap_or("");
    audit.target("approval_id", id);
    Some(id)
}

async fn rollback_handler(
    State(state): State<Arc<UiState>>,
    axum::Extension(audit): axum::Extension<AuditContext>,
    headers: HeaderMap,
    Json(input): Json<Restore>,
) -> Response {
    audit.target("rollback_from", &input.version.to_string());
    publish_workspace(state, audit, headers, Change::Rollback(input.version)).await
}

async fn publish_workspace(
    state: Arc<UiState>,
    audit: AuditContext,
    headers: HeaderMap,
    change: Change,
) -> Response {
    let Some(db) = &state.metadata else {
        return central_required();
    };
    let Some(expected) = headers
        .get(header::IF_MATCH)
        .and_then(|s| s.to_str().ok())
        .and_then(|s| s.strip_prefix('"')?.strip_suffix('"'))
        .and_then(|v| v.parse::<i64>().ok())
        .filter(|v| *v >= 0)
    else {
        return api_error(
            StatusCode::PRECONDITION_REQUIRED,
            "Reload the workspace and send its version in If-Match.",
        );
    };
    let _guard = state.config_lock.write().await;
    let current = match db.workspace().await {
        Ok(snapshot) => snapshot,
        Err(e) => return api_error(StatusCode::SERVICE_UNAVAILABLE, e.to_string()),
    };
    let saved = match db
        .publish_reviewed(
            expected,
            change,
            &state.secrets_path,
            &audit.actor(),
            approval_id(&headers, &audit),
        )
        .await
    {
        Ok(Decision::Pending(pending)) => return pending_response(pending, &audit),
        Ok(Decision::Applied(snapshot)) => snapshot,
        Err(e) => {
            let code = match e.kind() {
                replicator_core::ErrorKind::Checkpoint => StatusCode::CONFLICT,
                replicator_core::ErrorKind::Config => StatusCode::BAD_REQUEST,
                _ => StatusCode::SERVICE_UNAVAILABLE,
            };
            return api_error(code, e.to_string());
        }
    };
    audit.target("version", &saved.version.to_string());
    audit.saved(&current.raw, &saved.raw);
    state
        .workers
        .lock()
        .await
        .retain(|id, _| saved.raw.jobs.iter().any(|job| &job.job_id == id));
    Json(json!({"saved":true,"version":saved.version,"workspace":state.masked(&saved.raw)}))
        .into_response()
}

async fn validate_workspace_handler(
    State(state): State<Arc<UiState>>,
    Json(mut incoming): Json<WorkspaceConfig>,
) -> Response {
    let _guard = state.config_lock.read().await;
    let existing = match state.definitions().await {
        Ok(ws) => ws,
        Err(e) => return api_error(StatusCode::SERVICE_UNAVAILABLE, e.to_string()),
    };
    if state.metadata.is_some() {
        if let Err(e) = crate::settings::merge_central(&mut incoming, &existing) {
            return api_error(StatusCode::BAD_REQUEST, e.to_string());
        }
    } else {
        incoming.merge_masked_secrets(&existing);
    }
    if let Err(e) = incoming.validate() {
        return api_error(StatusCode::BAD_REQUEST, e.to_string());
    }

    let job_summaries: Vec<serde_json::Value> = incoming
        .jobs
        .iter()
        .filter_map(|j| {
            incoming.build_pipeline_config(&j.job_id).ok().map(|p| {
                let dir = MappingDirection::from_engines(p.source_engine(), p.target_engine());
                json!({
                    "job_id": j.job_id,
                    "source": p.source_engine().to_string(),
                    "target": p.target_engine().to_string(),
                    "direction": dir,
                    "tables": p.mappings.len(),
                })
            })
        })
        .collect();

    Json(json!({
        "valid": true,
        "databases": incoming.databases.len(),
        "jobs": job_summaries,
    }))
    .into_response()
}

async fn status_handler(
    State(state): State<Arc<UiState>>,
    axum::Extension(scope): axum::Extension<crate::access::scopes::Visibility>,
) -> Response {
    let _guard = state.config_lock.read().await;
    let mut ws = match state.definitions().await {
        Ok(ws) => ws,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    scope.filter(&mut ws);
    let mut statuses = if let Some(cfg) = &state.metadata {
        let ids: Vec<_> = ws.jobs.iter().map(|job| job.job_id.clone()).collect();
        match cfg.statuses(&ids).await {
            Ok(data) => data,
            Err(e) => return api_error(StatusCode::SERVICE_UNAVAILABLE, e.to_string()),
        }
    } else {
        HashMap::new()
    };
    let workers = state.workers.lock().await;
    let jobs: Vec<_> = ws
        .jobs
        .iter()
        .map(|job| {
            let worker = workers.get(&job.job_id);
            if let Some(w) = worker.filter(|w| {
                w.cancel.is_some()
                    || statuses
                        .get(&job.job_id)
                        .is_some_and(|s| s.run_id == w.status.run_id)
            }) {
                return w.snapshot();
            }
            statuses
                .remove(&job.job_id)
                .or_else(|| worker.map(Worker::snapshot))
                .unwrap_or_else(|| JobRuntimeStatus::idle(&job.job_id))
        })
        .collect();
    Json(json!({ "jobs": jobs, "metadata": if state.metadata.is_some() { "postgres" } else { "file" } })).into_response()
}

async fn job_checkpoint_inspect_handler(
    State(state): State<Arc<UiState>>,
    AxumPath(job_id): AxumPath<String>,
) -> Response {
    let ws = match state.definitions().await {
        Ok(w) => w,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let Some(job) = ws.jobs.iter().find(|j| j.job_id == job_id) else {
        return api_error(StatusCode::NOT_FOUND, format!("unknown job '{job_id}'"));
    };
    if let Some(cfg) = &state.metadata {
        return match cfg.inspect(&job_id).await {
            Ok(rec) => Json(
                json!({ "found": rec.is_some(), "checkpoint": rec, "path": "DefneX PostgreSQL" }),
            )
            .into_response(),
            Err(e) => api_error(StatusCode::SERVICE_UNAVAILABLE, e.to_string()),
        };
    }
    let store = FileCheckpointStore::new(&job.checkpoint_path);
    match store.load().await {
        Ok(Some(rec)) => Json(json!({ "found": true, "checkpoint": rec })).into_response(),
        Ok(None) => Json(json!({ "found": false, "path": job.checkpoint_path })).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn job_checkpoint_reset_handler(
    State(state): State<Arc<UiState>>,
    AxumPath(job_id): AxumPath<String>,
    axum::Extension(audit): axum::Extension<AuditContext>,
    headers: HeaderMap,
) -> Response {
    let _guard = state.config_lock.write().await;
    if state
        .workers
        .lock()
        .await
        .get(&job_id)
        .is_some_and(|w| w.cancel.is_some())
    {
        return api_error(
            StatusCode::CONFLICT,
            "Stop the pipeline before resetting its checkpoint",
        );
    }
    let ws = match state.definitions().await {
        Ok(w) => w,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let Some(job) = ws.jobs.iter().find(|j| j.job_id == job_id) else {
        return api_error(StatusCode::NOT_FOUND, format!("unknown job '{job_id}'"));
    };
    if let Some(cfg) = &state.metadata {
        return match cfg
            .reset_reviewed(&job_id, &audit.actor(), approval_id(&headers, &audit))
            .await
        {
            Ok(Decision::Pending(pending)) => pending_response(pending, &audit),
            Ok(Decision::Applied(())) => {
                Json(json!({ "reset": true, "path": "DefneX PostgreSQL" })).into_response()
            }
            Err(e) => api_error(StatusCode::CONFLICT, e.to_string()),
        };
    }
    let store = FileCheckpointStore::new(&job.checkpoint_path);
    match store.load().await {
        Ok(Some(record)) if record.pipeline_id != job_id => {
            return api_error(
                StatusCode::CONFLICT,
                "Checkpoint belongs to a different pipeline",
            );
        }
        Err(err) => return api_error(StatusCode::CONFLICT, err.to_string()),
        _ => {}
    }
    match store.reset().await {
        Ok(()) => Json(json!({ "reset": true, "path": job.checkpoint_path })).into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn job_start_handler(
    State(state): State<Arc<UiState>>,
    AxumPath(job_id): AxumPath<String>,
) -> Response {
    match spawn_job(Arc::clone(&state), &job_id).await {
        Ok(()) => Json(json!({ "started": true, "job_id": job_id })).into_response(),
        Err(e) if e.kind() == replicator_core::ErrorKind::Checkpoint => {
            api_error(StatusCode::CONFLICT, e.to_string())
        }
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StopRun {
    run_id: i64,
}

async fn job_stop_handler(
    State(state): State<Arc<UiState>>,
    AxumPath(job_id): AxumPath<String>,
    axum::Extension(audit): axum::Extension<AuditContext>,
    body: axum::body::Bytes,
) -> Response {
    if !body.is_empty() {
        let Ok(StopRun { run_id }) = serde_json::from_slice::<StopRun>(&body) else {
            return api_error(StatusCode::BAD_REQUEST, "Expected a run_id.");
        };
        let Some(db) = &state.metadata else {
            return central_required();
        };
        audit.target("run_id", &run_id.to_string());
        return match db.stop_run(&job_id, run_id).await {
            Ok(()) => {
                Json(json!({"stopping":true,"job_id":job_id,"run_id":run_id})).into_response()
            }
            Err(e) => api_error(StatusCode::CONFLICT, e.to_string()),
        };
    }
    let mut workers = state.workers.lock().await;
    if let Some(worker) = workers.get_mut(&job_id).filter(|w| w.cancel.is_some()) {
        worker.status.state = "stopping".into();
        if let Some(token) = &worker.cancel {
            token.cancel();
        }
        Json(json!({ "stopping": true, "job_id": job_id })).into_response()
    } else {
        api_error(
            StatusCode::CONFLICT,
            format!("job '{job_id}' is not currently running"),
        )
    }
}

async fn export_k8s_handler(State(state): State<Arc<UiState>>) -> Response {
    let _guard = state.config_lock.read().await;
    let ws = match state.definitions().await {
        Ok(w) => w,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    match ws.render_k8s_multi_pod_manifests(
        &state.k8s_namespace,
        &state.k8s_image,
        state.metrics_port,
    ) {
        Ok(yaml) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/yaml; charset=utf-8")],
            yaml,
        )
            .into_response(),
        Err(e) => api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn spawn_job(state: Arc<UiState>, job_id: &str) -> Result<()> {
    launch_job(state, job_id, None).await
}

async fn launch_job(
    state: Arc<UiState>,
    job_id: &str,
    scheduled_version: Option<i64>,
) -> Result<()> {
    let guard = state.config_lock.read().await;
    if state
        .workers
        .lock()
        .await
        .get(job_id)
        .is_some_and(|w| w.cancel.is_some())
    {
        return Err(ReplicatorError::config(format!(
            "job '{job_id}' is already running"
        )));
    }

    let (cfg, managed) = if let Some(db) = &state.metadata {
        let snapshot = db.workspace().await?;
        if scheduled_version.is_some_and(|v| v != snapshot.version) {
            return Err(ReplicatorError::config("schedule workspace changed"));
        }
        (
            snapshot.pipeline(job_id, &state.secrets_path).await?,
            Some(snapshot),
        )
    } else {
        let ws = load_resolved_workspace(&state.config_path, &state.secrets_path)?;
        (ws.build_pipeline_config(job_id)?, None)
    };

    let mapper = Arc::new(SchemaMapper::new(
        cfg.source_engine(),
        cfg.target_engine(),
        cfg.mappings.clone(),
    ));
    let version = managed.as_ref().map(|s| s.version);

    let job_metrics = state.metrics.register(
        cfg.pipeline_id.clone(),
        cfg.source_engine().to_string(),
        cfg.target_engine().to_string(),
    );

    let rotation =
        crate::rotation::Plan::new(managed.as_ref(), &cfg, &state.secrets_path, &job_metrics)?;
    let mut source = rotation.source(&cfg.source, Arc::clone(&mapper))?;
    let run = Run::start(state.metadata.as_ref(), &cfg, job_metrics.clone(), version).await?;
    run.bind_rotation(&rotation);
    let runner = PipelineRunner::new(
        cfg.engine.clone(),
        cfg.pipeline_id.clone(),
        mapper,
        run.store.clone(),
    )
    .with_metrics(job_metrics.clone());

    let cancel = CancellationToken::new();
    let mut workers = state.workers.lock().await;
    if workers.get(job_id).is_some_and(|w| w.cancel.is_some()) {
        return Err(ReplicatorError::config(format!(
            "job '{job_id}' is already running"
        )));
    }
    let mut worker = Worker::new(job_id, cancel.clone(), job_metrics);
    worker.status.run_id = run.id();
    workers.insert(job_id.to_string(), worker);
    drop(workers);
    drop(guard);

    let target_auto = match &cfg.target {
        TargetConfig::Postgres(c) => c.auto_create_target,
        TargetConfig::MongoDb(c) => c.auto_create_target,
        TargetConfig::Mssql(c) => c.auto_create_target,
        TargetConfig::Oracle(c) => c.auto_create_target,
        TargetConfig::Iceberg(c) => c.auto_create_target,
        TargetConfig::Couchbase(_) | TargetConfig::S3(_) | TargetConfig::Kafka(_) => false,
    };
    let options = PipelineRunOptions {
        max_batches: None,
        ensure_target_schema: target_auto,
        mappings_for_schema: cfg.mappings.clone(),
    };

    let job_id_owned = job_id.to_string();
    tokio::spawn(async move {
        let result = run.supervise(cancel.clone(), async {
            let target = tokio::select! {
                _ = cancel.cancelled() => return Err(ReplicatorError::cancelled("startup cancelled")),
                target = rotation.target(&cfg.target) => target?,
            };
            if let Some(worker) = state.workers.lock().await.get_mut(&job_id_owned) {
                if !cancel.is_cancelled() { worker.status.state = "running".into(); }
            }
            runner.run(source.as_mut(), target.as_ref(), cancel, options).await
        }).await;
        let mut workers = state.workers.lock().await;
        let Some(worker) = workers.get_mut(&job_id_owned) else {
            return;
        };
        worker.cancel = None;
        let entry = &mut worker.status;
        match result {
            Err(err) if err.is_cancelled() => entry.state = "stopped".into(),
            Ok(stats) => {
                entry.state = "stopped".to_string();
                entry.batches_committed = stats.batches_committed;
                entry.events_applied = stats.events_applied;
                entry.last_position = stats.last_position;
                entry.last_error = None;
            }
            Err(err) => {
                entry.state = "error".to_string();
                entry.last_error = Some(err.to_string());
            }
        }
    });

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use axum::body::to_bytes;
    use replicator_core::MASKED_SECRET;

    use super::*;

    fn temp_dir(prefix: &str) -> PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(1);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("defnex_ui_{prefix}_{}_{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn external_llm_profiles_are_server_managed_and_credentials_are_private() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("custom.toml");
        let env = dir.path().join("secrets.env");
        let mut input: SyntheticRequest = serde_json::from_value(json!({
            "database_id":"pg","schema":"public","table":"orders","rows":50_001,"seed":42
        }))
        .unwrap();
        assert!(selected_llm(&ws, &env, &mut input).unwrap().is_none());
        input.llm = Some("inference".into());
        assert!(selected_llm(&ws, &env, &mut input).is_err());
        std::fs::write(
            dir.path().join("llms.toml"),
            r#"
            [inference]
            protocol="vllm"
            base_url="https://internal.example/v1"
            api_key_env="DEFNEX_TEST_INFERENCE_SECRET"
            model="example/model"
        "#,
        )
        .unwrap();
        assert!(selected_llm(&ws, &env, &mut input).is_err());
        std::fs::write(&env, "DEFNEX_TEST_INFERENCE_SECRET=example-key\n").unwrap();
        let profile = selected_llm(&ws, &env, &mut input).unwrap().unwrap();
        assert_eq!(profile.api_key.as_deref(), Some("example-key"));
        assert_eq!(
            serde_json::to_value(profile).unwrap(),
            json!({"protocol":"vllm","model":"example/model"})
        );
        input.llm = None;
        input.model = Some("test-model".into());
        let default = selected_llm(&ws, &env, &mut input).unwrap().unwrap();
        assert!(default.protocol == Protocol::Ollama);
    }

    #[tokio::test]
    async fn catalog_uses_only_the_selected_saved_connection() {
        assert!(serde_json::from_value::<CatalogRequest>(json!({
            "database_id": "pg-analytics", "password": "override"
        }))
        .is_err());
        let dir = temp_dir("catalog");
        let state = Arc::new(UiState::new(
            dir.join("ws.toml"),
            dir.join("s.env"),
            "test".into(),
            "test".into(),
            9090,
        ));
        let mut ws = default_workspace_config();
        ws.databases.get_mut("oracle-prod").unwrap().password =
            Some("${DEFNEX_MISSING_CATALOG_TEST_PASSWORD}".into());
        std::fs::write(&state.config_path, toml::to_string(&ws).unwrap()).unwrap();
        let request = |id: &str, table| {
            catalog_handler(
                State(state.clone()),
                axum::Extension(AuditContext::default()),
                Json(CatalogRequest {
                    database_id: id.to_owned(),
                    schema: None,
                    table,
                }),
            )
        };
        assert_eq!(
            request("missing", None).await.status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            request("oracle-prod", Some("ORDERS".into())).await.status(),
            StatusCode::BAD_REQUEST
        );
        let response = request("oracle-prod", None).await;
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert!(!String::from_utf8_lossy(&body).contains("DEFNEX_MISSING"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn console_router_registers_all_routes_at_startup() {
        // Axum validates route syntax when the router is constructed.
        let state = UiState::new(
            "workspace.toml".into(),
            "test.env".into(),
            "test".into(),
            "test".into(),
            9090,
        );
        let _router = build_router(Arc::new(state));
    }

    #[tokio::test]
    async fn readiness_reports_unavailable_until_a_worker_is_up() {
        let registry = MetricsRegistry::new();
        let pipeline = registry.register("orders", "postgres", "postgres");
        assert_eq!(
            readiness(registry.any_up()).status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        pipeline.set_up(true);
        assert_eq!(readiness(registry.any_up()).status(), StatusCode::OK);
        pipeline.set_up(false);
        assert_eq!(
            readiness(registry.any_up()).status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[tokio::test]
    async fn worker_status_is_live_and_stop_keeps_ownership_until_exit() {
        let dir = temp_dir("live");
        let state = Arc::new(UiState::new(
            dir.join("ws.toml"),
            dir.join("s.env"),
            "test".into(),
            "test".into(),
            9090,
        ));
        let id = "orders-sync";
        let metrics = state.metrics.register(id, "oracle", "postgres");
        metrics.record_batch_success(20, 20, 0, std::time::Duration::from_millis(1));
        let token = CancellationToken::new();
        state
            .workers
            .lock()
            .await
            .insert(id.into(), Worker::new(id, token.clone(), metrics.clone()));
        metrics.record_batch_success(5, 5, 0, std::time::Duration::from_millis(7));
        metrics.record_batch_error();
        metrics.record_dlq(2);
        let resp = status_handler(State(state.clone()), axum::Extension(Default::default())).await;
        let data: serde_json::Value =
            serde_json::from_slice(&to_bytes(resp.into_body(), 4096).await.unwrap()).unwrap();
        let job = &data["jobs"][0];
        assert_eq!(job["events_applied"], 5);
        assert_eq!(job["batches_committed"], 1);
        assert_eq!(job["last_batch_ms"], 7.0);
        assert_eq!(job["dlq_records"], 2);
        assert_eq!(job["batch_errors"], 1);
        assert_eq!(
            job_stop_handler(
                State(state.clone()),
                AxumPath(id.into()),
                axum::Extension(AuditContext::default()),
                axum::body::Bytes::new()
            )
            .await
            .status(),
            StatusCode::OK
        );
        assert!(token.is_cancelled());
        assert_eq!(state.workers.lock().await[id].status.state, "stopping");
        assert!(spawn_job(state.clone(), id)
            .await
            .unwrap_err()
            .message
            .contains("already running"));
        assert_eq!(
            job_checkpoint_reset_handler(
                State(state.clone()),
                AxumPath(id.into()),
                axum::Extension(AuditContext::default()),
                HeaderMap::new()
            )
            .await
            .status(),
            StatusCode::CONFLICT
        );
        let mut ws = default_workspace_config();
        ws.jobs.clear();
        assert_eq!(
            put_workspace_handler(
                State(state),
                axum::Extension(AuditContext::default()),
                HeaderMap::new(),
                Json(ws)
            )
            .await
            .status(),
            StatusCode::CONFLICT
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn ui_workspace_supports_n_databases_n_jobs_secrets_k8s_and_metrics() {
        let dir = temp_dir("multi");
        let cfg_path = dir.join("defnex.toml");
        let sec_path = dir.join("secrets.env");
        let state = Arc::new(UiState::new(
            cfg_path.clone(),
            sec_path.clone(),
            "defnex".to_string(),
            crate::DEFAULT_K8S_IMAGE.to_string(),
            9090,
        ));

        let mut ws = default_workspace_config();
        ws.databases.get_mut("oracle-prod").unwrap().password = Some("ora-pw-123".to_string());
        ws.databases.get_mut("pg-analytics").unwrap().password = Some("pg-pw-456".to_string());
        ws.databases.insert(
            "mongo-archive".to_string(),
            DatabaseDefinition {
                engine: EngineKind::MongoDb,
                database: Some("archive".to_string()),
                uri: Some("mongodb://app:mongo-pw-789@mongo:27017".to_string()),
                ..Default::default()
            },
        );
        ws.jobs.push(JobDefinition {
            job_id: "pg-to-mongo".to_string(),
            enabled: true,
            source_db_id: "pg-analytics".to_string(),
            target_db_id: "mongo-archive".to_string(),
            checkpoint_path: dir.join("pg-to-mongo.json"),
            engine: EngineConfig::default(),
            mappings: vec![TableMappingConfig {
                source_namespace: Some("public".to_string()),
                source_name: "customers".to_string(),
                target_namespace: Some("archive".to_string()),
                target_name: "customers".to_string(),
                key_columns: vec!["id".to_string()],
                ..Default::default()
            }],
            source_options: JobSourceOptions {
                slot_name: Some("slot_pg_mongo".to_string()),
                publication_name: Some("pub_pg_mongo".to_string()),
                ..Default::default()
            },
            target_options: JobTargetOptions::default(),
        });

        let resp = put_workspace_handler(
            State(Arc::clone(&state)),
            axum::Extension(AuditContext::default()),
            HeaderMap::new(),
            Json(ws),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        // Config file must NOT contain plaintext passwords/URIs
        let toml_disk = std::fs::read_to_string(&cfg_path).unwrap();
        assert!(!toml_disk.contains("ora-pw-123"));
        assert!(!toml_disk.contains("pg-pw-456"));
        assert!(!toml_disk.contains("mongo-pw-789"));

        // Secrets file must contain all 3 secrets
        let sec_disk = std::fs::read_to_string(&sec_path).unwrap();
        assert!(sec_disk.contains("DEFNEX_DB_ORACLE_PROD_PASSWORD=\"ora-pw-123\""));
        assert!(sec_disk.contains("DEFNEX_DB_PG_ANALYTICS_PASSWORD=\"pg-pw-456\""));
        assert!(sec_disk
            .contains("DEFNEX_DB_MONGO_ARCHIVE_URI=\"mongodb://app:mongo-pw-789@mongo:27017\""));

        // GET /api/workspace masks passwords
        let get_resp = get_workspace_handler(
            State(Arc::clone(&state)),
            axum::Extension(Default::default()),
            axum::Extension(Permissions::for_role(crate::access::Role::Admin)),
            axum::Extension(AuditContext::default()),
        )
        .await;
        let bytes = to_bytes(get_resp.into_body(), 1024 * 1024).await.unwrap();
        let json_val: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            json_val["workspace"]["databases"]["oracle-prod"]["password"],
            MASKED_SECRET
        );

        // GET /api/export/k8s emits 1 shared Secret + 2 independent Deployments (1 per job)
        let k8s_resp = export_k8s_handler(State(Arc::clone(&state))).await;
        let k8s_bytes = to_bytes(k8s_resp.into_body(), 1024 * 1024).await.unwrap();
        let yaml = String::from_utf8(k8s_bytes.to_vec()).unwrap();
        assert!(yaml.contains("name: defnex-db-secrets"));
        assert!(yaml.contains("name: defnex-job-orders-sync"));
        assert!(yaml.contains("name: defnex-job-pg-to-mongo"));
        assert!(!yaml.contains("envFrom:"));
        let pods: Vec<_> = yaml
            .split("---")
            .filter(|doc| doc.contains("kind: Deployment"))
            .collect();
        assert_eq!(pods.len(), 2);
        for pod in pods {
            assert!(pod.contains("automountServiceAccountToken: false"));
            assert_eq!(
                pod.contains("key: DEFNEX_DB_ORACLE_PROD_PASSWORD"),
                pod.contains("name: defnex-job-orders-sync")
            );
        }
        assert!(yaml.contains("prometheus.io/scrape: \"true\""));

        // GET /metrics renders Prometheus exposition format
        let m = state.metrics.register("orders-sync", "oracle", "postgres");
        m.set_up(true);
        let m_resp = metrics_handler(State(Arc::clone(&state))).await;
        let m_bytes = to_bytes(m_resp.into_body(), 1024 * 1024).await.unwrap();
        let m_text = String::from_utf8(m_bytes.to_vec()).unwrap();
        assert!(m_text.contains("defnex_pipeline_up{pipeline_id=\"orders-sync\""));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
