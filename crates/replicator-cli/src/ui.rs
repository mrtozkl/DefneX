use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::extract::{Path as AxumPath, State};
use axum::http::{header, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{middleware, Json, Router};
use crate::auth::{
    login_handler, logout_handler, require_auth_middleware, session_handler, AuthConfig,
};
use replicator_connectors::ConnectorRegistry;
use replicator_core::{
    format_env_file, parse_env_file, CheckpointStore, DatabaseDefinition, EngineConfig,
    EngineKind, JobDefinition, JobSourceOptions, JobTargetOptions, MappingDirection,
    ReplicatorError, Result, SchemaMapper, SourcePosition, TableMappingConfig, TargetConfig,
    WorkspaceConfig,
};
use replicator_engine::{
    FileCheckpointStore, MetricsRegistry, PipelineRunOptions, PipelineRunner,
};
use serde::Serialize;
use serde_json::json;
use tokio::sync::{Mutex, RwLock};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Serialize)]
pub struct JobRuntimeStatus {
    pub job_id: String,
    pub state: String,
    pub batches_committed: u64,
    pub events_applied: u64,
    pub last_position: Option<SourcePosition>,
    pub last_error: Option<String>,
}

impl JobRuntimeStatus {
    fn idle(job_id: impl Into<String>) -> Self {
        Self {
            job_id: job_id.into(),
            state: "idle".to_string(),
            batches_committed: 0,
            events_applied: 0,
            last_position: None,
            last_error: None,
        }
    }
}

pub struct UiState {
    pub config_path: PathBuf,
    pub secrets_path: PathBuf,
    pub k8s_namespace: String,
    pub k8s_image: String,
    pub metrics_port: u16,
    pub metrics: Arc<MetricsRegistry>,
    pub job_statuses: Arc<RwLock<HashMap<String, JobRuntimeStatus>>>,
    pub job_cancels: Arc<Mutex<HashMap<String, CancellationToken>>>,
    pub config_lock: Arc<RwLock<()>>,
    pub auth: Arc<AuthConfig>,
}

impl UiState {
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
            job_statuses: Arc::new(RwLock::new(HashMap::new())),
            job_cancels: Arc::new(Mutex::new(HashMap::new())),
            config_lock: Arc::new(RwLock::new(())),
            auth: Arc::new(auth),
        }
    }
}

pub fn build_router(state: Arc<UiState>) -> Router {
    let auth = Arc::clone(&state.auth);
    Router::new()
        .route("/", get(index_handler))
        .route("/healthz", get(healthz_handler))
        .route("/readyz", get(readyz_handler))
        .route("/metrics", get(metrics_handler))
        .route("/api/auth/session", get(session_handler).with_state(Arc::clone(&auth)))
        .route("/api/auth/login", post(login_handler).with_state(Arc::clone(&auth)))
        .route("/api/auth/logout", post(logout_handler))
        .route(
            "/api/workspace",
            get(get_workspace_handler).put(put_workspace_handler),
        )
        .route("/api/validate", post(validate_workspace_handler))
        .route("/api/status", get(status_handler))
        .route("/api/jobs/:id/start", post(job_start_handler))
        .route("/api/jobs/:id/stop", post(job_stop_handler))
        .route("/api/jobs/:id/checkpoint", get(job_checkpoint_inspect_handler))
        .route(
            "/api/jobs/:id/checkpoint/reset",
            post(job_checkpoint_reset_handler),
        )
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
    let app = Router::new()
        .route("/healthz", get(healthz_handler))
        .route("/readyz", get(readyz_handler))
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

    let listener = tokio::net::TcpListener::bind(bind_addr).await.map_err(|e| {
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
) -> Result<()> {
    if auto_start && state.config_path.exists() {
        if let Ok(ws) = load_resolved_workspace(&state.config_path, &state.secrets_path) {
            for job in ws.jobs.iter().filter(|j| j.enabled) {
                if let Err(err) = spawn_job(Arc::clone(&state), &job.job_id).await {
                    tracing::warn!(job_id = %job.job_id, error = %err, "auto-start job failed");
                }
            }
        }
    }

    let app = build_router(state);
    let listener = tokio::net::TcpListener::bind(bind_addr).await.map_err(|e| {
        ReplicatorError::config(format!("failed to bind UI server to {bind_addr}: {e}"))
    })?;
    tracing::info!(%bind_addr, "Defnex Control UI & /metrics listening");
    axum::serve(listener, app)
        .await
        .map_err(|e| ReplicatorError::config(format!("UI server error: {e}")))?;
    Ok(())
}

async fn index_handler() -> Html<&'static str> {
    Html(include_str!("ui.html"))
}

async fn healthz_handler() -> Json<serde_json::Value> {
    Json(json!({ "status": "ok", "service": "defnex" }))
}

async fn readyz_handler() -> Json<serde_json::Value> {
    Json(json!({ "ready": true, "service": "defnex" }))
}

async fn metrics_handler(State(state): State<Arc<UiState>>) -> Response {
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        state.metrics.render_prometheus(),
    )
        .into_response()
}

fn api_error(status: StatusCode, msg: impl Into<String>) -> Response {
    (status, Json(json!({ "error": msg.into() }))).into_response()
}

fn load_secrets_map(secrets_path: &Path) -> BTreeMap<String, String> {
    if !secrets_path.exists() {
        return BTreeMap::new();
    }
    match std::fs::read_to_string(secrets_path) {
        Ok(content) => parse_env_file(&content),
        Err(_) => BTreeMap::new(),
    }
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
    if !config_path.exists() {
        return Ok(default_workspace_config());
    }
    let content = std::fs::read_to_string(config_path).map_err(|e| {
        ReplicatorError::config(format!(
            "failed to read workspace '{}': {e}",
            config_path.display()
        ))
    })?;
    let secrets = load_secrets_map(secrets_path);
    let mut ws: WorkspaceConfig = toml::from_str(&content)?;
    let _ = ws.resolve_secrets_with(&|k| lookup_secret(&secrets, k));
    Ok(ws)
}

fn load_resolved_workspace(config_path: &Path, secrets_path: &Path) -> Result<WorkspaceConfig> {
    let secrets = load_secrets_map(secrets_path);
    WorkspaceConfig::from_toml_file_with_lookup(config_path, &|k| lookup_secret(&secrets, k))
}

async fn get_workspace_handler(State(state): State<Arc<UiState>>) -> Response {
    let _guard = state.config_lock.read().await;
    match load_workspace_for_edit(&state.config_path, &state.secrets_path) {
        Ok(ws) => {
            let secret_keys: Vec<String> =
                load_secrets_map(&state.secrets_path).keys().cloned().collect();
            Json(json!({
                "workspace": ws.masked(),
                "config_path": state.config_path,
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
    Json(mut incoming): Json<WorkspaceConfig>,
) -> Response {
    let _guard = state.config_lock.write().await;

    if let Ok(existing) = load_workspace_for_edit(&state.config_path, &state.secrets_path) {
        incoming.merge_masked_secrets(&existing);
    }

    if let Err(e) = incoming.validate() {
        return api_error(StatusCode::BAD_REQUEST, e.to_string());
    }

    let (sanitized, new_secrets) = incoming.split_secrets();
    let mut merged_secrets = load_secrets_map(&state.secrets_path);
    for (k, v) in new_secrets {
        merged_secrets.insert(k, v);
    }

    if let Some(parent) = state.config_path.parent() {
        if !parent.as_os_str().is_empty() {
            if let Err(e) = std::fs::create_dir_all(parent) {
                return api_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("failed to create config dir: {e}"),
                );
            }
        }
    }
    if let Some(parent) = state.secrets_path.parent() {
        if !parent.as_os_str().is_empty() {
            if let Err(e) = std::fs::create_dir_all(parent) {
                return api_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("failed to create secrets dir: {e}"),
                );
            }
        }
    }

    let toml_text = match toml::to_string_pretty(&sanitized) {
        Ok(t) => t,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };

    if let Err(e) = std::fs::write(&state.config_path, toml_text) {
        return api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to write config file: {e}"),
        );
    }

    if let Err(e) = std::fs::write(&state.secrets_path, format_env_file(&merged_secrets)) {
        return api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to write secrets file: {e}"),
        );
    }

    Json(json!({
        "saved": true,
        "workspace": incoming.masked(),
    }))
    .into_response()
}

async fn validate_workspace_handler(
    State(state): State<Arc<UiState>>,
    Json(mut incoming): Json<WorkspaceConfig>,
) -> Response {
    let _guard = state.config_lock.read().await;
    if let Ok(existing) = load_workspace_for_edit(&state.config_path, &state.secrets_path) {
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

async fn status_handler(State(state): State<Arc<UiState>>) -> Json<serde_json::Value> {
    let ws = load_workspace_for_edit(&state.config_path, &state.secrets_path).ok();
    let statuses = state.job_statuses.read().await;
    let mut jobs_out = Vec::new();
    if let Some(ws) = ws {
        for job in &ws.jobs {
            let st = statuses
                .get(&job.job_id)
                .cloned()
                .unwrap_or_else(|| JobRuntimeStatus::idle(&job.job_id));
            jobs_out.push(st);
        }
    } else {
        for st in statuses.values() {
            jobs_out.push(st.clone());
        }
    }
    Json(json!({ "jobs": jobs_out }))
}

async fn job_checkpoint_inspect_handler(
    State(state): State<Arc<UiState>>,
    AxumPath(job_id): AxumPath<String>,
) -> Response {
    let ws = match load_workspace_for_edit(&state.config_path, &state.secrets_path) {
        Ok(w) => w,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let Some(job) = ws.jobs.iter().find(|j| j.job_id == job_id) else {
        return api_error(StatusCode::NOT_FOUND, format!("unknown job '{job_id}'"));
    };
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
) -> Response {
    let ws = match load_workspace_for_edit(&state.config_path, &state.secrets_path) {
        Ok(w) => w,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let Some(job) = ws.jobs.iter().find(|j| j.job_id == job_id) else {
        return api_error(StatusCode::NOT_FOUND, format!("unknown job '{job_id}'"));
    };
    let store = FileCheckpointStore::new(&job.checkpoint_path);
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
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn job_stop_handler(
    State(state): State<Arc<UiState>>,
    AxumPath(job_id): AxumPath<String>,
) -> Response {
    let mut guard = state.job_cancels.lock().await;
    if let Some(tok) = guard.remove(&job_id) {
        tok.cancel();
        Json(json!({ "stopped": true, "job_id": job_id })).into_response()
    } else {
        api_error(
            StatusCode::CONFLICT,
            format!("job '{job_id}' is not currently running"),
        )
    }
}

async fn export_k8s_handler(State(state): State<Arc<UiState>>) -> Response {
    let _guard = state.config_lock.read().await;
    let ws = match load_workspace_for_edit(&state.config_path, &state.secrets_path) {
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
    let mut cancels = state.job_cancels.lock().await;
    if cancels.contains_key(job_id) {
        return Err(ReplicatorError::config(format!(
            "job '{job_id}' is already running"
        )));
    }

    let ws = load_resolved_workspace(&state.config_path, &state.secrets_path)?;
    let cfg = ws.build_pipeline_config(job_id)?;

    let mapper = Arc::new(SchemaMapper::new(
        cfg.source_engine(),
        cfg.target_engine(),
        cfg.mappings.clone(),
    ));
    let checkpoint_store: Arc<dyn CheckpointStore> =
        Arc::new(FileCheckpointStore::new(&cfg.checkpoint.path));

    let mut source = ConnectorRegistry::create_source(&cfg.source, Arc::clone(&mapper))?;
    let target = ConnectorRegistry::create_target(&cfg.target).await?;

    let job_metrics = state.metrics.register(
        cfg.pipeline_id.clone(),
        cfg.source_engine().to_string(),
        cfg.target_engine().to_string(),
    );

    let runner = PipelineRunner::new(
        cfg.engine.clone(),
        cfg.pipeline_id.clone(),
        mapper,
        checkpoint_store,
    )
    .with_metrics(job_metrics);

    let cancel = CancellationToken::new();
    cancels.insert(job_id.to_string(), cancel.clone());
    drop(cancels);

    {
        let mut statuses = state.job_statuses.write().await;
        let entry = statuses
            .entry(job_id.to_string())
            .or_insert_with(|| JobRuntimeStatus::idle(job_id));
        entry.state = "running".to_string();
        entry.last_error = None;
    }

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
        let res = runner
            .run(source.as_mut(), target.as_ref(), cancel, options)
            .await;

        {
            let mut guard = state.job_cancels.lock().await;
            guard.remove(&job_id_owned);
        }

        let mut statuses = state.job_statuses.write().await;
        let entry = statuses
            .entry(job_id_owned.clone())
            .or_insert_with(|| JobRuntimeStatus::idle(&job_id_owned));
        match res {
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
        let dir = std::env::temp_dir().join(format!("defnex_ui_{prefix}_{}_{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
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
            "defnex:0.1.0".to_string(),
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

        let resp = put_workspace_handler(State(Arc::clone(&state)), Json(ws)).await;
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
        assert!(sec_disk.contains("DEFNEX_DB_MONGO_ARCHIVE_URI=\"mongodb://app:mongo-pw-789@mongo:27017\""));

        // GET /api/workspace masks passwords
        let get_resp = get_workspace_handler(State(Arc::clone(&state))).await;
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
