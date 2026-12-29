mod access;
mod audit;
mod auth;
mod dlq;
mod metadata;
mod reconcile;
mod rotation;
mod settings;
mod ui;
mod upgrade;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Args, CommandFactory, FromArgMatches, Parser, Subcommand};
use replicator_connectors::ConnectorRegistry;
use replicator_core::{
    parse_env_file, render_k8s_manifests, CheckpointStore, MappingDirection, PipelineConfig,
    ReplicatorError, Result, SchemaMapper, TargetConfig, WorkspaceConfig,
};
use replicator_engine::{
    FileCheckpointStore, MetricsRegistry, PipelineRunOptions, PipelineRunner, PipelineStats,
    PipelineStopReason,
};
use serde_json::json;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

const DEFAULT_K8S_IMAGE: &str = concat!("defnex:", env!("CARGO_PKG_VERSION"));

#[derive(Debug, Parser)]
#[command(
    name = "defnex",
    version,
    about = "Defnex — High-throughput checkpointed mini-batch CDC replicator (inspired by Defne)"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Inspect, replay, reconcile or prune encrypted dead letters for a stopped job.
    Dlq(dlq::DlqArgs),
    /// Initialize or inspect the dedicated DefneX PostgreSQL database.
    Metadata {
        #[command(subcommand)]
        action: metadata::Action,
    },
    /// Generate synthetic PostgreSQL or Oracle rows and their referenced tables.
    Synthetic(SyntheticArgs),
    /// Check installed settings and checkpoints offline, optionally backing up the originals.
    UpgradeCheck(upgrade::UpgradeArgs),
    /// Run a replication pipeline from a TOML configuration file.
    Run(RunArgs),
    /// Share managed Kafka partition jobs across live processes.
    KafkaPool(metadata::pool::PoolArgs),
    /// Validate a TOML pipeline configuration file and print a summary.
    Validate(ValidateArgs),
    /// Start the Defnex Web Control UI and health probe server.
    #[command(alias = "serve")]
    Ui(UiArgs),
    /// Export Kubernetes Secret (passwords/URIs) and ConfigMap (definitions) YAML manifests.
    ExportK8s(ExportK8sArgs),
    /// Inspect or reset durable checkpoint files.
    Checkpoint {
        #[command(subcommand)]
        action: CheckpointAction,
    },
}

#[derive(Debug, Args)]
struct SyntheticArgs {
    #[arg(long, default_value = "defnex.toml")]
    workspace: PathBuf,
    #[arg(long, default_value = "secrets.env")]
    secrets: PathBuf,
    /// Saved PostgreSQL or Oracle connection ID.
    #[arg(long)]
    database: String,
    /// Source schema. Defaults to public on PostgreSQL or the Oracle login owner.
    #[arg(long)]
    schema: Option<String>,
    #[arg(long)]
    table: String,
    #[arg(long, default_value_t = 100)]
    rows: usize,
    #[arg(long, default_value_t = 42)]
    seed: u32,
    /// External LLM profile from llms.toml beside the workspace (built-ins: ollama, vllm).
    #[arg(long)]
    llm: Option<String>,
    /// Served model name. Overrides the profile default. With no --llm, uses Ollama.
    #[arg(long)]
    model: Option<String>,
    /// Create new tables in a new PostgreSQL schema or a separate existing Oracle owner.
    #[arg(long)]
    output_schema: Option<String>,
    /// Write all rows to the database and return counts, statistics and five rows per table.
    #[arg(long, requires = "output_schema")]
    summary_only: bool,
    /// Maximum joint sample per table, adjusted for the graph memory budget.
    #[arg(long, default_value_t = 8192)]
    sample_rows: usize,
    /// Numeric or temporal comparisons, e.g. --rule "ordered < delivered".
    #[arg(long = "rule")]
    rules: Vec<String>,
    /// Additional sensitive column name, applied across the graph. Repeat as needed.
    #[arg(long)]
    sensitive: Vec<String>,
}

#[derive(Debug, Args)]
struct UiArgs {
    /// Path to the multi-database / multi-job workspace TOML file.
    #[arg(long, value_name = "PATH", default_value = "defnex.toml")]
    config: PathBuf,
    /// Path to the secrets env file (used for local secret storage outside ConfigMaps).
    #[arg(long, value_name = "PATH", default_value = "secrets.env")]
    secrets: PathBuf,
    /// Socket address to bind the Control UI, Prometheus /metrics, & health probes.
    #[arg(long, value_name = "ADDR", default_value = "127.0.0.1:8080")]
    bind: SocketAddr,
    /// Require a saved, valid workspace and resolvable credentials before serving.
    #[arg(long)]
    require_existing: bool,
    /// Automatically start all enabled replication jobs on boot if config exists.
    #[arg(long)]
    auto_start: bool,
    /// Kubernetes namespace used when exporting multi-pod manifests from the UI.
    #[arg(long, default_value = "defnex")]
    k8s_namespace: String,
    /// Container image used in exported per-job Kubernetes Deployments.
    #[arg(long, default_value = DEFAULT_K8S_IMAGE)]
    k8s_image: String,
    /// Prometheus metrics port for exported worker pods.
    #[arg(long, default_value_t = 9090)]
    metrics_port: u16,
    /// Compatibility flag. Authentication is mandatory for every UI listener.
    #[arg(long)]
    auth_enabled: bool,
    /// Local UI username.
    #[arg(long)]
    auth_user: Option<String>,
    /// Local UI password or `sha256:<hex>` hash (or env DEFNEX_UI_PASSWORD).
    #[arg(long)]
    auth_password: Option<String>,
    /// LDAP server URL (e.g. ldap://ldap.corp.local:389 or env DEFNEX_LDAP_URL).
    #[arg(long)]
    ldap_url: Option<String>,
    /// LDAP Bind DN template (e.g. "uid={username},ou=users,dc=corp,dc=local").
    #[arg(long)]
    ldap_bind_dn_template: Option<String>,
    /// HMAC secret for signing UI session cookies (or env DEFNEX_SESSION_SECRET).
    #[arg(long)]
    session_secret: Option<String>,
}

#[derive(Debug, Args)]
struct ExportK8sArgs {
    /// Path to a single-pipeline TOML configuration file.
    #[arg(long, value_name = "PATH", required_unless_present = "workspace")]
    config: Option<PathBuf>,
    /// Path to a multi-job workspace TOML configuration file (exports 1 Pod per job).
    #[arg(long, value_name = "PATH")]
    workspace: Option<PathBuf>,
    /// Optional path to a secrets env file to resolve placeholders before splitting.
    #[arg(long, value_name = "PATH")]
    secrets: Option<PathBuf>,
    /// Kubernetes namespace for the generated Secret, ConfigMaps, Deployments, and Services.
    #[arg(long, default_value = "defnex")]
    namespace: String,
    /// Resource name prefix for single-pipeline export.
    #[arg(long, default_value = "defnex")]
    name: String,
    /// Container image for multi-pod workspace export.
    #[arg(long, default_value = DEFAULT_K8S_IMAGE)]
    image: String,
    /// Prometheus metrics port for multi-pod workspace export.
    #[arg(long, default_value_t = 9090)]
    metrics_port: u16,
}

#[derive(Debug, Args)]
struct RunArgs {
    /// Watch the current central job and take over only after a lost owner and verified checkpoint.
    #[arg(long, requires="job", conflicts_with_all=["once","max_batches"])]
    standby: bool,
    /// Path to a single-pipeline TOML configuration file.
    #[arg(
        long,
        value_name = "PATH",
        required_unless_present = "job",
        conflicts_with = "job"
    )]
    config: Option<PathBuf>,
    /// Path to a multi-job workspace TOML configuration file (used with --job).
    #[arg(long, value_name = "PATH", requires = "job")]
    workspace: Option<PathBuf>,
    /// Job ID in the central workspace, or in the supplied --workspace file.
    #[arg(long, value_name = "JOB_ID")]
    job: Option<String>,
    /// Optional secrets env file to resolve ${VAR} placeholders.
    #[arg(long, value_name = "PATH")]
    secrets: Option<PathBuf>,
    /// Optional address to expose Prometheus /metrics, /healthz, and /readyz (e.g. 0.0.0.0:9090).
    #[arg(long, value_name = "ADDR")]
    metrics_bind: Option<SocketAddr>,
    /// Run for at most one mini-batch (equivalent to --max-batches 1 unless --max-batches is set).
    #[arg(long)]
    once: bool,
    /// Stop after committing at most N mini-batches.
    #[arg(long, value_name = "N")]
    max_batches: Option<u64>,
}

#[derive(Debug, Args)]
struct ValidateArgs {
    /// Path to the pipeline TOML configuration file.
    #[arg(long, value_name = "PATH")]
    config: PathBuf,
}

#[derive(Debug, Subcommand)]
enum CheckpointAction {
    /// Load and verify a checkpoint file and print its JSON representation.
    Inspect(CheckpointInspectArgs),
    /// Delete a checkpoint file and all associated backup/temp files.
    Reset(CheckpointResetArgs),
    /// Schedule a full replay of the last S3 object. Stop the worker first.
    ReplayS3Object {
        #[arg(long)]
        path: PathBuf,
        /// Exact object key from checkpoint inspect.
        #[arg(long)]
        key: String,
        /// Confirm that the destination can tolerate duplicate writes.
        #[arg(long)]
        yes: bool,
    },
}

#[derive(Debug, Args)]
struct CheckpointInspectArgs {
    /// Path to the checkpoint JSON file.
    #[arg(long, value_name = "PATH")]
    path: PathBuf,
}

#[derive(Debug, Args)]
struct CheckpointResetArgs {
    /// Path to the checkpoint JSON file.
    #[arg(long, value_name = "PATH")]
    path: PathBuf,
    /// Required confirmation flag to delete checkpoint state.
    #[arg(long)]
    yes: bool,
}

fn format_run_summary(pipeline_id: &str, stats: &PipelineStats) -> Result<String> {
    let summary = json!({
        "pipeline_id": pipeline_id,
        "batches_committed": stats.batches_committed,
        "events_applied": stats.events_applied,
        "stop_reason": stop_reason_label(stats.stop_reason),
        "last_position": &stats.last_position,
    });
    Ok(serde_json::to_string_pretty(&summary)?)
}

#[tokio::main]
async fn main() -> ExitCode {
    let mut matches = Cli::command().get_matches();
    let operation = metadata::siem::CliOperation::from_matches(&matches);
    let cli = Cli::from_arg_matches_mut(&mut matches).unwrap_or_else(|err| err.exit());
    let result = dispatch(cli).await;
    if let Some(operation) = operation {
        operation.record(result.is_ok()).await;
    }
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("Error: {err}");
            ExitCode::FAILURE
        }
    }
}

async fn dispatch(cli: Cli) -> Result<()> {
    match cli.command {
        Commands::Metadata { action } => metadata::execute(action).await,
        Commands::Dlq(args) => dlq::execute(args).await,
        Commands::Synthetic(args) => {
            let metadata = metadata::MetadataConfig::initialize().await?;
            let db = ui::saved_database(
                metadata.as_ref(),
                &args.workspace,
                &args.secrets,
                &args.database,
            )
            .await
            .map_err(|(_, message)| ReplicatorError::config(message))?;
            let mut request = replicator_connectors::synthetic::Request {
                database_id: args.database,
                schema: args.schema.unwrap_or_else(|| {
                    if db.engine == replicator_core::EngineKind::Oracle {
                        db.username
                            .as_deref()
                            .unwrap_or_default()
                            .to_ascii_uppercase()
                    } else {
                        "public".into()
                    }
                }),
                table: args.table,
                rows: args.rows,
                seed: args.seed,
                llm: args.llm,
                model: args.model,
                output_schema: args.output_schema,
                summary_only: args.summary_only,
                sample_rows: args.sample_rows,
                rules: args.rules,
                sensitive: args.sensitive,
            };
            let provider = ui::selected_llm(&args.workspace, &args.secrets, &mut request)?;
            let result =
                replicator_connectors::synthetic::run(&db, request, provider.as_ref()).await?;
            let mut stdout = tokio::io::stdout();
            tokio::io::copy(&mut result.into_json()?, &mut stdout).await?;
            tokio::io::AsyncWriteExt::flush(&mut stdout).await?;
            Ok(())
        }
        Commands::UpgradeCheck(args) => {
            println!("{}", upgrade::run(args)?);
            Ok(())
        }
        // Poll the pipeline on a runtime worker, as the UI and pool do. Nested
        // database driver futures can exhaust the Windows entry thread stack.
        Commands::Run(args) => tokio::spawn(Box::pin(execute_run(args)))
            .await
            .map_err(|_| ReplicatorError::fatal("pipeline task failed"))?,
        Commands::KafkaPool(args) => {
            init_tracing();
            metadata::pool::run(args).await
        }
        Commands::Validate(args) => {
            let output = execute_validate(&args)?;
            println!("{output}");
            Ok(())
        }
        Commands::Ui(args) => {
            init_tracing();
            if let Some(value) = std::env::var_os("DEFNEX_AUTH_ENABLED") {
                if !value
                    .to_str()
                    .is_some_and(|s| s == "1" || s.eq_ignore_ascii_case("true"))
                {
                    return Err(ReplicatorError::config(
                        "UI authentication cannot be disabled",
                    ));
                }
            }
            let auth_enabled = true;
            let session_secret = match args
                .session_secret
                .or_else(|| std::env::var("DEFNEX_SESSION_SECRET").ok())
                .filter(|s| !s.trim().is_empty())
            {
                Some(s) => s.into_bytes(),
                None => {
                    let mut bytes = vec![0; 32];
                    getrandom::fill(&mut bytes)
                        .map_err(|_| ReplicatorError::config("cannot initialize session key"))?;
                    bytes
                }
            };
            let ldap_url = args
                .ldap_url
                .or_else(|| std::env::var("DEFNEX_LDAP_URL").ok());
            let ldap_bind_dn_template = args
                .ldap_bind_dn_template
                .or_else(|| std::env::var("DEFNEX_LDAP_BIND_DN_TEMPLATE").ok());
            let access = access::Access::from_env(
                auth_enabled,
                ldap_url.as_deref(),
                ldap_bind_dn_template.as_deref(),
            )?;
            let oidc = auth::oidc::Provider::from_env(auth_enabled, &access).await?;
            if session_secret.len() < 32 {
                return Err(ReplicatorError::config("The console requires at least 32 bytes in DEFNEX_SESSION_SECRET or an automatically generated key"));
            }
            let metadata = metadata::MetadataConfig::from_env()?;
            let mut auth_cfg = auth::AuthConfig {
                registry: std::sync::Arc::new(metadata::security::Registry::new(metadata.clone())),
                network: auth::network::Network::from_env()?,
                oidc,
                access,
                enabled: auth_enabled,
                local_user: Some(
                    args.auth_user
                        .or_else(|| std::env::var("DEFNEX_UI_USER").ok())
                        .unwrap_or_else(|| "admin".to_string()),
                ),
                local_password: args
                    .auth_password
                    .or_else(|| std::env::var("DEFNEX_UI_PASSWORD").ok()),
                ldap_url,
                ldap_bind_dn_template,
                session_secret,
                session_ttl_secs: 86_400,
            };
            auth_cfg.require_login()?;
            if let Some(cfg) = &metadata {
                cfg.migrate().await?;
                auth_cfg.access.set_metadata(cfg.clone());
            }
            let mut state = ui::UiState::with_auth(
                args.config,
                args.secrets,
                args.k8s_namespace,
                args.k8s_image,
                args.metrics_port,
                auth_cfg,
            );
            state.metadata = metadata;
            ui::serve_ui(
                Arc::new(state),
                args.bind,
                args.auto_start,
                args.require_existing,
            )
            .await
        }
        Commands::ExportK8s(args) => {
            let yaml = execute_export_k8s(&args).await?;
            println!("{yaml}");
            Ok(())
        }
        Commands::Checkpoint { action } => match action {
            CheckpointAction::ReplayS3Object { path, key, yes } => {
                replay_s3_object(path, &key, yes).await?;
                println!("The next run will replay '{key}' from the first row.");
                Ok(())
            }
            CheckpointAction::Inspect(args) => {
                let output = execute_checkpoint_inspect(&args).await?;
                println!("{output}");
                Ok(())
            }
            CheckpointAction::Reset(args) => {
                execute_checkpoint_reset(&args).await?;
                println!("Checkpoint reset at '{}'", args.path.display());
                Ok(())
            }
        },
    }
}

fn init_tracing() {
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .with_writer(std::io::stderr)
        .try_init();
}

fn effective_max_batches(once: bool, max_batches: Option<u64>) -> Option<u64> {
    max_batches.or(if once { Some(1) } else { None })
}

fn target_auto_create(target: &TargetConfig) -> bool {
    match target {
        TargetConfig::Postgres(c) => c.auto_create_target,
        TargetConfig::MongoDb(c) => c.auto_create_target,
        TargetConfig::Mssql(c) => c.auto_create_target,
        TargetConfig::Oracle(c) => c.auto_create_target,
        TargetConfig::Iceberg(c) => c.auto_create_target,
        TargetConfig::Couchbase(_) | TargetConfig::S3(_) | TargetConfig::Kafka(_) => false,
    }
}

fn stop_reason_label(reason: PipelineStopReason) -> &'static str {
    match reason {
        PipelineStopReason::SourceEof => "SourceEof",
        PipelineStopReason::MaxBatchesReached => "MaxBatchesReached",
        PipelineStopReason::Cancelled => "Cancelled",
    }
}

async fn execute_run(args: RunArgs) -> Result<()> {
    init_tracing();
    let metadata = metadata::MetadataConfig::initialize().await?;
    let secrets = if let Some(sec_path) = &args.secrets {
        let content = std::fs::read_to_string(sec_path).map_err(|e| {
            ReplicatorError::config(format!(
                "failed to read secrets file '{}': {e}",
                sec_path.display()
            ))
        })?;
        parse_env_file(&content)
    } else {
        Default::default()
    };
    let lookup = |k: &str| secrets.get(k).cloned().or_else(|| std::env::var(k).ok());

    let mut managed = None;
    let credentials = args
        .secrets
        .as_deref()
        .unwrap_or(std::path::Path::new("secrets.env"));
    let mut cfg = if let (Some(db), Some(job)) = (&metadata, &args.job) {
        let snapshot = match &args.workspace {
            Some(path) => db.bootstrap(path, credentials).await?,
            None => db.workspace().await?,
        };
        let pipeline = snapshot.pipeline(job, credentials).await?;
        managed = Some(snapshot);
        pipeline
    } else if let Some(ws_path) = &args.workspace {
        let job_id = args.job.as_deref().ok_or_else(|| {
            ReplicatorError::config("--job is required when --workspace is specified")
        })?;
        let ws = WorkspaceConfig::from_toml_str_unresolved(&std::fs::read_to_string(ws_path)?)?;
        ws.pipeline_with_lookup(job_id, &lookup)?
    } else {
        let cfg_path = args.config.as_ref().ok_or_else(|| {
            ReplicatorError::config("either --config or --workspace + --job must be provided")
        })?;
        PipelineConfig::from_toml_file_with_lookup(cfg_path, &lookup)?
    };

    let metrics_registry = Arc::new(MetricsRegistry::new());
    let pipeline_metrics = metrics_registry.register(
        cfg.pipeline_id.clone(),
        cfg.source_engine().to_string(),
        cfg.target_engine().to_string(),
    );

    let metrics_handle = if let Some(addr) = args.metrics_bind {
        let reg = Arc::clone(&metrics_registry);
        Some(tokio::spawn(async move {
            if let Err(err) = ui::serve_metrics_only(reg, addr).await {
                tracing::error!(error = %err, "metrics server exited with error");
            }
        }))
    } else {
        None
    };

    let direction = MappingDirection::from_engines(cfg.source_engine(), cfg.target_engine());
    tracing::info!(
        pipeline_id = %cfg.pipeline_id,
        source = %cfg.source_engine(),
        target = %cfg.target_engine(),
        ?direction,
        checkpoint = if metadata.is_some() { "postgres" } else { "file" },
        "starting replication pipeline"
    );

    let mapper = Arc::new(SchemaMapper::new(
        cfg.source_engine(),
        cfg.target_engine(),
        cfg.mappings.clone(),
    ));
    let version = managed.as_ref().map(|s| s.version);
    let rotation = rotation::Plan::new(managed.as_ref(), &cfg, credentials, &pipeline_metrics)?;
    drop(managed);
    let run = if args.standby {
        let (Some(db), Some(version)) = (metadata.as_ref(), version) else {
            return Err(ReplicatorError::config(
                "standby requires a central workspace",
            ));
        };
        tokio::select! {
            result = metadata::Run::standby(db,&cfg,pipeline_metrics.clone(),version) => result?,
            signal = shutdown_signal() => { signal?; return Ok(()); }
        }
    } else {
        metadata::Run::start(metadata.as_ref(), &cfg, pipeline_metrics.clone(), version).await?
    };

    run.bind_rotation(&rotation);
    let runner = PipelineRunner::new(
        cfg.engine.clone(),
        cfg.pipeline_id.clone(),
        mapper.clone(),
        run.store.clone(),
    )
    .with_metrics(pipeline_metrics);

    let cancel = CancellationToken::new();
    let signal_cancel = cancel.clone();
    let signal_handle = tokio::spawn(async move {
        if let Err(err) = shutdown_signal().await {
            tracing::warn!(error = %err, "failed to listen for shutdown signal");
            return;
        }
        tracing::info!("initiating graceful shutdown");
        signal_cancel.cancel();
    });

    let options = PipelineRunOptions {
        max_batches: effective_max_batches(args.once, args.max_batches),
        ensure_target_schema: target_auto_create(&cfg.target),
        mappings_for_schema: cfg.mappings.clone(),
    };

    let run_result = run.supervise(cancel.clone(), async {
        if args.standby {
            rotation.refresh_standby(&mut cfg).await?;
        }
        let mut source = rotation.source(&cfg.source, mapper)?;
        let target = tokio::select! {
            _ = cancel.cancelled() => return Err(ReplicatorError::cancelled("startup cancelled")),
            result = rotation.target(&cfg.target) => result?,
        };
        runner.run(source.as_mut(), target.as_ref(), cancel, options).await
    }).await;
    signal_handle.abort();
    if let Some(h) = metrics_handle {
        h.abort();
    }

    let stats = run_result?;
    let summary_json = format_run_summary(&cfg.pipeline_id, &stats)?;
    println!("{summary_json}");
    Ok(())
}

async fn shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

fn execute_validate(args: &ValidateArgs) -> Result<String> {
    let cfg = PipelineConfig::from_toml_file(&args.config)?;
    let source = cfg.source_engine().to_string();
    let target = cfg.target_engine().to_string();
    let direction = MappingDirection::from_engines(cfg.source_engine(), cfg.target_engine());
    let mappings: Vec<serde_json::Value> = cfg
        .mappings
        .iter()
        .map(|m| {
            json!({
                "source_namespace": &m.source_namespace,
                "source_name": &m.source_name,
                "target_namespace": &m.target_namespace,
                "target_name": &m.target_name,
            })
        })
        .collect();

    let summary = json!({
        "pipeline_id": cfg.pipeline_id,
        "source": source,
        "target": target,
        "direction": direction,
        "mappings": mappings,
    });
    Ok(serde_json::to_string_pretty(&summary)?)
}

async fn execute_export_k8s(args: &ExportK8sArgs) -> Result<String> {
    if args.workspace.is_some() {
        if let Some(db) = metadata::MetadataConfig::initialize().await? {
            let snapshot = db.workspace().await?;
            if snapshot.version == 0 {
                return Err(ReplicatorError::config(
                    "import the central workspace before exporting",
                ));
            }
            return snapshot.raw.render_k8s_multi_pod_manifests(
                &args.namespace,
                &args.image,
                args.metrics_port,
            );
        }
    }
    let secrets = if let Some(sec_path) = &args.secrets {
        let content = std::fs::read_to_string(sec_path).map_err(|e| {
            ReplicatorError::config(format!(
                "failed to read secrets file '{}': {e}",
                sec_path.display()
            ))
        })?;
        parse_env_file(&content)
    } else {
        Default::default()
    };
    let lookup = |k: &str| secrets.get(k).cloned().or_else(|| std::env::var(k).ok());

    if let Some(ws_path) = &args.workspace {
        let ws = WorkspaceConfig::from_toml_file_with_lookup(ws_path, &lookup)?;
        return ws.render_k8s_multi_pod_manifests(&args.namespace, &args.image, args.metrics_port);
    }

    let cfg_path = args.config.as_ref().ok_or_else(|| {
        ReplicatorError::config("either --config or --workspace must be provided")
    })?;
    let cfg = PipelineConfig::from_toml_file_with_lookup(cfg_path, &lookup)?;
    render_k8s_manifests(&cfg, &args.namespace, &args.name)
}

async fn execute_checkpoint_inspect(args: &CheckpointInspectArgs) -> Result<String> {
    let store = FileCheckpointStore::new(&args.path);
    match store.load().await? {
        Some(record) => Ok(serde_json::to_string_pretty(&record)?),
        None => Ok("No checkpoint found".to_string()),
    }
}

async fn replay_s3_object(path: PathBuf, expected: &str, yes: bool) -> Result<()> {
    if !yes || expected.is_empty() {
        return Err(ReplicatorError::config("replay requires --key and --yes"));
    }
    let store = FileCheckpointStore::new(path);
    let mut record = store
        .load()
        .await?
        .ok_or_else(|| ReplicatorError::checkpoint("no checkpoint found"))?;
    match &mut record.position {
        replicator_core::SourcePosition::S3Object {
            last_key,
            record_offset,
            ..
        } if last_key == expected && record_offset.is_none() => *record_offset = Some(0),
        _ => {
            return Err(ReplicatorError::checkpoint(
                "expected an S3 object boundary with the specified key",
            ))
        }
    }
    record.batch_seq = record
        .batch_seq
        .checked_add(1)
        .ok_or_else(|| ReplicatorError::checkpoint("batch sequence exhausted"))?;
    record.updated_at_epoch_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| ReplicatorError::checkpoint(e.to_string()))?
        .as_millis() as i64;
    store.save(&record).await
}

async fn execute_checkpoint_reset(args: &CheckpointResetArgs) -> Result<()> {
    if !args.yes {
        return Err(ReplicatorError::config(
            "checkpoint reset requires --yes confirmation flag",
        ));
    }
    let store = FileCheckpointStore::new(&args.path);
    store.reset().await
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};

    use replicator_core::{
        CheckpointRecord, EngineKind, ErrorKind, SourcePosition, CHECKPOINT_SCHEMA_VERSION,
    };
    use replicator_engine::compute_checkpoint_crc32;

    use super::*;

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(prefix: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(1);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let pid = std::process::id();
            let path = std::env::temp_dir().join(format!("replicator_cli_{prefix}_{pid}_{n}"));
            fs::create_dir_all(&path).expect("create temp dir");
            Self { path }
        }

        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn sample_checkpoint_record(batch_seq: u64) -> CheckpointRecord {
        let mut rec = CheckpointRecord {
            schema_version: CHECKPOINT_SCHEMA_VERSION,
            pipeline_id: "cli-test-pipe".to_string(),
            batch_seq,
            position: SourcePosition::PostgresLsn {
                commit_lsn: 0x1000,
                op_seq_in_tx: 2,
                slot: "rep_slot".to_string(),
            },
            events_applied: batch_seq * 10,
            updated_at_epoch_ms: 1_700_000_000_000,
            crc32: 0,
        };
        rec.crc32 = compute_checkpoint_crc32(&rec);
        rec
    }

    #[test]
    fn cli_parses_all_subcommands_and_flags() {
        let cli_run = Cli::try_parse_from([
            "rust-db-replicator",
            "run",
            "--config",
            "pipeline.toml",
            "--once",
            "--max-batches",
            "4",
        ])
        .unwrap();
        match cli_run.command {
            Commands::Run(args) => {
                assert_eq!(args.config, Some(PathBuf::from("pipeline.toml")));
                assert!(args.once);
                assert_eq!(args.max_batches, Some(4));
            }
            other => panic!("expected Run, got {other:?}"),
        }

        let cli_validate = Cli::try_parse_from([
            "rust-db-replicator",
            "validate",
            "--config",
            "cfg/pipe.toml",
        ])
        .unwrap();
        match cli_validate.command {
            Commands::Validate(args) => {
                assert_eq!(args.config, PathBuf::from("cfg/pipe.toml"));
            }
            other => panic!("expected Validate, got {other:?}"),
        }

        let cli_inspect = Cli::try_parse_from([
            "rust-db-replicator",
            "checkpoint",
            "inspect",
            "--path",
            "cp.json",
        ])
        .unwrap();
        match cli_inspect.command {
            Commands::Checkpoint {
                action: CheckpointAction::Inspect(args),
            } => {
                assert_eq!(args.path, PathBuf::from("cp.json"));
            }
            other => panic!("expected Checkpoint Inspect, got {other:?}"),
        }

        let cli_reset_yes = Cli::try_parse_from([
            "rust-db-replicator",
            "checkpoint",
            "reset",
            "--path",
            "cp.json",
            "--yes",
        ])
        .unwrap();
        match cli_reset_yes.command {
            Commands::Checkpoint {
                action: CheckpointAction::Reset(args),
            } => {
                assert_eq!(args.path, PathBuf::from("cp.json"));
                assert!(args.yes);
            }
            other => panic!("expected Checkpoint Reset, got {other:?}"),
        }

        let cli_reset_no_yes = Cli::try_parse_from([
            "rust-db-replicator",
            "checkpoint",
            "reset",
            "--path",
            "cp.json",
        ])
        .unwrap();
        match cli_reset_no_yes.command {
            Commands::Checkpoint {
                action: CheckpointAction::Reset(args),
            } => {
                assert!(!args.yes);
            }
            other => panic!("expected Checkpoint Reset, got {other:?}"),
        }

        assert!(Cli::try_parse_from(["rust-db-replicator", "run"]).is_err());
        assert!(Cli::try_parse_from(["rust-db-replicator", "unknown"]).is_err());
    }

    #[test]
    fn run_helpers_compute_max_batches_and_auto_create_target() {
        assert_eq!(effective_max_batches(false, None), None);
        assert_eq!(effective_max_batches(true, None), Some(1));
        assert_eq!(effective_max_batches(false, Some(7)), Some(7));
        assert_eq!(effective_max_batches(true, Some(7)), Some(7));

        let stats = PipelineStats {
            batches_committed: 2,
            events_applied: 50,
            last_position: Some(SourcePosition::PostgresLsn {
                commit_lsn: 4096,
                op_seq_in_tx: 0,
                slot: "slot1".to_string(),
            }),
            stop_reason: PipelineStopReason::MaxBatchesReached,
        };
        let summary_json = format_run_summary("pipe-a", &stats).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&summary_json).unwrap();
        assert_eq!(parsed["pipeline_id"], "pipe-a");
        assert_eq!(parsed["batches_committed"], 2);
        assert_eq!(parsed["events_applied"], 50);
        assert_eq!(parsed["stop_reason"], "MaxBatchesReached");
        assert!(parsed["last_position"].is_object());

        let pg_target = TargetConfig::Postgres(replicator_core::PostgresTargetConfig {
            connection_string: Some("host=localhost dbname=app".to_string()),
            host: None,
            port: None,
            database: None,
            username: None,
            password: None,
            default_schema: None,
            auto_create_target: true,
            max_params_per_stmt: 1000,
            tls: Default::default(),
        });
        assert!(target_auto_create(&pg_target));

        let cb_target = TargetConfig::Couchbase(replicator_core::CouchbaseTargetConfig {
            connection_string: "couchbase://localhost".to_string(),
            bucket: "default".to_string(),
            username: "admin".to_string(),
            password: "pass".to_string(),
            scope: None,
            collection: None,
            max_concurrency: 4,
            tls: Default::default(),
        });
        assert!(!target_auto_create(&cb_target));
    }

    #[test]
    fn validate_command_succeeds_on_valid_config_and_rejects_invalid() {
        let dir = TempDir::new("validate");
        let valid_path = dir.path().join("valid.toml");
        let valid_toml = r#"
pipeline_id = "pg-to-mongo"

[engine]
batch_size = 100
batch_timeout_ms = 200

[checkpoint]
path = "cp.json"

[source]
engine = "postgres"
connection_string = "host=localhost dbname=src user=rep"
slot_name = "rep_slot"
publication_name = "rep_pub"

[target]
engine = "mongodb"
uri = "mongodb://localhost:27017"
database = "dst"
auto_create_target = true

[[mappings]]
source_namespace = "public"
source_name = "orders"
target_namespace = "dst"
target_name = "orders"
"#;
        fs::write(&valid_path, valid_toml).unwrap();

        let output = execute_validate(&ValidateArgs {
            config: valid_path.clone(),
        })
        .unwrap();
        let json: serde_json::Value = serde_json::from_str(&output).unwrap();
        assert_eq!(json["pipeline_id"], "pg-to-mongo");
        assert_eq!(json["source"], EngineKind::Postgres.as_str());
        assert_eq!(json["target"], EngineKind::MongoDb.as_str());
        assert_eq!(json["direction"], "R2D");
        assert_eq!(json["mappings"].as_array().unwrap().len(), 1);
        assert_eq!(json["mappings"][0]["source_name"], "orders");

        let invalid_path = dir.path().join("invalid.toml");
        fs::write(
            &invalid_path,
            valid_toml.replace("batch_size = 100", "batch_size = 0"),
        )
        .unwrap();
        let err = execute_validate(&ValidateArgs {
            config: invalid_path,
        })
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Config);

        let missing_err = execute_validate(&ValidateArgs {
            config: dir.path().join("does_not_exist.toml"),
        })
        .unwrap_err();
        assert_eq!(missing_err.kind(), ErrorKind::Config);
    }

    #[tokio::test]
    async fn replay_requires_an_exact_s3_boundary_and_retains_backup() {
        let dir = TempDir::new("replay");
        let path = dir.path().join("cp.json");
        let store = FileCheckpointStore::new(&path);
        let mut old = sample_checkpoint_record(4);
        old.position = SourcePosition::S3Object {
            bucket: "lake".into(),
            last_key: "orders".into(),
            last_seq: 23,
            record_offset: None,
        };
        store.save(&old).await.unwrap();
        assert!(replay_s3_object(path.clone(), "orders", false)
            .await
            .is_err());
        assert!(replay_s3_object(path.clone(), "other", true).await.is_err());
        replay_s3_object(path.clone(), "orders", true)
            .await
            .unwrap();
        assert!(replay_s3_object(path.clone(), "orders", true)
            .await
            .is_err());
        let saved = store.load().await.unwrap().unwrap();
        assert_eq!(saved.batch_seq, 5);
        assert!(matches!(
            saved.position,
            SourcePosition::S3Object {
                record_offset: Some(0),
                last_seq: 23,
                ..
            }
        ));
        let backup = FileCheckpointStore::new(dir.path().join("cp.json.bak"));
        assert_eq!(backup.load().await.unwrap().unwrap().position, old.position);
    }

    #[tokio::test]
    async fn checkpoint_inspect_and_reset_handle_crc_missing_and_yes_flag() {
        let dir = TempDir::new("cp_cmd");
        let cp_path = dir.path().join("checkpoint.json");

        // Absent checkpoint reports "No checkpoint found"
        let empty_out = execute_checkpoint_inspect(&CheckpointInspectArgs {
            path: cp_path.clone(),
        })
        .await
        .unwrap();
        assert_eq!(empty_out, "No checkpoint found");

        // Save 2 records so both primary and .bak exist
        let store = FileCheckpointStore::new(&cp_path);
        store.save(&sample_checkpoint_record(1)).await.unwrap();
        let rec2 = sample_checkpoint_record(2);
        store.save(&rec2).await.unwrap();

        // Inspect verifies CRC32 and prints formatted JSON
        let inspect_out = execute_checkpoint_inspect(&CheckpointInspectArgs {
            path: cp_path.clone(),
        })
        .await
        .unwrap();
        let parsed: CheckpointRecord = serde_json::from_str(&inspect_out).unwrap();
        assert_eq!(parsed, rec2);

        // Create stray .bak.tmp and .tmp.* files alongside primary and .bak
        let bak_path = PathBuf::from(format!("{}.bak", cp_path.display()));
        let bak_tmp_path = PathBuf::from(format!("{}.bak.tmp", cp_path.display()));
        let stray_tmp_path = PathBuf::from(format!("{}.tmp.1234.1", cp_path.display()));
        fs::write(&bak_tmp_path, b"stale").unwrap();
        fs::write(&stray_tmp_path, b"stale").unwrap();
        assert!(cp_path.exists());
        assert!(bak_path.exists());

        // Reset without --yes fails and preserves checkpoint files
        let reset_err = execute_checkpoint_reset(&CheckpointResetArgs {
            path: cp_path.clone(),
            yes: false,
        })
        .await
        .unwrap_err();
        assert_eq!(reset_err.kind(), ErrorKind::Config);
        assert!(cp_path.exists());
        assert!(bak_path.exists());

        // Reset with --yes removes primary, .bak, .bak.tmp, and .tmp.*
        execute_checkpoint_reset(&CheckpointResetArgs {
            path: cp_path.clone(),
            yes: true,
        })
        .await
        .unwrap();
        assert!(!cp_path.exists());
        assert!(!bak_path.exists());
        assert_eq!(
            fs::symlink_metadata(&bak_tmp_path).unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
        assert!(!stray_tmp_path.exists());

        // Corrupt primary without backup fails inspect with CheckpointCorruption
        fs::write(&cp_path, b"{corrupt json").unwrap();
        let corrupt_err = execute_checkpoint_inspect(&CheckpointInspectArgs {
            path: cp_path.clone(),
        })
        .await
        .unwrap_err();
        assert_eq!(corrupt_err.kind(), ErrorKind::CheckpointCorruption);
    }
}
