//! Offline recovery for a stopped worker, using its own configuration and volume.
use super::*;
use replicator_engine::dlq::{environment_key, Queue};

#[derive(Debug, Args)]
pub struct DlqArgs {
    #[arg(long,required_unless_present="job",conflicts_with_all=["job","workspace"])]
    config: Option<PathBuf>,
    #[arg(long, requires = "job")]
    workspace: Option<PathBuf>,
    /// The current management workspace is used when --workspace is omitted.
    #[arg(long)]
    job: Option<String>,
    #[arg(long)]
    secrets: Option<PathBuf>,
    #[command(subcommand)]
    action: Action,
}

#[derive(Debug, Subcommand)]
enum Action {
    /// List encrypted records without exposing rows, keys or driver messages.
    Inspect,
    /// Convert an offline plaintext JSONL file to a new encrypted queue.
    ImportLegacy {
        #[arg(long)]
        input: PathBuf,
    },
    /// Re-encrypt into a new directory with DEFNEX_DLQ_NEW_KEY.
    RotateKey {
        #[arg(long)]
        output: PathBuf,
    },
    /// Apply just the oldest pending batch to the configured target.
    Replay {
        #[arg(long)]
        confirm_id: String,
    },
    /// Confirm the observed result of an uncertain write after manual reconciliation.
    Resolve {
        #[arg(long)]
        confirm_id: String,
        #[arg(long, value_enum)]
        outcome: Outcome,
    },
    /// Preview removal of applied records. Add --execute to remove eligible files.
    Prune {
        #[arg(long,default_value_t=30,value_parser=clap::value_parser!(u32).range(1..))]
        older_than_days: u32,
        #[arg(long)]
        execute: bool,
    },
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
enum Outcome {
    Applied,
    Retry,
}

pub async fn execute(args: DlqArgs) -> Result<()> {
    let secrets = match &args.secrets {
        Some(path) => parse_env_file(&std::fs::read_to_string(path)?),
        None => Default::default(),
    };
    let lookup = |k: &str| secrets.get(k).cloned().or_else(|| std::env::var(k).ok());
    let cfg = match (args.config, args.workspace, args.job) {
        (Some(path), None, None) => PipelineConfig::from_toml_file_with_lookup(path, &lookup)?,
        (None, Some(path), Some(job)) => {
            WorkspaceConfig::from_toml_file_with_lookup(path, &lookup)?
                .build_pipeline_config(&job)?
        }
        (None, None, Some(job)) => {
            let db = metadata::MetadataConfig::from_env()?.ok_or_else(|| {
                ReplicatorError::config("Set management PostgreSQL or supply --workspace")
            })?;
            db.workspace()
                .await?
                .pipeline(
                    &job,
                    args.secrets
                        .as_deref()
                        .unwrap_or(std::path::Path::new("secrets.env")),
                )
                .await?
        }
        _ => return Err(ReplicatorError::config("Supply --config or --job")),
    };
    let queue = Queue::open(&cfg.engine.dlq, &cfg.pipeline_id, environment_key()?)?;
    let result = match args.action {
        Action::ImportLegacy { input } => {
            json!({"imported":queue.import_legacy(&input,cfg.source_engine(),cfg.target_engine())?,"state":"uncertain"})
        }
        Action::RotateKey { output } => {
            json!({"rotated":queue.rotate_key(&output)?,"switched":false})
        }
        Action::Inspect => json!({"pipeline_id":cfg.pipeline_id,"records":queue.inspect()?}),
        Action::Replay { confirm_id } => {
            if cfg.engine.target_fencing || cfg.engine.delivery_guard || cfg.engine.catalog_guard {
                return Err(ReplicatorError::config(
                    "offline DLQ replay cannot acquire a worker fence",
                ));
            }
            let mapper = SchemaMapper::new(cfg.source_engine(), cfg.target_engine(), cfg.mappings);
            let writer = ConnectorRegistry::create_target(&cfg.target).await?;
            json!(queue.replay(&confirm_id, &mapper, writer.as_ref()).await?)
        }
        Action::Resolve {
            confirm_id,
            outcome,
        } => json!(queue.resolve(&confirm_id, matches!(outcome, Outcome::Applied))?),
        Action::Prune {
            older_than_days,
            execute,
        } => json!({"eligible":queue.prune(older_than_days,execute)?,"executed":execute}),
    };
    println!("{result}");
    Ok(())
}
