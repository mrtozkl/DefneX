//! Offline verification. The original files are never opened for writing.
use crate::settings::{path_key, sibling};
use clap::Args;
use replicator_core::{
    parse_env_file, PipelineConfig, ReplicatorError, Result, SourceConfig, SourcePosition,
    WorkspaceConfig,
};
use replicator_engine::checkpoint::validate_checkpoint_bytes;
use serde_json::json;
use std::{
    collections::BTreeSet,
    fs,
    io::Write,
    path::{Path, PathBuf},
};

#[derive(Debug, Args)]
pub struct UpgradeArgs {
    /// Single pipeline TOML. Use the same working directory as the running service.
    #[arg(
        long,
        required_unless_present = "workspace",
        conflicts_with = "workspace"
    )]
    config: Option<PathBuf>,
    /// Multi-job workspace TOML. Includes paused jobs.
    #[arg(long, required_unless_present = "config")]
    workspace: Option<PathBuf>,
    /// Only inspect this job's checkpoint, for example on a dedicated worker volume.
    #[arg(long, requires = "workspace")]
    job: Option<String>,
    /// Local secrets file, if used. External references still need their original providers.
    #[arg(long)]
    secrets: Option<PathBuf>,
    /// Reject jobs without a saved cursor (including new jobs).
    #[arg(long)]
    require_checkpoints: bool,
    /// Save the original files in a new directory after validation. Stop writers first.
    #[arg(long)]
    backup_dir: Option<PathBuf>,
}

struct Snapshot {
    source: PathBuf,
    name: String,
    bytes: Vec<u8>,
}

fn copy_private(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut options = fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

fn backup(dir: &Path, files: &[Snapshot]) -> Result<()> {
    let builder = fs::DirBuilder::new();
    #[cfg(unix)]
    let builder = {
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = builder;
        builder.mode(0o700);
        builder
    };
    builder
        .create(dir)
        .map_err(|e| ReplicatorError::config(format!("backup must be a new directory: {e}")))?;
    let mut manifest = Vec::new();
    for file in files {
        copy_private(&dir.join(&file.name), &file.bytes)?;
        manifest.push(json!({"file":file.name,"original":file.source}));
    }
    // A missing manifest indicates an incomplete backup.
    copy_private(
        &dir.join("manifest.json"),
        &serde_json::to_vec_pretty(&json!({
            "working_directory":std::env::current_dir()?, "files":manifest,
        }))?,
    )?;
    #[cfg(unix)]
    fs::File::open(dir)?.sync_all()?;
    Ok(())
}

fn verify_cursor(cfg: &PipelineConfig, bytes: &[u8]) -> Result<u64> {
    let cp = validate_checkpoint_bytes(bytes, "upgrade")?;
    verify_source(cfg, &cp)?;
    Ok(cp.batch_seq)
}

pub(crate) fn verify_source(
    cfg: &PipelineConfig,
    cp: &replicator_core::CheckpointRecord,
) -> Result<()> {
    if cp.pipeline_id != cfg.pipeline_id || cp.position.engine() != cfg.source_engine() {
        return Err(ReplicatorError::checkpoint(format!(
            "checkpoint does not belong to job '{}'",
            cfg.pipeline_id
        )));
    }
    let correct = match (&cfg.source, &cp.position) {
        (SourceConfig::Postgres(source), SourcePosition::PostgresLsn { slot, .. }) => {
            source.slot_name == *slot
        }
        (SourceConfig::Kafka(source), SourcePosition::KafkaOffset { topic, .. }) => {
            source.topic == *topic
        }
        (SourceConfig::S3(source), SourcePosition::S3Object { bucket, .. }) => {
            source.bucket == *bucket
        }
        _ => true,
    };
    if !correct {
        return Err(ReplicatorError::checkpoint(format!(
            "checkpoint source mismatch for '{}'",
            cfg.pipeline_id
        )));
    }
    Ok(())
}

pub fn run(args: UpgradeArgs) -> Result<String> {
    let path = args
        .config
        .as_ref()
        .or(args.workspace.as_ref())
        .ok_or_else(|| ReplicatorError::config("choose a config or workspace"))?;
    let input = fs::read_to_string(path)?;
    let mut files = Vec::new();
    let secrets = if let Some(path) = args.secrets {
        let raw = fs::read_to_string(&path)?;
        let map = parse_env_file(&raw);
        files.push(Snapshot {
            source: path,
            name: "secrets.env".into(),
            bytes: raw.into_bytes(),
        });
        map
    } else {
        Default::default()
    };
    let lookup = |k: &str| secrets.get(k).cloned().or_else(|| std::env::var(k).ok());
    let pipelines = if args.workspace.is_some() {
        let mut ws = WorkspaceConfig::from_toml_str_unresolved(&input)?;
        ws.resolve_secrets_with(&lookup)?;
        ws.validate()?;
        if let Some(id) = args.job {
            vec![ws.build_pipeline_config(&id)?]
        } else {
            ws.jobs
                .iter()
                .map(|j| ws.build_pipeline_config(&j.job_id))
                .collect::<Result<Vec<_>>>()?
        }
    } else {
        vec![PipelineConfig::from_toml_str_with_lookup(&input, &lookup)?]
    };
    files.push(Snapshot {
        source: path.clone(),
        name: "config.toml".into(),
        bytes: input.into_bytes(),
    });
    let mut seen = BTreeSet::new();
    for file in &files {
        if !seen.insert(path_key(&file.source)?) {
            return Err(ReplicatorError::config("settings paths overlap"));
        }
    }
    let mut jobs = Vec::new();
    for (i, cfg) in pipelines.iter().enumerate() {
        let path = &cfg.checkpoint.path;
        let bak = sibling(path, ".bak");
        let mut batch = None;
        let mut status = "missing";
        for (candidate, suffix, label) in [(path, "", "primary"), (&bak, ".bak", "backup")] {
            if !seen.insert(path_key(candidate)?) {
                return Err(ReplicatorError::config("overlapping checkpoint paths"));
            }
            let bytes = match fs::read(candidate) {
                Ok(bytes) => bytes,
                Err(e)
                    if e.kind() == std::io::ErrorKind::NotFound
                        && fs::symlink_metadata(candidate).is_err() =>
                {
                    continue
                }
                Err(e) => return Err(e.into()),
            };
            if batch.is_none() {
                batch = Some(verify_cursor(cfg, &bytes)?);
                status = label;
            }
            files.push(Snapshot {
                source: candidate.clone(),
                name: format!("checkpoint-{i}.json{suffix}"),
                bytes,
            });
        }
        if batch.is_none() && args.require_checkpoints {
            return Err(ReplicatorError::checkpoint(format!(
                "missing checkpoint for '{}'",
                cfg.pipeline_id
            )));
        }
        jobs.push(json!({"job":cfg.pipeline_id,"checkpoint_path":path,"resume_from":status,"batch_seq":batch}));
    }
    if let Some(dir) = &args.backup_dir {
        backup(dir, &files)?;
    }
    Ok(serde_json::to_string_pretty(
        &json!({"config":path,"jobs":jobs,"backup_dir":args.backup_dir}),
    )?)
}
