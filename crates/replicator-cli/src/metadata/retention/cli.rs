use super::{cleanup, policy, Error, MetadataConfig, Policy, Trigger};
use clap::{Args, Subcommand};
use serde_json::json;

#[derive(Debug, Args)]
pub(crate) struct Windows {
    /// Archive audit events older than this many days (1 to 36500).
    #[arg(long)]
    audit_days: Option<i32>,
    /// Archive finished runs older than this many days, except the newest per job.
    #[arg(long)]
    run_days: Option<i32>,
}

impl Windows {
    fn apply(self, mut policy: Policy) -> Policy {
        policy.audit_days = self.audit_days.unwrap_or(policy.audit_days);
        policy.run_days = self.run_days.unwrap_or(policy.run_days);
        policy
    }
}

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Show policy, schedule, storage usage and latest batch result.
    Status,
    /// Count all eligible records without moving them or saving changes.
    Preview {
        #[command(flatten)]
        windows: Windows,
    },
    /// Update the stored policy. Enabling it makes the first batch due immediately.
    Configure {
        #[arg(long)]
        expected_version: i64,
        #[arg(long, action = clap::ArgAction::Set)]
        enabled: Option<bool>,
        #[command(flatten)]
        windows: Windows,
        /// Maximum rows per category per batch (1 to 10000).
        #[arg(long)]
        batch_size: Option<i64>,
        #[arg(long)]
        interval_minutes: Option<i32>,
        /// Warn when combined live and archived storage reaches this many MiB.
        #[arg(long)]
        warn_mib: Option<i32>,
    },
    /// Move one batch using the saved policy, even when scheduling is disabled.
    Archive {
        #[arg(long)]
        expected_version: i64,
    },
    /// Copy up to one PostgreSQL archive batch per category to the configured S3 destination.
    Export {
        #[arg(long)]
        expected_version: i64,
    },
    /// Inspect the latest 100 external batches for this destination.
    Objects,
    /// Read a previously verified object again and check its length and SHA-256.
    Verify {
        #[arg(long)]
        batch_id: i64,
    },
    /// Manage PostgreSQL archive cleanup and legal holds.
    Cleanup {
        #[command(subcommand)]
        command: cleanup::Command,
    },
    /// Run due archive, export and cleanup batches without a console.
    Tick,
}

pub(crate) async fn execute(db: &MetadataConfig, command: Command) -> replicator_core::Result<()> {
    crate::init_tracing();
    let output = match command {
        Command::Status => db.retention_status().await?,
        Command::Preview { windows } => {
            let current = policy(&db.connect().await?).await?;
            db.preview_retention(windows.apply(current)).await?
        }
        Command::Configure {
            expected_version,
            enabled,
            windows,
            batch_size,
            interval_minutes,
            warn_mib,
        } => {
            let current = policy(&db.connect().await?).await?;
            if expected_version != current.version {
                return Err(Error::Conflict.into());
            }
            let next = Policy {
                enabled: enabled.unwrap_or(current.enabled),
                batch_size: batch_size.unwrap_or(current.batch_size),
                interval_minutes: interval_minutes.unwrap_or(current.interval_minutes),
                warn_mib: warn_mib.unwrap_or(current.warn_mib),
                ..windows.apply(current)
            };
            if next == current {
                return Err(Error::Invalid("No changes to the retention policy.").into());
            }
            db.save_retention(next, "cli").await?
        }
        Command::Archive { expected_version } => db
            .archive_logs(Trigger::Cli(expected_version))
            .await?
            .ok_or(Error::Conflict)?,
        Command::Export { expected_version } => db
            .export_logs(Trigger::Cli(expected_version))
            .await?
            .ok_or(Error::Conflict)?,
        Command::Objects => db.export_receipts().await?,
        Command::Verify { batch_id } => db.verify_export(batch_id).await?,
        Command::Cleanup { command } => cleanup::execute(db, command).await?,
        Command::Tick => {
            let local = db.archive_logs(Trigger::Scheduled).await?;
            let external = db.export_logs(Trigger::Scheduled).await?;
            match db.cleanup_batch(None, "scheduler").await? {
                Some(cleanup) => json!({"local":local,"external":external,"cleanup":cleanup}),
                None => match external {
                    Some(external) => json!({"local":local,"external":external}),
                    None => local.unwrap_or_else(|| json!({"skipped":true})),
                },
            }
        }
    };
    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(())
}
