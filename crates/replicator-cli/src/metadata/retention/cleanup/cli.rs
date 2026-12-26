use super::{status, Change, Confirmation, Error, Hold, MetadataConfig, Release, Result, Settings};
use clap::Subcommand;
use serde_json::Value;

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Show the cleanup policy version, active holds and last batch result.
    Status,
    /// Count old, verified PostgreSQL copies without changing data.
    Preview {
        #[arg(long)]
        days: Option<i32>,
    },
    /// Configure automatic deletion of verified PostgreSQL archive copies.
    Configure {
        #[arg(long)]
        expected_version: i64,
        #[arg(long, action = clap::ArgAction::Set)]
        enabled: bool,
        #[arg(long)]
        days: i32,
    },
    /// Re-verify one previewed batch and permanently remove its eligible PostgreSQL rows.
    Run {
        #[arg(long)]
        expected_version: i64,
        #[arg(long)]
        batch_id: i64,
        #[arg(long)]
        records: i64,
        #[arg(long, required = true)]
        confirm: bool,
    },
    /// Exempt matching PostgreSQL archive rows from cleanup until released.
    Hold {
        #[arg(long)]
        expected_version: i64,
        #[arg(long, value_parser = ["all", "audit", "runs", "job"])]
        scope: String,
        #[arg(long)]
        job: Option<String>,
        #[arg(long)]
        case_ref: String,
    },
    /// Release an active hold by its ID.
    Release {
        #[arg(long)]
        expected_version: i64,
        #[arg(long)]
        id: i64,
    },
}
pub(crate) async fn execute(db: &MetadataConfig, command: Command) -> Result<Value> {
    let change = match command {
        Command::Status => return status(&db.connect().await?).await,
        Command::Preview { days } => return db.preview_cleanup(None, days).await,
        Command::Run {
            expected_version: version,
            batch_id,
            records,
            confirm: _,
        } => {
            return db
                .cleanup_batch(
                    Some(Confirmation {
                        version,
                        batch_id,
                        records,
                    }),
                    "cli",
                )
                .await?
                .ok_or(Error::Conflict);
        }
        Command::Configure {
            expected_version: version,
            enabled,
            days,
        } => Change::Configure(Settings {
            version,
            enabled,
            days,
        }),
        Command::Hold {
            expected_version: version,
            scope,
            job,
            case_ref,
        } => Change::Hold(Hold {
            version,
            scope,
            job_id: job,
            case_ref,
        }),
        Command::Release {
            expected_version: version,
            id,
        } => Change::Release(Release { version, id }),
    };
    db.change_cleanup(change, "cli").await
}
