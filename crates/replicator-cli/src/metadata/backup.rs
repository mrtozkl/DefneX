//! Off-site logical backups are independent of the optional log exporter.
//! No source-side catalog is needed when restoring after losing PostgreSQL.
mod jobs;
mod objects;
mod postgres;
pub(crate) use jobs::Request;

use super::{sql, MetadataConfig};
use chrono::Utc;
use clap::Subcommand;
use replicator_connectors::s3::archive::ArchiveStore;
use replicator_core::{ReplicatorError, Result};
use serde_json::Value;
use std::time::Duration;

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Upload a consistent custom-format dump of the defnex schema.
    Run,
    /// Serve console backup and recovery requests without a recurring schedule.
    Serve,
    /// Back up immediately and repeat after each interval. Exit on error for the supervisor.
    Watch {
        #[arg(long, default_value_t = 1440, value_parser = clap::value_parser!(u32).range(1..=10080))]
        interval_minutes: u32,
    },
    /// Verify the manifest and every part, then decode without accessing a database.
    Verify {
        #[arg(long)]
        id: String,
    },
    /// Restore a trusted backup into a new, empty database. Timers stay disabled.
    Restore {
        #[arg(long)]
        id: String,
        #[arg(long)]
        confirm_empty_database: String,
    },
}

fn database() -> Result<MetadataConfig> {
    MetadataConfig::from_env()?.ok_or_else(|| {
        ReplicatorError::config("Configure the PostgreSQL endpoint using DEFNEX_METADATA_*")
    })
}

async fn run(store: &ArchiveStore) -> Result<Value> {
    let config = database()?;
    let client = config.connect().await?;
    // The session lock is released automatically if the command exits.
    let acquired: bool =
        sql(client.query_one("SELECT pg_try_advisory_lock(160370004::bigint)", &[]))
            .await?
            .get(0);
    if !acquired {
        return Err(ReplicatorError::transient(
            "Another management backup is in progress",
        ));
    }
    config.check().await?;
    let started_at = Utc::now();
    let mut dump = postgres::dump(&config).await?;
    // Prove all custom archive data can be decoded before publishing a receipt.
    postgres::decode(dump.try_clone()?, None).await?;
    std::io::Seek::rewind(&mut dump)?;
    if client.is_closed() {
        return Err(ReplicatorError::transient("Lost PostgreSQL backup session"));
    }
    objects::publish(store, dump, started_at).await
}

async fn recover(
    store: &ArchiveStore,
    target: &MetadataConfig,
    confirmed: &str,
    id: &str,
) -> Result<Value> {
    postgres::check_target(target, confirmed).await?;
    let (dump, mut summary) = objects::fetch(store, id).await?;
    let schema = summary["schema_version"]
        .as_i64()
        .ok_or_else(|| ReplicatorError::fatal("Missing backup schema"))?;
    postgres::restore(target, confirmed, dump, schema).await?;
    summary["restored"] = Value::Bool(true);
    summary["schedules_enabled"] = Value::Bool(false);
    Ok(summary)
}

pub(super) async fn execute(command: Command) -> Result<()> {
    let store = ArchiveStore::backup_from_env()?;
    let result = match command {
        Command::Run => {
            let result = run(&store).await;
            if jobs::record(&store, &result, "cli").await.is_err() {
                eprintln!("Warning: could not record the backup result in the management console");
            }
            result?
        }
        Command::Serve => return jobs::serve(&store, None).await,
        Command::Watch { interval_minutes } => {
            return jobs::serve(
                &store,
                Some(Duration::from_secs(u64::from(interval_minutes) * 60)),
            )
            .await
        }
        Command::Verify { id } => {
            let (dump, summary) = objects::fetch(&store, &id).await?;
            postgres::decode(dump, None).await?;
            summary
        }
        Command::Restore {
            id,
            confirm_empty_database,
        } => {
            let target = database()?;
            recover(&store, &target, &confirm_empty_database, &id).await?
        }
    };
    println!("{result}");
    Ok(())
}
