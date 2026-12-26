//! Scheduled and manual maintenance share a policy row and one transaction per batch.
pub(crate) mod cleanup;
mod cli;
mod external;
mod inspect;
mod pack;
#[cfg(test)]
pub(super) mod tests;

use super::{archive, sql, MetadataConfig, ReplicatorError};
pub(crate) use cli::{execute, Command};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio_postgres::{Client, GenericClient, Row};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Policy {
    pub(crate) version: i64,
    pub(crate) enabled: bool,
    pub(crate) audit_days: i32,
    pub(crate) run_days: i32,
    pub(crate) batch_size: i64,
    pub(crate) interval_minutes: i32,
    pub(crate) warn_mib: i32,
}

#[derive(Debug)]
pub(crate) enum Error {
    Invalid(&'static str),
    Conflict,
    Store(ReplicatorError),
}

impl From<ReplicatorError> for Error {
    fn from(value: ReplicatorError) -> Self {
        Self::Store(value)
    }
}

impl From<Error> for ReplicatorError {
    fn from(value: Error) -> Self {
        match value {
            Error::Invalid(msg) => Self::config(msg),
            Error::Conflict => {
                Self::checkpoint("Retention policy changed or is busy. Reload and retry.")
            }
            Error::Store(e) => e,
        }
    }
}

type Result<T> = std::result::Result<T, Error>;

impl Policy {
    fn from_row(row: &Row) -> Self {
        Self {
            version: row.get("version"),
            enabled: row.get("enabled"),
            audit_days: row.get("audit_days"),
            run_days: row.get("run_days"),
            batch_size: row.get("batch_size"),
            interval_minutes: row.get("interval_minutes"),
            warn_mib: row.get("warn_mib"),
        }
    }

    fn validate(&self) -> Result<()> {
        if self.version < 1 {
            return Err(Error::Invalid(
                "A positive retention policy version is required.",
            ));
        }
        if !(1..=36500).contains(&self.audit_days) || !(1..=36500).contains(&self.run_days) {
            return Err(Error::Invalid(
                "Retention must be between 1 and 36500 days.",
            ));
        }
        if !(1..=10000).contains(&self.batch_size) {
            return Err(Error::Invalid("Batch size must be between 1 and 10000."));
        }
        if !(1..=10080).contains(&self.interval_minutes) {
            return Err(Error::Invalid(
                "Interval must be between 1 and 10080 minutes.",
            ));
        }
        if !(1..=1048576).contains(&self.warn_mib) {
            return Err(Error::Invalid(
                "Warning size must be between 1 and 1048576 MiB.",
            ));
        }
        Ok(())
    }

    fn warning(&self, bytes: i64) -> bool {
        bytes >= i64::from(self.warn_mib) * 1024 * 1024
    }
}

async fn policy(client: &impl GenericClient) -> Result<Policy> {
    let row =
        sql(client.query_one("SELECT * FROM defnex.retention_policy WHERE singleton", &[])).await?;
    Ok(Policy::from_row(&row))
}

async fn status(client: &impl GenericClient) -> Result<Value> {
    let row = sql(client.query_one(
        "SELECT p.*, to_jsonb(p)->>'last_run_at' AS last_time,
         to_jsonb(p)->>'next_run_at' AS next_time, to_jsonb(p)->>'updated_at' AS update_time
         FROM defnex.retention_policy p WHERE singleton",
        &[],
    ))
    .await?;
    let p = Policy::from_row(&row);
    let storage = archive::stats(client).await?;
    let external = external::status(client).await?;
    let cleanup = cleanup::status(client).await?;
    let bytes = storage["hot_bytes"].as_i64().unwrap_or_default()
        + storage["archive_bytes"].as_i64().unwrap_or_default();
    Ok(json!({
        "policy": p, "storage": storage, "warning": p.warning(bytes), "external":external,"cleanup":cleanup,
        "last_run_at": row.get::<_, Option<String>>("last_time"),
        "next_run_at": row.get::<_, Option<String>>("next_time"),
        "updated_at": row.get::<_, String>("update_time"),
        "updated_by": row.get::<_, String>("updated_by"),
        "last_error": row.get::<_, Option<String>>("last_error"),
        "last_audit": row.get::<_, i64>("last_audit"),
        "last_runs": row.get::<_, i64>("last_runs"),
    }))
}

fn counts((events, runs): (i64, i64)) -> Value {
    json!({"audit_events":events, "runs":runs})
}

/// Background tasks, CLI actions and destructive operations use this journal.
async fn journal(
    client: &impl GenericClient,
    actor: &str,
    action: &str,
    data: Value,
    failed: bool,
) -> Result<()> {
    let now = chrono::Utc::now();
    let line = json!({
        "type":"defnex.audit", "timestamp_ms":now.timestamp_millis(), "timestamp":now,
        "actor":actor, "provider":"internal", "role":"maintenance", "action":action,
        "permission":null,"authorization":[], "method":"INTERNAL","route":"metadata retention",
        "job_id":null, "target":data,"resources":{},"changes":[],
        "status":if failed {503} else {200}, "outcome":if failed {"failed"} else {"success"},
    })
    .to_string();
    sql(client.execute(
        "INSERT INTO defnex.audit_events(payload) VALUES ($1)",
        &[&line],
    ))
    .await?;
    Ok(())
}

#[derive(Clone, Copy)]
pub(crate) enum Trigger {
    Scheduled,
    Console(i64),
    Cli(i64),
}

impl MetadataConfig {
    pub(crate) async fn retention_status(&self) -> Result<Value> {
        status(&self.connect().await?).await
    }

    pub(crate) async fn preview_retention(&self, p: Policy) -> Result<Value> {
        p.validate()?;
        let client = self.connect().await?;
        if policy(&client).await?.version != p.version {
            return Err(Error::Conflict);
        }
        Ok(counts(
            archive::preview(&client, p.audit_days, p.run_days).await?,
        ))
    }

    pub(crate) async fn save_retention(&self, p: Policy, actor: &str) -> Result<Value> {
        p.validate()?;
        let mut client = self.connect().await?;
        let tx = sql(client.transaction()).await?;
        let updated = sql(tx.execute(
            "UPDATE defnex.retention_policy SET version=version+1,
             enabled=$2, audit_days=$3, run_days=$4, batch_size=$5,
             interval_minutes=$6, warn_mib=$7, updated_by=$8, updated_at=clock_timestamp(),
             next_run_at=CASE WHEN $2 THEN clock_timestamp() END
             WHERE singleton AND version=$1",
            &[
                &p.version,
                &p.enabled,
                &p.audit_days,
                &p.run_days,
                &p.batch_size,
                &p.interval_minutes,
                &p.warn_mib,
                &actor,
            ],
        ))
        .await?;
        if updated != 1 {
            return Err(Error::Conflict);
        }
        if !p.enabled {
            sql(tx.execute(
                "UPDATE defnex.cleanup_policy SET enabled=false,destination=NULL,
                    version=version+1,next_run_at=NULL WHERE singleton AND enabled",
                &[],
            ))
            .await?;
        }
        if actor == "cli" {
            journal(
                &tx,
                actor,
                "retention.save",
                json!(Policy {
                    version: p.version + 1,
                    ..p
                }),
                false,
            )
            .await?;
        }
        let result = status(&tx).await?;
        sql(tx.commit()).await?;
        Ok(result)
    }

    /// A skipped tick is not a run. PostgreSQL time keeps multiple consoles in sync.
    pub(crate) async fn archive_logs(&self, trigger: Trigger) -> Result<Option<Value>> {
        let mut client = self.connect().await?;
        Self::archive_on(&mut client, trigger).await
    }

    async fn archive_on(client: &mut Client, trigger: Trigger) -> Result<Option<Value>> {
        let mut tx = sql(client.transaction()).await?;
        let scheduled = matches!(trigger, Trigger::Scheduled);
        let row = sql(tx.query_opt(
            "SELECT * FROM defnex.retention_policy
             WHERE singleton AND (NOT $1 OR (enabled AND next_run_at <= clock_timestamp()))
             FOR UPDATE SKIP LOCKED",
            &[&scheduled],
        ))
        .await?;
        let Some(row) = row else {
            return if scheduled {
                Ok(None)
            } else {
                Err(Error::Conflict)
            };
        };
        let p = Policy::from_row(&row);
        if let Trigger::Console(version) | Trigger::Cli(version) = trigger {
            if version != p.version {
                return Err(Error::Conflict);
            }
        }
        p.validate()?;
        // Preserve the policy lock while rolling back both moves on an error.
        // Bound server execution too, so a cancelled client cannot strand a lock.
        sql(tx.batch_execute("SET LOCAL statement_timeout='8s'; SET LOCAL lock_timeout='2s';"))
            .await?;
        let batch = sql(tx.transaction()).await?;
        let moved = archive::move_batch(&batch, p.audit_days, p.run_days, p.batch_size).await;
        let (totals, error) = match &moved {
            Ok(totals) => {
                sql(batch.commit()).await?;
                (*totals, None)
            }
            Err(_) => {
                sql(batch.rollback()).await?;
                (
                    (0, 0),
                    Some("Archive batch failed. No records were moved. Check database logs."),
                )
            }
        };
        sql(tx.execute(
            "UPDATE defnex.retention_policy SET last_run_at=clock_timestamp(), last_audit=$1,
             last_runs=$2,last_error=$3, next_run_at=CASE WHEN enabled THEN
             clock_timestamp()+make_interval(mins => interval_minutes) END WHERE singleton",
            &[&totals.0, &totals.1, &error],
        ))
        .await?;
        if !matches!(trigger, Trigger::Console(_)) {
            let actor = if scheduled { "scheduler" } else { "cli" };
            journal(
                &tx,
                actor,
                "retention.archive",
                json!({
                    "version":p.version,"audit_events":totals.0,"runs":totals.1
                }),
                error.is_some(),
            )
            .await?;
        }
        let (hot, cold) = archive::storage_bytes(&tx).await?;
        sql(tx.commit()).await?;
        if p.warning(hot + cold) {
            tracing::warn!(
                hot_bytes = hot,
                archive_bytes = cold,
                warn_mib = p.warn_mib,
                "PostgreSQL log storage reached the configured warning threshold"
            );
        }
        Ok(Some(counts(moved?)))
    }

    // Cache the aggregate gauges on the scheduling connection. A public scrape
    // must never open an extra PostgreSQL session or scan historical events.
    async fn poll_retention(&self) -> Result<String> {
        let mut client = self.connect().await?;
        match Self::archive_on(&mut client, Trigger::Scheduled).await {
            Ok(Some(result)) => {
                tracing::info!(counts=%result, "PostgreSQL log archive batch completed")
            }
            Ok(None) => {}
            Err(error) => tracing::warn!(?error, "PostgreSQL log archive check failed"),
        }
        let (hot, cold) = archive::storage_bytes(&client).await?;
        let row = sql(client.query_one(
            "SELECT warn_mib, last_error IS NOT NULL,
                    coalesce(next_run_at < clock_timestamp()-interval '2 minutes',false),
                    (SELECT last_error IS NOT NULL OR coalesce(next_run_at < clock_timestamp()-interval '2 minutes',false)
                     FROM defnex.cleanup_policy WHERE singleton),
                    s.issued-s.delivered, s.destination IS NOT NULL AND s.paused,
                    coalesce((SELECT greatest(0,extract(epoch FROM clock_timestamp()-queued_at))::bigint
                              FROM defnex.siem_outbox ORDER BY seq LIMIT 1),0),
                    pg_total_relation_size('defnex.siem_outbox')
             FROM defnex.retention_policy p CROSS JOIN defnex.siem_state s WHERE p.singleton AND s.singleton",
            &[],
        ))
        .await?;
        let threshold = i64::from(row.get::<_, i32>(0)) * 1024 * 1024;
        let warning = u8::from(hot + cold >= threshold);
        let failed = u8::from(row.get::<_, bool>(1));
        let overdue = u8::from(row.get::<_, bool>(2));
        let cleanup_failed = u8::from(row.get::<_, bool>(3));
        let export_failed = u8::from(external::failed(&client).await?);
        let pending = row.get::<_, i64>(4);
        let paused = u8::from(row.get::<_, bool>(5));
        let oldest = row.get::<_, i64>(6);
        let queue_bytes = row.get::<_, i64>(7);
        Ok(format!(
            "# TYPE defnex_log_monitor_up gauge\ndefnex_log_monitor_up 1\n\
             # TYPE defnex_siem_pending gauge\ndefnex_siem_pending {pending}\n\
             # TYPE defnex_siem_paused gauge\ndefnex_siem_paused {paused}\n\
             # TYPE defnex_siem_oldest_pending_seconds gauge\ndefnex_siem_oldest_pending_seconds {oldest}\n\
             # TYPE defnex_siem_queue_bytes gauge\ndefnex_siem_queue_bytes {queue_bytes}\n\
             # TYPE defnex_log_storage_bytes gauge\n\
             defnex_log_storage_bytes{{store=\"live\"}} {hot}\n\
             defnex_log_storage_bytes{{store=\"archive\"}} {cold}\n\
             # TYPE defnex_log_storage_warning gauge\ndefnex_log_storage_warning {warning}\n\
             # TYPE defnex_log_archive_failed gauge\ndefnex_log_archive_failed {failed}\n\
             # TYPE defnex_log_archive_overdue gauge\ndefnex_log_archive_overdue {overdue}\n\
             # TYPE defnex_log_export_failed gauge\ndefnex_log_export_failed {export_failed}\n\
             # TYPE defnex_log_cleanup_failed gauge\ndefnex_log_cleanup_failed {cleanup_failed}\n"
        ))
    }

    pub(crate) async fn retention_loop(&self, metrics: &tokio::sync::RwLock<String>) {
        let ready = tokio::sync::Notify::new();
        // Object storage latency must not delay local retention or metrics.
        let upload = async {
            loop {
                ready.notified().await;
                if let Err(error) = self.export_logs(Trigger::Scheduled).await {
                    tracing::warn!(
                        ?error,
                        "External log export failed. PostgreSQL copies retained"
                    );
                } else if let Err(error) = self.cleanup_batch(None, "scheduler").await {
                    tracing::warn!(?error, "PostgreSQL archive cleanup failed");
                }
            }
        };
        let check = async {
            loop {
                let sample = self.poll_retention().await.unwrap_or_else(|error| {
                    tracing::warn!(?error, "Cannot sample PostgreSQL log storage");
                    "# TYPE defnex_log_monitor_up gauge\ndefnex_log_monitor_up 0\n".into()
                });
                *metrics.write().await = sample;
                ready.notify_one();
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        };
        tokio::join!(check, upload);
    }
}
