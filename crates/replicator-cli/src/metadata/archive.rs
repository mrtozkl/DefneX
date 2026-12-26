//! Move completed history into the archive without sending payloads to the client.
use replicator_core::{ReplicatorError, Result};
use serde_json::{json, Value};
use tokio_postgres::{GenericClient, Transaction};

use super::sql;

// Preview and movement use identical cutoffs measured in elapsed 24-hour periods.
// A worker may have lost its connection but still be eligible for takeover. Only
// finalized runs with a newer owner qualify, keeping the latest status per job.
const AUDIT_DUE: &str = "a.recorded_at < now() - $1::integer * interval '24 hours'";
const RUN_DUE: &str = "r.finished_at IS NOT NULL
    AND r.finished_at < now() - $2::integer * interval '24 hours'
    AND r.state IN ('stopped', 'error', 'interrupted')
    AND EXISTS (SELECT 1 FROM defnex.pipeline_runs newer
                WHERE newer.pipeline_id = r.pipeline_id AND newer.run_id > r.run_id)";

fn validate_days(audit_days: i32, run_days: i32) -> Result<()> {
    if audit_days < 1 || run_days < 1 {
        return Err(ReplicatorError::config("retention days must be positive"));
    }
    Ok(())
}

pub(crate) async fn preview(
    client: &impl GenericClient,
    audit_days: i32,
    run_days: i32,
) -> Result<(i64, i64)> {
    validate_days(audit_days, run_days)?;
    let query = format!(
        "SELECT (SELECT count(*) FROM defnex.audit_events a WHERE {AUDIT_DUE}),
                (SELECT count(*) FROM defnex.pipeline_runs r WHERE {RUN_DUE})"
    );
    let row = sql(client.query_one(&query, &[&audit_days, &run_days])).await?;
    Ok((row.get(0), row.get(1)))
}

/// Each delete consumes only the IDs returned by its archive insert. Any
/// conflict aborts both moves and the caller's schedule update in the same
/// transaction. Row locks cover only the selected batch, never the newer owner.
pub(crate) async fn move_batch(
    tx: &Transaction<'_>,
    audit_days: i32,
    run_days: i32,
    batch_size: i64,
) -> Result<(i64, i64)> {
    validate_days(audit_days, run_days)?;
    if batch_size < 1 {
        return Err(ReplicatorError::config(
            "archive batch size must be positive",
        ));
    }
    let query = format!(
        "WITH archived_audit AS (
             INSERT INTO defnex.audit_events_archive
             SELECT a.*, now() FROM defnex.audit_events a
             WHERE {AUDIT_DUE}
             ORDER BY a.recorded_at, a.event_id LIMIT $3 FOR UPDATE OF a SKIP LOCKED
             RETURNING event_id
         ), removed_audit AS (
             DELETE FROM defnex.audit_events a USING archived_audit x
             WHERE a.event_id = x.event_id RETURNING a.event_id
         ), archived_runs AS (
             INSERT INTO defnex.pipeline_runs_archive
             SELECT r.*, now() FROM defnex.pipeline_runs r
             WHERE {RUN_DUE}
             ORDER BY r.finished_at, r.run_id LIMIT $3 FOR UPDATE OF r SKIP LOCKED
             RETURNING run_id
         ), removed_runs AS (
             DELETE FROM defnex.pipeline_runs r USING archived_runs x
             WHERE r.run_id = x.run_id RETURNING r.run_id
         )
         SELECT (SELECT count(*) FROM removed_audit), (SELECT count(*) FROM removed_runs)"
    );
    let row = sql(tx.query_one(&query, &[&audit_days, &run_days, &batch_size])).await?;
    Ok((row.get(0), row.get(1)))
}

/// A cheap capacity check, including indexes and TOAST, with no row scans.
pub(crate) async fn storage_bytes(client: &impl GenericClient) -> Result<(i64, i64)> {
    let row = sql(client.query_one(
        "SELECT pg_total_relation_size('defnex.audit_events')
              + pg_total_relation_size('defnex.pipeline_runs'),
                pg_total_relation_size('defnex.audit_events_archive')
              + pg_total_relation_size('defnex.pipeline_runs_archive')
              + pg_total_relation_size('defnex.s3_archive_batches')
              + pg_total_relation_size('defnex.s3_archive_items')
              + pg_total_relation_size('defnex.s3_archive_schedule')
              + pg_total_relation_size('defnex.cleanup_policy')
              + pg_total_relation_size('defnex.archive_holds')",
        &[],
    ))
    .await?;
    Ok((row.get(0), row.get(1)))
}

/// Request exact counts only on demand. A single snapshot prevents double
/// counting rows moved by a concurrent archive transaction.
pub(crate) async fn stats(client: &impl GenericClient) -> Result<Value> {
    let (hot, archive) = storage_bytes(client).await?;
    let row = sql(client.query_one(
        "SELECT (SELECT count(*) FROM defnex.audit_events),
                (SELECT count(*) FROM defnex.pipeline_runs),
                (SELECT count(*) FROM defnex.audit_events_archive),
                (SELECT count(*) FROM defnex.pipeline_runs_archive)",
        &[],
    ))
    .await?;
    Ok(json!({
        "hot_bytes": hot, "archive_bytes": archive,
        "hot_audit": row.get::<_, i64>(0), "hot_runs": row.get::<_, i64>(1),
        "archive_audit": row.get::<_, i64>(2), "archive_runs": row.get::<_, i64>(3)
    }))
}
