//! External copies are independent of local retention. A temporary S3 failure
//! never rolls back a completed PostgreSQL retention batch or removes a record.
use super::{journal, pack, policy, sql, Error, MetadataConfig, Result, Trigger};
use replicator_connectors::s3::archive::ArchiveStore;
use replicator_core::ReplicatorError;
use serde_json::{json, Value};
use tokio_postgres::{Client, GenericClient};

const NOT_CONFIGURED: &str =
    "Configure the S3 archive destination and credentials on the management server.";
const CONFIG_ERROR: &str =
    "Invalid S3 archive configuration. Check the destination, credentials and CA file.";
const EXPORT_FAILED: &str = "External archive failed. PostgreSQL retains the records. Check storage access and verification.";

pub(super) fn store() -> Result<ArchiveStore> {
    ArchiveStore::from_env()?.ok_or(Error::Invalid(NOT_CONFIGURED))
}

/// Serialize exports, verification and cleanup on dedicated, unpooled sessions.
/// The lock is released on disconnect even if object I/O is interrupted.
pub(super) async fn try_lock(client: &Client) -> Result<bool> {
    Ok(
        sql(client.query_one("SELECT pg_try_advisory_lock(160370003::bigint)", &[]))
            .await?
            .get(0),
    )
}

pub(super) async fn status(client: &impl GenericClient) -> Result<Value> {
    let dest = match ArchiveStore::from_env() {
        Ok(Some(store)) => store.destination_id(),
        Ok(None) => return Ok(json!({"configured":false})),
        Err(_) => return Ok(json!({"configured":false,"last_error":CONFIG_ERROR})),
    };
    let row = sql(client.query_one(
        "SELECT count(*) FILTER(WHERE verification_failed_at IS NULL),
                coalesce(sum(record_count) FILTER(WHERE kind='audit'),0)::bigint,
                coalesce(sum(record_count) FILTER(WHERE kind='runs'),0)::bigint,
                coalesce(sum(compressed_bytes) FILTER(WHERE verification_failed_at IS NULL),0)::bigint,
                to_jsonb(max(verified_at))#>>'{}',
                (SELECT last_error FROM defnex.s3_archive_schedule WHERE destination=$1),
                (SELECT to_jsonb(next_run_at)#>>'{}' FROM defnex.s3_archive_schedule
                 WHERE destination=$1 AND failures>0 AND (SELECT enabled FROM defnex.retention_policy)),
                coalesce(sum(record_count) FILTER(WHERE verification_failed_at IS NOT NULL),0)::bigint,
                max(batch_id) FILTER (WHERE verification_failed_at IS NOT NULL),
                (SELECT count(*) FROM defnex.audit_events_archive a WHERE NOT EXISTS (
                   SELECT FROM defnex.s3_archive_items i JOIN defnex.s3_archive_batches b USING(batch_id)
                   WHERE i.destination=$1 AND i.kind='audit' AND i.record_id=a.event_id AND b.verified_at IS NOT NULL)),
                (SELECT count(*) FROM defnex.pipeline_runs_archive r WHERE NOT EXISTS (
                   SELECT FROM defnex.s3_archive_items i JOIN defnex.s3_archive_batches b USING(batch_id)
                   WHERE i.destination=$1 AND i.kind='runs' AND i.record_id=r.run_id AND b.verified_at IS NOT NULL))
         FROM defnex.s3_archive_batches WHERE destination=$1 AND verified_at IS NOT NULL",
        &[&dest],
    ))
    .await?;
    let audits: i64 = row.get(1);
    let runs: i64 = row.get(2);
    let failed: i64 = row.get(7);
    let error = if let Some(id) = row.get::<_, Option<i64>>(8) {
        Some(format!("External batch #{id} failed verification. Check the object and run retention verify again."))
    } else {
        row.get(5)
    };
    Ok(json!({
        "configured":true,
        "pending_audit":row.get::<_,i64>(9),
        "pending_runs":row.get::<_,i64>(10),
        "verified_objects":row.get::<_,i64>(0),"verified_records":audits+runs-failed,"failed_records":failed,
        "verified_bytes":row.get::<_,i64>(3),"last_verified_at":row.get::<_,Option<String>>(4),
        "last_error":error,"next_retry_at":row.get::<_,Option<String>>(6),
    }))
}

pub(super) async fn failed(client: &Client) -> Result<bool> {
    match ArchiveStore::from_env() {
        Ok(None) => Ok(false),
        Err(_) => Ok(true),
        Ok(Some(s)) => Ok(sql(client.query_one(
            "SELECT EXISTS(SELECT 1 FROM defnex.s3_archive_schedule WHERE destination=$1 AND failures>0)
                OR EXISTS(SELECT 1 FROM defnex.s3_archive_batches WHERE destination=$1 AND verification_failed_at IS NOT NULL)",
            &[&s.destination_id()],
        )).await?.get(0)),
    }
}

#[derive(Default, serde::Serialize)]
struct Summary {
    objects: i64,
    records: i64,
    bytes: i64,
}

async fn transfer(
    client: &mut Client,
    storage: &ArchiveStore,
    kind: pack::Kind,
    limit: i64,
    summary: &mut Summary,
) -> Result<()> {
    let Some(batch) = pack::prepare(client, storage, kind, limit).await? else {
        return Ok(());
    };
    let size = batch.body.len() as i64;
    // There is no open database transaction while waiting for the object store.
    storage.upload_verified(&batch.key, batch.body).await?;
    let changed = sql(client.execute(
        "UPDATE defnex.s3_archive_batches SET verified_at=clock_timestamp(),pending_gzip=NULL
             WHERE batch_id=$1 AND destination=$2 AND object_key=$3 AND verified_at IS NULL",
        &[&batch.id, &storage.destination_id(), &batch.key],
    ))
    .await?;
    if changed != 1 {
        return Err(Error::Conflict);
    }
    summary.objects += 1;
    summary.records += batch.records;
    summary.bytes += size;
    Ok(())
}

impl MetadataConfig {
    pub(crate) async fn export_logs(&self, trigger: Trigger) -> Result<Option<Value>> {
        let scheduled = matches!(trigger, Trigger::Scheduled);
        let storage = match ArchiveStore::from_env()? {
            Some(s) => s,
            None if scheduled => return Ok(None),
            None => return Err(Error::Invalid(NOT_CONFIGURED)),
        };
        let mut client = self.connect().await?;
        if !try_lock(&client).await? {
            return if scheduled {
                Ok(None)
            } else {
                Err(Error::Conflict)
            };
        }
        let p = policy(&client).await?;
        let destination = storage.destination_id();
        match trigger {
            Trigger::Scheduled => {
                // Wait for local maintenance to commit first, including across replicas.
                let due: bool = sql(client.query_opt(
                    "SELECT p.enabled AND p.next_run_at>clock_timestamp()
                       AND (s.policy_version IS DISTINCT FROM p.version OR s.next_run_at<=clock_timestamp())
                     FROM defnex.retention_policy p LEFT JOIN defnex.s3_archive_schedule s
                       ON s.destination=$1 WHERE p.singleton AND p.version=$2",
                    &[&destination, &p.version],
                )).await?.is_some_and(|row| row.get(0));
                if !due {
                    return Ok(None);
                }
            }
            Trigger::Cli(v) | Trigger::Console(v) if v != p.version => return Err(Error::Conflict),
            _ => {}
        }
        let mut totals = Summary::default();
        // One blocked key or oversized record must not starve the other category.
        let audit = transfer(
            &mut client,
            &storage,
            pack::Kind::Audit,
            p.batch_size,
            &mut totals,
        )
        .await;
        let runs = transfer(
            &mut client,
            &storage,
            pack::Kind::Runs,
            p.batch_size,
            &mut totals,
        )
        .await;
        let result = audit.and(runs);
        let error = result.as_ref().err().map(|_| EXPORT_FAILED);
        let tx = sql(client.transaction()).await?;
        // First failure waits a minute. Repeated failures back off up to one hour.
        sql(tx.execute(
            "INSERT INTO defnex.s3_archive_schedule AS s
                (destination,policy_version,last_error,failures,next_run_at)
             VALUES ($1,$2,$3,CASE WHEN $3::text IS NULL THEN 0 ELSE 1 END,
                clock_timestamp()+make_interval(mins=>CASE WHEN $3 IS NULL THEN $4::int ELSE 1 END))
             ON CONFLICT (destination) DO UPDATE SET policy_version=$2,last_error=$3,
                failures=CASE WHEN $3 IS NULL THEN 0 ELSE least(6,s.failures+1) END,
                next_run_at=clock_timestamp()+make_interval(mins=>CASE WHEN $3 IS NULL THEN $4
                    ELSE least(60,1<<s.failures) END)",
            &[&destination, &p.version, &error, &p.interval_minutes],
        ))
        .await?;
        if !matches!(trigger, Trigger::Console(_))
            && (totals.objects > 0 || error.is_some() || !scheduled)
        {
            journal(
                &tx,
                if scheduled { "scheduler" } else { "cli" },
                "retention.export",
                json!(totals),
                error.is_some(),
            )
            .await?;
        }
        sql(tx.commit()).await?;
        result?;
        Ok(Some(json!(totals)))
    }

    pub(super) async fn export_receipts(&self) -> Result<Value> {
        let dest = store()?.destination_id();
        let client = self.connect().await?;
        let raw: String = sql(client.query_one(
            "SELECT coalesce(jsonb_agg(r ORDER BY batch_id DESC),'[]')::text FROM
             (SELECT batch_id,kind,object_key,sha256,record_count,compressed_bytes,created_at,verified_at,verification_failed_at
              FROM defnex.s3_archive_batches WHERE destination=$1 ORDER BY batch_id DESC LIMIT 100) r",
            &[&dest],
        )).await?.get(0);
        serde_json::from_str(&raw).map_err(|_| Error::Invalid("Invalid archive receipt"))
    }

    pub(super) async fn verify_export(&self, id: i64) -> Result<Value> {
        let storage = store()?;
        let client = self.connect().await?;
        if !try_lock(&client).await? {
            return Err(Error::Conflict);
        }
        let row = sql(client.query_opt(
            "SELECT object_key,sha256,compressed_bytes FROM defnex.s3_archive_batches
             WHERE batch_id=$1 AND destination=$2 AND verified_at IS NOT NULL",
            &[&id, &storage.destination_id()],
        ))
        .await?
        .ok_or(Error::Invalid("Unknown verified batch at this destination"))?;
        let bytes = usize::try_from(row.get::<_, i64>(2))
            .map_err(|_| Error::Invalid("Invalid archive length"))?;
        let check = storage.verify(row.get(0), row.get(1), bytes).await;
        // A failed recheck may be transient. Keep the receipt and never
        // overwrite an existing key. Only a fresh successful GET clears it.
        sql(client.execute(
            "UPDATE defnex.s3_archive_batches SET
                verification_failed_at=CASE WHEN $2 THEN clock_timestamp() END,
                verified_at=CASE WHEN $2 THEN verified_at ELSE clock_timestamp() END
             WHERE batch_id=$1",
            &[&id, &check.is_err()],
        ))
        .await?;
        journal(
            &client,
            "cli",
            "retention.verify",
            json!({"batch_id":id}),
            check.is_err(),
        )
        .await?;
        check.map_err(|_| ReplicatorError::fatal("S3 archive verification failed"))?;
        Ok(json!({"batch_id":id,"verified":true,"bytes":bytes}))
    }
}
