//! Revalidate one verified object before committing local deletions. The session
//! lock coordinates replicas. Holds may be added during GET.
use super::super::{inspect, pack, Policy};
use super::{external, journal, sql, validate_days, Confirmation, Error, MetadataConfig, Result};
use replicator_connectors::s3::archive::ArchiveStore;
use replicator_core::ReplicatorError;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use tokio_postgres::{Client, GenericClient, Transaction};

const FAILURE: &str =
    "Cleanup failed. Check the configured destination, batch verification and PostgreSQL archive.";
const MISMATCH: &str =
    "Archive destination changed. Disable cleanup and review the destination before enabling it again.";

struct Plan {
    version: i64,
    days: i32,
    destination: Option<String>,
    due: bool,
    parent: Policy,
}

impl Plan {
    async fn load(client: &impl GenericClient) -> Result<Self> {
        let row = sql(client.query_one(
            "SELECT p.*, c.version AS cleanup_version,c.days,c.destination,
             c.enabled AND p.enabled AND c.next_run_at<=clock_timestamp() AS due
             FROM defnex.retention_policy p CROSS JOIN defnex.cleanup_policy c
             WHERE p.singleton AND c.singleton",
            &[],
        ))
        .await?;
        Ok(Self {
            parent: Policy::from_row(&row),
            version: row.get("cleanup_version"),
            days: row.get("days"),
            destination: row.get("destination"),
            due: row.get("due"),
        })
    }

    fn store(&self) -> Result<ArchiveStore> {
        let store = external::store()?;
        if self
            .destination
            .as_ref()
            .is_some_and(|d| *d != store.destination_id())
        {
            return Err(Error::Invalid(MISMATCH));
        }
        Ok(store)
    }

    async fn finish(&self, tx: &Transaction<'_>, deleted: i64, error: Option<&str>) -> Result<()> {
        // Invalidate old confirmations even when the same batch still has more rows.
        let n = sql(tx.execute(
            "UPDATE defnex.cleanup_policy SET last_run_at=clock_timestamp(),last_deleted=$1,
             last_error=$2,next_run_at=CASE WHEN enabled THEN clock_timestamp()+make_interval(mins=>$3) END,
             version=version+CASE WHEN $1::bigint>0 THEN 1 ELSE 0 END
             WHERE singleton AND version=$4",
            &[&deleted, &error, &self.parent.interval_minutes, &self.version],
        ))
        .await?;
        if n != 1 {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}

struct Batch {
    id: i64,
    kind: String,
    ids: Vec<i64>,
}

async fn candidate(client: &impl GenericClient, dest: &str, plan: &Plan) -> Result<Option<Batch>> {
    let rows = sql(client.query(
        "SELECT batch_id,kind,record_id FROM defnex.cleanup_candidates
         WHERE destination=$1 AND archived_at < now()-$2::int * interval '24 hours' AND NOT held
         ORDER BY batch_id,record_id LIMIT $3",
        &[&dest, &plan.days, &plan.parent.batch_size],
    ))
    .await?;
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    let id = first.get(0);
    Ok(Some(Batch {
        id,
        kind: first.get(1),
        ids: rows
            .iter()
            .take_while(|r| r.get::<_, i64>(0) == id)
            .map(|r| r.get(2))
            .collect(),
    }))
}

struct Receipt {
    key: String,
    sha: String,
    bytes: i64,
    count: i64,
}

impl Receipt {
    async fn load(client: &Client, batch: &Batch, dest: &str) -> Result<Self> {
        let row = sql(client.query_opt(
            "SELECT object_key,sha256,compressed_bytes,record_count FROM defnex.s3_archive_batches
             WHERE batch_id=$1 AND destination=$2 AND kind=$3
             AND verified_at IS NOT NULL AND verification_failed_at IS NULL",
            &[&batch.id, &dest, &batch.kind],
        ))
        .await?
        .ok_or(Error::Conflict)?;
        Ok(Self {
            key: row.get(0),
            sha: row.get(1),
            bytes: row.get(2),
            count: row.get(3),
        })
    }

    async fn read(&self, store: &ArchiveStore, batch: &Batch) -> Result<BTreeMap<i64, Value>> {
        let size =
            usize::try_from(self.bytes).map_err(|_| Error::Invalid("Invalid archive length"))?;
        let body = store.read_verified(&self.key, &self.sha, size).await?;
        let count = self.count;
        let kind = batch.kind.clone();
        let decoded = tokio::task::spawn_blocking(move || inspect::decode(body, &kind, count))
            .await
            .map_err(|_| ReplicatorError::fatal(FAILURE))??;
        Ok(decoded)
    }
}

// Only identifiers from pack::projection enter these SQL statements. Compare
// complete envelopes including timestamps and derived worker transitions.
async fn remove_matching(
    tx: &Transaction<'_>,
    batch: &Batch,
    decoded: &BTreeMap<i64, Value>,
) -> Result<i64> {
    let kind = match batch.kind.as_str() {
        "audit" => pack::Kind::Audit,
        "runs" => pack::Kind::Runs,
        _ => return Err(Error::Conflict),
    };
    let (table, pk, _, projection) = pack::projection(kind);
    let rows = sql(tx.query(
        &format!(
            "SELECT a.{pk}, ({projection})::text FROM defnex.{table} a
         WHERE a.{pk}=ANY($1::bigint[]) FOR UPDATE OF a"
        ),
        &[&batch.ids],
    ))
    .await?;
    if rows.len() != batch.ids.len() {
        return Err(Error::Conflict);
    }
    for row in rows {
        let id: i64 = row.get(0);
        let local: Value =
            serde_json::from_str(row.get(1)).map_err(|_| ReplicatorError::fatal(FAILURE))?;
        if decoded.get(&id) != Some(&local) {
            return Err(ReplicatorError::fatal(
                "PostgreSQL archive differs from the verified object. No rows removed.",
            )
            .into());
        }
    }
    let n = sql(tx.execute(
        &format!("DELETE FROM defnex.{table} WHERE {pk}=ANY($1::bigint[])"),
        &[&batch.ids],
    ))
    .await?;
    if n != batch.ids.len() as u64 {
        return Err(Error::Conflict);
    }
    Ok(n as i64)
}

async fn attempt(
    client: &mut Client,
    plan: &Plan,
    confirmation: Option<&Confirmation>,
    actor: &str,
) -> Result<Value> {
    let store = plan.store()?;
    let dest = store.destination_id();
    let Some(batch) = candidate(client, &dest, plan).await? else {
        if confirmation.is_some() {
            return Err(Error::Conflict);
        }
        let tx = sql(client.transaction()).await?;
        plan.finish(&tx, 0, None).await?;
        sql(tx.commit()).await?;
        return Ok(json!({"deleted":0}));
    };
    if confirmation
        .is_some_and(|input| input.batch_id != batch.id || input.records != batch.ids.len() as i64)
    {
        return Err(Error::Conflict);
    }
    let receipt = Receipt::load(client, &batch, &dest).await?;
    let decoded = match receipt.read(&store, &batch).await {
        Ok(data) => data,
        Err(_) => {
            sql(client.execute(
                "UPDATE defnex.s3_archive_batches SET verification_failed_at=clock_timestamp()
                 WHERE batch_id=$1 AND destination=$2 AND sha256=$3",
                &[&batch.id, &dest, &receipt.sha],
            ))
            .await?;
            return Err(ReplicatorError::fatal(
                "Archive verification failed. Inspect the object and run retention verify.",
            )
            .into());
        }
    };

    // No open transaction during object I/O. Serialize with policy changes and
    // hold creation/release. A different version invalidates the whole plan.
    let tx = sql(client.transaction()).await?;
    sql(tx.batch_execute("SET LOCAL statement_timeout='8s'; SET LOCAL lock_timeout='2s';")).await?;
    sql(tx.query_opt(
        "SELECT 1 FROM defnex.retention_policy WHERE singleton AND version=$1 FOR SHARE",
        &[&plan.parent.version],
    ))
    .await?
    .ok_or(Error::Conflict)?;
    sql(tx.query_opt(
        "SELECT 1 FROM defnex.cleanup_policy WHERE singleton AND version=$1 FOR UPDATE",
        &[&plan.version],
    ))
    .await?
    .ok_or(Error::Conflict)?;
    let changed = sql(tx.execute(
        "UPDATE defnex.s3_archive_batches SET verified_at=clock_timestamp()
         WHERE batch_id=$1 AND destination=$2 AND kind=$3 AND object_key=$4 AND sha256=$5
         AND compressed_bytes=$6 AND record_count=$7 AND verified_at IS NOT NULL AND verification_failed_at IS NULL",
        &[&batch.id, &dest, &batch.kind, &receipt.key, &receipt.sha, &receipt.bytes, &receipt.count],
    ))
    .await?;
    if changed != 1 {
        return Err(Error::Conflict);
    }
    // Check only the selected rows while holds are locked. Never widen the
    // deletion set if more records became eligible during the download.
    let eligible: i64 = sql(tx.query_one(
        "SELECT count(*) FROM defnex.cleanup_candidates
         WHERE batch_id=$1 AND destination=$2 AND record_id=ANY($3::bigint[])
         AND archived_at < now()-$4::int * interval '24 hours' AND NOT held",
        &[&batch.id, &dest, &batch.ids, &plan.days],
    ))
    .await?
    .get(0);
    if eligible != batch.ids.len() as i64 {
        return Err(Error::Conflict);
    }
    let deleted = remove_matching(&tx, &batch, &decoded).await?;
    plan.finish(&tx, deleted, None).await?;
    let summary = json!({"batch_id":batch.id,"kind":batch.kind,"deleted":deleted,"days":plan.days,
                       "version":plan.version+1});
    journal(&tx, actor, "cleanup.run", summary.clone(), false).await?;
    sql(tx.commit()).await?;
    Ok(summary)
}

impl MetadataConfig {
    pub(crate) async fn preview_cleanup(
        &self,
        version: Option<i64>,
        days: Option<i32>,
    ) -> Result<Value> {
        let mut client = self.connect().await?;
        let tx = sql(client
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start())
        .await?;
        let mut plan = Plan::load(&tx).await?;
        if version.is_some_and(|v| v != plan.version) {
            return Err(Error::Conflict);
        }
        plan.days = days.unwrap_or(plan.days);
        validate_days(plan.days)?;
        let dest = plan.store()?.destination_id();
        let row = sql(tx.query_one(
            "SELECT count(*) FILTER (WHERE NOT held),count(*) FILTER (WHERE held)
             FROM defnex.cleanup_candidates WHERE destination=$1
             AND archived_at < now()-$2::int * interval '24 hours'",
            &[&dest, &plan.days],
        ))
        .await?;
        let next = candidate(&tx, &dest, &plan).await?;
        sql(tx.commit()).await?;
        Ok(json!({"version":plan.version,"days":plan.days,
            "eligible":row.get::<_,i64>(0),"held":row.get::<_,i64>(1),
            "batch_id":next.as_ref().map(|b|b.id),"kind":next.as_ref().map(|b|&b.kind),
            "records":next.as_ref().map_or(0,|b|b.ids.len())}))
    }

    pub(crate) async fn cleanup_batch(
        &self,
        confirmation: Option<Confirmation>,
        actor: &str,
    ) -> Result<Option<Value>> {
        let mut client = self.connect().await?;
        if !external::try_lock(&client).await? {
            return if confirmation.is_none() {
                Ok(None)
            } else {
                Err(Error::Conflict)
            };
        }
        let plan = Plan::load(&client).await?;
        match &confirmation {
            None if !plan.due => return Ok(None),
            Some(c) if c.version != plan.version || c.batch_id <= 0 || c.records <= 0 => {
                return Err(Error::Conflict)
            }
            _ => {}
        }
        let result = attempt(&mut client, &plan, confirmation.as_ref(), actor).await;
        if let Err(Error::Store(_) | Error::Invalid(_)) = &result {
            let tx = sql(client.transaction()).await?;
            plan.finish(&tx, 0, Some(FAILURE)).await?;
            journal(
                &tx,
                actor,
                "cleanup.run",
                json!({"version":plan.version,"days":plan.days}),
                true,
            )
            .await?;
            sql(tx.commit()).await?;
        }
        result.map(Some)
    }
}
