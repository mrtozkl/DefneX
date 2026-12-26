//! Durable write barrier for destinations without a transactional receipt.
use super::*;
use serde_json::json;

#[derive(Debug, clap::Args)]
pub(crate) struct Args {
    #[arg(long)]
    job: String,
    #[arg(long, requires_all=["outcome","confirm_isolated"])]
    resolve: Option<i64>,
    #[arg(long, value_enum, requires = "resolve")]
    outcome: Option<Outcome>,
    /// The old writer is isolated and the entire batch has been checked on the destination.
    #[arg(long, requires = "resolve")]
    confirm_isolated: bool,
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
enum Outcome {
    Applied,
    Retry,
}

fn blocked() -> ReplicatorError {
    ReplicatorError::checkpoint("Unresolved write. Isolate the old writer and reconcile with metadata delivery before continuing")
}

impl PgStore {
    pub(crate) async fn ensure_resolved(&self) -> Result<()> {
        if sql(self.client.query_opt(
            "SELECT 1 FROM defnex.pending_deliveries WHERE pipeline_id=$1",
            &[&self.job],
        ))
        .await?
        .is_some()
        {
            return Err(blocked());
        }
        Ok(())
    }
    pub(super) async fn reserve(&self, record: &CheckpointRecord) -> Result<()> {
        self.verify_ownership().await?;
        let run = self.run_id.ok_or_else(blocked)?;
        if !self.guarded || self.job != record.pipeline_id {
            return Err(blocked());
        }
        let mut proposed = record.clone();
        proposed.crc32 = compute_checkpoint_crc32(&proposed);
        let seq = sequence(record.batch_seq)?;
        let count=sql(self.client.execute(
            "INSERT INTO defnex.pending_deliveries(pipeline_id,run_id,previous_seq,proposed)
             SELECT r.pipeline_id,r.run_id,$3::bigint-1,$4 FROM defnex.pipeline_runs r
             LEFT JOIN defnex.checkpoints c USING(pipeline_id)
             WHERE r.pipeline_id=$1 AND r.run_id=$2 AND r.backend_pid=pg_backend_pid()
               AND NOT r.stop_requested AND r.finished_at IS NULL AND COALESCE(c.batch_seq,0)=$3::bigint-1
             ON CONFLICT DO NOTHING",&[&self.job,&run,&seq,&serde_json::to_string(&proposed)?])).await?;
        if count != 1 {
            return Err(blocked());
        }
        Ok(())
    }
    pub(super) async fn commit_delivery(&self, record: &CheckpointRecord) -> Result<()> {
        self.verify_ownership().await?;
        let run = self.run_id.ok_or_else(blocked)?;
        let row=sql(self.client.query_opt(
            "SELECT delivery_id,proposed FROM defnex.pending_deliveries WHERE pipeline_id=$1 AND run_id=$2",
            &[&self.job,&run])).await?.ok_or_else(blocked)?;
        let proposed =
            validate_checkpoint_bytes(row.get::<_, &str>(1).as_bytes(), "pending delivery")?;
        if record.pipeline_id != self.job
            || proposed.pipeline_id != self.job
            || proposed.batch_seq != record.batch_seq
            || proposed.position != record.position
            || proposed.events_applied != record.events_applied
        {
            return Err(blocked());
        }
        self.advance(row.get(0), &proposed).await
    }
    async fn advance(&self, id: i64, record: &CheckpointRecord) -> Result<()> {
        let payload = serde_json::to_string(record)?;
        let seq = sequence(record.batch_seq)?;
        let n=sql(self.client.execute(
            "WITH saved AS (
              INSERT INTO defnex.checkpoints AS c(pipeline_id,batch_seq,payload)
              SELECT pipeline_id,$3,proposed FROM defnex.pending_deliveries WHERE pipeline_id=$1 AND delivery_id=$2
              AND previous_seq=$3::bigint-1 AND proposed=$4
              AND COALESCE((SELECT batch_seq FROM defnex.checkpoints WHERE pipeline_id=$1),0)=previous_seq
              ON CONFLICT(pipeline_id) DO UPDATE SET batch_seq=excluded.batch_seq,payload=excluded.payload,saved_at=now()
              WHERE c.batch_seq=excluded.batch_seq-1 RETURNING pipeline_id)
             DELETE FROM defnex.pending_deliveries WHERE pipeline_id IN (SELECT pipeline_id FROM saved) AND delivery_id=$2",
            &[&self.job,&id,&seq,&payload])).await?;
        if n != 1 {
            return Err(blocked());
        }
        Ok(())
    }
}

pub(super) async fn execute(cfg: &MetadataConfig, args: Args) -> Result<()> {
    let store = PgStore::acquire(cfg, &args.job).await?;
    let row=sql(store.client.query_opt(
        "SELECT delivery_id,run_id,previous_seq,proposed,created_at::text FROM defnex.pending_deliveries WHERE pipeline_id=$1",
        &[&args.job])).await?;
    let Some(row) = row else {
        if args.resolve.is_some() {
            return Err(blocked());
        }
        println!("{}", json!({"job":args.job,"pending":false}));
        return Ok(());
    };
    let id: i64 = row.get(0);
    let proposed = validate_checkpoint_bytes(row.get::<_, &str>(3).as_bytes(), "pending delivery")?;
    let prev: i64 = row.get(2);
    let cursor = store.load().await?;
    if proposed.pipeline_id != args.job
        || prev < 0
        || Some(sequence(proposed.batch_seq)?) != prev.checked_add(1)
        || cursor.as_ref().map_or(0, |c| c.batch_seq) != prev as u64
    {
        return Err(blocked());
    }
    if let Some(decision) = args.outcome {
        if !args.confirm_isolated || args.resolve != Some(id) {
            return Err(blocked());
        }
        store.verify_ownership().await?;
        sql(store.client.batch_execute("BEGIN")).await?;
        let action = match decision {
            Outcome::Applied => "delivery.confirm",
            Outcome::Retry => "delivery.retry",
        };
        sql(store.client.query_one("SELECT defnex.internal_audit('cli',$1,$2,jsonb_build_object('delivery_id',$3::bigint),true)",&[&action,&args.job,&id])).await?;
        match decision {
            Outcome::Applied => store.advance(id, &proposed).await?,
            Outcome::Retry => {
                if sql(store.client.execute(
                    "DELETE FROM defnex.pending_deliveries WHERE pipeline_id=$1 AND delivery_id=$2",
                    &[&args.job, &id],
                ))
                .await?
                    != 1
                {
                    return Err(blocked());
                }
            }
        }
        sql(store.client.batch_execute("COMMIT")).await?;
        println!("{}", json!({"delivery_id":id,"decision":action}));
    } else {
        println!(
            "{}",
            json!({"pending":true,"delivery_id":id,"run_id":row.get::<_,i64>(1),"created_at":row.get::<_,String>(4),
            "job":args.job,"batch_seq":proposed.batch_seq,"events":proposed.events_applied.saturating_sub(cursor.as_ref().map_or(0,|c|c.events_applied)),"from":cursor.map(|cp|cp.position),"through":proposed.position})
        );
    }
    Ok(())
}
