use super::{database, objects, postgres, run, ArchiveStore, MetadataConfig, Result};
use crate::metadata::{retention::Error, sql};
use replicator_core::ReplicatorError;
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;
use tokio_postgres::Client;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub version: i64,
    pub backup_id: Option<String>,
    pub confirm_database: Option<String>,
}

impl MetadataConfig {
    pub(crate) async fn backup_status(&self) -> Result<Value> {
        let client = self.connect().await?;
        let raw:String=sql(client.query_one(
            "SELECT jsonb_build_object(
                'version',a.version, 'online',coalesce(a.last_seen>clock_timestamp()-interval '30 seconds',false),
                'recovery_db',a.recovery_db,'last_seen',a.last_seen,
                'archiving',current_setting('archive_mode') IN ('on','always'),
                'last_wal', (SELECT last_archived_time FROM pg_stat_archiver),
                'replicas',(SELECT count(*) FROM pg_stat_replication),
                'jobs',coalesce((SELECT jsonb_agg(to_jsonb(j)-'destination' ORDER BY j.id DESC)
                    FROM (SELECT b.*,coalesce(b.destination=a.destination,false) AS available
                          FROM defnex.backup_jobs b ORDER BY b.id DESC LIMIT 100) j),'[]'::jsonb)
            )::text FROM defnex.backup_agent a WHERE singleton",&[],
        )).await?.get(0);
        Ok(serde_json::from_str(&raw)?)
    }

    pub(crate) async fn queue_backup(
        &self,
        op: &str,
        input: Request,
        actor: &str,
    ) -> std::result::Result<Value, Error> {
        if (op == "backup") != input.backup_id.is_none()
            || (op == "restore") != input.confirm_database.is_some()
        {
            return Err(Error::Invalid(
                "Choose a recorded backup and confirm the recovery database only for restores.",
            ));
        }
        let mut client = self.connect().await?;
        let tx = sql(client.transaction()).await?;
        let row = sql(tx.query_opt(
            "UPDATE defnex.backup_agent SET version=version+1
            WHERE singleton AND version=$1 AND last_seen>clock_timestamp()-interval '30 seconds'
            AND ($2::text IS NULL OR recovery_db=$2)
            RETURNING destination",
            &[&input.version, &input.confirm_database],
        ))
        .await?
        .ok_or(Error::Conflict)?;
        let destination: String = row.get(0);
        let id=sql(tx.query_opt(
            "INSERT INTO defnex.backup_jobs(operation,state,actor,destination,backup_id,recovery_db)
             SELECT $1,'queued',$2,$3,$4,$5
             WHERE $4::text IS NULL OR EXISTS (SELECT FROM defnex.backup_jobs
               WHERE operation='backup' AND state='succeeded' AND backup_id=$4 AND destination=$3)
             ON CONFLICT DO NOTHING RETURNING id",
            &[&op,&actor,&destination,&input.backup_id,&input.confirm_database],
        )).await?.ok_or(Error::Conflict)?.get::<_,i64>(0);
        sql(tx.commit()).await?;
        Ok(json!({"job_id":id}))
    }
}

pub(super) async fn record(
    store: &ArchiveStore,
    result: &Result<Value>,
    actor: &str,
) -> Result<()> {
    let client = database()?.connect().await?;
    let receipt = result.as_ref().ok();
    let state = if receipt.is_some() {
        "succeeded"
    } else {
        "failed"
    };
    let id = receipt.and_then(|v| v["id"].as_str());
    let bytes = receipt.and_then(|v| v["bytes"].as_i64());
    sql(client.execute("INSERT INTO defnex.backup_jobs(operation,state,actor,destination,backup_id,bytes,finished_at)
        VALUES('backup',$1,$2,$3,$4,$5,clock_timestamp())",
        &[&state,&actor,&store.destination_id(),&id,&bytes])).await?;
    Ok(())
}

async fn run_request(
    store: &ArchiveStore,
    op: &str,
    id: Option<String>,
    confirmed: Option<String>,
    recovery: Option<&(MetadataConfig, String)>,
) -> Result<Value> {
    let invalid = || ReplicatorError::config("Invalid backup job or recovery destination");
    match op {
        "backup" => run(store).await,
        "verify" => {
            let (dump, result) = objects::fetch(store, &id.ok_or_else(invalid)?).await?;
            postgres::decode(dump, None).await?;
            Ok(result)
        }
        "restore" => {
            let (config, db) = recovery.ok_or_else(invalid)?;
            if confirmed.as_ref() != Some(db) {
                return Err(invalid());
            }
            super::recover(store, config, db, &id.ok_or_else(invalid)?).await
        }
        _ => Err(invalid()),
    }
}

async fn work(
    client: &Client,
    store: &ArchiveStore,
    recovery: Option<&(MetadataConfig, String)>,
) -> Result<()> {
    let Some(row) = sql(client.query_opt(
        "UPDATE defnex.backup_jobs SET state='running' WHERE state='queued' AND destination=$1
         RETURNING id,operation,backup_id,recovery_db",
        &[&store.destination_id()],
    ))
    .await?
    else {
        return Ok(());
    };
    let job: i64 = row.get(0);
    let result = run_request(store, row.get(1), row.get(2), row.get(3), recovery).await;
    let data = result.as_ref().ok();
    let state = if data.is_some() {
        "succeeded"
    } else {
        "failed"
    };
    let id = data.and_then(|v| v["id"].as_str());
    let bytes = data.and_then(|v| v["bytes"].as_i64());
    sql(client.execute(
        "UPDATE defnex.backup_jobs SET state=$2,backup_id=coalesce($3,backup_id),bytes=$4,
         finished_at=clock_timestamp() WHERE id=$1 AND state='running'",
        &[&job, &state, &id, &bytes],
    ))
    .await?;
    if let Err(error) = result {
        eprintln!("Backup job {job} failed. {error}");
    }
    Ok(())
}

// Exclusive session ownership. After a crash previously accepted requests can
// have an unknown outcome. Never replay them on a restarted or restored agent.
pub(super) async fn serve(store: &ArchiveStore, period: Option<Duration>) -> Result<()> {
    let mut client = database()?.connect().await?;
    let recovery = MetadataConfig::recovery_target()?;
    if !sql(client.query_one("SELECT pg_try_advisory_lock(160370006::bigint)", &[]))
        .await?
        .get::<_, bool>(0)
    {
        return Err(ReplicatorError::transient("Backup agent already running"));
    }
    let tx = sql(client.transaction()).await?;
    let name = recovery.as_ref().map(|(_, name)| name.as_str());
    sql(tx.execute(
        "UPDATE defnex.backup_agent SET destination=$1,recovery_db=$2,
        version=version+1,last_seen=clock_timestamp() WHERE singleton",
        &[&store.destination_id(), &name],
    ))
    .await?;
    sql(tx.execute(
        "UPDATE defnex.backup_jobs SET state='interrupted',finished_at=clock_timestamp()
        WHERE state IN ('queued','running')",
        &[],
    ))
    .await?;
    sql(tx.commit()).await?;
    let heartbeat = async {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            sql(client.execute(
                "UPDATE defnex.backup_agent SET last_seen=clock_timestamp() WHERE singleton",
                &[],
            ))
            .await?;
        }
    };
    let jobs = async {
        let mut next = tokio::time::Instant::now();
        loop {
            if let Some(delay) = period {
                if tokio::time::Instant::now() >= next {
                    let result = run(store).await;
                    record(store, &result, "scheduler").await?;
                    println!("{}", result?);
                    next = tokio::time::Instant::now() + delay;
                }
            }
            work(&client, store, recovery.as_ref()).await?;
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    };
    tokio::select! {result=heartbeat=>result,result=jobs=>result}
}
