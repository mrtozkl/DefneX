use super::{sql, MetadataConfig, Result};
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Schedule {
    pub job_id: String,
    pub workspace_version: i64,
    pub revision: i64,
    pub next_ms: Option<i64>,
    pub every_minutes: i32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Table {
    pub workspace_version: i64,
    pub database_id: String,
    pub schema: String,
    pub table: String,
    pub revision: Option<i64>,
}

impl MetadataConfig {
    pub async fn schedules(&self) -> Result<Vec<Value>> {
        let rows = sql(self.connect().await?.query(
            "SELECT row_to_json(s)::text FROM defnex.job_schedules s
              JOIN defnex.workspace_jobs j ON s.job_id=j.pipeline_id ORDER BY s.job_id",
            &[],
        ))
        .await?;
        rows.into_iter()
            .map(|row| Ok(serde_json::from_str(row.get(0))?))
            .collect()
    }

    pub async fn save_schedule(&self, input: &Schedule) -> Result<bool> {
        if !(0..=525600).contains(&input.every_minutes)
            || input.revision < 0
            || input
                .next_ms
                .is_some_and(|n| !(1..=253402300799999).contains(&n))
        {
            return Ok(false);
        }
        let query = "INSERT INTO defnex.job_schedules AS s
            (job_id,workspace_version,every_minutes,next_run,outcome)
            SELECT $1,$2,$3,to_timestamp($4::bigint/1000.0),CASE WHEN $4 IS NULL THEN 'paused' ELSE 'scheduled' END
            FROM defnex.workspace_jobs WHERE pipeline_id=$1 AND version=$2
              AND ($4 IS NULL OR (COALESCE((definition->>'enabled')::boolean,true)
                AND to_timestamp($4::bigint/1000.0)>clock_timestamp()))
              AND ($5::bigint=0 OR EXISTS(SELECT FROM defnex.job_schedules WHERE job_id=$1))
            ON CONFLICT(job_id) DO UPDATE SET workspace_version=excluded.workspace_version,
                next_run=excluded.next_run,every_minutes=excluded.every_minutes,
                outcome=excluded.outcome,revision=s.revision+1
            WHERE s.revision=$5";
        Ok(sql(self.connect().await?.execute(
            query,
            &[
                &input.job_id,
                &input.workspace_version,
                &input.every_minutes,
                &input.next_ms,
                &input.revision,
            ],
        ))
        .await?
            == 1)
    }

    // Claim before launch. Missed intervals coalesce into one start. A crash after
    // claiming leaves an explicit 'claimed' result instead of starting the slot twice.
    pub async fn claim_due(&self) -> Result<Option<(String, i64, i64)>> {
        let row = sql(self.connect().await?.query_opt(
            "WITH due AS (
                SELECT job_id FROM defnex.job_schedules s JOIN defnex.workspace_jobs j
                ON j.version=s.workspace_version AND j.pipeline_id=s.job_id
                WHERE next_run<=now() AND COALESCE((j.definition->>'enabled')::boolean,true)
                ORDER BY next_run,job_id LIMIT 1 FOR UPDATE OF s SKIP LOCKED
            ) UPDATE defnex.job_schedules s SET revision=s.revision+1,
              outcome='claimed',claimed_at=now(), next_run=CASE WHEN every_minutes>0 THEN
              next_run + (1+floor(extract(epoch from (now()-next_run))/(every_minutes*60)))::bigint
                          * every_minutes * interval '1 minute' END
              FROM due WHERE due.job_id=s.job_id RETURNING s.job_id,s.workspace_version,s.revision",
            &[],
        ))
        .await?;
        Ok(row.map(|r| (r.get(0), r.get(1), r.get(2))))
    }

    pub async fn record_launch(&self, job: &str, revision: i64, started: bool) -> Result<()> {
        sql(self.connect().await?.execute(
            "UPDATE defnex.job_schedules SET outcome=CASE WHEN $3 THEN 'started' ELSE 'skipped' END
              WHERE job_id=$1 AND revision=$2",
            &[&job, &revision, &started],
        ))
        .await?;
        Ok(())
    }

    pub async fn baseline(&self, table: &Table, columns: &Value) -> Result<Option<Value>> {
        let client = self.connect().await?;
        let args: &[&(dyn tokio_postgres::types::ToSql + Sync)] = &[
            &table.workspace_version,
            &table.database_id,
            &table.schema,
            &table.table,
        ];
        if let Some(revision) = table.revision {
            if revision < 0 || columns.as_array().is_none_or(Vec::is_empty) {
                return Ok(None);
            }
            let updated = sql(client.execute(
                "INSERT INTO defnex.schema_baselines AS b
                    (workspace_version,database_id,schema_name,table_name,columns_json)
                 SELECT $1,$2,$3,$4,$5::text::jsonb FROM defnex.current_workspace WHERE version=$1
                   AND ($6::bigint=0 OR EXISTS(SELECT FROM defnex.schema_baselines
                       WHERE workspace_version=$1 AND database_id=$2 AND schema_name=$3 AND table_name=$4))
                 ON CONFLICT(workspace_version,database_id,schema_name,table_name)
                 DO UPDATE SET columns_json=excluded.columns_json,captured_at=now(),revision=b.revision+1
                 WHERE b.revision=$6",
                &[args[0],args[1],args[2],args[3],&columns.to_string(),&revision])).await?;
            if updated == 0 {
                return Ok(None);
            }
        }
        let row = sql(client.query_opt(
            "SELECT json_build_object('revision',revision,'captured_at',captured_at,'columns',columns_json)::text
              FROM defnex.schema_baselines WHERE workspace_version=$1 AND database_id=$2
              AND schema_name=$3 AND table_name=$4",args)).await?;
        Ok(Some(match row {
            Some(r) => serde_json::from_str(r.get(0))?,
            None => Value::Null,
        }))
    }
}
