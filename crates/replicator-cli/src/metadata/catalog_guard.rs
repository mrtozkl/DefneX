use super::*;
use replicator_core::{DatabaseDefinition, PipelineConfig};

pub(super) struct Guard {
    version: i64,
    cfg: PipelineConfig,
    pub rotation: std::sync::OnceLock<crate::rotation::Plan>,
}

impl Guard {
    pub fn new(cfg: &PipelineConfig, version: i64) -> Self {
        Self {
            version,
            cfg: cfg.clone(),
            rotation: Default::default(),
        }
    }

    async fn read(&self) -> Result<String> {
        let mut cfg = self.cfg.clone();
        if let Some(plan) = self.rotation.get() {
            plan.refresh_standby(&mut cfg).await?;
        }
        let source: DatabaseDefinition =
            serde_json::from_value(serde_json::to_value(&cfg.source)?)?;
        let target: DatabaseDefinition =
            serde_json::from_value(serde_json::to_value(&cfg.target)?)?;
        let mut catalog = Vec::new();
        for m in &cfg.mappings {
            for (db, schema, name) in [
                (&source, &m.source_namespace, &m.source_name),
                (&target, &m.target_namespace, &m.target_name),
            ] {
                let columns =
                    replicator_connectors::catalog::browse(db, schema.as_deref(), Some(name))
                        .await?;
                if columns.is_empty() {
                    return Err(ReplicatorError::checkpoint(
                        "catalog table missing or inaccessible",
                    ));
                }
                catalog.push((schema, name, columns));
            }
        }
        Ok(serde_json::to_string(&catalog)?)
    }
    async fn current(&self) -> Result<String> {
        tokio::time::timeout(Duration::from_secs(30), self.read())
            .await
            .map_err(|_| ReplicatorError::checkpoint("catalog guard timeout"))?
    }
    pub async fn check(&self, client: &Client) -> Result<()> {
        let definition = self.current().await?;
        let params: &[&(dyn tokio_postgres::types::ToSql + Sync)] =
            &[&self.cfg.pipeline_id, &self.version, &definition];
        sql(client.execute(
            "INSERT INTO defnex.catalog_contracts(pipeline_id,workspace_version,definition)
            SELECT $1,$2,$3::text::jsonb WHERE NOT EXISTS(
               SELECT FROM defnex.catalog_contracts WHERE pipeline_id=$1 AND workspace_version=$2)
            AND COALESCE((SELECT definition=$3::text::jsonb FROM defnex.catalog_contracts
                 WHERE pipeline_id=$1 ORDER BY workspace_version DESC LIMIT 1),true)
            ON CONFLICT DO NOTHING",
            params,
        ))
        .await?;
        if sql(client.query_opt(
            "SELECT 1 FROM defnex.catalog_contracts WHERE pipeline_id=$1 AND workspace_version=$2
            AND definition=$3::text::jsonb",
            params,
        ))
        .await?
        .is_none()
        {
            return Err(ReplicatorError::checkpoint("source or target catalog drift. Inspect both schemas using metadata catalog-review"));
        }
        Ok(())
    }
}

#[derive(Debug, clap::Args)]
pub(crate) struct Review {
    #[arg(long)]
    job: String,
    #[arg(long, default_value = "secrets.env")]
    secrets: PathBuf,
    #[arg(long)]
    approve: Option<String>,
}

pub(super) async fn review(cfg: &MetadataConfig, args: Review) -> Result<()> {
    use serde_json::json;
    use sha2::{Digest, Sha256};
    let mut owner = PgStore::acquire(cfg, &args.job).await?;
    owner.ensure_resolved().await?;
    let snapshot = cfg.workspace().await?;
    let pipeline = snapshot.pipeline(&args.job, &args.secrets).await?;
    if !pipeline.engine.catalog_guard {
        return Err(ReplicatorError::config("catalog_guard must be enabled"));
    }
    let definition = Guard::new(&pipeline, snapshot.version).current().await?;
    let previous=sql(owner.client.query_opt(
        "SELECT definition::text FROM defnex.catalog_contracts WHERE pipeline_id=$1 ORDER BY workspace_version DESC LIMIT 1",
        &[&args.job])).await?.map(|row|row.get::<_,String>(0));
    let before = previous
        .as_deref()
        .map(serde_json::from_str::<serde_json::Value>)
        .transpose()?;
    let current: serde_json::Value = serde_json::from_str(&definition)?;
    let report =
        json!({"job":args.job,"version":snapshot.version,"baseline":before,"catalog":current});
    let digest = hex::encode(Sha256::digest(serde_json::to_vec(&report)?));
    if let Some(approved) = args.approve {
        if approved != digest || before.as_ref() == Some(&current) {
            return Err(ReplicatorError::config("Stale or unchanged schema review"));
        }
        owner.verify_ownership().await?;
        workspace::check_version(&owner.client, snapshot.version).await?;
        let tx = sql(owner.client.transaction()).await?;
        sql(tx.execute(
            "INSERT INTO defnex.catalog_contracts(pipeline_id,workspace_version,definition)
            VALUES($1,$2,$3::text::jsonb) ON CONFLICT(pipeline_id,workspace_version)
            DO UPDATE SET definition=EXCLUDED.definition,captured_at=clock_timestamp()",
            &[&args.job, &snapshot.version, &definition],
        ))
        .await?;
        sql(tx.query_one(
            "SELECT defnex.internal_audit('cli','catalog.approve',$1,
          jsonb_build_object('digest',$2::text,'version',$3::bigint),true)",
            &[&args.job, &digest, &snapshot.version],
        ))
        .await?;
        sql(tx.commit()).await?;
        println!("{}", json!({"approved":digest}));
    } else {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({"digest":digest,"review":report}))?
        );
    }
    Ok(())
}
