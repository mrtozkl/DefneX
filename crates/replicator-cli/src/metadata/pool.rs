//! One PostgreSQL session per member, one independently fenced cursor per Kafka shard.
use super::*;
use crate::{rotation, shutdown_signal, target_auto_create, ui};
use replicator_core::{SchemaMapper, SnapshotMode, SourceConfig, WorkspaceConfig};
use replicator_engine::{MetricsRegistry, PipelineRunOptions, PipelineRunner};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    sync::Arc,
};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

#[derive(Debug, clap::Args)]
pub(crate) struct PoolArgs {
    /// Workspace Kafka connection ID.
    #[arg(long)]
    source: String,
    /// Workspace destination connection ID.
    #[arg(long)]
    target: String,
    #[arg(long, default_value = "secrets.env")]
    secrets: PathBuf,
    #[arg(long)]
    metrics_bind: Option<SocketAddr>,
}

fn shards(ws: &WorkspaceConfig, args: &PoolArgs) -> Result<Vec<String>> {
    let mut result = Vec::new();
    let mut expected = None;
    let mut seen = BTreeSet::new();
    for job in ws
        .jobs
        .iter()
        .filter(|j| j.enabled && j.source_db_id == args.source && j.target_db_id == args.target)
    {
        let SourceConfig::Kafka(k) = ws.build_pipeline_config(&job.job_id)?.source else {
            return Err(ReplicatorError::config("pool requires a Kafka source"));
        };
        let ids: BTreeSet<_> = job.source_options.partitions.iter().copied().collect();
        if job.engine.snapshot_mode != SnapshotMode::CdcOnly
            || ids.is_empty()
            || !job.engine.target_fencing
            || job.source_options.partition_workers.is_none()
            || expected.get_or_insert(ids.clone()) != &ids
            || k.partitions.into_iter().any(|p| !seen.insert(p))
        {
            return Err(ReplicatorError::config("Kafka pool needs fenced CDC jobs with the same explicit partitions and disjoint assignments"));
        }
        result.push(job.job_id.clone());
    }
    if expected.as_ref() != Some(&seen) {
        return Err(ReplicatorError::config(
            "Kafka pool has missing partition jobs",
        ));
    }
    result.sort();
    Ok(result)
}

fn assigned<'a>(jobs: &'a [String], members: &[i32], pid: i32) -> Result<BTreeSet<&'a str>> {
    let index = members
        .binary_search(&pid)
        .map_err(|_| ReplicatorError::checkpoint("Kafka membership lost"))?;
    Ok(jobs
        .iter()
        .skip(index)
        .step_by(members.len())
        .map(String::as_str)
        .collect())
}

struct Member {
    args: PoolArgs,
    db: MetadataConfig,
    snapshot: workspace::Snapshot,
    registry: Arc<MetricsRegistry>,
}

struct Worker {
    token: CancellationToken,
    task: JoinHandle<Result<()>>,
}

impl Member {
    async fn launch(&self, job: &str) -> Result<Option<Worker>> {
        let client = self.db.connect().await?;
        // A departing owner may still be draining. Retry on the next membership poll.
        if !try_lock_job(&client, job).await? {
            return Ok(None);
        }
        if sql(client.query_opt("SELECT stop_requested FROM defnex.pipeline_runs WHERE pipeline_id=$1 ORDER BY run_id DESC LIMIT 1", &[&job])).await?
            .is_some_and(|r|r.get::<_,bool>(0)) {
            return Ok(None);
        }
        let cfg = self.snapshot.pipeline(job, &self.args.secrets).await?;
        let metrics = self
            .registry
            .register(job, "kafka", cfg.target_engine().to_string());
        let rotation =
            rotation::Plan::new(Some(&self.snapshot), &cfg, &self.args.secrets, &metrics)?;
        let store = PgStore {
            client,
            job: job.to_owned(),
            run_id: None,
            guarded: false,
            catalog: None,
        };
        let owner = Run::start_owned(
            store,
            &cfg,
            metrics.clone(),
            Some(self.snapshot.version),
            None,
        )
        .await?;
        let mapper = Arc::new(SchemaMapper::new(
            cfg.source_engine(),
            cfg.target_engine(),
            cfg.mappings.clone(),
        ));
        owner.bind_rotation(&rotation);
        let runner = PipelineRunner::new(
            cfg.engine.clone(),
            job.to_owned(),
            mapper.clone(),
            owner.store.clone(),
        )
        .with_metrics(metrics);
        let token = CancellationToken::new();
        let cancel = token.clone();
        tracing::info!(job, "acquired Kafka partition job");
        let task = tokio::spawn(async move {
            let result = owner
                .supervise(cancel.clone(), async {
                    let mut source = rotation.source(&cfg.source, mapper)?;
                    let target = rotation.target(&cfg.target).await?;
                    runner
                        .run(
                            source.as_mut(),
                            target.as_ref(),
                            cancel.clone(),
                            PipelineRunOptions {
                                max_batches: None,
                                ensure_target_schema: target_auto_create(&cfg.target),
                                mappings_for_schema: cfg.mappings,
                            },
                        )
                        .await
                })
                .await;
            match result {
                Err(e) if !e.is_cancelled() => Err(e),
                _ if cancel.is_cancelled() => Ok(()),
                _ => Err(ReplicatorError::checkpoint(
                    "Kafka job stopped unexpectedly",
                )),
            }
        });
        Ok(Some(Worker { token, task }))
    }

    async fn balance(&self, tasks: &mut BTreeMap<String, Worker>) -> Result<()> {
        let jobs = shards(&self.snapshot.raw, &self.args)?;
        let key = serde_json::to_string(&(&self.args.source, &self.args.target))?;
        let client = self.db.connect().await?;
        let pid: i32 = sql(client.query_one(
            "SELECT pg_backend_pid(),pg_advisory_lock_shared(160370002,hashtext($1))",
            &[&key],
        ))
        .await?
        .get(0);
        loop {
            workspace::check_version(&client, self.snapshot.version).await?;
            let members: Vec<i32> = sql(client.query(
                "SELECT DISTINCT pid FROM pg_locks WHERE locktype='advisory' AND granted
                 AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
                 AND classid=160370002 AND objid=hashtext($1)::oid AND objsubid=2
                 AND mode='ShareLock' AND pid IS NOT NULL ORDER BY pid",
                &[&key],
            ))
            .await?
            .iter()
            .map(|r| r.get(0))
            .collect();
            let desired = assigned(&jobs, &members, pid)?;
            for (job, worker) in tasks.iter() {
                if !desired.contains(job.as_str()) {
                    worker.token.cancel();
                }
            }
            let done: Vec<_> = tasks
                .iter()
                .filter(|(_, w)| w.task.is_finished())
                .map(|(j, _)| j.clone())
                .collect();
            for job in done {
                tasks
                    .remove(&job)
                    .unwrap()
                    .task
                    .await
                    .map_err(|_| ReplicatorError::fatal("Kafka task failed"))??;
            }
            for job in desired {
                if !tasks.contains_key(job) {
                    if let Some(worker) = self.launch(job).await? {
                        tasks.insert(job.to_owned(), worker);
                    }
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
}

pub(crate) async fn run(args: PoolArgs) -> Result<()> {
    let db = MetadataConfig::initialize()
        .await?
        .ok_or_else(|| ReplicatorError::config("Kafka pool requires managed PostgreSQL"))?;
    let snapshot = db.workspace().await?;
    let registry = Arc::new(MetricsRegistry::new());
    if let Some(addr) = args.metrics_bind {
        tokio::spawn(ui::serve_metrics_only(registry.clone(), addr));
    }
    let member = Member {
        args,
        db,
        snapshot,
        registry,
    };
    let mut tasks = BTreeMap::new();
    let mut result = tokio::select! {
        signal=shutdown_signal()=>signal.map_err(ReplicatorError::from),
        result=member.balance(&mut tasks)=>result,
    };
    for w in tasks.values() {
        w.token.cancel();
    }
    for w in tasks.into_values() {
        result = result.and(
            w.task
                .await
                .unwrap_or_else(|_| Err(ReplicatorError::fatal("Kafka task failed"))),
        );
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn assignment_covers_every_shard_after_join_and_loss() {
        let jobs: Vec<_> = (0..7).map(|n| n.to_string()).collect();
        for members in [&[3][..], &[3, 6], &[3, 6, 8], &[6, 8]] {
            let mut all = BTreeSet::new();
            for pid in members {
                for job in assigned(&jobs, members, *pid).unwrap() {
                    assert!(all.insert(job));
                }
            }
            assert_eq!(all.len(), jobs.len());
        }
        assert!(assigned(&jobs, &[], 5).is_err());
    }
}
