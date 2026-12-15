use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use replicator_core::retry::{retry_async, RetryPolicy};
use replicator_core::{
    AckHandle, BatchApplyOutcome, CanonicalValue, CdcSourceReader, CheckpointRecord,
    CheckpointStore, EngineConfig, EntityRef, MappedChangeOp, ReplicationBatch, Result,
    SchemaMapper, SnapshotMode, SourcePosition, TableMappingConfig, TargetWriter,
    CHECKPOINT_SCHEMA_VERSION,
};
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

use crate::batcher::BatchAccumulator;
use crate::checkpoint::compute_checkpoint_crc32;
use crate::metrics::PipelineMetrics;

/// Execution options for a single `PipelineRunner::run` invocation.
#[derive(Debug, Clone, Default)]
pub struct PipelineRunOptions {
    pub max_batches: Option<u64>,
    pub ensure_target_schema: bool,
    pub mappings_for_schema: Vec<TableMappingConfig>,
}

/// Reason `PipelineRunner::run` stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PipelineStopReason {
    SourceEof,
    MaxBatchesReached,
    Cancelled,
}

/// Summary statistics returned when `PipelineRunner::run` completes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineStats {
    pub batches_committed: u64,
    pub events_applied: u64,
    pub last_position: Option<SourcePosition>,
    pub stop_reason: PipelineStopReason,
}

/// Orchestrates mini-batching, schema mapping, fenced target application,
/// durable checkpoint persistence, and source acknowledgment.
pub struct PipelineRunner {
    config: EngineConfig,
    pipeline_id: String,
    mapper: Arc<SchemaMapper>,
    checkpoint_store: Arc<dyn CheckpointStore>,
    metrics: Option<Arc<PipelineMetrics>>,
}

impl PipelineRunner {
    pub fn new(
        config: EngineConfig,
        pipeline_id: impl Into<String>,
        mapper: Arc<SchemaMapper>,
        checkpoint_store: Arc<dyn CheckpointStore>,
    ) -> Self {
        Self {
            config,
            pipeline_id: pipeline_id.into(),
            mapper,
            checkpoint_store,
            metrics: None,
        }
    }

    pub fn with_metrics(mut self, metrics: Arc<PipelineMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub async fn run(
        &self,
        source: &mut dyn CdcSourceReader,
        writer: &dyn TargetWriter,
        cancel: CancellationToken,
        options: PipelineRunOptions,
    ) -> Result<PipelineStats> {
        self.config.validate()?;
        struct UpGuard<'a>(Option<&'a PipelineMetrics>);
        impl Drop for UpGuard<'_> {
            fn drop(&mut self) {
                if let Some(m) = self.0 {
                    m.set_up(false);
                }
            }
        }
        if let Some(m) = &self.metrics {
            m.set_up(true);
        }
        let _up_guard = UpGuard(self.metrics.as_deref());

        if options.ensure_target_schema {
            for mapping in &options.mappings_for_schema {
                writer.ensure_target_schema(mapping).await?;
            }
        }

        let existing_checkpoint = self.checkpoint_store.load().await?;
        let mut resume_from = existing_checkpoint.as_ref().map(|c| c.position.clone());
        let mut start_batch_seq = existing_checkpoint
            .as_ref()
            .map_or(1, |c| c.batch_seq.saturating_add(1));
        let mut cumulative_events_applied = existing_checkpoint
            .as_ref()
            .map_or(0, |c| c.events_applied);

        let mut batches_committed: u64 = 0;
        let mut events_applied: u64 = 0;
        let mut last_position = resume_from.clone();

        if options.max_batches == Some(0) {
            return Ok(PipelineStats {
                batches_committed,
                events_applied,
                last_position,
                stop_reason: PipelineStopReason::MaxBatchesReached,
            });
        }

        let retry_policy = RetryPolicy::from_engine_config(&self.config);
        let evolution_targets: HashSet<String> = options
            .mappings_for_schema
            .iter()
            .filter(|m| m.schema_evolution)
            .map(|m| m.target_name.to_ascii_lowercase())
            .collect();

        // Phase 1: Optional Initial Snapshot prior to CDC streaming
        if existing_checkpoint.is_none() && self.config.snapshot_mode != SnapshotMode::CdcOnly {
            if let Some(mut snap_stream) = source
                .start_snapshot(
                    &options.mappings_for_schema,
                    self.config.channel_capacity,
                    cancel.clone(),
                )
                .await?
            {
                let mut snap_acc = BatchAccumulator::new(
                    self.config.batch_size,
                    self.config.max_batch_bytes,
                    resume_from.clone(),
                )
                .with_start_batch_seq(start_batch_seq);
                while let Some(item) = snap_stream.events.recv().await {
                    let ev = item?;
                    if let Some(batch) = snap_acc.push(ev) {
                        let new_total = self
                            .commit_batch(
                                &batch,
                                writer,
                                snap_stream.ack.as_ref(),
                                &retry_policy,
                                Some(&cancel),
                                cumulative_events_applied,
                                &evolution_targets,
                            )
                            .await?;
                        events_applied += new_total - cumulative_events_applied;
                        cumulative_events_applied = new_total;
                        batches_committed += 1;
                        last_position = Some(batch.high_watermark);
                        start_batch_seq = batch.batch_seq.saturating_add(1);
                    }
                }
                if let Some(tail) = snap_acc.flush() {
                    let new_total = self
                        .commit_batch(
                            &tail,
                            writer,
                            snap_stream.ack.as_ref(),
                            &retry_policy,
                            Some(&cancel),
                            cumulative_events_applied,
                            &evolution_targets,
                        )
                        .await?;
                    events_applied += new_total - cumulative_events_applied;
                    cumulative_events_applied = new_total;
                    batches_committed += 1;
                    last_position = Some(tail.high_watermark);
                    start_batch_seq = tail.batch_seq.saturating_add(1);
                }
                resume_from = last_position.clone();
            }

            if self.config.snapshot_mode == SnapshotMode::InitialOnly {
                return Ok(PipelineStats {
                    batches_committed,
                    events_applied,
                    last_position,
                    stop_reason: PipelineStopReason::SourceEof,
                });
            }
        }

        if cancel.is_cancelled() {
            return Ok(PipelineStats {
                batches_committed,
                events_applied,
                last_position,
                stop_reason: PipelineStopReason::Cancelled,
            });
        }

        let mut stream = source
            .start(
                resume_from.clone(),
                self.config.channel_capacity,
                cancel.clone(),
            )
            .await?;

        let mut acc = BatchAccumulator::new(
            self.config.batch_size,
            self.config.max_batch_bytes,
            resume_from,
        )
        .with_start_batch_seq(start_batch_seq);

        let batch_timeout = Duration::from_millis(self.config.batch_timeout_ms);
        let mut deadline: Option<tokio::time::Instant> = None;
        let stop_reason: PipelineStopReason;

        loop {
            tokio::select! {
                biased;

                _ = cancel.cancelled() => {
                    stop_reason = PipelineStopReason::Cancelled;
                    break;
                }

                _ = async {
                    match deadline {
                        Some(dl) => tokio::time::sleep_until(dl).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    deadline = None;
                    if let Some(batch) = acc.flush() {
                        match self
                            .commit_batch(
                                &batch,
                                writer,
                                stream.ack.as_ref(),
                                &retry_policy,
                                Some(&cancel),
                                cumulative_events_applied,
                                &evolution_targets,
                            )
                            .await
                        {
                            Ok(new_total) => {
                                events_applied += new_total - cumulative_events_applied;
                                cumulative_events_applied = new_total;
                                batches_committed += 1;
                                last_position = Some(batch.high_watermark);
                            }
                            Err(err) if err.is_cancelled() => {
                                stop_reason = PipelineStopReason::Cancelled;
                                break;
                            }
                            Err(err) => return Err(err),
                        }

                        if options
                            .max_batches
                            .is_some_and(|max| batches_committed >= max)
                        {
                            stop_reason = PipelineStopReason::MaxBatchesReached;
                            break;
                        }
                    }
                }

                maybe_ev = stream.events.recv() => {
                    match maybe_ev {
                        Some(Ok(event)) => {
                            let was_empty = acc.is_empty();
                            if let Some(batch) = acc.push(event) {
                                deadline = None;
                                match self
                                    .commit_batch(
                                        &batch,
                                        writer,
                                        stream.ack.as_ref(),
                                        &retry_policy,
                                        Some(&cancel),
                                        cumulative_events_applied,
                                        &evolution_targets,
                                    )
                                    .await
                                {
                                    Ok(new_total) => {
                                        events_applied += new_total - cumulative_events_applied;
                                        cumulative_events_applied = new_total;
                                        batches_committed += 1;
                                        last_position = Some(batch.high_watermark);
                                    }
                                    Err(err) if err.is_cancelled() => {
                                        stop_reason = PipelineStopReason::Cancelled;
                                        break;
                                    }
                                    Err(err) => return Err(err),
                                }

                                if options
                                    .max_batches
                                    .is_some_and(|max| batches_committed >= max)
                                {
                                    stop_reason = PipelineStopReason::MaxBatchesReached;
                                    break;
                                }
                            } else if was_empty && !acc.is_empty() {
                                deadline = Some(tokio::time::Instant::now() + batch_timeout);
                            }
                        }
                        Some(Err(err)) => {
                            return Err(err);
                        }
                        None => {
                            stop_reason = PipelineStopReason::SourceEof;
                            break;
                        }
                    }
                }
            }
        }

        let should_flush_tail = match stop_reason {
            PipelineStopReason::SourceEof => true,
            PipelineStopReason::Cancelled => self.config.flush_on_shutdown,
            PipelineStopReason::MaxBatchesReached => false,
        };

        if should_flush_tail {
            if let Some(batch) = acc.flush() {
                let new_total = self
                    .commit_batch(
                        &batch,
                        writer,
                        stream.ack.as_ref(),
                        &retry_policy,
                        None,
                        cumulative_events_applied,
                        &evolution_targets,
                    )
                    .await?;
                events_applied += new_total - cumulative_events_applied;
                batches_committed += 1;
                last_position = Some(batch.high_watermark);
            }
        }

        Ok(PipelineStats {
            batches_committed,
            events_applied,
            last_position,
            stop_reason,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn commit_batch(
        &self,
        batch: &ReplicationBatch,
        writer: &dyn TargetWriter,
        ack: &dyn AckHandle,
        retry_policy: &RetryPolicy,
        cancel: Option<&CancellationToken>,
        prior_events_applied: u64,
        evolution_targets: &HashSet<String>,
    ) -> Result<u64> {
        let start = Instant::now();
        let outcome = match self
            .try_apply_batch(batch, writer, retry_policy, cancel, evolution_targets)
            .await
        {
            Ok(outcome) => outcome,
            Err(err) if err.is_cancelled() => return Err(err),
            Err(err) => {
                if let Some(m) = &self.metrics {
                    m.record_batch_error();
                }
                if self.config.dlq.enabled {
                    self.write_dlq_batch(batch, &err.to_string()).await?;
                    if let Some(m) = &self.metrics {
                        m.record_dlq(batch.events.len() as u64);
                    }
                    BatchApplyOutcome {
                        applied_events: 0,
                        upserts: 0,
                        deletes: 0,
                    }
                } else {
                    return Err(err);
                }
            }
        };

        let new_total_events = prior_events_applied.saturating_add(outcome.applied_events as u64);
        let mut record = CheckpointRecord {
            schema_version: CHECKPOINT_SCHEMA_VERSION,
            pipeline_id: self.pipeline_id.clone(),
            batch_seq: batch.batch_seq,
            position: batch.high_watermark.clone(),
            events_applied: new_total_events,
            updated_at_epoch_ms: chrono::Utc::now().timestamp_millis(),
            crc32: 0,
        };
        record.crc32 = compute_checkpoint_crc32(&record);

        self.checkpoint_store.save(&record).await?;
        ack.acknowledge(&batch.high_watermark).await?;

        if let Some(m) = &self.metrics {
            m.record_batch_success(
                outcome.applied_events as u64,
                outcome.upserts as u64,
                outcome.deletes as u64,
                start.elapsed(),
            );
        }

        Ok(new_total_events)
    }

    async fn try_apply_batch(
        &self,
        batch: &ReplicationBatch,
        writer: &dyn TargetWriter,
        retry_policy: &RetryPolicy,
        cancel: Option<&CancellationToken>,
        evolution_targets: &HashSet<String>,
    ) -> Result<BatchApplyOutcome> {
        let mapped = self.mapper.map_batch(batch)?;
        if !evolution_targets.is_empty() {
            let mut per_entity: BTreeMap<(Option<String>, String), BTreeMap<String, CanonicalValue>> =
                BTreeMap::new();
            for rec in &mapped.records {
                if evolution_targets.contains(&rec.target_entity.name.to_ascii_lowercase()) {
                    let cols = per_entity
                        .entry((
                            rec.target_entity.namespace.clone(),
                            rec.target_entity.name.clone(),
                        ))
                        .or_default();
                    if let MappedChangeOp::Insert { after } | MappedChangeOp::Update { after, .. } =
                        &rec.op
                    {
                        for (k, v) in after {
                            cols.entry(k.clone()).or_insert_with(|| v.clone());
                        }
                    }
                }
            }
            for ((ns, name), col_map) in per_entity {
                let cols: Vec<(String, CanonicalValue)> = col_map.into_iter().collect();
                writer
                    .ensure_columns(&EntityRef::new(ns, name), &cols)
                    .await?;
            }
        }
        retry_async(retry_policy, cancel, || writer.apply_batch(&mapped)).await
    }

    async fn write_dlq_batch(&self, batch: &ReplicationBatch, error: &str) -> Result<()> {
        let path = self.config.dlq.path.clone().unwrap_or_else(|| {
            std::path::PathBuf::from(format!("defnex_dlq_{}.jsonl", self.pipeline_id))
        });
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(parent).await?;
            }
        }
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .await?;
        let line = serde_json::json!({
            "pipeline_id": self.pipeline_id,
            "batch_seq": batch.batch_seq,
            "error": error,
            "timestamp_ms": chrono::Utc::now().timestamp_millis(),
            "event_count": batch.events.len(),
            "events": batch.events,
        });
        let mut bytes = serde_json::to_vec(&line)?;
        bytes.push(b'\n');
        file.write_all(&bytes).await?;
        file.flush().await?;
        file.sync_all().await?;
        Ok(())
    }
}
