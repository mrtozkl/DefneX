use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use replicator_core::retry::{retry_async, RetryPolicy};
use replicator_core::{
    AckHandle, BatchApplyOutcome, CanonicalValue, CdcSourceReader, CheckpointRecord,
    CheckpointStore, EngineConfig, EntityRef, MappedChangeOp, ReplicationBatch, ReplicatorError,
    Result, SchemaMapper, SnapshotMode, SourcePosition, TableMappingConfig, TargetWriter,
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

        let checkpoint = self.checkpoint_store.load().await?;
        if let Some(saved) = &checkpoint {
            if saved.pipeline_id != self.pipeline_id || saved.position.engine() != source.engine() {
                return Err(ReplicatorError::checkpoint(format!(
                    "checkpoint belongs to pipeline '{}' ({}) but requested '{}' ({})",
                    saved.pipeline_id,
                    saved.position.engine(),
                    self.pipeline_id,
                    source.engine()
                )));
            }
        }
        let mut stats = PipelineStats {
            batches_committed: 0,
            events_applied: 0,
            last_position: checkpoint.as_ref().map(|c| c.position.clone()),
            stop_reason: PipelineStopReason::SourceEof,
        };
        let mut batch_seq = checkpoint.as_ref().map_or(0, |c| c.batch_seq);
        let prior_applied = checkpoint.as_ref().map_or(0, |c| c.events_applied);
        let mode = self.config.snapshot_mode;
        if options.max_batches == Some(0) {
            stats.stop_reason = PipelineStopReason::MaxBatchesReached;
            return Ok(stats);
        }
        if cancel.is_cancelled() {
            stats.stop_reason = PipelineStopReason::Cancelled;
            return Ok(stats);
        }
        if checkpoint.is_some() && mode == SnapshotMode::InitialOnly {
            return Ok(stats);
        }
        if options.ensure_target_schema {
            for mapping in &options.mappings_for_schema {
                if self.mapper.direction() == replicator_core::MappingDirection::R2R
                    && !mapping.column_renames.is_empty()
                {
                    let mut target = mapping.clone();
                    target.key_columns = mapping.target_key_columns();
                    writer.ensure_target_schema(&target).await?;
                } else {
                    writer.ensure_target_schema(mapping).await?;
                }
            }
        }

        let retry_policy = RetryPolicy::from_engine_config(&self.config);
        let evolution_targets: HashSet<String> = options
            .mappings_for_schema
            .iter()
            .filter(|m| m.schema_evolution)
            .map(|m| m.target_name.to_ascii_lowercase())
            .collect();

        let mut snapshot = checkpoint.is_none() && mode != SnapshotMode::CdcOnly;
        let capacity = self.config.channel_capacity;
        let timeout = Duration::from_millis(self.config.batch_timeout_ms);
        loop {
            let (mut stream, mut snapshot_boundary) = if snapshot {
                source
                    .open_snapshot(mode, &options.mappings_for_schema, capacity, cancel.clone())
                    .await?
                    .ok_or_else(|| {
                        ReplicatorError::config(format!(
                            "{} does not implement initial snapshots",
                            source.engine()
                        ))
                    })?
            } else {
                (
                    source
                        .start(stats.last_position.clone(), capacity, cancel.clone())
                        .await?,
                    None,
                )
            };
            // Some readers supply the complete cut, including partitions without events.
            let mut last_snapshot_position = None;
            let mut acc = BatchAccumulator::new(
                self.config.batch_size,
                self.config.max_batch_bytes,
                stats.last_position.clone(),
            )
            .with_start_batch_seq(batch_seq.saturating_add(1));
            let mut deadline = None;

            loop {
                let mut eof = false;
                let batch = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        stats.stop_reason = PipelineStopReason::Cancelled;
                        if snapshot || !self.config.flush_on_shutdown {
                            return Ok(stats);
                        }
                        acc.flush()
                    }
                    _ = async {
                        if let Some(dl) = deadline {
                            tokio::time::sleep_until(dl).await;
                        }
                    }, if deadline.is_some() => acc.flush(),
                    item = stream.events.recv() => match item {
                        Some(event) => {
                            let event = event?;
                            if event.position.engine() != source.engine() {
                                return Err(ReplicatorError::protocol(
                                    "event position does not match the source engine",
                                ));
                            }
                            if acc.is_empty() {
                                deadline = Some(tokio::time::Instant::now() + timeout);
                            }
                            match acc.push(event) {
                                Some(batch) => Some(batch),
                                None => continue,
                            }
                        }
                        None => {
                            eof = true;
                            acc.flush()
                        }
                    }
                };
                deadline = None;
                if let Some(batch) = batch {
                    let start = Instant::now();
                    let cancelling = stats.stop_reason == PipelineStopReason::Cancelled;
                    let token = (!cancelling).then_some(&cancel);
                    let outcome = match self
                        .apply_or_queue(&batch, writer, &retry_policy, token, &evolution_targets)
                        .await
                    {
                        Ok(outcome) => outcome,
                        Err(err) if err.is_cancelled() => {
                            stats.stop_reason = PipelineStopReason::Cancelled;
                            return Ok(stats);
                        }
                        Err(err) => return Err(err),
                    };
                    batch_seq = batch.batch_seq;
                    stats.events_applied = stats
                        .events_applied
                        .saturating_add(outcome.applied_events as u64);
                    stats.batches_committed += 1;
                    if snapshot {
                        // A snapshot cannot resume mid-scan. Publish its cursor only at clean EOF.
                        last_snapshot_position = Some(batch.high_watermark);
                    } else {
                        self.save_and_ack(
                            batch_seq,
                            &batch.high_watermark,
                            prior_applied.saturating_add(stats.events_applied),
                            stream.ack.as_ref(),
                        )
                        .await?;
                        stats.last_position = Some(batch.high_watermark);
                    }
                    if let Some(m) = &self.metrics {
                        m.record_batch_success(
                            outcome.applied_events as u64,
                            outcome.upserts as u64,
                            outcome.deletes as u64,
                            start.elapsed(),
                        );
                    }
                }
                if stats.stop_reason == PipelineStopReason::Cancelled || cancel.is_cancelled() {
                    stats.stop_reason = PipelineStopReason::Cancelled;
                    return Ok(stats);
                }
                if eof {
                    if let Some(position) = snapshot_boundary
                        .take()
                        .or_else(|| last_snapshot_position.take())
                    {
                        if position.engine() != source.engine() {
                            return Err(ReplicatorError::protocol(
                                "snapshot boundary belongs to another source",
                            ));
                        }
                        self.save_and_ack(
                            batch_seq,
                            &position,
                            stats.events_applied,
                            stream.ack.as_ref(),
                        )
                        .await?;
                        stats.last_position = Some(position);
                    }
                }
                if options
                    .max_batches
                    .is_some_and(|n| stats.batches_committed >= n)
                {
                    stats.stop_reason = PipelineStopReason::MaxBatchesReached;
                    return Ok(stats);
                }
                if eof {
                    break;
                }
            }
            if !snapshot || mode == SnapshotMode::InitialOnly {
                return Ok(stats);
            }
            snapshot = false;
        }
    }

    async fn apply_or_queue(
        &self,
        batch: &ReplicationBatch,
        writer: &dyn TargetWriter,
        retry_policy: &RetryPolicy,
        cancel: Option<&CancellationToken>,
        evolution_targets: &HashSet<String>,
    ) -> Result<BatchApplyOutcome> {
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

        Ok(outcome)
    }

    async fn save_and_ack(
        &self,
        batch_seq: u64,
        position: &SourcePosition,
        events_applied: u64,
        ack: &dyn AckHandle,
    ) -> Result<()> {
        let mut record = CheckpointRecord {
            schema_version: CHECKPOINT_SCHEMA_VERSION,
            pipeline_id: self.pipeline_id.clone(),
            batch_seq,
            position: position.clone(),
            events_applied,
            updated_at_epoch_ms: chrono::Utc::now().timestamp_millis(),
            crc32: 0,
        };
        record.crc32 = compute_checkpoint_crc32(&record);

        self.checkpoint_store.save(&record).await?;
        ack.acknowledge(position).await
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
            let mut per_entity: BTreeMap<
                (Option<String>, String),
                BTreeMap<String, CanonicalValue>,
            > = BTreeMap::new();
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
