use std::sync::Arc;
use std::time::{Duration, Instant};

use replicator_core::retry::{retry_async, RetryPolicy};
use replicator_core::{
    AckHandle, CdcSourceReader, CheckpointRecord, CheckpointStore, EngineConfig, ReplicationBatch,
    Result, SchemaMapper, SourcePosition, TableMappingConfig, TargetWriter,
    CHECKPOINT_SCHEMA_VERSION,
};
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
        let resume_from = existing_checkpoint.as_ref().map(|c| c.position.clone());
        let start_batch_seq = existing_checkpoint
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
        let retry_policy = RetryPolicy::from_engine_config(&self.config);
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
                            )
                            .await
                        {
                            Ok(new_total) => {
                                cumulative_events_applied = new_total;
                                batches_committed += 1;
                                events_applied += batch.events.len() as u64;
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
                                    )
                                    .await
                                {
                                    Ok(new_total) => {
                                        cumulative_events_applied = new_total;
                                        batches_committed += 1;
                                        events_applied += batch.events.len() as u64;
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
                    )
                    .await?;
                let _ = new_total;
                batches_committed += 1;
                events_applied += batch.events.len() as u64;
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

    async fn commit_batch(
        &self,
        batch: &ReplicationBatch,
        writer: &dyn TargetWriter,
        ack: &dyn AckHandle,
        retry_policy: &RetryPolicy,
        cancel: Option<&CancellationToken>,
        prior_events_applied: u64,
    ) -> Result<u64> {
        let start = Instant::now();
        let mapped = self.mapper.map_batch(batch)?;

        let outcome = match retry_async(retry_policy, cancel, || writer.apply_batch(&mapped)).await {
            Ok(outcome) => outcome,
            Err(err) => {
                if let Some(m) = &self.metrics {
                    m.record_batch_error();
                }
                return Err(err);
            }
        };

        let new_total_events = prior_events_applied.saturating_add(batch.events.len() as u64);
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
                batch.events.len() as u64,
                outcome.upserts as u64,
                outcome.deletes as u64,
                start.elapsed(),
            );
        }

        Ok(new_total_events)
    }
}
