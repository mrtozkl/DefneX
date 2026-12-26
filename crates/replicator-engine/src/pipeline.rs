use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::dlq::Queue;
use replicator_core::retry::{retry_async, RetryPolicy};
use replicator_core::{
    AckHandle, BatchApplyOutcome, CanonicalValue, CdcEvent, CdcSourceReader, CheckpointRecord,
    CheckpointStore, EngineConfig, EngineKind, EntityRef, MappedChangeOp, ReplicationBatch,
    ReplicatorError, Result, SchemaMapper, SnapshotMode, SourcePosition, SourceStream,
    TableMappingConfig, TargetWriter, CHECKPOINT_SCHEMA_VERSION,
};
use tokio_util::sync::CancellationToken;

use crate::batcher::BatchAccumulator;
use crate::checkpoint::compute_checkpoint_crc32;
use crate::metrics::PipelineMetrics;

use replicator_core::traits::RelationSignature;
use replicator_core::{AtomicWrite, SourceTransaction, TransactionSpill};

enum Delivery {
    Batch(ReplicationBatch, Vec<RelationSignature>),
    Spilled(Box<dyn TransactionSpill>, Vec<RelationSignature>),
}

enum PipelineInput {
    Rows(SourceStream),
    Transactions(SourceStream<SourceTransaction>),
}

#[derive(Default)]
struct WriteSample {
    bytes: u64,
    oldest: Option<i64>,
}

impl WriteSample {
    fn include(&mut self, bytes: usize, events: &[CdcEvent]) {
        self.bytes = self.bytes.saturating_add(bytes as u64);
        if let Some(t) = events
            .iter()
            .filter_map(|e| e.event_time_micros)
            .filter(|t| *t > 0)
            .min()
        {
            self.oldest = Some(self.oldest.map_or(t, |prev| prev.min(t)));
        }
    }
}

impl PipelineInput {
    fn sample(&self, metrics: &PipelineMetrics) {
        let (len, capacity) = match self {
            Self::Rows(s) => (s.events.len(), s.events.max_capacity()),
            Self::Transactions(s) => (s.events.len(), s.events.max_capacity()),
        };
        metrics.sample_queue(len, capacity);
    }

    // The producer can keep filling the channel during a long target write.
    // Poll the same future throughout. Never cancel and retry a write to sample it.
    async fn observe_apply<T>(
        &self,
        metrics: Option<&PipelineMetrics>,
        work: impl std::future::Future<Output = T>,
    ) -> T {
        let Some(metrics) = metrics else {
            return work.await;
        };
        metrics.writing(true);
        tokio::pin!(work);
        loop {
            self.sample(metrics);
            tokio::select! {
                biased;
                result = &mut work => {
                    self.sample(metrics);
                    metrics.writing(false);
                    return result;
                }
                _ = tokio::time::sleep(Duration::from_millis(250)) => {}
            }
        }
    }

    fn ack(&self) -> &dyn AckHandle {
        match self {
            Self::Rows(stream) => stream.ack.as_ref(),
            Self::Transactions(stream) => stream.ack.as_ref(),
        }
    }

    async fn next_batch(
        &mut self,
        acc: &mut BatchAccumulator,
        engine: EngineKind,
        timeout: Duration,
        batch_seq: u64,
        max_bytes: usize,
    ) -> Result<Option<Delivery>> {
        match self {
            Self::Transactions(stream) => {
                let Some(events) = stream.events.recv().await.transpose()? else {
                    return Ok(None);
                };
                Ok(Some(match events {
                    SourceTransaction::Memory(events, signatures) => Delivery::Batch(
                        transaction_batch(events, batch_seq, max_bytes, engine)?,
                        signatures,
                    ),
                    SourceTransaction::Spilled(file, signatures) => {
                        Delivery::Spilled(file, signatures)
                    }
                }))
            }
            Self::Rows(stream) => {
                let mut deadline = None;
                loop {
                    let item = tokio::select! {
                        biased;
                        _ = async {
                            if let Some(dl) = deadline {
                                tokio::time::sleep_until(dl).await;
                            }
                        }, if deadline.is_some() => return Ok(acc.flush().map(|batch| Delivery::Batch(batch,Vec::new()))),
                        item = stream.events.recv() => item,
                    };
                    let Some(event) = item.transpose()? else {
                        // Publish the snapshot boundary together with its last partial batch.
                        return Ok(None);
                    };
                    if event.position.engine() != engine {
                        return Err(ReplicatorError::protocol(
                            "event position does not match the source engine",
                        ));
                    }
                    if acc.is_empty() {
                        deadline = Some(tokio::time::Instant::now() + timeout);
                    }
                    if let Some(batch) = acc.push(event) {
                        return Ok(Some(Delivery::Batch(batch, Vec::new())));
                    }
                }
            }
        }
    }
}

fn transaction_batch(
    events: Vec<CdcEvent>,
    batch_seq: u64,
    max_bytes: usize,
    engine: EngineKind,
) -> Result<ReplicationBatch> {
    let last = events
        .last()
        .ok_or_else(|| ReplicatorError::protocol("empty transaction"))?;
    let mut bytes = 0usize;
    for (index, event) in events.iter().enumerate() {
        use SourcePosition::{MssqlLsn, OracleScn, PostgresLsn};
        let same = match (&last.position, &event.position) {
            (
                PostgresLsn {
                    slot, commit_lsn, ..
                },
                PostgresLsn {
                    slot: s,
                    commit_lsn: l,
                    op_seq_in_tx,
                },
            ) => s == slot && l == commit_lsn && *op_seq_in_tx as usize == index,
            (OracleScn { .. }, OracleScn { .. }) => event.position == last.position,
            (
                MssqlLsn { start_lsn, .. },
                MssqlLsn {
                    start_lsn: lsn,
                    seqval,
                },
            ) => {
                lsn == start_lsn
                    && (index == 0
                        || matches!(&events[index-1].position,MssqlLsn{seqval:prev,..} if prev<=seqval))
            }
            _ => false,
        };
        if !same || event.engine != engine || event.position.engine() != engine {
            return Err(ReplicatorError::protocol(
                "mixed or incomplete source transaction",
            ));
        }
        bytes = bytes.saturating_add(event.compute_approx_bytes());
        if bytes > max_bytes {
            return Err(ReplicatorError::fatal(
                "transaction exceeds engine.max_batch_bytes",
            ));
        }
    }
    Ok(ReplicationBatch {
        batch_seq,
        high_watermark: last.position.clone(),
        events,
        byte_size_estimate: bytes,
    })
}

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
    dlq_key: Option<Arc<replicator_core::protected::RecordKey>>,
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
            dlq_key: None,
            metrics: None,
        }
    }

    pub fn with_dlq_key(mut self, key: Arc<replicator_core::protected::RecordKey>) -> Self {
        self.dlq_key = Some(key);
        self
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
        tokio::select! {
            result = self.run_loop(source, writer, cancel, options) => result,
            _ = writer.maintain_connection() => Err(ReplicatorError::fatal("target maintenance exited")),
        }
    }

    async fn run_loop(
        &self,
        source: &mut dyn CdcSourceReader,
        writer: &dyn TargetWriter,
        cancel: CancellationToken,
        options: PipelineRunOptions,
    ) -> Result<PipelineStats> {
        self.config.validate()?;
        self.config
            .validate_transaction_pair(source.engine(), writer.engine())?;
        struct UpGuard<'a>(Option<&'a PipelineMetrics>);
        impl Drop for UpGuard<'_> {
            fn drop(&mut self) {
                if let Some(m) = self.0 {
                    m.set_up(false);
                }
            }
        }
        let _up_guard = UpGuard(self.metrics.as_deref());
        if let Some(m) = &self.metrics {
            m.begin_run();
        }

        if (self.config.catalog_guard || self.config.delivery_guard)
            && self
                .checkpoint_store
                .fencing_token(&self.pipeline_id)
                .is_none()
        {
            return Err(ReplicatorError::config(
                "delivery_guard and catalog_guard require a managed PostgreSQL worker",
            ));
        }
        if self.config.catalog_guard {
            self.checkpoint_store.verify_catalog().await?;
        }
        if self.config.target_fencing || self.config.delivery_guard {
            if options.ensure_target_schema
                || options
                    .mappings_for_schema
                    .iter()
                    .any(|m| m.schema_evolution)
            {
                return Err(ReplicatorError::config(
                    "fenced writes require fixed target tables",
                ));
            }
            if self.config.target_fencing
                && (writer.engine() == replicator_core::EngineKind::Postgres
                    || self.config.target_receipts)
            {
                writer
                    .claim_fence(&self.pipeline_id, self.checkpoint_store.clone())
                    .await?;
            } else {
                // Other targets cannot atomically check an epoch. One durable
                // outstanding write prevents a second owner being admitted.
                self.checkpoint_store.verify_ownership().await?;
            }
        }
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
        if let (Some(m), Some(saved)) = (&self.metrics, &checkpoint) {
            m.checkpoint(saved.updated_at_epoch_ms);
        }
        let mut stats = PipelineStats {
            batches_committed: 0,
            events_applied: 0,
            last_position: checkpoint.as_ref().map(|c| c.position.clone()),
            stop_reason: PipelineStopReason::SourceEof,
        };
        let mut batch_seq = checkpoint.as_ref().map_or(0, |c| c.batch_seq);
        let mut prior_applied = checkpoint.as_ref().map_or(0, |c| c.events_applied);
        let mode = self.config.snapshot_mode;
        let pacer = replicator_core::pacing::EventPacer::new(self.config.max_events_per_second);
        if options.max_batches == Some(0) {
            stats.stop_reason = PipelineStopReason::MaxBatchesReached;
            return Ok(stats);
        }
        if cancel.is_cancelled() {
            stats.stop_reason = PipelineStopReason::Cancelled;
            return Ok(stats);
        }
        if self.config.snapshot_chunk_rows > 0 {
            if let Some(saved) = &checkpoint {
                writer
                    .finish_snapshot(&self.pipeline_id, &saved.position)
                    .await?;
            }
        }
        if checkpoint.is_some() && mode == SnapshotMode::InitialOnly {
            return Ok(stats);
        }
        let queue = if self.config.dlq.enabled {
            let key = match self.dlq_key.clone() {
                Some(k) => k,
                None => crate::dlq::environment_key()?,
            };
            let config = self.config.dlq.clone();
            let id = self.pipeline_id.clone();
            Some(Arc::new(
                tokio::task::spawn_blocking(move || Queue::open(&config, &id, key))
                    .await
                    .map_err(|_| ReplicatorError::fatal("DLQ open task failed"))??,
            ))
        } else {
            None
        };
        if options.ensure_target_schema {
            for mapping in &options.mappings_for_schema {
                self.checkpoint_store.verify_ownership().await?;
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

        let mut retry_policy = RetryPolicy::from_engine_config(&self.config);
        if self.config.delivery_guard || self.config.target_receipts {
            retry_policy.max_retries = 0;
        }
        let evolution_targets: HashSet<String> = options
            .mappings_for_schema
            .iter()
            .filter(|m| m.schema_evolution)
            .map(|m| m.target_name.to_ascii_lowercase())
            .collect();

        let mut snapshot = checkpoint.is_none() && mode != SnapshotMode::CdcOnly;
        if snapshot && self.config.snapshot_chunk_rows > 0 {
            if let Some(m) = &self.metrics {
                m.set_up(true);
            }
            let on_commit = |outcome: BatchApplyOutcome, bytes: usize, duration: Duration| {
                if let Some(m) = &self.metrics {
                    m.record_write(bytes as u64, None);
                    m.record_batch_success(
                        outcome.applied_events as u64,
                        outcome.upserts as u64,
                        outcome.deletes as u64,
                        duration,
                    );
                }
            };
            let copy = writer.copy_snapshot(replicator_core::traits::SnapshotJob {
                id: &self.pipeline_id,
                config: &self.config,
                mappings: &options.mappings_for_schema,
                mapper: &self.mapper,
                source,
                owner: self.checkpoint_store.as_ref(),
                cancel: &cancel,
                max_chunks: options.max_batches,
                pacer: &pacer,
                on_commit: &on_commit,
            });
            let progress = tokio::select! {
                biased;
                _ = cancel.cancelled() => {stats.stop_reason=PipelineStopReason::Cancelled;return Ok(stats);}
                result=copy=>result?,
            };
            stats.batches_committed = progress.applied_chunks;
            stats.events_applied = progress.applied_rows;
            if !progress.complete {
                stats.stop_reason = PipelineStopReason::MaxBatchesReached;
                return Ok(stats);
            }
            batch_seq = progress.chunks;
            prior_applied = progress.total_rows.saturating_sub(progress.applied_rows);
            self.checkpoint_store.verify_ownership().await?;
            self.save_and_ack(
                batch_seq,
                &progress.boundary,
                progress.total_rows,
                &replicator_core::NoopAckHandle,
            )
            .await?;
            writer
                .finish_snapshot(&self.pipeline_id, &progress.boundary)
                .await?;
            stats.last_position = Some(progress.boundary);
            if mode == SnapshotMode::InitialOnly {
                return Ok(stats);
            }
            if options
                .max_batches
                .is_some_and(|n| stats.batches_committed >= n)
            {
                stats.stop_reason = PipelineStopReason::MaxBatchesReached;
                return Ok(stats);
            }
            snapshot = false;
        }
        let capacity = self.config.channel_capacity;
        let timeout = Duration::from_millis(self.config.batch_timeout_ms);
        let source_engine = source.engine();
        'streams: loop {
            let (mut stream, mut snapshot_boundary) = if snapshot {
                let (rows, boundary) = source
                    .open_snapshot(mode, &options.mappings_for_schema, capacity, cancel.clone())
                    .await?
                    .ok_or_else(|| {
                        ReplicatorError::config(format!(
                            "{} does not implement initial snapshots",
                            source.engine()
                        ))
                    })?;
                (PipelineInput::Rows(rows), boundary)
            } else if self.config.preserve_transactions {
                let transactions = source
                    .start_transactions(stats.last_position.clone(), &self.config, cancel.clone())
                    .await?;
                (PipelineInput::Transactions(transactions), None)
            } else {
                let rows = source
                    .start(stats.last_position.clone(), capacity, cancel.clone())
                    .await?;
                (PipelineInput::Rows(rows), None)
            };
            if let Some(m) = &self.metrics {
                stream.sample(m);
                m.set_up(true);
            }
            // Retain the same polling future across batches, even on a busy stream.
            let reconnect = source.wait_for_reconnect();
            tokio::pin!(reconnect);
            // Some readers supply the complete cut, including partitions without events.
            let mut last_snapshot_position = None;
            let mut acc = BatchAccumulator::new(
                if matches!(stream, PipelineInput::Transactions(_)) {
                    1
                } else {
                    self.config.batch_size
                },
                self.config.max_batch_bytes,
                stats.last_position.clone(),
            )
            .with_start_batch_seq(batch_seq.saturating_add(1));
            loop {
                let batch = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        stats.stop_reason = PipelineStopReason::Cancelled;
                        if snapshot || !self.config.flush_on_shutdown {
                            return Ok(stats);
                        }
                        acc.flush().map(|batch| Delivery::Batch(batch,Vec::new()))
                    }
                    _ = &mut reconnect, if !snapshot => {
                        // No write or ACK is in flight here. Discard prefetched rows
                        // (including the partial accumulator) and replay from the
                        // last saved cursor. Keep the lease, fence and batch counters.
                        self.checkpoint_store.verify_ownership().await?;
                        if let Some(m) = &self.metrics {
                            m.set_up(false);
                        }
                        continue 'streams;
                    }
                    result = stream.next_batch(
                        &mut acc, source_engine, timeout, batch_seq.saturating_add(1),
                        self.config.max_batch_bytes
                    ) => result?,
                };
                let eof = batch.is_none();
                if let Some(delivery) =
                    batch.or_else(|| acc.flush().map(|batch| Delivery::Batch(batch, Vec::new())))
                {
                    let cancelling = stats.stop_reason == PipelineStopReason::Cancelled;
                    if self.config.max_events_per_second > 0 && !cancelling {
                        let count = match &delivery {
                            Delivery::Batch(b, _) => b.events.len() as u64,
                            Delivery::Spilled(file, _) => match file.high_watermark() {
                                SourcePosition::PostgresLsn { op_seq_in_tx, .. } => {
                                    u64::from(op_seq_in_tx) + 1
                                }
                                _ => {
                                    return Err(ReplicatorError::protocol(
                                        "missing spill event count",
                                    ))
                                }
                            },
                        };
                        tokio::select! {
                            _ = cancel.cancelled()=>{stats.stop_reason=PipelineStopReason::Cancelled;return Ok(stats);}
                            _ = pacer.wait(count)=>{}
                        }
                    }
                    let start = Instant::now();
                    let token = (!cancelling).then_some(&cancel);
                    if self.config.catalog_guard {
                        self.checkpoint_store.verify_catalog().await?;
                    }
                    let (sequence, high_watermark, result) = stream
                        .observe_apply(self.metrics.as_deref(), async {
                            match delivery {
                                Delivery::Batch(batch, _)
                                    if snapshot || !self.config.transaction_receipts =>
                                {
                                    if self.config.delivery_guard {
                                        let record = CheckpointRecord {
                                            schema_version: CHECKPOINT_SCHEMA_VERSION,
                                            pipeline_id: self.pipeline_id.clone(),
                                            batch_seq: batch.batch_seq,
                                            events_applied: prior_applied
                                                .saturating_add(stats.events_applied)
                                                .saturating_add(batch.events.len() as u64),
                                            position: batch.high_watermark.clone(),
                                            updated_at_epoch_ms: chrono::Utc::now()
                                                .timestamp_millis(),
                                            crc32: 0,
                                        };
                                        if let Err(err) =
                                            self.checkpoint_store.reserve_write(&record).await
                                        {
                                            return (
                                                batch.batch_seq,
                                                batch.high_watermark,
                                                Err(err),
                                            );
                                        }
                                    }
                                    let result = self
                                        .apply_or_queue(
                                            &batch,
                                            writer,
                                            &retry_policy,
                                            token,
                                            &evolution_targets,
                                            queue.as_ref(),
                                        )
                                        .await;
                                    (batch.batch_seq, batch.high_watermark, result)
                                }
                                delivery => {
                                    let sequence = batch_seq.saturating_add(1);
                                    let position = match &delivery {
                                        Delivery::Batch(batch, _) => batch.high_watermark.clone(),
                                        Delivery::Spilled(file, _) => file.high_watermark(),
                                    };
                                    let mut attempted = false;
                                    let result = retry_async(&retry_policy, token, || {
                                        self.attempt(&mut attempted);
                                        self.apply_atomic(
                                            &delivery, sequence, &position, writer, token,
                                        )
                                    })
                                    .await;
                                    if result.is_err() {
                                        if let Some(m) = &self.metrics {
                                            m.record_batch_error();
                                        }
                                    }
                                    (sequence, position, result)
                                }
                            }
                        })
                        .await;
                    let outcome = match result {
                        Ok(outcome) => outcome,
                        Err(err) if err.is_cancelled() => {
                            stats.stop_reason = PipelineStopReason::Cancelled;
                            return Ok(stats);
                        }
                        Err(err) => return Err(err),
                    };
                    batch_seq = sequence;
                    stats.events_applied = stats
                        .events_applied
                        .saturating_add(outcome.applied_events as u64);
                    stats.batches_committed += 1;
                    if snapshot {
                        // A snapshot cannot resume mid-scan. Publish its cursor only at clean EOF.
                        last_snapshot_position = Some(high_watermark);
                    } else {
                        self.save_and_ack(
                            batch_seq,
                            &high_watermark,
                            prior_applied.saturating_add(stats.events_applied),
                            stream.ack(),
                        )
                        .await?;
                        stats.last_position = Some(high_watermark);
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
                        if position.engine() != source_engine {
                            return Err(ReplicatorError::protocol(
                                "snapshot boundary belongs to another source",
                            ));
                        }
                        self.save_and_ack(batch_seq, &position, stats.events_applied, stream.ack())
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

    fn attempt(&self, attempted: &mut bool) {
        if std::mem::replace(attempted, true) {
            if let Some(m) = &self.metrics {
                m.record_retry();
            }
        }
    }

    async fn apply_atomic(
        &self,
        delivery: &Delivery,
        sequence: u64,
        position: &SourcePosition,
        writer: &dyn TargetWriter,
        cancel: Option<&CancellationToken>,
    ) -> Result<BatchApplyOutcome> {
        self.checkpoint_store.verify_ownership().await?;
        let mut sample = WriteSample::default();
        let chunks: Box<dyn Iterator<Item = Result<replicator_core::MappedBatch>> + Send + '_> =
            match delivery {
                Delivery::Batch(batch, _) => {
                    if self.metrics.is_some() {
                        sample.include(batch.byte_size_estimate, &batch.events);
                    }
                    Box::new(std::iter::once(self.mapper.map_batch(batch)))
                }
                Delivery::Spilled(file, _) => Box::new(file.chunks()?.map(|chunk| {
                    let events = chunk?;
                    let byte_size_estimate = events.iter().map(|event| event.approx_bytes).sum();
                    if self.metrics.is_some() {
                        sample.include(byte_size_estimate, &events);
                    }
                    self.mapper.map_batch(&ReplicationBatch {
                        batch_seq: sequence,
                        events,
                        high_watermark: position.clone(),
                        byte_size_estimate,
                    })
                })),
            };
        let outcome = writer
            .apply_atomic(AtomicWrite {
                signatures: match delivery {
                    Delivery::Batch(_, s) | Delivery::Spilled(_, s) => s,
                },
                chunks,
                position,
                owner: self.checkpoint_store.as_ref(),
                cancel,
                receipt_pipeline: self
                    .config
                    .transaction_receipts
                    .then_some(self.pipeline_id.as_str()),
            })
            .await?;
        if !matches!(position,SourcePosition::PostgresLsn {op_seq_in_tx,..} if *op_seq_in_tx as usize+1==outcome.applied_events)
        {
            return Err(ReplicatorError::fatal(
                "target reported an incomplete transaction",
            ));
        }
        // A matching target receipt can acknowledge an already committed
        // transaction without issuing any new DML.
        if let Some(m) = &self.metrics {
            if !self.config.transaction_receipts || outcome.upserts > 0 || outcome.deletes > 0 {
                m.record_write(sample.bytes, sample.oldest);
            }
        }
        Ok(outcome)
    }

    async fn apply_or_queue(
        &self,
        batch: &ReplicationBatch,
        writer: &dyn TargetWriter,
        retry_policy: &RetryPolicy,
        cancel: Option<&CancellationToken>,
        evolution_targets: &HashSet<String>,
        queue: Option<&Arc<Queue>>,
    ) -> Result<BatchApplyOutcome> {
        let outcome = match self
            .try_apply_batch(batch, writer, retry_policy, cancel, evolution_targets)
            .await
        {
            Ok(outcome) => {
                if let Some(m) = &self.metrics {
                    if outcome.applied_events > 0 {
                        let mut sample = WriteSample::default();
                        sample.include(batch.byte_size_estimate, &batch.events);
                        m.record_write(sample.bytes, sample.oldest);
                    }
                }
                outcome
            }
            Err(err) if err.is_cancelled() => return Err(err),
            Err(err) => {
                if let Some(m) = &self.metrics {
                    m.record_batch_error();
                }
                if let Some(queue) = queue.filter(|_| {
                    !matches!(
                        err.kind(),
                        replicator_core::ErrorKind::Checkpoint
                            | replicator_core::ErrorKind::CheckpointCorruption
                    )
                }) {
                    self.checkpoint_store.verify_ownership().await?;
                    let queue = Arc::clone(queue);
                    let copy = batch.clone();
                    let mapper = Arc::clone(&self.mapper);
                    let kind = err.kind();
                    tokio::task::spawn_blocking(move || queue.enqueue(copy, kind, &mapper))
                        .await
                        .map_err(|_| ReplicatorError::fatal("DLQ persistence task failed"))??;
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
        if let Some(m) = &self.metrics {
            m.checkpoint(record.updated_at_epoch_ms);
        }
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
                self.checkpoint_store.verify_ownership().await?;
                let cols: Vec<(String, CanonicalValue)> = col_map.into_iter().collect();
                writer
                    .ensure_columns(&EntityRef::new(ns, name), &cols)
                    .await?;
            }
        }
        let mut attempted = false;
        retry_async(retry_policy, cancel, || {
            self.attempt(&mut attempted);
            let mapped = &mapped;
            async move {
                self.checkpoint_store.verify_ownership().await?;
                let outcome = if self.config.target_receipts {
                    writer
                        .apply_receipted(mapped, &self.pipeline_id, self.checkpoint_store.as_ref())
                        .await?
                } else {
                    writer.apply_batch(mapped).await?
                };
                if (self.config.preserve_transactions
                    || self.config.delivery_guard
                    || self.config.target_receipts)
                    && outcome.applied_events != mapped.records.len()
                {
                    return Err(ReplicatorError::fatal(
                        "target reported an incomplete transaction",
                    ));
                }
                Ok(outcome)
            }
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MetricsRegistry;
    use replicator_core::traits::NoopAckHandle;

    #[tokio::test]
    async fn observes_queue_growth_while_the_same_write_is_pending() {
        let registry = MetricsRegistry::new();
        let metrics = registry.register("orders", "postgres", "postgres");
        let (sender, events) = tokio::sync::mpsc::channel(1);
        let input = PipelineInput::Transactions(SourceStream {
            events,
            ack: Arc::new(NoopAckHandle),
        });
        let value = |name: &str| {
            registry
                .render_prometheus()
                .lines()
                .find(|line| line.starts_with(&format!("defnex_{name}{{")))
                .unwrap()
                .split_whitespace()
                .last()
                .unwrap()
                .parse::<f64>()
                .unwrap()
        };
        let write = input.observe_apply(Some(&metrics), async {
            assert_eq!(value("queue_fill_ratio"), 0.0);
            sender
                .try_send(Ok(SourceTransaction::Memory(vec![], vec![])))
                .unwrap();
            while value("queue_fill_ratio") < 1.0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(value("queue_depth"), 1.0);
            assert!(value("write_in_progress_seconds") > 0.0);
        });
        tokio::time::timeout(Duration::from_secs(5), write)
            .await
            .expect("a blocked write must still expose a full source queue");
        assert_eq!(value("write_in_progress_seconds"), 0.0);
    }
}
