use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::config::{SnapshotMode, TableMappingConfig};
use crate::error::Result;
use crate::mapping::MappedBatch;
use crate::model::{CanonicalValue, CdcEvent, EngineKind, EntityRef, SourcePosition};

pub const CHECKPOINT_SCHEMA_VERSION: u32 = 1;

/// Handle notified strictly after target batch commit and durable checkpoint fsync.
#[async_trait]
pub trait AckHandle: Send + Sync {
    async fn acknowledge(&self, position: &SourcePosition) -> Result<()>;
}

/// No-op acknowledgment handle for stateless/harness streams.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopAckHandle;

#[async_trait]
impl AckHandle for NoopAckHandle {
    async fn acknowledge(&self, _position: &SourcePosition) -> Result<()> {
        Ok(())
    }
}

/// Stream returned by `CdcSourceReader::start`.
pub struct SourceStream<T = CdcEvent> {
    pub events: mpsc::Receiver<Result<T>>,
    pub ack: Arc<dyn AckHandle>,
}

/// Catalog identity of a relation observed in a pgoutput transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationSignature {
    pub oid: u32,
    pub entity: EntityRef,
    pub digest: [u8; 32],
}

/// A committed transaction stays replayable until the target commits.
#[derive(Debug)]
pub enum SourceTransaction {
    Memory(Vec<CdcEvent>, Vec<RelationSignature>),
    Spilled(Box<dyn TransactionSpill>, Vec<RelationSignature>),
}

pub trait TransactionSpill: std::fmt::Debug + Send + Sync {
    fn high_watermark(&self) -> SourcePosition;
    fn chunks(&self) -> Result<Box<dyn Iterator<Item = Result<Vec<CdcEvent>>> + Send + '_>>;
}

/// The writer must commit all chunks together and verify ownership before commit.
pub struct AtomicWrite<'a> {
    pub chunks: Box<dyn Iterator<Item = Result<MappedBatch>> + Send + 'a>,
    pub position: &'a SourcePosition,
    pub signatures: &'a [RelationSignature],
    pub receipt_pipeline: Option<&'a str>,
    pub owner: &'a dyn CheckpointStore,
    pub cancel: Option<&'a CancellationToken>,
}

/// Native CDC source reader abstraction.
#[async_trait]
pub trait CdcSourceReader: Send + Sync {
    fn snapshot_identity(&self) -> Result<String> {
        Err(crate::ReplicatorError::config(
            "source cannot identify resumable snapshots",
        ))
    }
    fn engine(&self) -> EngineKind;

    /// Return only with a validated replacement ready. The runner will drop
    /// the current stream and reopen at its last durable checkpoint.
    async fn wait_for_reconnect(&mut self) {
        std::future::pending().await
    }

    async fn start(
        &mut self,
        resume_from: Option<SourcePosition>,
        channel_capacity: usize,
        cancel: CancellationToken,
    ) -> Result<SourceStream>;

    /// Each item must be one complete, committed transaction, in source order.
    async fn start_transactions(
        &mut self,
        _resume_from: Option<SourcePosition>,
        _config: &crate::EngineConfig,
        _cancel: CancellationToken,
    ) -> Result<SourceStream<SourceTransaction>> {
        Err(crate::ReplicatorError::config(
            "source cannot preserve transactions",
        ))
    }

    /// Optional consistent initial snapshot stream prior to CDC streaming.
    async fn start_snapshot(
        &mut self,
        _mappings: &[TableMappingConfig],
        _channel_capacity: usize,
        _cancel: CancellationToken,
    ) -> Result<Option<SourceStream>> {
        Ok(None)
    }

    /// A reader can supply a consistent boundary even if its scan returns no rows.
    async fn open_snapshot(
        &mut self,
        _mode: SnapshotMode,
        mappings: &[TableMappingConfig],
        capacity: usize,
        cancel: CancellationToken,
    ) -> Result<Option<(SourceStream, Option<SourcePosition>)>> {
        Ok(self
            .start_snapshot(mappings, capacity, cancel)
            .await?
            .map(|stream| (stream, None)))
    }
}

/// Outcome summary returned by `TargetWriter::apply_batch`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BatchApplyOutcome {
    pub applied_events: usize,
    pub upserts: usize,
    pub deletes: usize,
}

pub struct SnapshotJob<'a> {
    pub id: &'a str,
    pub config: &'a crate::EngineConfig,
    pub mappings: &'a [TableMappingConfig],
    pub mapper: &'a crate::SchemaMapper,
    pub source: &'a mut dyn CdcSourceReader,
    pub owner: &'a dyn CheckpointStore,
    pub cancel: &'a CancellationToken,
    pub max_chunks: Option<u64>,
    pub pacer: &'a crate::pacing::EventPacer,
    pub on_commit: &'a (dyn Fn(BatchApplyOutcome, usize, std::time::Duration) + Send + Sync),
}

pub struct SnapshotProgress {
    pub boundary: SourcePosition,
    pub chunks: u64,
    pub total_rows: u64,
    pub applied_chunks: u64,
    pub applied_rows: u64,
    pub complete: bool,
}

/// Target database batch writer abstraction implemented by all 5 target connectors.
#[async_trait]
pub trait TargetWriter: Send + Sync {
    async fn copy_snapshot(&self, _job: SnapshotJob<'_>) -> Result<SnapshotProgress> {
        Err(crate::ReplicatorError::config(
            "target does not implement resumable snapshots",
        ))
    }
    async fn finish_snapshot(&self, _id: &str, _boundary: &SourcePosition) -> Result<()> {
        Ok(())
    }
    fn engine(&self) -> EngineKind;

    /// Runs alongside writes for the lifetime of a pipeline. Implementations
    /// must serialize connection changes with their own transaction boundary.
    async fn maintain_connection(&self) {
        std::future::pending().await
    }

    /// Bind a dedicated writer to this metadata run before opening its source.
    async fn claim_fence(&self, _pipeline: &str, _owner: Arc<dyn CheckpointStore>) -> Result<()> {
        Err(crate::ReplicatorError::config(
            "target cannot fence stale workers",
        ))
    }

    async fn ensure_target_schema(&self, _mapping: &TableMappingConfig) -> Result<()> {
        Ok(())
    }

    /// Optional schema drift evolution hook to add newly discovered columns on target.
    async fn ensure_columns(
        &self,
        _entity: &EntityRef,
        _columns: &[(String, CanonicalValue)],
    ) -> Result<()> {
        Ok(())
    }

    async fn apply_batch(&self, batch: &MappedBatch) -> Result<BatchApplyOutcome>;

    /// Check the target epoch and commit a receipt in the same transaction as data.
    async fn apply_receipted(
        &self,
        _batch: &MappedBatch,
        _pipeline: &str,
        _owner: &dyn CheckpointStore,
    ) -> Result<BatchApplyOutcome> {
        Err(crate::ReplicatorError::config(
            "target has no native delivery receipt support",
        ))
    }

    async fn apply_atomic(&self, _write: AtomicWrite<'_>) -> Result<BatchApplyOutcome> {
        Err(crate::ReplicatorError::config(
            "target does not support atomic streaming writes",
        ))
    }
}

/// Durable checkpoint payload written atomically with CRC32 verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointRecord {
    pub schema_version: u32,
    pub pipeline_id: String,
    pub batch_seq: u64,
    pub position: SourcePosition,
    pub events_applied: u64,
    pub updated_at_epoch_ms: i64,
    pub crc32: u32,
}

/// Durable checkpoint storage abstraction.
#[async_trait]
pub trait CheckpointStore: Send + Sync {
    /// Only a live metadata run can supply a monotonically increasing token.
    fn fencing_token(&self, _pipeline: &str) -> Option<i64> {
        None
    }

    /// Shared stores can reject a stale owner before each target write.
    async fn verify_ownership(&self) -> Result<()> {
        Ok(())
    }

    async fn verify_catalog(&self) -> Result<()> {
        Err(crate::ReplicatorError::config(
            "catalog_guard requires a managed job",
        ))
    }
    async fn reserve_write(&self, _record: &CheckpointRecord) -> Result<()> {
        Err(crate::ReplicatorError::config(
            "delivery_guard requires PostgreSQL metadata",
        ))
    }
    async fn load(&self) -> Result<Option<CheckpointRecord>>;
    async fn save(&self, record: &CheckpointRecord) -> Result<()>;
    async fn reset(&self) -> Result<()>;
}
