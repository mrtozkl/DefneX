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
pub struct SourceStream {
    pub events: mpsc::Receiver<Result<CdcEvent>>,
    pub ack: Arc<dyn AckHandle>,
}

/// Native CDC source reader abstraction.
#[async_trait]
pub trait CdcSourceReader: Send + Sync {
    fn engine(&self) -> EngineKind;

    async fn start(
        &mut self,
        resume_from: Option<SourcePosition>,
        channel_capacity: usize,
        cancel: CancellationToken,
    ) -> Result<SourceStream>;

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

/// Target database batch writer abstraction implemented by all 5 target connectors.
#[async_trait]
pub trait TargetWriter: Send + Sync {
    fn engine(&self) -> EngineKind;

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
    async fn load(&self) -> Result<Option<CheckpointRecord>>;
    async fn save(&self, record: &CheckpointRecord) -> Result<()>;
    async fn reset(&self) -> Result<()>;
}
