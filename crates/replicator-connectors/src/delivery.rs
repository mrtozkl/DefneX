//! One target row per pipeline. Only the next batch or an identical replay is valid.
use replicator_core::{CheckpointStore, MappedBatch, ReplicatorError, Result};
use sha2::{Digest, Sha256};

pub(crate) const TABLE: &str = "defnex_delivery_receipts";
pub(crate) fn conflict() -> ReplicatorError {
    ReplicatorError::checkpoint("target receipt mismatch or superseded writer. Reconcile destination and checkpoint before restarting")
}

pub(crate) fn epoch(owner: &dyn CheckpointStore, pipeline: &str) -> Result<i64> {
    owner
        .fencing_token(pipeline)
        .filter(|&n| n > 0)
        .ok_or_else(conflict)
}

pub(crate) async fn claim(owner: &dyn CheckpointStore, pipeline: &str) -> Result<(i64, i64)> {
    owner.verify_ownership().await?;
    let previous = owner.load().await?.map_or(0, |c| c.batch_seq);
    Ok((
        epoch(owner, pipeline)?,
        i64::try_from(previous).map_err(|_| conflict())?,
    ))
}

pub(crate) fn compatible(saved: i64, checkpoint: i64) -> bool {
    saved >= 0 && (saved == checkpoint || Some(saved) == checkpoint.checked_add(1))
}

pub(crate) struct Receipt<'a> {
    pub pipeline: &'a str,
    pub owner: &'a dyn CheckpointStore,
    pub run: i64,
    pub seq: i64,
    pub digest: String,
}

impl<'a> Receipt<'a> {
    pub fn new(
        batch: &MappedBatch,
        pipeline: &'a str,
        owner: &'a dyn CheckpointStore,
    ) -> Result<Self> {
        if batch.batch_seq == 0
            || batch.records.is_empty()
            || batch
                .records
                .iter()
                .any(|r| r.target_entity.name.eq_ignore_ascii_case(TABLE))
        {
            return Err(conflict());
        }
        // Ignore runtime-only size estimates. Include key, destination, operations,
        // ordering and source cursor so a changed replay cannot be acknowledged.
        let bytes = serde_json::to_vec(&(&batch.records, &batch.high_watermark))?;
        let decoded: (
            Vec<replicator_core::MappedRecord>,
            replicator_core::SourcePosition,
        ) = serde_json::from_slice(&bytes)?;
        if decoded.0 != batch.records || decoded.1 != batch.high_watermark {
            return Err(conflict());
        }
        Ok(Self {
            pipeline,
            owner,
            run: epoch(owner, pipeline)?,
            seq: i64::try_from(batch.batch_seq).map_err(|_| conflict())?,
            digest: hex::encode(Sha256::digest(bytes)),
        })
    }
    pub fn replay(&self, run: i64, seq: i64, digest: &str) -> Result<bool> {
        if self.run != run {
            return Err(conflict());
        }
        if seq == self.seq - 1 {
            return Ok(false);
        }
        if seq == self.seq && self.digest == digest {
            return Ok(true);
        }
        Err(conflict())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Store;
    #[async_trait::async_trait]
    impl CheckpointStore for Store {
        async fn load(&self) -> Result<Option<replicator_core::CheckpointRecord>> {
            Ok(None)
        }
        async fn save(&self, _: &replicator_core::CheckpointRecord) -> Result<()> {
            Ok(())
        }
        async fn reset(&self) -> Result<()> {
            Ok(())
        }
    }
    #[test]
    fn receipts_require_stable_boundaries_and_managed_fencing() {
        use replicator_core::{EngineConfig, EngineKind::*};
        let mut cfg = EngineConfig {
            target_receipts: true,
            target_fencing: true,
            batch_size: 1,
            ..Default::default()
        };
        for target in [MongoDb, Mssql, Oracle] {
            assert!(cfg.validate_transaction_pair(Postgres, target).is_ok());
            assert!(cfg.validate_transaction_pair(MongoDb, target).is_err());
        }
        cfg.batch_size = 2;
        assert!(cfg.validate_transaction_pair(Postgres, MongoDb).is_err());
        cfg.preserve_transactions = true;
        assert!(cfg.validate_transaction_pair(Postgres, Oracle).is_ok());
        cfg.target_fencing = false;
        assert!(cfg.validate_transaction_pair(Postgres, Oracle).is_err());
        assert!(epoch(&Store, "offline").is_err());
    }
    #[test]
    fn only_an_identical_replay_can_skip_a_write() {
        let r = Receipt {
            owner: &Store,
            pipeline: "job",
            run: 9,
            seq: 3,
            digest: "correct".into(),
        };
        assert!(r.replay(9, 3, "correct").unwrap());
        assert!(!r.replay(9, 2, "prior").unwrap());
        assert!(r.replay(9, 3, "wrong").is_err());
        assert!(r.replay(10, 2, "prior").is_err());
        assert!(r.replay(9, 1, "prior").is_err());
        assert!(r.replay(9, 4, "correct").is_err());
        assert!(compatible(3, 2) && compatible(2, 2));
        assert!(!compatible(0, 2) && !compatible(4, 2));
    }
}
