//! A transient, per-transaction encrypted file. WAL remains the durable retry source.
use super::{PendingTxOp, *};
use replicator_core::{protected, TransactionSpill};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};
use tokio::sync::oneshot;

pub(super) struct Spool {
    file: std::sync::Mutex<File>,
    key: protected::RecordKey,
    bytes: u64,
    largest: usize,
    limit: u64,
}

impl Spool {
    pub(super) fn new(directory: Option<&Path>, limit: u64) -> Result<Self> {
        let file = match directory {
            Some(path) => tempfile::tempfile_in(path)?,
            None => tempfile::tempfile()?,
        };
        Ok(Self {
            file: std::sync::Mutex::new(file),
            key: protected::RecordKey::ephemeral()?,
            bytes: 0,
            largest: 0,
            limit,
        })
    }

    pub(super) fn push(&mut self, ops: &mut Vec<PendingTxOp>) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        let bytes = self
            .key
            .seal(&self.bytes.to_be_bytes(), serde_json::to_vec(ops)?)?;
        let len = bytes.len() as u64;
        let total = self
            .bytes
            .checked_add(len)
            .and_then(|n| n.checked_add(8))
            .filter(|n| *n <= self.limit)
            .ok_or_else(|| {
                ReplicatorError::fatal("transaction exceeds engine.transaction_spool_bytes")
            })?;
        let file = self.file.get_mut().map_err(|_| invalid())?;
        file.write_all(&len.to_be_bytes())?;
        file.write_all(&bytes)?;
        self.bytes = total;
        self.largest = self.largest.max(bytes.len());
        ops.clear();
        Ok(())
    }

    fn read(&self, offset: &mut u64) -> Result<Vec<PendingTxOp>> {
        let mut file = self.file.lock().map_err(|_| invalid())?;
        file.seek(SeekFrom::Start(*offset))?;
        let mut header = [0u8; 8];
        file.read_exact(&mut header)?;
        let size = usize::try_from(u64::from_be_bytes(header)).map_err(|_| invalid())?;
        if size > self.largest || (size as u64) + 8 > self.bytes.saturating_sub(*offset) {
            return Err(invalid());
        }
        let mut bytes = vec![0; size];
        file.read_exact(&mut bytes)?;
        drop(file);
        let plain = self.key.open(&offset.to_be_bytes(), &mut bytes)?;
        let ops = serde_json::from_slice(plain).map_err(|_| invalid())?;
        *offset += 8 + size as u64;
        Ok(ops)
    }
}

fn invalid() -> ReplicatorError {
    ReplicatorError::fatal("invalid or incomplete transaction spool")
}

pub(super) struct Committed {
    pub spool: Spool,
    pub slot: String,
    pub lsn: u64,
    pub count: u32,
    pub time: Option<i64>,
    pub prior_seq: u64,
    // Closing this channel releases the decoder only after the file is dropped.
    pub _release: oneshot::Sender<()>,
}
impl std::fmt::Debug for Committed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Committed")
            .field("count", &self.count)
            .field("bytes", &self.spool.bytes)
            .finish()
    }
}

impl TransactionSpill for Committed {
    fn high_watermark(&self) -> SourcePosition {
        SourcePosition::PostgresLsn {
            commit_lsn: self.lsn,
            slot: self.slot.clone(),
            op_seq_in_tx: self.count - 1,
        }
    }

    fn chunks(&self) -> Result<Box<dyn Iterator<Item = Result<Vec<CdcEvent>>> + Send + '_>> {
        let mut offset = 0;
        let mut seq = 0u32;
        let mut done = false;
        Ok(Box::new(std::iter::from_fn(move || {
            if done {
                return None;
            }
            done = true;
            let result = (|| {
                let ops = self.spool.read(&mut offset)?;
                if ops.is_empty() {
                    return Err(invalid());
                }
                let mut events = Vec::with_capacity(ops.len());
                for op in ops {
                    if seq >= self.count {
                        return Err(invalid());
                    }
                    events.push(
                        CdcEvent {
                            seq_in_stream: self.prior_seq + u64::from(seq) + 1,
                            engine: EngineKind::Postgres,
                            entity: op.entity,
                            key: op.key,
                            op: op.op,
                            position: SourcePosition::PostgresLsn {
                                slot: self.slot.clone(),
                                commit_lsn: self.lsn,
                                op_seq_in_tx: seq,
                            },
                            event_time_micros: self.time,
                            approx_bytes: 0,
                        }
                        .with_computed_size(),
                    );
                    seq += 1;
                }
                if (seq == self.count) != (offset == self.spool.bytes) {
                    return Err(invalid());
                }
                done = seq == self.count;
                Ok(events)
            })();
            Some(result)
        })))
    }
}
