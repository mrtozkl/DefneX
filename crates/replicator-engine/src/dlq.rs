//! One authenticated file per failed batch. A worker and an operator cannot
//! modify the same queue concurrently. The source cursor advances only after sync.
use std::{
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use chrono::Utc;
use replicator_core::{
    protected::RecordKey, DlqConfig, EngineKind, ErrorKind, ReplicationBatch, ReplicatorError,
    Result, SchemaMapper, TargetWriter,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const MAX_RECORD_BYTES: u64 = 128 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Pending,
    Uncertain,
    Applied,
}

#[derive(Serialize, Deserialize)]
struct Record {
    batch: ReplicationBatch,
    error_kind: String,
    queued_at_ms: i64,
    updated_at_ms: i64,
    state: State,
    source: EngineKind,
    target: EngineKind,
}

/// Only the non-payload fields are returned to the operator.
#[derive(Debug, Serialize)]
pub struct Summary {
    pub id: String,
    pub state: State,
    pub sequence: u64,
    pub batch_seq: u64,
    pub events: usize,
    pub queued_at_ms: i64,
    pub updated_at_ms: i64,
    pub error_kind: String,
    pub source: EngineKind,
    pub target: EngineKind,
}

pub struct Queue {
    root: PathBuf,
    pipeline: String,
    key: Arc<RecordKey>,
    _lock: File,
    last_seq: std::sync::Mutex<u64>,
}

pub fn environment_key() -> Result<Arc<RecordKey>> {
    Ok(Arc::new(RecordKey::new(&key_bytes("DEFNEX_DLQ_KEY")?)?))
}

fn key_bytes(name: &str) -> Result<[u8; 32]> {
    let invalid = || {
        ReplicatorError::config(format!(
            "{name} must contain a dedicated 32-byte key encoded as 64 hex characters"
        ))
    };
    let raw = std::env::var(name).map_err(|_| invalid())?;
    let mut bytes = [0u8; 32];
    hex::decode_to_slice(raw, &mut bytes).map_err(|_| invalid())?;
    Ok(bytes)
}

fn invalid() -> ReplicatorError {
    ReplicatorError::fatal("Invalid DLQ record or key. Check the queue, key and pipeline ID")
}

fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

impl Queue {
    pub fn open(config: &DlqConfig, pipeline: &str, key: Arc<RecordKey>) -> Result<Self> {
        let root = config.path.clone().unwrap_or_else(|| {
            PathBuf::from(format!(
                "defnex_dlq_{}",
                hex::encode(Sha256::digest(pipeline.as_bytes()))
            ))
        });
        let name = root
            .file_name()
            .ok_or_else(|| ReplicatorError::config("DLQ path must name a dedicated directory"))?;
        if root.is_symlink() || (root.try_exists()? && !root.is_dir()) {
            return Err(ReplicatorError::config(
                "DLQ requires a dedicated directory. Keep legacy JSONL files separate",
            ));
        }
        let parent = root
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent)?;
        let mut lock_name = name.to_os_string();
        lock_name.push(".lock");
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(parent.join(lock_name))?;
        lock.try_lock().map_err(|_| {
            ReplicatorError::fatal("DLQ is locked. Stop the owning worker before recovery")
        })?;
        let mut queue = Self {
            root,
            pipeline: pipeline.to_owned(),
            key,
            _lock: lock,
            last_seq: std::sync::Mutex::new(0),
        };
        // Refuse a wrong key or damaged queue before the next source read.
        for seq in queue.entries()? {
            queue.read(seq)?;
            *queue.last_seq.get_mut().map_err(|_| invalid())? = seq;
        }
        Ok(queue)
    }

    fn entries(&self) -> Result<Vec<u64>> {
        let mut numbers = Vec::new();
        if !self.root.try_exists()? {
            return Ok(numbers);
        }
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("dlq") {
                continue;
            }
            if !entry.file_type()?.is_file() {
                return Err(invalid());
            }
            let n = path
                .file_stem()
                .and_then(|s| s.to_str())
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(invalid)?;
            if path != self.path(n) {
                return Err(invalid());
            }
            numbers.push(n);
        }
        numbers.sort_unstable();
        Ok(numbers)
    }
    fn path(&self, seq: u64) -> PathBuf {
        self.root.join(format!("{seq:020}.dlq"))
    }
    fn context(&self, seq: u64) -> Vec<u8> {
        format!("defnex.dlq.v1/{seq}/{}", self.pipeline).into_bytes()
    }

    fn read(&self, seq: u64) -> Result<(Summary, Record)> {
        let path = self.path(seq);
        let meta = fs::symlink_metadata(&path)?;
        if !meta.is_file() || meta.len() > MAX_RECORD_BYTES {
            return Err(invalid());
        }
        let mut data = fs::read(&path)?;
        // The ID changes after every state transition. A stale confirmation cannot be reused.
        let id = hex::encode(Sha256::digest(&data));
        let plain = self
            .key
            .open(&self.context(seq), &mut data)
            .map_err(|_| invalid())?;
        let r: Record = serde_json::from_slice(plain).map_err(|_| invalid())?;
        let summary = Summary {
            id,
            state: r.state,
            sequence: seq,
            batch_seq: r.batch.batch_seq,
            events: r.batch.events.len(),
            queued_at_ms: r.queued_at_ms,
            updated_at_ms: r.updated_at_ms,
            error_kind: r.error_kind.clone(),
            source: r.source,
            target: r.target,
        };
        Ok((summary, r))
    }

    fn save(&self, seq: u64, record: &Record, new: bool) -> Result<()> {
        let plain = serde_json::to_vec(record)?;
        if plain.len() as u64 + 28 > MAX_RECORD_BYTES {
            return Err(ReplicatorError::fatal("DLQ record exceeds 128 MiB"));
        }
        // Reject lossy serialization, e.g. non-finite floating point values.
        let decoded: Record = serde_json::from_slice(&plain).map_err(|_| invalid())?;
        if decoded.batch != record.batch {
            return Err(invalid());
        }
        let bytes = self.key.seal(&self.context(seq), plain)?;
        if !self.root.try_exists()? {
            fs::create_dir(&self.root)?;
            let parent = self
                .root
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            sync_dir(parent)?;
        }
        let mut tmp = tempfile::NamedTempFile::new_in(&self.root)?;
        tmp.write_all(&bytes)?;
        tmp.as_file().sync_all()?;
        let path = self.path(seq);
        if new {
            tmp.persist_noclobber(path)
        } else {
            tmp.persist(path)
        }
        .map_err(|e| e.error)?;
        sync_dir(&self.root)
    }

    pub(crate) fn enqueue(
        &self,
        batch: ReplicationBatch,
        kind: ErrorKind,
        mapper: &SchemaMapper,
    ) -> Result<()> {
        let mut previous = self.last_seq.lock().map_err(|_| invalid())?;
        let seq = previous.checked_add(1).ok_or_else(invalid)?;
        let now = Utc::now().timestamp_millis();
        let record = Record {
            batch,
            error_kind: kind.to_string(),
            queued_at_ms: now,
            updated_at_ms: now,
            state: State::Pending,
            source: mapper.source_engine(),
            target: mapper.target_engine(),
        };
        self.save(seq, &record, true)?;
        *previous = seq;
        Ok(())
    }

    // The destination's lock covers staging, read-back and publication.
    fn publish(&self, fill: impl FnOnce(&Queue) -> Result<()>) -> Result<usize> {
        let mut last = self.last_seq.lock().map_err(|_| invalid())?;
        let check = || {
            if self.root.is_symlink() || self.root.try_exists()? {
                return Err(ReplicatorError::config(
                    "Supply a new, unused DLQ directory",
                ));
            }
            Ok(())
        };
        check()?;
        let parent = self
            .root
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let tmp = tempfile::tempdir_in(parent)?;
        let path = tmp.path().join("records");
        let stage = Self::open(
            &DlqConfig {
                enabled: true,
                path: Some(path.clone()),
            },
            &self.pipeline,
            self.key.clone(),
        )?;
        fill(&stage)?;
        let entries = stage.entries()?;
        let max = *entries
            .last()
            .ok_or_else(|| ReplicatorError::config("No DLQ records to migrate"))?;
        for &n in &entries {
            stage.read(n)?;
        }
        drop(stage);
        check()?;
        fs::rename(path, &self.root)?;
        *last = max;
        sync_dir(parent)?;
        Ok(entries.len())
    }

    pub fn rotate_key(&self, output: &Path) -> Result<usize> {
        let new_key = key_bytes("DEFNEX_DLQ_NEW_KEY")?;
        if new_key == key_bytes("DEFNEX_DLQ_KEY")? {
            return Err(ReplicatorError::config(
                "Rotation requires a distinct DLQ key",
            ));
        }
        self.copy_queue(output, Arc::new(RecordKey::new(&new_key)?))
    }

    fn copy_queue(&self, output: &Path, key: Arc<RecordKey>) -> Result<usize> {
        if !self.root.is_dir() || output.starts_with(&self.root) {
            return Err(ReplicatorError::config("Use a separate DLQ directory"));
        }
        let _guard = self.last_seq.lock().map_err(|_| invalid())?;
        let destination = Self::open(
            &DlqConfig {
                enabled: true,
                path: Some(output.to_owned()),
            },
            &self.pipeline,
            key,
        )?;
        destination.publish(|stage| {
            for seq in self.entries()? {
                stage.save(seq, &self.read(seq)?.1, true)?;
            }
            Ok(())
        })
    }

    pub fn import_legacy(
        &self,
        input: &Path,
        source: EngineKind,
        target: EngineKind,
    ) -> Result<usize> {
        #[derive(Deserialize)]
        struct Legacy {
            pipeline_id: String,
            batch_seq: u64,
            timestamp_ms: i64,
            event_count: usize,
            events: Vec<replicator_core::CdcEvent>,
            #[serde(rename = "error")]
            _error: String,
        }
        if !fs::symlink_metadata(input)?.is_file() {
            return Err(invalid());
        }
        let mut file = File::open(input)?;
        file.try_lock()
            .map_err(|_| ReplicatorError::config("Legacy DLQ file is in use"))?;
        self.publish(|stage| {
            let mut reader = BufReader::new(&mut file);
            let mut line = Vec::new();
            let mut previous = None;
            let mut sequence = 0;
            loop {
                line.clear();
                let len = (&mut reader)
                    .take(MAX_RECORD_BYTES + 1)
                    .read_until(b'\n', &mut line)?;
                if len == 0 {
                    break;
                }
                if len as u64 > MAX_RECORD_BYTES || line.last() != Some(&b'\n') {
                    return Err(invalid());
                }
                let row: Legacy = serde_json::from_slice(&line).map_err(|_| invalid())?;
                if row.pipeline_id != self.pipeline
                    || row.events.len() != row.event_count
                    || previous.is_some_and(|seq| seq >= row.batch_seq)
                {
                    return Err(invalid());
                }
                let mut watermark = row.events.first().ok_or_else(invalid)?.position.clone();
                let mut size = 0usize;
                for event in &row.events {
                    if event.engine != source || event.position.engine() != source {
                        return Err(invalid());
                    }
                    watermark
                        .merge_watermark(&event.position)
                        .map_err(|_| invalid())?;
                    size = size
                        .checked_add(event.compute_approx_bytes())
                        .ok_or_else(invalid)?;
                }
                previous = Some(row.batch_seq);
                sequence += 1;
                stage.save(
                    sequence,
                    &Record {
                        batch: ReplicationBatch {
                            batch_seq: row.batch_seq,
                            events: row.events,
                            high_watermark: watermark,
                            byte_size_estimate: size,
                        },
                        state: State::Uncertain,
                        source,
                        target,
                        error_kind: "legacy".into(),
                        queued_at_ms: row.timestamp_ms,
                        updated_at_ms: Utc::now().timestamp_millis(),
                    },
                    true,
                )?;
            }
            Ok(())
        })
    }

    pub fn inspect(&self) -> Result<Vec<Summary>> {
        self.entries()?
            .into_iter()
            .map(|seq| self.read(seq).map(|(summary, _)| summary))
            .collect()
    }

    fn head(&self, id: &str, expected: State) -> Result<(u64, Record)> {
        for seq in self.entries()? {
            let (summary, record) = self.read(seq)?;
            if record.state == State::Applied {
                continue;
            }
            if summary.id != id || record.state != expected {
                return Err(ReplicatorError::config(
                    "Only the current head can be recovered. Check the ID and state",
                ));
            }
            return Ok((seq, record));
        }
        Err(ReplicatorError::config("No pending DLQ records"))
    }

    pub async fn replay(
        &self,
        id: &str,
        mapper: &SchemaMapper,
        target: &dyn TargetWriter,
    ) -> Result<Summary> {
        let (seq, mut r) = self.head(id, State::Pending)?;
        if r.source != mapper.source_engine()
            || r.target != mapper.target_engine()
            || r.target != target.engine()
        {
            return Err(ReplicatorError::config("DLQ engine mismatch"));
        }
        let mapped = mapper.map_batch(&r.batch)?;
        // A crash, error or timeout after this point requires explicit reconciliation.
        r.state = State::Uncertain;
        r.updated_at_ms = Utc::now().timestamp_millis();
        self.save(seq, &r, false)?;
        let result = target.apply_batch(&mapped).await;
        if !matches!(result,Ok(outcome) if outcome.applied_events==mapped.records.len()) {
            return Err(ReplicatorError::fatal("DLQ write outcome uncertain. Reconcile the destination before resolving the record"));
        }
        r.state = State::Applied;
        r.updated_at_ms = Utc::now().timestamp_millis();
        self.save(seq, &r, false)?;
        self.read(seq).map(|v| v.0)
    }

    pub fn resolve(&self, id: &str, applied: bool) -> Result<Summary> {
        let (seq, mut r) = self.head(id, State::Uncertain)?;
        r.state = if applied {
            State::Applied
        } else {
            State::Pending
        };
        r.updated_at_ms = Utc::now().timestamp_millis();
        self.save(seq, &r, false)?;
        self.read(seq).map(|v| v.0)
    }

    pub fn prune(&self, days: u32, execute: bool) -> Result<usize> {
        if days == 0 {
            return Err(ReplicatorError::config(
                "DLQ retention must be at least one day",
            ));
        }
        let cutoff = Utc::now().timestamp_millis() - i64::from(days) * 86_400_000;
        let eligible = self
            .inspect()?
            .into_iter()
            .filter(|r| r.state == State::Applied && r.updated_at_ms < cutoff)
            .collect::<Vec<_>>();
        if execute && !eligible.is_empty() {
            for item in &eligible {
                fs::remove_file(self.path(item.sequence))?;
            }
            sync_dir(&self.root)?;
        }
        Ok(eligible.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use replicator_core::{CdcEvent, ChangeOp, EntityRef, SourcePosition};

    #[test]
    fn expiration_only_removes_resolved_records_under_exclusive_lock() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = DlqConfig {
            enabled: true,
            path: Some(dir.path().join("dead")),
        };
        let key = Arc::new(RecordKey::ephemeral().unwrap());
        let queue = Queue::open(&cfg, "worker", key.clone()).unwrap();
        assert!(Queue::open(&cfg, "worker", key.clone()).is_err());
        let mapper = SchemaMapper::new(EngineKind::Postgres, EngineKind::Postgres, vec![]);
        for seq in 1..=3 {
            let pos = SourcePosition::PostgresLsn {
                commit_lsn: seq,
                op_seq_in_tx: 0,
                slot: "slot".into(),
            };
            let event = CdcEvent {
                seq_in_stream: seq,
                engine: EngineKind::Postgres,
                entity: EntityRef::new(Some("public"), "orders"),
                key: Default::default(),
                op: ChangeOp::Delete { before: None },
                position: pos.clone(),
                event_time_micros: None,
                approx_bytes: 40,
            };
            queue
                .enqueue(
                    ReplicationBatch {
                        batch_seq: seq,
                        high_watermark: pos,
                        events: vec![event],
                        byte_size_estimate: 40,
                    },
                    ErrorKind::Fatal,
                    &mapper,
                )
                .unwrap();
            let (_, mut record) = queue.read(seq).unwrap();
            record.state = [State::Applied, State::Uncertain, State::Pending][seq as usize - 1];
            record.updated_at_ms = 0;
            queue.save(seq, &record, false).unwrap();
        }
        let old = queue.inspect().unwrap();
        let new_path = dir.path().join("rotated");
        let next = Arc::new(RecordKey::ephemeral().unwrap());
        assert_eq!(queue.copy_queue(&new_path, next.clone()).unwrap(), 3);
        assert!(queue.copy_queue(&new_path, next.clone()).is_err());
        let rotated = DlqConfig {
            enabled: true,
            path: Some(new_path),
        };
        assert!(Queue::open(&rotated, "worker", key.clone()).is_err());
        let after = Queue::open(&rotated, "worker", next)
            .unwrap()
            .inspect()
            .unwrap();
        for (a, b) in old.iter().zip(&after) {
            assert_eq!(
                (a.state, a.sequence, a.updated_at_ms),
                (b.state, b.sequence, b.updated_at_ms)
            );
            assert_ne!(a.id, b.id);
        }
        let legacy = dir.path().join("dead.jsonl");
        let imported = Queue::open(
            &DlqConfig {
                enabled: true,
                path: Some(dir.path().join("import")),
            },
            "worker",
            key.clone(),
        )
        .unwrap();
        let json = serde_json::json!({"pipeline_id":"worker","batch_seq":12,"timestamp_ms":24,"error":"private","event_count":1,"events":queue.read(1).unwrap().1.batch.events});
        let import = || imported.import_legacy(&legacy, EngineKind::Postgres, EngineKind::Postgres);
        fs::write(&legacy, format!("{json}\n{json}\n")).unwrap();
        assert!(import().is_err());
        assert!(!imported.root.exists());
        fs::write(&legacy, format!("{json}\n")).unwrap();
        assert_eq!(import().unwrap(), 1);
        assert!(import().is_err());
        let s = imported.inspect().unwrap().remove(0);
        assert_eq!(
            (s.state, s.batch_seq, s.queued_at_ms),
            (State::Uncertain, 12, 24)
        );
        assert!(!serde_json::to_string(&s).unwrap().contains("private"));
        assert_eq!(
            imported.resolve(&s.id, false).unwrap().state,
            State::Pending
        );
        assert!(queue.prune(0, true).is_err());
        assert_eq!(queue.prune(30, false).unwrap(), 1);
        assert_eq!(queue.inspect().unwrap().len(), 3);
        assert_eq!(queue.prune(30, true).unwrap(), 1);
        let left = queue.inspect().unwrap();
        assert_eq!(left.len(), 2);
        assert_eq!(left[0].state, State::Uncertain);
        assert_eq!(left[1].state, State::Pending);
        drop(queue);
        assert!(Queue::open(&cfg, "another", key.clone()).is_err());
        assert!(Queue::open(&cfg, "worker", key).is_ok());
    }
}
