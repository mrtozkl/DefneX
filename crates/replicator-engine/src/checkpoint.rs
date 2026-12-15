use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use replicator_core::{
    CheckpointRecord, CheckpointStore, ReplicatorError, Result, CHECKPOINT_SCHEMA_VERSION,
};
use tokio::sync::Mutex as AsyncMutex;

const RENAME_MAX_RETRIES: usize = 5;
const RENAME_RETRY_DELAY: Duration = Duration::from_millis(5);

/// Computes the canonical CRC32 checksum for a `CheckpointRecord` with `crc32` zeroed.
pub fn compute_checkpoint_crc32(record: &CheckpointRecord) -> u32 {
    let mut canonical = record.clone();
    canonical.crc32 = 0;
    let bytes =
        serde_json::to_vec(&canonical).expect("CheckpointRecord serialization must be infallible");
    crc32fast::hash(&bytes)
}

fn sibling_path(base: &Path, suffix: &str) -> PathBuf {
    let mut os: OsString = base.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

fn validate_checkpoint_bytes(bytes: &[u8], source_label: &str) -> Result<CheckpointRecord> {
    let record: CheckpointRecord = serde_json::from_slice(bytes).map_err(|e| {
        ReplicatorError::checkpoint_corruption(format!(
            "failed to parse {source_label} checkpoint JSON: {e}"
        ))
    })?;
    if record.schema_version != CHECKPOINT_SCHEMA_VERSION {
        return Err(ReplicatorError::checkpoint_corruption(format!(
            "{source_label} checkpoint schema_version {} does not match expected {}",
            record.schema_version, CHECKPOINT_SCHEMA_VERSION
        )));
    }
    let expected_crc = compute_checkpoint_crc32(&record);
    if record.crc32 != expected_crc {
        return Err(ReplicatorError::checkpoint_corruption(format!(
            "{source_label} checkpoint CRC32 mismatch: stored={:#010x}, computed={expected_crc:#010x}",
            record.crc32
        )));
    }
    Ok(record)
}

fn ensure_parent_dir(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).map_err(|e| {
                ReplicatorError::checkpoint(format!(
                    "failed to create checkpoint directory '{}': {e}",
                    parent.display()
                ))
            })?;
        }
    }
    Ok(())
}

fn write_and_sync(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
        .map_err(|e| {
            ReplicatorError::checkpoint(format!(
                "failed to open checkpoint temp file '{}': {e}",
                path.display()
            ))
        })?;
    file.write_all(bytes).map_err(|e| {
        ReplicatorError::checkpoint(format!(
            "failed to write checkpoint temp file '{}': {e}",
            path.display()
        ))
    })?;
    file.sync_all().map_err(|e| {
        ReplicatorError::checkpoint(format!(
            "failed to fsync checkpoint temp file '{}': {e}",
            path.display()
        ))
    })?;
    Ok(())
}

fn is_transient_windows_sharing_err(err: &io::Error) -> bool {
    matches!(err.raw_os_error(), Some(5 | 32 | 33)) || err.kind() == io::ErrorKind::PermissionDenied
}

fn rename_with_retry(from: &Path, to: &Path) -> Result<()> {
    for attempt in 0..=RENAME_MAX_RETRIES {
        match fs::rename(from, to) {
            Ok(()) => return Ok(()),
            Err(err) if attempt < RENAME_MAX_RETRIES && is_transient_windows_sharing_err(&err) => {
                tracing::warn!(
                    attempt = attempt + 1,
                    from = %from.display(),
                    to = %to.display(),
                    error = %err,
                    "transient file rename error; retrying"
                );
                std::thread::sleep(RENAME_RETRY_DELAY);
            }
            Err(err) => {
                return Err(ReplicatorError::checkpoint(format!(
                    "failed to rename '{}' -> '{}': {err}",
                    from.display(),
                    to.display()
                )));
            }
        }
    }
    unreachable!()
}

#[cfg(unix)]
fn sync_parent_dir(path: &Path) {
    if let Some(parent) = path.parent() {
        let dir = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        if let Ok(handle) = fs::File::open(dir) {
            let _ = handle.sync_all();
        }
    }
}

#[cfg(not(unix))]
fn sync_parent_dir(_path: &Path) {}

fn load_from_disk(path: &Path) -> Result<Option<CheckpointRecord>> {
    let bak = sibling_path(path, ".bak");

    let primary_err = match fs::read(path) {
        Ok(bytes) => match validate_checkpoint_bytes(&bytes, "primary") {
            Ok(rec) => return Ok(Some(rec)),
            Err(err) => Some(err),
        },
        Err(err) if err.kind() == io::ErrorKind::NotFound => None,
        Err(err) => Some(ReplicatorError::checkpoint_corruption(format!(
            "failed to read primary checkpoint '{}': {err}",
            path.display()
        ))),
    };

    if let Some(ref err) = primary_err {
        tracing::warn!(
            path = %path.display(),
            bak = %bak.display(),
            error = %err,
            "primary checkpoint invalid; attempting recovery from backup"
        );
    }

    match fs::read(&bak) {
        Ok(bak_bytes) => match validate_checkpoint_bytes(&bak_bytes, "backup") {
            Ok(rec) => {
                if primary_err.is_none() {
                    tracing::warn!(
                        path = %path.display(),
                        bak = %bak.display(),
                        batch_seq = rec.batch_seq,
                        "primary checkpoint missing; recovered from backup"
                    );
                } else {
                    tracing::warn!(
                        path = %path.display(),
                        bak = %bak.display(),
                        batch_seq = rec.batch_seq,
                        "recovered valid checkpoint from backup after primary corruption"
                    );
                }
                Ok(Some(rec))
            }
            Err(bak_err) => {
                let primary_msg = primary_err
                    .as_ref()
                    .map(|e| e.message.as_str())
                    .unwrap_or("primary file missing");
                Err(ReplicatorError::checkpoint_corruption(format!(
                    "both primary ({primary_msg}) and backup ({}) checkpoints are corrupt",
                    bak_err.message
                )))
            }
        },
        Err(err) if err.kind() == io::ErrorKind::NotFound => match primary_err {
            Some(p_err) => Err(ReplicatorError::checkpoint_corruption(format!(
                "primary checkpoint corrupt ({}) and backup '{}' does not exist",
                p_err.message,
                bak.display()
            ))),
            None => Ok(None),
        },
        Err(err) => Err(ReplicatorError::checkpoint_corruption(format!(
            "failed to read backup checkpoint '{}': {err}",
            bak.display()
        ))),
    }
}

fn remove_if_exists(path: &Path) -> Result<()> {
    // Windows can keep a deleted name visible until the last shared handle closes.
    // Once removal succeeds, only wait for disappearance. Never delete a replacement.
    const MAX_RETRIES: u32 = 8;
    let mut removed = false;
    let mut attempt = 0;
    loop {
        let result = if removed {
            fs::symlink_metadata(path).map(|_| ())
        } else {
            fs::remove_file(path)
        };
        match result {
            Ok(()) if !cfg!(windows) => return Ok(()),
            Ok(()) if !removed => {
                removed = true;
                continue;
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(err)
                if !cfg!(windows)
                    || !is_transient_windows_sharing_err(&err)
                    || attempt == MAX_RETRIES =>
            {
                return Err(ReplicatorError::checkpoint(format!(
                    "failed to remove checkpoint file '{}': {err}",
                    path.display()
                )));
            }
            Ok(()) if attempt == MAX_RETRIES => {
                return Err(ReplicatorError::checkpoint(format!(
                    "checkpoint file '{}' still visible after removal",
                    path.display()
                )));
            }
            _ => {
                std::thread::sleep(Duration::from_millis(5 << attempt.min(4)));
                attempt += 1;
            }
        }
    }
}

/// Atomic, durable file-backed `CheckpointStore` using zero-gap `.bak` rotation and CRC32 checks.
#[derive(Debug)]
pub struct FileCheckpointStore {
    path: PathBuf,
    committed_batch_seq: Arc<AsyncMutex<Option<Option<u64>>>>,
    temp_seq: AtomicU64,
}

impl FileCheckpointStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            committed_batch_seq: Arc::new(AsyncMutex::new(None)),
            temp_seq: AtomicU64::new(1),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[async_trait]
impl CheckpointStore for FileCheckpointStore {
    async fn load(&self) -> Result<Option<CheckpointRecord>> {
        let mut guard = self.committed_batch_seq.lock().await;
        let path = self.path.clone();
        let loaded = tokio::task::spawn_blocking(move || load_from_disk(&path))
            .await
            .map_err(|e| {
                ReplicatorError::checkpoint(format!("checkpoint load task failed: {e}"))
            })??;
        *guard = Some(loaded.as_ref().map(|r| r.batch_seq));
        Ok(loaded)
    }

    async fn save(&self, record: &CheckpointRecord) -> Result<()> {
        let mut guard = self.committed_batch_seq.lock().await;
        let path = self.path.clone();

        let current_committed = match *guard {
            Some(seq_opt) => seq_opt,
            None => {
                let probe_path = path.clone();
                let loaded = tokio::task::spawn_blocking(move || load_from_disk(&probe_path))
                    .await
                    .map_err(|e| {
                        ReplicatorError::checkpoint(format!("checkpoint probe task failed: {e}"))
                    })??;
                let seq_opt = loaded.map(|r| r.batch_seq);
                *guard = Some(seq_opt);
                seq_opt
            }
        };

        if let Some(committed) = current_committed {
            if record.batch_seq <= committed {
                return Err(ReplicatorError::checkpoint(format!(
                    "monotonic checkpoint fencing violation: attempted batch_seq {} <= committed {}",
                    record.batch_seq, committed
                )));
            }
        }

        let mut to_write = record.clone();
        to_write.crc32 = compute_checkpoint_crc32(&to_write);
        let payload = serde_json::to_vec_pretty(&to_write).map_err(|e| {
            ReplicatorError::checkpoint(format!("failed to serialize checkpoint record: {e}"))
        })?;

        let temp_counter = self.temp_seq.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let tmp_suffix = format!(".tmp.{pid}.{temp_counter}");
        let new_batch_seq = to_write.batch_seq;

        tokio::task::spawn_blocking(move || -> Result<()> {
            ensure_parent_dir(&path)?;

            let tmp_path = sibling_path(&path, &tmp_suffix);
            let bak_path = sibling_path(&path, ".bak");
            let bak_tmp_path = sibling_path(&path, ".bak.tmp");

            if let Err(err) = write_and_sync(&tmp_path, &payload) {
                let _ = remove_if_exists(&tmp_path);
                return Err(err);
            }

            if path.exists() {
                let existing_bytes = fs::read(&path).map_err(|e| {
                    let _ = remove_if_exists(&tmp_path);
                    ReplicatorError::checkpoint(format!(
                        "failed to read existing checkpoint '{}' for backup rotation: {e}",
                        path.display()
                    ))
                })?;

                if validate_checkpoint_bytes(&existing_bytes, "existing primary").is_ok() {
                    if let Err(err) = write_and_sync(&bak_tmp_path, &existing_bytes) {
                        let _ = remove_if_exists(&bak_tmp_path);
                        let _ = remove_if_exists(&tmp_path);
                        return Err(err);
                    }

                    if let Err(err) = rename_with_retry(&bak_tmp_path, &bak_path) {
                        let _ = remove_if_exists(&bak_tmp_path);
                        let _ = remove_if_exists(&tmp_path);
                        return Err(err);
                    }
                } else {
                    tracing::warn!(
                        path = %path.display(),
                        bak = %bak_path.display(),
                        "skipping backup rotation because existing primary checkpoint is corrupt"
                    );
                }
            }

            if let Err(err) = rename_with_retry(&tmp_path, &path) {
                let _ = remove_if_exists(&tmp_path);
                return Err(err);
            }

            sync_parent_dir(&path);
            Ok(())
        })
        .await
        .map_err(|e| ReplicatorError::checkpoint(format!("checkpoint save task failed: {e}")))??;

        *guard = Some(Some(new_batch_seq));
        Ok(())
    }

    async fn reset(&self) -> Result<()> {
        let mut guard = self.committed_batch_seq.lock().await;
        let path = self.path.clone();

        tokio::task::spawn_blocking(move || -> Result<()> {
            // Clean scratch files before touching either recoverable checkpoint.
            remove_if_exists(&sibling_path(&path, ".bak.tmp"))?;

            if let Some(file_name) = path.file_name().and_then(|n| n.to_str()) {
                let tmp_prefix = format!("{file_name}.tmp.");
                let parent_dir = match path.parent() {
                    Some(p) if !p.as_os_str().is_empty() => p,
                    _ => Path::new("."),
                };
                match fs::read_dir(parent_dir) {
                    Ok(entries) => {
                        for entry in entries {
                            let entry = entry.map_err(|e| {
                                ReplicatorError::checkpoint(format!(
                                    "failed to scan directory '{}' during reset: {e}",
                                    parent_dir.display()
                                ))
                            })?;
                            if let Some(name) = entry.file_name().to_str() {
                                if name.starts_with(&tmp_prefix) {
                                    remove_if_exists(&entry.path())?;
                                }
                            }
                        }
                    }
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                    Err(err) => {
                        return Err(ReplicatorError::checkpoint(format!(
                            "failed to open directory '{}' during reset: {err}",
                            parent_dir.display()
                        )));
                    }
                }
            }

            remove_if_exists(&sibling_path(&path, ".bak"))?;
            remove_if_exists(&path)?;
            sync_parent_dir(&path);
            Ok(())
        })
        .await
        .map_err(|e| ReplicatorError::checkpoint(format!("checkpoint reset task failed: {e}")))??;

        *guard = Some(None);
        Ok(())
    }
}

/// Thread-safe in-memory `CheckpointStore` enforcing monotonic `batch_seq` fencing.
#[derive(Debug, Default)]
pub struct InMemoryCheckpointStore {
    inner: StdMutex<Option<CheckpointRecord>>,
}

impl InMemoryCheckpointStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl CheckpointStore for InMemoryCheckpointStore {
    async fn load(&self) -> Result<Option<CheckpointRecord>> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| ReplicatorError::checkpoint("in-memory checkpoint mutex poisoned"))?;
        Ok(guard.clone())
    }

    async fn save(&self, record: &CheckpointRecord) -> Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ReplicatorError::checkpoint("in-memory checkpoint mutex poisoned"))?;
        if let Some(existing) = guard.as_ref() {
            if record.batch_seq <= existing.batch_seq {
                return Err(ReplicatorError::checkpoint(format!(
                    "monotonic checkpoint fencing violation: attempted batch_seq {} <= committed {}",
                    record.batch_seq, existing.batch_seq
                )));
            }
        }
        let mut stored = record.clone();
        stored.crc32 = compute_checkpoint_crc32(&stored);
        *guard = Some(stored);
        Ok(())
    }

    async fn reset(&self) -> Result<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ReplicatorError::checkpoint("in-memory checkpoint mutex poisoned"))?;
        *guard = None;
        Ok(())
    }
}
