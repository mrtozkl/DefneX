//! Versioned, content-addressed custom dump. Every backup has its own part
//! prefix to avoid dependencies between backups with different expiry dates.
use chrono::{DateTime, Utc};
use replicator_connectors::s3::archive::ArchiveStore;
use replicator_core::{ReplicatorError, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::super::VERSION;

const PART: usize = 8 * 1024 * 1024;
const MAX_PARTS: usize = 65536;
const FORMAT: &str = "defnex.pg_dump.v1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format: String,
    schema_version: i32,
    started_at: DateTime<Utc>,
    run: String,
    bytes: u64,
    sha256: String,
    parts: Vec<String>,
}

fn invalid() -> ReplicatorError {
    ReplicatorError::fatal(
        "Invalid or incompatible DefneX backup. Check the ID and metadata schema version.",
    )
}

fn is_hex(s: &str, len: usize) -> bool {
    s.len() == len
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl Manifest {
    fn validate(&self) -> Result<()> {
        if self.format != FORMAT
            || !matches!(self.schema_version, 5..=VERSION)
            || !is_hex(&self.run, 32)
            || !is_hex(&self.sha256, 64)
            || self.bytes < 5
            || self.bytes.div_ceil(PART as u64) != self.parts.len() as u64
            || self.parts.len() > MAX_PARTS
            || self.parts.iter().any(|s| !is_hex(s, 64))
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn summary(&self, id: &str) -> Value {
        json!({"id":id,"schema_version":self.schema_version,"started_at":self.started_at,
            "bytes":self.bytes,"parts":self.parts.len(),"sha256":self.sha256,"verified":true})
    }
}

async fn put(store: &ArchiveStore, kind: &str, body: Vec<u8>) -> Result<String> {
    let digest = hex::encode(Sha256::digest(&body));
    store
        .upload_verified(&store.object_key(kind, &digest), body)
        .await?;
    Ok(digest)
}

pub(super) async fn publish(
    store: &ArchiveStore,
    source: File,
    started_at: DateTime<Utc>,
) -> Result<Value> {
    let bytes = source.metadata()?.len();
    if bytes < 5 || bytes > PART as u64 * MAX_PARTS as u64 {
        return Err(ReplicatorError::config(
            "PostgreSQL dump is empty or exceeds the 512 GiB backup limit",
        ));
    }
    let mut nonce = [0u8; 16];
    getrandom::fill(&mut nonce).map_err(|_| ReplicatorError::fatal("Cannot allocate backup ID"))?;
    let run = hex::encode(nonce);
    let mut reader = tokio::fs::File::from_std(source);
    let mut hash = Sha256::new();
    let mut parts = Vec::new();
    let mut remaining = bytes;
    while remaining != 0 {
        let len = remaining.min(PART as u64) as usize;
        let mut buf = vec![0u8; len];
        reader.read_exact(&mut buf).await?;
        if parts.is_empty() && !buf.starts_with(b"PGDMP") {
            return Err(invalid());
        }
        hash.update(&buf);
        parts.push(put(store, &run, buf).await?);
        remaining -= len as u64;
    }
    let manifest = Manifest {
        format: FORMAT.into(),
        schema_version: VERSION,
        started_at,
        run,
        bytes,
        sha256: hex::encode(hash.finalize()),
        parts,
    };
    manifest.validate()?;
    // Publish the recovery point last. A partial upload has no manifest.
    let id = put(store, "manifests", serde_json::to_vec(&manifest)?).await?;
    Ok(manifest.summary(&id))
}

pub(super) async fn fetch(store: &ArchiveStore, id: &str) -> Result<(File, Value)> {
    if !is_hex(id, 64) {
        return Err(invalid());
    }
    let body = store.backup_manifest(id).await?;
    let manifest: Manifest = serde_json::from_slice(&body).map_err(|_| invalid())?;
    manifest.validate()?;
    let mut archive = tokio::fs::File::from_std(tempfile::tempfile()?);
    let mut hash = Sha256::new();
    let mut remaining = manifest.bytes;
    for (index, digest) in manifest.parts.iter().enumerate() {
        let size = remaining.min(PART as u64) as usize;
        let buf = store
            .read_verified(&store.object_key(&manifest.run, digest), digest, size)
            .await?;
        if index == 0 && !buf.starts_with(b"PGDMP") {
            return Err(invalid());
        }
        hash.update(&buf);
        archive.write_all(&buf).await?;
        remaining -= size as u64;
    }
    archive.flush().await?;
    if remaining != 0 || hex::encode(hash.finalize()) != manifest.sha256 {
        return Err(invalid());
    }
    Ok((archive.into_std().await, manifest.summary(id)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_wrong_schema_paths_and_invalid_chunk_counts() {
        let mut m = Manifest {
            format: FORMAT.into(),
            schema_version: VERSION,
            started_at: Utc::now(),
            run: "a".repeat(32),
            bytes: PART as u64,
            sha256: "a".repeat(64),
            parts: vec!["b".repeat(64)],
        };
        m.validate().unwrap();
        m.bytes += 1;
        assert!(m.validate().is_err());
        m.parts.push("c".repeat(64));
        m.validate().unwrap();
        m.run = "../backup".into();
        assert!(m.validate().is_err());
        m.run = "a".repeat(32);
        for v in [5, 6, 7] {
            m.schema_version = v;
            m.validate().unwrap();
        }
        m.schema_version = VERSION + 1;
        assert!(m.validate().is_err());
        m.schema_version = VERSION;
        m.parts[0] = "z".repeat(64);
        assert!(m.validate().is_err());
        m.bytes = u64::MAX;
        assert!(m.validate().is_err());
    }
}
