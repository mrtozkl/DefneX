//! Target-side staged copy. A consistent read is published atomically. Each
//! apply commits together with the completion marker for exactly one part.
use super::*;
use futures::{stream, StreamExt, TryStreamExt};
use replicator_core::{
    protected::RecordKey as EncryptionKey,
    traits::{SnapshotJob, SnapshotProgress},
    ReplicationBatch, SourcePosition,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Serialize, Deserialize)]
struct Header {
    boundary: SourcePosition,
    chunks: u64,
    rows: u64,
}

struct Cipher {
    key: EncryptionKey,
    identity: Vec<u8>,
}

impl Cipher {
    fn new(writer: &PostgresTargetWriter, job: &SnapshotJob<'_>) -> Result<Self> {
        let invalid =
            || ReplicatorError::config("DEFNEX_SNAPSHOT_KEY requires 64 hexadecimal characters");
        let mut key = [0u8; 32];
        hex::decode_to_slice(
            std::env::var("DEFNEX_SNAPSHOT_KEY").map_err(|_| invalid())?,
            &mut key,
        )
        .map_err(|_| invalid())?;
        let identity = serde_json::to_vec(&(
            "defnex.copy.v1",
            job.id,
            job.source.snapshot_identity()?,
            &writer.config.default_schema,
            job.config.snapshot_mode,
            job.mappings,
        ))?;
        Ok(Self {
            key: EncryptionKey::new(&key)?,
            identity: Sha256::digest(identity).to_vec(),
        })
    }
    fn aad(&self, id: i64, part: i64) -> Vec<u8> {
        let mut data = self.identity.clone();
        data.extend(id.to_be_bytes());
        data.extend(part.to_be_bytes());
        data
    }
}

fn damaged() -> ReplicatorError {
    ReplicatorError::checkpoint(
        "invalid staged snapshot. Verify the source, mappings, key and target progress",
    )
}

fn within_boundary(position: &SourcePosition, boundary: &SourcePosition) -> bool {
    // DCP emits only the current vBucket. The durable handoff covers all vBuckets.
    match (position, boundary) {
        (
            SourcePosition::CouchbaseDcp { vbuckets: current },
            SourcePosition::CouchbaseDcp { vbuckets: ends },
        ) => {
            current.len() == 1
                && current.iter().all(|(id, c)| {
                    ends.get(id).is_some_and(|end| {
                        c.vbucket_uuid == end.vbucket_uuid && c.seqno <= end.seqno
                    })
                })
        }
        _ => position == boundary,
    }
}

async fn stage(
    writer: &PostgresTargetWriter,
    job: &mut SnapshotJob<'_>,
    cipher: &Cipher,
) -> Result<(i64, Header)> {
    let mut client = writer.client.lock().await;
    if let Some(row) = client
        .query_opt(
            "SELECT plan_id,header FROM defnex_control.snapshot_plans WHERE pipeline_id=$1",
            &[&job.id],
        )
        .await
        .map_err(classify_pg_error)?
    {
        let id: i64 = row.get(0);
        let mut raw: Vec<u8> = row.get(1);
        let data = cipher
            .key
            .open(&cipher.aad(id, 0), &mut raw)
            .map_err(|_| damaged())?;
        return Ok((id, serde_json::from_slice(data)?));
    }
    job.owner.verify_ownership().await?;
    let config = job.config;
    let (mut stream, Some(boundary)) = job
        .source
        .open_snapshot(
            config.snapshot_mode,
            job.mappings,
            config.channel_capacity,
            job.cancel.clone(),
        )
        .await?
        .ok_or_else(damaged)?
    else {
        return Err(damaged());
    };
    let mut header = Header {
        boundary,
        chunks: 0,
        rows: 0,
    };
    let tx = client.transaction().await.map_err(classify_pg_error)?;
    let id:i64=tx.query_one("INSERT INTO defnex_control.snapshot_plans (pipeline_id,boundary,header) VALUES($1,$2,''::bytea) RETURNING plan_id",
        &[&job.id,&serde_json::to_string(&header.boundary)?]).await.map_err(classify_pg_error)?.get(0);
    let mut total = 0u64;
    let mut exhausted = false;
    while !exhausted {
        let mut events = Vec::new();
        let mut size = 0usize;
        while events.len() < config.snapshot_chunk_rows && size < config.max_batch_bytes {
            let Some(event) = stream.events.recv().await.transpose()? else {
                exhausted = true;
                break;
            };
            if !within_boundary(&event.position, &header.boundary) {
                return Err(damaged());
            }
            size = size.saturating_add(event.compute_approx_bytes());
            events.push(event);
        }
        if events.is_empty() {
            break;
        }
        header.chunks += 1;
        header.rows += events.len() as u64;
        let part = header.chunks as i64;
        let batch = job.mapper.map_batch(&ReplicationBatch {
            batch_seq: header.chunks,
            events,
            high_watermark: header.boundary.clone(),
            byte_size_estimate: size,
        })?;
        let bytes = serde_json::to_vec(&batch)?;
        if bytes.len() > 128 * 1024 * 1024
            || serde_json::from_slice::<MappedBatch>(&bytes)? != batch
        {
            return Err(ReplicatorError::fatal(
                "snapshot chunk exceeds 128 MiB or cannot round-trip without loss",
            ));
        }
        let payload = cipher.key.seal(&cipher.aad(id, part), bytes)?;
        total = total.saturating_add(payload.len() as u64);
        if total > config.snapshot_max_bytes {
            return Err(ReplicatorError::fatal(
                "snapshot exceeds configured staging capacity",
            ));
        }
        job.owner.verify_ownership().await?;
        tx.execute(
            "INSERT INTO defnex_control.snapshot_parts(plan_id,part_no,payload) VALUES ($1,$2,$3)",
            &[&id, &part, &payload],
        )
        .await
        .map_err(classify_pg_error)?;
    }
    if job.cancel.is_cancelled() {
        return Err(ReplicatorError::cancelled("snapshot cancelled"));
    }
    let encrypted = cipher
        .key
        .seal(&cipher.aad(id, 0), serde_json::to_vec(&header)?)?;
    tx.execute(
        "UPDATE defnex_control.snapshot_plans SET header=$2 WHERE plan_id=$1",
        &[&id, &encrypted],
    )
    .await
    .map_err(classify_pg_error)?;
    job.owner.verify_ownership().await?;
    writer.check_fence(&tx).await?;
    tx.commit().await.map_err(classify_pg_error)?;
    Ok((id, header))
}

struct Copy<'a, 'b> {
    writer: &'a PostgresTargetWriter,
    job: &'a SnapshotJob<'b>,
    id: i64,
    header: &'a Header,
    cipher: &'a Cipher,
    budget: AtomicU64,
}

impl Copy<'_, '_> {
    async fn lane(&self) -> Result<(u64, u64)> {
        let mut config = self.writer.config.clone();
        if let Some(provider) = &self.writer.passwords {
            config.password = Some(provider.password().await?);
        }
        let pg = config
            .effective_connection_string()?
            .parse()
            .map_err(classify_pg_error)?;
        let mut client = connect_pg(&pg, &config.tls).await?;
        let mut chunks = 0;
        let mut rows = 0;
        while self
            .budget
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .is_ok()
        {
            self.job.owner.verify_ownership().await?;
            let start = std::time::Instant::now();
            let tx = client.transaction().await.map_err(classify_pg_error)?;
            let Some(row)=tx.query_opt(
                "SELECT part_no,payload FROM defnex_control.snapshot_parts WHERE plan_id=$1 AND payload IS NOT NULL
                ORDER BY part_no LIMIT 1 FOR UPDATE SKIP LOCKED",&[&self.id]).await.map_err(classify_pg_error)? else { break; };
            let part: i64 = row.get(0);
            let mut payload: Vec<u8> = row.get(1);
            let data = self
                .cipher
                .key
                .open(&self.cipher.aad(self.id, part), &mut payload)?;
            let batch: MappedBatch = serde_json::from_slice(data)?;
            if batch.batch_seq != part as u64
                || batch.high_watermark != self.header.boundary
                || part as u64 > self.header.chunks
            {
                return Err(damaged());
            }
            self.job.pacer.wait(batch.records.len() as u64).await;
            self.job.owner.verify_ownership().await?;
            let outcome = self.writer.apply_chunk(&tx, &batch).await?;
            if outcome.applied_events != batch.records.len() {
                return Err(damaged());
            }
            if tx
                .execute(
                    "UPDATE defnex_control.snapshot_parts SET payload=NULL,completed_at=now()
                WHERE plan_id=$1 AND part_no=$2 AND payload IS NOT NULL",
                    &[&self.id, &part],
                )
                .await
                .map_err(classify_pg_error)?
                != 1
            {
                return Err(damaged());
            }
            self.job.owner.verify_ownership().await?;
            self.writer.check_fence(&tx).await?;
            if self.job.cancel.is_cancelled() {
                return Err(ReplicatorError::cancelled("snapshot cancelled"));
            }
            tx.commit().await.map_err(classify_pg_error)?;
            chunks += 1;
            rows += outcome.applied_events as u64;
            (self.job.on_commit)(outcome, batch.byte_size_estimate, start.elapsed());
        }
        Ok((chunks, rows))
    }
}

pub(super) async fn run(
    writer: &PostgresTargetWriter,
    mut job: SnapshotJob<'_>,
) -> Result<SnapshotProgress> {
    let cipher = Cipher::new(writer, &job)?;
    let (id, header) = stage(writer, &mut job, &cipher).await?;
    let width = job
        .config
        .snapshot_parallelism
        .min(header.chunks as usize)
        .max(1);
    let copy = Copy {
        writer,
        job: &job,
        id,
        header: &header,
        cipher: &cipher,
        budget: AtomicU64::new(job.max_chunks.unwrap_or(u64::MAX)),
    };
    let tasks = stream::iter(0..width)
        .map(|_| copy.lane())
        .buffer_unordered(width);
    let done: Vec<_> = tasks.try_collect().await?;
    let client = writer.client.lock().await;
    let progress=client.query_opt(
        "SELECT count(part_no), count(payload) FROM defnex_control.snapshot_plans p
         LEFT JOIN defnex_control.snapshot_parts USING(plan_id) WHERE plan_id=$1 AND pipeline_id=$2 GROUP BY p.plan_id",
        &[&id,&job.id]).await.map_err(classify_pg_error)?.ok_or_else(damaged)?;
    if progress.get::<_, i64>(0) as u64 != header.chunks {
        return Err(damaged());
    }
    let complete = progress.get::<_, i64>(1) == 0;
    if !complete && job.max_chunks.is_none() {
        return Err(damaged());
    }
    Ok(SnapshotProgress {
        boundary: header.boundary,
        chunks: header.chunks,
        total_rows: header.rows,
        applied_chunks: done.iter().map(|r| r.0).sum(),
        applied_rows: done.iter().map(|r| r.1).sum(),
        complete,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use replicator_core::VBucketCursor;

    #[test]
    fn dcp_part_must_belong_to_the_captured_bucket_history() {
        let cursor = |id, vbucket_uuid, seqno| SourcePosition::CouchbaseDcp {
            vbuckets: [(
                id,
                VBucketCursor {
                    vbucket_uuid,
                    seqno,
                    snapshot_start: 0,
                    snapshot_end: seqno,
                },
            )]
            .into(),
        };
        let end = cursor(3, 7, 55);
        assert!(within_boundary(&cursor(3, 7, 20), &end));
        assert!(!within_boundary(&cursor(3, 7, 56), &end));
        assert!(!within_boundary(&cursor(3, 8, 20), &end));
        assert!(!within_boundary(&cursor(4, 7, 20), &end));
    }
}
