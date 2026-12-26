//! Build one bounded, newline-delimited, UTF-8 JSON object stream per archive kind.
//! Each line is self describing and each run includes its worker transitions.
use std::io::Write;

use flate2::{Compression, GzBuilder};
use replicator_connectors::s3::archive::ArchiveStore;
use replicator_core::{ReplicatorError, Result};
use sha2::{Digest, Sha256};
use tokio_postgres::{Client, Row};

use super::sql;

pub(super) const MAX_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Audit,
    Runs,
}

impl Kind {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Audit => "audit",
            Self::Runs => "runs",
        }
    }
}

pub(super) struct Batch {
    pub id: i64,
    pub key: String,
    pub records: i64,
    pub body: Vec<u8>,
}

fn encode(lines: Vec<(i64, String)>) -> Result<(Vec<i64>, Vec<u8>)> {
    let mut encoder = GzBuilder::new()
        .mtime(0)
        .write(Vec::new(), Compression::default());
    let mut ids = Vec::new();
    let mut total = 0;
    for (id, line) in lines {
        if line.contains(['\r', '\n']) {
            return Err(ReplicatorError::fatal(
                "Archive record spans multiple JSONL lines",
            ));
        }
        if line.len() + 1 > MAX_BYTES - total {
            if ids.is_empty() {
                return Err(ReplicatorError::config(
                    "An archive record exceeds the 8 MiB export limit",
                ));
            }
            break;
        }
        total += line.len() + 1;
        encoder.write_all(line.as_bytes())?;
        encoder.write_all(b"\n")?;
        ids.push(id);
    }
    Ok((ids, encoder.finish()?))
}

// The exporter and pre-deletion comparison must use exactly the same fields.
pub(super) fn projection(kind: Kind) -> (&'static str, &'static str, &'static str, &'static str) {
    match kind {
        Kind::Audit => (
            "audit_events_archive",
            "event_id",
            "octet_length(a.payload)::bigint+256",
            "jsonb_build_object('format','defnex.logs.v1','kind','audit','record',to_jsonb(a))",
        ),
        Kind::Runs => (
            "pipeline_runs_archive",
            "run_id",
            "2048::bigint+8*octet_length(a.pipeline_id)",
            "jsonb_build_object('format','defnex.logs.v1','kind','runs','record',to_jsonb(a),
                'events',(SELECT jsonb_agg(e ORDER BY e.phase)
                          FROM defnex.worker_logs_archive e WHERE e.run_id=a.run_id))",
        ),
    }
}

async fn select_rows(
    client: &Client,
    destination: &str,
    kind: Kind,
    limit: i64,
) -> Result<Vec<Row>> {
    // Compute a byte budget before transferring any payloads. Include the first
    // oversized candidate so it fails visibly instead of silently disappearing.
    let (table, pk, cost, projection) = projection(kind);
    let query = format!(
        "WITH candidates AS MATERIALIZED (
            SELECT a.{pk} AS id, {cost} AS cost
            FROM defnex.{table} a WHERE NOT EXISTS (
                SELECT 1 FROM defnex.s3_archive_items x
                WHERE x.destination=$1 AND x.kind=$2 AND x.record_id=a.{pk}
            ) ORDER BY a.{pk} LIMIT $3
         ), sized AS (
            SELECT id,cost,sum(cost) OVER (ORDER BY id) AS budget FROM candidates
         )
         SELECT a.{pk}, CASE WHEN s.cost <= $4::bigint THEN ({projection})::text END
         FROM sized s JOIN defnex.{table} a ON a.{pk}=s.id
         WHERE s.budget<= $4 OR s.budget=s.cost ORDER BY s.id"
    );
    sql(client.query(
        &query,
        &[&destination, &kind.name(), &limit, &(MAX_BYTES as i64)],
    ))
    .await
}

pub(super) async fn prepare(
    client: &mut Client,
    store: &ArchiveStore,
    kind: Kind,
    limit: i64,
) -> Result<Option<Batch>> {
    let dest = store.destination_id();
    let name = kind.name();
    // Resume the exact gzip stream after a timeout or process loss. Configuration
    // changes, clock settings and compressor upgrades cannot change an in-flight key.
    if let Some(row) = sql(client.query_opt(
        "SELECT batch_id,object_key,record_count,pending_gzip FROM defnex.s3_archive_batches
         WHERE destination=$1 AND kind=$2 AND verified_at IS NULL",
        &[&dest, &name],
    ))
    .await?
    {
        return Ok(Some(Batch {
            id: row.get(0),
            key: row.get(1),
            records: row.get(2),
            body: row.get(3),
        }));
    }
    let rows = select_rows(client, &dest, kind, limit).await?;
    if rows.is_empty() {
        return Ok(None);
    }
    let lines = rows
        .into_iter()
        .map(|r| {
            let line = r.get::<_, Option<String>>(1).ok_or_else(|| {
                ReplicatorError::config("An archive record exceeds the export byte budget")
            })?;
            Ok((r.get(0), line))
        })
        .collect::<Result<Vec<_>>>()?;
    let (ids, body) = tokio::task::spawn_blocking(move || encode(lines))
        .await
        .map_err(|_| ReplicatorError::fatal("Archive compressor stopped"))??;
    let digest = hex::encode(Sha256::digest(&body));
    let key = store.object_key(name, &digest);
    let records = ids.len() as i64;
    let tx = sql(client.transaction()).await?;
    let id: i64 = sql(tx.query_one(
        "INSERT INTO defnex.s3_archive_batches
            (destination,kind,object_key,sha256,record_count,compressed_bytes,pending_gzip)
         VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING batch_id",
        &[
            &dest,
            &name,
            &key,
            &digest,
            &records,
            &(body.len() as i64),
            &body,
        ],
    ))
    .await?
    .get(0);
    sql(tx.execute(
        "INSERT INTO defnex.s3_archive_items(destination,kind,batch_id,record_id)
         SELECT $1,$2,$3,unnest($4::bigint[])",
        &[&dest, &name, &id, &ids],
    ))
    .await?;
    sql(tx.commit()).await?;
    Ok(Some(Batch {
        id,
        key,
        records,
        body,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn stable_gzip_honors_byte_limit_without_skipping_a_record() {
        let first = r#"{"name":"Örnek\nSatır"}"#.to_owned();
        let input = vec![
            (5, first.clone()),
            (9, "a".repeat(MAX_BYTES)),
            (10, "later".to_owned()),
        ];
        let (ids, gzip) = encode(input).unwrap();
        assert_eq!(ids, [5]);
        assert_eq!(gzip, encode(vec![(5, first.clone())]).unwrap().1);
        let mut text = String::new();
        flate2::read::GzDecoder::new(gzip.as_slice())
            .read_to_string(&mut text)
            .unwrap();
        assert_eq!(text, format!("{first}\n"));
        assert!(encode(vec![(9, "b".repeat(MAX_BYTES))]).is_err());
        assert!(encode(vec![(12, "[1,\n2]".into())]).is_err());
    }
}
