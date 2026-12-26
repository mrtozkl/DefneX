//! A single high-water mark per pipeline, serialized by a target-side row lock.
//! The row and user writes commit together, including on the first delivery.
use super::*;
use replicator_core::{format_pg_lsn, parse_pg_lsn};
use sha2::{Digest, Sha256};
use tokio_postgres::Transaction;

pub(super) struct Receipt<'a> {
    id: &'a str,
    lsn: u64,
    previous: Option<Vec<u8>>,
    hash: Sha256,
}

impl<'a> Receipt<'a> {
    pub async fn lock(tx: &Transaction<'_>, id: &'a str, slot: &str, lsn: u64) -> Result<Self> {
        tx.execute(
            "INSERT INTO defnex_control.transaction_receipts(pipeline_id,slot_name)
            VALUES ($1,$2) ON CONFLICT (pipeline_id) DO NOTHING",
            &[&id, &slot],
        )
        .await
        .map_err(classify_pg_error)?;
        let row = tx
            .query_one(
                "SELECT slot_name,commit_lsn::text,payload_sha256
            FROM defnex_control.transaction_receipts WHERE pipeline_id=$1 FOR UPDATE",
                &[&id],
            )
            .await
            .map_err(classify_pg_error)?;
        let last = parse_pg_lsn(row.try_get(1).map_err(classify_pg_error)?)?;
        let saved_slot: &str = row.try_get(0).map_err(classify_pg_error)?;
        if slot != saved_slot || lsn < last || lsn == 0 {
            return Err(ReplicatorError::checkpoint("target receipt belongs to another slot or a later commit. Reconcile before resuming"));
        }
        let previous = if lsn == last {
            Some(row.try_get(2).map_err(classify_pg_error)?)
        } else {
            None
        };
        Ok(Self {
            id,
            lsn,
            previous,
            hash: Sha256::new(),
        })
    }

    pub async fn check_layout(
        &self,
        tx: &Transaction<'_>,
        signatures: &[replicator_core::traits::RelationSignature],
    ) -> Result<()> {
        if signatures.is_empty() {
            return Err(ReplicatorError::fatal(
                "missing source relation information",
            ));
        }
        for signature in signatures {
            let namespace = signature.entity.namespace.as_deref().unwrap_or_default();
            let args: &[&(dyn ToSql + Sync)] = &[
                &self.id,
                &i64::from(signature.oid),
                &namespace,
                &signature.entity.name,
                &&signature.digest[..],
            ];
            tx.execute("INSERT INTO defnex_control.source_relations
                (pipeline_id,relation_oid,namespace,relation_name,layout_sha256) VALUES ($1,$2,$3,$4,$5)
                ON CONFLICT DO NOTHING",args).await.map_err(classify_pg_error)?;
            if tx.query_opt("SELECT 1 FROM defnex_control.source_relations WHERE pipeline_id=$1 AND relation_oid=$2
                AND namespace=$3 AND relation_name=$4 AND layout_sha256=$5",args).await.map_err(classify_pg_error)?.is_none(){
                return Err(ReplicatorError::fatal(format!("source layout changed for {}. Reconcile the schema before resuming",signature.entity)));
            }
        }
        Ok(())
    }

    pub fn is_replay(&self) -> bool {
        self.previous.is_some()
    }

    pub fn include(&mut self, batch: &MappedBatch) -> Result<()> {
        // Frame records independently of spool boundaries and local batch numbers.
        for record in &batch.records {
            let data = serde_json::to_vec(record)?;
            self.hash.update((data.len() as u64).to_be_bytes());
            self.hash.update(data);
        }
        Ok(())
    }

    pub async fn finish(self, tx: &Transaction<'_>) -> Result<()> {
        let digest = self.hash.finalize().to_vec();
        if let Some(previous) = self.previous {
            if previous != digest {
                return Err(ReplicatorError::checkpoint("replayed commit differs from its target receipt. Check source identity and mappings"));
            }
            tracing::info!(
                pipeline = self.id,
                lsn = self.lsn,
                "verified a previously committed transaction"
            );
        } else {
            let n=tx.execute("UPDATE defnex_control.transaction_receipts
                SET commit_lsn=$2::text::pg_lsn,payload_sha256=$3,updated_at=clock_timestamp() WHERE pipeline_id=$1",
                &[&self.id,&format_pg_lsn(self.lsn),&digest]).await.map_err(classify_pg_error)?;
            if n != 1 {
                return Err(ReplicatorError::checkpoint(
                    "could not persist target receipt",
                ));
            }
        }
        Ok(())
    }
}
