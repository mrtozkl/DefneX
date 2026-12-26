use std::collections::{BTreeMap, HashMap};

use async_trait::async_trait;
use bson::{doc, Bson, Document};
use futures::stream::{FuturesUnordered, StreamExt};
use mongodb::error::ErrorKind as MongoErrorKind;
use replicator_core::{
    BatchApplyOutcome, CanonicalValue, EngineKind, MappedBatch, MappedChangeOp, MappedRecord,
    Result, TableMappingConfig, TargetWriter,
};

use super::oplog::{canonical_to_bson, map_to_bson_doc};
use super::{build_mongo_client, map_mongo_error};
use crate::delivery::{self, Receipt};
use mongodb::options::{Acknowledgment, WriteConcern};
use replicator_core::CheckpointStore;

const DEFAULT_UNORDERED_CONCURRENCY: usize = 16;

/// Native MongoDB target batch writer.
///
/// Uses `Collection<bson::Document>` batched `replace_one(upsert)`, `update_one` (`$set`/`$unset`),
/// and `delete_one`, honoring `MongoTargetConfig::ordered_writes`.
pub struct MongoTargetWriter {
    client: mongodb::Client,
    config: replicator_core::MongoTargetConfig,
}

impl MongoTargetWriter {
    pub async fn connect(config: replicator_core::MongoTargetConfig) -> Result<Self> {
        let client = build_mongo_client(&config.uri, &config.tls).await?;
        Ok(Self { client, config })
    }

    fn resolve_target_collection(&self, record: &MappedRecord) -> mongodb::Collection<Document> {
        let db_name = record
            .target_entity
            .namespace
            .as_deref()
            .filter(|ns| !ns.is_empty())
            .unwrap_or(&self.config.database);
        self.client
            .database(db_name)
            .collection::<Document>(&record.target_entity.name)
    }

    fn receipts(&self) -> mongodb::Collection<Document> {
        self.client
            .database(&self.config.database)
            .collection(delivery::TABLE)
    }
    async fn apply_single_record(&self, record: &MappedRecord) -> Result<(usize, usize)> {
        self.write_record(record, None).await
    }
    async fn write_record(
        &self,
        record: &MappedRecord,
        session: Option<&mut mongodb::ClientSession>,
    ) -> Result<(usize, usize)> {
        macro_rules! send {
            ($action:expr) => {{
                let action = $action;
                match session {
                    Some(session) => action.session(session).await,
                    None => action.await,
                }
            }};
        }
        let coll = self.resolve_target_collection(record);
        let id_bson = resolve_doc_id_bson(record);
        let filter = doc! { "_id": id_bson.clone() };

        match &record.op {
            MappedChangeOp::Insert { after } => {
                let mut doc = map_to_bson_doc(after);
                doc.insert("_id", id_bson);
                send!(coll.replace_one(filter, doc).upsert(true))
                    .map_err(|e| map_mongo_error("replace_one (insert upsert)", e))?;
                Ok((1, 0))
            }
            MappedChangeOp::Update {
                after,
                unset_fields,
                is_partial_diff,
                ..
            } => {
                if *is_partial_diff {
                    let mut set_doc = Document::new();
                    for (k, v) in after {
                        if k == "_id" {
                            continue;
                        }
                        flatten_for_mongo_set(k, v, &mut set_doc);
                    }

                    let mut unset_doc = Document::new();
                    for field in unset_fields {
                        if field == "_id" || field.is_empty() {
                            continue;
                        }
                        unset_doc.insert(field.clone(), Bson::String(String::new()));
                    }

                    let mut update_doc = Document::new();
                    if !set_doc.is_empty() {
                        update_doc.insert("$set", set_doc);
                    }
                    if !unset_doc.is_empty() {
                        update_doc.insert("$unset", unset_doc);
                    }

                    if !update_doc.is_empty() {
                        send!(coll.update_one(filter, update_doc).upsert(true))
                            .map_err(|e| map_mongo_error("update_one ($set/$unset)", e))?;
                    }
                } else {
                    let mut doc = map_to_bson_doc(after);
                    doc.insert("_id", id_bson);
                    send!(coll.replace_one(filter, doc).upsert(true))
                        .map_err(|e| map_mongo_error("replace_one (full update upsert)", e))?;
                }
                Ok((1, 0))
            }
            MappedChangeOp::Delete { .. } => {
                send!(coll.delete_one(filter)).map_err(|e| map_mongo_error("delete_one", e))?;
                Ok((0, 1))
            }
        }
    }
}

#[async_trait]
impl TargetWriter for MongoTargetWriter {
    fn engine(&self) -> EngineKind {
        EngineKind::MongoDb
    }

    async fn claim_fence(
        &self,
        id: &str,
        owner: std::sync::Arc<dyn CheckpointStore>,
    ) -> Result<()> {
        let (run, checkpoint) = delivery::claim(owner.as_ref(), id).await?;
        let through = checkpoint.checked_add(1).ok_or_else(delivery::conflict)?;
        // A duplicate _id on upsert indicates an existing, incompatible owner.
        let result = self
            .receipts()
            .update_one(
                doc! {"_id":id,"run":{"$lt":run},"seq":{"$in":[checkpoint,through]}},
                doc! {"$set":{"run":run},"$setOnInsert":{"seq":0i64,"digest":"initial"}},
            )
            .upsert(checkpoint == 0)
            .write_concern(WriteConcern::builder().w(Acknowledgment::Majority).build())
            .await
            .map_err(|_| delivery::conflict())?;
        if result.modified_count != 1 && result.upserted_id.is_none() {
            return Err(delivery::conflict());
        }
        owner.verify_ownership().await
    }
    async fn apply_receipted(
        &self,
        b: &MappedBatch,
        id: &str,
        owner: &dyn CheckpointStore,
    ) -> Result<BatchApplyOutcome> {
        let receipt = Receipt::new(b, id, owner)?;
        let mut session = self
            .client
            .start_session()
            .await
            .map_err(|e| map_mongo_error("receipt session", e))?;
        session
            .start_transaction()
            .write_concern(WriteConcern::builder().w(Acknowledgment::Majority).build())
            .await
            .map_err(|e| map_mongo_error("receipt transaction", e))?;
        let receipts = self.receipts();
        let result: Result<BatchApplyOutcome> = async {
            let prior = receipts
                .find_one(doc! {"_id":id})
                .session(&mut session)
                .await
                .map_err(|e| map_mongo_error("read receipt", e))?
                .ok_or_else(delivery::conflict)?;
            let replay = receipt.replay(
                prior.get_i64("run").map_err(|_| delivery::conflict())?,
                prior.get_i64("seq").map_err(|_| delivery::conflict())?,
                prior.get_str("digest").map_err(|_| delivery::conflict())?,
            )?;
            let mut outcome = BatchApplyOutcome {
                applied_events: b.records.len(),
                ..Default::default()
            };
            if !replay {
                let saved = receipts
                    .update_one(
                        doc! {"_id":id,"run":receipt.run,"seq":receipt.seq-1},
                        doc! {"$set":{"seq":receipt.seq,"digest":&receipt.digest}},
                    )
                    .session(&mut session)
                    .await
                    .map_err(|e| map_mongo_error("update receipt", e))?;
                if saved.modified_count != 1 {
                    return Err(delivery::conflict());
                }
                for record in &b.records {
                    if record
                        .target_entity
                        .namespace
                        .as_deref()
                        .is_some_and(|d| !d.is_empty() && d != self.config.database)
                    {
                        return Err(delivery::conflict());
                    }
                    let (ups, dels) = self.write_record(record, Some(&mut session)).await?;
                    outcome.upserts += ups;
                    outcome.deletes += dels;
                }
            }
            owner.verify_ownership().await?;
            Ok(outcome)
        }
        .await;
        match result {
            Ok(outcome) => {
                session
                    .commit_transaction()
                    .await
                    .map_err(|e| map_mongo_error("commit receipt", e))?;
                Ok(outcome)
            }
            Err(e) => {
                let _ = session.abort_transaction().await;
                Err(e)
            }
        }
    }

    async fn ensure_target_schema(&self, mapping: &TableMappingConfig) -> Result<()> {
        if !self.config.auto_create_target {
            return Ok(());
        }
        if mapping.target_name == "*" {
            return Ok(());
        }
        let db_name = mapping
            .target_namespace
            .as_deref()
            .filter(|ns| !ns.is_empty())
            .unwrap_or(&self.config.database);

        let db = self.client.database(db_name);
        match db.create_collection(&mapping.target_name).await {
            Ok(()) => Ok(()),
            Err(err) => {
                // Error code 48 = NamespaceExists
                if matches!(err.kind.as_ref(), MongoErrorKind::Command(cmd) if cmd.code == 48) {
                    Ok(())
                } else {
                    Err(map_mongo_error("create_collection", err))
                }
            }
        }
    }

    async fn apply_batch(&self, batch: &MappedBatch) -> Result<BatchApplyOutcome> {
        let mut outcome = BatchApplyOutcome::default();
        if batch.records.is_empty() {
            return Ok(outcome);
        }

        if self.config.ordered_writes {
            for record in &batch.records {
                let (ups, dels) = self.apply_single_record(record).await?;
                outcome.upserts += ups;
                outcome.deletes += dels;
                outcome.applied_events += 1;
            }
            return Ok(outcome);
        }

        // Unordered writes: group sequentially by (db, collection, document_id) to prevent
        // intra-batch races on the same document while executing distinct keys concurrently.
        let mut chains: HashMap<(String, String, String), Vec<&MappedRecord>> = HashMap::new();
        for record in &batch.records {
            let db = record
                .target_entity
                .namespace
                .as_deref()
                .filter(|s| !s.is_empty())
                .unwrap_or(&self.config.database)
                .to_string();
            let key = (
                db,
                record.target_entity.name.clone(),
                record.document_id.clone(),
            );
            chains.entry(key).or_default().push(record);
        }

        let mut iter = chains.into_values();
        let mut in_flight = FuturesUnordered::new();

        for _ in 0..DEFAULT_UNORDERED_CONCURRENCY {
            let Some(chain) = iter.next() else {
                break;
            };
            in_flight.push(self.apply_chain(chain));
        }

        while let Some(res) = in_flight.next().await {
            let (u, d, count) = res?;
            outcome.upserts += u;
            outcome.deletes += d;
            outcome.applied_events += count;

            if let Some(chain) = iter.next() {
                in_flight.push(self.apply_chain(chain));
            }
        }

        Ok(outcome)
    }
}

impl MongoTargetWriter {
    async fn apply_chain(&self, chain: Vec<&MappedRecord>) -> Result<(usize, usize, usize)> {
        let mut ups_sum = 0usize;
        let mut dels_sum = 0usize;
        let mut count = 0usize;
        for record in chain {
            let (u, d) = self.apply_single_record(record).await?;
            ups_sum += u;
            dels_sum += d;
            count += 1;
        }
        Ok((ups_sum, dels_sum, count))
    }
}

fn resolve_doc_id_bson(record: &MappedRecord) -> Bson {
    match &record.op {
        MappedChangeOp::Insert { after } | MappedChangeOp::Update { after, .. } => {
            if let Some(val) = after.get("_id") {
                return canonical_to_bson(val);
            }
        }
        MappedChangeOp::Delete { .. } => {}
    }
    if let Some(val) = record.key.fields.get("_id") {
        return canonical_to_bson(val);
    }
    Bson::String(record.document_id.clone())
}

fn flatten_for_mongo_set(prefix: &str, value: &CanonicalValue, set_doc: &mut Document) {
    match value {
        CanonicalValue::Document(nested) if !nested.is_empty() => {
            for (k, v) in nested {
                let path = format!("{prefix}.{k}");
                flatten_for_mongo_set(&path, v, set_doc);
            }
        }
        CanonicalValue::Document(_) => {
            set_doc.insert(prefix.to_string(), Bson::Document(Document::new()));
        }
        other => {
            set_doc.insert(prefix.to_string(), canonical_to_bson(other));
        }
    }
}

#[allow(dead_code)]
fn _check_map_types(_: &BTreeMap<String, CanonicalValue>) {}
