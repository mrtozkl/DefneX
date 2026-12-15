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

    async fn apply_single_record(&self, record: &MappedRecord) -> Result<(usize, usize)> {
        let coll = self.resolve_target_collection(record);
        let id_bson = resolve_doc_id_bson(record);
        let filter = doc! { "_id": id_bson.clone() };

        match &record.op {
            MappedChangeOp::Insert { after } => {
                let mut doc = map_to_bson_doc(after);
                doc.insert("_id", id_bson);
                coll.replace_one(filter, doc)
                    .upsert(true)
                    .await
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
                        coll.update_one(filter, update_doc)
                            .upsert(true)
                            .await
                            .map_err(|e| map_mongo_error("update_one ($set/$unset)", e))?;
                    }
                } else {
                    let mut doc = map_to_bson_doc(after);
                    doc.insert("_id", id_bson);
                    coll.replace_one(filter, doc)
                        .upsert(true)
                        .await
                        .map_err(|e| map_mongo_error("replace_one (full update upsert)", e))?;
                }
                Ok((1, 0))
            }
            MappedChangeOp::Delete { .. } => {
                coll.delete_one(filter)
                    .await
                    .map_err(|e| map_mongo_error("delete_one", e))?;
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
            let key = (db, record.target_entity.name.clone(), record.document_id.clone());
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
