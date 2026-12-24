use std::collections::HashMap;

use async_trait::async_trait;
use couchbase::authenticator::PasswordAuthenticator;
use couchbase::bucket::Bucket;
use couchbase::cluster::Cluster;
use couchbase::error::{Error as CbError, ErrorKind as CbErrorKind};
use couchbase::options::cluster_options::{ClusterOptions, TlsOptions};
use couchbase::options::kv_options::{MutateInOptions, StoreSemantics};
use couchbase::subdoc::mutate_in_specs::{MutateInSpec, UpsertSpecOptions};
use futures::stream::{FuturesUnordered, StreamExt};
use native_tls::Certificate;
use replicator_core::{
    BatchApplyOutcome, CanonicalValue, CouchbaseTargetConfig, EngineKind, MappedBatch,
    MappedChangeOp, MappedRecord, ReplicatorError, Result, TableMappingConfig, TargetWriter,
};

const MAX_SUBDOC_OPS_PER_CALL: usize = 16;

/// Native Couchbase KV target batch writer using `couchbase = "1.1.2"` SDK.
///
/// Groups intra-key operations sequentially to preserve order and executes distinct keys
/// concurrently up to `CouchbaseTargetConfig::max_concurrency`.
pub struct CouchbaseTargetWriter {
    _cluster: Cluster,
    bucket: Bucket,
    config: CouchbaseTargetConfig,
}

impl CouchbaseTargetWriter {
    pub async fn connect(config: CouchbaseTargetConfig) -> Result<Self> {
        let auth = PasswordAuthenticator::new(&config.username, &config.password);
        let mut opts = ClusterOptions::new(auth.into());

        if config.tls.enabled {
            let mut tls_opts = TlsOptions::new();
            if config.tls.danger_accept_invalid_certs {
                tls_opts = tls_opts
                    .danger_accept_invalid_certs(true)
                    .danger_accept_invalid_hostnames(true);
            }
            if let Some(ca_path) = &config.tls.ca_cert_path {
                let pem = std::fs::read(ca_path).map_err(|e| {
                    ReplicatorError::config(format!(
                        "failed to read Couchbase target CA cert '{}': {e}",
                        ca_path.display()
                    ))
                })?;
                let cert = Certificate::from_pem(&pem).map_err(|e| {
                    ReplicatorError::config(format!("invalid PEM CA cert for Couchbase: {e}"))
                })?;
                tls_opts = tls_opts.add_ca_certificate(cert);
            }
            opts = opts.tls_options(tls_opts);
        }

        let cluster = Cluster::connect(&config.connection_string, opts)
            .await
            .map_err(|e| map_cb_error("cluster connect", e))?;
        let bucket = cluster.bucket(&config.bucket);
        bucket
            .wait_until_ready(None)
            .await
            .map_err(|e| map_cb_error("bucket wait_until_ready", e))?;

        Ok(Self {
            _cluster: cluster,
            bucket,
            config,
        })
    }

    fn resolve_scope_collection(&self, record: &MappedRecord) -> (String, String) {
        let scope = if let Some(s) = self
            .config
            .scope
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            s.to_string()
        } else if let Some(ns) = record
            .target_entity
            .namespace
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let bucket_prefix = format!("{}.", self.config.bucket);
            if let Some(rest) = ns.strip_prefix(&bucket_prefix) {
                if rest.is_empty() {
                    "_default".to_string()
                } else {
                    rest.to_string()
                }
            } else {
                ns.to_string()
            }
        } else {
            "_default".to_string()
        };

        let collection = if let Some(c) = self
            .config
            .collection
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            c.to_string()
        } else if !record.target_entity.name.trim().is_empty() {
            record.target_entity.name.clone()
        } else {
            "_default".to_string()
        };

        (scope, collection)
    }

    async fn apply_single_record(&self, record: &MappedRecord) -> Result<(usize, usize)> {
        let (scope_name, coll_name) = self.resolve_scope_collection(record);
        let coll = self.bucket.scope(&scope_name).collection(&coll_name);
        let doc_id = &record.document_id;

        match &record.op {
            MappedChangeOp::Insert { after } => {
                let json_val = CanonicalValue::Document(after.clone()).to_json_value();
                coll.upsert(doc_id, &json_val, None)
                    .await
                    .map_err(|e| map_cb_error("upsert (insert)", e))?;
                Ok((1, 0))
            }
            MappedChangeOp::Update {
                after,
                unset_fields,
                is_partial_diff,
                ..
            } => {
                if *is_partial_diff {
                    let (upsert_specs, remove_specs) =
                        build_partial_update_specs(after, unset_fields)?;

                    if !upsert_specs.is_empty() {
                        let upsert_opts =
                            MutateInOptions::new().store_semantics(StoreSemantics::Upsert);
                        for chunk in upsert_specs.chunks(MAX_SUBDOC_OPS_PER_CALL) {
                            coll.mutate_in(doc_id, chunk, Some(upsert_opts.clone()))
                                .await
                                .map_err(|e| map_cb_error("mutate_in (partial upsert)", e))?;
                        }
                    }

                    if !remove_specs.is_empty() {
                        for chunk in remove_specs.chunks(MAX_SUBDOC_OPS_PER_CALL) {
                            match coll.mutate_in(doc_id, chunk, None).await {
                                Ok(_) => {}
                                Err(err) if *err.kind() == CbErrorKind::DocumentNotFound => {
                                    // Document does not exist; nothing to unset.
                                    break;
                                }
                                Err(err) if *err.kind() == CbErrorKind::PathNotFound => {
                                    // One or more paths in the chunk were absent; fall back to
                                    // per-path removal so existing fields in the chunk still get removed.
                                    for spec in chunk {
                                        match coll
                                            .mutate_in(doc_id, std::slice::from_ref(spec), None)
                                            .await
                                        {
                                            Ok(_) => {}
                                            Err(e)
                                                if matches!(
                                                    e.kind(),
                                                    CbErrorKind::PathNotFound
                                                        | CbErrorKind::DocumentNotFound
                                                ) => {}
                                            Err(e) => {
                                                return Err(map_cb_error(
                                                    "mutate_in (partial remove field)",
                                                    e,
                                                ));
                                            }
                                        }
                                    }
                                }
                                Err(err) => {
                                    return Err(map_cb_error("mutate_in (partial remove)", err));
                                }
                            }
                        }
                    }
                } else {
                    let json_val = CanonicalValue::Document(after.clone()).to_json_value();
                    coll.upsert(doc_id, &json_val, None)
                        .await
                        .map_err(|e| map_cb_error("upsert (full update)", e))?;
                }
                Ok((1, 0))
            }
            MappedChangeOp::Delete { .. } => {
                match coll.remove(doc_id, None).await {
                    Ok(_) => {}
                    Err(err) if *err.kind() == CbErrorKind::DocumentNotFound => {
                        // Idempotent delete on replay
                    }
                    Err(err) => return Err(map_cb_error("remove (delete)", err)),
                }
                Ok((0, 1))
            }
        }
    }
}

#[async_trait]
impl TargetWriter for CouchbaseTargetWriter {
    fn engine(&self) -> EngineKind {
        EngineKind::Couchbase
    }

    async fn ensure_target_schema(&self, mapping: &TableMappingConfig) -> Result<()> {
        let scope = self
            .config
            .scope
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                mapping
                    .target_namespace
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .map(|ns| {
                        let prefix = format!("{}.", self.config.bucket);
                        ns.strip_prefix(&prefix).unwrap_or(ns)
                    })
            })
            .unwrap_or("_default");

        let collection = self
            .config
            .collection
            .as_deref()
            .filter(|c| !c.trim().is_empty())
            .unwrap_or(mapping.target_name.as_str());

        if collection == "*" || (scope == "_default" && collection == "_default") {
            return Ok(());
        }

        let mgr = self.bucket.collections();
        if scope != "_default" {
            match mgr.create_scope(scope, None).await {
                Ok(()) => {}
                Err(err) if *err.kind() == CbErrorKind::ScopeExists => {}
                Err(err) => return Err(map_cb_error("create_scope", err)),
            }
        }
        if collection != "_default" {
            match mgr.create_collection(scope, collection, None, None).await {
                Ok(()) => {}
                Err(err) if *err.kind() == CbErrorKind::CollectionExists => {}
                Err(err) => return Err(map_cb_error("create_collection", err)),
            }
        }
        Ok(())
    }

    async fn apply_batch(&self, batch: &MappedBatch) -> Result<BatchApplyOutcome> {
        let mut outcome = BatchApplyOutcome::default();
        if batch.records.is_empty() {
            return Ok(outcome);
        }

        let mut chains: HashMap<(String, String, String), Vec<&MappedRecord>> = HashMap::new();
        for record in &batch.records {
            let (scope, coll) = self.resolve_scope_collection(record);
            chains
                .entry((scope, coll, record.document_id.clone()))
                .or_default()
                .push(record);
        }

        let concurrency = self.config.max_concurrency.max(1);
        let mut iter = chains.into_values();
        let mut in_flight = FuturesUnordered::new();

        for _ in 0..concurrency {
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

impl CouchbaseTargetWriter {
    async fn apply_chain(&self, chain: Vec<&MappedRecord>) -> Result<(usize, usize, usize)> {
        let mut ups = 0usize;
        let mut dels = 0usize;
        let mut count = 0usize;
        for rec in chain {
            let (u, d) = self.apply_single_record(rec).await?;
            ups += u;
            dels += d;
            count += 1;
        }
        Ok((ups, dels, count))
    }
}

fn build_partial_update_specs(
    after: &std::collections::BTreeMap<String, CanonicalValue>,
    unset_fields: &[String],
) -> Result<(Vec<MutateInSpec>, Vec<MutateInSpec>)> {
    let mut upsert_specs = Vec::new();
    for (k, v) in after {
        collect_subdoc_upserts(k, v, &mut upsert_specs)?;
    }
    let mut remove_specs = Vec::new();
    for field in unset_fields {
        if !field.is_empty() {
            remove_specs.push(MutateInSpec::remove(field.clone(), None));
        }
    }
    Ok((upsert_specs, remove_specs))
}

fn collect_subdoc_upserts(
    prefix: &str,
    val: &CanonicalValue,
    specs: &mut Vec<MutateInSpec>,
) -> Result<()> {
    match val {
        CanonicalValue::Document(nested) if !nested.is_empty() => {
            for (k, v) in nested {
                let path = format!("{prefix}.{k}");
                collect_subdoc_upserts(&path, v, specs)?;
            }
            Ok(())
        }
        other => {
            let json_val = other.to_json_value();
            let spec = MutateInSpec::upsert(
                prefix,
                &json_val,
                Some(UpsertSpecOptions::new().create_path(true)),
            )
            .map_err(|e| map_cb_error("encode subdoc MutateInSpec", e))?;
            specs.push(spec);
            Ok(())
        }
    }
}

fn map_cb_error(context: &str, err: CbError) -> ReplicatorError {
    let is_transient = matches!(
        err.kind(),
        CbErrorKind::TemporaryFailure
            | CbErrorKind::ServerTimeout
            | CbErrorKind::DurabilityWriteInProgress
            | CbErrorKind::DurableWriteRecommitInProgress
            | CbErrorKind::DurabilityAmbiguous
            | CbErrorKind::RateLimitedFailure
            | CbErrorKind::RequestCanceled
            | CbErrorKind::DocumentLocked
            | CbErrorKind::OtherFailure(_)
    );
    if is_transient {
        ReplicatorError::transient(format!("couchbase {context}: {err}")).with_source(err)
    } else {
        ReplicatorError::fatal(format!("couchbase {context}: {err}")).with_source(err)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use couchbase::subdoc::mutate_in_specs::MutateInOpType;

    use super::*;

    #[test]
    fn partial_update_specs_separate_upserts_and_removes() {
        let mut after = BTreeMap::new();
        after.insert(
            "name".to_string(),
            CanonicalValue::String("Ada".to_string()),
        );
        after.insert(
            "profile".to_string(),
            CanonicalValue::Document(BTreeMap::from([(
                "city".to_string(),
                CanonicalValue::String("Ankara".to_string()),
            )])),
        );
        let unsets = vec![
            "legacy".to_string(),
            "profile.old_zip".to_string(),
            String::new(),
        ];

        let (upserts, removes) = build_partial_update_specs(&after, &unsets).unwrap();
        assert_eq!(upserts.len(), 2);
        assert!(upserts.iter().all(|s| s.op == MutateInOpType::Upsert));
        assert_eq!(upserts[0].path, "name");
        assert_eq!(upserts[1].path, "profile.city");

        assert_eq!(removes.len(), 2);
        assert!(removes.iter().all(|s| s.op == MutateInOpType::Remove));
        assert_eq!(removes[0].path, "legacy");
        assert_eq!(removes[1].path, "profile.old_zip");
    }
}
