use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::config::{MaskingRuleConfig, MaskingStrategy, TableMappingConfig};
use crate::error::{ReplicatorError, Result};
use crate::model::{
    CanonicalValue, CdcEvent, ChangeOp, DataModel, EngineKind, EntityRef, RecordKey,
    ReplicationBatch, SourcePosition,
};

/// Replication direction across relational and document models.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MappingDirection {
    R2R,
    D2D,
    R2D,
    D2R,
}

impl MappingDirection {
    pub fn from_engines(source: EngineKind, target: EngineKind) -> Self {
        match (source.data_model(), target.data_model()) {
            (DataModel::Relational, DataModel::Relational) => MappingDirection::R2R,
            (DataModel::Document, DataModel::Document) => MappingDirection::D2D,
            (DataModel::Relational, DataModel::Document) => MappingDirection::R2D,
            (DataModel::Document, DataModel::Relational) => MappingDirection::D2R,
        }
    }
}

/// Mapped change operation delivered to a `TargetWriter`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MappedChangeOp {
    Insert {
        after: BTreeMap<String, CanonicalValue>,
    },
    Update {
        before: Option<BTreeMap<String, CanonicalValue>>,
        after: BTreeMap<String, CanonicalValue>,
        unset_fields: Vec<String>,
        is_partial_diff: bool,
    },
    Delete {
        before: Option<BTreeMap<String, CanonicalValue>>,
    },
}

/// A single mapped event ready for target batch execution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MappedRecord {
    pub direction: MappingDirection,
    pub target_entity: EntityRef,
    pub key: RecordKey,
    pub key_columns: Vec<String>,
    pub document_id: String,
    pub op: MappedChangeOp,
    pub position: SourcePosition,
    pub event_time_micros: Option<i64>,
}

/// Batch of mapped records ready for `TargetWriter::apply_batch`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MappedBatch {
    pub batch_seq: u64,
    pub records: Vec<MappedRecord>,
    pub high_watermark: SourcePosition,
    pub byte_size_estimate: usize,
}

/// Compiles entity mapping rules and transforms `CdcEvent`s across R2R, D2D, R2D, and D2R.
#[derive(Debug, Clone)]
pub struct SchemaMapper {
    source_engine: EngineKind,
    target_engine: EngineKind,
    direction: MappingDirection,
    exact_rules: BTreeMap<(Option<String>, String), TableMappingConfig>,
    wildcard_rules: Vec<TableMappingConfig>,
    default_passthrough: TableMappingConfig,
    has_explicit_rules: bool,
}

impl SchemaMapper {
    pub fn new(
        source_engine: EngineKind,
        target_engine: EngineKind,
        mappings: Vec<TableMappingConfig>,
    ) -> Self {
        let direction = MappingDirection::from_engines(source_engine, target_engine);
        let has_explicit_rules = !mappings.is_empty();
        let mut exact_rules = BTreeMap::new();
        let mut wildcard_rules = Vec::new();

        for rule in mappings {
            if rule.source_name == "*" {
                wildcard_rules.push(rule);
            } else {
                let ns = rule
                    .source_namespace
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string);
                exact_rules.insert((ns, rule.source_name.clone()), rule);
            }
        }

        let default_passthrough = TableMappingConfig {
            source_namespace: None,
            source_name: "*".to_string(),
            target_namespace: None,
            target_name: "*".to_string(),
            ..Default::default()
        };

        Self {
            source_engine,
            target_engine,
            direction,
            exact_rules,
            wildcard_rules,
            default_passthrough,
            has_explicit_rules,
        }
    }

    pub fn direction(&self) -> MappingDirection {
        self.direction
    }

    pub fn source_engine(&self) -> EngineKind {
        self.source_engine
    }

    pub fn target_engine(&self) -> EngineKind {
        self.target_engine
    }

    pub fn map_batch(&self, batch: &ReplicationBatch) -> Result<MappedBatch> {
        let mut records = Vec::with_capacity(batch.events.len());
        for event in &batch.events {
            records.push(self.map_event(event)?);
        }
        Ok(MappedBatch {
            batch_seq: batch.batch_seq,
            records,
            high_watermark: batch.high_watermark.clone(),
            byte_size_estimate: batch.byte_size_estimate,
        })
    }

    pub fn map_event(&self, event: &CdcEvent) -> Result<MappedRecord> {
        let rule = self.resolve_rule(&event.entity).ok_or_else(|| {
            ReplicatorError::mapping(format!(
                "no mapping rule found for source entity '{}'",
                event.entity
            ))
        })?;

        let target_entity = resolve_target_entity(&event.entity, rule);

        let mut mapped = match self.direction {
            MappingDirection::R2R => self.map_r2r(event, rule, target_entity)?,
            MappingDirection::D2D => self.map_d2d(event, rule, target_entity)?,
            MappingDirection::R2D => self.map_r2d(event, rule, target_entity)?,
            MappingDirection::D2R => self.map_d2r(event, rule, target_entity)?,
        };
        if !rule.masking_rules.is_empty() {
            apply_masking_to_record(&mut mapped, &rule.masking_rules);
        }
        Ok(mapped)
    }

    fn resolve_rule(&self, entity: &EntityRef) -> Option<&TableMappingConfig> {
        let ns_norm = entity
            .namespace
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);

        // 1. Exact (namespace, name)
        if let Some(rule) = self
            .exact_rules
            .get(&(ns_norm.clone(), entity.name.clone()))
        {
            return Some(rule);
        }
        // 2. Case-insensitive relational fallback for (namespace, name)
        if self.source_engine.data_model() == DataModel::Relational {
            for ((r_ns, r_name), rule) in &self.exact_rules {
                let ns_match = match (r_ns.as_deref(), ns_norm.as_deref()) {
                    (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
                    (None, None) => true,
                    _ => false,
                };
                if ns_match && r_name.eq_ignore_ascii_case(&entity.name) {
                    return Some(rule);
                }
            }
        }
        // 3. Name-only exact rule (source_namespace = None)
        if let Some(rule) = self.exact_rules.get(&(None, entity.name.clone())) {
            return Some(rule);
        }
        if self.source_engine.data_model() == DataModel::Relational {
            for ((r_ns, r_name), rule) in &self.exact_rules {
                if r_ns.is_none() && r_name.eq_ignore_ascii_case(&entity.name) {
                    return Some(rule);
                }
            }
        }
        // 4. Namespace wildcard then global wildcard
        if let Some(ns) = ns_norm.as_deref() {
            if let Some(rule) = self.wildcard_rules.iter().find(|r| {
                r.source_namespace
                    .as_deref()
                    .is_some_and(|rns| rns.eq_ignore_ascii_case(ns))
            }) {
                return Some(rule);
            }
        }
        if let Some(rule) = self
            .wildcard_rules
            .iter()
            .find(|r| r.source_namespace.is_none())
        {
            return Some(rule);
        }

        // 5. Default passthrough only if user provided zero explicit mappings
        if !self.has_explicit_rules {
            Some(&self.default_passthrough)
        } else {
            None
        }
    }

    fn map_r2r(
        &self,
        event: &CdcEvent,
        rule: &TableMappingConfig,
        target_entity: EntityRef,
    ) -> Result<MappedRecord> {
        let mut key_fields = BTreeMap::new();
        for (k, v) in &event.key.fields {
            let target_col = resolve_relational_target_col(rule, k, true);
            key_fields.insert(target_col, sanitize_relational_value(v.clone()));
        }

        let key_columns = if !rule.key_columns.is_empty() {
            rule.target_key_columns()
        } else {
            key_fields.keys().cloned().collect()
        };

        let map_row = |row: &BTreeMap<String, CanonicalValue>| -> BTreeMap<String, CanonicalValue> {
            let mut out = BTreeMap::new();
            for (col, val) in row {
                if let Some(target_col) = rule.relational_column(col, &key_columns) {
                    out.insert(target_col, sanitize_relational_value(val.clone()));
                }
            }
            out
        };

        let op = match &event.op {
            ChangeOp::Insert { after } => MappedChangeOp::Insert {
                after: map_row(after),
            },
            ChangeOp::Update {
                before,
                after,
                unset_fields,
                is_partial_diff,
            } => {
                let mut mapped_after = map_row(after);
                let mut mapped_unset = Vec::with_capacity(unset_fields.len());
                for field in unset_fields {
                    let Some(target_col) = rule.relational_column(field, &key_columns) else {
                        continue;
                    };
                    mapped_unset.push(target_col.clone());
                    if *is_partial_diff && !mapped_after.contains_key(&target_col) {
                        mapped_after.insert(target_col, CanonicalValue::Null);
                    }
                }
                MappedChangeOp::Update {
                    before: before.as_ref().map(map_row),
                    after: mapped_after,
                    unset_fields: mapped_unset,
                    is_partial_diff: *is_partial_diff,
                }
            }
            ChangeOp::Delete { before } => MappedChangeOp::Delete {
                before: before.as_ref().map(map_row),
            },
        };

        // Ensure key_fields has all configured key_columns (resolving from after/before if needed)
        for pk in &key_columns {
            if lookup_ci(&key_fields, pk).is_none() {
                let candidate = match &op {
                    MappedChangeOp::Insert { after } | MappedChangeOp::Update { after, .. } => {
                        lookup_ci(after, pk).cloned()
                    }
                    MappedChangeOp::Delete { before } => {
                        before.as_ref().and_then(|b| lookup_ci(b, pk).cloned())
                    }
                };
                if let Some(val) = candidate {
                    key_fields.insert(pk.clone(), val);
                }
            }
        }

        let key = RecordKey::new(key_fields, event.key.document_id.clone());
        let document_id = key.to_canonical_doc_id();

        Ok(MappedRecord {
            direction: MappingDirection::R2R,
            target_entity,
            key,
            key_columns,
            document_id,
            op,
            position: event.position.clone(),
            event_time_micros: event.event_time_micros,
        })
    }

    fn map_d2d(
        &self,
        event: &CdcEvent,
        rule: &TableMappingConfig,
        target_entity: EntityRef,
    ) -> Result<MappedRecord> {
        let doc_id = event.key.to_canonical_doc_id();
        let key = if event.key.document_id.is_some() {
            event.key.clone()
        } else {
            RecordKey::new(event.key.fields.clone(), Some(doc_id.clone()))
        };

        let map_doc = |doc: &BTreeMap<String, CanonicalValue>,
                       include_meta: bool|
         -> BTreeMap<String, CanonicalValue> {
            let mut out = BTreeMap::new();
            for (k, v) in doc {
                let target_k = resolve_column_rename(&rule.column_renames, k, false);
                out.insert(target_k, v.clone());
            }
            if let Some(id_field) = &rule.doc_id_field {
                out.entry(id_field.clone())
                    .or_insert_with(|| CanonicalValue::String(doc_id.clone()));
            } else if self.target_engine == EngineKind::MongoDb {
                out.entry("_id".to_string())
                    .or_insert_with(|| CanonicalValue::String(doc_id.clone()));
            }
            if include_meta && rule.embed_cdc_meta {
                out.insert("_cdc_meta".to_string(), build_cdc_meta(event));
            }
            out
        };

        let op = match &event.op {
            ChangeOp::Insert { after } => MappedChangeOp::Insert {
                after: map_doc(after, true),
            },
            ChangeOp::Update {
                before,
                after,
                unset_fields,
                is_partial_diff,
            } => {
                let mapped_after = map_doc(after, !*is_partial_diff);
                let mapped_unset = unset_fields
                    .iter()
                    .map(|f| resolve_column_rename(&rule.column_renames, f, false))
                    .collect();
                MappedChangeOp::Update {
                    before: before.as_ref().map(|b| map_doc(b, false)),
                    after: mapped_after,
                    unset_fields: mapped_unset,
                    is_partial_diff: *is_partial_diff,
                }
            }
            ChangeOp::Delete { before } => MappedChangeOp::Delete {
                before: before.as_ref().map(|b| map_doc(b, false)),
            },
        };

        Ok(MappedRecord {
            direction: MappingDirection::D2D,
            target_entity,
            key,
            key_columns: vec!["_id".to_string()],
            document_id: doc_id,
            op,
            position: event.position.clone(),
            event_time_micros: event.event_time_micros,
        })
    }

    fn map_r2d(
        &self,
        event: &CdcEvent,
        rule: &TableMappingConfig,
        target_entity: EntityRef,
    ) -> Result<MappedRecord> {
        let doc_id = event.key.to_canonical_doc_id();
        let unflatten_sep = rule
            .unflatten_separator
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(".");

        let build_doc = |row: &BTreeMap<String, CanonicalValue>,
                         include_key_and_meta: bool|
         -> BTreeMap<String, CanonicalValue> {
            let mut out = BTreeMap::new();
            for (col, val) in row {
                let mapped_name = resolve_column_rename(&rule.column_renames, col, true);
                if rule.unflatten_dot_paths {
                    insert_nested_path(&mut out, &mapped_name, unflatten_sep, val.clone());
                } else {
                    out.insert(mapped_name, val.clone());
                }
            }
            if include_key_and_meta {
                for (pk_col, pk_val) in &event.key.fields {
                    let mapped_pk = resolve_column_rename(&rule.column_renames, pk_col, true);
                    if rule.unflatten_dot_paths {
                        if !has_nested_path(&out, &mapped_pk, unflatten_sep) {
                            insert_nested_path(&mut out, &mapped_pk, unflatten_sep, pk_val.clone());
                        }
                    } else {
                        out.entry(mapped_pk).or_insert_with(|| pk_val.clone());
                    }
                }
                if let Some(id_field) = &rule.doc_id_field {
                    out.entry(id_field.clone())
                        .or_insert_with(|| CanonicalValue::String(doc_id.clone()));
                } else if self.target_engine == EngineKind::MongoDb {
                    out.entry("_id".to_string())
                        .or_insert_with(|| CanonicalValue::String(doc_id.clone()));
                }
                if rule.embed_cdc_meta {
                    out.insert("_cdc_meta".to_string(), build_cdc_meta(event));
                }
            }
            out
        };

        let op = match &event.op {
            ChangeOp::Insert { after } => MappedChangeOp::Insert {
                after: build_doc(after, true),
            },
            ChangeOp::Update {
                before,
                after,
                unset_fields,
                is_partial_diff,
            } => {
                let mapped_after = build_doc(after, !*is_partial_diff);
                let mapped_unset = unset_fields
                    .iter()
                    .map(|f| resolve_column_rename(&rule.column_renames, f, true))
                    .collect();
                MappedChangeOp::Update {
                    before: before.as_ref().map(|b| build_doc(b, false)),
                    after: mapped_after,
                    unset_fields: mapped_unset,
                    is_partial_diff: *is_partial_diff,
                }
            }
            ChangeOp::Delete { before } => MappedChangeOp::Delete {
                before: before.as_ref().map(|b| build_doc(b, false)),
            },
        };

        let key = RecordKey::new(event.key.fields.clone(), Some(doc_id.clone()));
        Ok(MappedRecord {
            direction: MappingDirection::R2D,
            target_entity,
            key,
            key_columns: vec!["_id".to_string()],
            document_id: doc_id,
            op,
            position: event.position.clone(),
            event_time_micros: event.event_time_micros,
        })
    }

    fn map_d2r(
        &self,
        event: &CdcEvent,
        rule: &TableMappingConfig,
        target_entity: EntityRef,
    ) -> Result<MappedRecord> {
        let doc_id = event.key.to_canonical_doc_id();
        let flatten_sep = rule
            .flatten_separator
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("_");
        let max_depth = rule.max_flatten_depth.unwrap_or(8);

        let pk_col = rule
            .doc_id_column
            .clone()
            .or_else(|| {
                if rule.key_columns.len() == 1 {
                    Some(rule.key_columns[0].clone())
                } else {
                    None
                }
            })
            .unwrap_or_else(|| "doc_id".to_string());

        let key_columns = if !rule.key_columns.is_empty() {
            rule.key_columns.clone()
        } else {
            vec![pk_col.clone()]
        };

        let mapped_whitelist: Option<BTreeSet<String>> = if rule.mapped_columns.is_empty() {
            None
        } else {
            Some(
                rule.mapped_columns
                    .iter()
                    .map(|s| s.to_ascii_lowercase())
                    .collect(),
            )
        };

        let flatten_doc = |doc: &BTreeMap<String, CanonicalValue>,
                           include_pk: bool|
         -> BTreeMap<String, CanonicalValue> {
            let mut flat = BTreeMap::new();
            let mut overflow = BTreeMap::new();

            flatten_map_into(
                doc,
                "",
                1,
                max_depth,
                flatten_sep,
                &mut flat,
                &mut overflow,
                rule.overflow_json_column.is_some(),
            );

            let mut out = BTreeMap::new();
            for (raw_col, val) in flat {
                let target_col = resolve_relational_target_col(rule, &raw_col, false);
                let is_pk = contains_ci(&key_columns, &target_col);
                let allowed = match &mapped_whitelist {
                    Some(wl) => is_pk || wl.contains(&target_col.to_ascii_lowercase()),
                    None => true,
                };
                if allowed {
                    out.insert(target_col, sanitize_relational_value(val));
                } else if rule.overflow_json_column.is_some() {
                    overflow.insert(target_col, val);
                } else if !rule.drop_unmapped_columns {
                    out.insert(target_col, sanitize_relational_value(val));
                }
            }

            if let Some(overflow_col) = &rule.overflow_json_column {
                if !overflow.is_empty() {
                    let json_val = CanonicalValue::Document(overflow).to_json_value();
                    out.insert(
                        overflow_col.clone(),
                        CanonicalValue::String(
                            serde_json::to_string(&json_val).unwrap_or_default(),
                        ),
                    );
                }
            }

            if include_pk && lookup_ci(&out, &pk_col).is_none() && key_columns.len() == 1 {
                out.insert(pk_col.clone(), CanonicalValue::String(doc_id.clone()));
            }
            out
        };

        let op = match &event.op {
            ChangeOp::Insert { after } => MappedChangeOp::Insert {
                after: flatten_doc(after, true),
            },
            ChangeOp::Update {
                before,
                after,
                unset_fields,
                is_partial_diff,
            } => {
                let mut mapped_after = flatten_doc(after, !*is_partial_diff);
                let mut mapped_unset = Vec::with_capacity(unset_fields.len());
                for field_path in unset_fields {
                    let flattened_path = field_path.replace('.', flatten_sep);
                    let target_col = resolve_relational_target_col(rule, &flattened_path, false);
                    let allowed = match &mapped_whitelist {
                        Some(wl) => {
                            contains_ci(&key_columns, &target_col)
                                || wl.contains(&target_col.to_ascii_lowercase())
                        }
                        None => true,
                    };
                    let keep = allowed
                        || (rule.overflow_json_column.is_none() && !rule.drop_unmapped_columns);
                    if keep {
                        mapped_unset.push(target_col.clone());
                        if *is_partial_diff && !mapped_after.contains_key(&target_col) {
                            mapped_after.insert(target_col, CanonicalValue::Null);
                        }
                    }
                }
                MappedChangeOp::Update {
                    before: before.as_ref().map(|b| flatten_doc(b, false)),
                    after: mapped_after,
                    unset_fields: mapped_unset,
                    is_partial_diff: *is_partial_diff,
                }
            }
            ChangeOp::Delete { before } => MappedChangeOp::Delete {
                before: before.as_ref().map(|b| flatten_doc(b, false)),
            },
        };

        // Build target RecordKey for relational WHERE / MERGE ON predicate.
        let mut target_key_fields = BTreeMap::new();
        if key_columns.len() == 1 && key_columns[0] == pk_col {
            target_key_fields.insert(pk_col.clone(), CanonicalValue::String(doc_id.clone()));
        } else {
            for kc in &key_columns {
                if let Some((_, val)) = event
                    .key
                    .fields
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(kc))
                {
                    target_key_fields.insert(kc.clone(), sanitize_relational_value(val.clone()));
                } else {
                    let from_op = match &op {
                        MappedChangeOp::Insert { after } | MappedChangeOp::Update { after, .. } => {
                            lookup_ci(after, kc).cloned()
                        }
                        MappedChangeOp::Delete { before } => {
                            before.as_ref().and_then(|b| lookup_ci(b, kc).cloned())
                        }
                    };
                    if let Some(val) = from_op {
                        target_key_fields.insert(kc.clone(), val);
                    } else if kc == &pk_col {
                        target_key_fields
                            .insert(kc.clone(), CanonicalValue::String(doc_id.clone()));
                    } else {
                        return Err(ReplicatorError::mapping(format!(
                            "unable to resolve D2R key column '{kc}' for document '{doc_id}'"
                        )));
                    }
                }
            }
        }

        Ok(MappedRecord {
            direction: MappingDirection::D2R,
            target_entity,
            key: RecordKey::new(target_key_fields, Some(doc_id.clone())),
            key_columns,
            document_id: doc_id,
            op,
            position: event.position.clone(),
            event_time_micros: event.event_time_micros,
        })
    }
}

fn resolve_target_entity(source: &EntityRef, rule: &TableMappingConfig) -> EntityRef {
    let target_name = if rule.target_name == "*" {
        source.name.clone()
    } else {
        rule.target_name.clone()
    };
    let target_ns = rule
        .target_namespace
        .clone()
        .or_else(|| source.namespace.clone());
    EntityRef::new(target_ns, target_name)
}

fn resolve_column_rename_opt(
    renames: &BTreeMap<String, String>,
    col: &str,
    case_insensitive: bool,
) -> Option<String> {
    if let Some(mapped) = renames.get(col) {
        return Some(mapped.clone());
    }
    if case_insensitive {
        if let Some((_, mapped)) = renames.iter().find(|(k, _)| k.eq_ignore_ascii_case(col)) {
            return Some(mapped.clone());
        }
    }
    None
}

fn resolve_column_rename(
    renames: &BTreeMap<String, String>,
    col: &str,
    case_insensitive: bool,
) -> String {
    resolve_column_rename_opt(renames, col, case_insensitive).unwrap_or_else(|| col.to_string())
}

impl TableMappingConfig {
    /// Use the same relational projection for change events and reconciliation.
    pub fn relational_column(&self, column: &str, target_keys: &[String]) -> Option<String> {
        let target = resolve_relational_target_col(self, column, true);
        if self.drop_unmapped_columns
            && !self.mapped_columns.is_empty()
            && !contains_ci(&self.mapped_columns, &target)
            && !contains_ci(target_keys, &target)
        {
            return None;
        }
        Some(target)
    }

    pub fn mask_relational_row(&self, row: &mut BTreeMap<String, CanonicalValue>) {
        apply_masking_to_map(row, &self.masking_rules);
    }

    /// Snapshots use source key names. Target DDL and upserts need their mapped names.
    pub fn target_key_columns(&self) -> Vec<String> {
        self.key_columns
            .iter()
            .map(|key| resolve_column_rename(&self.column_renames, key, true))
            .collect()
    }
}

fn resolve_relational_target_col(
    rule: &TableMappingConfig,
    col: &str,
    case_insensitive_rename: bool,
) -> String {
    if let Some(renamed) =
        resolve_column_rename_opt(&rule.column_renames, col, case_insensitive_rename)
    {
        return renamed;
    }
    if let Some(canonical_pk) = rule
        .key_columns
        .iter()
        .find(|k| k.eq_ignore_ascii_case(col))
    {
        return canonical_pk.clone();
    }
    if let Some(canonical_col) = rule
        .mapped_columns
        .iter()
        .find(|m| m.eq_ignore_ascii_case(col))
    {
        return canonical_col.clone();
    }
    col.to_string()
}

fn lookup_ci<'a>(
    map: &'a BTreeMap<String, CanonicalValue>,
    key: &str,
) -> Option<&'a CanonicalValue> {
    map.get(key).or_else(|| {
        map.iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v)
    })
}

fn contains_ci(list: &[String], target: &str) -> bool {
    list.iter().any(|item| item.eq_ignore_ascii_case(target))
}

fn sanitize_relational_value(val: CanonicalValue) -> CanonicalValue {
    match val {
        CanonicalValue::Array(_) | CanonicalValue::Document(_) => {
            let json = val.to_json_value();
            CanonicalValue::String(serde_json::to_string(&json).unwrap_or_default())
        }
        other => other,
    }
}

fn insert_nested_path(
    root: &mut BTreeMap<String, CanonicalValue>,
    path: &str,
    sep: &str,
    value: CanonicalValue,
) {
    let parts: Vec<&str> = path.split(sep).filter(|p| !p.is_empty()).collect();
    if parts.len() <= 1 {
        root.insert(path.to_string(), value);
        return;
    }

    let mut current = root;
    for part in &parts[..parts.len() - 1] {
        if !matches!(current.get(*part), Some(CanonicalValue::Document(_))) {
            current.insert(
                (*part).to_string(),
                CanonicalValue::Document(BTreeMap::new()),
            );
        }
        let Some(CanonicalValue::Document(inner)) = current.get_mut(*part) else {
            unreachable!();
        };
        current = inner;
    }
    current.insert(parts[parts.len() - 1].to_string(), value);
}

fn has_nested_path(root: &BTreeMap<String, CanonicalValue>, path: &str, sep: &str) -> bool {
    let parts: Vec<&str> = path.split(sep).filter(|p| !p.is_empty()).collect();
    if parts.len() <= 1 {
        return root.contains_key(path);
    }
    let mut current = root;
    for (idx, part) in parts.iter().enumerate() {
        let Some(val) = current.get(*part) else {
            return false;
        };
        if idx == parts.len() - 1 {
            return true;
        }
        match val {
            CanonicalValue::Document(inner) => current = inner,
            _ => return false,
        }
    }
    false
}

#[allow(clippy::too_many_arguments)]
fn flatten_map_into(
    map: &BTreeMap<String, CanonicalValue>,
    prefix: &str,
    depth: usize,
    max_depth: usize,
    sep: &str,
    flat: &mut BTreeMap<String, CanonicalValue>,
    overflow: &mut BTreeMap<String, CanonicalValue>,
    has_overflow_column: bool,
) {
    for (k, v) in map {
        let key = if prefix.is_empty() {
            k.clone()
        } else {
            format!("{prefix}{sep}{k}")
        };

        match v {
            CanonicalValue::Document(nested) => {
                if depth < max_depth {
                    flatten_map_into(
                        nested,
                        &key,
                        depth + 1,
                        max_depth,
                        sep,
                        flat,
                        overflow,
                        has_overflow_column,
                    );
                } else if has_overflow_column {
                    overflow.insert(key, v.clone());
                } else {
                    flat.insert(key, sanitize_relational_value(v.clone()));
                }
            }
            CanonicalValue::Array(_) => {
                if has_overflow_column {
                    overflow.insert(key, v.clone());
                } else {
                    flat.insert(key, sanitize_relational_value(v.clone()));
                }
            }
            other => {
                flat.insert(key, other.clone());
            }
        }
    }
}

fn build_cdc_meta(event: &CdcEvent) -> CanonicalValue {
    let mut meta = BTreeMap::new();
    meta.insert(
        "source_engine".to_string(),
        CanonicalValue::String(event.engine.as_str().to_string()),
    );
    meta.insert(
        "source_entity".to_string(),
        CanonicalValue::String(event.entity.qualified_name()),
    );
    meta.insert(
        "seq_in_stream".to_string(),
        CanonicalValue::UInt64(event.seq_in_stream),
    );
    if let Some(ts) = event.event_time_micros {
        meta.insert("event_time_micros".to_string(), CanonicalValue::Int64(ts));
    }
    CanonicalValue::Document(meta)
}

fn apply_masking_to_record(record: &mut MappedRecord, rules: &[MaskingRuleConfig]) {
    match &mut record.op {
        MappedChangeOp::Insert { after } => apply_masking_to_map(after, rules),
        MappedChangeOp::Update { before, after, .. } => {
            if let Some(b) = before.as_mut() {
                apply_masking_to_map(b, rules);
            }
            apply_masking_to_map(after, rules);
        }
        MappedChangeOp::Delete { before } => {
            if let Some(b) = before.as_mut() {
                apply_masking_to_map(b, rules);
            }
        }
    }
}

fn apply_masking_to_map(map: &mut BTreeMap<String, CanonicalValue>, rules: &[MaskingRuleConfig]) {
    for rule in rules {
        // A SQL column or flattened field may contain a literal dot.
        if rule.column.contains('.') {
            for (name, value) in map.iter_mut() {
                if name.eq_ignore_ascii_case(&rule.column) {
                    *value = mask_value(value, rule);
                }
            }
        }
        let segments: Vec<&str> = rule
            .column
            .split('.')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if !segments.is_empty() {
            mask_at_path(map, &segments, rule);
        }
    }
}

fn mask_at_path(
    map: &mut BTreeMap<String, CanonicalValue>,
    segments: &[&str],
    rule: &MaskingRuleConfig,
) {
    // A record can contain several keys differing only by case. Apply the
    // case-insensitive rule to every matching key, including nested documents.
    for (name, value) in map.iter_mut() {
        if name.eq_ignore_ascii_case(segments[0]) {
            if segments.len() == 1 {
                *value = mask_value(value, rule);
            } else if let CanonicalValue::Document(nested) = value {
                mask_at_path(nested, &segments[1..], rule);
            }
        }
    }
}

fn mask_value(val: &CanonicalValue, rule: &MaskingRuleConfig) -> CanonicalValue {
    if matches!(val, CanonicalValue::Null) {
        return CanonicalValue::Null;
    }

    match rule.strategy {
        MaskingStrategy::Null => CanonicalValue::Null,
        MaskingStrategy::Redact => CanonicalValue::String(
            rule.replacement
                .clone()
                .unwrap_or_else(|| "***REDACTED***".to_string()),
        ),
        MaskingStrategy::HashSha256 => {
            let raw = canonical_to_mask_str(val);
            let mut hasher = Sha256::new();
            if let Some(salt) = &rule.salt {
                hasher.update(salt.as_bytes());
            }
            hasher.update(raw.as_bytes());
            CanonicalValue::String(hex::encode(hasher.finalize()))
        }
        MaskingStrategy::Partial => {
            let raw = canonical_to_mask_str(val);
            let chars: Vec<char> = raw.chars().collect();
            let prefix = rule.keep_prefix.unwrap_or(2);
            let suffix = rule.keep_suffix.unwrap_or(2);
            let mask_ch = rule.mask_char.unwrap_or('*');
            if chars.len() <= prefix + suffix {
                return CanonicalValue::String(std::iter::repeat_n(mask_ch, chars.len()).collect());
            }
            let mut out = String::with_capacity(raw.len());
            for ch in &chars[..prefix] {
                out.push(*ch);
            }
            for _ in prefix..(chars.len() - suffix) {
                out.push(mask_ch);
            }
            for ch in &chars[(chars.len() - suffix)..] {
                out.push(*ch);
            }
            CanonicalValue::String(out)
        }
        MaskingStrategy::Email => {
            let raw = canonical_to_mask_str(val);
            if let Some((local, domain)) = raw.split_once('@') {
                let first = local.chars().next().unwrap_or('*');
                CanonicalValue::String(format!("{first}***@{domain}"))
            } else {
                let chars: Vec<char> = raw.chars().collect();
                if chars.len() <= 2 {
                    CanonicalValue::String("***".to_string())
                } else {
                    let first = chars[0];
                    let last = chars[chars.len() - 1];
                    CanonicalValue::String(format!("{first}***{last}"))
                }
            }
        }
    }
}

fn canonical_to_mask_str(val: &CanonicalValue) -> String {
    match val {
        CanonicalValue::Null => String::new(),
        CanonicalValue::Bool(b) => b.to_string(),
        CanonicalValue::Int64(i) => i.to_string(),
        CanonicalValue::UInt64(u) => u.to_string(),
        CanonicalValue::Float64(f) => f.to_string(),
        CanonicalValue::Decimal(s) | CanonicalValue::String(s) | CanonicalValue::Date(s) => {
            s.clone()
        }
        CanonicalValue::TimestampMicros { micros_utc, .. } => micros_utc.to_string(),
        CanonicalValue::Bytes(b) => hex::encode(b),
        CanonicalValue::Array(_) | CanonicalValue::Document(_) => format!("{val:?}"),
    }
}

#[cfg(test)]
mod masking_tests {
    use super::*;

    #[test]
    fn literal_dotted_column_is_masked() {
        let mut row = BTreeMap::from([(
            "user.email".to_owned(),
            CanonicalValue::String("a@b".to_owned()),
        )]);
        row.insert("USER.Email".into(), CanonicalValue::String("b@c".into()));
        row.insert(
            "user".into(),
            CanonicalValue::Document(BTreeMap::from([
                ("EMAIL".into(), CanonicalValue::String("d@e".into())),
                ("email".into(), CanonicalValue::String("e@f".into())),
            ])),
        );
        let rule = serde_json::from_str(r#"{"column":"user.email","strategy":"null"}"#).unwrap();
        apply_masking_to_map(&mut row, &[rule]);
        assert_eq!(row["user.email"], CanonicalValue::Null);
        assert_eq!(row["USER.Email"], CanonicalValue::Null);
        let CanonicalValue::Document(nested) = &row["user"] else {
            panic!()
        };
        assert!(nested.values().all(|v| *v == CanonicalValue::Null));
    }

    #[test]
    fn renamed_source_key_is_used_for_target_writes_and_masking_follows_rename() {
        let mapping = TableMappingConfig {
            source_name: "orders".into(),
            target_name: "orders".into(),
            key_columns: vec!["ID".into()],
            column_renames: BTreeMap::from([
                ("ID".into(), "order_id".into()),
                ("MAIL".into(), "contact".into()),
            ]),
            masking_rules: vec![
                serde_json::from_str(r#"{"column":"contact","strategy":"null"}"#).unwrap(),
            ],
            ..Default::default()
        };
        assert_eq!(mapping.target_key_columns(), ["order_id"]);
        let mapper = SchemaMapper::new(EngineKind::Oracle, EngineKind::Postgres, vec![mapping]);
        let ev = CdcEvent {
            seq_in_stream: 1,
            engine: EngineKind::Oracle,
            entity: EntityRef::new(Some("APP"), "ORDERS"),
            position: SourcePosition::OracleScn {
                commit_scn: 2,
                min_active_scn: 1,
                rs_id: "a".into(),
                ssn: 1,
            },
            key: RecordKey::from_fields(BTreeMap::from([("ID".into(), CanonicalValue::Int64(42))])),
            op: ChangeOp::Insert {
                after: BTreeMap::from([
                    ("ID".into(), CanonicalValue::Int64(42)),
                    ("MAIL".into(), CanonicalValue::String("test".into())),
                ]),
            },
            event_time_micros: None,
            approx_bytes: 0,
        };
        let record = mapper.map_event(&ev).unwrap();
        assert_eq!(record.key_columns, ["order_id"]);
        assert_eq!(record.key.fields["order_id"], CanonicalValue::Int64(42));
        let MappedChangeOp::Insert { after } = record.op else {
            panic!("expected insert")
        };
        assert_eq!(after["contact"], CanonicalValue::Null);
    }

    #[test]
    fn on_the_fly_masking_applies_all_strategies_and_nested_paths() {
        let mapping = TableMappingConfig {
            source_namespace: Some("public".to_string()),
            source_name: "customers".to_string(),
            target_namespace: Some("public".to_string()),
            target_name: "customers".to_string(),
            key_columns: vec!["id".to_string()],
            masking_rules: vec![
                MaskingRuleConfig {
                    column: "email".to_string(),
                    strategy: MaskingStrategy::Email,
                    replacement: None,
                    salt: None,
                    keep_prefix: None,
                    keep_suffix: None,
                    mask_char: None,
                },
                MaskingRuleConfig {
                    column: "phone".to_string(),
                    strategy: MaskingStrategy::Partial,
                    replacement: None,
                    salt: None,
                    keep_prefix: Some(2),
                    keep_suffix: Some(2),
                    mask_char: Some('*'),
                },
                MaskingRuleConfig {
                    column: "ssn".to_string(),
                    strategy: MaskingStrategy::HashSha256,
                    replacement: None,
                    salt: Some("s3cr3t".to_string()),
                    keep_prefix: None,
                    keep_suffix: None,
                    mask_char: None,
                },
                MaskingRuleConfig {
                    column: "secret_note".to_string(),
                    strategy: MaskingStrategy::Redact,
                    replacement: Some("[MASKED]".to_string()),
                    salt: None,
                    keep_prefix: None,
                    keep_suffix: None,
                    mask_char: None,
                },
                MaskingRuleConfig {
                    column: "dob".to_string(),
                    strategy: MaskingStrategy::Null,
                    replacement: None,
                    salt: None,
                    keep_prefix: None,
                    keep_suffix: None,
                    mask_char: None,
                },
            ],
            ..Default::default()
        };

        let mapper = SchemaMapper::new(EngineKind::Postgres, EngineKind::Oracle, vec![mapping]);
        let mut after = BTreeMap::new();
        after.insert("id".to_string(), CanonicalValue::Int64(10));
        after.insert(
            "email".to_string(),
            CanonicalValue::String("murat@example.com".to_string()),
        );
        after.insert(
            "phone".to_string(),
            CanonicalValue::String("5321234567".to_string()),
        );
        after.insert(
            "ssn".to_string(),
            CanonicalValue::String("12345678901".to_string()),
        );
        after.insert(
            "secret_note".to_string(),
            CanonicalValue::String("vip customer".to_string()),
        );
        after.insert(
            "dob".to_string(),
            CanonicalValue::Date("1990-01-01".to_string()),
        );

        let ev = CdcEvent {
            seq_in_stream: 1,
            engine: EngineKind::Postgres,
            position: SourcePosition::PostgresLsn {
                commit_lsn: 100,
                op_seq_in_tx: 0,
                slot: "slot".to_string(),
            },
            entity: EntityRef::new(Some("public"), "customers"),
            key: RecordKey::from_fields(BTreeMap::from([(
                "id".to_string(),
                CanonicalValue::Int64(10),
            )])),
            op: ChangeOp::Insert { after },
            event_time_micros: Some(0),
            approx_bytes: 128,
        };

        let mapped = mapper.map_event(&ev).unwrap();
        let MappedChangeOp::Insert { after } = mapped.op else {
            panic!("expected insert");
        };

        assert_eq!(after.get("id"), Some(&CanonicalValue::Int64(10)));
        assert_eq!(
            after.get("email"),
            Some(&CanonicalValue::String("m***@example.com".to_string()))
        );
        assert_eq!(
            after.get("phone"),
            Some(&CanonicalValue::String("53******67".to_string()))
        );
        assert_eq!(
            after.get("secret_note"),
            Some(&CanonicalValue::String("[MASKED]".to_string()))
        );
        assert_eq!(after.get("dob"), Some(&CanonicalValue::Null));
        match after.get("ssn") {
            Some(CanonicalValue::String(h)) => {
                assert_eq!(h.len(), 64);
                assert_ne!(h, "12345678901");
            }
            other => panic!("expected sha256 hex string, got {other:?}"),
        }
    }
}
