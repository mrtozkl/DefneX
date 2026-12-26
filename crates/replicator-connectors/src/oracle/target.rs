use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{Datelike, NaiveDate, Timelike};
use oracle_rs::{BatchBuilder, Connection, OracleType, Value};
use tokio::sync::Mutex;
use tracing::debug;

use replicator_core::{
    quote_oracle_ident, quote_qualified_ident, BatchApplyOutcome, CanonicalValue, EngineKind,
    EntityRef, MappedBatch, OracleTargetConfig, ReplicatorError, Result, SqlDialect,
    TableMappingConfig, TargetWriter,
};

use super::source::{classify_oracle_error, connect_oracle};
use crate::delivery::{self, Receipt};
use crate::postgres::target::{coalesce_sql_ops, CoalescedOp};
use replicator_core::CheckpointStore;

/// Oracle target batch writer using pure-Rust `oracle-rs`.
pub struct OracleTargetWriter {
    config: OracleTargetConfig,
    conn: Arc<Mutex<Connection>>,
}

impl OracleTargetWriter {
    pub async fn connect(config: OracleTargetConfig) -> Result<Self> {
        let conn = connect_oracle(
            &config.host,
            config.port,
            &config.service_name,
            &config.username,
            &config.password,
            &config.tls,
        )
        .await?;

        Ok(Self {
            config,
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    fn resolve_entity(&self, entity: &EntityRef) -> EntityRef {
        if entity.namespace.is_some() {
            entity.clone()
        } else {
            EntityRef::new(self.config.default_schema.clone(), entity.name.clone())
        }
    }
}

#[async_trait]
impl TargetWriter for OracleTargetWriter {
    fn engine(&self) -> EngineKind {
        EngineKind::Oracle
    }

    async fn ensure_target_schema(&self, mapping: &TableMappingConfig) -> Result<()> {
        if mapping.target_name == "*" {
            return Ok(());
        }
        let ns = mapping
            .target_namespace
            .clone()
            .or_else(|| self.config.default_schema.clone());
        let entity = EntityRef::new(ns, mapping.target_name.clone());

        let pk_cols = if !mapping.key_columns.is_empty() {
            mapping.key_columns.clone()
        } else if let Some(doc_col) = &mapping.doc_id_column {
            vec![doc_col.clone()]
        } else {
            vec!["ID".to_string()]
        };

        let mut col_defs = Vec::new();
        let mut seen = BTreeSet::new();

        for pk in &pk_cols {
            seen.insert(pk.to_ascii_lowercase());
            col_defs.push(format!("{} VARCHAR2(512) NOT NULL", quote_oracle_ident(pk)));
        }
        for col in &mapping.mapped_columns {
            if seen.insert(col.to_ascii_lowercase()) {
                col_defs.push(format!("{} VARCHAR2(4000)", quote_oracle_ident(col)));
            }
        }
        if let Some(overflow) = &mapping.overflow_json_column {
            if seen.insert(overflow.to_ascii_lowercase()) {
                col_defs.push(format!("{} CLOB", quote_oracle_ident(overflow)));
            }
        }

        let pk_list = pk_cols
            .iter()
            .map(|c| quote_oracle_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let table_ident = quote_qualified_ident(
            SqlDialect::Oracle,
            entity.namespace.as_deref(),
            &entity.name,
        );
        let create_sql = format!(
            "CREATE TABLE {table_ident} ({}, PRIMARY KEY ({pk_list}))",
            col_defs.join(", ")
        );
        let escaped_ddl = create_sql.replace('\'', "''");
        let plsql = format!(
            "DECLARE e EXCEPTION; PRAGMA EXCEPTION_INIT(e, -955); \
             BEGIN EXECUTE IMMEDIATE '{escaped_ddl}'; \
             EXCEPTION WHEN e THEN NULL; END;"
        );

        let conn = self.conn.lock().await;
        conn.execute(&plsql, &[])
            .await
            .map_err(classify_oracle_error)?;
        Ok(())
    }

    async fn claim_fence(&self, id: &str, owner: Arc<dyn CheckpointStore>) -> Result<()> {
        let (epoch, seq) = delivery::claim(owner.as_ref(), id).await?;
        let next = seq.checked_add(1).ok_or_else(delivery::conflict)?;
        let conn = self.conn.lock().await;
        let key = Value::String(id.to_owned());
        const CLAIM: &str = "MERGE INTO defnex_delivery_receipts d USING
            (SELECT :1 pipeline_id, :2 run_id, :3 batch_seq, :4 next_seq FROM dual) s
            ON (d.pipeline_id=s.pipeline_id)
            WHEN MATCHED THEN UPDATE SET d.run_id=s.run_id
              WHERE d.run_id<s.run_id AND d.batch_seq IN(s.batch_seq,s.next_seq)
            WHEN NOT MATCHED THEN INSERT(pipeline_id,run_id,batch_seq,digest)
              VALUES(s.pipeline_id,s.run_id,0,'initial') WHERE s.batch_seq=0";
        let result: Result<()> = async {
            conn.execute(
                CLAIM,
                &[
                    key.clone(),
                    Value::Integer(epoch),
                    Value::Integer(seq),
                    Value::Integer(next),
                ],
            )
            .await
            .map_err(classify_oracle_error)?;
            let (claimed, saved, _) = locked_receipt(&conn, &key).await?;
            if claimed != epoch || !delivery::compatible(saved, seq) {
                return Err(delivery::conflict());
            }
            owner.verify_ownership().await
        }
        .await;
        match result {
            Ok(()) => conn.commit().await.map_err(classify_oracle_error),
            Err(e) => {
                let _ = conn.rollback().await;
                Err(e)
            }
        }
    }

    async fn apply_batch(&self, batch: &MappedBatch) -> Result<BatchApplyOutcome> {
        self.write(batch, None).await
    }
    async fn apply_receipted(
        &self,
        batch: &MappedBatch,
        id: &str,
        owner: &dyn CheckpointStore,
    ) -> Result<BatchApplyOutcome> {
        self.write(batch, Some(Receipt::new(batch, id, owner)?))
            .await
    }
}

async fn locked_receipt(conn: &Connection, key: &Value) -> Result<(i64, i64, String)> {
    const LOCK: &str = "SELECT TO_CHAR(run_id),TO_CHAR(batch_seq),digest
        FROM defnex_delivery_receipts WHERE pipeline_id=:1 FOR UPDATE";
    let result = super::source::query_all(conn, LOCK, std::slice::from_ref(key)).await?;
    let row = result.rows.first().ok_or_else(delivery::conflict)?;
    let number = |idx| {
        row.get_string(idx)
            .and_then(|s| s.trim().parse::<i64>().ok())
            .ok_or_else(delivery::conflict)
    };
    Ok((
        number(0)?,
        number(1)?,
        row.get_string(2).ok_or_else(delivery::conflict)?.to_owned(),
    ))
}

impl OracleTargetWriter {
    async fn write(
        &self,
        batch: &MappedBatch,
        receipt: Option<Receipt<'_>>,
    ) -> Result<BatchApplyOutcome> {
        if batch.records.is_empty() {
            return Ok(BatchApplyOutcome::default());
        }

        let total_events = batch.records.len();
        let coalesced = coalesce_sql_ops(batch, |e| self.resolve_entity(e))?;

        let mut upserts = 0usize;
        let mut deletes = 0usize;

        // Group uniform-type statements for oracle-rs BatchBuilder (execute_batch)
        // Keyed by (entity, pk_cols, cols, per-column OracleType discriminant) so row 0
        // bind inference in oracle-rs always matches every row in the group!
        type RowValues = BTreeMap<String, CanonicalValue>;
        type UpsertKey = (EntityRef, Vec<String>, Vec<String>, Vec<u8>);
        type DeleteKey = (EntityRef, Vec<String>, Vec<u8>);
        type PartialUpdate = (EntityRef, Vec<String>, RowValues, RowValues);
        let mut upsert_groups: BTreeMap<UpsertKey, Vec<Vec<Value>>> = BTreeMap::new();
        let mut partial_updates: Vec<PartialUpdate> = Vec::new();
        let mut delete_groups: BTreeMap<DeleteKey, Vec<Vec<Value>>> = BTreeMap::new();

        for item in coalesced {
            match item.op {
                CoalescedOp::FullUpsert(row) => {
                    let cols: Vec<String> = row.keys().cloned().collect();
                    let mut values = Vec::with_capacity(cols.len());
                    let mut sig = Vec::with_capacity(cols.len());
                    for col in &cols {
                        let cv = row.get(col).unwrap_or(&CanonicalValue::Null);
                        let ov = canonical_to_oracle_value(cv)?;
                        sig.push(oracle_value_type_tag(&ov));
                        values.push(ov);
                    }
                    upsert_groups
                        .entry((item.entity, item.pk_cols, cols, sig))
                        .or_default()
                        .push(values);
                    upserts += 1;
                }
                CoalescedOp::PartialUpdate(after) => {
                    if !after.is_empty() {
                        partial_updates.push((item.entity, item.pk_cols, item.pk_map, after));
                        upserts += 1;
                    }
                }
                CoalescedOp::Delete => {
                    let mut values = Vec::with_capacity(item.pk_cols.len());
                    let mut sig = Vec::with_capacity(item.pk_cols.len());
                    for pk in &item.pk_cols {
                        let cv = item.pk_map.get(pk).unwrap_or(&CanonicalValue::Null);
                        let ov = canonical_to_oracle_value(cv)?;
                        sig.push(oracle_value_type_tag(&ov));
                        values.push(ov);
                    }
                    delete_groups
                        .entry((item.entity, item.pk_cols, sig))
                        .or_default()
                        .push(values);
                    deletes += 1;
                }
            }
        }

        let conn = self.conn.lock().await;
        let tx_res: Result<()> = async {
            if let Some(r) = &receipt {
                let key = Value::String(r.pipeline.to_owned());
                let (run, seq, digest) = locked_receipt(&conn, &key).await?;
                if r.replay(run, seq, &digest)? {
                    return r.owner.verify_ownership().await;
                }
                const SAVE: &str = "UPDATE defnex_delivery_receipts SET batch_seq=:1,digest=:2
                    WHERE pipeline_id=:3 AND run_id=:4";
                conn.execute(
                    SAVE,
                    &[
                        Value::Integer(r.seq),
                        Value::String(r.digest.clone()),
                        key,
                        Value::Integer(r.run),
                    ],
                )
                .await
                .map_err(classify_oracle_error)?;
            }
            // Deletes
            for ((entity, pk_cols, _sig), rows) in delete_groups {
                if rows.is_empty() || pk_cols.is_empty() {
                    continue;
                }
                let table_ident = quote_qualified_ident(
                    SqlDialect::Oracle,
                    entity.namespace.as_deref(),
                    &entity.name,
                );
                let where_clause = pk_cols
                    .iter()
                    .enumerate()
                    .map(|(i, pk)| format!("{} = :{}", quote_oracle_ident(pk), i + 1))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                let sql = format!("DELETE FROM {table_ident} WHERE {where_clause}");

                if rows.len() == 1 {
                    conn.execute(&sql, &rows[0])
                        .await
                        .map_err(classify_oracle_error)?;
                } else {
                    let batch_binds = BatchBuilder::new(sql).add_rows(rows).build();
                    conn.execute_batch(&batch_binds)
                        .await
                        .map_err(classify_oracle_error)?;
                }
            }

            // Full upserts via MERGE INTO ... USING (SELECT ... FROM DUAL)
            for ((entity, pk_cols, cols, _sig), rows) in upsert_groups {
                if rows.is_empty() || cols.is_empty() || pk_cols.is_empty() {
                    continue;
                }
                let table_ident = quote_qualified_ident(
                    SqlDialect::Oracle,
                    entity.namespace.as_deref(),
                    &entity.name,
                );
                let dual_select = cols
                    .iter()
                    .enumerate()
                    .map(|(i, c)| format!(":{} AS {}", i + 1, quote_oracle_ident(c)))
                    .collect::<Vec<_>>()
                    .join(", ");
                let on_clause = pk_cols
                    .iter()
                    .map(|pk| {
                        let q = quote_oracle_ident(pk);
                        format!("T.{q} = S.{q}")
                    })
                    .collect::<Vec<_>>()
                    .join(" AND ");

                let non_pk_cols: Vec<&String> = cols
                    .iter()
                    .filter(|c| !pk_cols.iter().any(|pk| pk.eq_ignore_ascii_case(c)))
                    .collect();

                let when_matched = if non_pk_cols.is_empty() {
                    String::new()
                } else {
                    let sets = non_pk_cols
                        .iter()
                        .map(|c| {
                            let q = quote_oracle_ident(c);
                            format!("T.{q} = S.{q}")
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!(" WHEN MATCHED THEN UPDATE SET {sets}")
                };

                let cols_quoted = cols
                    .iter()
                    .map(|c| quote_oracle_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ");
                let src_cols = cols
                    .iter()
                    .map(|c| format!("S.{}", quote_oracle_ident(c)))
                    .collect::<Vec<_>>()
                    .join(", ");

                let sql = format!(
                    "MERGE INTO {table_ident} T \
                     USING (SELECT {dual_select} FROM DUAL) S \
                     ON ({on_clause}){when_matched} \
                     WHEN NOT MATCHED THEN INSERT ({cols_quoted}) VALUES ({src_cols})"
                );

                if rows.len() == 1 {
                    conn.execute(&sql, &rows[0])
                        .await
                        .map_err(classify_oracle_error)?;
                } else {
                    let batch_binds = BatchBuilder::new(sql).add_rows(rows).build();
                    conn.execute_batch(&batch_binds)
                        .await
                        .map_err(classify_oracle_error)?;
                }
            }

            // Partial updates
            for (entity, pk_cols, pk_map, after) in partial_updates {
                let non_pk_entries: Vec<(&String, &CanonicalValue)> = after
                    .iter()
                    .filter(|(c, _)| !pk_cols.iter().any(|pk| pk.eq_ignore_ascii_case(c)))
                    .collect();
                if non_pk_entries.is_empty() || pk_cols.is_empty() {
                    continue;
                }
                let table_ident = quote_qualified_ident(
                    SqlDialect::Oracle,
                    entity.namespace.as_deref(),
                    &entity.name,
                );
                let mut params: Vec<Value> =
                    Vec::with_capacity(non_pk_entries.len() + pk_cols.len());
                let mut sets = Vec::with_capacity(non_pk_entries.len());
                for (col, val) in non_pk_entries {
                    params.push(canonical_to_oracle_value(val)?);
                    sets.push(format!("{} = :{}", quote_oracle_ident(col), params.len()));
                }
                let mut wheres = Vec::with_capacity(pk_cols.len());
                for pk in &pk_cols {
                    let val = pk_map.get(pk).unwrap_or(&CanonicalValue::Null);
                    params.push(canonical_to_oracle_value(val)?);
                    wheres.push(format!("{} = :{}", quote_oracle_ident(pk), params.len()));
                }
                let sql = format!(
                    "UPDATE {table_ident} SET {} WHERE {}",
                    sets.join(", "),
                    wheres.join(" AND ")
                );
                conn.execute(&sql, &params)
                    .await
                    .map_err(classify_oracle_error)?;
            }

            if let Some(r) = &receipt {
                r.owner.verify_ownership().await?;
            }
            Ok(())
        }
        .await;

        match tx_res {
            Ok(()) => {
                conn.commit().await.map_err(classify_oracle_error)?;
                debug!(
                    batch_seq = batch.batch_seq,
                    events = total_events,
                    upserts,
                    deletes,
                    "Oracle target batch committed"
                );
                Ok(BatchApplyOutcome {
                    applied_events: total_events,
                    upserts,
                    deletes,
                })
            }
            Err(e) => {
                let _ = conn.rollback().await;
                Err(e)
            }
        }
    }
}

fn oracle_value_type_tag(val: &Value) -> u8 {
    match val {
        Value::Null => 0,
        Value::Integer(_) => OracleType::Number as u8,
        Value::Float(_) => OracleType::BinaryDouble as u8,
        Value::Number(_) => OracleType::Number as u8,
        Value::String(_) => OracleType::Varchar as u8,
        Value::Bytes(_) => OracleType::Raw as u8,
        Value::Boolean(_) => OracleType::Boolean as u8,
        Value::Date(_) => OracleType::Date as u8,
        Value::Timestamp(_) => OracleType::Timestamp as u8,
        _ => OracleType::Varchar as u8,
    }
}

fn canonical_to_oracle_value(val: &CanonicalValue) -> Result<Value> {
    match val {
        CanonicalValue::Null => Ok(Value::Null),
        CanonicalValue::Bool(b) => Ok(Value::Integer(if *b { 1 } else { 0 })),
        CanonicalValue::Int64(i) => Ok(Value::Integer(*i)),
        CanonicalValue::UInt64(u) => {
            if let Ok(i) = i64::try_from(*u) {
                Ok(Value::Integer(i))
            } else {
                Ok(Value::Number(oracle_rs::types::OracleNumber::new(
                    u.to_string(),
                )))
            }
        }
        CanonicalValue::Float64(f) => Ok(Value::Float(*f)),
        CanonicalValue::Decimal(d) => Ok(Value::Number(oracle_rs::types::OracleNumber::new(
            d.clone(),
        ))),
        CanonicalValue::String(s) => Ok(Value::String(s.clone())),
        CanonicalValue::Bytes(b) => Ok(Value::Bytes(b.clone())),
        CanonicalValue::Date(d) => {
            if let Ok(nd) = NaiveDate::parse_from_str(d.trim(), "%Y-%m-%d") {
                return Ok(Value::Date(oracle_rs::types::OracleDate::date(
                    nd.year(),
                    nd.month() as u8,
                    nd.day() as u8,
                )));
            }
            Ok(Value::String(d.clone()))
        }
        CanonicalValue::TimestampMicros {
            micros_utc,
            tz_offset_secs,
        } => {
            let secs = micros_utc.div_euclid(1_000_000);
            let nanos = (micros_utc.rem_euclid(1_000_000) as u32) * 1_000;
            let Some(dt_utc) = chrono::DateTime::from_timestamp(secs, nanos) else {
                return Err(ReplicatorError::mapping(
                    "invalid timestamp micros for Oracle",
                ));
            };
            let naive = dt_utc.naive_utc();
            if let Some(off_secs) = tz_offset_secs {
                let hr = (*off_secs / 3600).clamp(-12, 14) as i8;
                let min = ((*off_secs % 3600) / 60).clamp(-59, 59) as i8;
                Ok(Value::Timestamp(
                    oracle_rs::types::OracleTimestamp::with_timezone(
                        naive.year(),
                        naive.month() as u8,
                        naive.day() as u8,
                        naive.hour() as u8,
                        naive.minute() as u8,
                        naive.second() as u8,
                        naive.nanosecond() / 1000,
                        hr,
                        min,
                    ),
                ))
            } else {
                Ok(Value::Timestamp(oracle_rs::types::OracleTimestamp::new(
                    naive.year(),
                    naive.month() as u8,
                    naive.day() as u8,
                    naive.hour() as u8,
                    naive.minute() as u8,
                    naive.second() as u8,
                    naive.nanosecond() / 1000,
                )))
            }
        }
        CanonicalValue::Array(_) | CanonicalValue::Document(_) => {
            let json = serde_json::to_string(&val.to_json_value())?;
            Ok(Value::String(json))
        }
    }
}
