use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{Datelike, NaiveDate, Timelike};
use tiberius::time::{Date, DateTime2, DateTimeOffset, Time};
use tiberius::{Client, ColumnData, Query};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio_util::compat::Compat;
use tracing::debug;

use replicator_core::{
    quote_mssql_ident, quote_qualified_ident, BatchApplyOutcome, CanonicalValue, EngineKind,
    EntityRef, MappedBatch, MssqlTargetConfig, ReplicatorError, Result, SqlDialect,
    TableMappingConfig, TargetWriter,
};

use super::source::{classify_tiberius_error, connect_tiberius};
use crate::delivery::{self, Receipt};
use crate::postgres::target::{coalesce_sql_ops, CoalescedOp};
use replicator_core::CheckpointStore;

/// MSSQL target batch writer using `tiberius`.
pub struct MssqlTargetWriter {
    config: MssqlTargetConfig,
    client: Arc<Mutex<Client<Compat<TcpStream>>>>,
}

impl MssqlTargetWriter {
    pub async fn connect(config: MssqlTargetConfig) -> Result<Self> {
        let client = connect_tiberius(
            &config.host,
            config.port,
            &config.database,
            &config.username,
            &config.password,
            config.trust_server_certificate,
            &config.tls,
        )
        .await?;

        Ok(Self {
            config,
            client: Arc::new(Mutex::new(client)),
        })
    }

    fn resolve_entity(&self, entity: &EntityRef) -> EntityRef {
        if entity.namespace.is_some() {
            entity.clone()
        } else {
            let schema = self
                .config
                .default_schema
                .clone()
                .unwrap_or_else(|| "dbo".to_string());
            EntityRef::new(Some(schema), entity.name.clone())
        }
    }
}

#[async_trait]
impl TargetWriter for MssqlTargetWriter {
    fn engine(&self) -> EngineKind {
        EngineKind::Mssql
    }

    async fn ensure_target_schema(&self, mapping: &TableMappingConfig) -> Result<()> {
        if mapping.target_name == "*" {
            return Ok(());
        }
        let schema = mapping
            .target_namespace
            .clone()
            .or_else(|| self.config.default_schema.clone())
            .unwrap_or_else(|| "dbo".to_string());
        let entity = EntityRef::new(Some(schema.clone()), mapping.target_name.clone());

        let pk_cols = if !mapping.key_columns.is_empty() {
            mapping.key_columns.clone()
        } else if let Some(doc_col) = &mapping.doc_id_column {
            vec![doc_col.clone()]
        } else {
            vec!["id".to_string()]
        };

        let mut col_defs = Vec::new();
        let mut seen = BTreeSet::new();

        for pk in &pk_cols {
            seen.insert(pk.to_ascii_lowercase());
            col_defs.push(format!("{} NVARCHAR(450) NOT NULL", quote_mssql_ident(pk)));
        }
        for col in &mapping.mapped_columns {
            if seen.insert(col.to_ascii_lowercase()) {
                col_defs.push(format!("{} NVARCHAR(MAX) NULL", quote_mssql_ident(col)));
            }
        }
        if let Some(overflow) = &mapping.overflow_json_column {
            if seen.insert(overflow.to_ascii_lowercase()) {
                col_defs.push(format!(
                    "{} NVARCHAR(MAX) NULL",
                    quote_mssql_ident(overflow)
                ));
            }
        }

        let pk_list = pk_cols
            .iter()
            .map(|c| quote_mssql_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let table_ident =
            quote_qualified_ident(SqlDialect::Mssql, entity.namespace.as_deref(), &entity.name);
        let obj_literal = format!("{}.{}", schema, entity.name);

        let mut client = self.client.lock().await;
        if !schema.eq_ignore_ascii_case("dbo") {
            let schema_escaped = schema.replace('\'', "''");
            let schema_q = quote_mssql_ident(&schema);
            let create_schema = format!(
                "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'{schema_escaped}') EXEC(N'CREATE SCHEMA {}');",
                schema_q.replace('\'', "''")
            );
            client
                .simple_query(&create_schema)
                .await
                .map_err(classify_tiberius_error)?
                .into_results()
                .await
                .map_err(classify_tiberius_error)?;
        }

        let ddl = format!(
            "IF OBJECT_ID(@P1, N'U') IS NULL CREATE TABLE {table_ident} ({}, PRIMARY KEY ({pk_list}));",
            col_defs.join(", ")
        );
        client
            .execute(&ddl, &[&obj_literal])
            .await
            .map_err(classify_tiberius_error)?;
        Ok(())
    }

    async fn claim_fence(&self, id: &str, owner: Arc<dyn CheckpointStore>) -> Result<()> {
        let (epoch, seq) = delivery::claim(owner.as_ref(), id).await?;
        let next = seq.checked_add(1).ok_or_else(delivery::conflict)?;
        let mut conn = self.client.lock().await;
        const CLAIM: &str = "MERGE dbo.defnex_delivery_receipts WITH (HOLDLOCK) AS dst
            USING (SELECT @P1 AS pipeline_id) AS src ON dst.pipeline_id=src.pipeline_id
            WHEN MATCHED AND dst.run_id<@P2 AND dst.batch_seq IN (@P3,@P4) THEN UPDATE SET run_id=@P2
            WHEN NOT MATCHED AND @P3=0 THEN INSERT (pipeline_id,run_id,batch_seq,digest)
            VALUES (@P1,@P2,0,N'initial');";
        let updated = conn
            .execute(CLAIM, &[&id, &epoch, &seq, &next])
            .await
            .map_err(classify_tiberius_error)?;
        if updated.total() != 1 {
            return Err(delivery::conflict());
        }
        owner.verify_ownership().await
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

impl MssqlTargetWriter {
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
        let max_params = self.config.max_params_per_stmt.clamp(1, 2099);

        type RowValues = BTreeMap<String, CanonicalValue>;
        type UpsertKey = (EntityRef, Vec<String>, Vec<String>);
        type DeleteKey = (EntityRef, Vec<String>);
        type PartialUpdate = (EntityRef, Vec<String>, RowValues, RowValues);
        let mut upsert_groups: BTreeMap<UpsertKey, Vec<RowValues>> = BTreeMap::new();
        let mut partial_updates: Vec<PartialUpdate> = Vec::new();
        let mut delete_groups: BTreeMap<DeleteKey, Vec<RowValues>> = BTreeMap::new();

        for item in coalesced {
            match item.op {
                CoalescedOp::FullUpsert(row) => {
                    let cols: Vec<String> = row.keys().cloned().collect();
                    upsert_groups
                        .entry((item.entity, item.pk_cols, cols))
                        .or_default()
                        .push(row);
                    upserts += 1;
                }
                CoalescedOp::PartialUpdate(after) => {
                    if !after.is_empty() {
                        partial_updates.push((item.entity, item.pk_cols, item.pk_map, after));
                        upserts += 1;
                    }
                }
                CoalescedOp::Delete => {
                    delete_groups
                        .entry((item.entity, item.pk_cols))
                        .or_default()
                        .push(item.pk_map);
                    deletes += 1;
                }
            }
        }

        let mut client = self.client.lock().await;
        client
            .simple_query("BEGIN TRANSACTION")
            .await
            .map_err(classify_tiberius_error)?
            .into_results()
            .await
            .map_err(classify_tiberius_error)?;

        let tx_res: Result<()> = async {
            if let Some(r) = &receipt {
                const LOCK: &str = "SELECT run_id,batch_seq,digest FROM dbo.defnex_delivery_receipts
                    WITH (UPDLOCK,HOLDLOCK) WHERE pipeline_id=@P1";
                let row = client.query(LOCK, &[&r.pipeline]).await.map_err(classify_tiberius_error)?
                    .into_row().await.map_err(classify_tiberius_error)?.ok_or_else(delivery::conflict)?;
                let run = row.try_get(0).map_err(|_| delivery::conflict())?.ok_or_else(delivery::conflict)?;
                let seq = row.try_get(1).map_err(|_| delivery::conflict())?.ok_or_else(delivery::conflict)?;
                let digest = row.try_get(2).map_err(|_| delivery::conflict())?.ok_or_else(delivery::conflict)?;
                if r.replay(run,seq,digest)? {
                    return r.owner.verify_ownership().await;
                }
                const SAVE: &str = "UPDATE dbo.defnex_delivery_receipts SET batch_seq=@P1,digest=@P2
                    WHERE pipeline_id=@P3 AND run_id=@P4";
                let updated = client.execute(SAVE, &[&r.seq,&r.digest,&r.pipeline,&r.run]).await.map_err(classify_tiberius_error)?;
                if updated.total()!=1 {return Err(delivery::conflict())}
            }
            // Deletes
            for ((entity, pk_cols), pk_rows) in delete_groups {
                if pk_rows.is_empty() || pk_cols.is_empty() {
                    continue;
                }
                let table_ident = quote_qualified_ident(
                    SqlDialect::Mssql,
                    entity.namespace.as_deref(),
                    &entity.name,
                );
                let cols_per_row = pk_cols.len();
                let chunk_size = (max_params / cols_per_row).max(1);

                for chunk in pk_rows.chunks(chunk_size) {
                    let mut bound: Vec<ColumnData<'static>> =
                        Vec::with_capacity(chunk.len() * cols_per_row);
                    let sql = if cols_per_row == 1 {
                        let pk_q = quote_mssql_ident(&pk_cols[0]);
                        let mut phs = Vec::with_capacity(chunk.len());
                        for row in chunk {
                            let val = row.get(&pk_cols[0]).cloned().unwrap_or(CanonicalValue::Null);
                            if val.is_null() {
                                phs.push("NULL".to_string());
                            } else {
                                bound.push(canonical_to_column_data(&val)?);
                                phs.push(format!("@P{}", bound.len()));
                            }
                        }
                        format!("DELETE FROM {table_ident} WHERE {pk_q} IN ({});", phs.join(", "))
                    } else {
                        let mut clauses = Vec::with_capacity(chunk.len());
                        for row in chunk {
                            let mut preds = Vec::with_capacity(cols_per_row);
                            for pk in &pk_cols {
                                let pk_q = quote_mssql_ident(pk);
                                let val = row.get(pk).cloned().unwrap_or(CanonicalValue::Null);
                                if val.is_null() {
                                    preds.push(format!("{pk_q} IS NULL"));
                                } else {
                                    bound.push(canonical_to_column_data(&val)?);
                                    preds.push(format!("{pk_q} = @P{}", bound.len()));
                                }
                            }
                            clauses.push(format!("({})", preds.join(" AND ")));
                        }
                        format!("DELETE FROM {table_ident} WHERE {};", clauses.join(" OR "))
                    };

                    let mut q = Query::new(sql);
                    for p in bound {
                        q.bind(p);
                    }
                    q.execute(&mut client)
                        .await
                        .map_err(classify_tiberius_error)?;
                }
            }

            // Full upserts via MERGE INTO ... WITH (HOLDLOCK) ...;
            for ((entity, pk_cols, cols), rows) in upsert_groups {
                if rows.is_empty() || cols.is_empty() || pk_cols.is_empty() {
                    continue;
                }
                let table_ident = quote_qualified_ident(
                    SqlDialect::Mssql,
                    entity.namespace.as_deref(),
                    &entity.name,
                );
                let cols_quoted = cols
                    .iter()
                    .map(|c| quote_mssql_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ");
                let source_cols_select = cols
                    .iter()
                    .map(|c| format!("S.{}", quote_mssql_ident(c)))
                    .collect::<Vec<_>>()
                    .join(", ");
                let on_clause = pk_cols
                    .iter()
                    .map(|pk| {
                        let q = quote_mssql_ident(pk);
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
                            let q = quote_mssql_ident(c);
                            format!("T.{q} = S.{q}")
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!(" WHEN MATCHED THEN UPDATE SET {sets}")
                };

                let chunk_size = (max_params / cols.len()).max(1);
                for chunk in rows.chunks(chunk_size) {
                    let mut bound: Vec<ColumnData<'static>> =
                        Vec::with_capacity(chunk.len() * cols.len());
                    let mut value_rows = Vec::with_capacity(chunk.len());

                    for row in chunk {
                        let mut phs = Vec::with_capacity(cols.len());
                        for col in &cols {
                            let val = row.get(col).cloned().unwrap_or(CanonicalValue::Null);
                            if val.is_null() {
                                phs.push("NULL".to_string());
                            } else {
                                bound.push(canonical_to_column_data(&val)?);
                                phs.push(format!("@P{}", bound.len()));
                            }
                        }
                        value_rows.push(format!("({})", phs.join(", ")));
                    }

                    let sql = format!(
                        "MERGE INTO {table_ident} WITH (HOLDLOCK) AS T \
                         USING (VALUES {}) AS S ({cols_quoted}) \
                         ON ({on_clause}){when_matched} \
                         WHEN NOT MATCHED THEN INSERT ({cols_quoted}) VALUES ({source_cols_select});",
                        value_rows.join(", ")
                    );

                    let mut q = Query::new(sql);
                    for p in bound {
                        q.bind(p);
                    }
                    q.execute(&mut client)
                        .await
                        .map_err(classify_tiberius_error)?;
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
                    SqlDialect::Mssql,
                    entity.namespace.as_deref(),
                    &entity.name,
                );
                let mut bound: Vec<ColumnData<'static>> =
                    Vec::with_capacity(non_pk_entries.len() + pk_cols.len());
                let mut sets = Vec::with_capacity(non_pk_entries.len());
                for (col, val) in non_pk_entries {
                    let q = quote_mssql_ident(col);
                    if val.is_null() {
                        sets.push(format!("{q} = NULL"));
                    } else {
                        bound.push(canonical_to_column_data(val)?);
                        sets.push(format!("{q} = @P{}", bound.len()));
                    }
                }
                let mut wheres = Vec::with_capacity(pk_cols.len());
                for pk in &pk_cols {
                    let q = quote_mssql_ident(pk);
                    let val = pk_map.get(pk).cloned().unwrap_or(CanonicalValue::Null);
                    if val.is_null() {
                        wheres.push(format!("{q} IS NULL"));
                    } else {
                        bound.push(canonical_to_column_data(&val)?);
                        wheres.push(format!("{q} = @P{}", bound.len()));
                    }
                }
                let sql = format!(
                    "UPDATE {table_ident} SET {} WHERE {};",
                    sets.join(", "),
                    wheres.join(" AND ")
                );
                let mut q = Query::new(sql);
                for p in bound {
                    q.bind(p);
                }
                q.execute(&mut client)
                    .await
                    .map_err(classify_tiberius_error)?;
            }

            if let Some(r)=&receipt {r.owner.verify_ownership().await?;}
            Ok(())
        }
        .await;

        match tx_res {
            Ok(()) => {
                client
                    .simple_query("COMMIT TRANSACTION")
                    .await
                    .map_err(classify_tiberius_error)?
                    .into_results()
                    .await
                    .map_err(classify_tiberius_error)?;
                debug!(
                    batch_seq = batch.batch_seq,
                    events = total_events,
                    upserts,
                    deletes,
                    "MSSQL target batch committed"
                );
                Ok(BatchApplyOutcome {
                    applied_events: total_events,
                    upserts,
                    deletes,
                })
            }
            Err(e) => {
                let _ = async {
                    if let Ok(stream) = client.simple_query("ROLLBACK TRANSACTION").await {
                        let _ = stream.into_results().await;
                    }
                }
                .await;
                Err(e)
            }
        }
    }
}

fn canonical_to_column_data(val: &CanonicalValue) -> Result<ColumnData<'static>> {
    match val {
        CanonicalValue::Null => Ok(ColumnData::String(None)),
        CanonicalValue::Bool(b) => Ok(ColumnData::Bit(Some(*b))),
        CanonicalValue::Int64(i) => Ok(ColumnData::I64(Some(*i))),
        CanonicalValue::UInt64(u) => {
            if let Ok(i) = i64::try_from(*u) {
                Ok(ColumnData::I64(Some(i)))
            } else {
                Ok(ColumnData::String(Some(u.to_string().into())))
            }
        }
        CanonicalValue::Float64(f) => Ok(ColumnData::F64(Some(*f))),
        CanonicalValue::Decimal(d) => Ok(ColumnData::String(Some(d.clone().into()))),
        CanonicalValue::String(s) => Ok(ColumnData::String(Some(s.clone().into()))),
        CanonicalValue::Bytes(b) => Ok(ColumnData::Binary(Some(b.clone().into()))),
        CanonicalValue::Date(d) => {
            if let Ok(nd) = NaiveDate::parse_from_str(d.trim(), "%Y-%m-%d") {
                let days = nd.num_days_from_ce() - 1;
                if days >= 0 {
                    return Ok(ColumnData::Date(Some(Date::new(days as u32))));
                }
            }
            Ok(ColumnData::String(Some(d.clone().into())))
        }
        CanonicalValue::TimestampMicros {
            micros_utc,
            tz_offset_secs,
        } => {
            let secs = micros_utc.div_euclid(1_000_000);
            let nanos = (micros_utc.rem_euclid(1_000_000) as u32) * 1_000;
            let Some(dt_utc) = chrono::DateTime::from_timestamp(secs, nanos) else {
                return Err(ReplicatorError::mapping(
                    "invalid timestamp micros for MSSQL",
                ));
            };
            let naive = dt_utc.naive_utc();
            let days = (naive.date().num_days_from_ce() - 1).max(0) as u32;
            let time_nanos = u64::from(naive.time().num_seconds_from_midnight()) * 1_000_000_000
                + u64::from(naive.time().nanosecond());
            let increments = time_nanos / 100; // scale 7 = 100ns units
            let dt2 = DateTime2::new(Date::new(days), Time::new(increments, 7));
            if let Some(offset_secs) = tz_offset_secs {
                let offset_mins = (*offset_secs / 60).clamp(-840, 840) as i16;
                Ok(ColumnData::DateTimeOffset(Some(DateTimeOffset::new(
                    dt2,
                    offset_mins,
                ))))
            } else {
                Ok(ColumnData::DateTime2(Some(dt2)))
            }
        }
        CanonicalValue::Array(_) | CanonicalValue::Document(_) => {
            let json = serde_json::to_string(&val.to_json_value())?;
            Ok(ColumnData::String(Some(json.into())))
        }
    }
}
