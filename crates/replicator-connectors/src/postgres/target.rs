use std::collections::{BTreeMap, BTreeSet};
use std::error::Error as StdError;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use async_trait::async_trait;
use bytes::{BufMut, BytesMut};
use chrono::{NaiveDate, NaiveDateTime};
use postgres_protocol::types as pg_types;
use postgres_types::{to_sql_checked, Format, IsNull, ToSql, Type};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Mutex;
use tokio_postgres::tls::{ChannelBinding, MakeTlsConnect, TlsConnect, TlsStream};
use tokio_postgres::{Client, NoTls, Socket};
use tracing::{debug, warn};

use replicator_core::{
    quote_pg_ident, quote_qualified_ident, BatchApplyOutcome, CanonicalValue, EngineKind,
    EntityRef, ErrorKind, MappedBatch, MappedChangeOp, PostgresTargetConfig, RecordKey,
    ReplicatorError, Result, SqlDialect, TableMappingConfig, TargetWriter,
};

use super::protocol::PG_EPOCH_OFFSET_MICROS;
use super::source::build_native_tls_connector;

mod receipts;
mod snapshot;

/// PostgreSQL target batch writer using `tokio-postgres`.
pub struct PostgresTargetWriter {
    config: PostgresTargetConfig,
    client: Arc<Mutex<Client>>,
    fence: std::sync::OnceLock<WorkerFence>,
    passwords: Option<Arc<dyn super::PasswordProvider>>,
}

struct WorkerFence {
    pipeline: String,
    epoch: i64,
    owner: Arc<dyn replicator_core::CheckpointStore>,
}

impl PostgresTargetWriter {
    // Lock late so a transaction stuck on target DML cannot prevent takeover.
    // A successor either advances the epoch first, or waits for this commit.
    async fn check_fence(&self, tx: &tokio_postgres::Transaction<'_>) -> Result<()> {
        let Some(fence) = self.fence.get() else {
            return Ok(());
        };
        fence.owner.verify_ownership().await?;
        let current = tx.query_opt(
            "SELECT 1 FROM defnex_control.worker_epochs WHERE pipeline_id=$1 AND epoch=$2 FOR UPDATE",
            &[&fence.pipeline,&fence.epoch]
        ).await.map_err(|_|ReplicatorError::checkpoint("target fence unavailable"))?;
        if current.is_none() {
            return Err(ReplicatorError::checkpoint(
                "stale worker rejected by target fence",
            ));
        }
        Ok(())
    }

    pub async fn connect(config: PostgresTargetConfig) -> Result<Self> {
        let conn_str = config.effective_connection_string()?;

        let pg = conn_str.parse().map_err(classify_pg_error)?;
        let client = connect_pg(&pg, &config.tls).await?;
        Ok(Self {
            config,
            client: Arc::new(Mutex::new(client)),
            fence: std::sync::OnceLock::new(),
            passwords: None,
        })
    }

    pub fn with_password_provider(
        mut self,
        provider: Arc<dyn super::PasswordProvider>,
    ) -> Result<Self> {
        if self
            .config
            .connection_string
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
        {
            return Err(ReplicatorError::config(
                "password rotation requires separate PostgreSQL fields",
            ));
        }
        self.passwords = Some(provider);
        Ok(self)
    }

    async fn replacement(&self, password: &str) -> Result<Client> {
        let mut cfg = self.config.clone();
        cfg.password = Some(password.to_owned());
        let pg = cfg
            .effective_connection_string()?
            .parse()
            .map_err(classify_pg_error)?;
        let client = connect_pg(&pg, &cfg.tls).await?;
        client
            .query_one("SELECT 1", &[])
            .await
            .map_err(classify_pg_error)?;
        Ok(client)
    }

    fn resolve_entity(&self, entity: &EntityRef) -> EntityRef {
        if entity.namespace.is_some() {
            entity.clone()
        } else {
            EntityRef::new(self.config.default_schema.clone(), entity.name.clone())
        }
    }
}

/// Open and drive a PostgreSQL connection. Set the driver's SSL mode to
/// `Require` when TLS must be mandatory, in addition to enabling the adapter.
pub async fn connect_pg(
    pg: &tokio_postgres::Config,
    tls: &replicator_core::TlsConfig,
) -> Result<Client> {
    let client = if tls.enabled {
        let connector = build_native_tls_connector(tls)?;
        let make_tls = NativeMakeTlsConnect { connector };
        let (client, connection) = pg.connect(make_tls).await.map_err(classify_pg_error)?;
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                warn!("PostgreSQL connection task terminated: {e}");
            }
        });
        client
    } else {
        let (client, connection) = pg.connect(NoTls).await.map_err(classify_pg_error)?;
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                warn!("PostgreSQL connection task terminated: {e}");
            }
        });
        client
    };

    Ok(client)
}

#[async_trait]
impl TargetWriter for PostgresTargetWriter {
    async fn maintain_connection(&self) {
        let Some(provider) = &self.passwords else {
            return std::future::pending().await;
        };
        let mut current = self.config.password.clone();
        loop {
            let password = super::changed_password(provider.as_ref(), current.as_deref()).await;
            match tokio::time::timeout(super::REAUTH_TIMEOUT, self.replacement(&password)).await {
                Ok(Ok(next)) => {
                    // Use the same lock as schema changes and both write paths.
                    // The worker fence belongs to the writer, not to the socket.
                    let mut connection = self.client.lock().await;
                    if next.is_closed() {
                        provider.record(false);
                        continue;
                    }
                    *connection = next;
                    current = Some(password);
                    provider.record(true);
                }
                _ => provider.record(false),
            }
        }
    }

    fn engine(&self) -> EngineKind {
        EngineKind::Postgres
    }

    async fn claim_fence(
        &self,
        pipeline: &str,
        owner: Arc<dyn replicator_core::CheckpointStore>,
    ) -> Result<()> {
        let epoch = owner
            .fencing_token(pipeline)
            .filter(|&e| e > 0)
            .ok_or_else(|| {
                ReplicatorError::config("target fencing requires a live metadata run")
            })?;
        let mut client = self.client.lock().await;
        if self.fence.get().is_some() {
            return Err(ReplicatorError::config("writer is already bound to a run"));
        }
        owner.verify_ownership().await?;
        let tx = client.transaction().await.map_err(classify_pg_error)?;
        tx.batch_execute("SET LOCAL lock_timeout='10s'")
            .await
            .map_err(classify_pg_error)?;
        let claimed=tx.query_opt(
            "INSERT INTO defnex_control.worker_epochs AS w(pipeline_id,epoch) VALUES($1,$2)
             ON CONFLICT(pipeline_id) DO UPDATE SET epoch=excluded.epoch, claimed_at=clock_timestamp()
             WHERE w.epoch<excluded.epoch RETURNING epoch",
            &[&pipeline,&epoch]
        ).await.map_err(|_|ReplicatorError::checkpoint("cannot claim target fence, check worker_epochs and permissions"))?;
        if claimed.is_none() {
            return Err(ReplicatorError::checkpoint(
                "target fencing token is not newer",
            ));
        }
        owner.verify_ownership().await?;
        tx.commit().await.map_err(classify_pg_error)?;
        self.fence
            .set(WorkerFence {
                pipeline: pipeline.to_owned(),
                epoch,
                owner,
            })
            .map_err(|_| ReplicatorError::checkpoint("writer fence already set"))
    }

    async fn ensure_target_schema(&self, mapping: &TableMappingConfig) -> Result<()> {
        if mapping.target_name == "*" {
            return Ok(());
        }
        let ns = mapping
            .target_namespace
            .clone()
            .or_else(|| self.config.default_schema.clone());
        let entity = EntityRef::new(ns.clone(), mapping.target_name.clone());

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
            col_defs.push(format!("{} TEXT NOT NULL", quote_pg_ident(pk)));
        }

        for col in &mapping.mapped_columns {
            if seen.insert(col.to_ascii_lowercase()) {
                col_defs.push(format!("{} TEXT", quote_pg_ident(col)));
            }
        }

        if let Some(overflow) = &mapping.overflow_json_column {
            if seen.insert(overflow.to_ascii_lowercase()) {
                col_defs.push(format!("{} JSONB", quote_pg_ident(overflow)));
            }
        }

        let pk_list = pk_cols
            .iter()
            .map(|c| quote_pg_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let table_ident = quote_qualified_ident(
            SqlDialect::Postgres,
            entity.namespace.as_deref(),
            &entity.name,
        );

        let client = self.client.lock().await;
        if let Some(schema) = entity.namespace.as_deref().filter(|s| !s.is_empty()) {
            let create_schema = format!("CREATE SCHEMA IF NOT EXISTS {}", quote_pg_ident(schema));
            client
                .batch_execute(&create_schema)
                .await
                .map_err(classify_pg_error)?;
        }

        let ddl = format!(
            "CREATE TABLE IF NOT EXISTS {table_ident} ({}, PRIMARY KEY ({pk_list}))",
            col_defs.join(", ")
        );
        client
            .batch_execute(&ddl)
            .await
            .map_err(classify_pg_error)?;
        Ok(())
    }

    async fn ensure_columns(
        &self,
        entity: &EntityRef,
        columns: &[(String, CanonicalValue)],
    ) -> Result<()> {
        if columns.is_empty() {
            return Ok(());
        }
        let resolved = self.resolve_entity(entity);
        let table_ident = quote_qualified_ident(
            SqlDialect::Postgres,
            resolved.namespace.as_deref(),
            &resolved.name,
        );
        let client = self.client.lock().await;
        for (col, val) in columns {
            let pg_type = match val {
                CanonicalValue::Bool(_) => "BOOLEAN",
                CanonicalValue::Int64(_) | CanonicalValue::UInt64(_) => "BIGINT",
                CanonicalValue::Float64(_) => "DOUBLE PRECISION",
                CanonicalValue::Bytes(_) => "BYTEA",
                CanonicalValue::Array(_) | CanonicalValue::Document(_) => "JSONB",
                _ => "TEXT",
            };
            let sql = format!(
                "ALTER TABLE {table_ident} ADD COLUMN IF NOT EXISTS {} {pg_type}",
                quote_pg_ident(col)
            );
            client.batch_execute(&sql).await.map_err(|e| {
                ReplicatorError::fatal(format!(
                    "postgres schema evolution failed on {table_ident}.{col}: {e}"
                ))
            })?;
        }
        Ok(())
    }

    async fn copy_snapshot(
        &self,
        job: replicator_core::traits::SnapshotJob<'_>,
    ) -> Result<replicator_core::traits::SnapshotProgress> {
        snapshot::run(self, job).await
    }

    async fn finish_snapshot(
        &self,
        id: &str,
        boundary: &replicator_core::SourcePosition,
    ) -> Result<()> {
        self.client.lock().await.execute(
            "DELETE FROM defnex_control.snapshot_plans p WHERE pipeline_id=$1 AND boundary=$2
             AND NOT EXISTS (SELECT FROM defnex_control.snapshot_parts WHERE plan_id=p.plan_id AND payload IS NOT NULL)",
            &[&id,&serde_json::to_string(boundary)?]).await.map_err(classify_pg_error)?;
        Ok(())
    }

    async fn apply_batch(&self, batch: &MappedBatch) -> Result<BatchApplyOutcome> {
        if batch.records.is_empty() {
            return Ok(BatchApplyOutcome::default());
        }

        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(classify_pg_error)?;
        let outcome = self.apply_chunk(&tx, batch).await?;
        self.check_fence(&tx).await?;
        tx.commit().await.map_err(classify_pg_error)?;
        debug!(
            batch_seq = batch.batch_seq,
            events = outcome.applied_events,
            "PostgreSQL target batch committed"
        );
        Ok(outcome)
    }

    async fn apply_atomic(
        &self,
        write: replicator_core::AtomicWrite<'_>,
    ) -> Result<BatchApplyOutcome> {
        use replicator_core::SourcePosition::PostgresLsn;
        let PostgresLsn {
            commit_lsn,
            slot,
            op_seq_in_tx: last,
        } = write.position
        else {
            return Err(ReplicatorError::protocol(
                "expected PostgreSQL commit position",
            ));
        };
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(classify_pg_error)?;
        let mut receipt = match write.receipt_pipeline {
            Some(id) => Some(receipts::Receipt::lock(&tx, id, slot, *commit_lsn).await?),
            None => None,
        };
        if let Some(receipt) = &receipt {
            receipt.check_layout(&tx, write.signatures).await?;
        }
        let replay = receipt.as_ref().is_some_and(receipts::Receipt::is_replay);
        let mut total = BatchApplyOutcome::default();
        for chunk in write.chunks {
            if write.cancel.is_some_and(|c| c.is_cancelled()) {
                return Err(ReplicatorError::cancelled("transaction cancelled"));
            }
            let chunk = chunk?;
            for (i, record) in chunk.records.iter().enumerate() {
                if !matches!(&record.position, PostgresLsn{commit_lsn:lsn,slot:s,op_seq_in_tx:seq}
                    if lsn==commit_lsn && s==slot && *seq as usize==total.applied_events+i && seq<=last)
                {
                    return Err(ReplicatorError::protocol(
                        "mixed or incomplete transaction chunk",
                    ));
                }
            }
            if let Some(receipt) = &mut receipt {
                receipt.include(&chunk)?;
            }
            if replay {
                total.applied_events += chunk.records.len();
                continue;
            }
            let count = self.apply_chunk(&tx, &chunk).await?;
            total.applied_events += count.applied_events;
            total.upserts += count.upserts;
            total.deletes += count.deletes;
        }
        if total.applied_events != *last as usize + 1 {
            return Err(ReplicatorError::fatal("incomplete PostgreSQL transaction"));
        }
        if let Some(receipt) = receipt {
            receipt.finish(&tx).await?;
        }
        if self.fence.get().is_some() {
            self.check_fence(&tx).await?;
        } else {
            write.owner.verify_ownership().await?;
        }
        if write.cancel.is_some_and(|c| c.is_cancelled()) {
            return Err(ReplicatorError::cancelled(
                "transaction cancelled before commit",
            ));
        }
        tx.commit().await.map_err(classify_pg_error)?;
        Ok(total)
    }
}

impl PostgresTargetWriter {
    async fn apply_chunk(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        batch: &MappedBatch,
    ) -> Result<BatchApplyOutcome> {
        let total_events = batch.records.len();
        let coalesced = coalesce_sql_ops(batch, |e| self.resolve_entity(e))?;
        let mut upserts = 0usize;
        let mut deletes = 0usize;
        let max_params = self.config.max_params_per_stmt.max(1);

        // Group full upserts by (entity, pk_cols, column_list) to preserve batching while avoiding 21000
        type Row = BTreeMap<String, CanonicalValue>;
        type UpsertKey = (EntityRef, Vec<String>, Vec<String>);
        type DeleteKey = (EntityRef, Vec<String>);
        type PartialUpdate = (EntityRef, Vec<String>, Row, Row);
        let mut upsert_groups: BTreeMap<UpsertKey, Vec<Row>> = BTreeMap::new();
        let mut partial_updates: Vec<PartialUpdate> = Vec::new();
        let mut delete_groups: BTreeMap<DeleteKey, Vec<Row>> = BTreeMap::new();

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

        // Execute deletes first (or in group order; keys are distinct across groups after coalescing)
        for ((entity, pk_cols), pk_rows) in delete_groups {
            if pk_rows.is_empty() || pk_cols.is_empty() {
                continue;
            }
            let table_ident = quote_qualified_ident(
                SqlDialect::Postgres,
                entity.namespace.as_deref(),
                &entity.name,
            );
            let cols_per_row = pk_cols.len();
            let chunk_size = (max_params / cols_per_row).max(1);

            for chunk in pk_rows.chunks(chunk_size) {
                let mut params: Vec<PgParam> = Vec::with_capacity(chunk.len() * cols_per_row);
                let sql = if cols_per_row == 1 {
                    let pk_q = quote_pg_ident(&pk_cols[0]);
                    let mut placeholders = Vec::with_capacity(chunk.len());
                    for (i, row) in chunk.iter().enumerate() {
                        placeholders.push(format!("${}", i + 1));
                        let val = row
                            .get(&pk_cols[0])
                            .cloned()
                            .unwrap_or(CanonicalValue::Null);
                        params.push(PgParam(val));
                    }
                    format!(
                        "DELETE FROM {table_ident} WHERE {pk_q} IN ({})",
                        placeholders.join(", ")
                    )
                } else {
                    let mut clauses = Vec::with_capacity(chunk.len());
                    let mut idx = 1usize;
                    for row in chunk {
                        let mut preds = Vec::with_capacity(cols_per_row);
                        for pk in &pk_cols {
                            preds.push(format!("{} = ${idx}", quote_pg_ident(pk)));
                            let val = row.get(pk).cloned().unwrap_or(CanonicalValue::Null);
                            params.push(PgParam(val));
                            idx += 1;
                        }
                        clauses.push(format!("({})", preds.join(" AND ")));
                    }
                    format!("DELETE FROM {table_ident} WHERE {}", clauses.join(" OR "))
                };

                let refs: Vec<&(dyn ToSql + Sync)> =
                    params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
                tx.execute(&sql, &refs).await.map_err(classify_pg_error)?;
            }
        }

        // Execute full upserts
        for ((entity, pk_cols, cols), rows) in upsert_groups {
            if rows.is_empty() || cols.is_empty() {
                continue;
            }
            let table_ident = quote_qualified_ident(
                SqlDialect::Postgres,
                entity.namespace.as_deref(),
                &entity.name,
            );
            let cols_quoted = cols
                .iter()
                .map(|c| quote_pg_ident(c))
                .collect::<Vec<_>>()
                .join(", ");
            let pk_quoted = pk_cols
                .iter()
                .map(|c| quote_pg_ident(c))
                .collect::<Vec<_>>()
                .join(", ");

            let non_pk_cols: Vec<&String> = cols
                .iter()
                .filter(|c| !pk_cols.iter().any(|pk| pk.eq_ignore_ascii_case(c)))
                .collect();

            let conflict_clause = if non_pk_cols.is_empty() || pk_cols.is_empty() {
                if pk_cols.is_empty() {
                    String::new()
                } else {
                    format!(" ON CONFLICT ({pk_quoted}) DO NOTHING")
                }
            } else {
                let sets = non_pk_cols
                    .iter()
                    .map(|c| {
                        let q = quote_pg_ident(c);
                        format!("{q} = EXCLUDED.{q}")
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(" ON CONFLICT ({pk_quoted}) DO UPDATE SET {sets}")
            };

            let chunk_size = (max_params / cols.len()).max(1);
            for chunk in rows.chunks(chunk_size) {
                let mut params: Vec<PgParam> = Vec::with_capacity(chunk.len() * cols.len());
                let mut values_sql = Vec::with_capacity(chunk.len());
                let mut param_idx = 1usize;

                for row in chunk {
                    let mut row_phs = Vec::with_capacity(cols.len());
                    for col in &cols {
                        row_phs.push(format!("${param_idx}"));
                        let val = row.get(col).cloned().unwrap_or(CanonicalValue::Null);
                        params.push(PgParam(val));
                        param_idx += 1;
                    }
                    values_sql.push(format!("({})", row_phs.join(", ")));
                }

                let sql = format!(
                    "INSERT INTO {table_ident} ({cols_quoted}) VALUES {}{conflict_clause}",
                    values_sql.join(", ")
                );
                let refs: Vec<&(dyn ToSql + Sync)> =
                    params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
                tx.execute(&sql, &refs).await.map_err(classify_pg_error)?;
            }
        }

        // Execute partial updates
        for (entity, pk_cols, pk_map, after) in partial_updates {
            let non_pk_entries: Vec<(&String, &CanonicalValue)> = after
                .iter()
                .filter(|(c, _)| !pk_cols.iter().any(|pk| pk.eq_ignore_ascii_case(c)))
                .collect();
            if non_pk_entries.is_empty() || pk_cols.is_empty() {
                continue;
            }
            let table_ident = quote_qualified_ident(
                SqlDialect::Postgres,
                entity.namespace.as_deref(),
                &entity.name,
            );
            let mut params: Vec<PgParam> = Vec::with_capacity(non_pk_entries.len() + pk_cols.len());
            let mut set_clauses = Vec::with_capacity(non_pk_entries.len());
            let mut idx = 1usize;
            for (col, val) in non_pk_entries {
                set_clauses.push(format!("{} = ${idx}", quote_pg_ident(col)));
                params.push(PgParam(val.clone()));
                idx += 1;
            }
            let mut where_clauses = Vec::with_capacity(pk_cols.len());
            for pk in &pk_cols {
                where_clauses.push(format!("{} = ${idx}", quote_pg_ident(pk)));
                let val = pk_map.get(pk).cloned().unwrap_or(CanonicalValue::Null);
                params.push(PgParam(val));
                idx += 1;
            }
            let sql = format!(
                "UPDATE {table_ident} SET {} WHERE {}",
                set_clauses.join(", "),
                where_clauses.join(" AND ")
            );
            let refs: Vec<&(dyn ToSql + Sync)> =
                params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
            tx.execute(&sql, &refs).await.map_err(classify_pg_error)?;
        }

        Ok(BatchApplyOutcome {
            applied_events: total_events,
            upserts,
            deletes,
        })
    }
}

pub(crate) enum CoalescedOp {
    FullUpsert(BTreeMap<String, CanonicalValue>),
    PartialUpdate(BTreeMap<String, CanonicalValue>),
    Delete,
}

pub(crate) struct CoalescedRecord {
    pub entity: EntityRef,
    pub pk_cols: Vec<String>,
    pub pk_map: BTreeMap<String, CanonicalValue>,
    pub op: CoalescedOp,
}

pub(crate) fn coalesce_sql_ops(
    batch: &MappedBatch,
    resolve_entity: impl Fn(&EntityRef) -> EntityRef,
) -> Result<Vec<CoalescedRecord>> {
    let mut ordered_keys: Vec<(EntityRef, String)> = Vec::new();
    let mut map: BTreeMap<(EntityRef, String), CoalescedRecord> = BTreeMap::new();
    let mut unkeyed_counter = 0usize;

    for record in &batch.records {
        let entity = resolve_entity(&record.target_entity);
        let pk_cols = resolve_pk_columns(&record.key, &record.key_columns);
        let pk_map = record.key.to_pk_map(&pk_cols)?;
        let doc_key = record.key.to_canonical_doc_id();
        let coalesce_id = if doc_key.is_empty() && record.key.fields.is_empty() {
            unkeyed_counter += 1;
            format!("__unkeyed_{unkeyed_counter}")
        } else {
            doc_key
        };

        let map_key = (entity.clone(), coalesce_id);
        let ensure_pk_in_row = |row: &mut BTreeMap<String, CanonicalValue>| {
            for (pk_k, pk_v) in &pk_map {
                let exists = row.keys().any(|k| k.eq_ignore_ascii_case(pk_k));
                if !exists {
                    row.insert(pk_k.clone(), pk_v.clone());
                }
            }
        };

        match &record.op {
            MappedChangeOp::Insert { after } => {
                let mut row = after.clone();
                ensure_pk_in_row(&mut row);
                if !map.contains_key(&map_key) {
                    ordered_keys.push(map_key.clone());
                }
                map.insert(
                    map_key,
                    CoalescedRecord {
                        entity,
                        pk_cols,
                        pk_map,
                        op: CoalescedOp::FullUpsert(row),
                    },
                );
            }
            MappedChangeOp::Update {
                after,
                unset_fields,
                is_partial_diff,
                ..
            } => {
                if !*is_partial_diff {
                    let mut row = after.clone();
                    for f in unset_fields {
                        row.entry(f.clone()).or_insert(CanonicalValue::Null);
                    }
                    ensure_pk_in_row(&mut row);
                    if !map.contains_key(&map_key) {
                        ordered_keys.push(map_key.clone());
                    }
                    map.insert(
                        map_key,
                        CoalescedRecord {
                            entity,
                            pk_cols,
                            pk_map,
                            op: CoalescedOp::FullUpsert(row),
                        },
                    );
                } else {
                    match map.get_mut(&map_key) {
                        Some(existing) => match &mut existing.op {
                            CoalescedOp::FullUpsert(prev) | CoalescedOp::PartialUpdate(prev) => {
                                for (k, v) in after {
                                    prev.insert(k.clone(), v.clone());
                                }
                                for f in unset_fields {
                                    prev.insert(f.clone(), CanonicalValue::Null);
                                }
                            }
                            CoalescedOp::Delete => {
                                let mut row = after.clone();
                                for f in unset_fields {
                                    row.insert(f.clone(), CanonicalValue::Null);
                                }
                                existing.op = CoalescedOp::PartialUpdate(row);
                            }
                        },
                        None => {
                            let mut row = after.clone();
                            for f in unset_fields {
                                row.insert(f.clone(), CanonicalValue::Null);
                            }
                            ordered_keys.push(map_key.clone());
                            map.insert(
                                map_key,
                                CoalescedRecord {
                                    entity,
                                    pk_cols,
                                    pk_map,
                                    op: CoalescedOp::PartialUpdate(row),
                                },
                            );
                        }
                    }
                }
            }
            MappedChangeOp::Delete { .. } => {
                if !map.contains_key(&map_key) {
                    ordered_keys.push(map_key.clone());
                }
                map.insert(
                    map_key,
                    CoalescedRecord {
                        entity,
                        pk_cols,
                        pk_map,
                        op: CoalescedOp::Delete,
                    },
                );
            }
        }
    }

    let mut out = Vec::with_capacity(ordered_keys.len());
    for key in ordered_keys {
        if let Some(rec) = map.remove(&key) {
            out.push(rec);
        }
    }
    Ok(out)
}

fn resolve_pk_columns(key: &RecordKey, key_columns: &[String]) -> Vec<String> {
    if !key_columns.is_empty() {
        key_columns.to_vec()
    } else if !key.fields.is_empty() {
        key.fields.keys().cloned().collect()
    } else if key.document_id.is_some() {
        vec!["doc_id".to_string()]
    } else {
        Vec::new()
    }
}

#[derive(Debug, Clone)]
struct PgParam(CanonicalValue);

impl ToSql for PgParam {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn StdError + Sync + Send>> {
        if self.0.is_null() {
            return Ok(IsNull::Yes);
        }

        if !is_known_binary_type(ty) {
            let text = canonical_to_pg_text(&self.0);
            out.extend_from_slice(text.as_bytes());
            return Ok(IsNull::No);
        }

        match ty {
            &Type::BOOL => {
                let b = match &self.0 {
                    CanonicalValue::Bool(b) => *b,
                    CanonicalValue::Int64(i) => *i != 0,
                    CanonicalValue::UInt64(u) => *u != 0,
                    CanonicalValue::String(s) => matches!(
                        s.trim().to_ascii_lowercase().as_str(),
                        "t" | "true" | "1" | "yes"
                    ),
                    other => {
                        return Err(format!("cannot convert {other:?} to PG BOOL").into());
                    }
                };
                pg_types::bool_to_sql(b, out);
                Ok(IsNull::No)
            }
            &Type::INT2 => {
                let v = canonical_to_i64(&self.0)?;
                let v = i16::try_from(v)?;
                pg_types::int2_to_sql(v, out);
                Ok(IsNull::No)
            }
            &Type::INT4 => {
                let v = canonical_to_i64(&self.0)?;
                let v = i32::try_from(v)?;
                pg_types::int4_to_sql(v, out);
                Ok(IsNull::No)
            }
            &Type::INT8 => {
                let v = canonical_to_i64(&self.0)?;
                pg_types::int8_to_sql(v, out);
                Ok(IsNull::No)
            }
            &Type::OID => {
                let v = canonical_to_i64(&self.0)?;
                let v = u32::try_from(v)?;
                pg_types::oid_to_sql(v, out);
                Ok(IsNull::No)
            }
            &Type::FLOAT4 => {
                let v = canonical_to_f64(&self.0)? as f32;
                pg_types::float4_to_sql(v, out);
                Ok(IsNull::No)
            }
            &Type::FLOAT8 => {
                let v = canonical_to_f64(&self.0)?;
                pg_types::float8_to_sql(v, out);
                Ok(IsNull::No)
            }
            &Type::NUMERIC => {
                let s = self.0.to_scalar_string();
                encode_pg_numeric_binary(&s, out)?;
                Ok(IsNull::No)
            }
            &Type::BYTEA => match &self.0 {
                CanonicalValue::Bytes(b) => {
                    pg_types::bytea_to_sql(b, out);
                    Ok(IsNull::No)
                }
                other => {
                    let s = other.to_scalar_string();
                    pg_types::bytea_to_sql(s.as_bytes(), out);
                    Ok(IsNull::No)
                }
            },
            &Type::JSON => {
                let json_str = match &self.0 {
                    CanonicalValue::Array(_) | CanonicalValue::Document(_) => {
                        serde_json::to_string(&self.0.to_json_value())?
                    }
                    CanonicalValue::String(s) => s.clone(),
                    other => serde_json::to_string(&other.to_json_value())?,
                };
                out.extend_from_slice(json_str.as_bytes());
                Ok(IsNull::No)
            }
            &Type::JSONB => {
                let json_str = match &self.0 {
                    CanonicalValue::Array(_) | CanonicalValue::Document(_) => {
                        serde_json::to_string(&self.0.to_json_value())?
                    }
                    CanonicalValue::String(s) => s.clone(),
                    other => serde_json::to_string(&other.to_json_value())?,
                };
                out.put_u8(1);
                out.extend_from_slice(json_str.as_bytes());
                Ok(IsNull::No)
            }
            &Type::UUID => {
                let bytes = match &self.0 {
                    CanonicalValue::Bytes(b) if b.len() == 16 => b.clone(),
                    other => {
                        let s = other.to_scalar_string();
                        parse_uuid_bytes(s.trim())?
                    }
                };
                out.extend_from_slice(&bytes);
                Ok(IsNull::No)
            }
            &Type::DATE => {
                let pg_days = canonical_to_pg_date_days(&self.0)?;
                pg_types::date_to_sql(pg_days, out);
                Ok(IsNull::No)
            }
            &Type::TIMESTAMP | &Type::TIMESTAMPTZ => {
                let pg_micros = canonical_to_pg_timestamp_micros(&self.0)?;
                pg_types::timestamp_to_sql(pg_micros, out);
                Ok(IsNull::No)
            }
            _ => {
                let text = canonical_to_pg_text(&self.0);
                pg_types::text_to_sql(&text, out);
                Ok(IsNull::No)
            }
        }
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }

    fn encode_format(&self, ty: &Type) -> Format {
        if is_known_binary_type(ty) {
            Format::Binary
        } else {
            Format::Text
        }
    }

    to_sql_checked!();
}

fn is_known_binary_type(ty: &Type) -> bool {
    matches!(
        *ty,
        Type::BOOL
            | Type::INT2
            | Type::INT4
            | Type::INT8
            | Type::OID
            | Type::FLOAT4
            | Type::FLOAT8
            | Type::NUMERIC
            | Type::TEXT
            | Type::VARCHAR
            | Type::BPCHAR
            | Type::NAME
            | Type::BYTEA
            | Type::JSON
            | Type::JSONB
            | Type::UUID
            | Type::DATE
            | Type::TIMESTAMP
            | Type::TIMESTAMPTZ
    )
}

fn canonical_to_pg_text(val: &CanonicalValue) -> String {
    match val {
        CanonicalValue::Array(_) | CanonicalValue::Document(_) => {
            serde_json::to_string(&val.to_json_value()).unwrap_or_default()
        }
        CanonicalValue::TimestampMicros {
            micros_utc,
            tz_offset_secs,
        } => {
            let secs = micros_utc.div_euclid(1_000_000);
            let nanos = (micros_utc.rem_euclid(1_000_000) as u32) * 1_000;
            if let Some(dt) = chrono::DateTime::from_timestamp(secs, nanos) {
                if let Some(off) = tz_offset_secs.and_then(chrono::FixedOffset::east_opt) {
                    return dt.with_timezone(&off).to_rfc3339();
                }
                return dt.to_rfc3339();
            }
            val.to_scalar_string()
        }
        other => other.to_scalar_string(),
    }
}

fn canonical_to_i64(
    val: &CanonicalValue,
) -> std::result::Result<i64, Box<dyn StdError + Sync + Send>> {
    match val {
        CanonicalValue::Int64(v) => Ok(*v),
        CanonicalValue::UInt64(v) => Ok(i64::try_from(*v)?),
        CanonicalValue::Bool(b) => Ok(i64::from(*b)),
        CanonicalValue::Float64(f) => Ok(*f as i64),
        CanonicalValue::String(s) | CanonicalValue::Decimal(s) => Ok(s.trim().parse::<i64>()?),
        other => Err(format!("cannot convert {other:?} to integer").into()),
    }
}

fn canonical_to_f64(
    val: &CanonicalValue,
) -> std::result::Result<f64, Box<dyn StdError + Sync + Send>> {
    match val {
        CanonicalValue::Float64(f) => Ok(*f),
        CanonicalValue::Int64(i) => Ok(*i as f64),
        CanonicalValue::UInt64(u) => Ok(*u as f64),
        CanonicalValue::String(s) | CanonicalValue::Decimal(s) => Ok(s.trim().parse::<f64>()?),
        other => Err(format!("cannot convert {other:?} to float").into()),
    }
}

fn canonical_to_pg_date_days(
    val: &CanonicalValue,
) -> std::result::Result<i32, Box<dyn StdError + Sync + Send>> {
    let pg_epoch = NaiveDate::from_ymd_opt(2000, 1, 1).unwrap();
    match val {
        CanonicalValue::Date(s) | CanonicalValue::String(s) => {
            let date_part = s.trim().split(['T', ' ']).next().unwrap_or(s.trim());
            let d = NaiveDate::parse_from_str(date_part, "%Y-%m-%d")?;
            Ok((d - pg_epoch).num_days() as i32)
        }
        CanonicalValue::TimestampMicros { micros_utc, .. } => {
            let secs = micros_utc.div_euclid(1_000_000);
            let dt = chrono::DateTime::from_timestamp(secs, 0).ok_or("invalid timestamp")?;
            Ok((dt.date_naive() - pg_epoch).num_days() as i32)
        }
        other => Err(format!("cannot convert {other:?} to PG DATE").into()),
    }
}

fn canonical_to_pg_timestamp_micros(
    val: &CanonicalValue,
) -> std::result::Result<i64, Box<dyn StdError + Sync + Send>> {
    match val {
        CanonicalValue::TimestampMicros { micros_utc, .. } => {
            Ok(*micros_utc - PG_EPOCH_OFFSET_MICROS)
        }
        CanonicalValue::Date(s) | CanonicalValue::String(s) => {
            let trimmed = s.trim();
            if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
                return Ok(dt.timestamp_micros() - PG_EPOCH_OFFSET_MICROS);
            }
            for fmt in [
                "%Y-%m-%d %H:%M:%S%.f",
                "%Y-%m-%d %H:%M:%S",
                "%Y-%m-%dT%H:%M:%S%.f",
                "%Y-%m-%dT%H:%M:%S",
            ] {
                if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
                    return Ok(ndt.and_utc().timestamp_micros() - PG_EPOCH_OFFSET_MICROS);
                }
            }
            if let Ok(d) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
                let ndt = d.and_hms_opt(0, 0, 0).unwrap();
                return Ok(ndt.and_utc().timestamp_micros() - PG_EPOCH_OFFSET_MICROS);
            }
            Err(format!("cannot parse timestamp string '{trimmed}'").into())
        }
        other => Err(format!("cannot convert {other:?} to PG TIMESTAMP").into()),
    }
}

fn encode_pg_numeric_binary(
    raw: &str,
    out: &mut BytesMut,
) -> std::result::Result<(), Box<dyn StdError + Sync + Send>> {
    let s = raw.trim();
    let (neg, unsigned) = if let Some(rest) = s.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = s.strip_prefix('+') {
        (false, rest)
    } else {
        (false, s)
    };

    let (int_raw, frac_raw) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let int_clean = int_raw.trim_start_matches('0');
    let dscale = u16::try_from(frac_raw.len())?;

    let mut int_groups = Vec::new();
    if !int_clean.is_empty() {
        let pad = (4 - (int_clean.len() % 4)) % 4;
        let padded = format!("{}{int_clean}", "0".repeat(pad));
        for chunk in padded.as_bytes().as_chunks::<4>().0 {
            let g: u16 = std::str::from_utf8(chunk)?.parse()?;
            int_groups.push(g);
        }
    }

    let mut frac_groups = Vec::new();
    if !frac_raw.is_empty() {
        let pad = (4 - (frac_raw.len() % 4)) % 4;
        let padded = format!("{frac_raw}{}", "0".repeat(pad));
        for chunk in padded.as_bytes().as_chunks::<4>().0 {
            let g: u16 = std::str::from_utf8(chunk)?.parse()?;
            frac_groups.push(g);
        }
    }

    let int_group_count = int_groups.len() as i16;
    let mut digits = int_groups;
    digits.extend(frac_groups);

    // Strip leading zero groups and compute weight
    let mut leading_zeros = 0usize;
    while leading_zeros < digits.len() && digits[leading_zeros] == 0 {
        leading_zeros += 1;
    }

    if leading_zeros == digits.len() {
        out.put_u16(0); // ndigits
        out.put_i16(0); // weight
        out.put_u16(0); // sign positive
        out.put_u16(dscale);
        return Ok(());
    }

    digits.drain(0..leading_zeros);
    while digits.last() == Some(&0) {
        digits.pop();
    }

    let weight = int_group_count - 1 - (leading_zeros as i16);
    let sign: u16 = if neg { 0x4000 } else { 0x0000 };

    out.put_u16(u16::try_from(digits.len())?);
    out.put_i16(weight);
    out.put_u16(sign);
    out.put_u16(dscale);
    for d in digits {
        out.put_u16(d);
    }
    Ok(())
}

fn parse_uuid_bytes(s: &str) -> std::result::Result<Vec<u8>, Box<dyn StdError + Sync + Send>> {
    let hex: String = s.chars().filter(|&c| c != '-').collect();
    if hex.len() != 32 {
        return Err(format!("invalid UUID string '{s}'").into());
    }
    let mut out = Vec::with_capacity(16);
    for pair in hex.as_bytes().as_chunks::<2>().0 {
        let hi = (pair[0] as char)
            .to_digit(16)
            .ok_or_else(|| format!("invalid hex in UUID '{s}'"))?;
        let lo = (pair[1] as char)
            .to_digit(16)
            .ok_or_else(|| format!("invalid hex in UUID '{s}'"))?;
        out.push(((hi << 4) | lo) as u8);
    }
    Ok(out)
}

struct NativeMakeTlsConnect {
    connector: tokio_native_tls::TlsConnector,
}

impl MakeTlsConnect<Socket> for NativeMakeTlsConnect {
    type Stream = NativePgTlsStream;
    type TlsConnect = NativeTlsConnect;
    type Error = Box<dyn StdError + Sync + Send>;

    fn make_tls_connect(
        &mut self,
        domain: &str,
    ) -> std::result::Result<Self::TlsConnect, Self::Error> {
        Ok(NativeTlsConnect {
            connector: self.connector.clone(),
            domain: domain.to_string(),
        })
    }
}

struct NativeTlsConnect {
    connector: tokio_native_tls::TlsConnector,
    domain: String,
}

impl TlsConnect<Socket> for NativeTlsConnect {
    type Stream = NativePgTlsStream;
    type Error = Box<dyn StdError + Sync + Send>;
    type Future =
        Pin<Box<dyn Future<Output = std::result::Result<Self::Stream, Self::Error>> + Send>>;

    fn connect(self, stream: Socket) -> Self::Future {
        Box::pin(async move {
            let tls_stream = self.connector.connect(&self.domain, stream).await?;
            Ok(NativePgTlsStream(tls_stream))
        })
    }
}

struct NativePgTlsStream(tokio_native_tls::TlsStream<Socket>);

impl AsyncRead for NativePgTlsStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for NativePgTlsStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

impl TlsStream for NativePgTlsStream {
    fn channel_binding(&self) -> ChannelBinding {
        ChannelBinding::none()
    }
}

fn classify_pg_error(err: tokio_postgres::Error) -> ReplicatorError {
    if let Some(db_err) = err.as_db_error() {
        let code = db_err.code().code();
        let kind = match code {
            "40001" | "40P01" | "57P01" | "57P02" | "57P03" | "08000" | "08003" | "08006"
            | "53300" => ErrorKind::Transient,
            _ => ErrorKind::Fatal,
        };
        return ReplicatorError::new(kind, format!("PostgreSQL error ({code}): {db_err}"))
            .with_source(err);
    }
    if err.is_closed() {
        return ReplicatorError::transient(format!("PostgreSQL connection closed: {err}"))
            .with_source(err);
    }
    ReplicatorError::transient(format!("PostgreSQL I/O/protocol error: {err}")).with_source(err)
}
