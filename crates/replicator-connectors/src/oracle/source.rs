use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use crate::transaction::Output;
use async_trait::async_trait;
use chrono::NaiveDateTime;
use oracle_rs::{Config as OracleConfig, Connection, TlsConfig as OracleTlsConfig, Value};
use tokio_util::sync::CancellationToken;
use tracing::{debug, trace};

use replicator_core::{
    CdcSourceReader, EngineKind, ErrorKind, OracleSourceConfig, ReplicatorError, Result,
    SchemaMapper, SourcePosition, SourceStream,
};

use super::logminer::{CsfReassembler, LogMinerRow, OracleLogMinerRowStream, XidTransactionBuffer};

mod snapshot;

type PrimaryKeys = Vec<(Option<String>, String, Vec<String>)>;

/// Oracle Redo / LogMiner CDC source reader (`V$LOGMNR_CONTENTS`).
pub struct OracleLogMinerSource {
    config: OracleSourceConfig,
    mapper: Arc<SchemaMapper>,
    injected_stream: Option<Box<dyn OracleLogMinerRowStream>>,
}

impl OracleLogMinerSource {
    pub fn from_live(config: OracleSourceConfig, mapper: Arc<SchemaMapper>) -> Self {
        Self {
            config,
            mapper,
            injected_stream: None,
        }
    }

    pub fn from_row_stream(
        config: OracleSourceConfig,
        stream: Box<dyn OracleLogMinerRowStream>,
        mapper: Arc<SchemaMapper>,
    ) -> Self {
        Self {
            config,
            mapper,
            injected_stream: Some(stream),
        }
    }
}

#[async_trait]
impl CdcSourceReader for OracleLogMinerSource {
    fn snapshot_identity(&self) -> Result<String> {
        let cfg = &self.config;
        Ok(serde_json::to_string(&(
            "oracle",
            &cfg.host,
            cfg.port,
            &cfg.service_name,
            &cfg.username,
            &cfg.schemas,
            &cfg.tables,
            &cfg.dictionary_mode,
            cfg.committed_data_only,
        ))?)
    }

    fn engine(&self) -> EngineKind {
        EngineKind::Oracle
    }

    async fn open_snapshot(
        &mut self,
        _mode: replicator_core::SnapshotMode,
        mappings: &[replicator_core::TableMappingConfig],
        capacity: usize,
        cancel: CancellationToken,
    ) -> Result<Option<(SourceStream, Option<SourcePosition>)>> {
        if self.injected_stream.is_some() {
            return Ok(None);
        }
        snapshot::open(&self.config, mappings, capacity, cancel)
            .await
            .map(Some)
    }

    async fn start(
        &mut self,
        resume_from: Option<SourcePosition>,
        channel_capacity: usize,
        cancel: CancellationToken,
    ) -> Result<SourceStream> {
        let (out, stream) = Output::rows(channel_capacity);
        self.open_stream(resume_from, cancel, out).await?;
        Ok(stream)
    }

    async fn start_transactions(
        &mut self,
        resume_from: Option<SourcePosition>,
        config: &replicator_core::EngineConfig,
        cancel: CancellationToken,
    ) -> Result<SourceStream<replicator_core::SourceTransaction>> {
        let (out, stream) = Output::commits(config.max_batch_bytes);
        self.open_stream(resume_from, cancel, out).await?;
        Ok(stream)
    }
}

impl OracleLogMinerSource {
    async fn open_stream(
        &mut self,
        resume_from: Option<SourcePosition>,
        cancel: CancellationToken,
        tx: Output,
    ) -> Result<()> {
        let _ = &self.mapper;
        if let Some(SourcePosition::OracleScn { rs_id, .. }) = &resume_from {
            if rs_id != &char::MAX.to_string() && tx.strict() != rs_id.starts_with("commit:") {
                return Err(ReplicatorError::checkpoint("Oracle row and transaction checkpoints are incompatible. Reconcile at a fresh snapshot"));
            }
        }
        let initial_scn = match &resume_from {
            Some(SourcePosition::OracleScn {
                commit_scn,
                min_active_scn,
                ..
            }) => {
                if *min_active_scn > 0 {
                    *min_active_scn
                } else {
                    *commit_scn
                }
            }
            Some(other) => {
                return Err(ReplicatorError::config(format!(
                    "OracleLogMinerSource expected OracleScn resume position, got {}",
                    other.engine()
                )));
            }
            None => self.config.start_scn.unwrap_or(0),
        };

        let live_source = self.injected_stream.is_none();
        let (mut stream, pk_metadata): (Box<dyn OracleLogMinerRowStream>, PrimaryKeys) =
            if let Some(injected) = self.injected_stream.take() {
                (injected, Vec::new())
            } else {
                let mut config = self.config.clone();
                // Committed-only mining hides open transactions from the restart floor.
                // The transaction buffer below still emits only committed operations.
                if resume_from.is_some() || tx.strict() {
                    config.committed_data_only = false;
                }
                let live = LiveOracleLogMinerStream::connect(config).await?;
                let pks = live.pk_metadata.clone();
                (Box::new(live), pks)
            };

        let poll_interval = Duration::from_millis(self.config.poll_interval_ms.max(10));
        let initial_cursor = resume_from;

        tokio::spawn(async move {
            let mut cursor = initial_cursor;
            let mut next_scn = initial_scn;
            let mut seq_in_stream = 0u64;
            let mut csf_reassembler = CsfReassembler::new();
            let mut tx_buffer = XidTransactionBuffer::new();
            for (owner, table, pks) in pk_metadata {
                tx_buffer.set_table_keys(owner, table, pks);
            }

            // Dedup state for safe re-polling from min_active_scn across poll boundaries
            let mut seen_open_ops: HashSet<(String, u64, String, u64)> = HashSet::new();
            let mut finished_xids: BTreeMap<u64, HashSet<String>> = BTreeMap::new();
            let mut finished_xid_lookup: HashSet<String> = HashSet::new();

            loop {
                if cancel.is_cancelled() {
                    debug!("OracleLogMinerSource cancelled");
                    break;
                }

                let rows_res = tokio::select! {
                    biased;
                    _ = tx.closed() => break,
                    _ = cancel.cancelled() => {
                        debug!("OracleLogMinerSource cancelled while polling");
                        break;
                    }
                    res = stream.next_rows(next_scn) => res,
                };

                match rows_res {
                    Ok(Some(rows)) => {
                        if rows.is_empty() {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                _ = tokio::time::sleep(poll_interval) => continue,
                            }
                        }

                        let mut max_seen_scn = next_scn;
                        let mut emitted_any = false;
                        csf_reassembler.begin_poll();

                        for raw_row in rows {
                            if raw_row.scn > max_seen_scn {
                                max_seen_scn = raw_row.scn;
                            }
                            let Some(row) = csf_reassembler.push(raw_row) else {
                                continue;
                            };

                            if tx.strict()
                                && (row.operation_code == 34
                                    || row.xid.is_empty()
                                    || row.rs_id.is_empty()
                                    || (matches!(row.operation_code, 1..=3)
                                        && row.sql_redo.is_none()))
                            {
                                tx.fail(ReplicatorError::protocol(
                                    "missing or incomplete Oracle redo",
                                ))
                                .await;
                                return;
                            }
                            if finished_xid_lookup.contains(&row.xid) {
                                continue;
                            }

                            match row.operation_code {
                                1..=3 => {
                                    let op_key =
                                        (row.xid.clone(), row.scn, row.rs_id.clone(), row.ssn);
                                    if !seen_open_ops.insert(op_key) {
                                        continue;
                                    }
                                    if let Err(e) = tx_buffer.process_row(
                                        row,
                                        cursor.as_ref(),
                                        &mut seq_in_stream,
                                    ) {
                                        tx.fail(e).await;
                                        return;
                                    }
                                }
                                7 | 36 => {
                                    let xid = row.xid.clone();
                                    let finish_scn =
                                        row.commit_scn.filter(|v| *v > 0).unwrap_or(row.scn);
                                    let events_res = if tx.strict() {
                                        tx_buffer.committed_rows(
                                            row,
                                            cursor.as_ref(),
                                            &mut seq_in_stream,
                                            live_source,
                                        )
                                    } else {
                                        tx_buffer.process_row(
                                            row,
                                            cursor.as_ref(),
                                            &mut seq_in_stream,
                                        )
                                    };
                                    seen_open_ops.retain(|(rxid, _, _, _)| rxid != &xid);
                                    finished_xids
                                        .entry(finish_scn)
                                        .or_default()
                                        .insert(xid.clone());
                                    finished_xid_lookup.insert(xid);

                                    match events_res {
                                        Ok(events) => {
                                            emitted_any |= !events.is_empty();
                                            if !tx.send(events, &mut cursor).await {
                                                return;
                                            }
                                        }
                                        Err(e) => {
                                            tx.fail(e).await;
                                            return;
                                        }
                                    }
                                }
                                _ => {}
                            }
                        }

                        next_scn = tx_buffer.min_active_scn(max_seen_scn.saturating_add(1));
                        if let Some(pending_csf_scn) = csf_reassembler.pending_scn() {
                            next_scn = next_scn.min(pending_csf_scn);
                        }

                        // Prune finished XIDs strictly older than next_scn so memory stays bounded
                        let old_scns: Vec<u64> =
                            finished_xids.range(..next_scn).map(|(&k, _)| k).collect();
                        for s in old_scns {
                            if let Some(xids) = finished_xids.remove(&s) {
                                for xid in xids {
                                    finished_xid_lookup.remove(&xid);
                                }
                            }
                        }

                        if !emitted_any {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                _ = tokio::time::sleep(poll_interval) => {}
                            }
                        }
                    }
                    Ok(None) => {
                        if tx.strict()
                            && (tx_buffer.active_tx_count() > 0
                                || csf_reassembler.pending_scn().is_some())
                        {
                            tx.fail(ReplicatorError::protocol(
                                "Oracle stream ended before COMMIT",
                            ))
                            .await;
                        }
                        trace!("OracleLogMinerSource stream reached EOF");
                        break;
                    }
                    Err(e) => {
                        tx.fail(e).await;
                        return;
                    }
                }
            }
        });

        Ok(())
    }
}

struct LiveOracleLogMinerStream {
    config: OracleSourceConfig,
    conn: Connection,
    pk_metadata: PrimaryKeys,
    resolved_initial_scn: Option<u64>,
}

impl LiveOracleLogMinerStream {
    async fn connect(config: OracleSourceConfig) -> Result<Self> {
        let conn = connect_oracle(
            &config.host,
            config.port,
            &config.service_name,
            &config.username,
            &config.password,
            &config.tls,
        )
        .await?;

        let pk_metadata = load_oracle_pk_metadata(&conn, &config.schemas, &config.tables).await?;
        let current_scn = if config.start_scn.is_none() {
            let res = conn
                .query("SELECT CURRENT_SCN FROM V$DATABASE", &[])
                .await
                .map_err(classify_oracle_error)?;
            res.first()
                .and_then(|r| {
                    r.get_i64(0)
                        .or_else(|| r.get_string(0)?.trim().parse().ok())
                })
                .map(|v| v.max(0) as u64)
        } else {
            config.start_scn
        };

        Ok(Self {
            config,
            conn,
            pk_metadata,
            resolved_initial_scn: current_scn,
        })
    }
}

#[async_trait]
impl OracleLogMinerRowStream for LiveOracleLogMinerStream {
    async fn next_rows(&mut self, start_scn: u64) -> Result<Option<Vec<LogMinerRow>>> {
        let effective_scn = if start_scn == 0 {
            self.resolved_initial_scn.unwrap_or(0)
        } else {
            start_scn
        };

        // Discover archived + active/current redo log files covering effective_scn
        let logs = query_all(
            &self.conn,
            "SELECT MIN(path), TO_CHAR(first_scn) FROM (
                SELECT NAME AS path, FIRST_CHANGE# AS first_scn, THREAD# AS tid, SEQUENCE# AS seq
                  FROM V$ARCHIVED_LOG WHERE STATUS='A' AND NAME IS NOT NULL AND NEXT_CHANGE# > :1
                    AND RESETLOGS_CHANGE# = (SELECT RESETLOGS_CHANGE# FROM V$DATABASE)
                UNION ALL
                SELECT lf.MEMBER, l.FIRST_CHANGE#, l.THREAD#, l.SEQUENCE#
                  FROM V$LOGFILE lf JOIN V$LOG l ON l.GROUP#=lf.GROUP#
                  WHERE l.STATUS <> 'UNUSED' AND l.NEXT_CHANGE# > :2
             ) GROUP BY tid, seq, first_scn ORDER BY first_scn",
            &[
                Value::Integer(effective_scn as i64),
                Value::Integer(effective_scn as i64),
            ],
        )
        .await?;
        let first = logs
            .first()
            .and_then(|row| row.get_string(1)?.trim().parse::<u64>().ok());
        if first.is_none_or(|scn| effective_scn != 0 && scn > effective_scn) {
            return Err(ReplicatorError::checkpoint(
                "Oracle redo history no longer covers the restart SCN",
            ));
        }
        let log_files = logs
            .rows
            .iter()
            .map(|row| {
                row.get_string(0)
                    .map(str::to_owned)
                    .ok_or_else(|| ReplicatorError::protocol("missing Oracle redo log path"))
            })
            .collect::<Result<Vec<_>>>()?;

        for (idx, path) in log_files.iter().enumerate() {
            let sql = if idx == 0 {
                "BEGIN DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :1, OPTIONS => DBMS_LOGMNR.NEW); END;"
            } else {
                "BEGIN DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :1, OPTIONS => DBMS_LOGMNR.ADDFILE); END;"
            };
            self.conn
                .execute(sql, &[Value::String(path.clone())])
                .await
                .map_err(classify_oracle_error)?;
        }

        let dict_opt = match self
            .config
            .dictionary_mode
            .trim()
            .to_ascii_uppercase()
            .as_str()
        {
            "DICT_FROM_REDO_LOGS" => "DBMS_LOGMNR.DICT_FROM_REDO_LOGS",
            _ => "DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG",
        };
        let committed_opt = if self.config.committed_data_only {
            " + DBMS_LOGMNR.COMMITTED_DATA_ONLY"
        } else {
            ""
        };
        let start_sql = format!(
            "BEGIN DBMS_LOGMNR.START_LOGMNR(STARTSCN => :1, OPTIONS => {dict_opt}{committed_opt}); END;"
        );
        self.conn
            .execute(&start_sql, &[Value::Integer(effective_scn as i64)])
            .await
            .map_err(classify_oracle_error)?;

        let mut where_parts = vec![
            "SCN >= :1".to_string(),
            "OPERATION_CODE IN (1, 2, 3, 7, 34, 36)".to_string(),
        ];
        let mut binds = vec![Value::Integer(effective_scn as i64)];

        if !self.config.schemas.is_empty() {
            let mut phs = Vec::new();
            for schema in &self.config.schemas {
                binds.push(Value::String(schema.to_ascii_uppercase()));
                phs.push(format!(":{}", binds.len()));
            }
            where_parts.push(format!(
                "(OPERATION_CODE IN (7, 34, 36) OR SEG_OWNER IN ({}))",
                phs.join(", ")
            ));
        }

        if !self.config.tables.is_empty() {
            let mut phs = Vec::new();
            for tbl in &self.config.tables {
                binds.push(Value::String(tbl.to_ascii_uppercase()));
                phs.push(format!(":{}", binds.len()));
            }
            where_parts.push(format!(
                "(OPERATION_CODE IN (7, 34, 36) OR TABLE_NAME IN ({}))",
                phs.join(", ")
            ));
        }

        let query_sql = format!(
            "SELECT SCN, COMMIT_SCN, TIMESTAMP, RAWTOHEX(XID) AS XID, OPERATION_CODE, OPERATION, \
             SEG_OWNER, TABLE_NAME, SQL_REDO, SQL_UNDO, CSF, RS_ID, SSN \
             FROM V$LOGMNR_CONTENTS WHERE {} ORDER BY SCN, RS_ID, SSN",
            where_parts.join(" AND ")
        );

        let query_res = query_all(&self.conn, &query_sql, &binds).await;

        // Always attempt END_LOGMNR before propagating query error
        let _ = self
            .conn
            .execute("BEGIN DBMS_LOGMNR.END_LOGMNR; END;", &[])
            .await;

        let res = query_res?;
        let mut out = Vec::with_capacity(res.rows.len());
        for row in &res.rows {
            let scn = row
                .get(0)
                .and_then(|n| n.as_i64().or_else(|| n.as_str()?.trim().parse().ok()))
                .unwrap_or(0)
                .max(0) as u64;
            let commit_scn = row
                .get(1)
                .and_then(|n| n.as_i64().or_else(|| n.as_str()?.trim().parse().ok()))
                .map(|v| v.max(0) as u64);
            let timestamp_micros = row.get(2).and_then(oracle_value_to_micros);
            let xid = row.get(3).and_then(Value::as_str).unwrap_or("").to_string();
            let operation_code = row
                .get(4)
                .and_then(|n| n.as_i64().or_else(|| n.as_str()?.trim().parse().ok()))
                .unwrap_or(0) as i32;
            if operation_code == 34 {
                return Err(ReplicatorError::checkpoint(
                    "Oracle LogMiner reports missing redo history",
                ));
            }
            let operation = row.get(5).and_then(Value::as_str).unwrap_or("").to_string();
            let seg_owner = row.get(6).and_then(Value::as_str).map(ToString::to_string);
            let table_name = row.get(7).and_then(Value::as_str).map(ToString::to_string);
            let sql_redo = row.get(8).and_then(Value::as_str).map(ToString::to_string);
            let sql_undo = row.get(9).and_then(Value::as_str).map(ToString::to_string);
            let csf = row
                .get(10)
                .and_then(|n| n.as_i64().or_else(|| n.as_str()?.trim().parse().ok()))
                .unwrap_or(0) as u8;
            let rs_id = row
                .get(11)
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let ssn = row
                .get(12)
                .and_then(|n| n.as_i64().or_else(|| n.as_str()?.trim().parse().ok()))
                .unwrap_or(0)
                .max(0) as u64;

            out.push(LogMinerRow {
                scn,
                commit_scn,
                timestamp_micros,
                xid,
                operation_code,
                operation,
                seg_owner,
                table_name,
                sql_redo,
                sql_undo,
                csf,
                rs_id,
                ssn,
            });
        }

        Ok(Some(out))
    }
}

// LogMiner must be drained before END_LOGMNR closes its cursor.
pub(crate) async fn query_all(
    conn: &Connection,
    sql: &str,
    binds: &[Value],
) -> Result<oracle_rs::QueryResult> {
    let mut result = conn
        .query(sql, binds)
        .await
        .map_err(classify_oracle_error)?;
    while result.has_more_rows {
        let page = conn
            .fetch_more(result.cursor_id, &result.columns, 256)
            .await
            .map_err(classify_oracle_error)?;
        if page.rows.is_empty() && page.has_more_rows {
            return Err(ReplicatorError::protocol("Oracle query stalled"));
        }
        result.has_more_rows = page.has_more_rows;
        result.rows.extend(page.rows);
    }
    Ok(result)
}

async fn load_oracle_pk_metadata(
    conn: &Connection,
    schemas: &[String],
    tables: &[String],
) -> Result<PrimaryKeys> {
    let mut where_parts = vec!["ac.CONSTRAINT_TYPE = 'P'".to_string()];
    let mut binds: Vec<Value> = Vec::new();
    if !schemas.is_empty() {
        let mut phs = Vec::new();
        for s in schemas {
            binds.push(Value::String(s.to_ascii_uppercase()));
            phs.push(format!(":{}", binds.len()));
        }
        where_parts.push(format!("ac.OWNER IN ({})", phs.join(", ")));
    }
    if !tables.is_empty() {
        let mut phs = Vec::new();
        for t in tables {
            binds.push(Value::String(t.to_ascii_uppercase()));
            phs.push(format!(":{}", binds.len()));
        }
        where_parts.push(format!("ac.TABLE_NAME IN ({})", phs.join(", ")));
    }

    let sql = format!(
        "SELECT ac.OWNER, ac.TABLE_NAME, acc.COLUMN_NAME \
         FROM ALL_CONSTRAINTS ac \
         INNER JOIN ALL_CONS_COLUMNS acc ON ac.OWNER = acc.OWNER AND ac.CONSTRAINT_NAME = acc.CONSTRAINT_NAME \
         WHERE {} ORDER BY ac.OWNER, ac.TABLE_NAME, acc.POSITION",
        where_parts.join(" AND ")
    );
    let res = match query_all(conn, &sql, &binds).await {
        Ok(r) => r,
        Err(_) => return Ok(Vec::new()),
    };

    let mut grouped: BTreeMap<(Option<String>, String), Vec<String>> = BTreeMap::new();
    for row in &res.rows {
        let owner = row.get_string(0).map(ToString::to_string);
        let table = row.get_string(1).unwrap_or("").to_string();
        let col = row.get_string(2).unwrap_or("").to_string();
        if !table.is_empty() && !col.is_empty() {
            grouped.entry((owner, table)).or_default().push(col);
        }
    }
    Ok(grouped
        .into_iter()
        .map(|((o, t), cols)| (o, t, cols))
        .collect())
}

fn oracle_value_to_micros(val: &Value) -> Option<i64> {
    match val {
        Value::Date(d) => {
            let date =
                chrono::NaiveDate::from_ymd_opt(d.year, u32::from(d.month), u32::from(d.day))?;
            let time = chrono::NaiveTime::from_hms_opt(
                u32::from(d.hour),
                u32::from(d.minute),
                u32::from(d.second),
            )?;
            Some(NaiveDateTime::new(date, time).and_utc().timestamp_micros())
        }
        Value::Timestamp(ts) => {
            let date =
                chrono::NaiveDate::from_ymd_opt(ts.year, u32::from(ts.month), u32::from(ts.day))?;
            let time = chrono::NaiveTime::from_hms_micro_opt(
                u32::from(ts.hour),
                u32::from(ts.minute),
                u32::from(ts.second),
                ts.microsecond,
            )?;
            Some(NaiveDateTime::new(date, time).and_utc().timestamp_micros())
        }
        _ => None,
    }
}

pub(crate) async fn connect_oracle(
    host: &str,
    port: u16,
    service_name: &str,
    username: &str,
    password: &str,
    tls: &replicator_core::TlsConfig,
) -> Result<Connection> {
    let mut cfg = OracleConfig::new(host, port, service_name, username, password);
    if tls.enabled {
        let mut tls_cfg = OracleTlsConfig::new();
        if tls.danger_accept_invalid_certs {
            tls_cfg = tls_cfg.danger_accept_invalid_certs();
        }
        if let Some(ca) = &tls.ca_cert_path {
            tls_cfg = tls_cfg.with_ca_cert(ca.to_string_lossy().into_owned());
        }
        if let (Some(cert), Some(key)) = (&tls.client_cert_path, &tls.client_key_path) {
            tls_cfg = tls_cfg.with_client_cert(
                cert.to_string_lossy().into_owned(),
                key.to_string_lossy().into_owned(),
            );
        }
        cfg = cfg.tls_config(tls_cfg);
    }
    Connection::connect_with_config(cfg)
        .await
        .map_err(classify_oracle_error)
}

pub(crate) fn classify_oracle_error(err: oracle_rs::Error) -> ReplicatorError {
    if err.is_connection_error() || err.is_recoverable() {
        return ReplicatorError::transient(format!("Oracle connection/transient error: {err}"))
            .with_source(err);
    }
    if let oracle_rs::Error::OracleError { code, .. } = &err {
        let kind = match *code {
            54 | 60 | 1013 | 3113 | 3114 | 12170 | 12514 | 12541 | 12545 => ErrorKind::Transient,
            _ => ErrorKind::Fatal,
        };
        return ReplicatorError::new(kind, format!("{err}")).with_source(err);
    }
    ReplicatorError::fatal(format!("Oracle error: {err}")).with_source(err)
}
