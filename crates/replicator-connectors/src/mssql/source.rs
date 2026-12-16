use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::TryStreamExt;
use tiberius::{AuthMethod, Client, ColumnData, Config as TiberiusConfig, EncryptionLevel};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};
use tokio_util::sync::CancellationToken;
use tracing::{debug, trace};

use replicator_core::{
    AckHandle, CdcSourceReader, EngineKind, EntityRef, ErrorKind, MssqlSourceConfig, NoopAckHandle,
    ReplicatorError, Result, SchemaMapper, SourcePosition, SourceStream,
};

use super::cdc::{
    compare_lsn, tiberius_row_to_cdc_row, MssqlCdcDecoder, MssqlCdcRow, MssqlCdcRowStream,
};

mod snapshot;

/// MSSQL CDC source reader (`cdc.fn_cdc_get_all_changes_*`).
pub struct MssqlCdcSource {
    config: MssqlSourceConfig,
    mapper: Arc<SchemaMapper>,
    injected_stream: Option<Box<dyn MssqlCdcRowStream>>,
}

impl MssqlCdcSource {
    pub fn from_live(config: MssqlSourceConfig, mapper: Arc<SchemaMapper>) -> Self {
        Self {
            config,
            mapper,
            injected_stream: None,
        }
    }

    pub fn from_row_stream(
        config: MssqlSourceConfig,
        stream: Box<dyn MssqlCdcRowStream>,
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
impl CdcSourceReader for MssqlCdcSource {
    fn engine(&self) -> EngineKind {
        EngineKind::Mssql
    }

    async fn open_snapshot(
        &mut self,
        _mode: replicator_core::SnapshotMode,
        _mappings: &[replicator_core::TableMappingConfig],
        capacity: usize,
        cancel: CancellationToken,
    ) -> Result<Option<(SourceStream, Option<SourcePosition>)>> {
        if self.injected_stream.is_some() {
            return Ok(None);
        }
        snapshot::open(self.config.clone(), capacity, cancel)
            .await
            .map(Some)
    }

    async fn start(
        &mut self,
        resume_from: Option<SourcePosition>,
        channel_capacity: usize,
        cancel: CancellationToken,
    ) -> Result<SourceStream> {
        let _ = &self.mapper;
        if let Some(pos) = &resume_from {
            if !matches!(pos, SourcePosition::MssqlLsn { .. }) {
                return Err(ReplicatorError::config(format!(
                    "MssqlCdcSource expected MssqlLsn resume position, got {}",
                    pos.engine()
                )));
            }
        }

        let mut stream: Box<dyn MssqlCdcRowStream> =
            if let Some(injected) = self.injected_stream.take() {
                injected
            } else {
                Box::new(LiveMssqlCdcStream::connect(self.config.clone()).await?)
            };

        let (tx, rx) = mpsc::channel(channel_capacity.max(1));
        let poll_interval = Duration::from_millis(self.config.poll_interval_ms.max(10));
        let initial_cursor = resume_from;

        tokio::spawn(async move {
            let mut cursor = initial_cursor;
            let mut seq_in_stream = 0u64;

            loop {
                if cancel.is_cancelled() {
                    debug!("MssqlCdcSource cancelled");
                    break;
                }

                let rows = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        debug!("MssqlCdcSource cancelled while polling");
                        break;
                    }
                    res = stream.next_rows(cursor.as_ref()) => res,
                };

                match rows {
                    Ok(Some(batch_rows)) => {
                        if batch_rows.is_empty() {
                            tokio::select! {
                                _ = cancel.cancelled() => break,
                                _ = tokio::time::sleep(poll_interval) => continue,
                            }
                        }

                        match MssqlCdcDecoder::decode_rows(
                            batch_rows,
                            cursor.as_ref(),
                            &mut seq_in_stream,
                        ) {
                            Ok(events) => {
                                if events.is_empty() {
                                    tokio::select! {
                                        _ = cancel.cancelled() => break,
                                        _ = tokio::time::sleep(poll_interval) => continue,
                                    }
                                }
                                for ev in events {
                                    match &mut cursor {
                                        Some(c) => {
                                            let _ = c.merge_watermark(&ev.position);
                                        }
                                        None => {
                                            cursor = Some(ev.position.clone());
                                        }
                                    }
                                    if tx.send(Ok(ev)).await.is_err() {
                                        return;
                                    }
                                }
                            }
                            Err(e) => {
                                let _ = tx.send(Err(e)).await;
                                return;
                            }
                        }
                    }
                    Ok(None) => {
                        trace!("MssqlCdcSource stream reached EOF");
                        break;
                    }
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        return;
                    }
                }
            }
        });

        let ack: Arc<dyn AckHandle> = Arc::new(NoopAckHandle);
        Ok(SourceStream { events: rx, ack })
    }
}

#[derive(Debug, Clone)]
struct CaptureInstanceMeta {
    entity: EntityRef,
    key_columns: Vec<String>,
}

struct LiveMssqlCdcStream {
    config: MssqlSourceConfig,
    client: Client<Compat<TcpStream>>,
    capture_meta: HashMap<String, CaptureInstanceMeta>,
}

impl LiveMssqlCdcStream {
    async fn connect(config: MssqlSourceConfig) -> Result<Self> {
        let mut client = connect_tiberius(
            &config.host,
            config.port,
            &config.database,
            &config.username,
            &config.password,
            config.trust_server_certificate,
            &config.tls,
        )
        .await?;

        let mut capture_meta = HashMap::new();
        for cap in &config.capture_instances {
            validate_capture_instance_name(cap)?;
            let meta = load_capture_meta(&mut client, cap).await?;
            capture_meta.insert(cap.clone(), meta);
        }

        Ok(Self {
            config,
            client,
            capture_meta,
        })
    }
}

#[async_trait]
impl MssqlCdcRowStream for LiveMssqlCdcStream {
    async fn next_rows(
        &mut self,
        checkpoint: Option<&SourcePosition>,
    ) -> Result<Option<Vec<MssqlCdcRow>>> {
        let cp_start_lsn = match checkpoint {
            Some(SourcePosition::MssqlLsn { start_lsn, .. }) => Some(start_lsn.as_slice()),
            Some(other) => {
                return Err(ReplicatorError::config(format!(
                    "expected MssqlLsn checkpoint, got {}",
                    other.engine()
                )));
            }
            None => None,
        };

        // Single shared @to_lsn across all capture instances for consistent merge-sorting
        let Some(to_lsn) = query_lsn(
            &mut self.client,
            "SELECT sys.fn_cdc_get_max_lsn() AS lsn",
            None,
        )
        .await?
        else {
            return Ok(Some(Vec::new()));
        };

        let mut all_rows = Vec::new();
        for cap in &self.config.capture_instances {
            let min_lsn = snapshot::retained(&mut self.client, cap, cp_start_lsn).await?;
            let from_lsn = cp_start_lsn.map_or(min_lsn, <[u8]>::to_vec);

            // Short-circuit when @from_lsn > @to_lsn to avoid MSSQL invalid LSN range errors
            if compare_lsn(&from_lsn, &to_lsn) == Ordering::Greater {
                continue;
            }

            let meta = self
                .capture_meta
                .get(cap)
                .cloned()
                .unwrap_or_else(|| fallback_capture_meta(cap));

            let sql = format!(
                "SELECT * FROM cdc.fn_cdc_get_all_changes_{}(@P1, @P2, N'all update old')",
                cap
            );
            let stream = self
                .client
                .query(&sql, &[&from_lsn.as_slice(), &to_lsn.as_slice()])
                .await
                .map_err(classify_tiberius_error)?;

            let rows = stream
                .into_first_result()
                .await
                .map_err(classify_tiberius_error)?;
            for row in &rows {
                all_rows.push(tiberius_row_to_cdc_row(
                    row,
                    cap,
                    &meta.entity,
                    &meta.key_columns,
                )?);
            }
        }

        Ok(Some(all_rows))
    }
}

async fn query_lsn(
    client: &mut Client<Compat<TcpStream>>,
    sql: &str,
    param: Option<&str>,
) -> Result<Option<Vec<u8>>> {
    let row_opt = match param {
        Some(p) => client
            .query(sql, &[&p])
            .await
            .map_err(classify_tiberius_error)?
            .into_row()
            .await
            .map_err(classify_tiberius_error)?,
        None => client
            .query(sql, &[])
            .await
            .map_err(classify_tiberius_error)?
            .into_row()
            .await
            .map_err(classify_tiberius_error)?,
    };

    let Some(row) = row_opt else {
        return Ok(None);
    };
    let data = row.get_column_data(0).map_err(classify_tiberius_error)?;
    match data {
        ColumnData::Binary(Some(b)) => Ok(Some(b.to_vec())),
        _ => Ok(None),
    }
}

async fn load_capture_meta(
    client: &mut Client<Compat<TcpStream>>,
    capture_instance: &str,
) -> Result<CaptureInstanceMeta> {
    let table_sql = "SELECT OBJECT_SCHEMA_NAME(source_object_id) AS schema_name, OBJECT_NAME(source_object_id) AS table_name FROM cdc.change_tables WHERE capture_instance = @P1";
    let table_row = client
        .query(table_sql, &[&capture_instance])
        .await
        .map_err(classify_tiberius_error)?
        .into_row()
        .await
        .map_err(classify_tiberius_error)?;

    let entity = if let Some(row) = table_row {
        let schema: Option<&str> = row.try_get("schema_name").unwrap_or(None);
        let table: Option<&str> = row.try_get("table_name").unwrap_or(None);
        match table {
            Some(t) => EntityRef::new(schema.map(ToString::to_string), t),
            None => fallback_capture_meta(capture_instance).entity,
        }
    } else {
        fallback_capture_meta(capture_instance).entity
    };

    let pk_sql = "SELECT ic.column_name FROM cdc.index_columns ic INNER JOIN cdc.change_tables ct ON ic.object_id = ct.object_id WHERE ct.capture_instance = @P1 ORDER BY ic.index_ordinal";
    let mut pk_stream = client
        .query(pk_sql, &[&capture_instance])
        .await
        .map_err(classify_tiberius_error)?;
    let mut key_columns = Vec::new();
    while let Some(item) = pk_stream
        .try_next()
        .await
        .map_err(classify_tiberius_error)?
    {
        if let Some(row) = item.into_row() {
            if let Ok(Some(col)) = row.try_get::<&str, _>("column_name") {
                key_columns.push(col.to_string());
            }
        }
    }

    Ok(CaptureInstanceMeta {
        entity,
        key_columns,
    })
}

fn fallback_capture_meta(capture_instance: &str) -> CaptureInstanceMeta {
    let entity = if let Some((schema, table)) = capture_instance.split_once('_') {
        EntityRef::new(Some(schema), table)
    } else {
        EntityRef::new(None::<String>, capture_instance)
    };
    CaptureInstanceMeta {
        entity,
        key_columns: Vec::new(),
    }
}

fn validate_capture_instance_name(cap: &str) -> Result<()> {
    if cap.is_empty() || !cap.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(ReplicatorError::config(format!(
            "invalid MSSQL CDC capture instance name '{cap}'"
        )));
    }
    Ok(())
}

pub(crate) async fn connect_tiberius(
    host: &str,
    port: u16,
    database: &str,
    username: &str,
    password: &str,
    trust_server_certificate: bool,
    tls: &replicator_core::TlsConfig,
) -> Result<Client<Compat<TcpStream>>> {
    let mut cfg = TiberiusConfig::new();
    cfg.host(host);
    cfg.port(port);
    cfg.database(database);
    cfg.authentication(AuthMethod::sql_server(username, password));

    if trust_server_certificate || tls.danger_accept_invalid_certs {
        cfg.trust_cert();
    } else if let Some(ca_path) = &tls.ca_cert_path {
        cfg.trust_cert_ca(ca_path.to_string_lossy().into_owned());
    }

    if tls.enabled {
        cfg.encryption(EncryptionLevel::Required);
    } else if trust_server_certificate {
        cfg.encryption(EncryptionLevel::Off);
    } else {
        cfg.encryption(EncryptionLevel::NotSupported);
    }

    let tcp = TcpStream::connect(cfg.get_addr())
        .await
        .map_err(ReplicatorError::from)?;
    tcp.set_nodelay(true).map_err(ReplicatorError::from)?;

    let client = Client::connect(cfg, tcp.compat_write())
        .await
        .map_err(classify_tiberius_error)?;
    Ok(client)
}

pub(crate) fn classify_tiberius_error(err: tiberius::error::Error) -> ReplicatorError {
    match &err {
        tiberius::error::Error::Io { .. } => {
            ReplicatorError::transient(format!("MSSQL I/O error: {err}")).with_source(err)
        }
        tiberius::error::Error::Server(token_err) => {
            let code = token_err.code();
            let kind = match code {
                1205 | 1222 | 4060 | 10928 | 10929 | 40197 | 40501 | 40613 | 49918 | 49919
                | 49920 => ErrorKind::Transient,
                _ => ErrorKind::Fatal,
            };
            ReplicatorError::new(
                kind,
                format!("MSSQL server error ({code}): {}", token_err.message()),
            )
            .with_source(err)
        }
        tiberius::error::Error::Tls(_) => {
            ReplicatorError::transient(format!("MSSQL TLS error: {err}")).with_source(err)
        }
        _ => ReplicatorError::fatal(format!("MSSQL error: {err}")).with_source(err),
    }
}
