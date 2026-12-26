use super::super::cdc::column_data_to_canonical;
use super::*;
use replicator_core::NoopAckHandle;
use replicator_core::{CdcEvent, ChangeOp, RecordKey};
use std::collections::BTreeMap;
use tokio::sync::mpsc;

type SqlClient = Client<Compat<TcpStream>>;

fn check_lsn(cap: &str, min: &[u8], saved: Option<&[u8]>) -> Result<()> {
    if min.len() != 10 || min.iter().all(|b| *b == 0) {
        return Err(ReplicatorError::config(format!(
            "SQL Server capture instance {cap} has no readable start LSN"
        )));
    }
    if saved.is_some_and(|s| s.len() != 10 || s < min) {
        return Err(ReplicatorError::checkpoint(format!(
            "SQL Server CDC history for {cap} no longer covers the checkpoint"
        )));
    }
    Ok(())
}

pub(super) async fn retained(
    client: &mut SqlClient,
    cap: &str,
    saved: Option<&[u8]>,
) -> Result<Vec<u8>> {
    let min = query_lsn(client, "SELECT sys.fn_cdc_get_min_lsn(@P1)", Some(cap))
        .await?
        .unwrap_or_default();
    check_lsn(cap, &min, saved)?;
    Ok(min)
}

fn quote(id: &str) -> String {
    format!("[{}]", id.replace(']', "]]"))
}

async fn select_sql(
    client: &mut SqlClient,
    cap: &str,
    meta: &CaptureInstanceMeta,
) -> Result<String> {
    let cols=client.query("SELECT cc.column_name FROM cdc.captured_columns cc JOIN cdc.change_tables ct ON ct.object_id=cc.object_id WHERE ct.capture_instance=@P1 ORDER BY cc.column_ordinal",&[&cap])
        .await.map_err(classify_tiberius_error)?.into_first_result().await.map_err(classify_tiberius_error)?;
    let columns = cols
        .iter()
        .filter_map(|r| r.get::<&str, _>(0))
        .collect::<Vec<_>>();
    if columns.len() != cols.len()
        || meta.key_columns.is_empty()
        || !meta
            .key_columns
            .iter()
            .all(|key| columns.contains(&key.as_str()))
    {
        return Err(ReplicatorError::config(format!(
            "capture {cap} needs all primary key columns"
        )));
    }
    let schema = meta
        .entity
        .namespace
        .as_deref()
        .ok_or_else(|| ReplicatorError::config("missing SQL Server source schema"))?;
    Ok(format!(
        "SELECT {} FROM {}.{} ORDER BY {}",
        columns
            .iter()
            .map(|s| quote(s))
            .collect::<Vec<_>>()
            .join(","),
        quote(schema),
        quote(&meta.entity.name),
        meta.key_columns
            .iter()
            .map(|s| quote(s))
            .collect::<Vec<_>>()
            .join(",")
    ))
}

async fn prepare(config: MssqlSourceConfig) -> Result<(LiveMssqlCdcStream, Vec<u8>, Vec<String>)> {
    config.validate()?;
    if config.capture_instances.is_empty() {
        return Err(ReplicatorError::config(
            "SQL Server initial copy requires capture instances",
        ));
    }
    let mut live = LiveMssqlCdcStream::connect(config).await?;
    if live.capture_meta.len() != live.config.capture_instances.len() {
        return Err(ReplicatorError::config("duplicate capture instance"));
    }
    let mut tables = std::collections::HashSet::new();
    let mut queries = Vec::new();
    for cap in &live.config.capture_instances {
        let entity = &live.capture_meta[cap].entity;
        if !tables.insert((entity.namespace.clone(), entity.name.clone())) {
            return Err(ReplicatorError::config(
                "use a single capture instance for each table",
            ));
        }
        queries.push(select_sql(&mut live.client, cap, &live.capture_meta[cap]).await?);
    }
    // Read BEFORE the first snapshot read. Capture can lag the base tables, so the
    // overlapping interval must be replayed by CDC rather than skipped.
    let floor = query_lsn(&mut live.client, "SELECT sys.fn_cdc_get_max_lsn()", None)
        .await?
        .ok_or_else(|| ReplicatorError::checkpoint("SQL Server capture has no high watermark"))?;
    for cap in &live.config.capture_instances {
        retained(&mut live.client, cap, Some(&floor)).await?;
    }
    live.client
        .simple_query("SET TRANSACTION ISOLATION LEVEL SNAPSHOT; BEGIN TRANSACTION")
        .await
        .map_err(classify_tiberius_error)?
        .into_results()
        .await
        .map_err(classify_tiberius_error)?;
    Ok((live, floor, queries))
}

pub(super) async fn open(
    config: MssqlSourceConfig,
    capacity: usize,
    cancel: CancellationToken,
) -> Result<(SourceStream, Option<SourcePosition>)> {
    let (mut live, floor, queries) = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(ReplicatorError::cancelled("SQL Server initial copy cancelled")),
        res = prepare(config) => res?,
    };
    let boundary = SourcePosition::MssqlLsn {
        start_lsn: floor.clone(),
        seqval: vec![255; 10],
    };
    let position = boundary.clone();
    let (tx, rx) = mpsc::channel(capacity.max(1));
    tokio::spawn(async move {
        let scan = async {
            let mut seq = 0;
            for (cap, sql) in live.config.capture_instances.iter().zip(queries) {
                let meta = &live.capture_meta[cap];
                let mut rows = live
                    .client
                    .query(sql, &[])
                    .await
                    .map_err(classify_tiberius_error)?;
                while let Some(item) = rows.try_next().await.map_err(classify_tiberius_error)? {
                    let Some(row) = item.into_row() else {
                        continue;
                    };
                    let mut after = BTreeMap::new();
                    for (i, col) in row.columns().iter().enumerate() {
                        let data = row.get_column_data(i).map_err(classify_tiberius_error)?;
                        after.insert(col.name().to_string(), column_data_to_canonical(data));
                    }
                    let mut fields = BTreeMap::new();
                    for key in &meta.key_columns {
                        let value = after.get(key).filter(|v| !v.is_null()).ok_or_else(|| {
                            ReplicatorError::protocol("missing key in SQL Server initial copy")
                        })?;
                        fields.insert(key.clone(), value.clone());
                    }
                    seq += 1;
                    let event = CdcEvent {
                        seq_in_stream: seq,
                        engine: EngineKind::Mssql,
                        entity: meta.entity.clone(),
                        key: RecordKey::from_fields(fields),
                        op: ChangeOp::Insert { after },
                        position: position.clone(),
                        approx_bytes: 0,
                        event_time_micros: None,
                    }
                    .with_computed_size();
                    if tx.send(Ok(event)).await.is_err() {
                        return Ok(());
                    }
                }
            }
            live.client
                .simple_query("COMMIT TRANSACTION")
                .await
                .map_err(classify_tiberius_error)?
                .into_results()
                .await
                .map_err(classify_tiberius_error)?;
            for cap in &live.config.capture_instances {
                retained(&mut live.client, cap, Some(&floor)).await?;
            }
            Ok(())
        };
        tokio::select! {
            _ = cancel.cancelled()=>(),
            _ = tx.closed()=>(),
            result = scan=>if let Err(e)=result {let _=tx.send(Err(e)).await;},
        }
    });
    Ok((
        SourceStream {
            events: rx,
            ack: Arc::new(NoopAckHandle),
        },
        Some(boundary),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn detects_expired_or_uninitialized_capture() {
        assert!(check_lsn("orders", &[0; 10], None).is_err());
        assert!(check_lsn("orders", &[2; 10], Some(&[1; 10])).is_err());
        assert!(check_lsn("orders", &[2; 10], Some(&[2; 10])).is_ok());
        assert_eq!(quote("a]b"), "[a]]b]");
    }

    #[tokio::test]
    #[ignore = "requires a disposable SQL Server with the defnex fixture"]
    async fn sql_server_live_handoff() {
        let password = std::env::var("DEFNEX_TEST_SQL_PASSWORD").unwrap();
        let cfg = MssqlSourceConfig {
            host: "127.0.0.1".into(),
            port: 14333,
            database: "defnex".into(),
            username: "sa".into(),
            password,
            capture_instances: vec!["dbo_orders".into()],
            poll_interval_ms: 100,
            trust_server_certificate: true,
            tls: Default::default(),
        };
        let mut empty = cfg.clone();
        empty.capture_instances = vec!["dbo_empty_orders".into()];
        let (mut stream, position) = open(empty, 1, CancellationToken::new()).await.unwrap();
        assert!(stream.events.recv().await.is_none());
        assert!(matches!(position, Some(SourcePosition::MssqlLsn { .. })));
        let mut writer = connect_tiberius(
            &cfg.host,
            cfg.port,
            &cfg.database,
            &cfg.username,
            &cfg.password,
            true,
            &cfg.tls,
        )
        .await
        .unwrap();
        let mut reader = MssqlCdcSource::from_live(
            cfg,
            Arc::new(SchemaMapper::new(
                EngineKind::Mssql,
                EngineKind::Postgres,
                vec![],
            )),
        );
        let token = CancellationToken::new();
        let mode = replicator_core::SnapshotMode::InitialAndCdc;
        let (mut scan, floor) = reader
            .open_snapshot(mode, &[], 1, token.clone())
            .await
            .unwrap()
            .unwrap();
        let mut rows = BTreeMap::new();
        let mut apply = |e: CdcEvent| {
            let item = match e.op {
                ChangeOp::Insert { after } | ChangeOp::Update { after, .. } => {
                    after["item"].to_scalar_string()
                }
                _ => panic!("unexpected delete"),
            };
            rows.insert(e.key.to_canonical_doc_id(), item);
        };
        apply(scan.events.recv().await.unwrap().unwrap());
        writer.execute("UPDATE dbo.orders SET item=N'updated' WHERE id=2; INSERT dbo.orders VALUES(5,N'new')",&[]).await.unwrap();
        while let Some(ev) = scan.events.recv().await {
            apply(ev.unwrap());
        }
        assert_eq!(rows.len(), 4);
        assert_eq!(rows["2"], "two");
        // The fixture has a paused capture job and one uncaptured insert (id 4).
        writer
            .simple_query("EXEC sys.sp_cdc_start_job @job_type=N'capture'")
            .await
            .unwrap()
            .into_results()
            .await
            .unwrap();
        async fn recv(stream: &mut SourceStream) -> CdcEvent {
            tokio::time::timeout(Duration::from_secs(30), stream.events.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
        }
        let mut tail = reader.start(floor, 2, token.clone()).await.unwrap();
        let overlap = recv(&mut tail).await;
        assert_eq!(overlap.key.to_canonical_doc_id(), "4");
        let update = recv(&mut tail).await;
        let insert = recv(&mut tail).await;
        assert_eq!(update.key.to_canonical_doc_id(), "2");
        assert_eq!(insert.key.to_canonical_doc_id(), "5");
        let mut resumed = reader
            .start(Some(overlap.position), 1, token.clone())
            .await
            .unwrap();
        for expected in [update, insert] {
            let got = recv(&mut resumed).await;
            assert_eq!(
                (&got.key, &got.op, &got.position),
                (&expected.key, &expected.op, &expected.position)
            );
            if let ChangeOp::Insert { after } | ChangeOp::Update { after, .. } = got.op {
                rows.insert(
                    got.key.to_canonical_doc_id(),
                    after["item"].to_scalar_string(),
                );
            }
        }
        assert_eq!(rows["2"], "updated");
        assert_eq!(rows["5"], "new");
        assert_eq!(rows.len(), 5);
        token.cancel();
        assert!(reader.open_snapshot(mode, &[], 1, token).await.is_err());
    }
}
