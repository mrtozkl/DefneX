use super::*;
use replicator_core::{NoopAckHandle, SnapshotMode, TableMappingConfig};

struct Session {
    socket: PgTransport,
    buffer: BytesMut,
}

impl Session {
    async fn query(&mut self, sql: &str) -> Result<()> {
        let mut bytes = BytesMut::new();
        frontend::query(sql, &mut bytes)?;
        self.socket.write_all(&bytes).await?;
        self.socket.flush().await?;
        Ok(())
    }

    async fn message(&mut self) -> Result<backend::Message> {
        match read_pg_backend_message(&mut self.socket, &mut self.buffer).await? {
            backend::Message::ErrorResponse(err) => Err(pg_error_from_body(&err)),
            message => Ok(message),
        }
    }

    async fn command(&mut self, sql: &str) -> Result<Option<String>> {
        self.query(sql).await?;
        let mut point = None;
        loop {
            match self.message().await? {
                backend::Message::DataRow(row) => {
                    let mut ranges = row.ranges();
                    let _ = ranges.next()?;
                    if let Some(Some(range)) = ranges.next()? {
                        point = Some(text(&row.buffer()[range])?.to_owned());
                    }
                }
                backend::Message::ReadyForQuery(_) => return Ok(point),
                _ => {}
            }
        }
    }

    async fn scan(
        &mut self,
        mappings: Vec<TableMappingConfig>,
        position: SourcePosition,
        tx: &mpsc::Sender<Result<CdcEvent>>,
    ) -> Result<()> {
        let mut seq = 0;
        for m in mappings {
            let schema = m.source_namespace.as_deref().unwrap_or("public");
            let entity = EntityRef::new(Some(schema), &m.source_name);
            let order = m
                .key_columns
                .iter()
                .map(|key| quote_pg_ident_str(key))
                .collect::<Vec<_>>()
                .join(", ");
            self.query(&format!(
                "SELECT * FROM {}.{} ORDER BY {order}",
                quote_pg_ident_str(schema),
                quote_pg_ident_str(&m.source_name)
            ))
            .await?;
            let mut columns = Vec::new();
            loop {
                match self.message().await? {
                    backend::Message::RowDescription(desc) => {
                        let mut fields = desc.fields();
                        while let Some(field) = fields.next()? {
                            columns.push((field.name().to_owned(), field.type_oid()));
                        }
                    }
                    backend::Message::DataRow(row) => {
                        let mut values = row.ranges();
                        let mut after = BTreeMap::new();
                        for (name, oid) in &columns {
                            let value = match values.next()? {
                                Some(Some(range)) => {
                                    pg_text_to_canonical(*oid, text(&row.buffer()[range])?)
                                }
                                Some(None) => CanonicalValue::Null,
                                None => {
                                    return Err(ReplicatorError::protocol(
                                        "incomplete PostgreSQL snapshot row",
                                    ))
                                }
                            };
                            after.insert(name.clone(), value);
                        }
                        let mut key = BTreeMap::new();
                        for name in &m.key_columns {
                            let value = after
                                .get(name)
                                .filter(|v| !matches!(v, CanonicalValue::Null))
                                .ok_or_else(|| {
                                    ReplicatorError::mapping(format!(
                                        "missing or null snapshot key '{name}'"
                                    ))
                                })?;
                            key.insert(name.clone(), value.clone());
                        }
                        seq += 1;
                        let event = CdcEvent {
                            seq_in_stream: seq,
                            engine: EngineKind::Postgres,
                            entity: entity.clone(),
                            position: position.clone(),
                            key: RecordKey::from_fields(key),
                            op: ChangeOp::Insert { after },
                            event_time_micros: None,
                            approx_bytes: row.buffer().len(),
                        };
                        if tx.send(Ok(event)).await.is_err() {
                            return Ok(());
                        }
                    }
                    backend::Message::ReadyForQuery(_) => break,
                    _ => {}
                }
            }
        }
        self.command("COMMIT").await?;
        Ok(())
    }
}

fn text(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes)
        .map_err(|e| ReplicatorError::protocol(format!("invalid PostgreSQL text: {e}")))
}

pub(super) async fn open(
    config: &PostgresSourceConfig,
    mode: SnapshotMode,
    mappings: &[TableMappingConfig],
    capacity: usize,
    cancel: CancellationToken,
) -> Result<(SourceStream, Option<SourcePosition>)> {
    config.validate()?;
    if !config
        .slot_name
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(ReplicatorError::config("invalid PostgreSQL slot name"));
    }
    if mappings.is_empty()
        || mappings.iter().any(|m| {
            m.source_name.is_empty() || m.source_name.contains('*') || m.key_columns.is_empty()
        })
    {
        return Err(ReplicatorError::config(
            "PostgreSQL snapshots require explicit table mappings and source key columns",
        ));
    }
    let plugin = if config.use_test_decoding {
        "test_decoding"
    } else {
        "pgoutput"
    };
    let prepare = async {
        let (mut socket, mut buffer) = LivePgReplicationStream::session(config).await?;
        if mode == SnapshotMode::InitialAndCdc && config.create_slot_if_missing {
            pg_create_slot_if_missing(&mut socket, &mut buffer, &config.slot_name, plugin).await?;
        }
        let mut session = Session { socket, buffer };
        if mode == SnapshotMode::InitialAndCdc {
            let slot = &config.slot_name;
            let check = format!("SELECT slot_name, confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = '{slot}' AND database = current_database() AND plugin = '{plugin}' AND NOT active");
            if session.command(&check).await?.is_none() {
                return Err(ReplicatorError::config(
                    "snapshot needs an inactive logical slot for this database and plugin",
                ));
            }
        }
        session
            .command("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await?;
        // A fresh temporary slot provides a single consistent point for all tables, including retries.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "defnex_scan_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let sql = format!("CREATE_REPLICATION_SLOT {name} TEMPORARY LOGICAL {plugin} USE_SNAPSHOT");
        let point = session
            .command(&sql)
            .await?
            .ok_or_else(|| ReplicatorError::protocol("missing snapshot consistent point"))?;
        Ok::<_, ReplicatorError>((session, parse_pg_lsn(&point)?))
    };
    let (mut session, lsn) = tokio::select! {
        _ = cancel.cancelled() => return Err(ReplicatorError::cancelled("snapshot cancelled")),
        result = prepare => result?,
    };
    let boundary = SourcePosition::PostgresLsn {
        commit_lsn: lsn,
        op_seq_in_tx: 0,
        slot: config.slot_name.clone(),
    };
    let position = boundary.clone();
    let mappings = mappings.to_vec();
    let (tx, events) = mpsc::channel(capacity.max(1));
    tokio::spawn(async move {
        tokio::select! {
            _ = cancel.cancelled() => {},
            _ = tx.closed() => {},
            result = session.scan(mappings, position, &tx) => {
                if let Err(err) = result { let _ = tx.send(Err(err)).await; }
            }
        }
    });
    Ok((
        SourceStream {
            events,
            ack: Arc::new(NoopAckHandle),
        },
        Some(boundary),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> PostgresSourceConfig {
        serde_json::from_value(serde_json::json!({
            "database": "appdb", "slot_name": "defnex_fixture", "publication_name": "defnex_pub"
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn rejects_unbounded_scans_without_connecting() {
        let mut m = TableMappingConfig {
            source_name: "orders".into(),
            ..Default::default()
        };
        for wildcard in [false, true] {
            if wildcard {
                m.source_name = "*".into();
                m.key_columns = vec!["id".into()];
            }
            let result = open(
                &config(),
                SnapshotMode::InitialOnly,
                &[m.clone()],
                1,
                CancellationToken::new(),
            )
            .await;
            assert!(matches!(result,Err(e) if e.kind() == ErrorKind::Config));
        }
    }

    #[tokio::test]
    #[ignore = "requires disposable logical PostgreSQL with a dedicated publication"]
    async fn live_postgres_snapshot_handoff() {
        let mut cfg = config();
        let dsn = std::env::var("DEFNEX_TEST_PG").unwrap();
        cfg.connection_string = Some(dsn.clone());
        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(connection);
        client
            .batch_execute(
                "CREATE TABLE public.scan_orders(id int PRIMARY KEY, note text);
            CREATE PUBLICATION defnex_pub FOR TABLE public.scan_orders;
            INSERT INTO public.scan_orders VALUES (1, 'Defne'), (2, NULL)",
            )
            .await
            .unwrap();
        let m = TableMappingConfig {
            source_namespace: Some("public".into()),
            source_name: "scan_orders".into(),
            key_columns: vec!["id".into()],
            ..Default::default()
        };
        let cancel = CancellationToken::new();
        let (mut scan, boundary) = open(&cfg, SnapshotMode::InitialAndCdc, &[m], 1, cancel.clone())
            .await
            .unwrap();
        client
            .batch_execute("INSERT INTO public.scan_orders VALUES (3, 'CDC')")
            .await
            .unwrap();
        for id in [1, 2] {
            let ev = scan.events.recv().await.unwrap().unwrap();
            assert_eq!(ev.key.fields["id"], CanonicalValue::Int64(id));
            assert_eq!(Some(ev.position), boundary);
        }
        assert!(scan.events.recv().await.is_none());
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::Postgres,
            EngineKind::Postgres,
            vec![],
        ));
        let mut source = PostgresWalSource::from_live(cfg, mapper);
        let mut live = source.start(boundary, 1, cancel.clone()).await.unwrap();
        let event = tokio::time::timeout(Duration::from_secs(8), live.events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(event.key.fields["id"], CanonicalValue::Int64(3));
        cancel.cancel();
    }
}
