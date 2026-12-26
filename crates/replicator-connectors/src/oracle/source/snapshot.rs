use super::*;
use replicator_core::NoopAckHandle;
use replicator_core::{
    CanonicalValue, CdcEvent, ChangeOp, EntityRef, RecordKey, TableMappingConfig,
};
use tokio::sync::mpsc;

fn identifier(s: &str) -> Result<String> {
    if s.is_empty()
        || !s
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_$#".contains(&c))
    {
        return Err(ReplicatorError::config(
            "Oracle initial copy requires ordinary schema, table and primary key identifiers",
        ));
    }
    Ok(format!("\"{}\"", s.to_ascii_uppercase()))
}

fn canonical(v: &Value, ty: oracle_rs::OracleType) -> Result<CanonicalValue> {
    Ok(match v {
        Value::Null => CanonicalValue::Null,
        Value::String(v) if ty == oracle_rs::OracleType::Number => v
            .parse::<i64>()
            .map(CanonicalValue::Int64)
            .unwrap_or_else(|_| CanonicalValue::Decimal(v.clone())),
        Value::String(v) => CanonicalValue::String(v.clone()),
        Value::Integer(v) => CanonicalValue::Int64(*v),
        Value::Bytes(v) => CanonicalValue::Bytes(v.clone()),
        Value::Number(n) => {
            let text = n.as_str().to_owned();
            text.parse::<i64>()
                .map(CanonicalValue::Int64)
                .unwrap_or(CanonicalValue::Decimal(text))
        }
        Value::Float(f) => CanonicalValue::Float64(*f),
        Value::Boolean(b) => CanonicalValue::Bool(*b),
        Value::Date(_) | Value::Timestamp(_) => CanonicalValue::TimestampMicros {
            micros_utc: oracle_value_to_micros(v)
                .ok_or_else(|| ReplicatorError::protocol("invalid Oracle timestamp"))?,
            tz_offset_secs: None,
        },
        _ => {
            return Err(ReplicatorError::protocol(
                "unsupported Oracle initial copy column type",
            ))
        }
    })
}

async fn scn(conn: &Connection, sql: &str) -> Result<u64> {
    let result = conn.query(sql, &[]).await.map_err(classify_oracle_error)?;
    result
        .first()
        .and_then(|r| {
            r.get_i64(0)
                .or_else(|| r.get_string(0)?.trim().parse().ok())
        })
        .filter(|n| *n > 0)
        .map(|n| n as u64)
        .ok_or_else(|| ReplicatorError::checkpoint("Oracle SCN unavailable"))
}

async fn prepare(
    config: &OracleSourceConfig,
    mappings: &[TableMappingConfig],
) -> Result<(
    Connection,
    SourcePosition,
    Vec<(EntityRef, Vec<String>, String)>,
)> {
    if mappings.is_empty() {
        return Err(ReplicatorError::config(
            "Oracle initial copy requires explicit mappings",
        ));
    }
    let conn = connect_oracle(
        &config.host,
        config.port,
        &config.service_name,
        &config.username,
        &config.password,
        &config.tls,
    )
    .await?;
    let pks = load_oracle_pk_metadata(&conn, &config.schemas, &config.tables).await?;
    let mut tables = Vec::new();
    let mut seen = HashSet::new();
    for m in mappings {
        let owner = m
            .source_namespace
            .as_deref()
            .or_else(|| {
                if config.schemas.len() == 1 {
                    Some(config.schemas[0].as_str())
                } else {
                    None
                }
            })
            .ok_or_else(|| ReplicatorError::config("Oracle initial copy requires a source schema"))?
            .to_ascii_uppercase();
        let name = m.source_name.to_ascii_uppercase();
        if !seen.insert((owner.clone(), name.clone())) {
            return Err(ReplicatorError::config("duplicate Oracle source table"));
        }
        let (_, _, keys) = pks
            .iter()
            .find(|(o, t, _)| o.as_ref() == Some(&owner) && t == &name)
            .ok_or_else(|| {
                ReplicatorError::config(format!(
                    "Oracle initial copy needs visible primary key metadata for {owner}.{name}"
                ))
            })?;
        let order = keys
            .iter()
            .map(|k| identifier(k))
            .collect::<Result<Vec<_>>>()?
            .join(",");
        let sql = format!(
            "SELECT * FROM {}.{} AS OF SCN :1 ORDER BY {order}",
            identifier(&owner)?,
            identifier(&name)?
        );
        tables.push((EntityRef::new(Some(owner), name), keys.clone(), sql));
    }
    // Sample a lower bound before checking active transactions. A transaction
    // finishing between these reads is included in the later flashback view.
    let before = scn(&conn, "SELECT TO_CHAR(CURRENT_SCN) FROM V$DATABASE").await?;
    let active=scn(&conn,"SELECT TO_CHAR(NVL(MIN(START_SCN), 999999999999999)) FROM GV$TRANSACTION WHERE START_SCN > 0").await?;
    let commit_scn = scn(&conn, "SELECT TO_CHAR(CURRENT_SCN) FROM V$DATABASE").await?;
    let position = SourcePosition::OracleScn {
        commit_scn,
        min_active_scn: before.min(active),
        rs_id: char::MAX.to_string(),
        ssn: u64::MAX,
    };
    Ok((conn, position, tables))
}

pub(super) async fn open(
    config: &OracleSourceConfig,
    mappings: &[TableMappingConfig],
    capacity: usize,
    cancel: CancellationToken,
) -> Result<(SourceStream, Option<SourcePosition>)> {
    let (conn, position, tables) = tokio::select! {
        biased;
        _ = cancel.cancelled()=>return Err(ReplicatorError::cancelled("Oracle initial copy cancelled")),
        result = prepare(config,mappings)=>result?,
    };
    let SourcePosition::OracleScn { commit_scn, .. } = position else {
        unreachable!()
    };
    let boundary = position.clone();
    let (tx, rx) = mpsc::channel(capacity.max(1));
    tokio::spawn(async move {
        let scan = async {
            let mut seq = 0;
            for (entity, keys, sql) in tables {
                let mut page = conn
                    .query(&sql, &[Value::Integer(commit_scn as i64)])
                    .await
                    .map_err(classify_oracle_error)?;
                let columns = page.columns.clone();
                loop {
                    for row in &page.rows {
                        if columns.len() != row.len() {
                            return Err(ReplicatorError::protocol(
                                "Oracle snapshot column count changed",
                            ));
                        }
                        let after = columns
                            .iter()
                            .zip(row.values())
                            .map(|(col, v)| Ok((col.name.clone(), canonical(v, col.oracle_type)?)))
                            .collect::<Result<BTreeMap<_, _>>>()?;
                        let mut fields = BTreeMap::new();
                        for key in &keys {
                            fields.insert(
                                key.clone(),
                                after
                                    .get(key)
                                    .filter(|v| !v.is_null())
                                    .ok_or_else(|| {
                                        ReplicatorError::protocol("Oracle initial copy missing key")
                                    })?
                                    .clone(),
                            );
                        }
                        seq += 1;
                        let ev = CdcEvent {
                            seq_in_stream: seq,
                            engine: EngineKind::Oracle,
                            entity: entity.clone(),
                            key: RecordKey::from_fields(fields),
                            op: ChangeOp::Insert { after },
                            position: position.clone(),
                            event_time_micros: None,
                            approx_bytes: 0,
                        }
                        .with_computed_size();
                        if tx.send(Ok(ev)).await.is_err() {
                            return Ok(());
                        }
                    }
                    if !page.has_more_rows {
                        break;
                    }
                    page = conn
                        .fetch_more(page.cursor_id, &columns, 256)
                        .await
                        .map_err(classify_oracle_error)?;
                    if page.rows.is_empty() && page.has_more_rows {
                        return Err(ReplicatorError::protocol("Oracle initial copy stalled"));
                    }
                }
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
    fn ordinary_names_only() {
        assert_eq!(identifier("c##app").unwrap(), "\"C##APP\"");
        assert!(identifier("*").is_err());
        assert!(identifier("a.b").is_err());
    }

    #[tokio::test]
    #[ignore = "requires isolated Oracle Free fixture"]
    async fn oracle_live_handoff() {
        let cfg = OracleSourceConfig {
            host: "127.0.0.1".into(),
            port: 15331,
            service_name: "FREE".into(),
            username: "system".into(),
            password: std::env::var("DEFNEX_TEST_ORACLE_PASSWORD").unwrap(),
            schemas: vec!["C##DEFNE".into()],
            tables: vec!["ORDERS".into()],
            start_scn: None,
            committed_data_only: true,
            poll_interval_ms: 300,
            dictionary_mode: "DICT_FROM_ONLINE_CATALOG".into(),
            tls: Default::default(),
        };
        let writer = connect_oracle(
            &cfg.host,
            cfg.port,
            &cfg.service_name,
            &cfg.username,
            &cfg.password,
            &cfg.tls,
        )
        .await
        .unwrap();
        writer
            .execute("INSERT INTO C##DEFNE.ORDERS VALUES (3,'Olive')", &[])
            .await
            .unwrap();
        let mappings = [TableMappingConfig {
            source_namespace: Some("C##DEFNE".into()),
            source_name: "ORDERS".into(),
            target_name: "orders".into(),
            key_columns: vec!["ID".into()],
            ..Default::default()
        }];
        let mut empty_cfg = cfg.clone();
        empty_cfg.tables = vec!["EMPTY_ORDERS".into()];
        let mut empty_map = mappings.clone();
        empty_map[0].source_name = "EMPTY_ORDERS".into();
        let (mut stream, position) = open(&empty_cfg, &empty_map, 1, CancellationToken::new())
            .await
            .unwrap();
        assert!(stream.events.recv().await.is_none());
        assert!(matches!(position, Some(SourcePosition::OracleScn { .. })));
        let mut expired = LiveOracleLogMinerStream::connect(cfg.clone())
            .await
            .unwrap();
        assert_eq!(
            expired.next_rows(1).await.unwrap_err().kind(),
            ErrorKind::Checkpoint
        );
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::Oracle,
            EngineKind::Postgres,
            mappings.to_vec(),
        ));
        let mut source = OracleLogMinerSource::from_live(cfg, mapper);
        let token = CancellationToken::new();
        let (mut scan, floor) = source
            .open_snapshot(
                replicator_core::SnapshotMode::InitialAndCdc,
                &mappings,
                1,
                token.clone(),
            )
            .await
            .unwrap()
            .unwrap();
        let mut ids = vec![];
        while let Some(row) = scan.events.recv().await {
            ids.push(row.unwrap().key.to_canonical_doc_id());
        }
        assert_eq!(ids, ["1", "2"]);
        writer
            .execute("INSERT INTO C##DEFNE.ORDERS VALUES (4,'Oak')", &[])
            .await
            .unwrap();
        writer.commit().await.unwrap();
        let mut tail = source.start(floor, 1, token.clone()).await.unwrap();
        let event = tokio::time::timeout(Duration::from_secs(25), tail.events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(event.key.to_canonical_doc_id(), "3");
        let next = tokio::time::timeout(Duration::from_secs(25), tail.events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(next.key.to_canonical_doc_id(), "4");
        token.cancel();
        drop(tail);
        let restart = CancellationToken::new();
        let mut resumed = source
            .start(Some(event.position), 1, restart.clone())
            .await
            .unwrap();
        let got = tokio::time::timeout(Duration::from_secs(25), resumed.events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            (&got.key, &got.op, &got.position),
            (&next.key, &next.op, &next.position)
        );
        restart.cancel();
        assert!(source
            .open_snapshot(
                replicator_core::SnapshotMode::InitialAndCdc,
                &mappings,
                1,
                token
            )
            .await
            .is_err());
    }
}
