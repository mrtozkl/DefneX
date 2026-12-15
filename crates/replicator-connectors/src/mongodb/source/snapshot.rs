use std::collections::BTreeSet;
use std::sync::Arc;

use bson::{doc, Document, Timestamp};
use futures::TryStreamExt;
use mongodb::Collection;
use replicator_core::{
    CdcEvent, MongoSourceConfig, NoopAckHandle, ReplicatorError, Result, SourcePosition,
    SourceStream,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::{build_mongo_client, decode_oplog_doc, map_mongo_error};

fn validate(config: &MongoSourceConfig) -> Result<&str> {
    config.validate()?;
    let db = config
        .database
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| ReplicatorError::config("MongoDB initial copy requires database"))?;
    let mut seen = BTreeSet::new();
    if config.collections.is_empty()
        || config
            .collections
            .iter()
            .any(|c| c.trim().is_empty() || c.starts_with(&format!("{db}.")) || !seen.insert(c))
    {
        return Err(ReplicatorError::config(
            "MongoDB initial copy requires unique collection names without the database prefix",
        ));
    }
    Ok(db)
}

fn boundary(ts: Timestamp, term: Option<i64>) -> SourcePosition {
    SourcePosition::MongoOplog {
        ts_seconds: ts.time,
        ts_increment: ts.increment,
        // The snapshot includes every operation in an applyOps entry at ts.
        op_index: u32::MAX,
        term,
    }
}

pub(super) async fn ensure_retained(
    coll: &Collection<Document>,
    position: &SourcePosition,
) -> Result<()> {
    let SourcePosition::MongoOplog {
        ts_seconds,
        ts_increment,
        term,
        ..
    } = position
    else {
        return Err(ReplicatorError::checkpoint(
            "expected MongoDB oplog position",
        ));
    };
    let ts = Timestamp {
        time: *ts_seconds,
        increment: *ts_increment,
    };
    let mut filter = doc! {"ts":ts};
    if let Some(t) = term {
        filter.insert("t", *t);
    }
    if coll
        .find_one(filter)
        .projection(doc! {"ts":1})
        .await
        .map_err(|e| map_mongo_error("check oplog retention", e))?
        .is_none()
    {
        return Err(ReplicatorError::checkpoint(format!(
            "MongoDB oplog no longer contains the saved history at {ts_seconds}:{ts_increment}. Reconcile the target before starting a new copy"
        )));
    }
    Ok(())
}

pub(super) async fn open(
    config: &MongoSourceConfig,
    capacity: usize,
    cancel: CancellationToken,
) -> Result<(SourceStream, Option<SourcePosition>)> {
    let name = validate(config)?.to_owned();
    let prepare = async {
        let client = build_mongo_client(&config.uri, &config.tls).await?;
        let oplog = client.database("local").collection::<Document>("oplog.rs");
        let latest = oplog
            .find_one(doc! {})
            .sort(doc! {"$natural":-1})
            .projection(doc! {"ts":1,"t":1})
            .await
            .map_err(|e| map_mongo_error("capture oplog boundary", e))?
            .ok_or_else(|| {
                ReplicatorError::checkpoint(
                    "MongoDB initial copy needs a replica set with oplog history",
                )
            })?;
        let ts = latest
            .get_timestamp("ts")
            .map_err(|_| ReplicatorError::protocol("MongoDB oplog missing timestamp"))?;
        Ok::<_, ReplicatorError>((
            client.database(&name),
            oplog,
            ts,
            boundary(ts, latest.get_i64("t").ok()),
        ))
    };
    let (db, oplog, ts, position) = tokio::select! {
        _ = cancel.cancelled() => return Err(ReplicatorError::cancelled("MongoDB initial copy cancelled")),
        result = prepare => result?,
    };
    let (tx, rx) = mpsc::channel::<Result<CdcEvent>>(capacity.max(1));
    let collections = config.collections.clone();
    let batch_size = config.batch_size.unwrap_or(256).clamp(1, i32::MAX as u32) as i32;
    let checkpoint = position.clone();
    tokio::spawn(async move {
        let scan = async {
            let mut seq = 0;
            for collection in collections {
                let command = doc! {
                    "find": &collection,
                    "filter": {},
                    "sort": {"_id": 1},
                    "batchSize": batch_size,
                    "readConcern": {"level": "snapshot", "atClusterTime": ts},
                };
                let mut cursor = db
                    .run_cursor_command(command)
                    .await
                    .map_err(|e| map_mongo_error("open snapshot cursor", e))?;
                let ns = format!("{name}.{collection}");
                while let Some(row) = cursor
                    .try_next()
                    .await
                    .map_err(|e| map_mongo_error("read snapshot cursor", e))?
                {
                    seq += 1;
                    let entry = doc! {"ts":ts,"op":"i","ns":&ns,"o":row};
                    let mut event = decode_oplog_doc(
                        &entry,
                        seq,
                        Some(&name),
                        std::slice::from_ref(&collection),
                    )?
                    .pop()
                    .ok_or_else(|| {
                        ReplicatorError::protocol(format!("unsupported snapshot namespace {ns}"))
                    })?;
                    event.position = position.clone();
                    if tx.send(Ok(event)).await.is_err() {
                        return Ok(());
                    }
                }
            }
            ensure_retained(&oplog, &position).await
        };
        tokio::select! {
            _=cancel.cancelled()=>(),
            _=tx.closed()=>(),
            result=scan=>if let Err(err)=result {let _=tx.send(Err(err)).await;},
        }
    });
    Ok((
        SourceStream {
            events: rx,
            ack: Arc::new(NoopAckHandle),
        },
        Some(checkpoint),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mongodb::MongoOplogSource;
    use replicator_core::{CdcSourceReader, EngineKind, SchemaMapper, SnapshotMode};

    fn config() -> MongoSourceConfig {
        MongoSourceConfig {
            uri: "mongodb://localhost".into(),
            database: Some("shop".into()),
            collections: vec!["items".into(), "buyers".into()],
            batch_size: Some(1),
            poll_interval_ms: 100,
            tls: Default::default(),
        }
    }

    #[test]
    fn snapshot_requires_explicit_unambiguous_names() {
        let mut cfg = config();
        assert_eq!(validate(&cfg).unwrap(), "shop");
        for names in [vec![], vec![" "], vec!["a", "a"], vec!["shop.items"]] {
            cfg.collections = names.into_iter().map(String::from).collect();
            assert!(validate(&cfg).is_err());
        }
        cfg.collections = vec!["items".into()];
        cfg.database = None;
        assert!(validate(&cfg).is_err());
    }

    #[tokio::test]
    #[ignore = "requires DEFNEX_TEST_MONGO on a disposable replica set"]
    async fn mongo_live_snapshot_and_resume() {
        let mut cfg = config();
        cfg.uri = std::env::var("DEFNEX_TEST_MONGO").unwrap();
        let name = format!("defnex_scan_{}", chrono::Utc::now().timestamp_micros());
        cfg.database = Some(name.clone());
        let client = build_mongo_client(&cfg.uri, &cfg.tls).await.unwrap();
        let db = client.database(&name);
        db.create_collection("items").await.unwrap();
        db.create_collection("buyers").await.unwrap();
        let items = db.collection::<Document>("items");
        let buyers = db.collection::<Document>("buyers");
        let mapper = SchemaMapper::new(EngineKind::MongoDb, EngineKind::Postgres, vec![]);
        let mut source = MongoOplogSource::from_live(cfg, Arc::new(mapper));
        let token = CancellationToken::new();
        let (mut empty, floor) = source
            .open_snapshot(SnapshotMode::InitialOnly, &[], 1, token.clone())
            .await
            .unwrap()
            .unwrap();
        assert!(empty.events.recv().await.is_none());
        assert!(matches!(
            floor,
            Some(SourcePosition::MongoOplog {
                op_index: u32::MAX,
                ..
            })
        ));
        items
            .insert_many([doc! {"_id":"b"}, doc! {"_id":"a"}, doc! {"_id":"c"}])
            .await
            .unwrap();
        buyers.insert_one(doc! {"_id":"old"}).await.unwrap();
        let (mut scan, position) = source
            .open_snapshot(SnapshotMode::InitialAndCdc, &[], 1, token.clone())
            .await
            .unwrap()
            .unwrap();
        // The capacity-one channel blocks the first collection before the second opens.
        buyers.insert_one(doc! {"_id":"late"}).await.unwrap();
        items.insert_one(doc! {"_id":"later"}).await.unwrap();
        let mut keys = vec![];
        while let Some(event) = scan.events.recv().await {
            let event = event.unwrap();
            assert_eq!(Some(&event.position), position.as_ref());
            keys.push(event.key.to_canonical_doc_id());
        }
        assert_eq!(keys, ["a", "b", "c", "old"]);
        async fn receive(stream: &mut SourceStream) -> CdcEvent {
            tokio::time::timeout(std::time::Duration::from_secs(6), stream.events.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
        }
        let mut cdc = source.start(position, 1, token.clone()).await.unwrap();
        let first = receive(&mut cdc).await;
        let second = receive(&mut cdc).await;
        assert_eq!(first.key.to_canonical_doc_id(), "late");
        assert_eq!(second.key.to_canonical_doc_id(), "later");
        drop(cdc);
        let mut restart = source
            .start(Some(first.position), 1, token.clone())
            .await
            .unwrap();
        let last = receive(&mut restart).await;
        assert_eq!((last.position, last.key), (second.position, second.key));
        let gone = boundary(
            Timestamp {
                time: 1,
                increment: 1,
            },
            None,
        );
        assert!(
            matches!(source.start(Some(gone),1,token.clone()).await,Err(e) if e.kind()==replicator_core::ErrorKind::Checkpoint)
        );
        token.cancel();
        db.drop().await.unwrap();
    }
}
