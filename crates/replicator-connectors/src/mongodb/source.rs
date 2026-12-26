use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bson::{doc, Bson, Document, Timestamp};
use futures::TryStreamExt;
use mongodb::options::{CursorType, FindOptions};
use replicator_core::{
    CdcEvent, CdcSourceReader, EngineKind, MongoSourceConfig, NoopAckHandle, ReplicatorError,
    Result, SchemaMapper, SnapshotMode, SourcePosition, SourceStream, TableMappingConfig,
};
use tokio::sync::{mpsc, Mutex};
use tokio_util::sync::CancellationToken;

use super::oplog::{decode_oplog_doc, OplogStream};
use super::{build_mongo_client, map_mongo_error};

mod snapshot;

/// Native MongoDB Oplog CDC source reader.
///
/// Supports both live MongoDB replica-set tailing (`local.oplog.rs` via `CursorType::TailableAwait`)
/// and deterministic `OplogStream` harnesses sharing the exact same `decode_oplog_doc` decoder and
/// `(ts_seconds, ts_increment, op_index)` checkpoint resume logic.
pub struct MongoOplogSource {
    config: MongoSourceConfig,
    mapper: Arc<SchemaMapper>,
    injected_stream: Mutex<Option<Box<dyn OplogStream>>>,
}

impl MongoOplogSource {
    pub fn from_live(config: MongoSourceConfig, mapper: Arc<SchemaMapper>) -> Self {
        Self {
            config,
            mapper,
            injected_stream: Mutex::new(None),
        }
    }

    pub fn from_oplog_stream(
        config: MongoSourceConfig,
        stream: Box<dyn OplogStream>,
        mapper: Arc<SchemaMapper>,
    ) -> Self {
        Self {
            config,
            mapper,
            injected_stream: Mutex::new(Some(stream)),
        }
    }
}

#[async_trait]
impl CdcSourceReader for MongoOplogSource {
    fn snapshot_identity(&self) -> Result<String> {
        let cfg = &self.config;
        let uri = mongodb::options::ConnectionString::parse(&cfg.uri)
            .map_err(|_| ReplicatorError::config("invalid MongoDB snapshot source"))?;
        Ok(serde_json::to_string(&(
            "mongodb",
            format!("{:?}", uri.host_info),
            uri.replica_set,
            uri.direct_connection,
            uri.default_database,
            uri.credential.map(|c| c.username),
            &cfg.database,
            &cfg.collections,
        ))?)
    }

    fn engine(&self) -> EngineKind {
        EngineKind::MongoDb
    }

    async fn open_snapshot(
        &mut self,
        _mode: SnapshotMode,
        _mappings: &[TableMappingConfig],
        capacity: usize,
        cancel: CancellationToken,
    ) -> Result<Option<(SourceStream, Option<SourcePosition>)>> {
        if self.injected_stream.lock().await.is_some() {
            return Ok(None);
        }
        snapshot::open(&self.config, capacity, cancel)
            .await
            .map(Some)
    }

    async fn start(
        &mut self,
        resume_from: Option<SourcePosition>,
        channel_capacity: usize,
        cancel: CancellationToken,
    ) -> Result<SourceStream> {
        let resume_tuple = match &resume_from {
            Some(SourcePosition::MongoOplog {
                ts_seconds,
                ts_increment,
                op_index,
                ..
            }) => Some((*ts_seconds, *ts_increment, *op_index)),
            Some(other) => {
                return Err(ReplicatorError::fatal(format!(
                    "MongoOplogSource expected MongoOplog checkpoint, got {}",
                    other.engine()
                )));
            }
            None => None,
        };

        let mut stream: Box<dyn OplogStream> =
            if let Some(injected) = self.injected_stream.lock().await.take() {
                injected
            } else {
                let client = build_mongo_client(&self.config.uri, &self.config.tls).await?;
                Box::new(
                    LiveMongoOplogStream::connect(
                        client,
                        self.config.batch_size,
                        self.config.poll_interval_ms,
                        resume_from.as_ref(),
                    )
                    .await?,
                )
            };

        let (tx, rx) = mpsc::channel::<Result<CdcEvent>>(channel_capacity.max(1));
        let filter_db = self.config.database.clone();
        let filter_collections = self.config.collections.clone();
        let _mapper = Arc::clone(&self.mapper);

        tokio::spawn(async move {
            let mut next_seq: u64 = 1;
            let mut last_emitted: Option<(u32, u32, u32)> = resume_tuple;
            loop {
                let next_doc = tokio::select! {
                    _ = cancel.cancelled() => break,
                    res = stream.next_doc() => res,
                };

                match next_doc {
                    Ok(Some(doc)) => {
                        let decoded = match decode_oplog_doc(
                            &doc,
                            next_seq,
                            filter_db.as_deref(),
                            &filter_collections,
                        ) {
                            Ok(evs) => evs,
                            Err(err) => {
                                let _ = tx.send(Err(err)).await;
                                break;
                            }
                        };

                        for mut ev in decoded {
                            let pos_tuple = match ev.position {
                                SourcePosition::MongoOplog {
                                    ts_seconds,
                                    ts_increment,
                                    op_index,
                                    ..
                                } => Some((ts_seconds, ts_increment, op_index)),
                                _ => None,
                            };
                            if let (Some(pos), Some(floor)) = (pos_tuple, last_emitted) {
                                if pos <= floor {
                                    continue;
                                }
                            }

                            ev.seq_in_stream = next_seq;
                            next_seq = next_seq.saturating_add(1);
                            ev.approx_bytes = ev.compute_approx_bytes();

                            tokio::select! {
                                _ = cancel.cancelled() => return,
                                send_res = tx.send(Ok(ev)) => {
                                    if send_res.is_err() {
                                        return;
                                    }
                                }
                            }
                            if let Some(pos) = pos_tuple {
                                last_emitted = Some(pos);
                            }
                        }
                    }
                    Ok(None) => break,
                    Err(err) => {
                        let _ = tx.send(Err(err)).await;
                        break;
                    }
                }
            }
        });

        Ok(SourceStream {
            events: rx,
            ack: Arc::new(NoopAckHandle),
        })
    }
}

struct LiveMongoOplogStream {
    coll: mongodb::Collection<Document>,
    cursor: Option<mongodb::Cursor<Document>>,
    batch_size: Option<u32>,
    poll_interval: Duration,
    last_ts: Option<(u32, u32)>,
    last_term: Option<i64>,
}

impl LiveMongoOplogStream {
    async fn connect(
        client: mongodb::Client,
        batch_size: Option<u32>,
        poll_interval_ms: u64,
        resume: Option<&SourcePosition>,
    ) -> Result<Self> {
        let coll = client.database("local").collection::<Document>("oplog.rs");
        let resume_ts = match resume {
            Some(SourcePosition::MongoOplog {
                ts_seconds,
                ts_increment,
                ..
            }) => Some((*ts_seconds, *ts_increment)),
            _ => None,
        };
        let poll_interval = Duration::from_millis(poll_interval_ms.max(50));
        let cursor = open_tailable_cursor(&coll, resume_ts, batch_size, poll_interval).await?;
        // Confirm history after opening the inclusive cursor so an expired oplog
        // cannot silently fast-forward a restarted job.
        if let Some(position) = resume {
            snapshot::ensure_retained(&coll, position).await?;
        }
        Ok(Self {
            coll,
            cursor: Some(cursor),
            batch_size,
            poll_interval,
            last_ts: resume_ts,
            last_term: match resume {
                Some(SourcePosition::MongoOplog { term, .. }) => *term,
                _ => None,
            },
        })
    }
}

async fn open_tailable_cursor(
    coll: &mongodb::Collection<Document>,
    resume_ts: Option<(u32, u32)>,
    batch_size: Option<u32>,
    poll_interval: Duration,
) -> Result<mongodb::Cursor<Document>> {
    let filter = match resume_ts {
        Some((sec, inc)) => doc! {
            "ts": { "$gte": Timestamp { time: sec, increment: inc } }
        },
        None => doc! {},
    };
    let opts = FindOptions::builder()
        .cursor_type(CursorType::TailableAwait)
        .batch_size(batch_size)
        .max_await_time(poll_interval)
        .build();
    coll.find(filter)
        .with_options(opts)
        .await
        .map_err(|e| map_mongo_error("open local.oplog.rs tailable cursor", e))
}

#[async_trait]
impl OplogStream for LiveMongoOplogStream {
    async fn next_doc(&mut self) -> Result<Option<Document>> {
        loop {
            if self.cursor.is_none() {
                tokio::time::sleep(self.poll_interval).await;
                let cursor = open_tailable_cursor(
                    &self.coll,
                    self.last_ts,
                    self.batch_size,
                    self.poll_interval,
                )
                .await?;
                if let Some((time, increment)) = self.last_ts {
                    let position = SourcePosition::MongoOplog {
                        ts_seconds: time,
                        ts_increment: increment,
                        op_index: 0,
                        term: self.last_term,
                    };
                    snapshot::ensure_retained(&self.coll, &position).await?;
                }
                self.cursor = Some(cursor);
            }

            let cursor = self.cursor.as_mut().expect("cursor initialized");
            match cursor.try_next().await {
                Ok(Some(doc)) => {
                    if let Some(Bson::Timestamp(ts)) = doc.get("ts") {
                        self.last_ts = Some((ts.time, ts.increment));
                        self.last_term = doc.get_i64("t").ok();
                    }
                    return Ok(Some(doc));
                }
                Ok(None) => {
                    // Tailable cursor closed (e.g. empty capped collection or step-down); reopen.
                    self.cursor = None;
                }
                Err(err) => {
                    self.cursor = None;
                    return Err(map_mongo_error("read local.oplog.rs cursor", err));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;
    use replicator_core::TlsConfig;

    struct ReplayedOplogStream {
        docs: VecDeque<Document>,
    }

    #[async_trait]
    impl OplogStream for ReplayedOplogStream {
        async fn next_doc(&mut self) -> Result<Option<Document>> {
            Ok(self.docs.pop_front())
        }
    }

    #[tokio::test]
    async fn mongo_source_skips_replayed_last_emitted_entries_on_reopen() {
        let doc1 = doc! {
            "ts": Timestamp { time: 100, increment: 1 },
            "t": 1_i64,
            "op": "i",
            "ns": "app.users",
            "o": { "_id": "u1", "name": "Alice" }
        };
        let doc2 = doc! {
            "ts": Timestamp { time: 100, increment: 2 },
            "t": 1_i64,
            "op": "i",
            "ns": "app.users",
            "o": { "_id": "u2", "name": "Bob" }
        };
        // Simulated cursor reopen with $gte replaying doc1 and doc2 before doc3
        let stream = ReplayedOplogStream {
            docs: VecDeque::from([
                doc1.clone(),
                doc2.clone(),
                doc1,
                doc2,
                doc! {
                    "ts": Timestamp { time: 100, increment: 3 },
                    "t": 1_i64,
                    "op": "i",
                    "ns": "app.users",
                    "o": { "_id": "u3", "name": "Carol" }
                },
            ]),
        };

        let cfg = MongoSourceConfig {
            uri: "mongodb://localhost:27017".to_string(),
            database: Some("app".to_string()),
            collections: vec!["users".to_string()],
            batch_size: None,
            poll_interval_ms: 50,
            tls: TlsConfig::default(),
        };
        let mapper = Arc::new(SchemaMapper::new(
            EngineKind::MongoDb,
            EngineKind::MongoDb,
            vec![],
        ));
        let mut src = MongoOplogSource::from_oplog_stream(cfg, Box::new(stream), mapper);
        let cancel = CancellationToken::new();
        let mut out = src.start(None, 16, cancel).await.unwrap();

        let mut ids = Vec::new();
        while let Some(ev) = out.events.recv().await {
            ids.push(ev.unwrap().key.to_canonical_doc_id());
        }
        assert_eq!(ids, vec!["u1", "u2", "u3"]);
    }
}
