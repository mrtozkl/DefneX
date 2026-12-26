pub mod config;
pub mod error;
pub mod mapping;
pub mod model;
pub mod pacing;
pub mod protected;
pub mod retry;
pub mod secrets;
pub mod traits;
pub mod workspace;

pub use config::{
    CheckpointConfig, CouchbaseSourceConfig, CouchbaseTargetConfig, DlqConfig, EngineConfig,
    IcebergSourceConfig, IcebergTargetConfig, KafkaSourceConfig, KafkaTargetConfig,
    MaskingRuleConfig, MaskingStrategy, MongoSourceConfig, MongoTargetConfig, MssqlSourceConfig,
    MssqlTargetConfig, OracleSourceConfig, OracleTargetConfig, PipelineConfig,
    PolarisCatalogConfig, PostgresSourceConfig, PostgresTargetConfig, S3SourceConfig,
    S3TargetConfig, SnapshotMode, SourceConfig, TableMappingConfig, TargetConfig, TlsConfig,
};
pub use error::{ErrorKind, ReplicatorError, Result};
pub use mapping::{MappedBatch, MappedChangeOp, MappedRecord, MappingDirection, SchemaMapper};
pub use model::{
    format_pg_lsn, parse_pg_lsn, quote_ident, quote_mssql_ident, quote_oracle_ident,
    quote_pg_ident, quote_qualified_ident, CanonicalValue, CdcEvent, ChangeOp, DataModel,
    EngineKind, EntityRef, IcebergCursor, RecordKey, ReplicationBatch, SourcePosition, SqlDialect,
    VBucketCursor,
};
pub use retry::{retry_async, RetryPolicy};
pub use secrets::{
    format_env_file, parse_env_file, render_k8s_manifests, resolve_placeholders, MASKED_SECRET,
};
pub use traits::{
    AckHandle, AtomicWrite, BatchApplyOutcome, CdcSourceReader, CheckpointRecord, CheckpointStore,
    NoopAckHandle, SourceStream, SourceTransaction, TargetWriter, TransactionSpill,
    CHECKPOINT_SCHEMA_VERSION,
};
pub use workspace::{
    DatabaseDefinition, JobDefinition, JobSourceOptions, JobTargetOptions, WorkspaceConfig,
};

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashSet};
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use tokio_util::sync::CancellationToken;

    use super::*;

    #[test]
    fn record_key_canonical_doc_id_is_collision_free() {
        let mut f1 = BTreeMap::new();
        f1.insert("a".to_string(), CanonicalValue::String("1&b=2".to_string()));
        f1.insert("c".to_string(), CanonicalValue::String("3".to_string()));
        let k1 = RecordKey::from_fields(f1);

        let mut f2 = BTreeMap::new();
        f2.insert("a".to_string(), CanonicalValue::String("1".to_string()));
        f2.insert("b".to_string(), CanonicalValue::String("2&c=3".to_string()));
        let k2 = RecordKey::from_fields(f2);

        let mut f3 = BTreeMap::new();
        f3.insert(
            "a=1&b".to_string(),
            CanonicalValue::String("2|c/3%4".to_string()),
        );
        let k3 = RecordKey::from_fields(f3);

        let mut f4 = BTreeMap::new();
        f4.insert(
            "k".to_string(),
            CanonicalValue::String("a=1&b=2".to_string()),
        );
        let k4 = RecordKey::from_fields(f4);

        let mut f5 = BTreeMap::new();
        f5.insert("a".to_string(), CanonicalValue::String("1".to_string()));
        f5.insert("b".to_string(), CanonicalValue::String("2".to_string()));
        let k5 = RecordKey::from_fields(f5);

        let ids = [
            k1.to_canonical_doc_id(),
            k2.to_canonical_doc_id(),
            k3.to_canonical_doc_id(),
            k4.to_canonical_doc_id(),
            k5.to_canonical_doc_id(),
        ];
        let unique: HashSet<&String> = ids.iter().collect();
        assert_eq!(
            unique.len(),
            ids.len(),
            "canonical doc IDs collided: {ids:?}"
        );

        // Single safe scalar remains human-readable
        let mut single = BTreeMap::new();
        single.insert("id".to_string(), CanonicalValue::Int64(42));
        assert_eq!(RecordKey::from_fields(single).to_canonical_doc_id(), "42");

        // Explicit document_id takes precedence
        let explicit = RecordKey::from_document_id("65f1a2b3c4d5e6f708192a3b");
        assert_eq!(explicit.to_canonical_doc_id(), "65f1a2b3c4d5e6f708192a3b");
    }

    #[test]
    fn sql_identifier_quoting_handles_embedded_quotes_and_schemas() {
        assert_eq!(quote_pg_ident("users"), "\"users\"");
        assert_eq!(quote_pg_ident("weird\"col"), "\"weird\"\"col\"");
        assert_eq!(quote_oracle_ident("ORDERS"), "\"ORDERS\"");
        assert_eq!(quote_mssql_ident("my]col"), "[my]]col]");
        assert_eq!(
            quote_qualified_ident(SqlDialect::Postgres, Some("public"), "orders"),
            "\"public\".\"orders\""
        );
        assert_eq!(
            quote_qualified_ident(SqlDialect::Mssql, Some("dbo"), "orders]2"),
            "[dbo].[orders]]2]"
        );
        assert_eq!(
            quote_qualified_ident(SqlDialect::Oracle, None, "EMP"),
            "\"EMP\""
        );
    }

    #[test]
    fn source_position_merge_watermark_all_engines() {
        // PostgresLsn
        let mut pg = SourcePosition::PostgresLsn {
            commit_lsn: 0x0000_0001_0000_0100,
            op_seq_in_tx: 1,
            slot: "slot_a".to_string(),
        };
        let pg_older = SourcePosition::PostgresLsn {
            commit_lsn: 0x0000_0001_0000_0050,
            op_seq_in_tx: 9,
            slot: "slot_a".to_string(),
        };
        let pg_same_lsn_newer_op = SourcePosition::PostgresLsn {
            commit_lsn: 0x0000_0001_0000_0100,
            op_seq_in_tx: 3,
            slot: "slot_a".to_string(),
        };
        pg.merge_watermark(&pg_older).unwrap();
        assert_eq!(
            pg,
            SourcePosition::PostgresLsn {
                commit_lsn: 0x0000_0001_0000_0100,
                op_seq_in_tx: 1,
                slot: "slot_a".to_string(),
            }
        );
        pg.merge_watermark(&pg_same_lsn_newer_op).unwrap();
        assert_eq!(pg, pg_same_lsn_newer_op);
        assert_eq!(pg.format_pg_lsn_str().as_deref(), Some("1/00000100"));
        assert_eq!(parse_pg_lsn("1/00000100").unwrap(), 0x0000_0001_0000_0100);

        // MongoOplog (orders by ts_seconds, ts_increment, op_index)
        let mut mongo = SourcePosition::MongoOplog {
            ts_seconds: 1700000000,
            ts_increment: 2,
            op_index: 0,
            term: Some(1),
        };
        mongo
            .merge_watermark(&SourcePosition::MongoOplog {
                ts_seconds: 1700000000,
                ts_increment: 2,
                op_index: 4,
                term: Some(1),
            })
            .unwrap();
        assert_eq!(
            mongo,
            SourcePosition::MongoOplog {
                ts_seconds: 1700000000,
                ts_increment: 2,
                op_index: 4,
                term: Some(1),
            }
        );

        // MssqlLsn (binary(10) lexicographic)
        let mut mssql = SourcePosition::MssqlLsn {
            start_lsn: vec![0, 0, 0, 1, 0, 0, 0, 2, 0, 1],
            seqval: vec![0, 0, 0, 1, 0, 0, 0, 2, 0, 1],
        };
        let mssql_next = SourcePosition::MssqlLsn {
            start_lsn: vec![0, 0, 0, 1, 0, 0, 0, 2, 0, 1],
            seqval: vec![0, 0, 0, 1, 0, 0, 0, 2, 0, 5],
        };
        mssql.merge_watermark(&mssql_next).unwrap();
        assert_eq!(mssql, mssql_next);

        // OracleScn (monotonic commit_scn/rs_id/ssn, latest min_active_scn preserved)
        let mut oracle = SourcePosition::OracleScn {
            commit_scn: 1000,
            min_active_scn: 950,
            rs_id: "0x0001.0002.0003".to_string(),
            ssn: 10,
        };
        oracle
            .merge_watermark(&SourcePosition::OracleScn {
                commit_scn: 1050,
                min_active_scn: 1020,
                rs_id: "0x0001.0002.0004".to_string(),
                ssn: 1,
            })
            .unwrap();
        assert_eq!(
            oracle,
            SourcePosition::OracleScn {
                commit_scn: 1050,
                min_active_scn: 1020,
                rs_id: "0x0001.0002.0004".to_string(),
                ssn: 1,
            }
        );

        // CouchbaseDcp (per-vBucket merge never discards another vBucket's progress)
        let mut cb_map = BTreeMap::new();
        cb_map.insert(
            0,
            VBucketCursor {
                vbucket_uuid: 111,
                seqno: 10,
                snapshot_start: 1,
                snapshot_end: 20,
            },
        );
        let mut cb = SourcePosition::CouchbaseDcp { vbuckets: cb_map };

        let mut next_map = BTreeMap::new();
        next_map.insert(
            7,
            VBucketCursor {
                vbucket_uuid: 222,
                seqno: 42,
                snapshot_start: 40,
                snapshot_end: 50,
            },
        );
        cb.merge_watermark(&SourcePosition::CouchbaseDcp { vbuckets: next_map })
            .unwrap();

        let mut older_vb0 = BTreeMap::new();
        older_vb0.insert(
            0,
            VBucketCursor {
                vbucket_uuid: 111,
                seqno: 5,
                snapshot_start: 1,
                snapshot_end: 10,
            },
        );
        cb.merge_watermark(&SourcePosition::CouchbaseDcp {
            vbuckets: older_vb0,
        })
        .unwrap();

        match cb {
            SourcePosition::CouchbaseDcp { vbuckets } => {
                assert_eq!(vbuckets.len(), 2);
                assert_eq!(vbuckets.get(&0).unwrap().seqno, 10);
                assert_eq!(vbuckets.get(&7).unwrap().seqno, 42);
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn schema_mapper_r2r_case_insensitive_columns_and_renames() {
        let mut renames = BTreeMap::new();
        renames.insert("CUST_ID".to_string(), "customer_id".to_string());
        renames.insert("FULL_NAME".to_string(), "full_name".to_string());

        let rule = TableMappingConfig {
            source_namespace: Some("HR".to_string()),
            source_name: "CUSTOMERS".to_string(),
            target_namespace: Some("public".to_string()),
            target_name: "customers".to_string(),
            key_columns: vec!["customer_id".to_string()],
            column_renames: renames,
            ..Default::default()
        };

        let mapper = SchemaMapper::new(EngineKind::Oracle, EngineKind::Postgres, vec![rule]);
        assert_eq!(mapper.direction(), MappingDirection::R2R);

        let mut key_fields = BTreeMap::new();
        key_fields.insert("cust_id".to_string(), CanonicalValue::Int64(7));
        let mut after = BTreeMap::new();
        after.insert("cust_id".to_string(), CanonicalValue::Int64(7));
        after.insert(
            "full_name".to_string(),
            CanonicalValue::String("Ada".to_string()),
        );
        after.insert(
            "meta".to_string(),
            CanonicalValue::Document(BTreeMap::from([(
                "tier".to_string(),
                CanonicalValue::String("gold".to_string()),
            )])),
        );

        let event = CdcEvent {
            seq_in_stream: 1,
            engine: EngineKind::Oracle,
            entity: EntityRef::new(Some("hr"), "customers"),
            key: RecordKey::from_fields(key_fields),
            op: ChangeOp::Insert { after },
            position: SourcePosition::OracleScn {
                commit_scn: 100,
                min_active_scn: 90,
                rs_id: "r1".to_string(),
                ssn: 1,
            },
            event_time_micros: None,
            approx_bytes: 0,
        };

        let mapped = mapper.map_event(&event).unwrap();
        assert_eq!(
            mapped.target_entity,
            EntityRef::new(Some("public"), "customers")
        );
        assert_eq!(
            mapped.key.fields.get("customer_id"),
            Some(&CanonicalValue::Int64(7))
        );
        match mapped.op {
            MappedChangeOp::Insert { after } => {
                assert_eq!(
                    after.get("full_name"),
                    Some(&CanonicalValue::String("Ada".to_string()))
                );
                assert_eq!(
                    after.get("meta"),
                    Some(&CanonicalValue::String("{\"tier\":\"gold\"}".to_string()))
                );
            }
            _ => panic!("expected Insert"),
        }
    }

    #[test]
    fn schema_mapper_d2d_preserves_nested_docs_unsets_and_key_only_delete() {
        let mapper = SchemaMapper::new(EngineKind::MongoDb, EngineKind::Couchbase, vec![]);
        assert_eq!(mapper.direction(), MappingDirection::D2D);

        let update_event = CdcEvent {
            seq_in_stream: 2,
            engine: EngineKind::MongoDb,
            entity: EntityRef::new(Some("app"), "users"),
            key: RecordKey::from_document_id("65f1a2b3c4d5e6f708192a3b"),
            op: ChangeOp::Update {
                before: None,
                after: BTreeMap::from([(
                    "profile".to_string(),
                    CanonicalValue::Document(BTreeMap::from([(
                        "city".to_string(),
                        CanonicalValue::String("Ankara".to_string()),
                    )])),
                )]),
                unset_fields: vec!["legacy_flag".to_string()],
                is_partial_diff: true,
            },
            position: SourcePosition::MongoOplog {
                ts_seconds: 10,
                ts_increment: 1,
                op_index: 0,
                term: None,
            },
            event_time_micros: None,
            approx_bytes: 0,
        };

        let mapped_upd = mapper.map_event(&update_event).unwrap();
        assert_eq!(mapped_upd.document_id, "65f1a2b3c4d5e6f708192a3b");
        match mapped_upd.op {
            MappedChangeOp::Update {
                after,
                unset_fields,
                is_partial_diff,
                ..
            } => {
                assert!(is_partial_diff);
                assert_eq!(unset_fields, vec!["legacy_flag".to_string()]);
                assert!(matches!(
                    after.get("profile"),
                    Some(CanonicalValue::Document(_))
                ));
            }
            _ => panic!("expected Update"),
        }

        let delete_event = CdcEvent {
            seq_in_stream: 3,
            engine: EngineKind::MongoDb,
            entity: EntityRef::new(Some("app"), "users"),
            key: RecordKey::from_document_id("doc-99"),
            op: ChangeOp::Delete { before: None },
            position: SourcePosition::MongoOplog {
                ts_seconds: 10,
                ts_increment: 2,
                op_index: 0,
                term: None,
            },
            event_time_micros: None,
            approx_bytes: 0,
        };
        let mapped_del = mapper.map_event(&delete_event).unwrap();
        assert_eq!(mapped_del.document_id, "doc-99");
        assert!(matches!(
            mapped_del.op,
            MappedChangeOp::Delete { before: None }
        ));
    }

    #[test]
    fn schema_mapper_r2d_unflattens_dot_paths_and_embeds_doc_id() {
        let rule = TableMappingConfig {
            source_namespace: Some("public".to_string()),
            source_name: "orders".to_string(),
            target_namespace: Some("ecommerce".to_string()),
            target_name: "orders".to_string(),
            unflatten_dot_paths: true,
            unflatten_separator: Some(".".to_string()),
            embed_cdc_meta: true,
            ..Default::default()
        };

        let mapper = SchemaMapper::new(EngineKind::Postgres, EngineKind::MongoDb, vec![rule]);
        assert_eq!(mapper.direction(), MappingDirection::R2D);

        let event = CdcEvent {
            seq_in_stream: 10,
            engine: EngineKind::Postgres,
            entity: EntityRef::new(Some("public"), "orders"),
            key: RecordKey::from_fields(BTreeMap::from([(
                "order_id".to_string(),
                CanonicalValue::Int64(123),
            )])),
            op: ChangeOp::Insert {
                after: BTreeMap::from([
                    ("order_id".to_string(), CanonicalValue::Int64(123)),
                    (
                        "shipping.city".to_string(),
                        CanonicalValue::String("Istanbul".to_string()),
                    ),
                    (
                        "shipping.zip".to_string(),
                        CanonicalValue::String("34000".to_string()),
                    ),
                ]),
            },
            position: SourcePosition::PostgresLsn {
                commit_lsn: 512,
                op_seq_in_tx: 0,
                slot: "rep_slot".to_string(),
            },
            event_time_micros: Some(1_700_000_000_000_000),
            approx_bytes: 0,
        };

        let mapped = mapper.map_event(&event).unwrap();
        assert_eq!(mapped.document_id, "123");
        match mapped.op {
            MappedChangeOp::Insert { after } => {
                assert_eq!(
                    after.get("_id"),
                    Some(&CanonicalValue::String("123".to_string()))
                );
                let shipping = match after.get("shipping") {
                    Some(CanonicalValue::Document(m)) => m,
                    other => panic!("expected nested shipping document, got {other:?}"),
                };
                assert_eq!(
                    shipping.get("city"),
                    Some(&CanonicalValue::String("Istanbul".to_string()))
                );
                assert!(after.contains_key("_cdc_meta"));
            }
            _ => panic!("expected Insert"),
        }
    }

    #[test]
    fn schema_mapper_d2r_flattens_overflows_unsets_and_key_only_deletes() {
        let rule = TableMappingConfig {
            source_namespace: Some("app".to_string()),
            source_name: "users".to_string(),
            target_namespace: Some("public".to_string()),
            target_name: "users".to_string(),
            doc_id_column: Some("doc_id".to_string()),
            flatten_separator: Some("_".to_string()),
            max_flatten_depth: Some(2),
            mapped_columns: vec![
                "doc_id".to_string(),
                "name".to_string(),
                "addr_city".to_string(),
                "legacy".to_string(),
            ],
            overflow_json_column: Some("payload_json".to_string()),
            ..Default::default()
        };

        let mapper = SchemaMapper::new(EngineKind::MongoDb, EngineKind::Postgres, vec![rule]);
        assert_eq!(mapper.direction(), MappingDirection::D2R);

        let insert_ev = CdcEvent {
            seq_in_stream: 1,
            engine: EngineKind::MongoDb,
            entity: EntityRef::new(Some("app"), "users"),
            key: RecordKey::from_document_id("u-1"),
            op: ChangeOp::Insert {
                after: BTreeMap::from([
                    (
                        "name".to_string(),
                        CanonicalValue::String("Grace".to_string()),
                    ),
                    (
                        "addr".to_string(),
                        CanonicalValue::Document(BTreeMap::from([
                            (
                                "city".to_string(),
                                CanonicalValue::String("NYC".to_string()),
                            ),
                            (
                                "geo".to_string(),
                                CanonicalValue::Document(BTreeMap::from([(
                                    "lat".to_string(),
                                    CanonicalValue::Float64(40.7),
                                )])),
                            ),
                        ])),
                    ),
                    (
                        "tags".to_string(),
                        CanonicalValue::Array(vec![CanonicalValue::String("admin".to_string())]),
                    ),
                    ("extra".to_string(), CanonicalValue::Bool(true)),
                ]),
            },
            position: SourcePosition::MongoOplog {
                ts_seconds: 1,
                ts_increment: 1,
                op_index: 0,
                term: None,
            },
            event_time_micros: None,
            approx_bytes: 0,
        };

        let mapped_ins = mapper.map_event(&insert_ev).unwrap();
        match mapped_ins.op {
            MappedChangeOp::Insert { after } => {
                assert_eq!(
                    after.get("doc_id"),
                    Some(&CanonicalValue::String("u-1".to_string()))
                );
                assert_eq!(
                    after.get("addr_city"),
                    Some(&CanonicalValue::String("NYC".to_string()))
                );
                let overflow_str = after
                    .get("payload_json")
                    .and_then(|v| v.as_str())
                    .expect("overflow_json_column populated");
                let parsed: serde_json::Value = serde_json::from_str(overflow_str).unwrap();
                assert_eq!(parsed["extra"], serde_json::Value::Bool(true));
                assert_eq!(parsed["tags"][0], "admin");
                assert_eq!(parsed["addr_geo"]["lat"], 40.7);
            }
            _ => panic!("expected Insert"),
        }

        // Partial update with unset_fields sets mapped relational column to Null
        let upd_ev = CdcEvent {
            seq_in_stream: 2,
            engine: EngineKind::MongoDb,
            entity: EntityRef::new(Some("app"), "users"),
            key: RecordKey::from_document_id("u-1"),
            op: ChangeOp::Update {
                before: None,
                after: BTreeMap::from([(
                    "addr".to_string(),
                    CanonicalValue::Document(BTreeMap::from([(
                        "city".to_string(),
                        CanonicalValue::String("Boston".to_string()),
                    )])),
                )]),
                unset_fields: vec!["legacy".to_string()],
                is_partial_diff: true,
            },
            position: SourcePosition::MongoOplog {
                ts_seconds: 1,
                ts_increment: 2,
                op_index: 0,
                term: None,
            },
            event_time_micros: None,
            approx_bytes: 0,
        };
        let mapped_upd = mapper.map_event(&upd_ev).unwrap();
        match mapped_upd.op {
            MappedChangeOp::Update {
                after,
                unset_fields,
                is_partial_diff,
                ..
            } => {
                assert!(is_partial_diff);
                assert_eq!(unset_fields, vec!["legacy".to_string()]);
                assert_eq!(after.get("legacy"), Some(&CanonicalValue::Null));
                assert_eq!(
                    after.get("addr_city"),
                    Some(&CanonicalValue::String("Boston".to_string()))
                );
            }
            _ => panic!("expected Update"),
        }

        // Key-only delete constructs relational delete key from doc_id
        let del_ev = CdcEvent {
            seq_in_stream: 3,
            engine: EngineKind::MongoDb,
            entity: EntityRef::new(Some("app"), "users"),
            key: RecordKey::from_document_id("u-1"),
            op: ChangeOp::Delete { before: None },
            position: SourcePosition::MongoOplog {
                ts_seconds: 1,
                ts_increment: 3,
                op_index: 0,
                term: None,
            },
            event_time_micros: None,
            approx_bytes: 0,
        };
        let mapped_del = mapper.map_event(&del_ev).unwrap();
        assert_eq!(
            mapped_del.key.fields.get("doc_id"),
            Some(&CanonicalValue::String("u-1".to_string()))
        );
        assert!(matches!(
            mapped_del.op,
            MappedChangeOp::Delete { before: None }
        ));
    }

    #[test]
    fn pipeline_config_from_toml_str_validates_valid_and_invalid_configs() {
        let valid_toml = r#"
pipeline_id = "pg-to-mongo"

[engine]
batch_size = 250
batch_timeout_ms = 100
channel_capacity = 1024
max_batch_bytes = 4194304
flush_on_shutdown = true
max_retries = 3
retry_initial_ms = 50
retry_max_ms = 1000

[checkpoint]
path = "checkpoints/pg_to_mongo.json"

[source]
engine = "postgres"
connection_string = "host=localhost port=5432 dbname=app user=rep password=secret"
slot_name = "rep_slot"
publication_name = "rep_pub"

[target]
engine = "mongodb"
uri = "mongodb://localhost:27017"
database = "analytics"

[[mappings]]
source_namespace = "public"
source_name = "orders"
target_namespace = "analytics"
target_name = "orders"
unflatten_dot_paths = true
"#;
        let cfg = PipelineConfig::from_toml_str(valid_toml).unwrap();
        assert_eq!(cfg.source_engine(), EngineKind::Postgres);
        assert_eq!(cfg.target_engine(), EngineKind::MongoDb);
        assert_eq!(cfg.engine.batch_size, 250);

        let invalid_batch_zero = valid_toml.replace("batch_size = 250", "batch_size = 0");
        let err = PipelineConfig::from_toml_str(&invalid_batch_zero).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Config);

        let invalid_retry_bounds =
            valid_toml.replace("retry_initial_ms = 50", "retry_initial_ms = 5000");
        let err = PipelineConfig::from_toml_str(&invalid_retry_bounds).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Config);

        let invalid_empty_pipeline = valid_toml.replace("pg-to-mongo", "   ");
        let err = PipelineConfig::from_toml_str(&invalid_empty_pipeline).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Config);
    }

    #[tokio::test]
    async fn retry_policy_retries_transient_and_stops_on_fatal_or_cancel() {
        let policy = RetryPolicy {
            max_retries: 3,
            initial_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(4),
            backoff_factor: 2.0,
        };
        assert_eq!(policy.delay_for_attempt(0), Duration::from_millis(1));
        assert_eq!(policy.delay_for_attempt(1), Duration::from_millis(2));
        assert_eq!(policy.delay_for_attempt(2), Duration::from_millis(4));
        assert_eq!(policy.delay_for_attempt(3), Duration::from_millis(4));

        // Succeeds after 2 transient errors
        let attempts = Arc::new(AtomicU32::new(0));
        let attempts_c = Arc::clone(&attempts);
        let res = retry_async(&policy, None, move || {
            let c = Arc::clone(&attempts_c);
            async move {
                let n = c.fetch_add(1, Ordering::SeqCst);
                if n < 2 {
                    Err(ReplicatorError::transient("temporary glitch"))
                } else {
                    Ok(99_u32)
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(res, 99);
        assert_eq!(attempts.load(Ordering::SeqCst), 3);

        // Fatal error does not retry
        let fatal_attempts = Arc::new(AtomicU32::new(0));
        let fatal_c = Arc::clone(&fatal_attempts);
        let err = retry_async(&policy, None, move || {
            let c = Arc::clone(&fatal_c);
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Err::<u32, _>(ReplicatorError::fatal("constraint violation"))
            }
        })
        .await
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Fatal);
        assert_eq!(fatal_attempts.load(Ordering::SeqCst), 1);

        // Cancellation interrupts promptly
        let cancel = CancellationToken::new();
        cancel.cancel();
        let err = retry_async(&policy, Some(&cancel), || async {
            Ok::<u32, ReplicatorError>(1)
        })
        .await
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Cancelled);
    }

    #[test]
    fn record_key_to_pk_map_and_position_mismatch() {
        let mut fields = BTreeMap::new();
        fields.insert("USER_ID".to_string(), CanonicalValue::Int64(55));
        let rk = RecordKey::from_fields(fields);
        let pk_map = rk.to_pk_map(&["user_id".to_string()]).unwrap();
        assert_eq!(pk_map.get("user_id"), Some(&CanonicalValue::Int64(55)));

        let doc_rk = RecordKey::from_document_id("doc-abc");
        let doc_pk = doc_rk.to_pk_map(&["doc_id".to_string()]).unwrap();
        assert_eq!(
            doc_pk.get("doc_id"),
            Some(&CanonicalValue::String("doc-abc".to_string()))
        );

        let missing = rk.to_pk_map(&["nonexistent".to_string()]).unwrap_err();
        assert_eq!(missing.kind(), ErrorKind::Mapping);

        let mut pg = SourcePosition::PostgresLsn {
            commit_lsn: 10,
            op_seq_in_tx: 0,
            slot: "s".to_string(),
        };
        let oracle = SourcePosition::OracleScn {
            commit_scn: 10,
            min_active_scn: 10,
            rs_id: "r".to_string(),
            ssn: 1,
        };
        assert_eq!(
            pg.merge_watermark(&oracle).unwrap_err().kind(),
            ErrorKind::Fatal
        );
    }

    #[test]
    fn schema_mapper_wildcard_and_unmapped_error() {
        let wildcard = TableMappingConfig {
            source_namespace: Some("dbo".to_string()),
            source_name: "*".to_string(),
            target_namespace: Some("public".to_string()),
            target_name: "*".to_string(),
            ..Default::default()
        };
        let mapper = SchemaMapper::new(EngineKind::Mssql, EngineKind::Postgres, vec![wildcard]);

        let matched_ev = CdcEvent {
            seq_in_stream: 1,
            engine: EngineKind::Mssql,
            entity: EntityRef::new(Some("DBO"), "Invoices"),
            key: RecordKey::from_fields(BTreeMap::from([(
                "id".to_string(),
                CanonicalValue::Int64(1),
            )])),
            op: ChangeOp::Delete { before: None },
            position: SourcePosition::MssqlLsn {
                start_lsn: vec![0; 10],
                seqval: vec![0; 10],
            },
            event_time_micros: None,
            approx_bytes: 0,
        };
        let mapped = mapper.map_event(&matched_ev).unwrap();
        assert_eq!(
            mapped.target_entity,
            EntityRef::new(Some("public"), "Invoices")
        );

        let unmatched_ev = CdcEvent {
            entity: EntityRef::new(Some("sales"), "Other"),
            ..matched_ev
        };
        assert_eq!(
            mapper.map_event(&unmatched_ev).unwrap_err().kind(),
            ErrorKind::Mapping
        );
    }

    #[test]
    fn pipeline_config_validates_all_engine_variants() {
        let mssql_to_cb = r#"
pipeline_id = "mssql-to-cb"

[checkpoint]
path = "cp.json"

[source]
engine = "mssql"
host = "127.0.0.1"
database = "OrdersDb"
username = "sa"
password = "Secret!"
capture_instances = ["dbo_orders"]

[target]
engine = "couchbase"
connection_string = "couchbase://127.0.0.1"
bucket = "orders"
username = "admin"
password = "Secret!"
"#;
        let cfg = PipelineConfig::from_toml_str(mssql_to_cb).unwrap();
        assert_eq!(cfg.source_engine(), EngineKind::Mssql);
        assert_eq!(cfg.target_engine(), EngineKind::Couchbase);

        let oracle_to_mssql = r#"
pipeline_id = "oracle-to-mssql"

[checkpoint]
path = "cp2.json"

[source]
engine = "oracle"
host = "127.0.0.1"
service_name = "FREEPDB1"
username = "system"
password = "Secret!"

[target]
engine = "mssql"
host = "127.0.0.1"
database = "TargetDb"
username = "sa"
password = "Secret!"
max_params_per_stmt = 1800
"#;
        let cfg2 = PipelineConfig::from_toml_str(oracle_to_mssql).unwrap();
        assert_eq!(cfg2.source_engine(), EngineKind::Oracle);
        assert_eq!(cfg2.target_engine(), EngineKind::Mssql);

        let bad_mssql_params =
            oracle_to_mssql.replace("max_params_per_stmt = 1800", "max_params_per_stmt = 2100");
        assert_eq!(
            PipelineConfig::from_toml_str(&bad_mssql_params)
                .unwrap_err()
                .kind(),
            ErrorKind::Config
        );
    }

    #[test]
    fn checkpoint_record_json_roundtrip_all_source_positions() {
        let mut vbuckets = BTreeMap::new();
        vbuckets.insert(
            0,
            VBucketCursor {
                vbucket_uuid: 123456,
                seqno: 42,
                snapshot_start: 10,
                snapshot_end: 50,
            },
        );
        vbuckets.insert(
            1023,
            VBucketCursor {
                vbucket_uuid: 999999,
                seqno: 7,
                snapshot_start: 1,
                snapshot_end: 10,
            },
        );

        let positions = vec![
            SourcePosition::PostgresLsn {
                commit_lsn: 0x0000_0001_0000_0100,
                op_seq_in_tx: 3,
                slot: "rep_slot".to_string(),
            },
            SourcePosition::MongoOplog {
                ts_seconds: 1700000000,
                ts_increment: 2,
                op_index: 1,
                term: Some(5),
            },
            SourcePosition::MssqlLsn {
                start_lsn: vec![0, 0, 0, 1, 0, 0, 0, 2, 0, 1],
                seqval: vec![0, 0, 0, 1, 0, 0, 0, 2, 0, 3],
            },
            SourcePosition::OracleScn {
                commit_scn: 5000,
                min_active_scn: 4900,
                rs_id: "0x0001.0002.0003".to_string(),
                ssn: 9,
            },
            SourcePosition::CouchbaseDcp { vbuckets },
        ];

        for (idx, pos) in positions.into_iter().enumerate() {
            let rec = CheckpointRecord {
                schema_version: CHECKPOINT_SCHEMA_VERSION,
                pipeline_id: format!("pipe-{idx}"),
                batch_seq: (idx as u64) + 1,
                position: pos,
                events_applied: 100,
                updated_at_epoch_ms: 1_700_000_000_000,
                crc32: 0xDEADBEEF,
            };
            let bytes = serde_json::to_vec(&rec).unwrap();
            let decoded: CheckpointRecord = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(decoded, rec);
        }
    }

    #[test]
    fn schema_mapper_r2r_normalizes_key_and_mapped_column_casing() {
        let rule = TableMappingConfig {
            source_namespace: Some("HR".into()),
            source_name: "CUSTOMERS".into(),
            target_namespace: Some("public".into()),
            target_name: "customers".into(),
            key_columns: vec!["id".into()],
            mapped_columns: vec!["id".into(), "full_name".into()],
            drop_unmapped_columns: true,
            ..Default::default()
        };
        let mapper = SchemaMapper::new(EngineKind::Oracle, EngineKind::Postgres, vec![rule]);

        let ev = CdcEvent {
            seq_in_stream: 1,
            engine: EngineKind::Oracle,
            entity: EntityRef::new(Some("HR"), "CUSTOMERS"),
            key: RecordKey::from_fields(BTreeMap::from([("ID".into(), CanonicalValue::Int64(9))])),
            op: ChangeOp::Update {
                before: Some(BTreeMap::from([
                    ("ID".into(), CanonicalValue::Int64(9)),
                    ("FULL_NAME".into(), CanonicalValue::String("Old".into())),
                    ("IGNORED".into(), CanonicalValue::String("x".into())),
                ])),
                after: BTreeMap::from([
                    ("ID".into(), CanonicalValue::Int64(9)),
                    ("IGNORED".into(), CanonicalValue::String("y".into())),
                ]),
                unset_fields: vec!["FULL_NAME".into(), "IGNORED".into()],
                is_partial_diff: true,
            },
            position: SourcePosition::OracleScn {
                commit_scn: 10,
                min_active_scn: 10,
                rs_id: "r1".into(),
                ssn: 1,
            },
            event_time_micros: None,
            approx_bytes: 0,
        };
        let mapped = mapper.map_event(&ev).unwrap();
        assert_eq!(mapped.key.fields.get("id"), Some(&CanonicalValue::Int64(9)));
        assert!(!mapped.key.fields.contains_key("ID"));
        match mapped.op {
            MappedChangeOp::Update {
                before,
                after,
                unset_fields,
                ..
            } => {
                let b = before.unwrap();
                assert!(b.contains_key("id"));
                assert!(b.contains_key("full_name"));
                assert!(!b.contains_key("IGNORED"));
                assert_eq!(after.get("id"), Some(&CanonicalValue::Int64(9)));
                assert_eq!(after.get("full_name"), Some(&CanonicalValue::Null));
                assert!(!after.contains_key("IGNORED"));
                assert_eq!(unset_fields, vec!["full_name".to_string()]);
            }
            other => panic!("expected Update, got {other:?}"),
        }
    }

    #[test]
    fn schema_mapper_d2r_keeps_unmapped_unset_when_drop_unmapped_false() {
        let rule = TableMappingConfig {
            source_namespace: Some("app".into()),
            source_name: "items".into(),
            target_namespace: Some("public".into()),
            target_name: "items".into(),
            doc_id_column: Some("doc_id".into()),
            mapped_columns: vec!["doc_id".into(), "name".into()],
            drop_unmapped_columns: false,
            ..Default::default()
        };
        let mapper = SchemaMapper::new(EngineKind::MongoDb, EngineKind::Postgres, vec![rule]);
        let ev = CdcEvent {
            seq_in_stream: 1,
            engine: EngineKind::MongoDb,
            entity: EntityRef::new(Some("app"), "items"),
            key: RecordKey::from_document_id("d1"),
            op: ChangeOp::Update {
                before: None,
                after: BTreeMap::from([("extra".into(), CanonicalValue::String("kept".into()))]),
                unset_fields: vec!["legacy".into()],
                is_partial_diff: true,
            },
            position: SourcePosition::MongoOplog {
                ts_seconds: 1,
                ts_increment: 1,
                op_index: 0,
                term: None,
            },
            event_time_micros: None,
            approx_bytes: 0,
        };
        let mapped = mapper.map_event(&ev).unwrap();
        match mapped.op {
            MappedChangeOp::Update {
                after,
                unset_fields,
                ..
            } => {
                assert_eq!(
                    after.get("extra"),
                    Some(&CanonicalValue::String("kept".into()))
                );
                assert_eq!(after.get("legacy"), Some(&CanonicalValue::Null));
                assert_eq!(unset_fields, vec!["legacy".to_string()]);
            }
            other => panic!("expected Update, got {other:?}"),
        }
    }
}
