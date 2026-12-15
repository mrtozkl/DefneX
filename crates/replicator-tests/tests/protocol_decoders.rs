use std::collections::BTreeMap;
use std::sync::Arc;

use bson::{doc, oid::ObjectId, Bson, Decimal128};
use bytes::BytesMut;
use replicator_connectors::couchbase::dcp::{
    decode_leb128_collection_id, extract_document_body, DcpAction, DcpHeader, DcpOpcode,
    DcpRawPacket, DcpStreamDecoder, VBucketMap, DATATYPE_JSON, DATATYPE_SNAPPY, DATATYPE_XATTR,
    MAGIC_RESPONSE, STATUS_NOT_MY_VBUCKET,
};
use replicator_connectors::mongodb::decode_oplog_doc;
use replicator_connectors::mssql::{
    compare_lsn, format_lsn_hex, parse_lsn_hex, MssqlCdcDecoder,
};
use replicator_connectors::oracle::{
    CsfReassembler, ParsedSqlRedo, SqlRedoParser, XidTransactionBuffer,
};
use replicator_connectors::postgres::protocol::{
    decode_copy_both_frame, decode_pgoutput, encode_standby_status_update, parse_test_decoding,
    CopyBothMessage, PgOutputMessage, TestDecodingMessage,
};
use replicator_connectors::postgres::{FrameStream, PostgresWalSource};
use replicator_core::{
    CanonicalValue, CdcEvent, CdcSourceReader, ChangeOp, EngineKind, EntityRef,
    PostgresSourceConfig, SchemaMapper, SourcePosition, VBucketCursor,
};
use replicator_tests::{couchbase_dcp, mongo_oplogs, mssql_rows, oracle_rows, pg_frames};
use tokio_util::sync::CancellationToken;

async fn drain_source(source: &mut dyn CdcSourceReader, resume: Option<SourcePosition>) -> Vec<CdcEvent> {
    let cancel = CancellationToken::new();
    let mut stream = source.start(resume, 64, cancel).await.expect("start source");
    let mut out = Vec::new();
    while let Some(res) = stream.events.recv().await {
        out.push(res.expect("source event ok"));
    }
    out
}

#[tokio::test]
async fn postgres_pgoutput_binary_copyboth_and_test_decoding_end_to_end() {
    use pg_frames::*;

    // 1. CopyBoth keepalive & StandbyStatusUpdate wire encoding
    let ka = keepalive_frame(0x0000_0002_0000_1000, 123_456, true);
    match decode_copy_both_frame(&ka).unwrap() {
        CopyBothMessage::PrimaryKeepaliveMessage {
            wal_end,
            server_time_micros,
            reply_requested,
        } => {
            assert_eq!(wal_end, 0x0000_0002_0000_1000);
            assert_eq!(server_time_micros, 123_456);
            assert!(reply_requested);
        }
        other => panic!("expected keepalive, got {other:?}"),
    }
    let status = encode_standby_status_update(0x100, 0x100, 0x100, 999, true);
    assert_eq!(status[0], b'r');
    assert_eq!(status.len(), 34);

    // 2. Direct pgoutput decoding for B, R, I, U, D, T, C
    let cols = vec![
        PgRelColSpec::key("id", 23),       // int4
        PgRelColSpec::col("name", 25),     // text
        PgRelColSpec::col("active", 16),   // bool
        PgRelColSpec::col("amount", 1700), // numeric
        PgRelColSpec::col("meta", 3802),   // jsonb
        PgRelColSpec::col("raw_bin", 20),  // int8 binary
    ];
    let rel_bytes = pgoutput_relation(42, "public", "accounts", b'f', &cols);
    assert!(matches!(
        decode_pgoutput(&rel_bytes).unwrap(),
        PgOutputMessage::Relation { relation_id: 42, .. }
    ));

    let trunc_bytes = pgoutput_truncate(1, &[42, 43]);
    match decode_pgoutput(&trunc_bytes).unwrap() {
        PgOutputMessage::Truncate {
            options,
            relation_ids,
        } => {
            assert_eq!(options, 1);
            assert_eq!(relation_ids, vec![42, 43]);
        }
        other => panic!("expected Truncate, got {other:?}"),
    }

    // 3. Full transaction stream through PostgresWalSource::from_frame_stream
    let commit_lsn = 0x0000_0001_0000_0400;
    let frames = vec![
        ka,
        wrap_xlog_data(commit_lsn, commit_lsn, 5_000, &rel_bytes),
        wrap_xlog_data(commit_lsn, commit_lsn, 5_000, &pgoutput_begin(commit_lsn, 5_000, 77)),
        wrap_xlog_data(
            commit_lsn,
            commit_lsn,
            5_000,
            &pgoutput_insert(
                42,
                &[
                    PgColVal::Text("10".into()),
                    PgColVal::Text("Ada".into()),
                    PgColVal::Text("t".into()),
                    PgColVal::Text("123.45".into()),
                    PgColVal::Text(r#"{"role":"admin"}"#.into()),
                    PgColVal::Binary(9_001_i64.to_be_bytes().to_vec()),
                ],
            ),
        ),
        // Update with old tuple + UnchangedToast on 'name'
        wrap_xlog_data(
            commit_lsn,
            commit_lsn,
            5_000,
            &pgoutput_update(
                42,
                Some((
                    false,
                    &[
                        PgColVal::Text("10".into()),
                        PgColVal::Text("Ada".into()),
                        PgColVal::Text("t".into()),
                        PgColVal::Text("123.45".into()),
                        PgColVal::Null,
                        PgColVal::Binary(9_001_i64.to_be_bytes().to_vec()),
                    ],
                )),
                &[
                    PgColVal::Text("10".into()),
                    PgColVal::UnchangedToast,
                    PgColVal::Text("f".into()),
                    PgColVal::Text("200.00".into()),
                    PgColVal::Text(r#"{"role":"owner"}"#.into()),
                    PgColVal::Binary(9_002_i64.to_be_bytes().to_vec()),
                ],
            ),
        ),
        wrap_xlog_data(
            commit_lsn,
            commit_lsn,
            5_000,
            &pgoutput_delete(42, true, &[PgColVal::Text("10".into())]),
        ),
        wrap_xlog_data(commit_lsn, commit_lsn, 5_000, &trunc_bytes),
        wrap_xlog_data(
            commit_lsn,
            commit_lsn,
            5_000,
            &pgoutput_commit(0, commit_lsn, commit_lsn + 64, 5_000),
        ),
    ];

    let mapper = Arc::new(SchemaMapper::new(EngineKind::Postgres, EngineKind::Postgres, vec![]));
    let mut src = make_pg_source(frames, Arc::clone(&mapper));
    let events = drain_source(&mut src, None).await;
    assert_eq!(events.len(), 3);

    // Verify Insert
    assert_eq!(events[0].entity, EntityRef::new(Some("public"), "accounts"));
    assert_eq!(
        events[0].position,
        SourcePosition::PostgresLsn {
            commit_lsn,
            op_seq_in_tx: 0,
            slot: "rep_slot".to_string(),
        }
    );
    match &events[0].op {
        ChangeOp::Insert { after } => {
            assert_eq!(after.get("id"), Some(&CanonicalValue::Int64(10)));
            assert_eq!(after.get("active"), Some(&CanonicalValue::Bool(true)));
            assert_eq!(after.get("amount"), Some(&CanonicalValue::Decimal("123.45".into())));
            assert_eq!(after.get("raw_bin"), Some(&CanonicalValue::Int64(9_001)));
            assert!(matches!(after.get("meta"), Some(CanonicalValue::Document(_))));
        }
        other => panic!("expected Insert, got {other:?}"),
    }

    // Verify Update preserved UnchangedToast from old_tuple
    assert_eq!(
        events[1].position,
        SourcePosition::PostgresLsn {
            commit_lsn,
            op_seq_in_tx: 1,
            slot: "rep_slot".to_string(),
        }
    );
    match &events[1].op {
        ChangeOp::Update {
            before: Some(_),
            after,
            ..
        } => {
            assert_eq!(after.get("name"), Some(&CanonicalValue::String("Ada".into())));
            assert_eq!(after.get("active"), Some(&CanonicalValue::Bool(false)));
        }
        other => panic!("expected Update, got {other:?}"),
    }

    // Verify Delete
    assert_eq!(
        events[2].position,
        SourcePosition::PostgresLsn {
            commit_lsn,
            op_seq_in_tx: 2,
            slot: "rep_slot".to_string(),
        }
    );
    assert!(matches!(events[2].op, ChangeOp::Delete { before: Some(_) }));

    // 4. test_decoding fallback through PostgresWalSource
    let td_line = "table public.users: INSERT: id[integer]:7 name[text]:'O''Brien' active[boolean]:true";
    assert!(matches!(
        parse_test_decoding(td_line).unwrap(),
        TestDecodingMessage::Insert { .. }
    ));

    let td_frames = vec![
        wrap_xlog_data(500, 500, 100, b"BEGIN 101"),
        wrap_xlog_data(500, 500, 100, td_line.as_bytes()),
        wrap_xlog_data(
            500,
            500,
            100,
            b"table public.users: UPDATE: old-key: id[integer]:7 new-tuple: id[integer]:7 name[text]:'Grace'",
        ),
        wrap_xlog_data(500, 500, 100, b"table public.users: DELETE: id[integer]:7"),
        wrap_xlog_data(500, 500, 100, b"COMMIT 101"),
    ];
    let mut td_cfg: PostgresSourceConfig = default_pg_source_config();
    td_cfg.use_test_decoding = true;
    td_cfg.publication_name = String::new();
    let stream: Box<dyn FrameStream> = Box::new(VecFrameStream::from_bytes(td_frames));
    let mut td_src = PostgresWalSource::from_frame_stream(td_cfg, stream, mapper);
    let td_events = drain_source(&mut td_src, None).await;
    assert_eq!(td_events.len(), 3);
    assert!(matches!(td_events[0].op, ChangeOp::Insert { .. }));
    assert!(matches!(td_events[1].op, ChangeOp::Update { .. }));
    assert!(matches!(td_events[2].op, ChangeOp::Delete { .. }));

    // Verify unused BytesMut import isn't needed; quick sanity check on decode_copy_both_frame error
    let _ = BytesMut::new();
    assert!(decode_copy_both_frame(&[]).is_err());
}

#[tokio::test]
async fn mongodb_oplog_decodes_insert_update_v2_diff_unset_delete_and_apply_ops() {
    use mongo_oplogs::*;

    let oid = ObjectId::parse_str("65f1a2b3c4d5e6f708192a3b").unwrap();
    let dec: Decimal128 = "199.99".parse().unwrap();

    let docs = vec![
        // Filtered out system/local entry + noop
        noop_oplog(1_700_000_000, 1),
        insert_oplog(
            1_700_000_000,
            2,
            1,
            "local.system.replset",
            doc! { "_id": "ignored" },
        ),
        // Insert with ObjectId + Decimal128
        insert_oplog(
            1_700_000_001,
            1,
            2,
            "shop.orders",
            doc! {
                "_id": oid,
                "total": dec,
                "status": "new",
                "profile": { "city": "Ankara", "legacy_code": "X1" }
            },
        ),
        // Full replacement update with o2._id
        update_replace_oplog(
            1_700_000_002,
            1,
            2,
            "shop.orders",
            Bson::ObjectId(oid),
            doc! { "_id": oid, "status": "replaced", "total": "250.00" },
        ),
        // $v: 2 diff update with nested sprofile diff + unset
        update_v2_diff_oplog(
            1_700_000_003,
            1,
            2,
            "shop.orders",
            Bson::ObjectId(oid),
            doc! {
                "u": { "status": "shipped" },
                "i": { "tracking": "TRK-9" },
                "d": { "temp_flag": true },
                "sprofile": {
                    "u": { "city": "Izmir" },
                    "d": { "legacy_code": true }
                }
            },
        ),
        // Legacy $set / $unset operator update
        update_operator_oplog(
            1_700_000_004,
            1,
            2,
            "shop.orders",
            Bson::ObjectId(oid),
            Some(doc! { "status": "delivered" }),
            Some(doc! { "tracking": "" }),
        ),
        // applyOps multi-op transaction sharing single outer ts
        apply_ops_oplog(
            1_700_000_005,
            1,
            2,
            vec![
                doc! {
                    "op": "i",
                    "ns": "shop.orders",
                    "o": { "_id": "tx-1", "status": "pending" }
                },
                doc! {
                    "op": "u",
                    "ns": "shop.orders",
                    "o2": { "_id": "tx-1" },
                    "o": { "$v": 2_i32, "diff": { "u": { "status": "paid" } } }
                },
                doc! {
                    "op": "d",
                    "ns": "shop.orders",
                    "o": { "_id": "tx-1" }
                },
            ],
        ),
        // Standalone delete
        delete_oplog(1_700_000_006, 1, 2, "shop.orders", Bson::ObjectId(oid)),
    ];

    // Direct decoder check on applyOps
    let apply_events = decode_oplog_doc(&docs[6], 1, Some("shop"), &[]).unwrap();
    assert_eq!(apply_events.len(), 3);
    for (idx, ev) in apply_events.iter().enumerate() {
        assert_eq!(
            ev.position,
            SourcePosition::MongoOplog {
                ts_seconds: 1_700_000_005,
                ts_increment: 1,
                op_index: idx as u32,
                term: Some(2),
            }
        );
    }

    // End-to-end through MongoOplogSource
    let mapper = Arc::new(SchemaMapper::new(EngineKind::MongoDb, EngineKind::MongoDb, vec![]));
    let mut src = make_mongo_source(docs, Some("shop".to_string()), vec![], mapper);
    let events = drain_source(&mut src, None).await;
    assert_eq!(events.len(), 8);

    // Event 0: Insert with canonicalized 24-hex ObjectId
    assert_eq!(events[0].key.to_canonical_doc_id(), "65f1a2b3c4d5e6f708192a3b");
    match &events[0].op {
        ChangeOp::Insert { after } => {
            assert_eq!(
                after.get("_id"),
                Some(&CanonicalValue::String("65f1a2b3c4d5e6f708192a3b".into()))
            );
            assert_eq!(
                after.get("total"),
                Some(&CanonicalValue::Decimal("199.99".into()))
            );
        }
        other => panic!("expected Insert, got {other:?}"),
    }

    // Event 1: Full replace
    match &events[1].op {
        ChangeOp::Update {
            is_partial_diff,
            unset_fields,
            after,
            ..
        } => {
            assert!(!*is_partial_diff);
            assert!(unset_fields.is_empty());
            assert_eq!(
                after.get("status"),
                Some(&CanonicalValue::String("replaced".into()))
            );
        }
        other => panic!("expected full replace Update, got {other:?}"),
    }

    // Event 2: $v:2 diff + nested subdiff + unset_fields
    match &events[2].op {
        ChangeOp::Update {
            is_partial_diff,
            unset_fields,
            after,
            ..
        } => {
            assert!(*is_partial_diff);
            assert!(unset_fields.contains(&"temp_flag".to_string()));
            assert!(unset_fields.contains(&"profile.legacy_code".to_string()));
            assert_eq!(
                after.get("tracking"),
                Some(&CanonicalValue::String("TRK-9".into()))
            );
            match after.get("profile") {
                Some(CanonicalValue::Document(p)) => {
                    assert_eq!(p.get("city"), Some(&CanonicalValue::String("Izmir".into())));
                }
                other => panic!("expected nested profile doc, got {other:?}"),
            }
        }
        other => panic!("expected $v:2 diff Update, got {other:?}"),
    }

    // Event 3: $set / $unset
    match &events[3].op {
        ChangeOp::Update {
            is_partial_diff,
            unset_fields,
            after,
            ..
        } => {
            assert!(*is_partial_diff);
            assert_eq!(unset_fields, &vec!["tracking".to_string()]);
            assert_eq!(
                after.get("status"),
                Some(&CanonicalValue::String("delivered".into()))
            );
        }
        other => panic!("expected $set/$unset Update, got {other:?}"),
    }

    // Event 7: Delete
    assert!(matches!(events[7].op, ChangeOp::Delete { before: None }));
}

#[tokio::test]
async fn mssql_cdc_decodes_all_operations_merges_and_filters_lsns() {
    use mssql_rows::*;

    let lsn_a = parse_lsn_hex("0x00000010000000200001").unwrap();
    let lsn_b = parse_lsn_hex("0x00000010000000200002").unwrap();
    assert!(compare_lsn(&lsn_a, &lsn_b).is_lt());
    assert_eq!(format_lsn_hex(&lsn_a), "0x00000010000000200001");

    let seq1 = lsn10(0, 0, 1);
    let seq2 = lsn10(0, 0, 2);
    let seq3 = lsn10(0, 0, 3);
    let seq4 = lsn10(0, 0, 4);

    let orders = EntityRef::new(Some("dbo"), "orders");
    let items = EntityRef::new(Some("dbo"), "order_items");
    let pk = vec!["id".to_string()];

    // Deliberately supply rows out of LSN/seqval order across two capture instances
    let [u_old, u_new] = update_pair(
        "dbo_orders",
        orders.clone(),
        lsn_a.clone(),
        seq2.clone(),
        pk.clone(),
        BTreeMap::from([
            ("id".into(), CanonicalValue::Int64(1)),
            ("state".into(), CanonicalValue::String("open".into())),
        ]),
        BTreeMap::from([
            ("id".into(), CanonicalValue::Int64(1)),
            ("state".into(), CanonicalValue::String("paid".into())),
        ]),
    );
    let rows = vec![
        // seq4 delete
        delete_row(
            "dbo_orders",
            orders.clone(),
            lsn_b.clone(),
            seq4.clone(),
            pk.clone(),
            BTreeMap::from([("id".into(), CanonicalValue::Int64(1))]),
        ),
        // seq2 paired after (out of order before seq2 before-image!)
        u_new,
        // seq3 standalone op=4 from second capture instance
        standalone_update_row(
            "dbo_order_items",
            items.clone(),
            lsn_b.clone(),
            seq3.clone(),
            pk.clone(),
            BTreeMap::from([
                ("id".into(), CanonicalValue::Int64(99)),
                ("qty".into(), CanonicalValue::Int64(5)),
            ]),
        ),
        // seq1 insert
        insert_row(
            "dbo_orders",
            orders.clone(),
            lsn_a.clone(),
            seq1.clone(),
            pk.clone(),
            BTreeMap::from([
                ("id".into(), CanonicalValue::Int64(1)),
                ("state".into(), CanonicalValue::String("open".into())),
            ]),
        ),
        // seq2 paired before
        u_old,
    ];

    let mut seq = 0;
    let decoded = MssqlCdcDecoder::decode_rows(rows.clone(), None, &mut seq).unwrap();
    assert_eq!(decoded.len(), 4);
    assert!(matches!(decoded[0].op, ChangeOp::Insert { .. }));
    match &decoded[1].op {
        ChangeOp::Update {
            before: Some(b),
            after,
            ..
        } => {
            assert_eq!(b.get("state"), Some(&CanonicalValue::String("open".into())));
            assert_eq!(after.get("state"), Some(&CanonicalValue::String("paid".into())));
        }
        other => panic!("expected paired 3+4 Update, got {other:?}"),
    }
    assert_eq!(decoded[2].entity, items);
    assert!(matches!(decoded[2].op, ChangeOp::Update { before: None, .. }));
    assert!(matches!(decoded[3].op, ChangeOp::Delete { before: Some(_) }));

    // Resume past (lsn_a, seq2) through MssqlCdcSource::from_row_stream -> skips insert + paired update
    let mapper = Arc::new(SchemaMapper::new(EngineKind::Mssql, EngineKind::Mssql, vec![]));
    let mut src = make_mssql_source(
        vec![rows],
        vec!["dbo_orders".into(), "dbo_order_items".into()],
        mapper,
    );
    let resume_pos = SourcePosition::MssqlLsn {
        start_lsn: lsn_a,
        seqval: seq2,
    };
    let resumed_events = drain_source(&mut src, Some(resume_pos)).await;
    assert_eq!(resumed_events.len(), 2);
    assert_eq!(resumed_events[0].entity, items);
    assert!(matches!(resumed_events[1].op, ChangeOp::Delete { .. }));
}

#[tokio::test]
async fn oracle_logminer_decodes_csf_xid_commit_rollback_and_sql_redo_literals() {
    use oracle_rows::*;

    // 1. Direct SqlRedoParser tests for Oracle functions, escapes, IS NULL, ROWID
    let parsed_ins = SqlRedoParser::parse(
        r#"insert into "HR"."EMP"("ID","NAME","RAW_VAL","HIRED_ON","MODIFIED_AT","NOTES") values (42,'O''Connor',HEXTORAW('cafe01'),TO_DATE('2025-02-14', 'YYYY-MM-DD'),TO_TIMESTAMP('2025-02-14 09:30:00.500000', 'YYYY-MM-DD HH24:MI:SS.FF'),NULL);"#,
    )
    .unwrap();
    match parsed_ins {
        ParsedSqlRedo::Insert { entity, values } => {
            assert_eq!(entity, EntityRef::new(Some("HR"), "EMP"));
            assert_eq!(values.get("ID"), Some(&CanonicalValue::Int64(42)));
            assert_eq!(
                values.get("NAME"),
                Some(&CanonicalValue::String("O'Connor".into()))
            );
            assert_eq!(
                values.get("RAW_VAL"),
                Some(&CanonicalValue::Bytes(vec![0xca, 0xfe, 0x01]))
            );
            assert_eq!(
                values.get("HIRED_ON"),
                Some(&CanonicalValue::Date("2025-02-14".into()))
            );
            assert!(matches!(
                values.get("MODIFIED_AT"),
                Some(CanonicalValue::TimestampMicros { .. })
            ));
            assert_eq!(values.get("NOTES"), Some(&CanonicalValue::Null));
        }
        other => panic!("expected Insert, got {other:?}"),
    }

    let parsed_upd = SqlRedoParser::parse(
        r#"update "HR"."EMP" set "NAME" = 'Ada' where "ID" = 42 and "NOTES" IS NULL and ROWID = 'AAAR3qAAEAAAACHAAA';"#,
    )
    .unwrap();
    match parsed_upd {
        ParsedSqlRedo::Update {
            set_values,
            where_values,
            ..
        } => {
            assert_eq!(set_values.get("NAME"), Some(&CanonicalValue::String("Ada".into())));
            assert_eq!(where_values.get("ID"), Some(&CanonicalValue::Int64(42)));
            assert_eq!(where_values.get("NOTES"), Some(&CanonicalValue::Null));
            assert!(!where_values.contains_key("ROWID"));
        }
        other => panic!("expected Update, got {other:?}"),
    }

    // 2. CSF=1 reassembly + XID commit & rollback buffering through OracleLogMinerSource
    let long_insert = r#"insert into "HR"."EMP"("ID","NAME","RAW_VAL","HIRED_ON","NOTES") values (7,'Grace''s Log',HEXTORAW('010203'),TO_DATE('2025-03-01','YYYY-MM-DD'),NULL);"#;
    let mut rows = Vec::new();
    // Open TX_ROLLBACK at SCN 100 (must NOT be emitted)
    rows.push(dml_row(
        100,
        "TX_RB",
        1,
        "INSERT",
        Some("HR"),
        Some("EMP"),
        r#"insert into "HR"."EMP"("ID","NAME") values (999,'RolledBack');"#,
        0,
        "0x0001",
        1,
    ));
    // Open TX_COMMIT at SCN 105 with CSF=1 split into 28-char fragments
    rows.extend(split_csf_rows(
        105,
        "TX_OK",
        1,
        "INSERT",
        Some("HR"),
        Some("EMP"),
        long_insert,
        28,
        "0x0002",
        1,
    ));
    // TX_COMMIT updates same row at SCN 106
    rows.push(dml_row(
        106,
        "TX_OK",
        3,
        "UPDATE",
        Some("HR"),
        Some("EMP"),
        r#"update "HR"."EMP" set "NAME" = 'Grace Hopper' where "ID" = 7;"#,
        0,
        "0x0002",
        2,
    ));
    // Commit TX_OK at SCN 110 while TX_RB is still open -> min_active_scn == 100
    rows.push(commit_row(110, 110, "TX_OK", "0x0003", 1));
    // Rollback TX_RB at SCN 115 -> discards row 999
    rows.push(rollback_row(115, "TX_RB", "0x0004", 1));

    // Also verify CsfReassembler + XidTransactionBuffer directly
    let mut csf = CsfReassembler::new();
    let buf = XidTransactionBuffer::new();
    assert_eq!(csf.flush_pending(), None);
    assert_eq!(buf.active_tx_count(), 0);

    let mapper = Arc::new(SchemaMapper::new(EngineKind::Oracle, EngineKind::Oracle, vec![]));
    let mut src = make_oracle_source(vec![rows], mapper);
    let events = drain_source(&mut src, None).await;

    assert_eq!(events.len(), 2);
    assert_eq!(
        events[0].position,
        SourcePosition::OracleScn {
            commit_scn: 110,
            min_active_scn: 100,
            rs_id: "0x0002".to_string(),
            ssn: 1,
        }
    );
    assert_eq!(
        events[1].position,
        SourcePosition::OracleScn {
            commit_scn: 110,
            min_active_scn: 100,
            rs_id: "0x0002".to_string(),
            ssn: 2,
        }
    );
    match &events[0].op {
        ChangeOp::Insert { after } => {
            assert_eq!(after.get("ID"), Some(&CanonicalValue::Int64(7)));
            assert_eq!(
                after.get("NAME"),
                Some(&CanonicalValue::String("Grace's Log".into()))
            );
            assert_eq!(
                after.get("RAW_VAL"),
                Some(&CanonicalValue::Bytes(vec![0x01, 0x02, 0x03]))
            );
        }
        other => panic!("expected Insert, got {other:?}"),
    }
    assert!(matches!(events[1].op, ChangeOp::Update { .. }));
}

#[tokio::test]
async fn couchbase_dcp_decodes_24b_packets_snappy_xattr_leb128_expiration_and_rollback() {
    use couchbase_dcp::*;

    // 1. VBucketMap + LEB128 collection ID + wire 24B roundtrip
    let encoded_key = key_with_collection(300, "order::42");
    let (cid, stripped) = decode_leb128_collection_id(&encoded_key).unwrap();
    assert_eq!(cid, 300);
    assert_eq!(stripped, b"order::42");

    let raw_pkt = json_mutation_pkt(
        7,
        10,
        1,
        Some(300),
        "order::42",
        &serde_json::json!({ "amount": 75.5, "currency": "USD" }),
        true,
        true,
    );
    let wire = raw_pkt.encode();
    assert_eq!(wire.len(), DcpHeader::LEN + raw_pkt.body.len());
    let decoded_pkt = DcpRawPacket::decode(&wire).unwrap();
    assert_eq!(decoded_pkt, raw_pkt);
    assert_eq!(
        decoded_pkt.header.datatype,
        DATATYPE_JSON | DATATYPE_SNAPPY | DATATYPE_XATTR
    );
    let body_bytes = extract_document_body(decoded_pkt.header.datatype, decoded_pkt.value().unwrap()).unwrap();
    let parsed: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
    assert_eq!(parsed["currency"], "USD");

    // 2. Direct DcpStreamDecoder test covering:
    //    - 0x5f system event registering collection 300 -> "orders"
    //    - 0x56 snapshot marker
    //    - 0x57 mutation insert (rev=1, Snappy+XATTR+LEB128) & update (rev=2)
    //    - 0x58 deletion & 0x59 expiration -> ChangeOp::Delete
    //    - 0x54 failover log + 0x23 rollback + 0x07 NOT_MY_VBUCKET
    let mut init_cursors = BTreeMap::new();
    init_cursors.insert(
        7,
        VBucketCursor {
            vbucket_uuid: 0xDEAD_BEEF,
            seqno: 5,
            snapshot_start: 1,
            snapshot_end: 20,
        },
    );
    let mut decoder = DcpStreamDecoder::new(
        "ecommerce",
        Some("sales".into()),
        None,
        true,
        init_cursors,
    );
    decoder.register_opaque_vbucket(9001, 7);

    // Failover log response updates vbucket_uuid
    let flog = failover_log_response_pkt(9001, &[(0x1234_5678, 5)]);
    match decoder.decode_packet(&flog).unwrap() {
        DcpAction::FailoverLog { vbucket, entries } => {
            assert_eq!(vbucket, 7);
            assert_eq!(entries, vec![(0x1234_5678, 5)]);
            assert_eq!(decoder.cursors().get(&7).unwrap().vbucket_uuid, 0x1234_5678);
        }
        other => panic!("expected FailoverLog, got {other:?}"),
    }

    // 0x23 Rollback resets vbucket seqno and resume floor
    let rb = rollback_response_pkt(9001, 3);
    match decoder.decode_packet(&rb).unwrap() {
        DcpAction::Rollback {
            vbucket,
            rollback_seqno,
        } => {
            assert_eq!(vbucket, 7);
            assert_eq!(rollback_seqno, 3);
            assert_eq!(decoder.cursors().get(&7).unwrap().seqno, 3);
            assert!(!decoder.should_emit_seqno(7, 3));
            assert!(decoder.should_emit_seqno(7, 4));
        }
        other => panic!("expected Rollback, got {other:?}"),
    }

    // 0x07 NOT_MY_VBUCKET response
    let nmv = DcpRawPacket::new(
        MAGIC_RESPONSE,
        DcpOpcode::DCP_STREAM_REQ,
        0,
        STATUS_NOT_MY_VBUCKET,
        9001,
        0,
        &[],
        &[],
        &[],
    )
    .unwrap();
    assert!(matches!(
        decoder.decode_packet(&nmv).unwrap(),
        DcpAction::NotMyVBucket { vbucket: 7 }
    ));

    // VBucketMap cluster config JSON
    let vbm = VBucketMap::from_cluster_config_json(
        br#"{
            "rev": 12,
            "nodesExt": [{"hostname": "cb1.local", "services": {"kvSSL": 11207}}],
            "vBucketServerMap": {
                "serverList": ["cb1.local:11210"],
                "vBucketMap": [[0], [0]]
            }
        }"#,
    )
    .unwrap();
    assert_eq!(vbm.num_vbuckets(), 2);
    assert_eq!(vbm.active_node_for_vbucket(1), Some(0));
    assert_eq!(vbm.node_endpoint(0, true), Some("cb1.local:11207"));

    // 3. End-to-end CouchbaseDcpSource::from_packet_stream
    let packets = vec![
        system_event_collection_create_pkt(7, 4, 300, "orders"),
        snapshot_marker_pkt(7, 5, 10, 1),
        decoded_pkt, // seqno 10 (insert rev=1)
        json_mutation_pkt(
            7,
            11,
            2,
            Some(300),
            "order::42",
            &serde_json::json!({ "amount": 90.0, "currency": "EUR" }),
            true,
            false,
        ),
        deletion_pkt(7, 12, &key_with_collection(300, "order::42")),
        expiration_pkt(7, 13, &key_with_collection(300, "order::expired")),
    ];

    let mapper = Arc::new(SchemaMapper::new(
        EngineKind::Couchbase,
        EngineKind::Couchbase,
        vec![],
    ));
    let mut src = make_cb_source(
        packets,
        "ecommerce",
        Some("sales"),
        vec!["orders".to_string()],
        true,
        mapper,
    );
    let events = drain_source(&mut src, None).await;
    assert_eq!(events.len(), 4);

    assert_eq!(events[0].entity, EntityRef::new(Some("ecommerce.sales"), "orders"));
    assert_eq!(events[0].key.to_canonical_doc_id(), "order::42");
    assert!(matches!(events[0].op, ChangeOp::Insert { .. }));
    assert!(matches!(events[1].op, ChangeOp::Update { .. }));
    assert!(matches!(events[2].op, ChangeOp::Delete { before: None }));
    assert_eq!(events[3].key.to_canonical_doc_id(), "order::expired");
    assert!(matches!(events[3].op, ChangeOp::Delete { before: None }));
}
