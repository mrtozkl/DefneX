//! The default uses independent read-only snapshots. Content checks hold SHARE
//! locks on both sets of tables until the entire comparison is complete.
mod content;
pub(crate) mod window;
use std::{collections::BTreeSet, future::Future, time::Duration};

use replicator_connectors::postgres::target::connect_pg;
use replicator_core::{
    quote_pg_ident, PipelineConfig, ReplicatorError, Result, SourceConfig, TableMappingConfig,
    TargetConfig, TlsConfig,
};
use serde_json::{json, Value};
use tokio::time::timeout;
use tokio_postgres::{config::SslMode, Client, Config};

fn invalid(message: &str) -> ReplicatorError {
    ReplicatorError::config(message)
}

async fn sql<T>(
    query: impl Future<Output = std::result::Result<T, tokio_postgres::Error>>,
) -> Result<T> {
    timeout(Duration::from_secs(35), query)
        .await
        .map_err(|_| invalid("Reconciliation query timed out."))?
        .map_err(|_| invalid("Reconciliation query failed. Check access, schema and query limits."))
}

async fn open(dsn: String, tls: &TlsConfig) -> Result<Client> {
    let mut pg: Config = dsn
        .parse()
        .map_err(|_| invalid("Invalid PostgreSQL connection."))?;
    if tls.danger_accept_invalid_certs
        || tls.client_cert_path.is_some()
        || tls.client_key_path.is_some()
    {
        return Err(invalid(
            "Reconciliation requires verified server TLS without client certificate settings.",
        ));
    }
    if tls.enabled {
        pg.ssl_mode(SslMode::Require);
    } else if pg.get_ssl_mode() == SslMode::Require || tls.ca_cert_path.is_some() {
        return Err(invalid("Enable PostgreSQL TLS in the connection settings."));
    }
    let client = timeout(Duration::from_secs(10), connect_pg(&pg, tls))
        .await
        .map_err(|_| invalid("Reconciliation connection timed out."))?
        .map_err(|_| invalid("Cannot connect for reconciliation."))?;
    Ok(client)
}

async fn begin_snapshot(client: Client) -> Result<Client> {
    read_snapshot(client, None).await
}

fn snapshot_id(id: &str) -> Result<&str> {
    let parts = id.split('-').collect::<Vec<_>>();
    if id.len() > 64
        || parts.len() != 3
        || parts
            .iter()
            .any(|s| s.is_empty() || !s.bytes().all(|b| b.is_ascii_hexdigit()))
        || !parts[2].bytes().all(|b| b.is_ascii_digit())
    {
        return Err(invalid("Invalid exported snapshot ID"));
    }
    Ok(id)
}

async fn read_snapshot(client: Client, id: Option<&str>) -> Result<Client> {
    sql(client.batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")).await?;
    if let Some(id) = id {
        sql(client.batch_execute(&format!("SET TRANSACTION SNAPSHOT '{}'", snapshot_id(id)?)))
            .await?;
    }
    sql(client.batch_execute(
        "SET LOCAL timezone = 'UTC';
         SET LOCAL datestyle = 'ISO, YMD';
         SET LOCAL intervalstyle = 'postgres';
         SET LOCAL bytea_output = 'hex';
         SET LOCAL search_path = pg_catalog;
         SET LOCAL statement_timeout = '30s';
         SET LOCAL lock_timeout = '5s';
         SET LOCAL idle_in_transaction_session_timeout = '90s';
         SET LOCAL row_security = off;",
    ))
    .await?;
    Ok(client)
}

fn qualified(schema: &str, table: &str) -> Result<String> {
    if [schema, table]
        .iter()
        .any(|s| s.trim().is_empty() || s.len() > 63 || s.contains(['*', '\0']))
    {
        return Err(invalid(
            "Reconciliation needs explicit schema and table identifiers.",
        ));
    }
    Ok(format!(
        "{}.{}",
        quote_pg_ident(schema),
        quote_pg_ident(table)
    ))
}

fn tables(mappings: &[TableMappingConfig]) -> Result<Vec<(String, String)>> {
    if mappings.is_empty() {
        return Err(invalid("Reconciliation needs explicit table mappings."));
    }
    let mut sources = BTreeSet::new();
    let mut targets = BTreeSet::new();
    mappings
        .iter()
        .map(|m| {
            let schema = m.source_namespace.as_deref().unwrap_or("public");
            let source = qualified(schema, &m.source_name)?;
            let target = qualified(
                m.target_namespace.as_deref().unwrap_or(schema),
                &m.target_name,
            )?;
            if !sources.insert(source.to_ascii_lowercase())
                || !targets.insert(target.to_ascii_lowercase())
            {
                return Err(invalid(
                    "Reconciliation requires one-to-one table mappings.",
                ));
            }
            Ok((source, target))
        })
        .collect()
}

// Check catalog identity and publication scope before comparing whole tables.
// PostgreSQL versions before 15 have no rowfilter column.
async fn inspect_key(
    client: &Client,
    table: &str,
    publication: Option<&str>,
) -> Result<Option<String>> {
    sql(client.batch_execute(&format!("LOCK TABLE ONLY {table} IN ACCESS SHARE MODE"))).await?;
    let info = sql(client.query_opt(
        "SELECT (SELECT a.attname::text FROM pg_index i JOIN pg_attribute a
                    ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
                 WHERE i.indrelid = c.oid AND i.indisprimary AND i.indisvalid
                   AND i.indnkeyatts = 1 AND a.atttypid IN (20,21,23))
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE c.oid = to_regclass($1::text) AND c.relkind = 'r' AND NOT c.relrowsecurity
           AND NOT EXISTS (SELECT FROM pg_inherits WHERE inhparent = c.oid OR inhrelid = c.oid)
           AND ($2::text IS NULL OR EXISTS (SELECT FROM pg_publication_tables p
              WHERE p.pubname::text = $2 AND p.schemaname = n.nspname AND p.tablename = c.relname
                AND to_jsonb(p)->>'rowfilter' IS NULL))",
        &[&table, &publication]
    )).await?.ok_or_else(|| invalid("Expected ordinary, unfiltered tables without RLS or inheritance and a matching source publication."))?;
    Ok(info.get(0))
}

async fn inspect(
    client: &Client,
    table: &str,
    publication: Option<&str>,
) -> Result<(i64, Option<String>)> {
    let key = inspect_key(client, table, publication).await?;
    let count = sql(client.query_one(&format!("SELECT count(*) FROM ONLY {table}"), &[])).await?;
    Ok((count.get(0), key))
}

fn compare_keys(m: &TableMappingConfig, source: &str, target: &str) -> bool {
    m.key_columns.len() == 1
        && m.key_columns[0] == source
        && m.target_key_columns()[0] == target
        && !m
            .masking_rules
            .iter()
            .any(|rule| rule.column.eq_ignore_ascii_case(target))
}

async fn keys_equal(
    source: &Client,
    target: &Client,
    tables: (&str, &str),
    keys: (&str, &str),
) -> Result<bool> {
    for (client, table, key) in [(source, tables.0, keys.0), (target, tables.1, keys.1)] {
        let column = quote_pg_ident(key);
        sql(client.batch_execute(&format!(
            "DECLARE defnex_keys NO SCROLL CURSOR FOR SELECT {column}::bigint FROM ONLY {table} ORDER BY {column}"
        ))).await?;
    }
    let matched = loop {
        const FETCH: &str = "FETCH FORWARD 2048 FROM defnex_keys";
        let (a, b) =
            tokio::try_join!(sql(source.query(FETCH, &[])), sql(target.query(FETCH, &[])))?;
        if a.len() != b.len()
            || a.iter()
                .zip(&b)
                .any(|(x, y)| x.get::<_, i64>(0) != y.get::<_, i64>(0))
        {
            break false;
        }
        if a.is_empty() {
            break true;
        }
    };
    for client in [source, target] {
        sql(client.batch_execute("CLOSE defnex_keys")).await?;
    }
    Ok(matched)
}

// Prove a narrow case without holding back writers: a recent ordinary
// commit at the supplied WAL record, with no later visible transaction.
// Reject overlapping XIDs, wraparound, prepared commits and missing WAL.
async fn verify_anchor(source: &Client, expected: u64) -> Result<()> {
    let mismatch = || {
        invalid("Cannot verify this source snapshot at the requested commit. Use a recent quiet boundary with retained WAL and pg_walinspect in defnex_control.")
    };
    let anchor = sql(source.query_one(
        "SELECT pg_current_wal_insert_lsn()::text,pg_snapshot_xmax(pg_current_snapshot())::text,
                pg_snapshot_xmin(pg_current_snapshot())=pg_snapshot_xmax(pg_current_snapshot()),
                EXISTS(SELECT 1 FROM pg_extension e JOIN pg_namespace n ON e.extnamespace=n.oid
                  WHERE e.extname='pg_walinspect' AND n.nspname='defnex_control')",
        &[],
    ))
    .await?;
    let end: String = anchor.get(0);
    let upper = replicator_core::parse_pg_lsn(&end)?;
    let xmax = anchor
        .get::<_, String>(1)
        .parse::<u64>()
        .map_err(|_| mismatch())?;
    let xid = (xmax & u64::from(u32::MAX)) as i64;
    if !anchor.get::<_, bool>(2)
        || !anchor.get::<_, bool>(3)
        || xid <= 3
        || upper <= expected
        || upper - expected > 16 * 1024 * 1024
    {
        return Err(mismatch());
    }
    let lsn = replicator_core::format_pg_lsn(expected);
    for _ in 0..20 {
        let flushed: bool = sql(source.query_one(
            "SELECT pg_current_wal_flush_lsn()>=$1::text::pg_lsn",
            &[&end],
        ))
        .await?
        .get(0);
        if flushed {
            let ok:bool=sql(source.query_one(
                "WITH commits AS (
                    SELECT start_lsn,record_type,xid::text::bigint AS txid FROM
                      defnex_control.pg_get_wal_records_info($1::text::pg_lsn,$2::text::pg_lsn)
                    WHERE resource_manager='Transaction' AND record_type LIKE '%COMMIT%')
                 SELECT count(*) FILTER(WHERE start_lsn=$1::text::pg_lsn AND record_type='COMMIT' AND txid=$3::bigint-1)=1
                    AND count(*) FILTER(WHERE start_lsn>$1::text::pg_lsn AND
                       (record_type<>'COMMIT' OR txid IS NULL OR txid<$3::bigint))=0 FROM commits",
                &[&lsn,&end,&xid])).await?.get(0);
            return if ok { Ok(()) } else { Err(mismatch()) };
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(mismatch())
}

pub(crate) async fn online(
    cfg: &PipelineConfig,
    source_id: Option<&str>,
    target_id: Option<&str>,
    at: Option<&str>,
    verify_source_anchor: bool,
) -> Result<Value> {
    let (SourceConfig::Postgres(src), TargetConfig::Postgres(dst)) = (&cfg.source, &cfg.target)
    else {
        return Err(invalid(
            "Online comparison requires PostgreSQL on both sides.",
        ));
    };
    if verify_source_anchor && at.is_none()
        || source_id.is_some() != at.is_some()
        || (target_id.is_some() && at.is_none())
        || at.is_some() && !cfg.engine.transaction_receipts
    {
        return Err(invalid(
            "Historical comparison requires a source snapshot and a transaction receipt LSN.",
        ));
    }
    let pairs = tables(&cfg.mappings)?;
    let (a, b) = tokio::try_join!(
        open(src.effective_connection_string()?, &src.tls),
        open(dst.effective_connection_string()?, &dst.tls)
    )?;
    let (source, target) =
        tokio::try_join!(read_snapshot(a, source_id), read_snapshot(b, target_id))?;
    let pin = "SELECT pg_current_snapshot()::text";
    let (a, b) = tokio::try_join!(
        sql(source.query_one(pin, &[])),
        sql(target.query_one(pin, &[]))
    )?;
    let mut receipt = None;
    if cfg.engine.transaction_receipts {
        let row = sql(target.query_opt(
            "SELECT commit_lsn::text FROM defnex_control.transaction_receipts
          WHERE pipeline_id=$1 AND slot_name=$2 AND payload_sha256 IS NOT NULL",
            &[&cfg.pipeline_id, &src.slot_name],
        ))
        .await?;
        receipt = row.map(|r| r.get::<_, String>(0));
    }
    if let Some(lsn) = at {
        let expected = replicator_core::parse_pg_lsn(lsn)?;
        if expected == 0
            || receipt
                .as_deref()
                .map(replicator_core::parse_pg_lsn)
                .transpose()?
                != Some(expected)
        {
            return Err(invalid(
                "Target snapshot does not carry the requested receipt.",
            ));
        }
        if verify_source_anchor {
            verify_anchor(&source, expected).await?;
        }
    }
    let publication = (!src.use_test_decoding
        && cfg.engine.snapshot_mode != replicator_core::SnapshotMode::InitialOnly)
        .then_some(src.publication_name.as_str());
    let mut reports = Vec::new();
    for ((s, t), m) in pairs.iter().zip(&cfg.mappings) {
        reports.push(content::table_report(&source, &target, s, t, m, publication).await?);
    }
    tokio::try_join!(
        sql(source.batch_execute("ROLLBACK")),
        sql(target.batch_execute("ROLLBACK"))
    )?;
    Ok(
        json!({"job_id":cfg.pipeline_id,"matched":reports.iter().all(|r|r["matched"]==true),
        "scope":if verify_source_anchor {"wal_verified_source_snapshot"}else if at.is_some() {"operator_anchored_source_snapshot"}else{"independent_live_snapshots"},
        "source_anchor_verified":verify_source_anchor,"provisional":at.is_none(),"receipt_lsn":receipt,
        "source_snapshot":a.get::<_,String>(0),"target_snapshot":b.get::<_,String>(0),"tables":reports}),
    )
}

pub(crate) async fn run(
    cfg: &PipelineConfig,
    content: bool,
    checkpoint: Option<&replicator_core::CheckpointRecord>,
) -> Result<Value> {
    let (SourceConfig::Postgres(src), TargetConfig::Postgres(dst)) = (&cfg.source, &cfg.target)
    else {
        return Err(invalid(
            "Reconciliation supports PostgreSQL to PostgreSQL only.",
        ));
    };
    let pairs = tables(&cfg.mappings)?;
    let source = open(src.effective_connection_string()?, &src.tls).await?;
    let target = open(dst.effective_connection_string()?, &dst.tls).await?;
    let publication = (!src.use_test_decoding
        && cfg.engine.snapshot_mode != replicator_core::SnapshotMode::InitialOnly)
        .then_some(src.publication_name.as_str());
    if content {
        return content::compare(cfg, &pairs, publication, &source, &target, checkpoint).await;
    }
    let source = begin_snapshot(source).await?;
    let target = begin_snapshot(target).await?;
    let mut report = Vec::new();
    let mut matched = true;
    for ((a, b), mapping) in pairs.iter().zip(&cfg.mappings) {
        let ((source_rows, sk), (target_rows, tk)) =
            tokio::try_join!(inspect(&source, a, publication), inspect(&target, b, None))?;
        let mut equal = source_rows == target_rows;
        let mut comparison = "row_count";
        if let (Some(s), Some(t)) = (sk, tk) {
            if compare_keys(mapping, &s, &t) {
                comparison = "integer_primary_keys";
                if equal {
                    equal = keys_equal(&source, &target, (a, b), (&s, &t)).await?;
                }
            }
        }
        matched &= equal;
        report.push(
            json!({"source":a,"target":b,"source_rows":source_rows,"target_rows":target_rows,
            "comparison":comparison,"matched":equal}),
        );
    }
    for client in [&source, &target] {
        sql(client.batch_execute("ROLLBACK")).await?;
    }
    Ok(
        json!({"job_id":cfg.pipeline_id,"matched":matched,"scope":"independent_repeatable_read_snapshots","tables":report}),
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    // Called only by the disposable PostgreSQL suite. The last key sits past
    // the first cursor fetch, and changing it keeps the two row counts equal.
    pub(crate) async fn live_keys(db: &crate::metadata::MetadataConfig) {
        const A: &str = "defnex.reconcile_source";
        const B: &str = "defnex.reconcile_target";
        let writer = db.connect().await.unwrap();
        writer
            .batch_execute(
                "CREATE TABLE defnex.reconcile_source(id integer PRIMARY KEY);
             CREATE TABLE defnex.reconcile_target(order_id bigint PRIMARY KEY);
             INSERT INTO defnex.reconcile_source SELECT generate_series(1,2050);
             INSERT INTO defnex.reconcile_target SELECT * FROM defnex.reconcile_source;",
            )
            .await
            .unwrap();
        let snapshot = || async { begin_snapshot(db.connect().await.unwrap()).await.unwrap() };
        let a = snapshot().await;
        let b = snapshot().await;
        assert_eq!(
            inspect(&a, A, None).await.unwrap(),
            (2050, Some("id".into()))
        );
        assert_eq!(
            inspect(&b, B, None).await.unwrap(),
            (2050, Some("order_id".into()))
        );
        let keys = ("id", "order_id");
        assert!(keys_equal(&a, &b, (A, B), keys).await.unwrap());
        writer
            .batch_execute("UPDATE defnex.reconcile_target SET order_id=2051 WHERE order_id=2050")
            .await
            .unwrap();
        assert!(keys_equal(&a, &b, (A, B), keys).await.unwrap());
        let changed = snapshot().await;
        assert_eq!(inspect(&changed, B, None).await.unwrap().0, 2050);
        assert!(!keys_equal(&a, &changed, (A, B), keys).await.unwrap());
        assert!(inspect(&a, A, Some("missing_publication")).await.is_err());
        let a = db.connect().await.unwrap();
        let b = db.connect().await.unwrap();
        writer
            .batch_execute(include_str!(
                "../../../deployment/postgres/transaction-receipts.sql"
            ))
            .await
            .unwrap();
        writer.batch_execute("INSERT INTO defnex_control.transaction_receipts(pipeline_id,slot_name,commit_lsn,payload_sha256)
             VALUES ('reconcile','slot_a','0/1F',decode(repeat('ab',32),'hex'))").await.unwrap();
        assert!(content::receipt_matches(&b, "reconcile", "slot_a", 31)
            .await
            .unwrap());
        assert!(!content::receipt_matches(&b, "reconcile", "slot_a", 32)
            .await
            .unwrap());
        assert!(!content::receipt_matches(&b, "reconcile", "slot_b", 31)
            .await
            .unwrap());
        assert!(!content::receipt_matches(&b, "missing", "slot_a", 31)
            .await
            .unwrap());
        const LEFT: &str = "defnex.reconcile_left";
        const RIGHT: &str = "defnex.reconcile_right";
        writer.batch_execute(
            "CREATE TABLE defnex.reconcile_left(tenant text,id int, secret text, note text, PRIMARY KEY(tenant,id));
             CREATE TABLE defnex.reconcile_right(tenant text,order_id bigint, masked text,note text, PRIMARY KEY(order_id,tenant));
             INSERT INTO defnex.reconcile_left SELECT 't'||i%2,i,'private-data',NULL FROM generate_series(1,601) i;
             INSERT INTO defnex.reconcile_right SELECT tenant,id,'***REDACTED***',note FROM defnex.reconcile_left;"
        ).await.unwrap();
        let mapping = TableMappingConfig {
            key_columns: vec!["tenant".into(), "id".into()],
            column_renames: [
                ("id".into(), "order_id".into()),
                ("secret".into(), "masked".into()),
            ]
            .into(),
            masking_rules: serde_json::from_value(json!([{"column":"masked","strategy":"redact"}]))
                .unwrap(),
            ..Default::default()
        };
        for changed in [false, true] {
            if changed {
                writer
                    .batch_execute(
                        "UPDATE defnex.reconcile_right SET order_id=901 WHERE order_id=9;
                    UPDATE defnex.reconcile_right SET note='' WHERE order_id=600;
                    UPDATE defnex.reconcile_right SET masked='private-data' WHERE order_id=587;",
                    )
                    .await
                    .unwrap();
            }
            content::lock(&a, [LEFT].into()).await.unwrap();
            content::lock(&b, [RIGHT].into()).await.unwrap();
            let report = content::table_report(&a, &b, LEFT, RIGHT, &mapping, None)
                .await
                .unwrap();
            assert_eq!(report["matched"], !changed);
            assert!(!report.to_string().contains("private-data"));
            if changed {
                assert_eq!(report["missing"], 1);
                assert_eq!(report["extra"], 1);
                assert_eq!(report["changed"], 2);
            }
            writer
                .batch_execute("SET lock_timeout='100ms'")
                .await
                .unwrap();
            assert!(writer
                .batch_execute("DELETE FROM defnex.reconcile_right WHERE order_id=1")
                .await
                .is_err());
            for db in [&a, &b] {
                db.batch_execute("ROLLBACK").await.unwrap();
            }
        }
        writer
            .batch_execute("DROP TABLE defnex.reconcile_left,defnex.reconcile_right")
            .await
            .unwrap();
    }

    #[test]
    fn snapshot_names_cannot_embed_sql() {
        assert!(snapshot_id("00000003-00000009-1").is_ok());
        for id in ["", "a-b-", "ABC-123-1';COMMIT;--", "a-b-c"] {
            assert!(snapshot_id(id).is_err());
        }
    }

    #[test]
    fn qualified_tables_follow_mapper_and_quote_identifiers() {
        let mapping = TableMappingConfig {
            source_namespace: Some("orders".into()),
            source_name: "table\"name".into(),
            target_name: "ledger.entry".into(),
            ..Default::default()
        };
        let pairs = tables(std::slice::from_ref(&mapping)).unwrap();
        assert_eq!(pairs[0].0, r#""orders"."table""name""#);
        assert_eq!(pairs[0].1, r#""orders"."ledger.entry""#);
        assert!(tables(&[mapping.clone(), mapping]).is_err());
        assert!(tables(&[]).is_err());
        assert!(qualified("public", "*").is_err());
    }

    #[test]
    fn only_compare_verified_mapped_single_keys() {
        let mut mapping = TableMappingConfig {
            key_columns: vec!["id".into()],
            column_renames: [("id".into(), "order_id".into())].into(),
            ..Default::default()
        };
        assert!(compare_keys(&mapping, "id", "order_id"));
        assert!(!compare_keys(&mapping, "id", "id"));
        mapping.key_columns.push("tenant".into());
        assert!(!compare_keys(&mapping, "id", "order_id"));
    }
}
