use super::*;
use replicator_core::CanonicalValue;
use std::{
    cmp::Ordering,
    collections::{BTreeMap, VecDeque},
};
use tokio_postgres::Row;

// Acquire every lock before the first read. A transaction snapshot taken before
// waiting on the last lock could still miss a concurrent commit.
pub(super) async fn lock(client: &Client, tables: BTreeSet<&str>) -> Result<()> {
    sql(client.batch_execute(
        "BEGIN ISOLATION LEVEL READ COMMITTED READ WRITE;
         SET LOCAL search_path = pg_catalog;
         SET LOCAL statement_timeout = '30s';
         SET LOCAL lock_timeout = '5s';
         SET LOCAL idle_in_transaction_session_timeout = '90s';
         SET LOCAL row_security = off;
         SET LOCAL timezone = 'UTC';
         SET LOCAL datestyle = 'ISO, YMD';
         SET LOCAL intervalstyle = 'postgres';
         SET LOCAL bytea_output = 'hex';",
    ))
    .await?;
    for table in tables {
        sql(client.batch_execute(&format!("LOCK TABLE ONLY {table} IN SHARE MODE"))).await?;
    }
    Ok(())
}

type Columns = BTreeMap<String, i32>;

pub(super) async fn columns(
    client: &Client,
    table: &str,
    keys: &[String],
    publication: Option<&str>,
) -> Result<Columns> {
    let rows = sql(client.query(
        "SELECT a.attname::text, a.atttypid::int,
          EXISTS(SELECT FROM pg_index i, unnest(i.indkey) WITH ORDINALITY k(num,pos)
            WHERE i.indrelid=a.attrelid AND i.indisprimary AND i.indisvalid
              AND k.pos<=i.indnkeyatts AND k.num=a.attnum),
          ($2::text IS NULL OR EXISTS(SELECT FROM pg_publication_tables p
             WHERE p.pubname::text=$2 AND p.schemaname=n.nspname AND p.tablename=c.relname
               AND (to_jsonb(p)->'attnames' IS NULL OR (to_jsonb(p)->'attnames') ? a.attname::text)))
         FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid
         JOIN pg_namespace n ON n.oid=c.relnamespace
         WHERE a.attrelid=to_regclass($1::text) AND a.attnum>0 AND NOT a.attisdropped
           AND COALESCE(to_jsonb(a)->>'attgenerated','')='' AND current_setting('server_encoding')='UTF8'",
        &[&table,&publication]
    )).await?;
    let mut result = Columns::new();
    let mut pk = BTreeSet::new();
    for row in rows {
        let name: String = row.get(0);
        if row.get::<_, bool>(2) {
            pk.insert(name.clone());
        }
        if !row.get::<_, bool>(3) {
            return Err(invalid("Column-filtered publications are unsupported."));
        }
        result.insert(name, row.get(1));
    }
    if pk.is_empty()
        || keys.len() != pk.len()
        || keys.iter().cloned().collect::<BTreeSet<_>>() != pk
    {
        return Err(invalid(
            "Content comparison requires UTF8 and the complete primary key of each table.",
        ));
    }
    Ok(result)
}

fn compatible(a: i32, b: i32, key: bool) -> bool {
    let integer = |t| matches!(t, 20 | 21 | 23);
    let string = |t| matches!(t, 25 | 1043);
    integer(a) && integer(b)
        || string(a) && string(b)
        || a == b
            && (a == 2950
                || !key
                    && matches!(
                        a,
                        16 | 17
                            | 650
                            | 829
                            | 869
                            | 1082
                            | 1083
                            | 1114
                            | 1184
                            | 1186
                            | 1266
                            | 1700
                            | 3802
                    ))
}

struct Cursor<'a> {
    db: &'a Client,
    rows: VecDeque<Row>,
    keys: usize,
    done: bool,
}

impl<'a> Cursor<'a> {
    async fn open(db: &'a Client, table: &str, keys: &[String], fields: &[String]) -> Result<Self> {
        let cols = keys
            .iter()
            .chain(fields)
            .map(|s| format!("{}::text COLLATE \"C\"", quote_pg_ident(s)))
            .collect::<Vec<_>>()
            .join(",");
        let order = (1..=keys.len())
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",");
        sql(db.batch_execute(&format!("DECLARE defnex_rows NO SCROLL CURSOR FOR SELECT {cols} FROM ONLY {table} ORDER BY {order}"))).await?;
        Ok(Self {
            db,
            rows: VecDeque::new(),
            keys: keys.len(),
            done: false,
        })
    }

    async fn next(&mut self) -> Result<Option<(Vec<String>, Row)>> {
        if self.rows.is_empty() && !self.done {
            self.rows = sql(self.db.query("FETCH FORWARD 256 FROM defnex_rows", &[]))
                .await?
                .into();
            self.done = self.rows.len() < 256;
        }
        Ok(self
            .rows
            .pop_front()
            .map(|row| ((0..self.keys).map(|i| row.get(i)).collect(), row)))
    }
}

fn values(row: &Row, skip: usize, fields: &[String]) -> BTreeMap<String, CanonicalValue> {
    fields
        .iter()
        .enumerate()
        .map(|(i, name)| {
            let value = row
                .get::<_, Option<String>>(skip + i)
                .map_or(CanonicalValue::Null, CanonicalValue::String);
            (name.clone(), value)
        })
        .collect()
}

pub(super) async fn table_report(
    source: &Client,
    target: &Client,
    a: &str,
    b: &str,
    m: &TableMappingConfig,
    publication: Option<&str>,
) -> Result<Value> {
    let ((count_a, _), (count_b, _)) =
        tokio::try_join!(inspect(source, a, publication), inspect(target, b, None))?;
    let keys = &m.key_columns;
    let mapped = m.target_key_columns();
    let (left, right) = tokio::try_join!(
        columns(source, a, keys, publication),
        columns(target, b, &mapped, None)
    )?;
    let mut src = Vec::new();
    let mut dst = Vec::new();
    let mut used = BTreeSet::new();
    for (name, oid) in left {
        let Some(to) = m.relational_column(&name, &mapped) else {
            continue;
        };
        let key = keys.contains(&name);
        if !used.insert(to.to_ascii_lowercase())
            || !right.get(&to).is_some_and(|&t| compatible(oid, t, key))
        {
            return Err(invalid(
                "Unsupported or ambiguous column mapping in content comparison.",
            ));
        }
        if !key {
            let masked = m.masking_rules.iter().any(|r| {
                r.column.eq_ignore_ascii_case(&to)
                    && !matches!(r.strategy, replicator_core::MaskingStrategy::Null)
            });
            if masked && !matches!(oid, 25 | 1043) {
                return Err(invalid(
                    "Non-text content comparison supports only null masks.",
                ));
            }
            src.push(name);
            dst.push(to);
        }
    }
    if m.masking_rules
        .iter()
        .any(|r| !dst.iter().any(|s| s.eq_ignore_ascii_case(&r.column)))
    {
        return Err(invalid("Masks must refer to mapped non-key columns."));
    }
    let mut x = Cursor::open(source, a, keys, &src).await?;
    let mut y = Cursor::open(target, b, &mapped, &dst).await?;
    let (mut l, mut r) = tokio::try_join!(x.next(), y.next())?;
    let (mut missing, mut extra, mut changed) = (0_i64, 0_i64, 0_i64);
    loop {
        let order = match (&l, &r) {
            (None, None) => break,
            (None, Some(_)) => Ordering::Greater,
            (Some(_), None) => Ordering::Less,
            (Some((k, _)), Some((t, _))) => k.cmp(t),
        };
        match order {
            Ordering::Less => missing += 1,
            Ordering::Greater => extra += 1,
            Ordering::Equal => {
                if let (Some((_, s)), Some((_, t))) = (&l, &r) {
                    let mut expected = values(s, keys.len(), &dst);
                    m.mask_relational_row(&mut expected);
                    if expected != values(t, keys.len(), &dst) {
                        changed += 1;
                    }
                }
            }
        }
        if order != Ordering::Greater {
            l = x.next().await?;
        }
        if order != Ordering::Less {
            r = y.next().await?;
        }
    }
    for db in [source, target] {
        sql(db.batch_execute("CLOSE defnex_rows")).await?;
    }
    Ok(
        json!({"source":a,"target":b,"source_rows":count_a,"target_rows":count_b,
        "comparison":"mapped_content","matched":missing==0 && extra==0 && changed==0,
        "missing":missing,"extra":extra,"changed":changed,"compared_columns":dst.len()+keys.len()}),
    )
}

pub(super) async fn receipt_matches(
    target: &Client,
    pipeline: &str,
    slot: &str,
    commit_lsn: u64,
) -> Result<bool> {
    let lsn = replicator_core::format_pg_lsn(commit_lsn);
    let result = sql(target.query_opt(
        "SELECT slot_name=$2 AND commit_lsn=$3::text::pg_lsn AND payload_sha256 IS NOT NULL
         FROM defnex_control.transaction_receipts WHERE pipeline_id=$1 FOR SHARE",
        &[&pipeline, &slot, &lsn],
    ))
    .await?;
    Ok(result.is_some_and(|r| r.get(0)))
}

pub(super) async fn compare(
    cfg: &PipelineConfig,
    pairs: &[(String, String)],
    publication: Option<&str>,
    source: &Client,
    target: &Client,
    checkpoint: Option<&replicator_core::CheckpointRecord>,
) -> Result<Value> {
    lock(source, pairs.iter().map(|p| p.0.as_str()).collect()).await?;
    lock(target, pairs.iter().map(|p| p.1.as_str()).collect()).await?;
    let position_matched = if cfg.engine.transaction_receipts {
        match (checkpoint.map(|cp| &cp.position), &cfg.source) {
            (
                Some(replicator_core::SourcePosition::PostgresLsn {
                    commit_lsn, slot, ..
                }),
                SourceConfig::Postgres(pg),
            ) if slot == &pg.slot_name && *commit_lsn > 0 => {
                Some(receipt_matches(target, &cfg.pipeline_id, slot, *commit_lsn).await?)
            }
            _ => Some(false),
        }
    } else {
        None
    };
    let mut reports = Vec::new();
    for ((a, b), mapping) in pairs.iter().zip(&cfg.mappings) {
        reports.push(table_report(source, target, a, b, mapping, publication).await?);
    }
    for db in [source, target] {
        sql(db.batch_execute("ROLLBACK")).await?;
    }
    Ok(
        json!({"job_id":cfg.pipeline_id,"matched":position_matched!=Some(false) && reports.iter().all(|r|r["matched"]==true),
        "receipt_matches_checkpoint":position_matched,
        "scope":"share_locked_tables","tables":reports}),
    )
}
