//! Bounded reconciliation for a stopped, centrally managed PostgreSQL job.
//! Persist counts, range boundaries and a digest. Approval re-reads the page under locks.
use super::*;
use crate::metadata::{MetadataConfig, PgStore};
use replicator_core::CheckpointStore;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::PathBuf};

#[derive(Debug, clap::Args)]
pub(crate) struct Window {
    #[arg(long)]
    job: String,
    #[arg(long, default_value = "secrets.env")]
    secrets: PathBuf,
    /// One-based mapping number.
    #[arg(long,default_value_t=1,value_parser=clap::value_parser!(i32).range(1..))]
    mapping: i32,
    #[arg(long,default_value_t=500,value_parser=clap::value_parser!(i32).range(1..=5000))]
    limit: i32,
    /// Start after this primary key, instead of the last saved window.
    #[arg(long,allow_hyphen_values=true,conflicts_with_all=["restart","approve","history"])]
    after: Option<i64>,
    /// Ignore saved progress and scan from the first key.
    #[arg(long,conflicts_with_all=["approve","history"])]
    restart: bool,
    /// Repeat read-only checks until interrupted.
    #[arg(long,value_parser=clap::value_parser!(u64).range(1..=31536000),conflicts_with_all=["approve","history"])]
    every_seconds: Option<u64>,
    /// Show the latest 50 reports.
    #[arg(long, conflicts_with = "approve")]
    history: bool,
    /// Approve inserts and updates for this exact report. Never deletes rows.
    #[arg(long,value_name="REPORT_ID",value_parser=clap::value_parser!(i64).range(1..))]
    approve: Option<i64>,
}

type Rows = BTreeMap<i64, String>;

struct Page {
    keys: Vec<i64>,
    next: Option<i64>,
    writes: Vec<i64>,
    missing: usize,
    extra: usize,
}

fn compare(left: &Rows, right: &Rows, limit: usize) -> Page {
    let keys: BTreeSet<i64> = left.keys().chain(right.keys()).copied().collect();
    let more = keys.len() > limit;
    let keys: Vec<_> = keys.into_iter().take(limit).collect();
    let mut page = Page {
        next: keys.last().copied().filter(|_| more),
        keys,
        writes: vec![],
        missing: 0,
        extra: 0,
    };
    for &id in &page.keys {
        match (left.get(&id), right.get(&id)) {
            (None, Some(_)) => page.extra += 1,
            (Some(s), t) if Some(s) != t => {
                if t.is_none() {
                    page.missing += 1;
                }
                page.writes.push(id);
            }
            _ => (),
        }
    }
    page
}

async fn rows(db: &Client, table: &str, key: &str, after: Option<i64>, limit: i32) -> Result<Rows> {
    // Bound each page by keys, without a full-table count or offset pagination.
    let predicate = if after.is_some() {
        format!("WHERE {key} > $2::bigint")
    } else {
        String::new()
    };
    let statement = format!(
        "SELECT k, CASE WHEN sum(octet_length(body)) OVER () <= 16777216 THEN body END
         FROM (SELECT t.{key}::bigint AS k,to_jsonb(t.*)::text AS body FROM ONLY {table} AS t
               {predicate} ORDER BY t.{key} LIMIT $1) bounded ORDER BY k"
    );
    let take = i64::from(limit) + 1;
    let data = if let Some(lower) = after {
        sql(db.query(&statement, &[&take, &lower])).await?
    } else {
        sql(db.query(&statement, &[&take])).await?
    };
    data.into_iter()
        .map(|row| {
            let body = row
                .get::<_, Option<String>>(1)
                .ok_or_else(|| invalid("Window exceeds 16 MiB. Reduce --limit."))?;
            Ok((row.get(0), body))
        })
        .collect()
}

async fn scan(db: &MetadataConfig, args: &Window) -> Result<Value> {
    let job = &args.job;
    let owner = PgStore::acquire(db, job).await?;
    if args.approve.is_some() {
        owner.ensure_resolved().await?;
    }
    let snapshot = db.workspace().await?;
    let cfg = snapshot.pipeline(job, &args.secrets).await?;
    let version = snapshot.version;
    let meta = db.connect().await?;
    let (SourceConfig::Postgres(src), TargetConfig::Postgres(dst)) = (&cfg.source, &cfg.target)
    else {
        return Err(invalid(
            "Window checks require a PostgreSQL source and destination.",
        ));
    };
    let mapping = args.mapping;
    let index = (mapping - 1) as usize;
    let m = cfg
        .mappings
        .get(index)
        .ok_or_else(|| invalid("Unknown mapping number."))?;
    let pairs = tables(&cfg.mappings)?;
    let (a, b) = &pairs[index];
    if m.key_columns.len() != 1
        || !m.masking_rules.is_empty()
        || !m.column_renames.is_empty()
        || m.drop_unmapped_columns
        || !m.mapped_columns.is_empty()
        || m.embed_cdc_meta
        || m.schema_evolution
    {
        return Err(invalid(
            "Window checks need a fixed, untransformed table with one integer key.",
        ));
    }
    let (after, limit, expected) = if let Some(id) = args.approve {
        let row = sql(meta.query_opt(
            "SELECT after_key,page_size,fingerprint FROM defnex.reconcile_reports
             WHERE pipeline_id=$1 AND workspace_version=$2 AND mapping_no=$3 AND report_id=$4
               AND state='review' AND created_at>now()-interval '24 hours'",
            &[job, &version, &mapping, &id],
        ))
        .await?
        .ok_or_else(|| invalid("Report unavailable, expired or already used."))?;
        (row.get(0), row.get(1), Some(row.get::<_, Vec<u8>>(2)))
    } else {
        let cursor = if args.restart || args.after.is_some() {
            args.after
        } else {
            sql(meta.query_opt(
                "SELECT next_key FROM defnex.reconcile_reports
                WHERE pipeline_id=$1 AND workspace_version=$2 AND mapping_no=$3 AND state!='expired'
                ORDER BY report_id DESC LIMIT 1",
                &[job, &version, &mapping],
            ))
            .await?
            .and_then(|r| r.get(0))
        };
        (cursor, args.limit, None)
    };
    let source = open(src.effective_connection_string()?, &src.tls).await?;
    let target = open(dst.effective_connection_string()?, &dst.tls).await?;
    content::lock(&source, BTreeSet::from([a.as_str()])).await?;
    content::lock(&target, BTreeSet::from([b.as_str()])).await?;
    let publication = (!src.use_test_decoding
        && cfg.engine.snapshot_mode != replicator_core::SnapshotMode::InitialOnly)
        .then_some(src.publication_name.as_str());
    let key = &m.key_columns[0];
    if inspect_key(&source, a, publication).await?.as_ref() != Some(key)
        || inspect_key(&target, b, None).await?.as_ref() != Some(key)
    {
        return Err(invalid(
            "Both primary keys must match the mapped integer key.",
        ));
    }
    let cols = content::columns(&source, a, &m.key_columns, publication).await?;
    if cols != content::columns(&target, b, &m.key_columns, None).await?
        || cols
            .values()
            .any(|t| !matches!(*t, 16 | 20 | 21 | 23 | 25 | 1043 | 2950))
    {
        return Err(invalid(
            "Expected identical integer, text, varchar, boolean or UUID columns.",
        ));
    }
    for (client, table) in [(&source, a), (&target, b)] {
        if sql(client.query_one(
            "SELECT EXISTS(SELECT FROM pg_attribute WHERE attrelid=to_regclass($1::text)
            AND attnum>0 AND NOT attisdropped AND (attgenerated<>'' OR attidentity='a'))",
            &[table],
        ))
        .await?
        .get::<_, bool>(0)
        {
            return Err(invalid(
                "Generated or always-identity columns are unsupported.",
            ));
        }
    }
    let key = quote_pg_ident(key);
    let (left, right) = tokio::try_join!(
        rows(&source, a, &key, after, limit),
        rows(&target, b, &key, after, limit)
    )?;
    let page = compare(&left, &right, limit as usize);
    let summary = json!({"job":job,"version":version,"mapping":mapping,"source":a,"target":b,
        "after":after,"next":page.next,"checked":page.keys.len(),"missing":page.missing,
        "changed":page.writes.len()-page.missing,"extra":page.extra,"matched":page.writes.is_empty() && page.extra==0});
    let checkpoint = owner.load().await?;
    let digest = Sha256::digest(serde_json::to_vec(&(
        &summary, limit, checkpoint, &cols, &left, &right,
    ))?)
    .to_vec();
    owner.verify_ownership().await?;
    if let (Some(id), Some(expected)) = (args.approve, expected) {
        if expected != digest || page.writes.is_empty() || page.extra > 0 {
            return Err(invalid(
                "Page changed or contains target-only rows. Review a new report.",
            ));
        }
        // Consume the approval before DML. Never automatically retry an ambiguous commit.
        if sql(meta.execute(
            "UPDATE defnex.reconcile_reports SET state='applying',approved_at=now()
             WHERE report_id=$1 AND state='review' AND created_at>now()-interval '24 hours'",
            &[&id],
        ))
        .await?
            != 1
        {
            return Err(invalid("Approval no longer available."));
        }
        let names: Vec<_> = cols.keys().map(|s| quote_pg_ident(s)).collect();
        let columns = names.join(",");
        let updates = names
            .iter()
            .filter(|s| **s != key)
            .map(|s| format!("{s}=EXCLUDED.{s}"))
            .collect::<Vec<_>>();
        let conflict = if updates.is_empty() {
            "NOTHING".to_owned()
        } else {
            format!("UPDATE SET {}", updates.join(","))
        };
        let write=format!("INSERT INTO {b} ({columns}) SELECT {columns} FROM jsonb_populate_record(NULL::{b},$1::text::jsonb)
            ON CONFLICT ({key}) DO {conflict}");
        for id in &page.writes {
            if sql(target.execute(&write, &[&left[id]])).await? != 1 {
                return Err(invalid("Repair write count mismatch."));
            }
        }
        let verified = rows(&target, b, &key, after, limit).await?;
        if page.keys.iter().any(|k| left.get(k) != verified.get(k)) {
            return Err(invalid("Repair verification failed."));
        }
        owner.verify_ownership().await?;
        sql(source.query_one("SELECT 1", &[])).await?;
        sql(target.batch_execute("COMMIT")).await?;
        sql(meta.execute(
            "UPDATE defnex.reconcile_reports SET state='applied' WHERE report_id=$1",
            &[&id],
        ))
        .await?;
        Ok(json!({"report_id":id,"state":"applied","repaired":page.writes.len()}))
    } else {
        let state = if summary["matched"] == true {
            "matched"
        } else {
            "review"
        };
        let id:i64=sql(meta.query_one(
            "INSERT INTO defnex.reconcile_reports(pipeline_id,workspace_version,mapping_no,after_key,page_size,next_key,summary,fingerprint,state)
             VALUES($1,$2,$3,$4,$5,$6,$7::text::jsonb,$8,$9) RETURNING report_id",
             &[job,&version,&mapping,&after,&limit,&page.next,&summary.to_string(),&digest,&state])).await?.get(0);
        Ok(json!({"report_id":id,"state":state,"summary":summary}))
    }
}

pub(crate) async fn run(db: &MetadataConfig, mut args: Window) -> Result<()> {
    if args.history {
        let client = db.connect().await?;
        let rows = sql(client.query(
            "SELECT (to_jsonb(r)-'fingerprint')::text FROM defnex.reconcile_reports r
            WHERE pipeline_id=$1 ORDER BY report_id DESC LIMIT 50",
            &[&args.job],
        ))
        .await?;
        let reports = rows
            .iter()
            .map(|r| serde_json::from_str::<Value>(r.get(0)))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        println!("{}", json!(reports));
        return Ok(());
    }
    let Some(delay) = args.every_seconds else {
        println!("{}", scan(db, &args).await?);
        return Ok(());
    };
    // Scheduled checks are read-only on the business tables. Keep a single
    // signal listener alive during both scans and sleeps. Repairs are one-shot.
    let scheduled = async {
        loop {
            println!("{}", scan(db, &args).await?);
            args.restart = false;
            args.after = None;
            tokio::time::sleep(Duration::from_secs(delay)).await;
        }
    };
    tokio::select! {
        biased;
        signal = crate::shutdown_signal() => signal.map_err(Into::into),
        result = scheduled => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn union_cursor_handles_negative_keys_and_gaps() {
        let a = Rows::from([
            (i64::MIN, "a".into()),
            (0, "x".into()),
            (1, "a".into()),
            (i64::MAX, "z".into()),
        ]);
        let b = Rows::from([(-2, "b".into()), (0, "y".into()), (i64::MAX, "z".into())]);
        let p = compare(&a, &b, 3);
        assert_eq!((p.missing, p.extra, p.next), (1, 1, Some(0)));
        assert_eq!(p.writes, [i64::MIN, 0]);
        assert_eq!(compare(&a, &b, 5).next, None);
        assert_eq!(compare(&Rows::new(), &Rows::new(), 5).next, None);
    }
}
