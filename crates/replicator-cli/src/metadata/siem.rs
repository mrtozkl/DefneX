//! The exporter owns a session lock, never a transaction during HTTP.
//! Only an accepted POST can advance the cursor and retire a pending item.
mod sender;

use super::{sql, sql_with_timeout, Client, Duration, MetadataConfig, ReplicatorError, Result};
use clap::Subcommand;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Start capture or resume the pinned HTTPS destination. Does not send events.
    Enable,
    /// Stop forwarding after the current request. Keep queuing new events.
    Pause,
    /// Show queue counters and delivery state without reading credentials.
    Status,
    /// Verify the entire pending chain against both recorded endpoints.
    Verify,
    /// Deliver one bounded group in order. Retry with the same IDs on the next run.
    Send {
        #[arg(long, default_value_t=100, value_parser=clap::value_parser!(u32).range(1..=1000))]
        limit: u32,
    },
    /// Deliver continuously, retrying with backoff after failures.
    Serve,
}

/// Keep only clap's canonical operation names and an optional job identifier.
/// Offline commands and disaster recovery must never connect to a source DB.
/// Status checks and delivery must not recursively enqueue their own audit.
pub(crate) struct CliOperation {
    action: String,
    job: Option<String>,
}

impl CliOperation {
    pub(crate) fn from_matches(mut args: &clap::ArgMatches) -> Option<Self> {
        let mut action = String::from("cli");
        let mut job = None;
        while let Some((name, sub)) = args.subcommand() {
            action.push('.');
            action.push_str(name);
            if let Ok(Some(id)) = sub.try_get_one::<String>("job") {
                job = Some(id.chars().filter(|c| !c.is_control()).take(200).collect());
            }
            args = sub;
        }
        if ![
            "cli.run",
            "cli.dlq.",
            "cli.synthetic",
            "cli.export-k8s",
            "cli.metadata.",
        ]
        .iter()
        .any(|prefix| action.starts_with(prefix))
            || action.starts_with("cli.metadata.siem.")
            || matches!(
                action.as_str(),
                "cli.metadata.backup.verify" | "cli.metadata.backup.restore"
            )
        {
            return None;
        }
        Some(Self { action, job })
    }

    pub(crate) async fn record(self, ok: bool) {
        let Ok(Some(cfg)) = MetadataConfig::from_env() else {
            return;
        };
        let write = async {
            let client = cfg.connect().await?;
            sql(client.query_one(
                "SELECT defnex.internal_audit('cli',$1,$2,'{}',$3)",
                &[&self.action, &self.job, &ok],
            ))
            .await
        };
        if !matches!(
            tokio::time::timeout(Duration::from_secs(3), write).await,
            Ok(Ok(_))
        ) {
            // The operation may have committed. Never induce a second execution.
            eprintln!(
                "Warning: central audit unavailable for {} (success={ok})",
                self.action
            );
        }
    }
}

fn broken() -> ReplicatorError {
    ReplicatorError::checkpoint(
        "SIEM audit chain is inconsistent. Check the external receipt before resuming",
    )
}

async fn status(client: &Client) -> Result<Value> {
    let row = sql(client.query_one(
        "SELECT json_build_object('stream_id',stream_id,'enabled',destination IS NOT NULL,'paused',paused,
          'issued',issued,'delivered',delivered,'pending',issued-delivered,
          'head_sha256',encode(head,'hex'),'delivered_sha256',encode(anchor,'hex'),
          'last_delivery_at',last_delivery_at,'oldest_pending_at',(SELECT queued_at FROM defnex.siem_outbox ORDER BY seq LIMIT 1))::text
         FROM defnex.siem_state WHERE singleton", &[])).await?;
    Ok(serde_json::from_str(row.get(0))?)
}

async fn verify(client: &Client) -> Result<()> {
    // One MVCC snapshot, including concurrent queue inserts and acknowledgments.
    let ok: bool = sql_with_timeout(Duration::from_secs(120),client.query_one(
        "WITH chain AS (
           SELECT seq,digest,payload,lag(digest) OVER (ORDER BY seq) AS previous
           FROM defnex.siem_outbox
         )
         SELECT (SELECT count(*) FROM defnex.siem_outbox)=issued-delivered
           AND NOT EXISTS (SELECT FROM chain WHERE seq<=delivered OR seq>issued
              OR sha256(coalesce(previous,anchor) || int8send(seq) || convert_to(payload,'UTF8'))<>digest)
           AND head=coalesce((SELECT digest FROM defnex.siem_outbox ORDER BY seq DESC LIMIT 1),anchor)
         FROM defnex.siem_state WHERE singleton", &[])).await?.get(0);
    if !ok {
        return Err(broken());
    }
    Ok(())
}

async fn configure(client: &mut Client, pause: bool) -> Result<()> {
    let tx = sql(client.transaction()).await?;
    let action = if pause {
        if sql(tx.execute(
            "UPDATE defnex.siem_state SET paused=true WHERE singleton AND destination IS NOT NULL",
            &[],
        ))
        .await?
            != 1
        {
            return Err(ReplicatorError::config(
                "Enable SIEM capture before pausing",
            ));
        }
        "siem.pause"
    } else {
        let fingerprint = sender::destination()?;
        if sql(tx.execute(
            "UPDATE defnex.siem_state SET destination=$1,paused=false
             WHERE singleton AND (destination IS NULL OR destination=$1)",
            &[&fingerprint],
        ))
        .await?
            != 1
        {
            return Err(ReplicatorError::config(
                "SIEM destination differs from the registered endpoint",
            ));
        }
        "siem.enable"
    };
    sql(tx.query_one(
        "SELECT defnex.internal_audit('cli',$1,NULL,'{}',true)",
        &[&action],
    ))
    .await?;
    sql(tx.commit()).await
}

fn hash(previous: &[u8], seq: i64, payload: &str) -> Vec<u8> {
    Sha256::new()
        .chain_update(previous)
        .chain_update(seq.to_be_bytes())
        .chain_update(payload.as_bytes())
        .finalize()
        .to_vec()
}

async fn deliver(client: &mut Client, sender: &sender::Sender) -> Result<bool> {
    let row = sql(client.query_one(
        "SELECT s.stream_id::text,s.destination,s.paused,s.issued,s.delivered,s.anchor,s.head,
                q.digest, CASE WHEN octet_length(q.payload) <= 8388608 THEN q.payload END
         FROM defnex.siem_state s LEFT JOIN defnex.siem_outbox q ON q.seq=s.delivered+1
         WHERE s.singleton",
        &[],
    ))
    .await?;
    if row.get::<_, bool>(2) {
        return Ok(false);
    }
    if row.get::<_, Option<&str>>(1) != Some(sender.fingerprint().as_str()) {
        return Err(ReplicatorError::config(
            "SIEM destination mismatch. No event sent",
        ));
    }
    let stream: &str = row.get(0);
    let issued: i64 = row.get(3);
    let delivered: i64 = row.get(4);
    let anchor: &[u8] = row.get(5);
    let head: &[u8] = row.get(6);
    if delivered == issued {
        if anchor != head || row.get::<_, Option<&[u8]>>(7).is_some() {
            return Err(broken());
        }
        return Ok(false);
    }
    let seq = delivered + 1;
    let digest: &[u8] = row.get::<_, Option<&[u8]>>(7).ok_or_else(broken)?;
    let payload: &str = row.get::<_, Option<&str>>(8).ok_or_else(|| {
        ReplicatorError::checkpoint("SIEM event exceeds the 8 MiB delivery limit")
    })?;
    if digest != hash(anchor, seq, payload) || (seq == issued && digest != head) {
        return Err(broken());
    }
    sender.post(stream, seq, anchor, digest, payload).await?;

    let tx = sql(client.transaction()).await?;
    let advanced = sql(tx.execute(
        "UPDATE defnex.siem_state SET delivered=$1,anchor=$2,last_delivery_at=clock_timestamp()
         WHERE singleton AND stream_id::text=$3 AND delivered=$4 AND anchor=$5",
        &[&seq, &digest, &stream, &delivered, &anchor],
    ))
    .await?;
    if advanced != 1
        || sql(tx.execute(
            "DELETE FROM defnex.siem_outbox WHERE seq=$1 AND digest=$2 AND payload=$3",
            &[&seq, &digest, &payload],
        ))
        .await?
            != 1
    {
        return Err(broken());
    }
    sql(tx.commit()).await?;
    Ok(true)
}

async fn send(cfg: &MetadataConfig, limit: u32) -> Result<u32> {
    let mut client = cfg.connect().await?;
    let locked: bool = sql(client.query_one("SELECT pg_try_advisory_lock(160370008::bigint)", &[]))
        .await?
        .get(0);
    if !locked {
        return Err(ReplicatorError::transient("Another SIEM sender is active"));
    }
    let sender = sender::Sender::load().await?;
    let mut sent = 0;
    while sent < limit && deliver(&mut client, &sender).await? {
        sent += 1;
    }
    Ok(sent)
}

async fn serve(cfg: &MetadataConfig) -> Result<()> {
    let mut retry = 1;
    loop {
        let delay = match send(cfg, 100).await {
            Ok(n) => {
                retry = 1;
                if n == 100 {
                    0
                } else {
                    5
                }
            }
            Err(err) => {
                retry = (retry * 2).min(60);
                eprintln!("SIEM delivery suspended for {retry}s: {err}");
                retry
            }
        };
        tokio::time::sleep(Duration::from_secs(delay)).await;
    }
}

pub(super) async fn execute(cfg: &MetadataConfig, command: Command) -> Result<()> {
    if let Command::Serve = command {
        return tokio::select! {
            result = crate::shutdown_signal() => { result?; Ok(()) }
            result = serve(cfg) => result,
        };
    }
    if let Command::Send { limit } = command {
        let sent = send(cfg, limit).await?;
        println!("{}", json!({"sent":sent}));
        return Ok(());
    }
    let mut client = cfg.connect().await?;
    match command {
        Command::Enable => configure(&mut client, false).await?,
        Command::Pause => configure(&mut client, true).await?,
        Command::Verify => {
            verify(&client).await?;
            println!("{}", json!({"verified":true}));
            return Ok(());
        }
        Command::Status => {}
        _ => unreachable!(),
    }
    println!("{}", status(&client).await?);
    Ok(())
}
