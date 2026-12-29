//! Isolate libpq tools from ambient PG*, service and storage credentials.
use std::{fs::File, io::Seek, path::PathBuf, process::Stdio, time::Duration};

use replicator_core::{ReplicatorError, Result};
use tokio::process::Command;

use super::super::{sql, MetadataConfig, VERSION};

fn tool(name: &str) -> Result<Command> {
    let path = match std::env::var_os("DEFNEX_PG_BIN") {
        None => PathBuf::from(name),
        Some(dir) if PathBuf::from(&dir).is_absolute() => PathBuf::from(dir).join(name),
        Some(_) => {
            return Err(ReplicatorError::config(
                "DEFNEX_PG_BIN must be an absolute directory",
            ))
        }
    };
    let mut cmd = Command::new(path);
    cmd.env_clear()
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    for key in [
        "PATH",
        "SystemRoot",
        "TEMP",
        "TMP",
        "TMPDIR",
        "LANG",
        "LC_ALL",
    ] {
        if let Some(value) = std::env::var_os(key) {
            cmd.env(key, value);
        }
    }
    Ok(cmd)
}

async fn run(cmd: &mut Command, name: &str) -> Result<()> {
    let status = tokio::time::timeout(Duration::from_secs(7200), cmd.status())
        .await
        .map_err(|_| ReplicatorError::transient(format!("{name} timed out")))?
        .map_err(|_| {
            ReplicatorError::config(format!("Cannot start {name}. Check PATH or DEFNEX_PG_BIN"))
        })?;
    // Suppress command diagnostics. Failed SQL and COPY input may contain user data.
    if !status.success() {
        return Err(ReplicatorError::fatal(format!("{name} failed. Check the PostgreSQL client version, database settings and temporary disk space")));
    }
    Ok(())
}

pub(super) async fn dump(config: &MetadataConfig) -> Result<File> {
    let mut cmd = tool("pg_dump")?;
    config.configure_tool(&mut cmd)?;
    let mut file = tempfile::tempfile()?;
    cmd.args([
        "--format=custom",
        "--schema=defnex",
        "--exclude-table-data=defnex.ui_sessions",
        "--exclude-table-data=defnex.login_windows",
        "--no-password",
        "--lock-wait-timeout=30s",
        "--strict-names",
    ])
    .stdout(file.try_clone()?);
    run(&mut cmd, "pg_dump").await?;
    file.rewind()?;
    Ok(file)
}

// Fully decode the dump before allowing a connection that could write to the
// target. A failed pg_restore can never send a partial SQL stream to psql.
pub(super) async fn decode(mut archive: File, output: Option<&File>) -> Result<()> {
    archive.rewind()?;
    let mut cmd = tool("pg_restore")?;
    cmd.args([
        "--format=custom",
        "--no-owner",
        "--no-privileges",
        "--exit-on-error",
        "--file=-",
    ])
    .stdin(archive);
    if let Some(file) = output {
        cmd.stdout(file.try_clone()?);
    }
    run(&mut cmd, "pg_restore").await
}

const EMPTY: &str = "NOT pg_is_in_recovery() AND current_database() NOT IN ('postgres','template0','template1')
    AND NOT EXISTS (SELECT FROM pg_namespace WHERE nspname NOT IN ('public','information_schema') AND nspname !~ '^pg_')
    AND NOT EXISTS (SELECT FROM pg_class WHERE relnamespace='public'::regnamespace)
    AND NOT EXISTS (SELECT FROM pg_proc WHERE pronamespace='public'::regnamespace)
    AND NOT EXISTS (SELECT FROM pg_type WHERE typnamespace='public'::regnamespace)
    AND NOT EXISTS (SELECT FROM pg_extension WHERE extname <> 'plpgsql')
    AND NOT EXISTS (SELECT FROM pg_largeobject_metadata)";

fn restore_command(config: &MetadataConfig, confirmed: &str) -> Result<Command> {
    let mut cmd = tool("psql")?;
    let name = config.configure_tool(&mut cmd)?;
    if name != confirmed
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-.".contains(&c))
    {
        return Err(ReplicatorError::config("Confirm the exact empty target database name using letters, digits, dots, underscores or hyphens"));
    }
    Ok(cmd)
}

pub(super) async fn check_target(config: &MetadataConfig, confirmed: &str) -> Result<()> {
    restore_command(config, confirmed)?;
    let client = config.connect().await?;
    let ok: bool = sql(client.query_one(
        &format!("SELECT current_database()=$1 AND {EMPTY}"),
        &[&confirmed],
    ))
    .await?
    .get(0);
    if !ok {
        return Err(ReplicatorError::config(
            "Restore requires an empty, writable, non-system database. No changes made.",
        ));
    }
    Ok(())
}

pub(super) async fn restore(
    config: &MetadataConfig,
    confirmed: &str,
    archive: File,
    schema: i64,
) -> Result<()> {
    let mut script = tempfile::tempfile()?;
    decode(archive, Some(&script)).await?;
    script.rewind()?;
    let mut cmd = restore_command(config, confirmed)?;
    // restore_command restricts confirmed to a literal name without SQL delimiters.
    // Repeat the target check in the same transaction as the restore, serialized
    // with metadata initialization and other restores.
    let guard = format!(
        "SET LOCAL lock_timeout='10s';
        SELECT pg_advisory_xact_lock(160370001::bigint);
        DO $$ BEGIN IF NOT (current_database()='{confirmed}' AND {EMPTY}) THEN
            RAISE EXCEPTION 'restore requires an empty target'; END IF; END $$"
    );
    let upgrade = match schema {
        5 => concat!(
            include_str!("../006.sql"),
            "\nINSERT INTO defnex.schema_migrations(version) VALUES (6);"
        ),
        6..=11 => "",
        v if v == i64::from(VERSION) => "",
        _ => return Err(ReplicatorError::config("Incompatible backup schema")),
    };
    let security = if schema < 7 {
        concat!(
            include_str!("../007.sql"),
            "\nINSERT INTO defnex.schema_migrations(version) VALUES (7);"
        )
    } else {
        "TRUNCATE defnex.ui_sessions, defnex.login_windows;"
    };
    let siem = if schema < 8 {
        concat!(
            include_str!("../008.sql"),
            "\nINSERT INTO defnex.schema_migrations(version) VALUES (8);"
        )
    } else {
        "UPDATE defnex.siem_state SET paused=true WHERE singleton;"
    };
    let operations = if schema < 9 {
        concat!(
            include_str!("../009.sql"),
            "\nINSERT INTO defnex.schema_migrations(version) VALUES (9);"
        )
    } else {
        "UPDATE defnex.job_schedules SET next_run=NULL,outcome='paused',revision=revision+1;"
    };
    let reports = if schema < 10 {
        concat!(
            include_str!("../010.sql"),
            "\nINSERT INTO defnex.schema_migrations(version) VALUES (10);"
        )
    } else {
        "UPDATE defnex.reconcile_reports SET state='expired' WHERE state IN ('review','applying');"
    };
    let guards = if schema < 11 {
        concat!(
            include_str!("../011.sql"),
            "\nINSERT INTO defnex.schema_migrations(version) VALUES (11);"
        )
    } else {
        ""
    };
    let governance = if schema < 12 {
        concat!(
            include_str!("../012.sql"),
            "\nINSERT INTO defnex.schema_migrations(version) VALUES (12);"
        )
    } else {
        "TRUNCATE defnex.pending_approvals;"
    };
    let pause = format!("DO $$ BEGIN
        IF (SELECT max(version) FROM defnex.schema_migrations) IS DISTINCT FROM {schema}
           OR NOT EXISTS (SELECT FROM defnex.retention_policy WHERE singleton)
           OR NOT EXISTS (SELECT FROM defnex.cleanup_policy WHERE singleton) THEN
            RAISE EXCEPTION 'unexpected metadata schema'; END IF;
        END $$;
        {upgrade}
        {security}
        {siem}
        {operations}
        {reports}
        {guards}
        {governance}
        UPDATE defnex.backup_agent SET version=version+1,last_seen=NULL,destination=NULL,recovery_db=NULL;
        UPDATE defnex.backup_jobs SET state='interrupted',finished_at=clock_timestamp() WHERE state IN ('running','queued');
        UPDATE defnex.retention_policy SET enabled=false,next_run_at=NULL,version=version+1,
            updated_at=clock_timestamp(),updated_by='backup.restore' WHERE singleton;
        UPDATE defnex.cleanup_policy SET enabled=false,destination=NULL,next_run_at=NULL,version=version+1
            WHERE singleton;");
    cmd.args([
        "--no-psqlrc",
        "--no-password",
        "--quiet",
        "--set=ON_ERROR_STOP=1",
        "--single-transaction",
        "--command",
        &guard,
        "--file=-",
        "--command",
        &pause,
    ])
    .stdin(script);
    run(&mut cmd, "psql restore").await?;
    config.check().await.map_err(|_| {
        ReplicatorError::fatal(
            "Restore committed but the metadata check failed. Keep the target isolated.",
        )
    })
}
