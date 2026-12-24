use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::{ReplicatorError, Result};
use crate::model::EngineKind;

/// Unversioned documents use the original v1 format. A binary must understand
/// every supplied key before using or re-serializing an installation.
pub const CONFIG_SCHEMA_VERSION: i64 = 1;

pub(crate) fn decode_settings<T: serde::de::DeserializeOwned + Serialize>(
    input: &str,
    workspace: bool,
) -> Result<T> {
    let mut raw: toml::Value =
        toml::from_str(input).map_err(|_| ReplicatorError::config("invalid settings TOML"))?;
    let root = raw
        .as_table_mut()
        .ok_or_else(|| ReplicatorError::config("expected TOML document"))?;
    if let Some(version) = root.remove("schema_version") {
        if version.as_integer() != Some(CONFIG_SCHEMA_VERSION) {
            return Err(ReplicatorError::config(
                "unsupported configuration schema_version (expected 1)",
            ));
        }
    }
    if workspace && !root.contains_key("databases") && !root.contains_key("jobs") {
        return Err(ReplicatorError::config(
            "expected a workspace with databases or jobs, not a single pipeline or empty file",
        ));
    }
    // Older Helm charts rendered large integer limits in scientific notation.
    // Recover only exact whole numbers from the four affected fields.
    if workspace {
        if let Some(jobs) = root.get_mut("jobs").and_then(toml::Value::as_array_mut) {
            for job in jobs {
                normalize_helm_limits(job);
            }
        }
    } else {
        normalize_helm_limits(&mut raw);
    }
    let settings: T = raw
        .clone()
        .try_into()
        .map_err(|e: toml::de::Error| ReplicatorError::config(e.message()))?;
    let known = toml::Value::try_from(&settings)
        .map_err(|_| ReplicatorError::config("cannot verify settings schema"))?;
    check_keys(&raw, &known)?;
    Ok(settings)
}

fn normalize_helm_limits(job: &mut toml::Value) {
    let Some(engine) = job.get_mut("engine") else {
        return;
    };
    for key in [
        "batch_size",
        "batch_timeout_ms",
        "channel_capacity",
        "max_batch_bytes",
    ] {
        if let Some(value) = engine.get_mut(key) {
            if let Some(n) = value.as_float() {
                if n.fract() == 0.0 && (0.0..=9_007_199_254_740_991.0).contains(&n) {
                    *value = toml::Value::Integer(n as i64);
                }
            }
        }
    }
}

// Serde normally discards unknown fields. Compare keys, not values, so aliases
// and defaults remain valid and an unsupported nested option cannot disappear.
fn check_keys(raw: &toml::Value, known: &toml::Value) -> Result<()> {
    match (raw, known) {
        (toml::Value::Table(input), toml::Value::Table(fields)) => {
            for (key, value) in input {
                // JobSourceOptions omits this one empty list on the wire.
                if key == "partitions"
                    && fields.contains_key("capture_instances")
                    && value.as_array().is_some_and(Vec::is_empty)
                {
                    continue;
                }
                let field = fields.get(key).ok_or_else(|| {
                    ReplicatorError::config(format!("unsupported settings field '{key}'"))
                })?;
                check_keys(value, field)?;
            }
        }
        (toml::Value::Array(input), toml::Value::Array(fields)) => {
            for (item, field) in input.iter().zip(fields) {
                check_keys(item, field)?;
            }
        }
        _ => (),
    }
    Ok(())
}

/// Top-level replication pipeline configuration loaded from TOML.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipelineConfig {
    pub pipeline_id: String,
    #[serde(default)]
    pub engine: EngineConfig,
    pub checkpoint: CheckpointConfig,
    pub source: SourceConfig,
    pub target: TargetConfig,
    #[serde(default)]
    pub mappings: Vec<TableMappingConfig>,
}

impl PipelineConfig {
    pub fn from_toml_str(input: &str) -> Result<Self> {
        Self::from_toml_str_with_lookup(input, &|name| std::env::var(name).ok())
    }

    pub fn from_toml_str_with_lookup(
        input: &str,
        lookup: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        let mut cfg: Self = decode_settings(input, false)?;
        cfg.resolve_secrets_with(lookup)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn from_toml_str_unresolved(input: &str) -> Result<Self> {
        let cfg: Self = decode_settings(input, false)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn from_toml_file_with_lookup(
        path: impl AsRef<Path>,
        lookup: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        let content = std::fs::read_to_string(path.as_ref()).map_err(|e| {
            ReplicatorError::config(format!(
                "failed to read config file '{}': {e}",
                path.as_ref().display()
            ))
        })?;
        Self::from_toml_str_with_lookup(&content, lookup)
    }

    pub fn from_toml_file(path: impl AsRef<Path>) -> Result<Self> {
        let content = std::fs::read_to_string(path.as_ref()).map_err(|e| {
            ReplicatorError::config(format!(
                "failed to read config file '{}': {e}",
                path.as_ref().display()
            ))
        })?;
        Self::from_toml_str(&content)
    }

    pub fn source_engine(&self) -> EngineKind {
        self.source.engine()
    }

    pub fn target_engine(&self) -> EngineKind {
        self.target.engine()
    }

    pub fn validate(&self) -> Result<()> {
        if self.pipeline_id.trim().is_empty() {
            return Err(ReplicatorError::config("pipeline_id must not be empty"));
        }
        self.engine.validate()?;
        self.engine
            .validate_transaction_pair(self.source_engine(), self.target_engine())?;
        if self.engine.preserve_transactions
            && matches!(&self.source,SourceConfig::Postgres(pg) if pg.use_test_decoding)
        {
            return Err(ReplicatorError::config(
                "PostgreSQL transaction mode requires pgoutput",
            ));
        }
        if self.engine.target_receipts
            && (matches!(&self.source,SourceConfig::Postgres(pg) if pg.use_test_decoding)
                || self.mappings.is_empty()
                || self.mappings.iter().any(|m| {
                    m.key_columns.is_empty()
                        || m.target_name.contains('*')
                        || m.target_name
                            .eq_ignore_ascii_case("defnex_delivery_receipts")
                }))
        {
            return Err(ReplicatorError::config(
                "target_receipts requires pgoutput with explicit keyed business tables",
            ));
        }
        if self.engine.catalog_guard
            && (self.mappings.is_empty()
                || self.mappings.iter().any(|m| {
                    m.schema_evolution
                        || m.source_name.contains('*')
                        || m.target_name.contains('*')
                        || m.source_namespace.is_none()
                        || m.target_namespace.is_none()
                })
                || self.engine.snapshot_mode != SnapshotMode::CdcOnly
                || !matches!(
                    self.source,
                    SourceConfig::Postgres(_) | SourceConfig::Mssql(_) | SourceConfig::Oracle(_)
                )
                || !matches!(&self.target,TargetConfig::Postgres(pg) if !pg.auto_create_target)
                    && !matches!(&self.target,TargetConfig::Mssql(db) if !db.auto_create_target)
                    && !matches!(&self.target,TargetConfig::Oracle(db) if !db.auto_create_target))
        {
            return Err(ReplicatorError::config("catalog_guard requires relational CDC with explicit schemas and pre-provisioned tables"));
        }
        if self.engine.snapshot_chunk_rows > 0
            && (self.mappings.is_empty()
                || self.mappings.iter().any(|m| {
                    m.schema_evolution || m.key_columns.is_empty() || m.source_name.contains('*')
                }))
        {
            return Err(ReplicatorError::config(
                "resumable snapshots require fixed, keyed table mappings",
            ));
        }
        let auto_create = match &self.target {
            TargetConfig::Postgres(db) => db.auto_create_target,
            TargetConfig::MongoDb(db) => db.auto_create_target,
            TargetConfig::Mssql(db) => db.auto_create_target,
            TargetConfig::Oracle(db) => db.auto_create_target,
            TargetConfig::Iceberg(db) => db.auto_create_target,
            _ => false,
        };
        if (self.engine.target_fencing || self.engine.delivery_guard)
            && (auto_create || self.mappings.iter().any(|m| m.schema_evolution))
        {
            return Err(ReplicatorError::config(
                "target_fencing and delivery_guard require pre-provisioned tables without schema evolution",
            ));
        }
        if (self.engine.transaction_spool_bytes > 0 || self.engine.transaction_receipts)
            && self.mappings.iter().any(|m| m.schema_evolution)
        {
            return Err(ReplicatorError::config(
                "spooling and receipts require pre-provisioned target columns",
            ));
        }
        self.checkpoint.validate()?;
        self.source.validate()?;
        self.target.validate()?;
        for (idx, mapping) in self.mappings.iter().enumerate() {
            mapping
                .validate()
                .map_err(|e| ReplicatorError::config(format!("mappings[{idx}]: {}", e.message)))?;
        }
        Ok(())
    }
}

/// Initial snapshot mode before streaming CDC.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotMode {
    #[default]
    CdcOnly,
    InitialAndCdc,
    InitialOnly,
}

/// Dead Letter Queue configuration for unrecoverable record/batch failures.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DlqConfig {
    #[serde(default)]
    pub enabled: bool,
    pub path: Option<PathBuf>,
}

/// Mini-batching, backpressure, shutdown, snapshot, DLQ, and retry configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineConfig {
    /// Apply each committed source transaction as an indivisible batch.
    #[serde(default)]
    pub preserve_transactions: bool,
    /// Maximum encrypted spool bytes for one committed transaction. Zero disables spill.
    #[serde(default)]
    pub transaction_spool_bytes: u64,
    #[serde(default)]
    pub transaction_receipts: bool,
    /// Target-native receipt and ownership epoch for deterministic pgoutput delivery.
    #[serde(default)]
    pub target_receipts: bool,
    /// Persist an intent before CDC delivery. An ambiguous write blocks all restarts.
    #[serde(default)]
    pub delivery_guard: bool,
    #[serde(default)]
    pub catalog_guard: bool,
    /// Require a newer metadata run ID on the target before allowing writes.
    #[serde(default)]
    pub target_fencing: bool,
    #[serde(default)]
    pub transaction_spool_dir: Option<PathBuf>,
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    #[serde(default = "default_batch_timeout_ms")]
    pub batch_timeout_ms: u64,
    #[serde(default = "default_channel_capacity")]
    pub channel_capacity: usize,
    #[serde(default = "default_max_batch_bytes")]
    pub max_batch_bytes: usize,
    #[serde(default = "default_flush_on_shutdown")]
    pub flush_on_shutdown: bool,
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
    #[serde(default = "default_retry_initial_ms")]
    pub retry_initial_ms: u64,
    #[serde(default = "default_retry_max_ms")]
    pub retry_max_ms: u64,
    #[serde(default)]
    pub snapshot_mode: SnapshotMode,
    /// Zero selects the streaming snapshot. Positive values opt into target staging.
    #[serde(default)]
    pub snapshot_chunk_rows: usize,
    #[serde(default)]
    pub max_events_per_second: u32,
    #[serde(default = "default_copy_workers")]
    pub snapshot_parallelism: usize,
    #[serde(default = "default_copy_limit")]
    pub snapshot_max_bytes: u64,
    #[serde(default)]
    pub dlq: DlqConfig,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            preserve_transactions: false,
            transaction_spool_bytes: 0,
            transaction_receipts: false,
            target_receipts: false,
            delivery_guard: false,
            catalog_guard: false,
            target_fencing: false,
            transaction_spool_dir: None,
            batch_size: default_batch_size(),
            batch_timeout_ms: default_batch_timeout_ms(),
            channel_capacity: default_channel_capacity(),
            max_batch_bytes: default_max_batch_bytes(),
            flush_on_shutdown: default_flush_on_shutdown(),
            max_retries: default_max_retries(),
            retry_initial_ms: default_retry_initial_ms(),
            retry_max_ms: default_retry_max_ms(),
            snapshot_mode: SnapshotMode::CdcOnly,
            snapshot_chunk_rows: 0,
            max_events_per_second: 0,
            snapshot_parallelism: default_copy_workers(),
            snapshot_max_bytes: default_copy_limit(),
            dlq: DlqConfig::default(),
        }
    }
}

impl EngineConfig {
    pub fn validate_transaction_pair(&self, source: EngineKind, target: EngineKind) -> Result<()> {
        use EngineKind::{MongoDb, Mssql, Oracle, Postgres};
        if self.snapshot_chunk_rows > 0
            && (!matches!(
                source,
                Postgres
                    | Mssql
                    | Oracle
                    | EngineKind::MongoDb
                    | EngineKind::Couchbase
                    | EngineKind::Kafka
            ) || target != Postgres)
        {
            return Err(ReplicatorError::config(
                "resumable snapshots require a supported database or Kafka source and a PostgreSQL target",
            ));
        }
        if self.snapshot_chunk_rows > 0
            && self.snapshot_parallelism != 1
            && matches!(source, EngineKind::Kafka | EngineKind::Couchbase)
        {
            return Err(ReplicatorError::config(
                "Kafka and Couchbase backfills require a single writer to preserve changes to repeated keys",
            ));
        }
        if self.preserve_transactions
            && (!matches!(source, Postgres | Mssql | Oracle)
                || !matches!(target, Postgres | Mssql | Oracle))
        {
            return Err(ReplicatorError::config(
                "preserve_transactions requires PostgreSQL, SQL Server or Oracle on each side",
            ));
        }
        if self.target_receipts
            && (source != Postgres
                || !matches!(target, MongoDb | Mssql | Oracle)
                || !self.target_fencing
                || self.delivery_guard
                || self.snapshot_mode != SnapshotMode::CdcOnly
                || self.dlq.enabled
                || self.transaction_receipts
                || self.transaction_spool_bytes > 0
                || (!self.preserve_transactions && self.batch_size != 1))
        {
            return Err(ReplicatorError::config("target_receipts requires fenced PostgreSQL CDC into MongoDB, SQL Server or Oracle, one event or preserved transaction per batch, without DLQ, delivery_guard or spooling"));
        }
        if self.target_fencing
            && target != Postgres
            && !self.delivery_guard
            && !self.target_receipts
        {
            return Err(ReplicatorError::config(
                "target_fencing on other targets requires delivery_guard or target_receipts",
            ));
        }
        if (self.transaction_spool_bytes > 0 || self.transaction_receipts)
            && (source != Postgres || target != Postgres)
        {
            return Err(ReplicatorError::config(
                "spooling and receipts require a PostgreSQL to PostgreSQL job",
            ));
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        if !(1..=16).contains(&self.snapshot_parallelism)
            || self.snapshot_chunk_rows > 1_000_000
            || (self.snapshot_chunk_rows == 0 && self.snapshot_parallelism != 1)
            || (self.snapshot_chunk_rows > 0
                && (self.snapshot_mode == SnapshotMode::CdcOnly
                    || self.dlq.enabled
                    || self.snapshot_max_bytes == 0))
        {
            return Err(ReplicatorError::config("resumable snapshots require initial mode, 1..1000000 rows, positive stage capacity, 1..16 workers and no DLQ"));
        }
        if self.delivery_guard
            && (self.snapshot_mode != SnapshotMode::CdcOnly
                || self.dlq.enabled
                || self.transaction_receipts
                || self.transaction_spool_bytes > 0)
        {
            return Err(ReplicatorError::config(
                "delivery_guard requires CDC only, without DLQ, spooling or native receipts",
            ));
        }
        if self.transaction_receipts && !self.preserve_transactions {
            return Err(ReplicatorError::config(
                "transaction_receipts requires preserve_transactions",
            ));
        }
        if self.transaction_spool_bytes > 0 && !self.preserve_transactions {
            return Err(ReplicatorError::config(
                "transaction_spool_bytes requires preserve_transactions",
            ));
        }
        if self
            .transaction_spool_dir
            .as_ref()
            .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err(ReplicatorError::config(
                "transaction_spool_dir must not be empty",
            ));
        }
        if self.target_fencing && self.dlq.enabled {
            return Err(ReplicatorError::config(
                "target_fencing requires DLQ to be disabled",
            ));
        }
        if self.preserve_transactions && self.dlq.enabled {
            return Err(ReplicatorError::config(
                "engine.preserve_transactions cannot skip failed transactions through the DLQ",
            ));
        }
        if self.batch_size == 0 {
            return Err(ReplicatorError::config("engine.batch_size must be > 0"));
        }
        if self.batch_timeout_ms == 0 {
            return Err(ReplicatorError::config(
                "engine.batch_timeout_ms must be > 0",
            ));
        }
        if self.channel_capacity == 0 {
            return Err(ReplicatorError::config(
                "engine.channel_capacity must be > 0",
            ));
        }
        if self.max_batch_bytes == 0 {
            return Err(ReplicatorError::config(
                "engine.max_batch_bytes must be > 0",
            ));
        }
        if self.retry_initial_ms > self.retry_max_ms {
            return Err(ReplicatorError::config(
                "engine.retry_initial_ms must be <= engine.retry_max_ms",
            ));
        }
        Ok(())
    }
}

/// Checkpoint persistence configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckpointConfig {
    pub path: PathBuf,
}

impl CheckpointConfig {
    pub fn validate(&self) -> Result<()> {
        if self.path.as_os_str().is_empty() {
            return Err(ReplicatorError::config("checkpoint.path must not be empty"));
        }
        Ok(())
    }
}

/// Shared TLS configuration for pure-Rust Schannel / rustls connectors.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TlsConfig {
    #[serde(default)]
    pub enabled: bool,
    pub ca_cert_path: Option<PathBuf>,
    pub client_cert_path: Option<PathBuf>,
    pub client_key_path: Option<PathBuf>,
    #[serde(default)]
    pub danger_accept_invalid_certs: bool,
}

/// Source CDC connector configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "engine")]
pub enum SourceConfig {
    #[serde(rename = "postgres", alias = "postgresql", alias = "pg")]
    Postgres(PostgresSourceConfig),
    #[serde(rename = "mongodb", alias = "mongo_db", alias = "mongo")]
    MongoDb(MongoSourceConfig),
    #[serde(rename = "mssql", alias = "sqlserver", alias = "sql_server")]
    Mssql(MssqlSourceConfig),
    #[serde(rename = "oracle")]
    Oracle(OracleSourceConfig),
    #[serde(rename = "couchbase", alias = "cb")]
    Couchbase(CouchbaseSourceConfig),
    #[serde(rename = "s3", alias = "aws_s3")]
    S3(S3SourceConfig),
    #[serde(rename = "iceberg", alias = "polaris", alias = "apache_iceberg")]
    Iceberg(Box<IcebergSourceConfig>),
    #[serde(rename = "kafka", alias = "apache_kafka")]
    Kafka(KafkaSourceConfig),
}

impl SourceConfig {
    pub fn engine(&self) -> EngineKind {
        match self {
            SourceConfig::Postgres(_) => EngineKind::Postgres,
            SourceConfig::MongoDb(_) => EngineKind::MongoDb,
            SourceConfig::Mssql(_) => EngineKind::Mssql,
            SourceConfig::Oracle(_) => EngineKind::Oracle,
            SourceConfig::Couchbase(_) => EngineKind::Couchbase,
            SourceConfig::S3(_) => EngineKind::S3,
            SourceConfig::Iceberg(_) => EngineKind::Iceberg,
            SourceConfig::Kafka(_) => EngineKind::Kafka,
        }
    }

    pub fn validate(&self) -> Result<()> {
        match self {
            SourceConfig::Postgres(c) => c.validate(),
            SourceConfig::MongoDb(c) => c.validate(),
            SourceConfig::Mssql(c) => c.validate(),
            SourceConfig::Oracle(c) => c.validate(),
            SourceConfig::Couchbase(c) => c.validate(),
            SourceConfig::S3(c) => c.validate(),
            SourceConfig::Iceberg(c) => c.validate(),
            SourceConfig::Kafka(c) => c.validate(),
        }
    }
}

/// Target database writer configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "engine")]
pub enum TargetConfig {
    #[serde(rename = "postgres", alias = "postgresql", alias = "pg")]
    Postgres(PostgresTargetConfig),
    #[serde(rename = "mongodb", alias = "mongo_db", alias = "mongo")]
    MongoDb(MongoTargetConfig),
    #[serde(rename = "mssql", alias = "sqlserver", alias = "sql_server")]
    Mssql(MssqlTargetConfig),
    #[serde(rename = "oracle")]
    Oracle(OracleTargetConfig),
    #[serde(rename = "couchbase", alias = "cb")]
    Couchbase(CouchbaseTargetConfig),
    #[serde(rename = "s3", alias = "aws_s3")]
    S3(S3TargetConfig),
    #[serde(rename = "iceberg", alias = "polaris", alias = "apache_iceberg")]
    Iceberg(Box<IcebergTargetConfig>),
    #[serde(rename = "kafka", alias = "apache_kafka")]
    Kafka(KafkaTargetConfig),
}

impl TargetConfig {
    pub fn engine(&self) -> EngineKind {
        match self {
            TargetConfig::Postgres(_) => EngineKind::Postgres,
            TargetConfig::MongoDb(_) => EngineKind::MongoDb,
            TargetConfig::Mssql(_) => EngineKind::Mssql,
            TargetConfig::Oracle(_) => EngineKind::Oracle,
            TargetConfig::Couchbase(_) => EngineKind::Couchbase,
            TargetConfig::S3(_) => EngineKind::S3,
            TargetConfig::Iceberg(_) => EngineKind::Iceberg,
            TargetConfig::Kafka(_) => EngineKind::Kafka,
        }
    }

    pub fn validate(&self) -> Result<()> {
        match self {
            TargetConfig::Postgres(c) => c.validate(),
            TargetConfig::MongoDb(c) => c.validate(),
            TargetConfig::Mssql(c) => c.validate(),
            TargetConfig::Oracle(c) => c.validate(),
            TargetConfig::Couchbase(c) => c.validate(),
            TargetConfig::S3(c) => c.validate(),
            TargetConfig::Iceberg(c) => c.validate(),
            TargetConfig::Kafka(c) => c.validate(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostgresSourceConfig {
    pub connection_string: Option<String>,
    pub host: Option<String>,
    pub port: Option<u16>,
    pub database: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub slot_name: String,
    pub publication_name: String,
    #[serde(default = "default_true")]
    pub create_slot_if_missing: bool,
    #[serde(default)]
    pub use_test_decoding: bool,
    pub start_lsn: Option<String>,
    #[serde(default = "default_pg_status_interval_ms")]
    pub status_interval_ms: u64,
    #[serde(default)]
    pub tls: TlsConfig,
}

// A generated credential must be a single libpq value, even when it
// contains spaces, quotes or text resembling connection options.
fn pg_connection_string(
    host: &str,
    port: u16,
    database: &str,
    user: &str,
    password: Option<&str>,
) -> Result<String> {
    fn quote(value: &str) -> Result<String> {
        if value.contains('\0') {
            return Err(ReplicatorError::config(
                "invalid PostgreSQL connection field",
            ));
        }
        Ok(format!(
            "'{}'",
            value.replace('\\', "\\\\").replace('\'', "\\'")
        ))
    }
    let mut cs = format!(
        "host={} port={port} dbname={} user={}",
        quote(host)?,
        quote(database)?,
        quote(user)?
    );
    if let Some(password) = password {
        cs.push_str(" password=");
        cs.push_str(&quote(password)?);
    }
    Ok(cs)
}

impl PostgresSourceConfig {
    pub fn effective_connection_string(&self) -> Result<String> {
        if let Some(cs) = self
            .connection_string
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Ok(cs.to_string());
        }
        let host = self.host.as_deref().unwrap_or("localhost");
        let port = self.port.unwrap_or(5432);
        let db = self
            .database
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                ReplicatorError::config(
                    "postgres source requires either connection_string or database",
                )
            })?;
        let user = self.username.as_deref().unwrap_or("postgres");
        pg_connection_string(host, port, db, user, self.password.as_deref())
    }

    pub fn validate(&self) -> Result<()> {
        let _ = self.effective_connection_string()?;
        if self.slot_name.trim().is_empty() {
            return Err(ReplicatorError::config(
                "postgres source slot_name must not be empty",
            ));
        }
        if !self.use_test_decoding && self.publication_name.trim().is_empty() {
            return Err(ReplicatorError::config(
                "postgres source publication_name must not be empty for pgoutput",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostgresTargetConfig {
    pub connection_string: Option<String>,
    pub host: Option<String>,
    pub port: Option<u16>,
    pub database: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub default_schema: Option<String>,
    #[serde(default)]
    pub auto_create_target: bool,
    #[serde(default = "default_pg_max_params")]
    pub max_params_per_stmt: usize,
    #[serde(default)]
    pub tls: TlsConfig,
}

impl PostgresTargetConfig {
    pub fn effective_connection_string(&self) -> Result<String> {
        if let Some(cs) = self
            .connection_string
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Ok(cs.to_string());
        }
        let host = self.host.as_deref().unwrap_or("localhost");
        let port = self.port.unwrap_or(5432);
        let db = self
            .database
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                ReplicatorError::config(
                    "postgres target requires either connection_string or database",
                )
            })?;
        let user = self.username.as_deref().unwrap_or("postgres");
        pg_connection_string(host, port, db, user, self.password.as_deref())
    }

    pub fn validate(&self) -> Result<()> {
        let _ = self.effective_connection_string()?;
        if self.max_params_per_stmt == 0 {
            return Err(ReplicatorError::config(
                "postgres target max_params_per_stmt must be > 0",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MongoSourceConfig {
    pub uri: String,
    pub database: Option<String>,
    #[serde(default)]
    pub collections: Vec<String>,
    pub batch_size: Option<u32>,
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    #[serde(default)]
    pub tls: TlsConfig,
}

impl MongoSourceConfig {
    pub fn validate(&self) -> Result<()> {
        if self.uri.trim().is_empty() {
            return Err(ReplicatorError::config(
                "mongodb source uri must not be empty",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MongoTargetConfig {
    pub uri: String,
    pub database: String,
    #[serde(default = "default_true")]
    pub ordered_writes: bool,
    #[serde(default)]
    pub auto_create_target: bool,
    #[serde(default)]
    pub tls: TlsConfig,
}

impl MongoTargetConfig {
    pub fn validate(&self) -> Result<()> {
        if self.uri.trim().is_empty() {
            return Err(ReplicatorError::config(
                "mongodb target uri must not be empty",
            ));
        }
        if self.database.trim().is_empty() {
            return Err(ReplicatorError::config(
                "mongodb target database must not be empty",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MssqlSourceConfig {
    pub host: String,
    #[serde(default = "default_mssql_port")]
    pub port: u16,
    pub database: String,
    pub username: String,
    pub password: String,
    #[serde(default)]
    pub capture_instances: Vec<String>,
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    #[serde(default)]
    pub trust_server_certificate: bool,
    #[serde(default)]
    pub tls: TlsConfig,
}

impl MssqlSourceConfig {
    pub fn validate(&self) -> Result<()> {
        if self.host.trim().is_empty() || self.database.trim().is_empty() {
            return Err(ReplicatorError::config(
                "mssql source host and database must not be empty",
            ));
        }
        if self.username.trim().is_empty() {
            return Err(ReplicatorError::config(
                "mssql source username must not be empty",
            ));
        }
        if self.capture_instances.is_empty() {
            return Err(ReplicatorError::config(
                "mssql source capture_instances must contain at least one capture instance",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MssqlTargetConfig {
    pub host: String,
    #[serde(default = "default_mssql_port")]
    pub port: u16,
    pub database: String,
    pub username: String,
    pub password: String,
    pub default_schema: Option<String>,
    #[serde(default)]
    pub trust_server_certificate: bool,
    #[serde(default)]
    pub auto_create_target: bool,
    #[serde(default = "default_mssql_max_params")]
    pub max_params_per_stmt: usize,
    #[serde(default)]
    pub tls: TlsConfig,
}

impl MssqlTargetConfig {
    pub fn validate(&self) -> Result<()> {
        if self.host.trim().is_empty() || self.database.trim().is_empty() {
            return Err(ReplicatorError::config(
                "mssql target host and database must not be empty",
            ));
        }
        if self.username.trim().is_empty() {
            return Err(ReplicatorError::config(
                "mssql target username must not be empty",
            ));
        }
        if self.max_params_per_stmt == 0 || self.max_params_per_stmt > 2099 {
            return Err(ReplicatorError::config(
                "mssql target max_params_per_stmt must be in 1..=2099",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OracleSourceConfig {
    pub host: String,
    #[serde(default = "default_oracle_port")]
    pub port: u16,
    pub service_name: String,
    pub username: String,
    pub password: String,
    #[serde(default)]
    pub schemas: Vec<String>,
    #[serde(default)]
    pub tables: Vec<String>,
    pub start_scn: Option<u64>,
    #[serde(default)]
    pub committed_data_only: bool,
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    #[serde(default = "default_oracle_dict_mode")]
    pub dictionary_mode: String,
    #[serde(default)]
    pub tls: TlsConfig,
}

impl OracleSourceConfig {
    pub fn validate(&self) -> Result<()> {
        if self.host.trim().is_empty() || self.service_name.trim().is_empty() {
            return Err(ReplicatorError::config(
                "oracle source host and service_name must not be empty",
            ));
        }
        if self.username.trim().is_empty() {
            return Err(ReplicatorError::config(
                "oracle source username must not be empty",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OracleTargetConfig {
    pub host: String,
    #[serde(default = "default_oracle_port")]
    pub port: u16,
    pub service_name: String,
    pub username: String,
    pub password: String,
    pub default_schema: Option<String>,
    #[serde(default)]
    pub auto_create_target: bool,
    #[serde(default)]
    pub tls: TlsConfig,
}

impl OracleTargetConfig {
    pub fn validate(&self) -> Result<()> {
        if self.host.trim().is_empty() || self.service_name.trim().is_empty() {
            return Err(ReplicatorError::config(
                "oracle target host and service_name must not be empty",
            ));
        }
        if self.username.trim().is_empty() {
            return Err(ReplicatorError::config(
                "oracle target username must not be empty",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CouchbaseSourceConfig {
    pub hosts: Vec<String>,
    pub bucket: String,
    pub username: String,
    pub password: String,
    pub scope: Option<String>,
    #[serde(default)]
    pub collections: Vec<String>,
    #[serde(default = "default_true")]
    pub enable_collections: bool,
    #[serde(default = "default_true")]
    pub enable_compression: bool,
    pub dcp_connection_name: Option<String>,
    #[serde(default = "default_cb_buffer_ack_bytes")]
    pub buffer_ack_bytes: u32,
    #[serde(default)]
    pub tls: TlsConfig,
}

impl CouchbaseSourceConfig {
    pub fn validate(&self) -> Result<()> {
        if self.hosts.is_empty() || self.hosts.iter().all(|h| h.trim().is_empty()) {
            return Err(ReplicatorError::config(
                "couchbase source hosts must not be empty",
            ));
        }
        if self.bucket.trim().is_empty() {
            return Err(ReplicatorError::config(
                "couchbase source bucket must not be empty",
            ));
        }
        if self.username.trim().is_empty() {
            return Err(ReplicatorError::config(
                "couchbase source username must not be empty",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CouchbaseTargetConfig {
    pub connection_string: String,
    pub bucket: String,
    pub username: String,
    pub password: String,
    pub scope: Option<String>,
    pub collection: Option<String>,
    #[serde(default = "default_cb_max_concurrency")]
    pub max_concurrency: usize,
    #[serde(default)]
    pub tls: TlsConfig,
}

impl CouchbaseTargetConfig {
    pub fn validate(&self) -> Result<()> {
        if self.connection_string.trim().is_empty() {
            return Err(ReplicatorError::config(
                "couchbase target connection_string must not be empty",
            ));
        }
        if self.bucket.trim().is_empty() {
            return Err(ReplicatorError::config(
                "couchbase target bucket must not be empty",
            ));
        }
        if self.username.trim().is_empty() {
            return Err(ReplicatorError::config(
                "couchbase target username must not be empty",
            ));
        }
        if self.max_concurrency == 0 {
            return Err(ReplicatorError::config(
                "couchbase target max_concurrency must be > 0",
            ));
        }
        Ok(())
    }
}

/// Amazon S3 / S3-compatible object storage target configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3TargetConfig {
    pub bucket: String,
    pub prefix: Option<String>,
    #[serde(default = "default_s3_region")]
    pub region: String,
    pub endpoint: Option<String>,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    #[serde(default = "default_true")]
    pub path_style: bool,
    #[serde(default = "default_s3_format")]
    pub format: String,
    #[serde(default)]
    pub tls: TlsConfig,
}

impl S3TargetConfig {
    pub fn validate(&self) -> Result<()> {
        if self.bucket.trim().is_empty() {
            return Err(ReplicatorError::config(
                "s3 target bucket must not be empty",
            ));
        }
        if self.region.trim().is_empty() {
            return Err(ReplicatorError::config(
                "s3 target region must not be empty",
            ));
        }
        if self.access_key_id.trim().is_empty() || self.secret_access_key.trim().is_empty() {
            return Err(ReplicatorError::config(
                "s3 target access_key_id and secret_access_key must not be empty",
            ));
        }
        Ok(())
    }
}

/// Apache Polaris (Iceberg REST) Catalog configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolarisCatalogConfig {
    pub catalog_uri: String,
    pub warehouse: String,
    pub prefix: Option<String>,
    pub oauth_token_url: Option<String>,
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub bearer_token: Option<String>,
    #[serde(default = "default_polaris_scope")]
    pub scope: String,
}

impl PolarisCatalogConfig {
    pub fn validate(&self) -> Result<()> {
        if self.catalog_uri.trim().is_empty() {
            return Err(ReplicatorError::config(
                "iceberg polaris catalog_uri must not be empty",
            ));
        }
        if self.warehouse.trim().is_empty() {
            return Err(ReplicatorError::config(
                "iceberg polaris warehouse must not be empty",
            ));
        }
        let has_oauth = self
            .client_id
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            && self
                .client_secret
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty());
        let has_bearer = self
            .bearer_token
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        if !has_oauth && !has_bearer {
            return Err(ReplicatorError::config(
                "iceberg polaris requires either (client_id + client_secret) or bearer_token",
            ));
        }
        Ok(())
    }
}

/// Apache Iceberg table target backed by Polaris REST Catalog and S3 storage.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcebergTargetConfig {
    pub catalog: PolarisCatalogConfig,
    pub default_namespace: Option<String>,
    #[serde(default = "default_true")]
    pub auto_create_target: bool,
    pub s3: S3TargetConfig,
}

impl IcebergTargetConfig {
    pub fn validate(&self) -> Result<()> {
        self.catalog.validate()?;
        self.s3.validate()?;
        Ok(())
    }
}

/// Amazon S3 / S3-compatible object storage incremental source configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3SourceConfig {
    pub bucket: String,
    pub prefix: Option<String>,
    #[serde(default = "default_s3_region")]
    pub region: String,
    pub endpoint: Option<String>,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    #[serde(default = "default_true")]
    pub path_style: bool,
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    pub target_entity: Option<String>,
    #[serde(default)]
    pub tls: TlsConfig,
}

impl S3SourceConfig {
    pub fn validate(&self) -> Result<()> {
        if self.bucket.trim().is_empty() {
            return Err(ReplicatorError::config(
                "s3 source bucket must not be empty",
            ));
        }
        if self.region.trim().is_empty() {
            return Err(ReplicatorError::config(
                "s3 source region must not be empty",
            ));
        }
        if self.access_key_id.trim().is_empty() || self.secret_access_key.trim().is_empty() {
            return Err(ReplicatorError::config(
                "s3 source access_key_id and secret_access_key must not be empty",
            ));
        }
        Ok(())
    }
}

/// Apache Iceberg / Polaris Catalog incremental snapshot source configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcebergSourceConfig {
    pub catalog: PolarisCatalogConfig,
    pub namespace: String,
    #[serde(default)]
    pub tables: Vec<String>,
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    pub s3: S3TargetConfig,
    #[serde(default)]
    pub tls: TlsConfig,
}

impl IcebergSourceConfig {
    pub fn validate(&self) -> Result<()> {
        self.catalog.validate()?;
        self.s3.validate()?;
        if self.namespace.trim().is_empty() {
            return Err(ReplicatorError::config(
                "iceberg source namespace must not be empty",
            ));
        }
        if self.tables.is_empty() {
            return Err(ReplicatorError::config(
                "iceberg source tables must contain at least one table",
            ));
        }
        Ok(())
    }
}

/// Apache Kafka incremental partition-offset source configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KafkaSourceConfig {
    pub brokers: Vec<String>,
    pub topic: String,
    #[serde(default)]
    pub partitions: Vec<i32>,
    pub sasl_username: Option<String>,
    pub sasl_password: Option<String>,
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    #[serde(default = "default_kafka_max_wait_ms")]
    pub max_wait_ms: i32,
    #[serde(default)]
    pub tls: TlsConfig,
}

impl KafkaSourceConfig {
    pub fn validate(&self) -> Result<()> {
        if self.brokers.is_empty() || self.brokers.iter().all(|b| b.trim().is_empty()) {
            return Err(ReplicatorError::config(
                "kafka source brokers must not be empty",
            ));
        }
        if self.topic.trim().is_empty() {
            return Err(ReplicatorError::config(
                "kafka source topic must not be empty",
            ));
        }
        Ok(())
    }
}

/// Apache Kafka producer target configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KafkaTargetConfig {
    pub brokers: Vec<String>,
    pub topic: Option<String>,
    #[serde(default = "default_kafka_compression")]
    pub compression: String,
    pub sasl_username: Option<String>,
    pub sasl_password: Option<String>,
    #[serde(default)]
    pub tls: TlsConfig,
}

impl KafkaTargetConfig {
    pub fn validate(&self) -> Result<()> {
        if self.brokers.is_empty() || self.brokers.iter().all(|b| b.trim().is_empty()) {
            return Err(ReplicatorError::config(
                "kafka target brokers must not be empty",
            ));
        }
        Ok(())
    }
}

fn default_kafka_max_wait_ms() -> i32 {
    250
}

fn default_kafka_compression() -> String {
    "snappy".to_string()
}

/// Entity and schema mapping rules between source and target.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TableMappingConfig {
    pub source_namespace: Option<String>,
    pub source_name: String,
    pub target_namespace: Option<String>,
    pub target_name: String,
    #[serde(default)]
    pub key_columns: Vec<String>,
    #[serde(default)]
    pub column_renames: BTreeMap<String, String>,
    pub doc_id_column: Option<String>,
    pub doc_id_field: Option<String>,
    #[serde(default)]
    pub unflatten_dot_paths: bool,
    pub unflatten_separator: Option<String>,
    pub flatten_separator: Option<String>,
    pub max_flatten_depth: Option<usize>,
    pub overflow_json_column: Option<String>,
    #[serde(default)]
    pub mapped_columns: Vec<String>,
    #[serde(default)]
    pub embed_cdc_meta: bool,
    #[serde(default)]
    pub drop_unmapped_columns: bool,
    #[serde(default)]
    pub schema_evolution: bool,
    #[serde(default)]
    pub masking_rules: Vec<MaskingRuleConfig>,
}

/// Strategy for on-the-fly data masking during mini-batch replication.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaskingStrategy {
    /// Replace value with SQL/JSON NULL.
    Null,
    /// Replace value with a fixed redaction string (default `"***REDACTED***"`).
    Redact,
    /// Deterministic SHA-256 hex digest (optionally salted).
    #[serde(alias = "hash")]
    HashSha256,
    /// Keep leading/trailing characters and mask the middle (e.g. `53******67`).
    Partial,
    /// Mask local part of an email address while preserving domain (`m***@example.com`).
    Email,
}

/// Per-column / per-field on-the-fly masking rule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaskingRuleConfig {
    /// Target column or dot-path field name to mask.
    pub column: String,
    pub strategy: MaskingStrategy,
    /// Custom replacement string for `Redact` (defaults to `"***REDACTED***"`).
    #[serde(default)]
    pub replacement: Option<String>,
    /// Optional salt for `HashSha256`.
    #[serde(default)]
    pub salt: Option<String>,
    /// Number of leading characters to keep for `Partial` (defaults to 2).
    #[serde(default)]
    pub keep_prefix: Option<usize>,
    /// Number of trailing characters to keep for `Partial` (defaults to 2).
    #[serde(default)]
    pub keep_suffix: Option<usize>,
    /// Mask character for `Partial` (defaults to `'*'`).
    #[serde(default)]
    pub mask_char: Option<char>,
}

impl TableMappingConfig {
    pub fn validate(&self) -> Result<()> {
        if self.source_name.trim().is_empty() {
            return Err(ReplicatorError::config("source_name must not be empty"));
        }
        if self.target_name.trim().is_empty() {
            return Err(ReplicatorError::config("target_name must not be empty"));
        }
        if let Some(depth) = self.max_flatten_depth {
            if depth == 0 {
                return Err(ReplicatorError::config(
                    "max_flatten_depth must be > 0 when specified",
                ));
            }
        }
        for (idx, rule) in self.masking_rules.iter().enumerate() {
            if rule.column.trim().is_empty() {
                return Err(ReplicatorError::config(format!(
                    "masking_rules[{idx}].column must not be empty"
                )));
            }
        }
        Ok(())
    }
}

fn default_copy_workers() -> usize {
    1
}
fn default_copy_limit() -> u64 {
    8 * 1024 * 1024 * 1024
}

fn default_batch_size() -> usize {
    500
}
fn default_batch_timeout_ms() -> u64 {
    250
}
fn default_channel_capacity() -> usize {
    4096
}
fn default_max_batch_bytes() -> usize {
    8 * 1024 * 1024
}
fn default_flush_on_shutdown() -> bool {
    true
}
fn default_max_retries() -> u32 {
    5
}
fn default_retry_initial_ms() -> u64 {
    100
}
fn default_retry_max_ms() -> u64 {
    10_000
}
fn default_true() -> bool {
    true
}
fn default_pg_status_interval_ms() -> u64 {
    5000
}
fn default_pg_max_params() -> usize {
    32_000
}
fn default_poll_interval_ms() -> u64 {
    250
}
fn default_mssql_port() -> u16 {
    1433
}
fn default_mssql_max_params() -> usize {
    1800
}
fn default_oracle_port() -> u16 {
    1521
}
fn default_oracle_dict_mode() -> String {
    "DICT_FROM_ONLINE_CATALOG".to_string()
}
fn default_cb_buffer_ack_bytes() -> u32 {
    1024 * 1024
}
fn default_cb_max_concurrency() -> usize {
    16
}
fn default_s3_region() -> String {
    "us-east-1".to_string()
}
fn default_s3_format() -> String {
    "jsonl".to_string()
}
fn default_polaris_scope() -> String {
    "PRINCIPAL_ROLE:ALL".to_string()
}
