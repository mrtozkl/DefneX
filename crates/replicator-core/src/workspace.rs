use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::config::{
    CheckpointConfig, CouchbaseSourceConfig, CouchbaseTargetConfig, EngineConfig,
    IcebergSourceConfig, IcebergTargetConfig, KafkaSourceConfig, KafkaTargetConfig,
    MongoSourceConfig, MongoTargetConfig, MssqlSourceConfig, MssqlTargetConfig, OracleSourceConfig,
    OracleTargetConfig, PipelineConfig, PolarisCatalogConfig, PostgresSourceConfig,
    PostgresTargetConfig, S3SourceConfig, S3TargetConfig, SourceConfig, TableMappingConfig,
    TargetConfig, TlsConfig,
};
use crate::error::{ReplicatorError, Result};
use crate::model::EngineKind;
use crate::secrets::{resolve_placeholders, MASKED_SECRET};

/// Top-level multi-database, multi-job configuration for Defnex Control Plane.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkspaceConfig {
    #[serde(default)]
    pub databases: BTreeMap<String, DatabaseDefinition>,
    #[serde(default)]
    pub jobs: Vec<JobDefinition>,
}

/// Named database connection definition (shared across N jobs).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseDefinition {
    pub engine: EngineKind,
    pub host: Option<String>,
    pub port: Option<u16>,
    pub database: Option<String>,
    pub service_name: Option<String>,
    pub bucket: Option<String>,
    #[serde(default)]
    pub hosts: Vec<String>,
    pub connection_string: Option<String>,
    pub uri: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    // S3 / Object Storage fields
    pub s3_bucket: Option<String>,
    pub s3_prefix: Option<String>,
    pub s3_region: Option<String>,
    pub s3_endpoint: Option<String>,
    pub s3_path_style: Option<bool>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    // Polaris / Iceberg Catalog fields
    pub polaris_catalog_uri: Option<String>,
    pub polaris_warehouse: Option<String>,
    pub polaris_client_id: Option<String>,
    pub polaris_client_secret: Option<String>,
    // Kafka fields
    pub kafka_topic: Option<String>,
    #[serde(default)]
    pub tls: TlsConfig,
}

impl Default for DatabaseDefinition {
    fn default() -> Self {
        Self {
            engine: EngineKind::Postgres,
            host: None,
            port: None,
            database: None,
            service_name: None,
            bucket: None,
            hosts: vec![],
            connection_string: None,
            uri: None,
            username: None,
            password: None,
            s3_bucket: None,
            s3_prefix: None,
            s3_region: None,
            s3_endpoint: None,
            s3_path_style: None,
            access_key_id: None,
            secret_access_key: None,
            polaris_catalog_uri: None,
            polaris_warehouse: None,
            polaris_client_id: None,
            polaris_client_secret: None,
            kafka_topic: None,
            tls: TlsConfig::default(),
        }
    }
}

/// Optional engine-specific source CDC parameters for a job.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct JobSourceOptions {
    pub slot_name: Option<String>,
    pub publication_name: Option<String>,
    #[serde(default)]
    pub schemas: Vec<String>,
    #[serde(default)]
    pub tables: Vec<String>,
    #[serde(default)]
    pub collections: Vec<String>,
    #[serde(default)]
    pub capture_instances: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub partitions: Vec<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_workers: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_index: Option<usize>,
    pub scope: Option<String>,
}

/// Optional engine-specific target writer parameters for a job.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct JobTargetOptions {
    pub default_schema: Option<String>,
    #[serde(default = "default_true")]
    pub auto_create_target: bool,
    pub scope: Option<String>,
    pub collection: Option<String>,
    #[serde(default = "default_true")]
    pub ordered_writes: bool,
}

fn default_true() -> bool {
    true
}

/// Independent replication job definition (1 source DB -> 1 target DB, N table mappings).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobDefinition {
    pub job_id: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub source_db_id: String,
    pub target_db_id: String,
    pub checkpoint_path: PathBuf,
    #[serde(default)]
    pub engine: EngineConfig,
    #[serde(default)]
    pub mappings: Vec<TableMappingConfig>,
    #[serde(default)]
    pub source_options: JobSourceOptions,
    #[serde(default)]
    pub target_options: JobTargetOptions,
}

impl WorkspaceConfig {
    pub fn from_toml_str_unresolved(input: &str) -> Result<Self> {
        crate::config::decode_settings(input, true)
    }

    pub fn from_toml_file_with_lookup(
        path: impl AsRef<Path>,
        lookup: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        let content = std::fs::read_to_string(path.as_ref()).map_err(|e| {
            ReplicatorError::config(format!(
                "failed to read workspace file '{}': {e}",
                path.as_ref().display()
            ))
        })?;
        let mut ws = Self::from_toml_str_unresolved(&content)?;
        ws.resolve_secrets_with(lookup)?;
        ws.validate()?;
        Ok(ws)
    }

    pub fn validate(&self) -> Result<()> {
        let mut seen_ids = std::collections::BTreeSet::new();
        let mut owners = std::collections::BTreeSet::new();
        for job in &self.jobs {
            if job.job_id.trim().is_empty() {
                return Err(ReplicatorError::config("job_id must not be empty"));
            }
            if !seen_ids.insert(job.job_id.clone()) {
                return Err(ReplicatorError::config(format!(
                    "duplicate job_id '{}'",
                    job.job_id
                )));
            }
            let cfg = self.build_pipeline_config(&job.job_id)?;
            if job.enabled && job.source_options.partition_workers.is_some() {
                if let SourceConfig::Kafka(k) = cfg.source {
                    for id in k.partitions {
                        if !owners.insert((
                            &job.source_db_id,
                            &job.target_db_id,
                            k.topic.clone(),
                            id,
                        )) {
                            return Err(ReplicatorError::config(
                                "two Kafka workers own the same source partition and target",
                            ));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Check global ownership before resolving only the two connections used by this job.
    pub fn pipeline_with_lookup(
        mut self,
        job_id: &str,
        lookup: &dyn Fn(&str) -> Option<String>,
    ) -> Result<PipelineConfig> {
        self.validate()?;
        self.jobs.retain(|j| j.job_id == job_id);
        let job = self
            .jobs
            .first()
            .ok_or_else(|| ReplicatorError::config("unknown workspace job"))?;
        self.databases
            .retain(|id, _| id == &job.source_db_id || id == &job.target_db_id);
        self.resolve_secrets_with(lookup)?;
        self.build_pipeline_config(job_id)
    }

    pub fn build_pipeline_config(&self, job_id: &str) -> Result<PipelineConfig> {
        let job = self
            .jobs
            .iter()
            .find(|j| j.job_id == job_id)
            .ok_or_else(|| ReplicatorError::config(format!("unknown job_id '{job_id}'")))?;

        let src_db = self.databases.get(&job.source_db_id).ok_or_else(|| {
            ReplicatorError::config(format!(
                "job '{job_id}' references unknown source_db_id '{}'",
                job.source_db_id
            ))
        })?;
        let tgt_db = self.databases.get(&job.target_db_id).ok_or_else(|| {
            ReplicatorError::config(format!(
                "job '{job_id}' references unknown target_db_id '{}'",
                job.target_db_id
            ))
        })?;

        let source = build_source_config(src_db, job)?;
        let target = build_target_config(tgt_db, job)?;

        let cfg = PipelineConfig {
            pipeline_id: job.job_id.clone(),
            engine: job.engine.clone(),
            checkpoint: CheckpointConfig {
                path: job.checkpoint_path.clone(),
            },
            source,
            target,
            mappings: job.mappings.clone(),
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn resolve_secrets_with(&mut self, lookup: &dyn Fn(&str) -> Option<String>) -> Result<()> {
        for db in self.databases.values_mut() {
            if let Some(pw) = db.password.as_mut() {
                *pw = resolve_placeholders(pw, lookup)?;
            }
            if let Some(uri) = db.uri.as_mut() {
                *uri = resolve_placeholders(uri, lookup)?;
            }
            if let Some(cs) = db.connection_string.as_mut() {
                *cs = resolve_placeholders(cs, lookup)?;
            }
            if let Some(ak) = db.access_key_id.as_mut() {
                *ak = resolve_placeholders(ak, lookup)?;
            }
            if let Some(sk) = db.secret_access_key.as_mut() {
                *sk = resolve_placeholders(sk, lookup)?;
            }
            if let Some(cid) = db.polaris_client_id.as_mut() {
                *cid = resolve_placeholders(cid, lookup)?;
            }
            if let Some(cs) = db.polaris_client_secret.as_mut() {
                *cs = resolve_placeholders(cs, lookup)?;
            }
        }
        Ok(())
    }

    pub fn masked(&self) -> Self {
        let mut copy = self.clone();
        for db in copy.databases.values_mut() {
            if db.password.as_ref().is_some_and(|p| !p.is_empty()) {
                db.password = Some(MASKED_SECRET.to_string());
            }
            if db
                .uri
                .as_ref()
                .is_some_and(|u| !u.is_empty() && u.contains('@'))
            {
                db.uri = Some(MASKED_SECRET.to_string());
            }
            if db
                .connection_string
                .as_ref()
                .is_some_and(|c| c.contains("password="))
            {
                db.connection_string = Some(MASKED_SECRET.to_string());
            }
            if db.secret_access_key.as_ref().is_some_and(|s| !s.is_empty()) {
                db.secret_access_key = Some(MASKED_SECRET.to_string());
            }
            if db
                .polaris_client_secret
                .as_ref()
                .is_some_and(|s| !s.is_empty())
            {
                db.polaris_client_secret = Some(MASKED_SECRET.to_string());
            }
        }
        copy
    }

    pub fn merge_masked_secrets(&mut self, existing: &Self) {
        for (id, db) in &mut self.databases {
            if let Some(old) = existing.databases.get(id) {
                if db.password.as_deref() == Some(MASKED_SECRET) {
                    db.password = old.password.clone();
                }
                if db.uri.as_deref() == Some(MASKED_SECRET) {
                    db.uri = old.uri.clone();
                }
                if db.connection_string.as_deref() == Some(MASKED_SECRET) {
                    db.connection_string = old.connection_string.clone();
                }
                if db.secret_access_key.as_deref() == Some(MASKED_SECRET) {
                    db.secret_access_key = old.secret_access_key.clone();
                }
                if db.polaris_client_secret.as_deref() == Some(MASKED_SECRET) {
                    db.polaris_client_secret = old.polaris_client_secret.clone();
                }
            }
        }
    }

    pub fn split_secrets(&self) -> (Self, BTreeMap<String, String>) {
        let mut sanitized = self.clone();
        let mut secrets = BTreeMap::new();

        for (id, db) in &mut sanitized.databases {
            let env_id = sanitize_env_key(id);
            if let Some(pw) = db.password.take().filter(|p| !p.is_empty()) {
                let key = format!("DEFNEX_DB_{env_id}_PASSWORD");
                if !is_placeholder(&pw) {
                    secrets.insert(key.clone(), pw);
                }
                db.password = Some(format!("${{{key}}}"));
            }
            if let Some(uri) = db.uri.take().filter(|u| !u.is_empty()) {
                let key = format!("DEFNEX_DB_{env_id}_URI");
                if !is_placeholder(&uri) {
                    secrets.insert(key.clone(), uri);
                }
                db.uri = Some(format!("${{{key}}}"));
            }
            if let Some(cs) = db.connection_string.take().filter(|c| !c.is_empty()) {
                if cs.to_ascii_lowercase().contains("password=")
                    || cs.to_ascii_lowercase().contains("pwd=")
                    || cs.contains('@')
                    || is_placeholder(&cs)
                {
                    let key = format!("DEFNEX_DB_{env_id}_CONN");
                    if !is_placeholder(&cs) {
                        secrets.insert(key.clone(), cs);
                    }
                    db.connection_string = Some(format!("${{{key}}}"));
                } else {
                    db.connection_string = Some(cs);
                }
            }
            if let Some(ak) = db.access_key_id.take().filter(|s| !s.is_empty()) {
                let key = format!("DEFNEX_DB_{env_id}_ACCESS_KEY");
                if !is_placeholder(&ak) {
                    secrets.insert(key.clone(), ak);
                }
                db.access_key_id = Some(format!("${{{key}}}"));
            }
            if let Some(sk) = db.secret_access_key.take().filter(|s| !s.is_empty()) {
                let key = format!("DEFNEX_DB_{env_id}_SECRET_KEY");
                if !is_placeholder(&sk) {
                    secrets.insert(key.clone(), sk);
                }
                db.secret_access_key = Some(format!("${{{key}}}"));
            }
            if let Some(cs) = db.polaris_client_secret.take().filter(|s| !s.is_empty()) {
                let key = format!("DEFNEX_DB_{env_id}_POLARIS_SECRET");
                if !is_placeholder(&cs) {
                    secrets.insert(key.clone(), cs);
                }
                db.polaris_client_secret = Some(format!("${{{key}}}"));
            }
        }

        (sanitized, secrets)
    }

    /// Render Kubernetes manifests where each enabled job runs in its own independent Pod
    /// (Deployment + ConfigMap + PVC + Service with Prometheus scrape annotations),
    /// while all database passwords/URIs are stored in a shared `Secret`.
    pub fn render_k8s_multi_pod_manifests(
        &self,
        namespace: &str,
        image: &str,
        metrics_port: u16,
    ) -> Result<String> {
        let mut names = std::collections::BTreeSet::new();
        for id in self.databases.keys() {
            if !names.insert(sanitize_env_key(id)) {
                return Err(ReplicatorError::config(
                    "database IDs collide in Kubernetes secret keys",
                ));
            }
        }
        let (sanitized, secrets) = self.split_secrets();
        let mut out = String::new();

        // 1. Shared Secret for all database credentials
        out.push_str(&format!(
            "apiVersion: v1\nkind: Secret\nmetadata:\n  name: defnex-db-secrets\n  namespace: {namespace}\n  labels:\n    app.kubernetes.io/name: defnex\ntype: Opaque\nstringData:\n"
        ));
        if secrets.is_empty() {
            out.push_str("  # Add database secrets here\n");
        } else {
            for (k, v) in &secrets {
                let escaped = v.replace('\\', "\\\\").replace('"', "\\\"");
                out.push_str(&format!("  {k}: \"{escaped}\"\n"));
            }
        }

        // 2. Per-job independent ConfigMap + PVC + Deployment + Service (for Prometheus)
        for job in sanitized.jobs.iter().filter(|j| j.enabled) {
            let job_slug = sanitize_k8s_name(&job.job_id);
            let res_name = format!("defnex-job-{job_slug}");
            let pipeline_cfg = sanitized.build_pipeline_config(&job.job_id)?;
            let mut keys = std::collections::BTreeSet::new();
            for id in [&job.source_db_id, &job.target_db_id] {
                let db = &sanitized.databases[id];
                for value in [
                    &db.password,
                    &db.uri,
                    &db.connection_string,
                    &db.access_key_id,
                    &db.secret_access_key,
                    &db.polaris_client_secret,
                    &db.polaris_client_id,
                ]
                .into_iter()
                .flatten()
                {
                    for part in value.split("${").skip(1) {
                        let key = part.split('}').next().unwrap_or_default();
                        if !key.starts_with("DEFNEX_DB_")
                            || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                        {
                            return Err(ReplicatorError::config(
                                "Kubernetes exports require DEFNEX_DB_ credential references",
                            ));
                        }
                        keys.insert(key);
                    }
                }
            }
            let mut env = String::new();
            if !keys.is_empty() {
                env.push_str("          env:\n");
                for key in keys {
                    env.push_str(&format!("            - name: {key}\n              valueFrom:\n                secretKeyRef:\n                  name: defnex-db-secrets\n                  key: {key}\n"));
                }
            }
            let toml_body = toml::to_string_pretty(&pipeline_cfg).map_err(|e| {
                ReplicatorError::config(format!(
                    "failed to serialize job '{}' to TOML: {e}",
                    job.job_id
                ))
            })?;

            out.push_str("---\n");
            out.push_str(&format!(
                "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: {res_name}-config\n  namespace: {namespace}\n  labels:\n    app.kubernetes.io/name: defnex\n    defnex.io/job: {job_slug}\ndata:\n  pipeline.toml: |\n"
            ));
            for line in toml_body.lines() {
                out.push_str("    ");
                out.push_str(line);
                out.push('\n');
            }

            out.push_str("---\n");
            out.push_str(&format!(
                "apiVersion: v1\nkind: PersistentVolumeClaim\nmetadata:\n  name: {res_name}-cp\n  namespace: {namespace}\nspec:\n  accessModes:\n    - ReadWriteOnce\n  resources:\n    requests:\n      storage: 1Gi\n"
            ));

            out.push_str("---\n");
            out.push_str(&format!(
                "apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: {res_name}\n  namespace: {namespace}\n  labels:\n    app.kubernetes.io/name: defnex\n    defnex.io/job: {job_slug}\nspec:\n  replicas: 1\n  strategy:\n    type: Recreate\n  selector:\n    matchLabels:\n      app.kubernetes.io/name: defnex\n      defnex.io/job: {job_slug}\n  template:\n    metadata:\n      labels:\n        app.kubernetes.io/name: defnex\n        defnex.io/job: {job_slug}\n      annotations:\n        prometheus.io/scrape: \"true\"\n        prometheus.io/port: \"{metrics_port}\"\n        prometheus.io/path: \"/metrics\"\n    spec:\n      automountServiceAccountToken: false\n      enableServiceLinks: false\n      containers:\n        - name: defnex-worker\n          image: {image}\n          args:\n            - \"run\"\n            - \"--config\"\n            - \"/etc/defnex/pipeline.toml\"\n            - \"--metrics-bind\"\n            - \"0.0.0.0:{metrics_port}\"\n{env}          ports:\n            - name: metrics\n              containerPort: {metrics_port}\n          livenessProbe:\n            httpGet:\n              path: /healthz\n              port: metrics\n          readinessProbe:\n            httpGet:\n              path: /readyz\n              port: metrics\n          volumeMounts:\n            - name: config\n              mountPath: /etc/defnex/pipeline.toml\n              subPath: pipeline.toml\n              readOnly: true\n            - name: checkpoints\n              mountPath: /var/lib/defnex\n      volumes:\n        - name: config\n          configMap:\n            name: {res_name}-config\n        - name: checkpoints\n          persistentVolumeClaim:\n            claimName: {res_name}-cp\n"
            ));

            out.push_str("---\n");
            out.push_str(&format!(
                "apiVersion: v1\nkind: Service\nmetadata:\n  name: {res_name}\n  namespace: {namespace}\n  labels:\n    app.kubernetes.io/name: defnex\n    defnex.io/job: {job_slug}\n  annotations:\n    prometheus.io/scrape: \"true\"\n    prometheus.io/port: \"{metrics_port}\"\n    prometheus.io/path: \"/metrics\"\nspec:\n  selector:\n    app.kubernetes.io/name: defnex\n    defnex.io/job: {job_slug}\n  ports:\n    - name: metrics\n      port: {metrics_port}\n      targetPort: metrics\n"
            ));
        }

        Ok(out)
    }
}

pub fn sanitize_env_key(id: &str) -> String {
    id.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect()
}

fn sanitize_k8s_name(id: &str) -> String {
    let s: String = id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    s.trim_matches('-').to_string()
}

fn is_placeholder(s: &str) -> bool {
    s.starts_with("${") && s.ends_with('}')
}

impl JobSourceOptions {
    /// Stable distribution by the sorted partition list, even if inputs are reordered.
    pub fn assigned_partitions(&self) -> Result<Vec<i32>> {
        let mut ids = self.partitions.clone();
        if ids.iter().any(|&id| id < 0)
            || ids.iter().collect::<std::collections::BTreeSet<_>>().len() != ids.len()
        {
            return Err(ReplicatorError::config(
                "Kafka partitions must be unique and non-negative",
            ));
        }
        match (self.partition_workers,self.partition_index){
            (None,None)=> Ok(ids),
            (Some(count),Some(index)) if count>0 && count<=ids.len() && index<count => {
                ids.sort_unstable();
                Ok(ids.into_iter().skip(index).step_by(count).collect())
            }
            _ => Err(ReplicatorError::config("choose both Kafka partition_workers and zero-based partition_index, with at least one partition per worker")),
        }
    }
}

pub fn build_source_config(db: &DatabaseDefinition, job: &JobDefinition) -> Result<SourceConfig> {
    let o = &job.source_options;
    if db.engine != EngineKind::Kafka
        && (o.partition_workers.is_some() || o.partition_index.is_some())
    {
        return Err(ReplicatorError::config(
            "partition workers require a Kafka source",
        ));
    }
    Ok(match db.engine {
        EngineKind::Postgres => SourceConfig::Postgres(PostgresSourceConfig {
            connection_string: db.connection_string.clone(),
            host: db.host.clone(),
            port: db.port,
            database: db.database.clone(),
            username: db.username.clone(),
            password: db.password.clone(),
            slot_name: o.slot_name.clone().unwrap_or_else(|| {
                format!("defnex_{}", sanitize_env_key(&job.job_id).to_lowercase())
            }),
            publication_name: o
                .publication_name
                .clone()
                .unwrap_or_else(|| "defnex_pub".to_string()),
            create_slot_if_missing: true,
            use_test_decoding: false,
            start_lsn: None,
            status_interval_ms: 5000,
            tls: db.tls.clone(),
        }),
        EngineKind::Oracle => SourceConfig::Oracle(OracleSourceConfig {
            host: db.host.clone().unwrap_or_default(),
            port: db.port.unwrap_or(1521),
            service_name: db.service_name.clone().unwrap_or_default(),
            username: db.username.clone().unwrap_or_default(),
            password: db.password.clone().unwrap_or_default(),
            schemas: o.schemas.clone(),
            tables: o.tables.clone(),
            start_scn: None,
            committed_data_only: true,
            poll_interval_ms: 250,
            dictionary_mode: "DICT_FROM_ONLINE_CATALOG".to_string(),
            tls: db.tls.clone(),
        }),
        EngineKind::Mssql => SourceConfig::Mssql(MssqlSourceConfig {
            host: db.host.clone().unwrap_or_default(),
            port: db.port.unwrap_or(1433),
            database: db.database.clone().unwrap_or_default(),
            username: db.username.clone().unwrap_or_default(),
            password: db.password.clone().unwrap_or_default(),
            capture_instances: if o.capture_instances.is_empty() {
                job.mappings
                    .iter()
                    .map(|m| {
                        format!(
                            "{}_{}",
                            m.source_namespace.as_deref().unwrap_or("dbo"),
                            m.source_name
                        )
                    })
                    .collect()
            } else {
                o.capture_instances.clone()
            },
            poll_interval_ms: 250,
            trust_server_certificate: false,
            tls: db.tls.clone(),
        }),
        EngineKind::MongoDb => SourceConfig::MongoDb(MongoSourceConfig {
            uri: db.uri.clone().unwrap_or_default(),
            database: db.database.clone(),
            collections: o.collections.clone(),
            batch_size: None,
            poll_interval_ms: 250,
            tls: db.tls.clone(),
        }),
        EngineKind::Couchbase => SourceConfig::Couchbase(CouchbaseSourceConfig {
            hosts: if db.hosts.is_empty() {
                db.host.clone().into_iter().collect()
            } else {
                db.hosts.clone()
            },
            bucket: db.bucket.clone().unwrap_or_default(),
            username: db.username.clone().unwrap_or_default(),
            password: db.password.clone().unwrap_or_default(),
            scope: o.scope.clone(),
            collections: o.collections.clone(),
            enable_collections: true,
            enable_compression: true,
            dcp_connection_name: Some(format!("defnex-{}", job.job_id)),
            buffer_ack_bytes: 1024 * 1024,
            tls: db.tls.clone(),
        }),
        EngineKind::S3 => SourceConfig::S3(S3SourceConfig {
            bucket: db
                .s3_bucket
                .clone()
                .or_else(|| db.bucket.clone())
                .unwrap_or_default(),
            prefix: db.s3_prefix.clone(),
            region: db
                .s3_region
                .clone()
                .unwrap_or_else(|| "us-east-1".to_string()),
            endpoint: db.s3_endpoint.clone(),
            access_key_id: db.access_key_id.clone().unwrap_or_default(),
            secret_access_key: db.secret_access_key.clone().unwrap_or_default(),
            session_token: None,
            path_style: db.s3_path_style.unwrap_or(true),
            poll_interval_ms: 250,
            target_entity: job.mappings.first().map(|m| m.source_name.clone()),
            tls: db.tls.clone(),
        }),
        EngineKind::Iceberg => SourceConfig::Iceberg(Box::new(IcebergSourceConfig {
            catalog: PolarisCatalogConfig {
                catalog_uri: db.polaris_catalog_uri.clone().unwrap_or_default(),
                warehouse: db.polaris_warehouse.clone().unwrap_or_default(),
                prefix: None,
                oauth_token_url: None,
                client_id: db.polaris_client_id.clone(),
                client_secret: db.polaris_client_secret.clone(),
                bearer_token: None,
                scope: "PRINCIPAL_ROLE:ALL".to_string(),
            },
            namespace: o
                .schemas
                .first()
                .cloned()
                .or_else(|| {
                    job.mappings
                        .first()
                        .and_then(|m| m.source_namespace.clone())
                })
                .unwrap_or_else(|| "default".to_string()),
            tables: if o.tables.is_empty() {
                job.mappings.iter().map(|m| m.source_name.clone()).collect()
            } else {
                o.tables.clone()
            },
            poll_interval_ms: 250,
            s3: S3TargetConfig {
                bucket: db
                    .s3_bucket
                    .clone()
                    .or_else(|| db.bucket.clone())
                    .unwrap_or_default(),
                prefix: db.s3_prefix.clone(),
                region: db
                    .s3_region
                    .clone()
                    .unwrap_or_else(|| "us-east-1".to_string()),
                endpoint: db.s3_endpoint.clone(),
                access_key_id: db.access_key_id.clone().unwrap_or_default(),
                secret_access_key: db.secret_access_key.clone().unwrap_or_default(),
                session_token: None,
                path_style: db.s3_path_style.unwrap_or(true),
                format: "parquet".to_string(),
                tls: db.tls.clone(),
            },
            tls: db.tls.clone(),
        })),
        EngineKind::Kafka => SourceConfig::Kafka(KafkaSourceConfig {
            brokers: if db.hosts.is_empty() {
                db.host.clone().into_iter().collect()
            } else {
                db.hosts.clone()
            },
            topic: db
                .kafka_topic
                .clone()
                .or_else(|| job.mappings.first().map(|m| m.source_name.clone()))
                .unwrap_or_else(|| "cdc-events".to_string()),
            partitions: o.assigned_partitions()?,
            sasl_username: db.username.clone(),
            sasl_password: db.password.clone(),
            poll_interval_ms: 250,
            max_wait_ms: 250,
            tls: db.tls.clone(),
        }),
    })
}

pub fn build_target_config(db: &DatabaseDefinition, job: &JobDefinition) -> Result<TargetConfig> {
    let o = &job.target_options;
    Ok(match db.engine {
        EngineKind::Postgres => TargetConfig::Postgres(PostgresTargetConfig {
            connection_string: db.connection_string.clone(),
            host: db.host.clone(),
            port: db.port,
            database: db.database.clone(),
            username: db.username.clone(),
            password: db.password.clone(),
            default_schema: o.default_schema.clone(),
            auto_create_target: o.auto_create_target,
            max_params_per_stmt: 32_000,
            tls: db.tls.clone(),
        }),
        EngineKind::Oracle => TargetConfig::Oracle(OracleTargetConfig {
            host: db.host.clone().unwrap_or_default(),
            port: db.port.unwrap_or(1521),
            service_name: db.service_name.clone().unwrap_or_default(),
            username: db.username.clone().unwrap_or_default(),
            password: db.password.clone().unwrap_or_default(),
            default_schema: o.default_schema.clone(),
            auto_create_target: o.auto_create_target,
            tls: db.tls.clone(),
        }),
        EngineKind::Mssql => TargetConfig::Mssql(MssqlTargetConfig {
            host: db.host.clone().unwrap_or_default(),
            port: db.port.unwrap_or(1433),
            database: db.database.clone().unwrap_or_default(),
            username: db.username.clone().unwrap_or_default(),
            password: db.password.clone().unwrap_or_default(),
            default_schema: o.default_schema.clone(),
            trust_server_certificate: false,
            auto_create_target: o.auto_create_target,
            max_params_per_stmt: 1800,
            tls: db.tls.clone(),
        }),
        EngineKind::MongoDb => TargetConfig::MongoDb(MongoTargetConfig {
            uri: db.uri.clone().unwrap_or_default(),
            database: db.database.clone().unwrap_or_default(),
            ordered_writes: o.ordered_writes,
            auto_create_target: o.auto_create_target,
            tls: db.tls.clone(),
        }),
        EngineKind::Couchbase => TargetConfig::Couchbase(CouchbaseTargetConfig {
            connection_string: db.connection_string.clone().unwrap_or_default(),
            bucket: db.bucket.clone().unwrap_or_default(),
            username: db.username.clone().unwrap_or_default(),
            password: db.password.clone().unwrap_or_default(),
            scope: o.scope.clone(),
            collection: o.collection.clone(),
            max_concurrency: 16,
            tls: db.tls.clone(),
        }),
        EngineKind::S3 => TargetConfig::S3(S3TargetConfig {
            bucket: db
                .s3_bucket
                .clone()
                .or_else(|| db.bucket.clone())
                .unwrap_or_default(),
            prefix: db.s3_prefix.clone(),
            region: db
                .s3_region
                .clone()
                .unwrap_or_else(|| "us-east-1".to_string()),
            endpoint: db.s3_endpoint.clone(),
            access_key_id: db.access_key_id.clone().unwrap_or_default(),
            secret_access_key: db.secret_access_key.clone().unwrap_or_default(),
            session_token: None,
            path_style: db.s3_path_style.unwrap_or(true),
            format: "jsonl".to_string(),
            tls: db.tls.clone(),
        }),
        EngineKind::Iceberg => TargetConfig::Iceberg(Box::new(IcebergTargetConfig {
            catalog: PolarisCatalogConfig {
                catalog_uri: db.polaris_catalog_uri.clone().unwrap_or_default(),
                warehouse: db.polaris_warehouse.clone().unwrap_or_default(),
                prefix: None,
                oauth_token_url: None,
                client_id: db.polaris_client_id.clone(),
                client_secret: db.polaris_client_secret.clone(),
                bearer_token: None,
                scope: "PRINCIPAL_ROLE:ALL".to_string(),
            },
            default_namespace: o.default_schema.clone(),
            auto_create_target: o.auto_create_target,
            s3: S3TargetConfig {
                bucket: db
                    .s3_bucket
                    .clone()
                    .or_else(|| db.bucket.clone())
                    .unwrap_or_default(),
                prefix: db.s3_prefix.clone(),
                region: db
                    .s3_region
                    .clone()
                    .unwrap_or_else(|| "us-east-1".to_string()),
                endpoint: db.s3_endpoint.clone(),
                access_key_id: db.access_key_id.clone().unwrap_or_default(),
                secret_access_key: db.secret_access_key.clone().unwrap_or_default(),
                session_token: None,
                path_style: db.s3_path_style.unwrap_or(true),
                format: "parquet".to_string(),
                tls: db.tls.clone(),
            },
        })),
        EngineKind::Kafka => TargetConfig::Kafka(KafkaTargetConfig {
            brokers: if db.hosts.is_empty() {
                db.host.clone().into_iter().collect()
            } else {
                db.hosts.clone()
            },
            topic: db.kafka_topic.clone(),
            compression: "snappy".to_string(),
            sasl_username: db.username.clone(),
            sasl_password: db.password.clone(),
            tls: db.tls.clone(),
        }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kafka_shards_cover_once_and_reject_invalid_assignments() {
        let mut o = JobSourceOptions {
            partitions: vec![9, 0, 5, 1, 8],
            partition_workers: Some(2),
            partition_index: Some(0),
            ..Default::default()
        };
        assert_eq!(o.assigned_partitions().unwrap(), vec![0, 5, 9]);
        o.partition_index = Some(1);
        assert_eq!(o.assigned_partitions().unwrap(), vec![1, 8]);
        for n in [None, Some(2), Some(10)] {
            o.partition_index = n;
            assert!(o.assigned_partitions().is_err());
        }
        o.partition_index = Some(0);
        o.partition_workers = Some(6);
        assert!(o.assigned_partitions().is_err());
    }

    #[test]
    fn kafka_workspace_preserves_partition_selection() {
        let db = DatabaseDefinition {
            engine: EngineKind::Kafka,
            ..Default::default()
        };
        let mut job: JobDefinition = toml::from_str(
            r#"
            job_id = "copy"
            source_db_id = "events"
            target_db_id = "archive"
            checkpoint_path = "copy.json"
            [source_options]
            partitions = [0, 3]
        "#,
        )
        .unwrap();
        let SourceConfig::Kafka(cfg) = build_source_config(&db, &job).unwrap() else {
            panic!("wrong engine")
        };
        assert_eq!(cfg.partitions, vec![0, 3]);
        for bad in [vec![1, 1], vec![-1]] {
            job.source_options.partitions = bad;
            assert!(build_source_config(&db, &job).is_err());
        }
    }
}
