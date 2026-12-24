use super::{sql, Client, Duration, MetadataConfig, Result};
use crate::audit::{MAX_BYTES, MAX_EVENTS};
use tokio::sync::Mutex;

/// One reusable session per console, separate from worker ownership sessions.
pub(crate) struct AuditSink {
    cfg: MetadataConfig,
    connection: Mutex<Option<Client>>,
}

impl std::fmt::Debug for AuditSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuditSink").finish_non_exhaustive()
    }
}

impl AuditSink {
    pub(crate) fn new(cfg: MetadataConfig) -> Self {
        Self {
            cfg,
            connection: Mutex::new(None),
        }
    }

    pub(crate) async fn append(&self, line: &str) {
        // The local journal already has the event. Bound lock wait, handshake
        // and insert together. An ambiguous write must not be retried blindly.
        if !matches!(
            tokio::time::timeout(Duration::from_secs(2), self.insert(line)).await,
            Ok(Ok(()))
        ) {
            tracing::warn!("PostgreSQL audit write failed. Consult the local audit log");
        }
    }

    async fn insert(&self, line: &str) -> Result<()> {
        let mut session = self.connection.lock().await;
        // Drop broken or timed-out sessions and reconnect on the next event.
        let client = match session.take() {
            Some(client) if !client.is_closed() => client,
            _ => self.cfg.connect().await?,
        };
        sql(client.execute(
            "INSERT INTO defnex.audit_events (payload) VALUES ($1)",
            &[&line],
        ))
        .await?;
        *session = Some(client);
        Ok(())
    }
}

impl MetadataConfig {
    pub(crate) async fn audit_snapshot(&self) -> Result<String> {
        self.audit_rows(false).await
    }

    pub(crate) async fn archived_audit_snapshot(&self) -> Result<String> {
        self.audit_rows(true).await
    }

    async fn audit_rows(&self, archived: bool) -> Result<String> {
        let client = self.connect().await?;
        let table = if archived {
            "defnex.audit_events_archive"
        } else {
            "defnex.audit_events"
        };
        // Compute the byte budget before fetching any payloads over the wire.
        Ok(sql(client.query_one(
            &format!(
                "WITH latest AS (
                SELECT event_id, octet_length(payload) AS bytes
                FROM {table} WHERE octet_length(payload) <= $1
                ORDER BY event_id DESC LIMIT $2
             ), sizes AS (
                SELECT event_id, sum(bytes) OVER (ORDER BY event_id DESC) AS total FROM latest
             )
             SELECT '[' || COALESCE(string_agg(payload, ',' ORDER BY event_id DESC),'') || ']'
             FROM sizes JOIN {table} USING (event_id)
             WHERE total <= $1::integer"
            ),
            &[&(MAX_BYTES as i32), &(MAX_EVENTS as i64)],
        ))
        .await?
        .get(0))
    }

    pub(crate) async fn logs(&self, job: Option<&str>) -> Result<String> {
        self.log_rows(job, false).await
    }

    pub(crate) async fn archived_logs(&self, job: Option<&str>) -> Result<String> {
        self.log_rows(job, true).await
    }

    async fn log_rows(&self, job: Option<&str>, archived: bool) -> Result<String> {
        let client = self.connect().await?;
        let table = if archived {
            "defnex.worker_logs_archive"
        } else {
            "defnex.worker_logs"
        };
        Ok(sql(client.query_one(
            &format!(
                "SELECT COALESCE(jsonb_agg(to_jsonb(e) - 'phase'
                       ORDER BY e.timestamp DESC, run_id DESC, phase DESC), '[]')::text
             FROM (SELECT * FROM {table}
                   WHERE $1::text IS NULL OR job_id=$1
                   ORDER BY timestamp DESC, run_id DESC, phase DESC LIMIT $2) e"
            ),
            &[&job, &(MAX_EVENTS as i64)],
        ))
        .await?
        .get(0))
    }
}

#[cfg(test)]
pub(super) async fn test_logs(db: &MetadataConfig) {
    use crate::access::{Access, Permission};
    use crate::audit::{Context, Event};
    use axum::http::StatusCode;
    use replicator_core::{ReplicatorError, WorkspaceConfig};
    use replicator_engine::PipelineMetrics;
    use serde_json::Value;
    use std::sync::Arc;
    use tokio_util::sync::CancellationToken;

    let mut access = Access::default();
    access.set_metadata(db.clone());
    let line = Event {
        method: "GET",
        route: "/api/logs",
        identity: None,
        required: Some(Permission::AuditRead),
        status: StatusCode::UNAUTHORIZED,
    }
    .line(&Context::default(), None);
    access.record(line.clone()).await;
    drop(access);
    let events: Vec<Value> = serde_json::from_str(&db.audit_snapshot().await.unwrap()).unwrap();
    assert_eq!(events[0], serde_json::from_str::<Value>(&line).unwrap());

    let client = db.connect().await.unwrap();
    client
        .execute(
            "INSERT INTO defnex.audit_events (payload)
         SELECT json_build_object('type','defnex.audit','n',n)::text
         FROM generate_series(1,$1::integer) AS n ORDER BY n",
            &[&(MAX_EVENTS as i32 + 1)],
        )
        .await
        .unwrap();
    let events: Vec<Value> = serde_json::from_str(&db.audit_snapshot().await.unwrap()).unwrap();
    assert_eq!(events.len(), MAX_EVENTS);
    assert_eq!(events[0]["n"], MAX_EVENTS + 1);
    assert_eq!(events[MAX_EVENTS - 1]["n"], 2);
    // The last two payloads fit separately, but together exceed the byte budget.
    client
        .execute(
            "INSERT INTO defnex.audit_events (payload)
         SELECT json_build_object('type','defnex.audit','n',n,'padding',repeat('x',$1))::text
         FROM generate_series(1,2) AS n ORDER BY n",
            &[&(MAX_BYTES as i32 / 2)],
        )
        .await
        .unwrap();
    let events: Vec<Value> = serde_json::from_str(&db.audit_snapshot().await.unwrap()).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["n"], 2);

    let rows: Vec<Value> = serde_json::from_str(&db.logs(Some("orders")).await.unwrap()).unwrap();
    assert!(rows.iter().all(|e| e["job_id"] == "orders"));
    for event in ["starting", "running", "stopped", "interrupted"] {
        assert!(rows.iter().any(|e| e["event"] == event), "missing {event}");
    }
    assert_eq!(db.logs(Some("absent")).await.unwrap(), "[]");
    assert!(db.logs(None).await.unwrap().contains("orders"));

    let ws = WorkspaceConfig::from_toml_str_unresolved(include_str!(
        "../../tests/fixtures/workspace-c60018a.toml"
    ))
    .unwrap();
    let mut cfg = ws.build_pipeline_config("orders").unwrap();
    cfg.pipeline_id = "errors".into();
    let dir = tempfile::tempdir().unwrap();
    cfg.checkpoint.path = dir.path().join("errors.json");
    let metrics = Arc::new(PipelineMetrics::default());
    let run = super::Run::start(Some(db), &cfg, metrics.clone(), None)
        .await
        .unwrap();
    metrics.record_batch_error();
    metrics.record_batch_error();
    metrics.record_dlq(4);
    let result = run
        .supervise(CancellationToken::new(), async {
            Err(ReplicatorError::mapping("secret-marker"))
        })
        .await;
    assert!(result.is_err());
    let text = db.logs(Some("errors")).await.unwrap();
    assert!(!text.contains("secret-marker"));
    let rows: Vec<Value> = serde_json::from_str(&text).unwrap();
    assert_eq!(rows[0]["error_kind"], "Mapping");
    assert_eq!(rows[0]["level"], "error");
    let events: Vec<_> = rows.iter().map(|e| e["event"].as_str().unwrap()).collect();
    assert_eq!(
        events,
        ["error", "dlq", "batch_error", "running", "starting"]
    );
}
