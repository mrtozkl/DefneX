//! Console access policy and operation audit. No request or response bodies are recorded.
use axum::http::StatusCode;
use replicator_core::{ReplicatorError, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::Write,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Viewer,
    Operator,
    Admin,
}

#[derive(Clone, Debug, Default)]
pub struct Access {
    roles: BTreeMap<String, Role>,
    audit: Option<Arc<Mutex<Journal>>>,
}

#[derive(Debug)]
struct Journal {
    path: PathBuf,
    limit: u64,
}

impl Journal {
    fn append(&self, line: &str) -> std::io::Result<()> {
        if let Ok(info) = fs::metadata(&self.path) {
            if info.len() > 0 && info.len().saturating_add(line.len() as u64 + 1) > self.limit {
                let mut previous = self.path.as_os_str().to_owned();
                previous.push(".1");
                fs::rename(&self.path, previous)?;
            }
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        writeln!(file, "{line}")?;
        file.sync_data()
    }
}

impl Access {
    pub fn from_env(enabled: bool) -> Result<Self> {
        let roles = match std::env::var("DEFNEX_UI_ROLES") {
            Ok(s) if !s.trim().is_empty() => {
                if !enabled {
                    return Err(ReplicatorError::config(
                        "DEFNEX_UI_ROLES requires authentication",
                    ));
                }
                Self::parse(&s)?
            }
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err(ReplicatorError::config("invalid DEFNEX_UI_ROLES"))
            }
            _ => BTreeMap::new(),
        };
        let audit = if let Some(path) = std::env::var_os("DEFNEX_AUDIT_PATH") {
            let limit = std::env::var("DEFNEX_AUDIT_MAX_BYTES")
                .unwrap_or_else(|_| "10485760".into())
                .parse::<u64>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| ReplicatorError::config("invalid DEFNEX_AUDIT_MAX_BYTES"))?;
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .map_err(|e| ReplicatorError::config(format!("cannot open audit log: {e}")))?;
            Some(Arc::new(Mutex::new(Journal {
                path: path.into(),
                limit,
            })))
        } else {
            None
        };
        Ok(Self { roles, audit })
    }

    fn parse(raw: &str) -> Result<BTreeMap<String, Role>> {
        let roles: BTreeMap<String, Role> = serde_json::from_str(raw).map_err(|_| {
            ReplicatorError::config(
                "expected DEFNEX_UI_ROLES JSON with viewer, operator or admin values",
            )
        })?;
        if roles.keys().any(|s|!matches!(s.split_once(':'),Some(("local"|"ldap", user)) if !user.is_empty() && user.trim()==user)) {
            return Err(ReplicatorError::config("role keys must be local:name or ldap:name"));
        }
        Ok(roles)
    }

    pub fn role(&self, provider: &str, user: &str) -> Role {
        self.roles
            .get(&format!("{provider}:{user}"))
            .copied()
            .unwrap_or(match provider {
                "local" | "none" => Role::Admin,
                _ => Role::Viewer,
            })
    }

    pub async fn record(
        &self,
        user: &str,
        provider: &str,
        role: Role,
        action: &str,
        job: Option<&str>,
        status: StatusCode,
    ) {
        let outcome = match status {
            StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED => "denied",
            s if s.is_success() => "success",
            _ => "failed",
        };
        let line=serde_json::json!({
            "type":"defnex.audit","timestamp_ms":SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis(),
            "actor":user,"provider":provider,"role":role,"action":action,"job_id":job,
            "status":status.as_u16(),"outcome":outcome
        }).to_string();
        if let Some(sink) = self.audit.clone() {
            let copy = line.clone();
            if matches!(
                tokio::task::spawn_blocking(move || sink
                    .lock()
                    .map_err(|_| std::io::Error::other("audit lock"))?
                    .append(&copy))
                .await,
                Ok(Ok(()))
            ) {
                return;
            }
            tracing::error!("audit write failed, falling back to stderr");
        }
        eprintln!("{line}");
    }
}

// Axum's MatchedPath returns the registered pattern. Keep routing and authorization in sync.
pub const JOB_START: &str = "/api/jobs/{id}/start";
pub const JOB_STOP: &str = "/api/jobs/{id}/stop";
pub const JOB_CHECKPOINT: &str = "/api/jobs/{id}/checkpoint";
pub const JOB_RESET: &str = "/api/jobs/{id}/checkpoint/reset";

pub fn policy(method: &str, route: &str) -> (Role, Option<&'static str>) {
    match (method, route) {
        ("GET" | "HEAD", "/api/status" | "/api/workspace" | JOB_CHECKPOINT) => (Role::Viewer, None),
        ("POST", "/api/catalog") => (Role::Admin, None),
        ("POST", "/api/synthetic") => (Role::Admin, Some("synthetic.generate")),
        ("POST", "/api/synthetic/jobs") => (Role::Admin, Some("synthetic.start")),
        ("POST", "/api/synthetic/jobs/{id}/{action}") => (Role::Admin, Some("synthetic.control")),
        ("GET" | "HEAD", "/api/synthetic/jobs" | "/api/synthetic/jobs/{id}") => (Role::Admin, None),
        ("POST", "/api/synthetic/providers") => (Role::Admin, Some("synthetic.provider.add")),
        ("POST", "/api/synthetic/providers/test") => (Role::Admin, Some("synthetic.provider.test")),
        ("GET" | "HEAD", "/api/synthetic/providers") => (Role::Admin, None),
        ("POST", JOB_START) => (Role::Operator, Some("job.start")),
        ("POST", JOB_STOP) => (Role::Operator, Some("job.stop")),
        ("POST", JOB_RESET) => (Role::Admin, Some("checkpoint.reset")),
        ("PUT", "/api/workspace") => (Role::Admin, Some("workspace.save")),
        ("GET" | "HEAD", "/api/export/k8s") => (Role::Admin, Some("deployment.export")),
        _ => (Role::Admin, None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn roles_are_provider_scoped_and_permissions_are_ordered() {
        let mut access = Access::default();
        assert_eq!(access.role("local", "m"), Role::Admin);
        assert_eq!(access.role("ldap", "m"), Role::Viewer);
        access.roles = Access::parse(r#"{"local:m":"viewer","ldap:m":"operator"}"#).unwrap();
        assert_eq!(access.role("local", "m"), Role::Viewer);
        assert_eq!(access.role("ldap", "m"), Role::Operator);
        assert!(Access::parse(r#"{"m":"admin"}"#).is_err());
        assert!(Access::parse(r#"{"local:m":"unknown"}"#).is_err());
        for (method, route, level) in [
            ("GET", "/api/status", Role::Viewer),
            ("GET", "/api/workspace", Role::Viewer),
            ("GET", "/api/jobs/{id}/checkpoint", Role::Viewer),
            ("POST", "/api/jobs/{id}/start", Role::Operator),
            ("POST", "/api/jobs/{id}/stop", Role::Operator),
            ("POST", "/api/jobs/{id}/checkpoint/reset", Role::Admin),
            ("PUT", "/api/workspace", Role::Admin),
            ("GET", "/api/export/k8s", Role::Admin),
            ("POST", "/api/catalog", Role::Admin),
            ("POST", "/api/synthetic", Role::Admin),
            ("POST", "/api/validate", Role::Admin),
            ("POST", "/api/future", Role::Admin),
        ] {
            assert_eq!(policy(method, route).0, level);
        }
    }
    #[tokio::test]
    async fn audit_rotates_and_preserves_outcomes() {
        let path = std::env::temp_dir().join(format!("defnex_audit_{}.jsonl", std::process::id()));
        let access = Access {
            roles: BTreeMap::new(),
            audit: Some(Arc::new(Mutex::new(Journal {
                path: path.clone(),
                limit: 1,
            }))),
        };
        for status in [StatusCode::FORBIDDEN, StatusCode::OK] {
            access
                .record(
                    "observer",
                    "ldap",
                    Role::Viewer,
                    "job.start",
                    Some("orders"),
                    status,
                )
                .await;
        }
        for (file, outcome) in [
            (path.clone(), "success"),
            (path.with_extension("jsonl.1"), "denied"),
        ] {
            let item: serde_json::Value =
                serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
            assert_eq!(item["outcome"], outcome);
            assert_eq!(item["job_id"], "orders");
            assert_eq!(item["actor"], "observer");
            fs::remove_file(file).unwrap();
        }
    }
}
